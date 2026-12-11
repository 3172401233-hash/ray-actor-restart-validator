# Ray Actor Restart Validator

这是一个零第三方依赖的确定性 Ray actor 重启安全校验器。它不连接真实 Ray 集群、
不启动 Docker、也不发送网络报文；节点、placement group、对象仓库、actor 代次、
任务完成、检查点、lineage、恢复队列和客户端句柄都在进程内显式建模。

目标是把题面中的故障链变成可重复执行的单元测试、混沌战役和 17 项验收门禁：

- 同一 `actor_id` 在任一时刻只有一个 `ACTIVE` 实例代次；
- 旧 handle、旧任务完成和旧对象引用都不能写入新 actor；
- 失败任务必须进入 `LOST_IN_FAILURE + 显式重试/失败` 路径，不能把上一代结果交给新请求；
- 重建只能从经过摘要与对象闭包校验的一致检查点恢复为下一代，不能用 lineage 直接复活上一代；
- 对象引用绑定 store epoch、content digest、producer task 和 lineage；回收/ID 槽复用后 fail-closed；
- 恢复时间、吞吐、P99 和四类核心内存都有可复现门限；
- 独立 billing 作业在故障、恢复和后续负载期间持续成功。

环境要求 Python 3.10+，仅使用标准库；当前容器使用 Python 3.14.4 验证。

## 一分钟运行

```bash
# 编译、14 个 unittest、完整 64 集混沌和 17 项验收
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 完整验收并写 JSON 报告
python3 validate.py

# 快速验收（12 集混沌、较小基准）
python3 validate.py --quick

# 以模块方式运行
python3 -m ray_actor_restart --quick
```

默认报告写入 `artifacts/ray-actor-restart-report.json`、
`artifacts/acceptance-summary.json` 和 `artifacts/run-checks.log`。
任何正确性、恢复时限、SLO 或硬内存上限失败时，`python3 validate.py` 返回非零退出码。

## 最近一次完整验证

数字来自最终 `./run_checks.sh` 生成的报告。机器负载会影响真实探针微秒值，
但安全门限使用固定种子的配对 SLO 模型，结果可复现。

| 项目 | 门限 | 最近结果 |
|---|---:|---:|
| unittest | 全部通过 | 14/14 |
| 验收门禁 | 全部 PASS | 17/17 |
| Canonical 恢复耗时（虚拟时间） | `<= 5000 ms` | `880 ms` |
| 混沌战役 | 全部通过 | 64/64 |
| 混沌最大恢复耗时 | `<= 5000 ms` | `3425 ms` |
| 正常 actor 吞吐比 | `>= 0.75` | 约 `0.98` |
| P99 延迟比 | `<= 1.15` | 约 `1.05` |
| 重复外部副作用 | `0` | critical effect 恰好 1 条 |
| 旧句柄/旧完成拒绝 | 必须发生 | 1 个旧句柄、2 个旧完成 |
| 未受影响 billing 请求 | 全部成功 | 180/180 |
| 内存硬上限违规 | `0` | `0` |
| 不安全对照症状 | 至少 5 类 | 6 类 |

## Canonical 事故世界

固定种子 `81801`，包含两个作业和四个模拟节点：

| 对象 | 初始绑定 | 故障后绑定 |
|---|---|---|
| `order-job` / `actor-order-81801` | PG `pg-order` gen1，`bundle-order-0` 在 `node-a` | PG gen2，同一 bundle 重配置到 `node-c`，actor 重建为 generation 2 |
| `billing-job` / `actor-billing-81801` | `pg-billing` gen1，`bundle-billing-0` 在 `node-billing` | 始终不变，180 个 increment 全部成功 |
| `obj-order-input-81801` | 订单输入 JSON，被 gen1 检查点包含并 pin | 从检查点对象闭包恢复，digest 精确匹配 |
| `obj-slot-reuse` | 任务 A 的 `TASK-A-DATA-81801`，ref epoch 1 | 旧引用回收后槽位被任务 B 以 epoch 2 复用；旧 ref 被拒绝 |

### 确定性时间线

| 虚拟时间 (ms) | 事件 | 安全平面结果 |
|---:|---|---|
| 0–320 | 创建 PG/actor，完成 10 个 warm increment 和一笔 100 初始 charge | gen1 状态推进 |
| 400–450 | 写入并读取订单输入对象 | digest 与 lineage 绑定成功 |
| 500 | 写入 `obj-slot-reuse` A，保留 epoch-1 ref | 旧引用携带完整绑定 |
| 100–802 | billing 第一批 40 请求 | 全部成功 |
| 950 | 关键请求 `idem-charge-81801`，金额 42，产生 `ext-idem-charge-81801` | 外部副作用只应用一次 |
| 960 | 创建 `ckpt-order-81801-g1-final`，包含状态、幂等表、副作用表和对象闭包 | state/manifest/object digest 全部校验 |
| 980 | `task-inflight-11` 已 admit/running 但未完成 | 故障后标记 `LOST_IN_FAILURE` |
| 1000 | `node-a` 故障 | gen1 record fence，actor 进入 `RECOVERING`，恢复队列入队 |
| 1050 | gen1 旧完成 `task-old-result-7` 到达 | `STALE_COMPLETION_GENERATION` 拒绝 |
| 1100 | `pg-order` 重配置到 gen2 / `node-c` | placement generation 单调前进 |
| 1120–1160 | 压力对象触发 spill；未 pin 的 slot A 和压力对象回收；同 ID 槽位写入 B/epoch2 | 对象仓库内存/磁盘计数不越界 |
| 1100–1880 | billing 第二批 40 请求在恢复期间执行 | 全部成功 |
| 1200 | 开始恢复；校验检查点、恢复对象闭包、绑定 PG gen2/node-c、恢复状态并激活 gen2 | 1880ms 激活；相对故障 880ms |
| 1950 | 客户端刷新得到 g2 handle | 新句柄指向 `node-c` |
| 2000 | 客户端仍用 g1 旧 handle 重试同一 charge | `STALE_HANDLE_GENERATION`，不写账本/副作用 |
| 2050–2100 | 客户端刷新后以同一幂等键重试 | 命中检查点幂等记录，返回原 effect，`idempotent_replay=true` |
| 2200 | 新请求 `idem-new-81801` charge 7 | gen2 正常执行并产生新 effect |
| 2250 | 第二个 gen1 迟到完成在 g2 ACTIVE 后到达 | 再次 `STALE_COMPLETION_GENERATION` |
| 2300 | g2 actor 读取 epoch-1 的 `obj-slot-reuse` | 任务明确失败 `OBJECT_EPOCH_MISMATCH`，不返回 B 数据 |
| 2400 | g2 读取检查点中的订单对象 | 返回 `ORDER-PAYLOAD-81801...`，digest 一致 |
| 2500 | 对 `task-inflight-11` 使用同一幂等键显式重试 | 成功；丢失任务有明确恢复路径 |
| 2600 | 永久失败方法 `fail_once(retryable=false)` | 返回 `PERMANENT_TASK_FAILURE` |
| 2700–3890 | order 120 个恢复后 normal 请求 | 全部成功 |
| 2000–3980 | billing 第三批 100 请求 | 加上前两批共 180/180 |

## 核心安全绑定

每个请求和完成都携带不可混淆的代次坐标：

```text
actor_id
+ actor_generation（每次权威重建 +1，旧代次 record 标记 FENCED）
+ handle.generation / task.handle_generation
+ task_id + idempotency_key + request fingerprint
+ completion.generation + source_node
+ placement_group_id + placement_generation + bundle_id + node_id
+ ObjectRef(object_id, object_epoch, content_digest, producer_task_id, lineage_id)
+ checkpoint_id + checkpoint seq + state_digest + manifest_digest + object closure digest
```

校验顺序是“权威代次 → 句柄 → 任务账本 → 对象绑定 → 幂等记录 → 方法执行 →
状态/副作用提交”。任何一步失败都不会把旧结果写入当前 actor。

`ActorDirectory` 对每个 actor 只维护一个 `ACTIVE` instance 和一个当前 generation。
`mark_failed()` 立即把旧 generation record 置为 `FENCED` 并移除 active instance；
迟到 completion 必须同时匹配当前 generation、`ACTIVE` 状态和 ACTIVE record。
新请求使用新 `task_id`；旧 completion 即使携带相同 `actor_id`，也会在路由层被拒绝，
不会进入新任务的结果槽。

同一 `idempotency_key` 的逻辑重试是例外：它必须从检查点/actor 幂等表返回原结果，
且不会再次调用外部副作用；不同 key 的新请求绝不能读取旧任务值。

故障时仍处于 `PENDING/RUNNING` 的任务被标记为 `LOST_IN_FAILURE`。可重试任务由客户端
刷新 handle 后用幂等键重试；不可重试或依赖错误返回结构化失败码。检查点缺失或摘要不一致时，
恢复器把 actor 置为 `RECOVERY_FAILED`，而不是猜测旧状态。

检查点原子包含 actor 状态、幂等记录、外部副作用账本、对象依赖完整 `ObjectRef`
与 payload hex closure、`state_digest`、`manifest_digest`、parent 和 lineage root。
恢复时先验证 digest 和对象 closure，再恢复对象仓库，最后把状态注入 `generation+1`
的新 actor 并原子激活。Lineage 只用于定位、 ancestry 和审计，不直接实例化旧代次。

## 内存硬上限

`BoundedMap` 同时限制 entry 数和确定性字节数；字节会计包含 key/value 递归大小、
dataclass 字段和每 entry overhead，并增量维护，不依赖进程 RSS。`BoundedQueue`
同时限制深度和字节，满时抛出 `CapacityExceeded` 并增加 rejection 计数，实现背压。

| 状态 | 默认 entry 上限 | 默认字节上限 | 溢出语义 |
|---|---:|---:|---|
| actor generation records | 128 | 256 KiB | LRU 淘汰旧记录；未知代次 fail-closed |
| actor handles | 256 | 128 KiB | LRU；真正围栏以当前 generation 为准 |
| task records | 4096 | 2 MiB | LRU 保留最近任务；容量探针验证双上限 |
| object references | 1024 | 256 KiB | LRU；旧 ref 的 epoch/digest 仍参与校验 |
| recovery queue | 128 | 64 KiB | 满时 `CapacityExceeded`，不无限排队 |
| actor idempotency（每 actor） | 1024 | 512 KiB | LRU |
| external effects（每 actor） | 4096 | 1 MiB | LRU；关键幂等窗口在剧本容量内 |
| checkpoints | 64 | 4 MiB | LRU |
| lineage nodes | 8192 | 2 MiB | LRU |
| object store memory / spill disk | 1024 entries | 512 KiB / 8 MiB | 压力时 spill；磁盘满明确拒绝 |

Canonical 为确定性触发对象溢出，给 object store 使用更紧的 `memory=4096B`、
`disk=2MiB`；这不是放宽生产默认值。`checks.memory_cap_probe()` 用极小上限主动触发
actor/task/object-ref 的 entry 与字节驱逐、单条超大值拒绝、recovery queue entry/byte
背压、object spill 内存 ceiling 和 disk hard cap，共 8 个探针。正式验收还审计
canonical 运行结束时所有容器的 `entries/used_bytes/peak_*`。

## SLO 验证方法

`benchmark.py` 包含两部分：

1. 真实 in-process 围栏探针：构造安全 cluster，预热后执行 4000 次 `RayCluster.submit()`，
   测量完整围栏、任务账本、幂等写入和有界记账的真实 Python 延迟与吞吐；探测期间禁用 GC
   以减少无关尾延迟，报告保留 median/P99/P999/max。
2. 固定种子配对 SLO 模型：使用相同 Ray actor 任务服务时间分布（99%
   `uniform(2.5,6.0)ms`，1% 尾延迟 `uniform(10,18)ms`，加 `±0.1ms` jitter）；
   吞吐使用实测守卫中位开销，P99 使用实测守卫 P99 开销叠加到基线 P99，跑 8 轮、每轮
   2000 样本。

门限检查配对比值：`worst_throughput_ratio >= 0.75`、`worst_p99_ratio <= 1.15`、
恢复虚拟时间 `<= 5000ms`。最近完整运行中，真实守卫探针约 `9.6k calls/s`、
median 约 `89µs`、P99 约 `276µs`；配对模型最差吞吐比约 `0.98`，最差 P99 比约 `1.05`。
绝对探针数值随 CPU 负载变化，JSON 保留原始测量值；该模型用于验证围栏开销预算，
不替代真实 Ray 的调度、序列化和网络压测。

## 混沌战役与不安全对照

`run_chaos_suite(episodes=64)` 使用种子 `81801..81864`，每集随机组合 node 故障、
PG 重配置、节点/PG 复合故障、对象压力/spill/槽位复用、恢复排队延迟、阶段耗时和
35% 概率第二次重启。每集注入旧 completion、旧 handle、旧 object ref、幂等重试、
检查点对象读取和 billing 负载，并由独立 `InvariantMonitor` 审计。最近 64/64 通过，
最大恢复时间 `3425ms`。

`legacy.py` 是故意不安全的对照平面，稳定复现 6 类症状：lineage 复活旧代次、
旧完成交给新请求、旧 handle 继续提交、同一外部副作用重复两次、回收对象读到另一任务数据、
在途任务没有明确重试或失败。

## 代码结构

| 文件 | 职责 |
|---|---|
| `ray_actor_restart/model.py` | actor 代次、handle、任务、结果、completion、PG、恢复请求、副作用 |
| `ray_actor_restart/bounded.py` | entry/byte 双上限 LRU map、硬背压队列、字节计量和峰值统计 |
| `ray_actor_restart/limits.py` | 容量、5 秒恢复和 SLO 门限 |
| `ray_actor_restart/hashing.py` | canonical JSON、SHA-256 和稳定 ID |
| `ray_actor_restart/clock.py` | 虚拟时钟 |
| `ray_actor_restart/objects.py` | 对象仓库、ObjectRef 纪元绑定、spill/disk cap、引用注册表和复用故障 |
| `ray_actor_restart/checkpoint.py` | 检查点、摘要/对象闭包校验和恢复 |
| `ray_actor_restart/lineage.py` | 有界不可变 lineage 节点/边和 ancestry |
| `ray_actor_restart/actors.py` | ActorInstance、幂等/副作用、ActorDirectory 代次围栏 |
| `ray_actor_restart/tasks.py` | 有界 TaskLedger、终态和故障代次对账 |
| `ray_actor_restart/placement.py` | 单调 PG generation、bundle/node 绑定 |
| `ray_actor_restart/recovery.py` | 有界恢复队列、阶段预算、检查点优先恢复和原子激活 |
| `ray_actor_restart/cluster.py` | 组合安全平面、提交、迟到完成、故障、重配置、检查点和资源报告 |
| `ray_actor_restart/clients.py` | 保留旧 handle、刷新绑定和记录拒绝的客户端 |
| `ray_actor_restart/verifier.py` | 独立审计器 |
| `ray_actor_restart/legacy.py` | 无围栏旧语义对照 |
| `ray_actor_restart/scenario.py` | Canonical 时间线和种子混沌战役 |
| `ray_actor_restart/checks.py` | 内存硬上限主动探针 |
| `ray_actor_restart/benchmark.py` | 真实守卫探针和配对 SLO 模型 |
| `ray_actor_restart/acceptance.py` | 17 项门禁、JSON 报告和 CLI |
| `validate.py` | 根命令入口 |
| `tests/` | bounded、核心语义、canonical/chaos/CLI、legacy 测试 |

## 编程接口

```python
from ray_actor_restart.scenario import run_canonical, run_chaos_suite
from ray_actor_restart.checks import memory_cap_probe
from ray_actor_restart.benchmark import run_benchmark

canonical = run_canonical()
assert canonical.ok
assert canonical.observations["recovery_elapsed_ms"] <= 5000
assert canonical.observations["critical_effect_count_current"] == 1

chaos = run_chaos_suite(episodes=64)
assert chaos["all_passed"] and chaos["max_recovery_ms"] <= 5000
assert memory_cap_probe()["ok"] and run_benchmark()["ok"]
```

## 映射到真实 Ray

接入真实 Ray 时保留同一组不可变绑定和失败语义：控制面增加单调 `actor_epoch/fence_token`，
handle 与调用信封携带 epoch，runtime 入口和结果路由拒绝旧 epoch；故障恢复走唯一权威状态机，
检查点和对象依赖校验通过后再原子切换；检查点持久化状态、幂等键、已确认副作用和对象 closure；
ObjectRef 绑定版本、摘要和 owner/lineage，spill 数据受 pin 保护；外部副作用使用持久幂等键，
客户端刷新 handle 后用同一幂等键重试；所有热路径状态设置条目/字节双上限、指标和背压；
最后在真实集群用相同负载复测 RTO、吞吐和 P99。
