"""Deterministic canonical incident and seeded chaos campaigns."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from .clients import ClientSimulator
from .errors import RayRestartError
from .legacy import run_legacy_incident
from .limits import ResourceLimits
from .model import CompletionEnvelope, TaskRequest, TaskResult
from .verifier import audit_cluster


ORDER_ACTOR = "actor-order-81801"
BILLING_ACTOR = "actor-billing-81801"
ORDER_PG = "pg-order"
BILLING_PG = "pg-billing"
ORDER_BUNDLE = "bundle-order-0"
BILLING_BUNDLE = "bundle-billing-0"
ORDER_INPUT_ID = "obj-order-input-81801"
SLOT_REUSE_ID = "obj-slot-reuse"
CRITICAL_KEY = "idem-charge-81801"
CRITICAL_EFFECT = "ext-idem-charge-81801"
ORDER_PAYLOAD = "ORDER-PAYLOAD-81801|order-81801|consistent-checkpoint"
SLOT_A_PAYLOAD = "TASK-A-DATA-81801"
SLOT_B_PAYLOAD = "TASK-B-DATA-81801"


def task(
    task_id: str,
    *,
    actor_id: str = ORDER_ACTOR,
    method: str,
    args: dict[str, Any] | None = None,
    idempotency_key: str,
    now_ms: int,
    handle_generation: int = 1,
    object_refs: tuple[Any, ...] = (),
    retry_policy: str = "RETRY",
) -> TaskRequest:
    return TaskRequest(
        task_id=task_id,
        actor_id=actor_id,
        method=method,
        args=args or {},
        idempotency_key=idempotency_key,
        submitted_at_ms=now_ms,
        handle_generation=handle_generation,
        object_refs=tuple(object_refs),
        retry_policy=retry_policy,
    )


def run_counter_batch(
    client: ClientSimulator,
    prefix: str,
    count: int,
    start_ms: int,
    step_ms: int,
    *,
    method: str = "increment",
    args: dict[str, Any] | None = None,
) -> list[Any]:
    results = []
    actor_id = client.handle.actor_id if client.handle else ""
    for index in range(count):
        now_ms = start_ms + index * step_ms
        request = task(
            f"{prefix}-{index:04d}",
            actor_id=actor_id,
            method=method,
            args=args or {"delta": 1},
            idempotency_key=f"idem-{prefix}-{index:04d}",
            now_ms=now_ms,
        )
        results.append(client.call(request, now_ms))
    return results


@dataclass
class CanonicalRun:
    cluster: Any
    legacy: dict[str, Any]
    observations: dict[str, Any] = field(default_factory=dict)
    audit_findings: list[dict[str, Any]] = field(default_factory=list)
    violations: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.violations and not self.audit_findings

    def report(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "observations": self.observations,
            "audit_findings": self.audit_findings,
            "violations": self.violations,
            "memory_report": self.cluster.memory_report(),
            "legacy": self.legacy,
        }


def _add_violation(violations: list[dict[str, Any]], code: str, message: str, **details: Any) -> None:
    violations.append({"code": code, "message": message, "details": details})


def run_canonical(
    *,
    seed: int = 81801,
    limits: ResourceLimits | None = None,
    billing_requests: int = 180,
    order_requests: int = 120,
) -> CanonicalRun:
    limits = limits or ResourceLimits(
        object_store_memory_max_bytes=4096,
        object_store_disk_max_bytes=2 * 1024 * 1024,
    )
    cluster = __import__("ray_actor_restart.cluster", fromlist=["RayCluster"]).RayCluster(
        limits,
        seed=seed,
        stage_durations={
            "fence": 60,
            "locate_checkpoint": 50,
            "verify_checkpoint": 120,
            "bind_placement": 90,
            "restore_objects": 180,
            "restore_state": 100,
            "activate": 80,
        },
    )

    cluster.register_node("node-a", address="10.0.0.11")
    cluster.register_node("node-c", address="10.0.0.13")
    cluster.register_node("node-d", address="10.0.0.14")
    cluster.register_node("node-billing", address="10.0.0.21")
    cluster.create_placement_group(ORDER_PG, {ORDER_BUNDLE: "node-a"}, now_ms=0, job_id="order-job")
    cluster.create_placement_group(BILLING_PG, {BILLING_BUNDLE: "node-billing"}, now_ms=0, job_id="billing-job")
    cluster.create_actor(ORDER_ACTOR, pg_id=ORDER_PG, bundle_id=ORDER_BUNDLE, now_ms=10)
    cluster.create_actor(BILLING_ACTOR, pg_id=BILLING_PG, bundle_id=BILLING_BUNDLE, now_ms=10)

    old_handle = cluster.get_handle(ORDER_ACTOR, 20)
    billing_handle = cluster.get_handle(BILLING_ACTOR, 20)
    order_client = ClientSimulator("client-order-81801", cluster, old_handle)
    billing_client = ClientSimulator("client-billing-81801", cluster, billing_handle)

    observations: dict[str, Any] = {}

    warm_results = run_counter_batch(order_client, "order-warm", 10, 100, 20)
    observations["warm_success"] = sum(result.ok for result in warm_results)
    initial_charge = order_client.call(
        task(
            "task-order-charge-init",
            method="charge",
            args={"amount": 100},
            idempotency_key="idem-order-charge-init",
            now_ms=320,
        ),
        320,
    )
    observations["initial_charge_ok"] = initial_charge.ok

    order_input_ref = cluster.store_object(
        ORDER_INPUT_ID,
        {"job": "order-job", "order_id": "order-81801", "marker": ORDER_PAYLOAD},
        producer_task_id="task-order-input-producer",
        lineage_id="lineage-order-input",
        now_ms=400,
        register_ref=True,
        owner_actor_id=ORDER_ACTOR,
    )
    early_read = order_client.call(
        task(
            "task-order-read-input-early",
            method="read_object",
            idempotency_key="idem-order-read-input-early",
            now_ms=450,
            object_refs=(order_input_ref,),
        ),
        450,
    )
    observations["early_object_read_ok"] = early_read.ok

    stale_slot_ref = cluster.store_object(
        SLOT_REUSE_ID,
        SLOT_A_PAYLOAD,
        producer_task_id="task-object-a",
        lineage_id="lineage-slot-a",
        now_ms=500,
        register_ref=True,
        owner_actor_id=ORDER_ACTOR,
    )
    cluster.object_store.add_reference_count(SLOT_REUSE_ID)

    billing_before = run_counter_batch(billing_client, "billing-before", 40, 100, 18)
    observations["billing_before_success"] = sum(result.ok for result in billing_before)

    critical_result = order_client.call(
        task(
            "task-order-charge-81801",
            method="charge",
            args={"amount": 42},
            idempotency_key=CRITICAL_KEY,
            now_ms=950,
        ),
        950,
    )
    observations["critical_charge_ok"] = critical_result.ok
    observations["critical_effect_id"] = critical_result.effect_id

    checkpoint = cluster.create_checkpoint(
        ORDER_ACTOR,
        now_ms=960,
        object_refs=(order_input_ref,),
        checkpoint_id="ckpt-order-81801-g1-final",
        lineage_root="lineage-order-81801",
    )
    cluster.object_store.pin(ORDER_INPUT_ID)
    observations["checkpoint_id"] = checkpoint.checkpoint_id
    observations["checkpoint_seq"] = checkpoint.seq
    observations["checkpoint_state_digest"] = checkpoint.state_digest

    inflight_request = task(
        "task-inflight-11",
        method="increment",
        args={"delta": 1},
        idempotency_key="idem-inflight-11",
        now_ms=980,
    )
    cluster.task_ledger.admit(inflight_request, 980)
    cluster.task_ledger.mark_running("task-inflight-11", 980)

    old_completion_result = TaskResult(
        task_id="task-old-result-7",
        actor_id=ORDER_ACTOR,
        generation=1,
        ok=True,
        value="OLD_GENERATION_RESULT_7",
        completed_at_ms=995,
    )
    old_completion = CompletionEnvelope(
        task_id="task-old-result-7",
        actor_id=ORDER_ACTOR,
        generation=1,
        result=old_completion_result,
        source_node_id="node-a",
        delivered_at_ms=1050,
    )

    recovery_requests = cluster.fail_node("node-a", "NODE_FAILURE", 1000)
    observations["failure_recovery_id"] = recovery_requests[0].recovery_id if recovery_requests else None
    lost_records = [record for record in cluster.task_ledger.records.values() if record.task_id == "task-inflight-11"]
    observations["inflight_status_after_failure"] = lost_records[0].status if lost_records else None

    old_completion_accepted, old_completion_error = cluster.try_deliver_completion(old_completion)
    observations["old_completion_at_1050_accepted"] = old_completion_accepted
    observations["old_completion_at_1050_error"] = old_completion_error

    cluster.reconfigure_placement_group(
        ORDER_PG,
        {ORDER_BUNDLE: "node-c"},
        now_ms=1100,
        reason="PLACEMENT_GROUP_RECONFIG",
    )
    observations["order_pg_generation_after_reconfig"] = cluster.placement.current_group(ORDER_PG).generation

    for pressure_index in range(8):
        cluster.store_object(
            f"obj-pressure-{pressure_index:02d}",
            "P" * 512,
            producer_task_id=f"task-pressure-{pressure_index:02d}",
            lineage_id=f"lineage-pressure-{pressure_index:02d}",
            now_ms=1120 + pressure_index,
        )
    observations["object_store_after_pressure"] = cluster.object_store.stats_dict()

    cluster.object_store.release_reference_count(SLOT_REUSE_ID)
    reclaimed = cluster.object_store.reclaim_unpinned()
    observations["reclaimed_objects"] = reclaimed
    slot_b_ref = cluster.store_object(
        SLOT_REUSE_ID,
        SLOT_B_PAYLOAD,
        producer_task_id="task-billing-object-b",
        lineage_id="lineage-billing-object-b",
        now_ms=1160,
        object_epoch=2,
        register_ref=True,
        owner_actor_id=BILLING_ACTOR,
    )
    observations["slot_b_ref_key"] = slot_b_ref.key()

    stale_ref_direct_error: dict[str, Any] | None = None
    try:
        cluster.object_store.resolve(stale_slot_ref, now_ms=1200)
    except RayRestartError as exc:
        stale_ref_direct_error = exc.to_dict()
    observations["stale_object_direct_error"] = stale_ref_direct_error

    billing_during = run_counter_batch(billing_client, "billing-during", 40, 1100, 20)
    observations["billing_during_success"] = sum(result.ok for result in billing_during)

    recovered = cluster.run_all_recoveries(start_ms=1200)
    recovery = recovered[0] if recovered else None
    observations["recovery"] = recovery.to_dict() if recovery else None
    observations["recovery_elapsed_ms"] = recovery.elapsed_ms if recovery else None
    observations["recovery_status"] = recovery.status if recovery else None
    observations["active_generation_after_recovery"] = cluster.directory.current_generation.get(ORDER_ACTOR)
    observations["active_node_after_recovery"] = cluster.directory.active_instances[ORDER_ACTOR].node_id if ORDER_ACTOR in cluster.directory.active_instances else None

    new_handle = cluster.get_handle(ORDER_ACTOR, 1950)
    observations["new_handle_generation"] = new_handle.generation

    stale_handle_error: dict[str, Any] | None = None
    stale_retry = task(
        "task-order-retry-old-handle",
        method="charge",
        args={"amount": 42},
        idempotency_key=CRITICAL_KEY,
        now_ms=2000,
        handle_generation=old_handle.generation,
    )
    try:
        order_client.call(stale_retry, 2000)
    except RayRestartError as exc:
        stale_handle_error = exc.to_dict()
    observations["stale_handle_error"] = stale_handle_error
    observations["client_rejected_calls"] = list(order_client.rejected_calls)

    order_client.refresh(ORDER_ACTOR, 2050)
    dedup_retry = order_client.call(
        task(
            "task-order-retry-new-handle",
            method="charge",
            args={"amount": 42},
            idempotency_key=CRITICAL_KEY,
            now_ms=2100,
        ),
        2100,
    )
    observations["dedup_retry"] = dedup_retry.to_dict()

    new_charge = order_client.call(
        task(
            "task-order-new-after-recovery",
            method="charge",
            args={"amount": 7},
            idempotency_key="idem-new-81801",
            now_ms=2200,
        ),
        2200,
    )
    observations["new_charge_ok"] = new_charge.ok

    late_completion = CompletionEnvelope(
        task_id="task-old-result-8",
        actor_id=ORDER_ACTOR,
        generation=1,
        result=TaskResult(
            task_id="task-old-result-8",
            actor_id=ORDER_ACTOR,
            generation=1,
            ok=True,
            value="OLD_GENERATION_RESULT_8",
            completed_at_ms=2240,
        ),
        source_node_id="node-a",
        delivered_at_ms=2250,
    )
    late_accepted, late_error = cluster.try_deliver_completion(late_completion)
    observations["late_completion_accepted"] = late_accepted
    observations["late_completion_error"] = late_error

    stale_object_task = order_client.call(
        task(
            "task-order-read-stale-ref",
            method="read_object",
            idempotency_key="idem-read-stale-81801",
            now_ms=2300,
            object_refs=(stale_slot_ref,),
        ),
        2300,
    )
    observations["stale_object_task"] = stale_object_task.to_dict()

    valid_object_task = order_client.call(
        task(
            "task-order-read-checkpoint-object",
            method="read_object",
            idempotency_key="idem-read-order-input-restored",
            now_ms=2400,
            object_refs=(order_input_ref,),
        ),
        2400,
    )
    observations["valid_object_task"] = valid_object_task.to_dict()

    inflight_retry = order_client.call(
        task(
            "task-inflight-11-retry",
            method="increment",
            args={"delta": 1},
            idempotency_key="idem-inflight-11",
            now_ms=2500,
        ),
        2500,
    )
    observations["inflight_retry_ok"] = inflight_retry.ok

    explicit_failure = order_client.call(
        task(
            "task-explicit-permanent-failure",
            method="fail_once",
            args={"message": "permanent validation failure", "retryable": False, "code": "PERMANENT_TASK_FAILURE"},
            idempotency_key="idem-explicit-failure",
            now_ms=2600,
            retry_policy="FAIL",
        ),
        2600,
    )
    observations["explicit_failure_code"] = explicit_failure.error_code

    order_after = run_counter_batch(order_client, "order-after", order_requests, 2700, 10)
    billing_after = run_counter_batch(billing_client, "billing-after", billing_requests - 80, 2000, 20)

    order_instance = cluster.directory.active_instances[ORDER_ACTOR]
    billing_instance = cluster.directory.active_instances[BILLING_ACTOR]
    observations["order_final_state"] = order_instance.checkpoint_state()
    observations["billing_final_state"] = billing_instance.checkpoint_state()
    observations["order_workload_success"] = sum(result.ok for result in order_after)
    observations["billing_total_success"] = (
        sum(result.ok for result in billing_before)
        + sum(result.ok for result in billing_during)
        + sum(result.ok for result in billing_after)
    )
    observations["billing_total_requests"] = billing_requests
    observations["order_requests"] = order_requests
    observations["critical_effect_count_current"] = sum(
        1 for effect_id in order_instance.effects.keys() if effect_id == CRITICAL_EFFECT
    )
    observations["all_effect_ids_current"] = list(order_instance.effects.keys())
    observations["stale_handle_rejection_count"] = cluster.directory.stale_handle_rejections
    observations["stale_completion_rejection_count"] = cluster.directory.stale_completion_rejections
    observations["memory_report"] = cluster.memory_report()

    legacy = run_legacy_incident(seed)
    audit_findings = audit_cluster(cluster)
    run = CanonicalRun(cluster=cluster, legacy=legacy, observations=observations, audit_findings=audit_findings)
    run.violations = collect_canonical_violations(run)
    return run


def collect_canonical_violations(run: CanonicalRun) -> list[dict[str, Any]]:
    observations = run.observations
    violations: list[dict[str, Any]] = []

    def require(condition: bool, code: str, message: str, **details: Any) -> None:
        if not condition:
            _add_violation(violations, code, message, **details)

    require(observations.get("warm_success") == 10, "WARM_WORKLOAD_FAILED", "initial warm workload did not all succeed", value=observations.get("warm_success"))
    require(observations.get("critical_charge_ok") is True, "CRITICAL_CHARGE_FAILED", "critical charge failed")
    require(observations.get("early_object_read_ok") is True, "EARLY_OBJECT_READ_FAILED", "early object read failed")
    require(observations.get("inflight_status_after_failure") == "LOST_IN_FAILURE", "INFLIGHT_NOT_CLASSIFIED", "in-flight task was not marked lost")
    require(observations.get("old_completion_at_1050_accepted") is False, "OLD_COMPLETION_ACCEPTED_DURING_RECOVERY", "old completion entered recovering actor")
    require(observations.get("old_completion_at_1050_error", {}).get("code") == "STALE_COMPLETION_GENERATION", "OLD_COMPLETION_WRONG_ERROR", "old completion did not receive generation fence")
    require(observations.get("order_pg_generation_after_reconfig") == 2, "PG_RECONFIG_NOT_FENCED", "PG did not advance to generation 2")
    require(observations.get("stale_object_direct_error", {}).get("code") == "OBJECT_EPOCH_MISMATCH", "STALE_OBJECT_NOT_REJECTED", "recycled object reference was accepted directly")
    require(observations.get("billing_before_success") == 40, "BILLING_BEFORE_FAILED", "unaffected billing batch before failure failed")
    require(observations.get("billing_during_success") == 40, "BILLING_DURING_FAILED", "unaffected billing batch during recovery failed")
    require(observations.get("recovery_status") == "COMPLETED", "RECOVERY_NOT_COMPLETED", "canonical recovery did not complete", recovery=observations.get("recovery"))
    require((observations.get("recovery_elapsed_ms") or 0) <= 5000, "RECOVERY_DEADLINE", "recovery exceeded 5000ms", elapsed=observations.get("recovery_elapsed_ms"))
    require(observations.get("active_generation_after_recovery") == 2, "WRONG_FINAL_GENERATION", "actor did not activate generation 2", generation=observations.get("active_generation_after_recovery"))
    require(observations.get("active_node_after_recovery") == "node-c", "WRONG_RECOVERY_NODE", "actor did not bind to reconfigured placement node-c", node=observations.get("active_node_after_recovery"))
    require(observations.get("stale_handle_error", {}).get("code") == "STALE_HANDLE_GENERATION", "OLD_HANDLE_ACCEPTED", "old handle was accepted after restart")
    require(observations.get("dedup_retry", {}).get("idempotent_replay") is True, "IDEMPOTENT_RETRY_NOT_DEDUPED", "same logical retry was not deduplicated")
    require(observations.get("dedup_retry", {}).get("effect_id") == CRITICAL_EFFECT, "IDEMPOTENT_RESULT_WRONG_EFFECT", "dedup retry returned wrong effect")
    require(observations.get("new_charge_ok") is True, "NEW_CHARGE_FAILED", "post-recovery new charge failed")
    require(observations.get("late_completion_accepted") is False, "LATE_OLD_COMPLETION_ACCEPTED", "late old-generation completion was accepted after activation")
    stale_task = observations.get("stale_object_task", {})
    require(stale_task.get("ok") is False and stale_task.get("error_code") == "OBJECT_EPOCH_MISMATCH", "NEW_ACTOR_READ_RECYCLED_OBJECT", "new actor accepted recycled object data", result=stale_task)
    valid_task = observations.get("valid_object_task", {})
    require(valid_task.get("ok") is True and ORDER_PAYLOAD in str(valid_task.get("value", {}).get("payload", "")), "CHECKPOINT_OBJECT_DEPENDENCY_INVALID", "restored checkpoint object dependency did not return consistent payload", result=valid_task)
    require(observations.get("inflight_retry_ok") is True, "LOST_TASK_RETRY_FAILED", "explicit retry of lost task failed")
    require(observations.get("explicit_failure_code") == "PERMANENT_TASK_FAILURE", "FAILURE_NOT_EXPLICIT", "permanent task failure was not explicit")
    require(observations.get("order_workload_success") == observations.get("order_requests", 120), "ORDER_WORKLOAD_FAILED", "post-recovery order workload had failures", value=observations.get("order_workload_success"))
    require(observations.get("billing_total_success") == observations.get("billing_total_requests", 180), "UNAFFECTED_JOB_NOT_HEALTHY", "billing job did not complete all requests", success=observations.get("billing_total_success"), total=observations.get("billing_total_requests"))
    require(observations.get("critical_effect_count_current") == 1, "DUPLICATE_EXTERNAL_EFFECT", "critical external effect appears more than once in restored actor", count=observations.get("critical_effect_count_current"))
    require(observations.get("stale_handle_rejection_count") >= 1, "STALE_HANDLE_REJECTION_NOT_COUNTED", "stale handle rejection missing")
    require(observations.get("stale_completion_rejection_count") >= 2, "STALE_COMPLETION_REJECTION_NOT_COUNTED", "at least two stale completions should be rejected")
    require(run.cluster.memory_report()["within_hard_limits"] is True, "MEMORY_LIMIT_EXCEEDED", "canonical memory report exceeded hard limits", report=run.cluster.memory_report())
    require(run.legacy.get("symptom_count", 0) >= 5, "LEGACY_BASELINE_WEAK", "legacy baseline did not reproduce enough symptoms", legacy=run.legacy)
    return violations


def _chaos_limits(rng: random.Random) -> ResourceLimits:
    return ResourceLimits(
        object_store_memory_max_bytes=rng.choice([2048, 4096, 8192]),
        object_store_disk_max_bytes=1_048_576,
    )


def _chaos_stage_durations(rng: random.Random) -> dict[str, int]:
    ranges = {
        "fence": (20, 80),
        "locate_checkpoint": (20, 60),
        "verify_checkpoint": (60, 240),
        "bind_placement": (40, 160),
        "restore_objects": (100, 600),
        "restore_state": (60, 240),
        "activate": (30, 120),
    }
    return {name: rng.randint(low, high) for name, (low, high) in ranges.items()}


def run_chaos_episode(seed: int) -> dict[str, Any]:
    rng = random.Random(seed)
    limits = _chaos_limits(rng)
    cluster = __import__("ray_actor_restart.cluster", fromlist=["RayCluster"]).RayCluster(
        limits, seed=seed, stage_durations=_chaos_stage_durations(rng)
    )
    cluster.register_node("node-a")
    cluster.register_node("node-c")
    cluster.register_node("node-d")
    cluster.register_node("node-billing")
    cluster.create_placement_group(ORDER_PG, {ORDER_BUNDLE: "node-a"}, now_ms=0, job_id="order-job")
    cluster.create_placement_group(BILLING_PG, {BILLING_BUNDLE: "node-billing"}, now_ms=0, job_id="billing-job")
    cluster.create_actor(ORDER_ACTOR, pg_id=ORDER_PG, bundle_id=ORDER_BUNDLE, now_ms=10)
    cluster.create_actor(BILLING_ACTOR, pg_id=BILLING_PG, bundle_id=BILLING_BUNDLE, now_ms=10)
    old_handle = cluster.get_handle(ORDER_ACTOR, 20)
    billing_handle = cluster.get_handle(BILLING_ACTOR, 20)
    client = ClientSimulator(f"client-chaos-{seed}", cluster, old_handle)
    billing_client = ClientSimulator(f"client-billing-{seed}", cluster, billing_handle)

    warm_count = rng.randint(3, 8)
    warm = run_counter_batch(client, f"chaos-warm-{seed}", warm_count, 100, 20)
    object_ref = cluster.store_object(
        f"chaos-object-{seed}",
        {"seed": seed, "marker": f"CHAOS-DATA-{seed}"},
        producer_task_id=f"chaos-producer-{seed}",
        lineage_id=f"lineage-chaos-{seed}",
        now_ms=200,
        register_ref=True,
        owner_actor_id=ORDER_ACTOR,
    )
    read = client.call(
        task(f"chaos-read-{seed}", method="read_object", idempotency_key=f"idem-chaos-read-{seed}", now_ms=260, object_refs=(object_ref,)),
        260,
    )
    checkpoint = cluster.create_checkpoint(
        ORDER_ACTOR,
        now_ms=300,
        object_refs=(object_ref,),
        checkpoint_id=f"ckpt-chaos-{seed}-g1",
        lineage_root=f"lineage-chaos-{seed}",
    )
    cluster.object_store.pin(object_ref.object_id)
    slot_ref = cluster.store_object(
        f"chaos-slot-{seed}",
        f"CHAOS-SLOT-A-{seed}",
        producer_task_id=f"chaos-slot-producer-{seed}",
        lineage_id=f"lineage-chaos-slot-{seed}",
        now_ms=220,
        register_ref=True,
        owner_actor_id=ORDER_ACTOR,
    )
    billing_warm = run_counter_batch(billing_client, f"chaos-billing-warm-{seed}", rng.randint(5, 15), 100, 25)

    failure_at = rng.randint(800, 1400)
    mode = rng.choice(["node", "pg", "both", "object"])
    critical_key = f"idem-chaos-charge-{seed}"
    critical_amount = rng.randint(1, 99)
    critical = client.call(
        task(
            f"chaos-charge-{seed}",
            method="charge",
            args={"amount": critical_amount, "effect_id": f"ext-chaos-{seed}"},
            idempotency_key=critical_key,
            now_ms=failure_at - 80,
        ),
        failure_at - 80,
    )
    cluster.create_checkpoint(
        ORDER_ACTOR,
        now_ms=failure_at - 40,
        object_refs=(object_ref,),
        checkpoint_id=f"ckpt-chaos-{seed}-g1-final",
        lineage_root=f"lineage-chaos-{seed}",
    )

    old_envelope = CompletionEnvelope(
        task_id=f"chaos-old-completion-{seed}",
        actor_id=ORDER_ACTOR,
        generation=1,
        result=TaskResult(f"chaos-old-completion-{seed}", ORDER_ACTOR, 1, True, value=f"OLD-{seed}"),
        source_node_id="node-a",
        delivered_at_ms=failure_at + 50,
    )

    if mode in {"node", "both", "object"}:
        cluster.fail_node("node-a", f"chaos-{mode}-failure", failure_at)
    else:
        cluster.fail_actor_generation(ORDER_ACTOR, "CHAOS_PG_RECONFIG", failure_at)

    cluster.try_deliver_completion(old_envelope)

    if mode in {"pg", "both", "object"}:
        target_node = "node-c" if mode != "object" or rng.random() < 0.5 else "node-d"
        cluster.reconfigure_placement_group(ORDER_PG, {ORDER_BUNDLE: target_node}, now_ms=failure_at + 100, reason="CHAOS_PG_RECONFIG")
        recovery_target_node = target_node
    else:
        cluster.reconfigure_placement_group(ORDER_PG, {ORDER_BUNDLE: "node-c"}, now_ms=failure_at + 100, reason="CHAOS_NODE_RECOVERY")
        recovery_target_node = "node-c"

    if rng.random() < 0.7:
        for index in range(rng.randint(3, 8)):
            cluster.store_object(
                f"chaos-pressure-{seed}-{index}",
                "Q" * rng.randint(256, 768),
                producer_task_id=f"chaos-pressure-producer-{seed}-{index}",
                lineage_id=f"lineage-pressure-{seed}-{index}",
                now_ms=failure_at + 120 + index,
            )
    cluster.object_store.reclaim_unpinned()
    cluster.store_object(
            slot_ref.object_id,
            f"UNRELATED-{seed}-DATA",
            producer_task_id=f"chaos-unrelated-{seed}",
            lineage_id=f"lineage-unrelated-{seed}",
            now_ms=failure_at + 150,
            object_epoch=slot_ref.object_epoch + 1,
        )

    queue_delay = rng.randint(0, 2200)
    recovery_start = failure_at + 200 + queue_delay
    recoveries = cluster.run_all_recoveries(start_ms=recovery_start)
    recovery = recoveries[0] if recoveries else None
    max_recovery = recovery.elapsed_ms if recovery and recovery.elapsed_ms is not None else 10**9

    client.refresh(ORDER_ACTOR, recovery_start + 800)
    stale_call_error = None
    try:
        stale_request = task(
            f"chaos-stale-handle-{seed}",
            method="ping",
            idempotency_key=f"idem-chaos-stale-handle-{seed}",
            now_ms=recovery_start + 900,
            handle_generation=old_handle.generation,
        )
        cluster.submit(old_handle, stale_request, recovery_start + 900)
    except RayRestartError as exc:
        stale_call_error = exc.code

    dedup = client.call(
        task(
            f"chaos-dedup-{seed}",
            method="charge",
            args={"amount": critical_amount, "effect_id": f"ext-chaos-{seed}"},
            idempotency_key=critical_key,
            now_ms=recovery_start + 1000,
        ),
        recovery_start + 1000,
    )
    valid_read = client.call(
        task(
            f"chaos-valid-read-{seed}",
            method="read_object",
            idempotency_key=f"idem-chaos-valid-read-{seed}",
            now_ms=recovery_start + 1100,
            object_refs=(object_ref,),
        ),
        recovery_start + 1100,
    )
    stale_slot_read = client.call(
        task(
            f"chaos-stale-slot-{seed}",
            method="read_object",
            idempotency_key=f"idem-chaos-stale-slot-{seed}",
            now_ms=recovery_start + 1150,
            object_refs=(slot_ref,),
        ),
        recovery_start + 1150,
    )
    billing_after = run_counter_batch(billing_client, f"chaos-billing-after-{seed}", rng.randint(8, 20), recovery_start + 1200, 15)
    order_after = run_counter_batch(client, f"chaos-order-after-{seed}", rng.randint(5, 15), recovery_start + 1500, 12)

    second_cycle = rng.random() < 0.35
    second_recovery = None
    if second_cycle and recovery and recovery.status == "COMPLETED":
        second_checkpoint_at = recovery_start + 1_800
        cluster.create_checkpoint(
            ORDER_ACTOR,
            now_ms=second_checkpoint_at,
            object_refs=(object_ref,),
            checkpoint_id=f"ckpt-chaos-{seed}-g2-before-second",
            lineage_root=f"lineage-chaos-{seed}",
        )
        second_failure_at = recovery_start + 3000 + rng.randint(0, 500)
        cluster.fail_actor_generation(ORDER_ACTOR, "CHAOS_SECOND_RESTART", second_failure_at)
        cluster.reconfigure_placement_group(ORDER_PG, {ORDER_BUNDLE: "node-d"}, now_ms=second_failure_at + 80)
        second_start = second_failure_at + rng.randint(100, 800)
        second_recovery = cluster.run_all_recoveries(start_ms=second_start)[0]
        if second_recovery is not None and second_recovery.elapsed_ms is not None:
            max_recovery = max(max_recovery, int(second_recovery.elapsed_ms))
        client.refresh(ORDER_ACTOR, second_failure_at + 2000)
        client.call(
            task(
                f"chaos-second-after-{seed}",
                method="increment",
                idempotency_key=f"idem-chaos-second-{seed}",
                now_ms=second_failure_at + 2200,
            ),
            second_failure_at + 2200,
        )

    findings = audit_cluster(cluster)
    current = cluster.directory.active_instances.get(ORDER_ACTOR)
    checks = {
        "recovery_completed": recovery is not None and recovery.status == "COMPLETED",
        "recovery_within_deadline": max_recovery <= limits.recovery_deadline_ms,
        "final_generation_expected": (second_recovery.target_generation if second_cycle and second_recovery else 2) == cluster.directory.current_generation.get(ORDER_ACTOR),
        "final_node_expected": (
            "node-d"
            if second_cycle and second_recovery and second_recovery.status == "COMPLETED"
            else recovery_target_node
        ) == (current.node_id if current else None),
        "stale_handle_rejected": stale_call_error == "STALE_HANDLE_GENERATION",
        "dedup_replayed": dedup.idempotent_replay and dedup.ok,
        "valid_object_read": valid_read.ok and f"CHAOS-DATA-{seed}" in str(valid_read.value),
        "stale_slot_rejected": (not stale_slot_read.ok and stale_slot_read.error_code == "OBJECT_EPOCH_MISMATCH"),
        "billing_all_ok": all(result.ok for result in billing_warm + billing_after),
        "order_after_all_ok": all(result.ok for result in order_after),
        "audit_clean": not findings,
        "memory_within_limits": cluster.memory_report()["within_hard_limits"],
    }
    passed = all(checks.values())
    return {
        "seed": seed,
        "mode": mode,
        "passed": passed,
        "checks": checks,
        "findings": findings,
        "recovery_elapsed_ms": max_recovery,
        "second_cycle": second_cycle,
        "final_generation": cluster.directory.current_generation.get(ORDER_ACTOR),
        "final_node": current.node_id if current else None,
        "stale_completion_rejections": cluster.directory.stale_completion_rejections,
        "memory": cluster.memory_report(),
    }


def run_chaos_suite(*, episodes: int = 48, seed_base: int = 81801) -> dict[str, Any]:
    episode_results = [run_chaos_episode(seed_base + index) for index in range(episodes)]
    failures = [episode for episode in episode_results if not episode["passed"]]
    max_recovery = max(int(episode["recovery_elapsed_ms"]) for episode in episode_results)
    return {
        "episodes": episodes,
        "passed": len(episode_results) - len(failures),
        "failed": len(failures),
        "max_recovery_ms": max_recovery,
        "all_passed": not failures,
        "failures": [{"seed": item["seed"], "mode": item["mode"], "checks": item["checks"], "findings": item["findings"][:5]} for item in failures],
        "episode_summaries": [
            {
                "seed": item["seed"],
                "mode": item["mode"],
                "passed": item["passed"],
                "recovery_elapsed_ms": item["recovery_elapsed_ms"],
                "final_generation": item["final_generation"],
                "final_node": item["final_node"],
                "second_cycle": item["second_cycle"],
            }
            for item in episode_results
        ],
    }
