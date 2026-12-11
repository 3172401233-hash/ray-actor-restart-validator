import json
import tempfile
import unittest
from pathlib import Path

from ray_actor_restart.benchmark import run_benchmark
from ray_actor_restart.checks import memory_cap_probe
from ray_actor_restart.cli import main
from ray_actor_restart.errors import CheckpointError, ObjectRefError, StaleHandleError
from ray_actor_restart.limits import ResourceLimits
from ray_actor_restart.model import CompletionEnvelope, TaskResult, TaskRequest
from ray_actor_restart.scenario import run_canonical, run_chaos_suite


def make_task(task_id: str, *, key: str = "idem-test", method: str = "ping", args: dict | None = None, generation: int = 1) -> TaskRequest:
    return TaskRequest(
        task_id=task_id,
        actor_id="actor-test",
        method=method,
        args=args or {},
        idempotency_key=key,
        submitted_at_ms=100,
        handle_generation=generation,
    )


class CoreSemanticsTests(unittest.TestCase):
    def test_canonical_timeline_has_zero_violations(self) -> None:
        run = run_canonical()
        self.assertTrue(run.ok, msg=json.dumps(run.violations, ensure_ascii=False, default=str))
        obs = run.observations
        self.assertEqual(obs["recovery_status"], "COMPLETED")
        self.assertLessEqual(obs["recovery_elapsed_ms"], 5_000)
        self.assertEqual(obs["active_generation_after_recovery"], 2)
        self.assertEqual(obs["critical_effect_count_current"], 1)
        self.assertEqual(obs["billing_total_success"], 180)
        self.assertFalse(obs["old_completion_at_1050_accepted"])
        self.assertFalse(obs["late_completion_accepted"])

    def test_chaos_campaign_small(self) -> None:
        result = run_chaos_suite(episodes=8)
        self.assertTrue(result["all_passed"], msg=json.dumps(result["failures"], default=str))
        self.assertLessEqual(result["max_recovery_ms"], 5_000)

    def test_memory_cap_probe_passes(self) -> None:
        probe = memory_cap_probe()
        self.assertTrue(probe["ok"], msg=json.dumps(probe["checks"], default=str))

    def test_quick_benchmark_meets_slo_gates(self) -> None:
        benchmark = run_benchmark(quick=True)
        self.assertTrue(benchmark["ok"], msg=json.dumps(benchmark["slo_model"], default=str))
        self.assertGreaterEqual(benchmark["slo_model"]["worst_throughput_ratio"], 0.75)
        self.assertLessEqual(benchmark["slo_model"]["worst_p99_ratio"], 1.15)

    def test_checkpoint_digest_corruption_is_rejected(self) -> None:
        from ray_actor_restart.cluster import RayCluster

        cluster = RayCluster(ResourceLimits())
        cluster.register_node("node-a")
        cluster.create_placement_group("pg", {"b": "node-a"}, now_ms=0)
        cluster.create_actor("actor-test", pg_id="pg", bundle_id="b", now_ms=1)
        handle = cluster.get_handle("actor-test", 2)
        result = cluster.submit(handle, make_task("t1"), 10)
        self.assertTrue(result.ok)
        checkpoint = cluster.create_checkpoint("actor-test", now_ms=20, checkpoint_id="ckpt-test")
        checkpoint.state["processed"] += 1
        with self.assertRaises(CheckpointError):
            cluster.checkpoints.require_valid(checkpoint)

    def test_recycled_object_reference_fails_closed(self) -> None:
        from ray_actor_restart.objects import ObjectStore

        store = ObjectStore(ResourceLimits())
        ref_a = store.put_object("slot", "DATA-A", producer_task_id="task-a", lineage_id="lineage-a", now_ms=0)
        store.delete_object("slot", force=True)
        store.put_object("slot", "DATA-B", producer_task_id="task-b", lineage_id="lineage-b", now_ms=1, object_epoch=ref_a.object_epoch + 1)
        with self.assertRaises(ObjectRefError) as context:
            store.resolve(ref_a, now_ms=2)
        self.assertEqual(context.exception.code, "OBJECT_EPOCH_MISMATCH")

    def test_stale_handle_and_completion_are_fenced(self) -> None:
        run = run_canonical()
        cluster = run.cluster
        old_handle = next(handle for handle in cluster.directory.handles.values() if handle.generation == 1)
        with self.assertRaises(StaleHandleError):
            cluster.directory.validate_handle(old_handle)
        envelope = CompletionEnvelope(
            task_id="late-old",
            actor_id="actor-order-81801",
            generation=1,
            result=TaskResult("late-old", "actor-order-81801", 1, True, value="old"),
            source_node_id="node-a",
            delivered_at_ms=9_999,
        )
        accepted, error = cluster.try_deliver_completion(envelope)
        self.assertFalse(accepted)
        self.assertEqual(error["code"], "STALE_COMPLETION_GENERATION")

    def test_cli_quick_writes_report_and_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            summary = Path(tmp) / "summary.json"
            exit_code = main(["--quick", "--output", str(output), "--summary", str(summary)])
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertEqual(len(report["checks"]), 17)
            self.assertTrue(summary.exists())


if __name__ == "__main__":
    unittest.main()
