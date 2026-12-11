"""Acceptance gates and JSON report generation."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .benchmark import run_benchmark
from .checks import memory_cap_probe
from .scenario import run_canonical, run_chaos_suite


REPORT_PATH = "artifacts/ray-actor-restart-report.json"
SUMMARY_PATH = "artifacts/acceptance-summary.json"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _check(
    checks: list[dict[str, Any]],
    check_id: str,
    name: str,
    passed: bool,
    *,
    observed: Any = None,
    threshold: Any = None,
    details: dict[str, Any] | None = None,
) -> None:
    checks.append(
        {
            "id": check_id,
            "name": name,
            "passed": bool(passed),
            "observed": observed,
            "threshold": threshold,
            "details": details or {},
        }
    )


def build_checks(
    canonical: Any,
    chaos: dict[str, Any],
    memory: dict[str, Any],
    benchmark: dict[str, Any],
) -> list[dict[str, Any]]:
    obs = canonical.observations
    checks: list[dict[str, Any]] = []
    cluster = canonical.cluster

    checkpoint_errors: list[dict[str, str]] = []
    for checkpoint in cluster.checkpoints.checkpoints.values():
        for error in cluster.checkpoints.verify(checkpoint):
            checkpoint_errors.append({"checkpoint_id": checkpoint.checkpoint_id, "error": error})

    _check(
        checks,
        "canonical_incident",
        "Canonical node failure, PG reconfiguration and object spill timeline is safe",
        canonical.ok,
        observed={"violations": len(canonical.violations), "audit_findings": len(canonical.audit_findings)},
        threshold=0,
        details={"violations": canonical.violations, "audit_findings": canonical.audit_findings},
    )
    _check(
        checks,
        "independent_audit_clean",
        "Independent invariant monitor finds no generation or placement violation",
        not canonical.audit_findings,
        observed=canonical.audit_findings,
        threshold=[],
    )
    _check(
        checks,
        "one_active_generation",
        "Actor ID has exactly one active generation after reconstruction",
        obs.get("active_generation_after_recovery") == 2
        and len(cluster.directory.active_instances) >= 2
        and all(
            sum(1 for record in cluster.directory.records.values() if record.actor_id == actor_id and record.status == "ACTIVE") == 1
            for actor_id in cluster.directory.current_generation
        ),
        observed={
            "order_generation": obs.get("active_generation_after_recovery"),
            "active_actors": list(cluster.directory.active_instances),
        },
        threshold="one ACTIVE record per actor",
    )
    _check(
        checks,
        "recovery_deadline_5s",
        "Canonical recovery converges within five seconds",
        (obs.get("recovery_elapsed_ms") or 10**9) <= 5_000 and obs.get("recovery_status") == "COMPLETED",
        observed=obs.get("recovery_elapsed_ms"),
        threshold="<= 5000 ms",
        details={"recovery": obs.get("recovery")},
    )
    _check(
        checks,
        "stale_handle_fenced",
        "Old actor handle is rejected and cannot commit to the new generation",
        obs.get("stale_handle_error", {}).get("code") == "STALE_HANDLE_GENERATION"
        and obs.get("stale_handle_rejection_count", 0) >= 1,
        observed=obs.get("stale_handle_error"),
        threshold="STALE_HANDLE_GENERATION",
    )
    _check(
        checks,
        "stale_completion_fenced",
        "Old task completions cannot be delivered to the new actor generation",
        obs.get("old_completion_at_1050_accepted") is False
        and obs.get("late_completion_accepted") is False
        and obs.get("stale_completion_rejection_count", 0) >= 2,
        observed={
            "early_error": obs.get("old_completion_at_1050_error"),
            "late_error": obs.get("late_completion_error"),
            "rejection_count": obs.get("stale_completion_rejection_count"),
        },
        threshold=">=2 rejections",
    )
    _check(
        checks,
        "exactly_once_external_effect",
        "Retried acknowledged charge is deduplicated and produces one external effect",
        obs.get("critical_effect_count_current") == 1
        and obs.get("dedup_retry", {}).get("idempotent_replay") is True
        and obs.get("dedup_retry", {}).get("effect_id") == "ext-idem-charge-81801",
        observed={
            "effect_count": obs.get("critical_effect_count_current"),
            "dedup": obs.get("dedup_retry"),
            "effects": obs.get("all_effect_ids_current"),
        },
        threshold="one effect",
    )
    _check(
        checks,
        "object_lineage_and_checkpoint_binding",
        "Recycled object reference fails closed; checkpoint object closure returns correct data",
        obs.get("stale_object_task", {}).get("error_code") == "OBJECT_EPOCH_MISMATCH"
        and obs.get("valid_object_task", {}).get("ok") is True
        and "ORDER-PAYLOAD-81801" in str(obs.get("valid_object_task", {}).get("value", {}).get("payload", "")),
        observed={
            "stale_task": obs.get("stale_object_task"),
            "valid_task": obs.get("valid_object_task"),
            "direct_error": obs.get("stale_object_direct_error"),
        },
        threshold="mismatch rejected; exact checkpoint digest read",
    )
    _check(
        checks,
        "explicit_task_retry_or_failure",
        "Lost in-flight task is marked lost, explicitly retried, and permanent failure is explicit",
        obs.get("inflight_status_after_failure") == "LOST_IN_FAILURE"
        and obs.get("inflight_retry_ok") is True
        and obs.get("explicit_failure_code") == "PERMANENT_TASK_FAILURE",
        observed={
            "inflight_status": obs.get("inflight_status_after_failure"),
            "inflight_retry_ok": obs.get("inflight_retry_ok"),
            "explicit_failure_code": obs.get("explicit_failure_code"),
        },
        threshold="LOST -> retry success; permanent failure returned",
    )
    _check(
        checks,
        "checkpoint_consistency",
        "All checkpoint state and object-closure digests verify",
        not checkpoint_errors,
        observed=checkpoint_errors,
        threshold=[],
    )
    _check(
        checks,
        "placement_group_reconfiguration",
        "Recovery binds to monotonic PG generation 2 on replacement node-c",
        obs.get("order_pg_generation_after_reconfig") == 2
        and obs.get("active_node_after_recovery") == "node-c",
        observed={
            "pg_generation": obs.get("order_pg_generation_after_reconfig"),
            "node": obs.get("active_node_after_recovery"),
        },
        threshold="pg=2, node=node-c",
    )
    _check(
        checks,
        "unaffected_jobs_continue",
        "Independent billing job completes all 180 requests during and after the incident",
        obs.get("billing_total_success") == 180 and obs.get("billing_total_requests") == 180,
        observed={"success": obs.get("billing_total_success"), "total": obs.get("billing_total_requests")},
        threshold=180,
    )
    _check(
        checks,
        "chaos_campaign",
        "Seeded node/PG/object/reuse/second-restart chaos episodes all remain safe",
        chaos["all_passed"] and chaos["max_recovery_ms"] <= 5_000,
        observed={"passed": chaos["passed"], "episodes": chaos["episodes"], "max_recovery_ms": chaos["max_recovery_ms"]},
        threshold="100% passed; max <= 5000 ms",
        details={"failures": chaos["failures"]},
    )
    _check(
        checks,
        "memory_hard_caps",
        "Actor, tasks, object references and recovery queue have active entry/byte cap probes",
        memory["ok"] and canonical.cluster.memory_report()["within_hard_limits"],
        observed={"probe_ok": memory["ok"], "canonical_within_limits": canonical.cluster.memory_report()["within_hard_limits"]},
        threshold="all probes and canonical high-water marks within limits",
        details={"probe_checks": memory["checks"], "canonical_memory": canonical.cluster.memory_report()},
    )
    slo_model = benchmark["slo_model"]
    _check(
        checks,
        "throughput_slo_75pct",
        "Normal actor throughput stays at or above 75% of baseline",
        slo_model["throughput_passed"],
        observed=slo_model["worst_throughput_ratio"],
        threshold=">= 0.75",
        details={"guard_probe": benchmark["guard_probe"], "rounds": slo_model["rounds"]},
    )
    _check(
        checks,
        "p99_slo_15pct",
        "P99 latency increase stays at or below 15%",
        slo_model["p99_passed"],
        observed=slo_model["worst_p99_ratio"],
        threshold="<= 1.15",
        details={"guard_probe": benchmark["guard_probe"], "rounds": slo_model["rounds"]},
    )
    _check(
        checks,
        "legacy_baseline_reproduces_incident",
        "Unfenced baseline stably reproduces the target failure classes",
        canonical.legacy.get("symptom_count", 0) >= 5,
        observed=[item["code"] for item in canonical.legacy.get("symptoms", [])],
        threshold=">=5 symptoms",
        details=canonical.legacy,
    )
    return checks


def run_acceptance(
    *,
    quick: bool = False,
    output_path: str | Path = REPORT_PATH,
    summary_path: str | Path = SUMMARY_PATH,
    write: bool = True,
) -> dict[str, Any]:
    started_at = utc_now()
    canonical = run_canonical()
    chaos = run_chaos_suite(episodes=12 if quick else 64)
    memory = memory_cap_probe()
    benchmark = run_benchmark(quick=quick)
    checks = build_checks(canonical, chaos, memory, benchmark)
    passed = all(check["passed"] for check in checks)
    report = {
        "passed": passed,
        "generated_at_utc": utc_now(),
        "started_at_utc": started_at,
        "quick": quick,
        "task_uid": "81801",
        "repository": "ray-actor-restart-validator",
        "requirements": {
            "recovery_deadline_ms": 5_000,
            "throughput_ratio_min": 0.75,
            "p99_ratio_max": 1.15,
        },
        "checks": checks,
        "canonical": canonical.report(),
        "chaos": chaos,
        "memory_probe": memory,
        "benchmark": benchmark,
    }
    if write:
        output = Path(output_path)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")
        summary = Path(summary_path)
        summary.parent.mkdir(parents=True, exist_ok=True)
        summary.write_text(
            json.dumps(
                {
                    "passed": passed,
                    "generated_at_utc": report["generated_at_utc"],
                    "quick": quick,
                    "check_count": len(checks),
                    "passed_checks": sum(1 for check in checks if check["passed"]),
                    "failed_checks": [check["id"] for check in checks if not check["passed"]],
                    "report_path": str(output),
                    "max_recovery_ms": chaos["max_recovery_ms"],
                    "worst_throughput_ratio": benchmark["slo_model"]["worst_throughput_ratio"],
                    "worst_p99_ratio": benchmark["slo_model"]["worst_p99_ratio"],
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Ray actor restart safety acceptance gates")
    parser.add_argument("--quick", action="store_true", help="smaller chaos and benchmark campaign")
    parser.add_argument("--output", default=REPORT_PATH, help="JSON report path")
    parser.add_argument("--summary", default=SUMMARY_PATH, help="JSON summary path")
    parser.add_argument("--no-write", action="store_true", help="print result without writing reports")
    args = parser.parse_args(argv)

    report = run_acceptance(
        quick=args.quick,
        output_path=args.output,
        summary_path=args.summary,
        write=not args.no_write,
    )
    print(f"Ray actor restart acceptance: {'PASS' if report['passed'] else 'FAIL'}")
    for check in report["checks"]:
        status = "PASS" if check["passed"] else "FAIL"
        observed = check["observed"]
        if isinstance(observed, (dict, list)):
            observed_text = json.dumps(observed, ensure_ascii=False, default=str)
            if len(observed_text) > 160:
                observed_text = observed_text[:157] + "..."
        else:
            observed_text = str(observed)
        print(f"  [{status}] {check['id']}: {check['name']} (observed={observed_text})")
    if not args.no_write:
        print(f"Report: {args.output}")
        print(f"Summary: {args.summary}")
    return 0 if report["passed"] else 1
