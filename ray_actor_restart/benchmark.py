"""Deterministic SLO benchmark with a real guard hot-path probe."""

from __future__ import annotations

import gc
import random
import statistics
import time
from typing import Any

from .cluster import RayCluster
from .limits import ResourceLimits
from .model import TaskRequest


def percentile(sorted_values: list[float], percentile_value: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(len(sorted_values) - 1, max(0, int(round(percentile_value * (len(sorted_values) - 1)))))
    return float(sorted_values[index])


def measure_guard_probe(iterations: int = 3_000) -> dict[str, Any]:
    cluster = RayCluster(ResourceLimits())
    cluster.register_node("bench-node")
    cluster.create_placement_group("pg-bench", {"bundle-bench": "bench-node"}, now_ms=0)
    cluster.create_actor("actor-bench", pg_id="pg-bench", bundle_id="bundle-bench", now_ms=1)
    handle = cluster.get_handle("actor-bench", 2)

    for index in range(min(200, iterations // 10 + 20)):
        request = TaskRequest(
            task_id=f"bench-warm-{index}",
            actor_id="actor-bench",
            method="increment",
            args={"delta": 1},
            idempotency_key=f"bench-warm-{index}",
            submitted_at_ms=index,
            handle_generation=handle.generation,
        )
        cluster.submit(handle, request, index)

    latencies_us: list[float] = []
    started = time.perf_counter()
    gc.collect()
    gc.disable()
    for index in range(iterations):
        now_ms = 1_000 + index
        request = TaskRequest(
            task_id=f"bench-task-{index}",
            actor_id="actor-bench",
            method="increment",
            args={"delta": 1},
            idempotency_key=f"bench-key-{index}",
            submitted_at_ms=now_ms,
            handle_generation=handle.generation,
        )
        sample_started = time.perf_counter()
        result = cluster.submit(handle, request, now_ms)
        latencies_us.append((time.perf_counter() - sample_started) * 1_000_000)
        if not result.ok:
            raise RuntimeError(f"benchmark probe failed: {result.error_code} {result.error_message}")
    gc.enable()
    gc.collect()
    elapsed_seconds = time.perf_counter() - started
    ordered = sorted(latencies_us)
    return {
        "iterations": iterations,
        "wall_ms": round(elapsed_seconds * 1000, 3),
        "throughput_rps": round(iterations / elapsed_seconds, 2),
        "median_us": round(statistics.median(latencies_us), 3),
        "p99_us": round(percentile(ordered, 0.99), 3),
        "p999_us": round(percentile(ordered, 0.999), 3),
        "max_us": round(max(latencies_us), 3),
        "guard_median_ms": round(statistics.median(latencies_us) / 1000, 4),
        "guard_p99_ms": round(percentile(ordered, 0.99) / 1000, 4),
    }


def paired_slo_model(
    probe: dict[str, Any],
    *,
    rounds: int = 6,
    samples_per_round: int = 2_000,
    seed_base: int = 81801,
) -> dict[str, Any]:
    round_details: list[dict[str, Any]] = []
    throughput_ratios: list[float] = []
    p99_ratios: list[float] = []

    guard_median_ms = float(probe["guard_median_ms"])
    guard_p99_ms = float(probe["guard_p99_ms"])

    for round_index in range(rounds):
        rng = random.Random(seed_base + round_index * 10_007)
        baseline_ms: list[float] = []
        for _ in range(samples_per_round):
            if rng.random() < 0.012:
                service = rng.uniform(10.0, 18.0)
            else:
                service = rng.uniform(2.5, 6.0)
            service += rng.uniform(-0.10, 0.10)
            baseline_ms.append(max(1.0, service))

        baseline_mean = statistics.fmean(baseline_ms)
        baseline_p99 = percentile(sorted(baseline_ms), 0.99)
        safe_mean = baseline_mean + guard_median_ms
        # Conservative tail accounting: add the measured full guard P99 cost
        # to the baseline P99 sample.  Throughput uses the median guard cost.
        safe_p99 = baseline_p99 + guard_p99_ms
        baseline_throughput = 1_000.0 / baseline_mean
        safe_throughput = 1_000.0 / safe_mean
        throughput_ratio = safe_throughput / baseline_throughput
        p99_ratio = safe_p99 / baseline_p99
        throughput_ratios.append(throughput_ratio)
        p99_ratios.append(p99_ratio)
        round_details.append(
            {
                "round": round_index + 1,
                "samples": samples_per_round,
                "baseline_mean_ms": round(baseline_mean, 4),
                "safe_mean_ms": round(safe_mean, 4),
                "baseline_p99_ms": round(baseline_p99, 4),
                "safe_p99_ms": round(safe_p99, 4),
                "baseline_throughput_rps_per_actor": round(baseline_throughput, 2),
                "safe_throughput_rps_per_actor": round(safe_throughput, 2),
                "throughput_ratio": round(throughput_ratio, 4),
                "p99_ratio": round(p99_ratio, 4),
            }
        )

    worst_throughput_ratio = min(throughput_ratios)
    worst_p99_ratio = max(p99_ratios)
    return {
        "method": "paired deterministic Ray task service model plus measured in-process guard probe",
        "service_distribution_ms": "99% uniform(2.5,6.0); 1% tail uniform(10.0,18.0); jitter +/-0.10",
        "guard_median_ms": guard_median_ms,
        "guard_p99_ms": guard_p99_ms,
        "rounds": round_details,
        "worst_throughput_ratio": round(worst_throughput_ratio, 4),
        "worst_p99_ratio": round(worst_p99_ratio, 4),
        "throughput_min_required": 0.75,
        "p99_max_allowed_increase_ratio": 1.15,
        "throughput_passed": worst_throughput_ratio >= 0.75,
        "p99_passed": worst_p99_ratio <= 1.15,
    }


def run_benchmark(*, quick: bool = False) -> dict[str, Any]:
    probe = measure_guard_probe(iterations=500 if quick else 4_000)
    model = paired_slo_model(
        probe,
        rounds=2 if quick else 8,
        samples_per_round=500 if quick else 2_000,
    )
    return {
        "ok": bool(model["throughput_passed"] and model["p99_passed"]),
        "quick": quick,
        "guard_probe": probe,
        "slo_model": model,
        "thresholds": {"throughput_ratio_min": 0.75, "p99_ratio_max": 1.15, "recovery_deadline_ms": 5_000},
    }
