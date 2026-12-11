"""Active probes proving the four required memory classes have hard caps."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedMap, BoundedQueue
from .errors import CapacityExceeded
from .limits import ResourceLimits
from .model import ObjectRef
from .objects import ObjectRefRegistry, ObjectStore
from .recovery import RecoveryCoordinator


def _check(checks: list[dict[str, Any]], name: str, passed: bool, detail: dict[str, Any]) -> None:
    checks.append({"name": name, "passed": bool(passed), "detail": detail})


def memory_cap_probe() -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    actor_map = BoundedMap("probe_actor_records", max_entries=2, max_bytes=8_192, entry_overhead=64)
    for index in range(3):
        actor_map.put(f"actor-{index}", {"actor_id": f"actor-{index}", "generation": index + 1, "payload": "x" * 32})
    actor_stats = actor_map.stats_dict()
    _check(
        checks,
        "actor_records_entry_and_byte_cap",
        actor_stats["entries"] <= 2 and actor_stats["used_bytes"] <= 8_192 and actor_stats["evictions"] >= 1,
        actor_stats,
    )

    oversized = BoundedMap("probe_oversized_actor", max_entries=4, max_bytes=256, entry_overhead=0)
    oversized_error = None
    try:
        oversized.put("big", {"data": "y" * 1024})
    except CapacityExceeded as exc:
        oversized_error = exc.to_dict()
    _check(
        checks,
        "actor_single_entry_byte_rejection",
        oversized_error is not None and oversized_error["code"] == "CAPACITY_EXCEEDED",
        {"error": oversized_error, "stats": oversized.stats_dict()},
    )

    task_limits = ResourceLimits(task_records_max_entries=2, task_records_max_bytes=4_096)
    task_map = BoundedMap("probe_task_records", task_limits.task_records_max_entries, task_limits.task_records_max_bytes, entry_overhead=64)
    for index in range(4):
        task_map.put(f"task-{index}", {"task_id": f"task-{index}", "status": "SUCCEEDED", "result": {"value": index}})
    task_stats = task_map.stats_dict()
    _check(
        checks,
        "task_records_entry_and_byte_cap",
        task_stats["entries"] <= 2 and task_stats["used_bytes"] <= 4_096 and task_stats["evictions"] >= 1,
        task_stats,
    )

    ref_limits = ResourceLimits(object_refs_max_entries=2, object_refs_max_bytes=2_048)
    ref_registry = ObjectRefRegistry(ref_limits)
    for index in range(4):
        ref = ObjectRef(
            object_id=f"obj-{index}",
            object_epoch=1,
            digest=f"digest-{index}" * 8,
            producer_task_id=f"task-{index}",
            lineage_id=f"lineage-{index}",
            size_bytes=16,
        )
        ref_registry.register(ref, "actor-probe", f"task-{index}", now_ms=index)
    ref_stats = ref_registry.stats_dict()
    _check(
        checks,
        "object_reference_entry_and_byte_cap",
        ref_stats["entries"] <= 2 and ref_stats["used_bytes"] <= 2_048 and ref_stats["evictions"] >= 1,
        ref_stats,
    )

    recovery_limits = ResourceLimits(recovery_queue_max_entries=2, recovery_queue_max_bytes=16_384)
    coordinator = RecoveryCoordinator(recovery_limits)
    enqueue_errors: list[dict[str, Any]] = []
    for index in range(3):
        try:
            coordinator.enqueue(f"actor-probe-{index}", 1, "probe", now_ms=index * 10)
        except CapacityExceeded as exc:
            enqueue_errors.append(exc.to_dict())
    queue_stats = coordinator.stats_dict()
    _check(
        checks,
        "recovery_queue_hard_backpressure",
        len(enqueue_errors) == 1
        and queue_stats["entries"] <= 2
        and queue_stats["used_bytes"] <= 16_384
        and queue_stats["rejections"] >= 1,
        {"errors": enqueue_errors, "stats": queue_stats},
    )

    queue_byte = BoundedQueue("probe_recovery_bytes", max_entries=8, max_bytes=512, entry_overhead=0)
    byte_error = None
    try:
        queue_byte.push({"stage": "restore", "detail": "z" * 1024})
    except CapacityExceeded as exc:
        byte_error = exc.to_dict()
    _check(
        checks,
        "recovery_queue_single_item_byte_cap",
        byte_error is not None and byte_error["code"] == "CAPACITY_EXCEEDED",
        {"error": byte_error, "stats": queue_byte.stats_dict()},
    )

    store_limits = ResourceLimits(
        object_store_memory_max_bytes=1_024,
        object_store_disk_max_bytes=4_096,
        object_store_max_entries=32,
    )
    store = ObjectStore(store_limits)
    for index in range(5):
        store.put_object(f"spill-{index}", "Q" * 400, producer_task_id=f"p-{index}", lineage_id=f"l-{index}", now_ms=index)
    store_stats = store.stats_dict()
    _check(
        checks,
        "object_store_spill_keeps_memory_ceiling",
        store_stats["memory_bytes"] <= 1_024 and store_stats["disk_bytes"] <= 4_096 and store_stats["spill_operations"] >= 1,
        store_stats,
    )

    disk_limits = ResourceLimits(object_store_memory_max_bytes=256, object_store_disk_max_bytes=512)
    disk_store = ObjectStore(disk_limits)
    disk_store.put_object("large-1", b"x" * 300, producer_task_id="p1", lineage_id="l1", now_ms=0)
    disk_error = None
    try:
        disk_store.put_object("large-2", b"y" * 300, producer_task_id="p2", lineage_id="l2", now_ms=1)
    except CapacityExceeded as exc:
        disk_error = exc.to_dict()
    disk_stats = disk_store.stats_dict()
    _check(
        checks,
        "object_store_disk_hard_cap",
        disk_error is not None and disk_error["code"] == "CAPACITY_EXCEEDED" and disk_stats["disk_bytes"] <= 512,
        {"error": disk_error, "stats": disk_stats},
    )

    return {"ok": all(check["passed"] for check in checks), "checks": checks}
