"""Hard resource limits shared by the deterministic validator."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ResourceLimits:
    """Entry and serialized-byte ceilings for every hot-path registry.

    The byte counts are explicit accounting rather than process RSS.  They make
    capacity failures reproducible and testable in a standard-library model.
    """

    actor_records_max_entries: int = 128
    actor_records_max_bytes: int = 262_144
    handles_max_entries: int = 256
    handles_max_bytes: int = 131_072
    task_records_max_entries: int = 4_096
    task_records_max_bytes: int = 2_097_152
    object_refs_max_entries: int = 1_024
    object_refs_max_bytes: int = 262_144
    object_store_max_entries: int = 1_024
    recovery_queue_max_entries: int = 128
    recovery_queue_max_bytes: int = 65_536
    actor_idempotency_max_entries: int = 1_024
    actor_idempotency_max_bytes: int = 524_288
    lineage_max_entries: int = 8_192
    lineage_max_bytes: int = 2_097_152
    checkpoints_max_entries: int = 64
    checkpoints_max_bytes: int = 4_194_304
    object_store_memory_max_bytes: int = 524_288
    object_store_disk_max_bytes: int = 8_388_608
    external_effects_max_entries: int = 4_096
    external_effects_max_bytes: int = 1_048_576
    recovery_deadline_ms: int = 5_000
    throughput_ratio_min: float = 0.75
    p99_ratio_max: float = 1.15

    def without(self, **overrides: object) -> "ResourceLimits":
        from dataclasses import replace

        return replace(self, **overrides)  # type: ignore[arg-type]


DEFAULT_LIMITS = ResourceLimits()
