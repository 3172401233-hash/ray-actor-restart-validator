"""Bounded object store, capability references and spill/recycle semantics."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedMap
from .errors import CapacityExceeded, ObjectRefError
from .hashing import canonical_bytes, digest_bytes
from .limits import ResourceLimits
from .model import OBJECT_MEMORY, OBJECT_SPILLED, ObjectRef


@dataclass
class ObjectEntry:
    object_id: str
    object_epoch: int
    payload: bytes
    digest: str
    producer_task_id: str
    lineage_id: str
    created_at_ms: int
    state: str = OBJECT_MEMORY
    ref_count: int = 0
    pinned: bool = False
    spill_path: str | None = None
    last_accessed_ms: int = 0
    spill_count: int = 0

    @property
    def size_bytes(self) -> int:
        return len(self.payload)

    def to_dict(self) -> dict[str, Any]:
        return {
            "object_id": self.object_id,
            "object_epoch": self.object_epoch,
            "digest": self.digest,
            "producer_task_id": self.producer_task_id,
            "lineage_id": self.lineage_id,
            "created_at_ms": self.created_at_ms,
            "state": self.state,
            "ref_count": self.ref_count,
            "pinned": self.pinned,
            "spill_path": self.spill_path,
            "size_bytes": self.size_bytes,
            "spill_count": self.spill_count,
        }


@dataclass
class ObjectReferenceRecord:
    ref: ObjectRef
    owner_actor_id: str
    task_id: str
    created_at_ms: int
    active: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "ref": self.ref.to_dict(),
            "owner_actor_id": self.owner_actor_id,
            "task_id": self.task_id,
            "created_at_ms": self.created_at_ms,
            "active": self.active,
        }


class ObjectRefRegistry:
    """Bounded registry of issued object references."""

    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self._records = BoundedMap(
            "object_references",
            limits.object_refs_max_entries,
            limits.object_refs_max_bytes,
            entry_overhead=128,
        )

    def register(self, ref: ObjectRef, owner_actor_id: str, task_id: str, now_ms: int) -> ObjectReferenceRecord:
        record = ObjectReferenceRecord(ref, owner_actor_id, task_id, now_ms)
        self._records.put(ref.key(), record)
        return record

    def release(self, ref: ObjectRef) -> bool:
        record = self._records.pop(ref.key())
        return record is not None

    def get(self, ref: ObjectRef) -> ObjectReferenceRecord | None:
        return self._records.peek(ref.key())

    def stats_dict(self) -> dict[str, Any]:
        return self._records.stats_dict()

    def __len__(self) -> int:
        return len(self._records)


class ObjectStore:
    """In-process object store with memory/disk ceilings and deterministic spill."""

    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self._entries = BoundedMap(
            "object_store",
            limits.object_store_max_entries,
            limits.object_store_memory_max_bytes + limits.object_store_disk_max_bytes,
            entry_overhead=0,
        )
        self._memory_bytes = 0
        self._disk_bytes = 0
        self.spill_operations = 0
        self.evictions = 0
        self.reuse_faults = 0

    @property
    def memory_bytes(self) -> int:
        return self._memory_bytes

    @property
    def disk_bytes(self) -> int:
        return self._disk_bytes

    def _entry_size(self, entry: ObjectEntry) -> int:
        return entry.size_bytes

    def _adjust_state_bytes(self, entry: ObjectEntry, old_state: str, new_state: str) -> None:
        if old_state == OBJECT_MEMORY:
            self._memory_bytes -= entry.size_bytes
        elif old_state == OBJECT_SPILLED:
            self._disk_bytes -= entry.size_bytes
        if new_state == OBJECT_MEMORY:
            self._memory_bytes += entry.size_bytes
        elif new_state == OBJECT_SPILLED:
            self._disk_bytes += entry.size_bytes

    def _oldest_memory_key(self) -> str | None:
        for key in self._entries.keys():
            entry = self._entries.peek(key)
            if entry is not None and entry.state == OBJECT_MEMORY:
                return key
        return None

    def spill_entry(self, object_id: str, *, now_ms: int = 0) -> ObjectEntry:
        entry = self._entries.get(object_id)
        if entry is None:
            raise ObjectRefError(f"object {object_id!r} is not in store", code="OBJECT_NOT_FOUND")
        if entry.state == OBJECT_SPILLED:
            return entry
        if self._disk_bytes + entry.size_bytes > self.limits.object_store_disk_max_bytes:
            raise CapacityExceeded(
                "object spill disk ceiling exceeded",
                details={
                    "object_id": object_id,
                    "size": entry.size_bytes,
                    "disk_used": self._disk_bytes,
                    "max_disk": self.limits.object_store_disk_max_bytes,
                },
            )
        old_state = entry.state
        entry.state = OBJECT_SPILLED
        entry.spill_path = f"spill://object-store/{entry.digest[:24]}.bin"
        entry.spill_count += 1
        entry.last_accessed_ms = now_ms
        self._adjust_state_bytes(entry, old_state, entry.state)
        self.spill_operations += 1
        return entry

    def spill_until_memory_fits(self, required_bytes: int, *, now_ms: int = 0) -> int:
        spilled = 0
        while self._memory_bytes + required_bytes > self.limits.object_store_memory_max_bytes:
            key = self._oldest_memory_key()
            if key is None:
                break
            self.spill_entry(key, now_ms=now_ms)
            spilled += 1
        return spilled

    def put_object(
        self,
        object_id: str,
        payload: bytes | str | Any,
        *,
        producer_task_id: str,
        lineage_id: str,
        now_ms: int,
        object_epoch: int | None = None,
        pinned: bool = False,
        force_spill: bool = False,
    ) -> ObjectRef:
        if isinstance(payload, bytes):
            payload_bytes = payload
        elif isinstance(payload, str):
            payload_bytes = payload.encode("utf-8")
        else:
            payload_bytes = canonical_bytes(payload)
        digest = digest_bytes(payload_bytes)
        existing = self._entries.peek(object_id)
        if object_epoch is None:
            object_epoch = (existing.object_epoch + 1) if existing is not None else 1
        if existing is not None and existing.object_epoch != object_epoch:
            raise ObjectRefError(
                f"object id {object_id!r} already has epoch {existing.object_epoch}; "
                f"refusing unrelated epoch {object_epoch}",
                code="OBJECT_EPOCH_CONFLICT",
            )
        if existing is not None and existing.object_epoch == object_epoch:
            # Checkpoint closure restoration replaces the same immutable version.
            # Remove the old tier accounting before inserting the replacement.
            self._adjust_state_bytes(existing, existing.state, "EVICTED")
            self._entries.pop(object_id)

        entry = ObjectEntry(
            object_id=object_id,
            object_epoch=object_epoch,
            payload=payload_bytes,
            digest=digest,
            producer_task_id=producer_task_id,
            lineage_id=lineage_id,
            created_at_ms=now_ms,
            pinned=pinned,
            last_accessed_ms=now_ms,
        )

        if force_spill or entry.size_bytes > self.limits.object_store_memory_max_bytes:
            if self._disk_bytes + entry.size_bytes > self.limits.object_store_disk_max_bytes:
                raise CapacityExceeded("object disk ceiling exceeded while storing large object")
            entry.state = OBJECT_SPILLED
            entry.spill_path = f"spill://object-store/{digest[:24]}.bin"
            entry.spill_count = 1
            self._disk_bytes += entry.size_bytes
        else:
            self.spill_until_memory_fits(entry.size_bytes, now_ms=now_ms)
            if self._memory_bytes + entry.size_bytes > self.limits.object_store_memory_max_bytes:
                # The object is larger than the remaining memory after all spillable
                # data moved to disk; place it directly in the spill tier.
                entry.state = OBJECT_SPILLED
                entry.spill_path = f"spill://object-store/{digest[:24]}.bin"
                entry.spill_count = 1
                self._disk_bytes += entry.size_bytes
            else:
                self._memory_bytes += entry.size_bytes

        self._entries.put(object_id, entry, size=entry.size_bytes)
        return ObjectRef(
            object_id=object_id,
            object_epoch=entry.object_epoch,
            digest=digest,
            producer_task_id=producer_task_id,
            lineage_id=lineage_id,
            size_bytes=entry.size_bytes,
        )

    def restore_object_from_checkpoint(
        self,
        ref: ObjectRef,
        payload_hex: str,
        *,
        now_ms: int,
        pinned: bool = True,
    ) -> ObjectRef:
        payload = bytes.fromhex(payload_hex)
        digest = digest_bytes(payload)
        if digest != ref.digest:
            raise ObjectRefError(
                "checkpoint object closure digest mismatch",
                code="CHECKPOINT_OBJECT_DIGEST_MISMATCH",
                details={"expected": ref.digest, "actual": digest},
            )
        return self.put_object(
            ref.object_id,
            payload,
            producer_task_id=ref.producer_task_id,
            lineage_id=ref.lineage_id,
            now_ms=now_ms,
            object_epoch=ref.object_epoch,
            pinned=pinned,
        )

    def resolve(self, ref: ObjectRef, *, now_ms: int = 0, touch: bool = True) -> ObjectEntry:
        entry = self._entries.get(ref.object_id) if touch else self._entries.peek(ref.object_id)
        if entry is None:
            raise ObjectRefError(
                f"object reference {ref.key()} was reclaimed",
                code="OBJECT_REF_RECLAIMED",
                details={"ref": ref.to_dict()},
            )
        mismatches: list[str] = []
        if entry.object_epoch != ref.object_epoch:
            mismatches.append(f"epoch ref={ref.object_epoch} store={entry.object_epoch}")
        if entry.digest != ref.digest:
            mismatches.append("digest")
        if entry.producer_task_id != ref.producer_task_id:
            mismatches.append("producer")
        if entry.lineage_id != ref.lineage_id:
            mismatches.append("lineage")
        if mismatches:
            self.reuse_faults += 1
            raise ObjectRefError(
                f"stale object reference {ref.key()} resolved to unrelated data: {'; '.join(mismatches)}",
                code="OBJECT_EPOCH_MISMATCH",
                details={"ref": ref.to_dict(), "current": entry.to_dict()},
            )
        entry.last_accessed_ms = now_ms
        return entry

    def read(self, ref: ObjectRef, *, now_ms: int = 0) -> bytes:
        return self.resolve(ref, now_ms=now_ms).payload

    def read_json(self, ref: ObjectRef, *, now_ms: int = 0) -> Any:
        import json

        return json.loads(self.read(ref, now_ms=now_ms).decode("utf-8"))

    def pin(self, object_id: str) -> None:
        entry = self._entries.peek(object_id)
        if entry is None:
            raise ObjectRefError(f"cannot pin missing object {object_id!r}", code="OBJECT_NOT_FOUND")
        entry.pinned = True

    def unpin(self, object_id: str) -> None:
        entry = self._entries.peek(object_id)
        if entry is not None:
            entry.pinned = False

    def add_reference_count(self, object_id: str) -> None:
        entry = self._entries.peek(object_id)
        if entry is not None:
            entry.ref_count += 1

    def release_reference_count(self, object_id: str) -> None:
        entry = self._entries.peek(object_id)
        if entry is not None and entry.ref_count > 0:
            entry.ref_count -= 1

    def delete_object(self, object_id: str, *, force: bool = False) -> ObjectEntry | None:
        entry = self._entries.peek(object_id)
        if entry is None:
            return None
        if entry.pinned and not force:
            raise ObjectRefError(f"object {object_id!r} is pinned by a checkpoint", code="OBJECT_PINNED")
        if entry.ref_count > 0 and not force:
            raise ObjectRefError(
                f"object {object_id!r} still has {entry.ref_count} references",
                code="OBJECT_REFERENCED",
            )
        self._adjust_state_bytes(entry, entry.state, "EVICTED")
        self._entries.pop(object_id)
        self.evictions += 1
        return entry

    def reclaim_unpinned(self) -> list[str]:
        reclaimed: list[str] = []
        for object_id in list(self._entries.keys()):
            entry = self._entries.peek(object_id)
            if entry is not None and not entry.pinned and entry.ref_count == 0:
                self.delete_object(object_id, force=True)
                reclaimed.append(object_id)
        return reclaimed

    def stats_dict(self) -> dict[str, Any]:
        stats = self._entries.stats_dict()
        stats.update(
            {
                "memory_bytes": self._memory_bytes,
                "disk_bytes": self._disk_bytes,
                "memory_max_bytes": self.limits.object_store_memory_max_bytes,
                "disk_max_bytes": self.limits.object_store_disk_max_bytes,
                "memory_within_limit": self._memory_bytes <= self.limits.object_store_memory_max_bytes,
                "disk_within_limit": self._disk_bytes <= self.limits.object_store_disk_max_bytes,
                "spill_operations": self.spill_operations,
                "object_evictions": self.evictions,
                "detected_reuse_mismatches": self.reuse_faults,
            }
        )
        return stats
