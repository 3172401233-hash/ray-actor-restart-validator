"""Consistent actor checkpoints with state and object-dependency closure."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .bounded import BoundedMap
from .errors import CheckpointError
from .hashing import digest_bytes, digest_json
from .limits import ResourceLimits
from .model import ObjectRef
from .objects import ObjectStore


@dataclass(frozen=True)
class Checkpoint:
    checkpoint_id: str
    actor_id: str
    source_generation: int
    seq: int
    created_at_ms: int
    state: dict[str, Any]
    object_closure: dict[str, dict[str, Any]]
    state_digest: str
    manifest_digest: str
    parent_checkpoint_id: str | None
    lineage_root: str

    def manifest_payload(self) -> dict[str, Any]:
        return {
            "checkpoint_id": self.checkpoint_id,
            "actor_id": self.actor_id,
            "source_generation": self.source_generation,
            "seq": self.seq,
            "created_at_ms": self.created_at_ms,
            "state": self.state,
            "object_closure": self.object_closure,
            "state_digest": self.state_digest,
            "parent_checkpoint_id": self.parent_checkpoint_id,
            "lineage_root": self.lineage_root,
        }

    def to_dict(self) -> dict[str, Any]:
        return {**self.manifest_payload(), "manifest_digest": self.manifest_digest}


class CheckpointStore:
    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self.checkpoints = BoundedMap(
            "checkpoints",
            limits.checkpoints_max_entries,
            limits.checkpoints_max_bytes,
            entry_overhead=256,
        )

    def save(self, checkpoint: Checkpoint) -> None:
        self.checkpoints.put(checkpoint.checkpoint_id, checkpoint)

    def get(self, checkpoint_id: str) -> Checkpoint | None:
        return self.checkpoints.peek(checkpoint_id)

    def latest_for_actor(self, actor_id: str) -> Checkpoint | None:
        candidates = [cp for cp in self.checkpoints.values() if cp.actor_id == actor_id]
        if not candidates:
            return None
        return max(candidates, key=lambda cp: (cp.seq, cp.created_at_ms))

    def verify(self, checkpoint: Checkpoint) -> list[str]:
        errors: list[str] = []
        actual_state_digest = digest_json(checkpoint.state)
        if actual_state_digest != checkpoint.state_digest:
            errors.append(
                f"state digest mismatch for {checkpoint.checkpoint_id}: "
                f"expected {checkpoint.state_digest}, got {actual_state_digest}"
            )
        actual_manifest_digest = digest_json(checkpoint.manifest_payload())
        if actual_manifest_digest != checkpoint.manifest_digest:
            errors.append(f"manifest digest mismatch for {checkpoint.checkpoint_id}")
        for object_id, closure in checkpoint.object_closure.items():
            ref_data = closure.get("ref", {})
            payload_hex = closure.get("payload_hex", "")
            try:
                payload = bytes.fromhex(payload_hex)
            except ValueError:
                errors.append(f"object closure {object_id} has invalid hex payload")
                continue
            if digest_bytes(payload) != ref_data.get("digest"):
                errors.append(f"object closure {object_id} digest mismatch")
            if ref_data.get("object_id") != object_id:
                errors.append(f"object closure key {object_id} does not match ref {ref_data.get('object_id')}")
        return errors

    def require_valid(self, checkpoint: Checkpoint) -> None:
        errors = self.verify(checkpoint)
        if errors:
            raise CheckpointError(
                "consistent checkpoint verification failed",
                details={"checkpoint_id": checkpoint.checkpoint_id, "errors": errors},
            )

    def restore_object_closure(self, checkpoint: Checkpoint, object_store: ObjectStore, now_ms: int) -> list[ObjectRef]:
        restored: list[ObjectRef] = []
        for closure in checkpoint.object_closure.values():
            ref_data = closure["ref"]
            ref = ObjectRef(
                object_id=ref_data["object_id"],
                object_epoch=int(ref_data["object_epoch"]),
                digest=ref_data["digest"],
                producer_task_id=ref_data["producer_task_id"],
                lineage_id=ref_data["lineage_id"],
                size_bytes=int(ref_data["size_bytes"]),
            )
            restored.append(
                object_store.restore_object_from_checkpoint(
                    ref,
                    closure["payload_hex"],
                    now_ms=now_ms,
                    pinned=True,
                )
            )
        return restored

    def stats_dict(self) -> dict[str, Any]:
        return self.checkpoints.stats_dict()


def build_checkpoint(
    *,
    checkpoint_id: str,
    actor_id: str,
    source_generation: int,
    seq: int,
    created_at_ms: int,
    state: dict[str, Any],
    object_refs: tuple[ObjectRef, ...] | list[ObjectRef],
    object_store: ObjectStore,
    parent_checkpoint_id: str | None = None,
    lineage_root: str,
) -> Checkpoint:
    closure: dict[str, dict[str, Any]] = {}
    for ref in object_refs:
        entry = object_store.resolve(ref, now_ms=created_at_ms)
        closure[ref.object_id] = {
            "ref": ref.to_dict(),
            "payload_hex": entry.payload.hex(),
        }
    state_digest = digest_json(state)
    provisional = {
        "checkpoint_id": checkpoint_id,
        "actor_id": actor_id,
        "source_generation": source_generation,
        "seq": seq,
        "created_at_ms": created_at_ms,
        "state": state,
        "object_closure": closure,
        "state_digest": state_digest,
        "parent_checkpoint_id": parent_checkpoint_id,
        "lineage_root": lineage_root,
    }
    return Checkpoint(
        checkpoint_id=checkpoint_id,
        actor_id=actor_id,
        source_generation=source_generation,
        seq=seq,
        created_at_ms=created_at_ms,
        state=state,
        object_closure=closure,
        state_digest=state_digest,
        manifest_digest=digest_json(provisional),
        parent_checkpoint_id=parent_checkpoint_id,
        lineage_root=lineage_root,
    )
