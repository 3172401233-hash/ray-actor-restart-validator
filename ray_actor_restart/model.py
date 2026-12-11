"""Domain objects for the generation-fenced Ray actor restart validator."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


ACTOR_REGISTERED = "REGISTERED"
ACTOR_ACTIVE = "ACTIVE"
ACTOR_RECOVERING = "RECOVERING"
ACTOR_RECOVERY_FAILED = "RECOVERY_FAILED"
ACTOR_TERMINATED = "TERMINATED"

GEN_RECORD_ACTIVE = "ACTIVE"
GEN_RECORD_FENCED = "FENCED"
GEN_RECORD_DEAD = "DEAD"
GEN_RECORD_RECOVERING = "RECOVERING"
GEN_RECORD_FAILED = "RECOVERY_FAILED"

TASK_PENDING = "PENDING"
TASK_RUNNING = "RUNNING"
TASK_SUCCEEDED = "SUCCEEDED"
TASK_FAILED = "FAILED"
TASK_RETRYABLE = "RETRYABLE"
TASK_DEDUPED = "DEDUPED"
TASK_REJECTED = "REJECTED"
TASK_LOST = "LOST_IN_FAILURE"

RECOVERY_QUEUED = "QUEUED"
RECOVERY_PLANNING = "PLANNING"
RECOVERY_RESTORING = "RESTORING"
RECOVERY_COMPLETED = "COMPLETED"
RECOVERY_FAILED = "FAILED"

OBJECT_MEMORY = "MEMORY"
OBJECT_SPILLED = "SPILLED"
OBJECT_EVICTED = "EVICTED"


@dataclass(frozen=True)
class ObjectRef:
    """A capability-bound object reference.

    A bare object id is intentionally insufficient: the reference also carries
    the store incarnation, content digest and producing lineage.  After a slot
    is recycled, an old ref fails this binding instead of reading another task's
    bytes.
    """

    object_id: str
    object_epoch: int
    digest: str
    producer_task_id: str
    lineage_id: str
    size_bytes: int

    def key(self) -> str:
        return f"{self.object_id}@e{self.object_epoch}"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ActorHandle:
    handle_id: str
    actor_id: str
    generation: int
    issued_at_ms: int
    endpoint_node_id: str | None = None

    def fence_key(self) -> tuple[str, int]:
        return self.actor_id, self.generation

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TaskRequest:
    task_id: str
    actor_id: str
    method: str
    args: dict[str, Any]
    idempotency_key: str
    submitted_at_ms: int
    handle_generation: int
    object_refs: tuple[ObjectRef, ...] = ()
    retry_policy: str = "RETRY"
    max_attempts: int = 3
    client_id: str = "client-81801"

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["object_refs"] = [ref.to_dict() for ref in self.object_refs]
        return data


@dataclass(frozen=True)
class TaskResult:
    task_id: str
    actor_id: str
    generation: int
    ok: bool
    value: Any = None
    error_code: str | None = None
    error_message: str | None = None
    idempotent_replay: bool = False
    effect_id: str | None = None
    completed_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class CompletionEnvelope:
    task_id: str
    actor_id: str
    generation: int
    result: TaskResult
    source_node_id: str
    delivered_at_ms: int
    attempt: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "actor_id": self.actor_id,
            "generation": self.generation,
            "result": self.result.to_dict(),
            "source_node_id": self.source_node_id,
            "delivered_at_ms": self.delivered_at_ms,
            "attempt": self.attempt,
        }


@dataclass
class PlacementBundle:
    bundle_id: str
    node_id: str
    resources: dict[str, float] = field(default_factory=lambda: {"CPU": 1.0})

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PlacementGroup:
    pg_id: str
    generation: int
    state: str
    bundles: dict[str, PlacementBundle]
    updated_at_ms: int
    job_id: str = "default-job"

    def bundle_for(self, bundle_id: str) -> PlacementBundle | None:
        return self.bundles.get(bundle_id)

    def to_dict(self) -> dict[str, Any]:
        return {
            "pg_id": self.pg_id,
            "generation": self.generation,
            "state": self.state,
            "updated_at_ms": self.updated_at_ms,
            "job_id": self.job_id,
            "bundles": {key: bundle.to_dict() for key, bundle in self.bundles.items()},
        }


@dataclass
class ActorGenerationRecord:
    actor_id: str
    generation: int
    node_id: str | None
    pg_id: str | None
    pg_generation: int | None
    bundle_id: str | None
    status: str
    started_at_ms: int
    ended_at_ms: int | None = None
    checkpoint_id: str | None = None
    fence_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RecoveryRequest:
    recovery_id: str
    actor_id: str
    failed_generation: int
    reason: str
    detected_at_ms: int
    deadline_ms: int
    status: str = RECOVERY_QUEUED
    started_at_ms: int | None = None
    completed_at_ms: int | None = None
    elapsed_ms: int | None = None
    target_generation: int | None = None
    checkpoint_id: str | None = None
    target_node_id: str | None = None
    target_pg_generation: int | None = None
    error_code: str | None = None
    stages: list[dict[str, Any]] = field(default_factory=list)

    def add_stage(self, name: str, started_at_ms: int, duration_ms: int, detail: dict[str, Any] | None = None) -> None:
        self.stages.append(
            {
                "name": name,
                "started_at_ms": int(started_at_ms),
                "duration_ms": int(duration_ms),
                "ended_at_ms": int(started_at_ms + duration_ms),
                "detail": detail or {},
            }
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SideEffectRecord:
    effect_id: str
    actor_id: str
    idempotency_key: str
    method: str
    payload: dict[str, Any]
    generation: int
    applied_at_ms: int
    external_system: str = "simulated-external-ledger"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
