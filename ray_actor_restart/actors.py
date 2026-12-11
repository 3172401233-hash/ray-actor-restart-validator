"""Actor instances, generation fencing and authoritative actor directory."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedMap
from .errors import (
    GenerationConflictError,
    StaleCompletionError,
    StaleHandleError,
    TaskExecutionError,
)
from .hashing import digest_json
from .limits import ResourceLimits
from .model import (
    ACTOR_ACTIVE,
    ACTOR_RECOVERING,
    ACTOR_RECOVERY_FAILED,
    GEN_RECORD_ACTIVE,
    GEN_RECORD_FENCED,
    GEN_RECORD_FAILED,
    ActorGenerationRecord,
    ActorHandle,
    SideEffectRecord,
    TaskRequest,
    TaskResult,
    CompletionEnvelope,
)
from .objects import ObjectStore


class ActorInstance:
    """A single live actor generation with bounded idempotency/effect state."""

    def __init__(
        self,
        *,
        actor_id: str,
        generation: int,
        node_id: str | None,
        pg_id: str | None,
        pg_generation: int | None,
        bundle_id: str | None,
        limits: ResourceLimits,
        now_ms: int,
        state: dict[str, Any] | None = None,
    ) -> None:
        self.actor_id = actor_id
        self.generation = generation
        self.node_id = node_id
        self.pg_id = pg_id
        self.pg_generation = pg_generation
        self.bundle_id = bundle_id
        self.limits = limits
        self.created_at_ms = now_ms
        self.revision = int((state or {}).get("revision", 0))
        self.processed = int((state or {}).get("processed", 0))
        self.reads = int((state or {}).get("reads", 0))
        self.balance = int((state or {}).get("balance", 0))
        self.last_value = (state or {}).get("last_value")
        self.last_object_digest = (state or {}).get("last_object_digest")

        self.idempotency = BoundedMap(
            f"idempotency:{actor_id}:g{generation}",
            limits.actor_idempotency_max_entries,
            limits.actor_idempotency_max_bytes,
            entry_overhead=160,
        )
        self.effects = BoundedMap(
            f"effects:{actor_id}:g{generation}",
            limits.external_effects_max_entries,
            limits.external_effects_max_bytes,
            entry_overhead=160,
        )

        if state:
            for key, record in state.get("idempotency", {}).items():
                self.idempotency.put(key, record)
            for effect_id, record in state.get("effects", {}).items():
                if isinstance(record, SideEffectRecord):
                    self.effects.put(effect_id, record)
                else:
                    self.effects.put(effect_id, SideEffectRecord(**record))

    @staticmethod
    def fingerprint(task: TaskRequest) -> str:
        return digest_json(
            {
                "method": task.method,
                "args": task.args,
                "object_refs": [ref.key() for ref in task.object_refs],
            }
        )

    def checkpoint_state(self) -> dict[str, Any]:
        return {
            "revision": self.revision,
            "processed": self.processed,
            "reads": self.reads,
            "balance": self.balance,
            "last_value": self.last_value,
            "last_object_digest": self.last_object_digest,
            "idempotency": {key: self.idempotency.peek(key) for key in self.idempotency.keys()},
            "effects": {
                effect_id: record.to_dict() if isinstance(record, SideEffectRecord) else record
                for effect_id, record in self.effects.items()
            },
        }

    def memory_stats(self) -> dict[str, Any]:
        return {
            "actor_id": self.actor_id,
            "generation": self.generation,
            "node_id": self.node_id,
            "idempotency": self.idempotency.stats_dict(),
            "effects": self.effects.stats_dict(),
        }

    def _failed_result(
        self,
        task: TaskRequest,
        error_code: str,
        message: str,
        *,
        now_ms: int,
    ) -> TaskResult:
        return TaskResult(
            task_id=task.task_id,
            actor_id=self.actor_id,
            generation=self.generation,
            ok=False,
            error_code=error_code,
            error_message=message,
            completed_at_ms=now_ms,
        )

    def execute(self, task: TaskRequest, object_store: ObjectStore, *, now_ms: int) -> TaskResult:
        if task.actor_id != self.actor_id:
            raise StaleHandleError(
                f"task {task.task_id} is for actor {task.actor_id}, not {self.actor_id}",
                code="ACTOR_ID_MISMATCH",
            )
        if task.handle_generation != self.generation:
            raise StaleHandleError(
                f"handle generation {task.handle_generation} is not active generation {self.generation}",
                details={"actor_id": self.actor_id, "handle_generation": task.handle_generation, "generation": self.generation},
            )

        resolved_objects: dict[str, Any] = {}
        for ref in task.object_refs:
            try:
                resolved_objects[ref.key()] = object_store.resolve(ref, now_ms=now_ms)
            except Exception as exc:  # Object failure becomes an explicit task failure.
                return self._failed_result(
                    task,
                    getattr(exc, "code", "OBJECT_DEPENDENCY_FAILED"),
                    str(exc),
                    now_ms=now_ms,
                )

        fingerprint = self.fingerprint(task)
        existing = self.idempotency.peek(task.idempotency_key)
        if existing is not None:
            if existing.get("fingerprint") != fingerprint:
                raise TaskExecutionError(
                    f"idempotency key {task.idempotency_key!r} was used with different arguments",
                    retryable=False,
                    code="IDEMPOTENCY_KEY_CONFLICT",
                )
            return TaskResult(
                task_id=task.task_id,
                actor_id=self.actor_id,
                generation=self.generation,
                ok=True,
                value=existing.get("value"),
                idempotent_replay=True,
                effect_id=existing.get("effect_id"),
                completed_at_ms=now_ms,
            )

        try:
            value, effect_id = self._dispatch(task, resolved_objects, now_ms)
        except TaskExecutionError as exc:
            return self._failed_result(task, exc.code, str(exc), now_ms=now_ms)
        except Exception as exc:  # Defensive boundary: actors fail explicitly.
            return self._failed_result(task, "ACTOR_METHOD_FAILED", str(exc), now_ms=now_ms)

        self.revision += 1
        result = TaskResult(
            task_id=task.task_id,
            actor_id=self.actor_id,
            generation=self.generation,
            ok=True,
            value=value,
            effect_id=effect_id,
            completed_at_ms=now_ms,
        )
        self.idempotency.put(
            task.idempotency_key,
            {
                "task_id": task.task_id,
                "fingerprint": fingerprint,
                "value": value,
                "effect_id": effect_id,
                "stored_generation": self.generation,
                "completed_at_ms": now_ms,
            },
        )
        return result

    def _dispatch(
        self,
        task: TaskRequest,
        resolved_objects: dict[str, Any],
        now_ms: int,
    ) -> tuple[dict[str, Any], str | None]:
        method = task.method
        args = task.args
        if method == "ping":
            return {"pong": True, "generation": self.generation}, None

        if method == "increment":
            delta = int(args.get("delta", 1))
            self.processed += 1
            self.balance += delta
            self.last_value = {"processed": self.processed, "balance": self.balance}
            return {"processed": self.processed, "balance": self.balance}, None

        if method == "charge":
            amount = args.get("amount")
            if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
                raise TaskExecutionError("charge amount must be a positive integer", retryable=False, code="INVALID_ARGUMENT")
            effect_id = str(args.get("effect_id") or f"ext-{task.idempotency_key}")
            if effect_id not in self.effects:
                effect = SideEffectRecord(
                    effect_id=effect_id,
                    actor_id=self.actor_id,
                    idempotency_key=task.idempotency_key,
                    method=method,
                    payload={"amount": amount, **{k: v for k, v in args.items() if k != "effect_id"}},
                    generation=self.generation,
                    applied_at_ms=now_ms,
                )
                self.effects.put(effect_id, effect)
            self.processed += 1
            self.balance += amount
            self.last_value = {"charged": amount, "balance": self.balance, "effect_id": effect_id}
            return (
                {
                    "status": "CHARGED",
                    "amount": amount,
                    "balance": self.balance,
                    "effect_id": effect_id,
                    "applied_generation": self.generation,
                },
                effect_id,
            )

        if method == "read_object":
            if not task.object_refs:
                raise TaskExecutionError("read_object requires an ObjectRef", retryable=False, code="MISSING_OBJECT_REF")
            ref = task.object_refs[0]
            entry = resolved_objects[ref.key()]
            payload = entry.payload.decode("utf-8")
            self.reads += 1
            self.last_object_digest = ref.digest
            self.last_value = {"object_id": ref.object_id, "digest": ref.digest, "payload": payload}
            return {"object_id": ref.object_id, "digest": ref.digest, "payload": payload}, None

        if method == "fail_once":
            raise TaskExecutionError(
            str(args.get("message", "injected actor failure")),
            retryable=bool(args.get("retryable", True)),
            code=str(args.get("code", "INJECTED_TASK_FAILURE")),
        )

        raise TaskExecutionError(f"unknown actor method {method!r}", retryable=False, code="UNKNOWN_METHOD")


class ActorDirectory:
    """Authoritative one-active-generation-per-actor registry."""

    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self.records = BoundedMap(
            "actor_generation_records",
            limits.actor_records_max_entries,
            limits.actor_records_max_bytes,
            entry_overhead=224,
        )
        self.handles = BoundedMap(
            "actor_handles",
            limits.handles_max_entries,
            limits.handles_max_bytes,
            entry_overhead=160,
        )
        self.current_generation: dict[str, int] = {}
        self.state: dict[str, str] = {}
        self.active_instances: dict[str, ActorInstance] = {}
        self.handle_seq = 0
        self.stale_handle_rejections = 0
        self.stale_completion_rejections = 0

    def _record_key(self, actor_id: str, generation: int) -> str:
        return f"{actor_id}:g{generation}"

    def register(
        self,
        actor_id: str,
        *,
        node_id: str,
        pg_id: str,
        pg_generation: int,
        bundle_id: str,
        now_ms: int,
        state: dict[str, Any] | None = None,
        generation: int | None = None,
        checkpoint_id: str | None = None,
    ) -> ActorInstance:
        if actor_id in self.active_instances:
            raise GenerationConflictError(
                f"actor {actor_id} already has an active instance",
                code="DUPLICATE_ACTIVE_GENERATION",
            )
        gen = int(generation or (self.current_generation.get(actor_id, 0) + 1))
        record = ActorGenerationRecord(
            actor_id=actor_id,
            generation=gen,
            node_id=node_id,
            pg_id=pg_id,
            pg_generation=pg_generation,
            bundle_id=bundle_id,
            status=GEN_RECORD_ACTIVE,
            started_at_ms=now_ms,
            checkpoint_id=checkpoint_id,
        )
        self.records.put(self._record_key(actor_id, gen), record)
        instance = ActorInstance(
            actor_id=actor_id,
            generation=gen,
            node_id=node_id,
            pg_id=pg_id,
            pg_generation=pg_generation,
            bundle_id=bundle_id,
            limits=self.limits,
            now_ms=now_ms,
            state=state,
        )
        self.current_generation[actor_id] = gen
        self.state[actor_id] = ACTOR_ACTIVE
        self.active_instances[actor_id] = instance
        return instance

    def issue_handle(self, actor_id: str, now_ms: int) -> ActorHandle:
        if self.state.get(actor_id) != ACTOR_ACTIVE or actor_id not in self.active_instances:
            raise StaleHandleError(f"actor {actor_id} is not active", code="ACTOR_NOT_ACTIVE")
        self.handle_seq += 1
        generation = self.current_generation[actor_id]
        instance = self.active_instances[actor_id]
        handle = ActorHandle(
            handle_id=f"handle-{actor_id}-g{generation}-{self.handle_seq}",
            actor_id=actor_id,
            generation=generation,
            issued_at_ms=now_ms,
            endpoint_node_id=instance.node_id,
        )
        self.handles.put(handle.handle_id, handle)
        return handle

    def validate_handle(self, handle: ActorHandle) -> ActorInstance:
        current = self.current_generation.get(handle.actor_id)
        state = self.state.get(handle.actor_id)
        instance = self.active_instances.get(handle.actor_id)
        if current is None or state != ACTOR_ACTIVE or instance is None:
            self.stale_handle_rejections += 1
            raise StaleHandleError(
                f"handle {handle.handle_id} for {handle.actor_id} cannot reach an active actor",
                details={"handle_generation": handle.generation, "current_generation": current, "state": state},
            )
        if handle.generation != current or instance.generation != current:
            self.stale_handle_rejections += 1
            raise StaleHandleError(
                f"stale handle generation {handle.generation} != current {current} for {handle.actor_id}",
                details={
                    "actor_id": handle.actor_id,
                    "handle_generation": handle.generation,
                    "current_generation": current,
                    "handle_id": handle.handle_id,
                },
            )
        return instance

    def mark_failed(self, actor_id: str, now_ms: int, reason: str) -> int:
        generation = self.current_generation.get(actor_id)
        if generation is None:
            raise KeyError(f"unknown actor {actor_id}")
        key = self._record_key(actor_id, generation)
        record = self.records.peek(key)
        if record is not None:
            record.status = GEN_RECORD_FENCED
            record.ended_at_ms = now_ms
            record.fence_reason = reason
            self.records.put(key, record)
        self.state[actor_id] = ACTOR_RECOVERING
        self.active_instances.pop(actor_id, None)
        return generation

    def mark_recovery_failed(self, actor_id: str, error_code: str) -> None:
        generation = self.current_generation.get(actor_id)
        if generation is not None:
            record = self.records.peek(self._record_key(actor_id, generation))
            if record is not None:
                record.status = GEN_RECORD_FAILED
                record.fence_reason = error_code
                self.records.put(self._record_key(actor_id, generation), record)
        self.state[actor_id] = ACTOR_RECOVERY_FAILED
        self.active_instances.pop(actor_id, None)

    def activate_restored(
        self,
        actor_id: str,
        checkpoint_state: dict[str, Any],
        *,
        node_id: str,
        pg_id: str,
        pg_generation: int,
        bundle_id: str,
        now_ms: int,
        checkpoint_id: str,
    ) -> ActorInstance:
        if self.state.get(actor_id) != ACTOR_RECOVERING:
            raise GenerationConflictError(
                f"actor {actor_id} must be RECOVERING before activation",
                details={"state": self.state.get(actor_id)},
            )
        previous = self.current_generation.get(actor_id, 0)
        return self.register(
            actor_id,
            node_id=node_id,
            pg_id=pg_id,
            pg_generation=pg_generation,
            bundle_id=bundle_id,
            now_ms=now_ms,
            state=checkpoint_state,
            generation=previous + 1,
            checkpoint_id=checkpoint_id,
        )

    def validate_completion(self, envelope: CompletionEnvelope) -> ActorInstance:
        current = self.current_generation.get(envelope.actor_id)
        state = self.state.get(envelope.actor_id)
        instance = self.active_instances.get(envelope.actor_id)
        record = self.records.peek(self._record_key(envelope.actor_id, envelope.generation))
        valid = (
            current is not None
            and envelope.generation == current
            and state == ACTOR_ACTIVE
            and instance is not None
            and instance.generation == current
            and record is not None
            and record.status == GEN_RECORD_ACTIVE
        )
        if not valid:
            self.stale_completion_rejections += 1
            raise StaleCompletionError(
                f"completion {envelope.task_id} from actor {envelope.actor_id}:g{envelope.generation} "
                f"cannot enter current generation {current} ({state})",
                details={
                    "task_id": envelope.task_id,
                    "actor_id": envelope.actor_id,
                    "envelope_generation": envelope.generation,
                    "current_generation": current,
                    "state": state,
                    "source_node_id": envelope.source_node_id,
                },
            )
        return instance

    def actor_memory_report(self) -> dict[str, Any]:
        return {
            "actor_generation_records": self.records.stats_dict(),
            "actor_handles": self.handles.stats_dict(),
            "active_actor_states": [instance.memory_stats() for instance in self.active_instances.values()],
            "stale_handle_rejections": self.stale_handle_rejections,
            "stale_completion_rejections": self.stale_completion_rejections,
        }
