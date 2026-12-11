"""Bounded recovery queue and checkpoint-first reconstruction state machine."""

from __future__ import annotations

from typing import Any, TYPE_CHECKING

from .bounded import BoundedQueue
from .errors import CheckpointError, RecoveryDeadlineError
from .limits import ResourceLimits
from .model import (
    RECOVERY_COMPLETED,
    RECOVERY_FAILED,
    RECOVERY_PLANNING,
    RECOVERY_RESTORING,
    RecoveryRequest,
)

if TYPE_CHECKING:
    from .cluster import RayCluster


DEFAULT_STAGE_DURATIONS_MS: dict[str, int] = {
    "fence": 60,
    "locate_checkpoint": 50,
    "verify_checkpoint": 120,
    "bind_placement": 90,
    "restore_objects": 180,
    "restore_state": 100,
    "activate": 80,
}


class RecoveryCoordinator:
    def __init__(self, limits: ResourceLimits, stage_durations: dict[str, int] | None = None) -> None:
        self.limits = limits
        self.queue = BoundedQueue(
            "recovery_queue",
            limits.recovery_queue_max_entries,
            limits.recovery_queue_max_bytes,
            entry_overhead=256,
        )
        self.stage_durations = dict(DEFAULT_STAGE_DURATIONS_MS)
        if stage_durations:
            self.stage_durations.update(stage_durations)
        self.completed = 0
        self.failed = 0
        self.max_elapsed_ms = 0

    def enqueue(
        self,
        actor_id: str,
        failed_generation: int,
        reason: str,
        now_ms: int,
        *,
        recovery_id: str | None = None,
    ) -> RecoveryRequest:
        request = RecoveryRequest(
            recovery_id=recovery_id or f"recovery-{actor_id}-g{failed_generation}-{now_ms}",
            actor_id=actor_id,
            failed_generation=failed_generation,
            reason=reason,
            detected_at_ms=now_ms,
            deadline_ms=now_ms + self.limits.recovery_deadline_ms,
        )
        self.queue.push(request)
        return request

    def pop_next(self) -> RecoveryRequest | None:
        if len(self.queue) == 0:
            return None
        return self.queue.pop()

    def run_recovery(self, request: RecoveryRequest, cluster: "RayCluster", *, start_ms: int) -> RecoveryRequest:
        request.status = RECOVERY_PLANNING
        request.started_at_ms = start_ms
        cursor = start_ms

        def stage(name: str, detail: dict[str, Any] | None = None) -> int:
            nonlocal cursor
            duration = int(self.stage_durations.get(name, 50))
            request.add_stage(name, cursor, duration, detail)
            cursor += duration
            return cursor

        try:
            stage("fence", {"actor_id": request.actor_id, "failed_generation": request.failed_generation})
            directory = cluster.directory
            record = directory.records.peek(directory._record_key(request.actor_id, request.failed_generation))
            pg_id = record.pg_id if record else None
            bundle_id = record.bundle_id if record else None

            stage("locate_checkpoint", {"actor_id": request.actor_id})
            checkpoint = cluster.checkpoints.latest_for_actor(request.actor_id)
            if checkpoint is None:
                raise CheckpointError(
                    f"no consistent checkpoint for actor {request.actor_id}",
                    details={"actor_id": request.actor_id},
                )
            request.checkpoint_id = checkpoint.checkpoint_id

            stage("verify_checkpoint", {"checkpoint_id": checkpoint.checkpoint_id, "seq": checkpoint.seq})
            cluster.checkpoints.require_valid(checkpoint)

            group = cluster.placement.current_group(pg_id) if pg_id else None
            if group is None:
                raise CheckpointError(
                    f"placement group {pg_id!r} is unavailable during recovery",
                    code="PLACEMENT_UNAVAILABLE",
                )
            bundle = group.bundle_for(bundle_id or "") or next(iter(group.bundles.values()), None)
            if bundle is None:
                raise CheckpointError(f"placement group {group.pg_id} has no bundle", code="PLACEMENT_UNAVAILABLE")
            request.target_node_id = bundle.node_id
            request.target_pg_generation = group.generation
            stage(
                "bind_placement",
                {"pg_id": group.pg_id, "pg_generation": group.generation, "bundle_id": bundle.bundle_id, "node_id": bundle.node_id},
            )

            request.status = RECOVERY_RESTORING
            stage("restore_objects", {"object_count": len(checkpoint.object_closure)})
            restored_refs = cluster.checkpoints.restore_object_closure(checkpoint, cluster.object_store, cursor)
            for ref in restored_refs:
                cluster.object_ref_registry.register(
                    ref,
                    owner_actor_id=request.actor_id,
                    task_id=f"checkpoint-restore:{checkpoint.checkpoint_id}",
                    now_ms=cursor,
                )

            stage("restore_state", {"checkpoint_seq": checkpoint.seq, "idempotency_keys": len(checkpoint.state.get("idempotency", {}))})
            activation_time = stage("activate", {"target_generation": request.failed_generation + 1})
            instance = directory.activate_restored(
                request.actor_id,
                checkpoint.state,
                node_id=bundle.node_id,
                pg_id=group.pg_id,
                pg_generation=group.generation,
                bundle_id=bundle.bundle_id,
                now_ms=activation_time,
                checkpoint_id=checkpoint.checkpoint_id,
            )
            request.target_generation = instance.generation
            request.status = RECOVERY_COMPLETED
            request.completed_at_ms = activation_time
            request.elapsed_ms = activation_time - request.detected_at_ms
            self.completed += 1
            self.max_elapsed_ms = max(self.max_elapsed_ms, request.elapsed_ms)

            cluster.lineage.add_node(
                f"recovery:{request.recovery_id}",
                "recovery",
                request.to_dict(),
                now_ms=activation_time,
            )
            cluster.lineage.add_edge(checkpoint.checkpoint_id, f"recovery:{request.recovery_id}", "restored_by")
            cluster.lineage.add_edge(f"recovery:{request.recovery_id}", f"actor:{request.actor_id}:g{instance.generation}", "activated")
            cluster.record_event(
                "actor_recovered",
                actor_id=request.actor_id,
                failed_generation=request.failed_generation,
                generation=instance.generation,
                recovery_id=request.recovery_id,
                elapsed_ms=request.elapsed_ms,
                node_id=instance.node_id,
                pg_generation=instance.pg_generation,
                checkpoint_id=checkpoint.checkpoint_id,
                at_ms=activation_time,
            )
            if request.elapsed_ms > self.limits.recovery_deadline_ms:
                raise RecoveryDeadlineError(
                    f"recovery took {request.elapsed_ms}ms > {self.limits.recovery_deadline_ms}ms",
                    details=request.to_dict(),
                )
            return request
        except Exception as exc:
            request.status = RECOVERY_FAILED
            request.completed_at_ms = cursor
            request.elapsed_ms = cursor - request.detected_at_ms
            request.error_code = getattr(exc, "code", "RECOVERY_FAILED")
            self.failed += 1
            cluster.directory.mark_recovery_failed(request.actor_id, request.error_code)
            cluster.record_event(
                "actor_recovery_failed",
                actor_id=request.actor_id,
                recovery_id=request.recovery_id,
                error_code=request.error_code,
                error=str(exc),
                elapsed_ms=request.elapsed_ms,
                at_ms=cursor,
            )
            return request

    def stats_dict(self) -> dict[str, Any]:
        stats = self.queue.stats_dict()
        stats.update(
            {
                "completed": self.completed,
                "failed": self.failed,
                "max_elapsed_ms": self.max_elapsed_ms,
                "deadline_ms": self.limits.recovery_deadline_ms,
            }
        )
        return stats
