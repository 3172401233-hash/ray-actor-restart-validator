"""Composable safe Ray actor restart plane."""

from __future__ import annotations

from collections import deque
from typing import Any

from .actors import ActorDirectory
from .checkpoint import CheckpointStore, build_checkpoint
from .clock import VirtualClock
from .errors import RayRestartError, TaskExecutionError
from .lineage import LineageStore
from .limits import DEFAULT_LIMITS, ResourceLimits
from .model import (
    CompletionEnvelope,
    ObjectRef,
    TaskRequest,
    TaskResult,
    ActorHandle,
)
from .objects import ObjectRefRegistry, ObjectStore
from .placement import PlacementManager
from .recovery import RecoveryCoordinator
from .tasks import TaskLedger


class RayCluster:
    """In-process cluster with generation fencing and bounded state."""

    def __init__(
        self,
        limits: ResourceLimits | None = None,
        *,
        seed: int = 81801,
        stage_durations: dict[str, int] | None = None,
        event_limit: int = 20_000,
    ) -> None:
        self.limits = limits or DEFAULT_LIMITS
        self.seed = seed
        self.clock = VirtualClock(0)
        self.placement = PlacementManager(self.limits)
        self.object_store = ObjectStore(self.limits)
        self.object_ref_registry = ObjectRefRegistry(self.limits)
        self.checkpoints = CheckpointStore(self.limits)
        self.lineage = LineageStore(self.limits)
        self.directory = ActorDirectory(self.limits)
        self.task_ledger = TaskLedger(self.limits)
        self.recovery = RecoveryCoordinator(self.limits, stage_durations=stage_durations)
        self.events: deque[dict[str, Any]] = deque(maxlen=event_limit)
        self.event_seq = 0
        self.total_submissions = 0
        self.total_successful_tasks = 0
        self.total_failed_tasks = 0

    def record_event(self, event_type: str, **fields: Any) -> dict[str, Any]:
        self.event_seq += 1
        event = {"seq": self.event_seq, "type": event_type, **fields}
        self.events.append(event)
        return event

    def set_now(self, now_ms: int) -> int:
        # Scenarios construct concurrent batches out of call order; every state
        # transition receives an explicit event timestamp.  The clock is only a
        # convenience mirror and must not reject a valid reordered batch.
        self.clock.now_ms = int(now_ms)
        return self.clock.now_ms

    def register_node(self, node_id: str, *, address: str = "", resources: dict[str, float] | None = None) -> None:
        self.placement.register_node(node_id, address=address, resources=resources)
        self.record_event("node_registered", node_id=node_id, address=address)

    def create_placement_group(
        self,
        pg_id: str,
        bundles: dict[str, str],
        *,
        now_ms: int,
        job_id: str = "default-job",
        generation: int = 1,
    ) -> Any:
        for node_id in bundles.values():
            self.placement.register_node(node_id)
        group = self.placement.create_group(
            pg_id,
            bundles,
            now_ms=now_ms,
            job_id=job_id,
            generation=generation,
        )
        self.lineage.add_node(f"pg:{pg_id}:g{generation}", "placement_group", group.to_dict(), now_ms=now_ms)
        self.record_event("placement_group_created", pg_id=pg_id, generation=generation, bundles=bundles, at_ms=now_ms)
        return group

    def reconfigure_placement_group(
        self,
        pg_id: str,
        bundles: dict[str, str],
        *,
        now_ms: int,
        reason: str = "PLACEMENT_GROUP_RECONFIG",
    ) -> Any:
        for node_id in bundles.values():
            self.placement.register_node(node_id)
        group = self.placement.reconfigure(pg_id, bundles, now_ms=now_ms)
        self.lineage.add_node(f"pg:{pg_id}:g{group.generation}", "placement_group", group.to_dict(), now_ms=now_ms)
        self.record_event(
            "placement_group_reconfigured",
            pg_id=pg_id,
            generation=group.generation,
            bundles={k: b.node_id for k, b in group.bundles.items()},
            reason=reason,
            at_ms=now_ms,
        )
        return group

    def create_actor(
        self,
        actor_id: str,
        *,
        pg_id: str,
        bundle_id: str,
        now_ms: int,
        node_id: str | None = None,
        state: dict[str, Any] | None = None,
        generation: int | None = None,
        checkpoint_id: str | None = None,
    ) -> Any:
        group = self.placement.current_group(pg_id)
        if group is None:
            raise KeyError(f"placement group {pg_id} does not exist")
        bundle = group.bundle_for(bundle_id)
        if bundle is None:
            raise KeyError(f"bundle {bundle_id} does not exist in {pg_id}")
        target_node = node_id or bundle.node_id
        instance = self.directory.register(
            actor_id,
            node_id=target_node,
            pg_id=pg_id,
            pg_generation=group.generation,
            bundle_id=bundle_id,
            now_ms=now_ms,
            state=state,
            generation=generation,
            checkpoint_id=checkpoint_id,
        )
        self.lineage.add_node(
            f"actor:{actor_id}:g{instance.generation}",
            "actor_generation",
            {
                "actor_id": actor_id,
                "generation": instance.generation,
                "node_id": target_node,
                "pg_id": pg_id,
                "pg_generation": group.generation,
                "bundle_id": bundle_id,
            },
            now_ms=now_ms,
        )
        self.record_event(
            "actor_created",
            actor_id=actor_id,
            generation=instance.generation,
            node_id=target_node,
            pg_generation=group.generation,
            at_ms=now_ms,
        )
        return instance

    def get_handle(self, actor_id: str, now_ms: int) -> ActorHandle:
        return self.directory.issue_handle(actor_id, now_ms)

    def submit(self, handle: ActorHandle, request: TaskRequest, now_ms: int) -> TaskResult:
        self.total_submissions += 1
        instance = self.directory.validate_handle(handle)
        if request.actor_id != handle.actor_id:
            raise RayRestartError(
                "request actor does not match handle actor",
                code="HANDLE_ACTOR_MISMATCH",
                details={"handle_actor": handle.actor_id, "request_actor": request.actor_id},
            )
        self.task_ledger.admit(request, now_ms)
        self.task_ledger.mark_running(request.task_id, now_ms)
        try:
            result = instance.execute(request, self.object_store, now_ms=now_ms)
        except TaskExecutionError as exc:
            result = TaskResult(
                task_id=request.task_id,
                actor_id=request.actor_id,
                generation=instance.generation,
                ok=False,
                error_code=exc.code,
                error_message=str(exc),
                completed_at_ms=now_ms,
            )
        self.task_ledger.complete(request.task_id, result, now_ms)
        if result.ok:
            self.total_successful_tasks += 1
        else:
            self.total_failed_tasks += 1
        self.record_event(
            "task_completed",
            task_id=request.task_id,
            actor_id=request.actor_id,
            generation=instance.generation,
            ok=result.ok,
            error_code=result.error_code,
            idempotent_replay=result.idempotent_replay,
            at_ms=now_ms,
        )
        return result

    def deliver_completion(self, envelope: CompletionEnvelope) -> TaskResult:
        instance = self.directory.validate_completion(envelope)
        record = self.task_ledger.get(envelope.task_id)
        if record is not None:
            self.task_ledger.complete(envelope.task_id, envelope.result, envelope.delivered_at_ms)
        self.record_event(
            "completion_accepted",
            task_id=envelope.task_id,
            actor_id=envelope.actor_id,
            generation=envelope.generation,
            current_generation=instance.generation,
            at_ms=envelope.delivered_at_ms,
        )
        return envelope.result

    def try_deliver_completion(self, envelope: CompletionEnvelope) -> tuple[bool, dict[str, Any] | None]:
        try:
            result = self.deliver_completion(envelope)
            return True, result.to_dict()
        except RayRestartError as exc:
            self.record_event(
                "completion_rejected",
                task_id=envelope.task_id,
                actor_id=envelope.actor_id,
                generation=envelope.generation,
                error_code=exc.code,
                error=str(exc),
                at_ms=envelope.delivered_at_ms,
            )
            return False, exc.to_dict()

    def fail_actor_generation(self, actor_id: str, reason: str, now_ms: int) -> Any:
        generation = self.directory.mark_failed(actor_id, now_ms, reason)
        lost = self.task_ledger.mark_lost_for_generation(actor_id, generation, now_ms)
        request = self.recovery.enqueue(actor_id, generation, reason, now_ms)
        self.lineage.add_node(
            f"failure:{actor_id}:g{generation}:{now_ms}",
            "failure",
            {"actor_id": actor_id, "generation": generation, "reason": reason, "lost_tasks": [t.task_id for t in lost]},
            now_ms=now_ms,
        )
        self.record_event(
            "actor_generation_failed",
            actor_id=actor_id,
            generation=generation,
            reason=reason,
            lost_tasks=[task.task_id for task in lost],
            recovery_id=request.recovery_id,
            at_ms=now_ms,
        )
        return request

    def fail_node(self, node_id: str, reason: str, now_ms: int) -> list[Any]:
        self.placement.mark_node_state(node_id, "FAILED", now_ms)
        requests: list[Any] = []
        for actor_id, instance in list(self.directory.active_instances.items()):
            if instance.node_id == node_id:
                requests.append(self.fail_actor_generation(actor_id, f"{reason}:node={node_id}", now_ms))
        self.record_event("node_failed", node_id=node_id, reason=reason, affected_actors=len(requests), at_ms=now_ms)
        return requests

    def run_next_recovery(self, start_ms: int) -> Any | None:
        request = self.recovery.pop_next()
        if request is None:
            return None
        return self.recovery.run_recovery(request, self, start_ms=start_ms)

    def run_all_recoveries(self, start_ms: int) -> list[Any]:
        results: list[Any] = []
        cursor = start_ms
        while len(self.recovery.queue) > 0:
            result = self.run_next_recovery(cursor)
            if result is None:
                break
            results.append(result)
            if result.completed_at_ms is not None:
                cursor = max(cursor, result.completed_at_ms)
        return results

    def store_object(
        self,
        object_id: str,
        payload: bytes | str,
        *,
        producer_task_id: str,
        lineage_id: str,
        now_ms: int,
        object_epoch: int | None = None,
        pinned: bool = False,
        register_ref: bool = False,
        owner_actor_id: str = "",
    ) -> ObjectRef:
        ref = self.object_store.put_object(
            object_id,
            payload,
            producer_task_id=producer_task_id,
            lineage_id=lineage_id,
            now_ms=now_ms,
            object_epoch=object_epoch,
            pinned=pinned,
        )
        if register_ref:
            self.object_ref_registry.register(ref, owner_actor_id or "system", producer_task_id, now_ms)
        self.lineage.add_node(
            f"object:{ref.key()}",
            "object",
            ref.to_dict(),
            now_ms=now_ms,
        )
        return ref

    def create_checkpoint(
        self,
        actor_id: str,
        *,
        now_ms: int,
        object_refs: tuple[ObjectRef, ...] | list[ObjectRef] = (),
        checkpoint_id: str | None = None,
        lineage_root: str | None = None,
    ) -> Any:
        instance = self.directory.active_instances[actor_id]
        state = instance.checkpoint_state()
        checkpoint_id = checkpoint_id or f"ckpt-{actor_id}-g{instance.generation}-seq{instance.revision}"
        parent = self.checkpoints.latest_for_actor(actor_id)
        root = lineage_root or (parent.lineage_root if parent else f"lineage-{actor_id}")
        checkpoint = build_checkpoint(
            checkpoint_id=checkpoint_id,
            actor_id=actor_id,
            source_generation=instance.generation,
            seq=instance.revision,
            created_at_ms=now_ms,
            state=state,
            object_refs=object_refs,
            object_store=self.object_store,
            parent_checkpoint_id=parent.checkpoint_id if parent else None,
            lineage_root=root,
        )
        self.checkpoints.save(checkpoint)
        self.lineage.add_node(checkpoint.checkpoint_id, "checkpoint", checkpoint.to_dict(), now_ms=now_ms)
        if parent is not None:
            self.lineage.add_edge(parent.checkpoint_id, checkpoint.checkpoint_id, "next_checkpoint")
        for ref in object_refs:
            self.lineage.add_edge(f"object:{ref.key()}", checkpoint.checkpoint_id, "included_in")
        self.record_event(
            "checkpoint_created",
            checkpoint_id=checkpoint.checkpoint_id,
            actor_id=actor_id,
            generation=instance.generation,
            seq=checkpoint.seq,
            object_count=len(object_refs),
            at_ms=now_ms,
        )
        return checkpoint

    def memory_report(self) -> dict[str, Any]:
        reports = {
            "actor": self.directory.actor_memory_report(),
            "tasks": self.task_ledger.stats_dict(),
            "object_references": self.object_ref_registry.stats_dict(),
            "object_store": self.object_store.stats_dict(),
            "recovery_queue": self.recovery.stats_dict(),
            "checkpoints": self.checkpoints.stats_dict(),
            "lineage": self.lineage.stats_dict(),
            "placement": self.placement.stats_dict(),
        }
        container_stats = [
            reports["actor"]["actor_generation_records"],
            reports["actor"]["actor_handles"],
            reports["tasks"],
            reports["object_references"],
            reports["recovery_queue"],
            reports["checkpoints"],
            reports["lineage"],
            reports["placement"],
        ]
        for actor_state in reports["actor"]["active_actor_states"]:
            container_stats.extend([actor_state["idempotency"], actor_state["effects"]])
        within = all(bool(stat.get("within_limits", True)) for stat in container_stats)
        within = within and reports["object_store"]["memory_within_limit"] and reports["object_store"]["disk_within_limit"]
        reports["within_hard_limits"] = within
        return reports
