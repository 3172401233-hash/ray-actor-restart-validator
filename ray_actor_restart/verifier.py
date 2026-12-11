"""Independent post-run invariant auditor."""

from __future__ import annotations

from typing import Any

from .model import (
    ACTOR_ACTIVE,
    GEN_RECORD_ACTIVE,
    TASK_PENDING,
    TASK_RUNNING,
)


class InvariantMonitor:
    def __init__(self, cluster: Any) -> None:
        self.cluster = cluster
        self.findings: list[dict[str, Any]] = []

    def add(self, code: str, message: str, **details: Any) -> None:
        self.findings.append({"code": code, "message": message, "details": details})

    def verify(self) -> list[dict[str, Any]]:
        self.findings.clear()
        self._verify_generation_uniqueness()
        self._verify_placement_binding()
        self._verify_checkpoints()
        self._verify_task_terminal_state()
        self._verify_memory_limits()
        self._verify_recovery_queue()
        self._verify_event_stream()
        return list(self.findings)

    def _verify_generation_uniqueness(self) -> None:
        directory = self.cluster.directory
        for actor_id, current_generation in directory.current_generation.items():
            state = directory.state.get(actor_id)
            active = directory.active_instances.get(actor_id)
            active_records = [
                record
                for record in directory.records.values()
                if record.actor_id == actor_id and record.status == GEN_RECORD_ACTIVE
            ]
            if state == ACTOR_ACTIVE:
                if active is None:
                    self.add("MISSING_ACTIVE_INSTANCE", f"{actor_id} is ACTIVE but has no instance", actor_id=actor_id)
                    continue
                if active.generation != current_generation:
                    self.add(
                        "ACTIVE_GENERATION_MISMATCH",
                        f"{actor_id} current={current_generation} instance={active.generation}",
                        actor_id=actor_id,
                        current=current_generation,
                        instance=active.generation,
                    )
                if len(active_records) != 1:
                    self.add(
                        "MULTIPLE_ACTIVE_GENERATIONS",
                        f"{actor_id} has {len(active_records)} ACTIVE generation records",
                        actor_id=actor_id,
                        generations=[record.generation for record in active_records],
                    )
                elif active_records[0].generation != current_generation:
                    self.add(
                        "ACTIVE_RECORD_MISMATCH",
                        f"{actor_id} active record generation {active_records[0].generation} != {current_generation}",
                    )
            elif state == "RECOVERING":
                self.add("ACTOR_LEFT_RECOVERING", f"{actor_id} remains RECOVERING at audit time", actor_id=actor_id)
            elif state == "RECOVERY_FAILED":
                self.add("ACTOR_RECOVERY_FAILED", f"{actor_id} is in RECOVERY_FAILED", actor_id=actor_id)

    def _verify_placement_binding(self) -> None:
        directory = self.cluster.directory
        placement = self.cluster.placement
        for actor_id, instance in directory.active_instances.items():
            group = placement.current_group(instance.pg_id)
            if group is None:
                self.add("MISSING_PLACEMENT_GROUP", f"{actor_id} references missing {instance.pg_id}", actor_id=actor_id)
                continue
            bundle = group.bundle_for(instance.bundle_id or "")
            if bundle is None:
                self.add("MISSING_PLACEMENT_BUNDLE", f"{actor_id} bundle {instance.bundle_id} absent", actor_id=actor_id)
                continue
            if instance.node_id != bundle.node_id:
                self.add(
                    "PLACEMENT_BINDING_MISMATCH",
                    f"{actor_id} on {instance.node_id}, bundle says {bundle.node_id}",
                    actor_id=actor_id,
                    actual_node=instance.node_id,
                    expected_node=bundle.node_id,
                )
            if instance.pg_generation != group.generation:
                self.add(
                    "PLACEMENT_GENERATION_MISMATCH",
                    f"{actor_id} bound pg {instance.pg_generation}, current {group.generation}",
                    actor_id=actor_id,
                )
            node = placement.nodes.get(instance.node_id or "")
            if node is not None and node.get("state") != "ALIVE":
                self.add("ACTOR_ON_FAILED_NODE", f"{actor_id} remains on {instance.node_id} ({node.get('state')})", actor_id=actor_id)

    def _verify_checkpoints(self) -> None:
        for checkpoint in self.cluster.checkpoints.checkpoints.values():
            errors = self.cluster.checkpoints.verify(checkpoint)
            for error in errors:
                self.add("CHECKPOINT_INVALID", error, checkpoint_id=checkpoint.checkpoint_id)

    def _verify_task_terminal_state(self) -> None:
        for record in self.cluster.task_ledger.records.values():
            if record.status in {TASK_PENDING, TASK_RUNNING}:
                self.add(
                    "TASK_NOT_TERMINAL",
                    f"task {record.task_id} remains {record.status}",
                    task_id=record.task_id,
                    status=record.status,
                )

    def _verify_memory_limits(self) -> None:
        report = self.cluster.memory_report()
        if not report["within_hard_limits"]:
            self.add("MEMORY_LIMIT_VIOLATION", "one or more bounded containers exceeded hard limits", report=report)

    def _verify_recovery_queue(self) -> None:
        stats = self.cluster.recovery.stats_dict()
        if stats["failed"]:
            self.add("RECOVERY_FAILURES", f"{stats['failed']} recovery request(s) failed", stats=stats)
        if stats["max_elapsed_ms"] > self.cluster.limits.recovery_deadline_ms:
            self.add(
                "RECOVERY_DEADLINE_EXCEEDED",
                f"max recovery {stats['max_elapsed_ms']}ms > {self.cluster.limits.recovery_deadline_ms}ms",
                stats=stats,
            )

    def _verify_event_stream(self) -> None:
        current_generations = self.cluster.directory.current_generation
        for event in self.cluster.events:
            if event.get("type") == "completion_accepted":
                actor_id = event.get("actor_id")
                if event.get("generation") != current_generations.get(actor_id):
                    self.add(
                        "OLD_COMPLETION_ACCEPTED",
                        f"event {event.get('seq')} accepted generation {event.get('generation')} for current {current_generations.get(actor_id)}",
                        event=event,
                    )


def audit_cluster(cluster: Any) -> list[dict[str, Any]]:
    return InvariantMonitor(cluster).verify()
