"""Bounded task ledger and task-state reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedMap
from .limits import ResourceLimits
from .model import (
    TASK_FAILED,
    TASK_LOST,
    TASK_PENDING,
    TASK_RUNNING,
    TASK_SUCCEEDED,
    TASK_DEDUPED,
    TaskRequest,
    TaskResult,
)


@dataclass
class TaskRecord:
    task_id: str
    actor_id: str
    idempotency_key: str
    submitted_generation: int
    status: str
    request: dict[str, Any]
    result: dict[str, Any] | None = None
    attempts: int = 1
    created_at_ms: int = 0
    updated_at_ms: int = 0
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "actor_id": self.actor_id,
            "idempotency_key": self.idempotency_key,
            "submitted_generation": self.submitted_generation,
            "status": self.status,
            "request": self.request,
            "result": self.result,
            "attempts": self.attempts,
            "created_at_ms": self.created_at_ms,
            "updated_at_ms": self.updated_at_ms,
            "notes": self.notes,
        }


class TaskLedger:
    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self.records = BoundedMap(
            "task_records",
            limits.task_records_max_entries,
            limits.task_records_max_bytes,
            entry_overhead=192,
        )
        self.admitted = 0
        self.completed = 0
        self.lost = 0

    def admit(self, request: TaskRequest, now_ms: int) -> TaskRecord:
        existing = self.records.peek(request.task_id)
        if existing is not None:
            existing.attempts += 1
            existing.updated_at_ms = now_ms
            self.records.put(request.task_id, existing)
            return existing
        record = TaskRecord(
            task_id=request.task_id,
            actor_id=request.actor_id,
            idempotency_key=request.idempotency_key,
            submitted_generation=request.handle_generation,
            status=TASK_PENDING,
            request=request.to_dict(),
            created_at_ms=now_ms,
            updated_at_ms=now_ms,
        )
        self.records.put(request.task_id, record)
        self.admitted += 1
        return record

    def mark_running(self, task_id: str, now_ms: int) -> TaskRecord | None:
        record = self.records.peek(task_id)
        if record is None:
            return None
        record.status = TASK_RUNNING
        record.updated_at_ms = now_ms
        self.records.put(task_id, record)
        return record

    def complete(self, task_id: str, result: TaskResult, now_ms: int) -> TaskRecord | None:
        record = self.records.peek(task_id)
        if record is None:
            return None
        record.result = result.to_dict()
        record.updated_at_ms = now_ms
        if not result.ok:
            record.status = TASK_FAILED
        elif result.idempotent_replay:
            record.status = TASK_DEDUPED
        else:
            record.status = TASK_SUCCEEDED
        self.records.put(task_id, record)
        self.completed += 1
        return record

    def mark_lost_for_generation(self, actor_id: str, generation: int, now_ms: int) -> list[TaskRecord]:
        lost: list[TaskRecord] = []
        for record in self.records.values():
            if (
                record.actor_id == actor_id
                and record.submitted_generation == generation
                and record.status in {TASK_PENDING, TASK_RUNNING}
            ):
                record.status = TASK_LOST
                record.updated_at_ms = now_ms
                record.notes.append("actor generation failed before durable completion")
                self.records.put(record.task_id, record)
                lost.append(record)
                self.lost += 1
        return lost

    def get(self, task_id: str) -> TaskRecord | None:
        return self.records.peek(task_id)

    def stats_dict(self) -> dict[str, Any]:
        stats = self.records.stats_dict()
        stats.update({"admitted": self.admitted, "completed": self.completed, "lost": self.lost})
        return stats
