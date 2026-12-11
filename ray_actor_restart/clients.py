"""Small client simulator that retains old handles and can rebind."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .cluster import RayCluster
from .model import ActorHandle, TaskRequest, TaskResult


@dataclass
class ClientSimulator:
    client_id: str
    cluster: RayCluster
    handle: ActorHandle | None = None
    results: list[TaskResult] = field(default_factory=list)
    rejected_calls: list[dict[str, Any]] = field(default_factory=list)

    def bind(self, handle: ActorHandle) -> "ClientSimulator":
        self.handle = handle
        return self

    def refresh(self, actor_id: str, now_ms: int) -> ActorHandle:
        self.handle = self.cluster.get_handle(actor_id, now_ms)
        return self.handle

    def call(self, request: TaskRequest, now_ms: int) -> TaskResult:
        if self.handle is None:
            raise ValueError(f"client {self.client_id} has no actor handle")
        request = TaskRequest(
            task_id=request.task_id,
            actor_id=request.actor_id,
            method=request.method,
            args=request.args,
            idempotency_key=request.idempotency_key,
            submitted_at_ms=request.submitted_at_ms,
            handle_generation=self.handle.generation,
            object_refs=request.object_refs,
            retry_policy=request.retry_policy,
            max_attempts=request.max_attempts,
            client_id=self.client_id,
        )
        try:
            result = self.cluster.submit(self.handle, request, now_ms)
            self.results.append(result)
            return result
        except Exception as exc:
            self.rejected_calls.append(
                {
                    "client_id": self.client_id,
                    "task_id": request.task_id,
                    "handle_generation": self.handle.generation,
                    "error_code": getattr(exc, "code", type(exc).__name__),
                    "error": str(exc),
                    "at_ms": now_ms,
                }
            )
            raise

    def last_result(self) -> TaskResult | None:
        return self.results[-1] if self.results else None
