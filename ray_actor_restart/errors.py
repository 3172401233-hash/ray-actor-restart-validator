"""Typed failures used by the deterministic Ray actor restart model."""

from __future__ import annotations


class RayRestartError(Exception):
    """Base class for all validator failures."""

    code = "RAY_RESTART_ERROR"

    def __init__(self, message: str, *, code: str | None = None, details: dict | None = None) -> None:
        super().__init__(message)
        if code:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> dict:
        return {"code": self.code, "message": str(self), "details": self.details}


class CapacityExceeded(RayRestartError):
    code = "CAPACITY_EXCEEDED"


class FenceViolation(RayRestartError):
    code = "FENCE_VIOLATION"


class StaleHandleError(FenceViolation):
    code = "STALE_HANDLE_GENERATION"


class StaleCompletionError(FenceViolation):
    code = "STALE_COMPLETION_GENERATION"


class GenerationConflictError(FenceViolation):
    code = "GENERATION_CONFLICT"


class CheckpointError(RayRestartError):
    code = "CHECKPOINT_INVALID"


class ObjectRefError(RayRestartError):
    code = "OBJECT_REFERENCE_INVALID"


class PlacementError(RayRestartError):
    code = "PLACEMENT_UNAVAILABLE"


class RecoveryDeadlineError(RayRestartError):
    code = "RECOVERY_DEADLINE_EXCEEDED"


class TaskExecutionError(RayRestartError):
    code = "TASK_EXECUTION_FAILED"

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = True,
        code: str | None = None,
        details: dict | None = None,
    ) -> None:
        super().__init__(message, code=code, details=details)
        self.retryable = retryable
