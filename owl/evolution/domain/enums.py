"""Stable serialized values used by the Evolution domain model."""

from enum import Enum


class StringEnum(str, Enum):
    """Enum whose name and persisted string value intentionally match."""

    def __str__(self) -> str:
        return self.value


class RunStatus(StringEnum):
    CREATED = "CREATED"
    PLANNING = "PLANNING"
    RUNNING = "RUNNING"
    PAUSING = "PAUSING"
    PAUSED = "PAUSED"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    RECOVERING = "RECOVERING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TaskStatus(StringEnum):
    CREATED = "CREATED"
    READY = "READY"
    BLOCKED = "BLOCKED"
    DISPATCH_READY = "DISPATCH_READY"
    RUNNING = "RUNNING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    UNKNOWN = "UNKNOWN"


class AttemptStatus(StringEnum):
    CREATED = "CREATED"
    DISPATCH_READY = "DISPATCH_READY"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    UNKNOWN = "UNKNOWN"


class ToolExecutionStatus(StringEnum):
    PLANNED = "PLANNED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class CheckpointKind(StringEnum):
    DECOMPOSITION_COMMITTED = "DECOMPOSITION_COMMITTED"
    BEFORE_DISPATCH = "BEFORE_DISPATCH"
    WORKER_RESULT_RECORDED = "WORKER_RESULT_RECORDED"
    RECOVERY_APPLIED = "RECOVERY_APPLIED"
    COMPOSITION_COMMITTED = "COMPOSITION_COMMITTED"
    MANUAL_PAUSE = "MANUAL_PAUSE"
    APPROVAL_WAIT = "APPROVAL_WAIT"
    RUN_TERMINAL = "RUN_TERMINAL"


class ApprovalStatus(StringEnum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


class WorkerStatus(StringEnum):
    PROPOSED = "PROPOSED"
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    REMOVED = "REMOVED"
    FAILED = "FAILED"
    QUARANTINED = "QUARANTINED"


class RegistryWorkerStatus(StringEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"
    DRAINING = "DRAINING"
    RETIRED = "RETIRED"


class CapacityReservationStatus(StringEnum):
    RESERVED = "RESERVED"
    RELEASED = "RELEASED"


class DrainStatus(StringEnum):
    DRAINING = "DRAINING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"


class ToolPolicy(StringEnum):
    READ_ONLY = "READ_ONLY"
    IDEMPOTENT = "IDEMPOTENT"
    SIDE_EFFECT = "SIDE_EFFECT"
