"""Pure state-transition rules and cross-entity completion guards."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from enum import Enum
from typing import Optional, TypeVar

from .enums import (
    ApprovalStatus,
    AttemptStatus,
    RegistryWorkerStatus,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    WorkerStatus,
)
from .models import DurableTask, TaskAttempt, ToolExecution

StatusT = TypeVar("StatusT", bound=Enum)


class DomainTransitionError(ValueError):
    """Base class for rejected domain transitions."""


class StateConflictError(DomainTransitionError):
    """The caller's expected state does not match current state."""


class VersionConflictError(DomainTransitionError):
    """The caller's expected version does not match current version."""


class IllegalTransitionError(DomainTransitionError):
    """The requested edge is absent from the state machine."""


class TerminalStateError(DomainTransitionError):
    """A terminal state cannot be overwritten."""


class TransitionGuardError(DomainTransitionError):
    """A legal edge lacks its required explicit authorization/evidence."""


RUN_TRANSITIONS: Mapping[RunStatus, frozenset[RunStatus]] = {
    RunStatus.CREATED: frozenset({RunStatus.PLANNING, RunStatus.CANCELLED}),
    RunStatus.PLANNING: frozenset(
        {
            RunStatus.RUNNING,
            RunStatus.WAITING_APPROVAL,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }
    ),
    RunStatus.RUNNING: frozenset(
        {
            RunStatus.PAUSING,
            RunStatus.WAITING_APPROVAL,
            RunStatus.RECOVERING,
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }
    ),
    RunStatus.PAUSING: frozenset(
        {RunStatus.PAUSED, RunStatus.FAILED, RunStatus.CANCELLED}
    ),
    RunStatus.PAUSED: frozenset(
        {RunStatus.RECOVERING, RunStatus.CANCELLED}
    ),
    RunStatus.WAITING_APPROVAL: frozenset(
        {
            RunStatus.RUNNING,
            RunStatus.RECOVERING,
            RunStatus.PAUSED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }
    ),
    RunStatus.RECOVERING: frozenset(
        {
            RunStatus.RUNNING,
            RunStatus.WAITING_APPROVAL,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }
    ),
    RunStatus.SUCCEEDED: frozenset(),
    RunStatus.FAILED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
}

TASK_TRANSITIONS: Mapping[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.CREATED: frozenset(
        {TaskStatus.READY, TaskStatus.BLOCKED, TaskStatus.CANCELLED}
    ),
    TaskStatus.READY: frozenset(
        {
            TaskStatus.BLOCKED,
            TaskStatus.DISPATCH_READY,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.BLOCKED: frozenset(
        {TaskStatus.READY, TaskStatus.CANCELLED}
    ),
    TaskStatus.DISPATCH_READY: frozenset(
        {
            TaskStatus.RUNNING,
            TaskStatus.READY,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.UNKNOWN,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.UNKNOWN,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.WAITING_APPROVAL: frozenset(
        {
            TaskStatus.READY,
            TaskStatus.DISPATCH_READY,
            TaskStatus.RUNNING,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.UNKNOWN: frozenset(
        {
            TaskStatus.READY,
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.SUCCEEDED: frozenset(),
    TaskStatus.FAILED: frozenset({TaskStatus.READY}),
    TaskStatus.CANCELLED: frozenset(),
}

ATTEMPT_TRANSITIONS: Mapping[AttemptStatus, frozenset[AttemptStatus]] = {
    AttemptStatus.CREATED: frozenset(
        {AttemptStatus.DISPATCH_READY, AttemptStatus.CANCELLED}
    ),
    AttemptStatus.DISPATCH_READY: frozenset(
        {
            AttemptStatus.RUNNING,
            AttemptStatus.UNKNOWN,
            AttemptStatus.CANCELLED,
        }
    ),
    AttemptStatus.RUNNING: frozenset(
        {
            AttemptStatus.SUCCEEDED,
            AttemptStatus.FAILED,
            AttemptStatus.UNKNOWN,
            AttemptStatus.CANCELLED,
        }
    ),
    AttemptStatus.UNKNOWN: frozenset(
        {
            AttemptStatus.SUCCEEDED,
            AttemptStatus.FAILED,
            AttemptStatus.CANCELLED,
        }
    ),
    AttemptStatus.SUCCEEDED: frozenset(),
    AttemptStatus.FAILED: frozenset(),
    AttemptStatus.CANCELLED: frozenset(),
}

TOOL_EXECUTION_TRANSITIONS: Mapping[
    ToolExecutionStatus, frozenset[ToolExecutionStatus]
] = {
    ToolExecutionStatus.PLANNED: frozenset({ToolExecutionStatus.RUNNING}),
    ToolExecutionStatus.RUNNING: frozenset(
        {
            ToolExecutionStatus.SUCCEEDED,
            ToolExecutionStatus.FAILED,
            ToolExecutionStatus.UNKNOWN,
        }
    ),
    ToolExecutionStatus.UNKNOWN: frozenset(
        {ToolExecutionStatus.SUCCEEDED, ToolExecutionStatus.FAILED}
    ),
    ToolExecutionStatus.SUCCEEDED: frozenset(),
    ToolExecutionStatus.FAILED: frozenset(),
}

APPROVAL_TRANSITIONS: Mapping[ApprovalStatus, frozenset[ApprovalStatus]] = {
    ApprovalStatus.PENDING: frozenset(
        {
            ApprovalStatus.APPROVED,
            ApprovalStatus.REJECTED,
            ApprovalStatus.EXPIRED,
            ApprovalStatus.CANCELLED,
        }
    ),
    ApprovalStatus.APPROVED: frozenset(),
    ApprovalStatus.REJECTED: frozenset(),
    ApprovalStatus.EXPIRED: frozenset(),
    ApprovalStatus.CANCELLED: frozenset(),
}

WORKER_TRANSITIONS: Mapping[WorkerStatus, frozenset[WorkerStatus]] = {
    WorkerStatus.PROPOSED: frozenset(
        {WorkerStatus.ACTIVE, WorkerStatus.FAILED, WorkerStatus.REMOVED}
    ),
    WorkerStatus.ACTIVE: frozenset(
        {
            WorkerStatus.DRAINING,
            WorkerStatus.FAILED,
            WorkerStatus.QUARANTINED,
        }
    ),
    WorkerStatus.DRAINING: frozenset(
        {
            WorkerStatus.ACTIVE,
            WorkerStatus.REMOVED,
            WorkerStatus.FAILED,
            WorkerStatus.QUARANTINED,
        }
    ),
    WorkerStatus.QUARANTINED: frozenset(
        {WorkerStatus.ACTIVE, WorkerStatus.DRAINING, WorkerStatus.REMOVED}
    ),
    WorkerStatus.FAILED: frozenset({WorkerStatus.REMOVED}),
    WorkerStatus.REMOVED: frozenset(),
}

REGISTRY_WORKER_TRANSITIONS: Mapping[
    RegistryWorkerStatus, frozenset[RegistryWorkerStatus]
] = {
    RegistryWorkerStatus.ACTIVE: frozenset(
        {
            RegistryWorkerStatus.INACTIVE,
            RegistryWorkerStatus.DRAINING,
            RegistryWorkerStatus.RETIRED,
        }
    ),
    RegistryWorkerStatus.INACTIVE: frozenset(
        {
            RegistryWorkerStatus.ACTIVE,
            RegistryWorkerStatus.DRAINING,
            RegistryWorkerStatus.RETIRED,
        }
    ),
    RegistryWorkerStatus.DRAINING: frozenset(
        {RegistryWorkerStatus.INACTIVE, RegistryWorkerStatus.RETIRED}
    ),
    RegistryWorkerStatus.RETIRED: frozenset(),
}

RUN_TERMINAL = frozenset(
    {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED}
)
TASK_TERMINAL = frozenset(
    {TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.CANCELLED}
)
ATTEMPT_TERMINAL = frozenset(
    {AttemptStatus.SUCCEEDED, AttemptStatus.FAILED, AttemptStatus.CANCELLED}
)
TOOL_TERMINAL = frozenset(
    {ToolExecutionStatus.SUCCEEDED, ToolExecutionStatus.FAILED}
)
APPROVAL_TERMINAL = frozenset(
    {
        ApprovalStatus.APPROVED,
        ApprovalStatus.REJECTED,
        ApprovalStatus.EXPIRED,
        ApprovalStatus.CANCELLED,
    }
)
WORKER_TERMINAL = frozenset({WorkerStatus.REMOVED})


def _transition(
    *,
    entity: str,
    current: StatusT,
    target: StatusT,
    transitions: Mapping[StatusT, frozenset[StatusT]],
    terminal: frozenset[StatusT],
    expected_status: Optional[StatusT] = None,
    current_version: Optional[int] = None,
    expected_version: Optional[int] = None,
) -> StatusT:
    if expected_status is not None and current != expected_status:
        raise StateConflictError(
            f"{entity} expected {expected_status.value}, found {current.value}"
        )
    if expected_version is not None:
        if current_version is None:
            raise VersionConflictError(
                f"{entity} current_version is required with expected_version"
            )
        if current_version != expected_version:
            raise VersionConflictError(
                f"{entity} expected version {expected_version}, "
                f"found {current_version}"
            )
    if current == target:
        return current
    if current in terminal:
        raise TerminalStateError(
            f"{entity} terminal state {current.value} cannot become "
            f"{target.value}"
        )
    if target not in transitions[current]:
        raise IllegalTransitionError(
            f"illegal {entity} transition {current.value} -> {target.value}"
        )
    return target


def transition_run_status(
    current: RunStatus,
    target: RunStatus,
    *,
    expected_status: Optional[RunStatus] = None,
    current_version: Optional[int] = None,
    expected_version: Optional[int] = None,
    approval_resolved: bool = False,
) -> RunStatus:
    if (
        current is RunStatus.WAITING_APPROVAL
        and target is not RunStatus.CANCELLED
        and current != target
        and not approval_resolved
    ):
        raise TransitionGuardError(
            "run cannot leave WAITING_APPROVAL without an approval decision"
        )
    return _transition(
        entity="run",
        current=current,
        target=target,
        transitions=RUN_TRANSITIONS,
        terminal=RUN_TERMINAL,
        expected_status=expected_status,
        current_version=current_version,
        expected_version=expected_version,
    )


def transition_task_status(
    current: TaskStatus,
    target: TaskStatus,
    *,
    expected_status: Optional[TaskStatus] = None,
    current_version: Optional[int] = None,
    expected_version: Optional[int] = None,
    approval_resolved: bool = False,
    reconciliation_resolved: bool = False,
    recovery_authorized: bool = False,
) -> TaskStatus:
    if current is TaskStatus.FAILED and target is TaskStatus.READY:
        if not recovery_authorized:
            raise TerminalStateError(
                "failed task requires explicit recovery authorization"
            )
        terminal = frozenset(
            {TaskStatus.SUCCEEDED, TaskStatus.CANCELLED}
        )
    else:
        terminal = TASK_TERMINAL
    if (
        current is TaskStatus.WAITING_APPROVAL
        and target is not TaskStatus.CANCELLED
        and current != target
        and not approval_resolved
    ):
        raise TransitionGuardError(
            "task cannot leave WAITING_APPROVAL without an approval decision"
        )
    if (
        current is TaskStatus.UNKNOWN
        and target is not TaskStatus.WAITING_APPROVAL
        and current != target
        and not reconciliation_resolved
    ):
        raise TransitionGuardError(
            "UNKNOWN task requires reconciliation before resolution"
        )
    return _transition(
        entity="task",
        current=current,
        target=target,
        transitions=TASK_TRANSITIONS,
        terminal=terminal,
        expected_status=expected_status,
        current_version=current_version,
        expected_version=expected_version,
    )


def transition_attempt_status(
    current: AttemptStatus,
    target: AttemptStatus,
    *,
    expected_status: Optional[AttemptStatus] = None,
    reconciliation_resolved: bool = False,
) -> AttemptStatus:
    if (
        current is AttemptStatus.UNKNOWN
        and current != target
        and not reconciliation_resolved
    ):
        raise TransitionGuardError(
            "UNKNOWN attempt requires reconciliation before resolution"
        )
    return _transition(
        entity="attempt",
        current=current,
        target=target,
        transitions=ATTEMPT_TRANSITIONS,
        terminal=ATTEMPT_TERMINAL,
        expected_status=expected_status,
    )


def transition_tool_execution_status(
    current: ToolExecutionStatus,
    target: ToolExecutionStatus,
    *,
    expected_status: Optional[ToolExecutionStatus] = None,
    reconciliation_resolved: bool = False,
) -> ToolExecutionStatus:
    if (
        current is ToolExecutionStatus.UNKNOWN
        and current != target
        and not reconciliation_resolved
    ):
        raise TransitionGuardError(
            "UNKNOWN tool execution requires reconciliation before resolution"
        )
    return _transition(
        entity="tool execution",
        current=current,
        target=target,
        transitions=TOOL_EXECUTION_TRANSITIONS,
        terminal=TOOL_TERMINAL,
        expected_status=expected_status,
    )


def transition_approval_status(
    current: ApprovalStatus,
    target: ApprovalStatus,
    *,
    expected_status: Optional[ApprovalStatus] = None,
) -> ApprovalStatus:
    return _transition(
        entity="approval",
        current=current,
        target=target,
        transitions=APPROVAL_TRANSITIONS,
        terminal=APPROVAL_TERMINAL,
        expected_status=expected_status,
    )


def transition_worker_status(
    current: WorkerStatus,
    target: WorkerStatus,
    *,
    expected_status: Optional[WorkerStatus] = None,
    current_version: Optional[int] = None,
    expected_version: Optional[int] = None,
    in_flight_tasks: int = 0,
) -> WorkerStatus:
    if in_flight_tasks < 0:
        raise TransitionGuardError("in_flight_tasks must not be negative")
    if (
        current is WorkerStatus.DRAINING
        and target is WorkerStatus.REMOVED
        and in_flight_tasks != 0
    ):
        raise TransitionGuardError(
            "draining worker cannot be removed with in-flight tasks"
        )
    return _transition(
        entity="worker",
        current=current,
        target=target,
        transitions=WORKER_TRANSITIONS,
        terminal=WORKER_TERMINAL,
        expected_status=expected_status,
        current_version=current_version,
        expected_version=expected_version,
    )


def transition_registry_worker_status(
    current: RegistryWorkerStatus,
    target: RegistryWorkerStatus,
    *,
    expected_status: Optional[RegistryWorkerStatus] = None,
    current_version: Optional[int] = None,
    expected_version: Optional[int] = None,
    active_attempts: int = 0,
) -> RegistryWorkerStatus:
    if active_attempts < 0:
        raise TransitionGuardError("active_attempts must not be negative")
    if target is RegistryWorkerStatus.RETIRED and active_attempts != 0:
        raise TransitionGuardError(
            "worker cannot retire with active or unknown attempts"
        )
    return _transition(
        entity="registry worker",
        current=current,
        target=target,
        transitions=REGISTRY_WORKER_TRANSITIONS,
        terminal=frozenset({RegistryWorkerStatus.RETIRED}),
        expected_status=expected_status,
        current_version=current_version,
        expected_version=expected_version,
    )


def is_task_completion_ready(
    task: DurableTask,
    attempts: list[TaskAttempt],
    tool_executions: list[ToolExecution],
    required_dependencies: list[DurableTask],
    *,
    validation_passed: bool = True,
    children_composed: bool = True,
) -> bool:
    """Check durable completion evidence without consulting chat history."""

    if task.result is None or task.result_hash is None:
        return False
    actual_hash = hashlib.sha256(task.result.encode("utf-8")).hexdigest()
    if actual_hash != task.result_hash:
        return False
    task_attempts = [attempt for attempt in attempts if attempt.task_id == task.id]
    if not any(attempt.status is AttemptStatus.SUCCEEDED for attempt in task_attempts):
        return False
    task_attempt_ids = {attempt.id for attempt in task_attempts}
    relevant_tools = [
        tool for tool in tool_executions if tool.attempt_id in task_attempt_ids
    ]
    if any(
        tool.status
        in {ToolExecutionStatus.PLANNED, ToolExecutionStatus.RUNNING, ToolExecutionStatus.UNKNOWN}
        for tool in relevant_tools
    ):
        return False
    if any(
        dependency.required and dependency.status is not TaskStatus.SUCCEEDED
        for dependency in required_dependencies
    ):
        return False
    return validation_passed and children_composed


def can_run_succeed(
    tasks: list[DurableTask], tool_executions: list[ToolExecution]
) -> bool:
    """Required tasks and uncertain/in-flight tools block Run success."""

    return all(
        not task.required or task.status is TaskStatus.SUCCEEDED
        for task in tasks
    ) and all(
        tool.status
        not in {
            ToolExecutionStatus.PLANNED,
            ToolExecutionStatus.RUNNING,
            ToolExecutionStatus.UNKNOWN,
        }
        for tool in tool_executions
    )
