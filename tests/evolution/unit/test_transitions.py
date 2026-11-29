"""Executable state-machine contract for the T1 domain layer."""

import hashlib
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
    WorkerStatus,
)
from owl.evolution.domain.models import DurableTask, TaskAttempt, ToolExecution
from owl.evolution.domain.transitions import (
    APPROVAL_TRANSITIONS,
    ATTEMPT_TRANSITIONS,
    RUN_TRANSITIONS,
    TASK_TRANSITIONS,
    TOOL_EXECUTION_TRANSITIONS,
    WORKER_TRANSITIONS,
    IllegalTransitionError,
    StateConflictError,
    TerminalStateError,
    TransitionGuardError,
    VersionConflictError,
    can_run_succeed,
    is_task_completion_ready,
    transition_approval_status,
    transition_attempt_status,
    transition_run_status,
    transition_task_status,
    transition_tool_execution_status,
    transition_worker_status,
)


def uid() -> str:
    return str(uuid4())


def test_every_declared_run_transition_is_executable():
    for current, targets in RUN_TRANSITIONS.items():
        for target in targets:
            assert transition_run_status(
                current,
                target,
                approval_resolved=current is RunStatus.WAITING_APPROVAL,
            ) is target


def test_every_declared_task_transition_is_executable():
    for current, targets in TASK_TRANSITIONS.items():
        for target in targets:
            assert transition_task_status(
                current,
                target,
                approval_resolved=current is TaskStatus.WAITING_APPROVAL,
                reconciliation_resolved=current is TaskStatus.UNKNOWN,
                recovery_authorized=current is TaskStatus.FAILED,
            ) is target


def test_every_declared_attempt_transition_is_executable():
    for current, targets in ATTEMPT_TRANSITIONS.items():
        for target in targets:
            assert transition_attempt_status(
                current,
                target,
                reconciliation_resolved=current is AttemptStatus.UNKNOWN,
            ) is target


def test_every_declared_tool_transition_is_executable():
    for current, targets in TOOL_EXECUTION_TRANSITIONS.items():
        for target in targets:
            assert transition_tool_execution_status(
                current,
                target,
                reconciliation_resolved=current is ToolExecutionStatus.UNKNOWN,
            ) is target


def test_every_declared_approval_transition_is_executable():
    for current, targets in APPROVAL_TRANSITIONS.items():
        for target in targets:
            assert transition_approval_status(current, target) is target


def test_every_declared_worker_transition_is_executable():
    for current, targets in WORKER_TRANSITIONS.items():
        for target in targets:
            assert transition_worker_status(current, target) is target


@pytest.mark.parametrize(
    "operation",
    [
        lambda: transition_run_status(RunStatus.CREATED, RunStatus.SUCCEEDED),
        lambda: transition_task_status(TaskStatus.BLOCKED, TaskStatus.RUNNING),
        lambda: transition_attempt_status(AttemptStatus.CREATED, AttemptStatus.SUCCEEDED),
        lambda: transition_tool_execution_status(ToolExecutionStatus.PLANNED, ToolExecutionStatus.SUCCEEDED),
        lambda: transition_worker_status(WorkerStatus.PROPOSED, WorkerStatus.DRAINING),
    ],
)
def test_illegal_transitions_are_rejected(operation):
    with pytest.raises(IllegalTransitionError):
        operation()


@pytest.mark.parametrize(
    "operation",
    [
        lambda: transition_run_status(RunStatus.SUCCEEDED, RunStatus.RUNNING),
        lambda: transition_run_status(RunStatus.FAILED, RunStatus.RUNNING),
        lambda: transition_task_status(TaskStatus.SUCCEEDED, TaskStatus.READY),
        lambda: transition_task_status(TaskStatus.CANCELLED, TaskStatus.READY),
        lambda: transition_attempt_status(AttemptStatus.FAILED, AttemptStatus.RUNNING),
        lambda: transition_tool_execution_status(ToolExecutionStatus.SUCCEEDED, ToolExecutionStatus.RUNNING),
        lambda: transition_approval_status(ApprovalStatus.APPROVED, ApprovalStatus.PENDING),
        lambda: transition_worker_status(WorkerStatus.REMOVED, WorkerStatus.ACTIVE),
    ],
)
def test_terminal_states_cannot_be_overwritten(operation):
    with pytest.raises(TerminalStateError):
        operation()


def test_same_state_event_is_an_idempotent_noop_even_for_terminal_state():
    assert (
        transition_run_status(RunStatus.SUCCEEDED, RunStatus.SUCCEEDED)
        is RunStatus.SUCCEEDED
    )
    assert (
        transition_task_status(TaskStatus.FAILED, TaskStatus.FAILED)
        is TaskStatus.FAILED
    )


def test_expected_state_and_version_conflicts_are_explicit():
    with pytest.raises(StateConflictError, match="expected CREATED"):
        transition_run_status(
            RunStatus.RUNNING,
            RunStatus.SUCCEEDED,
            expected_status=RunStatus.CREATED,
        )
    with pytest.raises(VersionConflictError, match="expected version 2"):
        transition_run_status(
            RunStatus.RUNNING,
            RunStatus.SUCCEEDED,
            current_version=3,
            expected_version=2,
        )
    assert transition_run_status(
        RunStatus.RUNNING,
        RunStatus.SUCCEEDED,
        current_version=3,
        expected_version=3,
    ) is RunStatus.SUCCEEDED


@pytest.mark.parametrize(
    "operation",
    [
        lambda: transition_run_status(RunStatus.WAITING_APPROVAL, RunStatus.RUNNING),
        lambda: transition_task_status(TaskStatus.WAITING_APPROVAL, TaskStatus.READY),
    ],
)
def test_waiting_approval_cannot_be_bypassed(operation):
    with pytest.raises(TransitionGuardError, match="approval"):
        operation()


def test_approval_decision_allows_waiting_state_to_progress():
    assert transition_run_status(
        RunStatus.WAITING_APPROVAL,
        RunStatus.RUNNING,
        approval_resolved=True,
    ) is RunStatus.RUNNING
    assert transition_task_status(
        TaskStatus.WAITING_APPROVAL,
        TaskStatus.READY,
        approval_resolved=True,
    ) is TaskStatus.READY


@pytest.mark.parametrize(
    "operation",
    [
        lambda: transition_task_status(TaskStatus.UNKNOWN, TaskStatus.FAILED),
        lambda: transition_attempt_status(AttemptStatus.UNKNOWN, AttemptStatus.FAILED),
        lambda: transition_tool_execution_status(ToolExecutionStatus.UNKNOWN, ToolExecutionStatus.FAILED),
    ],
)
def test_unknown_is_not_automatically_failed(operation):
    with pytest.raises(TransitionGuardError, match="reconciliation"):
        operation()


def test_reconciliation_can_resolve_unknown_to_success_or_failure():
    assert transition_task_status(
        TaskStatus.UNKNOWN,
        TaskStatus.SUCCEEDED,
        reconciliation_resolved=True,
    ) is TaskStatus.SUCCEEDED
    assert transition_attempt_status(
        AttemptStatus.UNKNOWN,
        AttemptStatus.FAILED,
        reconciliation_resolved=True,
    ) is AttemptStatus.FAILED
    assert transition_tool_execution_status(
        ToolExecutionStatus.UNKNOWN,
        ToolExecutionStatus.SUCCEEDED,
        reconciliation_resolved=True,
    ) is ToolExecutionStatus.SUCCEEDED


def test_failed_task_requires_explicit_recovery_authorization():
    with pytest.raises(TerminalStateError, match="recovery"):
        transition_task_status(TaskStatus.FAILED, TaskStatus.READY)
    assert transition_task_status(
        TaskStatus.FAILED,
        TaskStatus.READY,
        recovery_authorized=True,
    ) is TaskStatus.READY


def test_worker_draining_can_reactivate_or_remove_only_when_drained():
    assert transition_worker_status(
        WorkerStatus.DRAINING, WorkerStatus.ACTIVE, in_flight_tasks=2
    ) is WorkerStatus.ACTIVE
    with pytest.raises(TransitionGuardError, match="in-flight"):
        transition_worker_status(
            WorkerStatus.DRAINING,
            WorkerStatus.REMOVED,
            in_flight_tasks=1,
        )
    assert transition_worker_status(
        WorkerStatus.DRAINING, WorkerStatus.REMOVED, in_flight_tasks=0
    ) is WorkerStatus.REMOVED


def completion_entities(tool_status=ToolExecutionStatus.SUCCEEDED):
    run_id, task_id, attempt_id = uid(), uid(), uid()
    result = "verified output"
    task = DurableTask(
        id=task_id,
        run_id=run_id,
        content="work",
        original_content="work",
        status=TaskStatus.RUNNING,
        result=result,
        result_hash=hashlib.sha256(result.encode()).hexdigest(),
    )
    attempt = TaskAttempt(
        id=attempt_id,
        run_id=run_id,
        task_id=task_id,
        attempt_no=1,
        worker_id=uid(),
        status=AttemptStatus.SUCCEEDED,
    )
    tool = ToolExecution(
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        tool_name="test",
        tool_version="1",
        policy=ToolPolicy.READ_ONLY,
        idempotency_key="test:1",
        args_hash="a" * 64,
        status=tool_status,
    )
    dependency = DurableTask(
        run_id=run_id,
        content="dependency",
        original_content="dependency",
        status=TaskStatus.SUCCEEDED,
    )
    return task, attempt, tool, dependency


def test_completion_requires_durable_evidence_not_chat_history():
    task, attempt, tool, dependency = completion_entities()
    assert is_task_completion_ready(
        task, [attempt], [tool], [dependency]
    )


@pytest.mark.parametrize(
    "blocker",
    ["unknown_tool", "running_tool", "failed_dependency", "bad_hash", "no_attempt", "validation", "composition"],
)
def test_completion_guards_block_incomplete_or_uncertain_work(blocker):
    status = (
        ToolExecutionStatus.UNKNOWN
        if blocker == "unknown_tool"
        else ToolExecutionStatus.RUNNING
        if blocker == "running_tool"
        else ToolExecutionStatus.SUCCEEDED
    )
    task, attempt, tool, dependency = completion_entities(status)
    if blocker == "failed_dependency":
        dependency = dependency.model_copy(update={"status": TaskStatus.FAILED})
    if blocker == "bad_hash":
        task = task.model_copy(update={"result_hash": "b" * 64})
    attempts = [] if blocker == "no_attempt" else [attempt]

    assert not is_task_completion_ready(
        task,
        attempts,
        [tool],
        [dependency],
        validation_passed=blocker != "validation",
        children_composed=blocker != "composition",
    )


def test_run_success_requires_required_tasks_and_no_uncertain_tools():
    task, _, tool, _ = completion_entities()
    succeeded = task.model_copy(update={"status": TaskStatus.SUCCEEDED})
    assert can_run_succeed([succeeded], [tool])
    unknown_tool = tool.model_copy(update={"status": ToolExecutionStatus.UNKNOWN})
    assert not can_run_succeed([succeeded], [unknown_tool])
    required_failed = task.model_copy(update={"status": TaskStatus.FAILED})
    assert not can_run_succeed([required_failed], [tool])
    optional_failed = required_failed.model_copy(update={"required": False})
    assert can_run_succeed([optional_failed], [tool])
