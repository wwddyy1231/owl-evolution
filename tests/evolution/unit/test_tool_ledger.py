"""Real SQLite tests for the durable tool execution ledger."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    AttemptStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
)
from owl.evolution.domain.models import DurableTask, Run, TaskAttempt
from owl.evolution.domain.transitions import IllegalTransitionError
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig, migrate
from owl.evolution.tools import (
    ReconciliationDetermination,
    ReconciliationResult,
    ToolExecutionInProgress,
    ToolExecutionLedger,
    ToolExecutionPreviouslyFailed,
    ToolIdempotencyConflict,
    ToolLedgerError,
    sha256_json,
)


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def ledger_state():
    path = Path(f"t5-ledger-{uuid4()}.db")
    config = SQLiteConfig(path)
    migrate(config)
    run = Run(goal="test tools", runtime_version="test")
    task = DurableTask(
        run_id=run.id,
        content="tool task",
        original_content="tool task",
        status=TaskStatus.RUNNING,
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=uid(),
        status=AttemptStatus.RUNNING,
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.runs.create(run)
        uow.tasks.create(task)
        uow.attempts.create(attempt)
    yield ToolExecutionLedger(config), run, task, attempt, config
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)


def plan(ledger, run, task, attempt, **overrides):
    args = {"path": "result.txt", "content": "hello"}
    values = {
        "run_id": run.id,
        "task_id": task.id,
        "attempt_id": attempt.id,
        "tool_name": "write_file",
        "tool_version": "1",
        "policy": ToolPolicy.IDEMPOTENT,
        "idempotency_key": "operation-key",
        "args_json": args,
        "args_hash": sha256_json(args),
    }
    values.update(overrides)
    return ledger.plan(**values)


def test_plan_creates_durable_record_audit_event_and_run_version(ledger_state):
    ledger, run, task, attempt, config = ledger_state
    execution = plan(ledger, run, task, attempt)

    assert execution.status is ToolExecutionStatus.PLANNED
    assert ledger.get_by_id(execution.id) == execution
    assert ledger.find_by_idempotency_key(
        run.id, "write_file", "operation-key"
    ) == execution
    with RepositoryUnitOfWork(config, write=False) as uow:
        assert uow.runs.get(run.id).version == 1
        events = uow.events.list_after(run.id)
        assert [event.event_type for event in events] == [
            "TOOL_EXECUTION_PLANNED"
        ]


def test_full_success_lifecycle_persists_result_and_audit(ledger_state):
    ledger, run, task, attempt, config = ledger_state
    execution = plan(ledger, run, task, attempt)
    running = ledger.start(execution.id)
    succeeded = ledger.succeed(execution.id, {"value": {"ok": True}})

    assert running.status is ToolExecutionStatus.RUNNING
    assert running.started_at is not None
    assert succeeded.status is ToolExecutionStatus.SUCCEEDED
    assert succeeded.result_json == {"value": {"ok": True}}
    assert succeeded.result_hash == sha256_json(succeeded.result_json)
    with RepositoryUnitOfWork(config, write=False) as uow:
        assert [event.event_type for event in uow.events.list_after(run.id)] == [
            "TOOL_EXECUTION_PLANNED",
            "TOOL_EXECUTION_RUNNING",
            "TOOL_EXECUTION_SUCCEEDED",
        ]


def test_failed_and_unknown_states_are_persisted(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    failed = plan(ledger, run, task, attempt, idempotency_key="failed")
    ledger.start(failed.id)
    failed = ledger.fail(failed.id, "deterministic error")
    unknown = plan(ledger, run, task, attempt, idempotency_key="unknown")
    ledger.start(unknown.id)
    unknown = ledger.mark_unknown(unknown.id, "outcome uncertain")

    assert failed.status is ToolExecutionStatus.FAILED
    assert failed.error == "deterministic error"
    assert unknown.status is ToolExecutionStatus.UNKNOWN
    assert unknown.reconcile_status == "UNKNOWN"


def test_recovery_marks_only_inactive_running_attempts_unknown(ledger_state):
    ledger, run, task, attempt, config = ledger_state
    inactive_task = DurableTask(
        run_id=run.id,
        content="inactive tool task",
        original_content="inactive tool task",
        status=TaskStatus.RUNNING,
    )
    inactive_attempt = TaskAttempt(
        run_id=run.id,
        task_id=inactive_task.id,
        attempt_no=2,
        worker_id=uid(),
        status=AttemptStatus.RUNNING,
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.tasks.create(inactive_task)
        uow.attempts.create(inactive_attempt)
    active = plan(ledger, run, task, attempt, idempotency_key="active")
    orphaned = plan(
        ledger,
        run,
        inactive_task,
        inactive_attempt,
        idempotency_key="orphaned",
    )
    ledger.start(active.id)
    ledger.start(orphaned.id)

    recovered = ledger.recover_running(
        run.id, active_attempt_ids={attempt.id}
    )

    assert [execution.id for execution in recovered] == [orphaned.id]
    assert ledger.get_by_id(active.id).status is ToolExecutionStatus.RUNNING
    assert ledger.get_by_id(orphaned.id).status is ToolExecutionStatus.UNKNOWN

    recovered = ledger.recover_running(run.id, active_attempt_ids=set())
    assert [execution.id for execution in recovered] == [active.id]
    assert all(
        execution.status is ToolExecutionStatus.UNKNOWN
        for execution in recovered
    )


def test_illegal_state_transitions_are_rejected(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(ledger, run, task, attempt)

    with pytest.raises(ToolLedgerError, match="expected RUNNING"):
        ledger.succeed(execution.id, {"value": "too early"})


def test_running_execution_cannot_be_claimed_by_second_executor(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(ledger, run, task, attempt)
    ledger.start(execution.id)

    with pytest.raises(ToolExecutionInProgress):
        ledger.start(execution.id)


def test_failed_execution_cannot_restart(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(ledger, run, task, attempt)
    ledger.start(execution.id)
    ledger.fail(execution.id, "failed")

    with pytest.raises(ToolExecutionPreviouslyFailed):
        ledger.start(execution.id)


def test_duplicate_business_key_returns_same_record(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    first = plan(ledger, run, task, attempt)
    second = plan(ledger, run, task, attempt, attempt_id=uid())

    assert second == first


@pytest.mark.parametrize(
    "override",
    [
        {"args_hash": "a" * 64},
        {"args_json": {"path": "different"}},
        {"tool_version": "2"},
        {"policy": ToolPolicy.SIDE_EFFECT},
    ],
)
def test_same_key_with_different_binding_is_conflict(ledger_state, override):
    ledger, run, task, attempt, _ = ledger_state
    plan(ledger, run, task, attempt)

    with pytest.raises(ToolIdempotencyConflict):
        plan(ledger, run, task, attempt, **override)


def test_concurrent_plan_of_same_operation_creates_one_record(ledger_state):
    ledger, run, task, attempt, config = ledger_state

    with ThreadPoolExecutor(max_workers=2) as pool:
        records = list(
            pool.map(lambda _: plan(ledger, run, task, attempt), range(2))
        )

    assert records[0].id == records[1].id
    with RepositoryUnitOfWork(config, write=False) as uow:
        assert len(uow.events.list_after(run.id)) == 1


def test_concurrent_start_has_exactly_one_claim_winner(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(ledger, run, task, attempt)

    def start():
        try:
            return ledger.start(execution.id)
        except Exception as exc:
            return exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda _: start(), range(2)))

    assert sum(
        getattr(value, "status", None) is ToolExecutionStatus.RUNNING
        for value in outcomes
    ) == 1
    assert sum(isinstance(value, ToolExecutionInProgress) for value in outcomes) == 1


class FixedReconciler:
    def __init__(self, result):
        self.result = result

    def reconcile(self, execution):
        return self.result


@pytest.mark.parametrize(
    ("determination", "expected_status"),
    [
        (
            ReconciliationDetermination.CONFIRMED_SUCCEEDED,
            ToolExecutionStatus.SUCCEEDED,
        ),
        (
            ReconciliationDetermination.CONFIRMED_NOT_EXECUTED,
            ToolExecutionStatus.FAILED,
        ),
        (ReconciliationDetermination.UNKNOWN, ToolExecutionStatus.UNKNOWN),
        (
            ReconciliationDetermination.APPROVAL_REQUIRED,
            ToolExecutionStatus.UNKNOWN,
        ),
    ],
)
def test_reconciliation_decisions_are_audited(
    ledger_state, determination, expected_status
):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(
        ledger,
        run,
        task,
        attempt,
        idempotency_key=determination.value,
    )
    ledger.start(execution.id)
    ledger.mark_unknown(execution.id, "crash")
    result = ReconciliationResult(
        determination,
        result={"value": "confirmed"},
        external_ref="external-1",
        details="reconciled",
    )

    returned = ledger.reconcile(execution.id, FixedReconciler(result))
    stored = ledger.get_by_id(execution.id)

    assert returned is result
    assert stored.status is expected_status
    assert stored.reconcile_status == determination.value


def test_only_unknown_execution_can_be_reconciled(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(ledger, run, task, attempt)

    with pytest.raises(ToolLedgerError, match="only UNKNOWN"):
        ledger.reconcile(
            execution.id,
            FixedReconciler(
                ReconciliationResult(ReconciliationDetermination.UNKNOWN)
            ),
        )


def test_reconciler_exception_is_audited_as_unknown(ledger_state):
    ledger, run, task, attempt, _ = ledger_state
    execution = plan(
        ledger, run, task, attempt, idempotency_key="reconciler-error"
    )
    ledger.start(execution.id)
    ledger.mark_unknown(execution.id, "crash")

    class BrokenReconciler:
        def reconcile(self, execution):
            raise OSError("external system unavailable")

    result = ledger.reconcile(execution.id, BrokenReconciler())

    assert result.determination is ReconciliationDetermination.UNKNOWN
    assert result.details == "reconciler failed: OSError"
    assert ledger.get_by_id(execution.id).reconcile_status == "UNKNOWN"
