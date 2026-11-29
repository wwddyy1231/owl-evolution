"""DurableFunctionTool contract and crash-window tests."""

from __future__ import annotations

from pathlib import Path
from threading import Event, Lock
from uuid import uuid4

import pytest

from camel.toolkits.function_tool import FunctionTool

from owl.evolution.domain.enums import (
    AttemptStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
)
from owl.evolution.domain.models import DurableTask, Run, TaskAttempt
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig, migrate
from owl.evolution.tools import (
    ApprovalRequiredError,
    DurableFunctionTool,
    MissingToolExecutionContext,
    ToolExecutionContext,
    ToolExecutionInProgress,
    ToolFaultStage,
    ToolPolicyConfig,
    ToolPostconditionError,
    ToolResultPersistenceError,
    current_tool_execution_context,
    current_tool_idempotency_key,
    tool_execution_scope,
)


class SimulatedCrash(BaseException):
    """Bypass normal Exception handling to model abrupt process death."""


@pytest.fixture
def tool_state():
    path = Path(f"t5-tool-{uuid4()}.db")
    config = SQLiteConfig(path)
    migrate(config)
    run = Run(goal="durable tool", runtime_version="test")
    task = DurableTask(
        run_id=run.id,
        content="invoke a tool",
        original_content="invoke a tool",
        status=TaskStatus.RUNNING,
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=str(uuid4()),
        status=AttemptStatus.RUNNING,
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.runs.create(run)
        uow.tasks.create(task)
        uow.attempts.create(attempt)
    context = ToolExecutionContext(
        run_id=run.id,
        task_id=task.id,
        attempt_id=attempt.id,
        logical_operation_id="test-operation",
    )
    from owl.evolution.tools import ToolExecutionLedger

    yield ToolExecutionLedger(config), context
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)


def only_execution(ledger, context):
    with RepositoryUnitOfWork(ledger.config, write=False) as uow:
        rows = uow.connection.execute(
            "SELECT id FROM tool_executions WHERE run_id=?",
            (context.run_id,),
        ).fetchall()
        values = [uow.tools.get(row["id"]) for row in rows]
    assert len(values) == 1
    return values[0]


def test_sync_call_is_recorded_and_success_is_reused(tool_state):
    ledger, context = tool_state
    calls = 0

    def add(left: int, right: int = 1) -> int:
        nonlocal calls
        calls += 1
        return left + right

    tool = DurableFunctionTool(
        add,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    retry_context = context.model_copy(update={"attempt_id": str(uuid4())})
    with tool_execution_scope(context):
        assert tool(2, right=3) == 5
    with tool_execution_scope(retry_context):
        assert tool(2, right=3) == 5

    execution = only_execution(ledger, context)
    assert calls == 1
    assert execution.status is ToolExecutionStatus.SUCCEEDED
    assert execution.result_json == {"value": 5}


@pytest.mark.asyncio
async def test_async_call_uses_functiontool_async_contract(tool_state):
    ledger, context = tool_state

    async def multiply(left: int, right: int) -> int:
        return left * right

    tool = DurableFunctionTool(
        multiply,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    with tool_execution_scope(context):
        assert await tool.async_call(3, 4) == 12
    assert only_execution(ledger, context).status is ToolExecutionStatus.SUCCEEDED


def test_external_adapter_receives_internal_stable_idempotency_key(tool_state):
    ledger, context = tool_state
    observed = []

    def create() -> str:
        key = current_tool_idempotency_key()
        assert key is not None
        observed.append(key)
        return key

    tool = DurableFunctionTool(
        create,
        ledger=ledger,
        policy=ToolPolicyConfig(
            ToolPolicy.SIDE_EFFECT,
            external_idempotency=True,
        ),
    )
    with tool_execution_scope(context):
        returned = tool()

    assert returned == observed[0]
    assert returned
    assert current_tool_idempotency_key() is None


@pytest.mark.asyncio
async def test_async_external_adapter_receives_internal_idempotency_key(tool_state):
    ledger, context = tool_state

    async def create() -> str:
        key = current_tool_idempotency_key()
        assert key is not None
        return key

    tool = DurableFunctionTool(
        create,
        ledger=ledger,
        policy=ToolPolicyConfig(
            ToolPolicy.SIDE_EFFECT,
            external_idempotency=True,
        ),
    )
    with tool_execution_scope(context):
        key = await tool.async_call()

    assert key


def test_public_schema_does_not_expose_runtime_context(tool_state):
    ledger, _ = tool_state

    def lookup(query: str, limit: int = 5) -> list[str]:
        """Look up values.

        Args:
            query: Search query.
            limit: Maximum result count.
        """
        return [query] * limit

    baseline = FunctionTool(lookup).get_openai_tool_schema()
    durable = DurableFunctionTool(
        lookup,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    schema = durable.get_openai_tool_schema()

    assert schema == baseline
    assert "run_id" not in str(schema)
    assert "attempt_id" not in str(schema)


def test_missing_context_is_rejected_before_planning(tool_state):
    ledger, _ = tool_state
    tool = DurableFunctionTool(
        lambda value: value,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    with pytest.raises(MissingToolExecutionContext):
        tool("x")


def test_context_scope_is_nested_and_reset(tool_state):
    _, outer = tool_state
    inner = outer.model_copy(update={"logical_operation_id": "inner"})
    assert current_tool_execution_context() is None
    with tool_execution_scope(outer):
        assert current_tool_execution_context() == outer
        with tool_execution_scope(inner):
            assert current_tool_execution_context() == inner
        assert current_tool_execution_context() == outer
    assert current_tool_execution_context() is None


def test_idempotent_tool_requires_and_enforces_postcondition(tool_state):
    ledger, context = tool_state
    with pytest.raises(ValueError, match="postcondition"):
        DurableFunctionTool(
            lambda: "done",
            ledger=ledger,
            policy=ToolPolicyConfig(ToolPolicy.IDEMPOTENT),
        )

    tool = DurableFunctionTool(
        lambda: "done",
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.IDEMPOTENT),
        precondition_checker=lambda args: False,
        postcondition_verifier=lambda result, args: False,
    )
    with tool_execution_scope(context), pytest.raises(ToolPostconditionError):
        tool()
    assert only_execution(ledger, context).status is ToolExecutionStatus.UNKNOWN


def test_unsafe_side_effect_requires_approval_without_executing(tool_state):
    ledger, context = tool_state
    calls = 0

    def send() -> str:
        nonlocal calls
        calls += 1
        return "sent"

    tool = DurableFunctionTool(
        send,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.SIDE_EFFECT),
    )
    with tool_execution_scope(context), pytest.raises(ApprovalRequiredError):
        tool()
    execution = only_execution(ledger, context)
    assert calls == 0
    assert execution.status is ToolExecutionStatus.PLANNED
    assert execution.reconcile_status == "APPROVAL_REQUIRED"


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        (ToolPolicy.READ_ONLY, ToolExecutionStatus.FAILED),
        (ToolPolicy.SIDE_EFFECT, ToolExecutionStatus.UNKNOWN),
    ],
)
def test_tool_exception_classification(tool_state, policy, expected):
    ledger, context = tool_state

    def fail() -> None:
        raise RuntimeError("boom")

    config = ToolPolicyConfig(
        policy,
        external_idempotency=policy is ToolPolicy.SIDE_EFFECT,
        require_explicit_logical_operation=False,
    )
    tool = DurableFunctionTool(fail, ledger=ledger, policy=config)
    with tool_execution_scope(context), pytest.raises(ValueError, match="boom"):
        tool()
    assert only_execution(ledger, context).status is expected


def test_declared_deterministic_exception_is_failed(tool_state):
    ledger, context = tool_state
    tool = DurableFunctionTool(
        lambda: (_ for _ in ()).throw(ValueError("rejected")),
        ledger=ledger,
        policy=ToolPolicyConfig(
            ToolPolicy.SIDE_EFFECT,
            external_idempotency=True,
            require_explicit_logical_operation=False,
        ),
        deterministic_exception_types=(ValueError,),
    )
    with tool_execution_scope(context), pytest.raises(ValueError):
        tool()
    assert only_execution(ledger, context).status is ToolExecutionStatus.FAILED


@pytest.mark.parametrize(
    ("stage", "expected", "calls"),
    [
        (ToolFaultStage.AFTER_PLANNED_COMMIT, ToolExecutionStatus.PLANNED, 0),
        (ToolFaultStage.AFTER_RUNNING_COMMIT, ToolExecutionStatus.RUNNING, 0),
        (ToolFaultStage.BEFORE_TOOL_CALL, ToolExecutionStatus.RUNNING, 0),
        (ToolFaultStage.AFTER_TOOL_CALL, ToolExecutionStatus.RUNNING, 1),
        (ToolFaultStage.AFTER_SUCCEEDED_COMMIT, ToolExecutionStatus.SUCCEEDED, 1),
    ],
)
def test_crash_windows_leave_a_durable_truth(tool_state, stage, expected, calls):
    ledger, context = tool_state
    invoked = 0

    def operation() -> str:
        nonlocal invoked
        invoked += 1
        return "ok"

    def crash(current, execution_id):
        if current is stage:
            raise SimulatedCrash(execution_id)

    tool = DurableFunctionTool(
        operation,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
        fault_injector=crash,
    )
    with tool_execution_scope(context), pytest.raises(SimulatedCrash):
        tool()
    assert invoked == calls
    assert only_execution(ledger, context).status is expected


def test_idempotent_precondition_can_reuse_confirmed_effect(tool_state):
    ledger, context = tool_state
    calls = 0

    def operation() -> str:
        nonlocal calls
        calls += 1
        return "unexpected"

    tool = DurableFunctionTool(
        operation,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.IDEMPOTENT),
        precondition_checker=lambda args: True,
        postcondition_verifier=lambda result, args: True,
    )
    with tool_execution_scope(context):
        assert tool() is None
        assert tool() is None

    assert calls == 0
    assert only_execution(ledger, context).status is ToolExecutionStatus.SUCCEEDED


def test_unknown_recovery_prevents_blind_side_effect_replay(tool_state):
    ledger, context = tool_state
    calls = 0

    def operation() -> str:
        nonlocal calls
        calls += 1
        return "done"

    def crash(stage, execution_id):
        if stage is ToolFaultStage.AFTER_RUNNING_COMMIT:
            raise SimulatedCrash(execution_id)

    tool = DurableFunctionTool(
        operation,
        ledger=ledger,
        policy=ToolPolicyConfig(
            ToolPolicy.SIDE_EFFECT,
            external_idempotency=True,
            reconciliation_available=False,
        ),
        fault_injector=crash,
    )
    with tool_execution_scope(context), pytest.raises(SimulatedCrash):
        tool()
    recovered = ledger.recover_running(context.run_id, active_attempt_ids=[])
    assert len(recovered) == 1
    assert recovered[0].status is ToolExecutionStatus.UNKNOWN

    tool.fault_injector = None
    with tool_execution_scope(context), pytest.raises(ApprovalRequiredError):
        tool()
    assert calls == 0


def test_database_failure_before_running_prevents_tool_execution(tool_state):
    ledger, context = tool_state
    calls = 0
    tool = DurableFunctionTool(
        lambda: calls + 1,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    ledger.committer.fault_stage = "after_projection"

    with tool_execution_scope(context), pytest.raises(RuntimeError):
        tool()

    assert calls == 0
    assert only_execution(ledger, context).status is ToolExecutionStatus.PLANNED


def test_result_commit_failure_marks_execution_unknown(tool_state, monkeypatch):
    ledger, context = tool_state
    calls = 0

    def operation() -> str:
        nonlocal calls
        calls += 1
        return "effect"

    tool = DurableFunctionTool(
        operation,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )
    monkeypatch.setattr(
        ledger,
        "succeed",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("commit")),
    )
    with tool_execution_scope(context), pytest.raises(
        ToolResultPersistenceError, match="not durably confirmed"
    ):
        tool()
    assert calls == 1
    assert only_execution(ledger, context).status is ToolExecutionStatus.UNKNOWN


def test_concurrent_duplicate_calls_have_one_executor(tool_state):
    ledger, context = tool_state
    started = Event()
    release = Event()
    calls = 0
    calls_lock = Lock()

    def operation() -> str:
        nonlocal calls
        with calls_lock:
            calls += 1
        started.set()
        if not release.wait(timeout=5):
            raise TimeoutError("test did not release the active tool")
        return "done"

    tool = DurableFunctionTool(
        operation,
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
    )

    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=2) as pool:
        active = pool.submit(
            lambda: _invoke_tool(tool, context)
        )
        assert started.wait(timeout=5)
        with tool_execution_scope(context), pytest.raises(ToolExecutionInProgress):
            tool()
        release.set()
        outcome = active.result(timeout=5)

    assert calls == 1
    assert outcome == "done"


def _invoke_tool(tool, context):
    with tool_execution_scope(context):
        return tool()


def test_running_record_prevents_second_execution(tool_state):
    ledger, context = tool_state
    tool = DurableFunctionTool(
        lambda: "never",
        ledger=ledger,
        policy=ToolPolicyConfig(ToolPolicy.READ_ONLY),
        fault_injector=lambda stage, execution_id: (
            (_ for _ in ()).throw(SimulatedCrash())
            if stage is ToolFaultStage.AFTER_RUNNING_COMMIT
            else None
        ),
    )
    with tool_execution_scope(context), pytest.raises(SimulatedCrash):
        tool()
    tool.fault_injector = None
    with tool_execution_scope(context), pytest.raises(ToolExecutionInProgress):
        tool()
