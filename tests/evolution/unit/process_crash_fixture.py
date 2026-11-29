"""Subprocess fixture for destructive durable-workforce recovery tests."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from camel.societies.workforce.task_channel import TaskChannel
from camel.societies.workforce.workforce import WorkforceMode
from camel.tasks import Task
from camel.tasks.task import TaskState
from camel.models import BaseModelBackend
from camel.types import ModelType
from camel.utils.token_counting import BaseTokenCounter

from owl.evolution.camel_adapter.orchestration import (
    ApprovalService,
    CheckpointService,
    DurableSingleAgentWorker,
    DurableWorkforce,
    DurabilityFaultStage,
    RecoveryService,
    TaskMapper,
)
from owl.evolution.domain.enums import (
    RunStatus,
    TaskStatus,
    ToolPolicy,
)
from owl.evolution.domain.models import Run, RunWorker, TaskAttempt, WorkerSpec
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig, migrate
from owl.evolution.tools import (
    DurableFunctionTool,
    ReconciliationDetermination,
    ReconciliationResult,
    ToolExecutionContext,
    ToolExecutionLedger,
    ToolPolicyConfig,
    sha256_json,
    tool_execution_scope,
)


class NeverCallTokenCounter(BaseTokenCounter):
    def count_tokens_from_messages(self, messages: list[Any]) -> int:
        return 0

    def encode(self, text: str) -> list[int]:
        return []

    def decode(self, tokens: list[int]) -> str:
        return ""


class NeverCallBackend(BaseModelBackend):
    def __init__(self) -> None:
        self._fixture_token_counter = NeverCallTokenCounter()
        super().__init__(
            model_type=ModelType.GPT_4O,
            api_key="local-process-test-key",
            token_counter=self._fixture_token_counter,
        )

    @property
    def token_counter(self) -> BaseTokenCounter:
        return self._fixture_token_counter

    def _run(self, messages, response_format=None, tools=None):
        raise AssertionError("process crash tests must not invoke an LLM")

    async def _arun(self, messages, response_format=None, tools=None):
        raise AssertionError("process crash tests must not invoke an LLM")


def emit(value: dict[str, Any]) -> None:
    print(json.dumps(value, sort_keys=True), flush=True)


def block_for_parent() -> None:
    sys.stdin.buffer.readline()


def make_database(path: str) -> tuple[SQLiteConfig, Run]:
    config = SQLiteConfig(Path(path))
    migrate(config)
    now = datetime.now(timezone.utc)
    run = Run(
        goal="process crash recovery fixture",
        runtime_version="process-crash-test",
        status=RunStatus.RUNNING,
        owner_id="crashed-owner",
        lease_expires_at=now - timedelta(minutes=1),
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.runs.create(run)
    return config, run


def register_worker(config: SQLiteConfig, run_id: str) -> str:
    runtime_worker_id = "crash-test-worker"
    spec = WorkerSpec(
        name="process crash worker",
        agent_type="single-agent",
        description="Local process crash fixture worker",
        runtime_factory_key="process-crash-test",
    )
    membership = RunWorker(
        run_id=run_id,
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        runtime_worker_id=runtime_worker_id,
        status="ACTIVE",
        joined_reason="isolated process crash test",
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.workers.register(spec)
        uow.workers.add_to_run(membership)
    return runtime_worker_id


def initialize_workforce(
    config: SQLiteConfig,
    run_id: str,
    runtime_worker_id: str,
) -> tuple[DurableWorkforce, DurableSingleAgentWorker]:
    worker = object.__new__(DurableSingleAgentWorker)
    worker.config = config
    worker.run_id = run_id
    worker.node_id = runtime_worker_id
    worker.description = "local durable crash fixture worker"
    workforce = DurableWorkforce(
        description="isolated process crash fixture",
        children=[worker],
        default_model=NeverCallBackend(),
        mode=WorkforceMode.AUTO_DECOMPOSE,
        run_id=run_id,
        config=config,
        owner_id="crashed-owner",
    )
    workforce._channel = TaskChannel()
    worker.task_mapper = workforce.task_mapper
    worker.checkpoint_service = workforce.checkpoint_service
    worker.context_builder = workforce.context_builder
    return workforce, worker


def create_ready_task(
    config: SQLiteConfig,
    mapper: TaskMapper,
    task_name: str,
) -> Task:
    task = Task(content=f"local crash test {task_name}", id=task_name)
    durable = mapper.to_durable(task).model_copy(
        update={"status": TaskStatus.READY}
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.tasks.create(durable)
    return task


def create_dispatch(
    workforce: DurableWorkforce,
    task: Task,
    runtime_worker_id: str,
) -> TaskAttempt:
    task_id = workforce.task_mapper.task_id(task.id)
    context = workforce.context_builder.build(
        task,
        parent=task.parent,
        dependencies=task.dependencies,
    )
    attempt = workforce._create_attempt(task_id, runtime_worker_id, context)
    workforce._commit_before_dispatch(
        task_id,
        attempt,
        runtime_worker_id,
        context,
    )
    return attempt


def mark_worker_running(
    worker: DurableSingleAgentWorker,
    task: Task,
    attempt: TaskAttempt,
) -> None:
    worker._mark_running(task.id, attempt.id)


def run_worker_until_barrier(
    worker: DurableSingleAgentWorker,
    task: Task,
    process_task,
) -> None:
    worker._active_task_ids = set()
    worker._channel = TaskChannel()
    worker._process_with_heartbeat = process_task
    asyncio.run(worker._process_single_task(task))


def hold_after_dispatch(mode: str, db_path: str) -> None:
    config, run = make_database(db_path)
    runtime_worker_id = register_worker(config, run.id)
    workforce, worker = initialize_workforce(
        config, run.id, runtime_worker_id
    )
    task = create_ready_task(config, workforce.task_mapper, f"task-{mode}")
    attempt = (
        None
        if mode == "e"
        else create_dispatch(workforce, task, runtime_worker_id)
    )
    response: dict[str, Any] = {
        "mode": mode,
        "run_id": run.id,
        "task_id": task.id,
        "durable_task_id": workforce.task_mapper.task_id(task.id),
        "attempt_id": None if attempt is None else attempt.id,
        "stage": (
            "BEFORE_DURABLE_DISPATCH"
            if attempt is None
            else "AFTER_CP2_BEFORE_DISPATCH"
        ),
    }

    if mode == "b":
        assert attempt is not None

        async def hold_during_worker(task, attempt_id, context) -> TaskState:
            response["stage"] = "WORKER_RUNNING"
            emit(response)
            await asyncio.Event().wait()

        run_worker_until_barrier(worker, task, hold_during_worker)
        return

    if mode == "c":
        assert attempt is not None
        marker_path = Path(sys.argv[3])

        def write_marker(path: str, operation_id: str) -> dict[str, str]:
            with Path(path).open("a", encoding="utf-8") as marker:
                marker.write(operation_id + "\n")
            return {"operation_id": operation_id}

        ledger = ToolExecutionLedger(config)
        tool = DurableFunctionTool(
            write_marker,
            ledger=ledger,
            policy=ToolPolicyConfig(
                ToolPolicy.SIDE_EFFECT,
                external_idempotency=True,
            ),
        )
        context = ToolExecutionContext(
            run_id=run.id,
            task_id=workforce.task_mapper.task_id(task.id),
            attempt_id=attempt.id,
            logical_operation_id="stable-marker-operation",
        )

        async def tool_then_hold(task, attempt_id, worker_context) -> TaskState:
            with tool_execution_scope(context):
                tool(str(marker_path), "stable-marker-operation")
            task.result = "local tool completed"
            task.set_state(TaskState.DONE)
            execution = ledger.list_by_run(run.id)[0]
            response.update(
                {
                    "stage": "TOOL_SUCCEEDED_BEFORE_CP3",
                    "tool_execution_id": execution.id,
                    "tool_status": execution.status.value,
                    "tool_result_hash": execution.result_hash,
                    "marker_hash": hashlib.sha256(
                        marker_path.read_bytes()
                    ).hexdigest(),
                }
            )
            emit(response)
            await asyncio.Event().wait()

        run_worker_until_barrier(worker, task, tool_then_hold)
        return

    if mode == "d":
        assert attempt is not None

        async def finish_worker(task, attempt_id, context) -> TaskState:
            task.result = "persisted worker result"
            return TaskState.DONE

        class BarrierAfterCP3:
            def check(self, stage: DurabilityFaultStage) -> None:
                if stage is DurabilityFaultStage.AFTER_CP3:
                    response["stage"] = "AFTER_CP3_BEFORE_CHANNEL_RETURN"
                    emit(response)
                    block_for_parent()

        worker.fault_controller = BarrierAfterCP3()
        run_worker_until_barrier(worker, task, finish_worker)
        return

    if mode == "e":
        channel = workforce._channel

        class AcceptedThenUnacknowledged:
            def __getattr__(self, name: str) -> Any:
                return getattr(channel, name)

            async def post_task(self, *args: Any, **kwargs: Any) -> None:
                await channel.post_task(*args, **kwargs)
                raise RuntimeError("local channel acknowledgement was lost")

        workforce._channel = AcceptedThenUnacknowledged()
        try:
            asyncio.run(workforce._post_task(task, runtime_worker_id))
        except Exception as exc:
            response["dispatch_error"] = type(exc).__name__
        attempt = RepositoryUnitOfWork.execute(
            config,
            lambda uow: uow.attempts.get(
                uow.connection.execute(
                    "SELECT id FROM task_attempts WHERE run_id=? AND task_id=?",
                    (run.id, workforce.task_mapper.task_id(task.id)),
                ).fetchone()["id"]
            ),
            write=False,
        )
        response["attempt_id"] = attempt.id
        response["channel_accepted"] = task.id in channel._task_dict
        response["stage"] = "DISPATCH_ACCEPTED_ACK_LOST"

    if mode == "f":
        assert attempt is not None
        mark_worker_running(worker, task, attempt)
        ledger = ToolExecutionLedger(config)
        execution = ledger.plan(
            run_id=run.id,
            task_id=workforce.task_mapper.task_id(task.id),
            attempt_id=attempt.id,
            tool_name="crash_tool",
            tool_version="1",
            policy=ToolPolicy.SIDE_EFFECT,
            idempotency_key="f-crash-tool-key",
            args_json={"operation": "unknown"},
            args_hash=sha256_json({"operation": "unknown"}),
        )
        ledger.start(execution.id)
        ledger.mark_unknown(execution.id, "fixture outcome is unknown")
        recovery = RecoveryService(
            config,
            heartbeat_timeout=timedelta(seconds=1),
        )
        plan = recovery.recover(
            run.id,
            owner_id="recovery-owner",
            now=datetime.now(timezone.utc) + timedelta(minutes=5),
        )
        response.update(
            {
                "stage": "UNKNOWN_TOOL_AND_APPROVALS_PERSISTED",
                "durable_task_id": workforce.task_mapper.task_id(task.id),
                "tool_execution_id": execution.id,
                "pending_approval_ids": [
                    item.id for item in plan.pending_approvals
                ],
            }
        )

    emit(response)
    block_for_parent()


def load_state(
    config: SQLiteConfig,
    run_id: str,
    task_id: str,
    attempt_id: str,
    tool_execution_id: str | None = None,
) -> dict[str, Any]:
    def operation(uow: RepositoryUnitOfWork) -> dict[str, Any]:
        task = uow.tasks.get(run_id, task_id)
        attempt = uow.attempts.get(attempt_id)
        run = uow.runs.get(run_id)
        approval_rows = uow.connection.execute(
            "SELECT id FROM approvals WHERE run_id=? ORDER BY created_at,id",
            (run_id,),
        ).fetchall()
        approvals = [
            approval
            for row in approval_rows
            if (approval := uow.approvals.get(row["id"])) is not None
        ]
        executions = (
            []
            if tool_execution_id is None
            else [uow.tools.get(tool_execution_id)]
        )
        rows = uow.connection.execute(
            "SELECT COUNT(*) FROM task_attempts WHERE run_id=? AND task_id=?",
            (run_id, task_id),
        ).fetchone()
        return {
            "run_status": None if run is None else run.status.value,
            "task_status": None if task is None else task.status.value,
            "attempt_id": None if attempt is None else attempt.id,
            "attempt_status": None if attempt is None else attempt.status.value,
            "attempt_error_type": None if attempt is None else attempt.error_type,
            "attempt_count": rows[0],
            "approvals": [
                {
                    "id": item.id,
                    "status": item.status.value,
                    "resolved_by": item.resolved_by,
                    "decision_note": item.decision_note,
                    "resolved_at": (
                        None
                        if item.resolved_at is None
                        else item.resolved_at.isoformat()
                    ),
                    "tool_execution_id": item.tool_execution_id,
                }
                for item in approvals
            ],
            "tool_status": (
                None
                if not executions or executions[0] is None
                else executions[0].status.value
            ),
            "tool_result_hash": (
                None
                if not executions or executions[0] is None
                else executions[0].result_hash
            ),
        }

    return RepositoryUnitOfWork.execute(config, operation, write=False)


def recover_scenario(
    mode: str,
    db_path: str,
    run_id: str,
    task_id: str,
    attempt_id: str,
    tool_execution_id: str,
    marker_path: str,
) -> None:
    config = SQLiteConfig(Path(db_path))
    recovery = RecoveryService(
        config,
        heartbeat_timeout=timedelta(milliseconds=10),
    )
    if mode == "recover_a":
        plan = recovery.recover(run_id, owner_id="recovery-owner")
        before = load_state(config, run_id, task_id, attempt_id)
        service = ApprovalService(config, recovery_service=recovery)
        approval = plan.pending_approvals[0]
        run = RepositoryUnitOfWork.execute(
            config,
            lambda uow: uow.runs.get(run_id),
            write=False,
        )
        service.resolve(
            approval.id,
            approved=True,
            resolved_by="process-test-operator",
            decision_note="confirmed crash occurred before dispatch",
            expected_run_version=run.version,
            command_id=str(uuid4()),
        )
        resumed = service.resume(run_id, owner_id="recovery-owner")
        emit(
            {
                "before_resume": before,
                "after_resume": load_state(
                    config, run_id, task_id, attempt_id
                ),
                "ready_task_count": len(resumed.ready_tasks),
            }
        )
        return

    if mode == "recover_f":
        reconcile_path = Path(marker_path)

        class StillUnknown:
            def reconcile(self, execution: Any) -> ReconciliationResult:
                with reconcile_path.open("a", encoding="utf-8") as calls:
                    calls.write(execution.id + "\n")
                return ReconciliationResult(
                    ReconciliationDetermination.UNKNOWN,
                    details="local process test cannot confirm the effect",
                )

        recovery = RecoveryService(
            config,
            heartbeat_timeout=timedelta(milliseconds=10),
            tool_reconcilers={"crash_tool": StillUnknown()},
        )
        plan = ApprovalService(
            config, recovery_service=recovery
        ).resume(run_id, owner_id="recovery-owner")
        state = load_state(
            config, run_id, task_id, attempt_id, tool_execution_id
        )
        emit(
            {
                "state": state,
                "ready_task_count": len(plan.ready_tasks),
                "pending_approval_count": len(plan.pending_approvals),
                "reconcile_call_count": (
                    len(reconcile_path.read_text(encoding="utf-8").splitlines())
                    if reconcile_path.exists()
                    else 0
                ),
            }
        )
        return

    plan = recovery.recover(run_id, owner_id="recovery-owner")
    if mode == "recover_e":
        before = load_state(
            config, run_id, task_id, attempt_id, tool_execution_id
        )
        service = ApprovalService(config, recovery_service=recovery)
        approval = plan.pending_approvals[0]
        run = RepositoryUnitOfWork.execute(
            config,
            lambda uow: uow.runs.get(run_id),
            write=False,
        )
        service.resolve(
            approval.id,
            approved=True,
            resolved_by="process-test-operator",
            decision_note="dispatch must be externally reconciled",
            expected_run_version=run.version,
            command_id=str(uuid4()),
        )
        resumed = service.resume(run_id, owner_id="recovery-owner")
        emit(
            {
                "before_resume": before,
                "after_resume": load_state(
                    config, run_id, task_id, attempt_id
                ),
                "ready_task_count": len(resumed.ready_tasks),
            }
        )
        return

    if mode == "recover_c":
        marker = Path(marker_path)
        state = load_state(
            config, run_id, task_id, attempt_id, tool_execution_id
        )
        emit(
            {
                "state": state,
                "marker_lines": (
                    marker.read_text(encoding="utf-8").splitlines()
                    if marker.exists()
                    else []
                ),
                "marker_hash": (
                    hashlib.sha256(marker.read_bytes()).hexdigest()
                    if marker.exists()
                    else None
                ),
                "recovery_pending_approval_count": len(
                    plan.pending_approvals
                ),
            }
        )
        return

    state = load_state(config, run_id, task_id, attempt_id)
    emit(
        {
            "state": state,
            "active_attempt_count": len(plan.active_attempts),
            "ready_task_count": len(plan.ready_tasks),
            "pending_approval_count": len(plan.pending_approvals),
        }
    )


def resolve_f(db_path: str, run_id: str) -> None:
    config = SQLiteConfig(Path(db_path))
    service = ApprovalService(config)
    with RepositoryUnitOfWork(config, write=False) as uow:
        pending = uow.approvals.list_pending(run_id)
    resolved_ids = []
    for approval in pending:
        run = RepositoryUnitOfWork.execute(
            config,
            lambda uow: uow.runs.get(run_id),
            write=False,
        )
        service.resolve(
            approval.id,
            approved=True,
            resolved_by="process-test-operator",
            decision_note="approved for post-restart reconciliation",
            expected_run_version=run.version,
            command_id=str(uuid4()),
        )
        resolved_ids.append(approval.id)
    emit(
        {
            "resolved_approval_ids": resolved_ids,
            "state": load_state(
                config,
                run_id,
                task_id=read_task_id(config, run_id),
                attempt_id=read_attempt_id(config, run_id),
            ),
        }
    )
    block_for_parent()


def read_task_id(config: SQLiteConfig, run_id: str) -> str:
    return RepositoryUnitOfWork.execute(
        config,
        lambda uow: uow.connection.execute(
            "SELECT id FROM durable_tasks WHERE run_id=? ORDER BY created_at LIMIT 1",
            (run_id,),
        ).fetchone()[0],
        write=False,
    )


def read_attempt_id(config: SQLiteConfig, run_id: str) -> str:
    return RepositoryUnitOfWork.execute(
        config,
        lambda uow: uow.connection.execute(
            "SELECT id FROM task_attempts WHERE run_id=? "
            "ORDER BY attempt_no LIMIT 1",
            (run_id,),
        ).fetchone()[0],
        write=False,
    )


def main() -> None:
    mode = sys.argv[1]
    db_path = sys.argv[2]
    if mode.startswith("setup_"):
        hold_after_dispatch(mode.removeprefix("setup_"), db_path)
    elif mode == "resolve_f":
        resolve_f(db_path, sys.argv[3])
    else:
        recover_scenario(
            mode,
            db_path,
            sys.argv[3],
            sys.argv[4],
            sys.argv[5],
            sys.argv[6],
            sys.argv[7],
        )


if __name__ == "__main__":
    main()
