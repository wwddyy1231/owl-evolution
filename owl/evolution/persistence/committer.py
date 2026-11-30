"""Atomic projection, event, checkpoint, and command receipt commits."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Callable, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    Approval,
    Checkpoint,
    DurableTask,
    ExecutionEvent,
    ScoringPolicyVersion,
    TaskAttempt,
    TaskDependency,
    UUIDString,
    WorkerMetricsSnapshot,
)
from owl.evolution.domain.transitions import (
    transition_approval_status,
    transition_attempt_status,
    transition_run_status,
    transition_task_status,
    transition_tool_execution_status,
    transition_worker_status,
)

from .connection import SQLiteConfig
from .sqlite_repositories import OptimisticLockError
from .unit_of_work import RepositoryUnitOfWork


class CommandConflictError(RuntimeError):
    pass


class InjectedCommitFailure(RuntimeError):
    pass


class ProjectionUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    entity_type: Literal[
        "run", "task", "attempt", "tool_execution", "worker", "approval"
    ]
    entity_id: UUIDString
    target_status: str
    expected_status: Optional[str] = None
    expected_version: Optional[int] = Field(default=None, ge=0)
    values: dict[str, JsonValue] = Field(default_factory=dict)
    approval_resolved: bool = False
    reconciliation_resolved: bool = False
    recovery_authorized: bool = False
    in_flight_tasks: int = Field(default=0, ge=0)


class TransitionCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    command_id: UUIDString
    run_id: UUIDString
    expected_version: int = Field(ge=0)
    create_tasks: tuple[DurableTask, ...] = ()
    create_dependencies: tuple[TaskDependency, ...] = ()
    create_attempts: tuple[TaskAttempt, ...] = ()
    create_approvals: tuple[Approval, ...] = ()
    projection_updates: tuple[ProjectionUpdate, ...] = ()
    event: ExecutionEvent
    checkpoint: Optional[Checkpoint] = None

    def payload_hash(self) -> str:
        payload = self.model_dump(mode="json")
        for field in (
            "create_tasks",
            "create_dependencies",
            "create_attempts",
            "create_approvals",
        ):
            if not payload[field]:
                payload.pop(field)
        canonical = json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class CommitReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    command_id: UUIDString
    payload_hash: str
    already_applied: bool = False
    new_versions: dict[str, int] = Field(default_factory=dict)
    event_id: UUIDString
    checkpoint_id: Optional[UUIDString] = None
    committed_at: datetime


class AtomicStateCommitter:
    """The sole transaction boundary for durable state transitions."""

    def __init__(
        self, config: SQLiteConfig, *, fault_stage: Optional[str] = None
    ) -> None:
        self.config = config
        self.fault_stage = fault_stage

    def _fault(self, stage: str) -> None:
        if self.fault_stage == stage:
            raise InjectedCommitFailure(f"injected failure at {stage}")

    @staticmethod
    def _merge_projection_values(
        data: dict[str, object],
        values: dict[str, JsonValue],
        *,
        protected: frozenset[str],
    ) -> None:
        forbidden = protected.intersection(values)
        if forbidden:
            names = ", ".join(sorted(forbidden))
            raise ValueError(f"projection values cannot replace protected fields: {names}")
        data.update(values)

    def commit(self, command: TransitionCommand) -> CommitReceipt:
        payload_hash = command.payload_hash()

        def operation(uow: RepositoryUnitOfWork) -> CommitReceipt:
            existing = uow.connection.execute(
                "SELECT payload_hash,receipt_json FROM command_receipts "
                "WHERE command_id=?",
                (command.command_id,),
            ).fetchone()
            if existing is not None:
                if existing["payload_hash"] != payload_hash:
                    raise CommandConflictError(
                        "command_id already exists with a different payload"
                    )
                receipt = CommitReceipt.model_validate_json(existing["receipt_json"])
                return receipt.model_copy(update={"already_applied": True})

            if command.event.run_id != command.run_id:
                raise ValueError("event and command must belong to the same run")
            if command.checkpoint is not None and command.checkpoint.run_id != command.run_id:
                raise ValueError("checkpoint and command must belong to the same run")

            run = uow.runs.get(command.run_id)
            if run is None:
                raise KeyError(f"run {command.run_id} does not exist")
            if run.version != command.expected_version:
                raise OptimisticLockError(
                    f"run expected version {command.expected_version}, found {run.version}"
                )

            for task in command.create_tasks:
                if task.run_id != command.run_id:
                    raise ValueError("created task belongs to a different run")
                uow.tasks.create(task)
            self._fault("after_task_inserts")

            for dependency in command.create_dependencies:
                if dependency.run_id != command.run_id:
                    raise ValueError(
                        "created dependency belongs to a different run"
                    )
                if uow.tasks.get(command.run_id, dependency.task_id) is None:
                    raise KeyError(
                        f"dependency task {dependency.task_id} does not exist"
                    )
                if (
                    uow.tasks.get(command.run_id, dependency.depends_on_task_id)
                    is None
                ):
                    raise KeyError(
                        "dependency target "
                        f"{dependency.depends_on_task_id} does not exist"
                    )
                uow.tasks.upsert_graph([], [dependency])
            self._fault("after_dependency_inserts")

            for attempt in command.create_attempts:
                if attempt.run_id != command.run_id:
                    raise ValueError("created attempt belongs to a different run")
                if uow.tasks.get(command.run_id, attempt.task_id) is None:
                    raise KeyError(
                        f"attempt task {attempt.task_id} does not exist"
                    )
                uow.attempts.create(attempt)
            self._fault("after_attempt_inserts")

            for approval in command.create_approvals:
                if approval.run_id != command.run_id:
                    raise ValueError(
                        "created approval belongs to a different run"
                    )
                uow.approvals.request(approval)
            self._fault("after_approval_inserts")

            new_versions: dict[str, int] = {}
            run_update = None
            for update in command.projection_updates:
                if update.entity_type == "run":
                    if update.entity_id != command.run_id:
                        raise ValueError("run projection id differs from command run")
                    if run_update is not None:
                        raise ValueError("command contains multiple run updates")
                    run_update = update
                    continue
                self._apply_non_run_update(uow, command.run_id, update, new_versions)

            now = datetime.now(timezone.utc)
            run_data = run.model_dump()
            if run_update is not None:
                target = RunStatus(run_update.target_status)
                expected = (
                    RunStatus(run_update.expected_status)
                    if run_update.expected_status is not None
                    else None
                )
                transition_run_status(
                    run.status,
                    target,
                    expected_status=expected,
                    current_version=run.version,
                    expected_version=run_update.expected_version,
                    approval_resolved=run_update.approval_resolved,
                )
                self._merge_projection_values(
                    run_data,
                    run_update.values,
                    protected=frozenset({"id", "status", "version", "updated_at"}),
                )
                run_data["status"] = target
            run_data["version"] = run.version + 1
            run_data["updated_at"] = now
            next_run = type(run).model_validate(run_data)
            uow.runs.update(next_run, run.version)
            new_versions["run"] = next_run.version
            self._fault("after_projection")

            stored_event = uow.events.append(command.event)
            self._fault("after_event")
            if command.checkpoint is not None:
                uow.checkpoints.save(command.checkpoint)
            self._fault("after_checkpoint")

            receipt = CommitReceipt(
                command_id=command.command_id,
                payload_hash=payload_hash,
                new_versions=new_versions,
                event_id=stored_event.event_id,
                checkpoint_id=(
                    command.checkpoint.id if command.checkpoint is not None else None
                ),
                committed_at=now,
            )
            self._fault("before_receipt")
            uow.connection.execute(
                "INSERT INTO command_receipts"
                "(command_id,run_id,payload_hash,receipt_json,committed_at) "
                "VALUES (?,?,?,?,?)",
                (
                    command.command_id,
                    command.run_id,
                    payload_hash,
                    receipt.model_dump_json(),
                    now.isoformat(),
                ),
            )
            return receipt

        return RepositoryUnitOfWork.execute(self.config, operation)

    def commit_metrics_snapshot(
        self,
        policy: ScoringPolicyVersion,
        snapshot: WorkerMetricsSnapshot,
    ) -> WorkerMetricsSnapshot:
        """Atomically append an immutable policy and metrics snapshot."""

        def operation(uow: RepositoryUnitOfWork) -> WorkerMetricsSnapshot:
            stored_policy = uow.metrics.save_policy(policy)
            self._fault("after_metrics_policy")
            if (
                stored_policy.policy_id != snapshot.scoring_policy_id
                or stored_policy.version != snapshot.scoring_policy_version
            ):
                raise ValueError("snapshot references another scoring policy")
            stored_snapshot = uow.metrics.save_snapshot(snapshot)
            self._fault("after_metrics_snapshot")
            return stored_snapshot

        return RepositoryUnitOfWork.execute(self.config, operation)

    def commit_registry_command(
        self,
        *,
        command_id: str,
        operation_type: str,
        payload: dict[str, JsonValue],
        operation: Callable[[RepositoryUnitOfWork], dict[str, JsonValue]],
    ) -> dict[str, JsonValue]:
        """Execute one idempotent global registry mutation atomically."""

        UUID(command_id)
        canonical = json.dumps(
            {"operation_type": operation_type, "payload": payload},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        payload_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

        def commit_operation(
            uow: RepositoryUnitOfWork,
        ) -> dict[str, JsonValue]:
            existing = uow.connection.execute(
                "SELECT operation_type,payload_hash,result_json "
                "FROM registry_command_receipts WHERE command_id=?",
                (command_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["operation_type"] != operation_type
                    or existing["payload_hash"] != payload_hash
                ):
                    raise CommandConflictError(
                        "registry command_id already has another payload"
                    )
                return json.loads(existing["result_json"])
            result = operation(uow)
            self._fault("after_registry_operation")
            result_json = json.dumps(
                result,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            self._fault("before_registry_receipt")
            uow.connection.execute(
                "INSERT INTO registry_command_receipts "
                "(command_id,operation_type,payload_hash,result_json,committed_at) "
                "VALUES (?,?,?,?,?)",
                (
                    command_id,
                    operation_type,
                    payload_hash,
                    result_json,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            return result

        return RepositoryUnitOfWork.execute(self.config, commit_operation)

    def commit_adaptive_command(
        self,
        *,
        command_id: str,
        operation_type: str,
        payload: dict[str, JsonValue],
        operation: Callable[[RepositoryUnitOfWork], dict[str, JsonValue]],
    ) -> dict[str, JsonValue]:
        """Atomically persist one idempotent planning or replanning result."""

        UUID(command_id)
        canonical = json.dumps(
            {"operation_type": operation_type, "payload": payload},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        payload_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

        def commit_operation(uow: RepositoryUnitOfWork) -> dict[str, JsonValue]:
            existing = uow.connection.execute(
                "SELECT operation_type,payload_hash,result_json "
                "FROM adaptive_command_receipts WHERE command_id=?",
                (command_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["operation_type"] != operation_type
                    or existing["payload_hash"] != payload_hash
                ):
                    raise CommandConflictError(
                        "adaptive command_id already has another payload"
                    )
                result = json.loads(existing["result_json"])
                result["already_applied"] = True
                return result
            result = operation(uow)
            self._fault("after_adaptive_operation")
            result_json = json.dumps(
                result, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            )
            uow.connection.execute(
                "INSERT INTO adaptive_command_receipts "
                "(command_id,operation_type,payload_hash,result_json,committed_at) "
                "VALUES (?,?,?,?,?)",
                (
                    command_id,
                    operation_type,
                    payload_hash,
                    result_json,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            return result

        return RepositoryUnitOfWork.execute(self.config, commit_operation)

    def commit_assignment_command(
        self,
        *,
        command_id: str,
        operation_type: str,
        payload: dict[str, JsonValue],
        operation: Callable[[RepositoryUnitOfWork], dict[str, JsonValue]],
    ) -> dict[str, JsonValue]:
        """Execute one idempotent T9 selection or assignment transaction."""

        UUID(command_id)
        canonical = json.dumps(
            {"operation_type": operation_type, "payload": payload},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        payload_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

        def commit_operation(uow: RepositoryUnitOfWork) -> dict[str, JsonValue]:
            existing = uow.connection.execute(
                "SELECT operation_type,payload_hash,result_json "
                "FROM assignment_command_receipts WHERE command_id=?",
                (command_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["operation_type"] != operation_type
                    or existing["payload_hash"] != payload_hash
                ):
                    raise CommandConflictError(
                        "assignment command_id already has another payload"
                    )
                result = json.loads(existing["result_json"])
                result["already_applied"] = True
                return result
            result = operation(uow)
            self._fault("after_assignment_operation")
            result_json = json.dumps(
                result, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            )
            uow.connection.execute(
                "INSERT INTO assignment_command_receipts "
                "(command_id,operation_type,payload_hash,result_json,committed_at) "
                "VALUES (?,?,?,?,?)",
                (
                    command_id,
                    operation_type,
                    payload_hash,
                    result_json,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            return result

        return RepositoryUnitOfWork.execute(self.config, commit_operation)

    async def commit_async(self, command: TransitionCommand) -> CommitReceipt:
        """Await the full synchronous transaction in one worker thread."""

        import asyncio

        return await asyncio.to_thread(self.commit, command)

    def _apply_non_run_update(
        self,
        uow: RepositoryUnitOfWork,
        run_id: str,
        update: ProjectionUpdate,
        versions: dict[str, int],
    ) -> None:
        now = datetime.now(timezone.utc)
        if update.entity_type == "task":
            current = uow.tasks.get(run_id, update.entity_id)
            if current is None:
                raise KeyError(f"task {update.entity_id} does not exist")
            target = TaskStatus(update.target_status)
            transition_task_status(
                current.status,
                target,
                expected_status=(
                    TaskStatus(update.expected_status)
                    if update.expected_status
                    else None
                ),
                current_version=current.version,
                expected_version=update.expected_version,
                approval_resolved=update.approval_resolved,
                reconciliation_resolved=update.reconciliation_resolved,
                recovery_authorized=update.recovery_authorized,
            )
            data = current.model_dump()
            self._merge_projection_values(
                data,
                update.values,
                protected=frozenset(
                    {"id", "run_id", "status", "version", "updated_at"}
                ),
            )
            data.update(status=target, version=current.version + 1, updated_at=now)
            changed = type(current).model_validate(data)
            uow.tasks.update(changed, current.version)
            versions[f"task:{current.id}"] = changed.version
        elif update.entity_type == "attempt":
            current = uow.attempts.get(update.entity_id)
            if current is None or current.run_id != run_id:
                raise KeyError(f"attempt {update.entity_id} does not exist")
            target = AttemptStatus(update.target_status)
            transition_attempt_status(
                current.status,
                target,
                expected_status=(
                    AttemptStatus(update.expected_status)
                    if update.expected_status
                    else None
                ),
                reconciliation_resolved=update.reconciliation_resolved,
            )
            data = current.model_dump()
            self._merge_projection_values(
                data,
                update.values,
                protected=frozenset({"id", "run_id", "task_id", "status"}),
            )
            data["status"] = target
            changed = type(current).model_validate(data)
            uow.attempts.update(changed, current.status.value)
        elif update.entity_type == "tool_execution":
            current = uow.tools.get(update.entity_id)
            if current is None or current.run_id != run_id:
                raise KeyError(f"tool execution {update.entity_id} does not exist")
            target = ToolExecutionStatus(update.target_status)
            transition_tool_execution_status(
                current.status,
                target,
                expected_status=(
                    ToolExecutionStatus(update.expected_status)
                    if update.expected_status
                    else None
                ),
                reconciliation_resolved=update.reconciliation_resolved,
            )
            data = current.model_dump()
            self._merge_projection_values(
                data,
                update.values,
                protected=frozenset(
                    {"id", "run_id", "task_id", "attempt_id", "status", "updated_at"}
                ),
            )
            data.update(status=target, updated_at=now)
            changed = type(current).model_validate(data)
            uow.tools.update(changed, current.status.value)
        elif update.entity_type == "worker":
            current = uow.workers.get_run_worker(update.entity_id)
            if current is None or current.run_id != run_id:
                raise KeyError(f"worker {update.entity_id} does not exist")
            target = WorkerStatus(update.target_status)
            transition_worker_status(
                current.status,
                target,
                expected_status=(
                    WorkerStatus(update.expected_status)
                    if update.expected_status
                    else None
                ),
                current_version=current.version,
                expected_version=update.expected_version,
                in_flight_tasks=update.in_flight_tasks,
            )
            data = current.model_dump()
            self._merge_projection_values(
                data,
                update.values,
                protected=frozenset(
                    {
                        "id",
                        "run_id",
                        "worker_spec_id",
                        "worker_spec_version",
                        "status",
                        "version",
                        "updated_at",
                    }
                ),
            )
            data.update(status=target, version=current.version + 1, updated_at=now)
            changed = type(current).model_validate(data)
            uow.workers.update_run_worker(changed, current.version)
            versions[f"worker:{current.id}"] = changed.version
        elif update.entity_type == "approval":
            current = uow.approvals.get(update.entity_id)
            if current is None or current.run_id != run_id:
                raise KeyError(f"approval {update.entity_id} does not exist")
            target = ApprovalStatus(update.target_status)
            transition_approval_status(
                current.status,
                target,
                expected_status=(
                    ApprovalStatus(update.expected_status)
                    if update.expected_status
                    else None
                ),
            )
            data = current.model_dump()
            self._merge_projection_values(
                data,
                update.values,
                protected=frozenset(
                    {"id", "run_id", "task_id", "tool_execution_id", "status", "updated_at"}
                ),
            )
            data.update(status=target, updated_at=now)
            changed = type(current).model_validate(data)
            uow.approvals.resolve(changed, current.status.value)
        else:
            raise ValueError(f"unsupported projection type {update.entity_type}")
