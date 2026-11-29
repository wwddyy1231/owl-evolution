"""Durable tool execution ledger and evidence-based reconciliation."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Collection, Optional, Protocol
from uuid import uuid4

from pydantic import JsonValue

from owl.evolution.domain.enums import ToolExecutionStatus, ToolPolicy
from owl.evolution.domain.models import ExecutionEvent, ToolExecution
from owl.evolution.domain.transitions import StateConflictError
from owl.evolution.persistence import (
    AtomicStateCommitter,
    OptimisticLockError,
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
    TransitionCommand,
)

from .executors import (
    ControlledSubprocessExecutor,
    WorkspacePolicy,
    sha256_file,
)
from .policies import sha256_json


class ToolLedgerError(RuntimeError):
    pass


class ToolExecutionNotFound(ToolLedgerError):
    pass


class ToolIdempotencyConflict(ToolLedgerError):
    pass


class ToolExecutionInProgress(ToolLedgerError):
    pass


class ToolExecutionPreviouslyFailed(ToolLedgerError):
    pass


class ReconciliationDetermination(str, Enum):
    CONFIRMED_SUCCEEDED = "CONFIRMED_SUCCEEDED"
    CONFIRMED_NOT_EXECUTED = "CONFIRMED_NOT_EXECUTED"
    UNKNOWN = "UNKNOWN"
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    determination: ReconciliationDetermination
    result: Optional[JsonValue] = None
    external_ref: Optional[str] = None
    details: str = ""


class ToolReconciler(Protocol):
    def reconcile(self, execution: ToolExecution) -> ReconciliationResult: ...


class FileWriteReconciler:
    def __init__(
        self,
        workspace: WorkspacePolicy,
        path: str | Path,
        expected_hash: str,
    ) -> None:
        self.workspace = workspace
        self.path = path
        self.expected_hash = expected_hash

    def reconcile(self, execution: ToolExecution) -> ReconciliationResult:
        path = self.workspace.resolve(self.path)
        if not path.exists():
            return ReconciliationResult(
                ReconciliationDetermination.CONFIRMED_NOT_EXECUTED,
                details="target file does not exist",
            )
        actual_hash = sha256_file(path)
        if actual_hash != self.expected_hash:
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="target file exists but content hash differs",
            )
        return ReconciliationResult(
            ReconciliationDetermination.CONFIRMED_SUCCEEDED,
            result={"path": str(path), "content_hash": actual_hash},
            external_ref=str(path),
            details="target file matches expected postcondition",
        )


class GitCommitReconciler:
    def __init__(
        self,
        executor: ControlledSubprocessExecutor,
        *,
        repository: str | Path,
        commit_hash: str,
        commit_message: Optional[str] = None,
        tree_hash: Optional[str] = None,
        current_ref: Optional[str] = None,
    ) -> None:
        self.executor = executor
        self.repository = repository
        self.commit_hash = commit_hash
        self.commit_message = commit_message
        self.tree_hash = tree_hash
        self.current_ref = current_ref

    def reconcile(self, execution: ToolExecution) -> ReconciliationResult:
        exists = self.executor.run(
            ("git", "cat-file", "-e", f"{self.commit_hash}^{{commit}}"),
            cwd=self.repository,
        )
        if exists.exit_code != 0:
            return ReconciliationResult(
                ReconciliationDetermination.CONFIRMED_NOT_EXECUTED,
                details="commit is absent",
            )
        message = self.executor.run(
            ("git", "show", "-s", "--format=%s", self.commit_hash),
            cwd=self.repository,
        ).stdout.strip()
        tree = self.executor.run(
            ("git", "show", "-s", "--format=%T", self.commit_hash),
            cwd=self.repository,
        ).stdout.strip()
        current_ref = self.executor.run(
            ("git", "rev-parse", "HEAD"), cwd=self.repository
        ).stdout.strip()
        if self.commit_message is not None and message != self.commit_message:
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="commit message does not match",
            )
        if self.tree_hash is not None and tree != self.tree_hash:
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="tree hash does not match",
            )
        if self.current_ref is not None and current_ref != self.current_ref:
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="current ref does not match",
            )
        return ReconciliationResult(
            ReconciliationDetermination.CONFIRMED_SUCCEEDED,
            result={
                "commit_hash": self.commit_hash,
                "commit_message": message,
                "tree_hash": tree,
                "current_ref": current_ref,
            },
            external_ref=self.commit_hash,
            details="commit evidence matches",
        )


class TestExecutionReconciler:
    def __init__(
        self,
        workspace: WorkspacePolicy,
        artifact_path: str | Path,
        *,
        argv: tuple[str, ...],
        cwd: str,
        input_hashes: dict[str, str],
    ) -> None:
        self.workspace = workspace
        self.artifact_path = artifact_path
        self.argv = argv
        self.cwd = cwd
        self.input_hashes = input_hashes

    def reconcile(self, execution: ToolExecution) -> ReconciliationResult:
        path = self.workspace.resolve(self.artifact_path)
        if not path.exists():
            return ReconciliationResult(
                ReconciliationDetermination.CONFIRMED_NOT_EXECUTED,
                details="test result artifact is absent",
            )
        try:
            evidence = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="test result artifact cannot be validated",
            )
        expected = {
            "argv": list(self.argv),
            "cwd": self.cwd,
            "input_hashes": self.input_hashes,
        }
        if any(evidence.get(key) != value for key, value in expected.items()):
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="test invocation evidence differs",
            )
        if not isinstance(evidence.get("exit_code"), int):
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="test artifact has no valid exit code",
            )
        return ReconciliationResult(
            ReconciliationDetermination.CONFIRMED_SUCCEEDED,
            result=evidence,
            external_ref=str(path),
            details="test execution artifact is complete",
        )


class ExternalAPIReconciler:
    def __init__(
        self,
        query: Optional[Callable[[str, str], ReconciliationResult]],
    ) -> None:
        self.query = query

    def reconcile(self, execution: ToolExecution) -> ReconciliationResult:
        if self.query is None or execution.external_ref is None:
            return ReconciliationResult(
                ReconciliationDetermination.APPROVAL_REQUIRED,
                details="external operation has no queryable reference",
            )
        try:
            return self.query(execution.external_ref, execution.idempotency_key)
        except Exception as exc:
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details=f"external query failed: {type(exc).__name__}",
            )


class ToolExecutionLedger:
    """Repository-backed lifecycle service with an audit event per transition."""

    def __init__(self, config: SQLiteConfig) -> None:
        self.config = config
        self.committer = AtomicStateCommitter(config)

    def plan(
        self,
        *,
        run_id: str,
        task_id: str,
        attempt_id: str,
        tool_name: str,
        tool_version: str,
        policy: ToolPolicy,
        idempotency_key: str,
        args_json: dict[str, JsonValue],
        args_hash: str,
    ) -> ToolExecution:
        def operation(uow: RepositoryUnitOfWork) -> ToolExecution:
            existing = uow.tools.find_by_key(run_id, tool_name, idempotency_key)
            if existing is not None:
                if (
                    existing.args_hash != args_hash
                    or existing.args_json != args_json
                    or existing.tool_version != tool_version
                    or existing.policy is not policy
                    or existing.task_id != task_id
                ):
                    raise ToolIdempotencyConflict(
                        "idempotency key is already bound to different arguments"
                    )
                return existing
            run = uow.runs.get(run_id)
            if run is None:
                raise ToolLedgerError(f"run {run_id} does not exist")
            now = datetime.now(timezone.utc)
            execution = ToolExecution(
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                tool_name=tool_name,
                tool_version=tool_version,
                policy=policy,
                idempotency_key=idempotency_key,
                args_json=args_json,
                args_hash=args_hash,
                planned_at=now,
                updated_at=now,
            )
            uow.tools.plan(execution)
            uow.events.append(
                self._event(execution, "TOOL_EXECUTION_PLANNED", {})
            )
            changed_run = run.model_copy(
                update={"version": run.version + 1, "updated_at": now}
            )
            uow.runs.update(changed_run, run.version)
            return execution

        return RepositoryUnitOfWork.execute(self.config, operation)

    def get_by_id(self, execution_id: str) -> Optional[ToolExecution]:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tools.get(execution_id),
            write=False,
        )

    def find_by_idempotency_key(
        self, run_id: str, tool_name: str, idempotency_key: str
    ) -> Optional[ToolExecution]:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tools.find_by_key(
                run_id, tool_name, idempotency_key
            ),
            write=False,
        )

    def list_by_run(self, run_id: str) -> list[ToolExecution]:
        def operation(uow: RepositoryUnitOfWork) -> list[ToolExecution]:
            rows = uow.connection.execute(
                "SELECT id FROM tool_executions WHERE run_id=? ORDER BY planned_at,id",
                (run_id,),
            ).fetchall()
            return [
                execution
                for row in rows
                if (execution := uow.tools.get(row["id"])) is not None
            ]

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def recover_running(
        self, run_id: str, *, active_attempt_ids: Collection[str]
    ) -> list[ToolExecution]:
        """Mark RUNNING calls from inactive attempts UNKNOWN during recovery."""
        active = frozenset(active_attempt_ids)
        recovered: list[ToolExecution] = []
        for execution in self.list_by_run(run_id):
            if (
                execution.status is ToolExecutionStatus.RUNNING
                and execution.attempt_id not in active
            ):
                recovered.append(
                    self.mark_unknown(
                        execution.id,
                        "execution was RUNNING in an inactive attempt at recovery",
                    )
                )
        return recovered

    def start(self, execution_id: str) -> ToolExecution:
        return self._transition(
            execution_id,
            ToolExecutionStatus.RUNNING,
            expected_status=ToolExecutionStatus.PLANNED,
            values={"started_at": datetime.now(timezone.utc).isoformat()},
        )

    def succeed(
        self,
        execution_id: str,
        result: JsonValue,
        *,
        external_ref: Optional[str] = None,
        reconciliation_resolved: bool = False,
    ) -> ToolExecution:
        values: dict[str, Any] = {
            "result_json": result,
            "result_hash": sha256_json(result),
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "error": None,
            "reconcile_status": (
                "CONFIRMED_SUCCEEDED" if reconciliation_resolved else None
            ),
        }
        if external_ref is not None:
            values["external_ref"] = external_ref
        return self._transition(
            execution_id,
            ToolExecutionStatus.SUCCEEDED,
            expected_status=(
                ToolExecutionStatus.UNKNOWN
                if reconciliation_resolved
                else ToolExecutionStatus.RUNNING
            ),
            values=values,
            reconciliation_resolved=reconciliation_resolved,
        )

    def fail(
        self,
        execution_id: str,
        error: str,
        *,
        reconciliation_resolved: bool = False,
    ) -> ToolExecution:
        return self._transition(
            execution_id,
            ToolExecutionStatus.FAILED,
            expected_status=(
                ToolExecutionStatus.UNKNOWN
                if reconciliation_resolved
                else ToolExecutionStatus.RUNNING
            ),
            values={
                "error": error,
                "finished_at": datetime.now(timezone.utc).isoformat(),
                "reconcile_status": (
                    "CONFIRMED_NOT_EXECUTED"
                    if reconciliation_resolved
                    else None
                ),
            },
            reconciliation_resolved=reconciliation_resolved,
        )

    def mark_unknown(self, execution_id: str, error: str) -> ToolExecution:
        return self._transition(
            execution_id,
            ToolExecutionStatus.UNKNOWN,
            expected_status=ToolExecutionStatus.RUNNING,
            values={"error": error, "reconcile_status": "UNKNOWN"},
        )

    def require_approval(self, execution_id: str, reason: str) -> ToolExecution:
        execution = self._require(execution_id)
        return self._transition(
            execution_id,
            execution.status,
            expected_status=execution.status,
            values={"error": reason, "reconcile_status": "APPROVAL_REQUIRED"},
            event_suffix="APPROVAL_REQUIRED",
        )

    def reconcile(
        self, execution_id: str, reconciler: ToolReconciler
    ) -> ReconciliationResult:
        execution = self._require(execution_id)
        if execution.status is not ToolExecutionStatus.UNKNOWN:
            raise ToolLedgerError("only UNKNOWN executions can be reconciled")
        try:
            result = reconciler.reconcile(execution)
        except Exception as exc:
            result = ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details=f"reconciler failed: {type(exc).__name__}",
            )
        if result.determination is ReconciliationDetermination.CONFIRMED_SUCCEEDED:
            envelope: JsonValue = (
                result.result if result.result is not None else {"value": None}
            )
            self.succeed(
                execution_id,
                envelope,
                external_ref=result.external_ref,
                reconciliation_resolved=True,
            )
        elif result.determination is ReconciliationDetermination.CONFIRMED_NOT_EXECUTED:
            self.fail(
                execution_id,
                result.details or "confirmed not executed",
                reconciliation_resolved=True,
            )
        else:
            self._transition(
                execution_id,
                ToolExecutionStatus.UNKNOWN,
                expected_status=ToolExecutionStatus.UNKNOWN,
                values={
                    "reconcile_status": result.determination.value,
                    "error": result.details,
                },
                event_suffix=f"RECONCILE_{result.determination.value}",
            )
        return result

    def _require(self, execution_id: str) -> ToolExecution:
        execution = self.get_by_id(execution_id)
        if execution is None:
            raise ToolExecutionNotFound(execution_id)
        return execution

    def _transition(
        self,
        execution_id: str,
        target_status: ToolExecutionStatus,
        *,
        expected_status: ToolExecutionStatus,
        values: dict[str, Any],
        reconciliation_resolved: bool = False,
        event_suffix: Optional[str] = None,
    ) -> ToolExecution:
        for _ in range(4):
            execution = self._require(execution_id)
            if execution.status is not expected_status:
                if execution.status is ToolExecutionStatus.RUNNING:
                    raise ToolExecutionInProgress(execution_id)
                if execution.status is ToolExecutionStatus.FAILED:
                    raise ToolExecutionPreviouslyFailed(execution.error or execution_id)
                raise ToolLedgerError(
                    f"expected {expected_status.value}, found {execution.status.value}"
                )
            run = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.runs.get(execution.run_id),
                write=False,
            )
            if run is None:
                raise ToolLedgerError(f"run {execution.run_id} does not exist")
            suffix = event_suffix or target_status.value
            event = self._event(
                execution,
                f"TOOL_EXECUTION_{suffix}",
                {"from": execution.status.value, "to": target_status.value},
            ).model_copy(
                update={
                    "dedupe_key": (
                        f"tool:{execution.id}:{suffix}:run-version:{run.version}"
                    )
                }
            )
            command = TransitionCommand(
                command_id=str(uuid4()),
                run_id=execution.run_id,
                expected_version=run.version,
                projection_updates=(
                    ProjectionUpdate(
                        entity_type="tool_execution",
                        entity_id=execution.id,
                        expected_status=expected_status.value,
                        target_status=target_status.value,
                        values=values,
                        reconciliation_resolved=reconciliation_resolved,
                    ),
                ),
                event=event,
            )
            try:
                self.committer.commit(command)
                return self._require(execution_id)
            except (OptimisticLockError, StateConflictError):
                continue
        raise OptimisticLockError("tool transition exceeded optimistic retries")

    @staticmethod
    def _event(
        execution: ToolExecution,
        event_type: str,
        payload: dict[str, JsonValue],
    ) -> ExecutionEvent:
        suffix = event_type.removeprefix("TOOL_EXECUTION_")
        return ExecutionEvent(
            run_id=execution.run_id,
            task_id=execution.task_id,
            attempt_id=execution.attempt_id,
            event_type=event_type,
            source="TOOL",
            payload_json={"tool_execution_id": execution.id, **payload},
            dedupe_key=f"tool:{execution.id}:{suffix}",
        )
