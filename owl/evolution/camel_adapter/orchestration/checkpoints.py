"""Hash-checked checkpoints committed with state transitions and events."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Optional
from uuid import UUID, uuid5

from pydantic import JsonValue

from owl.evolution.domain.enums import CheckpointKind, RunStatus
from owl.evolution.domain.models import (
    Approval,
    Checkpoint,
    DurableTask,
    ExecutionEvent,
    TaskAttempt,
    TaskDependency,
)
from owl.evolution.persistence import (
    AtomicStateCommitter,
    OptimisticLockError,
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
    TransitionCommand,
)


class CheckpointError(RuntimeError):
    pass


class CheckpointConflictError(CheckpointError):
    pass


class CheckpointIntegrityError(CheckpointError):
    pass


CHECKPOINT_SCHEMA_VERSION = 1


def canonical_json(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise CheckpointError("checkpoint payload must be JSON serializable") from exc


def payload_hash(payload: dict[str, JsonValue]) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


class CheckpointService:
    """Commit a checkpoint, event, projections, and receipt atomically."""

    def __init__(
        self,
        config: SQLiteConfig,
        *,
        committer: Optional[AtomicStateCommitter] = None,
        schema_version: int = CHECKPOINT_SCHEMA_VERSION,
    ) -> None:
        if schema_version <= 0:
            raise ValueError("schema_version must be positive")
        self.config = config
        self.committer = committer or AtomicStateCommitter(config)
        self.schema_version = schema_version

    def commit_checkpoint(
        self,
        *,
        run_id: str,
        kind: CheckpointKind,
        operation_key: str,
        payload: dict[str, JsonValue],
        task_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
        projection_updates: tuple[ProjectionUpdate, ...] = (),
        run_status: Optional[RunStatus] = None,
        create_tasks: tuple[DurableTask, ...] = (),
        create_dependencies: tuple[TaskDependency, ...] = (),
        create_attempts: tuple[TaskAttempt, ...] = (),
        create_approvals: tuple[Approval, ...] = (),
        expected_run_version: Optional[int] = None,
        approval_resolved: bool = False,
        command_id: Optional[str] = None,
    ) -> Checkpoint:
        _, checkpoint = self._commit(
            run_id=run_id,
            kind=kind,
            operation_key=operation_key,
            payload=payload,
            task_id=task_id,
            attempt_id=attempt_id,
            projection_updates=projection_updates,
            run_status=run_status,
            create_tasks=create_tasks,
            create_dependencies=create_dependencies,
            create_attempts=create_attempts,
            create_approvals=create_approvals,
            expected_run_version=expected_run_version,
            approval_resolved=approval_resolved,
            command_id=command_id,
        )
        if checkpoint is None:
            raise CheckpointError("checkpoint commit returned no checkpoint")
        return checkpoint

    def commit_event(
        self,
        *,
        run_id: str,
        event_type: str,
        operation_key: str,
        payload: dict[str, JsonValue],
        task_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
        worker_id: Optional[str] = None,
        projection_updates: tuple[ProjectionUpdate, ...] = (),
        run_status: Optional[RunStatus] = None,
        create_tasks: tuple[DurableTask, ...] = (),
        create_dependencies: tuple[TaskDependency, ...] = (),
        create_attempts: tuple[TaskAttempt, ...] = (),
        create_approvals: tuple[Approval, ...] = (),
        expected_run_version: Optional[int] = None,
        approval_resolved: bool = False,
        command_id: Optional[str] = None,
    ) -> ExecutionEvent:
        event, _ = self._commit(
            run_id=run_id,
            kind=None,
            operation_key=operation_key,
            payload=payload,
            task_id=task_id,
            attempt_id=attempt_id,
            worker_id=worker_id,
            event_type=event_type,
            projection_updates=projection_updates,
            run_status=run_status,
            create_tasks=create_tasks,
            create_dependencies=create_dependencies,
            create_attempts=create_attempts,
            create_approvals=create_approvals,
            expected_run_version=expected_run_version,
            approval_resolved=approval_resolved,
            command_id=command_id,
        )
        return event

    def _commit(
        self,
        *,
        run_id: str,
        kind: Optional[CheckpointKind],
        operation_key: str,
        payload: dict[str, JsonValue],
        task_id: Optional[str],
        attempt_id: Optional[str],
        projection_updates: tuple[ProjectionUpdate, ...],
        run_status: Optional[RunStatus],
        worker_id: Optional[str] = None,
        event_type: Optional[str] = None,
        create_tasks: tuple[DurableTask, ...] = (),
        create_dependencies: tuple[TaskDependency, ...] = (),
        create_attempts: tuple[TaskAttempt, ...] = (),
        create_approvals: tuple[Approval, ...] = (),
        expected_run_version: Optional[int] = None,
        approval_resolved: bool = False,
        command_id: Optional[str] = None,
    ) -> tuple[ExecutionEvent, Optional[Checkpoint]]:
        if not operation_key.strip():
            raise ValueError("operation_key must not be empty")
        if "operation_key" in payload or "checkpoint_id" in payload:
            raise CheckpointError(
                "checkpoint payload cannot replace reserved event fields"
            )
        body_hash = payload_hash(payload)
        operation_digest = hashlib.sha256(
            operation_key.encode("utf-8")
        ).hexdigest()
        dedupe_key = f"durable-checkpoint:v1:{run_id}:{operation_digest}"
        actual_command_id = command_id or str(
            uuid5(UUID(run_id), f"command:{operation_digest}")
        )
        checkpoint_id = (
            str(uuid5(UUID(run_id), f"checkpoint:{operation_digest}"))
            if kind is not None
            else None
        )
        stable_event_id = str(uuid5(UUID(run_id), f"event:{operation_digest}"))
        actual_event_type = event_type or (
            kind.value if kind is not None else "DURABLE_STATE_TRANSITION"
        )

        for _ in range(5):
            existing = self._find_existing(dedupe_key)
            if existing is not None:
                event, checkpoint = existing
                expected_payload = {
                    **payload,
                    "operation_key": operation_key,
                    **(
                        {"checkpoint_id": checkpoint_id}
                        if checkpoint_id is not None
                        else {}
                    ),
                }
                if (
                    event.event_type != actual_event_type
                    or event.task_id != task_id
                    or event.attempt_id != attempt_id
                    or event.worker_id != worker_id
                    or event.payload_json != expected_payload
                ):
                    raise CheckpointConflictError(
                        "operation_key is already bound to different event data"
                    )
                if kind is not None:
                    if checkpoint is None:
                        raise CheckpointIntegrityError(
                            "checkpoint event exists without its checkpoint"
                        )
                    self._validate_checkpoint(
                        checkpoint,
                        run_id=run_id,
                        kind=kind,
                        expected_hash=body_hash,
                        expected_payload=payload,
                    )
                elif checkpoint is not None:
                    raise CheckpointConflictError(
                        "event operation_key is already used by a checkpoint"
                    )
                return event, checkpoint

            run, sequence_no = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: (
                    uow.runs.get(run_id),
                    uow.connection.execute(
                        "SELECT COALESCE(MAX(sequence_no),0)+1 FROM checkpoints "
                        "WHERE run_id=?",
                        (run_id,),
                    ).fetchone()[0],
                ),
                write=False,
            )
            if run is None:
                raise KeyError(f"run {run_id} does not exist")
            if (
                expected_run_version is not None
                and run.version != expected_run_version
            ):
                raise OptimisticLockError(
                    f"run expected version {expected_run_version}, "
                    f"found {run.version}"
                )

            event_payload = {
                **payload,
                "operation_key": operation_key,
                **(
                    {"checkpoint_id": checkpoint_id}
                    if checkpoint_id is not None
                    else {}
                ),
            }
            event = ExecutionEvent(
                event_id=stable_event_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                worker_id=worker_id,
                event_type=actual_event_type,
                source="ORCHESTRATOR",
                payload_json=event_payload,
                dedupe_key=dedupe_key,
            )
            checkpoint = (
                Checkpoint(
                    id=checkpoint_id,
                    run_id=run_id,
                    sequence_no=sequence_no,
                    kind=kind,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    payload_json=payload,
                    payload_hash=body_hash,
                    schema_version=self.schema_version,
                    runtime_version=run.runtime_version,
                )
                if kind is not None
                else None
            )

            updates = list(projection_updates)
            updates.append(
                ProjectionUpdate(
                    entity_type="run",
                    entity_id=run_id,
                    expected_status=run.status.value,
                    target_status=(
                        run_status.value if run_status is not None else run.status.value
                    ),
                    expected_version=run.version,
                    approval_resolved=approval_resolved,
                )
            )
            command = TransitionCommand(
                command_id=actual_command_id,
                run_id=run_id,
                expected_version=run.version,
                create_tasks=create_tasks,
                create_dependencies=create_dependencies,
                create_attempts=create_attempts,
                create_approvals=create_approvals,
                projection_updates=tuple(updates),
                event=event,
                checkpoint=checkpoint,
            )
            try:
                self.committer.commit(command)
            except OptimisticLockError:
                if expected_run_version is not None:
                    raise
                continue
            except sqlite3.IntegrityError:
                # Another writer may have committed the same logical operation.
                if self._find_existing(dedupe_key) is not None:
                    continue
                raise
            committed = self._find_existing(dedupe_key)
            if committed is None:
                raise CheckpointIntegrityError(
                    "atomic checkpoint commit did not persist its event"
                )
            return committed
        raise OptimisticLockError(
            "checkpoint commit exceeded optimistic concurrency retries"
        )

    def latest_valid(self, run_id: str) -> Optional[Checkpoint]:
        checkpoint = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.checkpoints.get_latest_valid(run_id),
            write=False,
        )
        if checkpoint is None:
            return None
        run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(run_id), write=False
        )
        if run is None:
            raise KeyError(f"run {run_id} does not exist")
        self._validate_checkpoint(
            checkpoint,
            run_id=run_id,
            kind=checkpoint.kind,
            expected_hash=payload_hash(checkpoint.payload_json),
            expected_payload=checkpoint.payload_json,
            runtime_version=run.runtime_version,
        )
        return checkpoint

    def _find_existing(
        self, dedupe_key: str
    ) -> Optional[tuple[ExecutionEvent, Optional[Checkpoint]]]:
        def operation(uow: RepositoryUnitOfWork):
            row = uow.connection.execute(
                "SELECT event_id,payload_json FROM execution_events "
                "WHERE dedupe_key=?",
                (dedupe_key,),
            ).fetchone()
            if row is None:
                return None
            event = uow.events.get(row["event_id"])
            if event is None:
                raise CheckpointIntegrityError(
                    "checkpoint dedupe index references a missing event"
                )
            checkpoint_id = event.payload_json.get("checkpoint_id")
            checkpoint = (
                uow.checkpoints.get(checkpoint_id)
                if isinstance(checkpoint_id, str)
                else None
            )
            return event, checkpoint

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def _validate_checkpoint(
        self,
        checkpoint: Checkpoint,
        *,
        run_id: str,
        kind: CheckpointKind,
        expected_hash: str,
        expected_payload: dict[str, JsonValue],
        runtime_version: Optional[str] = None,
    ) -> None:
        if checkpoint.run_id != run_id or checkpoint.kind is not kind:
            raise CheckpointIntegrityError("checkpoint identity does not match")
        if checkpoint.schema_version != self.schema_version:
            raise CheckpointIntegrityError(
                f"unsupported checkpoint schema version {checkpoint.schema_version}"
            )
        expected_runtime = runtime_version
        if expected_runtime is not None and checkpoint.runtime_version != expected_runtime:
            raise CheckpointIntegrityError(
                "checkpoint runtime version does not match the run"
            )
        actual_hash = payload_hash(checkpoint.payload_json)
        if (
            actual_hash != checkpoint.payload_hash
            or checkpoint.payload_hash != expected_hash
            or checkpoint.payload_json != expected_payload
        ):
            raise CheckpointIntegrityError("checkpoint payload hash mismatch")
