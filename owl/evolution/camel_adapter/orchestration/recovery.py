"""Lease-aware recovery from persisted checkpoints, attempts, and tool records."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Mapping, Optional
from uuid import UUID, uuid5

from camel.tasks import Task

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    CheckpointKind,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
)
from owl.evolution.domain.models import (
    Approval,
    Checkpoint,
    DurableTask,
    Run,
    TaskAttempt,
)
from owl.evolution.persistence import (
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
)
from owl.evolution.tools import (
    ReconciliationDetermination,
    ToolExecutionLedger,
    ToolReconciler,
)

from .checkpoints import CheckpointService
from .task_mapper import TaskMapper


class RecoveryError(RuntimeError):
    pass


class RunLeaseHeldError(RecoveryError):
    pass


class ActiveAttemptError(RecoveryError):
    pass


class ApprovalDecisionError(RecoveryError):
    pass


@dataclass(frozen=True, slots=True)
class RecoveryPlan:
    run: Run
    latest_checkpoint: Optional[Checkpoint]
    active_attempts: tuple[TaskAttempt, ...]
    unknown_attempts: tuple[TaskAttempt, ...]
    unknown_tasks: tuple[DurableTask, ...]
    pending_approvals: tuple[Approval, ...]
    tasks_by_camel_id: Mapping[str, Task]
    ready_tasks: tuple[Task, ...]


class RecoveryService:
    def __init__(
        self,
        config: SQLiteConfig,
        *,
        checkpoint_service: Optional[CheckpointService] = None,
        task_mapper_factory=None,
        tool_ledger: Optional[ToolExecutionLedger] = None,
        tool_reconcilers: Optional[Mapping[str, ToolReconciler]] = None,
        heartbeat_timeout: timedelta = timedelta(minutes=2),
    ) -> None:
        if heartbeat_timeout.total_seconds() <= 0:
            raise ValueError("heartbeat_timeout must be positive")
        self.config = config
        self.checkpoints = checkpoint_service or CheckpointService(config)
        self.task_mapper_factory = task_mapper_factory or TaskMapper
        self.tool_ledger = tool_ledger or ToolExecutionLedger(config)
        self.tool_reconcilers = dict(tool_reconcilers or {})
        self.heartbeat_timeout = heartbeat_timeout

    def recover(
        self,
        run_id: str,
        *,
        owner_id: str,
        lease_duration: timedelta = timedelta(minutes=2),
        now: Optional[datetime] = None,
    ) -> RecoveryPlan:
        current_time = now or datetime.now(timezone.utc)
        if current_time.tzinfo is None or current_time.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        if lease_duration.total_seconds() <= 0:
            raise ValueError("lease_duration must be positive")
        if not owner_id.strip():
            raise ValueError("owner_id must not be empty")
        run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(run_id), write=False
        )
        if run is None:
            raise KeyError(f"run {run_id} does not exist")
        if run.status in {
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }:
            raise RecoveryError(
                f"terminal run {run_id} cannot be recovered"
            )
        if (
            run.owner_id is not None
            and run.owner_id != owner_id
            and run.lease_expires_at is not None
            and run.lease_expires_at > current_time
        ):
            raise RunLeaseHeldError(
                f"run {run_id} has a live lease owned by {run.owner_id}"
            )
        previous_lease_expired = (
            run.lease_expires_at is None
            or run.lease_expires_at <= current_time
        )
        attempts = self._active_attempts(run_id)
        cutoff = current_time - self.heartbeat_timeout
        fresh = tuple(
            attempt
            for attempt in attempts
            if attempt.heartbeat_at is not None and attempt.heartbeat_at > cutoff
        )
        if previous_lease_expired and fresh:
            raise ActiveAttemptError(
                "run lease expired but a worker heartbeat is still fresh; "
                "recovery is deferred until the attempt becomes stale"
            )
        self._claim_lease(
            run_id,
            owner_id,
            current_time + lease_duration,
            run.version,
        )

        if previous_lease_expired:
            for attempt in attempts:
                self._mark_attempt_unknown(
                    run_id,
                    attempt,
                    owner_id=owner_id,
                )
            attempt_task_ids = {attempt.task_id for attempt in attempts}
            for task in self._running_tasks_without_active_attempt(
                run_id, attempt_task_ids
            ):
                self._mark_task_unknown_without_attempt(
                    run_id,
                    task,
                    owner_id=owner_id,
                )
        active = attempts if not previous_lease_expired else ()
        self.tool_ledger.recover_running(
            run_id,
            active_attempt_ids={attempt.id for attempt in active},
        )
        self._reconcile_or_request_approval(run_id)

        mapper = self.task_mapper_factory(self.config, run_id)
        tasks = mapper.load_task_graph()
        durable_by_external = self._durable_tasks_by_external_id(mapper)
        ready = tuple(
            tasks[external_id]
            for external_id, durable in durable_by_external.items()
            if durable.status is TaskStatus.READY
            and external_id in tasks
        )
        recovered_run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(run_id), write=False
        )
        if recovered_run is None:
            raise KeyError(f"run {run_id} disappeared during recovery")
        unknown = self._unknown_attempts(run_id)
        unknown_tasks = self._unknown_tasks(run_id)
        approvals = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: tuple(uow.approvals.list_pending(run_id)),
            write=False,
        )
        return RecoveryPlan(
            run=recovered_run,
            latest_checkpoint=self.checkpoints.latest_valid(run_id),
            active_attempts=active,
            unknown_attempts=tuple(unknown),
            unknown_tasks=tuple(unknown_tasks),
            pending_approvals=approvals,
            tasks_by_camel_id=tasks,
            ready_tasks=ready,
        )

    def resume(
        self,
        run_id: str,
        *,
        owner_id: str,
        lease_duration: timedelta = timedelta(minutes=2),
        now: Optional[datetime] = None,
    ) -> RecoveryPlan:
        plan = self.recover(
            run_id,
            owner_id=owner_id,
            lease_duration=lease_duration,
            now=now,
        )
        if plan.pending_approvals:
            return plan
        if plan.run.status is not RunStatus.RECOVERING:
            raise RecoveryError(
                f"run {run_id} is {plan.run.status.value}, not ready to resume"
            )

        approved_tasks = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: {
                row["task_id"]
                for row in uow.connection.execute(
                    "SELECT DISTINCT task_id FROM approvals WHERE run_id=? "
                    "AND status=? AND task_id IS NOT NULL",
                    (run_id, ApprovalStatus.APPROVED.value),
                ).fetchall()
            },
            write=False,
        )
        unknown_attempts = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: tuple(
                attempt
                for row in uow.connection.execute(
                    "SELECT id FROM task_attempts WHERE run_id=? AND status=? "
                    "ORDER BY task_id,attempt_no DESC",
                    (run_id, AttemptStatus.UNKNOWN.value),
                ).fetchall()
                if (
                    attempt := uow.attempts.get(row["id"])
                ) is not None
            ),
            write=False,
        )
        latest_by_task: dict[str, TaskAttempt] = {}
        for attempt in unknown_attempts:
            latest_by_task.setdefault(attempt.task_id, attempt)
        requeued = False
        for task_id, attempt in latest_by_task.items():
            if (
                attempt.started_at is not None
                or attempt.error_type == "DispatchOutcomeUnknown"
                or task_id not in approved_tasks
            ):
                continue
            has_tool_records = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow, attempt_id=attempt.id: uow.connection.execute(
                    "SELECT 1 FROM tool_executions WHERE attempt_id=? LIMIT 1",
                    (attempt_id,),
                ).fetchone()
                is not None,
                write=False,
            )
            if has_tool_records:
                continue
            task = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow, task_id=task_id: uow.tasks.get(run_id, task_id),
                write=False,
            )
            if task is None or task.status is not TaskStatus.UNKNOWN:
                continue
            self.checkpoints.commit_checkpoint(
                run_id=run_id,
                kind=CheckpointKind.RECOVERY_APPLIED,
                operation_key=f"resume-unstarted-attempt:{attempt.id}",
                payload={
                    "task_id": task_id,
                    "attempt_id": attempt.id,
                    "determination": "WORKER_NOT_STARTED",
                },
                task_id=task_id,
                attempt_id=attempt.id,
                projection_updates=(
                    ProjectionUpdate(
                        entity_type="task",
                        entity_id=task_id,
                        expected_status=TaskStatus.UNKNOWN.value,
                        expected_version=task.version,
                        target_status=TaskStatus.READY.value,
                        reconciliation_resolved=True,
                    ),
                ),
            )
            requeued = True
        if requeued:
            return self.recover(
                run_id,
                owner_id=owner_id,
                lease_duration=lease_duration,
                now=now,
            )
        return plan

    def _claim_lease(
        self,
        run_id: str,
        owner_id: str,
        expires_at: datetime,
        expected_version: int,
    ) -> None:
        RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.runs.claim_lease(
                run_id,
                owner_id,
                expires_at,
                expected_version,
            ),
        )

    def _active_attempts(self, run_id: str) -> tuple[TaskAttempt, ...]:
        def operation(uow: RepositoryUnitOfWork):
            rows = uow.connection.execute(
                "SELECT id FROM task_attempts WHERE run_id=? "
                "AND status IN (?,?) ORDER BY task_id,attempt_no",
                (
                    run_id,
                    AttemptStatus.DISPATCH_READY.value,
                    AttemptStatus.RUNNING.value,
                ),
            ).fetchall()
            return tuple(
                attempt
                for row in rows
                if (attempt := uow.attempts.get(row["id"])) is not None
            )

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def _unknown_attempts(self, run_id: str) -> tuple[TaskAttempt, ...]:
        def operation(uow: RepositoryUnitOfWork):
            rows = uow.connection.execute(
                "SELECT id FROM task_attempts WHERE run_id=? AND status=? "
                "ORDER BY task_id,attempt_no",
                (run_id, AttemptStatus.UNKNOWN.value),
            ).fetchall()
            return tuple(
                attempt
                for row in rows
                if (attempt := uow.attempts.get(row["id"])) is not None
            )

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def _unknown_tasks(self, run_id: str) -> tuple[DurableTask, ...]:
        def operation(uow: RepositoryUnitOfWork):
            return tuple(
                task
                for task in uow.tasks.list_by_run(run_id)
                if task.status is TaskStatus.UNKNOWN
            )

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def _running_tasks_without_active_attempt(
        self, run_id: str, attempt_task_ids: set[str]
    ) -> tuple[DurableTask, ...]:
        def operation(uow: RepositoryUnitOfWork):
            tasks = uow.tasks.list_by_run(run_id)
            return tuple(
                task
                for task in tasks
                if task.status is TaskStatus.RUNNING
                and task.id not in attempt_task_ids
            )

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def _mark_task_unknown_without_attempt(
        self,
        run_id: str,
        task: DurableTask,
        *,
        owner_id: str,
    ) -> DurableTask:
        reason = (
            f"Task {task.id} was RUNNING without an active attempt when the "
            "run lease expired; its outcome cannot be proven."
        )
        self._ensure_approval(
            run_id=run_id,
            task_id=task.id,
            tool_execution_id=None,
            reason=reason,
        )
        run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(run_id), write=False
        )
        run_status = (
            RunStatus.WAITING_APPROVAL
            if run is not None
            and run.status
            in {
                RunStatus.PLANNING,
                RunStatus.RUNNING,
                RunStatus.RECOVERING,
                RunStatus.WAITING_APPROVAL,
            }
            else None
        )
        self.checkpoints.commit_checkpoint(
            run_id=run_id,
            kind=CheckpointKind.RECOVERY_APPLIED,
            operation_key=f"recovery-unknown-task:{task.id}",
            payload={
                "task_id": task.id,
                "previous_task_status": task.status.value,
                "recovery_owner": owner_id,
                "determination": "UNKNOWN",
                "reason": "no_active_attempt",
            },
            task_id=task.id,
            projection_updates=(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task.id,
                    expected_status=TaskStatus.RUNNING.value,
                    expected_version=task.version,
                    target_status=TaskStatus.UNKNOWN.value,
                    values={
                        "finished_at": datetime.now(timezone.utc).isoformat()
                    },
                ),
            ),
            run_status=run_status,
        )
        updated = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tasks.get(run_id, task.id),
            write=False,
        )
        if updated is None:
            raise RecoveryError(f"task {task.id} disappeared during recovery")
        return updated

    def _mark_attempt_unknown(
        self,
        run_id: str,
        attempt: TaskAttempt,
        *,
        owner_id: str,
    ) -> TaskAttempt:
        task = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tasks.get(run_id, attempt.task_id),
            write=False,
        )
        if task is None:
            raise RecoveryError(
                f"attempt {attempt.id} references a missing durable task"
            )
        self._ensure_approval(
            run_id=run_id,
            task_id=attempt.task_id,
            tool_execution_id=None,
            reason=(
                f"Attempt {attempt.id} was active when the run lease expired; "
                "its outcome cannot be proven."
            ),
        )
        run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(run_id), write=False
        )
        run_status = (
            RunStatus.WAITING_APPROVAL
            if run is not None
            and run.status
            in {
                RunStatus.PLANNING,
                RunStatus.RUNNING,
                RunStatus.RECOVERING,
                RunStatus.WAITING_APPROVAL,
            }
            else None
        )
        attempt_values = {
            "error_type": "RecoveryOutcomeUnknown",
            "error_message": (
                "worker result was not durably recorded before "
                "the run lease expired"
            ),
        }
        if attempt.started_at is not None:
            attempt_values["finished_at"] = datetime.now(
                timezone.utc
            ).isoformat()
        self.checkpoints.commit_checkpoint(
            run_id=run_id,
            kind=CheckpointKind.RECOVERY_APPLIED,
            operation_key=f"recovery-unknown-attempt:{attempt.id}",
            payload={
                "attempt_id": attempt.id,
                "task_id": attempt.task_id,
                "previous_attempt_status": attempt.status.value,
                "previous_task_status": task.status.value,
                "recovery_owner": owner_id,
                "determination": "UNKNOWN",
            },
            task_id=attempt.task_id,
            attempt_id=attempt.id,
            projection_updates=(
                ProjectionUpdate(
                    entity_type="attempt",
                    entity_id=attempt.id,
                    expected_status=attempt.status.value,
                    target_status=AttemptStatus.UNKNOWN.value,
                    values=attempt_values,
                ),
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task.id,
                    expected_status=task.status.value,
                    expected_version=task.version,
                    target_status=TaskStatus.UNKNOWN.value,
                ),
            ),
            run_status=run_status,
        )
        updated = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.attempts.get(attempt.id),
            write=False,
        )
        if updated is None:
            raise RecoveryError(f"attempt {attempt.id} disappeared during recovery")
        return updated

    def _reconcile_or_request_approval(self, run_id: str) -> None:
        executions = self.tool_ledger.list_by_run(run_id)
        waiting_for_approval = False
        for execution in executions:
            if execution.status is not ToolExecutionStatus.UNKNOWN:
                continue
            reconciler = self.tool_reconcilers.get(execution.tool_name)
            has_prior_reconcile = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.connection.execute(
                    "SELECT 1 FROM execution_events WHERE dedupe_key LIKE ? "
                    "LIMIT 1",
                    (f"tool:{execution.id}:RECONCILE_%",),
                ).fetchone()
                is not None,
                write=False,
            )
            has_approved_decision = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.connection.execute(
                    "SELECT 1 FROM approvals WHERE run_id=? "
                    "AND tool_execution_id=? AND status=? LIMIT 1",
                    (
                        run_id,
                        execution.id,
                        ApprovalStatus.APPROVED.value,
                    ),
                ).fetchone()
                is not None,
                write=False,
            )
            if reconciler is not None and (
                not has_prior_reconcile or has_approved_decision
            ):
                result = self.tool_ledger.reconcile(execution.id, reconciler)
                if result.determination in {
                    ReconciliationDetermination.CONFIRMED_SUCCEEDED,
                    ReconciliationDetermination.CONFIRMED_NOT_EXECUTED,
                }:
                    continue
            elif execution.reconcile_status != "APPROVAL_REQUIRED":
                self.tool_ledger.require_approval(
                    execution.id,
                    "UNKNOWN tool outcome requires human reconciliation",
                )
            self._ensure_approval(
                run_id=run_id,
                task_id=execution.task_id,
                tool_execution_id=execution.id,
                reason=(
                    "Tool execution outcome is UNKNOWN and automatic "
                    "reconciliation did not prove success or non-execution."
                ),
            )
            waiting_for_approval = True
        if waiting_for_approval:
            run = RepositoryUnitOfWork.execute(
                self.config, lambda uow: uow.runs.get(run_id), write=False
            )
            if run is not None and run.status in {
                RunStatus.PLANNING,
                RunStatus.RUNNING,
                RunStatus.RECOVERING,
                RunStatus.WAITING_APPROVAL,
            }:
                approval_ids = [
                    approval.id
                    for approval in RepositoryUnitOfWork.execute(
                        self.config,
                        lambda uow: uow.approvals.list_pending(run_id),
                        write=False,
                    )
                ]
                approval_ids.sort()
                approval_key = ":".join(approval_ids)
                self.checkpoints.commit_checkpoint(
                    run_id=run_id,
                    kind=CheckpointKind.APPROVAL_WAIT,
                    operation_key=f"approval-wait:{run_id}:{approval_key}",
                    payload={
                        "reason": "unknown_tool_execution",
                        "approval_ids": approval_ids,
                    },
                    run_status=RunStatus.WAITING_APPROVAL,
                )

    def _ensure_approval(
        self,
        *,
        run_id: str,
        task_id: Optional[str],
        tool_execution_id: Optional[str],
        reason: str,
    ) -> None:
        pending = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: tuple(uow.approvals.list_pending(run_id)),
            write=False,
        )
        if any(
            item.task_id == task_id
            and item.tool_execution_id == tool_execution_id
            and item.reason == reason
            for item in pending
        ):
            return
        generation = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.connection.execute(
                "SELECT COUNT(*) FROM approvals WHERE run_id=? "
                "AND task_id IS ? AND tool_execution_id IS ? AND reason=?",
                (run_id, task_id, tool_execution_id, reason),
            ).fetchone()[0],
            write=False,
        )
        approval_id = str(
            uuid5(
                UUID(run_id),
                f"recovery-approval:v1:{task_id}:{tool_execution_id}:"
                f"{reason}:{generation}",
            )
        )
        approval = Approval(
            id=approval_id,
            run_id=run_id,
            task_id=task_id,
            tool_execution_id=tool_execution_id,
            status=ApprovalStatus.PENDING,
            reason=reason,
            requested_by="durable-recovery",
        )
        self.checkpoints.commit_event(
            run_id=run_id,
            event_type="APPROVAL_REQUESTED",
            operation_key=f"approval-request:{approval.id}",
            payload={
                "approval_id": approval.id,
                "task_id": task_id,
                "tool_execution_id": tool_execution_id,
                "reason": reason,
                "requested_by": approval.requested_by,
            },
            task_id=task_id,
            create_approvals=(approval,),
        )

    def _durable_tasks_by_external_id(
        self, mapper: TaskMapper
    ) -> dict[str, object]:
        def operation(uow: RepositoryUnitOfWork):
            return uow.tasks.list_by_run(mapper.run_id)

        tasks = RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )
        return {mapper.camel_task_id(task): task for task in tasks}


class ApprovalService:
    """Persist approval decisions and expose the guarded recovery entry point."""

    def __init__(
        self,
        config: SQLiteConfig,
        *,
        recovery_service: Optional[RecoveryService] = None,
        checkpoint_service: Optional[CheckpointService] = None,
    ) -> None:
        self.config = config
        self.checkpoints = checkpoint_service or CheckpointService(config)
        self.recovery = recovery_service or RecoveryService(
            config,
            checkpoint_service=self.checkpoints,
        )

    def resolve(
        self,
        approval_id: str,
        *,
        approved: bool,
        resolved_by: str,
        decision_note: Optional[str],
        expected_run_version: int,
        command_id: str,
    ) -> Approval:
        try:
            command_id = str(UUID(command_id))
        except ValueError as exc:
            raise ValueError("command_id must be a UUID") from exc
        if not resolved_by.strip():
            raise ValueError("resolved_by must not be empty")
        if expected_run_version < 0:
            raise ValueError("expected_run_version must not be negative")

        def read_decision_state(uow: RepositoryUnitOfWork):
            approval = uow.approvals.get(approval_id)
            if approval is None:
                return None, None, 0
            run = uow.runs.get(approval.run_id)
            pending_count = uow.connection.execute(
                "SELECT COUNT(*) FROM approvals WHERE run_id=? AND status=?",
                (approval.run_id, ApprovalStatus.PENDING.value),
            ).fetchone()[0]
            return approval, run, pending_count

        approval, run, pending_count = RepositoryUnitOfWork.execute(
            self.config, read_decision_state, write=False
        )
        if approval is None or run is None:
            raise KeyError(f"approval {approval_id} does not exist")

        target = (
            ApprovalStatus.APPROVED if approved else ApprovalStatus.REJECTED
        )
        event_type = (
            "APPROVAL_APPROVED" if approved else "APPROVAL_REJECTED"
        )
        operation_key = (
            f"approval-decision:v1:{approval.id}:{command_id}"
        )
        operation_digest = hashlib.sha256(
            operation_key.encode("utf-8")
        ).hexdigest()
        dedupe_key = (
            f"durable-checkpoint:v1:{run.id}:{operation_digest}"
        )
        if approval.status is not ApprovalStatus.PENDING:
            if (
                approval.status is target
                and approval.resolved_by == resolved_by
                and approval.decision_note == decision_note
            ):
                existing_event = RepositoryUnitOfWork.execute(
                    self.config,
                    lambda uow: (
                        event
                        if (
                            row := uow.connection.execute(
                                "SELECT event_id FROM execution_events "
                                "WHERE run_id=? AND dedupe_key=?",
                                (run.id, dedupe_key),
                            ).fetchone()
                        )
                        is not None
                        and (event := uow.events.get(row["event_id"]))
                        is not None
                        else None
                    ),
                    write=False,
                )
                if (
                    existing_event is not None
                    and existing_event.event_type == event_type
                    and existing_event.payload_json.get("approval_id")
                    == approval.id
                    and existing_event.payload_json.get("decision")
                    == target.value
                    and existing_event.payload_json.get("resolved_by")
                    == resolved_by
                    and existing_event.payload_json.get("decision_note")
                    == decision_note
                    and existing_event.payload_json.get("command_id")
                    == command_id
                ):
                    return approval
                raise ApprovalDecisionError(
                    f"approval {approval_id} was resolved by another command"
                )
            else:
                raise ApprovalDecisionError(
                    f"approval {approval_id} is already {approval.status.value}"
                )
        else:
            if run.status is not RunStatus.WAITING_APPROVAL:
                raise ApprovalDecisionError(
                    f"run is {run.status.value}, not waiting for approval"
                )
            decision_at = datetime.now(timezone.utc)

        if decision_at is None:
            raise ApprovalDecisionError(
                f"approval {approval_id} has no persisted decision timestamp"
            )
        self.checkpoints.commit_event(
            run_id=run.id,
            event_type=event_type,
            operation_key=operation_key,
            payload={
                "approval_id": approval.id,
                "decision": target.value,
                "resolved_by": resolved_by,
                "decision_note": decision_note,
                "decision_at": decision_at.isoformat(),
                "command_id": command_id,
            },
            task_id=approval.task_id,
            projection_updates=(
                ProjectionUpdate(
                    entity_type="approval",
                    entity_id=approval.id,
                    expected_status=ApprovalStatus.PENDING.value,
                    target_status=target.value,
                    values={
                        "resolved_by": resolved_by,
                        "decision_note": decision_note,
                        "resolved_at": decision_at.isoformat(),
                    },
                ),
            ),
            run_status=(
                RunStatus.CANCELLED
                if not approved
                else (
                    RunStatus.RECOVERING
                    if pending_count <= 1
                    else RunStatus.WAITING_APPROVAL
                )
            ),
            expected_run_version=expected_run_version,
            approval_resolved=approved,
            command_id=command_id,
        )
        resolved = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.approvals.get(approval_id),
            write=False,
        )
        if resolved is None:
            raise RecoveryError(
                f"approval {approval_id} disappeared after its decision"
            )
        return resolved

    def resume(
        self,
        run_id: str,
        *,
        owner_id: str,
        lease_duration: timedelta = timedelta(minutes=2),
        now: Optional[datetime] = None,
    ) -> RecoveryPlan:
        return self.recovery.resume(
            run_id,
            owner_id=owner_id,
            lease_duration=lease_duration,
            now=now,
        )
