"""Atomic authorization consumption, capacity reservation, and CP2 assignment."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from uuid import UUID, uuid5

from owl.evolution.domain.enums import (
    AttemptStatus,
    CheckpointKind,
    TaskStatus,
)
from owl.evolution.domain.models import (
    CapacityReservation,
    Checkpoint,
    ExecutionEvent,
    RegistryEvent,
    TaskAttempt,
)
from owl.evolution.domain.transitions import (
    transition_attempt_status,
    transition_task_status,
)
from owl.evolution.persistence import AtomicStateCommitter, RepositoryUnitOfWork, SQLiteConfig

from .guard import AssignmentGuard
from .models import (
    AssignmentEvent,
    AssignmentRecord,
    AuthorizationStatus,
)


def _canonical(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


class AtomicAssignmentDispatcher:
    def __init__(self, config: SQLiteConfig):
        self.config = config
        self.committer = AtomicStateCommitter(config)

    def commit(
        self,
        *,
        candidate_id: str,
        authorization_id: str,
        runtime_worker_id: str,
        attempt: TaskAttempt,
        context: dict,
        command_id: str,
        reassignment_reason: str | None = None,
        previous_assignment_id: str | None = None,
    ) -> AssignmentRecord:
        payload = {
            "candidate_id": candidate_id,
            "authorization_id": authorization_id,
            "runtime_worker_id": runtime_worker_id,
            "attempt": attempt.model_dump(mode="json"),
            "context": context,
            "reassignment_reason": reassignment_reason,
            "previous_assignment_id": previous_assignment_id,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            selected_candidate = uow.assignment.get_candidate(candidate_id)
            if selected_candidate is None:
                raise ValueError("candidate does not exist")
            (
                candidate,
                authorization,
                candidate_set,
                plan,
                _requirements,
                task,
                registry,
                run_worker,
                _spec,
            ) = AssignmentGuard.validate_in_uow(
                uow,
                task_id=attempt.task_id,
                run_id=attempt.run_id,
                worker_id=selected_candidate.worker_id,
                runtime_worker_id=runtime_worker_id,
                candidate_id=candidate_id,
                authorization_id=authorization_id,
            )
            if attempt.worker_id != run_worker.id:
                raise ValueError("attempt worker must be the authorized RunWorker")
            if attempt.status is not AttemptStatus.CREATED:
                raise ValueError("new assignment attempt must start at CREATED")
            existing_attempts = uow.attempts.list_by_task(attempt.task_id)
            if any(
                item.status in {
                    AttemptStatus.DISPATCH_READY,
                    AttemptStatus.RUNNING,
                    AttemptStatus.UNKNOWN,
                }
                for item in existing_attempts
            ):
                raise ValueError("task already has an active or UNKNOWN attempt")
            expected_attempt_no = max(
                (item.attempt_no for item in existing_attempts), default=0
            ) + 1
            if attempt.attempt_no != expected_attempt_no:
                raise ValueError("attempt number changed concurrently")
            now = datetime.now(timezone.utc)
            reservation = CapacityReservation(
                id=attempt.id,
                worker_id=candidate.worker_id,
                run_worker_id=run_worker.id,
                attempt_id=attempt.id,
                created_at=now,
            )
            uow.registry.create_reservation(reservation)
            uow.registry.advance_capacity_version(
                candidate.worker_id, authorization.capacity_version
            )
            registry_event = RegistryEvent(
                event_id=str(
                    uuid5(UUID(command_id), "atomic-assignment-capacity:v1")
                ),
                worker_id=candidate.worker_id,
                event_type="WORKER_CAPACITY_RESERVED",
                command_id=command_id,
                payload_json={
                    "reservation_id": reservation.id,
                    "attempt_id": attempt.id,
                    "capacity_version": authorization.capacity_version + 1,
                    "authorization_id": authorization.authorization_id,
                },
                created_at=now,
            )
            uow.registry.append_event(registry_event)
            self.committer._fault("after_assignment_capacity")

            stored_attempt = attempt.model_copy(
                update={
                    "status": transition_attempt_status(
                        attempt.status, AttemptStatus.DISPATCH_READY
                    ),
                    "input_json": context,
                }
            )
            uow.attempts.create(stored_attempt)
            self.committer._fault("after_assignment_attempt")

            current_status = task.status
            version_increment = 0
            if current_status in {TaskStatus.CREATED, TaskStatus.BLOCKED}:
                transition_task_status(current_status, TaskStatus.READY)
                current_status = TaskStatus.READY
                version_increment += 1
            if current_status is TaskStatus.FAILED:
                transition_task_status(
                    current_status,
                    TaskStatus.READY,
                    recovery_authorized=True,
                )
                current_status = TaskStatus.READY
                version_increment += 1
            transition_task_status(current_status, TaskStatus.DISPATCH_READY)
            version_increment += 1
            additional_info = dict(task.additional_info_json)
            additional_info.update(
                {
                    "_owl_camel_worker_id": runtime_worker_id,
                    "_owl_candidate_set_id": candidate_set.candidate_set_id,
                    "_owl_candidate_id": candidate.candidate_id,
                    "_owl_authorization_id": authorization.authorization_id,
                    "_owl_assignment_id": str(
                        uuid5(UUID(attempt.id), "enforced-assignment:v1")
                    ),
                    "_owl_attempt_id": attempt.id,
                    "_owl_adaptive_plan_id": plan.id,
                }
            )
            changed_task = task.model_copy(
                update={
                    "status": TaskStatus.DISPATCH_READY,
                    "assigned_worker_id": run_worker.id,
                    "additional_info_json": additional_info,
                    "version": task.version + version_increment,
                    "updated_at": now,
                }
            )
            uow.tasks.update(changed_task, task.version)
            consumed = authorization.model_copy(
                update={
                    "status": AuthorizationStatus.CONSUMED,
                    "consumed_attempt_id": attempt.id,
                    "consumed_at": now,
                }
            )
            uow.assignment.update_authorization(
                consumed, AuthorizationStatus.ISSUED.value
            )
            assignment = AssignmentRecord(
                assignment_id=str(
                    uuid5(UUID(attempt.id), "enforced-assignment:v1")
                ),
                run_id=attempt.run_id,
                task_id=attempt.task_id,
                attempt_id=attempt.id,
                worker_id=candidate.worker_id,
                run_worker_id=run_worker.id,
                runtime_worker_id=runtime_worker_id,
                candidate_set_id=candidate_set.candidate_set_id,
                candidate_id=candidate.candidate_id,
                authorization_id=authorization.authorization_id,
                plan_id=plan.id,
                plan_version=plan.plan_version,
                ranking_policy_id=candidate_set.ranking_policy_id,
                ranking_policy_version=candidate_set.ranking_policy_version,
                worker_spec_version=candidate.worker_spec_version,
                metrics_snapshot_id=candidate.metrics_snapshot_id,
                capacity_version=authorization.capacity_version,
                reservation_id=reservation.id,
                reassignment_reason=reassignment_reason,
                previous_assignment_id=previous_assignment_id,
                created_at=now,
            )
            uow.assignment.save_assignment(assignment)
            uow.assignment.append_event(
                AssignmentEvent(
                    event_id=str(uuid5(UUID(attempt.id), "assignment-event:v1")),
                    assignment_id=assignment.assignment_id,
                    run_id=assignment.run_id,
                    task_id=assignment.task_id,
                    event_type="ASSIGNMENT_COMMITTED",
                    payload={
                        "candidate_id": candidate.candidate_id,
                        "authorization_id": authorization.authorization_id,
                        "worker_id": candidate.worker_id,
                        "runtime_worker_id": runtime_worker_id,
                        "attempt_id": attempt.id,
                    },
                    created_at=now,
                )
            )
            self.committer._fault("after_assignment_audit")

            run = uow.runs.get(attempt.run_id)
            if run is None:
                raise KeyError(f"run {attempt.run_id} does not exist")
            input_hash = hashlib.sha256(_canonical(context).encode("utf-8")).hexdigest()
            checkpoint_payload = {
                "task_id": attempt.task_id,
                "attempt_id": attempt.id,
                "worker_id": run_worker.id,
                "runtime_worker_id": runtime_worker_id,
                "input_hash": input_hash,
                "candidate_id": candidate.candidate_id,
                "authorization_id": authorization.authorization_id,
                "assignment_id": assignment.assignment_id,
            }
            sequence_no = uow.connection.execute(
                "SELECT COALESCE(MAX(sequence_no),0)+1 FROM checkpoints WHERE run_id=?",
                (run.id,),
            ).fetchone()[0]
            checkpoint_id = str(uuid5(UUID(run.id), f"checkpoint:cp2:{attempt.id}"))
            checkpoint = Checkpoint(
                id=checkpoint_id,
                run_id=run.id,
                sequence_no=sequence_no,
                kind=CheckpointKind.BEFORE_DISPATCH,
                task_id=attempt.task_id,
                attempt_id=attempt.id,
                payload_json=checkpoint_payload,
                payload_hash=hashlib.sha256(
                    _canonical(checkpoint_payload).encode("utf-8")
                ).hexdigest(),
                runtime_version=run.runtime_version,
                created_at=now,
            )
            event = ExecutionEvent(
                event_id=str(uuid5(UUID(run.id), f"event:cp2:{attempt.id}")),
                run_id=run.id,
                task_id=attempt.task_id,
                attempt_id=attempt.id,
                worker_id=run_worker.id,
                event_type=CheckpointKind.BEFORE_DISPATCH.value,
                source="ORCHESTRATOR",
                payload_json={**checkpoint_payload, "checkpoint_id": checkpoint_id},
                dedupe_key=f"t9-assignment-cp2:v1:{attempt.id}",
                created_at=now,
            )
            uow.events.append(event)
            uow.checkpoints.save(checkpoint)
            uow.runs.update(
                run.model_copy(update={"version": run.version + 1, "updated_at": now}),
                run.version,
            )
            return {"assignment": assignment.model_dump(mode="json")}

        result = self.committer.commit_assignment_command(
            command_id=command_id,
            operation_type="COMMIT_ASSIGNMENT",
            payload=payload,
            operation=operation,
        )
        return AssignmentRecord.model_validate(result["assignment"])

    def history(self, run_id: str, task_id: str) -> tuple[AssignmentRecord, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.assignment.list_assignments(run_id, task_id),
                write=False,
            )
        )
