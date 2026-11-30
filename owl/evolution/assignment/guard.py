"""Fail-closed validation for candidate-authorized worker assignment."""

from __future__ import annotations

from datetime import datetime, timezone

from owl.evolution.domain.enums import (
    AttemptStatus,
    RegistryWorkerStatus,
    TaskStatus,
    WorkerStatus,
)
from owl.evolution.adaptive.models import PlanStatus
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig
from owl.evolution.registry.versioning import max_concurrency

from .exceptions import AssignmentGuardError
from .models import AuthorizationStatus


class AssignmentGuard:
    def __init__(self, config: SQLiteConfig):
        self.config = config

    def validate_assignment(
        self,
        *,
        task_id: str,
        run_id: str,
        worker_id: str,
        runtime_worker_id: str,
        candidate_id: str,
        authorization_id: str,
    ):
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: self.validate_in_uow(
                uow,
                task_id=task_id,
                run_id=run_id,
                worker_id=worker_id,
                runtime_worker_id=runtime_worker_id,
                candidate_id=candidate_id,
                authorization_id=authorization_id,
            ),
            write=False,
        )

    @staticmethod
    def validate_in_uow(
        uow: RepositoryUnitOfWork,
        *,
        task_id: str,
        run_id: str,
        worker_id: str,
        runtime_worker_id: str,
        candidate_id: str,
        authorization_id: str,
    ):
        now = datetime.now(timezone.utc)
        candidate = uow.assignment.get_candidate(candidate_id)
        authorization = uow.assignment.get_authorization(authorization_id)
        if candidate is None:
            raise AssignmentGuardError("candidate does not exist")
        if authorization is None:
            raise AssignmentGuardError("authorization does not exist")
        candidate_set = uow.assignment.get_candidate_set(candidate.candidate_set_id)
        if candidate_set is None:
            raise AssignmentGuardError("candidate set does not exist")
        plan = uow.adaptive.get_plan(candidate.plan_id)
        if plan is None:
            raise AssignmentGuardError("adaptive plan does not exist")
        requirements = uow.adaptive.get_requirements(plan.requirement_id)
        if requirements is None:
            raise AssignmentGuardError("task requirements do not exist")
        task = uow.tasks.get(run_id, task_id)
        if task is None:
            raise AssignmentGuardError("task does not exist")
        if task.run_id != run_id or candidate.run_id != run_id:
            raise AssignmentGuardError("run ID mismatch")
        if candidate.task_id != task_id or authorization.task_id != task_id:
            raise AssignmentGuardError("task ID mismatch")
        if authorization.run_id != run_id:
            raise AssignmentGuardError("authorization run ID mismatch")
        if candidate.worker_id != worker_id or authorization.worker_id != worker_id:
            raise AssignmentGuardError("worker ID mismatch")
        if (
            candidate.runtime_worker_id != runtime_worker_id
            or authorization.runtime_worker_id != runtime_worker_id
        ):
            raise AssignmentGuardError("runtime worker ID mismatch")
        if authorization.candidate_id != candidate_id:
            raise AssignmentGuardError("authorization candidate mismatch")
        if authorization.candidate_set_id != candidate_set.candidate_set_id:
            raise AssignmentGuardError("authorization candidate set mismatch")
        if candidate_id not in candidate_set.top_candidate_ids:
            raise AssignmentGuardError("candidate is outside the Top-K whitelist")
        if not candidate.eligibility:
            raise AssignmentGuardError("candidate is not eligible")
        if candidate_set.expires_at <= now:
            raise AssignmentGuardError("candidate set has expired")
        if authorization.expires_at <= now:
            raise AssignmentGuardError("authorization has expired")
        if authorization.status is not AuthorizationStatus.ISSUED:
            raise AssignmentGuardError(
                f"authorization is {authorization.status.value}"
            )
        if (
            plan.id != candidate.plan_id
            or plan.plan_version != candidate.plan_version
            or authorization.plan_id != plan.id
            or authorization.plan_version != plan.plan_version
        ):
            raise AssignmentGuardError("plan version mismatch")
        if plan.status is not PlanStatus.FEASIBLE:
            raise AssignmentGuardError(f"plan status is {plan.status.value}")
        if (
            candidate_set.run_id != run_id
            or candidate_set.task_id != task_id
            or candidate_set.plan_id != plan.id
            or candidate.candidate_set_id != candidate_set.candidate_set_id
        ):
            raise AssignmentGuardError("candidate set scope mismatch")
        if task.version != plan.task_version:
            raise AssignmentGuardError("task version changed after planning")
        if task.status not in {
            TaskStatus.CREATED,
            TaskStatus.BLOCKED,
            TaskStatus.READY,
            TaskStatus.FAILED,
        }:
            raise AssignmentGuardError(
                f"task status {task.status.value} is not assignable"
            )
        if any(
            item.status is AttemptStatus.UNKNOWN
            for item in uow.attempts.list_by_task(task_id)
        ):
            raise AssignmentGuardError("UNKNOWN attempt requires reconciliation")
        dependencies = [
            edge
            for edge in uow.tasks.list_dependencies(run_id)
            if edge.task_id == task_id
        ]
        for edge in dependencies:
            dependency = uow.tasks.get(run_id, edge.depends_on_task_id)
            if dependency is None or dependency.status is not TaskStatus.SUCCEEDED:
                raise AssignmentGuardError(
                    f"dependency {edge.depends_on_task_id} is not complete"
                )
            if plan.dependency_versions.get(dependency.id) != dependency.version:
                raise AssignmentGuardError(
                    f"dependency {dependency.id} version changed"
                )
        if uow.registry.max_event_id() != authorization.registry_watermark:
            raise AssignmentGuardError("registry watermark changed")
        registry = uow.registry.get_worker(worker_id)
        if registry is None or registry.status is not RegistryWorkerStatus.ACTIVE:
            raise AssignmentGuardError("registry worker is not ACTIVE")
        if registry.version != authorization.registry_version:
            raise AssignmentGuardError("registry worker version changed")
        if registry.current_spec_version != authorization.worker_spec_version:
            raise AssignmentGuardError("worker spec version changed")
        run_worker = uow.registry.active_run_worker(run_id, runtime_worker_id)
        if (
            run_worker is None
            or run_worker.id != candidate.run_worker_id
            or run_worker.status is not WorkerStatus.ACTIVE
            or run_worker.worker_spec_id != worker_id
            or run_worker.worker_spec_version != authorization.worker_spec_version
        ):
            raise AssignmentGuardError("run worker binding changed")
        spec = uow.workers.get_spec(worker_id, authorization.worker_spec_version)
        if spec is None:
            raise AssignmentGuardError("worker spec is missing")
        permissions = dict(plan.constraints.required_permissions)
        for name, needed in requirements.security_requirements.items():
            permissions[name] = permissions.get(name, False) or needed
        if any(
            needed and spec.permissions.get(name) is not True
            for name, needed in permissions.items()
        ):
            raise AssignmentGuardError("worker permission no longer satisfies task")
        if registry.capacity_version != authorization.capacity_version:
            raise AssignmentGuardError("worker capacity version changed")
        active = uow.registry.active_attempt_count(worker_id)
        reserved = uow.registry.reserved_capacity(worker_id)
        if active + reserved >= max_concurrency(spec):
            raise AssignmentGuardError("worker capacity is exhausted")
        snapshot = uow.metrics.get_latest_snapshot(
            worker_id,
            authorization.worker_spec_version,
            requirements.task_category,
        )
        if snapshot is None and requirements.task_category != "overall":
            snapshot = uow.metrics.get_latest_snapshot(
                worker_id, authorization.worker_spec_version, "overall"
            )
        snapshot_id = snapshot.id if snapshot is not None else None
        if snapshot_id != authorization.metrics_snapshot_id:
            raise AssignmentGuardError("metrics snapshot changed")
        if snapshot is not None and uow.events.max_id() > snapshot.metrics_watermark:
            raise AssignmentGuardError("metrics snapshot is stale")
        return candidate, authorization, candidate_set, plan, requirements, task, registry, run_worker, spec
