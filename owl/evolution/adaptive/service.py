"""Read-compute-commit orchestration for adaptive workforce plans."""

from __future__ import annotations

from owl.evolution.domain.enums import AttemptStatus, RegistryWorkerStatus, TaskStatus
from owl.evolution.persistence import AtomicStateCommitter, RepositoryUnitOfWork, SQLiteConfig
from owl.evolution.registry import WorkerRegistry

from .analyzer import TaskRequirementAnalyzer
from .exceptions import CompletedTaskPlanningError, PlanNotFoundError
from .models import (
    AdaptiveWorkforcePlan,
    PlanValidation,
    PlanningPolicyVersion,
    PlanningResult,
    PlanStatus,
    ReplanningEvent,
    RequirementStatus,
    ResourceConstraints,
    TaskRequirements,
)
from .planner import (
    TeamCompositionPlanner,
    WorkerPlanningInput,
    default_planning_policy,
)


class AdaptiveWorkforceService:
    """Produces advisory plans; it never assigns tasks or reserves capacity."""

    def __init__(
        self,
        config: SQLiteConfig,
        *,
        analyzer: TaskRequirementAnalyzer | None = None,
        planner: TeamCompositionPlanner | None = None,
    ):
        self.config = config
        self.analyzer = analyzer or TaskRequirementAnalyzer()
        self.planner = planner or TeamCompositionPlanner()
        self.committer = AtomicStateCommitter(config)
        self.registry = WorkerRegistry(config)

    def plan(
        self,
        run_id: str,
        task_id: str,
        *,
        command_id: str,
        constraints: ResourceConstraints | None = None,
        policy: PlanningPolicyVersion | None = None,
    ) -> PlanningResult:
        return self._plan(
            run_id,
            task_id,
            command_id=command_id,
            constraints=constraints or ResourceConstraints(),
            policy=policy or default_planning_policy(),
            previous=None,
            trigger_reason=None,
        )

    def replan(
        self,
        plan_id: str,
        *,
        command_id: str,
        trigger_reason: str,
        constraints: ResourceConstraints | None = None,
        policy: PlanningPolicyVersion | None = None,
    ) -> PlanningResult:
        previous = self.get_plan(plan_id)
        return self._plan(
            previous.run_id,
            previous.task_id,
            command_id=command_id,
            constraints=constraints or previous.constraints,
            policy=policy or self.get_policy(
                previous.planning_policy_id, previous.planning_policy_version
            ),
            previous=previous,
            trigger_reason=trigger_reason,
        )

    def get_plan(self, plan_id: str) -> AdaptiveWorkforcePlan:
        plan = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.adaptive.get_plan(plan_id), write=False
        )
        if plan is None:
            raise PlanNotFoundError(f"adaptive plan {plan_id} does not exist")
        return plan

    def latest_plan(self, run_id: str, task_id: str) -> AdaptiveWorkforcePlan | None:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.adaptive.latest_plan(run_id, task_id),
            write=False,
        )

    def plan_history(self, run_id: str, task_id: str) -> tuple[AdaptiveWorkforcePlan, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.adaptive.list_plans(run_id, task_id),
                write=False,
            )
        )

    def requirement_history(self, run_id: str, task_id: str) -> tuple[TaskRequirements, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.adaptive.list_requirements(run_id, task_id),
                write=False,
            )
        )

    def replanning_history(
        self, run_id: str, task_id: str
    ) -> tuple[ReplanningEvent, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.adaptive.list_replanning_events(run_id, task_id),
                write=False,
            )
        )

    def get_policy(self, policy_id: str, version: int) -> PlanningPolicyVersion:
        policy = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.adaptive.get_policy(policy_id, version),
            write=False,
        )
        if policy is None:
            raise PlanNotFoundError(f"planning policy {policy_id}:{version} is missing")
        return policy

    def validate_for_execution(self, plan_id: str) -> PlanValidation:
        plan = self.get_plan(plan_id)
        reasons: list[str] = []

        def current_state(uow: RepositoryUnitOfWork):
            task = uow.tasks.get(plan.run_id, plan.task_id)
            dependencies = uow.tasks.list_dependencies(plan.run_id)
            attempts = uow.attempts.list_by_task(plan.task_id)
            watermark = uow.registry.max_event_id()
            return task, dependencies, attempts, watermark

        task, dependencies, attempts, watermark = RepositoryUnitOfWork.execute(
            self.config, current_state, write=False
        )
        if plan.status is not PlanStatus.FEASIBLE:
            reasons.append(f"plan status is {plan.status.value}")
        if task is None or task.version != plan.task_version:
            reasons.append("task version changed")
        if task is not None and task.status in {
            TaskStatus.SUCCEEDED,
            TaskStatus.CANCELLED,
        }:
            reasons.append("task is already terminal")
        if any(attempt.status is AttemptStatus.UNKNOWN for attempt in attempts):
            reasons.append("task has an UNKNOWN attempt requiring recovery or approval")
        if watermark != plan.registry_watermark:
            reasons.append("registry or capacity watermark changed")
        dependency_by_id = {
            edge.depends_on_task_id
            for edge in dependencies
            if edge.task_id == plan.task_id
        }
        for dependency_id in dependency_by_id:
            dependency = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow, value=dependency_id: uow.tasks.get(plan.run_id, value),
                write=False,
            )
            if dependency is None or plan.dependency_versions.get(dependency_id) != dependency.version:
                reasons.append(f"dependency {dependency_id} changed")
            elif dependency.status is not TaskStatus.SUCCEEDED:
                reasons.append(f"dependency {dependency_id} is not complete")

        requirements = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.adaptive.get_requirements(plan.requirement_id),
            write=False,
        )
        task_category = requirements.task_category if requirements else "overall"
        for member in plan.team_members:
            worker = self.registry.get(member.worker_id)
            if worker.status is not RegistryWorkerStatus.ACTIVE:
                reasons.append(f"worker {member.worker_id} is not ACTIVE")
            if worker.current_spec_version != member.worker_spec_version:
                reasons.append(f"worker {member.worker_id} spec version changed")
            capacity = self.registry.capacity(member.worker_id)
            if capacity.capacity_version != member.capacity_version:
                reasons.append(f"worker {member.worker_id} capacity changed")
            if capacity.available_capacity <= 0:
                reasons.append(f"worker {member.worker_id} has no available capacity")
            latest = self.registry.latest_metrics(
                member.worker_id,
                task_category=task_category,
                spec_version=member.worker_spec_version,
            )
            current_ids = (latest.id,) if latest is not None else ()
            if current_ids != member.metrics_snapshot_ids:
                reasons.append(f"worker {member.worker_id} metrics changed")
            elif (
                latest is not None
                and self.registry.metrics_are_stale(latest)
                and member.metrics_evidence.value != "STALE"
            ):
                reasons.append(f"worker {member.worker_id} metrics became stale")
        return PlanValidation(
            plan_id=plan.id,
            valid=not reasons,
            stale_reasons=tuple(dict.fromkeys(reasons)),
        )

    def _plan(
        self,
        run_id: str,
        task_id: str,
        *,
        command_id: str,
        constraints: ResourceConstraints,
        policy: PlanningPolicyVersion,
        previous: AdaptiveWorkforcePlan | None,
        trigger_reason: str | None,
    ) -> PlanningResult:
        def read_graph(uow: RepositoryUnitOfWork):
            task = uow.tasks.get(run_id, task_id)
            tasks = uow.tasks.list_by_run(run_id)
            dependencies = uow.tasks.list_dependencies(run_id)
            attempts = uow.attempts.list_by_task(task_id)
            registry_watermark = uow.registry.max_event_id()
            return task, tasks, dependencies, attempts, registry_watermark

        task, tasks, dependencies, attempts, registry_watermark = (
            RepositoryUnitOfWork.execute(self.config, read_graph, write=False)
        )
        if task is None:
            raise PlanNotFoundError(f"task {task_id} does not exist in run {run_id}")
        if task.status in {TaskStatus.SUCCEEDED, TaskStatus.CANCELLED}:
            raise CompletedTaskPlanningError("completed tasks cannot be replanned")
        version_hint = len(self.requirement_history(run_id, task_id)) + 1
        requirements = self.analyzer.analyze(
            task,
            dependencies,
            requirement_version=version_hint,
            child_count=sum(item.parent_task_id == task_id for item in tasks),
        )
        if any(attempt.status is AttemptStatus.UNKNOWN for attempt in attempts):
            requirements = requirements.model_copy(
                update={
                    "status": RequirementStatus.NEEDS_CLARIFICATION,
                    "confidence": min(requirements.confidence, 0.25),
                    "complexity_evidence": requirements.complexity_evidence
                    + ("UNKNOWN attempt requires recovery or approval",),
                }
            )
        worker_inputs = self._worker_inputs(requirements.task_category)
        dependency_versions = {
            item.id: item.version
            for item in tasks
            if item.id in requirements.dependency_constraints
        }
        plan_version_hint = len(self.plan_history(run_id, task_id)) + 1
        plan = self.planner.plan(
            requirements,
            worker_inputs,
            constraints,
            policy,
            run_id=run_id,
            task_id=task_id,
            task_version=task.version,
            plan_version=plan_version_hint,
            registry_watermark=registry_watermark,
            dependency_versions=dependency_versions,
            previous_plan_id=previous.id if previous else None,
            trigger_reason=trigger_reason,
        )
        payload = {
            "run_id": run_id,
            "task_id": task_id,
            "task_version": task.version,
            "requirements_input_hash": requirements.input_hash,
            "plan_input_hash": plan.input_hash,
            "previous_plan_id": previous.id if previous else None,
            "trigger_reason": trigger_reason,
        }

        def persist(uow: RepositoryUnitOfWork) -> dict:
            matching_requirements = next(
                (
                    item
                    for item in uow.adaptive.list_requirements(run_id, task_id)
                    if item.input_hash == requirements.input_hash
                ),
                None,
            )
            stored_requirements = matching_requirements or uow.adaptive.save_requirements(
                requirements.model_copy(
                    update={
                        "version": uow.adaptive.next_requirement_version(run_id, task_id)
                    }
                )
            )
            existing_plan = next(
                (
                    item
                    for item in uow.adaptive.list_plans(run_id, task_id)
                    if item.input_hash == plan.input_hash
                ),
                None,
            )
            candidate = plan.model_copy(
                update={
                    "plan_version": uow.adaptive.next_plan_version(run_id, task_id),
                    "requirement_id": stored_requirements.id,
                    "requirement_version": stored_requirements.version,
                }
            )
            uow.adaptive.save_policy(policy)
            stored_plan = existing_plan or uow.adaptive.save_plan(candidate)
            if previous is not None and existing_plan is None:
                event = ReplanningEvent(
                    run_id=run_id,
                    task_id=task_id,
                    previous_plan_id=previous.id,
                    new_plan_id=stored_plan.id,
                    trigger_reason=trigger_reason or "unspecified",
                    affected_task_ids=tuple(
                        sorted(
                            {task_id}
                            | {
                                edge.task_id
                                for edge in dependencies
                                if edge.depends_on_task_id == task_id
                            }
                        )
                    ),
                    diff=self._plan_diff(previous, stored_plan),
                )
                uow.adaptive.save_replanning_event(event)
            return {
                "requirements": stored_requirements.model_dump(mode="json"),
                "plan": stored_plan.model_dump(mode="json"),
                "already_applied": existing_plan is not None,
            }

        result = self.committer.commit_adaptive_command(
            command_id=command_id,
            operation_type="REPLAN" if previous else "PLAN",
            payload=payload,
            operation=persist,
        )
        return PlanningResult(
            requirements=TaskRequirements.model_validate(result["requirements"]),
            plan=AdaptiveWorkforcePlan.model_validate(result["plan"]),
            already_applied=bool(result.get("already_applied", False)),
            operation="REPLAN" if previous else "PLAN",
        )

    def _worker_inputs(self, task_category: str) -> tuple[WorkerPlanningInput, ...]:
        values: list[WorkerPlanningInput] = []
        for worker in self.registry.list(RegistryWorkerStatus.ACTIVE):
            spec = self.registry.get_spec(worker.worker_id, worker.current_spec_version)
            capacity = self.registry.capacity(worker.worker_id)
            metrics = self.registry.latest_metrics(
                worker.worker_id,
                task_category=task_category,
                spec_version=spec.version,
            )
            if metrics is None and task_category != "overall":
                metrics = self.registry.latest_metrics(
                    worker.worker_id,
                    task_category="overall",
                    spec_version=spec.version,
                )
            values.append(
                WorkerPlanningInput(
                    registry=worker,
                    spec=spec,
                    capacity=capacity,
                    metrics=metrics,
                    metrics_stale=(
                        self.registry.metrics_are_stale(metrics)
                        if metrics is not None
                        else False
                    ),
                )
            )
        return tuple(values)

    @staticmethod
    def _plan_diff(
        previous: AdaptiveWorkforcePlan, current: AdaptiveWorkforcePlan
    ) -> dict:
        return {
            "members_added": sorted(
                {item.worker_id for item in current.team_members}
                - {item.worker_id for item in previous.team_members}
            ),
            "members_removed": sorted(
                {item.worker_id for item in previous.team_members}
                - {item.worker_id for item in current.team_members}
            ),
            "status": {"before": previous.status.value, "after": current.status.value},
            "missing_capabilities": {
                "before": list(previous.capability_coverage.missing),
                "after": list(current.capability_coverage.missing),
            },
            "expected_cost": {
                "before": previous.expected_cost,
                "after": current.expected_cost,
            },
        }
