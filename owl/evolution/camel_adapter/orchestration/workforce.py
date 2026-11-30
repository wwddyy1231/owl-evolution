"""Durable adapter for the CAMEL 0.2.84 Workforce lifecycle."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Sequence
from uuid import UUID, uuid4, uuid5

from camel.societies.workforce import Workforce
from camel.societies.workforce.events import (
    AllTasksCompletedEvent,
    LogEvent,
    TaskAssignedEvent,
    TaskCompletedEvent,
    TaskCreatedEvent,
    TaskDecomposedEvent,
    TaskFailedEvent,
    TaskStartedEvent,
    TaskUpdatedEvent,
    WorkerCreatedEvent,
    WorkerDeletedEvent,
)
from camel.societies.workforce.workforce import (
    DEFAULT_WORKER_POOL_SIZE,
    WorkforceMode,
    check_if_running,
)
from camel.societies.workforce.workforce_callback import WorkforceCallback
from camel.societies.workforce.utils import RecoveryStrategy
from camel.tasks import Task
from camel.tasks.task import TaskState

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    CheckpointKind,
    RunStatus,
    TaskStatus,
)
from owl.evolution.adaptive import AdaptiveWorkforceService, PlanStatus
from owl.evolution.domain.models import Approval, DurableTask, TaskAttempt
from owl.evolution.persistence import (
    OptimisticLockError,
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
)
from owl.evolution.registry import WorkerRegistry

from ..callback import PersistenceCallback
from ..facts import FactBuffer
from .callback_persister import CallbackFactPersister
from .checkpoints import CheckpointService, canonical_json
from .context_handoff import ContextHandoffBuilder
from .faults import DurabilityFaultController, DurabilityFaultStage
from .task_mapper import TaskMapper
from .worker import DurableSingleAgentWorker


class DurableWorkforceError(RuntimeError):
    pass


class StaleAdaptivePlanError(DurableWorkforceError):
    """An advisory T8 plan failed mandatory pre-dispatch revalidation."""

    pass


class UnsupportedDurableWorker(DurableWorkforceError):
    pass


class UnsupportedInteractiveExecution(DurableWorkforceError):
    pass


class DurableTaskDispatchError(DurableWorkforceError):
    pass


class TaskAlreadyDispatched(DurableWorkforceError):
    pass


class RunLeaseError(DurableWorkforceError):
    pass


class _ObservedTaskChannel:
    def __init__(self, channel: Any) -> None:
        self._channel = channel
        self.failure: Optional[Exception] = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._channel, name)

    async def post_task(self, *args: Any, **kwargs: Any) -> Any:
        try:
            return await self._channel.post_task(*args, **kwargs)
        except Exception as exc:
            self.failure = exc
            raise


class _DurableCallbackAdapter(WorkforceCallback):
    def __init__(self, callback: PersistenceCallback) -> None:
        self._callback = callback

    def __getattr__(self, name: str) -> Any:
        return getattr(self._callback, name)

    def log_message(self, event: LogEvent) -> None:
        self._callback.log_message(event)

    def log_task_created(self, event: TaskCreatedEvent) -> None:
        self._callback.log_task_created(event)

    def log_task_decomposed(self, event: TaskDecomposedEvent) -> None:
        self._callback.log_task_decomposed(event)

    def log_task_assigned(self, event: TaskAssignedEvent) -> None:
        self._callback.log_task_assigned(event)

    def log_task_started(self, event: TaskStartedEvent) -> None:
        # The worker emits its durable start event only after marking RUNNING.
        return None

    def log_task_updated(self, event: TaskUpdatedEvent) -> None:
        self._callback.log_task_updated(event)

    def log_task_completed(self, event: TaskCompletedEvent) -> None:
        self._callback.log_task_completed(event)

    def log_task_failed(self, event: TaskFailedEvent) -> None:
        self._callback.log_task_failed(event)

    def log_worker_created(self, event: WorkerCreatedEvent) -> None:
        self._callback.log_worker_created(event)

    def log_worker_deleted(self, event: WorkerDeletedEvent) -> None:
        self._callback.log_worker_deleted(event)

    def log_all_tasks_completed(self, event: AllTasksCompletedEvent) -> None:
        self._callback.log_all_tasks_completed(event)


class DurableWorkforce(Workforce):
    """Persist each scheduling boundary before invoking CAMEL's channel."""

    def __init__(
        self,
        description: str,
        children: Optional[list[Any]] = None,
        coordinator_agent: Optional[Any] = None,
        task_agent: Optional[Any] = None,
        new_worker_agent: Optional[Any] = None,
        default_model: Optional[Any] = None,
        graceful_shutdown_timeout: float = 15.0,
        share_memory: bool = False,
        use_structured_output_handler: bool = True,
        task_timeout_seconds: Optional[float] = None,
        mode: WorkforceMode = WorkforceMode.AUTO_DECOMPOSE,
        callbacks: Optional[list[Any]] = None,
        failure_handling_config: Optional[Any] = None,
        *,
        run_id: str,
        config: SQLiteConfig,
        checkpoint_service: Optional[CheckpointService] = None,
        task_mapper: Optional[TaskMapper] = None,
        context_builder: Optional[ContextHandoffBuilder] = None,
        fault_controller: Optional[DurabilityFaultController] = None,
        owner_id: Optional[str] = None,
        lease_duration: timedelta = timedelta(minutes=1),
    ) -> None:
        if lease_duration.total_seconds() <= 0:
            raise ValueError("lease_duration must be positive")
        self.config = config
        self.task_mapper = task_mapper or TaskMapper(config, run_id)
        self.run_id = self.task_mapper.run_id
        self.owner_id = owner_id or str(uuid4())
        if not self.owner_id.strip():
            raise ValueError("owner_id must not be empty")
        self.lease_duration = lease_duration
        self.lease_heartbeat_interval = max(
            0.01, lease_duration.total_seconds() / 3
        )
        self.checkpoint_service = checkpoint_service or CheckpointService(config)
        self.context_builder = context_builder or ContextHandoffBuilder()
        self.fault_controller = fault_controller or DurabilityFaultController()
        callback_list = list(callbacks or [])
        durable_callback = next(
            (
                callback
                for callback in callback_list
                if isinstance(callback, PersistenceCallback)
            ),
            None,
        )
        if durable_callback is not None and durable_callback.run_id != self.run_id:
            raise ValueError("PersistenceCallback run_id does not match workforce")
        if durable_callback is None:
            durable_callback = PersistenceCallback(self.run_id)
            callback_list.append(durable_callback)
        callback_list = [
            _DurableCallbackAdapter(callback)
            if callback is durable_callback
            else callback
            for callback in callback_list
        ]
        self.persistence_callback = durable_callback
        self.fact_buffer: FactBuffer = durable_callback.buffer
        self._dispatch_lock = asyncio.Lock()
        super().__init__(
            description=description,
            children=children,
            coordinator_agent=coordinator_agent,
            task_agent=task_agent,
            new_worker_agent=new_worker_agent,
            default_model=default_model,
            graceful_shutdown_timeout=graceful_shutdown_timeout,
            share_memory=share_memory,
            use_structured_output_handler=use_structured_output_handler,
            task_timeout_seconds=task_timeout_seconds,
            mode=mode,
            callbacks=callback_list,
            failure_handling_config=failure_handling_config,
        )
        self.callback_persister = CallbackFactPersister(
            config,
            self.task_mapper,
            self.fact_buffer,
            fault_controller=self.fault_controller,
        )
        self._validate_durable_children()

    def _validate_durable_children(self) -> None:
        for child in self._children:
            if not isinstance(child, DurableSingleAgentWorker):
                raise UnsupportedDurableWorker(
                    "all CAMEL workers must be DurableSingleAgentWorker instances"
                )
            if child.run_id != self.run_id:
                raise UnsupportedDurableWorker(
                    "durable worker run_id does not match workforce"
                )
            if child.config.path.resolve() != self.config.path.resolve():
                raise UnsupportedDurableWorker(
                    "durable worker database does not match workforce"
                )
            if not self._is_registered_worker(child.node_id):
                raise UnsupportedDurableWorker(
                    f"worker {child.node_id!r} is not an active registered "
                    "member of this run"
                )

    def _is_registered_worker(self, runtime_worker_id: str) -> bool:
        registered = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.active_run_worker(
                self.run_id, runtime_worker_id
            ),
            write=False,
        )
        return registered is not None

    def add_single_agent_worker(
        self,
        description: str,
        worker: Any,
        pool_max_size: int = DEFAULT_WORKER_POOL_SIZE,
        enable_workflow_memory: bool = False,
    ) -> Workforce:
        raise UnsupportedDurableWorker(
            "workers must be registered before DurableWorkforce initialization"
        )

    def add_role_playing_worker(
        self,
        description: str,
        assistant_role_name: str,
        user_role_name: str,
        assistant_agent_kwargs: Optional[dict[str, Any]] = None,
        user_agent_kwargs: Optional[dict[str, Any]] = None,
        summarize_agent_kwargs: Optional[dict[str, Any]] = None,
        chat_turn_limit: int = 3,
    ) -> Workforce:
        raise UnsupportedDurableWorker(
            "role-playing workers cannot be added to a DurableWorkforce"
        )

    def add_workforce(self, workforce: Workforce) -> Workforce:
        raise UnsupportedDurableWorker(
            "nested workforces cannot be added to a DurableWorkforce"
        )

    @check_if_running(False)
    async def process_task_async(
        self, task: Task, interactive: bool = False
    ) -> Task:
        if interactive:
            raise UnsupportedInteractiveExecution(
                "interactive snapshot execution is not supported by "
                "DurableWorkforce"
            )
        await asyncio.to_thread(self._claim_run_lease)
        heartbeat = asyncio.create_task(self._run_lease_heartbeat())
        try:
            graph = self._ensure_root_task(task)
            durable = graph.tasks_by_id.get(self.task_mapper.task_id(task.id))
            if durable is None:
                raise DurableWorkforceError("root task is missing from its graph")
            if durable.status is TaskStatus.SUCCEEDED:
                task.result = durable.result or ""
                task.set_state(TaskState.DONE)
                return task
            if durable.status in {
                TaskStatus.RUNNING,
                TaskStatus.UNKNOWN,
                TaskStatus.WAITING_APPROVAL,
                TaskStatus.FAILED,
                TaskStatus.CANCELLED,
            }:
                raise DurableWorkforceError(
                    f"root task is {durable.status.value}; "
                    "explicit recovery is required"
                )
            self._start_root_task(durable, graph)
            try:
                result = await self._run_with_lease_heartbeat(
                    heartbeat,
                    task,
                    interactive,
                )
            except Exception:
                self.flush_callback_facts()
                raise

            self._record_composition(result)
            self.flush_callback_facts()
            return result
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            await asyncio.to_thread(self._release_run_lease)

    async def _run_with_lease_heartbeat(
        self,
        heartbeat: asyncio.Task[None],
        task: Task,
        interactive: bool,
    ) -> Task:
        if interactive:
            raise UnsupportedInteractiveExecution(
                "interactive snapshot execution is not supported by "
                "DurableWorkforce"
            )
        operation = asyncio.create_task(
            Workforce.process_task_async(
                self, task, interactive=interactive
            )
        )
        done, _ = await asyncio.wait(
            (operation, heartbeat),
            return_when=asyncio.FIRST_COMPLETED,
        )
        if heartbeat in done:
            try:
                heartbeat.result()
            except Exception as exc:
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)
                raise RunLeaseError(
                    "run lease renewal failed; task processing was cancelled"
                ) from exc
            if not operation.done():
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)
                raise RunLeaseError(
                    "run lease heartbeat ended unexpectedly"
                )
        return await operation

    async def _process_task_with_snapshot(self, task: Task) -> Task:
        raise UnsupportedInteractiveExecution(
            "CAMEL snapshot execution is not supported by DurableWorkforce"
        )

    def _claim_run_lease(self) -> None:
        for _ in range(5):
            run = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.runs.get(self.run_id),
                write=False,
            )
            if run is None:
                raise KeyError(f"run {self.run_id} does not exist")
            if run.status in {
                RunStatus.SUCCEEDED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                raise RunLeaseError("terminal runs cannot be executed")
            if run.status not in {
                RunStatus.PLANNING,
                RunStatus.RUNNING,
                RunStatus.RECOVERING,
            }:
                raise RunLeaseError(
                    f"run cannot execute from {run.status.value}"
                )
            now = datetime.now(timezone.utc)
            if (
                run.owner_id is not None
                and run.owner_id != self.owner_id
                and (
                    run.lease_expires_at is None
                    or run.lease_expires_at > now
                )
            ):
                raise RunLeaseError(
                    f"run lease is owned by {run.owner_id}"
                )
            try:
                RepositoryUnitOfWork.execute(
                    self.config,
                    lambda uow: uow.runs.claim_lease(
                        self.run_id,
                        self.owner_id,
                        now + self.lease_duration,
                        run.version,
                    ),
                )
                return
            except OptimisticLockError:
                continue
        raise OptimisticLockError("run lease claim exceeded retry limit")

    def _renew_run_lease(self) -> None:
        for _ in range(5):
            run = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.runs.get(self.run_id),
                write=False,
            )
            if run is None or run.owner_id != self.owner_id:
                raise RunLeaseError("run lease ownership was lost")
            try:
                RepositoryUnitOfWork.execute(
                    self.config,
                    lambda uow: uow.runs.renew_lease(
                        self.run_id,
                        self.owner_id,
                        datetime.now(timezone.utc) + self.lease_duration,
                        run.version,
                    ),
                )
                return
            except OptimisticLockError:
                continue
        raise OptimisticLockError("run lease renewal exceeded retry limit")

    async def _run_lease_heartbeat(self) -> None:
        while True:
            await asyncio.sleep(self.lease_heartbeat_interval)
            await asyncio.to_thread(self._renew_run_lease)

    def _release_run_lease(self) -> None:
        run = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.runs.get(self.run_id), write=False
        )
        if run is None or run.owner_id != self.owner_id:
            return
        RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.runs.renew_lease(
                self.run_id,
                self.owner_id,
                datetime.now(timezone.utc) - timedelta(seconds=1),
                run.version,
            ),
        )

    def _ensure_root_task(self, task: Task):
        return self.task_mapper.plan_graph(
            parent_task=task.parent,
            tasks=[task],
        )

    def _start_root_task(self, durable_task, graph) -> None:
        path: list[TaskStatus] = []
        current = durable_task.status
        if current is TaskStatus.CREATED:
            path.extend((TaskStatus.READY, TaskStatus.DISPATCH_READY))
            current = TaskStatus.DISPATCH_READY
        elif current is TaskStatus.BLOCKED:
            path.extend((TaskStatus.READY, TaskStatus.DISPATCH_READY))
            current = TaskStatus.DISPATCH_READY
        elif current is TaskStatus.READY:
            path.append(TaskStatus.DISPATCH_READY)
            current = TaskStatus.DISPATCH_READY
        if current is TaskStatus.DISPATCH_READY:
            path.append(TaskStatus.RUNNING)
        elif current is not TaskStatus.RUNNING:
            raise DurableWorkforceError(
                f"cannot start root task from {durable_task.status.value}"
            )
        if not path:
            raise DurableWorkforceError("root task is already running")

        updates: list[ProjectionUpdate] = []
        expected_status = durable_task.status
        expected_version = durable_task.version
        for target in path:
            values = (
                {"started_at": datetime.now(timezone.utc).isoformat()}
                if target is TaskStatus.RUNNING
                else {}
            )
            updates.append(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=durable_task.id,
                    expected_status=expected_status.value,
                    expected_version=expected_version,
                    target_status=target.value,
                    values=values,
                )
            )
            expected_status = target
            expected_version += 1
        self.checkpoint_service.commit_event(
            run_id=self.run_id,
            event_type="ROOT_TASK_STARTED",
            operation_key=f"root-start:{durable_task.id}:{uuid4()}",
            payload={"task_id": durable_task.id},
            task_id=durable_task.id,
            projection_updates=tuple(updates),
            run_status=RunStatus.RUNNING,
            create_tasks=graph.new_tasks,
            create_dependencies=graph.new_dependencies,
        )

    def _record_composition(self, task: Task) -> None:
        durable = self.task_mapper.get_task(task.id)
        if durable is None:
            raise DurableWorkforceError("composed task is missing from persistence")
        if durable.status not in {
            TaskStatus.RUNNING,
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
        }:
            raise DurableWorkforceError(
                f"cannot commit composition from {durable.status.value}"
            )
        result = task.result or ""
        result_digest = hashlib.sha256(result.encode("utf-8")).hexdigest()
        target = (
            TaskStatus.SUCCEEDED
            if task.state is TaskState.DONE
            else TaskStatus.FAILED
        )
        now = datetime.now(timezone.utc).isoformat()
        updates: tuple[ProjectionUpdate, ...] = ()
        if durable.status is TaskStatus.RUNNING:
            updates = (
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=durable.id,
                    expected_status=TaskStatus.RUNNING.value,
                    target_status=target.value,
                    values={
                        "result": result,
                        "result_hash": result_digest,
                        "finished_at": now,
                    },
                ),
            )
        elif (
            durable.status is not target
            or durable.result != result
            or durable.result_hash != result_digest
        ):
            raise DurableWorkforceError(
                "CAMEL composition differs from the already committed task result"
            )
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.COMPOSITION_COMMITTED,
            operation_key=f"cp5:{durable.id}",
            payload={
                "task_id": durable.id,
                "status": target.value,
                "result_hash": result_digest,
            },
            task_id=durable.id,
            projection_updates=updates,
            run_status=(
                RunStatus.SUCCEEDED
                if target is TaskStatus.SUCCEEDED
                else RunStatus.FAILED
            ),
        )
        self.fault_controller.check(DurabilityFaultStage.AFTER_CP5)

    def _decompose_task(self, task: Task, stream_callback=None):
        result = Workforce._decompose_task(self, task, stream_callback)
        if not isinstance(result, list):
            def persist_empty_if_needed():
                observed = False
                for batch in result:
                    if batch:
                        observed = True
                    yield batch
                if not observed:
                    self._record_decomposition(task, [])

            return persist_empty_if_needed()
        if not result:
            self._record_decomposition(task, [])
        return result

    def _update_dependencies_for_decomposition(
        self, original_task: Task, subtasks: list[Task]
    ) -> None:
        Workforce._update_dependencies_for_decomposition(
            self, original_task, subtasks
        )
        self._record_decomposition(original_task, subtasks)

    def _record_decomposition(
        self, parent_task: Task, subtasks: Sequence[Task]
    ) -> None:
        graph = self.task_mapper.plan_graph(
            parent_task=parent_task,
            tasks=subtasks,
            dependency_map=self._task_dependencies,
        )
        child_external_ids = {str(task.id) for task in subtasks}
        durable_children = [
            item
            for item in graph.tasks_by_id.values()
            if self.task_mapper.camel_task_id(item) in child_external_ids
        ]
        edges = [
            {
                "task_id": self.task_mapper.task_id(str(task.id)),
                "depends_on": sorted(
                    self.task_mapper.task_id(str(dep_id))
                    for dep_id in self._task_dependencies.get(str(task.id), [])
                ),
            }
            for task in subtasks
        ]
        payload: dict[str, Any] = {
            "parent_task_id": self.task_mapper.task_id(str(parent_task.id)),
            "subtask_ids": sorted(
                self.task_mapper.task_id(str(task.id)) for task in subtasks
            ),
            "dependencies": edges,
        }
        projection_updates: list[ProjectionUpdate] = []
        for child in durable_children:
            if child.status is not TaskStatus.CREATED:
                continue
            camel_id = self.task_mapper.camel_task_id(child)
            dependency_ids = self._task_dependencies.get(camel_id, [])
            target = (
                TaskStatus.BLOCKED if dependency_ids else TaskStatus.READY
            )
            projection_updates.append(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=child.id,
                    expected_status=TaskStatus.CREATED.value,
                    expected_version=child.version,
                    target_status=target.value,
                )
            )
        digest = hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.DECOMPOSITION_COMMITTED,
            operation_key=f"cp1:{payload['parent_task_id']}:{digest}",
            payload=payload,
            task_id=payload["parent_task_id"],
            projection_updates=tuple(projection_updates),
            create_tasks=graph.new_tasks,
            create_dependencies=graph.new_dependencies,
        )
        self.fault_controller.check(DurabilityFaultStage.AFTER_CP1)

    async def _process_task_with_pipeline(self, task: Task) -> Task:
        subtasks = list(self._pending_tasks)
        self._record_decomposition(task, subtasks)
        result = await Workforce._process_task_with_pipeline(self, task)
        self.flush_callback_facts()
        return result

    async def _post_task(self, task: Task, assignee_id: str) -> None:
        child = next(
            (
                item
                for item in self._children
                if getattr(item, "node_id", None) == assignee_id
            ),
            None,
        )
        if not isinstance(child, DurableSingleAgentWorker):
            raise UnsupportedDurableWorker(
                f"worker {assignee_id!r} is not durability-enabled"
            )
        if not self._is_registered_worker(assignee_id):
            raise UnsupportedDurableWorker(
                f"worker {assignee_id!r} is not an active registered member"
            )
        durable_task = self.task_mapper.get_task(task.id)
        if durable_task is None:
            raise DurableWorkforceError("task disappeared before dispatch")
        if durable_task.status in {
            TaskStatus.DISPATCH_READY,
            TaskStatus.RUNNING,
            TaskStatus.UNKNOWN,
        }:
            raise TaskAlreadyDispatched(
                f"task {task.id} is {durable_task.status.value}; recovery is required"
            )
        self._validate_adaptive_plan(durable_task)

        context = self.context_builder.build(
            task,
            parent=task.parent,
            dependencies=task.dependencies,
        )
        attempt = self._create_attempt(
            durable_task.id,
            assignee_id,
            context,
        )
        reservation_id = self._reserve_attempt_capacity(assignee_id, attempt)
        try:
            self._commit_before_dispatch(
                durable_task.id,
                attempt,
                assignee_id,
                context,
            )
        except Exception:
            self._release_uncommitted_capacity(reservation_id)
            raise
        self.fault_controller.check(DurabilityFaultStage.AFTER_CP2)
        lock = getattr(self, "_dispatch_lock", None)
        if lock is None:
            lock = self._dispatch_lock = asyncio.Lock()
        async with lock:
            channel = self._channel
            observed_channel = _ObservedTaskChannel(channel)
            self._channel = observed_channel
            failure: Optional[Exception] = None
            try:
                await Workforce._post_task(self, task, assignee_id)
            except Exception as exc:
                failure = exc
            finally:
                self._channel = channel
            failure = observed_channel.failure or failure
            if failure is not None:
                self._record_dispatch_unknown(
                    durable_task.id,
                    attempt,
                    assignee_id,
                    failure,
                )
                raise DurableTaskDispatchError(
                    f"CAMEL failed to dispatch task {task.id} to {assignee_id}"
                ) from failure
        self.flush_callback_facts()

    def _validate_adaptive_plan(self, task: DurableTask) -> None:
        plan_id = task.additional_info_json.get("_owl_adaptive_plan_id")
        if plan_id is None:
            return
        if not isinstance(plan_id, str) or not plan_id:
            raise StaleAdaptivePlanError(
                "_owl_adaptive_plan_id must be a non-empty string"
            )

        service = AdaptiveWorkforceService(self.config)
        plan = service.get_plan(plan_id)
        if plan.run_id != self.run_id or plan.task_id != task.id:
            raise StaleAdaptivePlanError(
                f"adaptive plan {plan_id} does not belong to task {task.id}"
            )
        validation = service.validate_for_execution(plan_id)
        if plan.status is not PlanStatus.FEASIBLE or not validation.valid:
            details = "; ".join(validation.stale_reasons) or plan.status.value
            raise StaleAdaptivePlanError(
                f"adaptive plan {plan_id} is not dispatchable: {details}"
            )

    def _reserve_attempt_capacity(
        self, runtime_worker_id: str, attempt: TaskAttempt
    ) -> str:
        run_worker = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.active_run_worker(
                self.run_id, runtime_worker_id
            ),
            write=False,
        )
        if run_worker is None:
            raise UnsupportedDurableWorker(
                f"worker {runtime_worker_id!r} is not active in the registry"
            )
        registry = WorkerRegistry(self.config)
        command_id = str(
            uuid5(UUID(attempt.id), "worker-capacity-reserve:v1")
        )
        registry.reserve_capacity(
            run_worker.worker_spec_id,
            reservation_id=attempt.id,
            command_id=command_id,
            run_worker_id=run_worker.id,
            attempt_id=attempt.id,
        )
        return attempt.id

    def _release_uncommitted_capacity(self, reservation_id: str) -> None:
        registry = WorkerRegistry(self.config)
        reservation = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.get_reservation(reservation_id),
            write=False,
        )
        if reservation is None:
            return
        attempt = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.attempts.get(reservation.attempt_id)
            if reservation.attempt_id is not None
            else None,
            write=False,
        )
        if attempt is not None:
            return
        registry.release_capacity(
            reservation.id,
            command_id=str(
                uuid5(UUID(reservation.id), "worker-capacity-release:v1")
            ),
        )

    def _record_dispatch_unknown(
        self,
        task_id: str,
        attempt: TaskAttempt,
        runtime_worker_id: str,
        error: Exception,
    ) -> None:
        task = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tasks.get(self.run_id, task_id),
            write=False,
        )
        current_attempt = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.attempts.get(attempt.id),
            write=False,
        )
        if task is None or current_attempt is None:
            raise DurableWorkforceError(
                "dispatch failure cannot be committed because its task or "
                "attempt is missing"
            )
        if (
            task.status is not TaskStatus.DISPATCH_READY
            or current_attempt.status is not AttemptStatus.DISPATCH_READY
        ):
            raise DurableWorkforceError(
                "dispatch failure does not match the persisted dispatch state"
            )
        error_type = type(error).__name__
        error_message = str(error)
        approval_id = str(
            uuid5(UUID(self.run_id), f"dispatch-outcome-unknown:v1:{attempt.id}")
        )
        approval_reason = (
            f"Task {task_id} dispatch raised {error_type}; the channel may have "
            "accepted the task before reporting the error."
        )
        approval = Approval(
            id=approval_id,
            run_id=self.run_id,
            task_id=task_id,
            status=ApprovalStatus.PENDING,
            reason=approval_reason,
            requested_by="durable-dispatch",
        )
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.RECOVERY_APPLIED,
            operation_key=f"dispatch-outcome-unknown:{attempt.id}",
            payload={
                "task_id": task_id,
                "attempt_id": attempt.id,
                "runtime_worker_id": runtime_worker_id,
                "error_type": error_type,
                "error_message": error_message,
                "determination": "UNKNOWN",
                "approval_id": approval_id,
            },
            task_id=task_id,
            attempt_id=attempt.id,
            projection_updates=(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task_id,
                    expected_status=TaskStatus.DISPATCH_READY.value,
                    expected_version=task.version,
                    target_status=TaskStatus.UNKNOWN.value,
                ),
                ProjectionUpdate(
                    entity_type="attempt",
                    entity_id=attempt.id,
                    expected_status=AttemptStatus.DISPATCH_READY.value,
                    target_status=AttemptStatus.UNKNOWN.value,
                    values={
                        "error_type": "DispatchOutcomeUnknown",
                        "error_message": error_message,
                    },
                ),
            ),
            create_approvals=(approval,),
            run_status=RunStatus.WAITING_APPROVAL,
        )

    def _create_attempt(
        self,
        task_id: str,
        runtime_worker_id: str,
        context: dict[str, Any],
    ) -> TaskAttempt:
        durable_worker_id = self.task_mapper.worker_id(runtime_worker_id)

        def operation(uow: RepositoryUnitOfWork) -> TaskAttempt:
            task = uow.tasks.get(self.run_id, task_id)
            if task is None:
                raise KeyError(f"task {task_id} does not exist")
            rows = uow.connection.execute(
                "SELECT id,attempt_no,status,input_json,worker_id "
                "FROM task_attempts WHERE run_id=? AND task_id=? "
                "ORDER BY attempt_no DESC",
                (self.run_id, task_id),
            ).fetchall()
            if any(
                row["status"] in {
                    AttemptStatus.DISPATCH_READY.value,
                    AttemptStatus.RUNNING.value,
                }
                for row in rows
            ):
                raise TaskAlreadyDispatched(
                    f"task {task_id} already has an active attempt"
                )
            attempt_no = (rows[0]["attempt_no"] if rows else 0) + 1
            attempt = TaskAttempt(
                id=str(uuid4()),
                run_id=self.run_id,
                task_id=task_id,
                attempt_no=attempt_no,
                worker_id=durable_worker_id,
                input_json=context,
            )
            return attempt

        return RepositoryUnitOfWork.execute(self.config, operation)

    def _commit_before_dispatch(
        self,
        task_id: str,
        attempt: TaskAttempt,
        runtime_worker_id: str,
        context: dict[str, Any],
    ) -> None:
        durable_task = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tasks.get(self.run_id, task_id),
            write=False,
        )
        if durable_task is None:
            raise KeyError(f"task {task_id} does not exist")
        current = durable_task.status
        updates: list[ProjectionUpdate] = []
        expected_version = durable_task.version
        if current in {TaskStatus.CREATED, TaskStatus.BLOCKED}:
            first = TaskStatus.READY
            updates.append(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task_id,
                    expected_status=current.value,
                    expected_version=expected_version,
                    target_status=first.value,
                )
            )
            expected_version += 1
            current = first
        if current is not TaskStatus.READY:
            raise TaskAlreadyDispatched(
                f"task {task_id} cannot be dispatched from {current.value}"
            )
        additional_info = dict(durable_task.additional_info_json)
        additional_info["_owl_camel_worker_id"] = runtime_worker_id
        updates.append(
            ProjectionUpdate(
                entity_type="task",
                entity_id=task_id,
                expected_status=TaskStatus.READY.value,
                expected_version=expected_version,
                target_status=TaskStatus.DISPATCH_READY.value,
                values={
                    "assigned_worker_id": attempt.worker_id,
                    "additional_info_json": additional_info,
                },
            )
        )
        updates.append(
            ProjectionUpdate(
                entity_type="attempt",
                entity_id=attempt.id,
                expected_status=AttemptStatus.CREATED.value,
                target_status=AttemptStatus.DISPATCH_READY.value,
            )
        )
        input_hash = hashlib.sha256(
            canonical_json(context).encode("utf-8")
        ).hexdigest()
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.BEFORE_DISPATCH,
            operation_key=f"cp2:{task_id}:{attempt.id}",
            payload={
                "task_id": task_id,
                "attempt_id": attempt.id,
                "worker_id": attempt.worker_id,
                "runtime_worker_id": runtime_worker_id,
                "input_hash": input_hash,
            },
            task_id=task_id,
            attempt_id=attempt.id,
            projection_updates=tuple(updates),
            create_attempts=(attempt,),
        )

    async def _apply_recovery_strategy(
        self, task: Task, recovery_decision, original_assignee: str
    ) -> bool:
        durable = self.task_mapper.get_task(task.id)
        if durable is None:
            raise DurableWorkforceError(
                f"failed task {task.id} is missing from persistence"
            )
        if durable.status is not TaskStatus.FAILED:
            raise DurableWorkforceError(
                f"recovery requires FAILED task, found {durable.status.value}"
            )
        strategy = recovery_decision.recovery_strategy or RecoveryStrategy.RETRY
        if strategy is RecoveryStrategy.CREATE_WORKER:
            raise UnsupportedDurableWorker(
                f"dynamic worker creation is disabled for task {task.id}"
            )
        updated_content = (
            recovery_decision.modified_task_content
            if strategy is RecoveryStrategy.REPLAN
            and recovery_decision.modified_task_content
            else durable.content
        )
        update = ProjectionUpdate(
            entity_type="task",
            entity_id=durable.id,
            expected_status=TaskStatus.FAILED.value,
            expected_version=durable.version,
            target_status=TaskStatus.READY.value,
            recovery_authorized=True,
            values={
                "content": updated_content,
                "failure_count": task.failure_count,
            },
        )
        payload = {
            "task_id": durable.id,
            "strategy": strategy.value,
            "original_worker_id": self.task_mapper.worker_id(original_assignee),
            "failure_count": task.failure_count,
            "content_hash": hashlib.sha256(
                updated_content.encode("utf-8")
            ).hexdigest(),
        }
        digest = hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.RECOVERY_APPLIED,
            operation_key=f"cp4:{durable.id}:{task.failure_count}:{digest}",
            payload=payload,
            task_id=durable.id,
            projection_updates=(update,),
        )
        self.fault_controller.check(DurabilityFaultStage.AFTER_CP4)
        return await Workforce._apply_recovery_strategy(
            self, task, recovery_decision, original_assignee
        )

    async def _create_worker_node_for_task(self, task: Task):
        raise UnsupportedDurableWorker(
            f"dynamic worker creation is disabled for durable task {task.id}"
        )

    async def _handle_completed_task(self, task: Task) -> None:
        await Workforce._handle_completed_task(self, task)
        self.flush_callback_facts()

    async def _handle_failed_task(self, task: Task) -> bool:
        try:
            return await Workforce._handle_failed_task(self, task)
        finally:
            self.flush_callback_facts()

    def flush_callback_facts(self) -> int:
        return self.callback_persister.flush()
