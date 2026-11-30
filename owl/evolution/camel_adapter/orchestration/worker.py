"""CAMEL SingleAgentWorker that commits results before channel return."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID, uuid4, uuid5

from camel.societies.workforce import SingleAgentWorker
from camel.tasks import Task
from camel.tasks.task import TaskState

from owl.evolution.domain.enums import (
    AttemptStatus,
    CheckpointKind,
    TaskStatus,
)
from owl.evolution.persistence import (
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
)
from owl.evolution.registry import WorkerRegistry
from owl.evolution.tools import (
    ToolExecutionContext,
    tool_execution_scope,
)

from .checkpoints import CheckpointService
from .context_handoff import ContextHandoffBuilder
from .faults import DurabilityFaultController, DurabilityFaultStage
from .task_mapper import TaskMapper


class DurableWorkerError(RuntimeError):
    pass


class AttemptHeartbeatError(DurableWorkerError):
    pass


class DurableSingleAgentWorker(SingleAgentWorker):
    """Keep the original CAMEL worker API while adding durable boundaries."""

    def __init__(
        self,
        *args: Any,
        run_id: str,
        config: SQLiteConfig,
        checkpoint_service: Optional[CheckpointService] = None,
        task_mapper: Optional[TaskMapper] = None,
        context_builder: Optional[ContextHandoffBuilder] = None,
        fault_controller: Optional[DurabilityFaultController] = None,
        heartbeat_interval: float = 15.0,
        **kwargs: Any,
    ) -> None:
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        self.config = config
        self.task_mapper = task_mapper or TaskMapper(config, run_id)
        self.run_id = self.task_mapper.run_id
        self.checkpoint_service = checkpoint_service or CheckpointService(config)
        self.context_builder = context_builder or ContextHandoffBuilder()
        self.fault_controller = fault_controller or DurabilityFaultController()
        self.heartbeat_interval = heartbeat_interval
        super().__init__(*args, **kwargs)

    async def _process_single_task(self, task: Task) -> None:
        self._active_task_ids.add(task.id)
        try:
            durable_task = self.task_mapper.get_task(task.id)
            if durable_task is None:
                raise DurableWorkerError(
                    f"task {task.id} was not durably registered before dispatch"
                )
            if durable_task.status is TaskStatus.SUCCEEDED:
                task.result = durable_task.result or ""
                task.set_state(TaskState.DONE)
                await self._channel.return_task(task.id)
                return
            if durable_task.status is TaskStatus.UNKNOWN:
                raise DurableWorkerError(
                    f"task {task.id} has UNKNOWN outcome and cannot be replayed"
                )

            attempt = self.task_mapper.get_attempt_for_task(task.id)
            if attempt is None:
                raise DurableWorkerError(
                    f"task {task.id} has no active durable attempt"
                )
            if attempt.status is not AttemptStatus.DISPATCH_READY:
                raise DurableWorkerError(
                    f"attempt {attempt.id} is {attempt.status.value}; "
                    "worker replay is blocked"
                )
            self._mark_running(task.id, attempt.id)

            try:
                context = ToolExecutionContext(
                    run_id=self.run_id,
                    task_id=self.task_mapper.task_id(task.id),
                    attempt_id=attempt.id,
                )
                state = await self._process_with_heartbeat(
                    task,
                    attempt.id,
                    context,
                )
                task.set_state(state)
            except AttemptHeartbeatError:
                raise
            except Exception as exc:
                task.result = f"{type(exc).__name__}: {exc!s}"
                task.set_state(TaskState.FAILED)

            self._record_result(task, attempt.id)
            self.fault_controller.check(DurabilityFaultStage.AFTER_CP3)
            await self._channel.return_task(task.id)
        finally:
            self._active_task_ids.discard(task.id)

    async def _process_with_heartbeat(
        self,
        task: Task,
        attempt_id: str,
        context: ToolExecutionContext,
    ) -> TaskState:
        async def execute() -> TaskState:
            with tool_execution_scope(context):
                return await self._process_task(task, task.dependencies)

        operation = asyncio.create_task(execute())
        heartbeat = asyncio.create_task(
            self._attempt_heartbeat(attempt_id)
        )
        try:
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
                    raise AttemptHeartbeatError(
                        "attempt heartbeat failed; task result is not trusted"
                    ) from exc
                if not operation.done():
                    operation.cancel()
                    await asyncio.gather(operation, return_exceptions=True)
                    raise AttemptHeartbeatError(
                        "attempt heartbeat stopped unexpectedly"
                    )
            return await operation
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)

    async def _attempt_heartbeat(self, attempt_id: str) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            await asyncio.to_thread(self._touch_attempt, attempt_id)

    def _touch_attempt(self, attempt_id: str) -> None:
        def operation(uow: RepositoryUnitOfWork) -> None:
            attempt = uow.attempts.get(attempt_id)
            if attempt is None or attempt.run_id != self.run_id:
                raise DurableWorkerError(
                    f"attempt {attempt_id} is missing during heartbeat"
                )
            if attempt.status is not AttemptStatus.RUNNING:
                raise DurableWorkerError(
                    f"attempt {attempt_id} is {attempt.status.value} during heartbeat"
                )
            updated = attempt.model_copy(
                update={"heartbeat_at": datetime.now(timezone.utc)}
            )
            uow.attempts.update(updated, AttemptStatus.RUNNING.value)

        RepositoryUnitOfWork.execute(self.config, operation)

    def _mark_running(self, camel_task_id: str, attempt_id: str) -> None:
        task_id = self.task_mapper.task_id(camel_task_id)
        now = datetime.now(timezone.utc).isoformat()
        self.checkpoint_service.commit_event(
            run_id=self.run_id,
            event_type="WORKER_ATTEMPT_STARTED",
            operation_key=f"worker-start:{attempt_id}:{uuid4()}",
            payload={"task_id": task_id, "attempt_id": attempt_id},
            task_id=task_id,
            attempt_id=attempt_id,
            worker_id=self.task_mapper.worker_id(self.node_id),
            projection_updates=(
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task_id,
                    expected_status=TaskStatus.DISPATCH_READY.value,
                    target_status=TaskStatus.RUNNING.value,
                    values={"started_at": now},
                ),
                ProjectionUpdate(
                    entity_type="attempt",
                    entity_id=attempt_id,
                    expected_status=AttemptStatus.DISPATCH_READY.value,
                    target_status=AttemptStatus.RUNNING.value,
                    values={"started_at": now, "heartbeat_at": now},
                ),
            ),
        )

    def _record_result(self, task: Task, attempt_id: str) -> None:
        task_id = self.task_mapper.task_id(task.id)
        now = datetime.now(timezone.utc).isoformat()
        status = (
            TaskStatus.SUCCEEDED
            if task.state is TaskState.DONE
            else TaskStatus.FAILED
        )
        attempt_status = (
            AttemptStatus.SUCCEEDED
            if status is TaskStatus.SUCCEEDED
            else AttemptStatus.FAILED
        )
        result = task.result or ""
        result_hash = hashlib.sha256(result.encode("utf-8")).hexdigest()
        handoff = self._handoff_for_task(task)
        payload: dict[str, Any] = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "status": status.value,
            "result_hash": result_hash,
            "context_hash": handoff["context_hash"],
        }
        projection_values = {
            "output": result,
            "finished_at": now,
            "heartbeat_at": now,
            "error_type": (
                "WorkerTaskFailed" if status is TaskStatus.FAILED else None
            ),
            "error_message": (
                result if status is TaskStatus.FAILED else None
            ),
        }
        task_values = {
            "result": result,
            "result_hash": result_hash,
            "failure_count": task.failure_count,
            "finished_at": now,
        }
        self.checkpoint_service.commit_checkpoint(
            run_id=self.run_id,
            kind=CheckpointKind.WORKER_RESULT_RECORDED,
            operation_key=f"cp3:{task_id}:{attempt_id}",
            payload=payload,
            task_id=task_id,
            attempt_id=attempt_id,
            projection_updates=(
                ProjectionUpdate(
                    entity_type="attempt",
                    entity_id=attempt_id,
                    expected_status=AttemptStatus.RUNNING.value,
                    target_status=attempt_status.value,
                    values=projection_values,
                ),
                ProjectionUpdate(
                    entity_type="task",
                    entity_id=task_id,
                    expected_status=TaskStatus.RUNNING.value,
                    target_status=status.value,
                    values=task_values,
                ),
            ),
        )
        self._release_capacity(attempt_id)

    def _release_capacity(self, attempt_id: str) -> None:
        reservation = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.get_reservation(attempt_id),
            write=False,
        )
        if reservation is None:
            return
        registry = WorkerRegistry(self.config)
        registry.release_capacity(
            reservation.id,
            command_id=str(
                uuid5(UUID(reservation.id), "worker-capacity-release:v1")
            ),
        )

    def _handoff_for_task(self, task: Task) -> dict[str, Any]:
        parent = task.parent
        return self.context_builder.build(
            task,
            parent=parent,
            dependencies=task.dependencies,
        )
