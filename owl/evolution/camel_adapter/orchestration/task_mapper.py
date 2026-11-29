"""Stable mapping between CAMEL tasks/workers and durable domain identifiers."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping, Optional, Sequence
from uuid import UUID, uuid5

from camel.tasks import Task
from camel.tasks.task import TaskState

from owl.evolution.domain.enums import AttemptStatus, TaskStatus
from owl.evolution.domain.models import (
    DurableTask,
    TaskAttempt,
    TaskDependency,
)
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig


_CAMEL_TASK_ID_KEY = "_owl_camel_task_id"
_CAMEL_WORKER_ID_KEY = "_owl_camel_worker_id"


class TaskMappingError(ValueError):
    pass


class TaskIdentityConflict(TaskMappingError):
    pass


@dataclass(frozen=True, slots=True)
class TaskGraphPlan:
    tasks_by_id: Mapping[str, DurableTask]
    new_tasks: tuple[DurableTask, ...]
    new_dependencies: tuple[TaskDependency, ...]


class TaskMapper:
    def __init__(self, config: SQLiteConfig, run_id: str) -> None:
        self.config = config
        self.run_id = str(UUID(run_id))

    def task_id(self, camel_task_id: str) -> str:
        if not camel_task_id.strip():
            raise TaskMappingError("CAMEL task id must not be empty")
        return str(uuid5(UUID(self.run_id), f"camel-task:v1:{camel_task_id}"))

    def worker_id(self, runtime_worker_id: str) -> str:
        if not runtime_worker_id.strip():
            raise TaskMappingError("runtime worker id must not be empty")
        return str(uuid5(UUID(self.run_id), f"camel-worker:v1:{runtime_worker_id}"))

    def camel_task_id(self, durable_task: DurableTask) -> str:
        value = durable_task.additional_info_json.get(_CAMEL_TASK_ID_KEY)
        if not isinstance(value, str) or not value:
            raise TaskMappingError(
                f"durable task {durable_task.id} has no CAMEL identity"
            )
        return value

    def to_durable(
        self,
        task: Task,
        *,
        parent_task: Optional[Task] = None,
        position: int = 0,
    ) -> DurableTask:
        if task.image_list or task.video_bytes is not None:
            raise TaskMappingError(
                "multimodal task payloads cannot be persisted by the current "
                "durable task schema"
            )
        external_id = str(task.id)
        parent = parent_task or task.parent
        additional_info = self._json_object(task.additional_info or {})
        additional_info[_CAMEL_TASK_ID_KEY] = external_id
        if task.assigned_worker_id:
            additional_info[_CAMEL_WORKER_ID_KEY] = task.assigned_worker_id
        return DurableTask(
            id=self.task_id(external_id),
            run_id=self.run_id,
            parent_task_id=(
                self.task_id(str(parent.id)) if parent is not None else None
            ),
            task_type=task.type,
            content=task.content,
            original_content=task.content,
            status=TaskStatus.CREATED,
            result=task.result if task.result else None,
            failure_count=task.failure_count,
            assigned_worker_id=(
                self.worker_id(task.assigned_worker_id)
                if task.assigned_worker_id
                else None
            ),
            additional_info_json=additional_info,
            position=position,
        )

    def plan_graph(
        self,
        *,
        parent_task: Optional[Task],
        tasks: Sequence[Task],
        dependency_map: Optional[Mapping[str, Sequence[str]]] = None,
    ) -> TaskGraphPlan:
        ordered: list[tuple[Task, Optional[Task]]] = []
        if parent_task is not None:
            ordered.append((parent_task, parent_task.parent))
        ordered.extend(
            (
                task,
                task.parent or parent_task,
            )
            for task in tasks
        )
        unique: dict[str, DurableTask] = {}
        for position, (task, parent) in enumerate(ordered):
            durable = self.to_durable(
                task,
                parent_task=parent,
                position=position,
            )
            previous = unique.get(durable.id)
            if previous is not None and (
                previous.content != durable.content
                or previous.parent_task_id != durable.parent_task_id
                or self.camel_task_id(previous) != self.camel_task_id(durable)
            ):
                raise TaskIdentityConflict(
                    "CAMEL task identity is bound to conflicting graph data"
                )
            unique[durable.id] = durable

        dependencies: dict[tuple[str, str], TaskDependency] = {}
        for task, _ in ordered:
            child_id = self.task_id(str(task.id))
            targets = {str(dep.id) for dep in task.dependencies}
            if dependency_map is not None:
                targets.update(dependency_map.get(str(task.id), ()))
            for target_external_id in targets:
                target_id = self.task_id(target_external_id)
                dependencies[(child_id, target_id)] = TaskDependency(
                    run_id=self.run_id,
                    task_id=child_id,
                    depends_on_task_id=target_id,
                )

        def operation(uow: RepositoryUnitOfWork) -> TaskGraphPlan:
            existing_tasks: dict[str, DurableTask] = {}
            new_tasks: list[DurableTask] = []
            for durable in unique.values():
                existing = uow.tasks.get(self.run_id, durable.id)
                if existing is None:
                    new_tasks.append(durable)
                    existing_tasks[durable.id] = durable
                    continue
                if (
                    existing.content != durable.content
                    or existing.parent_task_id != durable.parent_task_id
                    or self.camel_task_id(existing)
                    != self.camel_task_id(durable)
                ):
                    raise TaskIdentityConflict(
                        "CAMEL task identity is already bound to different task data"
                    )
                existing_tasks[durable.id] = existing

            new_dependencies: list[TaskDependency] = []
            for dependency in dependencies.values():
                target = uow.tasks.get(
                    self.run_id, dependency.depends_on_task_id
                )
                if (
                    target is None
                    and dependency.depends_on_task_id not in existing_tasks
                ):
                    raise TaskMappingError(
                        "task dependency references an unknown task"
                    )
                if dependency.task_id not in existing_tasks:
                    raise TaskMappingError(
                        "task dependency source is outside the graph"
                    )
                exists = uow.connection.execute(
                    "SELECT 1 FROM task_dependencies WHERE run_id=? AND task_id=? "
                    "AND depends_on_task_id=?",
                    (
                        dependency.run_id,
                        dependency.task_id,
                        dependency.depends_on_task_id,
                    ),
                ).fetchone()
                if exists is None:
                    new_dependencies.append(dependency)
            return TaskGraphPlan(
                tasks_by_id=existing_tasks,
                new_tasks=tuple(new_tasks),
                new_dependencies=tuple(new_dependencies),
            )

        return RepositoryUnitOfWork.execute(self.config, operation)

    def get_task(self, camel_task_id: str) -> Optional[DurableTask]:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.tasks.get(
                self.run_id, self.task_id(camel_task_id)
            ),
            write=False,
        )

    def get_attempt_for_task(
        self,
        camel_task_id: str,
        *,
        statuses: tuple[AttemptStatus, ...] = (
            AttemptStatus.DISPATCH_READY,
            AttemptStatus.RUNNING,
        ),
    ) -> Optional[TaskAttempt]:
        if not statuses:
            return None
        values = tuple(status.value for status in statuses)
        placeholders = ",".join("?" for _ in values)

        def operation(uow: RepositoryUnitOfWork):
            rows = uow.connection.execute(
                "SELECT id FROM task_attempts WHERE run_id=? AND task_id=? "
                f"AND status IN ({placeholders}) ORDER BY attempt_no DESC",
                (self.run_id, self.task_id(camel_task_id), *values),
            ).fetchall()
            if len(rows) > 1:
                raise TaskMappingError(
                    f"task {camel_task_id} has multiple active attempts"
                )
            return None if not rows else uow.attempts.get(rows[0]["id"])

        return RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )

    def load_task_graph(self) -> dict[str, Task]:
        def operation(uow: RepositoryUnitOfWork):
            durable_tasks = uow.tasks.list_by_run(self.run_id)
            rows = uow.connection.execute(
                "SELECT task_id,depends_on_task_id FROM task_dependencies "
                "WHERE run_id=?",
                (self.run_id,),
            ).fetchall()
            return durable_tasks, [(row[0], row[1]) for row in rows]

        durable_tasks, edges = RepositoryUnitOfWork.execute(
            self.config, operation, write=False
        )
        camel_by_durable = {
            durable.id: self._to_camel_task(durable)
            for durable in durable_tasks
        }
        by_external = {
            self.camel_task_id(durable): camel_by_durable[durable.id]
            for durable in durable_tasks
        }
        for durable in durable_tasks:
            task = camel_by_durable[durable.id]
            if durable.parent_task_id in camel_by_durable:
                task.parent = camel_by_durable[durable.parent_task_id]
                task.parent.subtasks.append(task)
        for task_id, dependency_id in edges:
            task = camel_by_durable.get(task_id)
            dependency = camel_by_durable.get(dependency_id)
            if task is not None and dependency is not None:
                task.dependencies.append(dependency)
        return by_external

    def _to_camel_task(self, durable: DurableTask) -> Task:
        additional_info = {
            key: value
            for key, value in durable.additional_info_json.items()
            if not key.startswith("_owl_")
        }
        return Task(
            content=durable.content,
            id=self.camel_task_id(durable),
            type=durable.task_type,
            state=self._camel_state(durable.status),
            result=durable.result or "",
            failure_count=durable.failure_count,
            assigned_worker_id=(
                None
                if durable.assigned_worker_id is None
                else self._runtime_worker_id(durable)
            ),
            additional_info=additional_info,
        )

    def _runtime_worker_id(self, durable: DurableTask) -> Optional[str]:
        value = durable.additional_info_json.get(_CAMEL_WORKER_ID_KEY)
        if isinstance(value, str) and value:
            return value
        return None

    @staticmethod
    def _camel_state(status: TaskStatus) -> TaskState:
        if status is TaskStatus.SUCCEEDED:
            return TaskState.DONE
        if status in {TaskStatus.FAILED, TaskStatus.UNKNOWN, TaskStatus.CANCELLED}:
            return TaskState.FAILED if status is not TaskStatus.CANCELLED else TaskState.DELETED
        if status is TaskStatus.RUNNING:
            return TaskState.RUNNING
        return TaskState.OPEN

    @staticmethod
    def _json_object(value: Any) -> dict[str, Any]:
        try:
            normalized = json.loads(
                json.dumps(
                    value,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
            )
        except (TypeError, ValueError) as exc:
            raise TaskMappingError(
                "CAMEL task additional_info must contain JSON values"
            ) from exc
        if not isinstance(normalized, dict):
            raise TaskMappingError("CAMEL task additional_info must be an object")
        return normalized
