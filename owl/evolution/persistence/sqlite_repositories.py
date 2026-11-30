"""SQLite implementations of the Evolution repository contracts."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any, Optional, TypeVar

from owl.evolution.adaptive.models import (
    AdaptiveWorkforcePlan,
    PlanningPolicyVersion,
    ReplanningEvent,
    TaskRequirements,
)
from owl.evolution.assignment.models import (
    AssignmentEvent,
    AssignmentRecord,
    Candidate,
    CandidateAuthorization,
    CandidateSet,
    RankingPolicyVersion,
)
from owl.evolution.domain.enums import RunStatus, TaskStatus
from owl.evolution.domain.models import (
    Approval,
    Artifact,
    CapabilityTag,
    CapacityReservation,
    Checkpoint,
    DomainModel,
    DurableTask,
    ExecutionEvent,
    RegistryEvent,
    RegistryWorker,
    Run,
    RunWorker,
    ScoringPolicyVersion,
    TaskAttempt,
    TaskDependency,
    ToolExecution,
    WorkerMetrics,
    WorkerMetricsSnapshot,
    WorkerDrain,
    WorkerSpec,
)

ModelT = TypeVar("ModelT", bound=DomainModel)


class OptimisticLockError(RuntimeError):
    pass


class ImmutableRecordConflictError(RuntimeError):
    pass


def _json_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _values(model: DomainModel, json_fields: set[str] = frozenset()) -> dict[str, Any]:
    data = model.model_dump(mode="json")
    for field in json_fields:
        value = data[field]
        data[field] = None if value is None else _json_dump(value)
    return data


def _model(
    model_type: type[ModelT],
    row: sqlite3.Row,
    *,
    json_fields: set[str] = frozenset(),
    renames: dict[str, str] | None = None,
) -> ModelT:
    data = dict(row)
    for database_name, model_name in (renames or {}).items():
        data[model_name] = data.pop(database_name)
    for field in json_fields:
        if data.get(field) is not None:
            data[field] = json.loads(data[field])
    return model_type.model_validate(data)


def _insert(connection: sqlite3.Connection, table: str, data: dict[str, Any]) -> None:
    columns = ",".join(data)
    placeholders = ",".join("?" for _ in data)
    connection.execute(
        f"INSERT INTO {table} ({columns}) VALUES ({placeholders})",
        tuple(data.values()),
    )


def _replace_with_cas(
    connection: sqlite3.Connection,
    table: str,
    data: dict[str, Any],
    where: str,
    where_values: tuple[Any, ...],
) -> None:
    assignments = ",".join(f"{column}=?" for column in data)
    cursor = connection.execute(
        f"UPDATE {table} SET {assignments} WHERE {where}",
        tuple(data.values()) + where_values,
    )
    if cursor.rowcount != 1:
        raise OptimisticLockError(f"concurrent update for {table}")


class SQLiteRunRepository:
    _JSON = {"config_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def create(self, run: Run) -> None:
        _insert(self.connection, "runs", _values(run, self._JSON))

    def get(self, run_id: str) -> Optional[Run]:
        row = self.connection.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        return None if row is None else _model(Run, row, json_fields=self._JSON)

    def update(self, run: Run, expected_version: int) -> None:
        data = _values(run, self._JSON)
        data.pop("id")
        _replace_with_cas(
            self.connection,
            "runs",
            data,
            "id=? AND version=?",
            (run.id, expected_version),
        )

    def delete(self, run_id: str) -> None:
        self.connection.execute("DELETE FROM runs WHERE id=?", (run_id,))

    def list_recoverable(self) -> list[Run]:
        terminal = (RunStatus.SUCCEEDED.value, RunStatus.FAILED.value, RunStatus.CANCELLED.value)
        rows = self.connection.execute(
            "SELECT * FROM runs WHERE status NOT IN (?,?,?) ORDER BY created_at", terminal
        ).fetchall()
        return [_model(Run, row, json_fields=self._JSON) for row in rows]

    def claim_lease(
        self, run_id: str, owner_id: str, expires_at: datetime, expected_version: int
    ) -> Run:
        now = datetime.now(timezone.utc).isoformat()
        cursor = self.connection.execute(
            "UPDATE runs SET owner_id=?,lease_expires_at=?,version=version+1,updated_at=? "
            "WHERE id=? AND version=? AND "
            "(owner_id IS NULL OR lease_expires_at < ? OR owner_id=?)",
            (owner_id, expires_at.isoformat(), now, run_id, expected_version, now, owner_id),
        )
        if cursor.rowcount != 1:
            raise OptimisticLockError("run lease claim conflict")
        return self.get(run_id)  # type: ignore[return-value]

    def renew_lease(
        self, run_id: str, owner_id: str, expires_at: datetime, expected_version: int
    ) -> Run:
        now = datetime.now(timezone.utc).isoformat()
        cursor = self.connection.execute(
            "UPDATE runs SET lease_expires_at=?,version=version+1,updated_at=? "
            "WHERE id=? AND owner_id=? AND version=?",
            (expires_at.isoformat(), now, run_id, owner_id, expected_version),
        )
        if cursor.rowcount != 1:
            raise OptimisticLockError("run lease renewal conflict")
        return self.get(run_id)  # type: ignore[return-value]


class SQLiteTaskRepository:
    _JSON = {"additional_info_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def create(self, task: DurableTask) -> None:
        _insert(self.connection, "durable_tasks", _values(task, self._JSON))

    def get(self, run_id: str, task_id: str) -> Optional[DurableTask]:
        row = self.connection.execute(
            "SELECT * FROM durable_tasks WHERE run_id=? AND id=?", (run_id, task_id)
        ).fetchone()
        return None if row is None else _model(DurableTask, row, json_fields=self._JSON)

    def update(self, task: DurableTask, expected_version: int) -> None:
        data = _values(task, self._JSON)
        data.pop("id")
        data.pop("run_id")
        _replace_with_cas(
            self.connection,
            "durable_tasks",
            data,
            "run_id=? AND id=? AND version=?",
            (task.run_id, task.id, expected_version),
        )

    def delete(self, run_id: str, task_id: str) -> None:
        self.connection.execute(
            "DELETE FROM durable_tasks WHERE run_id=? AND id=?", (run_id, task_id)
        )

    def upsert_graph(
        self, tasks: list[DurableTask], dependencies: list[TaskDependency]
    ) -> None:
        for task in tasks:
            data = _values(task, self._JSON)
            columns = ",".join(data)
            placeholders = ",".join("?" for _ in data)
            updates = ",".join(
                f"{column}=excluded.{column}" for column in data if column not in {"id", "run_id"}
            )
            self.connection.execute(
                f"INSERT INTO durable_tasks ({columns}) VALUES ({placeholders}) "
                f"ON CONFLICT(run_id,id) DO UPDATE SET {updates}",
                tuple(data.values()),
            )
        for dependency in dependencies:
            _insert(self.connection, "task_dependencies", _values(dependency))

    def list_by_run(self, run_id: str) -> list[DurableTask]:
        rows = self.connection.execute(
            "SELECT * FROM durable_tasks WHERE run_id=? ORDER BY position,created_at", (run_id,)
        ).fetchall()
        return [_model(DurableTask, row, json_fields=self._JSON) for row in rows]

    def list_ready(self, run_id: str) -> list[DurableTask]:
        rows = self.connection.execute(
            "SELECT * FROM durable_tasks WHERE run_id=? AND status=? ORDER BY position",
            (run_id, TaskStatus.READY.value),
        ).fetchall()
        return [_model(DurableTask, row, json_fields=self._JSON) for row in rows]

    def list_dependencies(self, run_id: str) -> list[TaskDependency]:
        rows = self.connection.execute(
            "SELECT * FROM task_dependencies WHERE run_id=? "
            "ORDER BY task_id,depends_on_task_id",
            (run_id,),
        ).fetchall()
        return [_model(TaskDependency, row) for row in rows]

    def list_all(self) -> list[DurableTask]:
        rows = self.connection.execute(
            "SELECT * FROM durable_tasks ORDER BY run_id,created_at,id"
        ).fetchall()
        return [_model(DurableTask, row, json_fields=self._JSON) for row in rows]


class SQLiteAttemptRepository:
    _JSON = {"input_json", "token_usage_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def create(self, attempt: TaskAttempt) -> None:
        _insert(self.connection, "task_attempts", _values(attempt, self._JSON))

    def get(self, attempt_id: str) -> Optional[TaskAttempt]:
        row = self.connection.execute(
            "SELECT * FROM task_attempts WHERE id=?", (attempt_id,)
        ).fetchone()
        return None if row is None else _model(TaskAttempt, row, json_fields=self._JSON)

    def update(self, attempt: TaskAttempt, expected_status: str | None = None) -> None:
        data = _values(attempt, self._JSON)
        data.pop("id")
        where = "id=?" + (" AND status=?" if expected_status is not None else "")
        values = (attempt.id,) + ((expected_status,) if expected_status is not None else ())
        _replace_with_cas(self.connection, "task_attempts", data, where, values)

    def delete(self, attempt_id: str) -> None:
        self.connection.execute("DELETE FROM task_attempts WHERE id=?", (attempt_id,))

    def list_by_task(self, task_id: str) -> list[TaskAttempt]:
        rows = self.connection.execute(
            "SELECT * FROM task_attempts WHERE task_id=? ORDER BY attempt_no", (task_id,)
        ).fetchall()
        return [_model(TaskAttempt, row, json_fields=self._JSON) for row in rows]

    def list_terminal(self) -> list[TaskAttempt]:
        rows = self.connection.execute(
            "SELECT * FROM task_attempts WHERE status IN "
            "('SUCCEEDED','FAILED','CANCELLED','UNKNOWN') "
            "ORDER BY run_id,task_id,attempt_no"
        ).fetchall()
        return [_model(TaskAttempt, row, json_fields=self._JSON) for row in rows]


class SQLiteEventRepository:
    _JSON = {"payload_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def append(self, event: ExecutionEvent) -> ExecutionEvent:
        data = _values(event, self._JSON)
        if data["id"] is None:
            data.pop("id")
        columns = ",".join(data)
        placeholders = ",".join("?" for _ in data)
        cursor = self.connection.execute(
            f"INSERT INTO execution_events ({columns}) VALUES ({placeholders})",
            tuple(data.values()),
        )
        return event.model_copy(update={"id": cursor.lastrowid})

    def get(self, event_id: str) -> Optional[ExecutionEvent]:
        row = self.connection.execute(
            "SELECT * FROM execution_events WHERE event_id=?", (event_id,)
        ).fetchone()
        return None if row is None else _model(ExecutionEvent, row, json_fields=self._JSON)

    def list_after(self, run_id: str, after_id: int = 0) -> list[ExecutionEvent]:
        rows = self.connection.execute(
            "SELECT * FROM execution_events WHERE run_id=? AND id>? ORDER BY id",
            (run_id, after_id),
        ).fetchall()
        return [_model(ExecutionEvent, row, json_fields=self._JSON) for row in rows]

    def max_id(self) -> int:
        return self.connection.execute(
            "SELECT COALESCE(MAX(id),0) FROM execution_events"
        ).fetchone()[0]

    def list_through(
        self, through_id: int, after_id: int = 0
    ) -> list[ExecutionEvent]:
        rows = self.connection.execute(
            "SELECT * FROM execution_events WHERE id>? AND id<=? ORDER BY id",
            (after_id, through_id),
        ).fetchall()
        return [_model(ExecutionEvent, row, json_fields=self._JSON) for row in rows]


class SQLiteCheckpointRepository:
    _JSON = {"payload_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def save(self, checkpoint: Checkpoint) -> None:
        _insert(self.connection, "checkpoints", _values(checkpoint, self._JSON))

    def get(self, checkpoint_id: str) -> Optional[Checkpoint]:
        row = self.connection.execute(
            "SELECT * FROM checkpoints WHERE id=?", (checkpoint_id,)
        ).fetchone()
        return None if row is None else _model(Checkpoint, row, json_fields=self._JSON)

    def get_latest_valid(self, run_id: str) -> Optional[Checkpoint]:
        row = self.connection.execute(
            "SELECT * FROM checkpoints WHERE run_id=? AND is_valid=1 "
            "ORDER BY sequence_no DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        return None if row is None else _model(Checkpoint, row, json_fields=self._JSON)


class SQLiteToolExecutionRepository:
    _JSON = {"args_json", "result_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def plan(self, execution: ToolExecution) -> None:
        _insert(self.connection, "tool_executions", _values(execution, self._JSON))

    def get(self, execution_id: str) -> Optional[ToolExecution]:
        row = self.connection.execute(
            "SELECT * FROM tool_executions WHERE id=?", (execution_id,)
        ).fetchone()
        return None if row is None else _model(ToolExecution, row, json_fields=self._JSON)

    def update(self, execution: ToolExecution, expected_status: str | None = None) -> None:
        data = _values(execution, self._JSON)
        data.pop("id")
        where = "id=?" + (" AND status=?" if expected_status is not None else "")
        values = (execution.id,) + ((expected_status,) if expected_status is not None else ())
        _replace_with_cas(self.connection, "tool_executions", data, where, values)

    def delete(self, execution_id: str) -> None:
        self.connection.execute("DELETE FROM tool_executions WHERE id=?", (execution_id,))

    def find_by_key(
        self, run_id: str, tool_name: str, idempotency_key: str
    ) -> Optional[ToolExecution]:
        row = self.connection.execute(
            "SELECT * FROM tool_executions WHERE run_id=? AND tool_name=? "
            "AND idempotency_key=?",
            (run_id, tool_name, idempotency_key),
        ).fetchone()
        return None if row is None else _model(ToolExecution, row, json_fields=self._JSON)


class SQLiteWorkerRepository:
    _SPEC_JSON = {
        "capabilities", "supported_task_types", "tools", "model", "cost",
        "concurrency", "permissions", "cold_start_prior",
    }
    _SPEC_RENAMES = {
        "capabilities_json": "capabilities",
        "supported_task_types_json": "supported_task_types",
        "tools_json": "tools",
        "model_json": "model",
        "cost_json": "cost",
        "concurrency_json": "concurrency",
        "permissions_json": "permissions",
        "cold_start_prior_json": "cold_start_prior",
    }

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def _spec_values(self, spec: WorkerSpec) -> dict[str, Any]:
        data = spec.model_dump(mode="json")
        for field in self._SPEC_JSON:
            data[f"{field}_json"] = _json_dump(data.pop(field))
        return data

    def register(
        self,
        spec: WorkerSpec,
        *,
        config_source: str = "legacy",
        metadata_json: dict[str, Any] | None = None,
    ) -> None:
        _insert(self.connection, "worker_specs", self._spec_values(spec))
        self.connection.execute(
            "INSERT OR IGNORE INTO registry_workers "
            "(worker_id,current_spec_version,status,config_source,metadata_json,"
            "version,capacity_version,created_at,updated_at) "
            "VALUES (?,?,?,?,?,0,0,?,?)",
            (
                spec.id,
                spec.version,
                "ACTIVE",
                config_source,
                _json_dump(metadata_json or {}),
                spec.created_at.isoformat(),
                spec.updated_at.isoformat(),
            ),
        )

    def get_spec(self, spec_id: str, version: int) -> Optional[WorkerSpec]:
        row = self.connection.execute(
            "SELECT * FROM worker_specs WHERE id=? AND version=?", (spec_id, version)
        ).fetchone()
        return None if row is None else _model(
            WorkerSpec,
            row,
            json_fields=self._SPEC_JSON,
            renames=self._SPEC_RENAMES,
        )

    def list_specs(self, spec_id: str) -> list[WorkerSpec]:
        rows = self.connection.execute(
            "SELECT * FROM worker_specs WHERE id=? ORDER BY version", (spec_id,)
        ).fetchall()
        return [
            _model(
                WorkerSpec,
                row,
                json_fields=self._SPEC_JSON,
                renames=self._SPEC_RENAMES,
            )
            for row in rows
        ]

    def add_to_run(self, worker: RunWorker) -> None:
        _insert(self.connection, "run_workers", _values(worker))

    def get_run_worker(self, worker_id: str) -> Optional[RunWorker]:
        row = self.connection.execute(
            "SELECT * FROM run_workers WHERE id=?", (worker_id,)
        ).fetchone()
        return None if row is None else _model(RunWorker, row)

    def list_run_workers(self) -> list[RunWorker]:
        rows = self.connection.execute(
            "SELECT * FROM run_workers ORDER BY run_id,created_at,id"
        ).fetchall()
        return [_model(RunWorker, row) for row in rows]

    def update_run_worker(self, worker: RunWorker, expected_version: int) -> None:
        data = _values(worker)
        data.pop("id")
        _replace_with_cas(
            self.connection,
            "run_workers",
            data,
            "id=? AND version=?",
            (worker.id, expected_version),
        )

    def update_metrics(self, metrics: WorkerMetrics) -> None:
        data = _values(metrics)
        columns = ",".join(data)
        placeholders = ",".join("?" for _ in data)
        updates = ",".join(
            f"{column}=excluded.{column}"
            for column in data
            if column not in {"id", "worker_spec_id", "worker_spec_version", "task_type"}
        )
        self.connection.execute(
            f"INSERT INTO worker_metrics ({columns}) VALUES ({placeholders}) "
            f"ON CONFLICT(worker_spec_id,worker_spec_version,task_type) DO UPDATE SET {updates}",
            tuple(data.values()),
        )

    def get_metrics(
        self, spec_id: str, version: int, task_type: str
    ) -> Optional[WorkerMetrics]:
        row = self.connection.execute(
            "SELECT * FROM worker_metrics WHERE worker_spec_id=? "
            "AND worker_spec_version=? AND task_type=?",
            (spec_id, version, task_type),
        ).fetchone()
        return None if row is None else _model(WorkerMetrics, row)


class SQLiteRegistryRepository:
    _WORKER_JSON = {"metadata_json"}
    _EVENT_JSON = {"payload_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def get_worker(self, worker_id: str) -> Optional[RegistryWorker]:
        row = self.connection.execute(
            "SELECT * FROM registry_workers WHERE worker_id=?", (worker_id,)
        ).fetchone()
        return None if row is None else _model(
            RegistryWorker, row, json_fields=self._WORKER_JSON
        )

    def active_run_worker(
        self, run_id: str, runtime_worker_id: str
    ) -> Optional[RunWorker]:
        row = self.connection.execute(
            "SELECT rw.* FROM run_workers rw "
            "JOIN worker_specs ws ON ws.id=rw.worker_spec_id "
            "AND ws.version=rw.worker_spec_version "
            "JOIN registry_workers reg ON reg.worker_id=rw.worker_spec_id "
            "WHERE rw.run_id=? AND rw.runtime_worker_id=? "
            "AND rw.status='ACTIVE' AND ws.enabled=1 AND reg.status='ACTIVE'",
            (run_id, runtime_worker_id),
        ).fetchone()
        return None if row is None else _model(RunWorker, row)

    def list_workers(self, status: str | None = None) -> list[RegistryWorker]:
        if status is None:
            rows = self.connection.execute(
                "SELECT * FROM registry_workers ORDER BY created_at,worker_id"
            ).fetchall()
        else:
            rows = self.connection.execute(
                "SELECT * FROM registry_workers WHERE status=? "
                "ORDER BY created_at,worker_id",
                (status,),
            ).fetchall()
        return [
            _model(RegistryWorker, row, json_fields=self._WORKER_JSON)
            for row in rows
        ]

    def update_worker(
        self, worker: RegistryWorker, expected_version: int
    ) -> None:
        data = _values(worker, self._WORKER_JSON)
        data.pop("worker_id")
        _replace_with_cas(
            self.connection,
            "registry_workers",
            data,
            "worker_id=? AND version=?",
            (worker.worker_id, expected_version),
        )

    def advance_capacity_version(
        self, worker_id: str, expected_version: int
    ) -> int:
        cursor = self.connection.execute(
            "UPDATE registry_workers SET capacity_version=capacity_version+1 "
            "WHERE worker_id=? AND capacity_version=?",
            (worker_id, expected_version),
        )
        if cursor.rowcount != 1:
            raise OptimisticLockError(
                f"concurrent capacity update for worker {worker_id}"
            )
        return expected_version + 1

    def save_tag(self, tag: CapabilityTag) -> CapabilityTag:
        row = self.connection.execute(
            "SELECT * FROM capability_tags WHERE tag=?", (tag.tag,)
        ).fetchone()
        if row is not None:
            existing = _model(CapabilityTag, row)
            if existing.model_dump(exclude={"created_at"}) != tag.model_dump(
                exclude={"created_at"}
            ):
                raise ImmutableRecordConflictError(
                    f"capability tag {tag.tag} has another definition"
                )
            return existing
        _insert(self.connection, "capability_tags", _values(tag))
        return tag

    def get_tag(self, tag: str) -> Optional[CapabilityTag]:
        row = self.connection.execute(
            "SELECT * FROM capability_tags WHERE tag=?", (tag,)
        ).fetchone()
        return None if row is None else _model(CapabilityTag, row)

    def list_tags(self) -> list[CapabilityTag]:
        rows = self.connection.execute(
            "SELECT * FROM capability_tags ORDER BY category,tag"
        ).fetchall()
        return [_model(CapabilityTag, row) for row in rows]

    def create_reservation(self, reservation: CapacityReservation) -> None:
        _insert(
            self.connection,
            "worker_capacity_reservations",
            _values(reservation),
        )

    def get_reservation(
        self, reservation_id: str
    ) -> Optional[CapacityReservation]:
        row = self.connection.execute(
            "SELECT * FROM worker_capacity_reservations WHERE id=?",
            (reservation_id,),
        ).fetchone()
        return None if row is None else _model(CapacityReservation, row)

    def update_reservation(self, reservation: CapacityReservation) -> None:
        data = _values(reservation)
        data.pop("id")
        _replace_with_cas(
            self.connection,
            "worker_capacity_reservations",
            data,
            "id=? AND status='RESERVED'",
            (reservation.id,),
        )

    def active_attempt_count(self, worker_id: str) -> int:
        return self.connection.execute(
            "SELECT COUNT(*) FROM task_attempts ta "
            "JOIN run_workers rw ON rw.id=ta.worker_id "
            "WHERE rw.worker_spec_id=? AND ta.status IN "
            "('DISPATCH_READY','RUNNING','UNKNOWN')",
            (worker_id,),
        ).fetchone()[0]

    def active_task_count(self, worker_id: str) -> int:
        return self.connection.execute(
            "SELECT COUNT(DISTINCT ta.task_id) FROM task_attempts ta "
            "JOIN run_workers rw ON rw.id=ta.worker_id "
            "WHERE rw.worker_spec_id=? AND ta.status IN "
            "('DISPATCH_READY','RUNNING','UNKNOWN')",
            (worker_id,),
        ).fetchone()[0]

    def reserved_capacity(self, worker_id: str) -> int:
        return self.connection.execute(
            "SELECT COUNT(*) FROM worker_capacity_reservations r "
            "WHERE r.worker_id=? AND r.status='RESERVED' "
            "AND (r.attempt_id IS NULL OR NOT EXISTS "
            "(SELECT 1 FROM task_attempts ta WHERE ta.id=r.attempt_id))",
            (worker_id,),
        ).fetchone()[0]

    def pending_approval_count(self, worker_id: str) -> int:
        return self.connection.execute(
            "SELECT COUNT(DISTINCT a.id) FROM approvals a "
            "JOIN task_attempts ta ON ta.task_id=a.task_id "
            "JOIN run_workers rw ON rw.id=ta.worker_id "
            "WHERE rw.worker_spec_id=? AND a.status='PENDING'",
            (worker_id,),
        ).fetchone()[0]

    def save_drain(self, drain: WorkerDrain) -> None:
        _insert(self.connection, "worker_drains", _values(drain))

    def get_drain(self, drain_id: str) -> Optional[WorkerDrain]:
        row = self.connection.execute(
            "SELECT * FROM worker_drains WHERE id=?", (drain_id,)
        ).fetchone()
        return None if row is None else _model(WorkerDrain, row)

    def get_drain_by_command(self, command_id: str) -> Optional[WorkerDrain]:
        row = self.connection.execute(
            "SELECT * FROM worker_drains WHERE command_id=?", (command_id,)
        ).fetchone()
        return None if row is None else _model(WorkerDrain, row)

    def get_active_drain(self, worker_id: str) -> Optional[WorkerDrain]:
        row = self.connection.execute(
            "SELECT * FROM worker_drains WHERE worker_id=? "
            "AND status='DRAINING' ORDER BY created_at DESC LIMIT 1",
            (worker_id,),
        ).fetchone()
        return None if row is None else _model(WorkerDrain, row)

    def list_active_drains(self) -> list[WorkerDrain]:
        rows = self.connection.execute(
            "SELECT * FROM worker_drains WHERE status='DRAINING' "
            "ORDER BY created_at,id"
        ).fetchall()
        return [_model(WorkerDrain, row) for row in rows]

    def update_drain(self, drain: WorkerDrain, expected_version: int) -> None:
        data = _values(drain)
        data.pop("id")
        _replace_with_cas(
            self.connection,
            "worker_drains",
            data,
            "id=? AND version=?",
            (drain.id, expected_version),
        )

    def append_event(self, event: RegistryEvent) -> RegistryEvent:
        data = _values(event, self._EVENT_JSON)
        if data["id"] is None:
            data.pop("id")
        columns = ",".join(data)
        placeholders = ",".join("?" for _ in data)
        cursor = self.connection.execute(
            f"INSERT INTO worker_registry_events ({columns}) "
            f"VALUES ({placeholders})",
            tuple(data.values()),
        )
        return event.model_copy(update={"id": cursor.lastrowid})

    def list_events(self, worker_id: str) -> list[RegistryEvent]:
        rows = self.connection.execute(
            "SELECT * FROM worker_registry_events WHERE worker_id=? ORDER BY id",
            (worker_id,),
        ).fetchall()
        return [
            _model(RegistryEvent, row, json_fields=self._EVENT_JSON)
            for row in rows
        ]

    def max_event_id(self) -> int:
        return self.connection.execute(
            "SELECT COALESCE(MAX(id),0) FROM worker_registry_events"
        ).fetchone()[0]


class SQLiteAdaptiveRepository:
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def save_policy(self, policy: PlanningPolicyVersion) -> PlanningPolicyVersion:
        existing = self.get_policy(policy.policy_id, policy.version)
        if existing is not None:
            if existing.model_dump(exclude={"created_at"}) != policy.model_dump(
                exclude={"created_at"}
            ):
                raise ImmutableRecordConflictError(
                    "planning policy version already has another payload"
                )
            return existing
        self.connection.execute(
            "INSERT INTO planning_policy_versions "
            "(policy_id,version,algorithm,parameters_json,policy_hash,created_at) "
            "VALUES (?,?,?,?,?,?)",
            (
                policy.policy_id, policy.version, policy.algorithm,
                _json_dump(policy.parameters), policy.policy_hash,
                policy.created_at.isoformat(),
            ),
        )
        return policy

    def get_policy(
        self, policy_id: str, version: int
    ) -> Optional[PlanningPolicyVersion]:
        row = self.connection.execute(
            "SELECT * FROM planning_policy_versions WHERE policy_id=? AND version=?",
            (policy_id, version),
        ).fetchone()
        if row is None:
            return None
        return PlanningPolicyVersion(
            policy_id=row["policy_id"], version=row["version"],
            algorithm=row["algorithm"],
            parameters=json.loads(row["parameters_json"]),
            policy_hash=row["policy_hash"], created_at=row["created_at"],
        )

    def next_requirement_version(self, run_id: str, task_id: str) -> int:
        return self.connection.execute(
            "SELECT COALESCE(MAX(version),0)+1 FROM task_requirements_versions "
            "WHERE run_id=? AND task_id=?", (run_id, task_id)
        ).fetchone()[0]

    def save_requirements(self, value: TaskRequirements) -> TaskRequirements:
        row = self.connection.execute(
            "SELECT payload_json FROM task_requirements_versions "
            "WHERE run_id=? AND task_id=? AND input_hash=?",
            (value.run_id, value.task_id, value.input_hash),
        ).fetchone()
        if row is not None:
            return TaskRequirements.model_validate_json(row["payload_json"])
        self.connection.execute(
            "INSERT INTO task_requirements_versions "
            "(id,run_id,task_id,version,task_version,input_hash,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (value.id, value.run_id, value.task_id, value.version,
             value.task_version, value.input_hash, value.model_dump_json(),
             value.created_at.isoformat()),
        )
        return value

    def get_requirements(self, value_id: str) -> Optional[TaskRequirements]:
        row = self.connection.execute(
            "SELECT payload_json FROM task_requirements_versions WHERE id=?",
            (value_id,),
        ).fetchone()
        return None if row is None else TaskRequirements.model_validate_json(
            row["payload_json"]
        )

    def list_requirements(self, run_id: str, task_id: str) -> list[TaskRequirements]:
        rows = self.connection.execute(
            "SELECT payload_json FROM task_requirements_versions "
            "WHERE run_id=? AND task_id=? ORDER BY version", (run_id, task_id)
        ).fetchall()
        return [TaskRequirements.model_validate_json(row["payload_json"]) for row in rows]

    def next_plan_version(self, run_id: str, task_id: str) -> int:
        return self.connection.execute(
            "SELECT COALESCE(MAX(plan_version),0)+1 FROM adaptive_workforce_plans "
            "WHERE run_id=? AND task_id=?", (run_id, task_id)
        ).fetchone()[0]

    def save_plan(self, plan: AdaptiveWorkforcePlan) -> AdaptiveWorkforcePlan:
        row = self.connection.execute(
            "SELECT payload_json FROM adaptive_workforce_plans "
            "WHERE run_id=? AND task_id=? AND input_hash=?",
            (plan.run_id, plan.task_id, plan.input_hash),
        ).fetchone()
        if row is not None:
            return AdaptiveWorkforcePlan.model_validate_json(row["payload_json"])
        self.connection.execute(
            "INSERT INTO adaptive_workforce_plans "
            "(id,run_id,task_id,plan_version,requirement_id,planning_policy_id,"
            "planning_policy_version,previous_plan_id,trigger_reason,status,input_hash,"
            "registry_watermark,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (plan.id, plan.run_id, plan.task_id, plan.plan_version,
             plan.requirement_id, plan.planning_policy_id,
             plan.planning_policy_version, plan.previous_plan_id,
             plan.trigger_reason, plan.status.value, plan.input_hash,
             plan.registry_watermark, plan.model_dump_json(),
             plan.created_at.isoformat()),
        )
        return plan

    def get_plan(self, plan_id: str) -> Optional[AdaptiveWorkforcePlan]:
        row = self.connection.execute(
            "SELECT payload_json FROM adaptive_workforce_plans WHERE id=?", (plan_id,)
        ).fetchone()
        return None if row is None else AdaptiveWorkforcePlan.model_validate_json(
            row["payload_json"]
        )

    def latest_plan(self, run_id: str, task_id: str) -> Optional[AdaptiveWorkforcePlan]:
        row = self.connection.execute(
            "SELECT payload_json FROM adaptive_workforce_plans "
            "WHERE run_id=? AND task_id=? ORDER BY plan_version DESC LIMIT 1",
            (run_id, task_id),
        ).fetchone()
        return None if row is None else AdaptiveWorkforcePlan.model_validate_json(
            row["payload_json"]
        )

    def list_plans(self, run_id: str, task_id: str) -> list[AdaptiveWorkforcePlan]:
        rows = self.connection.execute(
            "SELECT payload_json FROM adaptive_workforce_plans "
            "WHERE run_id=? AND task_id=? ORDER BY plan_version", (run_id, task_id)
        ).fetchall()
        return [AdaptiveWorkforcePlan.model_validate_json(row["payload_json"]) for row in rows]

    def save_replanning_event(self, event: ReplanningEvent) -> ReplanningEvent:
        self.connection.execute(
            "INSERT INTO adaptive_replanning_events "
            "(id,run_id,task_id,previous_plan_id,new_plan_id,trigger_reason,"
            "affected_task_ids_json,diff_json,created_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (event.id, event.run_id, event.task_id, event.previous_plan_id,
             event.new_plan_id, event.trigger_reason,
             _json_dump(event.affected_task_ids), _json_dump(event.diff),
             event.created_at.isoformat()),
        )
        return event

    def list_replanning_events(
        self, run_id: str, task_id: str
    ) -> list[ReplanningEvent]:
        rows = self.connection.execute(
            "SELECT * FROM adaptive_replanning_events "
            "WHERE run_id=? AND task_id=? ORDER BY created_at,id",
            (run_id, task_id),
        ).fetchall()
        return [
            ReplanningEvent(
                id=row["id"],
                run_id=row["run_id"],
                task_id=row["task_id"],
                previous_plan_id=row["previous_plan_id"],
                new_plan_id=row["new_plan_id"],
                trigger_reason=row["trigger_reason"],
                affected_task_ids=tuple(json.loads(row["affected_task_ids_json"])),
                diff=json.loads(row["diff_json"]),
                created_at=row["created_at"],
            )
            for row in rows
        ]


class SQLiteAssignmentRepository:
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def save_policy(self, policy: RankingPolicyVersion) -> RankingPolicyVersion:
        existing = self.get_policy(policy.policy_id, policy.version)
        if existing is not None:
            if existing.model_dump(exclude={"created_at"}) != policy.model_dump(
                exclude={"created_at"}
            ):
                raise ImmutableRecordConflictError(
                    "ranking policy version already has another payload"
                )
            return existing
        self.connection.execute(
            "INSERT INTO ranking_policy_versions "
            "(policy_id,version,algorithm,policy_hash,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?)",
            (
                policy.policy_id,
                policy.version,
                policy.algorithm,
                policy.policy_hash,
                policy.model_dump_json(),
                policy.created_at.isoformat(),
            ),
        )
        return policy

    def get_policy(
        self, policy_id: str, version: int
    ) -> Optional[RankingPolicyVersion]:
        row = self.connection.execute(
            "SELECT payload_json FROM ranking_policy_versions "
            "WHERE policy_id=? AND version=?",
            (policy_id, version),
        ).fetchone()
        return None if row is None else RankingPolicyVersion.model_validate_json(
            row["payload_json"]
        )

    def save_candidate_set(
        self, value: CandidateSet, candidates: tuple[Candidate, ...]
    ) -> CandidateSet:
        row = self.connection.execute(
            "SELECT payload_json FROM candidate_sets WHERE run_id=? AND task_id=? "
            "AND input_hash=?",
            (value.run_id, value.task_id, value.input_hash),
        ).fetchone()
        if row is not None:
            return CandidateSet.model_validate_json(row["payload_json"])
        if set(value.candidate_ids) != {item.candidate_id for item in candidates}:
            raise ValueError("candidate set IDs do not match candidate payloads")
        self.connection.execute(
            "INSERT INTO candidate_sets "
            "(candidate_set_id,run_id,task_id,plan_id,plan_version,"
            "ranking_policy_id,ranking_policy_version,status,input_hash,expires_at,"
            "payload_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                value.candidate_set_id,
                value.run_id,
                value.task_id,
                value.plan_id,
                value.plan_version,
                value.ranking_policy_id,
                value.ranking_policy_version,
                value.status.value,
                value.input_hash,
                value.expires_at.isoformat(),
                value.model_dump_json(),
                value.created_at.isoformat(),
            ),
        )
        for candidate in candidates:
            self.connection.execute(
                "INSERT INTO assignment_candidates "
                "(candidate_id,candidate_set_id,worker_id,worker_spec_id,"
                "worker_spec_version,run_worker_id,runtime_worker_id,eligibility,"
                "rank,ranking_score,payload_json,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    candidate.candidate_id,
                    candidate.candidate_set_id,
                    candidate.worker_id,
                    candidate.worker_spec_id,
                    candidate.worker_spec_version,
                    candidate.run_worker_id,
                    candidate.runtime_worker_id,
                    int(candidate.eligibility),
                    candidate.rank,
                    candidate.ranking_score,
                    candidate.model_dump_json(),
                    candidate.created_at.isoformat(),
                ),
            )
        return value

    def get_candidate_set(self, value_id: str) -> Optional[CandidateSet]:
        row = self.connection.execute(
            "SELECT payload_json FROM candidate_sets WHERE candidate_set_id=?",
            (value_id,),
        ).fetchone()
        return None if row is None else CandidateSet.model_validate_json(
            row["payload_json"]
        )

    def latest_candidate_set(
        self, run_id: str, task_id: str
    ) -> Optional[CandidateSet]:
        row = self.connection.execute(
            "SELECT payload_json FROM candidate_sets WHERE run_id=? AND task_id=? "
            "ORDER BY created_at DESC,candidate_set_id DESC LIMIT 1",
            (run_id, task_id),
        ).fetchone()
        return None if row is None else CandidateSet.model_validate_json(
            row["payload_json"]
        )

    def list_candidate_sets(self, run_id: str, task_id: str) -> list[CandidateSet]:
        rows = self.connection.execute(
            "SELECT payload_json FROM candidate_sets WHERE run_id=? AND task_id=? "
            "ORDER BY created_at,candidate_set_id",
            (run_id, task_id),
        ).fetchall()
        return [CandidateSet.model_validate_json(row["payload_json"]) for row in rows]

    def get_candidate(self, candidate_id: str) -> Optional[Candidate]:
        row = self.connection.execute(
            "SELECT payload_json FROM assignment_candidates WHERE candidate_id=?",
            (candidate_id,),
        ).fetchone()
        return None if row is None else Candidate.model_validate_json(
            row["payload_json"]
        )

    def list_candidates(self, candidate_set_id: str) -> list[Candidate]:
        rows = self.connection.execute(
            "SELECT payload_json FROM assignment_candidates "
            "WHERE candidate_set_id=? ORDER BY eligibility DESC,rank,candidate_id",
            (candidate_set_id,),
        ).fetchall()
        return [Candidate.model_validate_json(row["payload_json"]) for row in rows]

    def save_authorization(
        self, value: CandidateAuthorization
    ) -> CandidateAuthorization:
        existing = self.get_authorization_by_command(value.command_id)
        if existing is not None:
            if existing.model_dump(exclude={"created_at"}) != value.model_dump(
                exclude={"created_at"}
            ):
                raise ImmutableRecordConflictError(
                    "authorization command already has another payload"
                )
            return existing
        self.connection.execute(
            "INSERT INTO candidate_authorizations "
            "(authorization_id,candidate_id,candidate_set_id,worker_id,task_id,"
            "run_id,plan_id,plan_version,command_id,status,expires_at,"
            "consumed_attempt_id,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                value.authorization_id,
                value.candidate_id,
                value.candidate_set_id,
                value.worker_id,
                value.task_id,
                value.run_id,
                value.plan_id,
                value.plan_version,
                value.command_id,
                value.status.value,
                value.expires_at.isoformat(),
                value.consumed_attempt_id,
                value.model_dump_json(),
                value.created_at.isoformat(),
            ),
        )
        return value

    def get_authorization(
        self, authorization_id: str
    ) -> Optional[CandidateAuthorization]:
        row = self.connection.execute(
            "SELECT payload_json FROM candidate_authorizations "
            "WHERE authorization_id=?",
            (authorization_id,),
        ).fetchone()
        return None if row is None else CandidateAuthorization.model_validate_json(
            row["payload_json"]
        )

    def get_authorization_by_command(
        self, command_id: str
    ) -> Optional[CandidateAuthorization]:
        row = self.connection.execute(
            "SELECT payload_json FROM candidate_authorizations WHERE command_id=?",
            (command_id,),
        ).fetchone()
        return None if row is None else CandidateAuthorization.model_validate_json(
            row["payload_json"]
        )

    def update_authorization(
        self, value: CandidateAuthorization, expected_status: str
    ) -> None:
        cursor = self.connection.execute(
            "UPDATE candidate_authorizations SET status=?,consumed_attempt_id=?,"
            "payload_json=? WHERE authorization_id=? AND status=?",
            (
                value.status.value,
                value.consumed_attempt_id,
                value.model_dump_json(),
                value.authorization_id,
                expected_status,
            ),
        )
        if cursor.rowcount != 1:
            raise OptimisticLockError("authorization status changed concurrently")

    def save_assignment(self, value: AssignmentRecord) -> AssignmentRecord:
        existing = self.get_assignment_by_attempt(value.attempt_id)
        if existing is not None:
            if existing != value:
                raise ImmutableRecordConflictError(
                    "attempt already has another assignment"
                )
            return existing
        self.connection.execute(
            "INSERT INTO assignment_records "
            "(assignment_id,run_id,task_id,attempt_id,worker_id,run_worker_id,"
            "candidate_set_id,candidate_id,authorization_id,plan_id,"
            "previous_assignment_id,reassignment_reason,status,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                value.assignment_id,
                value.run_id,
                value.task_id,
                value.attempt_id,
                value.worker_id,
                value.run_worker_id,
                value.candidate_set_id,
                value.candidate_id,
                value.authorization_id,
                value.plan_id,
                value.previous_assignment_id,
                value.reassignment_reason,
                value.status.value,
                value.model_dump_json(),
                value.created_at.isoformat(),
            ),
        )
        return value

    def get_assignment(self, assignment_id: str) -> Optional[AssignmentRecord]:
        row = self.connection.execute(
            "SELECT payload_json FROM assignment_records WHERE assignment_id=?",
            (assignment_id,),
        ).fetchone()
        return None if row is None else AssignmentRecord.model_validate_json(
            row["payload_json"]
        )

    def get_assignment_by_attempt(
        self, attempt_id: str
    ) -> Optional[AssignmentRecord]:
        row = self.connection.execute(
            "SELECT payload_json FROM assignment_records WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        return None if row is None else AssignmentRecord.model_validate_json(
            row["payload_json"]
        )

    def list_assignments(self, run_id: str, task_id: str) -> list[AssignmentRecord]:
        rows = self.connection.execute(
            "SELECT payload_json FROM assignment_records WHERE run_id=? AND task_id=? "
            "ORDER BY created_at,assignment_id",
            (run_id, task_id),
        ).fetchall()
        return [AssignmentRecord.model_validate_json(row["payload_json"]) for row in rows]

    def append_event(self, value: AssignmentEvent) -> AssignmentEvent:
        self.connection.execute(
            "INSERT INTO assignment_events "
            "(event_id,assignment_id,run_id,task_id,event_type,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (
                value.event_id,
                value.assignment_id,
                value.run_id,
                value.task_id,
                value.event_type,
                value.model_dump_json(),
                value.created_at.isoformat(),
            ),
        )
        return value

    def list_events(self, assignment_id: str) -> list[AssignmentEvent]:
        rows = self.connection.execute(
            "SELECT payload_json FROM assignment_events WHERE assignment_id=? "
            "ORDER BY created_at,event_id",
            (assignment_id,),
        ).fetchall()
        return [AssignmentEvent.model_validate_json(row["payload_json"]) for row in rows]


class SQLiteMetricsRepository:
    _POLICY_JSON = {"weights", "priors", "parameters"}
    _POLICY_RENAMES = {
        "weights_json": "weights",
        "priors_json": "priors",
        "parameters_json": "parameters",
    }
    _SNAPSHOT_JSON = {"raw_metrics", "normalized_metrics", "source_event_ids"}
    _SNAPSHOT_RENAMES = {
        "raw_metrics_json": "raw_metrics",
        "normalized_metrics_json": "normalized_metrics",
        "source_event_ids_json": "source_event_ids",
    }

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def _policy_values(self, policy: ScoringPolicyVersion) -> dict[str, Any]:
        data = policy.model_dump(mode="json")
        for field in self._POLICY_JSON:
            data[f"{field}_json"] = _json_dump(data.pop(field))
        return data

    def save_policy(self, policy: ScoringPolicyVersion) -> ScoringPolicyVersion:
        existing = self.get_policy(policy.policy_id, policy.version)
        if existing is not None:
            if existing.model_dump(exclude={"created_at"}) != policy.model_dump(
                exclude={"created_at"}
            ):
                raise ImmutableRecordConflictError(
                    "scoring policy version already exists with another payload"
                )
            return existing
        _insert(self.connection, "scoring_policy_versions", self._policy_values(policy))
        return policy

    def get_policy(
        self, policy_id: str, version: int
    ) -> Optional[ScoringPolicyVersion]:
        row = self.connection.execute(
            "SELECT * FROM scoring_policy_versions WHERE policy_id=? AND version=?",
            (policy_id, version),
        ).fetchone()
        return None if row is None else _model(
            ScoringPolicyVersion,
            row,
            json_fields=self._POLICY_JSON,
            renames=self._POLICY_RENAMES,
        )

    def _snapshot_values(self, snapshot: WorkerMetricsSnapshot) -> dict[str, Any]:
        data = snapshot.model_dump(mode="json")
        for field in self._SNAPSHOT_JSON:
            data[f"{field}_json"] = _json_dump(data.pop(field))
        return data

    def _snapshot_from_row(self, row: sqlite3.Row) -> WorkerMetricsSnapshot:
        return _model(
            WorkerMetricsSnapshot,
            row,
            json_fields=self._SNAPSHOT_JSON,
            renames=self._SNAPSHOT_RENAMES,
        )

    @staticmethod
    def _snapshot_payload(snapshot: WorkerMetricsSnapshot) -> dict[str, Any]:
        return snapshot.model_dump(exclude={"id", "evaluated_at"})

    def save_snapshot(self, snapshot: WorkerMetricsSnapshot) -> WorkerMetricsSnapshot:
        row = self.connection.execute(
            "SELECT * FROM worker_metrics_snapshots WHERE worker_spec_id=? "
            "AND worker_spec_version=? AND task_category=? "
            "AND scoring_policy_id=? AND scoring_policy_version=? "
            "AND metrics_spec_version=? AND metrics_watermark=?",
            (
                snapshot.worker_spec_id,
                snapshot.worker_spec_version,
                snapshot.task_category,
                snapshot.scoring_policy_id,
                snapshot.scoring_policy_version,
                snapshot.metrics_spec_version,
                snapshot.metrics_watermark,
            ),
        ).fetchone()
        if row is not None:
            existing = self._snapshot_from_row(row)
            if self._snapshot_payload(existing) != self._snapshot_payload(snapshot):
                raise ImmutableRecordConflictError(
                    "metrics snapshot key already exists with another payload"
                )
            return existing
        _insert(
            self.connection,
            "worker_metrics_snapshots",
            self._snapshot_values(snapshot),
        )
        return snapshot

    def get_latest_snapshot(
        self, spec_id: str, version: int, task_category: str
    ) -> Optional[WorkerMetricsSnapshot]:
        row = self.connection.execute(
            "SELECT * FROM worker_metrics_snapshots WHERE worker_spec_id=? "
            "AND worker_spec_version=? AND task_category=? "
            "ORDER BY metrics_watermark DESC,evaluated_at DESC LIMIT 1",
            (spec_id, version, task_category),
        ).fetchone()
        return None if row is None else self._snapshot_from_row(row)

    def list_snapshots(
        self, spec_id: str, version: int, task_category: str | None = None
    ) -> list[WorkerMetricsSnapshot]:
        parameters: tuple[Any, ...] = (spec_id, version)
        category_filter = ""
        if task_category is not None:
            category_filter = " AND task_category=?"
            parameters += (task_category,)
        rows = self.connection.execute(
            "SELECT * FROM worker_metrics_snapshots WHERE worker_spec_id=? "
            "AND worker_spec_version=?" + category_filter
            + " ORDER BY metrics_watermark,evaluated_at,id",
            parameters,
        ).fetchall()
        return [self._snapshot_from_row(row) for row in rows]


class SQLiteApprovalRepository:
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def request(self, approval: Approval) -> None:
        _insert(self.connection, "approvals", _values(approval))

    def get(self, approval_id: str) -> Optional[Approval]:
        row = self.connection.execute(
            "SELECT * FROM approvals WHERE id=?", (approval_id,)
        ).fetchone()
        return None if row is None else _model(Approval, row)

    def resolve(self, approval: Approval, expected_status: str = "PENDING") -> None:
        data = _values(approval)
        data.pop("id")
        _replace_with_cas(
            self.connection,
            "approvals",
            data,
            "id=? AND status=?",
            (approval.id, expected_status),
        )

    def list_pending(self, run_id: str) -> list[Approval]:
        rows = self.connection.execute(
            "SELECT * FROM approvals WHERE run_id=? AND status='PENDING' ORDER BY created_at",
            (run_id,),
        ).fetchall()
        return [_model(Approval, row) for row in rows]


class SQLiteArtifactRepository:
    _JSON = {"metadata_json"}

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def create(self, artifact: Artifact) -> None:
        _insert(self.connection, "artifacts", _values(artifact, self._JSON))

    def get(self, artifact_id: str) -> Optional[Artifact]:
        row = self.connection.execute(
            "SELECT * FROM artifacts WHERE id=?", (artifact_id,)
        ).fetchone()
        return None if row is None else _model(Artifact, row, json_fields=self._JSON)

    def list_by_run(self, run_id: str) -> list[Artifact]:
        rows = self.connection.execute(
            "SELECT * FROM artifacts WHERE run_id=? ORDER BY created_at", (run_id,)
        ).fetchall()
        return [_model(Artifact, row, json_fields=self._JSON) for row in rows]

    def delete(self, artifact_id: str) -> None:
        self.connection.execute("DELETE FROM artifacts WHERE id=?", (artifact_id,))
