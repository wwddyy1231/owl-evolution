"""Durable Worker Registry, lifecycle, capacity, and drain service."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid5

from owl.evolution.domain.enums import (
    AttemptStatus,
    CapacityReservationStatus,
    DrainStatus,
    RegistryWorkerStatus,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    CapabilityTag,
    CapacityReservation,
    RegistryEvent,
    RegistryWorker,
    ScoringPolicyVersion,
    WorkerCapacity,
    WorkerDrain,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.domain.transitions import transition_registry_worker_status
from owl.evolution.persistence import (
    AtomicStateCommitter,
    OptimisticLockError,
    RepositoryUnitOfWork,
    SQLiteConfig,
)

from .exceptions import (
    CapacityExhaustedError,
    DrainBlockedError,
    RegistrationConflictError,
    RegistryValidationError,
    WorkerNotFoundError,
    WorkerUnavailableError,
)
from .queries import DrainProgress
from .versioning import (
    comparable_spec,
    diff_specs,
    max_concurrency,
    normalize_capability_tag,
    normalize_spec,
    validate_safe_config,
)


class WorkerRegistry:
    def __init__(self, config: SQLiteConfig):
        self.config = config
        self.committer = AtomicStateCommitter(config)

    def register(
        self,
        spec: WorkerSpec,
        *,
        command_id: str,
        config_source: str,
        metadata: dict[str, Any] | None = None,
    ) -> RegistryWorker:
        canonical = normalize_spec(spec)
        if not config_source.strip():
            raise RegistryValidationError("config_source must not be blank")
        if canonical.version != 1:
            raise RegistryValidationError("new worker registration must start at version 1")
        metadata_json = metadata or {}
        validate_safe_config(metadata_json, "metadata")
        payload = {
            "spec": canonical.model_dump(mode="json"),
            "config_source": config_source,
            "metadata": metadata_json,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            existing = uow.registry.get_worker(canonical.id)
            if existing is not None:
                existing_spec = uow.workers.get_spec(
                    existing.worker_id, canonical.version
                )
                if (
                    existing_spec is not None
                    and comparable_spec(existing_spec) == comparable_spec(canonical)
                    and existing.config_source == config_source
                    and existing.metadata_json == metadata_json
                ):
                    return {"worker": existing.model_dump(mode="json")}
                raise RegistrationConflictError(
                    f"worker {canonical.id} is already registered"
                )
            uow.workers.register(
                canonical,
                config_source=config_source,
                metadata_json=metadata_json,
            )
            worker = self._require_worker(uow, canonical.id)
            self._save_declared_tags(uow, canonical)
            self._append_event(
                uow,
                worker.worker_id,
                command_id,
                "WORKER_REGISTERED",
                {
                    "worker_spec_version": canonical.version,
                    "status": worker.status.value,
                    "config_source": config_source,
                },
            )
            return {"worker": worker.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="REGISTER_WORKER",
            payload=payload,
            operation=operation,
        )
        return RegistryWorker.model_validate(result["worker"])

    def get(self, worker_id: str) -> RegistryWorker:
        worker = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.get_worker(worker_id),
            write=False,
        )
        if worker is None:
            raise WorkerNotFoundError(f"worker {worker_id} does not exist")
        return worker

    def list(
        self, status: RegistryWorkerStatus | None = None
    ) -> tuple[RegistryWorker, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.registry.list_workers(
                    status.value if status is not None else None
                ),
                write=False,
            )
        )

    def get_spec(self, worker_id: str, version: int | None = None) -> WorkerSpec:
        def operation(uow: RepositoryUnitOfWork):
            worker = self._require_worker(uow, worker_id)
            return uow.workers.get_spec(
                worker_id, version or worker.current_spec_version
            )

        spec = RepositoryUnitOfWork.execute(self.config, operation, write=False)
        if spec is None:
            raise WorkerNotFoundError(
                f"worker {worker_id} spec version {version} does not exist"
            )
        return spec

    def spec_history(self, worker_id: str) -> tuple[WorkerSpec, ...]:
        self.get(worker_id)
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.workers.list_specs(worker_id),
                write=False,
            )
        )

    def upgrade_spec(
        self,
        spec: WorkerSpec,
        *,
        command_id: str,
        expected_version: int,
    ) -> WorkerSpec:
        canonical = normalize_spec(spec)
        payload = {
            "spec": canonical.model_dump(mode="json"),
            "expected_version": expected_version,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            worker = self._require_worker(uow, canonical.id)
            if worker.version != expected_version:
                raise OptimisticLockError(
                    f"worker expected version {expected_version}, found {worker.version}"
                )
            current = uow.workers.get_spec(
                worker.worker_id, worker.current_spec_version
            )
            if current is None:
                raise WorkerNotFoundError("current worker spec is missing")
            if comparable_spec(current) == comparable_spec(canonical):
                return {"spec": current.model_dump(mode="json")}
            if canonical.version != current.version + 1:
                raise RegistryValidationError(
                    f"next worker spec version must be {current.version + 1}"
                )
            now = datetime.now(timezone.utc)
            next_spec = canonical.model_copy(
                update={"created_at": now, "updated_at": now}
            )
            uow.workers.register(next_spec)
            changed = worker.model_copy(
                update={
                    "current_spec_version": next_spec.version,
                    "version": worker.version + 1,
                    "updated_at": now,
                }
            )
            uow.registry.update_worker(changed, worker.version)
            self._save_declared_tags(uow, next_spec)
            self._append_event(
                uow,
                worker.worker_id,
                command_id,
                "WORKER_SPEC_UPGRADED",
                {
                    "previous_version": current.version,
                    "new_version": next_spec.version,
                    "diff": diff_specs(current, next_spec),
                },
            )
            return {"spec": next_spec.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="UPGRADE_WORKER_SPEC",
            payload=payload,
            operation=operation,
        )
        return WorkerSpec.model_validate(result["spec"])

    def spec_diff(
        self, worker_id: str, from_version: int, to_version: int
    ) -> dict[str, dict[str, Any]]:
        return diff_specs(
            self.get_spec(worker_id, from_version),
            self.get_spec(worker_id, to_version),
        )

    def add_capability(
        self,
        worker_id: str,
        tag: str,
        proficiency: float,
        *,
        command_id: str,
        expected_version: int,
    ) -> WorkerSpec:
        current = self.get_spec(worker_id)
        capabilities = dict(current.capabilities)
        capabilities[normalize_capability_tag(tag)] = proficiency
        return self.upgrade_spec(
            current.model_copy(
                update={
                    "version": current.version + 1,
                    "capabilities": capabilities,
                }
            ),
            command_id=command_id,
            expected_version=expected_version,
        )

    def remove_capability(
        self,
        worker_id: str,
        tag: str,
        *,
        command_id: str,
        expected_version: int,
    ) -> WorkerSpec:
        current = self.get_spec(worker_id)
        capabilities = dict(current.capabilities)
        normalized = normalize_capability_tag(tag)
        capabilities.pop(normalized, None)
        return self.upgrade_spec(
            current.model_copy(
                update={
                    "version": current.version + 1,
                    "capabilities": capabilities,
                }
            ),
            command_id=command_id,
            expected_version=expected_version,
        )

    def define_tag(
        self,
        tag: str,
        *,
        category: str,
        description: str,
        command_id: str,
    ) -> CapabilityTag:
        definition = CapabilityTag(
            tag=normalize_capability_tag(tag),
            category=normalize_capability_tag(category),
            description=description,
        )

        def operation(uow: RepositoryUnitOfWork) -> dict:
            stored = uow.registry.save_tag(definition)
            return {"tag": stored.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="DEFINE_CAPABILITY_TAG",
            payload=definition.model_dump(mode="json", exclude={"created_at"}),
            operation=operation,
        )
        return CapabilityTag.model_validate(result["tag"])

    def list_tags(self) -> tuple[CapabilityTag, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.registry.list_tags(),
                write=False,
            )
        )

    def set_status(
        self,
        worker_id: str,
        target: RegistryWorkerStatus,
        *,
        command_id: str,
        expected_version: int,
        reason: str,
    ) -> RegistryWorker:
        if target is RegistryWorkerStatus.DRAINING:
            raise RegistryValidationError("use drain_worker to enter DRAINING")
        payload = {
            "worker_id": worker_id,
            "target": target.value,
            "expected_version": expected_version,
            "reason": reason,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            worker = self._require_worker(uow, worker_id)
            if worker.version != expected_version:
                raise OptimisticLockError(
                    f"worker expected version {expected_version}, found {worker.version}"
                )
            if worker.status is target:
                return {"worker": worker.model_dump(mode="json")}
            active = uow.registry.active_attempt_count(worker_id)
            pending = uow.registry.pending_approval_count(worker_id)
            transition_registry_worker_status(
                worker.status,
                target,
                expected_status=worker.status,
                current_version=worker.version,
                expected_version=expected_version,
                active_attempts=active + pending,
            )
            now = datetime.now(timezone.utc)
            changed = worker.model_copy(
                update={
                    "status": target,
                    "version": worker.version + 1,
                    "updated_at": now,
                    "draining_since": None,
                    "retired_at": (
                        now if target is RegistryWorkerStatus.RETIRED else None
                    ),
                }
            )
            uow.registry.update_worker(changed, worker.version)
            self._append_lifecycle_event(
                uow, worker, changed, command_id, reason
            )
            return {"worker": changed.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="SET_WORKER_STATUS",
            payload=payload,
            operation=operation,
        )
        return RegistryWorker.model_validate(result["worker"])

    def capacity(self, worker_id: str) -> WorkerCapacity:
        def operation(uow: RepositoryUnitOfWork) -> WorkerCapacity:
            worker = self._require_worker(uow, worker_id)
            spec = uow.workers.get_spec(worker_id, worker.current_spec_version)
            if spec is None:
                raise WorkerNotFoundError("current worker spec is missing")
            active = uow.registry.active_attempt_count(worker_id)
            reserved = uow.registry.reserved_capacity(worker_id)
            maximum = max_concurrency(spec)
            return WorkerCapacity(
                worker_id=worker_id,
                max_concurrency=maximum,
                current_active_attempts=active,
                reserved_capacity=reserved,
                available_capacity=max(0, maximum - active - reserved),
                capacity_version=worker.capacity_version,
            )

        return RepositoryUnitOfWork.execute(self.config, operation, write=False)

    def reserve_capacity(
        self,
        worker_id: str,
        *,
        reservation_id: str,
        command_id: str,
        expected_capacity_version: int | None = None,
        run_worker_id: str | None = None,
        attempt_id: str | None = None,
    ) -> CapacityReservation:
        payload = {
            "worker_id": worker_id,
            "reservation_id": reservation_id,
            "run_worker_id": run_worker_id,
            "attempt_id": attempt_id,
            "expected_capacity_version": expected_capacity_version,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            worker = self._require_worker(uow, worker_id)
            if worker.status is not RegistryWorkerStatus.ACTIVE:
                raise WorkerUnavailableError(
                    f"worker {worker_id} is {worker.status.value}"
                )
            if (
                expected_capacity_version is not None
                and worker.capacity_version != expected_capacity_version
            ):
                raise OptimisticLockError(
                    "worker capacity version changed concurrently"
                )
            existing = uow.registry.get_reservation(reservation_id)
            if existing is not None:
                expected = (worker_id, run_worker_id, attempt_id)
                actual = (
                    existing.worker_id,
                    existing.run_worker_id,
                    existing.attempt_id,
                )
                if actual != expected:
                    raise RegistrationConflictError(
                        "reservation id already has another payload"
                    )
                return {"reservation": existing.model_dump(mode="json")}
            if run_worker_id is not None:
                run_worker = uow.workers.get_run_worker(run_worker_id)
                if (
                    run_worker is None
                    or run_worker.worker_spec_id != worker_id
                    or run_worker.status is not WorkerStatus.ACTIVE
                ):
                    raise WorkerUnavailableError(
                        "run worker is not an active instance of registry worker"
                    )
            spec = uow.workers.get_spec(worker_id, worker.current_spec_version)
            if spec is None:
                raise WorkerNotFoundError("current worker spec is missing")
            active = uow.registry.active_attempt_count(worker_id)
            reserved = uow.registry.reserved_capacity(worker_id)
            if active + reserved >= max_concurrency(spec):
                raise CapacityExhaustedError(f"worker {worker_id} is at capacity")
            reservation = CapacityReservation(
                id=reservation_id,
                worker_id=worker_id,
                run_worker_id=run_worker_id,
                attempt_id=attempt_id,
            )
            uow.registry.create_reservation(reservation)
            uow.registry.advance_capacity_version(
                worker_id, worker.capacity_version
            )
            self._append_event(
                uow,
                worker_id,
                command_id,
                "WORKER_CAPACITY_RESERVED",
                {
                    "reservation_id": reservation.id,
                    "attempt_id": attempt_id,
                    "capacity_version": worker.capacity_version + 1,
                },
            )
            return {"reservation": reservation.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="RESERVE_WORKER_CAPACITY",
            payload=payload,
            operation=operation,
        )
        return CapacityReservation.model_validate(result["reservation"])

    def release_capacity(
        self,
        reservation_id: str,
        *,
        command_id: str,
        expected_capacity_version: int | None = None,
    ) -> CapacityReservation:
        payload = {
            "reservation_id": reservation_id,
            "expected_capacity_version": expected_capacity_version,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            reservation = uow.registry.get_reservation(reservation_id)
            if reservation is None:
                raise WorkerNotFoundError(
                    f"capacity reservation {reservation_id} does not exist"
                )
            if reservation.status is CapacityReservationStatus.RELEASED:
                return {"reservation": reservation.model_dump(mode="json")}
            worker = self._require_worker(uow, reservation.worker_id)
            if (
                expected_capacity_version is not None
                and worker.capacity_version != expected_capacity_version
            ):
                raise OptimisticLockError(
                    "worker capacity version changed concurrently"
                )
            if reservation.attempt_id is not None:
                attempt = uow.attempts.get(reservation.attempt_id)
                if attempt is not None and attempt.status in {
                    AttemptStatus.DISPATCH_READY,
                    AttemptStatus.RUNNING,
                    AttemptStatus.UNKNOWN,
                }:
                    raise WorkerUnavailableError(
                        f"attempt {attempt.id} is still {attempt.status.value}"
                    )
            now = datetime.now(timezone.utc)
            released = reservation.model_copy(
                update={
                    "status": CapacityReservationStatus.RELEASED,
                    "released_at": now,
                }
            )
            uow.registry.update_reservation(released)
            uow.registry.advance_capacity_version(
                worker.worker_id, worker.capacity_version
            )
            self._append_event(
                uow,
                worker.worker_id,
                command_id,
                "WORKER_CAPACITY_RELEASED",
                {
                    "reservation_id": reservation.id,
                    "capacity_version": worker.capacity_version + 1,
                },
            )
            return {"reservation": released.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="RELEASE_WORKER_CAPACITY",
            payload=payload,
            operation=operation,
        )
        return CapacityReservation.model_validate(result["reservation"])

    def drain_worker(
        self,
        worker_id: str,
        *,
        command_id: str,
        expected_version: int,
        reason: str,
        target_status: RegistryWorkerStatus = RegistryWorkerStatus.RETIRED,
        timeout_seconds: float | None = None,
    ) -> DrainProgress:
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise RegistryValidationError("timeout_seconds must be positive")
        now = datetime.now(timezone.utc)
        deadline = (
            now + timedelta(seconds=timeout_seconds)
            if timeout_seconds is not None
            else None
        )
        payload = {
            "worker_id": worker_id,
            "expected_version": expected_version,
            "reason": reason,
            "target_status": target_status.value,
            "deadline_at": deadline.isoformat() if deadline else None,
        }

        def operation(uow: RepositoryUnitOfWork) -> dict:
            worker = self._require_worker(uow, worker_id)
            if worker.version != expected_version:
                raise OptimisticLockError(
                    f"worker expected version {expected_version}, found {worker.version}"
                )
            active_drain = uow.registry.get_active_drain(worker_id)
            if active_drain is not None:
                raise DrainBlockedError(f"worker {worker_id} is already draining")
            transition_registry_worker_status(
                worker.status,
                RegistryWorkerStatus.DRAINING,
                expected_status=worker.status,
                current_version=worker.version,
                expected_version=expected_version,
            )
            changed = worker.model_copy(
                update={
                    "status": RegistryWorkerStatus.DRAINING,
                    "version": worker.version + 1,
                    "updated_at": now,
                    "draining_since": now,
                }
            )
            drain = WorkerDrain(
                worker_id=worker_id,
                command_id=command_id,
                target_status=target_status,
                reason=reason,
                deadline_at=deadline,
                created_at=now,
                updated_at=now,
            )
            uow.registry.update_worker(changed, worker.version)
            uow.registry.save_drain(drain)
            self._append_lifecycle_event(
                uow, worker, changed, command_id, reason
            )
            return {"drain": drain.model_dump(mode="json")}

        result = self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="START_WORKER_DRAIN",
            payload=payload,
            operation=operation,
        )
        drain = WorkerDrain.model_validate(result["drain"])
        progress = self.drain_progress(drain.id)
        if not progress.blocked:
            return self.check_drain(drain.id)
        return progress

    def drain_progress(self, drain_id: str) -> DrainProgress:
        def operation(uow: RepositoryUnitOfWork) -> DrainProgress:
            drain = uow.registry.get_drain(drain_id)
            if drain is None:
                raise WorkerNotFoundError(f"drain {drain_id} does not exist")
            worker = self._require_worker(uow, drain.worker_id)
            return DrainProgress(
                drain_id=drain.id,
                worker_id=drain.worker_id,
                drain_status=drain.status,
                worker_status=worker.status,
                active_attempts=uow.registry.active_attempt_count(drain.worker_id),
                active_tasks=uow.registry.active_task_count(drain.worker_id),
                pending_approvals=uow.registry.pending_approval_count(
                    drain.worker_id
                ),
                deadline_at=drain.deadline_at,
            )

        return RepositoryUnitOfWork.execute(self.config, operation, write=False)

    def check_drain(self, drain_id: str) -> DrainProgress:
        progress = self.drain_progress(drain_id)
        if progress.drain_status is not DrainStatus.DRAINING:
            return progress
        now = datetime.now(timezone.utc)
        if progress.deadline_at is not None and now >= progress.deadline_at:
            command_id = self._derived_command(drain_id, "timeout")
            self._finish_drain_record(
                drain_id,
                command_id=command_id,
                terminal_status=DrainStatus.TIMED_OUT,
            )
            return self.drain_progress(drain_id)
        if progress.blocked:
            return progress
        command_id = self._derived_command(drain_id, "complete")
        self._complete_drain(drain_id, command_id=command_id)
        return self.drain_progress(drain_id)

    def cancel_drain(
        self,
        drain_id: str,
        *,
        command_id: str,
        reason: str,
    ) -> DrainProgress:
        payload = {"drain_id": drain_id, "reason": reason}

        def operation(uow: RepositoryUnitOfWork) -> dict:
            drain = self._require_drain(uow, drain_id)
            if drain.status not in {DrainStatus.DRAINING, DrainStatus.TIMED_OUT}:
                return {"drain": drain.model_dump(mode="json")}
            worker = self._require_worker(uow, drain.worker_id)
            transition_registry_worker_status(
                worker.status,
                RegistryWorkerStatus.INACTIVE,
                expected_status=RegistryWorkerStatus.DRAINING,
                current_version=worker.version,
                expected_version=worker.version,
            )
            now = datetime.now(timezone.utc)
            changed_worker = worker.model_copy(
                update={
                    "status": RegistryWorkerStatus.INACTIVE,
                    "version": worker.version + 1,
                    "updated_at": now,
                    "draining_since": None,
                }
            )
            changed_drain = drain.model_copy(
                update={
                    "status": DrainStatus.CANCELLED,
                    "version": drain.version + 1,
                    "updated_at": now,
                    "completed_at": now,
                }
            )
            uow.registry.update_worker(changed_worker, worker.version)
            uow.registry.update_drain(changed_drain, drain.version)
            self._append_lifecycle_event(
                uow, worker, changed_worker, command_id, reason
            )
            return {"drain": changed_drain.model_dump(mode="json")}

        self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="CANCEL_WORKER_DRAIN",
            payload=payload,
            operation=operation,
        )
        return self.drain_progress(drain_id)

    def resume_drains(self) -> tuple[DrainProgress, ...]:
        drains = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.registry.list_active_drains(),
            write=False,
        )
        return tuple(self.check_drain(drain.id) for drain in drains)

    def latest_metrics(
        self,
        worker_id: str,
        *,
        task_category: str = "overall",
        spec_version: int | None = None,
    ) -> WorkerMetricsSnapshot | None:
        worker = self.get(worker_id)
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.metrics.get_latest_snapshot(
                worker_id,
                spec_version or worker.current_spec_version,
                task_category,
            ),
            write=False,
        )

    def metrics_history(
        self,
        worker_id: str,
        spec_version: int,
        *,
        task_category: str | None = None,
    ) -> tuple[WorkerMetricsSnapshot, ...]:
        self.get_spec(worker_id, spec_version)
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.metrics.list_snapshots(
                    worker_id, spec_version, task_category
                ),
                write=False,
            )
        )

    def scoring_policy(
        self, policy_id: str, version: int
    ) -> ScoringPolicyVersion | None:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.metrics.get_policy(policy_id, version),
            write=False,
        )

    def metrics_are_stale(self, snapshot: WorkerMetricsSnapshot) -> bool:
        current_watermark = RepositoryUnitOfWork.execute(
            self.config, lambda uow: uow.events.max_id(), write=False
        )
        return current_watermark > snapshot.metrics_watermark

    def events(self, worker_id: str) -> tuple[RegistryEvent, ...]:
        self.get(worker_id)
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.registry.list_events(worker_id),
                write=False,
            )
        )

    def _complete_drain(self, drain_id: str, *, command_id: str) -> None:
        payload = {"drain_id": drain_id}

        def operation(uow: RepositoryUnitOfWork) -> dict:
            drain = self._require_drain(uow, drain_id)
            if drain.status is not DrainStatus.DRAINING:
                return {"drain": drain.model_dump(mode="json")}
            active = uow.registry.active_attempt_count(drain.worker_id)
            pending = uow.registry.pending_approval_count(drain.worker_id)
            if active or pending:
                raise DrainBlockedError("drain still has active or unresolved work")
            worker = self._require_worker(uow, drain.worker_id)
            transition_registry_worker_status(
                worker.status,
                drain.target_status,
                expected_status=RegistryWorkerStatus.DRAINING,
                current_version=worker.version,
                expected_version=worker.version,
                active_attempts=0,
            )
            now = datetime.now(timezone.utc)
            changed_worker = worker.model_copy(
                update={
                    "status": drain.target_status,
                    "version": worker.version + 1,
                    "updated_at": now,
                    "draining_since": None,
                    "retired_at": (
                        now
                        if drain.target_status is RegistryWorkerStatus.RETIRED
                        else None
                    ),
                }
            )
            changed_drain = drain.model_copy(
                update={
                    "status": DrainStatus.COMPLETED,
                    "version": drain.version + 1,
                    "updated_at": now,
                    "completed_at": now,
                }
            )
            uow.registry.update_worker(changed_worker, worker.version)
            uow.registry.update_drain(changed_drain, drain.version)
            self._append_lifecycle_event(
                uow,
                worker,
                changed_worker,
                command_id,
                f"drain completed: {drain.reason}",
            )
            return {"drain": changed_drain.model_dump(mode="json")}

        self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="COMPLETE_WORKER_DRAIN",
            payload=payload,
            operation=operation,
        )

    def _finish_drain_record(
        self,
        drain_id: str,
        *,
        command_id: str,
        terminal_status: DrainStatus,
    ) -> None:
        payload = {"drain_id": drain_id, "status": terminal_status.value}

        def operation(uow: RepositoryUnitOfWork) -> dict:
            drain = self._require_drain(uow, drain_id)
            if drain.status is not DrainStatus.DRAINING:
                return {"drain": drain.model_dump(mode="json")}
            now = datetime.now(timezone.utc)
            changed = drain.model_copy(
                update={
                    "status": terminal_status,
                    "version": drain.version + 1,
                    "updated_at": now,
                    "completed_at": now,
                }
            )
            uow.registry.update_drain(changed, drain.version)
            self._append_event(
                uow,
                drain.worker_id,
                command_id,
                "WORKER_DRAIN_TIMED_OUT",
                {"drain_id": drain.id},
            )
            return {"drain": changed.model_dump(mode="json")}

        self.committer.commit_registry_command(
            command_id=command_id,
            operation_type="TIMEOUT_WORKER_DRAIN",
            payload=payload,
            operation=operation,
        )

    @staticmethod
    def _require_worker(
        uow: RepositoryUnitOfWork, worker_id: str
    ) -> RegistryWorker:
        worker = uow.registry.get_worker(worker_id)
        if worker is None:
            raise WorkerNotFoundError(f"worker {worker_id} does not exist")
        return worker

    @staticmethod
    def _require_drain(
        uow: RepositoryUnitOfWork, drain_id: str
    ) -> WorkerDrain:
        drain = uow.registry.get_drain(drain_id)
        if drain is None:
            raise WorkerNotFoundError(f"drain {drain_id} does not exist")
        return drain

    @staticmethod
    def _append_event(
        uow: RepositoryUnitOfWork,
        worker_id: str,
        command_id: str,
        event_type: str,
        payload: dict,
    ) -> None:
        uow.registry.append_event(
            RegistryEvent(
                worker_id=worker_id,
                event_type=event_type,
                command_id=command_id,
                payload_json=payload,
            )
        )

    def _append_lifecycle_event(
        self,
        uow: RepositoryUnitOfWork,
        previous: RegistryWorker,
        current: RegistryWorker,
        command_id: str,
        reason: str,
    ) -> None:
        self._append_event(
            uow,
            previous.worker_id,
            command_id,
            "WORKER_STATUS_CHANGED",
            {
                "expected_version": previous.version,
                "previous_status": previous.status.value,
                "new_status": current.status.value,
                "changed_at": current.updated_at.isoformat(),
                "reason": reason,
            },
        )

    @staticmethod
    def _save_declared_tags(
        uow: RepositoryUnitOfWork, spec: WorkerSpec
    ) -> None:
        for tag in spec.capabilities:
            existing = uow.registry.get_tag(tag)
            if existing is None:
                uow.registry.save_tag(
                    CapabilityTag(
                        tag=tag,
                        category="declared",
                        description=f"Declared worker capability: {tag}",
                        created_at=spec.created_at,
                    )
                )

    @staticmethod
    def _derived_command(value: str, operation: str) -> str:
        return str(uuid5(UUID(value), f"worker-registry:{operation}:v1"))
