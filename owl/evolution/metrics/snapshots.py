"""Atomic persistence boundary for immutable metric evaluations."""

from __future__ import annotations

from owl.evolution.domain.models import ScoringPolicyVersion, WorkerMetricsSnapshot
from owl.evolution.persistence import (
    AtomicStateCommitter,
    RepositoryUnitOfWork,
    SQLiteConfig,
)


class MetricsSnapshotStore:
    def __init__(self, config: SQLiteConfig):
        self.config = config

    def commit(
        self,
        policy: ScoringPolicyVersion,
        snapshot: WorkerMetricsSnapshot,
    ) -> WorkerMetricsSnapshot:
        """Persist policy and snapshot in one short transaction."""

        return AtomicStateCommitter(self.config).commit_metrics_snapshot(
            policy, snapshot
        )

    def latest(
        self, worker_spec_id: str, worker_spec_version: int, task_category: str
    ) -> WorkerMetricsSnapshot | None:
        return RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.metrics.get_latest_snapshot(
                worker_spec_id, worker_spec_version, task_category
            ),
            write=False,
        )

    def history(
        self,
        worker_spec_id: str,
        worker_spec_version: int,
        task_category: str | None = None,
    ) -> tuple[WorkerMetricsSnapshot, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.metrics.list_snapshots(
                    worker_spec_id, worker_spec_version, task_category
                ),
                write=False,
            )
        )
