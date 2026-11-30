"""Worker capability evaluation orchestration."""

from __future__ import annotations

from owl.evolution.domain.models import (
    ScoringPolicyVersion,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig

from .aggregator import AggregatedMetrics, MetricsAggregator
from .collector import MetricsCollector
from .policy import normalize_task_category
from .scoring import CapabilityScorer, default_scoring_policy
from .snapshots import MetricsSnapshotStore

METRICS_SPEC_VERSION = 1


class CapabilityEvaluator:
    def __init__(
        self,
        config: SQLiteConfig,
        *,
        collector: MetricsCollector | None = None,
        aggregator: MetricsAggregator | None = None,
        scorer: CapabilityScorer | None = None,
        store: MetricsSnapshotStore | None = None,
    ):
        self.config = config
        self.collector = collector or MetricsCollector(config)
        self.aggregator = aggregator or MetricsAggregator()
        self.scorer = scorer or CapabilityScorer()
        self.store = store or MetricsSnapshotStore(config)

    def evaluate(
        self,
        worker_spec_id: str,
        worker_spec_version: int,
        *,
        task_category: str = "overall",
        policy: ScoringPolicyVersion | None = None,
        through_watermark: int | None = None,
    ) -> WorkerMetricsSnapshot:
        worker_spec = self._worker_spec(worker_spec_id, worker_spec_version)
        collected = self.collector.collect(through_watermark=through_watermark)
        category = (
            "overall"
            if task_category == "overall"
            else normalize_task_category(task_category)
        )
        aggregated = self.aggregator.aggregate(
            collected,
            worker_spec_id=worker_spec_id,
            worker_spec_version=worker_spec_version,
            task_category=category,
        )
        return self._score_and_commit(
            aggregated, worker_spec, policy or default_scoring_policy()
        )

    def evaluate_worker(
        self,
        worker_id: str,
        *,
        task_category: str = "overall",
        policy: ScoringPolicyVersion | None = None,
    ) -> WorkerMetricsSnapshot:
        worker = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.workers.get_run_worker(worker_id),
            write=False,
        )
        if worker is None:
            raise KeyError(f"worker {worker_id} does not exist")
        return self.evaluate(
            worker.worker_spec_id,
            worker.worker_spec_version,
            task_category=task_category,
            policy=policy,
        )

    def evaluate_categories(
        self,
        worker_spec_id: str,
        worker_spec_version: int,
        *,
        policy: ScoringPolicyVersion | None = None,
    ) -> tuple[WorkerMetricsSnapshot, ...]:
        worker_spec = self._worker_spec(worker_spec_id, worker_spec_version)
        scoring_policy = policy or default_scoring_policy()
        collected = self.collector.collect()
        categories = sorted(
            {
                sample.task_category
                for sample in collected.samples
                if sample.worker_spec_id == worker_spec_id
                and sample.worker_spec_version == worker_spec_version
            }
        )
        categories.append("overall")
        return tuple(
            self._score_and_commit(
                self.aggregator.aggregate(
                    collected,
                    worker_spec_id=worker_spec_id,
                    worker_spec_version=worker_spec_version,
                    task_category=category,
                ),
                worker_spec,
                scoring_policy,
            )
            for category in categories
        )

    def recalculate(
        self,
        snapshot: WorkerMetricsSnapshot,
        policy: ScoringPolicyVersion,
    ) -> WorkerMetricsSnapshot:
        """Re-score a stored raw snapshot without reading newer execution state."""

        worker_spec = self._worker_spec(
            snapshot.worker_spec_id, snapshot.worker_spec_version
        )
        aggregated = AggregatedMetrics(
            worker_spec_id=snapshot.worker_spec_id,
            worker_spec_version=snapshot.worker_spec_version,
            task_category=snapshot.task_category,
            raw_metrics=dict(snapshot.raw_metrics),
            sample_count=snapshot.sample_count,
            watermark=snapshot.metrics_watermark,
            source_event_ids=tuple(snapshot.source_event_ids),
            observed_from=snapshot.observed_from,
            observed_through=snapshot.observed_through,
        )
        return self._score_and_commit(aggregated, worker_spec, policy)

    def _worker_spec(self, spec_id: str, version: int) -> WorkerSpec:
        worker_spec = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.workers.get_spec(spec_id, version),
            write=False,
        )
        if worker_spec is None:
            raise KeyError(f"worker spec {spec_id} version {version} does not exist")
        return worker_spec

    def _score_and_commit(
        self,
        aggregated: AggregatedMetrics,
        worker_spec: WorkerSpec,
        policy: ScoringPolicyVersion,
    ) -> WorkerMetricsSnapshot:
        result = self.scorer.score(aggregated, worker_spec, policy)
        snapshot = WorkerMetricsSnapshot(
            worker_spec_id=aggregated.worker_spec_id,
            worker_spec_version=aggregated.worker_spec_version,
            task_category=aggregated.task_category,
            raw_metrics=aggregated.raw_metrics,
            normalized_metrics=result.normalized_metrics,
            capability_score=result.score,
            evaluation_status=result.status,
            confidence=result.confidence,
            sample_count=aggregated.sample_count,
            scoring_policy_id=policy.policy_id,
            scoring_policy_version=policy.version,
            metrics_spec_version=METRICS_SPEC_VERSION,
            metrics_watermark=aggregated.watermark,
            source_event_ids=list(aggregated.source_event_ids),
            observed_from=aggregated.observed_from,
            observed_through=aggregated.observed_through,
        )
        return self.store.commit(policy, snapshot)
