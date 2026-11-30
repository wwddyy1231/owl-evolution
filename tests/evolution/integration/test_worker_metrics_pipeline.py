from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from owl.evolution.metrics import CapabilityEvaluator

def test_pipeline_concurrent_evaluation_is_idempotent(
    metrics_database, terminal_task_factory
) -> None:
    config, spec, worker, run = metrics_database
    for number in range(1, 7):
        terminal_task_factory(config, worker, run, number)

    def evaluate():
        return CapabilityEvaluator(config).evaluate(
            spec.id, spec.version, task_category="python"
        )

    with ThreadPoolExecutor(max_workers=4) as executor:
        snapshots = list(executor.map(lambda _: evaluate(), range(4)))
    assert len({snapshot.id for snapshot in snapshots}) == 1
    assert snapshots[0].raw_metrics["task_count"] == 6
