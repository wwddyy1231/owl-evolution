"""JSON-safe, model-facing task context assembled from durable facts."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Optional, Sequence

from camel.tasks import Task

from owl.evolution.domain.models import DurableTask


class ContextHandoffError(ValueError):
    pass


class ContextHandoffBuilder:
    def build(
        self,
        task: Task | DurableTask,
        *,
        dependencies: Sequence[Task | DurableTask] = (),
        parent: Optional[Task | DurableTask] = None,
    ) -> dict[str, Any]:
        body = {
            "task": self._task_payload(task),
            "parent": None if parent is None else self._task_payload(parent),
            "dependencies": [self._task_payload(item) for item in dependencies],
        }
        try:
            canonical = json.dumps(
                body,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            return {
                **body,
                "context_hash": hashlib.sha256(
                    canonical.encode("utf-8")
                ).hexdigest(),
            }
        except (TypeError, ValueError) as exc:
            raise ContextHandoffError(
                "task handoff context must be JSON serializable"
            ) from exc

    @staticmethod
    def _task_payload(task: Task | DurableTask) -> dict[str, Any]:
        if isinstance(task, DurableTask):
            info = task.additional_info_json
            return {
                "task_id": task.id,
                "content": task.content,
                "task_type": task.task_type,
                "status": task.status.value,
                "result": task.result,
                "additional_info": {
                    key: value
                    for key, value in info.items()
                    if not key.startswith("_owl_")
                },
            }
        info = task.additional_info or {}
        return {
            "task_id": str(task.id),
            "content": task.content,
            "task_type": task.type,
            "status": task.state.value,
            "result": task.result,
            "additional_info": {
                key: value
                for key, value in info.items()
                if not key.startswith("_owl_")
            },
        }
