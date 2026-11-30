"""Deterministic, extensible task requirement analysis without model calls."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence

from owl.evolution.domain.models import DurableTask, TaskDependency
from owl.evolution.registry.versioning import normalize_capability_tag

from .models import (
    CapabilityLevel,
    CapabilityRequirement,
    RequirementStatus,
    TaskComplexity,
    TaskRequirements,
)


_TASK_TYPE_CAPABILITIES = {
    "python": ("python",),
    "backend": ("backend",),
    "frontend": ("frontend",),
    "database": ("database",),
    "testing": ("testing",),
    "review": ("code_review",),
    "research": ("research",),
    "security": ("security",),
    "implementation": ("implementation",),
}
_KEYWORD_CAPABILITIES = {
    "python": ("python", CapabilityLevel.REQUIRED),
    "pandas": ("data_analysis", CapabilityLevel.PREFERRED),
    "data analysis": ("data_analysis", CapabilityLevel.REQUIRED),
    "database": ("database", CapabilityLevel.REQUIRED),
    "sql": ("database", CapabilityLevel.REQUIRED),
    "schema": ("database_schema", CapabilityLevel.PREFERRED),
    "backend": ("backend", CapabilityLevel.REQUIRED),
    "frontend": ("frontend", CapabilityLevel.REQUIRED),
    "test": ("testing", CapabilityLevel.PREFERRED),
    "tests": ("testing", CapabilityLevel.PREFERRED),
    "debug": ("debugging", CapabilityLevel.PREFERRED),
    "security": ("security", CapabilityLevel.REQUIRED),
    "review": ("code_review", CapabilityLevel.PREFERRED),
    "research": ("research", CapabilityLevel.REQUIRED),
    "api": ("api_design", CapabilityLevel.PREFERRED),
}


def canonical_hash(value: object) -> str:
    encoded = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class TaskRequirementAnalyzer:
    """Rule engine with an explicit future extension point for model assistance."""

    analyzer_version = 1

    def analyze(
        self,
        task: DurableTask,
        dependencies: Sequence[TaskDependency],
        *,
        requirement_version: int,
        child_count: int = 0,
    ) -> TaskRequirements:
        content = " ".join(task.content.lower().split())
        capability_levels: dict[str, CapabilityLevel] = {}
        evidence: list[str] = []

        task_category = normalize_capability_tag(task.task_type or "general")
        for capability in _TASK_TYPE_CAPABILITIES.get(task_category, ()):
            capability_levels[capability] = CapabilityLevel.REQUIRED
            evidence.append(f"task_type:{task_category}")

        for keyword, (capability, level) in _KEYWORD_CAPABILITIES.items():
            if re.search(rf"\b{re.escape(keyword)}\b", content):
                previous = capability_levels.get(capability)
                if previous is not CapabilityLevel.REQUIRED:
                    capability_levels[capability] = level
                evidence.append(f"keyword:{keyword}")

        dependency_ids = tuple(
            sorted(
                edge.depends_on_task_id
                for edge in dependencies
                if edge.task_id == task.id
            )
        )
        complexity_score = 0
        if len(dependency_ids) >= 2:
            complexity_score += 1
            evidence.append(f"dependencies:{len(dependency_ids)}")
        if child_count >= 3:
            complexity_score += 1
            evidence.append(f"subtasks:{child_count}")
        if len(capability_levels) >= 3:
            complexity_score += 1
            evidence.append(f"technical_domains:{len(capability_levels)}")
        high_risk = any(
            word in content
            for word in ("security", "migration", "production", "critical")
        )
        if high_risk:
            complexity_score += 1
            evidence.append("risk:high-impact")
        complexity = (
            TaskComplexity.LOW
            if complexity_score == 0
            else TaskComplexity.MEDIUM
            if complexity_score == 1
            else TaskComplexity.HIGH
            if complexity_score == 2
            else TaskComplexity.CRITICAL
        )

        required_count = sum(
            level is CapabilityLevel.REQUIRED
            for level in capability_levels.values()
        )
        worker_count = max(1, min(4, required_count, complexity_score + 1))
        parallelism = min(worker_count, max(1, child_count))
        confidence = min(
            1.0,
            0.25
            + (0.25 if task.task_type else 0.0)
            + min(0.35, 0.1 * len(capability_levels))
            + (0.1 if dependency_ids else 0.0),
        )
        status = (
            RequirementStatus.READY
            if required_count > 0 and confidence >= 0.5
            else RequirementStatus.NEEDS_CLARIFICATION
        )
        requirements = tuple(
            CapabilityRequirement(
                tag=tag,
                level=level,
                weight=1.0 if level is CapabilityLevel.REQUIRED else 0.5,
                minimum_proficiency=0.5 if level is CapabilityLevel.REQUIRED else 0,
                rationale="; ".join(
                    item for item in evidence if tag in item or item.startswith("task_type")
                )
                or "deterministic task rule",
            )
            for tag, level in sorted(capability_levels.items())
        )
        hash_payload = {
            "analyzer_version": self.analyzer_version,
            "task_id": task.id,
            "task_version": task.version,
            "content": task.content,
            "task_type": task.task_type,
            "dependencies": dependency_ids,
            "child_count": child_count,
            "capabilities": [item.model_dump(mode="json") for item in requirements],
        }
        return TaskRequirements(
            run_id=task.run_id,
            task_id=task.id,
            version=requirement_version,
            task_version=task.version,
            status=status,
            task_category=task_category,
            capabilities=requirements,
            complexity=complexity,
            complexity_evidence=tuple(evidence) or ("insufficient structured evidence",),
            expected_duration_seconds={
                TaskComplexity.LOW: 300,
                TaskComplexity.MEDIUM: 900,
                TaskComplexity.HIGH: 1800,
                TaskComplexity.CRITICAL: 3600,
            }[complexity],
            expected_token_budget={
                TaskComplexity.LOW: 2_000,
                TaskComplexity.MEDIUM: 6_000,
                TaskComplexity.HIGH: 12_000,
                TaskComplexity.CRITICAL: 24_000,
            }[complexity],
            required_worker_count=worker_count,
            parallelism=parallelism,
            dependency_constraints=dependency_ids,
            security_requirements={"security_review": high_risk},
            confidence=confidence,
            input_hash=canonical_hash(hash_payload),
        )
