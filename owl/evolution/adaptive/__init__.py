from .analyzer import TaskRequirementAnalyzer
from .exceptions import (
    AdaptivePlanningError,
    CompletedTaskPlanningError,
    PlanNotFoundError,
)
from .models import (
    AdaptiveWorkforcePlan,
    CapabilityLevel,
    CapabilityRequirement,
    MetricsEvidence,
    PlanStatus,
    PlanValidation,
    PlanningPolicyVersion,
    PlanningResult,
    RequirementStatus,
    ResourceConstraints,
    TaskComplexity,
    TaskRequirements,
)
from .planner import TeamCompositionPlanner, default_planning_policy

__all__ = [
    "AdaptivePlanningError",
    "AdaptiveWorkforcePlan",
    "AdaptiveWorkforceService",
    "CapabilityLevel",
    "CapabilityRequirement",
    "CompletedTaskPlanningError",
    "MetricsEvidence",
    "PlanNotFoundError",
    "PlanStatus",
    "PlanValidation",
    "PlanningPolicyVersion",
    "PlanningResult",
    "RequirementStatus",
    "ResourceConstraints",
    "TaskComplexity",
    "TaskRequirementAnalyzer",
    "TaskRequirements",
    "TeamCompositionPlanner",
    "default_planning_policy",
]


def __getattr__(name: str):
    if name == "AdaptiveWorkforceService":
        from .service import AdaptiveWorkforceService

        return AdaptiveWorkforceService
    raise AttributeError(name)
