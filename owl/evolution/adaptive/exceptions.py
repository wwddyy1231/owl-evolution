class AdaptivePlanningError(RuntimeError):
    pass


class PlanNotFoundError(AdaptivePlanningError):
    pass


class CompletedTaskPlanningError(AdaptivePlanningError):
    pass
