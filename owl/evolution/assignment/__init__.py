from .exceptions import (
    AssignmentConflictError,
    AssignmentError,
    AssignmentGuardError,
    AuthorizationError,
    AuthorizationExpiredError,
    AuthorizationReplayError,
    CandidateNotFoundError,
    NoEligibleCandidatesError,
)
from .models import (
    AssignmentEvent,
    AssignmentRecord,
    AssignmentStatus,
    AuthorizationStatus,
    Candidate,
    CandidateAuthorization,
    CandidateSelection,
    CandidateSet,
    CandidateSetStatus,
    ExclusionReason,
    RankingPolicyVersion,
)
from .policy import default_ranking_policy

__all__ = [
    "AssignmentConflictError",
    "AssignmentError",
    "AssignmentEvent",
    "AssignmentGuardError",
    "AssignmentRecord",
    "AssignmentStatus",
    "AuthorizationError",
    "AuthorizationExpiredError",
    "AuthorizationReplayError",
    "AuthorizationStatus",
    "Candidate",
    "CandidateAuthorization",
    "CandidateAuthorizationService",
    "CandidateNotFoundError",
    "CandidateSelection",
    "CandidateSet",
    "CandidateSetStatus",
    "CandidateSelector",
    "ExclusionReason",
    "NoEligibleCandidatesError",
    "RankingPolicyVersion",
    "default_ranking_policy",
    "AssignmentGuard",
    "AtomicAssignmentDispatcher",
]


def __getattr__(name: str):
    if name == "CandidateAuthorizationService":
        from .authorization import CandidateAuthorizationService

        return CandidateAuthorizationService
    if name == "CandidateSelector":
        from .selector import CandidateSelector

        return CandidateSelector
    if name == "AssignmentGuard":
        from .guard import AssignmentGuard

        return AssignmentGuard
    if name == "AtomicAssignmentDispatcher":
        from .dispatcher import AtomicAssignmentDispatcher

        return AtomicAssignmentDispatcher
    raise AttributeError(name)
