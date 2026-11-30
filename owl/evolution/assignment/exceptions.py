class AssignmentError(RuntimeError):
    pass


class NoEligibleCandidatesError(AssignmentError):
    pass


class CandidateNotFoundError(AssignmentError):
    pass


class AuthorizationError(AssignmentError):
    pass


class AuthorizationExpiredError(AuthorizationError):
    pass


class AuthorizationReplayError(AuthorizationError):
    pass


class AssignmentGuardError(AssignmentError):
    pass


class AssignmentConflictError(AssignmentError):
    pass
