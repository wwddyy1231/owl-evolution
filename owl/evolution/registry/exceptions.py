class RegistryError(RuntimeError):
    pass


class RegistryValidationError(RegistryError):
    pass


class RegistrationConflictError(RegistryError):
    pass


class WorkerNotFoundError(RegistryError):
    pass


class WorkerUnavailableError(RegistryError):
    pass


class CapacityExhaustedError(RegistryError):
    pass


class DrainBlockedError(RegistryError):
    pass
