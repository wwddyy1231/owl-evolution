"""Short-lived SQLite Unit of Work with one process-wide writer per DB."""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Optional, TypeVar

from .connection import SQLiteConfig, open_connection
from .sqlite_repositories import (
    SQLiteAdaptiveRepository,
    SQLiteAssignmentRepository,
    SQLiteApprovalRepository,
    SQLiteArtifactRepository,
    SQLiteAttemptRepository,
    SQLiteCheckpointRepository,
    SQLiteEventRepository,
    SQLiteMetricsRepository,
    SQLiteRegistryRepository,
    SQLiteRunRepository,
    SQLiteTaskRepository,
    SQLiteToolExecutionRepository,
    SQLiteWorkerRepository,
)

ResultT = TypeVar("ResultT")
_locks_guard = threading.Lock()
_writer_locks: dict[str, threading.Lock] = {}
_active = threading.local()


def _writer_lock(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _locks_guard:
        return _writer_locks.setdefault(key, threading.Lock())


class NestedUnitOfWorkError(RuntimeError):
    pass


class RepositoryUnitOfWork:
    """Own one connection and transaction entirely within one thread."""

    def __init__(self, config: SQLiteConfig, *, write: bool = True):
        self.config = config
        self.write = write
        self.connection = None
        self._lock: Optional[threading.Lock] = None

    def __enter__(self) -> RepositoryUnitOfWork:
        key = str(self.config.path.resolve())
        active_paths = getattr(_active, "paths", set())
        if key in active_paths:
            raise NestedUnitOfWorkError(f"nested Unit of Work for {key}")
        if self.write:
            self._lock = _writer_lock(self.config.path)
            self._lock.acquire()
        try:
            self.connection = open_connection(self.config)
            self.connection.execute("BEGIN IMMEDIATE" if self.write else "BEGIN")
            _active.paths = {*active_paths, key}
            self.runs = SQLiteRunRepository(self.connection)
            self.tasks = SQLiteTaskRepository(self.connection)
            self.attempts = SQLiteAttemptRepository(self.connection)
            self.events = SQLiteEventRepository(self.connection)
            self.metrics = SQLiteMetricsRepository(self.connection)
            self.adaptive = SQLiteAdaptiveRepository(self.connection)
            self.assignment = SQLiteAssignmentRepository(self.connection)
            self.registry = SQLiteRegistryRepository(self.connection)
            self.checkpoints = SQLiteCheckpointRepository(self.connection)
            self.tools = SQLiteToolExecutionRepository(self.connection)
            self.workers = SQLiteWorkerRepository(self.connection)
            self.approvals = SQLiteApprovalRepository(self.connection)
            self.artifacts = SQLiteArtifactRepository(self.connection)
            return self
        except Exception:
            if self.connection is not None:
                self.connection.close()
                self.connection = None
            if self._lock is not None:
                self._lock.release()
                self._lock = None
            raise

    def __exit__(self, exc_type, exc, traceback) -> bool:
        key = str(self.config.path.resolve())
        try:
            if self.connection is not None:
                if exc_type is None:
                    self.connection.commit()
                else:
                    self.connection.rollback()
        finally:
            if self.connection is not None:
                self.connection.close()
                self.connection = None
            active_paths = getattr(_active, "paths", set())
            _active.paths = active_paths - {key}
            if self._lock is not None:
                self._lock.release()
                self._lock = None
        return False

    @classmethod
    def execute(
        cls,
        config: SQLiteConfig,
        operation: Callable[[RepositoryUnitOfWork], ResultT],
        *,
        write: bool = True,
    ) -> ResultT:
        with cls(config, write=write) as uow:
            result = operation(uow)
            if inspect.isawaitable(result):
                close = getattr(result, "close", None)
                if close is not None:
                    close()
                raise TypeError(
                    "Unit of Work operations must be synchronous; await outside "
                    "the transaction"
                )
            return result

    @classmethod
    async def execute_async(
        cls,
        config: SQLiteConfig,
        operation: Callable[[RepositoryUnitOfWork], ResultT],
        *,
        write: bool = True,
    ) -> ResultT:
        """Run the complete connection/transaction lifecycle in one thread."""

        return await asyncio.to_thread(cls.execute, config, operation, write=write)
