"""SQLite connection setup and versioned migration runner."""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

MIGRATIONS_DIR = Path(__file__).with_name("migrations")
LATEST_SCHEMA_VERSION = 3
_migration_lock = threading.Lock()


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class SQLiteConfig:
    path: Path
    busy_timeout_ms: int = 5000

    def __post_init__(self) -> None:
        object.__setattr__(self, "path", Path(self.path))
        if self.busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must not be negative")


def open_connection(config: SQLiteConfig) -> sqlite3.Connection:
    """Open one thread-owned connection with all required PRAGMAs."""

    config.path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(
        config.path,
        timeout=config.busy_timeout_ms / 1000,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute(f"PRAGMA busy_timeout={config.busy_timeout_ms}")
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    return connection


def migrate(config: SQLiteConfig) -> int:
    """Apply pending SQL migrations and safely tolerate repeated startup."""

    with _migration_lock:
        connection = open_connection(config)
        try:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations "
                "(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
            )
            applied = {
                row[0]
                for row in connection.execute(
                    "SELECT version FROM schema_migrations"
                ).fetchall()
            }
            migration_files = sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9]_*.sql"))
            for migration_file in migration_files:
                version = int(migration_file.name.split("_", 1)[0])
                if version in applied:
                    continue
                sql = migration_file.read_text(encoding="utf-8")
                applied_at = datetime.now(timezone.utc).isoformat()
                script = (
                    "BEGIN IMMEDIATE;\n"
                    + sql
                    + "\nINSERT INTO schema_migrations(version, applied_at) "
                    + f"VALUES ({version}, '{applied_at}');\nCOMMIT;"
                )
                try:
                    connection.executescript(script)
                except Exception as exc:
                    if connection.in_transaction:
                        connection.rollback()
                    raise MigrationError(
                        f"failed to apply migration {migration_file.name}"
                    ) from exc
            current = connection.execute(
                "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
            ).fetchone()[0]
            if current > LATEST_SCHEMA_VERSION:
                raise MigrationError(
                    f"database schema {current} is newer than supported "
                    f"{LATEST_SCHEMA_VERSION}"
                )
            return current
        finally:
            connection.close()
