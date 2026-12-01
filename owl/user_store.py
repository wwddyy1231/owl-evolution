"""Persistent users, conversations, messages, and usage for the OWL Web UI."""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class UserStore:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._lock = threading.RLock()
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._migrate()

    def _connect(self):
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA journal_mode=WAL")
        return connection

    def _migrate(self):
        with self._lock, self._connect() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id TEXT PRIMARY KEY,
                    username TEXT NOT NULL UNIQUE COLLATE NOCASE,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL CHECK(role IN ('user','admin')),
                    active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS conversations (
                    id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    title TEXT NOT NULL,
                    model TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_conversations_user_updated
                    ON conversations(user_id, updated_at DESC);
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                    role TEXT NOT NULL CHECK(role IN ('user','assistant','system')),
                    content TEXT NOT NULL,
                    token_count INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_messages_conversation
                    ON messages(conversation_id, id);
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    actor_user_id TEXT,
                    action TEXT NOT NULL,
                    target TEXT,
                    created_at TEXT NOT NULL
                );
                """
            )

    @staticmethod
    def _hash_password(password: str, salt: bytes | None = None) -> str:
        salt = salt or os.urandom(16)
        derived = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, 310_000)
        return f"pbkdf2_sha256$310000${salt.hex()}${derived.hex()}"

    @staticmethod
    def _verify_password(password: str, encoded: str) -> bool:
        try:
            _, rounds, salt_hex, expected = encoded.split("$", 3)
            actual = hashlib.pbkdf2_hmac(
                "sha256", password.encode(), bytes.fromhex(salt_hex), int(rounds)
            ).hex()
            return hmac.compare_digest(actual, expected)
        except (ValueError, TypeError):
            return False

    def register(self, username: str, password: str) -> dict:
        username = username.strip()
        if not 3 <= len(username) <= 32 or not username.replace("_", "").isalnum():
            raise ValueError("用户名需为3-32位字母、数字或下划线")
        if len(password) < 8:
            raise ValueError("密码至少需要8位")
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            role = "admin" if db.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0 else "user"
            user_id = uuid.uuid4().hex
            try:
                db.execute(
                    "INSERT INTO users VALUES (?,?,?,?,?,?)",
                    (user_id, username, self._hash_password(password), role, 1, _now()),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError("用户名已存在") from exc
            db.execute(
                "INSERT INTO audit_log(actor_user_id,action,target,created_at) VALUES (?,?,?,?)",
                (user_id, "register", user_id, _now()),
            )
            return {"id": user_id, "username": username, "role": role}

    def authenticate(self, username: str, password: str) -> dict:
        with self._connect() as db:
            row = db.execute(
                "SELECT * FROM users WHERE username=? COLLATE NOCASE", (username.strip(),)
            ).fetchone()
            if not row or not row["active"] or not self._verify_password(password, row["password_hash"]):
                raise ValueError("用户名、密码错误或账号已停用")
            db.execute(
                "INSERT INTO audit_log(actor_user_id,action,target,created_at) VALUES (?,?,?,?)",
                (row["id"], "login", row["id"], _now()),
            )
            return {"id": row["id"], "username": row["username"], "role": row["role"]}

    def create_conversation(self, user_id: str, title: str, model: str) -> str:
        conversation_id = uuid.uuid4().hex
        now = _now()
        with self._connect() as db:
            db.execute(
                "INSERT INTO conversations VALUES (?,?,?,?,?,?)",
                (conversation_id, user_id, title[:80] or "新会话", model, now, now),
            )
        return conversation_id

    def add_message(self, conversation_id: str, user_id: str, role: str, content: str, token_count: int = 0):
        with self._connect() as db:
            owned = db.execute(
                "SELECT 1 FROM conversations WHERE id=? AND user_id=?", (conversation_id, user_id)
            ).fetchone()
            if not owned:
                raise PermissionError("无权访问该会话")
            db.execute(
                "INSERT INTO messages(conversation_id,role,content,token_count,created_at) VALUES (?,?,?,?,?)",
                (conversation_id, role, content, max(0, int(token_count)), _now()),
            )
            db.execute("UPDATE conversations SET updated_at=? WHERE id=?", (_now(), conversation_id))

    def list_conversations(self, user_id: str, limit: int = 30) -> list[dict]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT id,title,model,updated_at FROM conversations WHERE user_id=? ORDER BY updated_at DESC LIMIT ?",
                (user_id, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    def get_messages(self, conversation_id: str, user_id: str, limit: int = 20) -> list[dict]:
        with self._connect() as db:
            owned = db.execute(
                "SELECT 1 FROM conversations WHERE id=? AND user_id=?", (conversation_id, user_id)
            ).fetchone()
            if not owned:
                raise PermissionError("无权访问该会话")
            rows = db.execute(
                "SELECT role,content,token_count,created_at FROM messages WHERE conversation_id=? ORDER BY id DESC LIMIT ?",
                (conversation_id, limit),
            ).fetchall()
            return [dict(row) for row in reversed(rows)]

    def admin_overview(self, actor: dict) -> tuple[list[list], str]:
        if not actor or actor.get("role") != "admin":
            raise PermissionError("仅管理员可访问")
        with self._connect() as db:
            users = db.execute(
                "SELECT u.id,u.username,u.role,u.active,u.created_at,COUNT(DISTINCT c.id) conversations,"
                "COALESCE(SUM(m.token_count),0) tokens FROM users u "
                "LEFT JOIN conversations c ON c.user_id=u.id LEFT JOIN messages m ON m.conversation_id=c.id "
                "GROUP BY u.id ORDER BY u.created_at"
            ).fetchall()
            data = [[r["username"], r["role"], "启用" if r["active"] else "停用", r["conversations"], r["tokens"]] for r in users]
            totals = db.execute(
                "SELECT (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM conversations), "
                "(SELECT COALESCE(SUM(token_count),0) FROM messages)"
            ).fetchone()
            return data, f"用户 {totals[0]} · 会话 {totals[1]} · Tokens {totals[2]:,}"

    def set_user_active(self, actor: dict, username: str, active: bool):
        if not actor or actor.get("role") != "admin":
            raise PermissionError("仅管理员可操作")
        if actor.get("username", "").lower() == username.strip().lower() and not active:
            raise ValueError("不能停用当前管理员账号")
        with self._connect() as db:
            cursor = db.execute(
                "UPDATE users SET active=? WHERE username=? COLLATE NOCASE",
                (1 if active else 0, username.strip()),
            )
            if cursor.rowcount != 1:
                raise ValueError("用户不存在")
            db.execute(
                "INSERT INTO audit_log(actor_user_id,action,target,created_at) VALUES (?,?,?,?)",
                (actor["id"], "enable_user" if active else "disable_user", username, _now()),
            )
