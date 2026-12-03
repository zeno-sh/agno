"""Production-grade durable storage abstraction for the company /v1 cloud-session gateway.

Provides a unified ``V1StoreProtocol`` with two implementations:
- ``SqliteV1Store``: single-node SQLite WAL backend for local development and unit tests,
  preserving zero-downtime migration from legacy ``company_v1.db`` files.
- ``PostgresV1Store``: multi-replica PostgreSQL backend powered by SQLAlchemy Core,
  strictly isolated inside a dedicated schema (default ``company_v1``) so Agno's native
  ``agentos`` schema is never touched.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Protocol, runtime_checkable
from uuid import uuid4

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.engine.url import make_url

TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "timed_out"})
ACTIVE_TURN_STATUSES: tuple[str, ...] = ("queued", "running", "cancel_requested")
SAFE_FILENAME_RE = re.compile(r"[\x00-\x1f\x7f<>:\"|?*\\/]+")
SCHEMA_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
RESERVED_SCHEMAS = frozenset({"agentos"})

REAPED_TURN_ERROR: dict[str, Any] = {
    "code": "unavailable",
    "message": "服务重启或运行租约超时导致本次运行中断，请重试。",
    "retryable": True,
}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_utc_iso(dt: datetime) -> str:
    """Format a datetime as fixed-width UTC ISO-8601 for exact lexicographical ordering."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _utc_now_iso() -> str:
    return _format_utc_iso(_utc_now())


def _normalize_iso_utc(raw: str) -> str:
    """Normalize an ISO-8601 timestamp string to fixed-width UTC microsecond precision."""
    trimmed = raw.strip()
    if trimmed.endswith("Z"):
        trimmed = trimmed[:-1] + "+00:00"
    parsed = datetime.fromisoformat(trimmed)
    return _format_utc_iso(parsed)


def _compute_lease_expires_at(base: datetime, lease_ttl_sec: int) -> str:
    return _format_utc_iso(base + timedelta(seconds=int(lease_ttl_sec)))


def _coerce_timestamp(value: Any) -> str:
    if isinstance(value, datetime):
        return _format_utc_iso(value)
    return str(value)


def _parse_json(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


def _sanitize_filename(raw: str) -> str:
    leaf = raw.replace("\\", "/").split("/")[-1]
    cleaned = SAFE_FILENAME_RE.sub("_", leaf).lstrip(".").strip()
    return (cleaned or "artifact.bin")[:180]


def _validate_schema_name(schema: str | None) -> str | None:
    if schema is None:
        return None
    if not isinstance(schema, str) or not SCHEMA_IDENT_RE.fullmatch(schema):
        raise ValueError(
            f"Invalid PostgreSQL schema identifier: {schema!r}; must match {SCHEMA_IDENT_RE.pattern}"
        )
    if schema.lower() in RESERVED_SCHEMAS:
        raise ValueError(
            f"Refusing to use reserved Agno schema {schema!r}; configure a dedicated schema such as 'company_v1'"
        )
    return schema


def _normalize_postgres_url(store_url: str) -> str:
    trimmed = store_url.strip()
    if trimmed.startswith("postgres://"):
        trimmed = "postgresql://" + trimmed[len("postgres://") :]
    if trimmed.startswith("postgresql://"):
        has_psycopg = importlib.util.find_spec("psycopg") is not None
        has_psycopg2 = importlib.util.find_spec("psycopg2") is not None
        if has_psycopg or not has_psycopg2:
            return "postgresql+psycopg://" + trimmed[len("postgresql://") :]
        return trimmed
    if trimmed.startswith("postgresql+"):
        return trimmed
    scheme = trimmed.split(":", 1)[0] if ":" in trimmed else trimmed
    raise ValueError(f"Unsupported PostgreSQL store_url scheme: {scheme!r}")


def _write_artifact_bytes(
    artifacts_dir: Path,
    artifact_id: str,
    safe_name: str,
    raw_bytes: bytes,
) -> Path:
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    storage_path = artifacts_dir / f"{artifact_id}-{safe_name}"
    tmp_path = artifacts_dir / f".tmp-{artifact_id}-{uuid4().hex[:8]}"
    try:
        tmp_path.write_bytes(raw_bytes)
        os.replace(tmp_path, storage_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return storage_path


def _mapping_to_turn(row: Mapping[str, Any]) -> dict[str, Any]:
    turn: dict[str, Any] = {
        "id": row["id"],
        "conversation_id": row["conversation_id"],
        "status": row["status"],
        "message": row["message"],
        "inputs": _parse_json(row["inputs_json"]),
        "attachments": _parse_json(row["attachments_json"]),
        "artifacts": _parse_json(row["artifacts_json"]),
        "egress": row["egress"],
        "created_at": _coerce_timestamp(row["created_at"]),
    }
    if row["answer"] is not None:
        turn["answer"] = row["answer"]
    if row["pending_input_json"] is not None:
        turn["pending_input"] = _parse_json(row["pending_input_json"])
    if row["error_json"] is not None:
        turn["error"] = _parse_json(row["error_json"])
    keys = row.keys()
    if "model_id" in keys and row["model_id"] is not None:
        turn["model_id"] = row["model_id"]
    if "reasoning_effort" in keys and row["reasoning_effort"] is not None:
        turn["reasoning_effort"] = row["reasoning_effort"]
    return turn


@runtime_checkable
class V1StoreProtocol(Protocol):
    """Durable storage protocol for /v1 conversations, turns, events, leases, and artifacts."""

    @property
    def backend_name(self) -> str: ...

    def create_conversation(
        self, employee_id: str, skill_spec: dict[str, Any]
    ) -> dict[str, Any]: ...

    def list_conversations(
        self, employee_id: str, offset: int, limit: int
    ) -> dict[str, Any]: ...

    def get_conversation(
        self, employee_id: str, conversation_id: str
    ) -> dict[str, Any] | None: ...

    def find_turn_by_idempotency(
        self, employee_id: str, conversation_id: str, idempotency_key: str
    ) -> tuple[dict[str, Any], str] | None: ...

    def create_turn(
        self,
        *,
        employee_id: str,
        conversation_id: str,
        message: str,
        inputs: dict[str, Any],
        attachments: list[dict[str, Any]],
        egress: str,
        idempotency_key: str | None,
        request_fingerprint: str,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        updated_title: str | None = None,
        owner_instance_id: str | None = None,
        lease_ttl_sec: int = 60,
    ) -> dict[str, Any]: ...

    def get_turn(self, employee_id: str, turn_id: str) -> dict[str, Any] | None: ...

    def update_turn(
        self,
        turn_id: str,
        *,
        status: str,
        answer: str | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None: ...

    def append_event(
        self, turn_id: str, event_type: str, data: dict[str, Any]
    ) -> int: ...

    def list_events_after(
        self, turn_id: str, after_seq: int
    ) -> list[tuple[int, str, dict[str, Any]]]: ...

    def save_artifact(
        self,
        *,
        employee_id: str,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
        egress: str,
        version: int = 1,
        prefix: str = "att",
    ) -> dict[str, Any]: ...

    def get_artifact(
        self, employee_id: str, artifact_id: str
    ) -> tuple[dict[str, Any], str, Path] | None: ...

    def renew_turn_lease(
        self,
        turn_id: str,
        owner_instance_id: str,
        lease_ttl_sec: int = 60,
    ) -> bool: ...

    def reap_expired_turns(
        self,
        *,
        now_iso: str | None = None,
        owner_instance_id: str | None = None,
    ) -> list[dict[str, Any]]: ...

    def close(self) -> None: ...


class SqliteV1Store:
    """SQLite WAL durable store for /v1 conversations, turns, events, leases, and artifacts."""

    backend_name: str = "sqlite"

    def __init__(
        self,
        db_path: Path | str,
        artifacts_dir: Path | str,
        *,
        recover_on_init: bool = True,
        instance_id: str | None = None,
    ) -> None:
        raw_db_path = str(db_path)
        self.db_path = Path(raw_db_path) if raw_db_path != ":memory:" else Path(":memory:")
        self.artifacts_dir = Path(artifacts_dir)
        self.instance_id = instance_id
        if raw_db_path != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._closed = False
        self._conn = sqlite3.connect(raw_db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()
        if recover_on_init:
            self.reap_expired_turns(owner_instance_id=self.instance_id)

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS conversations (
                    id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    skill_id TEXT NOT NULL,
                    skill_version TEXT NOT NULL,
                    title TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    last_turn_status TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS turns (
                    id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    employee_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    message TEXT NOT NULL,
                    inputs_json TEXT NOT NULL,
                    attachments_json TEXT NOT NULL,
                    answer TEXT,
                    artifacts_json TEXT NOT NULL,
                    egress TEXT NOT NULL,
                    pending_input_json TEXT,
                    error_json TEXT,
                    idempotency_key TEXT,
                    request_fingerprint TEXT,
                    model_id TEXT,
                    reasoning_effort TEXT,
                    owner_instance_id TEXT,
                    lease_expires_at TEXT,
                    created_at TEXT NOT NULL
                )
                """
            )
            existing_cols = {
                str(r["name"])
                for r in self._conn.execute("PRAGMA table_info(turns)").fetchall()
            }
            for col_name in (
                "model_id",
                "reasoning_effort",
                "owner_instance_id",
                "lease_expires_at",
            ):
                if col_name not in existing_cols:
                    self._conn.execute(f"ALTER TABLE turns ADD COLUMN {col_name} TEXT")
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_conversations_emp_updated
                ON conversations (employee_id, updated_at DESC, id DESC)
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_turns_conv_created ON turns (conversation_id, created_at)"
            )
            self._conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_conv_idem
                ON turns (conversation_id, idempotency_key)
                WHERE idempotency_key IS NOT NULL
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_turns_active_lease
                ON turns (lease_expires_at, owner_instance_id)
                WHERE status IN ('queued', 'running', 'cancel_requested')
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS turn_events (
                    turn_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    data_json TEXT NOT NULL,
                    PRIMARY KEY (turn_id, seq)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS artifacts (
                    id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    bytes INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    egress TEXT NOT NULL,
                    storage_path TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_artifacts_emp_created
                ON artifacts (employee_id, created_at DESC)
                """
            )

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._conn.close()
                self._closed = True

    def _row_to_turn(self, row: sqlite3.Row) -> dict[str, Any]:
        return _mapping_to_turn(row)

    def create_conversation(
        self, employee_id: str, skill_spec: dict[str, Any]
    ) -> dict[str, Any]:
        conv_id = f"conv-{uuid4()}"
        now = _utc_now_iso()
        title = str(skill_spec["name"])
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO conversations (id, employee_id, skill_id, skill_version, title, updated_at, last_turn_status)
                VALUES (?, ?, ?, ?, ?, ?, NULL)
                """,
                (conv_id, employee_id, skill_spec["id"], skill_spec["version"], title, now),
            )
        return {
            "id": conv_id,
            "skill_id": skill_spec["id"],
            "skill_version": skill_spec["version"],
            "title": title,
            "updated_at": now,
            "turns": [],
        }

    def list_conversations(
        self, employee_id: str, offset: int, limit: int
    ) -> dict[str, Any]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, skill_id, skill_version, title, updated_at, last_turn_status
                FROM conversations
                WHERE employee_id = ?
                ORDER BY updated_at DESC, id DESC
                LIMIT ? OFFSET ?
                """,
                (employee_id, limit + 1, offset),
            ).fetchall()
        has_more = len(rows) > limit
        page = rows[:limit]
        items: list[dict[str, Any]] = []
        for row in page:
            item: dict[str, Any] = {
                "id": row["id"],
                "skill_id": row["skill_id"],
                "skill_version": row["skill_version"],
                "title": row["title"],
                "updated_at": _coerce_timestamp(row["updated_at"]),
            }
            if row["last_turn_status"] is not None:
                item["last_turn_status"] = row["last_turn_status"]
            items.append(item)
        result: dict[str, Any] = {"conversations": items}
        if has_more:
            result["next_cursor"] = str(offset + limit)
        return result

    def get_conversation(
        self, employee_id: str, conversation_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT id, skill_id, skill_version, title, updated_at, last_turn_status
                FROM conversations
                WHERE id = ? AND employee_id = ?
                """,
                (conversation_id, employee_id),
            ).fetchone()
            if row is None:
                return None
            turn_rows = self._conn.execute(
                """
                SELECT * FROM turns
                WHERE conversation_id = ? AND employee_id = ?
                ORDER BY created_at ASC, rowid ASC
                """,
                (conversation_id, employee_id),
            ).fetchall()
        conv: dict[str, Any] = {
            "id": row["id"],
            "skill_id": row["skill_id"],
            "skill_version": row["skill_version"],
            "title": row["title"],
            "updated_at": _coerce_timestamp(row["updated_at"]),
            "turns": [self._row_to_turn(t) for t in turn_rows],
        }
        if row["last_turn_status"] is not None:
            conv["last_turn_status"] = row["last_turn_status"]
        return conv

    def find_turn_by_idempotency(
        self, employee_id: str, conversation_id: str, idempotency_key: str
    ) -> tuple[dict[str, Any], str] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM turns
                WHERE conversation_id = ? AND employee_id = ? AND idempotency_key = ?
                """,
                (conversation_id, employee_id, idempotency_key),
            ).fetchone()
        if row is None:
            return None
        return self._row_to_turn(row), str(row["request_fingerprint"] or "")

    def create_turn(
        self,
        *,
        employee_id: str,
        conversation_id: str,
        message: str,
        inputs: dict[str, Any],
        attachments: list[dict[str, Any]],
        egress: str,
        idempotency_key: str | None,
        request_fingerprint: str,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        updated_title: str | None = None,
        owner_instance_id: str | None = None,
        lease_ttl_sec: int = 60,
    ) -> dict[str, Any]:
        turn_id = f"turn-{uuid4()}"
        now_dt = _utc_now()
        now = _format_utc_iso(now_dt)
        effective_owner = owner_instance_id if owner_instance_id is not None else self.instance_id
        lease_expires_at = _compute_lease_expires_at(now_dt, lease_ttl_sec)
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO turns (
                    id, conversation_id, employee_id, status, message, inputs_json,
                    attachments_json, answer, artifacts_json, egress, pending_input_json,
                    error_json, idempotency_key, request_fingerprint, model_id, reasoning_effort,
                    owner_instance_id, lease_expires_at, created_at
                )
                VALUES (?, ?, ?, 'running', ?, ?, ?, NULL, '[]', ?, NULL, NULL, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    turn_id,
                    conversation_id,
                    employee_id,
                    message,
                    json.dumps(inputs, ensure_ascii=False),
                    json.dumps(attachments, ensure_ascii=False),
                    egress,
                    idempotency_key,
                    request_fingerprint,
                    model_id,
                    reasoning_effort,
                    effective_owner,
                    lease_expires_at,
                    now,
                ),
            )
            if updated_title:
                self._conn.execute(
                    "UPDATE conversations SET updated_at = ?, last_turn_status = 'running', title = ? WHERE id = ?",
                    (now, updated_title, conversation_id),
                )
            else:
                self._conn.execute(
                    "UPDATE conversations SET updated_at = ?, last_turn_status = 'running' WHERE id = ?",
                    (now, conversation_id),
                )
        turn: dict[str, Any] = {
            "id": turn_id,
            "conversation_id": conversation_id,
            "status": "running",
            "message": message,
            "inputs": dict(inputs),
            "attachments": list(attachments),
            "artifacts": [],
            "egress": egress,
            "created_at": now,
        }
        if model_id is not None:
            turn["model_id"] = model_id
        if reasoning_effort is not None:
            turn["reasoning_effort"] = reasoning_effort
        return turn

    def get_turn(self, employee_id: str, turn_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM turns WHERE id = ? AND employee_id = ?",
                (turn_id, employee_id),
            ).fetchone()
        return self._row_to_turn(row) if row is not None else None

    def update_turn(
        self,
        turn_id: str,
        *,
        status: str,
        answer: str | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        now = _utc_now_iso()
        is_terminal = status in TERMINAL_STATUSES
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM turns WHERE id = ?", (turn_id,)
            ).fetchone()
            if row is None:
                return None
            next_answer = row["answer"] if answer is None else answer
            next_artifacts_json = (
                row["artifacts_json"]
                if artifacts is None
                else json.dumps(artifacts, ensure_ascii=False)
            )
            next_error_json = (
                None if error is None else json.dumps(error, ensure_ascii=False)
            )
            if is_terminal:
                self._conn.execute(
                    """
                    UPDATE turns
                    SET status = ?, answer = ?, artifacts_json = ?, error_json = ?,
                        pending_input_json = NULL, owner_instance_id = NULL, lease_expires_at = NULL
                    WHERE id = ?
                    """,
                    (status, next_answer, next_artifacts_json, next_error_json, turn_id),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE turns
                    SET status = ?, answer = ?, artifacts_json = ?, error_json = ?, pending_input_json = NULL
                    WHERE id = ?
                    """,
                    (status, next_answer, next_artifacts_json, next_error_json, turn_id),
                )
            self._conn.execute(
                "UPDATE conversations SET updated_at = ?, last_turn_status = ? WHERE id = ?",
                (now, status, row["conversation_id"]),
            )
            updated = self._conn.execute(
                "SELECT * FROM turns WHERE id = ?", (turn_id,)
            ).fetchone()
        return self._row_to_turn(updated) if updated is not None else None

    def _append_event_locked(
        self, turn_id: str, event_type: str, data: dict[str, Any]
    ) -> int:
        data_json = json.dumps(data, ensure_ascii=False)
        row = self._conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM turn_events WHERE turn_id = ?",
            (turn_id,),
        ).fetchone()
        next_seq = int(row["max_seq"]) + 1
        self._conn.execute(
            "INSERT INTO turn_events (turn_id, seq, event_type, data_json) VALUES (?, ?, ?, ?)",
            (turn_id, next_seq, event_type, data_json),
        )
        return next_seq

    def append_event(
        self, turn_id: str, event_type: str, data: dict[str, Any]
    ) -> int:
        with self._lock, self._conn:
            return self._append_event_locked(turn_id, event_type, data)

    def list_events_after(
        self, turn_id: str, after_seq: int
    ) -> list[tuple[int, str, dict[str, Any]]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT seq, event_type, data_json
                FROM turn_events
                WHERE turn_id = ? AND seq > ?
                ORDER BY seq ASC
                """,
                (turn_id, after_seq),
            ).fetchall()
        return [
            (int(r["seq"]), str(r["event_type"]), _parse_json(r["data_json"]))
            for r in rows
        ]

    def save_artifact(
        self,
        *,
        employee_id: str,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
        egress: str,
        version: int = 1,
        prefix: str = "att",
    ) -> dict[str, Any]:
        artifact_id = f"{prefix}-{uuid4().hex[:12]}"
        safe_name = _sanitize_filename(filename)
        storage_path = _write_artifact_bytes(
            self.artifacts_dir, artifact_id, safe_name, raw_bytes
        )
        now = _utc_now_iso()
        try:
            with self._lock, self._conn:
                self._conn.execute(
                    """
                    INSERT INTO artifacts (id, employee_id, filename, mime_type, bytes, version, egress, storage_path, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        artifact_id,
                        employee_id,
                        safe_name,
                        mime_type,
                        len(raw_bytes),
                        version,
                        egress,
                        str(storage_path),
                        now,
                    ),
                )
        except Exception:
            storage_path.unlink(missing_ok=True)
            raise
        return {
            "id": artifact_id,
            "filename": safe_name,
            "bytes": len(raw_bytes),
            "version": version,
            "egress": egress,
        }

    def get_artifact(
        self, employee_id: str, artifact_id: str
    ) -> tuple[dict[str, Any], str, Path] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM artifacts WHERE id = ? AND employee_id = ?",
                (artifact_id, employee_id),
            ).fetchone()
        if row is None:
            return None
        meta = {
            "id": row["id"],
            "filename": row["filename"],
            "bytes": int(row["bytes"]),
            "version": int(row["version"]),
            "egress": row["egress"],
        }
        return meta, str(row["mime_type"]), Path(row["storage_path"])

    def renew_turn_lease(
        self,
        turn_id: str,
        owner_instance_id: str,
        lease_ttl_sec: int = 60,
    ) -> bool:
        if not owner_instance_id:
            return False
        next_expires_at = _compute_lease_expires_at(_utc_now(), lease_ttl_sec)
        with self._lock, self._conn:
            cursor = self._conn.execute(
                """
                UPDATE turns
                SET lease_expires_at = ?
                WHERE id = ?
                  AND owner_instance_id = ?
                  AND status IN ('queued', 'running', 'cancel_requested')
                """,
                (next_expires_at, turn_id, owner_instance_id),
            )
            return cursor.rowcount > 0

    def reap_expired_turns(
        self,
        *,
        now_iso: str | None = None,
        owner_instance_id: str | None = None,
    ) -> list[dict[str, Any]]:
        cutoff_iso = _normalize_iso_utc(now_iso) if now_iso is not None else _utc_now_iso()
        error_json = json.dumps(REAPED_TURN_ERROR, ensure_ascii=False)
        reaped: list[dict[str, Any]] = []
        with self._lock, self._conn:
            if owner_instance_id is not None:
                rows = self._conn.execute(
                    """
                    SELECT id, conversation_id
                    FROM turns
                    WHERE status IN ('queued', 'running', 'cancel_requested')
                      AND (
                          owner_instance_id = ?
                          OR owner_instance_id IS NULL
                          OR lease_expires_at <= ?
                      )
                    ORDER BY created_at ASC, rowid ASC
                    """,
                    (owner_instance_id, cutoff_iso),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT id, conversation_id
                    FROM turns
                    WHERE status IN ('queued', 'running', 'cancel_requested')
                      AND (
                          owner_instance_id IS NULL
                          OR lease_expires_at <= ?
                      )
                    ORDER BY created_at ASC, rowid ASC
                    """,
                    (cutoff_iso,),
                ).fetchall()

            for row in rows:
                turn_id = str(row["id"])
                conv_id = str(row["conversation_id"])
                self._conn.execute(
                    """
                    UPDATE turns
                    SET status = 'failed',
                        error_json = ?,
                        pending_input_json = NULL,
                        owner_instance_id = NULL,
                        lease_expires_at = NULL
                    WHERE id = ?
                    """,
                    (error_json, turn_id),
                )
                self._conn.execute(
                    "UPDATE conversations SET updated_at = ?, last_turn_status = 'failed' WHERE id = ?",
                    (cutoff_iso, conv_id),
                )
                updated_row = self._conn.execute(
                    "SELECT * FROM turns WHERE id = ?", (turn_id,)
                ).fetchone()
                if updated_row is not None:
                    turn_dict = self._row_to_turn(updated_row)
                    self._append_event_locked(turn_id, "terminal", {"turn": turn_dict})
                    reaped.append(turn_dict)
        return reaped


class PostgresV1Store:
    """PostgreSQL SQLAlchemy Core store for multi-replica /v1 gateway deployments.

    All tables reside in a dedicated PostgreSQL schema (default ``company_v1``) so Agno's
    ``agentos`` schema is never touched. By default ``auto_migrate=False`` so production
    DDL is strictly controlled via versioned SQL migrations.
    """

    backend_name: str = "postgres"

    def __init__(
        self,
        store_url: str | None = None,
        artifacts_dir: Path | str | None = None,
        *,
        schema: str | None = "company_v1",
        auto_migrate: bool = False,
        instance_id: str | None = None,
        engine: Engine | None = None,
        pool_size: int = 5,
        max_overflow: int = 10,
        pool_recycle: int = 1800,
    ) -> None:
        if artifacts_dir is None:
            raise ValueError("artifacts_dir is required for PostgresV1Store")
        if engine is None and not (store_url and store_url.strip()):
            raise ValueError("Either store_url or engine must be provided for PostgresV1Store")

        self.schema = _validate_schema_name(schema)
        self.artifacts_dir = Path(artifacts_dir)
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)
        self.instance_id = instance_id
        self._closed = False
        self._local_lock = threading.Lock()

        if engine is not None:
            self._engine = engine
            self._owns_engine = False
        else:
            assert store_url is not None
            normalized_url = _normalize_postgres_url(store_url)
            self._engine = create_engine(
                normalized_url,
                pool_pre_ping=True,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_recycle=pool_recycle,
            )
            self._owns_engine = True

        self._is_postgres = self._engine.dialect.name == "postgresql"
        if auto_migrate:
            self.ensure_schema()

    def _table(self, name: str) -> str:
        if self.schema:
            return f"{self.schema}.{name}"
        return name

    def build_ddl_statements(self) -> list[str]:
        """Build idempotent DDL statements for the configured schema."""
        conv_tbl = self._table("conversations")
        turns_tbl = self._table("turns")
        events_tbl = self._table("turn_events")
        artifacts_tbl = self._table("artifacts")
        stmts: list[str] = []
        if self.schema:
            stmts.append(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
        stmts.extend(
            [
                f"""
                CREATE TABLE IF NOT EXISTS {conv_tbl} (
                    id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    skill_id TEXT NOT NULL,
                    skill_version TEXT NOT NULL,
                    title TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    last_turn_status TEXT
                )
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_conversations_emp_updated
                ON {conv_tbl} (employee_id, updated_at DESC, id DESC)
                """,
                f"""
                CREATE TABLE IF NOT EXISTS {turns_tbl} (
                    id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL REFERENCES {conv_tbl} (id) ON DELETE CASCADE,
                    employee_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    message TEXT NOT NULL,
                    inputs_json TEXT NOT NULL DEFAULT '{{}}',
                    attachments_json TEXT NOT NULL DEFAULT '[]',
                    answer TEXT,
                    artifacts_json TEXT NOT NULL DEFAULT '[]',
                    egress TEXT NOT NULL,
                    pending_input_json TEXT,
                    error_json TEXT,
                    idempotency_key TEXT,
                    request_fingerprint TEXT,
                    model_id TEXT,
                    reasoning_effort TEXT,
                    owner_instance_id TEXT,
                    lease_expires_at TEXT,
                    created_at TEXT NOT NULL
                )
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_turns_conv_created
                ON {turns_tbl} (conversation_id, created_at ASC, id ASC)
                """,
                f"""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_conv_idem
                ON {turns_tbl} (conversation_id, idempotency_key)
                WHERE idempotency_key IS NOT NULL
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_turns_active_lease
                ON {turns_tbl} (lease_expires_at, owner_instance_id)
                WHERE status IN ('queued', 'running', 'cancel_requested')
                """,
                f"""
                CREATE TABLE IF NOT EXISTS {events_tbl} (
                    turn_id TEXT NOT NULL REFERENCES {turns_tbl} (id) ON DELETE CASCADE,
                    seq BIGINT NOT NULL CHECK (seq >= 1),
                    event_type TEXT NOT NULL,
                    data_json TEXT NOT NULL,
                    PRIMARY KEY (turn_id, seq)
                )
                """,
                f"""
                CREATE TABLE IF NOT EXISTS {artifacts_tbl} (
                    id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    bytes BIGINT NOT NULL CHECK (bytes >= 0),
                    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
                    egress TEXT NOT NULL,
                    storage_path TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_artifacts_emp_created
                ON {artifacts_tbl} (employee_id, created_at DESC)
                """,
            ]
        )
        return [stmt.strip() for stmt in stmts]

    def ensure_schema(self) -> None:
        """Execute idempotent schema/table creation (invoked only when ``auto_migrate=True``)."""
        with self._tx() as conn:
            for stmt in self.build_ddl_statements():
                conn.execute(text(stmt))

    @contextmanager
    def _tx(self) -> Iterator[Connection]:
        if self._is_postgres:
            with self._engine.begin() as conn:
                yield conn
        else:
            with self._local_lock, self._engine.begin() as conn:
                yield conn

    @contextmanager
    def _read_conn(self) -> Iterator[Connection]:
        if self._is_postgres:
            with self._engine.connect() as conn:
                yield conn
        else:
            with self._local_lock, self._engine.connect() as conn:
                yield conn

    def _build_append_event_lock_sql(self) -> str:
        turns_tbl = self._table("turns")
        if self._is_postgres:
            return f"SELECT id FROM {turns_tbl} WHERE id = :turn_id FOR UPDATE"
        return f"SELECT id FROM {turns_tbl} WHERE id = :turn_id"

    def _build_select_turn_for_update_sql(self) -> str:
        turns_tbl = self._table("turns")
        if self._is_postgres:
            return f"SELECT * FROM {turns_tbl} WHERE id = :turn_id FOR UPDATE"
        return f"SELECT * FROM {turns_tbl} WHERE id = :turn_id"

    def _build_reap_candidates_sql(self, *, has_owner: bool) -> str:
        turns_tbl = self._table("turns")
        lock_clause = " FOR UPDATE SKIP LOCKED" if self._is_postgres else ""
        if has_owner:
            return (
                f"SELECT id, conversation_id FROM {turns_tbl} "
                "WHERE status IN ('queued', 'running', 'cancel_requested') "
                "AND (owner_instance_id = :owner_instance_id OR owner_instance_id IS NULL OR lease_expires_at <= :now_iso) "
                f"ORDER BY created_at ASC, id ASC{lock_clause}"
            )
        return (
            f"SELECT id, conversation_id FROM {turns_tbl} "
            "WHERE status IN ('queued', 'running', 'cancel_requested') "
            "AND (owner_instance_id IS NULL OR lease_expires_at <= :now_iso) "
            f"ORDER BY created_at ASC, id ASC{lock_clause}"
        )

    def close(self) -> None:
        """Dispose internally created engine pools; caller-injected engines stay caller-owned."""
        with self._local_lock:
            if not self._closed:
                self._closed = True
                if self._owns_engine:
                    self._engine.dispose()

    def create_conversation(
        self, employee_id: str, skill_spec: dict[str, Any]
    ) -> dict[str, Any]:
        conv_id = f"conv-{uuid4()}"
        now = _utc_now_iso()
        title = str(skill_spec["name"])
        conv_tbl = self._table("conversations")
        with self._tx() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO {conv_tbl}
                        (id, employee_id, skill_id, skill_version, title, updated_at, last_turn_status)
                    VALUES
                        (:id, :employee_id, :skill_id, :skill_version, :title, :updated_at, NULL)
                    """
                ),
                {
                    "id": conv_id,
                    "employee_id": employee_id,
                    "skill_id": skill_spec["id"],
                    "skill_version": skill_spec["version"],
                    "title": title,
                    "updated_at": now,
                },
            )
        return {
            "id": conv_id,
            "skill_id": skill_spec["id"],
            "skill_version": skill_spec["version"],
            "title": title,
            "updated_at": now,
            "turns": [],
        }

    def list_conversations(
        self, employee_id: str, offset: int, limit: int
    ) -> dict[str, Any]:
        conv_tbl = self._table("conversations")
        with self._read_conn() as conn:
            rows = (
                conn.execute(
                    text(
                        f"""
                        SELECT id, skill_id, skill_version, title, updated_at, last_turn_status
                        FROM {conv_tbl}
                        WHERE employee_id = :employee_id
                        ORDER BY updated_at DESC, id DESC
                        LIMIT :limit_plus_one OFFSET :offset
                        """
                    ),
                    {
                        "employee_id": employee_id,
                        "limit_plus_one": limit + 1,
                        "offset": offset,
                    },
                )
                .mappings()
                .all()
            )
        has_more = len(rows) > limit
        page = rows[:limit]
        items: list[dict[str, Any]] = []
        for row in page:
            item: dict[str, Any] = {
                "id": row["id"],
                "skill_id": row["skill_id"],
                "skill_version": row["skill_version"],
                "title": row["title"],
                "updated_at": _coerce_timestamp(row["updated_at"]),
            }
            if row["last_turn_status"] is not None:
                item["last_turn_status"] = row["last_turn_status"]
            items.append(item)
        result: dict[str, Any] = {"conversations": items}
        if has_more:
            result["next_cursor"] = str(offset + limit)
        return result

    def get_conversation(
        self, employee_id: str, conversation_id: str
    ) -> dict[str, Any] | None:
        conv_tbl = self._table("conversations")
        turns_tbl = self._table("turns")
        with self._read_conn() as conn:
            row = (
                conn.execute(
                    text(
                        f"""
                        SELECT id, skill_id, skill_version, title, updated_at, last_turn_status
                        FROM {conv_tbl}
                        WHERE id = :conversation_id AND employee_id = :employee_id
                        """
                    ),
                    {"conversation_id": conversation_id, "employee_id": employee_id},
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            turn_rows = (
                conn.execute(
                    text(
                        f"""
                        SELECT * FROM {turns_tbl}
                        WHERE conversation_id = :conversation_id AND employee_id = :employee_id
                        ORDER BY created_at ASC, id ASC
                        """
                    ),
                    {"conversation_id": conversation_id, "employee_id": employee_id},
                )
                .mappings()
                .all()
            )
        conv: dict[str, Any] = {
            "id": row["id"],
            "skill_id": row["skill_id"],
            "skill_version": row["skill_version"],
            "title": row["title"],
            "updated_at": _coerce_timestamp(row["updated_at"]),
            "turns": [_mapping_to_turn(t) for t in turn_rows],
        }
        if row["last_turn_status"] is not None:
            conv["last_turn_status"] = row["last_turn_status"]
        return conv

    def find_turn_by_idempotency(
        self, employee_id: str, conversation_id: str, idempotency_key: str
    ) -> tuple[dict[str, Any], str] | None:
        turns_tbl = self._table("turns")
        with self._read_conn() as conn:
            row = (
                conn.execute(
                    text(
                        f"""
                        SELECT * FROM {turns_tbl}
                        WHERE conversation_id = :conversation_id
                          AND employee_id = :employee_id
                          AND idempotency_key = :idempotency_key
                        """
                    ),
                    {
                        "conversation_id": conversation_id,
                        "employee_id": employee_id,
                        "idempotency_key": idempotency_key,
                    },
                )
                .mappings()
                .first()
            )
        if row is None:
            return None
        return _mapping_to_turn(row), str(row["request_fingerprint"] or "")

    def create_turn(
        self,
        *,
        employee_id: str,
        conversation_id: str,
        message: str,
        inputs: dict[str, Any],
        attachments: list[dict[str, Any]],
        egress: str,
        idempotency_key: str | None,
        request_fingerprint: str,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        updated_title: str | None = None,
        owner_instance_id: str | None = None,
        lease_ttl_sec: int = 60,
    ) -> dict[str, Any]:
        turn_id = f"turn-{uuid4()}"
        now_dt = _utc_now()
        now = _format_utc_iso(now_dt)
        effective_owner = owner_instance_id if owner_instance_id is not None else self.instance_id
        lease_expires_at = _compute_lease_expires_at(now_dt, lease_ttl_sec)
        turns_tbl = self._table("turns")
        conv_tbl = self._table("conversations")
        with self._tx() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO {turns_tbl} (
                        id, conversation_id, employee_id, status, message, inputs_json,
                        attachments_json, answer, artifacts_json, egress, pending_input_json,
                        error_json, idempotency_key, request_fingerprint, model_id, reasoning_effort,
                        owner_instance_id, lease_expires_at, created_at
                    )
                    VALUES (
                        :id, :conversation_id, :employee_id, 'running', :message, :inputs_json,
                        :attachments_json, NULL, '[]', :egress, NULL,
                        NULL, :idempotency_key, :request_fingerprint, :model_id, :reasoning_effort,
                        :owner_instance_id, :lease_expires_at, :created_at
                    )
                    """
                ),
                {
                    "id": turn_id,
                    "conversation_id": conversation_id,
                    "employee_id": employee_id,
                    "message": message,
                    "inputs_json": json.dumps(inputs, ensure_ascii=False),
                    "attachments_json": json.dumps(attachments, ensure_ascii=False),
                    "egress": egress,
                    "idempotency_key": idempotency_key,
                    "request_fingerprint": request_fingerprint,
                    "model_id": model_id,
                    "reasoning_effort": reasoning_effort,
                    "owner_instance_id": effective_owner,
                    "lease_expires_at": lease_expires_at,
                    "created_at": now,
                },
            )
            if updated_title:
                conn.execute(
                    text(
                        f"UPDATE {conv_tbl} SET updated_at = :updated_at, last_turn_status = 'running', title = :title WHERE id = :conversation_id"
                    ),
                    {
                        "updated_at": now,
                        "title": updated_title,
                        "conversation_id": conversation_id,
                    },
                )
            else:
                conn.execute(
                    text(
                        f"UPDATE {conv_tbl} SET updated_at = :updated_at, last_turn_status = 'running' WHERE id = :conversation_id"
                    ),
                    {"updated_at": now, "conversation_id": conversation_id},
                )
        turn: dict[str, Any] = {
            "id": turn_id,
            "conversation_id": conversation_id,
            "status": "running",
            "message": message,
            "inputs": dict(inputs),
            "attachments": list(attachments),
            "artifacts": [],
            "egress": egress,
            "created_at": now,
        }
        if model_id is not None:
            turn["model_id"] = model_id
        if reasoning_effort is not None:
            turn["reasoning_effort"] = reasoning_effort
        return turn

    def get_turn(self, employee_id: str, turn_id: str) -> dict[str, Any] | None:
        turns_tbl = self._table("turns")
        with self._read_conn() as conn:
            row = (
                conn.execute(
                    text(
                        f"SELECT * FROM {turns_tbl} WHERE id = :turn_id AND employee_id = :employee_id"
                    ),
                    {"turn_id": turn_id, "employee_id": employee_id},
                )
                .mappings()
                .first()
            )
        return _mapping_to_turn(row) if row is not None else None

    def update_turn(
        self,
        turn_id: str,
        *,
        status: str,
        answer: str | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        now = _utc_now_iso()
        is_terminal = status in TERMINAL_STATUSES
        turns_tbl = self._table("turns")
        conv_tbl = self._table("conversations")
        with self._tx() as conn:
            row = (
                conn.execute(
                    text(self._build_select_turn_for_update_sql()),
                    {"turn_id": turn_id},
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            next_answer = row["answer"] if answer is None else answer
            next_artifacts_json = (
                row["artifacts_json"]
                if artifacts is None
                else json.dumps(artifacts, ensure_ascii=False)
            )
            next_error_json = (
                None if error is None else json.dumps(error, ensure_ascii=False)
            )
            if is_terminal:
                conn.execute(
                    text(
                        f"""
                        UPDATE {turns_tbl}
                        SET status = :status,
                            answer = :answer,
                            artifacts_json = :artifacts_json,
                            error_json = :error_json,
                            pending_input_json = NULL,
                            owner_instance_id = NULL,
                            lease_expires_at = NULL
                        WHERE id = :turn_id
                        """
                    ),
                    {
                        "status": status,
                        "answer": next_answer,
                        "artifacts_json": next_artifacts_json,
                        "error_json": next_error_json,
                        "turn_id": turn_id,
                    },
                )
            else:
                conn.execute(
                    text(
                        f"""
                        UPDATE {turns_tbl}
                        SET status = :status,
                            answer = :answer,
                            artifacts_json = :artifacts_json,
                            error_json = :error_json,
                            pending_input_json = NULL
                        WHERE id = :turn_id
                        """
                    ),
                    {
                        "status": status,
                        "answer": next_answer,
                        "artifacts_json": next_artifacts_json,
                        "error_json": next_error_json,
                        "turn_id": turn_id,
                    },
                )
            conn.execute(
                text(
                    f"UPDATE {conv_tbl} SET updated_at = :updated_at, last_turn_status = :status WHERE id = :conversation_id"
                ),
                {
                    "updated_at": now,
                    "status": status,
                    "conversation_id": row["conversation_id"],
                },
            )
            updated = (
                conn.execute(
                    text(f"SELECT * FROM {turns_tbl} WHERE id = :turn_id"),
                    {"turn_id": turn_id},
                )
                .mappings()
                .first()
            )
        return _mapping_to_turn(updated) if updated is not None else None

    def _append_event_in_tx(
        self,
        conn: Connection,
        turn_id: str,
        event_type: str,
        data: dict[str, Any],
        *,
        acquire_turn_lock: bool,
    ) -> int:
        events_tbl = self._table("turn_events")
        if acquire_turn_lock:
            conn.execute(
                text(self._build_append_event_lock_sql()),
                {"turn_id": turn_id},
            ).first()
        max_seq = conn.execute(
            text(
                f"SELECT COALESCE(MAX(seq), 0) AS max_seq FROM {events_tbl} WHERE turn_id = :turn_id"
            ),
            {"turn_id": turn_id},
        ).scalar_one()
        next_seq = int(max_seq) + 1
        conn.execute(
            text(
                f"""
                INSERT INTO {events_tbl} (turn_id, seq, event_type, data_json)
                VALUES (:turn_id, :seq, :event_type, :data_json)
                """
            ),
            {
                "turn_id": turn_id,
                "seq": next_seq,
                "event_type": event_type,
                "data_json": json.dumps(data, ensure_ascii=False),
            },
        )
        return next_seq

    def append_event(
        self, turn_id: str, event_type: str, data: dict[str, Any]
    ) -> int:
        with self._tx() as conn:
            return self._append_event_in_tx(
                conn, turn_id, event_type, data, acquire_turn_lock=True
            )

    def list_events_after(
        self, turn_id: str, after_seq: int
    ) -> list[tuple[int, str, dict[str, Any]]]:
        events_tbl = self._table("turn_events")
        with self._read_conn() as conn:
            rows = (
                conn.execute(
                    text(
                        f"""
                        SELECT seq, event_type, data_json
                        FROM {events_tbl}
                        WHERE turn_id = :turn_id AND seq > :after_seq
                        ORDER BY seq ASC
                        """
                    ),
                    {"turn_id": turn_id, "after_seq": after_seq},
                )
                .mappings()
                .all()
            )
        return [
            (int(r["seq"]), str(r["event_type"]), _parse_json(r["data_json"]))
            for r in rows
        ]

    def save_artifact(
        self,
        *,
        employee_id: str,
        filename: str,
        mime_type: str,
        raw_bytes: bytes,
        egress: str,
        version: int = 1,
        prefix: str = "att",
    ) -> dict[str, Any]:
        artifact_id = f"{prefix}-{uuid4().hex[:12]}"
        safe_name = _sanitize_filename(filename)
        storage_path = _write_artifact_bytes(
            self.artifacts_dir, artifact_id, safe_name, raw_bytes
        )
        now = _utc_now_iso()
        artifacts_tbl = self._table("artifacts")
        try:
            with self._tx() as conn:
                conn.execute(
                    text(
                        f"""
                        INSERT INTO {artifacts_tbl}
                            (id, employee_id, filename, mime_type, bytes, version, egress, storage_path, created_at)
                        VALUES
                            (:id, :employee_id, :filename, :mime_type, :bytes, :version, :egress, :storage_path, :created_at)
                        """
                    ),
                    {
                        "id": artifact_id,
                        "employee_id": employee_id,
                        "filename": safe_name,
                        "mime_type": mime_type,
                        "bytes": len(raw_bytes),
                        "version": version,
                        "egress": egress,
                        "storage_path": str(storage_path),
                        "created_at": now,
                    },
                )
        except Exception:
            storage_path.unlink(missing_ok=True)
            raise
        return {
            "id": artifact_id,
            "filename": safe_name,
            "bytes": len(raw_bytes),
            "version": version,
            "egress": egress,
        }

    def get_artifact(
        self, employee_id: str, artifact_id: str
    ) -> tuple[dict[str, Any], str, Path] | None:
        artifacts_tbl = self._table("artifacts")
        with self._read_conn() as conn:
            row = (
                conn.execute(
                    text(
                        f"SELECT * FROM {artifacts_tbl} WHERE id = :artifact_id AND employee_id = :employee_id"
                    ),
                    {"artifact_id": artifact_id, "employee_id": employee_id},
                )
                .mappings()
                .first()
            )
        if row is None:
            return None
        meta = {
            "id": row["id"],
            "filename": row["filename"],
            "bytes": int(row["bytes"]),
            "version": int(row["version"]),
            "egress": row["egress"],
        }
        return meta, str(row["mime_type"]), Path(row["storage_path"])

    def renew_turn_lease(
        self,
        turn_id: str,
        owner_instance_id: str,
        lease_ttl_sec: int = 60,
    ) -> bool:
        if not owner_instance_id:
            return False
        next_expires_at = _compute_lease_expires_at(_utc_now(), lease_ttl_sec)
        turns_tbl = self._table("turns")
        with self._tx() as conn:
            res = conn.execute(
                text(
                    f"""
                    UPDATE {turns_tbl}
                    SET lease_expires_at = :lease_expires_at
                    WHERE id = :turn_id
                      AND owner_instance_id = :owner_instance_id
                      AND status IN ('queued', 'running', 'cancel_requested')
                    """
                ),
                {
                    "lease_expires_at": next_expires_at,
                    "turn_id": turn_id,
                    "owner_instance_id": owner_instance_id,
                },
            )
            return int(res.rowcount or 0) > 0

    def reap_expired_turns(
        self,
        *,
        now_iso: str | None = None,
        owner_instance_id: str | None = None,
    ) -> list[dict[str, Any]]:
        cutoff_iso = _normalize_iso_utc(now_iso) if now_iso is not None else _utc_now_iso()
        error_json = json.dumps(REAPED_TURN_ERROR, ensure_ascii=False)
        turns_tbl = self._table("turns")
        conv_tbl = self._table("conversations")
        reaped: list[dict[str, Any]] = []
        with self._tx() as conn:
            has_owner = owner_instance_id is not None
            params: dict[str, Any] = {"now_iso": cutoff_iso}
            if has_owner:
                params["owner_instance_id"] = owner_instance_id
            rows = (
                conn.execute(
                    text(self._build_reap_candidates_sql(has_owner=has_owner)),
                    params,
                )
                .mappings()
                .all()
            )
            for row in rows:
                turn_id = str(row["id"])
                conv_id = str(row["conversation_id"])
                conn.execute(
                    text(
                        f"""
                        UPDATE {turns_tbl}
                        SET status = 'failed',
                            error_json = :error_json,
                            pending_input_json = NULL,
                            owner_instance_id = NULL,
                            lease_expires_at = NULL
                        WHERE id = :turn_id
                        """
                    ),
                    {"error_json": error_json, "turn_id": turn_id},
                )
                conn.execute(
                    text(
                        f"UPDATE {conv_tbl} SET updated_at = :updated_at, last_turn_status = 'failed' WHERE id = :conversation_id"
                    ),
                    {"updated_at": cutoff_iso, "conversation_id": conv_id},
                )
                updated_row = (
                    conn.execute(
                        text(f"SELECT * FROM {turns_tbl} WHERE id = :turn_id"),
                        {"turn_id": turn_id},
                    )
                    .mappings()
                    .first()
                )
                if updated_row is not None:
                    turn_dict = _mapping_to_turn(updated_row)
                    # Row lock is already held by the SELECT ... FOR UPDATE SKIP LOCKED above.
                    self._append_event_in_tx(
                        conn,
                        turn_id,
                        "terminal",
                        {"turn": turn_dict},
                        acquire_turn_lock=False,
                    )
                    reaped.append(turn_dict)
        return reaped


def create_v1_store(
    *,
    data_dir: Path,
    store_url: str | None = None,
    artifacts_dir: Path | None = None,
    schema: str = "company_v1",
    auto_migrate: bool = False,
    instance_id: str | None = None,
) -> V1StoreProtocol:
    """Create the appropriate ``V1StoreProtocol`` implementation from ``store_url``.

    - Empty ``store_url`` or ``sqlite://...`` selects ``SqliteV1Store``.
    - ``postgresql://...`` / ``postgresql+psycopg://...`` selects ``PostgresV1Store``.
    """
    resolved_data_dir = Path(data_dir)
    resolved_artifacts_dir = (
        Path(artifacts_dir)
        if artifacts_dir is not None
        else (resolved_data_dir / "company_v1_artifacts")
    )
    raw_url = (store_url or "").strip()

    if not raw_url:
        return SqliteV1Store(
            resolved_data_dir / "company_v1.db",
            resolved_artifacts_dir,
            instance_id=instance_id,
        )

    if raw_url.startswith("sqlite://"):
        parsed = make_url(raw_url)
        db_target = parsed.database
        if not db_target:
            resolved_db: Path | str = resolved_data_dir / "company_v1.db"
        elif db_target == ":memory:":
            resolved_db = ":memory:"
        else:
            candidate = Path(db_target)
            resolved_db = (
                candidate if candidate.is_absolute() else (resolved_data_dir / candidate)
            )
        return SqliteV1Store(
            resolved_db,
            resolved_artifacts_dir,
            instance_id=instance_id,
        )

    if raw_url.startswith(("postgresql://", "postgresql+", "postgres://")):
        return PostgresV1Store(
            store_url=raw_url,
            artifacts_dir=resolved_artifacts_dir,
            schema=schema,
            auto_migrate=auto_migrate,
            instance_id=instance_id,
        )

    scheme = raw_url.split(":", 1)[0] if ":" in raw_url else raw_url
    raise ValueError(
        f"Unsupported store_url scheme {scheme!r}; expected sqlite:// or postgresql://"
    )


__all__ = [
    "ACTIVE_TURN_STATUSES",
    "PostgresV1Store",
    "REAPED_TURN_ERROR",
    "SCHEMA_IDENT_RE",
    "SqliteV1Store",
    "TERMINAL_STATUSES",
    "V1StoreProtocol",
    "create_v1_store",
]
