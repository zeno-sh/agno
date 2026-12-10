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
import logging
import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Protocol, Sequence, runtime_checkable
from uuid import uuid4

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.engine.url import make_url

TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "timed_out"})
ACTIVE_TURN_STATUSES: tuple[str, ...] = ("queued", "running", "cancel_requested")
SAFE_FILENAME_RE = re.compile(r"[\x00-\x1f\x7f<>:\"|?*\\/]+")
SCHEMA_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
RESERVED_SCHEMAS = frozenset({"agentos"})

logger = logging.getLogger(__name__)


def _empty_usage_summary(month_prefix: str) -> dict[str, Any]:
    return {
        "month": month_prefix,
        "turns": 0,
        "tokens": {
            "input_tokens": 0,
            "output_tokens": 0,
            "reasoning_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "total_tokens": 0,
        },
        "datasources": {
            "sellersprite_calls": 0,
            "sorftime_credits": 0,
            "sorftime_calls": 0,
        },
        "by_skill": [],
    }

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
    if "usage_json" in keys and row["usage_json"] is not None:
        turn["usage"] = _parse_json(row["usage_json"])
    return turn


def _normalize_usage_ledger_fields(
    tokens: Mapping[str, Any] | None,
    datasources: Sequence[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    tok = tokens if isinstance(tokens, Mapping) else {}
    input_tokens = max(0, int(tok.get("input_tokens") or 0))
    output_tokens = max(0, int(tok.get("output_tokens") or 0))
    reasoning_tokens = max(0, int(tok.get("reasoning_tokens") or 0))
    cache_read_tokens = max(0, int(tok.get("cache_read_tokens") or 0))
    cache_write_tokens = max(0, int(tok.get("cache_write_tokens") or 0))
    raw_total = int(tok.get("total_tokens") or 0)
    total_tokens = max(0, raw_total if raw_total > 0 else (input_tokens + output_tokens))

    sellersprite_calls = 0
    sorftime_credits = 0
    sorftime_calls = 0
    clean_ds: list[dict[str, Any]] = []
    for item in datasources or ():
        if not isinstance(item, Mapping):
            continue
        source = str(item.get("source") or "").strip().lower()
        if not source:
            continue
        api_calls = max(0, int(item.get("api_calls") or 0))
        raw_consumed = item.get("consumed")
        consumed = max(0, int(raw_consumed)) if isinstance(raw_consumed, (int, float)) else api_calls
        default_unit = "积分" if source == "sorftime" else "次"
        unit = str(item.get("unit") or default_unit).strip() or default_unit
        if source == "sellersprite":
            sellersprite_calls += consumed
        elif source == "sorftime":
            sorftime_credits += consumed
            sorftime_calls += api_calls
        ds_entry: dict[str, Any] = {
            "source": source,
            "unit": unit,
            "consumed": consumed,
            "api_calls": api_calls,
        }
        quota_rem = item.get("quota_remaining")
        if isinstance(quota_rem, (int, float)):
            ds_entry["quota_remaining"] = int(quota_rem)
        raw_breakdown = item.get("breakdown")
        if isinstance(raw_breakdown, Sequence) and not isinstance(raw_breakdown, (str, bytes)):
            clean_bd: list[dict[str, Any]] = []
            for bd in raw_breakdown:
                if not isinstance(bd, Mapping):
                    continue
                ep = str(bd.get("endpoint") or "").strip()
                if not ep:
                    continue
                clean_bd.append({
                    "endpoint": ep,
                    "calls": max(0, int(bd.get("calls") or 0)),
                    "consumed": max(0, int(bd.get("consumed") or 0)),
                })
            if clean_bd:
                ds_entry["breakdown"] = clean_bd
        clean_ds.append(ds_entry)

    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "reasoning_tokens": reasoning_tokens,
        "cache_read_tokens": cache_read_tokens,
        "cache_write_tokens": cache_write_tokens,
        "total_tokens": total_tokens,
        "sellersprite_calls": sellersprite_calls,
        "sorftime_credits": sorftime_credits,
        "sorftime_calls": sorftime_calls,
        "datasources_json": json.dumps(clean_ds, ensure_ascii=False),
    }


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
        usage: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None: ...

    def record_turn_usage(
        self,
        *,
        turn_id: str,
        conversation_id: str,
        employee_id: str,
        skill_id: str,
        schedule_id: str | None = None,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        tokens: Mapping[str, Any] | None = None,
        datasources: Sequence[Mapping[str, Any]] | None = None,
        created_at: str | None = None,
    ) -> None: ...

    def summarize_usage(
        self,
        *,
        employee_id: str | None = None,
        month_prefix: str | None = None,
    ) -> dict[str, Any]: ...

    def get_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> dict[str, Any] | None: ...

    def upsert_notification_channel(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        enabled: bool = True,
        name: str = "",
        webhook_url_enc: str,
        webhook_secret_enc: str,
        webhook_masked: str,
        updated_at: str | None = None,
    ) -> dict[str, Any]: ...

    def update_notification_test_result(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        tested_at: str,
        status: str,
        message: str,
    ) -> dict[str, Any] | None: ...

    def delete_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> bool: ...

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
                    usage_json TEXT,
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
                "usage_json",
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
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS usage_ledger (
                    turn_id TEXT PRIMARY KEY REFERENCES turns (id) ON DELETE CASCADE,
                    conversation_id TEXT NOT NULL,
                    employee_id TEXT NOT NULL,
                    skill_id TEXT NOT NULL,
                    schedule_id TEXT,
                    model_id TEXT,
                    reasoning_effort TEXT,
                    input_tokens INTEGER NOT NULL DEFAULT 0,
                    output_tokens INTEGER NOT NULL DEFAULT 0,
                    reasoning_tokens INTEGER NOT NULL DEFAULT 0,
                    cache_read_tokens INTEGER NOT NULL DEFAULT 0,
                    cache_write_tokens INTEGER NOT NULL DEFAULT 0,
                    total_tokens INTEGER NOT NULL DEFAULT 0,
                    sellersprite_calls INTEGER NOT NULL DEFAULT 0,
                    sorftime_credits INTEGER NOT NULL DEFAULT 0,
                    sorftime_calls INTEGER NOT NULL DEFAULT 0,
                    datasources_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_emp_created
                ON usage_ledger (employee_id, created_at DESC)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_created
                ON usage_ledger (created_at DESC)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_skill_created
                ON usage_ledger (skill_id, created_at DESC)
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS notification_channels (
                    employee_id TEXT NOT NULL,
                    channel_type TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    name TEXT NOT NULL DEFAULT '',
                    webhook_url_enc TEXT NOT NULL,
                    webhook_secret_enc TEXT NOT NULL,
                    webhook_masked TEXT NOT NULL,
                    last_tested_at TEXT,
                    last_test_status TEXT,
                    last_test_message TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (employee_id, channel_type)
                )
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
        usage: dict[str, Any] | None = None,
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
            next_usage_json = (
                row["usage_json"]
                if usage is None
                else json.dumps(usage, ensure_ascii=False)
            )
            if is_terminal:
                self._conn.execute(
                    """
                    UPDATE turns
                    SET status = ?, answer = ?, artifacts_json = ?, error_json = ?,
                        usage_json = ?, pending_input_json = NULL, owner_instance_id = NULL, lease_expires_at = NULL
                    WHERE id = ?
                    """,
                    (status, next_answer, next_artifacts_json, next_error_json, next_usage_json, turn_id),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE turns
                    SET status = ?, answer = ?, artifacts_json = ?, error_json = ?,
                        usage_json = ?, pending_input_json = NULL
                    WHERE id = ?
                    """,
                    (status, next_answer, next_artifacts_json, next_error_json, next_usage_json, turn_id),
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

    def record_turn_usage(
        self,
        *,
        turn_id: str,
        conversation_id: str,
        employee_id: str,
        skill_id: str,
        schedule_id: str | None = None,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        tokens: Mapping[str, Any] | None = None,
        datasources: Sequence[Mapping[str, Any]] | None = None,
        created_at: str | None = None,
    ) -> None:
        norm = _normalize_usage_ledger_fields(tokens, datasources)
        ts = _normalize_iso_utc(created_at) if created_at else _utc_now_iso()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO usage_ledger (
                    turn_id, conversation_id, employee_id, skill_id, schedule_id,
                    model_id, reasoning_effort,
                    input_tokens, output_tokens, reasoning_tokens,
                    cache_read_tokens, cache_write_tokens, total_tokens,
                    sellersprite_calls, sorftime_credits, sorftime_calls,
                    datasources_json, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (turn_id) DO UPDATE SET
                    schedule_id = COALESCE(excluded.schedule_id, usage_ledger.schedule_id),
                    model_id = COALESCE(excluded.model_id, usage_ledger.model_id),
                    reasoning_effort = COALESCE(excluded.reasoning_effort, usage_ledger.reasoning_effort),
                    input_tokens = excluded.input_tokens,
                    output_tokens = excluded.output_tokens,
                    reasoning_tokens = excluded.reasoning_tokens,
                    cache_read_tokens = excluded.cache_read_tokens,
                    cache_write_tokens = excluded.cache_write_tokens,
                    total_tokens = excluded.total_tokens,
                    sellersprite_calls = excluded.sellersprite_calls,
                    sorftime_credits = excluded.sorftime_credits,
                    sorftime_calls = excluded.sorftime_calls,
                    datasources_json = excluded.datasources_json
                """,
                (
                    turn_id,
                    conversation_id,
                    employee_id,
                    skill_id,
                    schedule_id,
                    model_id,
                    reasoning_effort,
                    norm["input_tokens"],
                    norm["output_tokens"],
                    norm["reasoning_tokens"],
                    norm["cache_read_tokens"],
                    norm["cache_write_tokens"],
                    norm["total_tokens"],
                    norm["sellersprite_calls"],
                    norm["sorftime_credits"],
                    norm["sorftime_calls"],
                    norm["datasources_json"],
                    ts,
                ),
            )

    def summarize_usage(
        self,
        *,
        employee_id: str | None = None,
        month_prefix: str | None = None,
    ) -> dict[str, Any]:
        clauses: list[str] = []
        params: list[Any] = []
        if employee_id:
            clauses.append("employee_id = ?")
            params.append(employee_id)
        effective_month = (month_prefix or "").strip() or _utc_now().strftime("%Y-%m")
        if month_prefix is not None:
            clauses.append("created_at LIKE ?")
            params.append(f"{effective_month}%")
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            agg = self._conn.execute(
                f"""
                SELECT
                    COUNT(*) AS turns,
                    COALESCE(SUM(input_tokens), 0) AS input_tokens,
                    COALESCE(SUM(output_tokens), 0) AS output_tokens,
                    COALESCE(SUM(reasoning_tokens), 0) AS reasoning_tokens,
                    COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
                    COALESCE(SUM(cache_write_tokens), 0) AS cache_write_tokens,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(sellersprite_calls), 0) AS sellersprite_calls,
                    COALESCE(SUM(sorftime_credits), 0) AS sorftime_credits,
                    COALESCE(SUM(sorftime_calls), 0) AS sorftime_calls
                FROM usage_ledger
                {where_sql}
                """,
                tuple(params),
            ).fetchone()
            skill_rows = self._conn.execute(
                f"""
                SELECT
                    skill_id,
                    COUNT(*) AS turns,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(sellersprite_calls), 0) AS sellersprite_calls,
                    COALESCE(SUM(sorftime_credits), 0) AS sorftime_credits,
                    COALESCE(SUM(sorftime_calls), 0) AS sorftime_calls
                FROM usage_ledger
                {where_sql}
                GROUP BY skill_id
                ORDER BY total_tokens DESC, sorftime_credits DESC, sellersprite_calls DESC, turns DESC, skill_id ASC
                """,
                tuple(params),
            ).fetchall()
        return {
            "month": effective_month,
            "turns": int(agg["turns"] or 0),
            "tokens": {
                "input_tokens": int(agg["input_tokens"] or 0),
                "output_tokens": int(agg["output_tokens"] or 0),
                "reasoning_tokens": int(agg["reasoning_tokens"] or 0),
                "cache_read_tokens": int(agg["cache_read_tokens"] or 0),
                "cache_write_tokens": int(agg["cache_write_tokens"] or 0),
                "total_tokens": int(agg["total_tokens"] or 0),
            },
            "datasources": {
                "sellersprite_calls": int(agg["sellersprite_calls"] or 0),
                "sorftime_credits": int(agg["sorftime_credits"] or 0),
                "sorftime_calls": int(agg["sorftime_calls"] or 0),
            },
            "by_skill": [
                {
                    "skill_id": str(r["skill_id"]),
                    "turns": int(r["turns"] or 0),
                    "total_tokens": int(r["total_tokens"] or 0),
                    "sellersprite_calls": int(r["sellersprite_calls"] or 0),
                    "sorftime_credits": int(r["sorftime_credits"] or 0),
                    "sorftime_calls": int(r["sorftime_calls"] or 0),
                }
                for r in skill_rows
            ],
        }

    def get_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT employee_id, channel_type, enabled, name, webhook_url_enc,
                       webhook_secret_enc, webhook_masked, last_tested_at,
                       last_test_status, last_test_message, updated_at
                FROM notification_channels
                WHERE employee_id = ? AND channel_type = ?
                """,
                (employee_id, channel_type),
            ).fetchone()
        if row is None:
            return None
        return {
            "employee_id": str(row["employee_id"]),
            "channel_type": str(row["channel_type"]),
            "enabled": bool(row["enabled"]),
            "name": str(row["name"] or ""),
            "webhook_url_enc": str(row["webhook_url_enc"]),
            "webhook_secret_enc": str(row["webhook_secret_enc"]),
            "webhook_masked": str(row["webhook_masked"]),
            "last_tested_at": row["last_tested_at"],
            "last_test_status": row["last_test_status"],
            "last_test_message": row["last_test_message"],
            "updated_at": str(row["updated_at"]),
        }

    def upsert_notification_channel(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        enabled: bool = True,
        name: str = "",
        webhook_url_enc: str,
        webhook_secret_enc: str,
        webhook_masked: str,
        updated_at: str | None = None,
    ) -> dict[str, Any]:
        now = _normalize_iso_utc(updated_at) if updated_at else _utc_now_iso()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO notification_channels (
                    employee_id, channel_type, enabled, name, webhook_url_enc,
                    webhook_secret_enc, webhook_masked, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(employee_id, channel_type) DO UPDATE SET
                    enabled = excluded.enabled,
                    name = excluded.name,
                    webhook_url_enc = excluded.webhook_url_enc,
                    webhook_secret_enc = excluded.webhook_secret_enc,
                    webhook_masked = excluded.webhook_masked,
                    updated_at = excluded.updated_at
                """,
                (
                    employee_id,
                    channel_type,
                    1 if enabled else 0,
                    name,
                    webhook_url_enc,
                    webhook_secret_enc,
                    webhook_masked,
                    now,
                ),
            )
        row = self.get_notification_channel(employee_id, channel_type)
        assert row is not None
        return row

    def update_notification_test_result(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        tested_at: str,
        status: str,
        message: str,
    ) -> dict[str, Any] | None:
        norm_ts = _normalize_iso_utc(tested_at)
        with self._lock, self._conn:
            self._conn.execute(
                """
                UPDATE notification_channels
                SET last_tested_at = ?, last_test_status = ?, last_test_message = ?
                WHERE employee_id = ? AND channel_type = ?
                """,
                (norm_ts, status, message, employee_id, channel_type),
            )
        return self.get_notification_channel(employee_id, channel_type)

    def delete_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "DELETE FROM notification_channels WHERE employee_id = ? AND channel_type = ?",
                (employee_id, channel_type),
            )
            return int(cur.rowcount or 0) > 0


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
        self._usage_schema_lock = threading.Lock()
        self._usage_schema_checked = bool(auto_migrate)
        self._notify_schema_lock = threading.Lock()
        self._notify_schema_checked = bool(auto_migrate)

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
        usage_tbl = self._table("usage_ledger")
        notify_tbl = self._table("notification_channels")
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
                    usage_json TEXT,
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
                f"""
                CREATE TABLE IF NOT EXISTS {usage_tbl} (
                    turn_id TEXT PRIMARY KEY REFERENCES {turns_tbl} (id) ON DELETE CASCADE,
                    conversation_id TEXT NOT NULL,
                    employee_id TEXT NOT NULL,
                    skill_id TEXT NOT NULL,
                    schedule_id TEXT,
                    model_id TEXT,
                    reasoning_effort TEXT,
                    input_tokens BIGINT NOT NULL DEFAULT 0,
                    output_tokens BIGINT NOT NULL DEFAULT 0,
                    reasoning_tokens BIGINT NOT NULL DEFAULT 0,
                    cache_read_tokens BIGINT NOT NULL DEFAULT 0,
                    cache_write_tokens BIGINT NOT NULL DEFAULT 0,
                    total_tokens BIGINT NOT NULL DEFAULT 0,
                    sellersprite_calls BIGINT NOT NULL DEFAULT 0,
                    sorftime_credits BIGINT NOT NULL DEFAULT 0,
                    sorftime_calls BIGINT NOT NULL DEFAULT 0,
                    datasources_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL
                )
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_emp_created
                ON {usage_tbl} (employee_id, created_at DESC)
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_created
                ON {usage_tbl} (created_at DESC)
                """,
                f"""
                CREATE INDEX IF NOT EXISTS idx_usage_ledger_skill_created
                ON {usage_tbl} (skill_id, created_at DESC)
                """,
                f"""
                CREATE TABLE IF NOT EXISTS {notify_tbl} (
                    employee_id TEXT NOT NULL,
                    channel_type TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    name TEXT NOT NULL DEFAULT '',
                    webhook_url_enc TEXT NOT NULL,
                    webhook_secret_enc TEXT NOT NULL,
                    webhook_masked TEXT NOT NULL,
                    last_tested_at TEXT,
                    last_test_status TEXT,
                    last_test_message TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (employee_id, channel_type)
                )
                """,
            ]
        )
        return [stmt.strip() for stmt in stmts]

    def ensure_schema(self) -> None:
        """Execute idempotent schema/table creation (invoked only when ``auto_migrate=True``)."""
        turns_tbl = self._table("turns")
        with self._tx() as conn:
            for stmt in self.build_ddl_statements():
                conn.execute(text(stmt))
            if self._is_postgres:
                conn.execute(text(f"ALTER TABLE {turns_tbl} ADD COLUMN IF NOT EXISTS usage_json TEXT"))
            else:
                cols = {
                    str(r["name"])
                    for r in conn.execute(text("PRAGMA table_info(turns)")).mappings().all()
                }
                if "usage_json" not in cols:
                    conn.execute(text("ALTER TABLE turns ADD COLUMN usage_json TEXT"))
        self._usage_schema_checked = True
        self._notify_schema_checked = True

    def ensure_usage_schema(self) -> bool:
        """Idempotently ensure ``turns.usage_json`` and ``usage_ledger`` exist when ``turns`` is already initialized."""
        if not hasattr(self._engine, "begin"):
            return False
        turns_tbl = self._table("turns")
        usage_tbl = self._table("usage_ledger")
        try:
            with self._tx() as conn:
                conn.execute(text(f"SELECT 1 FROM {turns_tbl} LIMIT 0"))
                if self._is_postgres:
                    conn.execute(
                        text(f"ALTER TABLE {turns_tbl} ADD COLUMN IF NOT EXISTS usage_json TEXT")
                    )
                else:
                    cols = {
                        str(r["name"])
                        for r in conn.execute(text("PRAGMA table_info(turns)")).mappings().all()
                    }
                    if "usage_json" not in cols:
                        conn.execute(text("ALTER TABLE turns ADD COLUMN usage_json TEXT"))
                col_type = "BIGINT" if self._is_postgres else "INTEGER"
                conn.execute(
                    text(
                        f"""
                        CREATE TABLE IF NOT EXISTS {usage_tbl} (
                            turn_id TEXT PRIMARY KEY REFERENCES {turns_tbl} (id) ON DELETE CASCADE,
                            conversation_id TEXT NOT NULL,
                            employee_id TEXT NOT NULL,
                            skill_id TEXT NOT NULL,
                            schedule_id TEXT,
                            model_id TEXT,
                            reasoning_effort TEXT,
                            input_tokens {col_type} NOT NULL DEFAULT 0,
                            output_tokens {col_type} NOT NULL DEFAULT 0,
                            reasoning_tokens {col_type} NOT NULL DEFAULT 0,
                            cache_read_tokens {col_type} NOT NULL DEFAULT 0,
                            cache_write_tokens {col_type} NOT NULL DEFAULT 0,
                            total_tokens {col_type} NOT NULL DEFAULT 0,
                            sellersprite_calls {col_type} NOT NULL DEFAULT 0,
                            sorftime_credits {col_type} NOT NULL DEFAULT 0,
                            sorftime_calls {col_type} NOT NULL DEFAULT 0,
                            datasources_json TEXT NOT NULL DEFAULT '[]',
                            created_at TEXT NOT NULL
                        )
                        """
                    )
                )
                conn.execute(
                    text(
                        f"CREATE INDEX IF NOT EXISTS idx_usage_ledger_emp_created ON {usage_tbl} (employee_id, created_at DESC)"
                    )
                )
                conn.execute(
                    text(
                        f"CREATE INDEX IF NOT EXISTS idx_usage_ledger_created ON {usage_tbl} (created_at DESC)"
                    )
                )
                conn.execute(
                    text(
                        f"CREATE INDEX IF NOT EXISTS idx_usage_ledger_skill_created ON {usage_tbl} (skill_id, created_at DESC)"
                    )
                )
            return True
        except Exception:
            logger.warning(
                "Incremental usage schema ensure on %s skipped or lacked DDL privilege",
                usage_tbl,
                exc_info=True,
            )
            return False

    def _ensure_usage_schema_once(self) -> None:
        if self._usage_schema_checked:
            return
        with self._usage_schema_lock:
            if self._usage_schema_checked:
                return
            self.ensure_usage_schema()
            self._usage_schema_checked = True

    def ensure_notifications_schema(self) -> bool:
        """Idempotently ensure ``notification_channels`` exists on live schema."""
        if not hasattr(self._engine, "begin"):
            return False
        notify_tbl = self._table("notification_channels")
        try:
            with self._tx() as conn:
                conn.execute(
                    text(
                        f"""
                        CREATE TABLE IF NOT EXISTS {notify_tbl} (
                            employee_id TEXT NOT NULL,
                            channel_type TEXT NOT NULL,
                            enabled INTEGER NOT NULL DEFAULT 1,
                            name TEXT NOT NULL DEFAULT '',
                            webhook_url_enc TEXT NOT NULL,
                            webhook_secret_enc TEXT NOT NULL,
                            webhook_masked TEXT NOT NULL,
                            last_tested_at TEXT,
                            last_test_status TEXT,
                            last_test_message TEXT,
                            updated_at TEXT NOT NULL,
                            PRIMARY KEY (employee_id, channel_type)
                        )
                        """
                    )
                )
            return True
        except Exception:
            logger.warning(
                "Incremental notification_channels schema ensure on %s skipped or lacked DDL privilege",
                notify_tbl,
                exc_info=True,
            )
            return False

    def _ensure_notifications_schema_once(self) -> None:
        if self._notify_schema_checked:
            return
        with self._notify_schema_lock:
            if self._notify_schema_checked:
                return
            self.ensure_notifications_schema()
            self._notify_schema_checked = True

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
        usage: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        if usage is not None:
            self._ensure_usage_schema_once()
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
            has_usage_col = "usage_json" in row.keys()
            prev_usage_json = row["usage_json"] if has_usage_col else None
            next_usage_json = (
                prev_usage_json
                if usage is None
                else json.dumps(usage, ensure_ascii=False)
            )
            usage_set_sql = "usage_json = :usage_json,\n                            " if has_usage_col else ""
            params: dict[str, Any] = {
                "status": status,
                "answer": next_answer,
                "artifacts_json": next_artifacts_json,
                "error_json": next_error_json,
                "turn_id": turn_id,
            }
            if has_usage_col:
                params["usage_json"] = next_usage_json
            if is_terminal:
                conn.execute(
                    text(
                        f"""
                        UPDATE {turns_tbl}
                        SET status = :status,
                            answer = :answer,
                            artifacts_json = :artifacts_json,
                            error_json = :error_json,
                            {usage_set_sql}pending_input_json = NULL,
                            owner_instance_id = NULL,
                            lease_expires_at = NULL
                        WHERE id = :turn_id
                        """
                    ),
                    params,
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
                            {usage_set_sql}pending_input_json = NULL
                        WHERE id = :turn_id
                        """
                    ),
                    params,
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

    def record_turn_usage(
        self,
        *,
        turn_id: str,
        conversation_id: str,
        employee_id: str,
        skill_id: str,
        schedule_id: str | None = None,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        tokens: Mapping[str, Any] | None = None,
        datasources: Sequence[Mapping[str, Any]] | None = None,
        created_at: str | None = None,
    ) -> None:
        self._ensure_usage_schema_once()
        norm = _normalize_usage_ledger_fields(tokens, datasources)
        ts = _normalize_iso_utc(created_at) if created_at else _utc_now_iso()
        usage_tbl = self._table("usage_ledger")
        with self._tx() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO {usage_tbl} (
                        turn_id, conversation_id, employee_id, skill_id, schedule_id,
                        model_id, reasoning_effort,
                        input_tokens, output_tokens, reasoning_tokens,
                        cache_read_tokens, cache_write_tokens, total_tokens,
                        sellersprite_calls, sorftime_credits, sorftime_calls,
                        datasources_json, created_at
                    )
                    VALUES (
                        :turn_id, :conversation_id, :employee_id, :skill_id, :schedule_id,
                        :model_id, :reasoning_effort,
                        :input_tokens, :output_tokens, :reasoning_tokens,
                        :cache_read_tokens, :cache_write_tokens, :total_tokens,
                        :sellersprite_calls, :sorftime_credits, :sorftime_calls,
                        :datasources_json, :created_at
                    )
                    ON CONFLICT (turn_id) DO UPDATE SET
                        schedule_id = COALESCE(excluded.schedule_id, usage_ledger.schedule_id),
                        model_id = COALESCE(excluded.model_id, usage_ledger.model_id),
                        reasoning_effort = COALESCE(excluded.reasoning_effort, usage_ledger.reasoning_effort),
                        input_tokens = excluded.input_tokens,
                        output_tokens = excluded.output_tokens,
                        reasoning_tokens = excluded.reasoning_tokens,
                        cache_read_tokens = excluded.cache_read_tokens,
                        cache_write_tokens = excluded.cache_write_tokens,
                        total_tokens = excluded.total_tokens,
                        sellersprite_calls = excluded.sellersprite_calls,
                        sorftime_credits = excluded.sorftime_credits,
                        sorftime_calls = excluded.sorftime_calls,
                        datasources_json = excluded.datasources_json
                    """
                ),
                {
                    "turn_id": turn_id,
                    "conversation_id": conversation_id,
                    "employee_id": employee_id,
                    "skill_id": skill_id,
                    "schedule_id": schedule_id,
                    "model_id": model_id,
                    "reasoning_effort": reasoning_effort,
                    "input_tokens": norm["input_tokens"],
                    "output_tokens": norm["output_tokens"],
                    "reasoning_tokens": norm["reasoning_tokens"],
                    "cache_read_tokens": norm["cache_read_tokens"],
                    "cache_write_tokens": norm["cache_write_tokens"],
                    "total_tokens": norm["total_tokens"],
                    "sellersprite_calls": norm["sellersprite_calls"],
                    "sorftime_credits": norm["sorftime_credits"],
                    "sorftime_calls": norm["sorftime_calls"],
                    "datasources_json": norm["datasources_json"],
                    "created_at": ts,
                },
            )

    def summarize_usage(
        self,
        *,
        employee_id: str | None = None,
        month_prefix: str | None = None,
    ) -> dict[str, Any]:
        self._ensure_usage_schema_once()
        usage_tbl = self._table("usage_ledger")
        clauses: list[str] = []
        params: dict[str, Any] = {}
        if employee_id:
            clauses.append("employee_id = :employee_id")
            params["employee_id"] = employee_id
        effective_month = (month_prefix or "").strip() or _utc_now().strftime("%Y-%m")
        if month_prefix is not None:
            clauses.append("created_at LIKE :month_pattern")
            params["month_pattern"] = f"{effective_month}%"
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        try:
            with self._read_conn() as conn:
                agg = (
                    conn.execute(
                        text(
                            f"""
                            SELECT
                                COUNT(*) AS turns,
                                COALESCE(SUM(input_tokens), 0) AS input_tokens,
                                COALESCE(SUM(output_tokens), 0) AS output_tokens,
                                COALESCE(SUM(reasoning_tokens), 0) AS reasoning_tokens,
                                COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
                                COALESCE(SUM(cache_write_tokens), 0) AS cache_write_tokens,
                                COALESCE(SUM(total_tokens), 0) AS total_tokens,
                                COALESCE(SUM(sellersprite_calls), 0) AS sellersprite_calls,
                                COALESCE(SUM(sorftime_credits), 0) AS sorftime_credits,
                                COALESCE(SUM(sorftime_calls), 0) AS sorftime_calls
                            FROM {usage_tbl}
                            {where_sql}
                            """
                        ),
                        params,
                    )
                    .mappings()
                    .one()
                )
                skill_rows = (
                    conn.execute(
                        text(
                            f"""
                            SELECT
                                skill_id,
                                COUNT(*) AS turns,
                                COALESCE(SUM(total_tokens), 0) AS total_tokens,
                                COALESCE(SUM(sellersprite_calls), 0) AS sellersprite_calls,
                                COALESCE(SUM(sorftime_credits), 0) AS sorftime_credits,
                                COALESCE(SUM(sorftime_calls), 0) AS sorftime_calls
                            FROM {usage_tbl}
                            {where_sql}
                            GROUP BY skill_id
                            ORDER BY total_tokens DESC, sorftime_credits DESC, sellersprite_calls DESC, turns DESC, skill_id ASC
                            """
                        ),
                        params,
                    )
                    .mappings()
                    .all()
                )
        except Exception:
            logger.warning(
                "summarize_usage on %s failed; returning zeroed usage summary",
                usage_tbl,
                exc_info=True,
            )
            return _empty_usage_summary(effective_month)
        return {
            "month": effective_month,
            "turns": int(agg["turns"] or 0),
            "tokens": {
                "input_tokens": int(agg["input_tokens"] or 0),
                "output_tokens": int(agg["output_tokens"] or 0),
                "reasoning_tokens": int(agg["reasoning_tokens"] or 0),
                "cache_read_tokens": int(agg["cache_read_tokens"] or 0),
                "cache_write_tokens": int(agg["cache_write_tokens"] or 0),
                "total_tokens": int(agg["total_tokens"] or 0),
            },
            "datasources": {
                "sellersprite_calls": int(agg["sellersprite_calls"] or 0),
                "sorftime_credits": int(agg["sorftime_credits"] or 0),
                "sorftime_calls": int(agg["sorftime_calls"] or 0),
            },
            "by_skill": [
                {
                    "skill_id": str(r["skill_id"]),
                    "turns": int(r["turns"] or 0),
                    "total_tokens": int(r["total_tokens"] or 0),
                    "sellersprite_calls": int(r["sellersprite_calls"] or 0),
                    "sorftime_credits": int(r["sorftime_credits"] or 0),
                    "sorftime_calls": int(r["sorftime_calls"] or 0),
                }
                for r in skill_rows
            ],
        }

    def get_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> dict[str, Any] | None:
        self._ensure_notifications_schema_once()
        notify_tbl = self._table("notification_channels")
        with self._read_conn() as conn:
            row = (
                conn.execute(
                    text(
                        f"""
                        SELECT employee_id, channel_type, enabled, name, webhook_url_enc,
                               webhook_secret_enc, webhook_masked, last_tested_at,
                               last_test_status, last_test_message, updated_at
                        FROM {notify_tbl}
                        WHERE employee_id = :employee_id AND channel_type = :channel_type
                        """
                    ),
                    {"employee_id": employee_id, "channel_type": channel_type},
                )
                .mappings()
                .first()
            )
        if row is None:
            return None
        return {
            "employee_id": str(row["employee_id"]),
            "channel_type": str(row["channel_type"]),
            "enabled": bool(row["enabled"]),
            "name": str(row["name"] or ""),
            "webhook_url_enc": str(row["webhook_url_enc"]),
            "webhook_secret_enc": str(row["webhook_secret_enc"]),
            "webhook_masked": str(row["webhook_masked"]),
            "last_tested_at": row["last_tested_at"],
            "last_test_status": row["last_test_status"],
            "last_test_message": row["last_test_message"],
            "updated_at": _coerce_timestamp(row["updated_at"]),
        }

    def upsert_notification_channel(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        enabled: bool = True,
        name: str = "",
        webhook_url_enc: str,
        webhook_secret_enc: str,
        webhook_masked: str,
        updated_at: str | None = None,
    ) -> dict[str, Any]:
        self._ensure_notifications_schema_once()
        notify_tbl = self._table("notification_channels")
        now = _normalize_iso_utc(updated_at) if updated_at else _utc_now_iso()
        with self._tx() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO {notify_tbl} (
                        employee_id, channel_type, enabled, name, webhook_url_enc,
                        webhook_secret_enc, webhook_masked, updated_at
                    ) VALUES (
                        :employee_id, :channel_type, :enabled, :name, :webhook_url_enc,
                        :webhook_secret_enc, :webhook_masked, :updated_at
                    )
                    ON CONFLICT (employee_id, channel_type) DO UPDATE SET
                        enabled = EXCLUDED.enabled,
                        name = EXCLUDED.name,
                        webhook_url_enc = EXCLUDED.webhook_url_enc,
                        webhook_secret_enc = EXCLUDED.webhook_secret_enc,
                        webhook_masked = EXCLUDED.webhook_masked,
                        updated_at = EXCLUDED.updated_at
                    """
                ),
                {
                    "employee_id": employee_id,
                    "channel_type": channel_type,
                    "enabled": 1 if enabled else 0,
                    "name": name,
                    "webhook_url_enc": webhook_url_enc,
                    "webhook_secret_enc": webhook_secret_enc,
                    "webhook_masked": webhook_masked,
                    "updated_at": now,
                },
            )
        row = self.get_notification_channel(employee_id, channel_type)
        assert row is not None
        return row

    def update_notification_test_result(
        self,
        *,
        employee_id: str,
        channel_type: str = "feishu",
        tested_at: str,
        status: str,
        message: str,
    ) -> dict[str, Any] | None:
        self._ensure_notifications_schema_once()
        notify_tbl = self._table("notification_channels")
        norm_ts = _normalize_iso_utc(tested_at)
        with self._tx() as conn:
            conn.execute(
                text(
                    f"""
                    UPDATE {notify_tbl}
                    SET last_tested_at = :tested_at,
                        last_test_status = :status,
                        last_test_message = :message
                    WHERE employee_id = :employee_id AND channel_type = :channel_type
                    """
                ),
                {
                    "tested_at": norm_ts,
                    "status": status,
                    "message": message,
                    "employee_id": employee_id,
                    "channel_type": channel_type,
                },
            )
        return self.get_notification_channel(employee_id, channel_type)

    def delete_notification_channel(
        self, employee_id: str, channel_type: str = "feishu"
    ) -> bool:
        self._ensure_notifications_schema_once()
        notify_tbl = self._table("notification_channels")
        with self._tx() as conn:
            res = conn.execute(
                text(
                    f"DELETE FROM {notify_tbl} WHERE employee_id = :employee_id AND channel_type = :channel_type"
                ),
                {"employee_id": employee_id, "channel_type": channel_type},
            )
            return int(res.rowcount or 0) > 0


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
