"""Unit tests for the /v1 durable storage abstraction (SQLite WAL + PostgreSQL Core)."""

from __future__ import annotations

import re
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.pool import StaticPool

MVP_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_DIR = MVP_ROOT / "runtime"
MIGRATION_SQL_PATH = MVP_ROOT / "production" / "migrations" / "001_company_v1_pg.sql"

if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

import v1_store  # noqa: E402
from v1_store import (  # noqa: E402
    PostgresV1Store,
    SqliteV1Store,
    V1StoreProtocol,
    create_v1_store,
)

SAMPLE_SKILL_SPEC = {
    "id": "calculator-agent",
    "version": "1.0.0",
    "name": "计算器",
    "egress": "byok_allowed",
}


def _iso_offset(seconds: int) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _new_shared_sqlite_engine():
    return create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


class TestSqliteV1Store(unittest.TestCase):
    """Verify full CRUD, idempotency, SSE replay, artifacts, and legacy DB migration on SQLite WAL."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.db_path = self.tmp_dir / "company_v1.db"
        self.artifacts_dir = self.tmp_dir / "company_v1_artifacts"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_protocol_and_crud_lifecycle(self) -> None:
        store = SqliteV1Store(self.db_path, self.artifacts_dir, instance_id="node-1")
        try:
            self.assertIsInstance(store, V1StoreProtocol)
            self.assertEqual(store.backend_name, "sqlite")

            # Verify WAL journal mode is active
            mode = store._conn.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(str(mode).lower(), "wal")

            conv1 = store.create_conversation("emp-1", SAMPLE_SKILL_SPEC)
            conv2 = store.create_conversation("emp-1", SAMPLE_SKILL_SPEC)
            store.create_conversation("emp-2", SAMPLE_SKILL_SPEC)

            self.assertTrue(conv1["id"].startswith("conv-"))
            self.assertEqual(conv1["turns"], [])
            self.assertNotIn("last_turn_status", conv1)

            # Pagination & employee isolation
            page1 = store.list_conversations("emp-1", offset=0, limit=1)
            self.assertEqual(len(page1["conversations"]), 1)
            self.assertEqual(page1["conversations"][0]["id"], conv2["id"])
            self.assertEqual(page1["next_cursor"], "1")

            page2 = store.list_conversations("emp-1", offset=1, limit=1)
            self.assertEqual(len(page2["conversations"]), 1)
            self.assertEqual(page2["conversations"][0]["id"], conv1["id"])
            self.assertNotIn("next_cursor", page2)

            self.assertIsNone(store.get_conversation("emp-2", conv1["id"]))

            # Create turn with runtime fields and title update
            turn = store.create_turn(
                employee_id="emp-1",
                conversation_id=conv1["id"],
                message="请计算",
                inputs={"expression": "(0.1+0.2)*10"},
                attachments=[],
                egress="byok_allowed",
                idempotency_key="idem-001",
                request_fingerprint="fp-abc",
                model_id="glm-5.4",
                reasoning_effort="max",
                updated_title="计算器 · 请计算",
            )
            self.assertEqual(turn["status"], "running")
            self.assertEqual(turn["model_id"], "glm-5.4")
            self.assertEqual(turn["reasoning_effort"], "max")
            # Internal coordination columns must not leak into public /v1 turn dict
            self.assertNotIn("owner_instance_id", turn)
            self.assertNotIn("lease_expires_at", turn)

            # DB row records owner_instance_id & lease_expires_at
            raw_row = store._conn.execute(
                "SELECT owner_instance_id, lease_expires_at FROM turns WHERE id = ?",
                (turn["id"],),
            ).fetchone()
            self.assertEqual(raw_row["owner_instance_id"], "node-1")
            self.assertIsNotNone(raw_row["lease_expires_at"])

            # Idempotency lookup
            found = store.find_turn_by_idempotency("emp-1", conv1["id"], "idem-001")
            self.assertIsNotNone(found)
            assert found is not None
            self.assertEqual(found[0]["id"], turn["id"])
            self.assertEqual(found[1], "fp-abc")
            self.assertIsNone(store.find_turn_by_idempotency("emp-2", conv1["id"], "idem-001"))

            # Duplicate idempotency key in same conversation is rejected at DB level
            with self.assertRaises(sqlite3.IntegrityError):
                store.create_turn(
                    employee_id="emp-1",
                    conversation_id=conv1["id"],
                    message="dup",
                    inputs={},
                    attachments=[],
                    egress="byok_allowed",
                    idempotency_key="idem-001",
                    request_fingerprint="fp-dup",
                )

            # Non-terminal update preserves lease ownership
            cancelling = store.update_turn(turn["id"], status="cancel_requested")
            self.assertIsNotNone(cancelling)
            assert cancelling is not None
            self.assertEqual(cancelling["status"], "cancel_requested")
            raw_mid = store._conn.execute(
                "SELECT owner_instance_id, lease_expires_at FROM turns WHERE id = ?",
                (turn["id"],),
            ).fetchone()
            self.assertEqual(raw_mid["owner_instance_id"], "node-1")
            self.assertIsNotNone(raw_mid["lease_expires_at"])

            # Terminal update clears lease ownership and persists answer/artifacts
            done = store.update_turn(
                turn["id"],
                status="succeeded",
                answer="3",
                artifacts=[{"id": "art-1", "filename": "out.txt", "bytes": 1, "version": 1, "egress": "byok_allowed"}],
            )
            self.assertIsNotNone(done)
            assert done is not None
            self.assertEqual(done["status"], "succeeded")
            self.assertEqual(done["answer"], "3")
            self.assertEqual(len(done["artifacts"]), 1)

            raw_done = store._conn.execute(
                "SELECT owner_instance_id, lease_expires_at FROM turns WHERE id = ?",
                (turn["id"],),
            ).fetchone()
            self.assertIsNone(raw_done["owner_instance_id"])
            self.assertIsNone(raw_done["lease_expires_at"])

            self.assertIsNone(store.update_turn("turn-nonexistent", status="failed"))
            self.assertIsNone(store.get_turn("emp-2", turn["id"]))
            self.assertEqual(store.get_turn("emp-1", turn["id"])["answer"], "3")

            detail = store.get_conversation("emp-1", conv1["id"])
            self.assertIsNotNone(detail)
            assert detail is not None
            self.assertEqual(detail["title"], "计算器 · 请计算")
            self.assertEqual(detail["last_turn_status"], "succeeded")
            self.assertEqual(len(detail["turns"]), 1)

            # SSE events and cursor replay
            seq1 = store.append_event(turn["id"], "stage", {"stage": "model"})
            seq2 = store.append_event(turn["id"], "delta", {"text": "3"})
            seq3 = store.append_event(turn["id"], "terminal", {"turn": done})
            self.assertEqual([seq1, seq2, seq3], [1, 2, 3])
            self.assertEqual(
                [ev[0] for ev in store.list_events_after(turn["id"], 0)],
                [1, 2, 3],
            )
            replayed = store.list_events_after(turn["id"], 1)
            self.assertEqual([(s, t) for s, t, _ in replayed], [(2, "delta"), (3, "terminal")])

            # Artifact save, filename sanitization, and employee isolation
            meta = store.save_artifact(
                employee_id="emp-1",
                filename="../../secret:report?.csv",
                mime_type="text/csv",
                raw_bytes=b"a,b\n1,2\n",
                egress="display_only",
                version=2,
                prefix="out",
            )
            self.assertTrue(meta["id"].startswith("out-"))
            self.assertNotIn("/", meta["filename"])
            self.assertNotIn("..", meta["filename"])
            self.assertEqual(meta["bytes"], 8)
            self.assertEqual(meta["version"], 2)

            got = store.get_artifact("emp-1", meta["id"])
            self.assertIsNotNone(got)
            assert got is not None
            got_meta, got_mime, got_path = got
            self.assertEqual(got_meta, meta)
            self.assertEqual(got_mime, "text/csv")
            self.assertEqual(got_path.read_bytes(), b"a,b\n1,2\n")
            self.assertIsNone(store.get_artifact("emp-2", meta["id"]))
        finally:
            store.close()

    def test_legacy_sqlite_db_smooth_migration(self) -> None:
        """Legacy company_v1.db lacking lease/model columns upgrades in place without losing history."""
        conn = sqlite3.connect(str(self.db_path))
        with conn:
            conn.execute(
                """
                CREATE TABLE conversations (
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
            conn.execute(
                """
                CREATE TABLE turns (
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
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE turn_events (
                    turn_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    data_json TEXT NOT NULL,
                    PRIMARY KEY (turn_id, seq)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE artifacts (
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
            conn.execute(
                "INSERT INTO conversations VALUES ('conv-old', 'emp-legacy', 'calculator-agent', '1.0.0', '旧会话', '2026-11-25T10:00:00.000000Z', 'running')"
            )
            conn.execute(
                """
                INSERT INTO turns VALUES (
                    'turn-old-ok', 'conv-old', 'emp-legacy', 'succeeded', '1+1', '{}', '[]',
                    '2', '[]', 'byok_allowed', NULL, NULL, NULL, NULL, '2026-11-25T10:00:00.000000Z'
                )
                """
            )
            conn.execute(
                """
                INSERT INTO turns VALUES (
                    'turn-old-running', 'conv-old', 'emp-legacy', 'running', '2+2', '{}', '[]',
                    NULL, '[]', 'byok_allowed', NULL, NULL, NULL, NULL, '2026-11-25T10:01:00.000000Z'
                )
                """
            )
        conn.close()

        store = SqliteV1Store(self.db_path, self.artifacts_dir, recover_on_init=True)
        try:
            cols = {
                str(r["name"])
                for r in store._conn.execute("PRAGMA table_info(turns)").fetchall()
            }
            self.assertTrue(
                {"model_id", "reasoning_effort", "owner_instance_id", "lease_expires_at"}.issubset(cols)
            )

            # Completed historical turn remains intact
            ok_turn = store.get_turn("emp-legacy", "turn-old-ok")
            self.assertIsNotNone(ok_turn)
            assert ok_turn is not None
            self.assertEqual(ok_turn["status"], "succeeded")
            self.assertEqual(ok_turn["answer"], "2")

            # Interrupted legacy turn (owner_instance_id IS NULL) is recovered with terminal event
            failed_turn = store.get_turn("emp-legacy", "turn-old-running")
            self.assertIsNotNone(failed_turn)
            assert failed_turn is not None
            self.assertEqual(failed_turn["status"], "failed")
            self.assertTrue(failed_turn["error"]["retryable"])
            events = store.list_events_after("turn-old-running", 0)
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0][1], "terminal")
            self.assertEqual(events[0][2]["turn"]["status"], "failed")
        finally:
            store.close()


class TestMultiReplicaLeaseSafety(unittest.TestCase):
    """Verify multi-replica lease isolation, renewal ownership, and idempotent reaping."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_multi_replica_lease_suite(
        self,
        replica_a: V1StoreProtocol,
        replica_b: V1StoreProtocol,
    ) -> None:
        conv = replica_a.create_conversation("emp-1", SAMPLE_SKILL_SPEC)
        turn_a = replica_a.create_turn(
            employee_id="emp-1",
            conversation_id=conv["id"],
            message="replica-a task",
            inputs={},
            attachments=[],
            egress="byok_allowed",
            idempotency_key=None,
            request_fingerprint="fp-a",
            owner_instance_id="replica-a",
            lease_ttl_sec=60,
        )
        turn_b = replica_b.create_turn(
            employee_id="emp-1",
            conversation_id=conv["id"],
            message="replica-b task",
            inputs={},
            attachments=[],
            egress="byok_allowed",
            idempotency_key=None,
            request_fingerprint="fp-b",
            owner_instance_id="replica-b",
            lease_ttl_sec=60,
        )

        # 1. Non-owner cannot renew Replica A's lease; owner succeeds
        self.assertFalse(replica_b.renew_turn_lease(turn_a["id"], "replica-b", lease_ttl_sec=120))
        self.assertFalse(replica_b.renew_turn_lease(turn_a["id"], "", lease_ttl_sec=120))
        self.assertTrue(replica_a.renew_turn_lease(turn_a["id"], "replica-a", lease_ttl_sec=180))

        # 2. Replica B restarts and reaps with owner_instance_id='replica-b':
        #    MUST reap replica-b's own turn, MUST NOT touch Replica A's healthy running turn.
        reaped_b = replica_b.reap_expired_turns(owner_instance_id="replica-b")
        self.assertEqual([t["id"] for t in reaped_b], [turn_b["id"]])
        self.assertEqual(reaped_b[0]["status"], "failed")
        self.assertTrue(reaped_b[0]["error"]["retryable"])

        still_alive_a = replica_a.get_turn("emp-1", turn_a["id"])
        self.assertIsNotNone(still_alive_a)
        assert still_alive_a is not None
        self.assertEqual(still_alive_a["status"], "running")
        self.assertEqual(replica_a.list_events_after(turn_a["id"], 0), [])

        # Reaped turn_b received a terminal event and rejects further lease renewal
        events_b = replica_b.list_events_after(turn_b["id"], 0)
        self.assertEqual(len(events_b), 1)
        self.assertEqual(events_b[0][1], "terminal")
        self.assertEqual(events_b[0][2]["turn"]["id"], turn_b["id"])
        self.assertFalse(replica_b.renew_turn_lease(turn_b["id"], "replica-b", lease_ttl_sec=60))

        # 3. Global patrol before Replica A's renewed 180s lease expires leaves turn_a running
        mid_future = _iso_offset(90)
        self.assertEqual(replica_b.reap_expired_turns(now_iso=mid_future), [])
        self.assertEqual(replica_a.get_turn("emp-1", turn_a["id"])["status"], "running")

        # 4. Once Replica A's lease expires, Replica B reaps it cleanly and writes terminal event
        after_expiry = _iso_offset(300)
        reaped_a = replica_b.reap_expired_turns(
            now_iso=after_expiry, owner_instance_id="replica-b"
        )
        self.assertEqual([t["id"] for t in reaped_a], [turn_a["id"]])
        self.assertEqual(reaped_a[0]["status"], "failed")
        self.assertTrue(reaped_a[0]["error"]["retryable"])
        events_a = replica_a.list_events_after(turn_a["id"], 0)
        self.assertEqual(len(events_a), 1)
        self.assertEqual(events_a[0][1], "terminal")
        self.assertEqual(events_a[0][2]["turn"]["status"], "failed")

        # 5. Reaping again is strictly idempotent and writes no duplicate terminal event
        self.assertEqual(
            replica_b.reap_expired_turns(
                now_iso=after_expiry, owner_instance_id="replica-b"
            ),
            [],
        )
        self.assertEqual(len(replica_a.list_events_after(turn_a["id"], 0)), 1)

    def test_multi_replica_safety_on_sqlite_store(self) -> None:
        db_path = self.tmp_dir / "shared.db"
        artifacts_dir = self.tmp_dir / "artifacts"
        replica_a = SqliteV1Store(
            db_path, artifacts_dir, recover_on_init=False, instance_id="replica-a"
        )
        replica_b = SqliteV1Store(
            db_path, artifacts_dir, recover_on_init=False, instance_id="replica-b"
        )
        try:
            self._run_multi_replica_lease_suite(replica_a, replica_b)
        finally:
            replica_a.close()
            replica_b.close()

    def test_multi_replica_safety_on_postgres_store_shared_engine(self) -> None:
        shared_engine = _new_shared_sqlite_engine()
        artifacts_dir = self.tmp_dir / "shared_artifacts"
        replica_a = PostgresV1Store(
            artifacts_dir=artifacts_dir,
            schema=None,
            auto_migrate=True,
            instance_id="replica-a",
            engine=shared_engine,
        )
        replica_b = PostgresV1Store(
            artifacts_dir=artifacts_dir,
            schema=None,
            auto_migrate=False,
            instance_id="replica-b",
            engine=shared_engine,
        )
        try:
            self._run_multi_replica_lease_suite(replica_a, replica_b)
            # Closing caller-injected replica_b must not dispose the shared engine used by replica_a
            replica_b.close()
            self.assertEqual(
                len(replica_a.list_conversations("emp-1", 0, 10)["conversations"]), 1
            )
        finally:
            replica_a.close()
            shared_engine.dispose()


class TestPostgresV1StoreAndFactory(unittest.TestCase):
    """Verify PostgresV1Store SQL execution, schema guardrails, PG lock SQL rendering, and factory routing."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_postgres_store_crud_via_sqlalchemy_sqlite_engine(self) -> None:
        engine = _new_shared_sqlite_engine()
        store = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "artifacts",
            schema=None,
            auto_migrate=True,
            instance_id="pg-pod-1",
            engine=engine,
        )
        try:
            self.assertIsInstance(store, V1StoreProtocol)
            self.assertEqual(store.backend_name, "postgres")

            conv = store.create_conversation("emp-pg", SAMPLE_SKILL_SPEC)
            listed = store.list_conversations("emp-pg", offset=0, limit=10)
            self.assertEqual(len(listed["conversations"]), 1)
            self.assertEqual(listed["conversations"][0]["id"], conv["id"])

            turn = store.create_turn(
                employee_id="emp-pg",
                conversation_id=conv["id"],
                message="hello pg",
                inputs={"expression": "2+2"},
                attachments=[],
                egress="byok_allowed",
                idempotency_key="idem-pg-1",
                request_fingerprint="fp-pg-1",
                model_id="glm-5.3",
                reasoning_effort="high",
                updated_title="计算器 · hello pg",
            )
            found = store.find_turn_by_idempotency("emp-pg", conv["id"], "idem-pg-1")
            self.assertIsNotNone(found)
            assert found is not None
            self.assertEqual(found[0]["id"], turn["id"])
            self.assertEqual(found[1], "fp-pg-1")

            self.assertEqual(store.append_event(turn["id"], "stage", {"stage": "model"}), 1)
            self.assertEqual(store.append_event(turn["id"], "delta", {"text": "4"}), 2)
            events = store.list_events_after(turn["id"], 1)
            self.assertEqual(events, [(2, "delta", {"text": "4"})])

            done = store.update_turn(turn["id"], status="succeeded", answer="4")
            self.assertIsNotNone(done)
            assert done is not None
            self.assertEqual(done["answer"], "4")
            with engine.connect() as conn:
                lease_row = (
                    conn.execute(
                        text("SELECT owner_instance_id, lease_expires_at FROM turns WHERE id = :id"),
                        {"id": turn["id"]},
                    )
                    .mappings()
                    .one()
                )
            self.assertIsNone(lease_row["owner_instance_id"])
            self.assertIsNone(lease_row["lease_expires_at"])

            # Renewal after terminal status must fail
            self.assertFalse(store.renew_turn_lease(turn["id"], "pg-pod-1", lease_ttl_sec=60))

            art_meta = store.save_artifact(
                employee_id="emp-pg",
                filename="report.txt",
                mime_type="text/plain",
                raw_bytes=b"hello shared pvc",
                egress="byok_allowed",
            )
            art_loaded = store.get_artifact("emp-pg", art_meta["id"])
            self.assertIsNotNone(art_loaded)
            assert art_loaded is not None
            self.assertEqual(art_loaded[0], art_meta)
            self.assertEqual(art_loaded[1], "text/plain")
            self.assertEqual(art_loaded[2].read_bytes(), b"hello shared pvc")
            self.assertIsNone(store.get_artifact("emp-other", art_meta["id"]))
        finally:
            store.close()
            engine.dispose()

    def test_auto_migrate_false_skips_ddl(self) -> None:
        engine = _new_shared_sqlite_engine()
        try:
            store = PostgresV1Store(
                artifacts_dir=self.tmp_dir / "artifacts",
                schema=None,
                auto_migrate=False,
                engine=engine,
            )
            self.assertEqual(inspect(engine).get_table_names(), [])
            store.close()
        finally:
            engine.dispose()

    def test_schema_validation_and_agentos_guardrail(self) -> None:
        fake_pg_engine = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

        ok_store = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "artifacts",
            schema="company_v1",
            auto_migrate=False,
            engine=fake_pg_engine,  # type: ignore[arg-type]
        )
        self.assertEqual(ok_store.schema, "company_v1")

        for bad_schema in ("", "123_bad", "company-v1", "company_v1; DROP TABLE x", "a.b", "agentos", "AgentOS"):
            with self.assertRaises(ValueError, msg=f"schema {bad_schema!r} should be rejected"):
                PostgresV1Store(
                    artifacts_dir=self.tmp_dir / "artifacts",
                    schema=bad_schema,
                    auto_migrate=False,
                    engine=fake_pg_engine,  # type: ignore[arg-type]
                )

    def test_postgres_sql_rendering_schema_and_row_locks(self) -> None:
        fake_pg_engine = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))
        store = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "artifacts",
            schema="company_v1",
            auto_migrate=False,
            engine=fake_pg_engine,  # type: ignore[arg-type]
        )
        self.assertEqual(
            store._build_append_event_lock_sql(),
            "SELECT id FROM company_v1.turns WHERE id = :turn_id FOR UPDATE",
        )
        self.assertEqual(
            store._build_select_turn_for_update_sql(),
            "SELECT * FROM company_v1.turns WHERE id = :turn_id FOR UPDATE",
        )
        reap_with_owner = store._build_reap_candidates_sql(has_owner=True)
        self.assertIn("FROM company_v1.turns", reap_with_owner)
        self.assertIn("owner_instance_id = :owner_instance_id", reap_with_owner)
        self.assertIn("owner_instance_id IS NULL", reap_with_owner)
        self.assertIn("lease_expires_at <= :now_iso", reap_with_owner)
        self.assertTrue(reap_with_owner.endswith("FOR UPDATE SKIP LOCKED"))

        reap_global = store._build_reap_candidates_sql(has_owner=False)
        self.assertNotIn(":owner_instance_id", reap_global)
        self.assertTrue(reap_global.endswith("FOR UPDATE SKIP LOCKED"))

        ddl = "\n".join(store.build_ddl_statements())
        self.assertIn("CREATE SCHEMA IF NOT EXISTS company_v1", ddl)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.conversations", ddl)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.turns", ddl)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.turn_events", ddl)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.artifacts", ddl)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.usage_ledger", ddl)
        self.assertIn("idx_turns_conv_idem", ddl)
        self.assertIn("idx_turns_active_lease", ddl)
        self.assertIn("idx_usage_ledger_emp_created", ddl)

    def test_postgres_v1_store_usage_ledger_and_turn_usage_persistence(self) -> None:
        engine = _new_shared_sqlite_engine()
        store = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "pg_usage_artifacts",
            schema=None,
            auto_migrate=True,
            engine=engine,
        )
        try:
            conv = store.create_conversation("t1:u88", SAMPLE_SKILL_SPEC)
            turn = store.create_turn(
                employee_id="t1:u88",
                conversation_id=conv["id"],
                message="测算",
                inputs={"expression": "1+2"},
                attachments=[],
                egress="byok_allowed",
                idempotency_key="idem-usage-1",
                request_fingerprint="fp-usage-1",
                model_id="glm-5.3",
                reasoning_effort="low",
            )
            usage_snapshot = {
                "tokens": {
                    "input_tokens": 1200,
                    "output_tokens": 350,
                    "reasoning_tokens": 90,
                    "cache_read_tokens": 400,
                    "cache_write_tokens": 0,
                    "total_tokens": 1550,
                },
                "datasources": [
                    {
                        "source": "sorftime",
                        "unit": "积分",
                        "consumed": 15,
                        "api_calls": 3,
                        "quota_remaining": 24800,
                        "breakdown": [
                            {"endpoint": "ProductRequest", "calls": 3, "consumed": 15},
                        ],
                    }
                ],
            }
            updated = store.update_turn(
                turn["id"],
                status="succeeded",
                answer="3",
                usage=usage_snapshot,
            )
            assert updated is not None
            self.assertEqual(updated["usage"], usage_snapshot)
            store.record_turn_usage(
                turn_id=turn["id"],
                conversation_id=conv["id"],
                employee_id="t1:u88",
                skill_id="calculator-agent",
                schedule_id="sched-1",
                model_id="glm-5.3",
                reasoning_effort="low",
                tokens=usage_snapshot["tokens"],
                datasources=usage_snapshot["datasources"],
                created_at="2026-12-08T10:00:00Z",
            )
            summary = store.summarize_usage(employee_id="t1:u88", month_prefix="2026-12")
            self.assertEqual(summary["turns"], 1)
            self.assertEqual(summary["tokens"]["total_tokens"], 1550)
            self.assertEqual(summary["datasources"]["sorftime_credits"], 15)
            self.assertEqual(summary["datasources"]["sorftime_calls"], 3)
            self.assertEqual(summary["datasources"]["sellersprite_calls"], 0)
            self.assertEqual(summary["by_skill"][0]["skill_id"], "calculator-agent")
        finally:
            store.close()
            engine.dispose()

    def test_postgres_v1_store_self_heals_and_degrades_on_legacy_001_schema(self) -> None:
        legacy_ddl = [
            """
            CREATE TABLE conversations (
                id TEXT PRIMARY KEY,
                employee_id TEXT NOT NULL,
                skill_id TEXT NOT NULL,
                skill_version TEXT NOT NULL,
                title TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                last_turn_status TEXT
            )
            """,
            """
            CREATE TABLE turns (
                id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL REFERENCES conversations (id) ON DELETE CASCADE,
                employee_id TEXT NOT NULL,
                status TEXT NOT NULL,
                message TEXT NOT NULL,
                inputs_json TEXT NOT NULL DEFAULT '{}',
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
        ]

        # Case 1: DB user lacks DDL privileges -> update_turn & summarize_usage still succeed cleanly
        engine_restricted = _new_shared_sqlite_engine()
        with engine_restricted.begin() as conn:
            for stmt in legacy_ddl:
                conn.execute(text(stmt))
        store_restricted = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "pg_restricted_artifacts",
            schema=None,
            auto_migrate=False,
            engine=engine_restricted,
        )
        try:
            with patch.object(store_restricted, "ensure_usage_schema", return_value=False):
                conv = store_restricted.create_conversation("t1:u88", SAMPLE_SKILL_SPEC)
                turn = store_restricted.create_turn(
                    employee_id="t1:u88",
                    conversation_id=conv["id"],
                    message="晨报",
                    inputs={},
                    attachments=[],
                    egress="byok_allowed",
                    idempotency_key="idem-legacy-1",
                    request_fingerprint="fp-legacy-1",
                )
                done = store_restricted.update_turn(
                    turn["id"],
                    status="succeeded",
                    answer="亚马逊竞品监控晨报正文",
                    usage={"tokens": {"total_tokens": 900}, "datasources": []},
                )
                self.assertIsNotNone(done)
                assert done is not None
                self.assertEqual(done["status"], "succeeded")
                self.assertEqual(done["answer"], "亚马逊竞品监控晨报正文")
                degraded_summary = store_restricted.summarize_usage(
                    employee_id="t1:u88", month_prefix="2026-12"
                )
                self.assertEqual(degraded_summary["turns"], 0)
                self.assertEqual(degraded_summary["tokens"]["total_tokens"], 0)
        finally:
            store_restricted.close()
            engine_restricted.dispose()

        # Case 2: DB user owns schema -> auto_migrate=False lazily self-heals usage_json & usage_ledger
        engine_heal = _new_shared_sqlite_engine()
        with engine_heal.begin() as conn:
            for stmt in legacy_ddl:
                conn.execute(text(stmt))
        store_heal = PostgresV1Store(
            artifacts_dir=self.tmp_dir / "pg_heal_artifacts",
            schema=None,
            auto_migrate=False,
            engine=engine_heal,
        )
        try:
            conv = store_heal.create_conversation("t1:u88", SAMPLE_SKILL_SPEC)
            turn = store_heal.create_turn(
                employee_id="t1:u88",
                conversation_id=conv["id"],
                message="晨报",
                inputs={},
                attachments=[],
                egress="byok_allowed",
                idempotency_key="idem-heal-1",
                request_fingerprint="fp-heal-1",
            )
            usage_payload = {
                "tokens": {
                    "input_tokens": 500,
                    "output_tokens": 200,
                    "reasoning_tokens": 0,
                    "cache_read_tokens": 0,
                    "cache_write_tokens": 0,
                    "total_tokens": 700,
                },
                "datasources": [],
            }
            done = store_heal.update_turn(
                turn["id"],
                status="succeeded",
                answer="自愈落库成功",
                usage=usage_payload,
            )
            assert done is not None
            self.assertEqual(done["status"], "succeeded")
            self.assertEqual(done["usage"], usage_payload)
            store_heal.record_turn_usage(
                turn_id=turn["id"],
                conversation_id=conv["id"],
                employee_id="t1:u88",
                skill_id="calculator-agent",
                tokens=usage_payload["tokens"],
                datasources=[],
                created_at="2026-12-09T07:00:00Z",
            )
            healed_summary = store_heal.summarize_usage(
                employee_id="t1:u88", month_prefix="2026-12"
            )
            self.assertEqual(healed_summary["turns"], 1)
            self.assertEqual(healed_summary["tokens"]["total_tokens"], 700)
        finally:
            store_heal.close()
            engine_heal.dispose()

    def test_create_v1_store_routing_and_pool_pre_ping(self) -> None:
        # 1. Default empty store_url -> SqliteV1Store under data_dir/company_v1.db
        s_default = create_v1_store(data_dir=self.tmp_dir, instance_id="local-1")
        try:
            self.assertIsInstance(s_default, SqliteV1Store)
            self.assertEqual(s_default.backend_name, "sqlite")
            self.assertEqual(s_default.db_path, self.tmp_dir / "company_v1.db")
        finally:
            s_default.close()

        # 2. Explicit sqlite:// URL -> SqliteV1Store
        custom_db = self.tmp_dir / "custom.db"
        s_sqlite = create_v1_store(
            data_dir=self.tmp_dir,
            store_url=f"sqlite:///{custom_db}",
        )
        try:
            self.assertIsInstance(s_sqlite, SqliteV1Store)
            self.assertEqual(s_sqlite.db_path, custom_db)
        finally:
            s_sqlite.close()

        # 3. postgresql:// & postgresql+psycopg:// -> PostgresV1Store with pool_pre_ping=True
        captured_calls: list[tuple[str, dict[str, object]]] = []

        class _StubEngine:
            dialect = SimpleNamespace(name="postgresql")
            disposed = False

            def dispose(self) -> None:
                self.disposed = True

        def _fake_create_engine(url: str, **kwargs: object) -> _StubEngine:
            captured_calls.append((url, dict(kwargs)))
            return _StubEngine()

        with patch.object(v1_store, "create_engine", side_effect=_fake_create_engine):
            pg1 = create_v1_store(
                data_dir=self.tmp_dir,
                store_url="postgresql://svc_user:placeholder_pass@pg.internal:5432/appdb",
                schema="company_v1",
                auto_migrate=False,
                instance_id="replica-1",
            )
            self.assertIsInstance(pg1, PostgresV1Store)
            self.assertEqual(pg1.backend_name, "postgres")
            self.assertEqual(pg1.schema, "company_v1")
            pg1.close()

            pg2 = create_v1_store(
                data_dir=self.tmp_dir,
                store_url="postgresql+psycopg://svc_user:placeholder_pass@pg.internal:5432/appdb",
                schema="company_v1",
                auto_migrate=False,
                instance_id="replica-2",
            )
            self.assertIsInstance(pg2, PostgresV1Store)
            pg2.close()

        self.assertEqual(len(captured_calls), 2)
        self.assertTrue(captured_calls[0][0].startswith("postgresql+psycopg://"))
        self.assertTrue(captured_calls[0][1]["pool_pre_ping"])
        self.assertTrue(captured_calls[1][0].startswith("postgresql+psycopg://"))
        self.assertTrue(captured_calls[1][1]["pool_pre_ping"])

        # 4. Unsupported URL scheme raises ValueError without leaking password
        with self.assertRaises(ValueError) as ctx:
            create_v1_store(
                data_dir=self.tmp_dir,
                store_url="mysql://user:do_not_leak_this_secret@db.internal/app",
            )
        self.assertNotIn("do_not_leak_this_secret", str(ctx.exception))


class TestProductionMigrationSql(unittest.TestCase):
    """Static and SQLite-executable sanity checks for 001_company_v1_pg.sql."""

    def test_migration_sql_completeness_isolation_and_syntax(self) -> None:
        self.assertTrue(MIGRATION_SQL_PATH.is_file(), f"Missing {MIGRATION_SQL_PATH}")
        sql_text = MIGRATION_SQL_PATH.read_text(encoding="utf-8")
        self.assertTrue(sql_text.endswith("\n"))

        # Required PostgreSQL 18 schema, tables, columns, indexes, and Chinese comments
        required_fragments = [
            "CREATE SCHEMA IF NOT EXISTS company_v1;",
            "CREATE TABLE IF NOT EXISTS company_v1.conversations",
            "CREATE TABLE IF NOT EXISTS company_v1.turns",
            "CREATE TABLE IF NOT EXISTS company_v1.turn_events",
            "CREATE TABLE IF NOT EXISTS company_v1.artifacts",
            "owner_instance_id TEXT",
            "lease_expires_at TEXT",
            "model_id TEXT",
            "reasoning_effort TEXT",
            "idx_turns_conv_idem",
            "WHERE idempotency_key IS NOT NULL",
            "idx_turns_active_lease",
            "WHERE status IN ('queued', 'running', 'cancel_requested')",
            "COMMENT ON SCHEMA company_v1",
            "COMMENT ON TABLE company_v1.turns",
            "COMMENT ON COLUMN company_v1.turns.owner_instance_id",
            "COMMENT ON COLUMN company_v1.turns.lease_expires_at",
        ]
        for fragment in required_fragments:
            self.assertIn(fragment, sql_text, f"Missing expected SQL fragment: {fragment}")

        # Strip SQL comments and confirm executable DDL never references Agno's agentos schema
        no_block_comments = re.sub(r"/\*.*?\*/", "", sql_text, flags=re.DOTALL)
        executable_sql = "\n".join(
            line for line in no_block_comments.splitlines() if not line.lstrip().startswith("--")
        )
        self.assertNotIn("agentos", executable_sql.lower())

        # Strip PostgreSQL-only statements (BEGIN/COMMIT/CREATE SCHEMA/COMMENT ON) and schema prefix,
        # then execute every table & index DDL statement in SQLite to catch syntax/column typos.
        sqlite_conn = sqlite3.connect(":memory:")
        try:
            executed_count = 0
            for raw_stmt in executable_sql.split(";"):
                stmt = raw_stmt.strip()
                if not stmt:
                    continue
                upper = stmt.upper()
                if upper in ("BEGIN", "COMMIT"):
                    continue
                if upper.startswith(("CREATE SCHEMA", "COMMENT ON")):
                    continue
                portable_stmt = stmt.replace("company_v1.", "")
                sqlite_conn.execute(portable_stmt)
                executed_count += 1
            self.assertGreaterEqual(executed_count, 8)
            tables = {
                row[0]
                for row in sqlite_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            self.assertEqual(tables, {"conversations", "turns", "turn_events", "artifacts"})
            indexes = {
                row[0]
                for row in sqlite_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'"
                ).fetchall()
            }
            self.assertIn("idx_turns_conv_idem", indexes)
            self.assertIn("idx_turns_active_lease", indexes)

            # Verify incremental 004_usage_ledger_pg.sql migration against existing 001 schema
            mig_004_path = MVP_ROOT / "production" / "migrations" / "004_usage_ledger_pg.sql"
            self.assertTrue(mig_004_path.is_file(), f"Missing {mig_004_path}")
            sql_004 = mig_004_path.read_text(encoding="utf-8")
            self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.usage_ledger", sql_004)
            self.assertIn("ADD COLUMN IF NOT EXISTS usage_json TEXT", sql_004)
            self.assertIn("COMMENT ON TABLE company_v1.usage_ledger", sql_004)
            exec_004 = "\n".join(
                line for line in sql_004.splitlines() if not line.lstrip().startswith("--")
            )
            self.assertNotIn("agentos", exec_004.lower())
            for raw_stmt in exec_004.split(";"):
                stmt = raw_stmt.strip()
                if not stmt or stmt.upper() in ("BEGIN", "COMMIT") or stmt.upper().startswith("COMMENT ON"):
                    continue
                portable = stmt.replace("company_v1.", "").replace(
                    "ADD COLUMN IF NOT EXISTS", "ADD COLUMN"
                )
                sqlite_conn.execute(portable)
            tables_after = {
                row[0]
                for row in sqlite_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            self.assertIn("usage_ledger", tables_after)
        finally:
            sqlite_conn.close()


if __name__ == "__main__":
    unittest.main()
