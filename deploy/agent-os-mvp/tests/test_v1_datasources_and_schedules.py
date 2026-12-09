"""Offline tests for /v1 cache-backed data sources and Agno-native skill schedules."""

from __future__ import annotations

import base64
import gzip
import json
import sys
import tempfile as _tempfile
import time
import unittest as _unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from agno.db.sqlite import SqliteDb
from fastapi.testclient import TestClient

RUNTIME_DIR = Path(__file__).resolve().parents[1] / "runtime"
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

from v1_auth import AuthConfig, EmployeeIdentity, V1AuthService  # noqa: E402
from v1_datasources import DataSourceService  # noqa: E402
from v1_gateway import create_v1_app  # noqa: E402
from v1_scheduler import (  # noqa: E402
    describe_cron_zh,
    validate_schedule_spec,
)
from v1_store import SqliteV1Store  # noqa: E402


class _FakeMonitorAgent:
    def __init__(self, agent_id: str = "amazon-competitor-monitor", name: str = "亚马逊竞品监控") -> None:
        self.id = agent_id
        self.name = name
        self.description = "亚马逊竞品落库监控与异动告警"
        self.calls: list[tuple[str, str | None, str | None]] = []

    async def arun(
        self,
        prompt: str,
        *,
        session_id: str | None = None,
        user_id: str | None = None,
        **kwargs: Any,
    ):
        del kwargs
        self.calls.append((prompt, session_id, user_id))

        async def _gen():
            yield SimpleNamespace(event="RunStarted")
            yield SimpleNamespace(event="RunContent", content="已完成竞品巡检：B0COMP0001 今日降价 10%。")
            yield SimpleNamespace(event="RunCompleted", content="已完成竞品巡检：B0COMP0001 今日降价 10%。")

        return _gen()


_MONITOR_META = {
    "amazon-competitor-monitor": {
        "version": "1.0.0",
        "category": "商品",
        "egress": "byok_allowed",
        "attachments": None,
        "data_sources": ["sellersprite", "sorftime"],
        "input_schema": {
            "type": "object",
            "required": ["competitor_asins", "marketplace"],
            "properties": {
                "competitor_asins": {"type": "string", "title": "监控竞品 ASIN", "minLength": 1, "maxLength": 600},
                "marketplace": {
                    "type": "string",
                    "title": "亚马逊站点",
                    "enum": ["US", "UK", "DE", "JP"],
                },
                "data_source": {
                    "type": "string",
                    "title": "数据源",
                    "enum": ["auto", "sellersprite", "sorftime"],
                },
            },
        },
    }
}


def test_cron_validation_timezone_and_chinese_label() -> None:
    expr, tz = validate_schedule_spec("30 8 * * *", "Asia/Shanghai")
    assert expr == "30 8 * * *"
    assert tz == "Asia/Shanghai"
    assert describe_cron_zh("30 8 * * *") == "每天 08:30"
    assert describe_cron_zh("0 9 * * 1-5") == "工作日 09:00"
    assert describe_cron_zh("15 10 * * 1") == "每周一 10:15"
    assert describe_cron_zh("0 */6 * * *") == "每 6 小时（第 00 分）"

    # Reject too-frequent schedule (< 15 min)
    try:
        validate_schedule_spec("*/5 * * * *", "Asia/Shanghai", min_interval_minutes=15)
        raise AssertionError("Expected ValueError for too-frequent cron")
    except ValueError as exc:
        assert "频率过高" in str(exc)

    # Reject empty/invalid cron expression
    try:
        validate_schedule_spec("", "Asia/Shanghai")
        raise AssertionError("Expected ValueError for empty cron")
    except ValueError as exc:
        assert "Cron" in str(exc)

    # Reject invalid timezone
    try:
        validate_schedule_spec("0 8 * * *", "Mars/Phobos")
        raise AssertionError("Expected ValueError for bad timezone")
    except ValueError as exc:
        assert "时区" in str(exc)


def test_datasources_probe_balance_cache_and_secret_safety(tmp_path: Path) -> None:
    store = SqliteV1Store(tmp_path / "company_v1.db", tmp_path / "artifacts")
    secret_ss = "ss-super-secret-value-999"
    secret_st = "st-super-secret-value-888"
    state = {"ss_valid": True, "st_left": 115666, "st_code": 0}

    def fake_http(url: str, *, headers: dict[str, str], body: dict[str, Any], timeout_sec: float = 15.0):
        del timeout_sec
        if "sellersprite" in url:
            if not state["ss_valid"] or headers.get("secret-key") != secret_ss:
                return 401, json.dumps({"error": "invalid"})
            assert body.get("method") == "tools/list"
            return 200, json.dumps(
                {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": f"t{i}"} for i in range(45)]}}
            )
        if "sorftime" in url:
            if headers.get("Authorization") != f"BasicAuth {secret_st}":
                return 401, json.dumps({"Code": 401, "Message": "unauthorized"})
            payload = {
                "Code": state["st_code"],
                "Message": "Success" if state["st_code"] == 0 else "额度不足",
                "RequestLeft": state["st_left"],
                "RequestConsumed": 1,
                "Data": [],
            }
            return 200, base64.b64encode(gzip.compress(json.dumps(payload).encode("utf-8"))).decode("ascii")
        return 404, "{}"

    ds_service = DataSourceService(
        config_provider=lambda: {
            "default_datasource": "sellersprite",
            "datasources": {
                "sellersprite": {"plan_name": "Pro 月付", "monthly_quota": 4000},
            },
            "secrets": {
                "SELLERSPRITE_KEY": secret_ss,
                "SORFTIME_ACCOUNT_SK": secret_st,
            },
        },
        http_post=fake_http,
    )

    app = create_v1_app(
        agents=[_FakeMonitorAgent()],
        skill_metadata=_MONITOR_META,
        employee_token="tok-ds",
        data_dir=tmp_path,
        store=store,
        datasource_service=ds_service,
    )
    headers = {"Authorization": "Bearer tok-ds"}

    with TestClient(app) as client:
        # Verify /v1/skills exposes data_sources
        skills = client.get("/v1/skills", headers=headers).json()["skills"]
        assert skills[0]["data_sources"] == ["sellersprite", "sorftime"]

        # Initial list shows configured sources without leaking secrets
        res = client.get("/v1/datasources", headers=headers)
        assert res.status_code == 200
        raw_text = res.text
        assert secret_ss not in raw_text
        assert secret_st not in raw_text
        body = res.json()
        assert body["default_datasource_id"] == "sellersprite"
        assert [d["id"] for d in body["datasources"]] == ["sellersprite", "sorftime"]

        # Server preference endpoint removed (client-owned preference)
        put_res = client.put(
            "/v1/datasources/default",
            headers=headers,
            json={"datasource_id": "sorftime"},
        )
        assert put_res.status_code == 404

        # Probe SellerSprite (zero-quota tools/list)
        ss_chk = client.post("/v1/datasources/sellersprite/check", headers=headers)
        assert ss_chk.status_code == 200
        ss_ds = ss_chk.json()["datasource"]
        assert ss_ds["status"] == "connected"
        assert ss_ds["valid"] is True
        assert ss_ds["balance"]["supported"] is False
        assert ss_ds["balance"]["limit"] == 4000
        assert ss_ds["balance"]["remaining"] == 4000

        # Record in-memory usage and verify cache updates remaining estimate
        ds_service.record_usage("sellersprite", api_calls=12)
        refreshed = {item["id"]: item for item in client.get("/v1/datasources", headers=headers).json()["datasources"]}
        assert refreshed["sellersprite"]["balance"]["used"] == 12
        assert refreshed["sellersprite"]["balance"]["remaining"] == 3988

        # Probe Sorftime via CoinQuery (zero-credit balance check, unit = 积分)
        st_chk = client.post("/v1/datasources/sorftime/check", headers=headers)
        assert st_chk.status_code == 200
        st_ds = st_chk.json()["datasource"]
        assert st_ds["status"] == "connected"
        assert st_ds["valid"] is True
        assert st_ds["balance"]["supported"] is True
        assert st_ds["balance"]["remaining"] == 115666
        assert st_ds["balance"]["unit"] == "积分"
        assert st_ds["balance"]["used"] == 0

        # Record Sorftime credit usage (e.g. ProductRequest=5 + ProductKeywordsRequest=5 -> 10 credits across 2 calls)
        ds_service.record_usage("sorftime", consumed=10, api_calls=2, quota_remaining=115656)
        refreshed_st = {
            item["id"]: item for item in client.get("/v1/datasources", headers=headers).json()["datasources"]
        }["sorftime"]
        assert refreshed_st["balance"]["used"] == 10
        assert refreshed_st["balance"]["remaining"] == 115656
        assert "已消耗 10 积分" in refreshed_st["balance"]["note"]

        # Simulate SellerSprite invalid key and Sorftime quota exhausted
        state["ss_valid"] = False
        ss_bad = client.post("/v1/datasources/sellersprite/check", headers=headers).json()["datasource"]
        assert ss_bad["status"] == "invalid_key"
        assert ss_bad["valid"] is False

        state["st_code"] = 4
        state["st_left"] = 0
        st_empty = client.post("/v1/datasources/sorftime/check", headers=headers).json()["datasource"]
        assert st_empty["status"] == "no_quota"
        assert st_empty["valid"] is False
        assert st_empty["balance"]["remaining"] == 0

    store.close()


def test_agno_native_schedules_crud_poller_trigger_and_isolation(tmp_path: Path) -> None:
    fake_agent = _FakeMonitorAgent()
    store = SqliteV1Store(tmp_path / "sched_v1.db", tmp_path / "artifacts")
    agno_schedule_db = SqliteDb(id="test-agno-sched-db", db_file=str(tmp_path / "agno_native.db"))

    class _MultiUserAuth(V1AuthService):
        def __init__(self) -> None:
            super().__init__(AuthConfig(mode="legacy_static", legacy_employee_token="tok-a"))

        async def authenticate_bearer(self, token: str) -> EmployeeIdentity | None:
            if token == "tok-a":
                return EmployeeIdentity(employee_id="t1:u101", display_name="员工甲", auth_source="legacy_static")
            if token == "tok-b":
                return EmployeeIdentity(employee_id="t1:u202", display_name="员工乙", auth_source="legacy_static")
            return None

    app = create_v1_app(
        agents=[fake_agent],
        skill_metadata=_MONITOR_META,
        data_dir=tmp_path,
        store=store,
        schedule_db=agno_schedule_db,
        auth_service=_MultiUserAuth(),
        schedule_poll_interval_sec=0.05,
    )
    h_a = {"Authorization": "Bearer tok-a"}
    h_b = {"Authorization": "Bearer tok-b"}

    with TestClient(app) as client:
        # Invalid enum rejected
        bad_enum = client.post(
            "/v1/schedules",
            headers=h_a,
            json={
                "skill_id": "amazon-competitor-monitor",
                "name": "非法站点测试",
                "cron_expr": "30 8 * * *",
                "inputs": {"competitor_asins": "B0COMP0001", "marketplace": "INVALID"},
            },
        )
        assert bad_enum.status_code == 422
        assert bad_enum.json()["error"]["field"] == "marketplace"

        # Create schedule for employee A -> persisted in Agno native agno_schedules table
        created_res = client.post(
            "/v1/schedules",
            headers=h_a,
            json={
                "skill_id": "amazon-competitor-monitor",
                "name": "每日竞品晨报",
                "cron_expr": "30 8 * * *",
                "timezone": "Asia/Shanghai",
                "inputs": {"competitor_asins": "B0COMP0001", "marketplace": "US"},
                "message": "重点关注降价和跟卖",
                "datasource_id": "sorftime",
                "enabled": True,
            },
        )
        assert created_res.status_code == 201
        sched = created_res.json()["schedule"]
        sched_id = sched["id"]
        assert sched["cron_label"] == "每天 08:30"
        assert sched["datasource_id"] == "sorftime"
        assert sched["enabled"] is True
        assert sched["next_run_at"] is not None

        # Verify directly inside Agno native ScheduleDb
        native_row = agno_schedule_db.get_schedule(sched_id, user_id="t1:u101")
        assert native_row is not None
        assert native_row["endpoint"] == "/agents/amazon-competitor-monitor/runs"
        assert native_row["payload"]["skill_id"] == "amazon-competitor-monitor"

        # Duplicate schedule name for same employee returns 409 conflict
        dup_res = client.post(
            "/v1/schedules",
            headers=h_a,
            json={
                "skill_id": "amazon-competitor-monitor",
                "name": "每日竞品晨报",
                "cron_expr": "30 9 * * *",
                "inputs": {"competitor_asins": "B0COMP0001", "marketplace": "US"},
            },
        )
        assert dup_res.status_code == 409
        assert dup_res.json()["error"]["field"] == "name"

        # Employee B cannot see or mutate employee A's schedule
        assert client.get("/v1/schedules", headers=h_b).json()["schedules"] == []
        assert client.patch(f"/v1/schedules/{sched_id}", headers=h_b, json={"enabled": False}).status_code == 404
        assert client.post(f"/v1/schedules/{sched_id}/run", headers=h_b).status_code == 404
        assert client.delete(f"/v1/schedules/{sched_id}", headers=h_b).status_code == 404

        # Manual run triggers cloud conversation + turn and writes native agno_schedule_runs
        trig = client.post(f"/v1/schedules/{sched_id}/run", headers=h_a)
        assert trig.status_code == 202
        run_obj = trig.json()["run"]
        assert run_obj["trigger_type"] == "manual"
        conv_id = run_obj["conversation_id"]
        assert conv_id

        for _ in range(40):
            runs = client.get(f"/v1/schedules/{sched_id}/runs", headers=h_a).json()["runs"]
            if runs and runs[0]["status"] == "succeeded":
                break
            time.sleep(0.05)
        runs = client.get(f"/v1/schedules/{sched_id}/runs", headers=h_a).json()["runs"]
        assert runs[0]["status"] == "succeeded"
        assert runs[0]["conversation_id"] == conv_id

        # Schedule list projection surfaces latest run metadata from agno_schedule_runs
        listed = client.get("/v1/schedules", headers=h_a).json()["schedules"]
        assert listed[0]["last_run_status"] == "succeeded"
        assert listed[0]["last_conversation_id"] == conv_id

        conv = client.get(f"/v1/conversations/{conv_id}", headers=h_a).json()
        assert "[定时] 每日竞品晨报" in conv["title"]
        assert conv["turns"][0]["inputs"]["data_source"] == "sorftime"
        assert "降价 10%" in conv["turns"][0]["answer"]

        # Backdate next_run_at directly in Agno native schedules table so Agno SchedulePoller claims & fires it
        past_epoch = int(time.time()) - 10
        agno_schedule_db.update_schedule(sched_id, user_id="t1:u101", next_run_at=past_epoch)
        for _ in range(40):
            runs = client.get(f"/v1/schedules/{sched_id}/runs", headers=h_a).json()["runs"]
            if any(r["trigger_type"] == "scheduled" and r["status"] == "succeeded" for r in runs):
                break
            time.sleep(0.05)
        runs = client.get(f"/v1/schedules/{sched_id}/runs", headers=h_a).json()["runs"]
        assert any(r["trigger_type"] == "scheduled" and r["status"] == "succeeded" for r in runs)
        refreshed_native = agno_schedule_db.get_schedule(sched_id, user_id="t1:u101")
        assert refreshed_native is not None
        assert refreshed_native["locked_by"] is None
        assert int(refreshed_native["next_run_at"]) > int(time.time())

        # Pause, re-enable & delete schedule
        paused = client.patch(f"/v1/schedules/{sched_id}", headers=h_a, json={"enabled": False}).json()["schedule"]
        assert paused["enabled"] is False
        assert paused.get("next_run_at") is None
        resumed = client.patch(f"/v1/schedules/{sched_id}", headers=h_a, json={"enabled": True}).json()["schedule"]
        assert resumed["enabled"] is True
        assert resumed.get("next_run_at") is not None
        assert client.delete(f"/v1/schedules/{sched_id}", headers=h_a).status_code == 200
        assert client.get("/v1/schedules", headers=h_a).json()["schedules"] == []

    store.close()


def test_turn_token_and_datasource_usage_ledger_and_summary_isolation(tmp_path: Path) -> None:
    from skill_loader import SKILL_EXECUTION_CONTEXT

    class _MeteredMonitorAgent:
        def __init__(self) -> None:
            self.id = "amazon-competitor-monitor"
            self.name = "亚马逊竞品监控"
            self.description = "亚马逊竞品落库监控与异动告警"

        async def arun(
            self,
            prompt: str,
            *,
            session_id: str | None = None,
            user_id: str | None = None,
            **kwargs: Any,
        ):
            del session_id, user_id, kwargs
            ctx = SKILL_EXECUTION_CONTEXT.get() or {}
            on_ds = ctx.get("on_datasource_usage")

            async def _gen():
                yield SimpleNamespace(event="RunStarted")
                if callable(on_ds):
                    if "sellersprite" in prompt:
                        on_ds(
                            {
                                "source": "sellersprite",
                                "unit": "次",
                                "consumed": 4,
                                "api_calls": 4,
                                "status": "connected",
                                "breakdown": [
                                    {"endpoint": "asin_detail", "calls": 2, "consumed": 2},
                                    {"endpoint": "traffic_keyword_stat", "calls": 2, "consumed": 2},
                                ],
                            }
                        )
                    else:
                        on_ds(
                            {
                                "source": "sorftime",
                                "unit": "积分",
                                "consumed": 10,
                                "api_calls": 2,
                                "quota_remaining": 24990,
                                "status": "connected",
                                "breakdown": [
                                    {"endpoint": "ProductRequest", "calls": 1, "consumed": 5},
                                    {"endpoint": "ProductKeywordsRequest", "calls": 1, "consumed": 5},
                                ],
                            }
                        )
                yield SimpleNamespace(event="RunContent", content="已完成竞品指标核查。")
                yield SimpleNamespace(
                    event="RunCompleted",
                    content="已完成竞品指标核查。",
                    metrics=SimpleNamespace(
                        input_tokens=1820,
                        output_tokens=640,
                        reasoning_tokens=210,
                        cache_read_tokens=900,
                        cache_write_tokens=0,
                        total_tokens=2460,
                    ),
                )

            return _gen()

    class _MultiUserAuth(V1AuthService):
        def __init__(self) -> None:
            super().__init__(AuthConfig(mode="legacy_static", legacy_employee_token="tok-a"))

        async def authenticate_bearer(self, token: str) -> EmployeeIdentity | None:
            if token == "tok-a":
                return EmployeeIdentity(employee_id="t1:u101", display_name="员工甲", auth_source="legacy_static")
            if token == "tok-b":
                return EmployeeIdentity(employee_id="t1:u202", display_name="员工乙", auth_source="legacy_static")
            return None

    store = SqliteV1Store(tmp_path / "usage_v1.db", tmp_path / "artifacts")
    app = create_v1_app(
        agents=[_MeteredMonitorAgent()],
        skill_metadata=_MONITOR_META,
        data_dir=tmp_path,
        store=store,
        auth_service=_MultiUserAuth(),
        datasource_config_provider=lambda: {
            "default_datasource": "sorftime",
            "secrets": {
                "SELLERSPRITE_KEY": "ss-key",
                "SORFTIME_ACCOUNT_SK": "st-key",
            },
        },
    )
    h_a = {"Authorization": "Bearer tok-a"}
    h_b = {"Authorization": "Bearer tok-b"}

    with TestClient(app) as client:
        # 1. Employee A runs a Sorftime turn (10 credits, 2 calls, 2460 tokens)
        conv_a = client.post(
            "/v1/conversations",
            headers=h_a,
            json={"skill_id": "amazon-competitor-monitor"},
        ).json()
        turn_a1 = client.post(
            f"/v1/conversations/{conv_a['id']}/turns",
            headers=h_a,
            json={
                "message": "巡检竞品",
                "inputs": {
                    "competitor_asins": "B0COMP0001",
                    "marketplace": "US",
                    "data_source": "sorftime",
                },
            },
        ).json()
        events_text = client.get(f"/v1/turns/{turn_a1['id']}/events", headers=h_a).text
        assert "event: terminal" in events_text

        loaded_turn = client.get(f"/v1/turns/{turn_a1['id']}", headers=h_a).json()["turn"]
        assert loaded_turn["status"] == "succeeded"
        assert loaded_turn["usage"]["tokens"] == {
            "input_tokens": 1820,
            "output_tokens": 640,
            "reasoning_tokens": 210,
            "cache_read_tokens": 900,
            "cache_write_tokens": 0,
            "total_tokens": 2460,
        }
        assert loaded_turn["usage"]["datasources"] == [
            {
                "source": "sorftime",
                "unit": "积分",
                "consumed": 10,
                "api_calls": 2,
                "quota_remaining": 24990,
                "breakdown": [
                    {"endpoint": "ProductRequest", "calls": 1, "consumed": 5},
                    {"endpoint": "ProductKeywordsRequest", "calls": 1, "consumed": 5},
                ],
            }
        ]

        # 2. Employee A runs a SellerSprite turn (4 calls = 4 units, 2460 tokens)
        turn_a2 = client.post(
            f"/v1/conversations/{conv_a['id']}/turns",
            headers=h_a,
            json={
                "message": "切换 sellersprite 复核流量词",
                "inputs": {
                    "competitor_asins": "B0COMP0001",
                    "marketplace": "US",
                    "data_source": "sellersprite",
                },
            },
        ).json()
        assert "event: terminal" in client.get(f"/v1/turns/{turn_a2['id']}/events", headers=h_a).text

        # 3. Verify GET /v1/usage/summary aggregates Employee A's monthly consumption and isolates Employee B
        sum_a = client.get("/v1/usage/summary", headers=h_a).json()
        assert sum_a["turns"] == 2
        assert sum_a["tokens"]["total_tokens"] == 4920
        assert sum_a["tokens"]["input_tokens"] == 3640
        assert sum_a["tokens"]["output_tokens"] == 1280
        assert sum_a["tokens"]["reasoning_tokens"] == 420
        assert sum_a["datasources"] == {
            "sellersprite_calls": 4,
            "sorftime_credits": 10,
            "sorftime_calls": 2,
        }
        assert len(sum_a["by_skill"]) == 1
        assert sum_a["by_skill"][0]["skill_id"] == "amazon-competitor-monitor"
        assert sum_a["by_skill"][0]["skill_name"] == "亚马逊竞品监控"
        assert sum_a["by_skill"][0]["total_tokens"] == 4920
        assert sum_a["by_skill"][0]["sorftime_credits"] == 10
        assert sum_a["by_skill"][0]["sellersprite_calls"] == 4

        sum_b = client.get("/v1/usage/summary", headers=h_b).json()
        assert sum_b["turns"] == 0
        assert sum_b["tokens"]["total_tokens"] == 0
        assert sum_b["datasources"]["sorftime_credits"] == 0
        assert sum_b["datasources"]["sellersprite_calls"] == 0
        assert sum_b["by_skill"] == []

        # Invalid month parameter returns 422
        bad_month = client.get("/v1/usage/summary?month=202612", headers=h_a)
        assert bad_month.status_code == 422
        assert bad_month.json()["error"]["field"] == "month"

        # 4. Simulate fresh gateway restart (empty in-memory datasource cache) and verify durable monthly totals survive
        fresh_ds = DataSourceService(
            config_provider=lambda: {
                "default_datasource": "sorftime",
                "secrets": {
                    "SELLERSPRITE_KEY": "ss-key",
                    "SORFTIME_ACCOUNT_SK": "st-key",
                },
            },
            durable_usage_provider=lambda month: store.summarize_usage(month_prefix=month)["datasources"],
        )
        projected = {d["id"]: d for d in fresh_ds.list_datasources("t1:u101")["datasources"]}
        assert projected["sorftime"]["balance"]["used"] == 10
        assert projected["sorftime"]["balance"]["unit"] == "积分"
        assert projected["sellersprite"]["balance"]["used"] == 4
        assert projected["sellersprite"]["balance"]["unit"] == "次"
        fresh_ds.close()

    store.close()


class TestV1DataSourcesAndSchedules(_unittest.TestCase):
    def test_cron_validation(self) -> None:
        test_cron_validation_timezone_and_chinese_label()

    def test_datasources_flow(self) -> None:
        with _tempfile.TemporaryDirectory() as tmp:
            test_datasources_probe_balance_cache_and_secret_safety(Path(tmp))

    def test_agno_native_schedules_flow(self) -> None:
        with _tempfile.TemporaryDirectory() as tmp:
            test_agno_native_schedules_crud_poller_trigger_and_isolation(Path(tmp))

    def test_turn_usage_ledger_and_summary(self) -> None:
        with _tempfile.TemporaryDirectory() as tmp:
            test_turn_token_and_datasource_usage_ledger_and_summary_isolation(Path(tmp))

    def test_003_competitor_monitor_pg_ddl_only(self) -> None:
        migrations_dir = Path(__file__).resolve().parents[1] / "production" / "migrations"
        # No custom schedule/datasource tables migration should exist
        assert not (migrations_dir / "003_company_v1_schedules_and_datasources_pg.sql").exists()
        assert not (migrations_dir / "004_competitor_monitor_pg.sql").exists()

        sql_003 = (migrations_dir / "003_competitor_monitor_pg.sql").read_text(encoding="utf-8")
        assert "CREATE SCHEMA IF NOT EXISTS competitor_monitor;" in sql_003
        assert "COMMENT ON SCHEMA competitor_monitor IS " in sql_003
        for tbl in (
            "competitor_monitor.asin_catalog",
            "competitor_monitor.asin_daily_snapshots",
            "competitor_monitor.monitor_projects",
            "competitor_monitor.monitor_targets",
            "competitor_monitor.monitor_events",
            "competitor_monitor.sync_runs",
        ):
            assert f"CREATE TABLE IF NOT EXISTS {tbl}" in sql_003
            assert f"COMMENT ON TABLE {tbl} IS " in sql_003
            assert f"COMMENT ON COLUMN {tbl}." in sql_003
        non_comment = "\n".join(line for line in sql_003.splitlines() if not line.strip().startswith("--"))
        assert "agentos." not in non_comment
        assert "company_v1." not in non_comment
