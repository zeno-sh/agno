"""Offline unit tests for ERP OAuth 2.0 + BFF authentication, RBAC, and PostgreSQL auth migration."""

from __future__ import annotations

import base64
import json
import re
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs

import httpx
from sqlalchemy import create_engine, inspect
from sqlalchemy.pool import StaticPool

MVP_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_DIR = MVP_ROOT / "runtime"
MIGRATION_SQL_PATH = MVP_ROOT / "production" / "migrations" / "002_company_v1_auth_pg.sql"

if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

from v1_auth import (  # noqa: E402
    ACCESS_TOKEN_PREFIX,
    ENCRYPTED_TOKEN_PREFIX,
    REFRESH_TOKEN_PREFIX,
    AuthConfig,
    AuthError,
    EmployeeIdentity,
    ErpOAuth2Config,
    PostgresAuthSessionStore,
    SkillAccessRule,
    SqliteAuthSessionStore,
    V1AuthService,
    YudaoOAuth2Client,
    build_auth_sessions_table,
    create_auth_session_store,
    hash_token,
    is_skill_authorized,
)
from v1_store import SqliteV1Store  # noqa: E402


class _MutableClock:
    def __init__(self, initial: datetime | None = None) -> None:
        self.current = initial or datetime(2026, 11, 28, 8, 0, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> None:
        self.current = self.current + timedelta(seconds=seconds)


def _new_shared_sqlite_engine():
    return create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def _make_erp_config(**overrides: Any) -> ErpOAuth2Config:
    params: dict[str, Any] = {
        "base_url": "https://erp.internal.test",
        "sso_authorize_url": "https://erp-web.internal.test/sso/oauth2/authorize",
        "client_id": "ai-workspace",
        "client_secret": "test-client-secret-placeholder",
        "scopes": "user.read",
        "password_login_enabled": True,
        "default_tenant_id": None,
        "tenants": (),
        "timeout_sec": 5.0,
        "tenant_cache_ttl_sec": 300,
    }
    params.update(overrides)
    return ErpOAuth2Config(**params)


def _expected_basic_header(client_id: str, client_secret: str) -> str:
    encoded = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
    return f"Basic {encoded}"


class TestLegacyStaticAuth(unittest.IsolatedAsyncioTestCase):
    """Verify legacy_static mode compatibility and default config parsing."""

    async def test_legacy_static_config_and_bearer_auth(self) -> None:
        cfg = AuthConfig.from_config(
            {
                "employee_token": "static-secret-token-value",
                "employee_id": "mvp-jax",
                "employee_display_name": "Jax",
            },
            env={},
        )
        self.assertEqual(cfg.mode, "legacy_static")
        self.assertEqual(cfg.legacy_employee_id, "mvp-jax")
        self.assertEqual(cfg.legacy_display_name, "Jax")
        self.assertIsNone(cfg.erp_oauth2)

        svc = V1AuthService(cfg)
        try:
            pub = await svc.get_public_auth_config()
            self.assertEqual(pub["mode"], "legacy_static")
            self.assertFalse(pub["password_login_enabled"])
            self.assertFalse(pub["sso_enabled"])
            self.assertEqual(pub["tenants"], [])

            identity = await svc.authenticate_bearer("static-secret-token-value")
            self.assertIsNotNone(identity)
            assert identity is not None
            self.assertEqual(identity.employee_id, "mvp-jax")
            self.assertEqual(identity.display_name, "Jax")
            self.assertEqual(identity.auth_source, "legacy_static")

            me = identity.to_me_dict()
            self.assertEqual(me["employee_id"], "mvp-jax")
            self.assertEqual(me["display_name"], "Jax")
            self.assertEqual(me["auth_source"], "legacy_static")
            self.assertEqual(me["roles"], [])
            self.assertEqual(me["permissions"], [])

            claims = identity.to_trusted_claims()
            self.assertEqual(claims["employee_id"], "mvp-jax")
            self.assertEqual(claims["auth_source"], "legacy_static")

            self.assertIsNone(await svc.authenticate_bearer("wrong-token"))
            self.assertIsNone(await svc.authenticate_bearer(""))

            with self.assertRaises(AuthError) as ctx:
                await svc.login_password(1, None, "zhangsan", "pw")
            self.assertEqual(ctx.exception.status_code, 400)
        finally:
            await svc.aclose()

    def test_legacy_display_name_fallback_and_env_overrides(self) -> None:
        cfg = AuthConfig.from_config(
            {
                "employee_token": "tok-1",
                "employee_id": "emp-cfg",
                "display_name": "DisplayFallback",
                "auth": {
                    "mode": "erp_oauth2",
                    "erp_oauth2": {
                        "base_url": "https://erp.cfg.local/",
                        "client_id": "cfg-client",
                    },
                },
            },
            env={
                "AGENTOS_ERP_BASE_URL": "https://erp.env.local/",
                "AGENTOS_ERP_CLIENT_ID": "env-client",
                "AGENTOS_ERP_CLIENT_SECRET": "env-secret",
                "AGENTOS_ERP_DEFAULT_TENANT_ID": "202",
            },
        )
        self.assertEqual(cfg.legacy_display_name, "DisplayFallback")
        assert cfg.erp_oauth2 is not None
        self.assertEqual(cfg.erp_oauth2.base_url, "https://erp.env.local")
        self.assertEqual(cfg.erp_oauth2.client_id, "env-client")
        self.assertEqual(cfg.erp_oauth2.client_secret, "env-secret")
        self.assertEqual(cfg.erp_oauth2.default_tenant_id, 202)


class TestErpOAuth2Flows(unittest.IsolatedAsyncioTestCase):
    """Verify full ERP OAuth 2.0 password login, SSO code exchange, refresh rotation, revocation, and hybrid mode."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.db_path = self.tmp_dir / "company_v1.db"
        self.clock = _MutableClock()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_service(
        self,
        handler: Any,
        *,
        mode: str = "erp_oauth2",
        legacy_token: str = "legacy-static-token",
        erp_cfg: ErpOAuth2Config | None = None,
        token_encryption_key: str = "",
        erp_recheck_interval_sec: int = 300,
    ) -> tuple[V1AuthService, SqliteAuthSessionStore]:
        resolved_erp = erp_cfg or _make_erp_config()
        auth_cfg = AuthConfig(
            mode=mode,
            legacy_employee_token=legacy_token,
            legacy_employee_id="mvp-jax",
            legacy_display_name="Jax",
            access_token_ttl_sec=1800,
            refresh_token_ttl_sec=2592000,
            erp_recheck_interval_sec=erp_recheck_interval_sec,
            token_encryption_key=token_encryption_key,
            erp_oauth2=resolved_erp,
        )
        store = SqliteAuthSessionStore(self.db_path, token_encryption_key=token_encryption_key)
        client = YudaoOAuth2Client(resolved_erp, transport=httpx.MockTransport(handler))
        svc = V1AuthService(auth_cfg, session_store=store, erp_client=client, clock=self.clock)
        return svc, store

    async def test_password_login_headers_token_isolation_and_hashing(self) -> None:
        recorded_requests: list[dict[str, Any]] = []
        erp_at = "erp_raw_access_token_abc123"
        erp_rt = "erp_raw_refresh_token_xyz789"

        def handler(request: httpx.Request) -> httpx.Response:
            body_text = request.content.decode("utf-8") if request.content else ""
            recorded_requests.append({
                "method": request.method,
                "path": request.url.path,
                "headers": dict(request.headers),
                "form": parse_qs(body_text),
            })
            if request.url.path == "/admin-api/system/oauth2/token":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": erp_at,
                            "refresh_token": erp_rt,
                            "token_type": "bearer",
                            "expires_in": 1800,
                            "scope": "user.read",
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "id": 10086,
                            "username": "zhangsan",
                            "nickname": "张三",
                            "email": "zhangsan@company.test",
                            "mobile": "13800000000",
                            "avatar": "https://cdn.company.test/avatar.png",
                            "dept": {"id": 103, "name": "财务部"},
                            "posts": [{"id": 1, "name": "财务专员"}],
                        },
                    },
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "user": {
                                "id": 10086,
                                "nickname": "张三",
                                "avatar": "",
                                "deptId": 103,
                                "username": "zhangsan",
                                "email": "",
                            },
                            "roles": ["finance"],
                            "permissions": ["ai:skill:amazon-finance-audit"],
                            "menus": [],
                        },
                    },
                )
            return httpx.Response(404, json={"code": 404, "msg": "not found"})

        svc, store = self._build_service(
            handler,
            token_encryption_key="unit-test-encryption-key-material",
        )
        try:
            result = await svc.login_password(1, "st", "zhangsan", "pass-placeholder")

            # Verify ERP request wire contract
            token_req = next(r for r in recorded_requests if r["path"] == "/admin-api/system/oauth2/token")
            self.assertEqual(token_req["method"], "POST")
            self.assertEqual(
                token_req["headers"]["authorization"],
                _expected_basic_header("ai-workspace", "test-client-secret-placeholder"),
            )
            self.assertEqual(token_req["headers"]["tenant-id"], "1")
            self.assertEqual(token_req["form"]["grant_type"], ["password"])
            self.assertEqual(token_req["form"]["username"], ["zhangsan"])
            self.assertEqual(token_req["form"]["password"], ["pass-placeholder"])
            self.assertEqual(token_req["form"]["scope"], ["user.read"])

            user_req = next(r for r in recorded_requests if r["path"] == "/admin-api/system/oauth2/user/get")
            self.assertEqual(user_req["headers"]["authorization"], f"Bearer {erp_at}")
            self.assertEqual(user_req["headers"]["tenant-id"], "1")

            # Verify BFF token isolation & locked response contract
            client_at = result["access_token"]
            client_rt = result["refresh_token"]
            self.assertTrue(client_at.startswith(ACCESS_TOKEN_PREFIX))
            self.assertTrue(client_rt.startswith(REFRESH_TOKEN_PREFIX))
            self.assertNotEqual(client_at, erp_at)
            self.assertNotEqual(client_rt, erp_rt)
            self.assertNotIn(erp_at, json.dumps(result, ensure_ascii=False))
            self.assertNotIn(erp_rt, json.dumps(result, ensure_ascii=False))
            self.assertEqual(result["token_type"], "Bearer")
            self.assertEqual(result["expires_in"], 1800)
            self.assertEqual(result["refresh_expires_in"], 2592000)

            me = result["me"]
            self.assertEqual(me["employee_id"], "t1:u10086")
            self.assertEqual(me["display_name"], "张三")
            self.assertEqual(me["username"], "zhangsan")
            self.assertEqual(me["tenant_id"], 1)
            self.assertEqual(me["tenant_name"], "st")
            self.assertEqual(me["dept_id"], 103)
            self.assertEqual(me["dept_name"], "财务部")
            self.assertEqual(me["roles"], ["finance"])
            self.assertEqual(me["permissions"], ["ai:skill:amazon-finance-audit"])
            self.assertEqual(me["auth_source"], "erp_oauth2")

            # Verify DB stores only hashes for client tokens and encrypts ERP tokens when key is configured
            raw_row = store._conn.execute("SELECT * FROM auth_sessions").fetchone()
            self.assertIsNotNone(raw_row)
            self.assertEqual(raw_row["access_token_hash"], hash_token(client_at))
            self.assertEqual(raw_row["refresh_token_hash"], hash_token(client_rt))
            row_dump = json.dumps(dict(raw_row), ensure_ascii=False)
            self.assertNotIn(client_at, row_dump)
            self.assertNotIn(client_rt, row_dump)
            self.assertTrue(str(raw_row["erp_access_token"]).startswith(ENCRYPTED_TOKEN_PREFIX))
            self.assertTrue(str(raw_row["erp_refresh_token"]).startswith(ENCRYPTED_TOKEN_PREFIX))
            self.assertNotIn(erp_at, row_dump)
            self.assertNotIn(erp_rt, row_dump)

            # Authenticate with issued BFF access token
            identity = await svc.authenticate_bearer(client_at)
            self.assertIsNotNone(identity)
            assert identity is not None
            self.assertEqual(identity.employee_id, "t1:u10086")
            self.assertEqual(identity.roles, ("finance",))
            self.assertEqual(identity.to_trusted_claims()["user_id"], 10086)
        finally:
            await svc.aclose()
            store.close()

    async def test_yudao_business_errors_distinguished_from_upstream_errors(self) -> None:
        mode_flag = {"case": "bad_cred"}

        def handler(request: httpx.Request) -> httpx.Response:
            if mode_flag["case"] == "bad_cred":
                return httpx.Response(200, json={"code": 1002000000, "msg": "账号密码不正确"})
            if mode_flag["case"] == "biz_401":
                return httpx.Response(200, json={"code": 401, "msg": "令牌已失效"})
            if mode_flag["case"] == "biz_500":
                return httpx.Response(200, json={"code": 500, "msg": "系统异常"})
            if mode_flag["case"] == "http_503":
                return httpx.Response(503, text="service unavailable")
            raise httpx.ConnectError("erp unreachable", request=request)

        svc, store = self._build_service(handler)
        try:
            with self.assertRaises(AuthError) as ctx1:
                await svc.login_password(1, None, "u1", "bad-pw")
            self.assertEqual(ctx1.exception.status_code, 401)
            self.assertEqual(ctx1.exception.code, "invalid_credentials")

            mode_flag["case"] = "biz_401"
            with self.assertRaises(AuthError) as ctx2:
                await svc.login_password(1, None, "u1", "bad-pw")
            self.assertEqual(ctx2.exception.status_code, 401)
            self.assertEqual(ctx2.exception.code, "invalid_credentials")

            mode_flag["case"] = "biz_500"
            with self.assertRaises(AuthError) as ctx3:
                await svc.login_password(1, None, "u1", "pw")
            self.assertEqual(ctx3.exception.status_code, 502)
            self.assertEqual(ctx3.exception.code, "upstream_erp_error")

            mode_flag["case"] = "http_503"
            with self.assertRaises(AuthError) as ctx4:
                await svc.login_password(1, None, "u1", "pw")
            self.assertEqual(ctx4.exception.status_code, 502)
            self.assertEqual(ctx4.exception.code, "upstream_erp_error")

            mode_flag["case"] = "connect_error"
            with self.assertRaises(AuthError) as ctx5:
                await svc.login_password(1, None, "u1", "pw")
            self.assertEqual(ctx5.exception.status_code, 502)
            self.assertEqual(ctx5.exception.code, "upstream_erp_error")
        finally:
            await svc.aclose()
            store.close()

    async def test_tenant_name_resolution_and_multi_tenant_user_id_isolation(self) -> None:
        tenant_calls: list[str] = []
        list_calls = {"count": 0, "fail": False}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/tenant/simple-list":
                list_calls["count"] += 1
                if list_calls["fail"]:
                    return httpx.Response(502, text="bad gateway")
                return httpx.Response(
                    200,
                    json={"code": 0, "data": [{"id": 1, "name": "st"}, {"id": 202, "name": "hk"}]},
                )
            if request.url.path == "/admin-api/system/tenant/get-id-by-name":
                name = request.url.params.get("name", "")
                tenant_calls.append(name)
                mapping = {"st": 1, "hk": 202}
                if name in mapping:
                    return httpx.Response(200, json={"code": 0, "data": mapping[name]})
                return httpx.Response(200, json={"code": 0, "data": None})
            if request.url.path == "/admin-api/system/oauth2/token":
                tid = request.headers["tenant-id"]
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": f"erp-at-{tid}",
                            "refresh_token": f"erp-rt-{tid}",
                            "token_type": "bearer",
                            "expires_in": 1800,
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                tid = request.headers["tenant-id"]
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "id": 100,
                            "username": f"user_{tid}",
                            "nickname": f"员工_{tid}",
                            "dept": {"id": int(tid) + 10, "name": f"部门_{tid}"},
                        },
                    },
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"user": {"id": 100}, "roles": ["staff"], "permissions": []}},
                )
            return httpx.Response(404)

        # Default expose_tenants=False hides tenant list and default_tenant_id from public auth/config
        svc_default, store_default = self._build_service(
            handler,
            erp_cfg=_make_erp_config(default_tenant_id=1),
        )
        try:
            pub_default = await svc_default.get_public_auth_config()
            self.assertEqual(pub_default["tenants"], [])
            self.assertIsNone(pub_default["default_tenant_id"])
            self.assertEqual(list_calls["count"], 0)
            with self.assertRaises(AuthError) as missing_ctx:
                await svc_default.login_password(None, "unknown-corp", "user_1", "pw1")
            self.assertEqual(missing_ctx.exception.status_code, 400)
            self.assertEqual(missing_ctx.exception.code, "invalid_tenant")
            self.assertEqual(missing_ctx.exception.field, "tenant_name")
        finally:
            await svc_default.aclose()
            store_default.close()

        tenant_calls.clear()
        svc, store = self._build_service(
            handler,
            erp_cfg=_make_erp_config(expose_tenants=True),
        )
        try:
            # Explicit expose_tenants=True fetches tenant list and caches within TTL
            pub1 = await svc.get_public_auth_config()
            pub2 = await svc.get_public_auth_config()
            self.assertEqual(len(pub1["tenants"]), 2)
            self.assertEqual(pub1["tenants"], pub2["tenants"])
            self.assertEqual(list_calls["count"], 1)

            # After TTL expires and ERP fails, degrades gracefully to empty list
            self.clock.advance(301)
            list_calls["fail"] = True
            pub3 = await svc.get_public_auth_config()
            self.assertEqual(pub3["tenants"], [])

            # Resolve tenant_name -> get-id-by-name for two tenants with identical user_id=100
            res_t1 = await svc.login_password(None, "st", "user_1", "pw1")
            res_t202 = await svc.login_password(None, "hk", "user_202", "pw2")

            self.assertEqual(tenant_calls, ["st", "hk"])
            self.assertEqual(res_t1["me"]["employee_id"], "t1:u100")
            self.assertEqual(res_t202["me"]["employee_id"], "t202:u100")
            self.assertNotEqual(res_t1["me"]["employee_id"], res_t202["me"]["employee_id"])

            id1 = await svc.authenticate_bearer(res_t1["access_token"])
            id202 = await svc.authenticate_bearer(res_t202["access_token"])
            assert id1 is not None and id202 is not None
            self.assertEqual(id1.employee_id, "t1:u100")
            self.assertEqual(id1.tenant_id, 1)
            self.assertEqual(id202.employee_id, "t202:u100")
            self.assertEqual(id202.tenant_id, 202)
        finally:
            await svc.aclose()
            store.close()

    async def test_sso_authorization_code_exchange(self) -> None:
        captured: dict[str, Any] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/oauth2/token":
                captured["headers"] = dict(request.headers)
                captured["form"] = parse_qs(request.content.decode("utf-8"))
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": "erp-sso-at",
                            "refresh_token": "erp-sso-rt",
                            "token_type": "bearer",
                            "expires_in": 1800,
                            "scope": "user.read",
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "id": 2001,
                            "username": "lisi",
                            "nickname": "李四",
                            "dept": {"id": 205, "name": "研发部"},
                        },
                    },
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "user": {"id": 2001, "username": "lisi", "nickname": "李四"},
                            "roles": ["dev"],
                            "permissions": ["ai:skill:ops-check"],
                        },
                    },
                )
            return httpx.Response(404)

        svc, store = self._build_service(handler)
        try:
            pub = await svc.get_public_auth_config()
            self.assertTrue(pub["sso_enabled"])
            self.assertEqual(pub["sso_authorize_url"], "https://erp-web.internal.test/sso/oauth2/authorize")
            self.assertEqual(pub["sso_client_id"], "ai-workspace")
            self.assertEqual(pub["sso_scope"], "user.read")

            res = await svc.exchange_sso_code(
                1,
                "st",
                code="auth-code-999",
                redirect_uri="http://127.0.0.1:43199/callback",
                state="csrf-state-123",
            )
            self.assertEqual(captured["headers"]["tenant-id"], "1")
            self.assertEqual(captured["form"]["grant_type"], ["authorization_code"])
            self.assertEqual(captured["form"]["code"], ["auth-code-999"])
            self.assertEqual(captured["form"]["redirect_uri"], ["http://127.0.0.1:43199/callback"])
            self.assertEqual(captured["form"]["state"], ["csrf-state-123"])

            self.assertTrue(res["access_token"].startswith(ACCESS_TOKEN_PREFIX))
            self.assertTrue(res["refresh_token"].startswith(REFRESH_TOKEN_PREFIX))
            self.assertEqual(res["me"]["employee_id"], "t1:u2001")
            self.assertEqual(res["me"]["roles"], ["dev"])
            self.assertEqual(res["me"]["permissions"], ["ai:skill:ops-check"])

            authed = await svc.authenticate_bearer(res["access_token"])
            assert authed is not None
            self.assertEqual(authed.employee_id, "t1:u2001")
        finally:
            await svc.aclose()
            store.close()

    async def test_refresh_rotation_and_realtime_permission_sync(self) -> None:
        state = {
            "roles": ["finance"],
            "permissions": [],
            "refresh_count": 0,
            "check_count": 0,
        }

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/oauth2/token":
                form = parse_qs(request.content.decode("utf-8"))
                grant = form.get("grant_type", [""])[0]
                if grant == "password":
                    return httpx.Response(
                        200,
                        json={
                            "code": 0,
                            "data": {
                                "access_token": "erp-at-v1",
                                "refresh_token": "erp-rt-v1",
                                "token_type": "bearer",
                                "expires_in": 1800,
                            },
                        },
                    )
                if grant == "refresh_token":
                    state["refresh_count"] += 1
                    n = state["refresh_count"] + 1
                    return httpx.Response(
                        200,
                        json={
                            "code": 0,
                            "data": {
                                "access_token": f"erp-at-v{n}",
                                "refresh_token": f"erp-rt-v{n}",
                                "token_type": "bearer",
                                "expires_in": 1800,
                            },
                        },
                    )
            if request.url.path == "/admin-api/system/oauth2/check-token":
                state["check_count"] += 1
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {"user_id": 10086, "tenant_id": 1, "scopes": ["user.read"]},
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "id": 10086,
                            "username": "zhangsan",
                            "nickname": "张三",
                            "dept": {"id": 103, "name": "财务部"},
                        },
                    },
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "user": {"id": 10086, "username": "zhangsan", "nickname": "张三"},
                            "roles": state["roles"],
                            "permissions": state["permissions"],
                        },
                    },
                )
            return httpx.Response(404)

        svc, store = self._build_service(handler, erp_recheck_interval_sec=300)
        try:
            login_res = await svc.login_password(1, "st", "zhangsan", "pw")
            old_at = login_res["access_token"]
            old_rt = login_res["refresh_token"]
            self.assertEqual(login_res["me"]["roles"], ["finance"])
            self.assertEqual(login_res["me"]["permissions"], [])

            # Within recheck interval -> zero check-token calls
            self.clock.advance(60)
            id_cached = await svc.authenticate_bearer(old_at)
            assert id_cached is not None
            self.assertEqual(state["check_count"], 0)

            # Admin grants new permissions in ERP -> refresh_session rotates tokens & syncs permissions
            state["roles"] = ["finance", "auditor"]
            state["permissions"] = ["ai:skill:amazon-finance-audit"]
            refreshed = await svc.refresh_session(old_rt)
            new_at = refreshed["access_token"]
            new_rt = refreshed["refresh_token"]

            self.assertNotEqual(new_at, old_at)
            self.assertNotEqual(new_rt, old_rt)
            self.assertEqual(refreshed["me"]["roles"], ["finance", "auditor"])
            self.assertEqual(refreshed["me"]["permissions"], ["ai:skill:amazon-finance-audit"])

            # Old access token and old refresh token are immediately rejected
            self.assertIsNone(await svc.authenticate_bearer(old_at))
            with self.assertRaises(AuthError) as replay_ctx:
                await svc.refresh_session(old_rt)
            self.assertEqual(replay_ctx.exception.status_code, 401)

            # New access token works with updated permissions
            id_new = await svc.authenticate_bearer(new_at)
            assert id_new is not None
            self.assertEqual(id_new.roles, ("finance", "auditor"))
            self.assertEqual(id_new.permissions, ("ai:skill:amazon-finance-audit",))

            # Advance past erp_recheck_interval_sec -> authenticate_bearer proactively rechecks ERP
            state["roles"] = ["finance"]
            self.clock.advance(305)
            id_rechecked = await svc.authenticate_bearer(new_at)
            assert id_rechecked is not None
            self.assertEqual(state["check_count"], 1)
            self.assertEqual(id_rechecked.roles, ("finance",))

            # New refresh token can refresh again
            refreshed2 = await svc.refresh_session(new_rt)
            self.assertNotEqual(refreshed2["refresh_token"], new_rt)
        finally:
            await svc.aclose()
            store.close()

    async def test_employee_disabled_or_resigned_revokes_session_immediately(self) -> None:
        disabled = {"flag": False}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/oauth2/token":
                form = parse_qs(request.content.decode("utf-8"))
                if form.get("grant_type") == ["refresh_token"] and disabled["flag"]:
                    return httpx.Response(200, json={"code": 1002000001, "msg": "账号已禁用"})
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": "erp-at-live",
                            "refresh_token": "erp-rt-live",
                            "token_type": "bearer",
                            "expires_in": 1800,
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"id": 88, "username": "wangwu", "nickname": "王五"}},
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"user": {"id": 88}, "roles": ["sales"], "permissions": []}},
                )
            return httpx.Response(404)

        svc, store = self._build_service(handler)
        try:
            res = await svc.login_password(1, "st", "wangwu", "pw")
            at = res["access_token"]
            rt = res["refresh_token"]
            self.assertIsNotNone(await svc.authenticate_bearer(at))

            # Employee resigns / disabled in ERP
            disabled["flag"] = True
            with self.assertRaises(AuthError) as ctx:
                await svc.refresh_session(rt)
            self.assertEqual(ctx.exception.status_code, 401)
            self.assertEqual(ctx.exception.code, "session_expired")

            # Local session must be revoked so even unexpired access token fails immediately
            rec = store.get_by_access_token_hash(hash_token(at))
            self.assertIsNotNone(rec)
            assert rec is not None
            self.assertIsNotNone(rec.revoked_at)
            self.assertIsNone(await svc.authenticate_bearer(at))
        finally:
            await svc.aclose()
            store.close()

    async def test_logout_revokes_local_session_and_calls_erp_delete_token(self) -> None:
        revoke_calls: list[dict[str, Any]] = []
        fail_revoke = {"flag": False}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "DELETE" and request.url.path == "/admin-api/system/oauth2/token":
                revoke_calls.append({
                    "token": request.url.params.get("token"),
                    "tenant_id": request.headers.get("tenant-id"),
                    "authorization": request.headers.get("authorization"),
                })
                if fail_revoke["flag"]:
                    return httpx.Response(500, json={"code": 500, "msg": "upstream error"})
                return httpx.Response(200, json={"code": 0, "data": True})
            if request.url.path == "/admin-api/system/oauth2/token":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": "erp-at-logout-test",
                            "refresh_token": "erp-rt-logout-test",
                            "token_type": "bearer",
                            "expires_in": 1800,
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"id": 99, "username": "zhaoliu", "nickname": "赵六"}},
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"user": {"id": 99}, "roles": [], "permissions": []}},
                )
            return httpx.Response(404)

        svc, store = self._build_service(handler)
        try:
            res = await svc.login_password(1, "st", "zhaoliu", "pw")
            out = await svc.logout(access_token=res["access_token"], refresh_token=res["refresh_token"])
            self.assertEqual(out, {"logged_out": True})
            self.assertEqual(len(revoke_calls), 1)
            self.assertEqual(revoke_calls[0]["token"], "erp-at-logout-test")
            self.assertEqual(revoke_calls[0]["tenant_id"], "1")
            self.assertEqual(
                revoke_calls[0]["authorization"],
                _expected_basic_header("ai-workspace", "test-client-secret-placeholder"),
            )

            self.assertIsNone(await svc.authenticate_bearer(res["access_token"]))
            with self.assertRaises(AuthError) as ctx:
                await svc.refresh_session(res["refresh_token"])
            self.assertEqual(ctx.exception.status_code, 401)

            # Best-effort revoke: even if ERP returns 500, local logout succeeds
            res2 = await svc.login_password(1, "st", "zhaoliu", "pw")
            fail_revoke["flag"] = True
            out2 = await svc.logout(access_token=res2["access_token"])
            self.assertEqual(out2, {"logged_out": True})
            self.assertIsNone(await svc.authenticate_bearer(res2["access_token"]))
        finally:
            await svc.aclose()
            store.close()

    async def test_hybrid_vs_erp_oauth2_static_token_handling(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/oauth2/token":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "access_token": "erp-at-hybrid",
                            "refresh_token": "erp-rt-hybrid",
                            "token_type": "bearer",
                            "expires_in": 1800,
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"id": 7, "username": "alice", "nickname": "Alice"}},
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"user": {"id": 7}, "roles": [], "permissions": []}},
                )
            return httpx.Response(404)

        # hybrid accepts both BFF token and legacy static token
        svc_hybrid, store_hybrid = self._build_service(
            handler, mode="hybrid", legacy_token="legacy-static-token"
        )
        try:
            res = await svc_hybrid.login_password(1, "st", "alice", "pw")
            id_bff = await svc_hybrid.authenticate_bearer(res["access_token"])
            id_legacy = await svc_hybrid.authenticate_bearer("legacy-static-token")
            assert id_bff is not None and id_legacy is not None
            self.assertEqual(id_bff.auth_source, "erp_oauth2")
            self.assertEqual(id_bff.employee_id, "t1:u7")
            self.assertEqual(id_legacy.auth_source, "legacy_static")
            self.assertEqual(id_legacy.employee_id, "mvp-jax")
        finally:
            await svc_hybrid.aclose()
            store_hybrid.close()

        # erp_oauth2 strictly rejects legacy static token
        svc_strict, store_strict = self._build_service(
            handler, mode="erp_oauth2", legacy_token="legacy-static-token"
        )
        try:
            res2 = await svc_strict.login_password(1, "st", "alice", "pw")
            self.assertIsNotNone(await svc_strict.authenticate_bearer(res2["access_token"]))
            self.assertIsNone(await svc_strict.authenticate_bearer("legacy-static-token"))
        finally:
            await svc_strict.aclose()
            store_strict.close()

    async def test_profile_and_permissions_degradation_and_check_token_fallback(self) -> None:
        scenario = {"mode": "perm_403"}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/admin-api/system/oauth2/user/get":
                if scenario["mode"] == "user_fail":
                    return httpx.Response(200, json={"code": 403, "msg": "no user scope"})
                if scenario["mode"] == "missing_id":
                    return httpx.Response(
                        200, json={"code": 0, "data": {"username": "noid", "nickname": "无ID用户"}}
                    )
                if scenario["mode"] == "both_fail":
                    return httpx.Response(200, json={"code": 401, "msg": "invalid token"})
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"id": 50, "username": "onlyuser", "nickname": "仅基础信息"}},
                )
            if request.url.path == "/admin-api/system/auth/get-permission-info":
                if scenario["mode"] == "perm_403":
                    return httpx.Response(200, json={"code": 403, "msg": "forbidden"})
                if scenario["mode"] == "both_fail":
                    return httpx.Response(200, json={"code": 401, "msg": "invalid token"})
                if scenario["mode"] == "missing_id":
                    return httpx.Response(200, json={"code": 403, "msg": "forbidden"})
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "user": {"id": 60, "username": "fromperm", "nickname": "权限兜底用户", "deptId": 12},
                            "roles": ["ops"],
                            "permissions": ["ai:skill:*"],
                        },
                    },
                )
            if request.url.path == "/admin-api/system/oauth2/check-token":
                return httpx.Response(
                    200, json={"code": 0, "data": {"user_id": 77, "tenant_id": 1, "scopes": ["user.read"]}}
                )
            return httpx.Response(404)

        client = YudaoOAuth2Client(_make_erp_config(), transport=httpx.MockTransport(handler))
        try:
            # 1. get-permission-info returns 403 -> degrades to empty roles/permissions
            p1 = await client.fetch_user_profile_and_permissions(1, "tok")
            self.assertEqual(p1["user_id"], 50)
            self.assertEqual(p1["roles"], ())
            self.assertEqual(p1["permissions"], ())

            # 2. user/get fails -> degrades to get-permission-info user block
            scenario["mode"] = "user_fail"
            p2 = await client.fetch_user_profile_and_permissions(1, "tok")
            self.assertEqual(p2["user_id"], 60)
            self.assertEqual(p2["display_name"], "权限兜底用户")
            self.assertEqual(p2["dept_id"], 12)
            self.assertEqual(p2["roles"], ("ops",))

            # 3. missing user_id in user/get -> falls back to check-token
            scenario["mode"] = "missing_id"
            p3 = await client.fetch_user_profile_and_permissions(1, "tok")
            self.assertEqual(p3["user_id"], 77)
            self.assertEqual(p3["display_name"], "无ID用户")

            # 4. both fail -> raises AuthError
            scenario["mode"] = "both_fail"
            with self.assertRaises(AuthError) as ctx:
                await client.fetch_user_profile_and_permissions(1, "tok")
            self.assertEqual(ctx.exception.status_code, 401)
        finally:
            await client.aclose()


class TestSkillRbacAuthorization(unittest.TestCase):
    """Verify fail-closed RBAC matrix across visibility, allowed_roles, required_permissions, and admins."""

    def setUp(self) -> None:
        self.auth_cfg = AuthConfig(
            mode="erp_oauth2",
            admin_roles=("super_admin", "tenant_admin"),
            default_skill_visibility="all_employees",
            skill_access={
                "finance-audit": SkillAccessRule(
                    visibility="restricted",
                    allowed_roles=("finance",),
                    required_permissions=("ai:skill:amazon-finance-audit",),
                ),
                "ops-diagnostic": SkillAccessRule(visibility="ops_and_dev"),
                "role-only-skill": SkillAccessRule(
                    visibility="all_employees",
                    allowed_roles=("finance",),
                ),
            },
        )
        self.legacy_user = EmployeeIdentity(
            employee_id="mvp-jax", display_name="Jax", auth_source="legacy_static"
        )
        self.normal_user = EmployeeIdentity(
            employee_id="t1:u10",
            display_name="普通员工",
            auth_source="erp_oauth2",
            roles=("sales",),
            permissions=(),
        )
        self.finance_user = EmployeeIdentity(
            employee_id="t1:u11",
            display_name="财务专员",
            auth_source="erp_oauth2",
            roles=("finance",),
            permissions=(),
        )
        self.perm_user = EmployeeIdentity(
            employee_id="t1:u12",
            display_name="专项授权员工",
            auth_source="erp_oauth2",
            roles=("sales",),
            permissions=("ai:skill:amazon-finance-audit",),
        )
        self.direct_skill_perm_user = EmployeeIdentity(
            employee_id="t1:u13",
            display_name="直授技能员工",
            auth_source="erp_oauth2",
            roles=(),
            permissions=("ai:skill:ops-diagnostic",),
        )
        self.wildcard_perm_user = EmployeeIdentity(
            employee_id="t1:u14",
            display_name="通配权限员工",
            auth_source="erp_oauth2",
            roles=(),
            permissions=("ai:skill:*",),
        )
        self.super_admin = EmployeeIdentity(
            employee_id="t1:u1",
            display_name="超级管理员",
            auth_source="erp_oauth2",
            roles=("super_admin",),
            permissions=(),
        )
        self.tenant_admin = EmployeeIdentity(
            employee_id="t1:u2",
            display_name="租户管理员",
            auth_source="erp_oauth2",
            roles=("tenant_admin",),
            permissions=(),
        )

    def test_rbac_matrix(self) -> None:
        # 1. legacy_static always allowed
        self.assertTrue(is_skill_authorized("ops-diagnostic", {"visibility": "ops_and_dev"}, self.legacy_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("finance-audit", {}, self.legacy_user, self.auth_cfg))

        # 2. all_employees (explicit or default)
        self.assertTrue(is_skill_authorized("general-helper", {"visibility": "all_employees"}, self.normal_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("general-helper", {}, self.normal_user, self.auth_cfg))

        # 3. ops_and_dev fail-closed for normal users, allowed for admins & direct/wildcard skill permission
        self.assertFalse(is_skill_authorized("ops-diagnostic", {"visibility": "ops_and_dev"}, self.normal_user, self.auth_cfg))
        self.assertFalse(is_skill_authorized("meta-only-ops", SimpleNamespace(visibility="ops_and_dev"), self.normal_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ops-diagnostic", {}, self.direct_skill_perm_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ops-diagnostic", {}, self.wildcard_perm_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ops-diagnostic", {}, self.super_admin, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ops-diagnostic", {}, self.tenant_admin, self.auth_cfg))

        # 4. allowed_roles + required_permissions
        self.assertFalse(is_skill_authorized("finance-audit", {}, self.normal_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("finance-audit", {}, self.finance_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("finance-audit", {}, self.perm_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("finance-audit", {}, self.super_admin, self.auth_cfg))

        # 5. explicit allowed_roles overrides all_employees visibility (fail-closed)
        self.assertFalse(is_skill_authorized("role-only-skill", {"visibility": "all_employees"}, self.normal_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("role-only-skill", {"visibility": "all_employees"}, self.finance_user, self.auth_cfg))

        # 6. object skill_meta with allowed_roles / required_permissions
        meta_obj = SimpleNamespace(
            visibility="restricted",
            allowed_roles=("finance",),
            required_permissions=("ai:skill:amazon-finance-audit",),
        )
        self.assertFalse(is_skill_authorized("ad-hoc-skill", meta_obj, self.normal_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ad-hoc-skill", meta_obj, self.finance_user, self.auth_cfg))
        self.assertTrue(is_skill_authorized("ad-hoc-skill", meta_obj, self.perm_user, self.auth_cfg))


class TestAuthSessionStoresAndMigrationDdl(unittest.TestCase):
    """Verify SQLite co-existence, PostgresAuthSessionStore Core operations, factory routing, and 002 DDL alignment."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_sqlite_store_coexists_with_company_v1_db(self) -> None:
        shared_db = self.tmp_dir / "company_v1.db"
        v1_store = SqliteV1Store(shared_db, self.tmp_dir / "artifacts")
        auth_store = SqliteAuthSessionStore(shared_db)
        try:
            conv = v1_store.create_conversation(
                "t1:u100",
                {"id": "calc", "version": "1.0.0", "name": "计算器", "egress": "byok_allowed"},
            )
            rec = auth_store.create_session(
                session_id="sess-coexist-1",
                employee_id="t1:u100",
                tenant_id=1,
                tenant_name="st",
                user_id=100,
                username="zhangsan",
                display_name="张三",
                dept_id=103,
                dept_name="财务部",
                avatar="",
                roles=("finance",),
                permissions=("ai:skill:calc",),
                access_token_hash=hash_token("dsh_at_test1"),
                refresh_token_hash=hash_token("dsh_rt_test1"),
                access_expires_at="2026-12-01T00:00:00.000000Z",
                refresh_expires_at="2026-12-31T00:00:00.000000Z",
                erp_access_token="erp-at-1",
                erp_refresh_token="erp-rt-1",
                erp_expires_at="2026-12-01T00:00:00.000000Z",
                last_erp_checked_at="2026-11-28T00:00:00.000000Z",
            )
            self.assertEqual(rec.employee_id, "t1:u100")
            self.assertIsNotNone(v1_store.get_conversation("t1:u100", conv["id"]))
            self.assertIsNotNone(auth_store.get_by_access_token_hash(hash_token("dsh_at_test1")))
        finally:
            auth_store.close()
            v1_store.close()

    def test_postgres_store_sqlalchemy_core_crud_and_rotation(self) -> None:
        engine = _new_shared_sqlite_engine()
        store = PostgresAuthSessionStore(
            schema=None,
            auto_migrate=True,
            engine=engine,
            token_encryption_key="pg-test-cipher-key",
        )
        try:
            self.assertEqual(store.backend_name, "postgres")
            self.assertIn("auth_sessions", inspect(engine).get_table_names())

            h_at1 = hash_token("dsh_at_pg1")
            h_rt1 = hash_token("dsh_rt_pg1")
            created = store.create_session(
                session_id="sess-pg-1",
                employee_id="t1:u500",
                tenant_id=1,
                tenant_name="st",
                user_id=500,
                username="pguser",
                display_name="PG员工",
                dept_id=10,
                dept_name="研发部",
                avatar="https://a/b.png",
                roles=("dev",),
                permissions=("ai:skill:demo",),
                access_token_hash=h_at1,
                refresh_token_hash=h_rt1,
                access_expires_at="2026-12-01T00:00:00.000000Z",
                refresh_expires_at="2026-12-31T00:00:00.000000Z",
                erp_access_token="erp-pg-at-1",
                erp_refresh_token="erp-pg-rt-1",
                erp_expires_at="2026-12-01T00:00:00.000000Z",
                last_erp_checked_at="2026-11-28T00:00:00.000000Z",
            )
            self.assertEqual(created.erp_access_token, "erp-pg-at-1")

            loaded = store.get_by_access_token_hash(h_at1)
            assert loaded is not None
            self.assertEqual(loaded.session_id, "sess-pg-1")
            self.assertEqual(loaded.erp_access_token, "erp-pg-at-1")

            # Rotate tokens
            h_at2 = hash_token("dsh_at_pg2")
            h_rt2 = hash_token("dsh_rt_pg2")
            rotated = store.rotate_session(
                "sess-pg-1",
                expected_refresh_token_hash=h_rt1,
                new_access_token_hash=h_at2,
                new_refresh_token_hash=h_rt2,
                access_expires_at="2026-12-02T00:00:00.000000Z",
                refresh_expires_at="2027-01-01T00:00:00.000000Z",
                erp_access_token="erp-pg-at-2",
                erp_refresh_token="erp-pg-rt-2",
                erp_expires_at="2026-12-02T00:00:00.000000Z",
                last_erp_checked_at="2026-11-28T01:00:00.000000Z",
                roles=("dev", "ops"),
            )
            assert rotated is not None
            self.assertEqual(rotated.roles, ("dev", "ops"))
            self.assertIsNone(store.get_by_access_token_hash(h_at1))
            self.assertIsNone(store.get_by_refresh_token_hash(h_rt1))
            self.assertIsNotNone(store.get_by_access_token_hash(h_at2))

            # Replay rotation with stale refresh hash must return None
            self.assertIsNone(
                store.rotate_session(
                    "sess-pg-1",
                    expected_refresh_token_hash=h_rt1,
                    new_access_token_hash=hash_token("dsh_at_pg3"),
                    new_refresh_token_hash=hash_token("dsh_rt_pg3"),
                    access_expires_at="2026-12-03T00:00:00.000000Z",
                    refresh_expires_at="2027-01-02T00:00:00.000000Z",
                    erp_access_token="erp-pg-at-3",
                    erp_refresh_token="erp-pg-rt-3",
                    erp_expires_at=None,
                    last_erp_checked_at="2026-11-28T02:00:00.000000Z",
                )
            )

            # Update ERP checked metadata
            checked = store.update_erp_checked(
                "sess-pg-1",
                last_erp_checked_at="2026-11-28T03:00:00.000000Z",
                permissions=("ai:skill:*",),
            )
            assert checked is not None
            self.assertEqual(checked.permissions, ("ai:skill:*",))

            # Revoke by access token hash
            revoked = store.revoke_by_access_token_hash(h_at2)
            assert revoked is not None
            self.assertIsNotNone(revoked.revoked_at)
            self.assertFalse(store.revoke_session("sess-pg-1"))
        finally:
            store.close()
            engine.dispose()

    def test_create_auth_session_store_routing_and_schema_guardrail(self) -> None:
        default_db = self.tmp_dir / "company_v1.db"
        s1 = create_auth_session_store(None, default_db)
        try:
            self.assertIsInstance(s1, SqliteAuthSessionStore)
            self.assertEqual(s1.db_path, default_db)
        finally:
            s1.close()

        s2 = create_auth_session_store({"v1_store_url": "sqlite:///:memory:"}, default_db)
        try:
            self.assertIsInstance(s2, SqliteAuthSessionStore)
        finally:
            s2.close()

        captured: list[tuple[str, dict[str, object]]] = []

        class _StubEngine:
            dialect = SimpleNamespace(name="postgresql")

            def dispose(self) -> None:
                pass

        import sqlalchemy as sa

        def _fake_create_engine(url: str, **kwargs: object) -> _StubEngine:
            captured.append((url, dict(kwargs)))
            return _StubEngine()

        with patch.object(sa, "create_engine", side_effect=_fake_create_engine):
            pg = create_auth_session_store(
                {
                    "v1_store_url": "postgresql://svc_user:placeholder_pw@pg.internal:5432/appdb",
                    "v1_store_schema": "company_v1",
                },
                default_db,
            )
            self.assertIsInstance(pg, PostgresAuthSessionStore)
            assert isinstance(pg, PostgresAuthSessionStore)
            self.assertEqual(pg.schema, "company_v1")
            pg.close()

        self.assertEqual(len(captured), 1)
        self.assertTrue(captured[0][0].startswith("postgresql+psycopg://"))
        self.assertTrue(captured[0][1]["pool_pre_ping"])

        # Schema guardrail must reject agentos and invalid identifiers
        for bad_schema in ("agentos", "AgentOS", "", "bad-schema", "123_x"):
            with self.assertRaises(ValueError):
                build_auth_sessions_table(schema=bad_schema)

        # Unsupported backend scheme must not leak DB passwords
        with self.assertRaises(ValueError) as ctx:
            create_auth_session_store("mysql://u:super_secret_pw_do_not_leak@db/app", default_db)
        self.assertNotIn("super_secret_pw_do_not_leak", str(ctx.exception))

    def test_002_migration_sql_matches_sqlalchemy_table_definition_exactly(self) -> None:
        self.assertTrue(MIGRATION_SQL_PATH.is_file(), f"Missing {MIGRATION_SQL_PATH}")
        sql_text = MIGRATION_SQL_PATH.read_text(encoding="utf-8")
        self.assertTrue(sql_text.endswith("\n"))

        required_fragments = [
            "CREATE SCHEMA IF NOT EXISTS company_v1;",
            "CREATE TABLE IF NOT EXISTS company_v1.auth_sessions",
            "uq_auth_sessions_access_token_hash",
            "uq_auth_sessions_refresh_token_hash",
            "idx_auth_sessions_tenant_user",
            "idx_auth_sessions_employee_id",
            "idx_auth_sessions_refresh_expires_at",
            "COMMENT ON TABLE company_v1.auth_sessions",
            "COMMENT ON COLUMN company_v1.auth_sessions.access_token_hash",
            "COMMENT ON COLUMN company_v1.auth_sessions.refresh_token_hash",
            "COMMENT ON INDEX company_v1.uq_auth_sessions_access_token_hash",
            "COMMENT ON INDEX company_v1.uq_auth_sessions_refresh_token_hash",
        ]
        for frag in required_fragments:
            self.assertIn(frag, sql_text, f"Missing expected SQL fragment: {frag}")

        # Executable DDL must never reference Agno's reserved agentos schema
        no_block_comments = re.sub(r"/\*.*?\*/", "", sql_text, flags=re.DOTALL)
        executable_sql = "\n".join(
            line for line in no_block_comments.splitlines() if not line.lstrip().startswith("--")
        )
        self.assertNotIn("agentos", executable_sql.lower())

        # Execute table & index DDL in SQLite to extract exact DDL columns & indexes
        conn = sqlite3.connect(":memory:")
        try:
            for raw_stmt in executable_sql.split(";"):
                stmt = raw_stmt.strip()
                if not stmt:
                    continue
                upper = stmt.upper()
                if upper in ("BEGIN", "COMMIT") or upper.startswith(("CREATE SCHEMA", "COMMENT ON")):
                    continue
                conn.execute(stmt.replace("company_v1.", ""))

            ddl_columns = [
                (str(row[1]), bool(row[3]), bool(row[5]))
                for row in conn.execute("PRAGMA table_info(auth_sessions)").fetchall()
            ]
            ddl_index_map: dict[str, tuple[bool, tuple[str, ...]]] = {}
            for idx_row in conn.execute("PRAGMA index_list(auth_sessions)").fetchall():
                idx_name = str(idx_row[1])
                if idx_name.startswith("sqlite_autoindex_"):
                    continue
                is_unique = bool(idx_row[2])
                idx_cols = tuple(
                    str(col_row[2])
                    for col_row in conn.execute(f"PRAGMA index_info({idx_name})").fetchall()
                )
                ddl_index_map[idx_name] = (is_unique, idx_cols)
        finally:
            conn.close()

        # Compare 1:1 against SQLAlchemy Core Table definition in PostgresAuthSessionStore
        sa_table = PostgresAuthSessionStore.build_table(schema="company_v1")
        self.assertEqual(sa_table.schema, "company_v1")
        self.assertEqual(sa_table.name, "auth_sessions")

        sa_columns = [
            (col.name, not col.nullable, bool(col.primary_key))
            for col in sa_table.columns
        ]
        # Note: SQLite PRAGMA table_info reports notnull=0 for non-INTEGER PRIMARY KEY unless explicitly NOT NULL
        ddl_col_names = [c[0] for c in ddl_columns]
        sa_col_names = [c[0] for c in sa_columns]
        self.assertEqual(ddl_col_names, sa_col_names)

        for (d_name, d_notnull, d_pk), (s_name, s_notnull, s_pk) in zip(ddl_columns, sa_columns):
            self.assertEqual(d_name, s_name)
            self.assertEqual(d_pk, s_pk, f"Primary key mismatch for column {d_name}")
            if not d_pk:
                self.assertEqual(d_notnull, s_notnull, f"Nullability mismatch for column {d_name}")

        sa_index_map: dict[str, tuple[bool, tuple[str, ...]]] = {
            str(idx.name): (bool(idx.unique), tuple(col.name for col in idx.columns))
            for idx in sa_table.indexes
        }
        self.assertEqual(ddl_index_map, sa_index_map)
        self.assertEqual(
            set(ddl_index_map.keys()),
            {
                "uq_auth_sessions_access_token_hash",
                "uq_auth_sessions_refresh_token_hash",
                "idx_auth_sessions_tenant_user",
                "idx_auth_sessions_employee_id",
                "idx_auth_sessions_refresh_expires_at",
            },
        )
        self.assertEqual(ddl_index_map["uq_auth_sessions_access_token_hash"], (True, ("access_token_hash",)))
        self.assertEqual(ddl_index_map["uq_auth_sessions_refresh_token_hash"], (True, ("refresh_token_hash",)))
        self.assertEqual(ddl_index_map["idx_auth_sessions_tenant_user"], (False, ("tenant_id", "user_id")))
        self.assertEqual(ddl_index_map["idx_auth_sessions_employee_id"], (False, ("employee_id",)))
        self.assertEqual(ddl_index_map["idx_auth_sessions_refresh_expires_at"], (False, ("refresh_expires_at",)))

        # Also check SqliteAuthSessionStore creates the exact same column list and indexes
        mem_sqlite = SqliteAuthSessionStore(":memory:")
        try:
            sqlite_cols = [
                str(r["name"])
                for r in mem_sqlite._conn.execute("PRAGMA table_info(auth_sessions)").fetchall()
            ]
            self.assertEqual(sqlite_cols, sa_col_names)
        finally:
            mem_sqlite.close()

        # Verify PostgresAuthSessionStore.build_ddl_statements covers schema, table, and all 5 indexes
        fake_pg_engine = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))
        pg_ddl_store = PostgresAuthSessionStore(
            schema="company_v1",
            auto_migrate=False,
            engine=fake_pg_engine,
        )
        pg_ddl_text = "\n".join(pg_ddl_store.build_ddl_statements())
        self.assertIn("CREATE SCHEMA IF NOT EXISTS company_v1", pg_ddl_text)
        self.assertIn("CREATE TABLE IF NOT EXISTS company_v1.auth_sessions", pg_ddl_text)
        for idx_name in ddl_index_map:
            self.assertIn(idx_name, pg_ddl_text)


if __name__ == "__main__":
    unittest.main()
