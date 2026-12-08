"""ERP OAuth 2.0 + BFF token exchange authentication and RBAC module for /v1 gateway.

Provides:
- Configuration parsing (``AuthConfig``, ``ErpOAuth2Config``, ``SkillAccessRule``)
  with 100% backward compatibility for ``legacy_static`` configs.
- Async Yudao ERP OAuth 2.0 client (``YudaoOAuth2Client``) over ``httpx.AsyncClient``
  supporting offline ``httpx.AsyncBaseTransport`` mocking.
- Dual-backend durable session persistence (``SqliteAuthSessionStore`` for SQLite WAL
  and ``PostgresAuthSessionStore`` via lazy-imported SQLAlchemy Core on
  ``company_v1.auth_sessions``), storing only SHA-256 hashes of client tokens.
- Fail-closed skill RBAC authorization (``is_skill_authorized``).
- Unified BFF auth service (``V1AuthService``) handling public auth discovery,
  password/SSO login, atomic refresh token rotation with ERP liveness checks,
  logout with best-effort upstream revocation, and bearer token authentication.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import importlib.util
import json
import logging
import os
import re
import secrets
import sqlite3
import struct
import threading
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence
from uuid import uuid4

import httpx

logger = logging.getLogger(__name__)

VALID_AUTH_MODES = frozenset({"legacy_static", "hybrid", "erp_oauth2"})
DEFAULT_ADMIN_ROLES: tuple[str, ...] = ("super_admin", "tenant_admin")
ACCESS_TOKEN_PREFIX = "dsh_at_"
REFRESH_TOKEN_PREFIX = "dsh_rt_"
ENCRYPTED_TOKEN_PREFIX = "enc:v1:"
SCHEMA_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
RESERVED_SCHEMAS = frozenset({"agentos"})

_UNSET: Any = object()


class AuthError(Exception):
    """Structured authentication or authorization failure raised by ERP/BFF auth flows."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        field: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = int(status_code)
        self.code = str(code)
        self.message = str(message)
        self.retryable = bool(retryable)
        self.field = field


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_utc_iso(dt: datetime) -> str:
    """Format a datetime as fixed-width UTC ISO-8601 for deterministic string comparisons."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _parse_utc_iso(raw: str) -> datetime:
    trimmed = raw.strip()
    if trimmed.endswith("Z"):
        trimmed = trimmed[:-1] + "+00:00"
    parsed = datetime.fromisoformat(trimmed)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _is_expired(expires_at_iso: str, now: datetime) -> bool:
    return _parse_utc_iso(expires_at_iso) <= now


def _normalize_str_tuple(raw: Any) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, str):
        trimmed = raw.strip()
        return (trimmed,) if trimmed else ()
    if isinstance(raw, (list, tuple, set, frozenset)):
        seen: set[str] = set()
        result: list[str] = []
        for item in raw:
            val = str(item).strip()
            if val and val not in seen:
                seen.add(val)
                result.append(val)
        return tuple(result)
    return ()


def _parse_bool(raw: Any, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return default
    text_val = str(raw).strip().lower()
    if text_val in ("1", "true", "yes", "on"):
        return True
    if text_val in ("0", "false", "no", "off"):
        return False
    return default


def _parse_optional_int(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    trimmed = str(raw).strip()
    if not trimmed:
        return None
    return int(trimmed)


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


def _normalize_postgres_url(dsn: str) -> str:
    trimmed = dsn.strip()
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
    raise ValueError(f"Unsupported PostgreSQL DSN scheme: {scheme!r}")


def format_erp_employee_id(tenant_id: int, user_id: int) -> str:
    """Build globally unique tenant-scoped employee identifier ``t{tenant_id}:u{user_id}``."""
    return f"t{int(tenant_id)}:u{int(user_id)}"


def generate_access_token() -> str:
    """Generate a high-entropy BFF client access token with the ``dsh_at_`` prefix."""
    return f"{ACCESS_TOKEN_PREFIX}{secrets.token_urlsafe(32)}"


def generate_refresh_token() -> str:
    """Generate a high-entropy BFF client refresh token with the ``dsh_rt_`` prefix."""
    return f"{REFRESH_TOKEN_PREFIX}{secrets.token_urlsafe(32)}"


def hash_token(raw_token: str) -> str:
    """Compute the SHA-256 hex digest persisted for client access/refresh tokens."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class _TokenCipher:
    """Optional stdlib authenticated symmetric cipher (SHA-256 CTR + HMAC-SHA256) for ERP tokens at rest."""

    def __init__(self, key: str = "") -> None:
        raw_key = key.encode("utf-8") if key else b""
        self._enabled = bool(raw_key)
        if self._enabled:
            self._enc_key = hmac.new(raw_key, b"company_v1_auth:enc:v1", hashlib.sha256).digest()
            self._mac_key = hmac.new(raw_key, b"company_v1_auth:mac:v1", hashlib.sha256).digest()
        else:
            self._enc_key = b""
            self._mac_key = b""

    @property
    def enabled(self) -> bool:
        return self._enabled

    def _keystream(self, nonce: bytes, length: int) -> bytes:
        blocks = bytearray()
        counter = 0
        while len(blocks) < length:
            digest = hashlib.sha256(
                self._enc_key + nonce + struct.pack(">I", counter)
            ).digest()
            blocks.extend(digest)
            counter += 1
        return bytes(blocks[:length])

    def protect(self, plaintext: str) -> str:
        if not plaintext or not self._enabled:
            return plaintext
        if plaintext.startswith(ENCRYPTED_TOKEN_PREFIX):
            return plaintext
        data = plaintext.encode("utf-8")
        nonce = secrets.token_bytes(16)
        stream = self._keystream(nonce, len(data))
        ciphertext = bytes(a ^ b for a, b in zip(data, stream))
        tag = hmac.new(self._mac_key, b"v1" + nonce + ciphertext, hashlib.sha256).digest()
        encoded = base64.urlsafe_b64encode(nonce + tag + ciphertext).decode("ascii")
        return f"{ENCRYPTED_TOKEN_PREFIX}{encoded}"

    def unprotect(self, stored: str) -> str:
        if not stored or not stored.startswith(ENCRYPTED_TOKEN_PREFIX):
            return stored
        if not self._enabled:
            raise AuthError(
                500,
                "auth_misconfigured",
                "检测到已加密的 ERP 会话令牌，但未配置 token_encryption_key。",
            )
        payload = base64.urlsafe_b64decode(stored[len(ENCRYPTED_TOKEN_PREFIX) :].encode("ascii"))
        if len(payload) < 48:
            raise AuthError(500, "auth_session_corrupted", "服务端会话令牌密文格式异常。")
        nonce = payload[:16]
        tag = payload[16:48]
        ciphertext = payload[48:]
        expected = hmac.new(self._mac_key, b"v1" + nonce + ciphertext, hashlib.sha256).digest()
        if not hmac.compare_digest(tag, expected):
            raise AuthError(500, "auth_session_corrupted", "服务端会话令牌完整性校验失败。")
        stream = self._keystream(nonce, len(ciphertext))
        plaintext = bytes(a ^ b for a, b in zip(ciphertext, stream))
        return plaintext.decode("utf-8")


@dataclass(frozen=True)
class EmployeeIdentity:
    """Authenticated employee identity attached to requests and Agno TrustedContext."""

    employee_id: str
    display_name: str
    auth_source: str
    username: str = ""
    user_id: int | None = None
    tenant_id: int | None = None
    tenant_name: str = ""
    dept_id: int | None = None
    dept_name: str = ""
    avatar: str = ""
    roles: tuple[str, ...] = ()
    permissions: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.roles, tuple):
            object.__setattr__(self, "roles", _normalize_str_tuple(self.roles))
        if not isinstance(self.permissions, tuple):
            object.__setattr__(self, "permissions", _normalize_str_tuple(self.permissions))

    def to_me_dict(self) -> dict[str, Any]:
        """Serialize identity for ``GET /v1/me`` and login/refresh ``me`` payloads."""
        return {
            "employee_id": self.employee_id,
            "display_name": self.display_name,
            "username": self.username or None,
            "tenant_id": self.tenant_id,
            "tenant_name": self.tenant_name or None,
            "dept_id": self.dept_id,
            "dept_name": self.dept_name or None,
            "avatar": self.avatar or None,
            "roles": list(self.roles),
            "permissions": list(self.permissions),
            "auth_source": self.auth_source,
        }

    def to_trusted_claims(self) -> dict[str, Any]:
        """Serialize identity claims for Agno ``TrustedContext`` injection."""
        return {
            "employee_id": self.employee_id,
            "display_name": self.display_name,
            "username": self.username,
            "user_id": self.user_id,
            "tenant_id": self.tenant_id,
            "tenant_name": self.tenant_name,
            "dept_id": self.dept_id,
            "dept_name": self.dept_name,
            "roles": list(self.roles),
            "permissions": list(self.permissions),
            "auth_source": self.auth_source,
        }


@dataclass
class AuthSessionRecord:
    """Durable server-side BFF authentication session record."""

    session_id: str
    employee_id: str
    tenant_id: int
    tenant_name: str
    user_id: int
    username: str
    display_name: str
    dept_id: int | None
    dept_name: str
    avatar: str
    roles: tuple[str, ...]
    permissions: tuple[str, ...]
    access_token_hash: str
    refresh_token_hash: str
    access_expires_at: str
    refresh_expires_at: str
    erp_access_token: str
    erp_refresh_token: str
    erp_expires_at: str | None
    last_erp_checked_at: str
    revoked_at: str | None
    created_at: str
    updated_at: str

    def to_identity(self) -> EmployeeIdentity:
        """Project the persisted session record to an ``EmployeeIdentity``."""
        return EmployeeIdentity(
            employee_id=self.employee_id,
            display_name=self.display_name,
            auth_source="erp_oauth2",
            username=self.username,
            user_id=self.user_id,
            tenant_id=self.tenant_id,
            tenant_name=self.tenant_name,
            dept_id=self.dept_id,
            dept_name=self.dept_name,
            avatar=self.avatar,
            roles=tuple(self.roles),
            permissions=tuple(self.permissions),
        )


@dataclass(frozen=True)
class SkillAccessRule:
    """Per-skill RBAC access policy override configured under ``auth.skill_access``."""

    visibility: str | None = None
    allowed_roles: tuple[str, ...] = ()
    required_permissions: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.visibility is not None:
            cleaned = str(self.visibility).strip()
            object.__setattr__(self, "visibility", cleaned or None)
        if not isinstance(self.allowed_roles, tuple):
            object.__setattr__(self, "allowed_roles", _normalize_str_tuple(self.allowed_roles))
        if not isinstance(self.required_permissions, tuple):
            object.__setattr__(
                self, "required_permissions", _normalize_str_tuple(self.required_permissions)
            )


@dataclass(frozen=True)
class ErpOAuth2Config:
    """Yudao ERP OAuth 2.0 upstream configuration."""

    base_url: str = ""
    sso_authorize_url: str = ""
    client_id: str = "ai-workspace"
    client_secret: str = ""
    scopes: str = "user.read"
    password_login_enabled: bool = True
    default_tenant_id: int | None = None
    tenants: tuple[dict[str, Any], ...] = ()
    expose_tenants: bool = False
    timeout_sec: float = 10.0
    tenant_cache_ttl_sec: int = 300

    def __post_init__(self) -> None:
        object.__setattr__(self, "base_url", str(self.base_url or "").strip().rstrip("/"))
        object.__setattr__(self, "sso_authorize_url", str(self.sso_authorize_url or "").strip())
        object.__setattr__(self, "client_id", str(self.client_id or "ai-workspace").strip())
        object.__setattr__(self, "client_secret", str(self.client_secret or ""))
        object.__setattr__(self, "scopes", str(self.scopes or "").strip())
        object.__setattr__(self, "timeout_sec", max(0.5, float(self.timeout_sec)))
        object.__setattr__(self, "tenant_cache_ttl_sec", max(0, int(self.tenant_cache_ttl_sec)))
        normalized_tenants: list[dict[str, Any]] = []
        for entry in self.tenants or ():
            if isinstance(entry, Mapping) and entry.get("id") is not None:
                tid = _parse_optional_int(entry.get("id"))
                if tid is not None:
                    normalized_tenants.append({
                        "id": tid,
                        "name": str(entry.get("name") or "").strip(),
                    })
        object.__setattr__(self, "tenants", tuple(normalized_tenants))

    @property
    def sso_enabled(self) -> bool:
        return bool(self.sso_authorize_url)


@dataclass(frozen=True)
class AuthConfig:
    """Top-level authentication and RBAC configuration parsed from gateway config."""

    mode: str = "legacy_static"
    legacy_employee_token: str = ""
    legacy_employee_id: str = "mvp-jax"
    legacy_display_name: str = "Jax"
    access_token_ttl_sec: int = 1800
    refresh_token_ttl_sec: int = 2592000
    erp_recheck_interval_sec: int = 300
    admin_roles: tuple[str, ...] = DEFAULT_ADMIN_ROLES
    default_skill_visibility: str = "all_employees"
    skill_access: dict[str, SkillAccessRule] = field(default_factory=dict)
    token_encryption_key: str = ""
    erp_oauth2: ErpOAuth2Config | None = None

    def __post_init__(self) -> None:
        mode = str(self.mode or "legacy_static").strip().lower()
        if mode not in VALID_AUTH_MODES:
            raise ValueError(
                f"Invalid auth mode {mode!r}; expected one of {sorted(VALID_AUTH_MODES)}"
            )
        object.__setattr__(self, "mode", mode)
        object.__setattr__(self, "access_token_ttl_sec", max(1, int(self.access_token_ttl_sec)))
        object.__setattr__(self, "refresh_token_ttl_sec", max(1, int(self.refresh_token_ttl_sec)))
        object.__setattr__(
            self, "erp_recheck_interval_sec", max(0, int(self.erp_recheck_interval_sec))
        )
        if not isinstance(self.admin_roles, tuple):
            object.__setattr__(self, "admin_roles", _normalize_str_tuple(self.admin_roles))
        object.__setattr__(
            self,
            "default_skill_visibility",
            str(self.default_skill_visibility or "all_employees").strip(),
        )

    @classmethod
    def from_config(
        cls,
        config: Mapping[str, Any] | None = None,
        *,
        env: Mapping[str, str] | None = None,
    ) -> AuthConfig:
        """Parse ``AuthConfig`` from the gateway config dict with optional env overrides."""
        cfg = dict(config or {})
        environ = env if env is not None else os.environ
        raw_auth = cfg.get("auth") if isinstance(cfg.get("auth"), Mapping) else {}

        def _env_str(key: str) -> str | None:
            val = environ.get(key)
            if val is not None and val.strip() != "":
                return val.strip()
            return None

        mode = _env_str("AGENTOS_AUTH_MODE") or str(raw_auth.get("mode") or "legacy_static").strip()

        legacy_token = (
            _env_str("EMPLOYEE_TOKEN")
            or str(raw_auth.get("legacy_employee_token") or cfg.get("employee_token") or "").strip()
        )
        legacy_employee_id = (
            _env_str("EMPLOYEE_ID")
            or str(raw_auth.get("legacy_employee_id") or cfg.get("employee_id") or "mvp-jax").strip()
        )
        legacy_display_name = (
            _env_str("EMPLOYEE_DISPLAY_NAME")
            or str(
                raw_auth.get("legacy_display_name")
                or cfg.get("employee_display_name")
                or cfg.get("display_name")
                or "Jax"
            ).strip()
        )

        access_ttl = int(
            _env_str("AGENTOS_AUTH_ACCESS_TOKEN_TTL_SEC")
            or raw_auth.get("access_token_ttl_sec", 1800)
        )
        refresh_ttl = int(
            _env_str("AGENTOS_AUTH_REFRESH_TOKEN_TTL_SEC")
            or raw_auth.get("refresh_token_ttl_sec", 2592000)
        )
        recheck_interval = int(
            _env_str("AGENTOS_AUTH_ERP_RECHECK_INTERVAL_SEC")
            or raw_auth.get("erp_recheck_interval_sec", 300)
        )

        raw_admin_roles = raw_auth.get("admin_roles")
        admin_roles = (
            _normalize_str_tuple(raw_admin_roles)
            if raw_admin_roles is not None
            else DEFAULT_ADMIN_ROLES
        )
        default_skill_visibility = str(
            raw_auth.get("default_skill_visibility") or "all_employees"
        ).strip()

        token_encryption_key = (
            _env_str("AGENTOS_AUTH_TOKEN_ENCRYPTION_KEY")
            or str(raw_auth.get("token_encryption_key") or "").strip()
        )

        skill_access: dict[str, SkillAccessRule] = {}
        raw_skill_access = raw_auth.get("skill_access")
        if isinstance(raw_skill_access, Mapping):
            for sid, raw_rule in raw_skill_access.items():
                skill_id = str(sid).strip()
                if not skill_id:
                    continue
                if isinstance(raw_rule, SkillAccessRule):
                    skill_access[skill_id] = raw_rule
                elif isinstance(raw_rule, Mapping):
                    skill_access[skill_id] = SkillAccessRule(
                        visibility=raw_rule.get("visibility"),
                        allowed_roles=_normalize_str_tuple(
                            raw_rule.get("allowed_roles", raw_rule.get("allowedRoles"))
                        ),
                        required_permissions=_normalize_str_tuple(
                            raw_rule.get(
                                "required_permissions", raw_rule.get("requiredPermissions")
                            )
                        ),
                    )

        raw_erp = raw_auth.get("erp_oauth2") if isinstance(raw_auth.get("erp_oauth2"), Mapping) else None
        erp_env_base = _env_str("AGENTOS_ERP_BASE_URL")
        erp_cfg: ErpOAuth2Config | None = None
        if raw_erp is not None or erp_env_base is not None or mode.lower() in ("hybrid", "erp_oauth2"):
            erp_dict = dict(raw_erp or {})
            base_url = erp_env_base or str(erp_dict.get("base_url") or "").strip()
            sso_authorize_url = (
                _env_str("AGENTOS_ERP_SSO_AUTHORIZE_URL")
                or str(erp_dict.get("sso_authorize_url") or "").strip()
            )
            client_id = (
                _env_str("AGENTOS_ERP_CLIENT_ID")
                or str(erp_dict.get("client_id") or "ai-workspace").strip()
            )
            client_secret = (
                _env_str("AGENTOS_ERP_CLIENT_SECRET")
                or str(erp_dict.get("client_secret") or "")
            )
            scopes = (
                _env_str("AGENTOS_ERP_SCOPES")
                if _env_str("AGENTOS_ERP_SCOPES") is not None
                else str(erp_dict.get("scopes", "user.read"))
            )
            pw_env = _env_str("AGENTOS_ERP_PASSWORD_LOGIN_ENABLED")
            password_login_enabled = (
                _parse_bool(pw_env, True)
                if pw_env is not None
                else _parse_bool(erp_dict.get("password_login_enabled"), True)
            )
            default_tenant_env = _env_str("AGENTOS_ERP_DEFAULT_TENANT_ID")
            default_tenant_id = (
                _parse_optional_int(default_tenant_env)
                if default_tenant_env is not None
                else _parse_optional_int(erp_dict.get("default_tenant_id"))
            )
            timeout_env = _env_str("AGENTOS_ERP_TIMEOUT_SEC")
            timeout_sec = (
                float(timeout_env)
                if timeout_env is not None
                else float(erp_dict.get("timeout_sec", 10.0))
            )
            cache_ttl_env = _env_str("AGENTOS_ERP_TENANT_CACHE_TTL_SEC")
            tenant_cache_ttl_sec = (
                int(cache_ttl_env)
                if cache_ttl_env is not None
                else int(erp_dict.get("tenant_cache_ttl_sec", 300))
            )
            raw_tenants = erp_dict.get("tenants")
            tenants_tuple = tuple(raw_tenants) if isinstance(raw_tenants, (list, tuple)) else ()
            expose_tenants_env = _env_str("AGENTOS_ERP_EXPOSE_TENANTS")
            expose_tenants = (
                _parse_bool(expose_tenants_env, False)
                if expose_tenants_env is not None
                else _parse_bool(erp_dict.get("expose_tenants"), False)
            )
            erp_cfg = ErpOAuth2Config(
                base_url=base_url,
                sso_authorize_url=sso_authorize_url,
                client_id=client_id,
                client_secret=client_secret,
                scopes=scopes,
                password_login_enabled=password_login_enabled,
                default_tenant_id=default_tenant_id,
                tenants=tenants_tuple,
                expose_tenants=expose_tenants,
                timeout_sec=timeout_sec,
                tenant_cache_ttl_sec=tenant_cache_ttl_sec,
            )

        return cls(
            mode=mode,
            legacy_employee_token=legacy_token,
            legacy_employee_id=legacy_employee_id,
            legacy_display_name=legacy_display_name,
            access_token_ttl_sec=access_ttl,
            refresh_token_ttl_sec=refresh_ttl,
            erp_recheck_interval_sec=recheck_interval,
            admin_roles=admin_roles,
            default_skill_visibility=default_skill_visibility,
            skill_access=skill_access,
            token_encryption_key=token_encryption_key,
            erp_oauth2=erp_cfg,
        )


def parse_auth_config(
    config: Mapping[str, Any] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> AuthConfig:
    """Convenience wrapper around ``AuthConfig.from_config``."""
    return AuthConfig.from_config(config, env=env)


class YudaoOAuth2Client:
    """Async HTTP client for Yudao ERP OAuth 2.0, tenant discovery, and RBAC permission endpoints."""

    def __init__(
        self,
        config: ErpOAuth2Config,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        if client is not None:
            self._client = client
            self._owns_client = False
        else:
            base_url = config.base_url.rstrip("/")
            self._client = httpx.AsyncClient(
                base_url=base_url,
                timeout=config.timeout_sec,
                transport=transport,
            )
            self._owns_client = True

    async def aclose(self) -> None:
        """Close the underlying ``httpx.AsyncClient`` if owned by this client."""
        if self._owns_client:
            await self._client.aclose()

    def _basic_auth_header(self) -> str:
        raw = f"{self.config.client_id}:{self.config.client_secret}".encode("utf-8")
        return "Basic " + base64.b64encode(raw).decode("ascii")

    def _client_headers(self, tenant_id: int | None = None) -> dict[str, str]:
        headers = {
            "Authorization": self._basic_auth_header(),
            "Accept": "application/json",
        }
        if tenant_id is not None:
            headers["tenant-id"] = str(int(tenant_id))
        return headers

    def _bearer_headers(self, erp_access_token: str, tenant_id: int) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {erp_access_token}",
            "tenant-id": str(int(tenant_id)),
            "Accept": "application/json",
        }

    async def _request(
        self,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        data: Mapping[str, Any] | None = None,
        is_tenant_lookup: bool = False,
    ) -> Any:
        if not self._client.base_url and not path.startswith(("http://", "https://")):
            raise AuthError(
                502,
                "upstream_erp_error",
                "ERP 认证服务地址未配置，请联系管理员。",
                retryable=False,
            )
        try:
            response = await self._client.request(
                method,
                path,
                headers=headers,
                params=params,
                data=data,
            )
        except httpx.HTTPError as exc:
            logger.warning("ERP request %s %s failed: %s", method, path, type(exc).__name__)
            raise AuthError(
                502,
                "upstream_erp_error",
                "无法连接公司 ERP 认证服务，请稍后重试。",
                retryable=True,
            ) from exc

        return self._parse_yudao_response(response, is_tenant_lookup=is_tenant_lookup)

    def _parse_yudao_response(
        self,
        response: httpx.Response,
        *,
        is_tenant_lookup: bool = False,
    ) -> Any:
        http_status = response.status_code
        if http_status >= 500:
            raise AuthError(
                502,
                "upstream_erp_error",
                f"ERP 认证服务返回异常状态（HTTP {http_status}），请稍后重试。",
                retryable=True,
            )

        try:
            payload = response.json()
        except ValueError as exc:
            if http_status == 401:
                raise AuthError(
                    401,
                    "invalid_credentials",
                    "ERP 认证失败或令牌无效。",
                ) from exc
            raise AuthError(
                502,
                "upstream_erp_error",
                "ERP 认证服务响应格式异常。",
                retryable=True,
            ) from exc

        if not isinstance(payload, Mapping) or "code" not in payload:
            if http_status == 401:
                raise AuthError(401, "invalid_credentials", "ERP 认证失败或令牌无效。")
            raise AuthError(
                502,
                "upstream_erp_error",
                "ERP 认证服务响应缺少业务状态码。",
                retryable=True,
            )

        raw_code = payload.get("code")
        try:
            biz_code = int(raw_code)  # type: ignore[arg-type]
        except (TypeError, ValueError) as exc:
            raise AuthError(
                502,
                "upstream_erp_error",
                "ERP 认证服务业务状态码格式无效。",
                retryable=True,
            ) from exc

        msg = str(payload.get("msg") or "").strip()

        if biz_code == 0 and 200 <= http_status < 300:
            return payload.get("data")

        if biz_code in (500, 502, 503, 504):
            raise AuthError(
                502,
                "upstream_erp_error",
                msg or "ERP 认证服务内部异常，请稍后重试。",
                retryable=True,
            )

        if is_tenant_lookup:
            if biz_code in (400, 404) or (1002015000 <= biz_code <= 1002015999):
                raise AuthError(400, "invalid_tenant", msg or "未找到指定的公司租户。")
            raise AuthError(
                502,
                "upstream_erp_error",
                msg or f"ERP 租户查询异常（code={biz_code}）。",
                retryable=True,
            )

        if http_status == 403 or biz_code == 403:
            raise AuthError(403, "forbidden", msg or "当前 ERP 令牌无权访问该资源。")

        if (
            http_status in (400, 401)
            or biz_code in (400, 401)
            or (1002000000 <= biz_code <= 1002999999)
        ):
            raise AuthError(
                401,
                "invalid_credentials",
                msg or "ERP 账号凭证或授权令牌无效。",
            )

        raise AuthError(
            502,
            "upstream_erp_error",
            msg or f"ERP 认证服务返回未知错误码（code={biz_code}）。",
            retryable=True,
        )

    def _normalize_token_payload(self, data: Any) -> dict[str, Any]:
        if not isinstance(data, Mapping):
            raise AuthError(502, "upstream_erp_error", "ERP 令牌响应数据结构异常。", retryable=True)
        access_token = str(data.get("access_token") or "").strip()
        if not access_token:
            raise AuthError(
                502,
                "upstream_erp_error",
                "ERP 令牌响应缺少 access_token。",
                retryable=True,
            )
        refresh_token = str(data.get("refresh_token") or "").strip()
        token_type = str(data.get("token_type") or "bearer").strip()
        raw_expires = data.get("expires_in")
        expires_in = _parse_optional_int(raw_expires)
        scope = str(data.get("scope") or "").strip()
        return {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "token_type": token_type,
            "expires_in": expires_in if expires_in is not None and expires_in > 0 else 1800,
            "scope": scope,
        }

    async def list_tenants(self) -> list[dict[str, Any]]:
        """Fetch enabled tenant choices from ``GET /admin-api/system/tenant/simple-list``."""
        data = await self._request(
            "GET",
            "/admin-api/system/tenant/simple-list",
            headers={"Accept": "application/json"},
            is_tenant_lookup=True,
        )
        if not isinstance(data, list):
            raise AuthError(502, "upstream_erp_error", "ERP 租户列表数据结构异常。", retryable=True)
        tenants: list[dict[str, Any]] = []
        for item in data:
            if not isinstance(item, Mapping):
                continue
            tid = _parse_optional_int(item.get("id"))
            name = str(item.get("name") or "").strip()
            if tid is not None and name:
                tenants.append({"id": tid, "name": name})
        return tenants

    async def resolve_tenant_id(self, tenant_name: str) -> int:
        """Resolve a tenant name to its numeric ID via ``GET /admin-api/system/tenant/get-id-by-name``."""
        name = tenant_name.strip()
        if not name:
            raise AuthError(400, "invalid_tenant", "租户名称不能为空。", field="tenant_name")
        data = await self._request(
            "GET",
            "/admin-api/system/tenant/get-id-by-name",
            headers={"Accept": "application/json"},
            params={"name": name},
            is_tenant_lookup=True,
        )
        tid = _parse_optional_int(data)
        if tid is None:
            raise AuthError(
                400,
                "invalid_tenant",
                f"未找到指定的公司租户：{name}",
                field="tenant_name",
            )
        return tid

    async def exchange_password(
        self,
        tenant_id: int,
        username: str,
        password: str,
        *,
        scope: str | None = None,
    ) -> dict[str, Any]:
        """Exchange ERP username/password for OAuth 2.0 tokens via ``POST /admin-api/system/oauth2/token``."""
        effective_scope = self.config.scopes if scope is None else scope.strip()
        form: dict[str, str] = {
            "grant_type": "password",
            "username": username,
            "password": password,
        }
        if effective_scope:
            form["scope"] = effective_scope
        data = await self._request(
            "POST",
            "/admin-api/system/oauth2/token",
            headers=self._client_headers(tenant_id),
            data=form,
        )
        return self._normalize_token_payload(data)

    async def exchange_authorization_code(
        self,
        tenant_id: int,
        code: str,
        redirect_uri: str,
        state: str | None = None,
    ) -> dict[str, Any]:
        """Exchange an ERP OAuth 2.0 authorization code for tokens."""
        form: dict[str, str] = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
        }
        if state is not None and str(state).strip():
            form["state"] = str(state).strip()
        data = await self._request(
            "POST",
            "/admin-api/system/oauth2/token",
            headers=self._client_headers(tenant_id),
            data=form,
        )
        return self._normalize_token_payload(data)

    async def refresh_erp_token(self, tenant_id: int, refresh_token: str) -> dict[str, Any]:
        """Refresh an ERP OAuth 2.0 token pair using ``grant_type=refresh_token``."""
        data = await self._request(
            "POST",
            "/admin-api/system/oauth2/token",
            headers=self._client_headers(tenant_id),
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
            },
        )
        return self._normalize_token_payload(data)

    async def check_erp_token(self, tenant_id: int, access_token: str) -> dict[str, Any]:
        """Validate an ERP access token via ``POST /admin-api/system/oauth2/check-token``."""
        data = await self._request(
            "POST",
            "/admin-api/system/oauth2/check-token",
            headers=self._client_headers(tenant_id),
            data={"token": access_token},
        )
        if not isinstance(data, Mapping):
            raise AuthError(502, "upstream_erp_error", "ERP 令牌校验返回格式异常。", retryable=True)
        return dict(data)

    async def revoke_erp_token(self, tenant_id: int, access_token: str) -> bool:
        """Revoke an ERP access token via ``DELETE /admin-api/system/oauth2/token``."""
        data = await self._request(
            "DELETE",
            "/admin-api/system/oauth2/token",
            headers=self._client_headers(tenant_id),
            params={"token": access_token},
        )
        return bool(data)

    async def fetch_user_profile_and_permissions(
        self,
        tenant_id: int,
        erp_access_token: str,
    ) -> dict[str, Any]:
        """Fetch user profile and RBAC roles/permissions concurrently with documented fallbacks.

        - If ``oauth2/user/get`` fails while ``auth/get-permission-info`` succeeds, degrades
          to the ``user`` block from ``get-permission-info``.
        - If ``auth/get-permission-info`` fails with 401/403 while ``oauth2/user/get``
          succeeds, degrades to empty roles/permissions.
        - If both fail, raises ``AuthError``.
        - If ``user_id`` is missing from the merged profile, falls back to ``check-token``.
        """
        headers = self._bearer_headers(erp_access_token, tenant_id)
        user_res, perm_res = await asyncio.gather(
            self._request("GET", "/admin-api/system/oauth2/user/get", headers=headers),
            self._request("GET", "/admin-api/system/auth/get-permission-info", headers=headers),
            return_exceptions=True,
        )

        user_data: Mapping[str, Any] | None = (
            user_res if isinstance(user_res, Mapping) else None
        )
        perm_data: Mapping[str, Any] | None = (
            perm_res if isinstance(perm_res, Mapping) else None
        )
        user_err = user_res if isinstance(user_res, Exception) else None
        perm_err = perm_res if isinstance(perm_res, Exception) else None

        if user_data is None and perm_data is None:
            for err in (user_err, perm_err):
                if isinstance(err, AuthError) and err.status_code == 401:
                    raise err
            if isinstance(user_err, AuthError):
                raise user_err
            if isinstance(perm_err, AuthError):
                raise perm_err
            raise AuthError(502, "upstream_erp_error", "获取 ERP 用户与权限信息失败。", retryable=True)

        if perm_data is None and perm_err is not None:
            if isinstance(perm_err, AuthError) and perm_err.status_code in (401, 403):
                logger.info(
                    "ERP get-permission-info returned %d; degrading to empty roles/permissions",
                    perm_err.status_code,
                )
            elif isinstance(perm_err, AuthError):
                raise perm_err
            else:
                raise AuthError(
                    502, "upstream_erp_error", "获取 ERP 权限信息失败。", retryable=True
                ) from perm_err

        perm_user: Mapping[str, Any] = (
            perm_data.get("user")
            if perm_data is not None and isinstance(perm_data.get("user"), Mapping)
            else {}
        )
        profile_src: Mapping[str, Any] = user_data if user_data is not None else {}

        user_id = _parse_optional_int(profile_src.get("id"))
        if user_id is None:
            user_id = _parse_optional_int(perm_user.get("id"))

        resolved_tenant_id = int(tenant_id)
        if user_id is None:
            checked = await self.check_erp_token(tenant_id, erp_access_token)
            user_id = _parse_optional_int(checked.get("user_id"))
            checked_tenant = _parse_optional_int(checked.get("tenant_id"))
            if checked_tenant is not None:
                resolved_tenant_id = checked_tenant

        if user_id is None:
            raise AuthError(502, "upstream_erp_error", "ERP 用户信息缺少 user_id。", retryable=True)

        username = str(profile_src.get("username") or perm_user.get("username") or "").strip()
        nickname = str(profile_src.get("nickname") or perm_user.get("nickname") or "").strip()
        display_name = nickname or username or f"u{user_id}"
        avatar = str(profile_src.get("avatar") or perm_user.get("avatar") or "").strip()

        raw_dept = profile_src.get("dept") if isinstance(profile_src.get("dept"), Mapping) else {}
        dept_id = _parse_optional_int(raw_dept.get("id"))
        if dept_id is None:
            dept_id = _parse_optional_int(
                profile_src.get("deptId")
                if profile_src.get("deptId") is not None
                else perm_user.get("deptId")
            )
        dept_name = str(raw_dept.get("name") or "").strip()

        roles = _normalize_str_tuple(perm_data.get("roles") if perm_data is not None else ())
        permissions = _normalize_str_tuple(
            perm_data.get("permissions") if perm_data is not None else ()
        )

        return {
            "user_id": user_id,
            "tenant_id": resolved_tenant_id,
            "username": username,
            "display_name": display_name,
            "dept_id": dept_id,
            "dept_name": dept_name,
            "avatar": avatar,
            "roles": roles,
            "permissions": permissions,
        }


def _row_to_session_record(row: Mapping[str, Any], cipher: _TokenCipher) -> AuthSessionRecord:
    raw_roles = row["roles_json"]
    raw_perms = row["permissions_json"]
    roles_list = json.loads(raw_roles) if isinstance(raw_roles, str) else (raw_roles or [])
    perms_list = json.loads(raw_perms) if isinstance(raw_perms, str) else (raw_perms or [])
    dept_val = row["dept_id"]
    return AuthSessionRecord(
        session_id=str(row["session_id"]),
        employee_id=str(row["employee_id"]),
        tenant_id=int(row["tenant_id"]),
        tenant_name=str(row["tenant_name"] or ""),
        user_id=int(row["user_id"]),
        username=str(row["username"] or ""),
        display_name=str(row["display_name"] or ""),
        dept_id=int(dept_val) if dept_val is not None else None,
        dept_name=str(row["dept_name"] or ""),
        avatar=str(row["avatar"] or ""),
        roles=_normalize_str_tuple(roles_list),
        permissions=_normalize_str_tuple(perms_list),
        access_token_hash=str(row["access_token_hash"]),
        refresh_token_hash=str(row["refresh_token_hash"]),
        access_expires_at=str(row["access_expires_at"]),
        refresh_expires_at=str(row["refresh_expires_at"]),
        erp_access_token=cipher.unprotect(str(row["erp_access_token"] or "")),
        erp_refresh_token=cipher.unprotect(str(row["erp_refresh_token"] or "")),
        erp_expires_at=str(row["erp_expires_at"]) if row["erp_expires_at"] is not None else None,
        last_erp_checked_at=str(row["last_erp_checked_at"]),
        revoked_at=str(row["revoked_at"]) if row["revoked_at"] is not None else None,
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
    )


class AuthSessionStore(ABC):
    """Abstract durable store for BFF authentication sessions."""

    backend_name: str = "abstract"

    @abstractmethod
    def create_session(
        self,
        *,
        session_id: str,
        employee_id: str,
        tenant_id: int,
        tenant_name: str,
        user_id: int,
        username: str,
        display_name: str,
        dept_id: int | None,
        dept_name: str,
        avatar: str,
        roles: Sequence[str],
        permissions: Sequence[str],
        access_token_hash: str,
        refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        created_at: str | None = None,
    ) -> AuthSessionRecord:
        """Persist a newly issued BFF session record."""

    @abstractmethod
    def get_by_access_token_hash(self, access_token_hash: str) -> AuthSessionRecord | None:
        """Look up a session by the SHA-256 hash of its client access token."""

    @abstractmethod
    def get_by_refresh_token_hash(self, refresh_token_hash: str) -> AuthSessionRecord | None:
        """Look up a session by the SHA-256 hash of its client refresh token."""

    @abstractmethod
    def rotate_session(
        self,
        session_id: str,
        *,
        new_access_token_hash: str,
        new_refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        expected_refresh_token_hash: str | None = None,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        """Atomically rotate client/ERP tokens and refresh cached profile/permissions."""

    @abstractmethod
    def update_erp_checked(
        self,
        session_id: str,
        *,
        last_erp_checked_at: str,
        erp_access_token: str | None = None,
        erp_refresh_token: str | None = None,
        erp_expires_at: Any = _UNSET,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        """Record an ERP liveness recheck and refresh cached identity attributes."""

    @abstractmethod
    def revoke_session(self, session_id: str, *, revoked_at: str | None = None) -> bool:
        """Mark a session as revoked by ``session_id``."""

    @abstractmethod
    def revoke_by_access_token_hash(
        self, access_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        """Revoke the session matching ``access_token_hash`` and return its record if found."""

    @abstractmethod
    def revoke_by_refresh_token_hash(
        self, refresh_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        """Revoke the session matching ``refresh_token_hash`` and return its record if found."""

    @abstractmethod
    def close(self) -> None:
        """Release underlying database resources."""


class SqliteAuthSessionStore(AuthSessionStore):
    """SQLite WAL session store capable of sharing ``company_v1.db`` safely."""

    backend_name: str = "sqlite"

    def __init__(
        self,
        db_path: Path | str,
        *,
        token_encryption_key: str = "",
    ) -> None:
        raw_path = str(db_path)
        self.db_path = Path(raw_path) if raw_path != ":memory:" else Path(":memory:")
        if raw_path != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._cipher = _TokenCipher(token_encryption_key)
        self._lock = threading.Lock()
        self._closed = False
        self._conn = sqlite3.connect(raw_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS auth_sessions (
                    session_id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    tenant_id INTEGER NOT NULL,
                    tenant_name TEXT NOT NULL DEFAULT '',
                    user_id INTEGER NOT NULL,
                    username TEXT NOT NULL DEFAULT '',
                    display_name TEXT NOT NULL DEFAULT '',
                    dept_id INTEGER,
                    dept_name TEXT NOT NULL DEFAULT '',
                    avatar TEXT NOT NULL DEFAULT '',
                    roles_json TEXT NOT NULL DEFAULT '[]',
                    permissions_json TEXT NOT NULL DEFAULT '[]',
                    access_token_hash TEXT NOT NULL,
                    refresh_token_hash TEXT NOT NULL,
                    access_expires_at TEXT NOT NULL,
                    refresh_expires_at TEXT NOT NULL,
                    erp_access_token TEXT NOT NULL DEFAULT '',
                    erp_refresh_token TEXT NOT NULL DEFAULT '',
                    erp_expires_at TEXT,
                    last_erp_checked_at TEXT NOT NULL,
                    revoked_at TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_access_token_hash
                ON auth_sessions (access_token_hash)
                """
            )
            self._conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_refresh_token_hash
                ON auth_sessions (refresh_token_hash)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_auth_sessions_tenant_user
                ON auth_sessions (tenant_id, user_id)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_auth_sessions_employee_id
                ON auth_sessions (employee_id)
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_auth_sessions_refresh_expires_at
                ON auth_sessions (refresh_expires_at)
                """
            )

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._conn.close()
                self._closed = True

    def create_session(
        self,
        *,
        session_id: str,
        employee_id: str,
        tenant_id: int,
        tenant_name: str,
        user_id: int,
        username: str,
        display_name: str,
        dept_id: int | None,
        dept_name: str,
        avatar: str,
        roles: Sequence[str],
        permissions: Sequence[str],
        access_token_hash: str,
        refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        created_at: str | None = None,
    ) -> AuthSessionRecord:
        now_iso = created_at or _format_utc_iso(_utc_now())
        norm_roles = _normalize_str_tuple(roles)
        norm_perms = _normalize_str_tuple(permissions)
        protected_erp_at = self._cipher.protect(erp_access_token)
        protected_erp_rt = self._cipher.protect(erp_refresh_token)
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO auth_sessions (
                    session_id, employee_id, tenant_id, tenant_name, user_id, username,
                    display_name, dept_id, dept_name, avatar, roles_json, permissions_json,
                    access_token_hash, refresh_token_hash, access_expires_at, refresh_expires_at,
                    erp_access_token, erp_refresh_token, erp_expires_at, last_erp_checked_at,
                    revoked_at, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                """,
                (
                    session_id,
                    employee_id,
                    int(tenant_id),
                    tenant_name,
                    int(user_id),
                    username,
                    display_name,
                    int(dept_id) if dept_id is not None else None,
                    dept_name,
                    avatar,
                    json.dumps(list(norm_roles), ensure_ascii=False),
                    json.dumps(list(norm_perms), ensure_ascii=False),
                    access_token_hash,
                    refresh_token_hash,
                    access_expires_at,
                    refresh_expires_at,
                    protected_erp_at,
                    protected_erp_rt,
                    erp_expires_at,
                    last_erp_checked_at,
                    now_iso,
                    now_iso,
                ),
            )
        return AuthSessionRecord(
            session_id=session_id,
            employee_id=employee_id,
            tenant_id=int(tenant_id),
            tenant_name=tenant_name,
            user_id=int(user_id),
            username=username,
            display_name=display_name,
            dept_id=int(dept_id) if dept_id is not None else None,
            dept_name=dept_name,
            avatar=avatar,
            roles=norm_roles,
            permissions=norm_perms,
            access_token_hash=access_token_hash,
            refresh_token_hash=refresh_token_hash,
            access_expires_at=access_expires_at,
            refresh_expires_at=refresh_expires_at,
            erp_access_token=erp_access_token,
            erp_refresh_token=erp_refresh_token,
            erp_expires_at=erp_expires_at,
            last_erp_checked_at=last_erp_checked_at,
            revoked_at=None,
            created_at=now_iso,
            updated_at=now_iso,
        )

    def get_by_access_token_hash(self, access_token_hash: str) -> AuthSessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE access_token_hash = ?",
                (access_token_hash,),
            ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def get_by_refresh_token_hash(self, refresh_token_hash: str) -> AuthSessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE refresh_token_hash = ?",
                (refresh_token_hash,),
            ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def rotate_session(
        self,
        session_id: str,
        *,
        new_access_token_hash: str,
        new_refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        expected_refresh_token_hash: str | None = None,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        now_iso = updated_at or _format_utc_iso(_utc_now())
        assignments: list[str] = [
            "access_token_hash = ?",
            "refresh_token_hash = ?",
            "access_expires_at = ?",
            "refresh_expires_at = ?",
            "erp_access_token = ?",
            "erp_refresh_token = ?",
            "erp_expires_at = ?",
            "last_erp_checked_at = ?",
            "updated_at = ?",
        ]
        params: list[Any] = [
            new_access_token_hash,
            new_refresh_token_hash,
            access_expires_at,
            refresh_expires_at,
            self._cipher.protect(erp_access_token),
            self._cipher.protect(erp_refresh_token),
            erp_expires_at,
            last_erp_checked_at,
            now_iso,
        ]
        if tenant_name is not None:
            assignments.append("tenant_name = ?")
            params.append(tenant_name)
        if username is not None:
            assignments.append("username = ?")
            params.append(username)
        if display_name is not None:
            assignments.append("display_name = ?")
            params.append(display_name)
        if dept_id is not _UNSET:
            assignments.append("dept_id = ?")
            params.append(int(dept_id) if dept_id is not None else None)
        if dept_name is not None:
            assignments.append("dept_name = ?")
            params.append(dept_name)
        if avatar is not None:
            assignments.append("avatar = ?")
            params.append(avatar)
        if roles is not None:
            assignments.append("roles_json = ?")
            params.append(json.dumps(list(_normalize_str_tuple(roles)), ensure_ascii=False))
        if permissions is not None:
            assignments.append("permissions_json = ?")
            params.append(json.dumps(list(_normalize_str_tuple(permissions)), ensure_ascii=False))

        where_parts = ["session_id = ?", "revoked_at IS NULL"]
        params.append(session_id)
        if expected_refresh_token_hash is not None:
            where_parts.append("refresh_token_hash = ?")
            params.append(expected_refresh_token_hash)

        with self._lock, self._conn:
            cursor = self._conn.execute(
                f"UPDATE auth_sessions SET {', '.join(assignments)} WHERE {' AND '.join(where_parts)}",
                tuple(params),
            )
            if cursor.rowcount <= 0:
                return None
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def update_erp_checked(
        self,
        session_id: str,
        *,
        last_erp_checked_at: str,
        erp_access_token: str | None = None,
        erp_refresh_token: str | None = None,
        erp_expires_at: Any = _UNSET,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        now_iso = updated_at or _format_utc_iso(_utc_now())
        assignments = ["last_erp_checked_at = ?", "updated_at = ?"]
        params: list[Any] = [last_erp_checked_at, now_iso]
        if erp_access_token is not None:
            assignments.append("erp_access_token = ?")
            params.append(self._cipher.protect(erp_access_token))
        if erp_refresh_token is not None:
            assignments.append("erp_refresh_token = ?")
            params.append(self._cipher.protect(erp_refresh_token))
        if erp_expires_at is not _UNSET:
            assignments.append("erp_expires_at = ?")
            params.append(erp_expires_at)
        if tenant_name is not None:
            assignments.append("tenant_name = ?")
            params.append(tenant_name)
        if username is not None:
            assignments.append("username = ?")
            params.append(username)
        if display_name is not None:
            assignments.append("display_name = ?")
            params.append(display_name)
        if dept_id is not _UNSET:
            assignments.append("dept_id = ?")
            params.append(int(dept_id) if dept_id is not None else None)
        if dept_name is not None:
            assignments.append("dept_name = ?")
            params.append(dept_name)
        if avatar is not None:
            assignments.append("avatar = ?")
            params.append(avatar)
        if roles is not None:
            assignments.append("roles_json = ?")
            params.append(json.dumps(list(_normalize_str_tuple(roles)), ensure_ascii=False))
        if permissions is not None:
            assignments.append("permissions_json = ?")
            params.append(json.dumps(list(_normalize_str_tuple(permissions)), ensure_ascii=False))

        params.append(session_id)
        with self._lock, self._conn:
            cursor = self._conn.execute(
                f"UPDATE auth_sessions SET {', '.join(assignments)} WHERE session_id = ? AND revoked_at IS NULL",
                tuple(params),
            )
            if cursor.rowcount <= 0:
                return None
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def revoke_session(self, session_id: str, *, revoked_at: str | None = None) -> bool:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._lock, self._conn:
            cursor = self._conn.execute(
                """
                UPDATE auth_sessions
                SET revoked_at = ?, updated_at = ?
                WHERE session_id = ? AND revoked_at IS NULL
                """,
                (now_iso, now_iso, session_id),
            )
            return cursor.rowcount > 0

    def revoke_by_access_token_hash(
        self, access_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE access_token_hash = ?",
                (access_token_hash,),
            ).fetchone()
            if row is None:
                return None
            if row["revoked_at"] is None:
                self._conn.execute(
                    """
                    UPDATE auth_sessions
                    SET revoked_at = ?, updated_at = ?
                    WHERE session_id = ? AND revoked_at IS NULL
                    """,
                    (now_iso, now_iso, row["session_id"]),
                )
                row = self._conn.execute(
                    "SELECT * FROM auth_sessions WHERE session_id = ?",
                    (row["session_id"],),
                ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def revoke_by_refresh_token_hash(
        self, refresh_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM auth_sessions WHERE refresh_token_hash = ?",
                (refresh_token_hash,),
            ).fetchone()
            if row is None:
                return None
            if row["revoked_at"] is None:
                self._conn.execute(
                    """
                    UPDATE auth_sessions
                    SET revoked_at = ?, updated_at = ?
                    WHERE session_id = ? AND revoked_at IS NULL
                    """,
                    (now_iso, now_iso, row["session_id"]),
                )
                row = self._conn.execute(
                    "SELECT * FROM auth_sessions WHERE session_id = ?",
                    (row["session_id"],),
                ).fetchone()
        return _row_to_session_record(row, self._cipher) if row is not None else None


def _import_sqlalchemy() -> Any:
    """Lazy-import SQLAlchemy so SQLite-only deployments have no hard SQLAlchemy import dependency."""
    import sqlalchemy

    return sqlalchemy


def build_auth_sessions_table(schema: str | None = "company_v1") -> Any:
    """Build the SQLAlchemy Core ``Table`` definition for ``company_v1.auth_sessions``."""
    sa = _import_sqlalchemy()
    validated_schema = _validate_schema_name(schema)
    metadata = sa.MetaData()
    return sa.Table(
        "auth_sessions",
        metadata,
        sa.Column("session_id", sa.Text(), primary_key=True),
        sa.Column("employee_id", sa.Text(), nullable=False),
        sa.Column("tenant_id", sa.BigInteger(), nullable=False),
        sa.Column("tenant_name", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("username", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("display_name", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("dept_id", sa.BigInteger(), nullable=True),
        sa.Column("dept_name", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("avatar", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("roles_json", sa.Text(), nullable=False, server_default=sa.text("'[]'")),
        sa.Column("permissions_json", sa.Text(), nullable=False, server_default=sa.text("'[]'")),
        sa.Column("access_token_hash", sa.Text(), nullable=False),
        sa.Column("refresh_token_hash", sa.Text(), nullable=False),
        sa.Column("access_expires_at", sa.Text(), nullable=False),
        sa.Column("refresh_expires_at", sa.Text(), nullable=False),
        sa.Column("erp_access_token", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("erp_refresh_token", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column("erp_expires_at", sa.Text(), nullable=True),
        sa.Column("last_erp_checked_at", sa.Text(), nullable=False),
        sa.Column("revoked_at", sa.Text(), nullable=True),
        sa.Column("created_at", sa.Text(), nullable=False),
        sa.Column("updated_at", sa.Text(), nullable=False),
        sa.Index("uq_auth_sessions_access_token_hash", "access_token_hash", unique=True),
        sa.Index("uq_auth_sessions_refresh_token_hash", "refresh_token_hash", unique=True),
        sa.Index("idx_auth_sessions_tenant_user", "tenant_id", "user_id"),
        sa.Index("idx_auth_sessions_employee_id", "employee_id"),
        sa.Index("idx_auth_sessions_refresh_expires_at", "refresh_expires_at"),
        schema=validated_schema,
    )


class PostgresAuthSessionStore(AuthSessionStore):
    """PostgreSQL SQLAlchemy Core session store on ``company_v1.auth_sessions``."""

    backend_name: str = "postgres"

    def __init__(
        self,
        dsn: str | None = None,
        *,
        schema: str | None = "company_v1",
        auto_migrate: bool = False,
        engine: Any | None = None,
        pool_size: int = 5,
        max_overflow: int = 10,
        pool_recycle: int = 1800,
        token_encryption_key: str = "",
    ) -> None:
        if engine is None and not (dsn and dsn.strip()):
            raise ValueError("Either dsn or engine must be provided for PostgresAuthSessionStore")
        sa = _import_sqlalchemy()
        self._sa = sa
        self.schema = _validate_schema_name(schema)
        self.table = build_auth_sessions_table(self.schema)
        self.metadata = self.table.metadata
        self._cipher = _TokenCipher(token_encryption_key)
        self._closed = False
        self._local_lock = threading.Lock()

        if engine is not None:
            self._engine = engine
            self._owns_engine = False
        else:
            assert dsn is not None
            normalized = _normalize_postgres_url(dsn)
            self._engine = sa.create_engine(
                normalized,
                pool_pre_ping=True,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_recycle=pool_recycle,
            )
            self._owns_engine = True

        self._is_postgres = self._engine.dialect.name == "postgresql"
        if auto_migrate:
            self.ensure_schema()

    @staticmethod
    def build_table(schema: str | None = "company_v1") -> Any:
        """Return a SQLAlchemy Core ``Table`` descriptor for ``auth_sessions``."""
        return build_auth_sessions_table(schema)

    def _table_name(self) -> str:
        return f"{self.schema}.auth_sessions" if self.schema else "auth_sessions"

    def build_ddl_statements(self) -> list[str]:
        """Build idempotent DDL statements matching ``002_company_v1_auth_pg.sql``."""
        tbl = self._table_name()
        stmts: list[str] = []
        if self.schema:
            stmts.append(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
        stmts.extend(
            [
                f"""
                CREATE TABLE IF NOT EXISTS {tbl} (
                    session_id TEXT PRIMARY KEY,
                    employee_id TEXT NOT NULL,
                    tenant_id BIGINT NOT NULL,
                    tenant_name TEXT NOT NULL DEFAULT '',
                    user_id BIGINT NOT NULL,
                    username TEXT NOT NULL DEFAULT '',
                    display_name TEXT NOT NULL DEFAULT '',
                    dept_id BIGINT,
                    dept_name TEXT NOT NULL DEFAULT '',
                    avatar TEXT NOT NULL DEFAULT '',
                    roles_json TEXT NOT NULL DEFAULT '[]',
                    permissions_json TEXT NOT NULL DEFAULT '[]',
                    access_token_hash TEXT NOT NULL,
                    refresh_token_hash TEXT NOT NULL,
                    access_expires_at TEXT NOT NULL,
                    refresh_expires_at TEXT NOT NULL,
                    erp_access_token TEXT NOT NULL DEFAULT '',
                    erp_refresh_token TEXT NOT NULL DEFAULT '',
                    erp_expires_at TEXT,
                    last_erp_checked_at TEXT NOT NULL,
                    revoked_at TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """,
                f"CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_access_token_hash ON {tbl} (access_token_hash)",
                f"CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_refresh_token_hash ON {tbl} (refresh_token_hash)",
                f"CREATE INDEX IF NOT EXISTS idx_auth_sessions_tenant_user ON {tbl} (tenant_id, user_id)",
                f"CREATE INDEX IF NOT EXISTS idx_auth_sessions_employee_id ON {tbl} (employee_id)",
                f"CREATE INDEX IF NOT EXISTS idx_auth_sessions_refresh_expires_at ON {tbl} (refresh_expires_at)",
            ]
        )
        return [s.strip() for s in stmts]

    def ensure_schema(self) -> None:
        """Create schema/table/indexes idempotently when ``auto_migrate=True``."""
        with self._tx() as conn:
            if self.schema and self._is_postgres:
                conn.execute(self._sa.text(f"CREATE SCHEMA IF NOT EXISTS {self.schema}"))
            self.metadata.create_all(conn, checkfirst=True)

    @contextmanager
    def _tx(self) -> Iterator[Any]:
        if self._is_postgres:
            with self._engine.begin() as conn:
                yield conn
        else:
            with self._local_lock, self._engine.begin() as conn:
                yield conn

    @contextmanager
    def _read_conn(self) -> Iterator[Any]:
        if self._is_postgres:
            with self._engine.connect() as conn:
                yield conn
        else:
            with self._local_lock, self._engine.connect() as conn:
                yield conn

    def close(self) -> None:
        with self._local_lock:
            if not self._closed:
                self._closed = True
                if self._owns_engine:
                    self._engine.dispose()

    def create_session(
        self,
        *,
        session_id: str,
        employee_id: str,
        tenant_id: int,
        tenant_name: str,
        user_id: int,
        username: str,
        display_name: str,
        dept_id: int | None,
        dept_name: str,
        avatar: str,
        roles: Sequence[str],
        permissions: Sequence[str],
        access_token_hash: str,
        refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        created_at: str | None = None,
    ) -> AuthSessionRecord:
        now_iso = created_at or _format_utc_iso(_utc_now())
        norm_roles = _normalize_str_tuple(roles)
        norm_perms = _normalize_str_tuple(permissions)
        values = {
            "session_id": session_id,
            "employee_id": employee_id,
            "tenant_id": int(tenant_id),
            "tenant_name": tenant_name,
            "user_id": int(user_id),
            "username": username,
            "display_name": display_name,
            "dept_id": int(dept_id) if dept_id is not None else None,
            "dept_name": dept_name,
            "avatar": avatar,
            "roles_json": json.dumps(list(norm_roles), ensure_ascii=False),
            "permissions_json": json.dumps(list(norm_perms), ensure_ascii=False),
            "access_token_hash": access_token_hash,
            "refresh_token_hash": refresh_token_hash,
            "access_expires_at": access_expires_at,
            "refresh_expires_at": refresh_expires_at,
            "erp_access_token": self._cipher.protect(erp_access_token),
            "erp_refresh_token": self._cipher.protect(erp_refresh_token),
            "erp_expires_at": erp_expires_at,
            "last_erp_checked_at": last_erp_checked_at,
            "revoked_at": None,
            "created_at": now_iso,
            "updated_at": now_iso,
        }
        with self._tx() as conn:
            conn.execute(self._sa.insert(self.table).values(**values))
        return AuthSessionRecord(
            session_id=session_id,
            employee_id=employee_id,
            tenant_id=int(tenant_id),
            tenant_name=tenant_name,
            user_id=int(user_id),
            username=username,
            display_name=display_name,
            dept_id=int(dept_id) if dept_id is not None else None,
            dept_name=dept_name,
            avatar=avatar,
            roles=norm_roles,
            permissions=norm_perms,
            access_token_hash=access_token_hash,
            refresh_token_hash=refresh_token_hash,
            access_expires_at=access_expires_at,
            refresh_expires_at=refresh_expires_at,
            erp_access_token=erp_access_token,
            erp_refresh_token=erp_refresh_token,
            erp_expires_at=erp_expires_at,
            last_erp_checked_at=last_erp_checked_at,
            revoked_at=None,
            created_at=now_iso,
            updated_at=now_iso,
        )

    def get_by_access_token_hash(self, access_token_hash: str) -> AuthSessionRecord | None:
        stmt = self._sa.select(self.table).where(
            self.table.c.access_token_hash == access_token_hash
        )
        with self._read_conn() as conn:
            row = conn.execute(stmt).mappings().first()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def get_by_refresh_token_hash(self, refresh_token_hash: str) -> AuthSessionRecord | None:
        stmt = self._sa.select(self.table).where(
            self.table.c.refresh_token_hash == refresh_token_hash
        )
        with self._read_conn() as conn:
            row = conn.execute(stmt).mappings().first()
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def rotate_session(
        self,
        session_id: str,
        *,
        new_access_token_hash: str,
        new_refresh_token_hash: str,
        access_expires_at: str,
        refresh_expires_at: str,
        erp_access_token: str,
        erp_refresh_token: str,
        erp_expires_at: str | None,
        last_erp_checked_at: str,
        expected_refresh_token_hash: str | None = None,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        now_iso = updated_at or _format_utc_iso(_utc_now())
        values: dict[str, Any] = {
            "access_token_hash": new_access_token_hash,
            "refresh_token_hash": new_refresh_token_hash,
            "access_expires_at": access_expires_at,
            "refresh_expires_at": refresh_expires_at,
            "erp_access_token": self._cipher.protect(erp_access_token),
            "erp_refresh_token": self._cipher.protect(erp_refresh_token),
            "erp_expires_at": erp_expires_at,
            "last_erp_checked_at": last_erp_checked_at,
            "updated_at": now_iso,
        }
        if tenant_name is not None:
            values["tenant_name"] = tenant_name
        if username is not None:
            values["username"] = username
        if display_name is not None:
            values["display_name"] = display_name
        if dept_id is not _UNSET:
            values["dept_id"] = int(dept_id) if dept_id is not None else None
        if dept_name is not None:
            values["dept_name"] = dept_name
        if avatar is not None:
            values["avatar"] = avatar
        if roles is not None:
            values["roles_json"] = json.dumps(list(_normalize_str_tuple(roles)), ensure_ascii=False)
        if permissions is not None:
            values["permissions_json"] = json.dumps(
                list(_normalize_str_tuple(permissions)), ensure_ascii=False
            )

        conditions = [
            self.table.c.session_id == session_id,
            self.table.c.revoked_at.is_(None),
        ]
        if expected_refresh_token_hash is not None:
            conditions.append(self.table.c.refresh_token_hash == expected_refresh_token_hash)

        with self._tx() as conn:
            res = conn.execute(self._sa.update(self.table).where(*conditions).values(**values))
            if int(res.rowcount or 0) <= 0:
                return None
            row = (
                conn.execute(
                    self._sa.select(self.table).where(self.table.c.session_id == session_id)
                )
                .mappings()
                .first()
            )
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def update_erp_checked(
        self,
        session_id: str,
        *,
        last_erp_checked_at: str,
        erp_access_token: str | None = None,
        erp_refresh_token: str | None = None,
        erp_expires_at: Any = _UNSET,
        tenant_name: str | None = None,
        username: str | None = None,
        display_name: str | None = None,
        dept_id: Any = _UNSET,
        dept_name: str | None = None,
        avatar: str | None = None,
        roles: Sequence[str] | None = None,
        permissions: Sequence[str] | None = None,
        updated_at: str | None = None,
    ) -> AuthSessionRecord | None:
        now_iso = updated_at or _format_utc_iso(_utc_now())
        values: dict[str, Any] = {
            "last_erp_checked_at": last_erp_checked_at,
            "updated_at": now_iso,
        }
        if erp_access_token is not None:
            values["erp_access_token"] = self._cipher.protect(erp_access_token)
        if erp_refresh_token is not None:
            values["erp_refresh_token"] = self._cipher.protect(erp_refresh_token)
        if erp_expires_at is not _UNSET:
            values["erp_expires_at"] = erp_expires_at
        if tenant_name is not None:
            values["tenant_name"] = tenant_name
        if username is not None:
            values["username"] = username
        if display_name is not None:
            values["display_name"] = display_name
        if dept_id is not _UNSET:
            values["dept_id"] = int(dept_id) if dept_id is not None else None
        if dept_name is not None:
            values["dept_name"] = dept_name
        if avatar is not None:
            values["avatar"] = avatar
        if roles is not None:
            values["roles_json"] = json.dumps(list(_normalize_str_tuple(roles)), ensure_ascii=False)
        if permissions is not None:
            values["permissions_json"] = json.dumps(
                list(_normalize_str_tuple(permissions)), ensure_ascii=False
            )

        with self._tx() as conn:
            res = conn.execute(
                self._sa.update(self.table)
                .where(
                    self.table.c.session_id == session_id,
                    self.table.c.revoked_at.is_(None),
                )
                .values(**values)
            )
            if int(res.rowcount or 0) <= 0:
                return None
            row = (
                conn.execute(
                    self._sa.select(self.table).where(self.table.c.session_id == session_id)
                )
                .mappings()
                .first()
            )
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def revoke_session(self, session_id: str, *, revoked_at: str | None = None) -> bool:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._tx() as conn:
            res = conn.execute(
                self._sa.update(self.table)
                .where(
                    self.table.c.session_id == session_id,
                    self.table.c.revoked_at.is_(None),
                )
                .values(revoked_at=now_iso, updated_at=now_iso)
            )
            return int(res.rowcount or 0) > 0

    def revoke_by_access_token_hash(
        self, access_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._tx() as conn:
            row = (
                conn.execute(
                    self._sa.select(self.table).where(
                        self.table.c.access_token_hash == access_token_hash
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            if row["revoked_at"] is None:
                conn.execute(
                    self._sa.update(self.table)
                    .where(
                        self.table.c.session_id == row["session_id"],
                        self.table.c.revoked_at.is_(None),
                    )
                    .values(revoked_at=now_iso, updated_at=now_iso)
                )
                row = (
                    conn.execute(
                        self._sa.select(self.table).where(
                            self.table.c.session_id == row["session_id"]
                        )
                    )
                    .mappings()
                    .first()
                )
        return _row_to_session_record(row, self._cipher) if row is not None else None

    def revoke_by_refresh_token_hash(
        self, refresh_token_hash: str, *, revoked_at: str | None = None
    ) -> AuthSessionRecord | None:
        now_iso = revoked_at or _format_utc_iso(_utc_now())
        with self._tx() as conn:
            row = (
                conn.execute(
                    self._sa.select(self.table).where(
                        self.table.c.refresh_token_hash == refresh_token_hash
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                return None
            if row["revoked_at"] is None:
                conn.execute(
                    self._sa.update(self.table)
                    .where(
                        self.table.c.session_id == row["session_id"],
                        self.table.c.revoked_at.is_(None),
                    )
                    .values(revoked_at=now_iso, updated_at=now_iso)
                )
                row = (
                    conn.execute(
                        self._sa.select(self.table).where(
                            self.table.c.session_id == row["session_id"]
                        )
                    )
                    .mappings()
                    .first()
                )
        return _row_to_session_record(row, self._cipher) if row is not None else None


def _resolve_sqlite_db_target(raw_url: str, default_db_path: Path | str) -> Path | str:
    prefix = "sqlite://"
    rest = raw_url[len(prefix) :]
    if rest in ("", "/", "/:memory:", ":memory:"):
        return ":memory:" if ":memory:" in rest else Path(default_db_path)
    if rest.startswith("///"):
        db_target = rest[3:]
    elif rest.startswith("/"):
        db_target = rest[1:]
    else:
        db_target = rest
    if db_target == ":memory:":
        return ":memory:"
    candidate = Path(db_target)
    if candidate.is_absolute():
        return candidate
    base_dir = Path(default_db_path).parent if str(default_db_path) != ":memory:" else Path(".")
    return base_dir / candidate


def create_auth_session_store(
    storage_cfg: Mapping[str, Any] | str | None,
    default_db_path: Path | str,
    *,
    token_encryption_key: str = "",
) -> AuthSessionStore:
    """Create the appropriate ``AuthSessionStore`` backend following ``v1_store`` rules.

    Accepts either a URL string, a storage/gateway config mapping, or ``None``.
    Empty URL or ``sqlite://...`` selects ``SqliteAuthSessionStore``;
    ``postgresql://...`` / ``postgresql+...`` / ``postgres://...`` selects
    ``PostgresAuthSessionStore``.
    """
    backend = ""
    raw_url = ""
    schema = "company_v1"
    auto_migrate = False
    explicit_db_path: Path | str | None = None
    resolved_key = token_encryption_key

    if isinstance(storage_cfg, str):
        raw_url = storage_cfg.strip()
    elif isinstance(storage_cfg, Mapping):
        backend = str(storage_cfg.get("backend") or "").strip().lower()
        raw_url = str(
            storage_cfg.get("dsn")
            or storage_cfg.get("url")
            or storage_cfg.get("store_url")
            or storage_cfg.get("v1_store_url")
            or ""
        ).strip()
        schema = str(
            storage_cfg.get("schema") or storage_cfg.get("v1_store_schema") or "company_v1"
        ).strip()
        auto_migrate = _parse_bool(
            storage_cfg.get("auto_migrate", storage_cfg.get("v1_store_auto_migrate", False)),
            False,
        )
        if storage_cfg.get("db_path"):
            explicit_db_path = str(storage_cfg["db_path"])
        if not resolved_key and storage_cfg.get("token_encryption_key"):
            resolved_key = str(storage_cfg["token_encryption_key"]).strip()

    if backend in ("postgres", "postgresql") or raw_url.startswith(
        ("postgresql://", "postgresql+", "postgres://")
    ):
        if not raw_url:
            raise ValueError("PostgreSQL auth session store requires a non-empty DSN/store_url")
        return PostgresAuthSessionStore(
            dsn=raw_url,
            schema=schema,
            auto_migrate=auto_migrate,
            token_encryption_key=resolved_key,
        )

    if backend in ("", "sqlite") and (not raw_url or raw_url.startswith("sqlite://")):
        if raw_url.startswith("sqlite://"):
            target = _resolve_sqlite_db_target(raw_url, default_db_path)
        elif explicit_db_path is not None:
            target = explicit_db_path
        else:
            target = default_db_path
        return SqliteAuthSessionStore(target, token_encryption_key=resolved_key)

    scheme = raw_url.split(":", 1)[0] if ":" in raw_url else (backend or raw_url)
    raise ValueError(
        f"Unsupported auth session store backend/scheme {scheme!r}; expected sqlite or postgresql"
    )


def _extract_skill_meta_policy(skill_meta: Any) -> tuple[str | None, tuple[str, ...], tuple[str, ...]]:
    if skill_meta is None:
        return None, (), ()
    if isinstance(skill_meta, Mapping):
        security = skill_meta.get("security") if isinstance(skill_meta.get("security"), Mapping) else {}
        raw_vis = skill_meta.get("visibility")
        if raw_vis is None:
            raw_vis = security.get("visibility")
        vis = str(raw_vis).strip() if raw_vis is not None and str(raw_vis).strip() else None

        raw_roles = skill_meta.get("allowed_roles", skill_meta.get("allowedRoles"))
        if raw_roles is None:
            raw_roles = security.get("allowed_roles", security.get("allowedRoles"))

        raw_perms = skill_meta.get("required_permissions", skill_meta.get("requiredPermissions"))
        if raw_perms is None:
            raw_perms = security.get("required_permissions", security.get("requiredPermissions"))
        return vis, _normalize_str_tuple(raw_roles), _normalize_str_tuple(raw_perms)

    raw_vis = getattr(skill_meta, "visibility", None)
    vis = str(raw_vis).strip() if raw_vis is not None and str(raw_vis).strip() else None
    raw_roles = getattr(skill_meta, "allowed_roles", getattr(skill_meta, "allowedRoles", None))
    raw_perms = getattr(
        skill_meta, "required_permissions", getattr(skill_meta, "requiredPermissions", None)
    )
    return vis, _normalize_str_tuple(raw_roles), _normalize_str_tuple(raw_perms)


def is_skill_authorized(
    skill_id: str,
    skill_meta: Any,
    identity: EmployeeIdentity | None,
    auth_config: AuthConfig,
) -> bool:
    """Evaluate fail-closed RBAC authorization for an employee accessing a company skill."""
    if identity is None:
        return False

    if identity.auth_source == "legacy_static":
        return True

    identity_roles = set(identity.roles)
    identity_perms = set(identity.permissions)

    if identity_roles & set(auth_config.admin_roles):
        return True

    if "ai:skill:*" in identity_perms or f"ai:skill:{skill_id}" in identity_perms:
        return True

    config_rule = auth_config.skill_access.get(skill_id)
    meta_vis, meta_roles, meta_perms = _extract_skill_meta_policy(skill_meta)

    effective_roles = (
        config_rule.allowed_roles
        if (config_rule is not None and config_rule.allowed_roles)
        else meta_roles
    )
    effective_perms = (
        config_rule.required_permissions
        if (config_rule is not None and config_rule.required_permissions)
        else meta_perms
    )
    effective_visibility = (
        config_rule.visibility
        if (config_rule is not None and config_rule.visibility)
        else (meta_vis if meta_vis is not None else auth_config.default_skill_visibility)
    )

    if effective_roles or effective_perms:
        if effective_roles and (identity_roles & set(effective_roles)):
            return True
        if effective_perms and (identity_perms & set(effective_perms)):
            return True
        return False

    if effective_visibility == "all_employees":
        return True

    return False


class V1AuthService:
    """Unified ERP OAuth 2.0 + BFF session authentication and skill RBAC service."""

    def __init__(
        self,
        auth_config: AuthConfig,
        *,
        session_store: AuthSessionStore | None = None,
        erp_client: YudaoOAuth2Client | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = auth_config
        self._store = session_store
        self._owns_store = False
        self._clock = clock or _utc_now

        if erp_client is not None:
            self._erp_client: YudaoOAuth2Client | None = erp_client
            self._owns_erp_client = False
        elif auth_config.erp_oauth2 is not None and auth_config.erp_oauth2.base_url:
            self._erp_client = YudaoOAuth2Client(auth_config.erp_oauth2)
            self._owns_erp_client = True
        else:
            self._erp_client = None
            self._owns_erp_client = False

        self._tenants_cache: list[dict[str, Any]] | None = None
        self._tenants_cache_expires_at: datetime | None = None

    @classmethod
    def from_gateway_config(
        cls,
        config: Mapping[str, Any] | None,
        *,
        default_db_path: Path | str,
        transport: httpx.AsyncBaseTransport | None = None,
        session_store: AuthSessionStore | None = None,
        env: Mapping[str, str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> V1AuthService:
        """Build a ``V1AuthService`` directly from the gateway config dictionary."""
        auth_cfg = AuthConfig.from_config(config, env=env)
        owns_store = False
        store = session_store
        if store is None and auth_cfg.mode in ("hybrid", "erp_oauth2"):
            store = create_auth_session_store(
                config,
                default_db_path,
                token_encryption_key=auth_cfg.token_encryption_key,
            )
            owns_store = True

        erp_client: YudaoOAuth2Client | None = None
        owns_client = False
        if auth_cfg.erp_oauth2 is not None and (auth_cfg.erp_oauth2.base_url or transport is not None):
            erp_client = YudaoOAuth2Client(auth_cfg.erp_oauth2, transport=transport)
            owns_client = True

        service = cls(
            auth_cfg,
            session_store=store,
            erp_client=erp_client,
            clock=clock,
        )
        service._owns_store = owns_store
        service._owns_erp_client = owns_client
        return service

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            return now.replace(tzinfo=timezone.utc)
        return now.astimezone(timezone.utc)

    def _legacy_identity(self) -> EmployeeIdentity:
        return EmployeeIdentity(
            employee_id=self.config.legacy_employee_id,
            display_name=self.config.legacy_display_name,
            auth_source="legacy_static",
        )

    def _require_erp_ready(self) -> tuple[ErpOAuth2Config, YudaoOAuth2Client, AuthSessionStore]:
        if self.config.mode == "legacy_static":
            raise AuthError(
                400,
                "auth_mode_unsupported",
                "当前服务端运行在静态令牌模式，未启用 ERP 登录。",
            )
        if self.config.erp_oauth2 is None or self._erp_client is None:
            raise AuthError(
                500,
                "auth_misconfigured",
                "ERP OAuth 2.0 客户端未配置，请联系管理员。",
            )
        if self._store is None:
            raise AuthError(
                500,
                "auth_misconfigured",
                "服务端认证会话存储未初始化，请联系管理员。",
            )
        return self.config.erp_oauth2, self._erp_client, self._store

    async def _get_tenants_list(self) -> list[dict[str, Any]]:
        erp_cfg = self.config.erp_oauth2
        if self.config.mode == "legacy_static" or erp_cfg is None:
            return []
        if erp_cfg.tenants:
            return [dict(item) for item in erp_cfg.tenants]
        if self._erp_client is None:
            return []

        now = self._now()
        if (
            self._tenants_cache is not None
            and self._tenants_cache_expires_at is not None
            and now < self._tenants_cache_expires_at
        ):
            return [dict(item) for item in self._tenants_cache]

        try:
            fetched = await self._erp_client.list_tenants()
        except Exception as exc:
            logger.warning("Failed to fetch ERP tenant list; degrading to empty list: %s", exc)
            return []

        self._tenants_cache = [dict(item) for item in fetched]
        self._tenants_cache_expires_at = now + timedelta(seconds=erp_cfg.tenant_cache_ttl_sec)
        return [dict(item) for item in fetched]

    async def get_public_auth_config(self) -> dict[str, Any]:
        """Return public auth discovery metadata for client login rendering."""
        erp_cfg = self.config.erp_oauth2
        erp_active = self.config.mode in ("hybrid", "erp_oauth2") and erp_cfg is not None
        password_enabled = bool(erp_active and erp_cfg is not None and erp_cfg.password_login_enabled)
        sso_enabled = bool(erp_active and erp_cfg is not None and erp_cfg.sso_enabled)
        expose_tenants = bool(erp_active and erp_cfg is not None and erp_cfg.expose_tenants)
        tenants = await self._get_tenants_list() if expose_tenants else []
        return {
            "mode": self.config.mode,
            "password_login_enabled": password_enabled,
            "sso_enabled": sso_enabled,
            "sso_authorize_url": (
                erp_cfg.sso_authorize_url if (sso_enabled and erp_cfg is not None) else None
            ),
            "sso_client_id": erp_cfg.client_id if (erp_active and erp_cfg is not None) else None,
            "sso_scope": erp_cfg.scopes if (erp_active and erp_cfg is not None) else None,
            "default_tenant_id": (
                erp_cfg.default_tenant_id if (expose_tenants and erp_cfg is not None) else None
            ),
            "tenants": tenants,
        }

    async def _resolve_tenant(
        self,
        tenant_id: int | None,
        tenant_name: str | None,
    ) -> tuple[int, str]:
        erp_cfg, erp_client, _ = self._require_erp_ready()
        cleaned_name = str(tenant_name or "").strip()

        if tenant_id is not None:
            try:
                resolved_id = _parse_optional_int(tenant_id)
            except (TypeError, ValueError) as exc:
                raise AuthError(422, "invalid_input", "租户 ID 格式无效。", field="tenant_id") from exc
            if resolved_id is None:
                raise AuthError(422, "invalid_input", "租户 ID 格式无效。", field="tenant_id")
            if not cleaned_name:
                for item in erp_cfg.tenants:
                    if item.get("id") == resolved_id:
                        cleaned_name = str(item.get("name") or "")
                        break
                if not cleaned_name and self._tenants_cache:
                    for item in self._tenants_cache:
                        if item.get("id") == resolved_id:
                            cleaned_name = str(item.get("name") or "")
                            break
            return resolved_id, cleaned_name

        if cleaned_name:
            resolved_id = await erp_client.resolve_tenant_id(cleaned_name)
            return resolved_id, cleaned_name

        if erp_cfg.default_tenant_id is not None:
            default_id = erp_cfg.default_tenant_id
            for item in erp_cfg.tenants:
                if item.get("id") == default_id:
                    cleaned_name = str(item.get("name") or "")
                    break
            return default_id, cleaned_name

        raise AuthError(
            422,
            "invalid_input",
            "请填写租户名称。",
            field="tenant_name",
        )

    def _issue_new_session(
        self,
        *,
        store: AuthSessionStore,
        tenant_id: int,
        tenant_name: str,
        erp_tokens: Mapping[str, Any],
        profile: Mapping[str, Any],
    ) -> dict[str, Any]:
        now = self._now()
        now_iso = _format_utc_iso(now)
        access_expires_at = _format_utc_iso(
            now + timedelta(seconds=self.config.access_token_ttl_sec)
        )
        refresh_expires_at = _format_utc_iso(
            now + timedelta(seconds=self.config.refresh_token_ttl_sec)
        )
        erp_expires_in = _parse_optional_int(erp_tokens.get("expires_in"))
        erp_expires_at = (
            _format_utc_iso(now + timedelta(seconds=erp_expires_in))
            if erp_expires_in is not None and erp_expires_in > 0
            else None
        )

        resolved_tenant_id = int(profile.get("tenant_id") or tenant_id)
        user_id = int(profile["user_id"])
        employee_id = format_erp_employee_id(resolved_tenant_id, user_id)

        client_access_token = generate_access_token()
        client_refresh_token = generate_refresh_token()
        session_id = f"sess-{uuid4()}"

        record = store.create_session(
            session_id=session_id,
            employee_id=employee_id,
            tenant_id=resolved_tenant_id,
            tenant_name=tenant_name,
            user_id=user_id,
            username=str(profile.get("username") or ""),
            display_name=str(profile.get("display_name") or ""),
            dept_id=profile.get("dept_id"),
            dept_name=str(profile.get("dept_name") or ""),
            avatar=str(profile.get("avatar") or ""),
            roles=profile.get("roles") or (),
            permissions=profile.get("permissions") or (),
            access_token_hash=hash_token(client_access_token),
            refresh_token_hash=hash_token(client_refresh_token),
            access_expires_at=access_expires_at,
            refresh_expires_at=refresh_expires_at,
            erp_access_token=str(erp_tokens.get("access_token") or ""),
            erp_refresh_token=str(erp_tokens.get("refresh_token") or ""),
            erp_expires_at=erp_expires_at,
            last_erp_checked_at=now_iso,
            created_at=now_iso,
        )
        return {
            "access_token": client_access_token,
            "refresh_token": client_refresh_token,
            "token_type": "Bearer",
            "expires_in": self.config.access_token_ttl_sec,
            "refresh_expires_in": self.config.refresh_token_ttl_sec,
            "me": record.to_identity().to_me_dict(),
        }

    async def login_password(
        self,
        tenant_id: int | None = None,
        tenant_name: str | None = None,
        username: str = "",
        password: str = "",
    ) -> dict[str, Any]:
        """Authenticate an employee with ERP credentials and issue BFF session tokens."""
        erp_cfg, erp_client, store = self._require_erp_ready()
        if not erp_cfg.password_login_enabled:
            raise AuthError(
                403,
                "password_login_disabled",
                "当前服务端已禁用账号密码登录，请使用 ERP SSO 登录。",
            )
        cleaned_user = str(username or "").strip()
        if not cleaned_user:
            raise AuthError(422, "invalid_input", "请输入 ERP 账号。", field="username")
        if not password:
            raise AuthError(422, "invalid_input", "请输入 ERP 密码。", field="password")

        resolved_tenant_id, resolved_tenant_name = await self._resolve_tenant(
            tenant_id, tenant_name
        )
        erp_tokens = await erp_client.exchange_password(
            resolved_tenant_id,
            cleaned_user,
            password,
        )
        profile = await erp_client.fetch_user_profile_and_permissions(
            resolved_tenant_id,
            erp_tokens["access_token"],
        )
        return self._issue_new_session(
            store=store,
            tenant_id=resolved_tenant_id,
            tenant_name=resolved_tenant_name,
            erp_tokens=erp_tokens,
            profile=profile,
        )

    async def exchange_sso_code(
        self,
        tenant_id: int | None = None,
        tenant_name: str | None = None,
        code: str = "",
        redirect_uri: str = "",
        state: str | None = None,
    ) -> dict[str, Any]:
        """Exchange an ERP OAuth 2.0 SSO authorization code for BFF session tokens."""
        _, erp_client, store = self._require_erp_ready()
        cleaned_code = str(code or "").strip()
        cleaned_redirect = str(redirect_uri or "").strip()
        if not cleaned_code:
            raise AuthError(422, "invalid_input", "缺少 SSO 授权码。", field="code")
        if not cleaned_redirect:
            raise AuthError(422, "invalid_input", "缺少 SSO 回调地址。", field="redirect_uri")

        resolved_tenant_id, resolved_tenant_name = await self._resolve_tenant(
            tenant_id, tenant_name
        )
        erp_tokens = await erp_client.exchange_authorization_code(
            resolved_tenant_id,
            cleaned_code,
            cleaned_redirect,
            state=state,
        )
        profile = await erp_client.fetch_user_profile_and_permissions(
            resolved_tenant_id,
            erp_tokens["access_token"],
        )
        return self._issue_new_session(
            store=store,
            tenant_id=resolved_tenant_id,
            tenant_name=resolved_tenant_name,
            erp_tokens=erp_tokens,
            profile=profile,
        )

    async def refresh_session(self, refresh_token: str) -> dict[str, Any]:
        """Validate refresh token, re-verify ERP liveness/permissions, and atomically rotate tokens."""
        _, erp_client, store = self._require_erp_ready()
        provided = str(refresh_token or "").strip()
        if not provided:
            raise AuthError(401, "session_expired", "刷新令牌无效或已过期。")

        refresh_hash = hash_token(provided)
        session = store.get_by_refresh_token_hash(refresh_hash)
        if session is None:
            raise AuthError(401, "session_expired", "登录会话已失效或已被轮换，请重新登录。")

        now = self._now()
        if session.revoked_at is not None or _is_expired(session.refresh_expires_at, now):
            if session.revoked_at is None:
                store.revoke_session(session.session_id, revoked_at=_format_utc_iso(now))
            raise AuthError(401, "session_expired", "登录会话已过期或已注销，请重新登录。")

        next_erp_at = session.erp_access_token
        next_erp_rt = session.erp_refresh_token
        next_erp_expires_at = session.erp_expires_at

        try:
            if session.erp_refresh_token:
                erp_tokens = await erp_client.refresh_erp_token(
                    session.tenant_id, session.erp_refresh_token
                )
                next_erp_at = str(erp_tokens["access_token"])
                next_erp_rt = str(erp_tokens.get("refresh_token") or session.erp_refresh_token)
                erp_expires_in = _parse_optional_int(erp_tokens.get("expires_in"))
                next_erp_expires_at = (
                    _format_utc_iso(now + timedelta(seconds=erp_expires_in))
                    if erp_expires_in is not None and erp_expires_in > 0
                    else None
                )
            elif session.erp_access_token:
                await erp_client.check_erp_token(session.tenant_id, session.erp_access_token)
            else:
                store.revoke_session(session.session_id, revoked_at=_format_utc_iso(now))
                raise AuthError(401, "session_expired", "会话缺少 ERP 凭证，请重新登录。")

            profile = await erp_client.fetch_user_profile_and_permissions(
                session.tenant_id, next_erp_at
            )
        except AuthError as exc:
            if exc.status_code in (401, 403):
                store.revoke_session(session.session_id, revoked_at=_format_utc_iso(now))
                raise AuthError(
                    401,
                    "session_expired",
                    "ERP 账号状态已失效或被禁用，请重新登录。",
                ) from exc
            raise

        now_iso = _format_utc_iso(now)
        new_access_token = generate_access_token()
        new_refresh_token = generate_refresh_token()
        new_access_expires_at = _format_utc_iso(
            now + timedelta(seconds=self.config.access_token_ttl_sec)
        )
        new_refresh_expires_at = _format_utc_iso(
            now + timedelta(seconds=self.config.refresh_token_ttl_sec)
        )

        rotated = store.rotate_session(
            session.session_id,
            expected_refresh_token_hash=refresh_hash,
            new_access_token_hash=hash_token(new_access_token),
            new_refresh_token_hash=hash_token(new_refresh_token),
            access_expires_at=new_access_expires_at,
            refresh_expires_at=new_refresh_expires_at,
            erp_access_token=next_erp_at,
            erp_refresh_token=next_erp_rt,
            erp_expires_at=next_erp_expires_at,
            last_erp_checked_at=now_iso,
            username=str(profile.get("username") or session.username),
            display_name=str(profile.get("display_name") or session.display_name),
            dept_id=profile.get("dept_id"),
            dept_name=str(profile.get("dept_name") or ""),
            avatar=str(profile.get("avatar") or ""),
            roles=profile.get("roles") or (),
            permissions=profile.get("permissions") or (),
            updated_at=now_iso,
        )
        if rotated is None:
            raise AuthError(401, "session_expired", "登录会话已被刷新或注销，请重新登录。")

        return {
            "access_token": new_access_token,
            "refresh_token": new_refresh_token,
            "token_type": "Bearer",
            "expires_in": self.config.access_token_ttl_sec,
            "refresh_expires_in": self.config.refresh_token_ttl_sec,
            "me": rotated.to_identity().to_me_dict(),
        }

    async def logout(
        self,
        access_token: str | None = None,
        refresh_token: str | None = None,
    ) -> dict[str, Any]:
        """Revoke local BFF session(s) and perform best-effort upstream ERP token revocation."""
        if self._store is None:
            return {"logged_out": True}

        now_iso = _format_utc_iso(self._now())
        erp_to_revoke: list[tuple[int, str]] = []
        seen_keys: set[tuple[int, str]] = set()

        for raw_token, revoker in (
            (access_token, self._store.revoke_by_access_token_hash),
            (refresh_token, self._store.revoke_by_refresh_token_hash),
        ):
            cleaned = str(raw_token or "").strip()
            if not cleaned:
                continue
            record = revoker(hash_token(cleaned), revoked_at=now_iso)
            if record is not None and record.erp_access_token:
                pair = (record.tenant_id, record.erp_access_token)
                if pair not in seen_keys:
                    seen_keys.add(pair)
                    erp_to_revoke.append(pair)

        if self._erp_client is not None:
            for tenant_id, erp_access_token in erp_to_revoke:
                try:
                    await self._erp_client.revoke_erp_token(tenant_id, erp_access_token)
                except Exception as exc:
                    logger.warning(
                        "Best-effort ERP token revoke failed for tenant %d: %s",
                        tenant_id,
                        exc,
                    )

        return {"logged_out": True}

    async def _recheck_session_with_erp(
        self, session: AuthSessionRecord, now: datetime
    ) -> AuthSessionRecord | None:
        assert self._erp_client is not None
        assert self._store is not None
        now_iso = _format_utc_iso(now)
        next_erp_at = session.erp_access_token
        next_erp_rt = session.erp_refresh_token
        next_erp_expires_at: Any = _UNSET

        try:
            try:
                await self._erp_client.check_erp_token(session.tenant_id, session.erp_access_token)
            except AuthError as check_exc:
                if check_exc.status_code != 401:
                    raise
                if not session.erp_refresh_token:
                    self._store.revoke_session(session.session_id, revoked_at=now_iso)
                    return None
                erp_tokens = await self._erp_client.refresh_erp_token(
                    session.tenant_id, session.erp_refresh_token
                )
                next_erp_at = str(erp_tokens["access_token"])
                next_erp_rt = str(erp_tokens.get("refresh_token") or session.erp_refresh_token)
                erp_expires_in = _parse_optional_int(erp_tokens.get("expires_in"))
                next_erp_expires_at = (
                    _format_utc_iso(now + timedelta(seconds=erp_expires_in))
                    if erp_expires_in is not None and erp_expires_in > 0
                    else None
                )

            profile = await self._erp_client.fetch_user_profile_and_permissions(
                session.tenant_id, next_erp_at
            )
        except AuthError as exc:
            if exc.status_code in (401, 403):
                self._store.revoke_session(session.session_id, revoked_at=now_iso)
                return None
            logger.warning(
                "Periodic ERP recheck failed with transient error for %s: %s",
                session.employee_id,
                exc.message,
            )
            return session

        updated = self._store.update_erp_checked(
            session.session_id,
            last_erp_checked_at=now_iso,
            erp_access_token=next_erp_at,
            erp_refresh_token=next_erp_rt,
            erp_expires_at=next_erp_expires_at,
            username=str(profile.get("username") or session.username),
            display_name=str(profile.get("display_name") or session.display_name),
            dept_id=profile.get("dept_id"),
            dept_name=str(profile.get("dept_name") or ""),
            avatar=str(profile.get("avatar") or ""),
            roles=profile.get("roles") or (),
            permissions=profile.get("permissions") or (),
            updated_at=now_iso,
        )
        return updated if updated is not None else session

    async def _authenticate_session_token(self, token: str) -> EmployeeIdentity | None:
        if self._store is None:
            return None
        session = self._store.get_by_access_token_hash(hash_token(token))
        if session is None or session.revoked_at is not None:
            return None

        now = self._now()
        if _is_expired(session.access_expires_at, now):
            return None

        if (
            self.config.erp_recheck_interval_sec > 0
            and self._erp_client is not None
            and session.erp_access_token
        ):
            last_checked = _parse_utc_iso(session.last_erp_checked_at)
            if (now - last_checked).total_seconds() >= self.config.erp_recheck_interval_sec:
                rechecked = await self._recheck_session_with_erp(session, now)
                if rechecked is None:
                    return None
                session = rechecked

        return session.to_identity()

    def _matches_legacy_token(self, provided: str) -> bool:
        expected = self.config.legacy_employee_token
        return bool(expected) and hmac.compare_digest(provided, expected)

    async def authenticate_bearer(self, token: str) -> EmployeeIdentity | None:
        """Authenticate a bearer token according to ``legacy_static``, ``hybrid``, or ``erp_oauth2`` mode."""
        provided = str(token or "").strip()
        if not provided:
            return None

        if self.config.mode == "legacy_static":
            return self._legacy_identity() if self._matches_legacy_token(provided) else None

        if self.config.mode == "erp_oauth2":
            return await self._authenticate_session_token(provided)

        # hybrid mode: accept valid BFF session tokens first, then fall back to legacy static token.
        session_identity = await self._authenticate_session_token(provided)
        if session_identity is not None:
            return session_identity
        if self._matches_legacy_token(provided):
            return self._legacy_identity()
        return None

    def is_skill_authorized(
        self,
        skill_id: str,
        skill_meta: Any,
        identity: EmployeeIdentity | None,
    ) -> bool:
        """Check whether ``identity`` is authorized to access ``skill_id``."""
        return is_skill_authorized(skill_id, skill_meta, identity, self.config)

    async def aclose(self) -> None:
        """Release owned HTTP client and session store resources."""
        if self._owns_erp_client and self._erp_client is not None:
            await self._erp_client.aclose()
        if self._owns_store and self._store is not None:
            self._store.close()


__all__ = [
    "ACCESS_TOKEN_PREFIX",
    "AuthConfig",
    "AuthError",
    "AuthSessionRecord",
    "AuthSessionStore",
    "DEFAULT_ADMIN_ROLES",
    "EmployeeIdentity",
    "ErpOAuth2Config",
    "PostgresAuthSessionStore",
    "REFRESH_TOKEN_PREFIX",
    "SkillAccessRule",
    "SqliteAuthSessionStore",
    "V1AuthService",
    "VALID_AUTH_MODES",
    "YudaoOAuth2Client",
    "build_auth_sessions_table",
    "create_auth_session_store",
    "format_erp_employee_id",
    "generate_access_token",
    "generate_refresh_token",
    "hash_token",
    "is_skill_authorized",
    "parse_auth_config",
]
