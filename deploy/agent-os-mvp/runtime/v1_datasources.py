"""Server-side third-party business data-source registry, live probes, and cache.

Supports SellerSprite (zero-quota MCP tools/list validation + monthly 1-call=1-unit
accounting) and Sorftime (zero-credit CoinQuery live balance validation + official
2026-11-23 credit accounting). Probe telemetry is kept in memory (optionally shared
across replicas via Redis) and reconciled against durable ``usage_ledger`` totals.
"""

from __future__ import annotations

import base64
import gzip
import json
import logging
import os
import threading
import urllib.error
import urllib.parse
import urllib.request
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

logger = logging.getLogger(__name__)

SELLERSPRITE_MCP_URL = "https://mcp.sellersprite.com/mcp"
SORFTIME_API_BASE = "https://cli.sorftime.com/api/"
_REDIS_KEY_PREFIX = "company_v1:datasource_state:"
_REDIS_STATE_TTL_SEC = 86_400 * 35  # Keep monthly call counter across month


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _utc_month_key() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


def _default_http_post(
    url: str,
    *,
    headers: Mapping[str, str],
    body: dict[str, Any],
    timeout_sec: float = 15.0,
) -> tuple[int, str]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, method="POST")
    for k, v in headers.items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            status = int(getattr(resp, "status", 200))
            raw = resp.read()
            encoding = (resp.headers.get("Content-Encoding") or "").lower()
            if "gzip" in encoding:
                raw = gzip.decompress(raw)
            return status, raw.decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        text = ""
        try:
            text = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        return int(exc.code), text
    except (urllib.error.URLError, TimeoutError) as exc:
        raise ConnectionError(str(exc)) from exc


def _decode_sorftime_response(raw_text: str) -> dict[str, Any]:
    text = raw_text.strip()
    if not text:
        return {}
    if text.startswith("{"):
        return json.loads(text)
    raw_bytes = base64.b64decode(text)
    for fn in (
        gzip.decompress,
        zlib.decompress,
        lambda b: zlib.decompress(b, -zlib.MAX_WBITS),
    ):
        try:
            return json.loads(fn(raw_bytes).decode("utf-8"))
        except Exception:
            continue
    return json.loads(text)


def _extract_sorftime_remaining_credits(parsed: Mapping[str, Any]) -> int | None:
    """Extract remaining Sorftime credits from CoinQuery or business API responses."""
    for key in (
        "CoinLeft",
        "coinLeft",
        "coinleft",
        "RequestLeft",
        "requestLeft",
        "requestleft",
        "RemainingCoins",
        "CreditsLeft",
    ):
        val = parsed.get(key)
        if not isinstance(val, bool) and isinstance(val, (int, float)):
            return int(val)
    data = parsed.get("Data", parsed.get("data"))
    if not isinstance(data, bool) and isinstance(data, (int, float)):
        return int(data)
    if isinstance(data, Mapping):
        for key in (
            "CoinLeft",
            "coinLeft",
            "coinleft",
            "Coins",
            "coins",
            "Balance",
            "balance",
            "RequestLeft",
            "requestLeft",
            "Remaining",
        ):
            val = data.get(key)
            if not isinstance(val, bool) and isinstance(val, (int, float)):
                return int(val)
    return None


@dataclass(frozen=True)
class DataSourceDescriptor:
    id: str
    name: str
    vendor: str
    description: str
    secret_env: str
    capabilities: tuple[str, ...]
    balance_supported: bool
    balance_unit: str
    default_probe_note: str


BUILTIN_DATASOURCES: tuple[DataSourceDescriptor, ...] = (
    DataSourceDescriptor(
        id="sellersprite",
        name="卖家精灵 (SellerSprite)",
        vendor="SellerSprite Open MCP",
        description="覆盖 ASIN 档案、Coupon 优惠趋势、父子体销量趋势、流量词统计、竞品自动发现与商标检索（1 次调用 = 1 次消耗）。",
        secret_env="SELLERSPRITE_KEY",
        capabilities=("asin_detail", "sales_trend", "coupon_trend", "traffic_keywords", "competitor_discovery"),
        balance_supported=False,
        balance_unit="次",
        default_probe_note="官方 MCP 暂未开放直接余额查询，连接检测零消耗额度，并自动累计本平台月度消耗次数（1 次调用 = 1 次消耗）。",
    ),
    DataSourceDescriptor(
        id="sorftime",
        name="Sorftime",
        vendor="Sorftime Open API / MCP",
        description="覆盖批量 ASIN 档案、月估销量、BSR、类目大盘与流量词统计，按官方积分计价规则核算并实时查询剩余积分。",
        secret_env="SORFTIME_ACCOUNT_SK",
        capabilities=("asin_detail", "sales_trend", "traffic_keywords", "realtime_balance"),
        balance_supported=True,
        balance_unit="积分",
        default_probe_note="支持通过 CoinQuery 实时查询账号剩余积分（零积分消耗检测），并按官方积分规则累计月度消耗积分。",
    ),
)

DATASOURCES_BY_ID: dict[str, DataSourceDescriptor] = {ds.id: ds for ds in BUILTIN_DATASOURCES}


class _StateCache:
    """Thread-safe in-memory state cache with optional Redis backing for multi-replica sync."""

    def __init__(self, redis_url: str | None = None) -> None:
        self._lock = threading.Lock()
        self._mem: dict[str, dict[str, Any]] = {}
        self._redis: Any = None
        cleaned = (redis_url or "").strip()
        if cleaned:
            try:
                import redis  # type: ignore[import-untyped]

                self._redis = redis.Redis.from_url(
                    cleaned,
                    decode_responses=True,
                    socket_connect_timeout=1.5,
                    socket_timeout=1.5,
                )
            except Exception:
                logger.debug("Redis unavailable for datasource probe cache; using in-memory cache", exc_info=True)
                self._redis = None

    def get(self, source_id: str) -> dict[str, Any] | None:
        if self._redis is not None:
            try:
                raw = self._redis.get(f"{_REDIS_KEY_PREFIX}{source_id}")
                if raw:
                    parsed = json.loads(raw)
                    if isinstance(parsed, dict):
                        with self._lock:
                            self._mem[source_id] = parsed
                        return dict(parsed)
            except Exception:
                logger.debug("Datasource cache Redis read failed; falling back to memory", exc_info=True)
        with self._lock:
            cached = self._mem.get(source_id)
            return dict(cached) if cached is not None else None

    def set(self, source_id: str, state: dict[str, Any]) -> None:
        snapshot = dict(state)
        with self._lock:
            self._mem[source_id] = snapshot
        if self._redis is not None:
            try:
                self._redis.set(
                    f"{_REDIS_KEY_PREFIX}{source_id}",
                    json.dumps(snapshot, ensure_ascii=False),
                    ex=_REDIS_STATE_TTL_SEC,
                )
            except Exception:
                logger.debug("Datasource cache Redis write failed; memory state retained", exc_info=True)

    def close(self) -> None:
        if self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                pass
            self._redis = None


class DataSourceService:
    """Manages data-source discovery, live connectivity/balance probes, and cached telemetry."""

    def __init__(
        self,
        *,
        config_provider: Callable[[], Mapping[str, Any]] | None = None,
        http_post: Callable[..., tuple[int, str]] | None = None,
        redis_url: str | None = None,
        durable_usage_provider: Callable[[str], Mapping[str, int]] | None = None,
    ) -> None:
        self._cache = _StateCache(redis_url=redis_url)
        self._config_provider = config_provider or (lambda: {})
        self._http_post = http_post or _default_http_post
        self._durable_usage_provider = durable_usage_provider

    def _durable_month_usage(self, month_key: str) -> Mapping[str, int]:
        if self._durable_usage_provider is None:
            return {}
        try:
            res = self._durable_usage_provider(month_key)
            return res if isinstance(res, Mapping) else {}
        except Exception:
            logger.debug("Durable datasource usage lookup failed", exc_info=True)
            return {}

    def close(self) -> None:
        self._cache.close()

    def _live_config(self) -> Mapping[str, Any]:
        try:
            cfg = self._config_provider()
            return cfg if isinstance(cfg, Mapping) else {}
        except Exception:
            return {}

    def _source_config(self, source_id: str) -> Mapping[str, Any]:
        cfg = self._live_config()
        ds_cfg = cfg.get("datasources")
        if isinstance(ds_cfg, Mapping) and isinstance(ds_cfg.get(source_id), Mapping):
            return ds_cfg[source_id]
        return {}

    def _resolve_secret(self, desc: DataSourceDescriptor) -> str:
        cfg = self._live_config()
        secrets = cfg.get("secrets")
        if isinstance(secrets, Mapping):
            val = secrets.get(desc.secret_env)
            if val is not None and str(val).strip():
                return str(val).strip()
        env_val = (os.environ.get(desc.secret_env) or "").strip()
        if env_val:
            return env_val
        return ""

    def resolve_default_datasource_id(self, _employee_id: str | None = None) -> str:
        """Resolve server-side fallback default data source (overridden by client local preference)."""
        cfg = self._live_config()
        cfg_default = str(cfg.get("default_datasource") or "").strip().lower()
        if cfg_default in DATASOURCES_BY_ID:
            return cfg_default
        for desc in BUILTIN_DATASOURCES:
            if self._resolve_secret(desc):
                return desc.id
        return BUILTIN_DATASOURCES[0].id

    def _save_state(
        self,
        *,
        source_id: str,
        status: str,
        valid: bool,
        status_message: str,
        balance_remaining: int | None,
        usage_month: str,
        used_count: int,
        calls_count: int = 0,
        checked_at: str,
    ) -> None:
        self._cache.set(
            source_id,
            {
                "source_id": source_id,
                "status": status,
                "valid": bool(valid),
                "status_message": status_message,
                "balance_remaining": balance_remaining,
                "usage_month": usage_month,
                "used_count": max(0, int(used_count)),
                "calls_count": max(0, int(calls_count)),
                "checked_at": checked_at,
            },
        )

    def _project_source(self, desc: DataSourceDescriptor, *, default_id: str) -> dict[str, Any]:
        secret = self._resolve_secret(desc)
        configured = bool(secret)
        src_cfg = self._source_config(desc.id)
        saved = self._cache.get(desc.id) or {}
        month_key = _utc_month_key()
        cached_used = int(saved.get("used_count") or 0) if saved.get("usage_month") == month_key else 0
        cached_calls = int(saved.get("calls_count") or 0) if saved.get("usage_month") == month_key else 0
        durable = self._durable_month_usage(month_key)
        if desc.id == "sorftime":
            used_month = max(cached_used, int(durable.get("sorftime_credits") or 0))
            calls_month = max(cached_calls, int(durable.get("sorftime_calls") or 0))
        else:
            used_month = max(cached_used, int(durable.get("sellersprite_calls") or 0))
            calls_month = used_month

        monthly_quota_raw = src_cfg.get("monthly_quota")
        monthly_quota = (
            int(monthly_quota_raw)
            if isinstance(monthly_quota_raw, (int, float)) and int(monthly_quota_raw) > 0
            else None
        )
        plan_name = str(src_cfg.get("plan_name") or "").strip() or None

        if not configured:
            status = "not_configured"
            valid = False
            status_message = f"服务端尚未配置 {desc.name} 凭据，请联系管理员配置后启用。"
            checked_at = saved.get("checked_at")
            remaining = None
            estimated = False
            balance_note = desc.default_probe_note
        else:
            raw_status = str(saved.get("status") or "unknown")
            status = raw_status if raw_status in ("connected", "invalid_key", "no_quota", "error", "unknown") else "unknown"
            valid = bool(saved.get("valid")) if status != "unknown" else False
            status_message = str(saved.get("status_message") or "").strip() or (
                "已配置密钥，点击「检测连接」核验实时可用性。" if status == "unknown" else ""
            )
            checked_at = saved.get("checked_at")
            saved_remaining = saved.get("balance_remaining")

            if desc.balance_supported:
                remaining = int(saved_remaining) if saved_remaining is not None else None
                estimated = False
                if remaining is not None:
                    if used_month > 0 or calls_month > 0:
                        balance_note = (
                            f"实时剩余 {remaining:,} {desc.balance_unit}"
                            f"（本月本平台已消耗 {used_month:,} {desc.balance_unit} · {calls_month:,} 次调用）"
                        )
                    else:
                        balance_note = (
                            f"实时剩余 {remaining:,} {desc.balance_unit}"
                            f"（CoinQuery 零积分检测，本月本平台已消耗 0 {desc.balance_unit}）"
                        )
                else:
                    balance_note = desc.default_probe_note
            else:
                if monthly_quota is not None:
                    remaining = max(0, monthly_quota - used_month)
                    estimated = True
                    prefix = f"{plan_name} · " if plan_name else ""
                    balance_note = (
                        f"{prefix}估算剩余 {remaining:,} / {monthly_quota:,} {desc.balance_unit}"
                        f"（本月本平台已消耗 {used_month:,} {desc.balance_unit}；官方 MCP 暂不直接返回余额）"
                    )
                else:
                    remaining = None
                    estimated = True
                    balance_note = (
                        f"本月本平台已消耗 {used_month:,} {desc.balance_unit} · 官方 MCP 暂不提供余额查询接口"
                        if used_month > 0
                        else desc.default_probe_note
                    )

        return {
            "id": desc.id,
            "name": desc.name,
            "vendor": desc.vendor,
            "description": desc.description,
            "capabilities": list(desc.capabilities),
            "configured": configured,
            "selectable": configured,
            "is_default": desc.id == default_id,
            "status": status,
            "valid": valid,
            "status_message": status_message,
            "checked_at": checked_at,
            "balance": {
                "supported": desc.balance_supported,
                "remaining": remaining,
                "limit": monthly_quota,
                "used": used_month,
                "unit": desc.balance_unit,
                "estimated": estimated,
                "note": balance_note,
            },
        }

    def list_datasources(self, employee_id: str | None = None) -> dict[str, Any]:
        default_id = self.resolve_default_datasource_id(employee_id)
        items = [self._project_source(desc, default_id=default_id) for desc in BUILTIN_DATASOURCES]
        return {
            "default_datasource_id": default_id,
            "datasources": items,
        }

    def record_usage(
        self,
        source_id: str,
        *,
        consumed: int | None = None,
        api_calls: int = 0,
        quota_remaining: int | None = None,
        status: str | None = None,
        status_message: str | None = None,
    ) -> None:
        cleaned = str(source_id or "").strip().lower()
        if cleaned not in DATASOURCES_BY_ID:
            return
        now = _utc_now_iso()
        month_key = _utc_month_key()
        prev = self._cache.get(cleaned) or {}
        same_month = prev.get("usage_month") == month_key
        prev_used = int(prev.get("used_count") or 0) if same_month else 0
        prev_calls = int(prev.get("calls_count") or 0) if same_month else 0
        delta_calls = max(0, int(api_calls))
        delta_used = max(0, int(consumed)) if consumed is not None else delta_calls
        next_used = prev_used + delta_used
        next_calls = prev_calls + delta_calls
        next_status = status or str(prev.get("status") or "connected")
        next_valid = next_status == "connected"
        next_remaining = quota_remaining if quota_remaining is not None else prev.get("balance_remaining")
        next_message = status_message or prev.get("status_message") or (
            "连接有效" if next_valid else "数据源异常"
        )
        self._save_state(
            source_id=cleaned,
            status=next_status,
            valid=next_valid,
            status_message=next_message,
            balance_remaining=next_remaining,
            usage_month=month_key,
            used_count=next_used,
            calls_count=next_calls,
            checked_at=now,
        )

    def check_datasource(
        self,
        source_id: str,
        employee_id: str | None = None,
        *,
        live_balance: bool = True,
    ) -> dict[str, Any]:
        cleaned = str(source_id or "").strip().lower()
        desc = DATASOURCES_BY_ID.get(cleaned)
        if desc is None:
            raise ValueError(f"未知数据源：{source_id}")

        secret = self._resolve_secret(desc)
        now = _utc_now_iso()
        month_key = _utc_month_key()
        prev = self._cache.get(cleaned) or {}
        same_month = prev.get("usage_month") == month_key
        used_month = int(prev.get("used_count") or 0) if same_month else 0
        calls_month = int(prev.get("calls_count") or 0) if same_month else 0

        if not secret:
            self._save_state(
                source_id=cleaned,
                status="not_configured",
                valid=False,
                status_message=f"服务端尚未配置 {desc.name} 凭据。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return self._project_source(desc, default_id=self.resolve_default_datasource_id(employee_id))

        if cleaned == "sellersprite":
            self._probe_sellersprite(
                secret,
                month_key=month_key,
                used_month=used_month,
                calls_month=calls_month,
                now=now,
            )
        elif cleaned == "sorftime":
            self._probe_sorftime(
                secret,
                month_key=month_key,
                used_month=used_month,
                calls_month=calls_month,
                now=now,
                live_balance=live_balance,
                prev_remaining=prev.get("balance_remaining"),
            )

        return self._project_source(desc, default_id=self.resolve_default_datasource_id(employee_id))

    def _probe_sellersprite(
        self,
        secret: str,
        *,
        month_key: str,
        used_month: int,
        calls_month: int = 0,
        now: str,
    ) -> None:
        try:
            http_code, text = self._http_post(
                SELLERSPRITE_MCP_URL,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                    "Accept-Encoding": "gzip",
                    "secret-key": secret,
                    "x-cli-version": "0.1.22",
                },
                body={"jsonrpc": "2.0", "method": "tools/list", "params": {}, "id": 1},
                timeout_sec=15.0,
            )
        except Exception:
            self._save_state(
                source_id="sellersprite",
                status="error",
                valid=False,
                status_message="无法连接到卖家精灵服务，请检查网络出口或稍后重试。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        if http_code in (401, 403):
            self._save_state(
                source_id="sellersprite",
                status="invalid_key",
                valid=False,
                status_message="卖家精灵密钥无效或已过期，请更新服务端密钥。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return
        if http_code >= 400:
            self._save_state(
                source_id="sellersprite",
                status="error",
                valid=False,
                status_message=f"卖家精灵服务返回异常状态（HTTP {http_code}）。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        cleaned_text = text.strip()
        if cleaned_text.startswith("data:"):
            cleaned_text = "\n".join(
                line[5:].strip() for line in cleaned_text.splitlines() if line.startswith("data:")
            )
        try:
            rpc = json.loads(cleaned_text)
            tools = (rpc.get("result") or {}).get("tools") or []
            business_tools = [t for t in tools if isinstance(t, dict) and not str(t.get("name", "")).startswith("secret_")]
            self._save_state(
                source_id="sellersprite",
                status="connected",
                valid=True,
                status_message=f"连接有效，已就绪 {len(business_tools) or len(tools)} 个数据工具（零消耗检测）。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
        except Exception:
            self._save_state(
                source_id="sellersprite",
                status="error",
                valid=False,
                status_message="卖家精灵服务响应格式异常。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )

    def _probe_sorftime(
        self,
        secret: str,
        *,
        month_key: str,
        used_month: int,
        calls_month: int = 0,
        now: str,
        live_balance: bool,
        prev_remaining: Any,
    ) -> None:
        if not live_balance and prev_remaining is not None:
            self._save_state(
                source_id="sorftime",
                status="connected",
                valid=True,
                status_message=f"已配置（最近实测剩余 {int(prev_remaining):,} 积分）",
                balance_remaining=int(prev_remaining),
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        req_headers = {
            "Content-Type": "application/json",
            "Authorization": f"BasicAuth {secret}",
            "Browser": "Cli",
        }
        coin_url = f"{SORFTIME_API_BASE}CoinQuery?{urllib.parse.urlencode({'domain': '1'})}"
        try:
            http_code, raw_text = self._http_post(
                coin_url,
                headers=req_headers,
                body={},
                timeout_sec=20.0,
            )
        except Exception:
            self._save_state(
                source_id="sorftime",
                status="error",
                valid=False,
                status_message="无法连接到 Sorftime 服务，请检查网络出口或稍后重试。",
                balance_remaining=prev_remaining,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        used_fallback = False
        if http_code in (401, 403):
            self._save_state(
                source_id="sorftime",
                status="invalid_key",
                valid=False,
                status_message="Sorftime 账号密钥无效或已过期，请更新服务端密钥。",
                balance_remaining=None,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        parsed: dict[str, Any] | None = None
        if http_code < 400:
            try:
                parsed = _decode_sorftime_response(raw_text)
            except Exception:
                parsed = None

        # Only fall back to ProductRequest (5 credits) if CoinQuery is unsupported (e.g. legacy mock 404).
        if http_code == 404 or (
            parsed is not None
            and parsed.get("Code", parsed.get("code")) not in (0, 4, 694, 401, 403)
            and "额度" not in str(parsed.get("Message", parsed.get("message")) or "")
            and "积分" not in str(parsed.get("Message", parsed.get("message")) or "")
            and "quota" not in str(parsed.get("Message", parsed.get("message")) or "").lower()
            and ("coinquery" in str(parsed.get("Message", parsed.get("message")) or "").lower() or "not found" in str(parsed.get("Message", parsed.get("message")) or "").lower())
        ):
            used_fallback = True
            fallback_url = f"{SORFTIME_API_BASE}ProductRequest?{urllib.parse.urlencode({'domain': '1'})}"
            try:
                http_code, raw_text = self._http_post(
                    fallback_url,
                    headers=req_headers,
                    body={"asin": "B08GHW4TBS", "trend": 0},
                    timeout_sec=20.0,
                )
            except Exception:
                self._save_state(
                    source_id="sorftime",
                    status="error",
                    valid=False,
                    status_message="无法连接到 Sorftime 服务，请检查网络出口或稍后重试。",
                    balance_remaining=prev_remaining,
                    usage_month=month_key,
                    used_count=used_month,
                    calls_count=calls_month,
                    checked_at=now,
                )
                return
            if http_code in (401, 403):
                self._save_state(
                    source_id="sorftime",
                    status="invalid_key",
                    valid=False,
                    status_message="Sorftime 账号密钥无效或已过期，请更新服务端密钥。",
                    balance_remaining=None,
                    usage_month=month_key,
                    used_count=used_month,
                    calls_count=calls_month,
                    checked_at=now,
                )
                return

        if http_code >= 400:
            self._save_state(
                source_id="sorftime",
                status="error",
                valid=False,
                status_message=f"Sorftime 服务返回异常状态（HTTP {http_code}）。",
                balance_remaining=prev_remaining,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
            return

        if parsed is None or used_fallback:
            try:
                parsed = _decode_sorftime_response(raw_text)
            except Exception:
                self._save_state(
                    source_id="sorftime",
                    status="error",
                    valid=False,
                    status_message="Sorftime 响应解析失败。",
                    balance_remaining=prev_remaining,
                    usage_month=month_key,
                    used_count=used_month,
                    calls_count=calls_month,
                    checked_at=now,
                )
                return

        code = parsed.get("Code", parsed.get("code"))
        msg = str(parsed.get("Message", parsed.get("message")) or "")
        credits_left = _extract_sorftime_remaining_credits(parsed)
        if not used_fallback:
            probe_consumed = 0
            probe_calls = 0
        else:
            consumed_raw = parsed.get("CoinConsumed", parsed.get("RequestConsumed", parsed.get("requestconsumed")))
            probe_consumed = int(consumed_raw) if isinstance(consumed_raw, (int, float)) else 5
            probe_calls = 1

        if code == 0:
            self._save_state(
                source_id="sorftime",
                status="connected",
                valid=True,
                status_message=(
                    f"连接有效，当前实时剩余 {credits_left:,} 积分（零积分检测）。"
                    if credits_left is not None and not used_fallback
                    else (
                        f"连接有效，当前实时剩余 {credits_left:,} 积分。"
                        if credits_left is not None
                        else "连接有效。"
                    )
                ),
                balance_remaining=credits_left,
                usage_month=month_key,
                used_count=used_month + max(0, probe_consumed),
                calls_count=calls_month + probe_calls,
                checked_at=now,
            )
        elif (
            code in (4, 694)
            or "额度" in msg
            or ("积分" in msg and ("不足" in msg or "耗尽" in msg))
            or "quota" in msg.lower()
        ):
            self._save_state(
                source_id="sorftime",
                status="no_quota",
                valid=False,
                status_message="Sorftime 账号积分额度已耗尽，请充值或切换卖家精灵。",
                balance_remaining=0 if credits_left is None else credits_left,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
        else:
            self._save_state(
                source_id="sorftime",
                status="invalid_key" if code in (401, 403) else "error",
                valid=False,
                status_message=f"Sorftime 校验未通过（code={code}）：{msg[:80]}",
                balance_remaining=credits_left,
                usage_month=month_key,
                used_count=used_month,
                calls_count=calls_month,
                checked_at=now,
            )
