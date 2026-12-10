"""Company /v1 cloud-session product API over Agno skill agents.

Exposes only the authenticated /v1 product endpoints required by the client
plugin (me, skills, conversations, turns, SSE events with Last-Event-ID replay,
cancel, awaiting-input hook, uploads, and artifact downloads), health/readiness
probes (/health, /healthz, /readyz), and auth-gated /internal/* operational
controls (zero-downtime skill hot reload, graceful drain, status). Internal
AgentOS routes (/agents, /sessions) stay off the employee listener.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import inspect
import json
import logging
import os
import re
import socket
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import quote
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

try:
    from agno.agent import Agent, AgentFactory
    from agno.factory import RequestContext, TrustedContext
except ImportError:  # pragma: no cover - allows standalone import without agno
    Agent = None  # type: ignore[assignment]
    AgentFactory = None  # type: ignore[assignment]
    RequestContext = None  # type: ignore[assignment]
    TrustedContext = None  # type: ignore[assignment]

from model_pool import DEFAULT_PLATFORM_MODELS, VALID_REASONING_EFFORTS
from skill_registry import HotReloadSkillRegistry, SkillLoaderFn

try:
    from skill_loader import (
        PROGRESS_CALLBACK as _SKILL_PROGRESS_CALLBACK,
        SKILL_EXECUTION_CONTEXT as _SKILL_EXECUTION_CONTEXT,
    )
except ImportError:  # pragma: no cover - optional when skill_loader is absent
    _SKILL_PROGRESS_CALLBACK = None  # type: ignore[assignment]
    _SKILL_EXECUTION_CONTEXT = None  # type: ignore[assignment]
from agno.db.sqlite import SqliteDb
from v1_datasources import DATASOURCES_BY_ID, DataSourceService
from v1_notifications import (
    FeishuDeliveryError,
    NotificationInputError,
    NotificationService,
)
from v1_scheduler import (
    DEFAULT_MIN_INTERVAL_MINUTES,
    DEFAULT_SCHEDULE_TIMEZONE,
    DuplicateScheduleNameError,
    SchedulePoller,
    V1SkillScheduleExecutor,
    V1SkillScheduleService,
    describe_cron_zh,
    validate_schedule_spec,
)
from v1_auth import (
    AuthConfig,
    AuthError,
    EmployeeIdentity,
    V1AuthService,
    create_auth_session_store,
)
from v1_bus import TurnEventBusProtocol, create_event_bus
from v1_store import (
    SAFE_FILENAME_RE,
    TERMINAL_STATUSES,
    SqliteV1Store,
    V1StoreProtocol,
    create_v1_store,
)

logger = logging.getLogger(__name__)

# Backward-compatible export for callers importing V1Store from v1_gateway.
V1Store = SqliteV1Store

MAX_UPLOAD_BYTES = 32 * 1024 * 1024
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost", "testclient"})
_NO_STORE_HEADERS = {"Cache-Control": "no-store"}
_INTERNAL_SKILL_POLICY_KEYS = (
    "visibility",
    "allowed_roles",
    "allowedRoles",
    "required_permissions",
    "requiredPermissions",
    "security",
)

DEFAULT_RUNTIME_POLICY: dict[str, Any] = {
    "model": {
        "mode": "allowlist",
        "default": "glm-5.3",
        "allowed": [m["id"] for m in DEFAULT_PLATFORM_MODELS],
    },
    "reasoning": {
        "mode": "selectable",
        "default": "low",
        "allowed": list(VALID_REASONING_EFFORTS),
        "expose": False,
    },
}

# Product metadata overlays for published script agents.
SKILL_METADATA_OVERRIDES: dict[str, dict[str, Any]] = {
    "calculator-agent": {
        "version": "1.0.0",
        "category": "通用",
        "egress": "byok_allowed",
        "attachments": None,
        "runtime": DEFAULT_RUNTIME_POLICY,
        "input_schema": {
            "type": "object",
            "required": ["expression"],
            "properties": {
                "expression": {
                    "type": "string",
                    "title": "四则表达式",
                    "description": "十进制四则表达式，1–160 个字符，支持括号及正负号，例如 (0.1+0.2)*10",
                    "minLength": 1,
                    "maxLength": 160,
                }
            },
        },
    },
    "http-info-agent": {
        "version": "1.0.0",
        "category": "市场",
        "egress": "byok_allowed",
        "attachments": None,
        "runtime": DEFAULT_RUNTIME_POLICY,
        "input_schema": {
            "type": "object",
            "required": ["latitude", "longitude"],
            "properties": {
                "latitude": {
                    "type": "number",
                    "title": "纬度",
                    "description": "纬度，-90 至 90，例如 35.68",
                    "minimum": -90,
                    "maximum": 90,
                },
                "longitude": {
                    "type": "number",
                    "title": "经度",
                    "description": "经度，-180 至 180，例如 139.69",
                    "minimum": -180,
                    "maximum": 180,
                },
            },
        },
    },
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _extract_event_metrics(ev: Any) -> dict[str, int] | None:
    """Extract normalized LLM token counters from an Agno stream event's ``metrics`` payload."""
    metrics_obj = ev.get("metrics") if isinstance(ev, Mapping) else getattr(ev, "metrics", None)
    if metrics_obj is None:
        return None

    def _read_int(field_name: str) -> int:
        raw = (
            metrics_obj.get(field_name)
            if isinstance(metrics_obj, Mapping)
            else getattr(metrics_obj, field_name, 0)
        )
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            return 0
        return max(0, int(raw))

    input_tokens = _read_int("input_tokens")
    output_tokens = _read_int("output_tokens")
    reasoning_tokens = _read_int("reasoning_tokens")
    cache_read_tokens = _read_int("cache_read_tokens")
    cache_write_tokens = _read_int("cache_write_tokens")
    raw_total = _read_int("total_tokens")
    total_tokens = raw_total if raw_total > 0 else (input_tokens + output_tokens)
    if (
        total_tokens == 0
        and input_tokens == 0
        and output_tokens == 0
        and reasoning_tokens == 0
        and cache_read_tokens == 0
        and cache_write_tokens == 0
    ):
        return None
    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "reasoning_tokens": reasoning_tokens,
        "cache_read_tokens": cache_read_tokens,
        "cache_write_tokens": cache_write_tokens,
        "total_tokens": total_tokens,
    }


def _sanitize_filename(raw: str) -> str:
    leaf = raw.replace("\\", "/").split("/")[-1]
    cleaned = SAFE_FILENAME_RE.sub("_", leaf).lstrip(".").strip()
    return (cleaned or "artifact.bin")[:180]


_FORBIDDEN_PROGRESS_RE = re.compile(
    r"(?i)"
    r"(?:\b(?:select|insert|update|delete|drop|alter|create|truncate|from|where|join)\b"
    r"|\b(?:sellfox_|dm_|maipro_|yudao_|system_dept)\w*"
    r"|skill\.md|references/|/root/|\.py\b|\.java\b|traceback|exception"
    r"|\b(?:audit_type|cost_troubleshoot|settlement_check|lookup_shops|shop_ids|start_at|end_at|issue_type|max_rows|localproductid)\b)"
)
_SAFE_ASIN_PROGRESS_RE = re.compile(r"^[A-Za-z0-9_-]{4,32}$")
_SAFE_MONTH_PROGRESS_RE = re.compile(r"^\d{4}(?:[-/年.]\d{1,2}月?|\d{2})$")
_ALL_SCOPE_TOKENS = frozenset({"", "全部", "全店", "整店", "所有", "all", "*", "none", "无"})


def _sanitize_progress_detail(raw: Any) -> str | None:
    """Sanitize a user-facing progress label, failing closed on any technical/SQL/code token."""
    if not isinstance(raw, str):
        return None
    cleaned = " ".join(raw.split()).strip()
    if not cleaned or len(cleaned) > 120 or not cleaned.isprintable():
        return None
    if _FORBIDDEN_PROGRESS_RE.search(cleaned):
        return None
    return cleaned


def _describe_tool_progress(tool_name: str, tool_args: Any) -> tuple[str, str]:
    """Map an Agno tool call into a sanitized (stage, business_detail) pair without exposing internals."""
    name = tool_name.strip()
    args = tool_args if isinstance(tool_args, dict) else {}

    if name in ("get_skill_instructions", "get_skill_reference"):
        return "tool", "正在查阅业务口径与排查规则"

    if name == "run_amazon_finance_audit":
        audit_type = str(args.get("audit_type") or "").strip()
        scope_parts: list[str] = []
        raw_month = str(args.get("month") or "").strip()
        if raw_month and _SAFE_MONTH_PROGRESS_RE.fullmatch(raw_month):
            scope_parts.append(raw_month)
        raw_parent = str(args.get("parent_asin") or "").strip()
        if (
            raw_parent
            and raw_parent.lower() not in _ALL_SCOPE_TOKENS
            and _SAFE_ASIN_PROGRESS_RE.fullmatch(raw_parent)
        ):
            scope_parts.append(f"父 ASIN {raw_parent}")
        scope_suffix = f"（{' · '.join(scope_parts)}）" if scope_parts else ""
        if audit_type == "lookup_shops":
            return "script", "正在定位目标亚马逊门店"
        if audit_type == "cost_troubleshoot":
            return "script", f"正在排查利润报表与成本扣减链路{scope_suffix}"
        if audit_type == "settlement_check":
            return "script", f"正在核对结算销量、采购与头程发货差异{scope_suffix}"
        return "script", f"正在执行亚马逊财务只读核查{scope_suffix}"

    if name == "run_mysql_readonly":
        return "script", "正在执行公司业务数据只读查询"
    if name == "run_amazon_competitor_monitor":
        action = str(args.get("action") or "sync").strip()
        if action == "query_trends":
            return "script", "正在读取竞品历史趋势与异动记录"
        if action == "discover_competitors":
            return "script", "正在根据自有商品自动发现潜在竞品"
        if action == "check_sources":
            return "script", "正在核查竞品数据源连接与额度状态"
        if action in ("list_watchlist", "manage_watchlist"):
            return "script", "正在读取或更新竞品监控清单"
        return "script", "正在采集竞品指标并写入轻量监控库"
    if name == "run_amazon_listing_monitor":
        action = str(args.get("action") or "inspect").strip()
        if action == "query_history":
            return "script", "正在检索历史 Listing 巡检记录与告警趋势"
        if action in ("list_watchlist", "manage_watchlist"):
            return "script", "正在读取或更新常态化巡检清单"
        return "script", "正在执行多源 Listing 健康巡检与异常核验"
    if name == "run_profit_margin_calc":
        return "script", "正在测算单品毛利与盈亏平衡指标"
    if name == "calculate_expression":
        return "script", "正在执行精确数值计算"
    if name == "query_earthquake_catalog":
        return "script", "正在查询目标区域地震目录数据"
    if name.startswith("run_"):
        return "script", "正在执行云端业务脚本"
    return "tool", "正在调用云端业务工具"


def _error_response(
    status_code: int,
    code: str,
    message: str,
    *,
    retryable: bool = False,
    field: str | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    payload: dict[str, Any] = {
        "code": code,
        "message": message,
        "retryable": retryable,
        "request_id": str(uuid4()),
    }
    if field is not None:
        payload["field"] = field
    return JSONResponse({"error": payload}, status_code=status_code, headers=headers)


def _project_runtime_policy(
    raw_runtime: dict[str, Any] | None,
    platform_models: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Expand a skill's runtime policy against the platform model catalog."""
    catalog_by_id = {
        str(m["id"]): dict(m) for m in platform_models if isinstance(m, dict) and m.get("id")
    }
    source = raw_runtime if isinstance(raw_runtime, dict) else DEFAULT_RUNTIME_POLICY

    raw_model = source.get("model") if isinstance(source.get("model"), dict) else {}
    model_mode = str(raw_model.get("mode", "locked"))
    if model_mode not in ("locked", "allowlist", "platform_all"):
        model_mode = "locked"
    default_model = str(raw_model.get("default") or next(iter(catalog_by_id), "glm-5.3"))

    if model_mode == "platform_all":
        allowed_ids = list(catalog_by_id.keys())
    elif model_mode == "allowlist":
        raw_allowed = raw_model.get("allowed")
        allowed_ids = [
            str(item["id"] if isinstance(item, dict) else item)
            for item in (raw_allowed if isinstance(raw_allowed, list) else [])
        ]
        if default_model not in allowed_ids:
            allowed_ids.insert(0, default_model)
    else:
        allowed_ids = [default_model]

    allowed_models: list[dict[str, Any]] = []
    seen_models: set[str] = set()
    for mid in allowed_ids:
        if mid in seen_models:
            continue
        seen_models.add(mid)
        meta = catalog_by_id.get(mid)
        if meta is not None:
            allowed_models.append({
                "id": str(meta["id"]),
                "label": str(meta.get("label") or meta["id"]),
                "reasoning_efforts": [
                    e
                    for e in (meta.get("reasoning_efforts") or VALID_REASONING_EFFORTS)
                    if e in VALID_REASONING_EFFORTS
                ]
                or list(VALID_REASONING_EFFORTS),
            })
        else:
            allowed_models.append({
                "id": mid,
                "label": mid,
                "reasoning_efforts": list(VALID_REASONING_EFFORTS),
            })

    if not allowed_models:
        allowed_models = [{
            "id": default_model,
            "label": default_model,
            "reasoning_efforts": list(VALID_REASONING_EFFORTS),
        }]
    if all(item["id"] != default_model for item in allowed_models):
        default_model = allowed_models[0]["id"]

    raw_reasoning = source.get("reasoning") if isinstance(source.get("reasoning"), dict) else {}
    reasoning_mode = str(raw_reasoning.get("mode", "locked"))
    if reasoning_mode not in ("locked", "selectable"):
        reasoning_mode = "locked"
    default_effort = str(raw_reasoning.get("default", "low"))
    if default_effort not in VALID_REASONING_EFFORTS:
        default_effort = "low"

    if reasoning_mode == "selectable":
        raw_efforts = raw_reasoning.get("allowed")
        allowed_efforts = [
            str(e)
            for e in (raw_efforts if isinstance(raw_efforts, list) else VALID_REASONING_EFFORTS)
            if e in VALID_REASONING_EFFORTS
        ]
        if default_effort not in allowed_efforts:
            allowed_efforts.insert(0, default_effort)
        dedup_efforts: list[str] = []
        for eff in allowed_efforts:
            if eff not in dedup_efforts:
                dedup_efforts.append(eff)
        allowed_efforts = dedup_efforts
    else:
        allowed_efforts = [default_effort]

    expose_reasoning = bool(raw_reasoning.get("expose", False))
    return {
        "model": {
            "mode": model_mode,
            "default": default_model,
            "allowed": allowed_models,
        },
        "reasoning": {
            "mode": reasoning_mode,
            "default": default_effort,
            "allowed": allowed_efforts,
            "expose": expose_reasoning,
        },
    }


def resolve_turn_runtime(
    skill_spec: dict[str, Any],
    requested_model_id: Any,
    requested_reasoning_effort: Any,
) -> tuple[str | None, str | None, str | None]:
    """Validate and resolve ``(model_id, reasoning_effort, error_field)`` against skill policy."""
    runtime = skill_spec.get("runtime")
    if not isinstance(runtime, dict):
        if requested_model_id not in (None, ""):
            return None, None, "model_id"
        if requested_reasoning_effort not in (None, ""):
            return None, None, "reasoning_effort"
        return None, None, None

    model_policy = runtime.get("model") or {}
    default_model = str(model_policy.get("default") or "glm-5.3")
    model_mode = str(model_policy.get("mode", "locked"))
    allowed_models = model_policy.get("allowed") or []
    models_by_id = {
        str(m["id"]): m for m in allowed_models if isinstance(m, dict) and m.get("id")
    }

    if requested_model_id is not None and requested_model_id != "":
        if not isinstance(requested_model_id, str):
            return None, None, "model_id"
        candidate_model = requested_model_id.strip()
        if model_mode == "locked" and candidate_model != default_model:
            return None, None, "model_id"
        if candidate_model not in models_by_id:
            return None, None, "model_id"
        chosen_model = candidate_model
    else:
        chosen_model = default_model

    model_meta = models_by_id.get(chosen_model) or {}
    model_supported_efforts = list(model_meta.get("reasoning_efforts") or VALID_REASONING_EFFORTS)

    reasoning_policy = runtime.get("reasoning") or {}
    reasoning_mode = str(reasoning_policy.get("mode", "locked"))
    default_effort = str(reasoning_policy.get("default") or "low")
    skill_efforts = list(reasoning_policy.get("allowed") or [default_effort])
    effective_efforts = [e for e in skill_efforts if e in model_supported_efforts] or [default_effort]

    if requested_reasoning_effort is not None and requested_reasoning_effort != "":
        if not isinstance(requested_reasoning_effort, str):
            return None, None, "reasoning_effort"
        candidate_effort = requested_reasoning_effort.strip()
        if reasoning_mode == "locked" and candidate_effort != default_effort:
            return None, None, "reasoning_effort"
        if candidate_effort not in effective_efforts:
            return None, None, "reasoning_effort"
        chosen_effort = candidate_effort
    else:
        chosen_effort = default_effort if default_effort in effective_efforts else effective_efforts[0]

    return chosen_model, chosen_effort, None


def _extract_skill_rbac_meta(source: Mapping[str, Any] | None) -> dict[str, Any]:
    """Extract RBAC metadata fields without exposing them in public ``/v1/skills`` responses."""
    if not isinstance(source, Mapping):
        return {}
    security = source.get("security") if isinstance(source.get("security"), Mapping) else {}
    meta: dict[str, Any] = {}
    raw_vis = source.get("visibility")
    if raw_vis is None:
        raw_vis = security.get("visibility")
    if raw_vis is not None and str(raw_vis).strip():
        meta["visibility"] = str(raw_vis).strip()
    raw_roles = source.get("allowed_roles", source.get("allowedRoles"))
    if raw_roles is None:
        raw_roles = security.get("allowed_roles", security.get("allowedRoles"))
    if raw_roles is not None:
        meta["allowed_roles"] = raw_roles
    raw_perms = source.get("required_permissions", source.get("requiredPermissions"))
    if raw_perms is None:
        raw_perms = security.get("required_permissions", security.get("requiredPermissions"))
    if raw_perms is not None:
        meta["required_permissions"] = raw_perms
    return meta


def _public_skill_spec(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Return a client-facing copy of a skill spec stripped of internal policy keys."""
    return {k: v for k, v in spec.items() if not k.startswith("_")}


def _project_skill_spec(
    agent: Any,
    *,
    platform_models: Sequence[dict[str, Any]] = DEFAULT_PLATFORM_MODELS,
    extra_metadata: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    agent_id = str(getattr(agent, "id", "") or getattr(agent, "name", "unknown"))
    override = (extra_metadata or {}).get(agent_id) or SKILL_METADATA_OVERRIDES.get(agent_id, {})
    spec = {
        "id": agent_id,
        "version": str(override.get("version", "1.0.0")),
        "name": str(getattr(agent, "name", None) or agent_id),
        "description": str(getattr(agent, "description", None) or ""),
        "category": str(override.get("category", "通用")),
        "egress": str(override.get("egress", "byok_allowed")),
        "input_schema": override.get(
            "input_schema", {"type": "object", "required": [], "properties": {}}
        ),
        "attachments": override.get("attachments", None),
        "runtime": _project_runtime_policy(override.get("runtime"), platform_models),
    }
    raw_sources = override.get("data_sources") or override.get("dataSources")
    if isinstance(raw_sources, (list, tuple)) and raw_sources:
        spec["data_sources"] = [str(item).strip() for item in raw_sources if str(item).strip()]
    return spec


def validate_inputs(
    schema: dict[str, Any],
    inputs: dict[str, Any] | None,
    *,
    require_mandatory: bool,
) -> str | None:
    """Validate structured JSON turn inputs against published skill input_schema."""
    actual = inputs if isinstance(inputs, dict) else {}
    required = schema.get("required") or []
    properties = schema.get("properties") or {}

    if require_mandatory:
        for req_key in required:
            val = actual.get(req_key)
            if val is None or val == "":
                return str(req_key)

    for key, val in actual.items():
        prop = properties.get(key)
        if not isinstance(prop, dict) or val is None:
            continue
        prop_type = prop.get("type")
        enum_values = prop.get("enum")
        if isinstance(enum_values, list) and enum_values and val not in enum_values:
            return str(key)
        if prop_type == "string":
            if not isinstance(val, str):
                return str(key)
            min_len = prop.get("minLength")
            max_len = prop.get("maxLength")
            if isinstance(min_len, int) and len(val) < min_len:
                return str(key)
            if isinstance(max_len, int) and len(val) > max_len:
                return str(key)
        elif prop_type in ("number", "integer"):
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                return str(key)
            minimum = prop.get("minimum")
            maximum = prop.get("maximum")
            if isinstance(minimum, (int, float)) and val < minimum:
                return str(key)
            if isinstance(maximum, (int, float)) and val > maximum:
                return str(key)
    return None


def format_agent_prompt(
    skill_spec: dict[str, Any],
    message: str,
    inputs: dict[str, str | int | float],
) -> str:
    """Compose natural-language prompt combining structured parameters and user note."""
    properties = (skill_spec.get("input_schema") or {}).get("properties") or {}
    lines: list[str] = []
    for key, val in inputs.items():
        prop = properties.get(key)
        title = prop.get("title") if isinstance(prop, dict) else None
        label = str(title or key)
        lines.append(f"{label}：{val}")
    trimmed = message.strip()
    if lines and trimmed:
        return "\n".join(lines) + "\n\n" + trimmed
    if lines:
        return "\n".join(lines)
    return trimmed or "请按默认参数执行。"


class _ActiveTurnState:
    def __init__(self, agent: Any | None = None) -> None:
        self.cancel_event = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        self.agent = agent


def create_v1_app(
    *,
    agents: Sequence[Any],
    employee_token: str = "",
    data_dir: Path,
    employee_id: str = "mvp-jax",
    display_name: str = "Jax",
    instantiated_at: str | None = None,
    platform_models: Sequence[dict[str, Any]] | None = None,
    skill_metadata: dict[str, dict[str, Any]] | None = None,
    skill_metadata_resolver: Callable[[Any], dict[str, Any]] | None = None,
    skill_loader: SkillLoaderFn | None = None,
    store: V1StoreProtocol | None = None,
    store_url: str | None = None,
    store_schema: str = "company_v1",
    store_auto_migrate: bool = False,
    event_bus: TurnEventBusProtocol | None = None,
    redis_url: str | None = None,
    instance_id: str | None = None,
    internal_admin_token: str | None = None,
    graceful_drain_timeout_sec: float = 90.0,
    turn_lease_ttl_sec: int = 60,
    lease_reap_interval_sec: float = 15.0,
    auth_service: V1AuthService | None = None,
    auth_config: dict[str, Any] | AuthConfig | None = None,
    datasource_config_provider: Callable[[], Mapping[str, Any]] | None = None,
    datasource_service: DataSourceService | None = None,
    notification_service: NotificationService | None = None,
    schedule_db: Any | None = None,
    schedule_poll_interval_sec: float = 15.0,
    schedule_min_interval_minutes: int = DEFAULT_MIN_INTERVAL_MINUTES,
) -> FastAPI:
    """Create the FastAPI application serving /health*, /readyz, /v1/*, and /internal/*."""
    started_at = instantiated_at or _utc_now_iso()
    resolved_instance_id = (
        (instance_id or "").strip()
        or (os.environ.get("INSTANCE_ID") or "").strip()
        or f"gw-{socket.gethostname()}-{os.getpid()}"
    )
    resolved_internal_token = (internal_admin_token or "").strip() or None
    drain_timeout = max(1.0, float(graceful_drain_timeout_sec))
    lease_ttl = max(10, int(turn_lease_ttl_sec))
    reap_interval = max(1.0, float(lease_reap_interval_sec))
    sched_poll_interval = max(0.05, float(schedule_poll_interval_sec))
    sched_min_interval_min = max(1, int(schedule_min_interval_minutes))
    resolved_data_dir = Path(data_dir)

    owns_store = store is None
    active_store: V1StoreProtocol = (
        store
        if store is not None
        else create_v1_store(
            data_dir=Path(data_dir),
            store_url=store_url,
            schema=store_schema,
            auto_migrate=store_auto_migrate,
            instance_id=resolved_instance_id,
        )
    )

    owns_bus = event_bus is None
    active_bus: TurnEventBusProtocol = (
        event_bus
        if event_bus is not None
        else create_event_bus(redis_url=redis_url, instance_id=resolved_instance_id)
    )
    def _durable_datasource_month_usage(month_key: str) -> Mapping[str, int]:
        if hasattr(active_store, "summarize_usage"):
            summary = active_store.summarize_usage(month_prefix=month_key)
            ds_totals = summary.get("datasources")
            if isinstance(ds_totals, Mapping):
                return ds_totals
        return {}

    owns_datasources = datasource_service is None
    active_datasources: DataSourceService = (
        datasource_service
        if datasource_service is not None
        else DataSourceService(
            config_provider=datasource_config_provider,
            redis_url=redis_url,
            durable_usage_provider=_durable_datasource_month_usage,
        )
    )
    if getattr(active_datasources, "_durable_usage_provider", None) is None:
        active_datasources._durable_usage_provider = _durable_datasource_month_usage
    active_notifications: NotificationService = (
        notification_service
        if notification_service is not None
        else NotificationService(
            store=active_store,
            config_provider=datasource_config_provider,
        )
    )
    active_schedule_db = (
        schedule_db
        if schedule_db is not None
        else SqliteDb(
            id="v1-schedule-db",
            db_file=str(resolved_data_dir / "agno_schedules.db"),
        )
    )
    active_schedules = V1SkillScheduleService(active_schedule_db)

    default_auth_db = Path(data_dir) / "company_v1.db"
    if auth_service is not None:
        active_auth = auth_service
        owns_auth = False
    elif isinstance(auth_config, AuthConfig):
        auth_session_store = None
        owns_auth_store = False
        if auth_config.mode in ("hybrid", "erp_oauth2"):
            auth_session_store = create_auth_session_store(
                {
                    "v1_store_url": store_url or "",
                    "v1_store_schema": store_schema,
                    "v1_store_auto_migrate": store_auto_migrate,
                },
                default_auth_db,
                token_encryption_key=auth_config.token_encryption_key,
            )
            owns_auth_store = True
        active_auth = V1AuthService(auth_config, session_store=auth_session_store)
        active_auth._owns_store = owns_auth_store
        owns_auth = True
    else:
        auth_block: dict[str, Any] | None = None
        if isinstance(auth_config, Mapping):
            if (
                "auth" in auth_config
                and isinstance(auth_config["auth"], Mapping)
                and "mode" not in auth_config
            ):
                auth_block = dict(auth_config["auth"])
            else:
                auth_block = dict(auth_config)
        gateway_auth_cfg: dict[str, Any] = {
            "employee_token": employee_token,
            "employee_id": employee_id,
            "display_name": display_name,
            "v1_store_url": store_url or "",
            "v1_store_schema": store_schema,
            "v1_store_auto_migrate": store_auto_migrate,
        }
        if auth_block is not None:
            gateway_auth_cfg["auth"] = auth_block
        active_auth = V1AuthService.from_gateway_config(
            gateway_auth_cfg,
            default_db_path=default_auth_db,
        )
        owns_auth = True

    catalog_models = (
        list(platform_models) if platform_models is not None else list(DEFAULT_PLATFORM_MODELS)
    )

    def _project_spec(
        agent: Any, extra_metadata: dict[str, dict[str, Any]] | None
    ) -> dict[str, Any]:
        merged_metadata: dict[str, dict[str, Any]] = {}
        if skill_metadata:
            merged_metadata.update(skill_metadata)
        if extra_metadata:
            merged_metadata.update(extra_metadata)
        if skill_metadata_resolver is not None:
            resolved = dict(skill_metadata_resolver(agent))
            agent_id = str(
                resolved.get("id")
                or getattr(agent, "id", "")
                or getattr(agent, "name", "unknown")
            )
            override = merged_metadata.get(agent_id) or SKILL_METADATA_OVERRIDES.get(agent_id, {})
            rbac_meta = _extract_skill_rbac_meta(resolved) or _extract_skill_rbac_meta(override)
            for internal_key in _INTERNAL_SKILL_POLICY_KEYS:
                resolved.pop(internal_key, None)
            if rbac_meta:
                resolved["_access_meta"] = rbac_meta
            return resolved
        spec = _project_skill_spec(
            agent,
            platform_models=catalog_models,
            extra_metadata=merged_metadata or None,
        )
        override = merged_metadata.get(spec["id"]) or SKILL_METADATA_OVERRIDES.get(spec["id"], {})
        rbac_meta = _extract_skill_rbac_meta(override)
        if rbac_meta:
            spec["_access_meta"] = rbac_meta
        return spec

    effective_loader: SkillLoaderFn = (
        skill_loader if skill_loader is not None else (lambda: ([], skill_metadata))
    )
    registry = HotReloadSkillRegistry(
        static_agents=agents,
        loader_fn=effective_loader,
        spec_projector=_project_spec,
    )

    def _resolve_run_agent(
        agent_or_factory: Any,
        *,
        model_id: str | None,
        reasoning_effort: str | None,
        identity: EmployeeIdentity,
    ) -> Any:
        if AgentFactory is not None and isinstance(agent_or_factory, AgentFactory):
            raw_input: dict[str, Any] = {}
            if model_id is not None:
                raw_input["model_id"] = model_id
            if reasoning_effort is not None:
                raw_input["reasoning_effort"] = reasoning_effort
            return agent_or_factory.resolve(
                RequestContext(
                    input=raw_input,
                    trusted=TrustedContext(claims=identity.to_trusted_claims()),
                ),
                expected_type=Agent,
            )
        return agent_or_factory

    active_turns: dict[str, _ActiveTurnState] = {}
    draining = False

    async def _emit(turn_id: str, event_type: str, data: dict[str, Any]) -> int:
        seq = active_store.append_event(turn_id, event_type, data)
        await active_bus.publish_event(turn_id, seq, event_type, data)
        return seq

    async def _trigger_local_cancel(turn_id: str) -> None:
        active = active_turns.get(turn_id)
        if active is None:
            return
        active.cancel_event.set()
        agent = active.agent
        if agent is not None and hasattr(agent, "cancel_run"):
            try:
                agent.cancel_run(turn_id)
            except Exception:
                logger.debug("agent.cancel_run ignored for %s", turn_id)
        if active.task is not None and not active.task.done():
            active.task.cancel()

    async def _handle_remote_skill_reload(payload: dict[str, Any]) -> None:
        logger.info("Received cluster skill reload broadcast: %s", payload)
        outcome = await registry.areload()
        if outcome.ok:
            logger.info(
                "Replica %s hot-reloaded skill catalog to generation %d (%d skills)",
                resolved_instance_id,
                outcome.generation,
                outcome.skill_count,
            )
        else:
            logger.error(
                "Replica %s failed cluster skill reload (kept generation %d): %s",
                resolved_instance_id,
                outcome.generation,
                outcome.error,
            )

    async def _lease_reaper_loop(stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=reap_interval)
                return
            except asyncio.TimeoutError:
                pass
            try:
                reaped = active_store.reap_expired_turns()
                for turn in reaped:
                    tid = str(turn.get("id") or "")
                    if not tid:
                        continue
                    events = active_store.list_events_after(tid, 0)
                    if events:
                        last_seq, last_type, last_data = events[-1]
                        if last_type == "terminal":
                            await active_bus.publish_event(tid, last_seq, last_type, last_data)
            except Exception:
                logger.exception("Lease reaper iteration failed on %s", resolved_instance_id)

    async def _poller_dispatch(sched: Mapping[str, Any], trigger_type: str) -> dict[str, Any]:
        return await _dispatch_schedule_execution(sched, trigger_type=trigger_type, identity=None)

    schedule_executor = V1SkillScheduleExecutor(
        service=active_schedules,
        dispatch_fn=_poller_dispatch,
        is_draining=lambda: draining,
    )
    schedule_poller = SchedulePoller(
        db=active_schedule_db,
        executor=schedule_executor,
        poll_interval=sched_poll_interval,  # type: ignore[arg-type]
        worker_id=resolved_instance_id,
    )

    @asynccontextmanager
    async def _lifespan(fastapi_app: FastAPI):
        nonlocal draining
        reaper_stop = asyncio.Event()
        await active_bus.start_listeners(
            on_cancel=_trigger_local_cancel,
            on_skill_reload=_handle_remote_skill_reload,
        )
        reaper_task = asyncio.create_task(_lease_reaper_loop(reaper_stop))
        await schedule_poller.start()
        try:
            yield
        finally:
            draining = True
            await schedule_poller.stop()
            pending_tasks = [
                st.task
                for st in list(active_turns.values())
                if st.task is not None and not st.task.done()
            ]
            if pending_tasks:
                logger.info(
                    "Graceful shutdown on %s: waiting up to %.1fs for %d active turn(s)",
                    resolved_instance_id,
                    drain_timeout,
                    len(pending_tasks),
                )
                _, still_running = await asyncio.wait(pending_tasks, timeout=drain_timeout)
                for task in still_running:
                    task.cancel()
                if still_running:
                    await asyncio.gather(*still_running, return_exceptions=True)

            reaper_stop.set()
            reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reaper_task

            active_schedules.close()
            if owns_datasources:
                active_datasources.close()
            if owns_auth:
                await active_auth.aclose()
            if owns_bus:
                await active_bus.close()
            if owns_store:
                active_store.close()

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=_lifespan)
    app.state.v1_store = active_store
    app.state.v1_bus = active_bus
    app.state.skill_registry = registry
    app.state.instance_id = resolved_instance_id
    app.state.auth_service = active_auth
    app.state.datasource_service = active_datasources
    app.state.schedule_service = active_schedules
    app.state.schedule_poller = schedule_poller

    def _auth_error_response(err: AuthError) -> JSONResponse:
        return _error_response(
            err.status_code,
            err.code,
            err.message,
            retryable=err.retryable,
            field=err.field,
            headers=_NO_STORE_HEADERS,
        )

    async def _authenticate(
        request: Request,
    ) -> tuple[EmployeeIdentity | None, JSONResponse | None]:
        auth = request.headers.get("authorization", "")
        if not auth.startswith("Bearer "):
            return None, _error_response(401, "unauthenticated", "Missing bearer token")
        provided = auth[7:].strip()
        if not provided:
            return None, _error_response(401, "unauthenticated", "Invalid bearer token")
        try:
            identity = await active_auth.authenticate_bearer(provided)
        except AuthError as err:
            return None, _error_response(
                err.status_code,
                err.code,
                err.message,
                retryable=err.retryable,
                field=err.field,
            )
        if identity is None:
            return None, _error_response(401, "unauthenticated", "Invalid bearer token")
        return identity, None

    def _check_internal_auth(request: Request) -> JSONResponse | None:
        if resolved_internal_token is not None:
            header_token = (request.headers.get("x-internal-token") or "").strip()
            if not header_token:
                auth = request.headers.get("authorization", "")
                if auth.startswith("Bearer "):
                    header_token = auth[7:].strip()
            if not header_token or not hmac.compare_digest(header_token, resolved_internal_token):
                return _error_response(403, "forbidden", "Invalid or missing internal admin token")
            return None
        client_host = request.client.host if request.client else ""
        if client_host not in LOOPBACK_HOSTS:
            return _error_response(
                403,
                "forbidden",
                "Internal endpoints require internal_admin_token for non-loopback requests",
            )
        return None

    async def _run_turn(
        turn_id: str,
        conversation_id: str,
        skill_spec: dict[str, Any],
        agent: Any,
        prompt: str,
        state: _ActiveTurnState,
        *,
        employee_id: str,
        model_id: str | None = None,
        reasoning_effort: str | None = None,
        schedule_id: str | None = None,
        schedule_run_id: str | None = None,
        datasource_override: str | None = None,
    ) -> None:
        answer_chunks: list[str] = []
        last_stage_key: tuple[str, str | None] | None = None
        turn_finished = False
        emit_lock = asyncio.Lock()
        pending_progress: list[Any] = []
        completed_tool_calls = 0
        heartbeat_stop = asyncio.Event()
        heartbeat_interval = max(5.0, lease_ttl / 3.0)
        loop = asyncio.get_running_loop()
        turn_tokens: dict[str, int] = {
            "input_tokens": 0,
            "output_tokens": 0,
            "reasoning_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "total_tokens": 0,
        }
        has_token_metrics = False
        turn_ds_lock = threading.Lock()
        turn_ds_map: dict[str, dict[str, Any]] = {}

        def _finish_schedule_run(final_status: str, err_msg: str | None = None) -> None:
            if schedule_run_id and schedule_id:
                try:
                    active_schedules.finish_run(
                        schedule_run_id,
                        status=final_status,
                        conversation_id=conversation_id,
                        turn_id=turn_id,
                        error_message=err_msg,
                    )
                except Exception:
                    logger.exception("Failed to update schedule run %s", schedule_run_id)

        def _on_datasource_usage(usage: Mapping[str, Any]) -> None:
            try:
                source_id = str(usage.get("source") or "").strip().lower()
                if not source_id:
                    return
                api_calls = max(0, int(usage.get("api_calls") or 0))
                raw_consumed = usage.get("consumed")
                consumed = (
                    max(0, int(raw_consumed))
                    if not isinstance(raw_consumed, bool) and isinstance(raw_consumed, (int, float))
                    else api_calls
                )
                default_unit = "积分" if source_id == "sorftime" else "次"
                unit = str(usage.get("unit") or default_unit).strip() or default_unit
                quota_rem = usage.get("quota_remaining")
                quota_int = (
                    int(quota_rem)
                    if not isinstance(quota_rem, bool) and isinstance(quota_rem, (int, float))
                    else None
                )
                ds_status = str(usage.get("status") or "connected")
                active_datasources.record_usage(
                    source_id,
                    consumed=consumed,
                    api_calls=api_calls,
                    quota_remaining=quota_int,
                    status=ds_status,
                )
                with turn_ds_lock:
                    entry = turn_ds_map.get(source_id)
                    if entry is None:
                        entry = {
                            "source": source_id,
                            "unit": unit,
                            "consumed": 0,
                            "api_calls": 0,
                            "_breakdown": {},
                        }
                        turn_ds_map[source_id] = entry
                    entry["unit"] = unit
                    entry["consumed"] = int(entry["consumed"]) + consumed
                    entry["api_calls"] = int(entry["api_calls"]) + api_calls
                    if quota_int is not None:
                        entry["quota_remaining"] = quota_int
                    raw_bd = usage.get("breakdown")
                    if isinstance(raw_bd, Sequence) and not isinstance(raw_bd, (str, bytes)):
                        bd_map: dict[str, dict[str, Any]] = entry["_breakdown"]
                        for item in raw_bd:
                            if not isinstance(item, Mapping):
                                continue
                            ep = str(item.get("endpoint") or "").strip()
                            if not ep:
                                continue
                            ep_calls = max(0, int(item.get("calls") or 0))
                            ep_consumed = max(0, int(item.get("consumed") or 0))
                            existing_ep = bd_map.get(ep)
                            if existing_ep is None:
                                bd_map[ep] = {
                                    "endpoint": ep,
                                    "calls": ep_calls,
                                    "consumed": ep_consumed,
                                }
                            else:
                                existing_ep["calls"] += ep_calls
                                existing_ep["consumed"] += ep_consumed
            except Exception:
                logger.debug("Ignored datasource usage callback error", exc_info=True)

        def _finalize_turn_usage() -> dict[str, Any] | None:
            with turn_ds_lock:
                ds_list: list[dict[str, Any]] = []
                for entry in turn_ds_map.values():
                    item: dict[str, Any] = {
                        "source": entry["source"],
                        "unit": entry["unit"],
                        "consumed": int(entry["consumed"]),
                        "api_calls": int(entry["api_calls"]),
                    }
                    if "quota_remaining" in entry:
                        item["quota_remaining"] = int(entry["quota_remaining"])
                    bd_map: dict[str, dict[str, Any]] = entry.get("_breakdown") or {}
                    if bd_map:
                        item["breakdown"] = list(bd_map.values())
                    ds_list.append(item)
            if not has_token_metrics and not ds_list:
                return None
            payload: dict[str, Any] = {
                "tokens": dict(turn_tokens),
                "datasources": ds_list,
            }
            if hasattr(active_store, "record_turn_usage"):
                try:
                    active_store.record_turn_usage(
                        turn_id=turn_id,
                        conversation_id=conversation_id,
                        employee_id=employee_id,
                        skill_id=str(skill_spec.get("id") or ""),
                        schedule_id=schedule_id,
                        model_id=model_id,
                        reasoning_effort=reasoning_effort,
                        tokens=turn_tokens,
                        datasources=ds_list,
                    )
                except Exception:
                    logger.warning("Failed to persist turn usage ledger for %s", turn_id, exc_info=True)
            return payload

        def _safe_update_turn(**update_kwargs: Any) -> dict[str, Any] | None:
            try:
                return active_store.update_turn(turn_id, **update_kwargs)
            except Exception:
                if "usage" in update_kwargs:
                    logger.warning(
                        "Failed to persist turn %s with usage; retrying without usage",
                        turn_id,
                        exc_info=True,
                    )
                    fallback_kwargs = {k: v for k, v in update_kwargs.items() if k != "usage"}
                    return active_store.update_turn(turn_id, **fallback_kwargs)
                raise

        effective_ds = (
            datasource_override
            if datasource_override in DATASOURCES_BY_ID
            else active_datasources.resolve_default_datasource_id(employee_id)
        )

        async def _heartbeat() -> None:
            while not heartbeat_stop.is_set():
                try:
                    await asyncio.wait_for(heartbeat_stop.wait(), timeout=heartbeat_interval)
                    return
                except asyncio.TimeoutError:
                    active_store.renew_turn_lease(turn_id, resolved_instance_id, lease_ttl)

        heartbeat_task = asyncio.create_task(_heartbeat())

        async def emit_stage(stage: str, detail: str | None = None) -> None:
            nonlocal last_stage_key
            safe_detail = _sanitize_progress_detail(detail) if detail is not None else None
            async with emit_lock:
                if turn_finished:
                    return
                key = (stage, safe_detail)
                if key == last_stage_key:
                    return
                last_stage_key = key
                payload: dict[str, Any] = {"stage": stage}
                if safe_detail is not None:
                    payload["detail"] = safe_detail
                await _emit(turn_id, "stage", payload)

        async def _drain_progress() -> None:
            if not pending_progress:
                return
            items = list(pending_progress)
            pending_progress.clear()
            for fut in items:
                try:
                    await asyncio.wait_for(asyncio.wrap_future(fut), timeout=0.5)
                except Exception:
                    pass

        def _on_script_progress(stage: str, detail: str) -> None:
            if turn_finished or state.cancel_event.is_set():
                return
            try:
                fut = asyncio.run_coroutine_threadsafe(emit_stage(stage, detail), loop)
                pending_progress.append(fut)
            except RuntimeError:
                pass

        progress_token = (
            _SKILL_PROGRESS_CALLBACK.set(_on_script_progress)
            if _SKILL_PROGRESS_CALLBACK is not None
            else None
        )
        exec_ctx_token = (
            _SKILL_EXECUTION_CONTEXT.set(
                {
                    "employee_id": employee_id,
                    "default_datasource": effective_ds,
                    "on_datasource_usage": _on_datasource_usage,
                    "feishu_webhook": active_notifications.resolve_runtime_feishu_credentials(
                        employee_id
                    ),
                }
            )
            if _SKILL_EXECUTION_CONTEXT is not None
            else None
        )

        try:
            await emit_stage("model", "正在理解需求并规划处理步骤")
            stream_result = agent.arun(
                prompt,
                stream=True,
                stream_events=True,
                user_id=employee_id,
                session_id=conversation_id,
                run_id=turn_id,
                add_history_to_context=True,
            )
            if inspect.isawaitable(stream_result):
                stream_result = await stream_result

            final_fallback_content: str | None = None
            async for ev in stream_result:
                if state.cancel_event.is_set() or await active_bus.is_cancel_requested(turn_id):
                    state.cancel_event.set()
                    break
                ev_type = str(getattr(ev, "event", "") or "")
                ev_metrics = _extract_event_metrics(ev)
                if ev_metrics is not None and (
                    ev_type == "RunCompleted"
                    or ev_metrics["total_tokens"] >= turn_tokens["total_tokens"]
                ):
                    turn_tokens = ev_metrics
                    has_token_metrics = True
                if ev_type == "RunStarted":
                    await emit_stage("model", "正在理解需求并规划处理步骤")
                elif ev_type == "ModelRequestStarted":
                    if completed_tool_calls > 0:
                        await emit_stage("model", "正在结合核查数据整理业务结论")
                    else:
                        await emit_stage("model", "正在理解需求并规划处理步骤")
                elif ev_type == "ReasoningStarted":
                    if completed_tool_calls > 0:
                        await emit_stage("model", "正在结合核查数据整理业务结论")
                    else:
                        await emit_stage("model", "正在分析问题与核查方向")
                elif ev_type == "ToolCallStarted":
                    tool_obj = getattr(ev, "tool", None)
                    tool_name = str(getattr(tool_obj, "tool_name", "") or "")
                    tool_args = getattr(tool_obj, "tool_args", None)
                    stage, detail = _describe_tool_progress(tool_name, tool_args)
                    await emit_stage(stage, detail)
                elif ev_type == "ToolCallCompleted":
                    await _drain_progress()
                    completed_tool_calls += 1
                    await emit_stage("model", "已完成本步核查，正在分析查询结果")
                elif ev_type == "RunContent":
                    chunk = getattr(ev, "content", None)
                    if isinstance(chunk, str) and chunk:
                        answer_chunks.append(chunk)
                        await _emit(turn_id, "delta", {"text": chunk})
                elif ev_type == "RunCompleted":
                    content = getattr(ev, "content", None)
                    if isinstance(content, str) and content:
                        final_fallback_content = content
                elif ev_type == "RunError":
                    logger.warning(
                        "Agent run error on turn %s: %s", turn_id, getattr(ev, "content", "")
                    )
                    await _drain_progress()
                    turn_finished = True
                    turn_usage = _finalize_turn_usage()
                    failed = _safe_update_turn(
                        status="failed",
                        error={
                            "code": "unavailable",
                            "message": "云端技能执行失败，请稍后重试。",
                            "retryable": True,
                        },
                        usage=turn_usage,
                    )
                    if failed is not None:
                        await _emit(turn_id, "terminal", {"turn": failed})
                    _finish_schedule_run("failed", "云端技能执行失败")
                    return

            await _drain_progress()
            turn_finished = True
            turn_usage = _finalize_turn_usage()
            if state.cancel_event.is_set():
                cancelled = _safe_update_turn(
                    status="cancelled",
                    usage=turn_usage,
                )
                if cancelled is not None:
                    await _emit(turn_id, "terminal", {"turn": cancelled})
                _finish_schedule_run("cancelled", "任务已取消")
                return

            full_answer = "".join(answer_chunks)
            if not full_answer and final_fallback_content:
                full_answer = final_fallback_content
                await _emit(turn_id, "delta", {"text": full_answer})

            succeeded = _safe_update_turn(
                status="succeeded",
                answer=full_answer,
                usage=turn_usage,
            )
            if succeeded is not None:
                await _emit(turn_id, "terminal", {"turn": succeeded})
            _finish_schedule_run("succeeded", None)
        except asyncio.CancelledError:
            turn_finished = True
            turn_usage = _finalize_turn_usage()
            cancelled = _safe_update_turn(
                status="cancelled",
                usage=turn_usage,
            )
            if cancelled is not None:
                await _emit(turn_id, "terminal", {"turn": cancelled})
            _finish_schedule_run("cancelled", "任务已取消")
        except Exception:
            turn_finished = True
            logger.exception("Unhandled error during cloud turn %s", turn_id)
            turn_usage = _finalize_turn_usage()
            failed = _safe_update_turn(
                status="failed",
                error={
                    "code": "unavailable",
                    "message": "云端技能执行失败，请稍后重试。",
                    "retryable": True,
                },
                usage=turn_usage,
            )
            if failed is not None:
                await _emit(turn_id, "terminal", {"turn": failed})
            _finish_schedule_run("failed", "云端技能执行失败")
        finally:
            turn_finished = True
            if exec_ctx_token is not None and _SKILL_EXECUTION_CONTEXT is not None:
                _SKILL_EXECUTION_CONTEXT.reset(exec_ctx_token)
            if progress_token is not None and _SKILL_PROGRESS_CALLBACK is not None:
                _SKILL_PROGRESS_CALLBACK.reset(progress_token)
            heartbeat_stop.set()
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task
            active_turns.pop(turn_id, None)

    def _enrich_schedule(schedule: Mapping[str, Any]) -> dict[str, Any]:
        snap = registry.current()
        spec = snap.skills_by_id.get(str(schedule.get("skill_id") or ""))
        enriched = dict(schedule)
        enriched["cron_label"] = describe_cron_zh(str(schedule.get("cron_expr") or ""))
        if spec is not None:
            enriched["skill_name"] = str(spec.get("name") or schedule.get("skill_id"))
        return enriched

    async def _dispatch_schedule_execution(
        schedule: Mapping[str, Any],
        *,
        trigger_type: str,
        identity: EmployeeIdentity | None,
    ) -> dict[str, Any]:
        sched_id = str(schedule["id"])
        owner_emp = str(schedule["employee_id"])
        skill_id = str(schedule["skill_id"])
        snap = registry.current()
        skill_spec = snap.skills_by_id.get(skill_id)
        agent = snap.agents_by_id.get(skill_id)
        if skill_spec is None or agent is None:
            return active_schedules.create_run(
                schedule_id=sched_id,
                employee_id=owner_emp,
                skill_id=skill_id,
                trigger_type=trigger_type,
                conversation_id=None,
                turn_id=None,
                status="failed",
                error_message="目标技能已下架或不可用",
            )

        effective_identity = identity or EmployeeIdentity(
            employee_id=owner_emp,
            display_name=owner_emp,
            auth_source="legacy_static",
        )
        if identity is not None and not active_auth.is_skill_authorized(
            skill_id, skill_spec.get("_access_meta"), identity
        ):
            return active_schedules.create_run(
                schedule_id=sched_id,
                employee_id=owner_emp,
                skill_id=skill_id,
                trigger_type=trigger_type,
                conversation_id=None,
                turn_id=None,
                status="failed",
                error_message="当前账号无该技能使用权限",
            )

        sched_inputs = dict(schedule.get("inputs") or {})
        ds_id = schedule.get("datasource_id")
        schema_props = (skill_spec.get("input_schema") or {}).get("properties") or {}
        if ds_id and "data_source" in schema_props and not sched_inputs.get("data_source"):
            sched_inputs["data_source"] = str(ds_id)
        resolved_model_id, resolved_effort, err_field = resolve_turn_runtime(
            skill_spec, schedule.get("model_id"), schedule.get("reasoning_effort")
        )
        if err_field is not None:
            resolved_model_id, resolved_effort, _ = resolve_turn_runtime(skill_spec, None, None)

        conv = active_store.create_conversation(owner_emp, skill_spec)
        conv_id = str(conv["id"])
        sched_name = str(schedule.get("name") or skill_spec["name"])
        run_title = f"{skill_spec['name']} · [定时] {sched_name[:28]}"
        sched_msg = str(schedule.get("message") or "").strip() or f"按定时任务「{sched_name}」自动执行。"

        resolved_agent = _resolve_run_agent(
            agent,
            model_id=resolved_model_id,
            reasoning_effort=resolved_effort,
            identity=effective_identity,
        )
        fp = hashlib.sha256(
            json.dumps(
                {
                    "schedule_id": sched_id,
                    "trigger": trigger_type,
                    "inputs": sched_inputs,
                    "message": sched_msg,
                    "ts": _utc_now_iso(),
                },
                sort_keys=True,
                ensure_ascii=False,
            ).encode("utf-8")
        ).hexdigest()
        turn = active_store.create_turn(
            employee_id=owner_emp,
            conversation_id=conv_id,
            message=sched_msg,
            inputs=sched_inputs,
            attachments=[],
            egress=skill_spec["egress"],
            idempotency_key=None,
            request_fingerprint=fp,
            model_id=resolved_model_id,
            reasoning_effort=resolved_effort,
            updated_title=run_title,
            owner_instance_id=resolved_instance_id,
            lease_ttl_sec=lease_ttl,
        )
        run_record = active_schedules.create_run(
            schedule_id=sched_id,
            employee_id=owner_emp,
            skill_id=skill_id,
            trigger_type=trigger_type,
            conversation_id=conv_id,
            turn_id=str(turn["id"]),
            status="running",
        )
        state = _ActiveTurnState(agent=resolved_agent)
        active_turns[str(turn["id"])] = state
        prompt = format_agent_prompt(skill_spec, sched_msg, sched_inputs)
        state.task = asyncio.create_task(
            _run_turn(
                str(turn["id"]),
                conv_id,
                skill_spec,
                resolved_agent,
                prompt,
                state,
                employee_id=owner_emp,
                model_id=resolved_model_id,
                reasoning_effort=resolved_effort,
                schedule_id=sched_id,
                schedule_run_id=str(run_record["id"]),
                datasource_override=str(ds_id) if ds_id else None,
            )
        )
        return run_record

    @app.get("/health")
    @app.get("/healthz")
    async def health() -> dict[str, Any]:
        snap = registry.current()
        return {
            "status": "ok",
            "instance_id": resolved_instance_id,
            "instantiated_at": started_at,
            "skill_generation": snap.generation,
            "draining": draining,
        }

    @app.get("/readyz")
    async def readyz() -> Response:
        snap = registry.current()
        payload = {
            "status": "draining" if draining else "ready",
            "draining": draining,
            "active_turns": len(active_turns),
            "skill_generation": snap.generation,
            "instance_id": resolved_instance_id,
        }
        return JSONResponse(payload, status_code=503 if draining else 200)

    @app.post("/internal/reload-skills")
    async def internal_reload_skills(request: Request) -> Response:
        denied = _check_internal_auth(request)
        if denied is not None:
            return denied
        outcome = await registry.areload()
        if not outcome.ok:
            return JSONResponse(
                {
                    "ok": False,
                    "error": outcome.error,
                    "kept_generation": outcome.generation,
                    "instance_id": resolved_instance_id,
                },
                status_code=422,
            )
        broadcast = await active_bus.publish_skill_reload({
            "generation": outcome.generation,
            "checksum": outcome.checksum,
            "skill_count": outcome.skill_count,
            "skills": [dict(item) for item in outcome.skills],
            "trigger_instance_id": resolved_instance_id,
        })
        return JSONResponse(
            {
                **outcome.to_dict(),
                "broadcast": broadcast,
                "instance_id": resolved_instance_id,
            },
            status_code=200,
        )

    @app.post("/internal/drain")
    async def internal_drain(request: Request) -> Response:
        nonlocal draining
        denied = _check_internal_auth(request)
        if denied is not None:
            return denied
        draining = True
        return JSONResponse(
            {
                "draining": True,
                "active_turns": len(active_turns),
                "instance_id": resolved_instance_id,
            },
            status_code=200,
        )

    @app.get("/internal/status")
    async def internal_status(request: Request) -> Response:
        denied = _check_internal_auth(request)
        if denied is not None:
            return denied
        snap = registry.current()
        return JSONResponse(
            {
                "instance_id": resolved_instance_id,
                "draining": draining,
                "active_turns": len(active_turns),
                "skill_generation": snap.generation,
                "skill_count": len(snap.skills_list),
                "skill_checksum": snap.checksum,
                "store_backend": active_store.backend_name,
                "bus_backend": active_bus.backend_name,
                "auth_mode": active_auth.config.mode,
                "instantiated_at": started_at,
            },
            status_code=200,
        )

    @app.get("/v1/auth/config")
    async def get_auth_config() -> Response:
        try:
            payload = await active_auth.get_public_auth_config()
        except AuthError as err:
            return _auth_error_response(err)
        return JSONResponse(payload, status_code=200, headers=_NO_STORE_HEADERS)

    @app.post("/v1/auth/login")
    async def auth_login(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception:
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )
        if not isinstance(body, dict):
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )

        tenant_id = body.get("tenant_id")
        tenant_name = body.get("tenant_name")
        username = body.get("username")
        password = body.get("password")

        if tenant_name is not None and not isinstance(tenant_name, str):
            return _error_response(
                422,
                "invalid_input",
                "租户名称格式无效。",
                field="tenant_name",
                headers=_NO_STORE_HEADERS,
            )
        if username is not None and not isinstance(username, str):
            return _error_response(
                422,
                "invalid_input",
                "ERP 账号格式无效。",
                field="username",
                headers=_NO_STORE_HEADERS,
            )
        if password is not None and not isinstance(password, str):
            return _error_response(
                422,
                "invalid_input",
                "ERP 密码格式无效。",
                field="password",
                headers=_NO_STORE_HEADERS,
            )

        try:
            payload = await active_auth.login_password(
                tenant_id=tenant_id,
                tenant_name=tenant_name,
                username=username or "",
                password=password or "",
            )
        except AuthError as err:
            return _auth_error_response(err)
        return JSONResponse(payload, status_code=200, headers=_NO_STORE_HEADERS)

    @app.post("/v1/auth/sso/exchange")
    async def auth_sso_exchange(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception:
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )
        if not isinstance(body, dict):
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )

        tenant_id = body.get("tenant_id")
        tenant_name = body.get("tenant_name")
        code = body.get("code")
        redirect_uri = body.get("redirect_uri")
        state_val = body.get("state")

        if tenant_name is not None and not isinstance(tenant_name, str):
            return _error_response(
                422,
                "invalid_input",
                "租户名称格式无效。",
                field="tenant_name",
                headers=_NO_STORE_HEADERS,
            )
        if code is not None and not isinstance(code, str):
            return _error_response(
                422,
                "invalid_input",
                "SSO 授权码格式无效。",
                field="code",
                headers=_NO_STORE_HEADERS,
            )
        if redirect_uri is not None and not isinstance(redirect_uri, str):
            return _error_response(
                422,
                "invalid_input",
                "SSO 回调地址格式无效。",
                field="redirect_uri",
                headers=_NO_STORE_HEADERS,
            )
        if state_val is not None and not isinstance(state_val, str):
            return _error_response(
                422,
                "invalid_input",
                "SSO state 参数格式无效。",
                field="state",
                headers=_NO_STORE_HEADERS,
            )

        try:
            payload = await active_auth.exchange_sso_code(
                tenant_id=tenant_id,
                tenant_name=tenant_name,
                code=code or "",
                redirect_uri=redirect_uri or "",
                state=state_val,
            )
        except AuthError as err:
            return _auth_error_response(err)
        return JSONResponse(payload, status_code=200, headers=_NO_STORE_HEADERS)

    @app.post("/v1/auth/refresh")
    async def auth_refresh(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception:
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )
        if not isinstance(body, dict):
            return _error_response(
                422, "invalid_input", "Invalid JSON payload", headers=_NO_STORE_HEADERS
            )

        refresh_token = body.get("refresh_token")
        if refresh_token is not None and not isinstance(refresh_token, str):
            return _error_response(
                422,
                "invalid_input",
                "刷新令牌格式无效。",
                field="refresh_token",
                headers=_NO_STORE_HEADERS,
            )

        try:
            payload = await active_auth.refresh_session(refresh_token or "")
        except AuthError as err:
            return _auth_error_response(err)
        return JSONResponse(payload, status_code=200, headers=_NO_STORE_HEADERS)

    @app.post("/v1/auth/logout")
    async def auth_logout(request: Request) -> Response:
        access_token: str | None = None
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            access_token = auth_header[7:].strip() or None

        refresh_token: str | None = None
        try:
            raw_body = await request.body()
            if raw_body and raw_body.strip():
                parsed = json.loads(raw_body.decode("utf-8"))
                if isinstance(parsed, dict) and isinstance(parsed.get("refresh_token"), str):
                    refresh_token = parsed["refresh_token"].strip() or None
        except Exception:
            refresh_token = None

        try:
            payload = await active_auth.logout(
                access_token=access_token,
                refresh_token=refresh_token,
            )
        except AuthError as err:
            return _auth_error_response(err)
        return JSONResponse(payload, status_code=200, headers=_NO_STORE_HEADERS)

    @app.get("/v1/me")
    async def get_me(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        return JSONResponse(identity.to_me_dict())

    @app.get("/v1/skills")
    async def get_skills(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        snap = registry.current()
        authorized_skills = [
            _public_skill_spec(spec)
            for spec in snap.skills_list
            if active_auth.is_skill_authorized(spec["id"], spec.get("_access_meta"), identity)
        ]
        return JSONResponse({"skills": authorized_skills})

    @app.get("/v1/conversations")
    async def list_conversations(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        cursor_raw = request.query_params.get("cursor")
        limit_raw = request.query_params.get("limit")
        try:
            offset = int(cursor_raw) if cursor_raw else 0
            limit = int(limit_raw) if limit_raw else 20
        except ValueError:
            return _error_response(422, "invalid_input", "Invalid pagination cursor or limit")
        offset = max(0, offset)
        limit = max(1, min(100, limit))
        return JSONResponse(active_store.list_conversations(identity.employee_id, offset, limit))

    @app.post("/v1/conversations")
    async def create_conversation(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        try:
            body = await request.json()
        except Exception:
            body = {}
        skill_id = str(body.get("skill_id", "")).strip() if isinstance(body, dict) else ""
        snap = registry.current()
        skill_spec = snap.skills_by_id.get(skill_id)
        if skill_spec is None:
            return _error_response(404, "not_found", "Skill not found")
        if not active_auth.is_skill_authorized(skill_id, skill_spec.get("_access_meta"), identity):
            return _error_response(403, "forbidden", "暂无该技能使用权限")
        conv = active_store.create_conversation(identity.employee_id, skill_spec)
        return JSONResponse(conv, status_code=201)

    @app.get("/v1/conversations/{conversation_id}")
    async def get_conversation(conversation_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        conv = active_store.get_conversation(identity.employee_id, conversation_id)
        if conv is None:
            return _error_response(404, "not_found", "Conversation not found")
        return JSONResponse(conv)

    @app.post("/v1/conversations/{conversation_id}/turns")
    async def submit_turn(conversation_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        current_employee_id = identity.employee_id
        conv = active_store.get_conversation(current_employee_id, conversation_id)
        if conv is None:
            return _error_response(404, "not_found", "Conversation not found")

        snap = registry.current()
        skill_spec = snap.skills_by_id.get(conv["skill_id"])
        agent = snap.agents_by_id.get(conv["skill_id"])
        if skill_spec is None or agent is None:
            return _error_response(404, "not_found", "Skill not found")
        if not active_auth.is_skill_authorized(
            conv["skill_id"], skill_spec.get("_access_meta"), identity
        ):
            return _error_response(403, "forbidden", "暂无该技能使用权限")

        try:
            body = await request.json()
        except Exception:
            return _error_response(422, "invalid_input", "Invalid JSON payload")
        if not isinstance(body, dict):
            return _error_response(422, "invalid_input", "Invalid JSON payload")

        message = str(body.get("message") or "")
        raw_inputs = body.get("inputs")
        inputs: dict[str, Any] = raw_inputs if isinstance(raw_inputs, dict) else {}
        raw_att_ids = body.get("attachment_ids")
        att_ids = [str(x) for x in raw_att_ids] if isinstance(raw_att_ids, list) else []
        req_model_id = body.get("model_id")
        req_reasoning_effort = body.get("reasoning_effort")

        fingerprint = hashlib.sha256(
            json.dumps(
                {
                    "message": message,
                    "inputs": inputs,
                    "attachment_ids": att_ids,
                    "model_id": req_model_id,
                    "reasoning_effort": req_reasoning_effort,
                },
                sort_keys=True,
                ensure_ascii=False,
            ).encode("utf-8")
        ).hexdigest()

        idem_key = request.headers.get("idempotency-key")
        if idem_key:
            existing = active_store.find_turn_by_idempotency(
                current_employee_id, conversation_id, idem_key
            )
            if existing is not None:
                existing_turn, existing_fp = existing
                if existing_fp == fingerprint:
                    return JSONResponse(existing_turn, status_code=200)
                return _error_response(409, "conflict", "Idempotency key mismatch")

        if draining:
            return _error_response(
                503,
                "unavailable",
                "当前服务节点正在优雅下线，请重试。",
                retryable=True,
                headers={"Retry-After": "2"},
            )

        resolved_model_id, resolved_effort, runtime_error_field = resolve_turn_runtime(
            skill_spec, req_model_id, req_reasoning_effort
        )
        if runtime_error_field is not None:
            return _error_response(
                422,
                "invalid_input",
                "Requested model or reasoning effort is not allowed for this skill",
                field=runtime_error_field,
            )

        is_first_turn = len(conv["turns"]) == 0
        bad_field = validate_inputs(
            skill_spec["input_schema"], inputs, require_mandatory=is_first_turn
        )
        if bad_field is not None:
            return _error_response(422, "invalid_input", "Invalid input field", field=bad_field)

        attachments_meta: list[dict[str, Any]] = []
        if att_ids:
            rule = skill_spec.get("attachments")
            if not rule or len(att_ids) > int(rule.get("max_count", 0)):
                return _error_response(422, "invalid_input", "Attachments not allowed for skill")
            for att_id in att_ids:
                found = active_store.get_artifact(current_employee_id, att_id)
                if found is None:
                    return _error_response(422, "invalid_input", "Attachment not found")
                attachments_meta.append(found[0])

        normalized_inputs: dict[str, str | int | float] = {
            str(k): v
            for k, v in inputs.items()
            if not isinstance(v, bool) and isinstance(v, (str, int, float))
        }

        updated_title: str | None = None
        if is_first_turn:
            snippet = message.strip() or (
                str(next(iter(normalized_inputs.values()))) if normalized_inputs else ""
            )
            if snippet:
                updated_title = f"{skill_spec['name']} · {snippet[:32]}"

        resolved_agent = _resolve_run_agent(
            agent,
            model_id=resolved_model_id,
            reasoning_effort=resolved_effort,
            identity=identity,
        )
        turn = active_store.create_turn(
            employee_id=current_employee_id,
            conversation_id=conversation_id,
            message=message,
            inputs=normalized_inputs,
            attachments=attachments_meta,
            egress=skill_spec["egress"],
            idempotency_key=idem_key,
            request_fingerprint=fingerprint,
            model_id=resolved_model_id,
            reasoning_effort=resolved_effort,
            updated_title=updated_title,
            owner_instance_id=resolved_instance_id,
            lease_ttl_sec=lease_ttl,
        )
        req_ds_raw = body.get("datasource_id") or normalized_inputs.get("data_source")
        turn_ds_override: str | None = None
        if req_ds_raw is not None:
            ds_candidate = str(req_ds_raw).strip().lower()
            if ds_candidate in DATASOURCES_BY_ID:
                turn_ds_override = ds_candidate
        state = _ActiveTurnState(agent=resolved_agent)
        active_turns[turn["id"]] = state
        prompt = format_agent_prompt(skill_spec, message, normalized_inputs)
        state.task = asyncio.create_task(
            _run_turn(
                turn["id"],
                conversation_id,
                skill_spec,
                resolved_agent,
                prompt,
                state,
                employee_id=current_employee_id,
                model_id=resolved_model_id,
                reasoning_effort=resolved_effort,
                datasource_override=turn_ds_override,
            )
        )
        return JSONResponse(turn, status_code=202)

    @app.get("/v1/turns/{turn_id}")
    async def get_turn(turn_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        turn = active_store.get_turn(identity.employee_id, turn_id)
        if turn is None:
            return _error_response(404, "not_found", "Turn not found")
        return JSONResponse({"turn": turn})

    @app.get("/v1/turns/{turn_id}/events")
    async def follow_turn_events(turn_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        current_employee_id = identity.employee_id
        turn = active_store.get_turn(current_employee_id, turn_id)
        if turn is None:
            return _error_response(404, "not_found", "Turn not found")

        last_event_id_raw = request.headers.get("last-event-id")
        after_seq = 0
        if last_event_id_raw is not None and last_event_id_raw.strip() != "":
            try:
                after_seq = int(last_event_id_raw.strip())
                if after_seq < 0:
                    raise ValueError
            except ValueError:
                return _error_response(410, "EVENT_CURSOR_EXPIRED", "Invalid event cursor")

        subscription = active_bus.subscribe_turn(turn_id, after_seq=after_seq)

        async def event_stream():
            last_sent = after_seq
            try:
                for seq, ev_type, data in active_store.list_events_after(turn_id, last_sent):
                    last_sent = seq
                    yield (
                        f"id: {seq}\nevent: {ev_type}\n"
                        f"data: {json.dumps(data, ensure_ascii=False)}\n\n"
                    )
                    if ev_type == "terminal":
                        return

                current = active_store.get_turn(current_employee_id, turn_id)
                if current is not None and current["status"] in TERMINAL_STATUSES:
                    for seq, ev_type, data in active_store.list_events_after(turn_id, last_sent):
                        last_sent = seq
                        yield (
                            f"id: {seq}\nevent: {ev_type}\n"
                            f"data: {json.dumps(data, ensure_ascii=False)}\n\n"
                        )
                        if ev_type == "terminal":
                            return
                    yield (
                        f"event: terminal\n"
                        f"data: {json.dumps({'turn': current}, ensure_ascii=False)}\n\n"
                    )
                    return

                while True:
                    try:
                        seq, ev_type, data = await asyncio.wait_for(
                            subscription.__anext__(), timeout=15.0
                        )
                    except asyncio.TimeoutError:
                        if await request.is_disconnected():
                            return
                        latest = active_store.get_turn(current_employee_id, turn_id)
                        if latest is not None and latest["status"] in TERMINAL_STATUSES:
                            for rseq, rtype, rdata in active_store.list_events_after(
                                turn_id, last_sent
                            ):
                                last_sent = rseq
                                yield (
                                    f"id: {rseq}\nevent: {rtype}\n"
                                    f"data: {json.dumps(rdata, ensure_ascii=False)}\n\n"
                                )
                                if rtype == "terminal":
                                    return
                            yield (
                                f"event: terminal\n"
                                f"data: {json.dumps({'turn': latest}, ensure_ascii=False)}\n\n"
                            )
                            return
                        yield ": keepalive\n\n"
                        continue
                    except StopAsyncIteration:
                        latest = active_store.get_turn(current_employee_id, turn_id)
                        if latest is not None and latest["status"] in TERMINAL_STATUSES:
                            yield (
                                f"event: terminal\n"
                                f"data: {json.dumps({'turn': latest}, ensure_ascii=False)}\n\n"
                            )
                        return
                    if seq <= last_sent:
                        continue
                    last_sent = seq
                    yield (
                        f"id: {seq}\nevent: {ev_type}\n"
                        f"data: {json.dumps(data, ensure_ascii=False)}\n\n"
                    )
                    if ev_type == "terminal":
                        return
            finally:
                aclose = getattr(subscription, "aclose", None)
                if callable(aclose):
                    res = aclose()
                    if inspect.isawaitable(res):
                        await res

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.post("/v1/turns/{turn_id}/cancel")
    async def cancel_turn(turn_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        turn = active_store.get_turn(identity.employee_id, turn_id)
        if turn is None:
            return _error_response(404, "not_found", "Turn not found")
        if turn["status"] in TERMINAL_STATUSES:
            return JSONResponse(turn, status_code=200)

        updated = active_store.update_turn(turn_id, status="cancel_requested")
        await active_bus.publish_cancel(turn_id)

        if turn_id in active_turns:
            await _trigger_local_cancel(turn_id)
            return JSONResponse(updated or turn, status_code=202)

        if active_bus.backend_name == "in_memory":
            cancelled = active_store.update_turn(turn_id, status="cancelled")
            if cancelled is not None:
                await _emit(turn_id, "terminal", {"turn": cancelled})
                return JSONResponse(cancelled, status_code=200)
        return JSONResponse(updated or turn, status_code=202)

    @app.post("/v1/turns/{turn_id}/inputs")
    async def answer_turn_input(turn_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        turn = active_store.get_turn(identity.employee_id, turn_id)
        if turn is None:
            return _error_response(404, "not_found", "Turn not found")
        return _error_response(409, "conflict", "Turn is not awaiting input")

    @app.post("/v1/uploads")
    async def upload_attachment(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        try:
            body = await request.json()
        except Exception:
            return _error_response(422, "invalid_input", "Invalid JSON payload")
        if not isinstance(body, dict):
            return _error_response(422, "invalid_input", "Invalid JSON payload")

        skill_id = str(body.get("skill_id") or "").strip()
        filename = str(body.get("filename") or "").strip()
        mime_type = str(body.get("mime_type") or "application/octet-stream")
        content_b64 = body.get("content_base64")
        snap = registry.current()
        skill_spec = snap.skills_by_id.get(skill_id)
        if skill_spec is None:
            return _error_response(404, "not_found", "Skill not found")
        if not active_auth.is_skill_authorized(skill_id, skill_spec.get("_access_meta"), identity):
            return _error_response(403, "forbidden", "暂无该技能使用权限")
        rule = skill_spec.get("attachments")
        if not rule or not filename or not isinstance(content_b64, str):
            return _error_response(422, "invalid_input", "Attachment rejected by skill rules")
        try:
            raw_bytes = base64.b64decode(content_b64, validate=True)
        except Exception:
            return _error_response(422, "invalid_input", "Invalid base64 payload")
        max_bytes = min(int(rule.get("max_bytes", 0)), MAX_UPLOAD_BYTES)
        if len(raw_bytes) > max_bytes:
            return _error_response(422, "invalid_input", "Attachment exceeds max_bytes")
        meta = active_store.save_artifact(
            employee_id=identity.employee_id,
            filename=filename,
            mime_type=mime_type,
            raw_bytes=raw_bytes,
            egress=skill_spec["egress"],
        )
        return JSONResponse({"artifact": meta}, status_code=201)

    @app.get("/v1/artifacts/{artifact_id}/download")
    async def download_artifact(artifact_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        found = active_store.get_artifact(identity.employee_id, artifact_id)
        if found is None:
            return _error_response(404, "not_found", "Artifact not found")
        meta, mime_type, storage_path = found
        if not storage_path.is_file():
            return _error_response(404, "not_found", "Artifact file missing")
        raw_bytes = storage_path.read_bytes()
        return Response(
            content=raw_bytes,
            status_code=200,
            media_type=mime_type,
            headers={
                "Content-Length": str(len(raw_bytes)),
                "Content-Disposition": f'attachment; filename="{quote(meta["filename"])}"',
            },
        )

    @app.get("/v1/datasources")
    async def list_datasources(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        return JSONResponse(
            active_datasources.list_datasources(identity.employee_id),
            headers=_NO_STORE_HEADERS,
        )

    @app.post("/v1/datasources/{source_id}/check")
    async def check_datasource(source_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        live_param = (request.query_params.get("live_balance") or "true").strip().lower()
        live_balance = live_param not in ("0", "false", "no")
        if source_id not in DATASOURCES_BY_ID:
            return _error_response(404, "not_found", "Data source not found")
        try:
            item = await asyncio.to_thread(
                active_datasources.check_datasource,
                source_id,
                identity.employee_id,
                live_balance=live_balance,
            )
        except ValueError as exc:
            return _error_response(404, "not_found", str(exc))
        return JSONResponse({"datasource": item}, status_code=200, headers=_NO_STORE_HEADERS)

    @app.get("/v1/usage/summary")
    async def get_usage_summary(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        raw_month = (request.query_params.get("month") or "").strip()
        if raw_month and not re.fullmatch(r"\d{4}-\d{2}", raw_month):
            return _error_response(
                422,
                "invalid_input",
                "月份格式无效，应为 YYYY-MM",
                field="month",
                headers=_NO_STORE_HEADERS,
            )
        month_prefix = raw_month or datetime.now(timezone.utc).strftime("%Y-%m")
        summary: dict[str, Any] | None = None
        if hasattr(active_store, "summarize_usage"):
            try:
                summary = active_store.summarize_usage(
                    employee_id=identity.employee_id,
                    month_prefix=month_prefix,
                )
            except Exception:
                logger.warning("summarize_usage raised unexpectedly; returning zeroed summary", exc_info=True)
        if summary is None:
            summary = {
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
        snap = registry.current()
        enriched_skills: list[dict[str, Any]] = []
        for item in summary.get("by_skill", []):
            row = dict(item)
            spec = snap.skills_by_id.get(str(row.get("skill_id") or ""))
            if spec is not None and spec.get("name"):
                row["skill_name"] = str(spec["name"])
            enriched_skills.append(row)
        summary["by_skill"] = enriched_skills
        return JSONResponse(summary, status_code=200, headers=_NO_STORE_HEADERS)

    @app.get("/v1/schedules")
    async def list_schedules(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        skill_id = (request.query_params.get("skill_id") or "").strip() or None
        rows = active_schedules.list_schedules(identity.employee_id, skill_id=skill_id)
        return JSONResponse(
            {"schedules": [_enrich_schedule(r) for r in rows]},
            headers=_NO_STORE_HEADERS,
        )

    @app.post("/v1/schedules")
    async def create_schedule(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        try:
            body = await request.json()
        except Exception:
            return _error_response(422, "invalid_input", "Invalid JSON payload")
        if not isinstance(body, dict):
            return _error_response(422, "invalid_input", "Invalid JSON payload")

        skill_id = str(body.get("skill_id") or "").strip()
        snap = registry.current()
        skill_spec = snap.skills_by_id.get(skill_id)
        if skill_spec is None:
            return _error_response(404, "not_found", "Skill not found")
        if not active_auth.is_skill_authorized(skill_id, skill_spec.get("_access_meta"), identity):
            return _error_response(403, "forbidden", "暂无该技能使用权限")

        name = " ".join(str(body.get("name") or "").split()).strip()
        if not name or len(name) > 80:
            return _error_response(
                422, "invalid_input", "定时任务名称长度须在 1–80 字符之间", field="name"
            )

        raw_cron = str(body.get("cron_expr") or "").strip()
        raw_tz = str(body.get("timezone") or DEFAULT_SCHEDULE_TIMEZONE).strip()
        try:
            cron_expr, tz_name = validate_schedule_spec(
                raw_cron,
                raw_tz,
                min_interval_minutes=sched_min_interval_min,
            )
        except ValueError as exc:
            err_field = "timezone" if "时区" in str(exc) else "cron_expr"
            return _error_response(422, "invalid_input", str(exc), field=err_field)

        raw_inputs = body.get("inputs")
        inputs: dict[str, Any] = raw_inputs if isinstance(raw_inputs, dict) else {}
        bad_field = validate_inputs(skill_spec["input_schema"], inputs, require_mandatory=True)
        if bad_field is not None:
            return _error_response(422, "invalid_input", "定时任务技能参数校验未通过", field=bad_field)

        normalized_inputs: dict[str, str | int | float] = {
            str(k): v
            for k, v in inputs.items()
            if not isinstance(v, bool) and isinstance(v, (str, int, float))
        }
        req_model = body.get("model_id")
        req_effort = body.get("reasoning_effort")
        resolved_model, resolved_effort, runtime_err = resolve_turn_runtime(
            skill_spec, req_model, req_effort
        )
        if runtime_err is not None:
            return _error_response(
                422, "invalid_input", "所选模型或思考深度不被该技能允许", field=runtime_err
            )

        raw_ds = body.get("datasource_id")
        datasource_id: str | None = None
        if raw_ds is not None and str(raw_ds).strip() not in ("", "auto"):
            ds_candidate = str(raw_ds).strip().lower()
            if ds_candidate not in DATASOURCES_BY_ID:
                return _error_response(
                    422, "invalid_input", "不支持的数据源", field="datasource_id"
                )
            datasource_id = ds_candidate

        message = str(body.get("message") or "").strip()[:2000]
        enabled = bool(body.get("enabled", True))

        try:
            created = active_schedules.create_schedule(
                employee_id=identity.employee_id,
                skill_id=skill_id,
                name=name,
                cron_expr=cron_expr,
                timezone_name=tz_name,
                inputs=normalized_inputs,
                message=message,
                model_id=resolved_model,
                reasoning_effort=resolved_effort,
                datasource_id=datasource_id,
                enabled=enabled,
            )
        except DuplicateScheduleNameError as exc:
            return _error_response(409, "conflict", str(exc), field="name")
        return JSONResponse({"schedule": _enrich_schedule(created)}, status_code=201)

    @app.patch("/v1/schedules/{schedule_id}")
    async def update_schedule(schedule_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        existing = active_schedules.get_schedule(identity.employee_id, schedule_id)
        if existing is None:
            return _error_response(404, "not_found", "Schedule not found")

        try:
            body = await request.json()
        except Exception:
            return _error_response(422, "invalid_input", "Invalid JSON payload")
        if not isinstance(body, dict):
            return _error_response(422, "invalid_input", "Invalid JSON payload")

        snap = registry.current()
        skill_spec = snap.skills_by_id.get(str(existing["skill_id"]))
        patch_kwargs: dict[str, Any] = {}

        if "name" in body:
            name = " ".join(str(body.get("name") or "").split()).strip()
            if not name or len(name) > 80:
                return _error_response(422, "invalid_input", "定时任务名称无效", field="name")
            patch_kwargs["name"] = name

        next_cron = str(body.get("cron_expr", existing["cron_expr"])).strip()
        next_tz = str(body.get("timezone", existing["timezone"])).strip()
        if "cron_expr" in body or "timezone" in body:
            try:
                cron_expr, tz_name = validate_schedule_spec(
                    next_cron,
                    next_tz,
                    min_interval_minutes=sched_min_interval_min,
                )
            except ValueError as exc:
                err_field = "timezone" if "时区" in str(exc) else "cron_expr"
                return _error_response(422, "invalid_input", str(exc), field=err_field)
            patch_kwargs["cron_expr"] = cron_expr
            patch_kwargs["timezone_name"] = tz_name

        if "inputs" in body:
            raw_inputs = body.get("inputs")
            if not isinstance(raw_inputs, dict):
                return _error_response(422, "invalid_input", "技能参数格式无效", field="inputs")
            if skill_spec is not None:
                bad_field = validate_inputs(skill_spec["input_schema"], raw_inputs, require_mandatory=True)
                if bad_field is not None:
                    return _error_response(422, "invalid_input", "定时任务参数无效", field=bad_field)
            patch_kwargs["inputs"] = {
                str(k): v
                for k, v in raw_inputs.items()
                if not isinstance(v, bool) and isinstance(v, (str, int, float))
            }

        if "message" in body:
            patch_kwargs["message"] = str(body.get("message") or "").strip()[:2000]

        if "datasource_id" in body:
            raw_ds = body.get("datasource_id")
            if raw_ds is None or str(raw_ds).strip() in ("", "auto"):
                patch_kwargs["datasource_id"] = None
            else:
                ds_candidate = str(raw_ds).strip().lower()
                if ds_candidate not in DATASOURCES_BY_ID:
                    return _error_response(
                        422, "invalid_input", "不支持的数据源", field="datasource_id"
                    )
                patch_kwargs["datasource_id"] = ds_candidate

        if "enabled" in body:
            patch_kwargs["enabled"] = bool(body["enabled"])

        try:
            updated = active_schedules.update_schedule(
                identity.employee_id, schedule_id, **patch_kwargs
            )
        except DuplicateScheduleNameError as exc:
            return _error_response(409, "conflict", str(exc), field="name")
        if updated is None:
            return _error_response(404, "not_found", "Schedule not found")
        return JSONResponse({"schedule": _enrich_schedule(updated)}, status_code=200)

    @app.delete("/v1/schedules/{schedule_id}")
    async def delete_schedule(schedule_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        removed = active_schedules.delete_schedule(identity.employee_id, schedule_id)
        if not removed:
            return _error_response(404, "not_found", "Schedule not found")
        return JSONResponse({"deleted": True, "id": schedule_id}, status_code=200)

    @app.post("/v1/schedules/{schedule_id}/run")
    async def trigger_schedule_now(schedule_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        existing = active_schedules.get_schedule(identity.employee_id, schedule_id)
        if existing is None:
            return _error_response(404, "not_found", "Schedule not found")
        if draining:
            return _error_response(
                503,
                "unavailable",
                "当前服务节点正在优雅下线，请重试。",
                retryable=True,
                headers={"Retry-After": "2"},
            )
        run_record = await _dispatch_schedule_execution(
            existing, trigger_type="manual", identity=identity
        )
        return JSONResponse({"run": run_record}, status_code=202)

    @app.get("/v1/schedules/{schedule_id}/runs")
    async def list_schedule_runs(schedule_id: str, request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        existing = active_schedules.get_schedule(identity.employee_id, schedule_id)
        if existing is None:
            return _error_response(404, "not_found", "Schedule not found")
        limit_raw = request.query_params.get("limit")
        try:
            limit = int(limit_raw) if limit_raw else 20
        except ValueError:
            return _error_response(422, "invalid_input", "Invalid limit")
        runs = active_schedules.list_runs(identity.employee_id, schedule_id, limit=limit)
        return JSONResponse({"runs": runs}, headers=_NO_STORE_HEADERS)

    @app.get("/v1/notifications/feishu")
    async def get_feishu_notification(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        status_obj = active_notifications.get_feishu_status(identity.employee_id)
        return JSONResponse({"feishu": status_obj}, status_code=200, headers=_NO_STORE_HEADERS)

    @app.put("/v1/notifications/feishu")
    async def save_feishu_notification(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        try:
            body = await request.json()
        except Exception:
            return _error_response(400, "invalid_input", "Invalid JSON body", headers=_NO_STORE_HEADERS)
        if not isinstance(body, dict):
            return _error_response(400, "invalid_input", "Request body must be an object", headers=_NO_STORE_HEADERS)
        try:
            saved = active_notifications.save_feishu_config(
                identity.employee_id,
                name=body.get("name"),
                enabled=body.get("enabled"),
                webhook_url=body.get("webhook_url"),
                webhook_secret=body.get("webhook_secret"),
            )
        except NotificationInputError as exc:
            return _error_response(
                422,
                "invalid_input",
                exc.message,
                field=exc.field,
                headers=_NO_STORE_HEADERS,
            )
        return JSONResponse({"feishu": saved}, status_code=200, headers=_NO_STORE_HEADERS)

    @app.delete("/v1/notifications/feishu")
    async def delete_feishu_notification(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        cleared = active_notifications.delete_feishu_config(identity.employee_id)
        return JSONResponse({"feishu": cleared}, status_code=200, headers=_NO_STORE_HEADERS)

    @app.post("/v1/notifications/feishu/test")
    async def test_feishu_notification(request: Request) -> Response:
        identity, denied = await _authenticate(request)
        if denied is not None or identity is None:
            return denied or _error_response(401, "unauthenticated", "Missing bearer token")
        label = (identity.display_name or identity.employee_id).strip()
        try:
            tested = await asyncio.to_thread(
                active_notifications.test_feishu_config,
                identity.employee_id,
                employee_label=label,
            )
        except NotificationInputError as exc:
            return _error_response(
                422,
                "invalid_input",
                exc.message,
                field=exc.field,
                headers=_NO_STORE_HEADERS,
            )
        except FeishuDeliveryError as exc:
            return _error_response(
                502,
                "unavailable",
                str(exc),
                retryable=True,
                headers=_NO_STORE_HEADERS,
            )
        return JSONResponse({"feishu": tested}, status_code=200, headers=_NO_STORE_HEADERS)

    @app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def catch_all_not_found(full_path: str) -> Response:
        return _error_response(404, "not_found", "Not found")

    return app
