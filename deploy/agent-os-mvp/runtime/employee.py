"""Authenticated employee gateway exposing /v1 cloud-session routes, probes, and /internal/*.

Internal AgentOS endpoints (/agents, /sessions, docs, WebSocket) are not exposed
on the employee listener. Supports zero-downtime skill catalog hot reload,
PostgreSQL shared persistence (with SQLite WAL fallback for local dev), Redis
Streams cross-replica event bus / distributed cancellation, and graceful drain.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from common import CONFIG, DATA, db
from script_agents import model_pool, skill_agents
from skill_loader import PUBLISHED_SKILLS_ROOT, load_published_skills
from v1_gateway import create_v1_app

logger = logging.getLogger(__name__)


def _resolve_published_root() -> Path:
    override = (os.environ.get("PUBLISHED_SKILLS_ROOT") or "").strip()
    return Path(override) if override else PUBLISHED_SKILLS_ROOT


def _resolve_live_config() -> dict[str, Any]:
    """Re-read runtime config file on skill hot reload so new secrets/policies apply live."""
    config_path_raw = (
        os.environ.get("AGENT_OS_CONFIG") or os.environ.get("AGENTOS_CONFIG_PATH") or ""
    ).strip()
    if config_path_raw:
        candidate = Path(config_path_raw)
    else:
        prod_candidate = Path(__file__).resolve().parent.parent / "config" / "prod.json"
        mvp_candidate = Path(__file__).resolve().parent.parent / "config" / "mvp.json"
        candidate = prod_candidate if prod_candidate.is_file() else mvp_candidate
    if candidate.is_file():
        try:
            loaded = json.loads(candidate.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                return loaded
        except Exception:
            logger.warning("Failed to re-read %s during skill reload; using boot CONFIG", candidate)
    return dict(CONFIG)


def _config_or_env(env_key: str, cfg_key: str, default: Any = None) -> Any:
    env_val = os.environ.get(env_key)
    if env_val is not None and env_val.strip() != "":
        return env_val.strip()
    cfg_val = CONFIG.get(cfg_key)
    if cfg_val is not None and str(cfg_val).strip() != "":
        return cfg_val
    return default


def _parse_bool(raw: Any, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


ENABLE_BUILTIN_PILOT_SKILLS = _parse_bool(
    _config_or_env("ENABLE_BUILTIN_PILOT_SKILLS", "enable_builtin_pilot_skills", False),
    False,
)
ACTIVE_BUILTIN_AGENTS = list(skill_agents) if ENABLE_BUILTIN_PILOT_SKILLS else []
RESERVED_SKILL_IDS = {str(getattr(a, "id", "")) for a in ACTIVE_BUILTIN_AGENTS}


def _load_published_skills_snapshot() -> tuple[list[Any], dict[str, dict[str, Any]]]:
    return load_published_skills(
        published_root=_resolve_published_root(),
        model_pool=model_pool,
        db=db,
        config=_resolve_live_config(),
        reserved_ids=RESERVED_SKILL_IDS,
    )


# Populate module-level exports for backward compatibility with publish smoke checks.
published_agents, published_metadata = _load_published_skills_snapshot()

if _parse_bool(os.environ.get("AGENTOS_SMOKE_ONLY"), False):
    app = None  # Pure read-only smoke validation: skip DB/bus/FastAPI boot side effects.
else:
    _resolved_display_name = str(
        _config_or_env(
            "EMPLOYEE_DISPLAY_NAME",
            "employee_display_name",
            _config_or_env("EMPLOYEE_DISPLAY_NAME", "display_name", "Jax"),
        )
    )
    _resolved_employee_token = str(
        _config_or_env("EMPLOYEE_TOKEN", "employee_token", "") or ""
    )
    _raw_auth_config = CONFIG.get("auth")
    app = create_v1_app(
        agents=ACTIVE_BUILTIN_AGENTS,
        employee_token=_resolved_employee_token,
        data_dir=DATA,
        employee_id=str(_config_or_env("EMPLOYEE_ID", "employee_id", "mvp-jax")),
        display_name=_resolved_display_name,
        auth_config=_raw_auth_config if isinstance(_raw_auth_config, dict) else None,
        platform_models=model_pool.catalog(),
        skill_loader=_load_published_skills_snapshot,
        store_url=_config_or_env("V1_STORE_URL", "v1_store_url"),
        store_schema=str(_config_or_env("V1_STORE_SCHEMA", "v1_store_schema", "company_v1")),
        store_auto_migrate=_parse_bool(
            _config_or_env("V1_STORE_AUTO_MIGRATE", "v1_store_auto_migrate", False)
        ),
        redis_url=_config_or_env("V1_REDIS_URL", "redis_url"),
        instance_id=_config_or_env("INSTANCE_ID", "instance_id"),
        internal_admin_token=_config_or_env("INTERNAL_ADMIN_TOKEN", "internal_admin_token"),
        graceful_drain_timeout_sec=float(
            _config_or_env("GRACEFUL_DRAIN_TIMEOUT_SEC", "graceful_drain_timeout_sec", 90.0)
        ),
        turn_lease_ttl_sec=int(
            _config_or_env("TURN_LEASE_TTL_SEC", "turn_lease_ttl_sec", 60)
        ),
        datasource_config_provider=_resolve_live_config,
        schedule_db=db,
    )
