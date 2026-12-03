"""Shared AgentOS runtime configuration, database handle, default model, and Registry.

Loads configuration from ``AGENT_OS_CONFIG`` / ``AGENTOS_CONFIG_PATH`` or
``../config/prod.json`` (falling back to ``../config/mvp.json``). Never embeds
credentials in source code; PostgreSQL engines are registered live so serialized
component configs never contain database passwords.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from agno.db.postgres import PostgresDb
from agno.db.sqlite import SqliteDb
from agno.models.openai import OpenAIResponses
from agno.registry import Registry
from sqlalchemy import create_engine

ROOT = Path(__file__).resolve().parent
SERVICE_ROOT = ROOT.parent


def resolve_config_path() -> Path:
    """Resolve the active JSON configuration file path from env or default locations."""
    for env_key in ("AGENT_OS_CONFIG", "AGENTOS_CONFIG_PATH"):
        raw = (os.environ.get(env_key) or "").strip()
        if raw:
            return Path(raw)
    prod_path = SERVICE_ROOT / "config" / "prod.json"
    if prod_path.is_file():
        return prod_path
    return SERVICE_ROOT / "config" / "mvp.json"


CONFIG_PATH = resolve_config_path()
CONFIG: dict[str, Any] = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))

_data_dir_raw = (os.environ.get("AGENT_OS_DATA_DIR") or str(CONFIG.get("data_dir") or "")).strip()
DATA = Path(_data_dir_raw) if _data_dir_raw else (SERVICE_ROOT / "data")
DATA.mkdir(parents=True, exist_ok=True)

_database_url = (
    os.environ.get("DATABASE_URL") or str(CONFIG.get("database_url") or "")
).strip()
_agno_db_schema = (
    os.environ.get("AGNO_DB_SCHEMA") or str(CONFIG.get("agno_db_schema") or "agentos")
).strip()

if _database_url:
    # Register the live SQLAlchemy engine so serialized configs contain no DB password.
    db: PostgresDb | SqliteDb = PostgresDb(
        id="company-agentos-db",
        db_engine=create_engine(_database_url, pool_pre_ping=True),
        db_schema=_agno_db_schema,
        create_schema=False,
    )
else:
    db = SqliteDb(id="company-agentos-db", db_file=str(DATA / "agentos.db"))

_default_model_id = str(CONFIG.get("default_model") or CONFIG.get("model") or "glm-5.3")
model = OpenAIResponses(
    id=_default_model_id,
    base_url=str(CONFIG.get("base_url") or ""),
    api_key=str(CONFIG.get("api_key") or ""),
    default_headers=dict(CONFIG.get("headers") or {}),
    store=False,
    use_previous_response_id=False,
    timeout=int(CONFIG.get("model_timeout_sec", 180)),
    max_retries=0,
)

registry = Registry(name="公司 AgentOS 服务端资源", models=[model], dbs=[db])
