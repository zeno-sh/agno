"""Administrative AgentOS, reachable only through the operator's SSH tunnel."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from agno.db.in_memory import InMemoryDb
from agno.os import AgentOS
from common import CONFIG, db, registry
from script_agents import model_pool, script_agents
from skill_loader import PUBLISHED_SKILLS_ROOT, load_published_skills


def _parse_bool(raw: Any, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


_published_root_raw = (os.environ.get("PUBLISHED_SKILLS_ROOT") or "").strip()
_published_root = Path(_published_root_raw) if _published_root_raw else PUBLISHED_SKILLS_ROOT
_published_agents, _ = load_published_skills(
    published_root=_published_root,
    model_pool=model_pool,
    db=db,
    config=CONFIG,
)

_include_builtin = _parse_bool(
    os.environ.get("ENABLE_BUILTIN_PILOT_SKILLS"),
    default=not bool(_published_agents),
)
_admin_agents: list[Any] = list(_published_agents)
if _include_builtin:
    # Keep the administration Registry while preventing built-in demo script Agents
    # from inheriting the default PostgreSQL database.
    script_db = InMemoryDb()
    for agent in script_agents:
        agent.db = script_db
        _admin_agents.append(agent)

_admin_id = (os.environ.get("AGENT_OS_ADMIN_ID") or "company-agentos-prod").strip()
_admin_name = (os.environ.get("AGENT_OS_ADMIN_NAME") or "公司 AgentOS 控制台").strip()

agent_os = AgentOS(
    id=_admin_id,
    name=_admin_name,
    agents=_admin_agents,
    db=db,
    registry=registry,
    auto_provision_dbs=False,
    tracing=False,
    telemetry=False,
)
app = agent_os.get_app()
