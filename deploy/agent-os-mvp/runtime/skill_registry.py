"""Immutable double-buffered skill catalog registry with atomic hot reload.

Maintains a lock-free readable ``SkillCatalogSnapshot`` protected by frozen
dataclasses and ``MappingProxyType``. Reloads execute under a mutex, validate
and project the full candidate catalog before swapping the snapshot pointer,
and leave the active snapshot intact if loading or validation fails.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from types import MappingProxyType
from typing import Any, Callable, Mapping, Sequence

logger = logging.getLogger(__name__)

SkillLoaderFn = Callable[[], tuple[Sequence[Any], dict[str, dict[str, Any]] | None]]
SkillSpecProjector = Callable[[Any, dict[str, dict[str, Any]] | None], dict[str, Any]]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _compute_catalog_checksum(skills_list: Sequence[Mapping[str, Any]]) -> str:
    """Compute a deterministic SHA-256 digest over canonical sorted skill metadata."""
    canonical = [
        {
            "id": spec.get("id"),
            "version": spec.get("version"),
            "description": spec.get("description"),
            "category": spec.get("category"),
            "egress": spec.get("egress"),
            "input_schema": spec.get("input_schema"),
            "runtime": spec.get("runtime"),
        }
        for spec in sorted(skills_list, key=lambda item: str(item.get("id", "")))
    ]
    serialized = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(serialized).hexdigest()


def _summarize_skills(skills_list: Sequence[Mapping[str, Any]]) -> tuple[dict[str, str], ...]:
    return tuple(
        {
            "id": str(spec.get("id", "")),
            "version": str(spec.get("version", "")),
            "name": str(spec.get("name", spec.get("id", ""))),
        }
        for spec in skills_list
    )


@dataclass(frozen=True)
class SkillCatalogSnapshot:
    """Immutable point-in-time snapshot of active skill agents and projected specs."""

    generation: int
    loaded_at: str
    checksum: str
    agents_by_id: Mapping[str, Any]
    skills_by_id: Mapping[str, dict[str, Any]]
    skills_list: tuple[dict[str, Any], ...]

    def __post_init__(self) -> None:
        if not isinstance(self.agents_by_id, MappingProxyType):
            object.__setattr__(self, "agents_by_id", MappingProxyType(dict(self.agents_by_id)))
        if not isinstance(self.skills_by_id, MappingProxyType):
            object.__setattr__(self, "skills_by_id", MappingProxyType(dict(self.skills_by_id)))
        if not isinstance(self.skills_list, tuple):
            object.__setattr__(self, "skills_list", tuple(self.skills_list))


@dataclass(frozen=True)
class ReloadOutcome:
    """Structured result returned by ``HotReloadSkillRegistry.reload()``."""

    ok: bool
    generation: int
    previous_generation: int
    loaded_at: str
    checksum: str
    skill_count: int
    skills: tuple[dict[str, str], ...]
    changed: bool
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize outcome to a JSON-compatible dictionary."""
        return {
            "ok": self.ok,
            "generation": self.generation,
            "previous_generation": self.previous_generation,
            "loaded_at": self.loaded_at,
            "checksum": self.checksum,
            "skill_count": self.skill_count,
            "skills": [dict(item) for item in self.skills],
            "changed": self.changed,
            "error": self.error,
        }


class HotReloadSkillRegistry:
    """Thread- and coroutine-safe double-buffered skill catalog registry.

    Reads via ``current()`` are lock-free and always observe a consistent,
    immutable snapshot. ``reload()`` serializes candidate builds under a
    ``threading.Lock`` and atomically swaps ``_snapshot`` only after the full
    catalog passes validation and spec projection.
    """

    def __init__(
        self,
        static_agents: Sequence[Any],
        loader_fn: SkillLoaderFn,
        spec_projector: SkillSpecProjector,
    ) -> None:
        self._static_agents: tuple[Any, ...] = tuple(static_agents)
        self._loader_fn = loader_fn
        self._spec_projector = spec_projector
        self._reload_lock = threading.Lock()
        self._snapshot: SkillCatalogSnapshot = self._build_snapshot(generation=1)

    def _build_snapshot(self, *, generation: int) -> SkillCatalogSnapshot:
        loaded = self._loader_fn()
        if not isinstance(loaded, tuple) or len(loaded) != 2:
            raise ValueError("loader_fn must return a (agents, metadata) 2-tuple")
        dynamic_agents, raw_metadata = loaded
        if raw_metadata is not None and not isinstance(raw_metadata, Mapping):
            raise ValueError("loader_fn metadata must be a mapping or None")
        extra_metadata: dict[str, dict[str, Any]] | None = (
            dict(raw_metadata) if raw_metadata is not None else None
        )

        all_agents = [*self._static_agents, *list(dynamic_agents)]
        agents_by_id: dict[str, Any] = {}
        skills_by_id: dict[str, dict[str, Any]] = {}
        skills_list: list[dict[str, Any]] = []

        for agent in all_agents:
            projected = self._spec_projector(agent, extra_metadata)
            if not isinstance(projected, dict):
                raise ValueError(
                    f"spec_projector must return a dict, got {type(projected).__name__}"
                )
            skill_id = str(projected.get("id") or "").strip()
            if not skill_id:
                raise ValueError("Projected skill spec must include a non-empty 'id'")
            if skill_id in agents_by_id:
                raise ValueError(f"Duplicate skill id detected during catalog build: {skill_id}")

            spec_copy = copy.deepcopy(projected)
            spec_copy["id"] = skill_id
            agents_by_id[skill_id] = agent
            skills_by_id[skill_id] = spec_copy
            skills_list.append(spec_copy)

        checksum = _compute_catalog_checksum(skills_list)
        return SkillCatalogSnapshot(
            generation=generation,
            loaded_at=_utc_now_iso(),
            checksum=checksum,
            agents_by_id=MappingProxyType(agents_by_id),
            skills_by_id=MappingProxyType(skills_by_id),
            skills_list=tuple(skills_list),
        )

    def current(self) -> SkillCatalogSnapshot:
        """Return the active immutable catalog snapshot without locking."""
        return self._snapshot

    def reload(self) -> ReloadOutcome:
        """Rebuild the skill catalog and atomically promote it if valid."""
        with self._reload_lock:
            previous = self._snapshot
            next_generation = previous.generation + 1
            try:
                candidate = self._build_snapshot(generation=next_generation)
            except Exception as exc:
                logger.exception(
                    "Skill catalog reload failed; preserving generation %d",
                    previous.generation,
                )
                return ReloadOutcome(
                    ok=False,
                    generation=previous.generation,
                    previous_generation=previous.generation,
                    loaded_at=previous.loaded_at,
                    checksum=previous.checksum,
                    skill_count=len(previous.skills_list),
                    skills=_summarize_skills(previous.skills_list),
                    changed=False,
                    error=str(exc),
                )

            changed = candidate.checksum != previous.checksum
            self._snapshot = candidate
            return ReloadOutcome(
                ok=True,
                generation=candidate.generation,
                previous_generation=previous.generation,
                loaded_at=candidate.loaded_at,
                checksum=candidate.checksum,
                skill_count=len(candidate.skills_list),
                skills=_summarize_skills(candidate.skills_list),
                changed=changed,
                error=None,
            )

    async def areload(self) -> ReloadOutcome:
        """Async variant of ``reload()`` running filesystem/loader work off-loop."""
        return await asyncio.to_thread(self.reload)

    def get_skill(self, skill_id: str) -> dict[str, Any] | None:
        """Return a defensive copy of the projected skill spec from the active snapshot."""
        spec = self.current().skills_by_id.get(skill_id)
        return copy.deepcopy(spec) if spec is not None else None

    def get_agent(self, skill_id: str) -> Any | None:
        """Return the active Agent or AgentFactory for ``skill_id``."""
        return self.current().agents_by_id.get(skill_id)

    def list_skills(self) -> list[dict[str, Any]]:
        """Return defensive copies of all projected skill specs from the active snapshot."""
        return [copy.deepcopy(spec) for spec in self.current().skills_list]
