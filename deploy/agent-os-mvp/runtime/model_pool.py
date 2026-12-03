"""Reusable Agno 3.1 platform model pool and Registry helper.

Pre-instantiates reusable ``OpenAIResponses`` model objects at startup for each
approved ``(model_id, reasoning_effort)`` pair so ``AgentFactory`` callables
never recreate HTTP clients on the request hot path.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Sequence

from agno.models.openai import OpenAIResponses

ReasoningEffort = Literal["low", "high", "max"]
VALID_REASONING_EFFORTS: tuple[ReasoningEffort, ...] = ("low", "high", "max")

DEFAULT_PLATFORM_MODELS: tuple[dict[str, Any], ...] = (
    {
        "id": "glm-5.4",
        "label": "glm-5.4",
        "reasoning_efforts": list(VALID_REASONING_EFFORTS),
    },
    {
        "id": "glm-5.3",
        "label": "glm-5.3",
        "reasoning_efforts": list(VALID_REASONING_EFFORTS),
    },
    {
        "id": "glm-5.3-flash",
        "label": "glm-5.3-flash",
        "reasoning_efforts": list(VALID_REASONING_EFFORTS),
    },
    {
        "id": "glm-5.3-flashx",
        "label": "glm-5.3-flashx",
        "reasoning_efforts": list(VALID_REASONING_EFFORTS),
    },
)


@dataclass(frozen=True)
class ModelSpec:
    """Platform-approved model descriptor exposed to skill policies and /v1/skills."""

    id: str
    label: str
    reasoning_efforts: tuple[ReasoningEffort, ...]

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "label": self.label,
            "reasoning_efforts": list(self.reasoning_efforts),
        }


def _normalize_efforts(raw: Any) -> tuple[ReasoningEffort, ...]:
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return VALID_REASONING_EFFORTS
    seen: list[ReasoningEffort] = []
    for item in raw:
        if item in VALID_REASONING_EFFORTS and item not in seen:
            seen.append(item)
    return tuple(seen) if seen else VALID_REASONING_EFFORTS


class ModelPool:
    """Pre-built reusable Agno model pool indexed by ``(model_id, reasoning_effort)``."""

    def __init__(
        self,
        *,
        specs: Sequence[ModelSpec],
        default_model_id: str,
        default_effort: ReasoningEffort,
        instances: dict[tuple[str, ReasoningEffort], OpenAIResponses],
        base_instances: dict[str, OpenAIResponses],
    ) -> None:
        self.specs: tuple[ModelSpec, ...] = tuple(specs)
        self.specs_by_id: dict[str, ModelSpec] = {spec.id: spec for spec in self.specs}
        self.default_model_id = default_model_id
        self.default_effort = default_effort
        self._instances = instances
        self._base_instances = base_instances

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> "ModelPool":
        """Build a reusable model pool from ``config/mvp.json`` (backward-compatible)."""
        raw_models = config.get("models")
        if not isinstance(raw_models, list) or not raw_models:
            raw_models = list(DEFAULT_PLATFORM_MODELS)
            configured_default = str(config.get("default_model") or config.get("model") or "glm-5.3")
            if all(str(item.get("id")) != configured_default for item in raw_models):
                raw_models.insert(
                    0,
                    {
                        "id": configured_default,
                        "label": configured_default,
                        "reasoning_efforts": list(VALID_REASONING_EFFORTS),
                    },
                )

        default_model_id = str(
            config.get("default_model") or config.get("model") or raw_models[0]["id"]
        )
        raw_default_effort = config.get("default_reasoning_effort", "low")
        default_effort: ReasoningEffort = (
            raw_default_effort if raw_default_effort in VALID_REASONING_EFFORTS else "low"
        )

        specs: list[ModelSpec] = []
        instances: dict[tuple[str, ReasoningEffort], OpenAIResponses] = {}
        base_instances: dict[str, OpenAIResponses] = {}

        shared_base_url = config.get("base_url")
        shared_api_key = config.get("api_key")
        shared_headers = config.get("headers") or {}

        for raw in raw_models:
            if not isinstance(raw, dict) or not raw.get("id"):
                continue
            model_id = str(raw["id"]).strip()
            label = str(raw.get("label") or model_id).strip()
            efforts = _normalize_efforts(raw.get("reasoning_efforts"))
            spec = ModelSpec(id=model_id, label=label, reasoning_efforts=efforts)
            specs.append(spec)

            base_url = raw.get("base_url") or shared_base_url
            api_key = raw.get("api_key") or shared_api_key
            headers = raw.get("headers") or shared_headers
            timeout = float(raw.get("timeout", 180))

            for effort in efforts:
                model_obj = OpenAIResponses(
                    id=model_id,
                    base_url=base_url,
                    api_key=api_key,
                    default_headers=headers,
                    reasoning_effort=effort,
                    store=False,
                    use_previous_response_id=False,
                    timeout=timeout,
                    max_retries=0,
                )
                instances[(model_id, effort)] = model_obj

            base_effort = default_effort if default_effort in efforts else efforts[0]
            base_instances[model_id] = instances[(model_id, base_effort)]

        if default_model_id not in base_instances and specs:
            default_model_id = specs[0].id

        return cls(
            specs=specs,
            default_model_id=default_model_id,
            default_effort=default_effort,
            instances=instances,
            base_instances=base_instances,
        )

    def base_models(self) -> list[OpenAIResponses]:
        """Return one canonical model instance per model ID for Agno ``Registry``."""
        return [self._base_instances[spec.id] for spec in self.specs if spec.id in self._base_instances]

    def catalog(self) -> list[dict[str, Any]]:
        """Return public model metadata list for /v1/skills projection."""
        return [spec.to_public_dict() for spec in self.specs]

    def get(self, model_id: str, reasoning_effort: ReasoningEffort) -> OpenAIResponses:
        """Return the pre-instantiated reusable model for ``(model_id, reasoning_effort)``."""
        key = (model_id, reasoning_effort)
        if key in self._instances:
            return self._instances[key]
        if model_id in self._base_instances:
            return self._base_instances[model_id]
        raise ValueError(f"Unsupported platform model: {model_id}")

    def fallbacks(
        self, fallback_ids: Sequence[str], reasoning_effort: ReasoningEffort
    ) -> list[OpenAIResponses]:
        """Resolve approved fallback models for Agno ``fallback_models``."""
        resolved: list[OpenAIResponses] = []
        for fid in fallback_ids:
            if fid in self.specs_by_id:
                resolved.append(self.get(fid, reasoning_effort))
        return resolved

    def resolve_agent_runtime_policy(
        self,
        agent_id: str,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Resolve Agent-level model/reasoning/limit policy owned by the Agno server.

        Skills never declare model or reasoning configuration. All model selection,
        reasoning tiers, fallback chains, and tool-call ceilings are governed here
        via platform defaults plus optional per-agent overrides in server config.
        """
        cfg = config if isinstance(config, dict) else {}
        default_fallbacks = [
            fid for fid in ("glm-5.3-flash",) if fid in self.specs_by_id and fid != self.default_model_id
        ]
        policy: dict[str, Any] = {
            "model": {
                "mode": "platform_all",
                "default": self.default_model_id,
                "allowed": [spec.id for spec in self.specs],
                "fallbacks": default_fallbacks,
            },
            "reasoning": {
                "mode": "selectable",
                "default": self.default_effort,
                "allowed": list(VALID_REASONING_EFFORTS),
                "expose": False,
            },
            "tool_call_limit": 6,
        }

        def _merge(override: Any) -> None:
            if not isinstance(override, dict):
                return
            if isinstance(override.get("model"), dict):
                merged_model = dict(policy["model"])
                merged_model.update(override["model"])
                policy["model"] = merged_model
            if isinstance(override.get("reasoning"), dict):
                merged_reasoning = dict(policy["reasoning"])
                merged_reasoning.update(override["reasoning"])
                policy["reasoning"] = merged_reasoning
            if isinstance(override.get("tool_call_limit"), int) and override["tool_call_limit"] >= 1:
                policy["tool_call_limit"] = override["tool_call_limit"]

        _merge(cfg.get("default_agent_runtime"))
        agent_policies = cfg.get("agent_policies")
        if isinstance(agent_policies, dict):
            _merge(agent_policies.get(agent_id))
        return policy
