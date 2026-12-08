"""Agno-native schedule adapter for company /v1 recurring skill execution.

Reuses Agno's built-in ``agno.scheduler`` primitives directly:
- ``agno.scheduler.cron`` (croniter + pytz) for 5-field Cron validation & next-run math
- ``agno.scheduler.manager.ScheduleManager`` for CRUD on ``agno_schedules`` / ``agno_schedule_runs``
- ``agno.scheduler.poller.SchedulePoller`` + ``PostgresDb.claim_due_schedule`` for
  multi-replica distributed locking (``FOR UPDATE SKIP LOCKED``) and polling

Only a thin ``V1SkillScheduleExecutor`` bridges due triggers into the local ``/v1``
cloud-session pipeline (``company_v1.conversations`` / ``turns``) instead of calling
disabled AgentOS ``/agents/*/runs`` HTTP endpoints.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Mapping

from agno.db.schemas.scheduler import Schedule, ScheduleRun
from agno.scheduler.cron import (
    compute_next_run,
    next_run_for,
    validate_cron_expr,
    validate_timezone,
)
from agno.scheduler.manager import ScheduleManager
from agno.scheduler.poller import SchedulePoller
from agno.scheduler.run_id import new_schedule_run_id

logger = logging.getLogger(__name__)

DEFAULT_SCHEDULE_TIMEZONE = "Asia/Shanghai"
DEFAULT_MIN_INTERVAL_MINUTES = 15

_STATUS_AGNO_TO_V1 = {
    "completed": "succeeded",
    "succeeded": "succeeded",
    "running": "running",
    "failed": "failed",
    "cancelled": "cancelled",
}

_STATUS_V1_TO_AGNO = {
    "succeeded": "completed",
    "completed": "completed",
    "running": "running",
    "failed": "failed",
    "cancelled": "cancelled",
}

_UNSET: Any = object()


class DuplicateScheduleNameError(ValueError):
    """Raised when an employee already owns a schedule with the same name."""


def epoch_to_iso(epoch: int | float | None) -> str | None:
    """Convert Unix epoch seconds from Agno tables to定长 UTC ISO-8601 strings."""
    if epoch is None:
        return None
    dt = datetime.fromtimestamp(float(epoch), tz=timezone.utc)
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def validate_schedule_spec(
    cron_expr: str,
    tz_name: str = DEFAULT_SCHEDULE_TIMEZONE,
    *,
    min_interval_minutes: int = DEFAULT_MIN_INTERVAL_MINUTES,
) -> tuple[str, str]:
    """Validate a 5-field cron expression, timezone, and minimum interval using Agno's cron engine."""
    cleaned = " ".join(str(cron_expr or "").split()).strip()
    if len(cleaned.split(" ")) != 5 or not validate_cron_expr(cleaned):
        raise ValueError("Cron 表达式无效，须为标准 5 段格式（分 时 日 月 周），例如 30 8 * * *")

    resolved_tz = str(tz_name or "").strip() or DEFAULT_SCHEDULE_TIMEZONE
    if not validate_timezone(resolved_tz):
        raise ValueError(f"不支持的时区：{resolved_tz}")

    if min_interval_minutes > 1:
        first_epoch = compute_next_run(cleaned, resolved_tz)
        second_epoch = compute_next_run(cleaned, resolved_tz, after_epoch=first_epoch)
        gap_minutes = (second_epoch - first_epoch) / 60.0
        if gap_minutes < float(min_interval_minutes):
            raise ValueError(
                f"定时任务执行频率过高（间隔 {int(gap_minutes)} 分钟），最小允许间隔为 {min_interval_minutes} 分钟。"
            )
    return cleaned, resolved_tz


_WEEKDAY_ZH = {
    "0": "周日",
    "1": "周一",
    "2": "周二",
    "3": "周三",
    "4": "周四",
    "5": "周五",
    "6": "周六",
    "7": "周日",
}


def describe_cron_zh(cron_expr: str) -> str:
    """Produce a concise Chinese human-readable label for common 5-field cron expressions."""
    cleaned = " ".join(str(cron_expr or "").split()).strip()
    parts = cleaned.split(" ")
    if len(parts) != 5:
        return cleaned
    minute, hour, day, month, weekday = parts
    if month == "*" and day == "*":
        if minute.isdigit() and hour.isdigit():
            hhmm = f"{int(hour):02d}:{int(minute):02d}"
            if weekday == "*":
                return f"每天 {hhmm}"
            if weekday == "1-5":
                return f"工作日 {hhmm}"
            if weekday in _WEEKDAY_ZH:
                return f"每{_WEEKDAY_ZH[weekday]} {hhmm}"
            days_zh = "、".join(_WEEKDAY_ZH.get(w.strip(), w.strip()) for w in weekday.split(","))
            return f"每{days_zh} {hhmm}"
        if minute.isdigit() and hour.startswith("*/") and hour[2:].isdigit() and weekday == "*":
            return f"每 {hour[2:]} 小时（第 {int(minute):02d} 分）"
    if month == "*" and weekday == "*" and day.isdigit() and minute.isdigit() and hour.isdigit():
        return f"每月 {int(day)} 日 {int(hour):02d}:{int(minute):02d}"
    return cleaned


def _is_duplicate_name_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "already exists" in msg or "unique" in msg or "uq_user_name" in msg


class V1SkillScheduleService:
    """Facade over Agno's native ``ScheduleManager`` & ``agno_schedules`` / ``agno_schedule_runs``."""

    def __init__(self, db: Any) -> None:
        self._db = db
        self._manager = ScheduleManager(db)

    @property
    def db(self) -> Any:
        return self._db

    def close(self) -> None:
        self._manager.close()

    def project_run(self, run: ScheduleRun | Mapping[str, Any]) -> dict[str, Any]:
        obj = ScheduleRun.from_dict(dict(run)) if isinstance(run, Mapping) else run
        inp = obj.input if isinstance(obj.input, dict) else {}
        trigger_type = str(inp.get("trigger_type") or "scheduled")
        raw_status = str(obj.status or "running").lower()
        return {
            "id": str(obj.id),
            "schedule_id": str(obj.schedule_id),
            "employee_id": str(obj.user_id or ""),
            "trigger_type": trigger_type,
            "conversation_id": obj.session_id,
            "turn_id": obj.run_id,
            "status": _STATUS_AGNO_TO_V1.get(raw_status, raw_status),
            "error_message": obj.error,
            "started_at": epoch_to_iso(obj.triggered_at or obj.created_at),
            "finished_at": epoch_to_iso(obj.completed_at),
        }

    def project_schedule(
        self,
        sched: Schedule,
        *,
        latest_run: ScheduleRun | None = None,
    ) -> dict[str, Any]:
        payload = sched.payload if isinstance(sched.payload, dict) else {}
        raw_inputs = payload.get("inputs")
        inputs = dict(raw_inputs) if isinstance(raw_inputs, dict) else {}
        last_run_at = None
        last_run_status = None
        last_conversation_id = None
        last_turn_id = None
        last_error = None
        if latest_run is not None:
            projected_run = self.project_run(latest_run)
            last_run_at = projected_run["started_at"]
            last_run_status = projected_run["status"]
            last_conversation_id = projected_run["conversation_id"]
            last_turn_id = projected_run["turn_id"]
            last_error = projected_run["error_message"]

        return {
            "id": str(sched.id),
            "employee_id": str(sched.user_id or ""),
            "skill_id": str(payload.get("skill_id") or ""),
            "name": str(sched.name),
            "cron_expr": str(sched.cron_expr),
            "timezone": str(sched.timezone or DEFAULT_SCHEDULE_TIMEZONE),
            "inputs": inputs,
            "message": str(payload.get("message") or ""),
            "model_id": payload.get("model_id"),
            "reasoning_effort": payload.get("reasoning_effort"),
            "datasource_id": payload.get("datasource_id"),
            "enabled": bool(sched.enabled),
            "next_run_at": epoch_to_iso(sched.next_run_at) if sched.enabled else None,
            "last_run_at": last_run_at,
            "last_run_status": last_run_status,
            "last_conversation_id": last_conversation_id,
            "last_turn_id": last_turn_id,
            "last_error": last_error,
            "created_at": epoch_to_iso(sched.created_at),
            "updated_at": epoch_to_iso(sched.updated_at or sched.created_at),
        }

    def _latest_run(self, employee_id: str, schedule_id: str) -> ScheduleRun | None:
        runs = self._manager.get_runs(schedule_id, limit=1, page=1, user_id=employee_id)
        return runs[0] if runs else None

    def create_schedule(
        self,
        *,
        employee_id: str,
        skill_id: str,
        name: str,
        cron_expr: str,
        timezone_name: str,
        inputs: Mapping[str, Any],
        message: str,
        model_id: str | None,
        reasoning_effort: str | None,
        datasource_id: str | None,
        enabled: bool,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "skill_id": skill_id,
            "inputs": dict(inputs),
            "message": message,
            "model_id": model_id,
            "reasoning_effort": reasoning_effort,
            "datasource_id": datasource_id,
        }
        try:
            created = self._manager.create(
                name=name,
                cron=cron_expr,
                endpoint=f"/agents/{skill_id}/runs",
                method="POST",
                description=message or None,
                payload=payload,
                timezone=timezone_name,
                user_id=employee_id,
                enabled_on_create=enabled,
            )
        except Exception as exc:
            if _is_duplicate_name_error(exc):
                raise DuplicateScheduleNameError("已存在同名定时任务，请更换任务名称") from exc
            raise
        return self.project_schedule(created, latest_run=None)

    def list_schedules(
        self,
        employee_id: str,
        *,
        skill_id: str | None = None,
    ) -> list[dict[str, Any]]:
        items = self._manager.list_all(user_id=employee_id, raise_on_error=False)
        results: list[tuple[int, dict[str, Any]]] = []
        for sched in items:
            payload = sched.payload if isinstance(sched.payload, dict) else {}
            if not payload.get("skill_id"):
                continue
            if skill_id and str(payload.get("skill_id")) != skill_id:
                continue
            latest = self._latest_run(employee_id, sched.id)
            sort_ts = int(sched.updated_at or sched.created_at or 0)
            results.append((sort_ts, self.project_schedule(sched, latest_run=latest)))
        results.sort(key=lambda pair: pair[0], reverse=True)
        return [item for _, item in results]

    def get_schedule(self, employee_id: str, schedule_id: str) -> dict[str, Any] | None:
        sched = self._manager.get(schedule_id, user_id=employee_id)
        if sched is None:
            return None
        payload = sched.payload if isinstance(sched.payload, dict) else {}
        if not payload.get("skill_id"):
            return None
        latest = self._latest_run(employee_id, sched.id)
        return self.project_schedule(sched, latest_run=latest)

    def update_schedule(
        self,
        employee_id: str,
        schedule_id: str,
        *,
        name: str = _UNSET,
        cron_expr: str = _UNSET,
        timezone_name: str = _UNSET,
        inputs: Mapping[str, Any] = _UNSET,
        message: str = _UNSET,
        datasource_id: str | None = _UNSET,
        enabled: bool = _UNSET,
    ) -> dict[str, Any] | None:
        existing = self._manager.get(schedule_id, user_id=employee_id)
        if existing is None:
            return None
        existing_payload = dict(existing.payload) if isinstance(existing.payload, dict) else {}
        if not existing_payload.get("skill_id"):
            return None

        kwargs: dict[str, Any] = {}
        payload_changed = False

        if name is not _UNSET:
            kwargs["name"] = name
        if cron_expr is not _UNSET:
            kwargs["cron_expr"] = cron_expr
        if timezone_name is not _UNSET:
            kwargs["timezone"] = timezone_name
        if enabled is not _UNSET:
            kwargs["enabled"] = bool(enabled)
        if inputs is not _UNSET:
            existing_payload["inputs"] = dict(inputs)
            payload_changed = True
        if message is not _UNSET:
            existing_payload["message"] = message
            kwargs["description"] = message or None
            payload_changed = True
        if datasource_id is not _UNSET:
            existing_payload["datasource_id"] = datasource_id
            payload_changed = True
        if payload_changed:
            kwargs["payload"] = existing_payload

        if not kwargs:
            latest = self._latest_run(employee_id, existing.id)
            return self.project_schedule(existing, latest_run=latest)

        try:
            updated = self._manager.update(schedule_id, user_id=employee_id, **kwargs)
        except Exception as exc:
            if _is_duplicate_name_error(exc):
                raise DuplicateScheduleNameError("已存在同名定时任务，请更换任务名称") from exc
            raise
        if updated is None:
            return None
        latest = self._latest_run(employee_id, updated.id)
        return self.project_schedule(updated, latest_run=latest)

    def delete_schedule(self, employee_id: str, schedule_id: str) -> bool:
        return bool(self._manager.delete(schedule_id, user_id=employee_id))

    def create_run(
        self,
        *,
        schedule_id: str,
        employee_id: str,
        skill_id: str,
        trigger_type: str,
        conversation_id: str | None,
        turn_id: str | None,
        status: str,
        error_message: str | None = None,
    ) -> dict[str, Any]:
        now = int(time.time())
        agno_status = _STATUS_V1_TO_AGNO.get(status, status)
        completed_at = now if agno_status in ("completed", "failed", "cancelled") else None
        run_data: dict[str, Any] = {
            "id": new_schedule_run_id(),
            "schedule_id": schedule_id,
            "attempt": 1,
            "triggered_at": now,
            "completed_at": completed_at,
            "status": agno_status,
            "status_code": 202 if agno_status in ("running", "completed") else 500,
            "run_id": turn_id,
            "session_id": conversation_id,
            "error": error_message,
            "input": {"trigger_type": trigger_type, "skill_id": skill_id},
            "output": {"conversation_id": conversation_id, "turn_id": turn_id} if conversation_id else None,
            "requirements": None,
            "user_id": employee_id,
            "created_at": now,
        }
        created = self._db.create_schedule_run(run_data)
        return self.project_run(created)

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        conversation_id: str | None = None,
        turn_id: str | None = None,
        error_message: str | None = None,
    ) -> None:
        agno_status = _STATUS_V1_TO_AGNO.get(status, status)
        updates: dict[str, Any] = {
            "status": agno_status,
            "completed_at": int(time.time()),
            "error": error_message,
        }
        if conversation_id is not None:
            updates["session_id"] = conversation_id
        if turn_id is not None:
            updates["run_id"] = turn_id
        if conversation_id is not None or turn_id is not None:
            updates["output"] = {"conversation_id": conversation_id, "turn_id": turn_id}
        self._db.update_schedule_run(run_id, **updates)

    def list_runs(
        self,
        employee_id: str,
        schedule_id: str,
        *,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        runs = self._manager.get_runs(
            schedule_id,
            limit=max(1, min(100, int(limit))),
            page=1,
            user_id=employee_id,
        )
        return [self.project_run(r) for r in runs]


class V1SkillScheduleExecutor:
    """Agno ``SchedulePoller`` executor bridging due schedules into local ``/v1`` turns."""

    def __init__(
        self,
        *,
        service: V1SkillScheduleService,
        dispatch_fn: Callable[[Mapping[str, Any], str], Awaitable[dict[str, Any]]],
        is_draining: Callable[[], bool] | None = None,
    ) -> None:
        self._service = service
        self._dispatch_fn = dispatch_fn
        self._is_draining = is_draining or (lambda: False)

    async def close(self) -> None:
        return None

    async def execute(
        self,
        schedule: Schedule | dict[str, Any],
        db: Any,
        release_schedule: bool = True,
    ) -> dict[str, Any]:
        sched = Schedule.from_dict(schedule) if isinstance(schedule, dict) else schedule
        result: dict[str, Any] = {}
        try:
            if self._is_draining():
                return result
            sched_dict = self._service.project_schedule(sched, latest_run=None)
            if not sched_dict.get("skill_id"):
                return result
            result = await self._dispatch_fn(sched_dict, "scheduled")
            return result
        finally:
            if release_schedule:
                next_ts = next_run_for(sched.cron_expr, sched.timezone) if sched.enabled else None
                release_fn = getattr(db, "release_schedule", None)
                if release_fn is not None:
                    try:
                        if asyncio.iscoroutinefunction(release_fn):
                            await release_fn(
                                sched.id,
                                next_run_at=next_ts,
                                worker_id=sched.locked_by,
                                locked_at=sched.locked_at,
                            )
                        else:
                            await asyncio.to_thread(
                                release_fn,
                                sched.id,
                                next_run_at=next_ts,
                                worker_id=sched.locked_by,
                                locked_at=sched.locked_at,
                            )
                    except Exception:
                        logger.exception("Failed to release Agno schedule lock for %s", sched.id)


__all__ = [
    "DEFAULT_MIN_INTERVAL_MINUTES",
    "DEFAULT_SCHEDULE_TIMEZONE",
    "DuplicateScheduleNameError",
    "SchedulePoller",
    "V1SkillScheduleExecutor",
    "V1SkillScheduleService",
    "describe_cron_zh",
    "epoch_to_iso",
    "validate_schedule_spec",
]
