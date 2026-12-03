"""Offline unit tests for v1_bus and skill_registry production infrastructure."""

from __future__ import annotations

import asyncio
import dataclasses
import sys
import threading
import unittest
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest import mock

RUNTIME_DIR = Path(__file__).resolve().parents[1] / "runtime"
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

from skill_registry import (  # noqa: E402
    HotReloadSkillRegistry,
    ReloadOutcome,
    SkillCatalogSnapshot,
)
from v1_bus import (  # noqa: E402
    InMemoryEventBus,
    RedisEventBus,
    TurnEventBusProtocol,
    create_event_bus,
)


def _encode(value: str | bytes, *, decode_responses: bool) -> str | bytes:
    if decode_responses:
        return value.decode("utf-8") if isinstance(value, bytes) else str(value)
    return value if isinstance(value, bytes) else str(value).encode("utf-8")


def _parse_stream_id(entry_id: str) -> tuple[int, int]:
    ms_raw, _, seq_raw = entry_id.partition("-")
    return int(ms_raw), int(seq_raw or 0)


class _FakeRedisServer:
    """In-memory multi-client Redis server stub supporting Streams, KV+TTL, and Pub/Sub."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[bytes, bytes]]]] = {}
        self.stream_waiters: dict[str, list[asyncio.Event]] = {}
        self.kv: dict[str, bytes] = {}
        self.ttls: dict[str, int] = {}
        self.pubsub_channels: dict[str, set[_FakeAsyncPubSub]] = {}
        self._seq_counter = 0

    def next_stream_id(self) -> str:
        self._seq_counter += 1
        return f"1700000000000-{self._seq_counter}"

    def notify_stream(self, stream_key: str) -> None:
        for waiter in list(self.stream_waiters.get(stream_key, ())):
            waiter.set()


class _FakeAsyncPubSub:
    """In-memory async Redis PubSub stub mirroring redis.asyncio.client.PubSub."""

    def __init__(self, server: _FakeRedisServer, *, decode_responses: bool = False) -> None:
        self._server = server
        self._decode_responses = decode_responses
        self._channels: set[str] = set()
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.closed = False

    async def subscribe(self, *channels: str) -> None:
        for channel in channels:
            self._channels.add(channel)
            self._server.pubsub_channels.setdefault(channel, set()).add(self)
            self._queue.put_nowait(
                {
                    "type": "subscribe",
                    "pattern": None,
                    "channel": _encode(channel, decode_responses=self._decode_responses),
                    "data": len(self._channels),
                }
            )

    async def unsubscribe(self, *channels: str) -> None:
        targets = set(channels) if channels else set(self._channels)
        for channel in targets:
            self._channels.discard(channel)
            subscribers = self._server.pubsub_channels.get(channel)
            if subscribers is not None:
                subscribers.discard(self)

    def push_message(self, channel: str, data: str) -> None:
        if self.closed:
            return
        self._queue.put_nowait(
            {
                "type": "message",
                "pattern": None,
                "channel": _encode(channel, decode_responses=self._decode_responses),
                "data": _encode(data, decode_responses=self._decode_responses),
            }
        )

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = False,
        timeout: float = 0.0,
    ) -> dict[str, Any] | None:
        deadline = asyncio.get_running_loop().time() + max(0.0, timeout)
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            try:
                if timeout <= 0:
                    msg = self._queue.get_nowait()
                else:
                    if remaining <= 0:
                        return None
                    msg = await asyncio.wait_for(self._queue.get(), timeout=remaining)
            except (asyncio.QueueEmpty, asyncio.TimeoutError):
                return None

            if ignore_subscribe_messages and msg.get("type") in ("subscribe", "unsubscribe"):
                continue
            return msg

    async def aclose(self) -> None:
        self.closed = True
        await self.unsubscribe()


class _FakeAsyncRedisClient:
    """Async Redis client stub attached to a shared ``_FakeRedisServer``."""

    def __init__(self, server: _FakeRedisServer, *, decode_responses: bool = False) -> None:
        self._server = server
        self._decode_responses = decode_responses
        self.closed = False

    def _format_entry(
        self,
        entry_id: str,
        fields: dict[bytes, bytes],
    ) -> tuple[str | bytes, dict[str | bytes, str | bytes]]:
        formatted_id = _encode(entry_id, decode_responses=self._decode_responses)
        formatted_fields = {
            _encode(k, decode_responses=self._decode_responses): _encode(
                v, decode_responses=self._decode_responses
            )
            for k, v in fields.items()
        }
        return formatted_id, formatted_fields

    async def xadd(
        self,
        name: str,
        fields: dict[str, Any],
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str | bytes:
        del approximate
        entry_id = self._server.next_stream_id()
        encoded_fields = {
            str(k).encode("utf-8"): str(v).encode("utf-8") for k, v in fields.items()
        }
        entries = self._server.streams.setdefault(name, [])
        entries.append((entry_id, encoded_fields))
        if maxlen is not None and len(entries) > maxlen:
            del entries[: len(entries) - maxlen]
        self._server.notify_stream(name)
        return _encode(entry_id, decode_responses=self._decode_responses)

    async def expire(self, name: str, time_sec: int) -> bool:
        self._server.ttls[name] = int(time_sec)
        return True

    async def xrange(
        self,
        name: str,
        min: str = "-",
        max: str = "+",
        count: int | None = None,
    ) -> list[tuple[str | bytes, dict[str | bytes, str | bytes]]]:
        entries = self._server.streams.get(name, [])
        min_key = None if min == "-" else _parse_stream_id(min)
        max_key = None if max == "+" else _parse_stream_id(max)
        result: list[tuple[str | bytes, dict[str | bytes, str | bytes]]] = []
        for entry_id, fields in entries:
            parsed = _parse_stream_id(entry_id)
            if min_key is not None and parsed < min_key:
                continue
            if max_key is not None and parsed > max_key:
                continue
            result.append(self._format_entry(entry_id, fields))
            if count is not None and len(result) >= count:
                break
        return result

    async def xread(
        self,
        streams: dict[str, str],
        *,
        count: int | None = None,
        block: int | None = None,
    ) -> list[tuple[str | bytes, list[tuple[str | bytes, dict[str | bytes, str | bytes]]]]]:
        def collect() -> list[
            tuple[str | bytes, list[tuple[str | bytes, dict[str | bytes, str | bytes]]]]
        ]:
            output = []
            for stream_key, after_id in streams.items():
                floor = _parse_stream_id(after_id)
                entries = self._server.streams.get(stream_key, [])
                matched = []
                for entry_id, fields in entries:
                    if _parse_stream_id(entry_id) > floor:
                        matched.append(self._format_entry(entry_id, fields))
                        if count is not None and len(matched) >= count:
                            break
                if matched:
                    output.append(
                        (_encode(stream_key, decode_responses=self._decode_responses), matched)
                    )
            return output

        immediate = collect()
        if immediate or not block:
            return immediate

        waiters: list[tuple[str, asyncio.Event]] = []
        for stream_key in streams:
            ev = asyncio.Event()
            self._server.stream_waiters.setdefault(stream_key, []).append(ev)
            waiters.append((stream_key, ev))

        try:
            deadline = asyncio.get_running_loop().time() + (block / 1000.0)
            while True:
                found = collect()
                if found:
                    return found
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    return []
                wait_tasks = [asyncio.create_task(ev.wait()) for _, ev in waiters]
                try:
                    done, pending = await asyncio.wait(
                        wait_tasks,
                        timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    if not done:
                        return []
                finally:
                    for _, ev in waiters:
                        ev.clear()
        finally:
            for stream_key, ev in waiters:
                registered = self._server.stream_waiters.get(stream_key)
                if registered and ev in registered:
                    registered.remove(ev)

    async def set(self, name: str, value: str, *, ex: int | None = None) -> bool:
        self._server.kv[name] = str(value).encode("utf-8")
        if ex is not None:
            self._server.ttls[name] = int(ex)
        return True

    async def get(self, name: str) -> str | bytes | None:
        raw = self._server.kv.get(name)
        if raw is None:
            return None
        return _encode(raw, decode_responses=self._decode_responses)

    async def publish(self, channel: str, message: str) -> int:
        subscribers = list(self._server.pubsub_channels.get(channel, ()))
        for sub in subscribers:
            sub.push_message(channel, str(message))
        return len(subscribers)

    def pubsub(self) -> _FakeAsyncPubSub:
        return _FakeAsyncPubSub(self._server, decode_responses=self._decode_responses)

    async def aclose(self) -> None:
        self.closed = True


class _StubAgent:
    """Minimal agent stub for HotReloadSkillRegistry tests."""

    def __init__(
        self,
        agent_id: str,
        name: str,
        description: str,
        *,
        version: str = "1.0.0",
        tag: str = "v1",
    ) -> None:
        self.id = agent_id
        self.name = name
        self.description = description
        self.version = version
        self.tag = tag


def _stub_projector(
    agent: _StubAgent,
    extra_metadata: dict[str, dict[str, Any]] | None,
) -> dict[str, Any]:
    override = (extra_metadata or {}).get(agent.id, {})
    return {
        "id": agent.id,
        "version": str(override.get("version", agent.version)),
        "name": agent.name,
        "description": agent.description,
        "category": str(override.get("category", "通用")),
        "egress": str(override.get("egress", "byok_allowed")),
        "input_schema": override.get(
            "input_schema",
            {"type": "object", "required": [], "properties": {}},
        ),
        "runtime": override.get(
            "runtime",
            {
                "model": {"mode": "allowlist", "default": "glm-5.3", "allowed": ["glm-5.3"]},
                "reasoning": {"mode": "selectable", "default": "low", "allowed": ["low", "high"]},
            },
        ),
    }


class TestInMemoryEventBus(unittest.IsolatedAsyncioTestCase):
    async def test_multi_subscriber_broadcast_and_resume(self) -> None:
        bus = InMemoryEventBus(instance_id="node-a", maxlen=16)
        self.assertEqual(bus.backend_name, "in_memory")
        self.assertIsInstance(bus, TurnEventBusProtocol)

        await bus.publish_event("turn-1", 1, "stage", {"stage": "model"})
        await bus.publish_event("turn-1", 2, "delta", {"text": "hello "})

        sub_all = bus.subscribe_turn("turn-1", after_seq=0)
        sub_resume = bus.subscribe_turn("turn-1", after_seq=1)

        async def _consume(it: Any) -> list[tuple[int, str, dict[str, Any]]]:
            items: list[tuple[int, str, dict[str, Any]]] = []
            async for item in it:
                items.append(item)
            return items

        t_all = asyncio.create_task(_consume(sub_all))
        t_resume = asyncio.create_task(_consume(sub_resume))
        await asyncio.sleep(0)

        await bus.publish_event("turn-1", 3, "delta", {"text": "world"})
        await bus.publish_event("turn-1", 4, "terminal", {"turn": {"status": "succeeded"}})

        got_all, got_resume = await asyncio.wait_for(
            asyncio.gather(t_all, t_resume),
            timeout=2.0,
        )
        self.assertEqual([seq for seq, _, _ in got_all], [1, 2, 3, 4])
        self.assertEqual([seq for seq, _, _ in got_resume], [2, 3, 4])
        self.assertEqual(got_resume[0], (2, "delta", {"text": "hello "}))
        self.assertEqual(got_resume[-1][1], "terminal")
        await bus.close()

    async def test_keepalive_timeout_preserves_in_memory_subscription(self) -> None:
        bus = InMemoryEventBus()
        sub = bus.subscribe_turn("turn-keepalive", after_seq=0)
        try:
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(anext(sub), timeout=0.03)

            await bus.publish_event("turn-keepalive", 1, "delta", {"text": "after-keepalive"})
            await bus.publish_event("turn-keepalive", 2, "terminal", {"turn": {"status": "succeeded"}})

            ev1 = await asyncio.wait_for(anext(sub), timeout=1.0)
            ev2 = await asyncio.wait_for(anext(sub), timeout=1.0)
            self.assertEqual(ev1, (1, "delta", {"text": "after-keepalive"}))
            self.assertEqual(ev2[0], 2)
            self.assertEqual(ev2[1], "terminal")
            with self.assertRaises(StopAsyncIteration):
                await asyncio.wait_for(anext(sub), timeout=1.0)
        finally:
            await sub.aclose()
            await bus.close()

    async def test_ring_buffer_cancel_and_reload_behavior(self) -> None:
        bus = InMemoryEventBus(maxlen=3)
        cancelled: list[str] = []
        reloads: list[dict[str, Any]] = []

        async def _on_cancel(turn_id: str) -> None:
            cancelled.append(turn_id)

        async def _on_reload(payload: dict[str, Any]) -> None:
            reloads.append(payload)

        await bus.start_listeners(on_cancel=_on_cancel, on_skill_reload=_on_reload)

        for seq in range(1, 5):
            await bus.publish_event("turn-ring", seq, "delta", {"text": str(seq)})
        await bus.publish_event("turn-ring", 5, "terminal", {"turn": {"status": "succeeded"}})

        replayed = [item async for item in bus.subscribe_turn("turn-ring", after_seq=0)]
        self.assertEqual([seq for seq, _, _ in replayed], [3, 4, 5])

        self.assertFalse(await bus.is_cancel_requested("turn-ring"))
        await bus.publish_cancel("turn-ring")
        self.assertTrue(await bus.is_cancel_requested("turn-ring"))
        self.assertEqual(cancelled, ["turn-ring"])

        broadcasted = await bus.publish_skill_reload({"generation": 2})
        self.assertFalse(broadcasted)
        self.assertEqual(reloads, [])
        await bus.close()

    async def test_close_unblocks_waiting_subscriber(self) -> None:
        bus = InMemoryEventBus()
        sub = bus.subscribe_turn("turn-open", after_seq=0)
        waiter = asyncio.create_task(anext(sub))
        await asyncio.sleep(0.01)
        await bus.close()
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(waiter, timeout=1.0)


class TestRedisEventBus(unittest.IsolatedAsyncioTestCase):
    async def test_cross_replica_event_stream_resume_and_live_tail(self) -> None:
        server = _FakeRedisServer()
        replica_a = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=False),
            instance_id="replica-a",
            key_prefix="company:v1:",
            ttl_seconds=1800,
            maxlen=10000,
            block_ms=100,
        )
        replica_b = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=False),
            instance_id="replica-b",
            key_prefix="company:v1:",
            ttl_seconds=1800,
            maxlen=10000,
            block_ms=100,
        )
        self.assertEqual(replica_a.backend_name, "redis")
        self.assertIsInstance(replica_a, TurnEventBusProtocol)

        await replica_a.publish_event("turn-42", 1, "stage", {"stage": "model"})
        await replica_a.publish_event("turn-42", 2, "delta", {"text": "part-1"})
        self.assertEqual(server.ttls.get("company:v1:turn:turn-42:events"), 1800)

        received: list[tuple[int, str, dict[str, Any]]] = []

        async def _tail_on_b() -> None:
            async for item in replica_b.subscribe_turn("turn-42", after_seq=1):
                received.append(item)

        tail_task = asyncio.create_task(_tail_on_b())
        await asyncio.sleep(0.02)

        await replica_a.publish_event("turn-42", 2, "delta", {"text": "duplicate-seq-ignored"})
        await replica_a.publish_event("turn-42", 3, "delta", {"text": "part-2"})
        await replica_a.publish_event("turn-42", 4, "terminal", {"turn": {"status": "succeeded"}})

        await asyncio.wait_for(tail_task, timeout=2.0)
        self.assertEqual(
            received,
            [
                (2, "delta", {"text": "part-1"}),
                (3, "delta", {"text": "part-2"}),
                (4, "terminal", {"turn": {"status": "succeeded"}}),
            ],
        )

        await replica_a.close()
        await replica_b.close()

    async def test_cross_replica_keepalive_timeout_resumes_without_loss(self) -> None:
        server = _FakeRedisServer()
        replica_a = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server),
            instance_id="replica-a",
            block_ms=50,
        )
        replica_b = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server),
            instance_id="replica-b",
            block_ms=50,
        )

        sub = replica_b.subscribe_turn("turn-sse", after_seq=0)
        try:
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(anext(sub), timeout=0.04)

            await replica_a.publish_event("turn-sse", 1, "stage", {"stage": "tool"})
            await replica_a.publish_event("turn-sse", 2, "terminal", {"turn": {"status": "succeeded"}})

            ev1 = await asyncio.wait_for(anext(sub), timeout=1.0)
            ev2 = await asyncio.wait_for(anext(sub), timeout=1.0)
            self.assertEqual(ev1, (1, "stage", {"stage": "tool"}))
            self.assertEqual(ev2, (2, "terminal", {"turn": {"status": "succeeded"}}))
        finally:
            await sub.aclose()
            await replica_a.close()
            await replica_b.close()

    async def test_cross_replica_cancel_and_skill_reload_loopback_suppression(self) -> None:
        server = _FakeRedisServer()
        replica_a = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=False),
            instance_id="replica-a",
            pubsub_poll_timeout_sec=0.05,
        )
        replica_b = RedisEventBus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=False),
            instance_id="replica-b",
            pubsub_poll_timeout_sec=0.05,
        )

        cancel_a_seen: list[str] = []
        cancel_a_event = asyncio.Event()
        reload_a_seen: list[dict[str, Any]] = []
        reload_b_seen: list[dict[str, Any]] = []
        reload_b_event = asyncio.Event()

        async def _on_cancel_a(turn_id: str) -> None:
            cancel_a_seen.append(turn_id)
            cancel_a_event.set()

        async def _on_cancel_b(turn_id: str) -> None:
            del turn_id

        async def _on_reload_a(payload: dict[str, Any]) -> None:
            reload_a_seen.append(payload)

        async def _on_reload_b(payload: dict[str, Any]) -> None:
            reload_b_seen.append(payload)
            reload_b_event.set()

        await replica_a.start_listeners(on_cancel=_on_cancel_a, on_skill_reload=_on_reload_a)
        await replica_b.start_listeners(on_cancel=_on_cancel_b, on_skill_reload=_on_reload_b)

        try:
            self.assertFalse(await replica_a.is_cancel_requested("turn-cancel-7"))
            await replica_b.publish_cancel("turn-cancel-7")
            await asyncio.wait_for(cancel_a_event.wait(), timeout=2.0)

            self.assertEqual(cancel_a_seen, ["turn-cancel-7"])
            self.assertTrue(await replica_a.is_cancel_requested("turn-cancel-7"))
            self.assertEqual(server.ttls.get("company:v1:turn:turn-cancel-7:cancel"), 1800)

            broadcasted = await replica_a.publish_skill_reload(
                {"generation": 3, "checksum": "deadbeef"}
            )
            self.assertTrue(broadcasted)
            await asyncio.wait_for(reload_b_event.wait(), timeout=2.0)
            # Allow a full poll cycle on replica_a to confirm loopback was ignored.
            await asyncio.sleep(0.08)

            self.assertEqual(len(reload_b_seen), 1)
            self.assertEqual(reload_b_seen[0]["origin_instance_id"], "replica-a")
            self.assertEqual(reload_b_seen[0]["generation"], 3)
            self.assertEqual(reload_b_seen[0]["checksum"], "deadbeef")
            self.assertEqual(reload_a_seen, [])
        finally:
            await replica_a.close()
            await replica_b.close()

    async def test_decode_responses_str_client_mode(self) -> None:
        server = _FakeRedisServer()
        replica_a = create_event_bus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=True),
            instance_id="str-a",
            key_prefix="custom:v1:",
        )
        replica_b = create_event_bus(
            async_redis_client=_FakeAsyncRedisClient(server, decode_responses=True),
            instance_id="str-b",
            key_prefix="custom:v1:",
        )
        self.assertEqual(replica_a.backend_name, "redis")

        reloaded_on_b = asyncio.Event()
        payloads_b: list[dict[str, Any]] = []

        async def _noop_cancel(turn_id: str) -> None:
            del turn_id

        async def _on_reload_b(payload: dict[str, Any]) -> None:
            payloads_b.append(payload)
            reloaded_on_b.set()

        await replica_b.start_listeners(on_cancel=_noop_cancel, on_skill_reload=_on_reload_b)
        try:
            await replica_a.publish_event("turn-str", 1, "delta", {"text": "ok"})
            await replica_a.publish_event("turn-str", 2, "terminal", {"turn": {"status": "succeeded"}})
            events = [item async for item in replica_b.subscribe_turn("turn-str", after_seq=0)]
            self.assertEqual(
                events,
                [
                    (1, "delta", {"text": "ok"}),
                    (2, "terminal", {"turn": {"status": "succeeded"}}),
                ],
            )

            await replica_a.publish_skill_reload({"generation": 5})
            await asyncio.wait_for(reloaded_on_b.wait(), timeout=2.0)
            self.assertEqual(payloads_b[0]["origin_instance_id"], "str-a")
        finally:
            await replica_a.close()
            await replica_b.close()

    def test_factory_defaults_and_missing_redis_package_error(self) -> None:
        local_bus = create_event_bus(redis_url=None, instance_id="local-dev")
        self.assertIsInstance(local_bus, InMemoryEventBus)
        self.assertEqual(local_bus.backend_name, "in_memory")

        with mock.patch("v1_bus.importlib.import_module", side_effect=ImportError("No module named 'redis'")):
            with self.assertRaises(RuntimeError) as ctx:
                create_event_bus(redis_url="redis://127.0.0.1:6379/0", instance_id="pod-1")
            self.assertIn("redis", str(ctx.exception).lower())


class TestHotReloadSkillRegistry(unittest.TestCase):
    def test_initial_snapshot_immutability_and_reads(self) -> None:
        static_calc = _StubAgent("calculator-agent", "计算器", "四则计算", version="1.0.0")
        dyn_alpha = _StubAgent("skill-alpha", "Alpha 技能", "初始版本", version="1.0.0")

        registry = HotReloadSkillRegistry(
            static_agents=[static_calc],
            loader_fn=lambda: ([dyn_alpha], {"skill-alpha": {"category": "研发"}}),
            spec_projector=_stub_projector,
        )

        snap = registry.current()
        self.assertIsInstance(snap, SkillCatalogSnapshot)
        self.assertEqual(snap.generation, 1)
        self.assertEqual(len(snap.checksum), 64)
        self.assertIsInstance(snap.agents_by_id, MappingProxyType)
        self.assertIsInstance(snap.skills_by_id, MappingProxyType)
        self.assertIsInstance(snap.skills_list, tuple)
        self.assertEqual([s["id"] for s in snap.skills_list], ["calculator-agent", "skill-alpha"])

        with self.assertRaises(dataclasses.FrozenInstanceError):
            snap.generation = 99  # type: ignore[misc]
        with self.assertRaises(TypeError):
            snap.agents_by_id["injected"] = static_calc  # type: ignore[index]
        with self.assertRaises(TypeError):
            snap.skills_by_id["injected"] = {}  # type: ignore[index]

        self.assertIs(registry.get_agent("skill-alpha"), dyn_alpha)
        spec_copy = registry.get_skill("skill-alpha")
        self.assertIsNotNone(spec_copy)
        assert spec_copy is not None
        spec_copy["description"] = "mutated-by-caller"
        self.assertEqual(registry.get_skill("skill-alpha")["description"], "初始版本")  # type: ignore[index]
        self.assertEqual([s["id"] for s in registry.list_skills()], ["calculator-agent", "skill-alpha"])

    def test_hot_reload_add_upgrade_and_deterministic_checksum(self) -> None:
        static_calc = _StubAgent("calculator-agent", "计算器", "四则计算", version="1.0.0")
        alpha_v1 = _StubAgent("skill-alpha", "Alpha", "v1 desc", version="1.0.0", tag="v1")
        beta_v1 = _StubAgent("skill-beta", "Beta", "beta desc", version="1.0.0", tag="v1")
        alpha_v2 = _StubAgent("skill-alpha", "Alpha", "v2 desc", version="1.1.0", tag="v2")

        state: dict[str, Any] = {
            "agents": [alpha_v1, beta_v1],
            "meta": {
                "skill-alpha": {"version": "1.0.0", "category": "研发"},
                "skill-beta": {"version": "1.0.0", "category": "运营"},
            },
        }

        registry = HotReloadSkillRegistry(
            static_agents=[static_calc],
            loader_fn=lambda: (state["agents"], state["meta"]),
            spec_projector=_stub_projector,
        )
        snap1 = registry.current()
        self.assertEqual(snap1.generation, 1)

        # Reverse order with identical metadata -> checksum stays identical, changed=False.
        state["agents"] = [beta_v1, alpha_v1]
        outcome_same = registry.reload()
        self.assertIsInstance(outcome_same, ReloadOutcome)
        self.assertTrue(outcome_same.ok)
        self.assertEqual(outcome_same.previous_generation, 1)
        self.assertEqual(outcome_same.generation, 2)
        self.assertEqual(outcome_same.checksum, snap1.checksum)
        self.assertFalse(outcome_same.changed)
        self.assertIsNone(outcome_same.error)

        # Upgrade alpha and add gamma -> checksum changes, generation increments.
        gamma_v1 = _StubAgent("skill-gamma", "Gamma", "gamma desc", version="1.0.0")
        state["agents"] = [alpha_v2, beta_v1, gamma_v1]
        state["meta"] = {
            "skill-alpha": {"version": "1.1.0", "category": "研发"},
            "skill-beta": {"version": "1.0.0", "category": "运营"},
            "skill-gamma": {"version": "1.0.0", "category": "安全"},
        }
        outcome_up = registry.reload()
        self.assertTrue(outcome_up.ok)
        self.assertEqual(outcome_up.previous_generation, 2)
        self.assertEqual(outcome_up.generation, 3)
        self.assertTrue(outcome_up.changed)
        self.assertNotEqual(outcome_up.checksum, snap1.checksum)
        self.assertEqual(outcome_up.skill_count, 4)
        self.assertIs(registry.get_agent("skill-alpha"), alpha_v2)
        self.assertIs(registry.get_agent("skill-gamma"), gamma_v1)

    def test_failed_reload_preserves_existing_snapshot(self) -> None:
        static_calc = _StubAgent("calculator-agent", "计算器", "四则计算")
        alpha_v1 = _StubAgent("skill-alpha", "Alpha", "healthy v1", version="1.0.0")
        mode = {"value": "ok"}

        def _loader() -> tuple[list[_StubAgent], dict[str, dict[str, Any]]]:
            if mode["value"] == "corrupt":
                raise ValueError("Corrupt skill.json in skill-alpha")
            if mode["value"] == "duplicate":
                return [_StubAgent("calculator-agent", "冲突技能", "dup")], {}
            return [alpha_v1], {"skill-alpha": {"version": "1.0.0"}}

        registry = HotReloadSkillRegistry(
            static_agents=[static_calc],
            loader_fn=_loader,
            spec_projector=_stub_projector,
        )
        healthy_snap = registry.current()

        mode["value"] = "corrupt"
        with self.assertLogs("skill_registry", level="ERROR"):
            failed = registry.reload()
        self.assertFalse(failed.ok)
        self.assertEqual(failed.generation, 1)
        self.assertEqual(failed.previous_generation, 1)
        self.assertFalse(failed.changed)
        self.assertEqual(failed.checksum, healthy_snap.checksum)
        self.assertIn("Corrupt skill.json", failed.error or "")
        self.assertIs(registry.current(), healthy_snap)
        self.assertIs(registry.get_agent("skill-alpha"), alpha_v1)

        mode["value"] = "duplicate"
        with self.assertLogs("skill_registry", level="ERROR"):
            dup_failed = registry.reload()
        self.assertFalse(dup_failed.ok)
        self.assertIn("Duplicate skill id", dup_failed.error or "")
        self.assertIs(registry.current(), healthy_snap)

    def test_async_reload_and_outcome_serialization(self) -> None:
        static_calc = _StubAgent("calculator-agent", "计算器", "四则计算")
        alpha_v1 = _StubAgent("skill-alpha", "Alpha", "v1", version="1.0.0")
        alpha_v2 = _StubAgent("skill-alpha", "Alpha", "v2", version="1.2.0")
        box = {"agent": alpha_v1}

        registry = HotReloadSkillRegistry(
            static_agents=[static_calc],
            loader_fn=lambda: ([box["agent"]], None),
            spec_projector=_stub_projector,
        )
        box["agent"] = alpha_v2

        outcome = asyncio.run(registry.areload())
        self.assertTrue(outcome.ok)
        self.assertTrue(outcome.changed)
        self.assertEqual(outcome.generation, 2)
        payload = outcome.to_dict()
        self.assertEqual(payload["generation"], 2)
        self.assertEqual(payload["skill_count"], 2)
        self.assertEqual(
            payload["skills"],
            [
                {"id": "calculator-agent", "version": "1.0.0", "name": "计算器"},
                {"id": "skill-alpha", "version": "1.2.0", "name": "Alpha"},
            ],
        )

    def test_concurrent_inflight_task_isolated_from_hot_reload(self) -> None:
        static_calc = _StubAgent("calculator-agent", "计算器", "四则计算")
        alpha_v1 = _StubAgent("skill-alpha", "Alpha", "v1", version="1.0.0", tag="v1-instance")
        alpha_v2 = _StubAgent("skill-alpha", "Alpha", "v2", version="2.0.0", tag="v2-instance")

        version_box = {"current": alpha_v1}
        registry = HotReloadSkillRegistry(
            static_agents=[static_calc],
            loader_fn=lambda: ([version_box["current"]], None),
            spec_projector=_stub_projector,
        )

        inflight_captured = threading.Event()
        reload_completed = threading.Event()
        inflight_observations: list[tuple[int, str, str]] = []
        errors: list[BaseException] = []

        def _inflight_worker() -> None:
            try:
                captured_snap = registry.current()
                captured_agent = captured_snap.agents_by_id["skill-alpha"]
                inflight_captured.set()
                assert reload_completed.wait(timeout=2.0)
                # After hot reload completes, the captured snapshot and agent remain v1.
                inflight_observations.append(
                    (
                        captured_snap.generation,
                        captured_agent.tag,
                        captured_snap.skills_by_id["skill-alpha"]["version"],
                    )
                )
            except BaseException as exc:  # pragma: no cover - surfaced by assertion
                errors.append(exc)

        def _concurrent_reader() -> None:
            try:
                for _ in range(50):
                    snap = registry.current()
                    agent_ids = set(snap.agents_by_id.keys())
                    spec_ids = set(snap.skills_by_id.keys())
                    list_ids = {s["id"] for s in snap.skills_list}
                    if not (agent_ids == spec_ids == list_ids):
                        raise AssertionError("Observed torn snapshot across concurrent reload")
            except BaseException as exc:  # pragma: no cover - surfaced by assertion
                errors.append(exc)

        worker = threading.Thread(target=_inflight_worker)
        readers = [threading.Thread(target=_concurrent_reader) for _ in range(4)]
        worker.start()
        self.assertTrue(inflight_captured.wait(timeout=2.0))

        for reader in readers:
            reader.start()

        version_box["current"] = alpha_v2
        outcome = registry.reload()
        reload_completed.set()

        worker.join(timeout=2.0)
        for reader in readers:
            reader.join(timeout=2.0)

        self.assertEqual(errors, [])
        self.assertTrue(outcome.ok)
        self.assertTrue(outcome.changed)
        self.assertEqual(outcome.generation, 2)
        self.assertEqual(inflight_observations, [(1, "v1-instance", "1.0.0")])
        self.assertEqual(registry.current().generation, 2)
        self.assertIs(registry.get_agent("skill-alpha"), alpha_v2)
        self.assertEqual(registry.get_skill("skill-alpha")["version"], "2.0.0")  # type: ignore[index]


if __name__ == "__main__":
    unittest.main()
