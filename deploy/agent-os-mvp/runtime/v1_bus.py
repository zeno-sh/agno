"""Cross-replica turn event bus, distributed cancellation, and skill reload broadcast.

Provides a unified ``TurnEventBusProtocol`` with two implementations:

- ``InMemoryEventBus``: zero-dependency local ring buffer + multi-subscriber
  ``asyncio.Queue`` fan-out for single-node development and unit tests.
- ``RedisEventBus``: Redis Streams (``XADD`` / ``XRANGE`` / ``XREAD``) for
  gap-free cross-replica SSE replay and live tailing, paired with Redis KV +
  Pub/Sub for distributed turn cancellation and cluster-wide skill catalog
  hot-reload broadcasts.
"""

from __future__ import annotations

import asyncio
import copy
import importlib
import json
import logging
import time
from collections import OrderedDict, deque
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping, Protocol, runtime_checkable

logger = logging.getLogger(__name__)

DEFAULT_KEY_PREFIX = "company:v1:"
DEFAULT_TTL_SECONDS = 1800
DEFAULT_STREAM_MAXLEN = 10000
DEFAULT_XREAD_BLOCK_MS = 1000
DEFAULT_XREAD_COUNT = 100
DEFAULT_PUBSUB_POLL_TIMEOUT_SEC = 0.5
DEFAULT_MAX_IN_MEMORY_TURNS = 1024

_CLOSE_SENTINEL = object()

CancelCallback = Callable[[str], Awaitable[None]]
SkillReloadCallback = Callable[[dict[str, Any]], Awaitable[None]]
TurnEvent = tuple[int, str, dict[str, Any]]


@runtime_checkable
class TurnEventBusProtocol(Protocol):
    """Protocol for cross-replica turn event streaming and control broadcasts."""

    @property
    def backend_name(self) -> str:
        """Identifier of the active bus backend (``'in_memory'`` or ``'redis'``)."""
        ...

    async def publish_event(
        self,
        turn_id: str,
        seq: int,
        event_type: str,
        data: dict[str, Any],
    ) -> None:
        """Publish an ordered turn event to subscribers and replay storage."""
        ...

    def subscribe_turn(
        self,
        turn_id: str,
        *,
        after_seq: int = 0,
    ) -> AsyncIterator[TurnEvent]:
        """Return an async iterator yielding ``(seq, event_type, data)`` after ``after_seq``."""
        ...

    async def publish_cancel(self, turn_id: str) -> None:
        """Record a cancellation request for ``turn_id`` and notify active workers."""
        ...

    async def is_cancel_requested(self, turn_id: str) -> bool:
        """Return whether cancellation has been requested for ``turn_id``."""
        ...

    async def publish_skill_reload(self, payload: dict[str, Any]) -> bool:
        """Broadcast a skill reload notification across replicas.

        Returns ``True`` when published to a shared cluster transport and
        ``False`` on single-node backends where no cross-replica broadcast occurs.
        """
        ...

    async def start_listeners(
        self,
        *,
        on_cancel: CancelCallback,
        on_skill_reload: SkillReloadCallback,
    ) -> None:
        """Register control-plane callbacks and start any background listeners."""
        ...

    async def close(self) -> None:
        """Stop listeners, unblock active subscriptions, and release resources."""
        ...


def _to_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _get_field(fields: Mapping[Any, Any], name: str) -> str | None:
    raw = fields.get(name)
    if raw is None:
        raw = fields.get(name.encode("utf-8"))
    return _to_str(raw)


def _parse_stream_entry(fields: Mapping[Any, Any] | None) -> TurnEvent | None:
    if not fields:
        return None
    seq_raw = _get_field(fields, "seq")
    event_type = _get_field(fields, "event_type")
    data_raw = _get_field(fields, "data_json")
    if seq_raw is None or event_type is None:
        return None
    try:
        seq = int(seq_raw)
    except ValueError:
        logger.warning("Skipping stream entry with non-integer seq=%r", seq_raw)
        return None
    data: dict[str, Any]
    if data_raw is None or data_raw == "":
        data = {}
    else:
        try:
            parsed = json.loads(data_raw)
        except json.JSONDecodeError:
            logger.warning("Skipping stream entry with invalid data_json for seq=%d", seq)
            return None
        if not isinstance(parsed, dict):
            logger.warning("Skipping stream entry with non-object data_json for seq=%d", seq)
            return None
        data = parsed
    return seq, event_type, data


class _InMemoryTurnChannel:
    """Bounded per-turn event ring buffer with multi-subscriber queue fan-out."""

    __slots__ = ("buffer", "subscribers", "terminal_seq")

    def __init__(self, maxlen: int) -> None:
        self.buffer: deque[TurnEvent] = deque(maxlen=maxlen)
        self.subscribers: set[asyncio.Queue[Any]] = set()
        self.terminal_seq: int | None = None


class _InMemoryTurnSubscription:
    """Stateful async iterator over an in-memory turn channel.

    Implemented as a class rather than an async generator so callers can wrap
    ``anext(subscription)`` in ``asyncio.wait_for(..., timeout=15.0)`` for SSE
    keepalives without cancelling and closing the underlying subscription.
    """

    def __init__(
        self,
        bus: InMemoryEventBus,
        channel: _InMemoryTurnChannel,
        queue: asyncio.Queue[Any] | None,
        pending: deque[TurnEvent],
        *,
        after_seq: int,
        stop_on_terminal: bool,
        closed: bool = False,
    ) -> None:
        self._bus = bus
        self._channel = channel
        self._queue = queue
        self._pending = pending
        self._last_sent = after_seq
        self._stop_on_terminal = stop_on_terminal
        self._closed = closed

    def __aiter__(self) -> _InMemoryTurnSubscription:
        return self

    async def __aenter__(self) -> _InMemoryTurnSubscription:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    def _detach(self) -> None:
        if self._queue is not None:
            self._channel.subscribers.discard(self._queue)
            self._queue = None

    async def aclose(self) -> None:
        self._closed = True
        self._pending.clear()
        self._detach()

    def __del__(self) -> None:
        self._detach()

    async def __anext__(self) -> TurnEvent:
        if self._closed:
            raise StopAsyncIteration

        while self._pending:
            seq, event_type, data = self._pending.popleft()
            if seq <= self._last_sent:
                continue
            self._last_sent = seq
            if self._stop_on_terminal and event_type == "terminal":
                self._closed = True
                self._detach()
            return seq, event_type, copy.deepcopy(data)

        if self._bus._closed or self._queue is None:
            self._closed = True
            self._detach()
            raise StopAsyncIteration

        while True:
            item = await self._queue.get()
            if item is _CLOSE_SENTINEL:
                self._closed = True
                self._detach()
                raise StopAsyncIteration
            seq, event_type, data = item
            if seq <= self._last_sent:
                continue
            self._last_sent = seq
            if self._stop_on_terminal and event_type == "terminal":
                self._closed = True
                self._detach()
            return seq, event_type, copy.deepcopy(data)


class InMemoryEventBus:
    """Single-process event bus backed by bounded ring buffers and asyncio queues."""

    backend_name: str = "in_memory"

    def __init__(
        self,
        *,
        instance_id: str = "local",
        maxlen: int = DEFAULT_STREAM_MAXLEN,
        max_turns: int = DEFAULT_MAX_IN_MEMORY_TURNS,
    ) -> None:
        if maxlen <= 0:
            raise ValueError("maxlen must be positive")
        if max_turns <= 0:
            raise ValueError("max_turns must be positive")
        self._instance_id = instance_id
        self._maxlen = maxlen
        self._max_turns = max_turns
        self._channels: OrderedDict[str, _InMemoryTurnChannel] = OrderedDict()
        self._cancelled_turns: set[str] = set()
        self._on_cancel: CancelCallback | None = None
        self._on_skill_reload: SkillReloadCallback | None = None
        self._closed = False

    def _get_or_create_channel(self, turn_id: str) -> _InMemoryTurnChannel:
        channel = self._channels.get(turn_id)
        if channel is not None:
            self._channels.move_to_end(turn_id)
            return channel
        channel = _InMemoryTurnChannel(self._maxlen)
        self._channels[turn_id] = channel
        self._evict_idle_channels()
        return channel

    def _evict_idle_channels(self) -> None:
        if len(self._channels) <= self._max_turns:
            return
        for candidate_id in list(self._channels.keys()):
            if len(self._channels) <= self._max_turns:
                break
            candidate = self._channels[candidate_id]
            if not candidate.subscribers:
                self._channels.pop(candidate_id, None)

    async def publish_event(
        self,
        turn_id: str,
        seq: int,
        event_type: str,
        data: dict[str, Any],
    ) -> None:
        if self._closed:
            return
        payload = copy.deepcopy(data)
        event: TurnEvent = (int(seq), str(event_type), payload)
        channel = self._get_or_create_channel(turn_id)
        channel.buffer.append(event)
        if event[1] == "terminal":
            channel.terminal_seq = event[0]
        for queue in list(channel.subscribers):
            queue.put_nowait(event)

    def subscribe_turn(
        self,
        turn_id: str,
        *,
        after_seq: int = 0,
        stop_on_terminal: bool = True,
    ) -> AsyncIterator[TurnEvent]:
        channel = self._get_or_create_channel(turn_id)
        pending: deque[TurnEvent] = deque(
            event for event in channel.buffer if event[0] > after_seq
        )
        already_terminal = (
            stop_on_terminal
            and channel.terminal_seq is not None
            and channel.terminal_seq <= after_seq
            and not pending
        )
        if self._closed or already_terminal:
            return _InMemoryTurnSubscription(
                self,
                channel,
                None,
                deque(),
                after_seq=after_seq,
                stop_on_terminal=stop_on_terminal,
                closed=True,
            )

        queue: asyncio.Queue[Any] = asyncio.Queue()
        channel.subscribers.add(queue)
        return _InMemoryTurnSubscription(
            self,
            channel,
            queue,
            pending,
            after_seq=after_seq,
            stop_on_terminal=stop_on_terminal,
            closed=False,
        )

    async def publish_cancel(self, turn_id: str) -> None:
        self._cancelled_turns.add(turn_id)
        callback = self._on_cancel
        if callback is not None:
            await callback(turn_id)

    async def is_cancel_requested(self, turn_id: str) -> bool:
        return turn_id in self._cancelled_turns

    async def publish_skill_reload(self, payload: dict[str, Any]) -> bool:
        del payload
        return False

    async def start_listeners(
        self,
        *,
        on_cancel: CancelCallback,
        on_skill_reload: SkillReloadCallback,
    ) -> None:
        self._on_cancel = on_cancel
        self._on_skill_reload = on_skill_reload

    async def close(self) -> None:
        self._closed = True
        for channel in self._channels.values():
            for queue in list(channel.subscribers):
                queue.put_nowait(_CLOSE_SENTINEL)
            channel.subscribers.clear()
        self._on_cancel = None
        self._on_skill_reload = None


class _RedisTurnSubscription:
    """Stateful async iterator performing XRANGE replay followed by XREAD live tailing.

    State (``_replayed``, ``_from_id``, ``_last_sent``, ``_pending``) lives on the
    iterator instance so ``asyncio.wait_for(anext(sub), timeout=15.0)`` can time
    out cleanly for SSE keepalives and resume tailing on the next ``anext`` call
    with zero lost or duplicated events.
    """

    def __init__(
        self,
        bus: RedisEventBus,
        turn_id: str,
        *,
        after_seq: int,
        block_ms: int,
        read_count: int,
        stop_on_terminal: bool,
    ) -> None:
        self._bus = bus
        self._stream_key = bus._stream_key(turn_id)
        self._last_sent = after_seq
        self._block_ms = block_ms
        self._read_count = read_count
        self._stop_on_terminal = stop_on_terminal
        self._replayed = False
        self._from_id = "0-0"
        self._pending: deque[TurnEvent] = deque()
        self._closed = bus._closed

    def __aiter__(self) -> _RedisTurnSubscription:
        return self

    async def __aenter__(self) -> _RedisTurnSubscription:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        self._closed = True
        self._pending.clear()

    def _pop_next_pending(self) -> TurnEvent | None:
        while self._pending:
            seq, event_type, data = self._pending.popleft()
            if seq <= self._last_sent:
                continue
            self._last_sent = seq
            if self._stop_on_terminal and event_type == "terminal":
                self._closed = True
            return seq, event_type, data
        return None

    async def _replay_prefix(self) -> bool:
        """Replay existing stream entries and return True if the stream already ended."""
        entries = await self._bus._redis.xrange(self._stream_key) or []
        last_event_type: str | None = None
        for entry_id, fields in entries:
            entry_id_str = _to_str(entry_id)
            if entry_id_str:
                self._from_id = entry_id_str
            parsed = _parse_stream_entry(fields)
            if parsed is None:
                continue
            seq, event_type, data = parsed
            last_event_type = event_type
            if seq > self._last_sent:
                self._pending.append((seq, event_type, data))
        self._replayed = True
        return (
            self._stop_on_terminal
            and not self._pending
            and last_event_type == "terminal"
        )

    async def __anext__(self) -> TurnEvent:
        if self._closed or self._bus._closed:
            self._closed = True
            raise StopAsyncIteration

        if not self._replayed:
            ended = await self._replay_prefix()
            if ended:
                self._closed = True
                raise StopAsyncIteration

        ready = self._pop_next_pending()
        if ready is not None:
            return ready

        consecutive_failures = 0
        while not self._closed and not self._bus._closed:
            try:
                response: Any = await self._bus._redis.xread(
                    {self._stream_key: self._from_id},
                    block=self._block_ms,
                    count=self._read_count,
                )
                consecutive_failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                consecutive_failures += 1
                backoff = min(0.1 * (2 ** min(consecutive_failures, 5)), 2.0)
                logger.warning(
                    "Redis XREAD failed for %s (attempt %d): %s",
                    self._stream_key,
                    consecutive_failures,
                    exc,
                )
                await asyncio.sleep(backoff)
                continue

            if not response:
                await asyncio.sleep(0)
                continue

            saw_trailing_terminal = False
            for _stream_name, batch in response:
                for entry_id, fields in batch:
                    entry_id_str = _to_str(entry_id)
                    if entry_id_str:
                        self._from_id = entry_id_str
                    parsed = _parse_stream_entry(fields)
                    if parsed is None:
                        continue
                    seq, event_type, data = parsed
                    saw_trailing_terminal = event_type == "terminal"
                    if seq > self._last_sent:
                        self._pending.append((seq, event_type, data))

            ready = self._pop_next_pending()
            if ready is not None:
                return ready
            if self._stop_on_terminal and saw_trailing_terminal:
                self._closed = True
                raise StopAsyncIteration

        self._closed = True
        raise StopAsyncIteration


class RedisEventBus:
    """Cross-replica event bus backed by Redis Streams and Redis Pub/Sub."""

    backend_name: str = "redis"

    def __init__(
        self,
        *,
        async_redis_client: Any | None = None,
        redis_url: str | None = None,
        instance_id: str = "local",
        key_prefix: str = DEFAULT_KEY_PREFIX,
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
        maxlen: int = DEFAULT_STREAM_MAXLEN,
        block_ms: int = DEFAULT_XREAD_BLOCK_MS,
        read_count: int = DEFAULT_XREAD_COUNT,
        pubsub_poll_timeout_sec: float = DEFAULT_PUBSUB_POLL_TIMEOUT_SEC,
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if maxlen <= 0:
            raise ValueError("maxlen must be positive")
        if block_ms <= 0:
            raise ValueError("block_ms must be positive")
        if read_count <= 0:
            raise ValueError("read_count must be positive")

        self._owns_client = False
        if async_redis_client is not None:
            self._redis = async_redis_client
        else:
            if not redis_url or not redis_url.strip():
                raise ValueError("Either async_redis_client or redis_url must be provided")
            try:
                redis_asyncio = importlib.import_module("redis.asyncio")
            except ImportError as exc:
                raise RuntimeError(
                    "RedisEventBus requires the 'redis' package to connect via redis_url. "
                    "Install it with `pip install redis` or pass an injected async_redis_client."
                ) from exc
            self._redis = redis_asyncio.from_url(redis_url.strip(), decode_responses=False)
            self._owns_client = True

        self._instance_id = instance_id
        self._key_prefix = key_prefix
        self._ttl_seconds = ttl_seconds
        self._maxlen = maxlen
        self._block_ms = block_ms
        self._read_count = read_count
        self._pubsub_poll_timeout_sec = pubsub_poll_timeout_sec
        self._pubsub: Any | None = None
        self._listener_task: asyncio.Task[None] | None = None
        self._closed = False

    def _stream_key(self, turn_id: str) -> str:
        return f"{self._key_prefix}turn:{turn_id}:events"

    def _cancel_key(self, turn_id: str) -> str:
        return f"{self._key_prefix}turn:{turn_id}:cancel"

    @property
    def _cancel_channel(self) -> str:
        return f"{self._key_prefix}control:cancel"

    @property
    def _skill_reload_channel(self) -> str:
        return f"{self._key_prefix}control:skill_reload"

    async def publish_event(
        self,
        turn_id: str,
        seq: int,
        event_type: str,
        data: dict[str, Any],
    ) -> None:
        stream_key = self._stream_key(turn_id)
        await self._redis.xadd(
            stream_key,
            {
                "seq": str(int(seq)),
                "event_type": str(event_type),
                "data_json": json.dumps(data, ensure_ascii=False),
            },
            maxlen=self._maxlen,
            approximate=True,
        )
        await self._redis.expire(stream_key, self._ttl_seconds)

    def subscribe_turn(
        self,
        turn_id: str,
        *,
        after_seq: int = 0,
        stop_on_terminal: bool = True,
    ) -> AsyncIterator[TurnEvent]:
        return _RedisTurnSubscription(
            self,
            turn_id,
            after_seq=after_seq,
            block_ms=self._block_ms,
            read_count=self._read_count,
            stop_on_terminal=stop_on_terminal,
        )

    async def publish_cancel(self, turn_id: str) -> None:
        await self._redis.set(self._cancel_key(turn_id), "1", ex=self._ttl_seconds)
        await self._redis.publish(self._cancel_channel, turn_id)

    async def is_cancel_requested(self, turn_id: str) -> bool:
        value = _to_str(await self._redis.get(self._cancel_key(turn_id)))
        return bool(value and value != "0")

    async def publish_skill_reload(self, payload: dict[str, Any]) -> bool:
        envelope = dict(payload)
        envelope["origin_instance_id"] = self._instance_id
        await self._redis.publish(
            self._skill_reload_channel,
            json.dumps(envelope, ensure_ascii=False),
        )
        return True

    async def _stop_listener_only(self) -> None:
        task = self._listener_task
        self._listener_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        pubsub = self._pubsub
        self._pubsub = None
        if pubsub is not None:
            try:
                await pubsub.unsubscribe()
            except Exception:
                pass
            close_fn = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
            if close_fn is not None:
                try:
                    result = close_fn()
                    if asyncio.iscoroutine(result) or hasattr(result, "__await__"):
                        await result
                except Exception:
                    pass

    async def start_listeners(
        self,
        *,
        on_cancel: CancelCallback,
        on_skill_reload: SkillReloadCallback,
    ) -> None:
        if self._closed:
            raise RuntimeError("Cannot start listeners on a closed RedisEventBus")
        await self._stop_listener_only()

        pubsub = self._redis.pubsub()
        await pubsub.subscribe(self._cancel_channel, self._skill_reload_channel)
        self._pubsub = pubsub
        self._listener_task = asyncio.create_task(
            self._listen_control_channels(
                pubsub=pubsub,
                on_cancel=on_cancel,
                on_skill_reload=on_skill_reload,
            ),
            name=f"v1-bus-listener-{self._instance_id}",
        )

    async def _listen_control_channels(
        self,
        *,
        pubsub: Any,
        on_cancel: CancelCallback,
        on_skill_reload: SkillReloadCallback,
    ) -> None:
        cancel_channel = self._cancel_channel
        reload_channel = self._skill_reload_channel
        consecutive_failures = 0

        while not self._closed:
            started = time.monotonic()
            try:
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=self._pubsub_poll_timeout_sec,
                )
                consecutive_failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                consecutive_failures += 1
                backoff = min(0.1 * (2 ** min(consecutive_failures, 5)), 2.0)
                logger.warning(
                    "Redis pubsub listener error on %s (attempt %d): %s",
                    self._instance_id,
                    consecutive_failures,
                    exc,
                )
                await asyncio.sleep(backoff)
                continue

            if message is None:
                if (time.monotonic() - started) < 0.005:
                    await asyncio.sleep(0.01)
                continue

            msg_type = _to_str(message.get("type"))
            if msg_type != "message":
                continue

            channel = _to_str(message.get("channel"))
            raw_data = _to_str(message.get("data"))
            if channel == cancel_channel:
                if raw_data:
                    try:
                        await on_cancel(raw_data)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("on_cancel callback failed for turn %s", raw_data)
            elif channel == reload_channel:
                if not raw_data:
                    continue
                try:
                    parsed = json.loads(raw_data)
                except json.JSONDecodeError:
                    logger.warning("Ignoring invalid JSON skill_reload broadcast: %r", raw_data)
                    continue
                if not isinstance(parsed, dict):
                    logger.warning("Ignoring non-object skill_reload broadcast")
                    continue
                origin = parsed.get("origin_instance_id")
                if origin is not None and str(origin) == self._instance_id:
                    continue
                try:
                    await on_skill_reload(parsed)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("on_skill_reload callback failed on %s", self._instance_id)

    async def close(self) -> None:
        self._closed = True
        await self._stop_listener_only()
        if self._owns_client and self._redis is not None:
            close_fn = getattr(self._redis, "aclose", None) or getattr(self._redis, "close", None)
            if close_fn is not None:
                try:
                    result = close_fn()
                    if asyncio.iscoroutine(result) or hasattr(result, "__await__"):
                        await result
                except Exception:
                    pass


def create_event_bus(
    *,
    redis_url: str | None = None,
    instance_id: str = "local",
    key_prefix: str = DEFAULT_KEY_PREFIX,
    async_redis_client: Any | None = None,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    maxlen: int = DEFAULT_STREAM_MAXLEN,
) -> TurnEventBusProtocol:
    """Create a Redis-backed or in-memory turn event bus.

    Uses ``RedisEventBus`` when ``async_redis_client`` or a non-empty
    ``redis_url`` is supplied; otherwise returns ``InMemoryEventBus``.
    """
    if async_redis_client is not None or (redis_url is not None and redis_url.strip()):
        return RedisEventBus(
            async_redis_client=async_redis_client,
            redis_url=redis_url.strip() if redis_url else None,
            instance_id=instance_id,
            key_prefix=key_prefix,
            ttl_seconds=ttl_seconds,
            maxlen=maxlen,
        )
    return InMemoryEventBus(instance_id=instance_id, maxlen=maxlen)
