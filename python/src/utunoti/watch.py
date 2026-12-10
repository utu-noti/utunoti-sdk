from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING

import aiohttp

from . import models
from .errors import UtuNotiError
from .models import Event, EventType, Identity, RefreshPending
from .storage import StreamState

if TYPE_CHECKING:
    from .client import UtuNotiClient


class _Reconnect(Exception):
    def __init__(self, retry_at: float | None = None):
        self.retry_at = retry_at


@contextmanager
def _stream_lock(directory: Path, identity: Identity) -> Iterator[None]:
    name = sha256(json.dumps(identity.stream).encode()).hexdigest()
    try:
        fd = os.open(directory / f"stream-{name}.lock", os.O_CREAT | os.O_RDWR, 0o600)
    except OSError:
        raise UtuNotiError("STORAGE_ERROR") from None
    try:
        if os.name == "nt":
            import msvcrt

            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            except PermissionError:
                raise UtuNotiError("STREAM_BUSY") from None
        else:
            import fcntl

            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise UtuNotiError("STREAM_BUSY") from None
        yield
    except OSError:
        raise UtuNotiError("STORAGE_ERROR") from None
    finally:
        os.close(fd)


@dataclass(frozen=True)
class _Queued:
    cursor: str
    event: Event
    size: int
    deliver: bool


class _Buffer:
    def __init__(self, capacity: int, byte_limit: int):
        self.queue: asyncio.Queue[_Queued] = asyncio.Queue(maxsize=capacity)
        self.byte_limit = byte_limit
        self.size = 0

    def put(self, message: _Queued) -> None:
        if self.queue.full() or self.size + message.size > self.byte_limit:
            raise _Reconnect()
        self.queue.put_nowait(message)
        self.size += message.size

    async def pop(self) -> _Queued:
        message = await self.queue.get()
        self.size -= message.size
        return message


async def _message(
    client: UtuNotiClient, ws: aiohttp.ClientWebSocketResponse,
) -> tuple[dict, int]:
    try:
        while True:
            # The core pings every 30 seconds. Keep receiving even while a callback awaits.
            msg = await ws.receive(timeout=45)
            if msg.type is aiohttp.WSMsgType.PING:
                await ws.pong(msg.data)
                continue
            if msg.type is aiohttp.WSMsgType.PONG:
                continue
            if msg.type is aiohttp.WSMsgType.TEXT:
                try:
                    body = models.object_value(json.loads(msg.data))
                    client._clean(body)
                    return body, len(msg.data.encode("utf-8"))
                except (ValueError, UnicodeError, RecursionError):
                    raise UtuNotiError("PROTOCOL_ERROR") from None
            code = ws.close_code
            if (msg.type is aiohttp.WSMsgType.CLOSE
                and code == aiohttp.WSCloseCode.POLICY_VIOLATION
                and msg.extra == "API key is no longer authorized"):
                raise UtuNotiError("INVALID_API_KEY", status=401)
            if code == aiohttp.WSCloseCode.MESSAGE_TOO_BIG:
                raise _Reconnect()
            if msg.type is aiohttp.WSMsgType.BINARY or code in {
                aiohttp.WSCloseCode.PROTOCOL_ERROR, aiohttp.WSCloseCode.UNSUPPORTED_DATA,
                aiohttp.WSCloseCode.INVALID_TEXT, aiohttp.WSCloseCode.POLICY_VIOLATION,
            }:
                raise UtuNotiError("PROTOCOL_ERROR")
            raise _Reconnect()
    except (aiohttp.ClientError, OSError, TimeoutError):
        raise _Reconnect() from None


async def _send(ws: aiohttp.ClientWebSocketResponse, frame: dict) -> None:
    try:
        await ws.send_json(frame)
    except (aiohttp.ClientError, OSError, TimeoutError):
        raise _Reconnect() from None


async def _reader(
    client: UtuNotiClient, ws: aiohttp.ClientWebSocketResponse, buffer: _Buffer,
    enabled_after: dict[str, int] | None,
) -> None:
    while True:
        body, size = await _message(client, ws)
        try:
            if body.get("type") != "event":
                raise ValueError("message type")
            cursor = models.field(body, "cursor")
            event = models.event(models.object_value(body.get("event")))
            deliver = True
            if enabled_after is not None and event.type != "channel.list_changed":
                position = models.event_sequence(body.get("sequence"))
                boundary = enabled_after.get(event.type)
                deliver = boundary is not None and position > boundary
        except ValueError:
            raise UtuNotiError("PROTOCOL_ERROR") from None
        buffer.put(_Queued(cursor, event, size, deliver))


_TRANSIENT = {"NETWORK_ERROR", "TIMEOUT", "SERVICE_UNAVAILABLE", "LIST_RATE_LIMIT"}


@dataclass
class _Rebuild:
    anchor: str | None = None
    channels: tuple[str, ...] | None = None
    completed: set[str] = field(default_factory=set)

    def reset(self, anchor: str | None) -> None:
        self.anchor = anchor
        self.channels = None
        self.completed.clear()


async def _retry_minute[T](client: UtuNotiClient, fetch: Callable[[], Awaitable[T]]) -> T:
    while True:
        try:
            return await fetch()
        except UtuNotiError as exc:
            if exc.rate_limit_scope != "account_minute" or exc.retry_at is None:
                raise
            await asyncio.sleep(max(0.0, exc.retry_at.timestamp() - client._clock()))


async def _rebuild(client: UtuNotiClient, identity: Identity, anchor: str, progress: _Rebuild) -> None:
    if progress.anchor != anchor:
        progress.reset(anchor)
        await asyncio.sleep(client._jitter(5.0))

    async def refill(channel_id: str) -> None:
        result = await _retry_minute(client, lambda: client._get_videos(channel_id, force=True, background=True))
        if isinstance(result, RefreshPending):
            raise _Reconnect(result.retry_at.timestamp())
        progress.completed.add(channel_id)

    try:
        if progress.channels is None:
            subscriptions = await _retry_minute(client, client.list_subscriptions)
            progress.channels = tuple(item.channel_id for item in subscriptions)
        requests = [asyncio.create_task(refill(channel)) for channel in progress.channels
                    if channel not in progress.completed]
        try:
            await asyncio.gather(*requests)
        finally:
            for request in requests:
                if not request.done():
                    request.cancel()
            await asyncio.gather(*requests, return_exceptions=True)
    except UtuNotiError as exc:
        if exc.code not in _TRANSIENT and not (exc.status == 503 and exc.retry_at):
            raise
        raise _Reconnect(exc.retry_at.timestamp() if exc.retry_at else None) from None
    await client._store.call(client._store.set_stream, identity, StreamState(anchor, False, None))
    progress.reset(None)


async def _consume(
    client: UtuNotiClient, identity: Identity, ws: aiohttp.ClientWebSocketResponse,
    buffer: _Buffer, handler: Callable[[Event], Awaitable[None]], anchor: str | None,
    auth_revision: int, progress: _Rebuild,
) -> None:
    store = client._store
    if anchor is not None:
        await _rebuild(client, identity, anchor, progress)
    while True:
        entry = await buffer.pop()
        event = entry.event
        duplicate = await store.call(store.seen, identity, event.event_id)
        client._guard_auth(auth_revision)
        invalidate = None
        if not duplicate:
            if event.type == "channel.list_changed":
                invalidate = event.channel_id
            elif entry.deliver:
                try:
                    await handler(event)
                except Exception:
                    raise UtuNotiError("HANDLER_ERROR") from None
        client._guard_auth(auth_revision)
        await store.call(store.complete_event, identity, entry.cursor, event.event_id, invalidate)
        client._guard_auth(auth_revision)
        await _send(ws, {"type": "ack", "cursor": entry.cursor})


async def _connected(
    client: UtuNotiClient, identity: Identity, ws: aiohttp.ClientWebSocketResponse,
    handler: Callable[[Event], Awaitable[None]], auth_revision: int,
    enabled_after: dict[str, int] | None, progress: _Rebuild,
) -> bool:
    store = client._store
    state = await store.call(store.stream_state, identity)
    await _send(ws, {"type": "resume", "cursor": state.resume_cursor})
    try:
        async with asyncio.timeout(10):
            body, _ = await _message(client, ws)
    except TimeoutError:
        raise _Reconnect() from None
    if body.get("type") == "resume_unavailable":
        progress.reset(None)
        await store.call(store.set_stream, identity, StreamState(None, True, None))
        # When the core has already refused a null cursor, back off before another attempt.
        return state.resume_cursor is not None
    try:
        if body.get("type") != "ready":
            raise ValueError("message type")
        cursor = models.field(body, "cursor")
        if state.resume_cursor is not None and cursor != state.resume_cursor:
            raise ValueError("resume cursor")
    except ValueError:
        raise UtuNotiError("PROTOCOL_ERROR") from None
    state = StreamState(None, True, cursor) if state.rebuilding else StreamState(cursor, False, None)
    await store.call(store.set_stream, identity, state)
    buffer = _Buffer(client._queue_events, client._queue_bytes)
    reader = asyncio.create_task(_reader(client, ws, buffer, enabled_after))
    consumer = asyncio.create_task(
        _consume(client, identity, ws, buffer, handler, state.anchor, auth_revision, progress),
    )
    try:
        done, _ = await asyncio.wait((reader, consumer), return_when=asyncio.FIRST_COMPLETED)
        errors = [task.exception() for task in done]
        for error in errors:
            if isinstance(error, UtuNotiError):
                raise error
        for error in errors:
            if error is not None:
                raise error
        raise _Reconnect()
    finally:
        for task in (reader, consumer):
            task.cancel()
        await asyncio.gather(reader, consumer, return_exceptions=True)


async def _run_watch(
    client: UtuNotiClient, identity: Identity, handler: Callable[[Event], Awaitable[None]],
    auth_revision: int, enabled_after: dict[str, int] | None,
) -> None:
    attempt = 0
    progress = _Rebuild()
    while True:
        client._check_open()
        client._guard_auth(auth_revision)
        started = asyncio.get_running_loop().time()
        retry_at = None
        try:
            # Allow control frames even when a deliberately small event buffer is configured.
            ws = await client._transport.websocket(max(4096, client._queue_bytes + 1))
            async with ws:
                if await _connected(client, identity, ws, handler, auth_revision, enabled_after, progress):
                    attempt = 0
                    continue
        except _Reconnect as exc:
            retry_at = exc.retry_at
        except UtuNotiError as exc:
            if exc.status == 401:
                client._invalidate_auth(exc)
                raise
            if exc.code not in _TRANSIENT | {"WS_CONNECTION_LIMIT"} and not (
                exc.status == 503 and exc.retry_at
            ):
                raise
            retry_at = exc.retry_at.timestamp() if exc.retry_at else None
        if asyncio.get_running_loop().time() - started >= 45:
            attempt = 0
        delay = client._backoff(attempt) if retry_at is None else max(0, retry_at - client._clock())
        await asyncio.sleep(delay)
        attempt += 1


async def watch(
    client: UtuNotiClient, handler: Callable[[Event], Awaitable[None]],
    event_types: tuple[EventType, ...] | None, consumer_id: str | None,
) -> None:
    client._check_open()
    if not callable(handler):
        raise UtuNotiError("INVALID_ARGUMENT")
    watcher = asyncio.current_task()
    assert watcher is not None
    client._watchers.add(watcher)
    revision = client._auth_revision
    try:
        identity = await client._me()
        revision = client._auth_revision
        if consumer_id is not None:
            scope = json.dumps([identity.notification_stream_id, consumer_id], separators=(",", ":"))
            identity = replace(identity, notification_stream_id=scope)
        store = client._store
        with _stream_lock(store.directory, identity):
            try:
                enabled_after = None
                if event_types is not None:
                    assert consumer_id is not None
                    resume_cursor, enabled_after = await client._configure_events(consumer_id, event_types)
                    state = await store.call(store.stream_state, identity)
                    if state.cursor is None and not state.rebuilding:
                        await store.call(store.set_stream, identity, StreamState(resume_cursor, False, None))
                await _run_watch(client, identity, handler, revision, enabled_after)
            finally:
                # A cancelled executor future may have already started a SQLite transaction.
                # Wait for it before another watcher can acquire the stream lock.
                await store.call(lambda: None)
    except asyncio.CancelledError:
        client._guard_auth(revision)
        raise
    finally:
        client._watchers.discard(watcher)
