from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import json
import math
import os
from pathlib import Path
import random
import re
import time
from threading import Lock
from typing import Any
from uuid import uuid4
from weakref import WeakKeyDictionary, WeakValueDictionary

from platformdirs import user_cache_path

from . import models
from .errors import UtuNotiError
from .models import (
    Channel, Event, EventPage, EventType, Identity, RefreshPending, Subscription, VideoList, as_utc, timestamp,
    VideoChanges, VideoPage,
)
from .storage import CacheEntry, CacheKey, Snapshot, Store
from .transport import RequestPacer, Response, Transport, cache_policy, endpoint, retry_after


_MAX_CATALOG_CURSOR_LENGTH = 12 * 1024
_MAX_MINUTE_NOTICES = 1024
_ETAG = re.compile(r'(?:W/)?"[!#-~]*"')


class _MinuteDeferred(Exception):
    pass


@dataclass
class _Flight[T]:
    task: asyncio.Task[T]
    waiters: int = 0


async def _share[K, T](
    flights: dict[K, _Flight[T]], key: K, factory: Callable[[], Coroutine[Any, Any, T]],
) -> T:
    flight = flights.get(key)
    if flight is None or flight.task.done():
        flight = _Flight(asyncio.create_task(factory()))
        flights[key] = flight
    flight.waiters += 1
    try:
        return await asyncio.shield(flight.task)
    finally:
        flight.waiters -= 1
        if not flight.waiters:
            if flights.get(key) is flight:
                del flights[key]
            if not flight.task.done():
                flight.task.cancel()
            await asyncio.gather(flight.task, return_exceptions=True)


@dataclass
class _Account:
    scope: tuple[str, str, str]
    pacer: RequestPacer = field(default_factory=RequestPacer)
    retry_at: float = 0
    background_slots: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(2))
    background_requests: dict[tuple[str, str, str | None], _Flight[tuple[object, Response, str | None]]] = field(
        default_factory=dict,
    )


_ACCOUNTS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, WeakValueDictionary[tuple[str, str, str], _Account]
] = WeakKeyDictionary()


# Keep active notices independent of client and event-loop lifetimes. Bound the
# number of remembered accounts; the service enforces the limit on every request.
_MINUTE_NOTICES: OrderedDict[tuple[str, str, str], tuple[float, float]] = OrderedDict()
_MINUTE_LOCK = Lock()


def _minute_notice(account: _Account) -> tuple[float, float]:
    with _MINUTE_LOCK:
        notice = _MINUTE_NOTICES.get(account.scope)
        if notice is not None:
            if notice[0] > time.monotonic():
                return notice
            del _MINUTE_NOTICES[account.scope]
        return 0, 0


def _remember_minute(account: _Account, retry_at: float, wall_time: float) -> None:
    delay = retry_at - wall_time
    if delay <= 0:
        return
    until = time.monotonic() + delay
    with _MINUTE_LOCK:
        existing = _MINUTE_NOTICES.get(account.scope)
        if existing is not None and existing[0] >= until:
            return
        _MINUTE_NOTICES[account.scope] = (until, retry_at)
        _MINUTE_NOTICES.move_to_end(account.scope)
        if len(_MINUTE_NOTICES) > _MAX_MINUTE_NOTICES:
            _MINUTE_NOTICES.popitem(last=False)


def _account(origin: str, identity: Identity) -> _Account:
    loop = asyncio.get_running_loop()
    accounts = _ACCOUNTS.setdefault(loop, WeakValueDictionary())
    key = (origin, *identity.account)
    current = accounts.get(key)
    if current is None:
        current = accounts[key] = _Account(key)
    return current


class UtuNotiClient:
    """Async client for one API origin and credential. Use a new client to rotate keys."""

    def __init__(
        self, *, api_key: str | None = None, base_url: str | None = None,
        registration_url: str | None = None, cache_dir: str | Path | None = None,
        timeout: float = 30, connect_timeout: float = 5, cache_entries: int = 256,
        wall_clock: Callable[[], float] = time.time,
        backoff_jitter: Callable[[float], float] | None = None,
        queue_events: int = 1000, queue_bytes: int = 4 * 1024 * 1024,
        requests_per_second: float | None = None,
    ):
        chosen_key = api_key if api_key is not None else os.environ.get("UTUNOTI_API_KEY")
        if chosen_key and not re.fullmatch(r"[\x21-\x7e]+", chosen_key):
            raise UtuNotiError("INVALID_CONFIG")
        if (
            not math.isfinite(timeout) or timeout <= 0
            or not math.isfinite(connect_timeout) or connect_timeout <= 0
            or cache_entries < 1 or queue_events < 1 or queue_bytes < 1
        ):
            raise UtuNotiError("INVALID_CONFIG")
        configured_rate = requests_per_second if requests_per_second is not None else os.getenv(
            "UTUNOTI_REQUESTS_PER_SECOND", "4",
        )
        try:
            rate = float(configured_rate)
            if isinstance(configured_rate, bool) or not math.isfinite(rate) or rate <= 0:
                raise ValueError
            request_interval = 1 / rate
            if not math.isfinite(request_interval):
                raise ValueError
        except (ValueError, TypeError, OverflowError):
            raise UtuNotiError("INVALID_CONFIG") from None
        configured_base = base_url if base_url is not None else os.getenv("UTUNOTI_BASE_URL")
        base = endpoint(configured_base) if configured_base is not None else None
        signup = registration_url if registration_url is not None else os.getenv("UTUNOTI_REGISTRATION_URL")
        if signup:
            signup = str(endpoint(signup, origin_only=False))
        elif base is not None:
            signup = str(base.with_path("/login"))
        self._transport = Transport(
            base, chosen_key or None, signup, wall_clock, connect_timeout, request_interval,
        )
        directory = Path(cache_dir).expanduser() if cache_dir is not None else user_cache_path("utunoti")
        self._store = Store(directory.resolve(), wall_clock, cache_entries)
        self._clock = wall_clock
        self._timeout = timeout
        self._jitter = backoff_jitter or (lambda upper: random.uniform(0, upper))
        self._queue_events = queue_events
        self._queue_bytes = queue_bytes
        self._loop: asyncio.AbstractEventLoop | None = None
        self._identity: Identity | None = None
        self._auth_problem: UtuNotiError | None = None
        self._auth_revision = 0
        self._subscriptions: tuple[str, tuple[Subscription, ...]] | None = None
        self._account: _Account | None = None
        self._identity_flights: dict[None, _Flight[Identity]] = {}
        self._videos: dict[CacheKey, _Flight[VideoList | RefreshPending]] = {}
        self._users: set[asyncio.Task] = set()
        self._watchers: set[asyncio.Task] = set()
        self._close_task: asyncio.Task | None = None

    def _bind(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        if self._loop is not loop:
            raise UtuNotiError("EVENT_LOOP_CHANGED")
        return loop

    def _check_open(self) -> asyncio.AbstractEventLoop:
        loop = self._bind()
        if self._close_task is not None:
            raise UtuNotiError("CLIENT_CLOSED")
        return loop

    async def __aenter__(self) -> UtuNotiClient:
        self._check_open()
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        self._bind()
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close(asyncio.current_task()))
        await asyncio.shield(self._close_task)

    async def _close(self, caller: asyncio.Task | None) -> None:
        tasks = (self._users | self._watchers
                 | {flight.task for flight in self._identity_flights.values()}
                 | {flight.task for flight in self._videos.values()})
        tasks.discard(caller)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await self._transport.aclose()
        finally:
            await self._store.aclose()

    @asynccontextmanager
    async def _operation(self):
        self._check_open()
        task = asyncio.current_task()
        assert task is not None
        self._users.add(task)
        try:
            yield
        finally:
            self._users.discard(task)

    def _invalidate_auth(self, error: UtuNotiError) -> None:
        self._identity = None
        self._subscriptions = None
        self._auth_problem = error
        self._auth_revision += 1
        for watcher in self._watchers:
            if watcher is not asyncio.current_task():
                watcher.cancel()

    async def _verify(self) -> Identity:
        try:
            response = await self._transport.request("GET", "/v1/me", timeout=self._timeout)
        except UtuNotiError:
            if self._transport.api_key is None:
                raise UtuNotiError("API_KEY_REQUIRED", registration_url=self._transport.signup) from None
            raise
        if self._transport.api_key is None and response.status != 401:
            raise UtuNotiError("API_KEY_REQUIRED", registration_url=self._transport.signup)
        if response.status != 200:
            raise self._checked_problem(response)
        body = self._body(response)
        try:
            identity = Identity(*(models.field(body, key) for key in (
                "environment_id", "account_id", "notification_stream_id",
            )))
        except ValueError:
            raise UtuNotiError("PROTOCOL_ERROR", status=response.status) from None
        await self._store.call(self._store.db)
        self._identity = identity
        self._auth_problem = None
        self._account = _account(str(self._transport.base), identity)
        self._transport.set_pacer(self._account.pacer)
        return identity

    async def _me(self) -> Identity:
        if self._identity is None:
            return await _share(self._identity_flights, None, self._verify)
        return self._identity

    async def me(self) -> Identity:
        async with self._operation():
            return await self._me()

    def _checked_problem(self, response: Response) -> UtuNotiError:
        error = self._transport.problem(response)
        if response.status == 401:
            self._invalidate_auth(error)
        return error

    def _guard_auth(self, revision: int) -> None:
        if revision != self._auth_revision:
            error = self._auth_problem
            raise UtuNotiError(error.code if error else "INVALID_API_KEY",
                               status=401, registration_url=error.registration_url if error else None)

    def _clean(self, obj: object, status: int | None = None) -> None:
        if isinstance(obj, str) and self._transport.contains_key(obj):
            raise UtuNotiError("PROTOCOL_ERROR", status=status)
        if isinstance(obj, dict):
            for key, value in obj.items():
                self._clean(key, status)
                self._clean(value, status)
        if isinstance(obj, list):
            for value in obj:
                self._clean(value, status)

    def _body(self, response: Response) -> dict:
        body = response.body()
        try:
            self._clean(body, response.status)
        except RecursionError:
            raise UtuNotiError("PROTOCOL_ERROR", status=response.status) from None
        return body

    async def _verified_before(self, deadline: float) -> Identity:
        try:
            async with asyncio.timeout_at(deadline):
                return await self._me()
        except TimeoutError:
            raise UtuNotiError("TIMEOUT") from None

    async def _account_request(
        self, account: _Account, revision: int, deadline: float, method: str, path: str,
        *, payload: dict | None = None, query: dict[str, str] | None = None, etag: str | None = None,
    ) -> Response:
        loop = asyncio.get_running_loop()

        def before_send() -> None:
            self._guard_auth(revision)
            if _minute_notice(account)[0]:
                raise _MinuteDeferred

        while True:
            self._guard_auth(revision)
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise UtuNotiError("TIMEOUT")
            until, retry = _minute_notice(account)
            wait = until - time.monotonic()
            if wait > 0:
                if wait >= remaining:
                    raise UtuNotiError(
                        "LIST_RATE_LIMIT", status=403, rate_limit_scope="account_minute", retry_at=as_utc(retry),
                    )
                await asyncio.sleep(wait)
                continue
            try:
                response = await self._transport.request(
                    method, path, timeout=remaining, payload=payload, query=query, etag=etag, before_send=before_send,
                )
            except _MinuteDeferred:
                continue
            if response.status == 403:
                error = self._transport.problem(response)
                if error.rate_limit_scope == "account_minute" and error.retry_at is not None:
                    _remember_minute(account, error.retry_at.timestamp(), self._clock())
            return response

    async def _call_response(
        self, method: str, path: str, expected: set[int], payload: dict | None = None,
        *, query: dict[str, str] | None = None,
    ) -> Response:
        deadline = self._check_open().time() + self._timeout
        await self._verified_before(deadline)
        revision = self._auth_revision
        account = self._account
        assert account is not None
        response = await self._account_request(account, revision, deadline, method, path, payload=payload, query=query)
        if response.status not in expected:
            raise self._checked_problem(response)
        self._guard_auth(revision)
        return response

    async def _call[T](
        self, method: str, path: str, expected: set[int],
        decoder: Callable[[dict], T], payload: dict | None = None, *, query: dict[str, str] | None = None,
    ) -> T:
        response = await self._call_response(method, path, expected, payload, query=query)
        try:
            return decoder(self._body(response) if response.status != 204 else {})
        except ValueError:
            raise UtuNotiError("PROTOCOL_ERROR", status=response.status) from None

    async def resolve_channel(self, channel_input: str) -> Channel:
        async with self._operation():
            if (not isinstance(channel_input, str) or not channel_input.strip()
                or self._transport.contains_key(channel_input)):
                raise UtuNotiError("INVALID_ARGUMENT")
            return await self._call("POST", "/v1/channels/resolve", {200}, models.channel,
                                    {"input": channel_input.strip()})

    async def get_account_quota(self) -> models.AccountQuota:
        """Read the current account's video-list quota snapshot."""
        async with self._operation():
            return await self._call("GET", "/v1/usage", {200}, models.account_quota)

    async def list_subscriptions(self) -> tuple[Subscription, ...]:
        async with self._operation():
            deadline = self._check_open().time() + self._timeout
            await self._verified_before(deadline)
            revision = self._auth_revision
            account = self._account
            assert account is not None
            candidate = self._subscriptions
            response = await self._account_request(
                account, revision, deadline, "GET", "/v1/subscriptions", etag=candidate[0] if candidate else None,
            )
            if response.status == 304 and candidate is None:
                response = await self._account_request(account, revision, deadline, "GET", "/v1/subscriptions")
            if response.status not in (200, 304):
                raise self._checked_problem(response)
            self._guard_auth(revision)
            if response.status == 304:
                validator = response.headers.get("ETag")
                if candidate is None or (validator is not None
                    and validator.removeprefix("W/") != candidate[0].removeprefix("W/")):
                    raise UtuNotiError("PROTOCOL_ERROR", status=304)
                return candidate[1]
            try:
                items = tuple(map(models.subscription, models.items(self._body(response))))
            except ValueError:
                raise UtuNotiError("PROTOCOL_ERROR", status=200) from None
            validator = self._etag(response)
            if self._subscriptions is candidate:
                self._subscriptions = (validator, items) if validator is not None else None
            return items

    def _etag(self, response: Response) -> str | None:
        tag = response.headers.get("ETag")
        return tag if tag is not None and _ETAG.fullmatch(tag) and not self._transport.contains_key(tag) else None

    def _check_channel(self, channel_id: str) -> None:
        if not models.valid_channel(channel_id) or self._transport.contains_key(channel_id):
            raise UtuNotiError("INVALID_ARGUMENT")

    async def subscribe(self, channel_id: str) -> Subscription:
        async with self._operation():
            self._check_channel(channel_id)
            return await self._call("POST", "/v1/subscriptions", {200, 201}, models.subscription,
                                    {"channel_id": channel_id})

    async def unsubscribe(self, channel_id: str) -> None:
        async with self._operation():
            self._check_channel(channel_id)
            await self._call("DELETE", f"/v1/subscriptions/{channel_id}", {204}, lambda body: None)

    async def get_videos(self, channel_id: str) -> VideoList | RefreshPending:
        async with self._operation():
            self._check_channel(channel_id)
            return await self._get_videos(channel_id)

    async def get_video_page(self, channel_id: str, cursor: str | None = None) -> VideoPage | RefreshPending:
        """Read up to 50 currently available videos directly from the service."""
        async with self._operation():
            self._check_channel(channel_id)
            query = None if cursor is None else {"cursor": self._catalog_cursor(cursor)}
            response = await self._call_response(
                "GET", f"/v1/channels/{channel_id}/videos/page", {200, 202}, query=query,
            )
            raw = self._body(response)
            try:
                if response.status == 202:
                    if raw.get("code") != "LIST_REFRESH_PENDING":
                        raise ValueError("refresh status")
                    retry = retry_after(response.headers, raw, self._clock())
                    return RefreshPending(as_utc(retry if retry is not None else self._clock() + self._backoff(0)))
                return models.video_page(raw, channel_id)
            except ValueError:
                raise UtuNotiError("PROTOCOL_ERROR", status=response.status) from None

    async def get_video_changes(self, channel_id: str, cursor: str) -> VideoChanges:
        """Read a page of catalog changes after a cursor returned by the service."""
        async with self._operation():
            self._check_channel(channel_id)
            return await self._call(
                "GET", f"/v1/channels/{channel_id}/video-changes", {200},
                lambda body: models.video_changes(body, channel_id), query={"cursor": self._catalog_cursor(cursor)},
            )

    def _catalog_cursor(self, cursor: str) -> str:
        if (
            not isinstance(cursor, str)
            or not 1 <= len(cursor) <= _MAX_CATALOG_CURSOR_LENGTH
            or self._transport.contains_key(cursor)
        ):
            raise UtuNotiError("INVALID_ARGUMENT")
        return cursor

    async def _get_videos(
        self, channel_id: str, *, force: bool = False, background: bool = False,
    ) -> VideoList | RefreshPending:
        loop = self._check_open()
        deadline = loop.time() + self._timeout
        identity = await self._verified_before(deadline)
        key = (*identity.account, channel_id)
        revision = self._auth_revision
        snapshot = await self._store.call(self._store.snapshot, key)
        self._guard_auth(revision)
        entry = snapshot.entry
        if not force and entry and min(entry.soft, entry.hard) > self._clock():
            return self._decode_cached(entry, channel_id)
        account = self._account
        assert account is not None
        return await _share(self._videos, key, lambda: self._refresh(
            key, account, revision, deadline, force=force, background=background,
        ))

    @staticmethod
    def _decode_cached(entry: CacheEntry, channel_id: str) -> VideoList:
        try:
            return models.videos(models.object_value(json.loads(entry.body)), channel_id)
        except (ValueError, RecursionError):
            raise UtuNotiError("STORAGE_ERROR") from None

    def _backoff(self, attempt: int) -> float:
        return self._jitter(min(30.0, 0.5 * 2 ** min(attempt, 6)))

    async def _retry_wait(self, retry: float, deadline: float) -> bool:
        remaining = deadline - asyncio.get_running_loop().time()
        delay = max(0.0, retry - self._clock())
        if delay >= remaining:
            return False
        await asyncio.sleep(delay)
        return True

    async def _request_list(
        self, key: CacheKey, account: _Account, revision: int, deadline: float,
        candidate: CacheEntry | None, background: bool,
    ) -> tuple[Response, str | None]:
        loop = asyncio.get_running_loop()
        waited_until = 0.0
        while True:
            retry = account.retry_at
            if retry > max(waited_until, self._clock()):
                if not await self._retry_wait(retry, deadline):
                    raise UtuNotiError("LIST_RATE_LIMIT", status=403, retry_at=as_utc(retry))
                waited_until = retry
                if account.retry_at > retry:
                    continue
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise UtuNotiError("TIMEOUT")
            if not background:
                self._guard_auth(revision)
                etag = candidate.etag if candidate and candidate.hard > self._clock() else None
                return await self._send_list(key[2], account, revision, deadline, etag), etag
            try:
                async with asyncio.timeout_at(deadline):
                    async with account.background_slots:
                        if account.retry_at > max(waited_until, self._clock()):
                            continue
                        self._guard_auth(revision)
                        etag = candidate.etag if candidate and candidate.hard > self._clock() else None
                        return await self._send_list(key[2], account, revision, deadline, etag), etag
            except TimeoutError:
                raise UtuNotiError("TIMEOUT") from None

    async def _send_list(
        self, channel_id: str, account: _Account, revision: int, deadline: float, etag: str | None,
    ) -> Response:
        response = await self._account_request(
            account, revision, deadline, "GET", f"/v1/channels/{channel_id}/videos", etag=etag,
        )
        if response.status == 403:
            error = self._transport.problem(response)
            if error.code == "LIST_RATE_LIMIT" and error.rate_limit_scope is None:
                when = error.retry_at.timestamp() if error.retry_at else self._clock() + self._backoff(0)
                account.retry_at = max(account.retry_at, when)
        return response

    async def _background_list(
        self, key: CacheKey, account: _Account, revision: int, deadline: float,
        candidate: CacheEntry | None,
    ) -> tuple[Response, str | None]:
        # Clients with verified matching accounts can share a background request
        # when their cached validators match. Each client writes its own snapshot.
        validator = candidate.etag if candidate and candidate.hard > self._clock() else None
        flight_key = (str(self._transport.base), key[2], validator)

        async def fetch() -> tuple[object, Response, str | None]:
            response, etag = await self._request_list(key, account, revision, deadline, candidate, True)
            return self, response, etag

        owner, response, etag = await _share(account.background_requests, flight_key, fetch)
        if owner is not self and response.status == 401:
            # The shared request used a different API key. Confirm rejection using our own.
            return await self._request_list(key, account, revision, deadline, candidate, True)
        return response, etag

    async def _refresh(
        self, key: CacheKey, account: _Account, revision: int, deadline: float,
        *, force: bool, background: bool,
    ) -> VideoList | RefreshPending:
        snapshot = await self._store.call(self._store.snapshot, key)
        self._guard_auth(revision)
        entry = snapshot.entry
        if not force and entry and min(entry.soft, entry.hard) > self._clock():
            return self._decode_cached(entry, key[2])
        unconditional = False
        for attempt in range(3):
            cached = None if unconditional else snapshot.entry
            try:
                if background:
                    response, etag = await self._background_list(key, account, revision, deadline, cached)
                else:
                    response, etag = await self._request_list(key, account, revision, deadline, cached, False)
            except UtuNotiError as exc:
                if exc.code not in {"NETWORK_ERROR", "TIMEOUT"}:
                    raise
                outcome: UtuNotiError | RefreshPending = exc
            else:
                if response.status == 401:
                    raise self._checked_problem(response)
                self._guard_auth(revision)
                if response.status == 200:
                    return await self._accept_videos(key, snapshot, response, revision)
                if response.status == 304:
                    result = await self._accept_304(key, snapshot, response, etag, revision)
                    if result is not None:
                        return result
                    snapshot = await self._store.call(self._store.snapshot, key)
                    self._guard_auth(revision)
                    entry = snapshot.entry
                    if entry and min(entry.soft, entry.hard) > self._clock():
                        return self._decode_cached(entry, key[2])
                    if unconditional or etag is None or attempt == 2:
                        raise UtuNotiError("PROTOCOL_ERROR", status=304)
                    unconditional = True
                    continue
                if response.status == 202:
                    body = response.optional_body()
                    if body.get("code") != "LIST_REFRESH_PENDING":
                        raise UtuNotiError("PROTOCOL_ERROR", status=202)
                    when = retry_after(response.headers, body, self._clock())
                    if when is None:
                        when = self._clock() + self._backoff(attempt)
                    outcome = RefreshPending(as_utc(when))
                else:
                    error = self._checked_problem(response)
                    if (error.status == 403 and error.code == "LIST_RATE_LIMIT"
                        and error.rate_limit_scope is None and error.retry_at is None):
                        error = UtuNotiError(error.code, status=error.status, retry_at=as_utc(account.retry_at))
                    if error.status != 503 or (error.retry_at is None and error.code != "SERVICE_UNAVAILABLE"):
                        raise error
                    outcome = error
            retry = outcome.retry_at
            when = retry.timestamp() if retry else self._clock() + self._backoff(attempt)
            if attempt == 2 or not await self._retry_wait(when, deadline):
                if isinstance(outcome, RefreshPending):
                    return outcome
                raise outcome
            self._guard_auth(revision)
            snapshot = await self._store.call(self._store.snapshot, key)
        raise AssertionError("list attempts")

    async def _accept_videos(
        self, key: CacheKey, snapshot: Snapshot, response: Response, revision: int,
    ) -> VideoList:
        body = self._body(response)
        try:
            result = models.videos(body, key[2])
        except ValueError:
            raise UtuNotiError("PROTOCOL_ERROR", status=200) from None
        hard = timestamp(response.headers.get("UtuNoti-Data-Expires-At"))
        if hard is not None and hard <= self._clock():
            raise UtuNotiError("PROTOCOL_ERROR", status=200)
        entry = None
        if hard is not None:
            soft, discard = cache_policy(response.headers, response.sent, response.received, hard)
            etag = self._etag(response)
            if not discard:
                entry = CacheEntry(json.dumps(body, ensure_ascii=True), etag, soft, hard, uuid4().hex)
        await self._store.call(self._store.replace, key, snapshot, entry)
        self._guard_auth(revision)
        if hard is not None and hard <= self._clock():
            raise UtuNotiError("PROTOCOL_ERROR", status=200)
        return result

    async def _accept_304(
        self, key: CacheKey, snapshot: Snapshot, response: Response, etag: str | None, revision: int,
    ) -> VideoList | None:
        previous = snapshot.entry
        if etag is None or previous is None:
            return None
        returned_etag = response.headers.get("ETag")
        if returned_etag is not None and returned_etag.removeprefix("W/") != etag.removeprefix("W/"):
            raise UtuNotiError("PROTOCOL_ERROR", status=304)
        hard_header = response.headers.get("UtuNoti-Data-Expires-At")
        hard = timestamp(hard_header) if hard_header is not None else previous.hard
        if hard is None or min(hard, previous.hard) <= self._clock():
            return None
        soft, discard = cache_policy(response.headers, response.sent, response.received, hard)
        if await self._store.call(self._store.revalidate, key, snapshot, soft, hard, discard):
            self._guard_auth(revision)
            if hard > self._clock():
                return self._decode_cached(previous, key[2])
        return None

    def _consumer_name(self, consumer_id: str | None) -> str:
        if consumer_id is None:
            return "default"
        if (not isinstance(consumer_id, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", consumer_id)
            or self._transport.contains_key(consumer_id)):
            raise UtuNotiError("INVALID_ARGUMENT")
        return consumer_id

    @staticmethod
    def _event_types(event_types: Sequence[EventType] | None) -> tuple[EventType, ...] | None:
        if event_types is None:
            return None
        if not isinstance(event_types, Sequence) or isinstance(event_types, (str, bytes, bytearray)):
            raise UtuNotiError("INVALID_ARGUMENT")
        selection = tuple(event_types)
        if any(kind not in ("video.published", "video.updated") for kind in selection):
            raise UtuNotiError("INVALID_ARGUMENT")
        return tuple(dict.fromkeys(selection))

    def _event_cursor(self, cursor: str) -> str:
        if not isinstance(cursor, str) or not cursor or self._transport.contains_key(cursor):
            raise UtuNotiError("INVALID_ARGUMENT")
        return cursor

    async def _configure_events(
        self, consumer_id: str, event_types: tuple[EventType, ...],
    ) -> tuple[str, dict[str, int]]:
        def decode(body: dict) -> tuple[str, dict[str, int]]:
            boundaries = models.object_value(body.get("enabled_after"))
            if body.get("consumer_id") != consumer_id or boundaries.keys() != set(event_types):
                raise ValueError("consumer configuration")
            return models.field(body, "resume_cursor"), {
                kind: models.event_sequence(position) for kind, position in boundaries.items()
            }

        return await self._call("PUT", "/v1/events/consumer", {200}, decode,
                                {"consumer_id": consumer_id, "event_types": event_types})

    async def configure_event_types(
        self, event_types: Sequence[EventType], *, consumer_id: str | None = None,
    ) -> None:
        """Set the active types for a durable consumer before watching or recovering."""
        async with self._operation():
            selection = self._event_types(event_types)
            if selection is None:
                raise UtuNotiError("INVALID_ARGUMENT")
            await self._configure_events(self._consumer_name(consumer_id), selection)

    async def pull_events(
        self, *, event_types: Sequence[EventType] | None = None, consumer_id: str | None = None,
        cursor: str | None = None, limit: int | None = None,
    ) -> EventPage:
        """Read a page of retained events without advancing the consumer's recovery checkpoint."""
        async with self._operation():
            payload: dict[str, object] = {"consumer_id": self._consumer_name(consumer_id)}
            selection = self._event_types(event_types)
            if selection is not None:
                payload["event_types"] = selection
            if cursor is not None:
                payload["cursor"] = self._event_cursor(cursor)
            if limit is not None:
                if type(limit) is not int or not 1 <= limit <= 100:
                    raise UtuNotiError("INVALID_ARGUMENT")
                payload["limit"] = limit
            return await self._call("POST", "/v1/events/pull", {200}, models.event_page, payload)

    async def ack_events(self, cursor: str, *, consumer_id: str | None = None) -> None:
        """Confirm a complete page after successfully processing its events."""
        def confirmed(body: dict) -> None:
            if body.get("confirmed") is not True:
                raise ValueError("confirmation")

        async with self._operation():
            await self._call("POST", "/v1/events/ack", {200}, confirmed, {
                "consumer_id": self._consumer_name(consumer_id), "cursor": self._event_cursor(cursor),
            })

    async def watch(
        self, handler: Callable[[Event], Awaitable[None]], *,
        event_types: Sequence[EventType] | None = None, consumer_id: str | None = None,
    ) -> None:
        """Receive video events, optionally selecting types for a durable consumer."""
        from .watch import watch
        selection = self._event_types(event_types)
        name = self._consumer_name(consumer_id) if consumer_id is not None or selection is not None else None
        await watch(self, handler, selection, name)
