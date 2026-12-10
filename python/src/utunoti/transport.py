from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from ipaddress import ip_address
import json
import re

import aiohttp
from multidict import CIMultiDict
from yarl import URL

from .errors import UtuNotiError
from .models import as_utc, object_value, timestamp


MAX_BODY = 1024 * 1024
HTTP_REDIRECTS = {301, 302, 303, 307, 308}


def endpoint(value: str, *, loopback_http: bool = True, origin_only: bool = True) -> URL:
    try:
        if any(c.isspace() or ord(c) < 32 for c in value):
            raise ValueError
        url = URL(value)
        host = url.host
        if (not host or url.user is not None or url.password is not None
            or url.fragment or (origin_only and (url.path != "/" or url.query_string))):
            raise ValueError
        _ = url.port  # Validate the port before any network activity.
        if url.scheme == "https":
            return url.origin() if origin_only else url
        if url.scheme == "http" and loopback_http:
            if host == "localhost" or ip_address(host).is_loopback:
                return url.origin() if origin_only else url
    except (TypeError, ValueError, UnicodeError):
        pass
    raise UtuNotiError("INVALID_CONFIG") from None


def http_date(value: str | None) -> float | None:
    if value:
        try:
            date = parsedate_to_datetime(value)
            return date.astimezone(timezone.utc).timestamp() if date.tzinfo else None
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    return None


def retry_after(headers: Mapping[str, str], body: dict, now: float) -> float | None:
    retry = timestamp(body.get("retry_at"))
    header = headers.get("Retry-After", "").strip()
    header_time = now + int(header) if re.fullmatch(r"[0-9]{1,10}", header) else http_date(header)
    times = [time for time in (retry, header_time) if time is not None]
    return max(times, default=None)


def cache_policy(
    headers: Mapping[str, str], sent: float, received: float, hard: float,
) -> tuple[float, bool]:
    directives = {}
    for part in headers.get("Cache-Control", "").split(","):
        name, _, value = part.strip().partition("=")
        directives[name.lower()] = value.strip().strip('"')
    raw_age = headers.get("Age", "")
    age = int(raw_age) if re.fullmatch(r"[0-9]{1,10}", raw_age) else 0
    date = http_date(headers.get("Date"))
    corrected_age = max(age + max(0, received - sent), max(0, received - date) if date else 0)
    raw_max_age = directives.get("max-age", "60")
    lifetime = int(raw_max_age) if re.fullmatch(r"[0-9]{1,10}", raw_max_age) else 0
    if "no-cache" in directives:
        lifetime = 0
    return min(hard, received + max(0, lifetime - corrected_age)), "no-store" in directives


@dataclass
class Response:
    status: int
    headers: CIMultiDict[str]
    raw: bytes | None
    sent: float
    received: float

    def body(self) -> dict:
        try:
            return object_value(json.loads(self.raw or b""))
        except (ValueError, UnicodeError, RecursionError):
            raise UtuNotiError("PROTOCOL_ERROR", status=self.status) from None

    def optional_body(self) -> dict:
        try:
            return self.body()
        except UtuNotiError:
            return {}


class RequestPacer:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._next_send = 0.0

    def defer_until(self, when: float) -> None:
        self._next_send = max(self._next_send, when)

    async def acquire(self, interval: float) -> float:
        loop = asyncio.get_running_loop()
        async with self._lock:
            while (delay := self._next_send - loop.time()) > 0:
                await asyncio.sleep(delay)
            self._next_send = loop.time() + interval
            return self._next_send


class Transport:
    def __init__(self, base: URL | None, api_key: str | None, signup: str | None,
                 clock: Callable[[], float], connect_timeout: float, request_interval: float):
        self.base = base
        self.api_key = api_key
        self.signup = signup
        self.clock = clock
        self.connect_timeout = connect_timeout
        self.session: aiohttp.ClientSession | None = None
        self._request_interval = request_interval
        self._pacer = RequestPacer()
        self._next_local_send = 0.0

    def set_pacer(self, pacer: RequestPacer) -> None:
        pacer.defer_until(self._next_local_send)
        self._pacer = pacer

    async def _pace(self) -> None:
        self._next_local_send = await self._pacer.acquire(self._request_interval)

    async def _redirect(self, session, context, params) -> None:
        params.response.close()
        raise UtuNotiError("REDIRECT_BLOCKED", status=params.response.status)

    def _session(self) -> aiohttp.ClientSession:
        if self.session is None:
            trace = aiohttp.TraceConfig()
            trace.on_request_redirect.append(self._redirect)
            self.session = aiohttp.ClientSession(
                cookie_jar=aiohttp.DummyCookieJar(),
                trust_env=False,
                trace_configs=[trace],
                middlewares=(self._send,),
                timeout=aiohttp.ClientTimeout(total=None, connect=self.connect_timeout),
            )
        return self.session

    def url(self, path: str) -> URL:
        if self.base is None:
            raise UtuNotiError("API_BASE_REQUIRED")
        return self.base.with_path(path)

    def headers(self) -> dict[str, str]:
        if self.api_key is None:
            return {}
        return {"Authorization": f"Bearer {self.api_key}"}

    def contains_key(self, value: str) -> bool:
        if not self.api_key:
            return False
        return self.api_key in value if len(self.api_key) >= 8 else value == self.api_key

    async def _read(self, response: aiohttp.ClientResponse, sent: float) -> Response:
        raw = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            raw.extend(chunk)
            if len(raw) > MAX_BODY:
                if response.status >= 400 or response.status == 202:
                    return Response(response.status, CIMultiDict(response.headers), None, sent, self.clock())
                raise UtuNotiError("PROTOCOL_ERROR", status=response.status)
        return Response(response.status, CIMultiDict(response.headers), bytes(raw), sent, self.clock())

    @staticmethod
    def _network_error(exc: BaseException) -> UtuNotiError:
        if isinstance(exc, TimeoutError):
            return UtuNotiError("TIMEOUT")
        if isinstance(exc, (aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch)):
            return UtuNotiError("TLS_ERROR")
        return UtuNotiError("NETWORK_ERROR")

    async def _single_send(self, request, handler):
        # Convert the retryable transport exceptions here so aiohttp cannot replay a GET.
        try:
            return await handler(request)
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            raise self._network_error(exc) from None

    async def _send(self, request, handler):
        response = await self._single_send(request, handler)
        if (request.headers.get("Upgrade", "").lower() == "websocket"
            and response.status != 101 and response.status not in HTTP_REDIRECTS):
            async with response:
                raise self.problem(await self._read(response, self.clock()))
        return response

    async def request(
        self, method: str, path: str, *, timeout: float,
        payload: dict | None = None, etag: str | None = None, query: dict[str, str] | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Response:
        headers = self.headers()
        if etag is not None:
            headers["If-None-Match"] = etag
        url = self.url(path)
        if query is not None:
            url = url.with_query(query)
        try:
            async with asyncio.timeout(timeout):
                await self._pace()
                if before_send is not None:
                    before_send()
                sent = self.clock()
                async with self._session().request(
                    method, url, headers=headers, json=payload,
                    allow_redirects=False,
                ) as response:
                    if response.status in HTTP_REDIRECTS:
                        raise UtuNotiError("REDIRECT_BLOCKED", status=response.status)
                    return await self._read(response, sent)
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            raise self._network_error(exc) from None

    def problem(self, response: Response) -> UtuNotiError:
        body = response.optional_body()
        code = body.get("code")
        if not isinstance(code, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", code):
            code = "HTTP_ERROR"
        if self.contains_key(code):
            code = "HTTP_ERROR"
        if response.status == 401 and code == "HTTP_ERROR":
            code = "API_KEY_REQUIRED" if self.api_key is None else "INVALID_API_KEY"
        retry = retry_after(response.headers, body, response.received)
        signup = self.signup if code == "API_KEY_REQUIRED" else None
        if code == "API_KEY_REQUIRED" and isinstance(body.get("registration_url"), str):
            raw_url = body["registration_url"]
            if not self.contains_key(raw_url):
                try:
                    signup = str(endpoint(raw_url, origin_only=False))
                except UtuNotiError:
                    pass
        return UtuNotiError(
            code, status=response.status,
            retry_at=as_utc(retry) if retry is not None else None,
            registration_url=signup,
            rate_limit_scope=(
                "account_minute" if response.status == 403 and code == "LIST_RATE_LIMIT"
                and body.get("rate_limit_scope") == "account_minute" else None
            ),
        )

    async def websocket(self, max_message: int) -> aiohttp.ClientWebSocketResponse:
        url = self.url("/v1/ws")
        try:
            async with asyncio.timeout(self.connect_timeout):
                await self._pace()
                return await self._session().ws_connect(
                    url.with_scheme("wss" if url.scheme == "https" else "ws"),
                    headers=self.headers(), autoping=False, heartbeat=None,
                    max_msg_size=max_message, compress=0,
                    timeout=aiohttp.ClientWSTimeout(ws_close=2),
                )
        except aiohttp.WSServerHandshakeError as exc:
            raise UtuNotiError("PROTOCOL_ERROR", status=exc.status) from None
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            raise self._network_error(exc) from None

    async def aclose(self) -> None:
        if self.session is not None:
            await self.session.close()
