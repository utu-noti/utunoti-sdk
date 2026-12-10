"""HTTP and CLI contract tests against a synthetic, loopback-only core."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import closing
from datetime import UTC, datetime
from email.utils import formatdate
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from time import monotonic
import unittest
from unittest.mock import patch

from aiohttp import web

from utunoti import AccountQuota, RefreshPending, UtuNotiClient, UtuNotiError


CHANNEL = "UC" + "a" * 22
OTHER_CHANNEL = "UC" + "b" * 22
VIDEO = "a" * 11
KEY = "synthetic-key-first"
ROTATED_KEY = "synthetic-key-rotated"
OTHER_KEY = "synthetic-key-other-account"
REGISTRATION = "https://signup.example.invalid/login"
START = datetime(2030, 1, 1, tzinfo=UTC).timestamp()


def utc(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat().replace("+00:00", "Z")


QUOTA = {
    "phase": "beta",
    "window_start": utc(START),
    "reset_at": utc(START + 3600),
    "observed_at": utc(START + 10),
    "limit": 10,
    "used": 3,
    "remaining": 7,
}


def problem(status: int, code: str, *, headers=None, **fields) -> web.Response:
    return web.json_response(
        {"type": "about:blank", "title": "Synthetic problem", "status": status,
         "code": code, **fields},
        status=status,
        content_type="application/problem+json",
        headers=headers,
    )


class FakeCore:
    def __init__(self, clock: Callable[[], float], environment: str = "test-environment"):
        self.clock = clock
        self.environment = environment
        self.calls = []
        self.video_calls = []
        self.metered = []
        self.resolved_inputs = []
        self.revoked = set()
        self.subscriptions = {}
        self.overrides: dict[
            tuple[str, str], Callable[[web.Request], Awaitable[web.Response]]
        ] = {}
        self.on_videos: Callable[[web.Request], Awaitable[web.Response]] = self.default_video

    async def start(self) -> str:
        app = web.Application()
        app.router.add_route("*", "/{path:.*}", self.handle)
        runner = web.AppRunner(app, access_log=None, shutdown_timeout=0.1, max_line_size=16 * 1024)
        await runner.setup()
        self.runner = runner
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        return f"http://127.0.0.1:{runner.addresses[0][1]}"

    @staticmethod
    def account(key: str) -> str:
        return "acct-other" if key == OTHER_KEY else "acct-first"

    def fresh_headers(self, *, age=0, max_age=60, hard=300, etag='W/"video-v1"'):
        headers = {
            "Date": formatdate(self.clock(), usegmt=True),
            "Age": str(age),
            "Cache-Control": f"private, max-age={max_age}",
            "ETag": etag,
        }
        if hard is not None:
            headers["UtuNoti-Data-Expires-At"] = utc(self.clock() + hard)
        return headers

    def videos(self, channel=CHANNEL, *, title="Synthetic video", **headers) -> web.Response:
        items = []
        if channel == CHANNEL:
            items.append({
                "video_id": VIDEO,
                "title": title,
                "published_at": utc(START),
                "url": f"https://www.youtube.com/watch?v={VIDEO}",
            })
        return web.json_response(
            {"channel_id": channel, "items": items}, headers=self.fresh_headers(**headers)
        )

    async def default_video(self, request: web.Request) -> web.Response:
        key = request.headers["Authorization"].removeprefix("Bearer ")
        title = f"{self.environment}/{self.account(key)}"
        channel = request.path.split("/")[3]
        return self.videos(channel, title=title)

    def pending(self, retry_at: float, retry_after: str) -> web.Response:
        return web.json_response(
            {"code": "LIST_REFRESH_PENDING", "retry_at": utc(retry_at)},
            status=202,
            headers={"Retry-After": retry_after},
        )

    async def handle(self, request: web.Request) -> web.Response:
        auth = request.headers.get("Authorization", "")
        key = auth.removeprefix("Bearer ")
        account = self.account(key)
        path = request.path
        self.calls.append((request.method, path, auth))
        if not auth:
            return problem(401, "API_KEY_REQUIRED", registration_url=REGISTRATION,
                           headers={"WWW-Authenticate": "Bearer"})
        if key not in {KEY, ROTATED_KEY, OTHER_KEY} or key in self.revoked:
            return problem(401, "INVALID_API_KEY", headers={"WWW-Authenticate": "Bearer"})

        override = self.overrides.get((request.method, path))
        if override is not None:
            return await override(request)
        if request.method == "GET" and path == "/v1/me":
            return web.json_response({
                "environment_id": self.environment,
                "account_id": account,
                "notification_stream_id": f"{account}-stream",
            }, headers={"Cache-Control": "no-store"})
        if request.method == "POST" and path == "/v1/channels/resolve":
            payload = await request.json()
            self.resolved_inputs.append(payload)
            return web.json_response({"channel_id": CHANNEL, "title": "Synthetic channel"})
        if path == "/v1/subscriptions":
            items = self.subscriptions.setdefault(account, {})
            if request.method == "POST":
                payload = await request.json()
                channel = payload["channel_id"]
                status = 200 if channel in items else 201
                subscription = items.setdefault(channel, {
                    "channel_id": channel,
                    "title": "Synthetic channel",
                    "subscribed_at": utc(self.clock()),
                })
                return web.json_response(subscription, status=status)
            if request.method == "GET":
                return web.json_response({"items": list(items.values())})
        if request.method == "DELETE" and path.startswith("/v1/subscriptions/"):
            self.subscriptions.setdefault(account, {}).pop(path.rsplit("/", 1)[1], None)
            return web.Response(status=204)
        if request.method == "GET" and path.startswith("/v1/channels/") and path.endswith("/videos"):
            channel = path.split("/")[3]
            self.video_calls.append((account, channel, request.headers.get("If-None-Match")))
            response = await self.on_videos(request)
            if response.status in (200, 304):
                self.metered.append((account, response.status))
            return response
        return problem(404, "CHANNEL_NOT_FOUND")


class HttpContractTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.cache = self.directory / "cache"
        self.now = START
        self.clock_started = None
        self.core = FakeCore(self.clock, f"test-environment-{self._testMethodName}")
        self.base_url = await self.start_core(self.core)

    def clock(self):
        if self.clock_started is None:
            return self.now
        return self.now + monotonic() - self.clock_started

    async def start_core(self, core):
        base_url = await core.start()
        self.addAsyncCleanup(core.runner.cleanup)
        return base_url

    def client(self, key=KEY, **kwargs):
        options = {
            "api_key": key,
            "base_url": self.base_url,
            "cache_dir": self.cache,
            "registration_url": REGISTRATION,
            "wall_clock": self.clock,
        }
        options.update(kwargs)
        return UtuNotiClient(**options)

    async def cli(self, *args, key=KEY, **environment):
        env = {name: value for name, value in os.environ.items()
               if not name.startswith("UTUNOTI_")}
        env.update({
            "XDG_CONFIG_HOME": str(self.directory / "config"),
            "XDG_CACHE_HOME": str(self.directory / "cli-cache-default"),
            "APPDATA": str(self.directory / "config"),
            "LOCALAPPDATA": str(self.directory / "cli-cache-default"),
            "PYTHONUTF8": "1",
            "UTUNOTI_BASE_URL": self.base_url,
            "UTUNOTI_REGISTRATION_URL": REGISTRATION,
        })
        if key is not None:
            env["UTUNOTI_API_KEY"] = key
        for name, value in environment.items():
            if value is None:
                env.pop(name, None)
            else:
                env[name] = value
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "utunoti", *args, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=6)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        return process.returncode, stdout.decode(), stderr.decode()

    async def test_sdk_identity_resolution_tracking_and_videos(self):
        async with self.client() as client:
            identity = await client.me()
            self.assertEqual(identity.account_id, "acct-first")
            self.assertEqual(identity.notification_stream_id, "acct-first-stream")
            channel = await client.resolve_channel("https://www.youtube.com/@synthetic")
            self.assertEqual(channel.channel_id, CHANNEL)
            subscription = await client.subscribe(CHANNEL)
            self.assertEqual(subscription.subscribed_at, datetime.fromtimestamp(START, UTC))
            self.assertEqual(await client.subscribe(CHANNEL), subscription)
            self.assertEqual(tuple(await client.list_subscriptions()), (subscription,))
            videos = await client.get_videos(CHANNEL)
            self.assertEqual(videos.channel_id, CHANNEL)
            self.assertEqual(videos.items[0].video_id, VIDEO)
            self.assertEqual(videos.items[0].published_at, datetime.fromtimestamp(START, UTC))
            empty = await client.get_videos(OTHER_CHANNEL)
            self.assertEqual(tuple(empty.items), ())
            await client.unsubscribe(CHANNEL)
            await client.unsubscribe(CHANNEL)
            self.assertEqual(tuple(await client.list_subscriptions()), ())
        self.assertEqual(self.core.resolved_inputs, [{"input": "https://www.youtube.com/@synthetic"}])
        self.assertEqual(self.core.calls[0], ("GET", "/v1/me", f"Bearer {KEY}"))
        self.assertTrue(all(auth == f"Bearer {KEY}" for _, _, auth in self.core.calls))
        self.assertEqual(self.core.metered, [("acct-first", 200)] * 2)

    async def test_catalog_pages_and_changes_use_fresh_cursor_requests(self):
        calls = []
        cursor = "page+/="
        missing_cursor = "a" * (12 * 1024)
        item = {"video_id": VIDEO, "title": "Catalog video", "published_at": utc(START),
                "url": f"https://www.youtube.com/watch?v={VIDEO}"}

        async def page(request):
            self.assertNotIn("If-None-Match", request.headers)
            supplied = request.query.get("cursor")
            calls.append(supplied)
            if len(calls) == 1:
                return web.json_response({"code": "LIST_REFRESH_PENDING"}, status=202, headers={"Retry-After": "12"})
            if supplied == "stale":
                return problem(409, "LIST_REVISION_CHANGED")
            self.assertIn(supplied, (None, cursor, missing_cursor))
            items = [] if supplied == missing_cursor else [item]
            return web.json_response({"channel_id": CHANNEL, "items": items,
                                      "next_cursor": cursor if supplied is None else None,
                                      "change_cursor": "changes-start", "history_status": "ready"})

        async def changes(request):
            if request.query["cursor"] == "expired":
                return problem(410, "CATALOG_CURSOR_EXPIRED")
            self.assertEqual(request.query["cursor"], "changes-start")
            return web.json_response({"channel_id": CHANNEL, "items": [{
                "sequence": "9007199254740993", "video_id": VIDEO, "operation": "upsert", "reason": "changed",
                "item": item,
            }], "next_cursor": "changes-next", "has_more": False, "refresh_required": True})

        self.core.overrides[("GET", f"/v1/channels/{CHANNEL}/videos/page")] = page
        self.core.overrides[("GET", f"/v1/channels/{CHANNEL}/video-changes")] = changes
        async with self.client() as client:
            waiting = await client.get_video_page(CHANNEL)
            self.assertIsInstance(waiting, RefreshPending)
            self.assertEqual(waiting.retry_at.timestamp(), START + 12)
            first = await client.get_video_page(CHANNEL)
            self.assertEqual(first.next_cursor, cursor)
            self.assertIsNone((await client.get_video_page(CHANNEL, first.next_cursor)).next_cursor)
            empty = await client.get_video_page(CHANNEL, missing_cursor)
            self.assertFalse(empty.items)
            self.assertIsNone(empty.next_cursor)
            self.assertEqual(empty.change_cursor, first.change_cursor)
            updates = await client.get_video_changes(CHANNEL, first.change_cursor)
            self.assertTrue(updates.refresh_required)
            self.assertEqual(updates.items[0].sequence, "9007199254740993")
            self.assertEqual(updates.items[0].item, first.items[0])
            with self.assertRaises(UtuNotiError) as stale:
                await client.get_video_page(CHANNEL, "stale")
            self.assertEqual(stale.exception.status, 409)
            self.assertEqual(stale.exception.code, "LIST_REVISION_CHANGED")
            with self.assertRaises(UtuNotiError) as expired:
                await client.get_video_changes(CHANNEL, "expired")
            self.assertEqual(expired.exception.status, 410)
            self.assertEqual(expired.exception.code, "CATALOG_CURSOR_EXPIRED")
        self.assertEqual(calls, [None, None, cursor, missing_cursor, "stale"])

    async def test_sdk_account_quota_is_typed_fresh_and_only_reads_usage(self):
        quota = dict(QUOTA)

        async def usage(request):
            self.assertEqual(request.query_string, "")
            self.assertEqual(await request.read(), b"")
            return web.json_response(quota)

        self.core.overrides[("GET", "/v1/usage")] = usage
        async with self.client() as client:
            snapshot = await client.get_account_quota()
            self.assertEqual(snapshot, AccountQuota(
                "beta",
                datetime.fromtimestamp(START, UTC),
                datetime.fromtimestamp(START + 3600, UTC),
                datetime.fromtimestamp(START + 10, UTC),
                10, 3, 7,
            ))
            quota.update(used=10, remaining=0)
            self.assertEqual((await client.get_account_quota()).remaining, 0)

        auth = f"Bearer {KEY}"
        self.assertEqual(self.core.calls, [
            ("GET", "/v1/me", auth),
            ("GET", "/v1/usage", auth),
            ("GET", "/v1/usage", auth),
        ])
        self.assertEqual(self.core.metered, [])

    async def test_sdk_account_quota_validates_fields_and_preserves_api_errors(self):
        payload = {}

        async def usage(_request):
            return web.json_response(payload)

        self.core.overrides[("GET", "/v1/usage")] = usage
        malformed = [{key: value for key, value in QUOTA.items() if key != missing}
                     for missing in QUOTA]
        malformed.extend(QUOTA | {key: value} for key, value in (
            ("phase", ""),
            ("observed_at", "2030-01-01T08:00:00+08:00"),
            ("limit", True),
            ("used", -1),
            ("remaining", 1.5),
        ))
        async with self.client() as client:
            for payload in malformed:
                with self.subTest(payload=payload):
                    with self.assertRaises(UtuNotiError) as caught:
                        await client.get_account_quota()
                    self.assertEqual(
                        (caught.exception.code, caught.exception.status),
                        ("PROTOCOL_ERROR", 200),
                    )

            async def unavailable(_request):
                return problem(503, "SERVICE_UNAVAILABLE")

            self.core.overrides[("GET", "/v1/usage")] = unavailable
            with self.assertRaises(UtuNotiError) as caught:
                await client.get_account_quota()
            self.assertEqual((caught.exception.code, caught.exception.status), ("SERVICE_UNAVAILABLE", 503))

    async def test_cli_quota_outputs_json_and_missing_key_guidance(self):
        status, stdout, stderr = await self.cli("quota", key=None)
        self.assertEqual((status, stdout), (1, ""))
        self.assertIn(
            "API_KEY_REQUIRED Sign in to utu-noti with Google, create an API key, and set UTUNOTI_API_KEY.",
            stderr,
        )
        self.assertIn(REGISTRATION, stderr)
        self.assertEqual(self.core.calls, [("GET", "/v1/me", "")])

        async def usage(_request):
            return web.json_response(QUOTA)

        self.core.overrides[("GET", "/v1/usage")] = usage
        status, stdout, stderr = await self.cli("quota")
        self.assertEqual((status, stderr), (0, ""))
        self.assertEqual(json.loads(stdout), QUOTA)

    async def test_cli_end_to_end_outputs_json_and_missing_key_guidance(self):
        status, stdout, stderr = await self.cli("videos", CHANNEL, key=None)
        self.assertEqual((status, stdout), (1, ""))
        self.assertIn(REGISTRATION, stderr)
        self.assertEqual(self.core.calls, [("GET", "/v1/me", "")])
        for args, field, value in (
            (("me",), "account_id", "acct-first"),
            (("resolve", "@synthetic"), "channel_id", CHANNEL),
            (("follow", CHANNEL), "channel_id", CHANNEL),
            (("videos", CHANNEL), "channel_id", CHANNEL),
        ):
            with self.subTest(args=args):
                status, stdout, stderr = await self.cli(*args)
                self.assertEqual((status, stderr), (0, ""))
                self.assertEqual(json.loads(stdout)[field], value)
                self.assertNotIn(KEY, stdout)
        status, stdout, stderr = await self.cli("videos")
        self.assertEqual((status, stdout), (2, ""))
        self.assertIn("Invalid arguments. Use --help to see available commands.", stderr)

        status, stdout, stderr = await self.cli("--help")
        self.assertEqual((status, stderr), (0, ""))
        self.assertIn("Query utu-noti video lists and receive notifications", stdout)
        self.assertIn("Watch for video events", stdout)

    @unittest.skipUnless(os.name == "posix", "requires POSIX ownership and mode bits")
    async def test_cli_configuration_precedence_and_private_key_file(self):
        config_core = FakeCore(self.clock, "config-environment")
        config_base = await self.start_core(config_core)
        config_path = self.directory / "config" / "utunoti" / "config.toml"
        config_path.parent.mkdir(parents=True, mode=0o700)
        config_path.touch(mode=0o600)
        config_path.write_text(f'base_url = "{config_base}"\napi_key = "{ROTATED_KEY}"\n')

        status, stdout, stderr = await self.cli("me", key=None, UTUNOTI_BASE_URL=None)
        self.assertEqual((status, stderr), (0, ""))
        self.assertEqual(json.loads(stdout)["environment_id"], "config-environment")
        self.assertEqual(config_core.calls[-1], ("GET", "/v1/me", f"Bearer {ROTATED_KEY}"))

        status, stdout, stderr = await self.cli("me", key=OTHER_KEY)
        self.assertEqual((status, stderr), (0, ""))
        self.assertEqual(json.loads(stdout)["environment_id"], self.core.environment)
        self.assertEqual(self.core.calls[-1], ("GET", "/v1/me", f"Bearer {OTHER_KEY}"))

        status, stdout, stderr = await self.cli("--base-url", config_base, "me", key=OTHER_KEY)
        self.assertEqual((status, stderr), (0, ""))
        self.assertEqual(json.loads(stdout)["environment_id"], "config-environment")
        self.assertEqual(config_core.calls[-1], ("GET", "/v1/me", f"Bearer {OTHER_KEY}"))

        config_path.chmod(0o644)
        handled_before = len(config_core.calls)
        status, stdout, stderr = await self.cli("me", key=None, UTUNOTI_BASE_URL=None)
        self.assertEqual((status, stdout), (1, ""))
        self.assertNotIn(ROTATED_KEY, stderr)
        self.assertTrue(all(not auth for _, _, auth in config_core.calls[handled_before:]))

    async def test_server_registration_url_and_local_missing_key(self):
        with patch.dict(os.environ):
            os.environ.pop("UTUNOTI_API_KEY", None)
            os.environ.pop("UTUNOTI_BASE_URL", None)
            async with self.client(None, base_url=None) as client:
                with self.assertRaises(UtuNotiError) as caught:
                    await client.get_videos(CHANNEL)
        self.assertEqual(caught.exception.code, "API_KEY_REQUIRED")
        self.assertEqual(caught.exception.registration_url, REGISTRATION)
        self.assertEqual(self.core.calls, [])

        async def registration(_request):
            return problem(401, "API_KEY_REQUIRED", registration_url=REGISTRATION,
                           headers={"WWW-Authenticate": "Bearer"})

        self.core.overrides[("GET", "/v1/me")] = registration
        status, stdout, stderr = await self.cli("videos", CHANNEL)
        self.assertEqual((status, stdout), (1, ""))
        self.assertIn(REGISTRATION, stderr)
        self.assertNotIn(KEY, stderr)
        self.assertEqual(self.core.video_calls, [])

    async def test_etag_age_and_hard_expiry_bound_local_cache(self):
        async def serve(request):
            seen = request.headers.get("If-None-Match")
            if len(self.core.video_calls) == 1:
                self.assertIsNone(seen)
                return self.core.videos(age=8, max_age=10, hard=20, title="version one")
            if len(self.core.video_calls) == 2:
                self.assertEqual(seen, 'W/"video-v1"')
                return web.Response(status=304, headers=self.core.fresh_headers(hard=None))
            self.assertIsNone(seen)
            return self.core.videos(etag='W/"video-v2"', title="version two")

        self.core.on_videos = serve
        async with self.client() as client:
            first = await client.get_videos(CHANNEL)
            self.now += 1
            self.assertEqual(await client.get_videos(CHANNEL), first)
            self.assertEqual(len(self.core.video_calls), 1)
            self.now += 2
            self.assertEqual(await client.get_videos(CHANNEL), first)
            self.assertEqual(await client.get_videos(CHANNEL), first)
            self.assertEqual(len(self.core.video_calls), 2)
            self.now = START + 20
            second = await client.get_videos(CHANNEL)
            self.assertEqual(second.items[0].title, "version two")
            self.assertEqual(await client.get_videos(CHANNEL), second)
        self.assertEqual(self.core.metered, [("acct-first", s) for s in (200, 304, 200)])
        self.assertNotIn(KEY.encode(), b"".join(
            entry.read_bytes() for entry in self.cache.rglob("*") if entry.is_file()
        ))

    async def test_cache_capacity_evicts_least_recently_used_live_entry(self):
        third_channel = "UC" + "c" * 22
        async with self.client(cache_entries=2) as client:
            first = await client.get_videos(CHANNEL)
            self.now += 1
            await client.get_videos(OTHER_CHANNEL)
            self.now += 1
            self.assertEqual(await client.get_videos(CHANNEL), first)
            self.now += 1
            await client.get_videos(third_channel)
            self.now += 1
            self.assertEqual(await client.get_videos(CHANNEL), first)
            await client.get_videos(OTHER_CHANNEL)

        self.assertEqual([channel for _, channel, _ in self.core.video_calls],
                         [CHANNEL, OTHER_CHANNEL, third_channel, OTHER_CHANNEL])
        self.assertTrue(all(etag is None for _, _, etag in self.core.video_calls))

    async def test_unbounded_200_is_usable_once_without_persisting_body_or_etag(self):
        async def no_expiry(request):
            self.assertIsNone(request.headers.get("If-None-Match"))
            return self.core.videos(hard=None, title=f"response {len(self.core.video_calls)}")

        self.core.on_videos = no_expiry
        async with self.client() as client:
            first = await client.get_videos(CHANNEL)
            second = await client.get_videos(CHANNEL)
        self.assertEqual((first.items[0].title, second.items[0].title), ("response 1", "response 2"))
        self.assertEqual(len(self.core.metered), 2)

    async def test_304_after_inflight_hard_expiration_recovers_with_unconditional_get(self):
        async def cross_expiry(request):
            number = len(self.core.video_calls)
            if number == 1:
                return self.core.videos(max_age=1, hard=5, title="expired")
            if number == 2:
                self.assertEqual(request.headers.get("If-None-Match"), 'W/"video-v1"')
                self.now = START + 6
                return web.Response(status=304, headers=self.core.fresh_headers(hard=300))
            self.assertIsNone(request.headers.get("If-None-Match"))
            return self.core.videos(etag='W/"fresh"', title="fresh")

        self.core.on_videos = cross_expiry
        async with self.client() as client:
            await client.get_videos(CHANNEL)
            self.now = START + 2
            result = await client.get_videos(CHANNEL)
        self.assertEqual(result.items[0].title, "fresh")
        self.assertEqual([status for _, status in self.core.metered], [200, 304, 200])

    async def test_304_after_inflight_body_eviction_recovers_with_unconditional_get(self):
        def evict():
            with closing(sqlite3.connect(self.cache / "state.sqlite3")) as db, db:
                db.execute(
                    "DELETE FROM video_cache WHERE environment_id=? AND account_id=? AND channel_id=?",
                    (self.core.environment, "acct-first", CHANNEL),
                )

        async def evict_during_refresh(request):
            number = len(self.core.video_calls)
            if number == 1:
                return self.core.videos(max_age=1, title="evicted")
            if number == 2:
                self.assertEqual(request.headers.get("If-None-Match"), 'W/"video-v1"')
                await asyncio.to_thread(evict)
                return web.Response(status=304, headers=self.core.fresh_headers())
            self.assertIsNone(request.headers.get("If-None-Match"))
            return self.core.videos(etag='W/"replacement"', title="replacement")

        self.core.on_videos = evict_during_refresh
        async with self.client() as client:
            await client.get_videos(CHANNEL)
            self.now += 2
            result = await client.get_videos(CHANNEL)
        self.assertEqual(result.items[0].title, "replacement")
        self.assertEqual([status for _, status in self.core.metered], [200, 304, 200])

    async def test_hard_expired_video_is_not_returned_when_cloud_is_waiting(self):
        async def waiting(request):
            if len(self.core.video_calls) == 1:
                return self.core.videos(hard=1, title="expired")
            self.assertIsNone(request.headers.get("If-None-Match"))
            return self.core.pending(self.now + 30, "30")

        self.core.on_videos = waiting
        async with self.client(timeout=0.5) as client:
            result = await client.get_videos(CHANNEL)
            self.assertEqual(result.items[0].title, "expired")
            self.now += 2
            result = await client.get_videos(CHANNEL)
        self.assertIsInstance(result, RefreshPending)
        self.assertEqual(self.core.metered, [("acct-first", 200)])

    async def test_account_and_environment_isolate_cache_but_new_key_can_share(self):
        other_core = FakeCore(self.clock, "other-environment")
        other_base = await self.start_core(other_core)

        async with self.client() as client:
            first = await client.get_videos(CHANNEL)
        async with self.client(ROTATED_KEY) as client:
            self.assertEqual(await client.get_videos(CHANNEL), first)
        async with self.client(OTHER_KEY) as client:
            other_account = await client.get_videos(CHANNEL)
        async with self.client(base_url=other_base) as client:
            other_environment = await client.get_videos(CHANNEL)

        self.assertEqual(first.items[0].title, f"{self.core.environment}/acct-first")
        self.assertEqual(other_account.items[0].title, f"{self.core.environment}/acct-other")
        self.assertEqual(other_environment.items[0].title, "other-environment/acct-first")
        verified = [auth for _, path, auth in self.core.calls if path == "/v1/me"]
        self.assertEqual(verified, [f"Bearer {key}" for key in (KEY, ROTATED_KEY, OTHER_KEY)])
        self.assertEqual(len(self.core.video_calls), 2)
        self.assertEqual(len(other_core.video_calls), 1)

    async def test_concurrent_callers_share_identity_result_and_cancellation(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def wait_for_release(_request):
            started.set()
            await release.wait()
            return self.core.videos()

        self.core.on_videos = wait_for_release
        async with self.client() as client:
            requests = [asyncio.create_task(client.get_videos(CHANNEL)) for _ in range(8)]
            try:
                await asyncio.wait_for(started.wait(), timeout=2)
                requests[0].cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await requests[0]
                release.set()
                results = await asyncio.wait_for(asyncio.gather(*requests[1:]), timeout=2)
            finally:
                release.set()
                for request in requests:
                    request.cancel()
                await asyncio.gather(*requests, return_exceptions=True)
        self.assertTrue(all(result == results[0] for result in results))
        self.assertEqual(sum(path == "/v1/me" for _, path, _ in self.core.calls), 1)
        self.assertEqual(len(self.core.video_calls), 1)
        self.assertEqual(self.core.metered, [("acct-first", 200)])

    async def test_last_waiter_cancellation_releases_flight_for_next_call(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_first_call(_request):
            if len(self.core.video_calls) == 1:
                started.set()
                await release.wait()
                return self.core.videos(title="abandoned")
            return self.core.videos(title="new query")

        self.core.on_videos = slow_first_call
        async with self.client() as client:
            first = asyncio.create_task(client.get_videos(CHANNEL))
            try:
                await asyncio.wait_for(started.wait(), timeout=2)
                first.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await first
                second = await asyncio.wait_for(client.get_videos(CHANNEL), timeout=2)
                self.assertEqual(second.items[0].title, "new query")
            finally:
                release.set()
                first.cancel()
                await asyncio.gather(first, return_exceptions=True)
        self.assertEqual(len(self.core.video_calls), 2)

    async def test_202_and_503_retry_only_within_three_wire_attempts(self):
        async def recovering(_request):
            count = len(self.core.video_calls)
            if count == 1:
                return self.core.pending(self.now, "0")
            if count == 2:
                return problem(503, "SERVICE_UNAVAILABLE", headers={"Retry-After": "0"})
            return self.core.videos()

        self.core.on_videos = recovering
        async with self.client(timeout=2) as client:
            videos = await client.get_videos(CHANNEL)
        self.assertEqual(videos.channel_id, CHANNEL)
        self.assertEqual(len(self.core.video_calls), 3)
        self.assertEqual(self.core.metered, [("acct-first", 200)])

        async def unavailable(_request):
            return problem(503, "SERVICE_UNAVAILABLE", headers={"Retry-After": "0"})

        self.core.on_videos = unavailable
        async with self.client(timeout=2) as client:
            with self.assertRaises(UtuNotiError) as caught:
                await client.get_videos(OTHER_CHANNEL)
        self.assertEqual((caught.exception.status, caught.exception.code), (503, "SERVICE_UNAVAILABLE"))
        self.assertEqual(len(self.core.video_calls), 6)
        self.assertEqual(len(self.core.metered), 1)

    async def test_network_recovery_does_not_hide_replayed_wire_requests(self):
        async def interrupted(request):
            request.transport.abort()
            return web.Response(status=503)

        self.core.on_videos = interrupted
        async with self.client(timeout=4) as client:
            with self.assertRaises(UtuNotiError) as caught:
                await client.get_videos(CHANNEL)
        self.assertEqual(caught.exception.code, "NETWORK_ERROR")
        self.assertEqual(len(self.core.video_calls), 3)
        self.assertEqual(self.core.metered, [])

    async def test_post_does_not_replay_after_temporary_unavailability(self):
        async def temporarily_unavailable(_request):
            return problem(503, "SERVICE_UNAVAILABLE", headers={"Retry-After": "0"})

        self.core.overrides[("POST", "/v1/subscriptions")] = temporarily_unavailable
        async with self.client(timeout=2) as client:
            with self.assertRaises(UtuNotiError) as caught:
                await client.subscribe(CHANNEL)
        self.assertEqual((caught.exception.status, caught.exception.code), (503, "SERVICE_UNAVAILABLE"))
        self.assertEqual(sum(method == "POST" for method, _, _ in self.core.calls), 1)

    async def test_202_retry_does_not_arrive_early(self):
        loop = asyncio.get_running_loop()
        observed = []
        self.clock_started = monotonic()

        async def waiting(_request):
            observed.append(loop.time())
            if len(observed) == 1:
                return self.core.pending(self.now, "1")
            return self.core.videos()

        self.core.on_videos = waiting
        async with self.client(timeout=3) as client:
            result = await client.get_videos(CHANNEL)
        self.assertEqual(result.channel_id, CHANNEL)
        self.assertEqual(len(observed), 2)
        self.assertGreaterEqual(observed[1] - observed[0], 1.0)

    async def test_202_preserves_wait_and_uses_later_http_date_or_body(self):
        for seconds, body_offset in ((30, 20), (20, 30)):
            with self.subTest(seconds=seconds, body_offset=body_offset):
                async def waiting(_request):
                    return self.core.pending(self.now + body_offset,
                                             formatdate(self.now + seconds, usegmt=True))

                self.core.on_videos = waiting
                async with self.client(timeout=0.5) as client:
                    result = await client.get_videos(CHANNEL)
                self.assertIsInstance(result, RefreshPending)
                self.assertEqual(result.retry_at, datetime.fromtimestamp(self.now + 30, UTC))
        self.assertEqual(len(self.core.video_calls), 2)
        self.assertEqual(self.core.metered, [])

    async def test_403_rate_limit_shared_by_account_and_403_subscription_not_retried(self):
        async def limited(request):
            if request.headers["Authorization"] == f"Bearer {OTHER_KEY}":
                return problem(403, "SUBSCRIPTION_REQUIRED")
            return problem(403, "LIST_RATE_LIMIT", retry_at=utc(self.now + 15),
                           headers={"Retry-After": "30"})

        self.core.on_videos = limited
        async with self.client(timeout=0.5) as first, self.client(ROTATED_KEY, timeout=0.5) as rotated:
            with self.assertRaises(UtuNotiError) as rejected:
                await first.get_videos(CHANNEL)
            self.assertEqual((rejected.exception.status, rejected.exception.code), (403, "LIST_RATE_LIMIT"))
            self.assertEqual(rejected.exception.retry_at, datetime.fromtimestamp(self.now + 30, UTC))
            with self.assertRaises(UtuNotiError) as deferred:
                await rotated.get_videos(OTHER_CHANNEL)
            self.assertEqual(deferred.exception.code, "LIST_RATE_LIMIT")
            self.assertEqual(deferred.exception.retry_at, rejected.exception.retry_at)
        async with self.client(OTHER_KEY, timeout=0.5) as other:
            with self.assertRaises(UtuNotiError) as denied:
                await other.get_videos(OTHER_CHANNEL)
            self.assertEqual((denied.exception.status, denied.exception.code),
                             (403, "SUBSCRIPTION_REQUIRED"))
        self.assertEqual(len(self.core.video_calls), 2)
        self.assertEqual(self.core.metered, [])

    async def test_subscription_etag_stays_with_verified_credential_and_revalidates(self):
        validators = []
        etag = '"followed-v1"'
        title = "Initial channel"

        async def followed(request):
            validators.append(request.headers.get("If-None-Match"))
            if len(validators) == 1 or validators[-1] == etag and etag is not None:
                return web.Response(status=304, headers={"ETag": etag})
            return web.json_response({"items": [{
                "channel_id": CHANNEL, "title": title, "subscribed_at": utc(self.now),
            }]}, headers={"ETag": etag} if etag else {})

        self.core.overrides[("GET", "/v1/subscriptions")] = followed
        async with self.client(requests_per_second=100) as client:
            first = await client.list_subscriptions()
            self.assertEqual(await client.list_subscriptions(), first)
            etag, title = '"followed-v2"', "Changed elsewhere"
            self.assertEqual((await client.list_subscriptions())[0].title, title)
            async with self.client(ROTATED_KEY, requests_per_second=100) as rotated:
                self.assertEqual((await rotated.list_subscriptions())[0].title, title)
            etag = None
            await client.list_subscriptions()
            await client.list_subscriptions()
            self.core.revoked.add(KEY)
            with self.assertRaises(UtuNotiError) as error:
                await client.list_subscriptions()
            self.assertEqual(error.exception.status, 401)
        self.assertEqual(validators, [None, None, '"followed-v1"', '"followed-v1"', None, '"followed-v2"', None])

    async def test_account_cooldown_is_shared_but_video_quota_does_not_block_other_routes(self):
        retry = utc(self.now + 55)

        async def hourly_limit(_request):
            return problem(403, "LIST_RATE_LIMIT", retry_at=retry)

        self.core.on_videos = hourly_limit
        async with (
            self.client(timeout=3, requests_per_second=100) as first,
            self.client(ROTATED_KEY, timeout=3, requests_per_second=100) as rotated,
            self.client(OTHER_KEY, timeout=3, requests_per_second=100) as other,
        ):
            with self.assertRaises(UtuNotiError) as hourly:
                await first.get_videos(CHANNEL)
            self.assertIsNone(hourly.exception.rate_limit_scope)
            self.assertEqual(await rotated.list_subscriptions(), ())

            async def minute_limit(request):
                if request.headers["Authorization"] == f"Bearer {OTHER_KEY}":
                    return web.json_response({"items": []})
                return problem(403, "LIST_RATE_LIMIT", retry_at=retry, rate_limit_scope="account_minute")

            self.core.overrides[("GET", "/v1/subscriptions")] = minute_limit
            with self.assertRaises(UtuNotiError) as server_limit:
                await first.list_subscriptions()
            with self.assertRaises(UtuNotiError) as local_limit:
                await rotated.subscribe(CHANNEL)
            self.assertEqual(server_limit.exception.rate_limit_scope, "account_minute")
            self.assertEqual(local_limit.exception.rate_limit_scope, "account_minute")
            self.assertEqual(server_limit.exception.retry_at, local_limit.exception.retry_at)
            self.assertEqual(await other.list_subscriptions(), ())
        del first, rotated, other
        async with self.client(ROTATED_KEY, timeout=3, requests_per_second=100) as fresh:
            with self.assertRaises(UtuNotiError) as carried:
                await fresh.subscribe(CHANNEL)
            self.assertEqual(carried.exception.rate_limit_scope, "account_minute")
            self.assertEqual(carried.exception.retry_at, server_limit.exception.retry_at)
        self.assertFalse(any(method == "POST" for method, _, _ in self.core.calls))

    async def test_revocation_signal_blocks_existing_fresh_cache(self):
        async with self.client() as client:
            await client.get_videos(CHANNEL)
            self.core.revoked.add(KEY)
            with self.assertRaises(UtuNotiError) as signal:
                await client.list_subscriptions()
            self.assertEqual((signal.exception.status, signal.exception.code), (401, "INVALID_API_KEY"))
            with self.assertRaises(UtuNotiError) as caught:
                await client.get_videos(CHANNEL)
            self.assertEqual((caught.exception.status, caught.exception.code), (401, "INVALID_API_KEY"))
        self.assertEqual(sum(path == "/v1/me" for _, path, _ in self.core.calls), 2)
        self.assertEqual(len(self.core.video_calls), 1)

    async def test_cross_origin_and_same_origin_redirects_do_not_make_second_request(self):
        other_core = FakeCore(self.clock)
        other_base = await self.start_core(other_core)
        for target in (self.base_url + "/redirected", other_base + "/redirected"):
            with self.subTest(target=target):
                async def redirect(_request):
                    return web.Response(status=307, headers={"Location": target})

                self.core.overrides[("GET", "/v1/me")] = redirect
                async with self.client() as client:
                    with self.assertRaises(UtuNotiError) as caught:
                        await client.get_videos(CHANNEL)
                self.assertNotIn(KEY, str(caught.exception))
        self.assertEqual(len(self.core.calls), 2)
        self.assertEqual(other_core.calls, [])

    async def test_malformed_problem_retains_status_without_echoing_body(self):
        async def malformed(_request):
            return web.Response(status=403, text=f"unexpected secret {KEY}")

        self.core.on_videos = malformed
        async with self.client() as client:
            with self.assertRaises(UtuNotiError) as caught:
                await client.get_videos(CHANNEL)
        self.assertEqual(caught.exception.status, 403)
        self.assertNotIn(KEY, str(caught.exception))
        self.assertEqual(len(self.core.video_calls), 1)


if __name__ == "__main__":
    unittest.main()
