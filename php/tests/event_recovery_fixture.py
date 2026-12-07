"""Exercise the PHP and Java recovery clients on a synthetic loopback service."""

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from aiohttp import WSMsgType, web


PUBLISHED = "video.published"
UPDATED = "video.updated"
CHANNEL = "UC0000000000000000000001"
AT = "2026-01-01T01:02:03Z"
GAP = {"reason": "history_unavailable", "available_since": AT}
KEY = "fixture-valid-key"
BOUNDARY = 9_007_199_254_740_992
MISSING_CATALOG_CURSOR = "a" * (12 * 1024)


def event(kind, event_id):
    common = {"type": kind, "event_id": event_id, "channel_id": CHANNEL, "observed_at": AT}
    if kind == "channel.list_changed":
        return {**common, "list_version": "v2"}
    return {**common, "video_id": "00000000001", "published_at": AT}


def page(events=(), cursor=None, more=False, gap=None):
    return web.json_response({"events": events, "next_cursor": cursor, "has_more": more, "gap": gap})


class Fixture:
    def __init__(self):
        self.gets = []
        self.puts = 0
        self.recovery_types = None
        self.sockets = 0
        self.confirmations = []
        self.errors = []
        self.app = web.Application()
        self.app.router.add_route("*", "/{path:.*}", self.handle)

    async def handle(self, request):
        try:
            auth = request.headers["Authorization"]
            if auth == "Bearer fixture-revoked-key":
                return web.json_response({"code": "INVALID_API_KEY"}, status=401)
            assert auth == f"Bearer {KEY}"
            route = (request.method, request.path)
            if route == ("GET", "/v1/me"):
                return web.json_response({
                    "environment_id": "fixture", "account_id": "account", "notification_stream_id": "stream",
                })
            if route == ("GET", f"/v1/channels/{CHANNEL}/videos"):
                validator = request.headers.get("If-None-Match")
                self.gets.append(validator)
                headers = {"Cache-Control": "max-age=600", "ETag": 'W/"v1"'}
                if validator is not None:
                    assert validator == headers["ETag"]
                    return web.Response(status=304, headers=headers)
                headers["UtuNoti-Data-Expires-At"] = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
                return web.json_response({"channel_id": CHANNEL, "items": []}, headers=headers)
            if route == ("GET", f"/v1/channels/{CHANNEL}/videos/page"):
                assert "If-None-Match" not in request.headers
                cursor = request.query.get("cursor")
                if cursor == "pending":
                    return web.json_response({"code": "LIST_REFRESH_PENDING"}, status=202,
                                             headers={"Retry-After": "12"})
                if cursor == "stale":
                    return web.json_response({"code": "LIST_REVISION_CHANGED"}, status=409)
                assert cursor in (None, "page+/=", MISSING_CATALOG_CURSOR)
                return web.json_response({
                    "channel_id": CHANNEL, "items": [], "history_status": "ready",
                    "next_cursor": "page+/=" if cursor is None else None, "change_cursor": "changes-start",
                })
            if route == ("GET", f"/v1/channels/{CHANNEL}/video-changes"):
                if request.query.get("cursor") == "expired":
                    return web.json_response({"code": "CATALOG_CURSOR_EXPIRED"}, status=410)
                assert request.query.get("cursor") == "changes-start"
                return web.json_response({
                    "channel_id": CHANNEL, "items": [{
                        "sequence": "9007199254740993", "video_id": "00000000001", "operation": "remove",
                        "reason": "unavailable", "item": None,
                    }], "next_cursor": "changes-next", "has_more": False, "refresh_required": True,
                })
            if route == ("PUT", "/v1/events/consumer"):
                body = await request.json()
                if body["consumer_id"] == "pull-test":
                    self.recovery_types = set(body["event_types"])
                    return web.json_response({
                        "consumer_id": "pull-test", "enabled_after": {k: str(BOUNDARY) for k in self.recovery_types},
                        "resume_cursor": "pull-test-start",
                    })
                self.puts += 1
                assert body["consumer_id"] == "watch-test"
                assert set(body["event_types"]) == ({PUBLISHED} if self.puts == 1 else {PUBLISHED, UPDATED})
                assert self.puts <= 2
                boundaries = {PUBLISHED: str(BOUNDARY)}
                if self.puts == 2:
                    boundaries[UPDATED] = str(BOUNDARY + 5)
                return web.json_response({
                    "consumer_id": "watch-test", "enabled_after": boundaries, "resume_cursor": "cfg-start",
                })
            if route == ("GET", "/v1/ws"):
                return await self.watch(request)
            if route == ("POST", "/v1/events/pull"):
                body = await request.json()
                assert body["consumer_id"] == "pull-test"
                assert body.get("limit") == 1
                cursor = body.get("cursor")
                if cursor is None:
                    assert "event_types" not in body
                    if self.recovery_types is None:
                        self.recovery_types = {PUBLISHED}
                    if "page-1" in self.confirmations or PUBLISHED not in self.recovery_types:
                        return page()
                    return page([event(PUBLISHED, "first")], "page-1", True)
                if cursor == "page-1":
                    assert "event_types" not in body
                    return page([event(PUBLISHED, "second")], "page-2")
                if cursor == "history":
                    assert set(body["event_types"]) == {PUBLISHED, UPDATED}
                    if UPDATED in self.recovery_types:
                        return page([event(UPDATED, "recent")], "page-3", gap=GAP)
                    return page()
                raise AssertionError("unexpected read cursor")
            if route == ("POST", "/v1/events/ack"):
                body = await request.json()
                if body["consumer_id"] != "pull-test":
                    return web.json_response({"code": "INVALID_CURSOR"}, status=400)
                assert body == {"consumer_id": "pull-test", "cursor": "page-1"}
                self.confirmations.append(body["cursor"])
                return web.json_response({"confirmed": True})
            raise AssertionError(f"unexpected route {route}")
        except Exception as exc:
            self.errors.append(repr(exc))
            return web.json_response({"code": "FIXTURE_ERROR"}, status=500)

    async def watch(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.sockets += 1
        try:
            resume = {1: "cfg-start", 2: "old-update"}.get(self.sockets)
            assert await ws.receive_json(timeout=7) == {"type": "resume", "cursor": resume}
            await ws.send_json({"type": "ready", "cursor": resume or "named-start"})
            if self.sockets == 1:
                await self.deliver(ws, PUBLISHED, "before", BOUNDARY, "old-publish")
                await self.deliver(ws, "channel.list_changed", "hint", BOUNDARY + 1, "list-hint")
                await self.deliver(ws, UPDATED, "unselected", BOUNDARY + 2, "old-update")
                await self.deliver(ws, PUBLISHED, "retry", BOUNDARY + 3, "repeat", acknowledge=False)
                closed = await ws.receive(timeout=7)
                assert closed.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED), closed
            elif self.sockets == 2:
                await self.deliver(ws, PUBLISHED, "retry", BOUNDARY + 3, "repeat")
                await self.deliver(ws, UPDATED, "before-update-enable", BOUNDARY + 4, "stale")
                await self.deliver(ws, UPDATED, "new-update", BOUNDARY + 6, "current")
                await self.deliver(ws, UPDATED, "new-update", BOUNDARY + 7, "duplicate")
                await ws.send_json({"type": "fixture_end"})
                await ws.receive(timeout=7)
            elif self.sockets in (3, 4):
                await self.deliver(ws, PUBLISHED, "named-publish", None, "named-publish")
                await self.deliver(ws, UPDATED, "named-update", None, "named-update")
                await ws.send_json({"type": "fixture_end"})
                await ws.receive(timeout=7)
            else:
                raise AssertionError("unexpected reconnect")
        except Exception as exc:
            self.errors.append(repr(exc))
        finally:
            await ws.close()
        return ws

    @staticmethod
    async def deliver(ws, kind, event_id, sequence, cursor, acknowledge=True):
        frame = {"type": "event", "cursor": cursor, "event": event(kind, event_id)}
        if sequence is not None:
            frame["sequence"] = str(sequence)
        await ws.send_json(frame)
        if acknowledge:
            assert await ws.receive_json(timeout=7) == {"type": "ack", "cursor": cursor}


async def check(directory, command, named_watch, catalog):
    fixture = Fixture()
    runner = web.AppRunner(fixture.app, max_line_size=16 * 1024)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0]
    address = f"http://{host}:{port}"
    try:
        with TemporaryDirectory(prefix="utunoti-recovery-loopback-") as cache:
            env = {k: v for k, v in os.environ.items() if not k.startswith("UTUNOTI_")}
            env.update(UTUNOTI_BASE_URL=address, UTUNOTI_API_KEY=KEY, UTUNOTI_CACHE_DIR=cache,
                       UTUNOTI_EVENT_CONSUMER="pull-test", UTUNOTI_EVENT_LIMIT="1",
                       UTUNOTI_REQUESTS_PER_SECOND="100")

            async def run(action, *, fail=None, **overrides):
                args = [arg.replace("{action}", action) for arg in command]
                if args == command:
                    args.append(action)
                process = await asyncio.create_subprocess_exec(
                    *args, cwd=directory, env={**env, **overrides},
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                )
                try:
                    stdout, stderr = await asyncio.wait_for(process.communicate(), 90)
                finally:
                    if process.returncode is None:
                        process.kill()
                        await process.wait()
                if fail:
                    assert process.returncode and fail in stderr.decode(), (stdout, stderr)
                    return None
                assert process.returncode == 0, (stdout, stderr, fixture.errors)
                lines = stdout.decode().splitlines()
                return next((json.loads(line) for line in lines if line.startswith("{")), None)

            if catalog:
                assert await run("catalog-fixture") == {"catalog": True}
                assert not fixture.errors, fixture.errors
                print("PASS catalog pages, changes, pending, and cursor expiry")
                return
            await run("watch-fixture", UTUNOTI_NAMED_WATCH="1" if named_watch else "0")
            first = await run("pull")
            assert first == {"event_ids": ["first"], "next_cursor": "page-1", "has_more": True, "gap": None}, first
            assert await run("pull") == first
            second = await run("pull", UTUNOTI_EVENT_CURSOR="page-1")
            assert second == {"event_ids": ["second"], "next_cursor": "page-2", "has_more": False, "gap": None}
            await run("ack", UTUNOTI_EVENT_CONSUMER="other", UTUNOTI_EVENT_CURSOR="page-1", fail="INVALID_CURSOR")
            await run("ack", UTUNOTI_EVENT_CURSOR="page-1", UTUNOTI_API_KEY="fixture-revoked-key",
                      fail="INVALID_API_KEY")
            for _ in range(2):
                assert await run("ack", UTUNOTI_EVENT_CURSOR="page-1") == {"confirmed": True}
            assert (await run("pull"))["event_ids"] == []
            options = {"UTUNOTI_EVENT_CURSOR": "history", "UTUNOTI_EVENT_TYPES": f"{PUBLISHED},{UPDATED}"}
            assert (await run("pull", **options))["event_ids"] == []
            assert await run("configure", UTUNOTI_EVENT_TYPES=f"{PUBLISHED},{UPDATED}") == {"configured": True}
            gap = await run("pull", **options)
            assert gap == {"event_ids": ["recent"], "next_cursor": "page-3", "has_more": False, "gap": GAP}
        assert not fixture.errors, fixture.errors
        assert fixture.puts == 2
        assert fixture.sockets == (4 if named_watch else 2)
        assert fixture.gets == [None, 'W/"v1"'], fixture.gets
        assert fixture.confirmations == ["page-1", "page-1"]
        print("PASS recovery transport, callback filtering, cache invalidation, replay, and explicit page ACK")
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cwd", required=True, type=Path)
    parser.add_argument("--named-watch", action="store_true", help="Verify PHP's named unfiltered watch")
    parser.add_argument("--catalog", action="store_true", help="Verify the PHP catalog client")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ["--"]:
        args.command.pop(0)
    if not args.command:
        parser.error("provide a fixture client command after --")
    asyncio.run(check(args.cwd, args.command, args.named_watch, args.catalog))
