"""Run an SDK smoke example on a loopback service."""

import argparse
import asyncio
from collections import deque
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

from aiohttp import ClientSession, web

sys.path.insert(0, str(Path(__file__).parent / "python" / "tests"))
from core_smoke import boot, stop
from test_http import CHANNEL, KEY, FakeCore, problem, utc
from test_watch import ack, envelope, ready, resume


EXTRA_CHANNEL = "UC0000000000000000000002"


class Fixture(FakeCore):
    def __init__(self, expired_resume, handshake_limit, snapshot_limit):
        super().__init__(time.time, "sdk-smoke")
        self.expired_resume = expired_resume
        self.handshake_limit = handshake_limit
        self.snapshot_limit = snapshot_limit
        self.snapshot_retry_at = None
        self.snapshot_reads = 0
        self.snapshot_video_calls = []
        self.handshake_refused_at = None
        self.pending_sent = 0.0
        self.arrivals = deque()
        self.last_arrival = None
        self.shortest_gap = float("inf")
        self.over_limit = 0
        self.quotas = 0
        self.first_list = True
        self.resumes = []
        self.acks = []
        self.errors = []
        self.overrides[("GET", "/v1/usage")] = self.quota
        self.overrides[("GET", "/v1/ws")] = self.watch
        self.on_videos = self.video_list
        if self.snapshot_limit:
            self.overrides[("GET", "/v1/subscriptions")] = self.followed

    async def handle(self, request):
        now = time.monotonic()
        if self.last_arrival is not None:
            self.shortest_gap = min(self.shortest_gap, now - self.last_arrival)
        self.last_arrival = now
        while self.arrivals and now - self.arrivals[0] >= 1:
            self.arrivals.popleft()
        self.arrivals.append(now)
        if len(self.arrivals) > 5:
            self.over_limit += 1
            return problem(403, "LIST_RATE_LIMIT", retry_at=utc(time.time() + 1))
        return await super().handle(request)

    async def quota(self, _request):
        self.quotas += 1
        now = time.time()
        start = int(now) // 3600 * 3600
        used = len(self.metered)
        return web.json_response({
            "phase": "beta", "limit": 60, "used": used, "remaining": 60 - used,
            "window_start": utc(start), "reset_at": utc(start + 3600), "observed_at": utc(now),
        })

    async def followed(self, request):
        items = list(self.subscriptions.get(self.account(KEY), {}).values())
        if self.resumes == self.expected_resumes() and items:
            self.snapshot_reads += 1
            items.append({
                "channel_id": EXTRA_CHANNEL, "title": "Second synthetic channel",
                "subscribed_at": utc(time.time()),
            })
        return web.json_response({"items": items})

    async def video_list(self, request):
        if self.snapshot_limit and self.resumes == self.expected_resumes():
            channel = request.path.split("/")[3]
            self.snapshot_video_calls.append(channel)
            if channel == EXTRA_CHANNEL:
                if self.snapshot_retry_at is None:
                    self.snapshot_retry_at = time.time() + 1.5
                    return problem(
                        403, "LIST_RATE_LIMIT", rate_limit_scope="account_minute",
                        retry_at=utc(self.snapshot_retry_at),
                    )
                if time.time() < self.snapshot_retry_at - 0.02:
                    self.errors.append("The SDK requested the remaining snapshot before retry_at")

        if self.first_list:
            self.first_list = False
            self.pending_sent = time.monotonic()
            return self.pending(time.time() + 1, "1")
        if self.pending_sent:
            if time.monotonic() - self.pending_sent < 0.98:
                self.errors.append("The SDK retried before Retry-After")
            self.pending_sent = 0.0
        if request.headers.get("If-None-Match") == 'W/"video-v1"':
            return web.Response(status=304, headers=self.fresh_headers())
        return await self.default_video(request)

    async def watch(self, request):
        if self.handshake_limit:
            self.handshake_limit = False
            self.handshake_refused_at = time.monotonic()
            return problem(403, "WS_CONNECTION_LIMIT", retry_at=utc(time.time() + 1), headers={"Retry-After": "1"})
        if self.handshake_refused_at is not None:
            if time.monotonic() - self.handshake_refused_at < 0.98:
                self.errors.append("The SDK opened a WebSocket before Retry-After")
            self.handshake_refused_at = None
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        try:
            message = await ws.receive_json(timeout=12)
            self.resumes.append(message)
            if self.resumes == [resume(None)]:
                await ws.send_json(ready("base"))
                await self.deliver(ws, "publish", "published")
                await ws.close(code=1001, message=b"fixture reconnect")
            elif self.expired_resume and self.resumes == [resume(None), resume("publish")]:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
            elif self.resumes == self.expected_resumes():
                start = "new-anchor" if self.expired_resume else "publish"
                duplicate = "publish-replay" if self.expired_resume else "publish"
                await ws.send_json(ready(start))
                await self.deliver(ws, duplicate, "published", event_id="smoke-publish")
                if self.expired_resume and not any(status == 304 for _, status in self.metered):
                    raise ValueError("The SDK acknowledged a replay before cache revalidation")
                await self.deliver(ws, "update", "updated")
                # Leave the connection open until the example stops its watcher.
                await ws.receive(timeout=12)
            else:
                raise ValueError(f"Unexpected resume sequence {self.resumes}")
        except (ValueError, TypeError, TimeoutError) as error:
            self.errors.append(str(error))
            await ws.close(code=1011)
        return ws

    async def deliver(self, ws, cursor, kind, event_id=None):
        frame = envelope(cursor, event_id or f"smoke-{cursor}", f"video.{kind}")
        frame["event"]["channel_id"] = CHANNEL
        await ws.send_json(frame)
        response = await ws.receive_json(timeout=12)
        if response != ack(cursor):
            raise ValueError(f"Missing ACK for {cursor}")
        self.acks.append(cursor)

    def expected_resumes(self):
        normal = [resume(None), resume("publish")]
        return normal + [resume(None)] if self.expired_resume else normal

    def verify(self):
        assert not self.errors, self.errors
        assert not self.over_limit, f"{self.over_limit} calls exceeded the rate limit"
        assert self.shortest_gap >= 0.21, f"Unpaced send gap: {self.shortest_gap:.3f}s"
        assert self.quotas >= 2 and self.metered and not any(self.subscriptions.values())
        assert self.resumes == self.expected_resumes(), self.resumes
        duplicate = "publish-replay" if self.expired_resume else "publish"
        assert self.acks == ["publish", duplicate, "update"], self.acks
        if self.expired_resume:
            assert any(status == 304 for _, status in self.metered), self.metered
        if self.snapshot_limit:
            assert self.snapshot_reads == 1, self.snapshot_reads
            assert self.snapshot_video_calls.count(CHANNEL) == 1, self.snapshot_video_calls
            assert self.snapshot_video_calls.count(EXTRA_CHANNEL) == 2, self.snapshot_video_calls
        mode = "expired cursor and ETag revalidation" if self.expired_resume else "reconnect"
        if self.snapshot_limit:
            mode += ", account-minute retry resumed the partial snapshot"
        print(f"PASS shared fixture ({len(self.calls)} calls, shortest gap {self.shortest_gap:.3f}s, "
              f"no rate-limit rejection, {mode}, WebSocket ACK)")


async def serve_subscription_contract(args, address, key, channel, cache):
    """Record SDK requests while the actual demo core makes every HTTP decision."""
    path = "/v1/subscriptions"
    authority = {"Authorization": f"Bearer {key}"}
    received = []
    sent = []
    async with ClientSession() as session:
        async def forward(request):
            assert request.headers.get("Authorization") == authority["Authorization"]
            assert request.method == "GET" and request.path in {"/v1/me", path}
            headers = dict(authority)
            validator = request.headers.get("If-None-Match")
            if validator is not None:
                headers["If-None-Match"] = validator
            if request.path == path:
                if len(received) == 2:
                    async with session.post(address + path, headers=authority,
                                            json={"channel_id": channel}) as response:
                        assert response.status == 201, await response.text()
                if len(received) == 3:
                    current = received[-1][2]["ETag"]
                    for _ in range(6):
                        async with session.get(address + path, headers={
                            **authority, "If-None-Match": current,
                        }) as response:
                            assert response.status == 304, await response.text()
                sent.append(time.time())
            async with session.get(address + request.path, headers=headers) as response:
                body = await response.read()
                response_headers = {name: response.headers[name]
                                    for name in ("ETag", "Cache-Control", "Vary", "Content-Type", "Retry-After")
                                    if name in response.headers}
                if request.path == path:
                    received.append((validator, response.status, response_headers, body, time.time()))
                return web.Response(status=response.status, headers=response_headers, body=body)

        app = web.Application()
        app.router.add_route("GET", "/v1/{route}", forward)
        runner = web.AppRunner(app)
        await runner.setup()
        try:
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            (host, port), = runner.addresses
            await run_example(args, f"http://{host}:{port}", key, channel, cache, False)
        finally:
            await runner.cleanup()
    assert [record[1] for record in received] == [200, 304, 200, 403], received
    initial, unchanged, changed, limited = received
    assert initial[0] is None and json.loads(initial[3]) == {"items": []}
    assert unchanged[0] == initial[2]["ETag"] == unchanged[2]["ETag"]
    assert unchanged[3] == b""
    assert changed[0] == unchanged[2]["ETag"] != changed[2]["ETag"]
    assert [item["channel_id"] for item in json.loads(changed[3])["items"]] == [channel]
    for entry in (initial, unchanged, changed):
        assert {"private", "no-cache"} <= set(entry[2]["Cache-Control"].replace(" ", "").split(","))
        assert "authorization" in entry[2]["Vary"].lower()
    error = json.loads(limited[3])
    assert (error["code"], error["rate_limit_scope"]) == ("LIST_RATE_LIMIT", "account_minute")
    retry_at = datetime.fromisoformat(error["retry_at"]).timestamp()
    assert sent[0] + 59.9 <= retry_at <= initial[4] + 60.1, error
    print("PASS Rust core subscriptions: 200, 304, external follow, 403, SDK cooldown without a fifth GET")


async def run_example(args, address, key, channel, cache, notify):
    env = {k: v for k, v in os.environ.items() if not k.startswith("UTUNOTI_")}
    env.update({
        "UTUNOTI_BASE_URL": address, "UTUNOTI_API_KEY": key, "UTUNOTI_SMOKE_CHANNEL": channel,
        "UTUNOTI_CACHE_DIR": str(cache), "UTUNOTI_REQUESTS_PER_SECOND": "4",
    })
    if args.server:
        env["UTUNOTI_SMOKE_REAL_CORE"] = "1"
    if args.subscription_contract:
        env["UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT"] = "1"
    if notify:
        env["UTUNOTI_SMOKE_NOTIFY"] = "1"
    child = await asyncio.create_subprocess_exec(*args.command, cwd=args.cwd, env=env)
    try:
        code = await asyncio.wait_for(child.wait(), 180)
    finally:
        if child.returncode is None:
            child.terminate()
            await child.wait()
    if code:
        raise RuntimeError(f"SDK smoke process exited with code {code}")


async def check(args):
    with TemporaryDirectory(prefix="utunoti-sdk-smoke-") as path:
        work = Path(path)
        if args.server:
            child, key, address = await boot(args.server.resolve(), work)
            try:
                from core_smoke import CHANNEL as DEMO_CHANNEL

                if args.subscription_contract:
                    await serve_subscription_contract(args, address, key, DEMO_CHANNEL, work / "cache")
                else:
                    await run_example(args, address, key, DEMO_CHANNEL, work / "cache", False)
            finally:
                await stop(child)
            if not args.subscription_contract:
                print("PASS Rust demo REST smoke")
        else:
            fixture = Fixture(args.expired_resume or args.snapshot_limit, args.handshake_limit, args.snapshot_limit)
            address = await fixture.start()
            try:
                await run_example(args, address, KEY, CHANNEL, work / "cache", True)
                fixture.verify()
            finally:
                await fixture.runner.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cwd", type=Path, required=True)
    parser.add_argument("--server", type=Path)
    parser.add_argument("--subscription-contract", action="store_true",
                        help="Check real Core subscription ETags and the account-minute cooldown (requires --server)")
    parser.add_argument("--expired-resume", action="store_true", help="Expire the first saved cursor in the loopback fixture")
    parser.add_argument("--snapshot-limit", action="store_true",
                        help="Expire the cursor and rate-limit the second channel during snapshot rebuild")
    parser.add_argument("--handshake-limit", action="store_true", help="Reject the first WebSocket upgrade with Retry-After")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ["--"]:
        args.command.pop(0)
    if args.snapshot_limit and args.server:
        parser.error("--snapshot-limit uses the shared test fixture instead of --server")
    if args.subscription_contract and not args.server:
        parser.error("--subscription-contract requires --server")
    if not args.command:
        parser.error("provide an SDK example command after --")
    asyncio.run(check(args))
