"""Run an SDK smoke example on a loopback service."""

import argparse
import asyncio
from collections import deque
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

from aiohttp import web

sys.path.insert(0, str(Path(__file__).parent / "python" / "tests"))
from core_smoke import boot, stop
from test_http import CHANNEL, KEY, FakeCore, problem, utc
from test_watch import ack, envelope, ready, resume


class Fixture(FakeCore):
    def __init__(self, expired_resume, handshake_limit):
        super().__init__(time.time, "sdk-smoke")
        self.expired_resume = expired_resume
        self.handshake_limit = handshake_limit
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

    async def video_list(self, request):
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
        mode = "expired cursor and ETag revalidation" if self.expired_resume else "reconnect"
        print(f"PASS shared fixture ({len(self.calls)} calls, shortest gap {self.shortest_gap:.3f}s, "
              f"no rate-limit rejection, {mode}, WebSocket ACK)")


async def run_example(args, address, key, channel, cache, notify):
    env = {k: v for k, v in os.environ.items() if not k.startswith("UTUNOTI_")}
    env.update({
        "UTUNOTI_BASE_URL": address, "UTUNOTI_API_KEY": key, "UTUNOTI_SMOKE_CHANNEL": channel,
        "UTUNOTI_CACHE_DIR": str(cache), "UTUNOTI_REQUESTS_PER_SECOND": "4",
    })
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

                await run_example(args, address, key, DEMO_CHANNEL, work / "cache", False)
            finally:
                await stop(child)
            print("PASS Rust demo REST smoke")
        else:
            fixture = Fixture(args.expired_resume, args.handshake_limit)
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
    parser.add_argument("--expired-resume", action="store_true", help="Expire the first saved cursor in the loopback fixture")
    parser.add_argument("--handshake-limit", action="store_true", help="Reject the first WebSocket upgrade with Retry-After")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ["--"]:
        args.command.pop(0)
    if not args.command:
        parser.error("provide an SDK example command after --")
    asyncio.run(check(args))
