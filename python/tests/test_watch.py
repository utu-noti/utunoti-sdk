"""Notification protocol tests against a real loopback HTTP/WebSocket server."""

import asyncio
from collections.abc import Awaitable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import signal
import sys
import unittest
from unittest.mock import patch

from aiohttp import WSMsgType, web

from utunoti import UtuNotiClient, UtuNotiError

CHANNEL = "UC" + "w" * 22
VIDEO = "Synthetic01"
API_KEY = "local-synthetic-key"
OBSERVED = "2026-12-03T01:00:00Z"
TIMEOUT = 4
IDENTITY = {
    "environment_id": "local-environment",
    "account_id": "local-account",
    "notification_stream_id": "local-notifications",
}


def envelope(cursor, event_id, kind="video.published"):
    event = {
        "event_id": event_id,
        "type": kind,
        "channel_id": CHANNEL,
        "observed_at": OBSERVED,
    }
    if kind == "channel.list_changed":
        event["list_version"] = 'W/"changed"'
    else:
        event.update(video_id=VIDEO, published_at=OBSERVED)
    return {"type": "event", "cursor": cursor, "event": event}


def ready(cursor):
    return {"type": "ready", "cursor": cursor}


def ack(cursor):
    return {"type": "ack", "cursor": cursor}


def resume(cursor):
    return {"type": "resume", "cursor": cursor}


def subscriptions():
    return web.json_response({"items": [{
        "channel_id": CHANNEL, "title": "Synthetic channel", "subscribed_at": OBSERVED,
    }]})


def videos(etag='W/"version"', *, channel_id=CHANNEL):
    expires = datetime.now(timezone.utc) + timedelta(hours=1)
    return web.json_response(
        {"channel_id": channel_id, "items": []},
        headers={
            "ETag": etag,
            "Cache-Control": "private, max-age=60",
            "UtuNoti-Data-Expires-At": expires.isoformat(),
        },
    )


async def within(test: Awaitable):
    return await asyncio.wait_for(test, TIMEOUT)


async def accept(request, *, autoping=True):
    ws = web.WebSocketResponse(autoping=autoping)
    await ws.prepare(request)
    return ws, await within(ws.receive_json())


class WatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.cache = Path(temp.name)
        self.ws_keys = []
        self.release_gates = []
        self.watch_tasks = []
        self.runners = []

    async def asyncTearDown(self):
        for gate in self.release_gates:
            gate.set()
        for task in self.watch_tasks:
            await self.stop(task)
        for runner in reversed(self.runners):
            await runner.cleanup()

    def gate(self):
        gate = asyncio.Event()
        self.release_gates.append(gate)
        return gate

    def watch(self, client, handler):
        task = asyncio.create_task(client.watch(handler))
        self.watch_tasks.append(task)
        return task

    async def watch_cli(self, base):
        return await asyncio.create_subprocess_exec(
            sys.executable, "-m", "utunoti", "--base-url", base,
            "--cache-dir", str(self.cache), "watch",
            env={
                **os.environ,
                "UTUNOTI_API_KEY": API_KEY,
                "XDG_CONFIG_HOME": str(self.cache / "config"),
                "APPDATA": str(self.cache / "config"),
                "LOCALAPPDATA": str(self.cache / "config"),
            },
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )

    async def stop(self, task):
        if task.done():
            await asyncio.gather(task, return_exceptions=True)
        else:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await within(task)

    async def start(self, app):
        runner = web.AppRunner(app, shutdown_timeout=0.2)
        await runner.setup()
        self.runners.append(runner)
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]
        return f"http://127.0.0.1:{port}"

    async def service(self, ws_handler, *, me=None, list_subs=None, list_videos=None, routes=()):
        async def default_me(request):
            return web.json_response(IDENTITY, headers={"Cache-Control": "no-store"})

        async def checked_ws(request):
            self.ws_keys.append(request.headers.get("Authorization"))
            return await ws_handler(request)

        app = web.Application()
        app.router.add_get("/v1/me", me or default_me)
        app.router.add_get("/v1/ws", checked_ws)
        if list_subs:
            app.router.add_get("/v1/subscriptions", list_subs)
        if list_videos:
            app.router.add_get("/v1/channels/{channel_id}/videos", list_videos)
        for method, path, handler in routes:
            app.router.add_route(method, path, handler)
        return await self.start(app)

    def client(self, base_url, *, api_key=API_KEY, **kwargs):
        return UtuNotiClient(
            api_key=api_key, base_url=base_url, cache_dir=self.cache,
            backoff_jitter=lambda _: 0, **kwargs,
        )

    async def test_ack_after_callback_and_reconnect_deduplicates_lost_confirmation(self):
        resumes, acks, handled = [], [], []
        entered = asyncio.Event()
        let_handler_return = self.gate()
        done = asyncio.Event()

        async def handler(event):
            handled.append((event.event_id, event.type))
            if event.event_id == "publish":
                entered.set()
                await let_handler_return.wait()

        async def websocket(request):
            ws, message = await accept(request, autoping=False)
            resumes.append(message)
            if len(resumes) == 1:
                await ws.send_json(ready("cursor-start"))
                await ws.send_json(envelope("cursor-a", "publish"))
                await within(entered.wait())
                # While the handler is held, the SDK must keep reading control frames.
                # Since it hasn't completed the handler, only the Pong may arrive here.
                await ws.ping(b"check-before-ack")
                first = await within(ws.receive())
                self.assertEqual((first.type, first.data), (WSMsgType.PONG, b"check-before-ack"))
                let_handler_return.set()
                acks.append(await within(ws.receive_json()))
                # Drop the connection before the core could record the received ACK.
                request.transport.abort()
            else:
                await ws.send_json(ready("cursor-a"))
                await ws.send_json(envelope("cursor-b", "publish"))
                await ws.send_json(envelope("cursor-c", "edit", "video.updated"))
                acks.extend([await within(ws.receive_json()), await within(ws.receive_json())])
                done.set()
                await ws.receive()
            return ws

        base = await self.service(websocket)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(done.wait())
            await self.stop(task)
        self.assertEqual(resumes, [resume(None), resume("cursor-a")])
        self.assertEqual(acks, [ack("cursor-a"), ack("cursor-b"), ack("cursor-c")])
        self.assertEqual(handled, [("publish", "video.published"), ("edit", "video.updated")])
        self.assertEqual(self.ws_keys, [f"Bearer {API_KEY}"] * 2)

    async def test_selected_types_preserve_transport_progress_and_activation_boundary(self):
        selections, resumes, confirmed, handled = [], [], [], []
        first_done = asyncio.Event()
        last_done = asyncio.Event()
        list_fetches = []

        async def configure(request):
            self.assertEqual(request.headers.get("Authorization"), f"Bearer {API_KEY}")
            options = await request.json()
            self.assertEqual(options["consumer_id"], "workers")
            selections.append(options["event_types"])
            enabled_after = {"video.published": "9007199254740990"}
            if "video.updated" in options["event_types"]:
                enabled_after["video.updated"] = "9007199254740992"
            return web.json_response({
                "consumer_id": "workers", "resume_cursor": "c0", "enabled_after": enabled_after,
            })

        async def list_videos(request):
            list_fetches.append(request.headers.get("If-None-Match"))
            return videos()

        async def websocket(request):
            ws, message = await accept(request)
            resumes.append(message)
            await ws.send_json(ready(message["cursor"]))
            visit = len(resumes)
            if visit == 1:
                frames = [
                    (1, "update-disabled", "video.updated", "9007199254740991"),
                    (2, "list-changed", "channel.list_changed", "9007199254740992"),
                    (3, "publication", "video.published", "9007199254740993"),
                ]
            elif visit == 2:
                frames = [
                    (4, "update-at-boundary", "video.updated", "9007199254740992"),
                    (5, "update", "video.updated", "9007199254740993"),
                ]
            else:
                frames = [(5, "update", "video.updated", "9007199254740993")]
            for cursor, ident, kind, position in frames:
                await ws.send_json({**envelope(f"c{cursor}", ident, kind), "sequence": position})
                if visit == 2 and cursor == 5:
                    self.assertIn((await within(ws.receive())).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
                    return ws
                confirmed.append(await within(ws.receive_json()))
            (first_done if visit == 1 else last_done).set()
            await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)
            if len(resumes) == 2:
                raise RuntimeError("handler interrupted")

        base = await self.service(websocket, list_videos=list_videos,
                                  routes=[("PUT", "/v1/events/consumer", configure)])
        both = ["video.published", "video.updated"]
        async with self.client(base, requests_per_second=200) as client:
            await client.get_videos(CHANNEL)
            watcher = asyncio.create_task(client.watch(handler, event_types=["video.published"], consumer_id="workers"))
            self.watch_tasks.append(watcher)
            await within(first_done.wait())
            await self.stop(watcher)
            await client.get_videos(CHANNEL)
            with self.assertRaises(UtuNotiError) as failed:
                await within(client.watch(handler, event_types=both, consumer_id="workers"))
            self.assertEqual(failed.exception.code, "HANDLER_ERROR")

        async with self.client(base, requests_per_second=200) as client:
            watcher = asyncio.create_task(client.watch(handler, event_types=both, consumer_id="workers"))
            self.watch_tasks.append(watcher)
            await within(last_done.wait())
            await self.stop(watcher)

        self.assertEqual(resumes, [resume("c0"), resume("c3"), resume("c4")])
        self.assertEqual(confirmed, [ack(f"c{position}") for position in range(1, 6)])
        self.assertEqual(handled, ["publication", "update", "update"])
        self.assertEqual(selections, [["video.published"], both, both])
        self.assertEqual(list_fetches, [None, 'W/"version"'])

    async def test_recovery_reads_signed_pages_and_confirms_explicitly(self):
        calls = []
        event1 = envelope("unused", "retained-publish")["event"]
        event2 = envelope("unused", "retained-update", "video.updated")["event"]
        gap = {"reason": "history_unavailable", "available_since": OBSERVED}

        async def recovery(request):
            self.assertEqual(request.headers.get("Authorization"), f"Bearer {API_KEY}")
            payload = await request.json()
            calls.append((request.path, payload))
            if request.path.endswith("/ack"):
                if payload["consumer_id"] != "workers":
                    return web.json_response({"code": "INVALID_EVENT_CURSOR"}, status=400)
                return web.json_response({"confirmed": True})
            later = payload.get("cursor") == "signed-1"
            return web.json_response({
                "events": [event2] if later else [event1],
                "next_cursor": "signed-2" if later else "signed-1",
                "has_more": not later,
                "gap": None if later else gap,
            })

        async def websocket(_request):
            self.fail("Pull and acknowledgement must not open a WebSocket")

        base = await self.service(websocket, routes=[
            ("POST", "/v1/events/pull", recovery), ("POST", "/v1/events/ack", recovery),
        ])
        both = ["video.published", "video.updated"]
        async with self.client(base, requests_per_second=200) as client:
            first = await client.pull_events(consumer_id="workers", event_types=both, limit=1)
        async with self.client(base, requests_per_second=200) as client:
            self.assertEqual(await client.pull_events(consumer_id="workers", event_types=both, limit=1), first)
            self.assertEqual(first.events[0].event_id, "retained-publish")
            self.assertTrue(first.has_more)
            self.assertEqual(first.gap.available_since.isoformat(), "2026-12-03T01:00:00+00:00")
            with self.assertRaises(UtuNotiError) as wrong_consumer:
                await client.ack_events(first.next_cursor, consumer_id="other")
            self.assertEqual(wrong_consumer.exception.code, "INVALID_EVENT_CURSOR")
            await client.ack_events(first.next_cursor, consumer_id="workers")
            await client.ack_events(first.next_cursor, consumer_id="workers")
            last = await client.pull_events(consumer_id="workers", cursor=first.next_cursor)
            self.assertFalse(last.has_more)
            self.assertIsNone(last.gap)
            self.assertEqual(last.events[0].type, "video.updated")
            await client.ack_events(last.next_cursor, consumer_id="workers")
            with self.assertRaises(UtuNotiError) as invalid_limit:
                await client.pull_events(limit=101)
            self.assertEqual(invalid_limit.exception.code, "INVALID_ARGUMENT")

        self.assertEqual(calls, [
            ("/v1/events/pull", {"consumer_id": "workers", "event_types": both, "limit": 1}),
            ("/v1/events/pull", {"consumer_id": "workers", "event_types": both, "limit": 1}),
            ("/v1/events/ack", {"consumer_id": "other", "cursor": "signed-1"}),
            ("/v1/events/ack", {"consumer_id": "workers", "cursor": "signed-1"}),
            ("/v1/events/ack", {"consumer_id": "workers", "cursor": "signed-1"}),
            ("/v1/events/pull", {"consumer_id": "workers", "cursor": "signed-1"}),
            ("/v1/events/ack", {"consumer_id": "workers", "cursor": "signed-2"}),
        ])

    async def test_handler_error_preserves_last_success_and_replays_on_restart(self):
        stages, resumes, acks = [], [], []
        replayed = asyncio.Event()

        async def websocket(request):
            ws, message = await accept(request)
            resumes.append(message)
            await ws.send_json(ready("cursor-0" if len(resumes) == 1 else "cursor-1"))
            if len(resumes) == 1:
                await ws.send_json(envelope("cursor-1", "first"))
                acks.append(await within(ws.receive_json()))
                await ws.send_json(envelope("cursor-2", "second"))
                self.assertIn((await within(ws.receive())).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
            else:
                await ws.send_json(envelope("cursor-2", "second"))
                acks.append(await within(ws.receive_json()))
                replayed.set()
                await ws.receive()
            return ws

        async def failing(event):
            stages.append(event.event_id)
            if event.event_id == "second":
                raise RuntimeError(f"callback failure carrying {API_KEY}")

        async def succeeding(event):
            stages.append(event.event_id)

        base = await self.service(websocket)
        async with self.client(base) as client:
            with self.assertRaises(UtuNotiError) as failure:
                await within(client.watch(failing))
            self.assertEqual(failure.exception.code, "HANDLER_ERROR")
            self.assertNotIn(API_KEY, str(failure.exception))
        async with self.client(base) as client:
            task = self.watch(client, succeeding)
            await within(replayed.wait())
            await self.stop(task)
        self.assertEqual(stages, ["first", "second", "second"])
        self.assertEqual(resumes, [resume(None), resume("cursor-1")])
        self.assertEqual(acks, [ack("cursor-1"), ack("cursor-2")])

    async def test_one_consumer_per_stream_and_reuse_after_close(self):
        connected = asyncio.Queue()
        resumes = []

        async def websocket(request):
            ws, message = await accept(request)
            resumes.append(message)
            await ws.send_json(ready(message["cursor"] or "cursor-start"))
            await ws.send_json(envelope("cursor-saved", "shared"))
            await within(ws.receive_json())
            connected.put_nowait(None)
            await ws.receive()
            return ws

        async def receiving(_):
            pass

        base = await self.service(websocket)
        async with self.client(base) as first, self.client(base) as second:
            first_watch = self.watch(first, receiving)
            await within(connected.get())
            with self.assertRaises(UtuNotiError) as failure:
                await within(second.watch(receiving))
            self.assertEqual(failure.exception.code, "STREAM_BUSY")
            competitor = await self.watch_cli(base)
            try:
                stdout, stderr = await within(competitor.communicate())
                self.assertEqual(competitor.returncode, 1, stderr.decode())
                self.assertEqual(stdout, b"")
                self.assertIn(b"STREAM_BUSY", stderr)
            finally:
                if competitor.returncode is None:
                    competitor.kill()
                    await within(competitor.communicate())
            self.assertEqual(len(self.ws_keys), 1)
            await self.stop(first_watch)
            second_watch = self.watch(second, receiving)
            await within(connected.get())
            await self.stop(second_watch)
        self.assertEqual(resumes, [resume(None), resume("cursor-saved")])

    async def test_restart_after_key_rotation_and_stream_isolation(self):
        cases = {
            "first": ({}, None, "cursor-original"),
            "rotated": ({}, "cursor-original", "cursor-original"),
            "other-stream": ({"notification_stream_id": "other-stream"}, None, "cursor-stream"),
            "other-account": ({"account_id": "other-account"}, None, "cursor-account"),
            "other-env": ({"environment_id": "other-env"}, None, "cursor-env"),
        }
        requests, callbacks = [], []
        acked = asyncio.Queue()

        async def me(request):
            key = request.headers["Authorization"].removeprefix("Bearer synthetic-token-")
            changes = cases[key][0]
            return web.json_response(IDENTITY | changes)

        async def websocket(request):
            key = request.headers["Authorization"].removeprefix("Bearer synthetic-token-")
            _, previous, cursor = cases[key]
            ws, message = await accept(request)
            requests.append((key, message))
            await ws.send_json(ready(previous or f"start-{key}"))
            await ws.send_json(envelope(cursor, "same-event-id"))
            acked.put_nowait(await within(ws.receive_json()))
            await ws.receive()
            return ws

        async def handler(event):
            callbacks.append(event.event_id)

        base = await self.service(websocket, me=me)
        for key, (_, previous, cursor) in cases.items():
            async with self.client(base, api_key=f"synthetic-token-{key}") as client:
                task = self.watch(client, handler)
                self.assertEqual(await within(acked.get()), ack(cursor))
                self.assertEqual(requests[-1], (key, resume(previous)))
                await self.stop(task)
        self.assertEqual(callbacks, ["same-event-id"] * 4)

    async def test_reconnect_and_ws_ack_during_active_rest_cooldown(self):
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=55)
        resumes, acknowledgements, seen = [], [], []
        done = asyncio.Event()

        async def quota(_request):
            return web.json_response({
                "code": "LIST_RATE_LIMIT", "rate_limit_scope": "account_minute",
                "retry_at": retry_at.isoformat(),
            }, status=403)

        async def websocket(request):
            ws, message = await accept(request)
            resumes.append(message)
            await ws.send_json(ready(message.get("cursor") or "start"))
            await ws.send_json(envelope("event-1", "publish-1"))
            acknowledgements.append(await within(ws.receive_json()))
            if len(resumes) == 1:
                await ws.close()
            else:
                await ws.send_json(envelope("event-2", "update-2", "video.updated"))
                acknowledgements.append(await within(ws.receive_json()))
                done.set()
                await ws.receive()
            return ws

        async def handler(event):
            seen.append(event.event_id)

        base = await self.service(websocket, routes=(("GET", "/v1/usage", quota),))
        async with self.client(base, requests_per_second=100) as client:
            with self.assertRaises(UtuNotiError) as limited:
                await client.get_account_quota()
            self.assertEqual(limited.exception.rate_limit_scope, "account_minute")
            task = self.watch(client, handler)
            await within(done.wait())
            await self.stop(task)
        self.assertEqual(resumes, [resume(None), resume("event-1")])
        self.assertEqual(acknowledgements, [ack("event-1"), ack("event-1"), ack("event-2")])
        self.assertEqual(seen, ["publish-1", "update-2"])
        self.assertLess(datetime.now(timezone.utc), retry_at)

    async def test_rebuild_resumes_from_anchor_and_keeps_completed_snapshots_after_rate_limit(self):
        second = "UC" + "x" * 22
        snapshot_channels = [CHANNEL, second]
        resumes, acknowledgements, fetched, seen = [], [], [], []
        list_calls = 0
        retry_at = None
        done = asyncio.Event()
        limited = asyncio.Event()

        async def list_subscriptions(_request):
            nonlocal list_calls
            list_calls += 1
            return web.json_response({"items": [{
                "channel_id": channel_id, "title": channel_id, "subscribed_at": OBSERVED,
            } for channel_id in snapshot_channels]})

        async def list_videos(request):
            nonlocal retry_at
            channel_id = request.match_info["channel_id"]
            fetched.append(channel_id)
            if channel_id == second:
                if retry_at is None:
                    await asyncio.sleep(0.1)
                    retry_at = datetime.now(timezone.utc) + timedelta(seconds=1)
                    limited.set()
                    return web.json_response({
                        "code": "LIST_RATE_LIMIT", "rate_limit_scope": "account_minute",
                        "retry_at": retry_at.isoformat(),
                    }, status=403)
                self.assertGreaterEqual(datetime.now(timezone.utc), retry_at)
            return videos(channel_id=channel_id)

        async def websocket(request):
            ws, message = await accept(request, autoping=False)
            resumes.append(message)
            if len(resumes) == 1:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
            else:
                await ws.send_json(ready("rebuild"))
                await ws.send_json(envelope("event", "publish"))
                await ws.send_json(envelope("duplicate", "publish"))
                if len(resumes) == 2:
                    await within(limited.wait())
                    await ws.ping(b"during-minute-wait")
                    pong = await within(ws.receive())
                    self.assertEqual((pong.type, pong.data), (WSMsgType.PONG, b"during-minute-wait"))
                    await ws.close()
                    return ws
                self.assertLess(datetime.now(timezone.utc), retry_at)
                async for frame in ws:
                    if frame.type != WSMsgType.TEXT:
                        break
                    body = json.loads(frame.data)
                    acknowledgements.append(body)
                    if body == ack("duplicate"):
                        done.set()
                        break
            return ws

        async def handler(event):
            seen.append(event.event_id)

        base = await self.service(websocket, list_subs=list_subscriptions, list_videos=list_videos)
        async with self.client(base, requests_per_second=100) as client:
            task = self.watch(client, handler)
            await within(done.wait())
            await self.stop(task)
        self.assertEqual(resumes, [resume(None), resume(None), resume("rebuild")])
        self.assertEqual(fetched, [CHANNEL, second, second])
        self.assertEqual(list_calls, 1)
        self.assertEqual(acknowledgements, [ack("event"), ack("duplicate")])
        self.assertEqual(seen, ["publish"])

    async def test_expired_cursor_rebuilds_before_releasing_buffered_events(self):
        messages, handled, confirmations = [], [], []
        seed_ack = asyncio.Event()
        fetching = asyncio.Event()
        allow_list = self.gate()
        buffered_pong = asyncio.Event()
        finished = asyncio.Event()

        async def list_subs(request):
            return subscriptions()

        async def list_videos(request):
            fetching.set()
            await allow_list.wait()
            return videos()

        async def websocket(request):
            ws, message = await accept(request, autoping=False)
            messages.append(message)
            if len(messages) == 1:
                await ws.send_json(ready("old-start"))
                await ws.send_json(envelope("old-cursor", "seed"))
                self.assertEqual(await within(ws.receive_json()), ack("old-cursor"))
                seed_ack.set()
                await ws.receive()
            elif len(messages) == 2:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
            else:
                await ws.send_json(ready("snapshot-origin"))
                await within(fetching.wait())
                await ws.send_json(envelope("after-1", "during-1"))
                await ws.send_json(envelope("after-2", "during-2", "video.updated"))
                await ws.ping(b"check-during-rebuild")
                pong = await within(ws.receive())
                self.assertEqual((pong.type, pong.data), (WSMsgType.PONG, b"check-during-rebuild"))
                buffered_pong.set()
                confirmations.extend([await within(ws.receive_json()), await within(ws.receive_json())])
                finished.set()
                await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)

        base = await self.service(websocket, list_subs=list_subs, list_videos=list_videos)
        async with self.client(base) as first:
            task = self.watch(first, handler)
            await within(seed_ack.wait())
            await self.stop(task)
        async with self.client(base) as second:
            task = self.watch(second, handler)
            await within(buffered_pong.wait())
            self.assertEqual(handled, ["seed"])
            allow_list.set()
            await within(finished.wait())
            await self.stop(task)
        self.assertEqual(messages, [resume(None), resume("old-cursor"), resume(None)])
        self.assertEqual(handled, ["seed", "during-1", "during-2"])
        self.assertEqual(confirmations, [ack("after-1"), ack("after-2")])

    async def test_restart_retains_pending_rebuild_origin(self):
        messages, handled, fetched = [], [], []
        seed_ack = asyncio.Event()
        rebuild_started = asyncio.Event()
        unblock_previous = self.gate()
        rebuilt = asyncio.Event()

        async def list_subs(request):
            return subscriptions()

        async def list_videos(request):
            fetched.append(request.headers.get("If-None-Match"))
            if len(fetched) == 1:
                rebuild_started.set()
                await unblock_previous.wait()
            return videos()

        async def websocket(request):
            ws, message = await accept(request)
            messages.append(message)
            if len(messages) == 1:
                await ws.send_json(ready("seed-start"))
                await ws.send_json(envelope("seed-cursor", "seed"))
                self.assertEqual(await within(ws.receive_json()), ack("seed-cursor"))
                seed_ack.set()
                await ws.receive()
            elif len(messages) == 2:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
            elif len(messages) == 3:
                await ws.send_json(ready("pending-origin"))
                await ws.send_json(envelope("next-cursor", "during"))
                await ws.receive()
            else:
                await ws.send_json(ready("pending-origin"))
                await ws.send_json(envelope("next-cursor", "during"))
                self.assertEqual(await within(ws.receive_json()), ack("next-cursor"))
                rebuilt.set()
                await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)

        base = await self.service(websocket, list_subs=list_subs, list_videos=list_videos)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(seed_ack.wait())
            await self.stop(task)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(rebuild_started.wait())
            self.assertEqual(handled, ["seed"])
            await self.stop(task)
        unblock_previous.set()
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(rebuilt.wait())
            await self.stop(task)
        self.assertEqual(messages, [resume(None), resume("seed-cursor"), resume(None), resume("pending-origin")])
        self.assertEqual(handled, ["seed", "during"])
        self.assertEqual(fetched, [None, None])

    async def test_list_changed_invalidates_fresh_video_cache_without_callback(self):
        requested_versions = []
        handled = []
        list_changed_acked = asyncio.Event()

        async def list_videos(request):
            requested_versions.append(request.headers.get("If-None-Match"))
            return videos('W/"initial"' if len(requested_versions) == 1 else 'W/"changed"')

        async def websocket(request):
            ws, _ = await accept(request)
            await ws.send_json(ready("start"))
            await ws.send_json(envelope("list-changed-cursor", "list-changed", "channel.list_changed"))
            self.assertEqual(await within(ws.receive_json()), ack("list-changed-cursor"))
            list_changed_acked.set()
            await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)

        base = await self.service(websocket, list_videos=list_videos)
        async with self.client(base) as client:
            await client.get_videos(CHANNEL)
            task = self.watch(client, handler)
            await within(list_changed_acked.wait())
            await client.get_videos(CHANNEL)
            await self.stop(task)
        self.assertEqual(requested_versions, [None, 'W/"initial"'])
        self.assertEqual(handled, [])

    async def test_websocket_redirect_does_not_contact_other_origin(self):
        redirected_requests = []

        async def sink(request):
            redirected_requests.append(request.headers.get("Authorization"))
            return web.Response(status=500)

        other = web.Application()
        other.router.add_get("/capture", sink)
        destination = (await self.start(other)) + "/capture"

        async def websocket(request):
            return web.Response(status=302, headers={"Location": destination})

        async def handler(_):
            self.fail("redirect unexpectedly yielded a notification")

        base = await self.service(websocket)
        async with self.client(base) as client:
            with self.assertRaises(UtuNotiError) as failure:
                await within(client.watch(handler))
        self.assertEqual(failure.exception.code, "REDIRECT_BLOCKED")
        self.assertEqual(self.ws_keys, [f"Bearer {API_KEY}"])
        self.assertEqual(redirected_requests, [])

    async def test_connection_limit_honors_retry_after(self):
        requests = []
        acked = asyncio.Event()

        async def websocket(request):
            requests.append(asyncio.get_running_loop().time())
            if len(requests) == 1:
                return web.json_response(
                    {
                        "type": "about:blank",
                        "title": "Notification connection limit",
                        "status": 403,
                        "code": "WS_CONNECTION_LIMIT",
                    },
                    status=403,
                    content_type="application/problem+json",
                    headers={"Retry-After": "1"},
                )
            ws, message = await accept(request)
            self.assertEqual(message, resume(None))
            await ws.send_json(ready("start"))
            await ws.send_json(envelope("first-cursor", "first"))
            self.assertEqual(await within(ws.receive_json()), ack("first-cursor"))
            acked.set()
            await ws.receive()
            return ws

        async def handler(_):
            pass

        base = await self.service(websocket)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(acked.wait())
            await self.stop(task)
        self.assertEqual(len(requests), 2)
        self.assertGreaterEqual(requests[1] - requests[0], 0.9)

    async def test_hint_during_304_keeps_video_list_pending(self):
        requested_versions = []
        second_request = asyncio.Event()
        second_hint = asyncio.Event()
        first_hint = asyncio.Event()

        async def list_videos(request):
            requested_versions.append(request.headers.get("If-None-Match"))
            if len(requested_versions) == 1:
                return videos('W/"initial"')
            if len(requested_versions) == 2:
                second_request.set()
                await within(second_hint.wait())
                return web.Response(status=304, headers={
                    "ETag": 'W/"initial"',
                    "Cache-Control": "private, max-age=60",
                })
            return videos('W/"newest"')

        async def websocket(request):
            ws, _ = await accept(request)
            await ws.send_json(ready("start"))
            await ws.send_json(envelope("hint-1", "hint-one", "channel.list_changed"))
            self.assertEqual(await within(ws.receive_json()), ack("hint-1"))
            first_hint.set()
            await within(second_request.wait())
            message = envelope("hint-2", "hint-two", "channel.list_changed")
            message["event"]["list_version"] = 'W/"newest"'
            await ws.send_json(message)
            self.assertEqual(await within(ws.receive_json()), ack("hint-2"))
            second_hint.set()
            await ws.receive()
            return ws

        async def handler(_):
            self.fail("list hint was sent to the video handler")

        base = await self.service(websocket, list_videos=list_videos)
        async with self.client(base) as client:
            await client.get_videos(CHANNEL)
            task = self.watch(client, handler)
            await within(first_hint.wait())
            await within(client.get_videos(CHANNEL))
            await within(client.get_videos(CHANNEL))
            await self.stop(task)
        self.assertEqual(requested_versions, [None, 'W/"initial"', 'W/"initial"'])

    async def test_snapshot_concurrency_slot_is_released_during_retry_after(self):
        channels = [CHANNEL, "UC" + "a" * 22, "UC" + "b" * 22]
        active, peak = 0, 0
        requests, received = [], []
        seed_ack = asyncio.Event()
        second_started = asyncio.Event()
        third_started = asyncio.Event()
        finished = asyncio.Event()

        async def list_subs(request):
            return web.json_response({"items": [
                {"channel_id": channel, "title": "Synthetic channel", "subscribed_at": OBSERVED}
                for channel in channels
            ]})

        async def list_videos(request):
            nonlocal active, peak
            channel = request.match_info["channel_id"]
            requests.append((channel, asyncio.get_running_loop().time()))
            position = len(requests)
            active += 1
            peak = max(peak, active)
            try:
                if position == 1:
                    # Let another channel start before asking this one to wait.
                    await within(second_started.wait())
                    return web.json_response(
                        {"code": "LIST_REFRESH_PENDING"},
                        status=202,
                        headers={"Retry-After": "1"},
                    )
                if position == 2:
                    second_started.set()
                    await within(third_started.wait())
                if position == 3:
                    third_started.set()
                return videos(channel_id=channel)
            finally:
                active -= 1

        async def websocket(request):
            ws, message = await accept(request)
            if not seed_ack.is_set():
                self.assertEqual(message, resume(None))
                await ws.send_json(ready("start"))
                await ws.send_json(envelope("old", "seed"))
                self.assertEqual(await within(ws.receive_json()), ack("old"))
                seed_ack.set()
            elif message == resume("old"):
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
                return ws
            else:
                self.assertEqual(message, resume(None))
                await ws.send_json(ready("new-origin"))
                await ws.send_json(envelope("recent", "recent"))
                self.assertEqual(await within(ws.receive_json()), ack("recent"))
                finished.set()
            await ws.receive()
            return ws

        async def handler(event):
            received.append(event.event_id)

        base = await self.service(websocket, list_subs=list_subs, list_videos=list_videos)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(seed_ack.wait())
            await self.stop(task)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(finished.wait())
            await self.stop(task)
        self.assertEqual(set(channel for channel, _ in requests[:3]), set(channels))
        self.assertEqual(len(requests), 4)
        self.assertEqual(requests[3][0], requests[0][0])
        self.assertGreaterEqual(requests[3][1] - requests[0][1], 0.9)
        self.assertEqual(peak, 2)
        self.assertEqual(received, ["seed", "recent"])


    @unittest.skipIf(sys.platform == "win32", "requires POSIX SIGINT")
    async def test_cli_watch_flushes_a_json_line_before_acking_and_closes_on_sigint(self):
        acked = asyncio.Event()
        disconnected = asyncio.Event()

        async def websocket(request):
            ws, message = await accept(request)
            self.assertEqual(message, resume(None))
            await ws.send_json(ready("start"))
            await ws.send_json(envelope("first-cursor", "first"))
            self.assertEqual(await within(ws.receive_json()), ack("first-cursor"))
            acked.set()
            await ws.receive()
            disconnected.set()
            return ws

        base = await self.service(websocket)
        process = await self.watch_cli(base)
        try:
            line = await within(process.stdout.readline())
            record = json.loads(line)
            self.assertEqual((record["event_id"], record["type"]), ("first", "video.published"))
            self.assertNotIn(API_KEY.encode(), line)
            await within(acked.wait())
            process.send_signal(signal.SIGINT)
            _, stderr = await within(process.communicate())
            self.assertEqual(process.returncode, 0, stderr.decode())
            self.assertNotIn(API_KEY.encode(), stderr)
            await within(disconnected.wait())
        finally:
            if process.returncode is None:
                process.kill()
                await within(process.communicate())

    async def test_overflow_reconnects_from_saved_snapshot_origin(self):
        messages, handled = [], []
        seed_ack = asyncio.Event()
        first_fetch = asyncio.Event()
        abandon_first_fetch = self.gate()
        finished = asyncio.Event()

        async def list_subs(request):
            return subscriptions()

        async def list_videos(request):
            if not first_fetch.is_set():
                first_fetch.set()
                await abandon_first_fetch.wait()
            return videos()

        async def websocket(request):
            ws, message = await accept(request)
            messages.append(message)
            position = len(messages)
            if position == 1:
                await ws.send_json(ready("seed-start"))
                await ws.send_json(envelope("old-cursor", "seed"))
                self.assertEqual(await within(ws.receive_json()), ack("old-cursor"))
                seed_ack.set()
            elif position == 2:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
                return ws
            elif position == 3:
                await ws.send_json(ready("snapshot-origin"))
                await within(first_fetch.wait())
                # Keep the snapshot blocked while two events exceed the one-slot buffer.
                await ws.send_json(envelope("after-1", "after-one"))
                await ws.send_json(envelope("after-2", "after-two"))
            else:
                await ws.send_json(ready("snapshot-origin"))
                await ws.send_json(envelope("after-1", "after-one"))
                self.assertEqual(await within(ws.receive_json()), ack("after-1"))
                await ws.send_json(envelope("after-2", "after-two"))
                self.assertEqual(await within(ws.receive_json()), ack("after-2"))
                finished.set()
            await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)

        base = await self.service(websocket, list_subs=list_subs, list_videos=list_videos)
        async with self.client(base) as client:
            task = self.watch(client, handler)
            await within(seed_ack.wait())
            await self.stop(task)
        async with self.client(base, queue_events=1) as client:
            task = self.watch(client, handler)
            await within(finished.wait())
            await self.stop(task)
        self.assertEqual(messages, [
            resume(None), resume("old-cursor"), resume(None), resume("snapshot-origin"),
        ])
        self.assertEqual(handled, ["seed", "after-one", "after-two"])

    async def test_invalid_notification_frame_is_terminal(self):
        incoming = []

        async def websocket(request):
            ws, message = await accept(request)
            incoming.append(message)
            await ws.send_json(ready("start"))
            await ws.send_json({"type": "event", "cursor": "corrupt"})
            await ws.receive()
            return ws

        async def handler(_):
            self.fail("invalid notification unexpectedly entered the handler")

        base = await self.service(websocket)
        async with self.client(base) as client:
            with self.assertRaises(UtuNotiError) as failure:
                await within(client.watch(handler))
        self.assertEqual(failure.exception.code, "PROTOCOL_ERROR")
        self.assertEqual(incoming, [resume(None)])

    async def test_concurrent_rebuilds_coalesce_their_matching_conditional_fetch(self):
        tokens = ("synthetic-token-left", "synthetic-token-right")
        etag = 'W/"matching-conditional"'
        validators = []
        resumes = {token: [] for token in tokens}
        seeded = asyncio.Queue()
        rebuilt = asyncio.Queue()
        rebuilding_clients = set()
        both_rebuilding = asyncio.Event()
        handled = []

        async def list_subs(request):
            return subscriptions()

        async def list_videos(request):
            validators.append(request.headers.get("If-None-Match"))
            if len(validators) <= len(tokens):
                response = videos(etag)
                response.headers["Cache-Control"] = "private, max-age=0"
                return response

            await within(both_rebuilding.wait())
            return web.Response(status=304, headers={
                "ETag": etag,
                "Cache-Control": "private, max-age=60",
            })

        async def websocket(request):
            token = request.headers["Authorization"].removeprefix("Bearer ")
            ws, message = await accept(request)
            resumes[token].append(message)
            phase = len(resumes[token])
            if phase == 1:
                await ws.send_json(ready("seed-start"))
                await ws.send_json(envelope("old-cursor", "seed"))
                self.assertEqual(await within(ws.receive_json()), ack("old-cursor"))
                seeded.put_nowait(token)
            elif phase == 2:
                await ws.send_json({"type": "resume_unavailable"})
                await ws.close()
                return ws
            else:
                await ws.send_json(ready("snapshot-origin"))
                await ws.send_json(envelope("recent-cursor", "recent"))
                self.assertEqual(await within(ws.receive_json()), ack("recent-cursor"))
                rebuilt.put_nowait(token)
            await ws.receive()
            return ws

        async def handler(event):
            handled.append(event.event_id)

        async def take_both(queue):
            return {await within(queue.get()) for _ in tokens}

        background_list = UtuNotiClient._background_list

        async def track_join(client, *args, **kwargs):
            # Hold the wire response until both SDKs have reached the shared fetch.
            rebuilding_clients.add(client)
            if len(rebuilding_clients) == 2:
                both_rebuilding.set()
            return await background_list(client, *args, **kwargs)

        base = await self.service(websocket, list_subs=list_subs, list_videos=list_videos)
        left, right = (
            UtuNotiClient(api_key=token, base_url=base, cache_dir=self.cache / name,
                          backoff_jitter=lambda _: 0)
            for name, token in zip(("left", "right"), tokens, strict=True)
        )
        async with left, right:
            seed_lists = await asyncio.gather(left.get_videos(CHANNEL), right.get_videos(CHANNEL))
            left_task = self.watch(left, handler)
            right_task = self.watch(right, handler)
            self.assertEqual(await take_both(seeded), set(tokens))
            await self.stop(left_task)
            await self.stop(right_task)

            with patch.object(UtuNotiClient, "_background_list", track_join):
                left_task = self.watch(left, handler)
                right_task = self.watch(right, handler)
                self.assertEqual(await take_both(rebuilt), set(tokens))
                await self.stop(left_task)
                await self.stop(right_task)

            after_rebuild = await asyncio.gather(left.get_videos(CHANNEL), right.get_videos(CHANNEL))
            self.assertEqual(after_rebuild, seed_lists)
        for messages in resumes.values():
            self.assertEqual(messages, [resume(None), resume("old-cursor"), resume(None)])
        self.assertCountEqual(handled, ["seed", "seed", "recent", "recent"])
        self.assertEqual(validators, [None, None, etag])

    async def test_revoked_key_close_invalidates_cached_identity(self):
        authorized = True
        me_requests = []

        async def me(request):
            me_requests.append(request.headers.get("Authorization"))
            if authorized:
                return web.json_response(IDENTITY, headers={"Cache-Control": "no-store"})
            return web.json_response(
                {"type": "about:blank", "title": "API key revoked",
                 "status": 401, "code": "INVALID_API_KEY"},
                status=401,
                content_type="application/problem+json",
                headers={"WWW-Authenticate": "Bearer"},
            )

        async def websocket(request):
            nonlocal authorized
            ws, message = await accept(request)
            self.assertEqual(message, resume(None))
            await ws.send_json(ready("start"))
            authorized = False
            await ws.close(code=1008, message=b"API key is no longer authorized")
            return ws

        async def handler(_):
            self.fail("a policy close must not be delivered as an event")

        base = await self.service(websocket, me=me)
        async with self.client(base) as client:
            self.assertEqual((await client.me()).account_id, IDENTITY["account_id"])
            with self.assertRaises(UtuNotiError) as closed:
                await within(client.watch(handler))
            self.assertEqual((closed.exception.status, closed.exception.code), (401, "INVALID_API_KEY"))
            self.assertEqual(me_requests, [f"Bearer {API_KEY}"])

            with self.assertRaises(UtuNotiError) as revalidated:
                await within(client.me())
            self.assertEqual((revalidated.exception.status, revalidated.exception.code), (401, "INVALID_API_KEY"))
        self.assertEqual(me_requests, [f"Bearer {API_KEY}"] * 2)
        self.assertEqual(self.ws_keys, [f"Bearer {API_KEY}"])
