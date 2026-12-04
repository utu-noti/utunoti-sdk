"""Loopback webhook receiver example with signature and replay checks."""

import asyncio
from contextlib import closing
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from aiohttp import web


def record(path: Path, event_id: str) -> None:
    # The unique event ID and the example's receipt commit together.
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS receipt (event_id TEXT PRIMARY KEY)")
        db.execute("INSERT OR IGNORE INTO receipt VALUES (?)", (event_id,))


def app(secret: bytes, path: Path) -> web.Application:
    if not secret:
        raise ValueError("Webhook signing secret required.")

    async def receive(request: web.Request) -> web.Response:
        timestamp = request.headers.get("X-UtuNoti-Timestamp", "")
        signature = request.headers.get("X-UtuNoti-Signature", "")
        if not re.fullmatch(r"[0-9]{1,12}", timestamp) or abs(time.time() - int(timestamp)) > 300:
            return web.Response(status=401)
        if not re.fullmatch(r"sha256=[0-9a-f]{64}", signature):
            return web.Response(status=401)
        raw = await request.read()
        expected = "sha256=" + hmac.new(
            secret, timestamp.encode("ascii") + b"." + raw, hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(signature, expected):
            return web.Response(status=401)
        try:
            event = json.loads(raw)
            event_id = event["event_id"]
            if not isinstance(event_id, str) or not event_id:
                return web.Response(status=400)
        except (ValueError, KeyError, TypeError, RecursionError):
            return web.Response(status=400)
        try:
            await asyncio.to_thread(record, path, event_id)
        except (sqlite3.Error, OSError):
            return web.Response(status=503)
        return web.Response(status=204)

    result = web.Application(client_max_size=64 * 1024)
    result.router.add_post("/webhook", receive)
    return result


if __name__ == "__main__":
    secret = os.environ.get("UTUNOTI_WEBHOOK_SECRET")
    if not secret:
        raise SystemExit("Set UTUNOTI_WEBHOOK_SECRET before starting this example.")
    web.run_app(app(secret.encode(), Path("webhook-receipts.sqlite3")), host="127.0.0.1", port=8787,
                access_log=None)
