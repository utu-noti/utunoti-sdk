import hashlib
import hmac
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest

from aiohttp.test_utils import TestClient, TestServer

from examples.webhook import app


class WebhookExampleTests(unittest.IsolatedAsyncioTestCase):
    async def test_verifies_raw_payload_and_timestamp_and_stores_one_receipt(self):
        secret = b"synthetic-signing-secret"
        body = b'{ "event_id": "fixture-event" }'

        def signed(timestamp: int):
            stamp = str(timestamp).encode()
            digest = hmac.new(secret, stamp + b"." + body, hashlib.sha256).hexdigest()
            return {"X-UtuNoti-Timestamp": stamp.decode(), "X-UtuNoti-Signature": "sha256=" + digest}

        with TemporaryDirectory() as temp:
            database = Path(temp) / "webhook.sqlite3"
            now = int(time.time())
            headers = signed(now)
            async with TestClient(TestServer(app(secret, database))) as client:
                async with client.post("/webhook", data=body, headers=signed(now - 600)) as response:
                    self.assertEqual(response.status, 401)
                async with client.post("/webhook", data=body + b" ", headers=headers) as response:
                    self.assertEqual(response.status, 401)
                for _ in range(2):
                    async with client.post("/webhook", data=body, headers=headers) as response:
                        self.assertEqual(response.status, 204)
            db = sqlite3.connect(database)
            try:
                self.assertEqual(db.execute("SELECT event_id FROM receipt").fetchall(), [("fixture-event",)])
            finally:
                db.close()
