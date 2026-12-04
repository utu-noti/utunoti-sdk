"""Verify the SDK paces requests before sending them."""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest

from aiohttp import web

from test_http import CHANNEL, KEY, ROTATED_KEY, FakeCore
from utunoti import UtuNotiClient, UtuNotiError


class PacingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.cache = Path(directory.name)
        self.core = FakeCore(time.time)
        self.base_url = await self.core.start()
        self.addAsyncCleanup(self.core.runner.cleanup)

    def client(self, key=KEY, **options):
        return UtuNotiClient(api_key=key, base_url=self.base_url, cache_dir=self.cache, **options)

    async def test_same_verified_account_spaces_concurrent_requests(self):
        arrivals = []

        async def subscriptions(request):
            arrivals.append((request.headers["Authorization"], asyncio.get_running_loop().time()))
            return web.json_response({"items": []})

        self.core.overrides["GET", "/v1/subscriptions"] = subscriptions
        async with self.client(requests_per_second=4) as first, self.client(
            ROTATED_KEY, requests_per_second=4,
        ) as rotated:
            await asyncio.gather(first.me(), rotated.me())
            await asyncio.gather(
                first.list_subscriptions(), rotated.list_subscriptions(),
                first.list_subscriptions(), rotated.list_subscriptions(),
            )
            await first.get_videos(CHANNEL)
            calls = len(self.core.calls)
            await rotated.get_videos(CHANNEL)
            self.assertEqual(len(self.core.calls), calls, "a valid local cache hit sends no request")
        self.assertEqual(len(arrivals), 4)
        self.assertEqual({auth for auth, _ in arrivals}, {f"Bearer {KEY}", f"Bearer {ROTATED_KEY}"})
        gaps = [after - before for (_, before), (_, after) in zip(arrivals, arrivals[1:])]
        for gap in gaps:
            self.assertGreaterEqual(gap, 0.22)

    async def test_pacing_wait_respects_request_deadline(self):
        async with self.client(requests_per_second=1, timeout=0.25) as client:
            await client.me()
            with self.assertRaises(UtuNotiError) as failure:
                await client.list_subscriptions()
        self.assertEqual(failure.exception.code, "TIMEOUT")
        self.assertEqual([path for _, path, _ in self.core.calls], ["/v1/me"])

    async def test_invalid_rates_fail_before_network_activity(self):
        for rate in (0, -1, True, float("nan"), float("inf")):
            with self.subTest(rate=rate):
                with self.assertRaises(UtuNotiError) as failure:
                    self.client(requests_per_second=rate)
                self.assertEqual(failure.exception.code, "INVALID_CONFIG")
        self.assertEqual(self.core.calls, [])
