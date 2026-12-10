"""Check the shared SDK fixture with the Python client."""

import asyncio
from datetime import UTC, datetime, timedelta
import os

from utunoti import RefreshPending, UtuNotiClient, UtuNotiError


async def check_notifications(client):
    delivered = []
    complete = asyncio.Event()

    async def handle(event):
        delivered.append(event.event_id)
        if len(delivered) == 2:
            complete.set()

    watcher = asyncio.create_task(client.watch(handle))
    settled = asyncio.create_task(complete.wait())
    try:
        async with asyncio.timeout(25):
            done, _ = await asyncio.wait((watcher, settled), return_when=asyncio.FIRST_COMPLETED)
            if watcher in done:
                await watcher
            await asyncio.sleep(0.25)
        assert delivered == ["smoke-publish", "smoke-update"], delivered
    finally:
        watcher.cancel()
        settled.cancel()
        await asyncio.gather(watcher, settled, return_exceptions=True)


async def check_subscription_contract(client, channel):
    assert await client.list_subscriptions() == await client.list_subscriptions() == ()
    assert [item.channel_id for item in await client.list_subscriptions()] == [channel]
    retry_at = None
    for _ in range(2):
        try:
            await client.list_subscriptions()
        except UtuNotiError as error:
            assert (error.status, error.code) == (403, "LIST_RATE_LIMIT")
            assert error.retry_at is not None and error.retry_at > datetime.now(UTC)
            assert retry_at is None or retry_at <= error.retry_at <= retry_at + timedelta(seconds=1.1)
            retry_at = error.retry_at
        else:
            raise AssertionError("Expected a retryable account-minute limit.")


async def main():
    channel = os.environ["UTUNOTI_SMOKE_CHANNEL"]
    async with UtuNotiClient(cache_dir=os.environ["UTUNOTI_CACHE_DIR"]) as client:
        if os.environ.get("UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT") == "1":
            await check_subscription_contract(client, channel)
            return
        await client.me()
        before = await client.get_account_quota()
        assert (await client.resolve_channel(channel)).channel_id == channel
        assert (await client.subscribe(channel)).channel_id == channel
        reads = 2 if os.environ.get("UTUNOTI_SMOKE_REAL_CORE") == "1" else 6
        snapshots = await asyncio.gather(*(client.list_subscriptions() for _ in range(reads)))
        assert all(any(item.channel_id == channel for item in items) for items in snapshots)
        videos = await client.get_videos(channel)
        assert not isinstance(videos, RefreshPending) and videos.channel_id == channel
        assert videos == await client.get_videos(channel)
        after = await client.get_account_quota()
        assert after.used == before.used + 1
        if os.environ.get("UTUNOTI_SMOKE_NOTIFY") == "1":
            await check_notifications(client)
        await client.unsubscribe(channel)
        assert not await client.list_subscriptions()
    print("PASS Python SDK quota, pacing, cache and subscriptions")


if __name__ == "__main__":
    asyncio.run(main())
