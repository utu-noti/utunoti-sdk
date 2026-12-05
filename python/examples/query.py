"""Resolve a channel and fetch videos using UTUNOTI_API_KEY and UTUNOTI_BASE_URL."""

import argparse
import asyncio

from utunoti import RefreshPending, UtuNotiClient


async def main(channel_input: str) -> None:
    async with UtuNotiClient() as client:
        account = await client.me()
        channel = await client.resolve_channel(channel_input)
        listing = await client.get_videos(channel.channel_id)
        print(f"{account.account_id} / {channel.title}")
        if isinstance(listing, RefreshPending):
            print(f"The video list is still refreshing. Retry at {listing.retry_at.isoformat()}")
            return
        for video in listing.items:
            print(video.published_at.isoformat(), video.title, video.url)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("channel")
    args = parser.parse_args()
    asyncio.run(main(args.channel))
