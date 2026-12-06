"""Watch video events after following a channel with the CLI."""

import argparse
import asyncio

from utunoti import Event, UtuNotiClient


async def handle(event: Event) -> None:
    # Use event_id as the idempotency key if this callback changes another system.
    print(event.event_id, event.type, event.channel_id, event.video_id, flush=True)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--published-only", action="store_true", help="Receive only new video publications",
    )
    args = parser.parse_args()
    async with UtuNotiClient() as client:
        if args.published_only:
            await client.watch(handle, event_types=["video.published"], consumer_id="example")
        else:
            await client.watch(handle)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
