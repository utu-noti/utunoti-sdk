"""Watch video events after following a channel with the CLI."""

import asyncio

from utunoti import Event, UtuNotiClient


async def handle(event: Event) -> None:
    # Use event_id as the idempotency key if this callback changes another system.
    print(event.event_id, event.type, event.channel_id, event.video_id, flush=True)


async def main() -> None:
    async with UtuNotiClient() as client:
        await client.watch(handle)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
