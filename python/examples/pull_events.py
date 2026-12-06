"""Read and confirm retained video events with the next utu-noti SDK and Core."""

import argparse
import asyncio
import sys

from utunoti import UtuNotiClient


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-updates", action="store_true", help="Query both enabled video event types")
    args = parser.parse_args()
    event_types = ["video.published", "video.updated"] if args.include_updates else None
    consumer_id = "example"
    async with UtuNotiClient() as client:
        cursor = None
        while True:
            page = await client.pull_events(
                event_types=event_types, consumer_id=consumer_id, cursor=cursor, limit=50,
            )
            if page.gap is not None:
                print(f"Recovery gap. History is available since {page.gap.available_since.isoformat()}.",
                      file=sys.stderr)
            for event in page.events:
                # Use event_id to make downstream processing safe to retry.
                print(event.event_id, event.type, event.video_id, flush=True)
            cursor = page.next_cursor
            if cursor is not None:
                await client.ack_events(cursor, consumer_id=consumer_id)
            if not page.has_more:
                break


if __name__ == "__main__":
    asyncio.run(main())
