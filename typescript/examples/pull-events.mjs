// Requires the next utu-noti SDK and a compatible Core.
import { UtuNotiClient } from "utunoti";

const eventTypes = process.argv.includes("--include-updates")
  ? ["video.published", "video.updated"] : undefined;
const consumerId = "example";
const client = new UtuNotiClient();
try {
  let cursor;
  for (;;) {
    const page = await client.pullEvents({ consumerId, eventTypes, cursor, limit: 50 });
    if (page.gap) console.error("Recovery gap. History is available since", page.gap.available_since);
    for (const event of page.events) {
      // Use event_id to make downstream processing safe to retry.
      await new Promise((resolve, reject) => {
        process.stdout.write(JSON.stringify(event) + "\n", (error) => error ? reject(error) : resolve());
      });
    }
    cursor = page.next_cursor ?? undefined;
    if (cursor !== undefined) await client.ackEvents(cursor, { consumerId });
    if (!page.has_more) break;
  }
} finally {
  await client.close();
}
