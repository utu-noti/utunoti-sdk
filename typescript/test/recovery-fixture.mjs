// Invoked by sdk/recovery_smoke.py against a local synthetic Core.
import { UtuNotiClient, UtuNotiError } from "utunoti";

const {
  UTUNOTI_EVENT_CONSUMER: consumerId,
  UTUNOTI_EVENT_CURSOR: cursor,
  UTUNOTI_EVENT_LIMIT: rawLimit,
  UTUNOTI_EVENT_TYPES: rawTypes,
} = process.env;
const client = new UtuNotiClient();
try {
  const action = process.argv[2];
  if (action === "pull") {
    const eventTypes = rawTypes === undefined ? undefined : rawTypes ? rawTypes.split(",") : [];
    const limit = rawLimit === undefined ? undefined : Number(rawLimit);
    const { events, ...page } = await client.pullEvents({ consumerId, cursor, eventTypes, limit });
    console.log(JSON.stringify({ event_ids: events.map((item) => item.event_id), ...page }));
  } else if (action === "ack") {
    await client.ackEvents(cursor, { consumerId });
    console.log(JSON.stringify({ confirmed: true }));
  } else {
    throw new Error("Expected pull or ack.");
  }
} catch (error) {
  if (!(error instanceof UtuNotiError)) throw error;
  console.log(JSON.stringify({ error: error.code, status: error.status }));
} finally {
  await client.close();
}
