# utu-noti SDK for Node.js

Use a utu-noti API key to find recent videos, manage followed channels, and receive notifications. Requires Node.js 22.13 or later. JavaScript and TypeScript use the same package.

## Installation and configuration

Download the archive from the [utu-noti Cloud SDK v0.3.2 release](https://github.com/utu-noti/utunoti-sdk/releases/tag/v0.3.2), then run `npm install ./utunoti-0.3.2.tgz`. To work from source with a compatible local Core, run `npm ci`, `npm test`, and `npm pack` in this directory.

| Environment variable | Purpose |
| --- | --- |
| `UTUNOTI_API_KEY` | API key created on the utu-noti website. |
| `UTUNOTI_BASE_URL` | utu-noti API HTTPS origin. HTTP is allowed for loopback addresses. |
| `UTUNOTI_REGISTRATION_URL` | Optional. Defaults to `/login` on the API origin. |
| `UTUNOTI_REQUESTS_PER_SECOND` | Optional. The default is four requests per second, with 250 ms between requests. |
| `UTUNOTI_CACHE_DIR` | Optional. Local directory for the SQLite cache and notification cursors. Defaults to the current user's cache directory. |

Constructor options take precedence over environment variables. REST and WebSocket use the same origin and Bearer API key, and both refuse redirects. The package uses Node.js networking and file APIs. Node.js 22 may warn that its built-in SQLite module is experimental. [Node.js SQLite documentation](https://nodejs.org/api/sqlite.html)

## Querying videos and managing followed channels

```js
import { UtuNotiClient } from "utunoti";

const client = new UtuNotiClient();
try {
  const identity = await client.me();
  const quota = await client.getAccountQuota();
  const channel = await client.resolveChannel("@your-channel");
  const result = await client.getVideos(channel.channel_id);
  if ("code" in result) {
    console.log("The video list is still refreshing. Retry at", result.retry_at);
  } else {
    console.log(identity.account_id, quota.remaining, result.items);
  }
} finally {
  await client.close();
}
```

- `listSubscriptions()` returns the current list of followed channels. Use `subscribe(channelId)` and `unsubscribe(channelId)` to add and remove subscriptions.
- The quota response includes `phase`, `window_start`, `reset_at`, `observed_at`, `limit`, `used`, and `remaining`. Timestamps use the API's UTC strings.
- `getVideos()` uses the local cache after the service verifies the account. The SDK revalidates with an ETag after soft expiry and fetches a fresh list at hard expiry. Empty lists are valid.
- Network requests, retries, and WebSocket handshakes wait for a dispatch slot. Within one Node.js thread, clients with the same verified service environment and account share a schedule based on the lowest rate configured by those clients. The service enforces quotas across processes.
- Pass `{ signal: controller.signal }` to cancel an operation. `timeoutMs` defaults to 30 seconds and covers queuing and retries. `connectTimeoutMs` defaults to five seconds. Both constructor options use milliseconds.
- `listSubscriptions()` checks the service each time, using a private ETag and an in-memory snapshot for the verified credential. A 304 response reuses the snapshot. Both 200 and 304 use one of the account's 10 requests per rolling 60 seconds and leave the video-list quota unchanged.
- `requestsPerSecond` paces request starts on the client. The rolling minute limit applies across the account's API keys and applicable MCP operations. When a 403 `LIST_RATE_LIMIT` reports `rate_limit_scope` as `account_minute`, eligible requests share its cooldown. An operation with too little time left returns the limit and its retry time. The video-list quota has a separate reset time. A watch keeps its WebSocket active while snapshot requests wait for the account's retry time.
- `UtuNotiError` exposes `code`, `status`, `retry_at`, and `registration_url`. Cancellation propagates the caller's `signal.reason`. The SDK retries safe reads within the remaining deadline according to the server's guidance. It sends each subscribe or unsubscribe request once.

## Paged video catalogs

Start with `await client.getVideoPage(channelId)`. Each page contains up to 50 available videos. Save the first page's `change_cursor` and pass each `next_cursor` to `getVideoPage(channelId, cursor)` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `await client.getVideoChanges(channelId, cursor)` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with the pending result's `retry_at`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Notifications

Follow the channels you want to watch. `watch(handler, { signal })` calls the handler in order. After the handler succeeds, the SDK saves the event ID and cursor, then sends an ACK. The SDK reconnects from the saved cursor and refreshes the followed channels' video lists when the service reports cursor expiry. It uses `channel.list_changed` to mark a list for revalidation. Use `event_id` to make external operations safe to retry. Keep the cache directory to resume after a restart. A directory permits one watcher per notification stream.

Set the environment variables, then run these commands from the source directory.

```sh
npm run build
node examples/query.mjs @your-channel
node examples/watch.mjs
```

For the local smoke test, also set `UTUNOTI_SMOKE_CHANNEL` and `UTUNOTI_CACHE_DIR`, then run `npm run smoke`. The test temporarily follows the specified channel and removes the subscription if it created it. With a service that supplies test events, set `UTUNOTI_SMOKE_NOTIFY=1` to verify notification reconnection.


## Event filtering and recovery

These examples require Cloud SDK v0.2.0 and a compatible utu-noti service.

```js
await client.watch(handler, { consumerId: "workers", eventTypes: ["video.published"], signal });
```

- Use a stable consumer ID with 1–64 letters, digits, dots, underscores, or hyphens. The default is `default`. Supplying `eventTypes` saves the selection. Pass `[]` to suppress both video callbacks while continuing to advance the transport cursor and invalidate cached lists.
- Each newly selected or re-enabled type takes effect after the server's current event position. Reapplying the same selection preserves that position. A legacy watch that omits the event options delivers both video event types. WebSocket reconnects replay up to 24 hours. An expired cursor triggers a recent-list refresh.
- `pullEvents({ consumerId: "workers", limit: 50 })` reads up to seven days of eligible retained events after activation or confirmed progress. A fresh query defaults to `video.published`. Set `eventTypes: ["video.published", "video.updated"]` to include updates, or select just updates to recover them separately. On first use, pull registers the query's selected types. Later queries use only types already enabled for that consumer. Call `configureEventTypes([...], { consumerId: "workers" })` to change the selection without starting a watcher.
- The page includes `events`, `next_cursor`, `has_more`, and a nullable `gap`. A `history_unavailable` gap includes `available_since`. Refresh recent lists if the gap affects your application. Use stable `event_id` values for deduplication.
- After processing the whole page, call `ackEvents(page.next_cursor, { consumerId: "workers" })` if the cursor is present, including on the final page. Unconfirmed events can be read again after restart. A successful confirmation can be retried and only advances recovery for that consumer and queried types. For another page, pass the returned token as `cursor`.

```sh
node examples/watch.mjs --published-only
node examples/pull-events.mjs
node examples/pull-events.mjs --include-updates
```
