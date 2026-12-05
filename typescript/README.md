# utu-noti SDK for Node.js

Use a utu-noti API key to retrieve recent videos, manage channel subscriptions, and receive notifications. The JavaScript and TypeScript clients use the same package and require Node.js 22.13 or later.

## Install and configure

Download the [Node.js package](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0.tgz) from GitHub Releases and install it from your application's directory.

```sh
npm install ./utunoti-0.1.0.tgz
```

To build from source, run `npm ci`, `npm test`, and `npm pack` in `typescript/`.

| Environment variable | Purpose |
| --- | --- |
| `UTUNOTI_API_KEY` | API key created on the utu-noti website. |
| `UTUNOTI_BASE_URL` | utu-noti API HTTPS origin. The public beta uses `https://utu-noti.com`. HTTP is allowed on loopback only. |
| `UTUNOTI_REGISTRATION_URL` | Optional. Defaults to `/login` on the API origin. |
| `UTUNOTI_REQUESTS_PER_SECOND` | Optional. Defaults to 4 requests per second, 250 milliseconds apart. |
| `UTUNOTI_CACHE_DIR` | Optional. Local directory for the SQLite cache and notification cursors. Defaults to the current user's cache directory. |

Constructor arguments take precedence over environment variables. REST and WebSocket use the same origin and Bearer API key, and both reject redirects. The package uses Node.js networking and filesystem APIs. The built-in SQLite module may print an experimental feature warning on Node.js 22. [Node.js SQLite documentation](https://nodejs.org/api/sqlite.html)

## Query videos and manage subscriptions

```js
import { UtuNotiClient } from "utunoti";

const client = new UtuNotiClient();
try {
  const identity = await client.me();
  const quota = await client.getAccountQuota();
  const channel = await client.resolveChannel("@your-channel");
  const result = await client.getVideos(channel.channel_id);
  if ("code" in result) {
    console.log("The video list is being refreshed. Try again at", result.retry_at);
  } else {
    console.log(identity.account_id, quota.remaining, result.items);
  }
} finally {
  await client.close();
}
```

- `listSubscriptions()` returns your current channel subscriptions. Use `subscribe(channelId)` and `unsubscribe(channelId)` to add or remove subscriptions.
- The quota response includes `phase`, `window_start`, `reset_at`, `observed_at`, `limit`, `used`, and `remaining`. The SDK preserves the API's UTC timestamp strings.
- `getVideos()` uses the local cache after account verification. It revalidates with the ETag after the soft expiration and fetches a new list after the hard expiration. An empty list is valid.
- Network requests, retries, and WebSocket handshakes wait for a scheduled send slot. Verified clients on the same Node.js thread share pacing when they use the same service environment and account. The lowest rate among those clients applies. The service enforces quota across processes.
- Pass `{ signal: controller.signal }` to an operation to cancel it. The default `timeoutMs` is 30 seconds and includes queuing and retries. The default `connectTimeoutMs` is 5 seconds. Constructor timeouts are in milliseconds.
- `UtuNotiError` provides `code`, `status`, `retry_at`, and `registration_url`. Cancellation propagates the caller's `signal.reason`. Safe requests retry according to server guidance and the remaining deadline. A subscription change is sent once.

## Notifications

Follow the channels you want to receive notifications for. `watch(handler, { signal })` calls the handler in event order. After the handler succeeds, the SDK saves the event ID for duplicate detection and the cursor, then sends an ACK. It reconnects using the saved cursor and refreshes the video lists for followed channels if the service reports that the cursor expired. The SDK uses `channel.list_changed` to mark cached lists for refresh. Use `event_id` to make external writes safe to retry. Keep the cache directory to resume after restarting. Each notification stream allows one listener per cache directory at a time.

After setting the environment variables, run these commands from the source directory.

```sh
npm run build
node examples/query.mjs @your-channel
node examples/watch.mjs
```

For the local integration test, also set `UTUNOTI_SMOKE_CHANNEL` and `UTUNOTI_CACHE_DIR`, then run `npm run smoke`. The test subscribes to the selected channel and removes the subscription it created when it finishes. Set `UTUNOTI_SMOKE_NOTIFY=1` with a test service that provides notification fixtures to verify reconnection.
