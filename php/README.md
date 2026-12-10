# utu-noti PHP SDK

Requires PHP 8.2 or later, Composer, cURL, and PDO SQLite. Run `composer install` in this directory, then load the Composer autoloader from your application.

```php
use UtuNoti\Client;

$client = new Client($baseUrl, $apiKey, $localCacheDirectory);
$quota = $client->getAccountQuota();
echo $quota['remaining'], PHP_EOL;
$channel = $client->resolveChannel('@example');
$videos = $client->getVideos($channel['channel_id']);
if (($videos['code'] ?? null) === 'LIST_REFRESH_PENDING') {
    echo $videos['retry_at'], PHP_EOL;
}
```

- `me()` verifies the service environment and account. Use `subscribe()`, `listSubscriptions()`, and `unsubscribe()` to manage followed channels. The quota lookup returns the current limit, usage, remaining requests, and UTC timestamps. The lookup does not count toward the video list quota.
- The default is four requests per second. Set the `requestsPerSecond` constructor argument to adjust it. Queue time counts toward the deadline. After authentication, PHP processes that use the same cache directory share a dispatch schedule for each service environment and account. The service applies its limits across hosts and API keys.
- Read valid video lists directly from local SQLite. The SDK sends an ETag when it needs to revalidate. On `202`, it follows `retry_at` or `Retry-After`. Video list requests allow up to three attempts. Retries for transient network errors and temporary `503` responses are subject to the same deadline.
- `watch($handler, $shouldStop)` is designed for long-running CLI workers. After the callback returns successfully, the SDK saves the event ID and cursor and sends an ACK. It reconnects from the saved cursor and rebuilds followed channels' video lists if the cursor expires. Keep callbacks short. Queue slow application work so the worker can continue processing heartbeats.
- `ApiError` exposes `errorCode`, the HTTP `status`, and, where available, `retryAt` and the sign-up URL. Keep API keys out of program output. Connections use HTTPS or WSS. HTTP is allowed for loopback testing.

### Account limits and followed channels

The service allows up to 10 rate-limited requests per account in any rolling 60 seconds. SDK keys and MCP operations that use this account limit share it. The requests-per-second setting controls local transport pacing. Video retrieval has its own quota.

After verifying the service environment and account, the SDK shares an account minute cooldown across clients in the same process. A rate-limited REST request waits if its deadline allows. Otherwise it returns `LIST_RATE_LIMIT` with the service's `retry_at`. Video quota retries apply only to video retrieval. HTTP event recovery and snapshot rebuild requests can wait for the account minute limit. WebSocket handshakes, automatic replay, and acknowledgements sent over the socket follow their existing rules.

Each call to `listSubscriptions()` checks with the service after verifying the credential. The SDK uses a private ETag and reuses its stored body when the service confirms it with 304. A 200 refreshes the list, including changes made by another client. Both responses use one request from the minute limit and leave the video quota unchanged.

## Paged video catalogs

Start with `$client->getVideoPage($channelId)`. Each page contains up to 50 available videos. Save the first page's `change_cursor` and pass each `next_cursor` to `getVideoPage($channelId, $cursor)` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `$client->getVideoChanges($channelId, $cursor)` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with the pending result's `retry_at`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Event selection and seven-day recovery

The filtered watch and recovery methods are available in Cloud SDK v0.2.0 with a compatible utu-noti service.

```php
$client->watch(
    static function (array $event): void {
        echo $event['event_id'], PHP_EOL;
    },
    eventTypes: [Client::VIDEO_PUBLISHED],
    consumerId: 'video-worker',
);
```

Omitting watch event types preserves callbacks for both new videos and updates. A named consumer can keep a separate local checkpoint with this behavior. Pass an empty list to pause both callbacks. The server saves the explicit selection by account, notification stream, and consumer. Newly enabled types start at the server's current sequence. Restarting with the same selection keeps the original boundaries and resumes from the local checkpoint. List changes still invalidate cached videos. Skipped events are acknowledged, and failed callbacks leave the event available for WebSocket replay.

```php
$cursor = null;
do {
    $page = $client->pullEvents(
        [Client::VIDEO_PUBLISHED, Client::VIDEO_UPDATED],
        cursor: $cursor,
        limit: 50,
        consumerId: 'video-worker',
    );
    if ($page['gap'] !== null) {
        fwrite(STDERR, "History available since " . $page['gap']['available_since'] . PHP_EOL);
    }
    foreach ($page['events'] as $event) {
        echo $event['event_id'], PHP_EOL; // Replace with durable, idempotent processing.
    }
    $cursor = $page['next_cursor'];
    if ($cursor !== null) {
        $client->ackEvents($cursor, 'video-worker');
    }
} while ($page['has_more']);
```

A new pull query defaults to published videos. A consumer's first pull can register the requested types. Later pulls query the requested types that are already enabled. Call `configureEventTypes()` to change a consumer's selection without a watcher, then request the types you want to retrieve. Confirm completed pages in order. You can retry acknowledgment with the same cursor. Restart a pull without a cursor to continue from confirmed progress, which remains separate from the WebSocket cursor. Use `event_id` to avoid duplicate side effects.

Automatic WebSocket replay covers up to 24 hours. Explicit pulls can recover up to seven days of retained, authorized events. If `gap` is present, consider rebuilding your current view with `listSubscriptions()` and `getVideos()`. The rebuild refreshes your current view of each channel.

Run `php examples/event_recovery.php watch` or `php examples/event_recovery.php pull` against a matching service with `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, and `UTUNOTI_CACHE_DIR` configured.

## Local integration

`examples/smoke.php` reads `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_SMOKE_CHANNEL`, and `UTUNOTI_CACHE_DIR`. See [shared smoke tests](../README.md) for instructions.
