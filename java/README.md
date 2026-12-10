# utu-noti Java SDK

Requires Java 17 or later. Use Maven to test, package, and install the SDK in your local Maven repository.

```sh
mvn verify
mvn install
```

Maven installs the local build using the version in `pom.xml`. The published v0.3.2 ZIP includes a JAR and POM for the local Maven coordinate `com.utunoti:utunoti-sdk:0.3.2`.

## Usage

Create a utu-noti API key. The SDK reads `UTUNOTI_API_KEY`, `UTUNOTI_BASE_URL`, `UTUNOTI_CACHE_DIR`, `UTUNOTI_REGISTRATION_URL`, and `UTUNOTI_REQUESTS_PER_SECOND`. Use `UtuNotiClient.Options` to override these settings. Use an HTTPS API URL. HTTP is allowed for local loopback testing.

```java
import com.utunoti.sdk.UtuNotiClient;
import com.utunoti.sdk.UtuNotiException;

try (var client = new UtuNotiClient()) {
    var quota = client.getAccountQuota();
    System.out.println(quota.remaining());
    var channel = client.resolveChannel("@example");
    try {
        var videos = client.getVideos(channel.channelId());
        System.out.println(videos.items().size());
    } catch (UtuNotiException.RefreshPending pending) {
        System.out.println(pending.retryAt());
    }
}
```

- Call `me()`, `getAccountQuota()`, `resolveChannel()`, `listSubscriptions()`, `follow()`, `unfollow()`, `getVideos()`, or `watch()`. Threads can share a client. Interrupting a thread cancels its current wait.
- The default transport pacing is four requests per second, with at least 250 ms between requests. This includes initial authentication, REST calls, retries, and WebSocket handshakes. Authenticated clients for the same environment and account share a dispatch schedule within one JVM. The default 30-second operation deadline includes waiting. Video list requests respect `Retry-After` and `retry_at` and allow up to three attempts. REST uses Apache HttpClient 5, and WebSocket uses the JDK HTTP client. Both refuse redirects.
- Video cache entries are scoped by environment, account, and channel. At soft expiry, the SDK revalidates with an `ETag`. At hard expiry, it removes the cached body. Overlapping list requests on the same client share work. A file lock protects cache writes when JVMs share a cache directory.
- `watch(event -> ...)` uses the notification stream associated with the API key's account. The SDK saves the event ID and cursor and sends an ACK after the callback succeeds. Use the event ID to deduplicate external side effects. List changes mark cached data for revalidation. If the replay window expires, the SDK rebuilds the followed channels' recent video lists before processing subsequent events. Interrupt the thread running `watch` to stop receiving events.
- `UtuNotiException` preserves the error code, available HTTP status, and applicable retry time. If the service is still refreshing videos, the SDK provides a `RefreshPending` exception.

### Account limits and followed channels

The service allows up to 10 rate-limited requests per account in any rolling 60 seconds. SDK keys and MCP operations that use this account limit share it. The requests-per-second setting controls local transport pacing. Video retrieval has its own quota.

After verifying the service environment and account, the SDK shares an account minute cooldown across clients in the same process. A rate-limited REST request waits if its deadline allows. Otherwise it returns `LIST_RATE_LIMIT` with the service's `retry_at`. Video quota retries apply only to video retrieval. HTTP event recovery and snapshot rebuild requests can wait for the account minute limit. WebSocket handshakes, automatic replay, and acknowledgements sent over the socket follow their existing rules.

Each call to `listSubscriptions()` checks with the service after verifying the credential. The SDK uses a private ETag and reuses its stored body when the service confirms it with 304. A 200 refreshes the list, including changes made by another client. Both responses use one request from the minute limit and leave the video quota unchanged.

## Paged video catalogs

Start with `client.getVideoPage(channelId)`. Each page contains up to 50 available videos. Save the first page's `changeCursor()` and pass each `nextCursor()` to `getVideoPage(channelId, cursor)` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `client.getVideoChanges(channelId, cursor)` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with `UtuNotiException.RefreshPending.retryAt()`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Event selection and seven-day recovery

The filtered watch and recovery methods are available in Cloud SDK v0.2.0 with a compatible utu-noti service.

```java
import com.utunoti.sdk.Models.EventType;
import java.util.Set;

client.watch(event -> System.out.println(event.eventId()),
        Set.of(EventType.VIDEO_PUBLISHED), "video-worker");
```

Omitting the watch options preserves callbacks for new videos and updates. Supply `Set.of()` to pause both callbacks. An explicit selection belongs to an account, notification stream, and consumer. Newly enabled types start at the server's current sequence. Restarting with the same selection keeps the original boundaries and resumes from the local checkpoint. List changes still invalidate cached videos. Skipped events are acknowledged, and failed callbacks leave the event available for WebSocket replay.

```java
String cursor = null;
boolean more;
do {
    var page = client.pullEvents(Set.of(EventType.VIDEO_PUBLISHED, EventType.VIDEO_UPDATED),
            cursor, 50, "video-worker");
    if (page.gap() != null) {
        System.err.println("History available since " + page.gap().availableSince());
    }
    for (var event : page.events()) {
        System.out.println(event.eventId()); // Replace with durable, idempotent processing.
    }
    cursor = page.nextCursor();
    if (cursor != null) client.ackEvents(cursor, "video-worker");
    more = page.hasMore();
} while (more);
```

A new pull query defaults to published videos. A consumer's first pull can register the requested types. Later pulls query the requested types that are already enabled. Call `configureEventTypes()` to change a consumer's selection without a watcher, then request the types you want to retrieve. Confirm completed pages in order. You can retry acknowledgment with the same cursor. Restart a pull without a cursor to continue from confirmed progress, which remains separate from the WebSocket cursor. Use the event ID to avoid duplicate side effects.

Automatic WebSocket replay covers up to 24 hours. Explicit pulls can recover up to seven days of retained, authorized events. If `gap()` is present, consider rebuilding your current view with `listSubscriptions()` and `getVideos()`. The rebuild refreshes your current view of each channel.

Run `mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.EventRecoveryExample -Dexec.args=pull` against a matching service. Use `-Dexec.args=watch` to run the filtered watcher.

## Local integration example

Start the project's local test service and set the environment variables below. The example checks quota, resolves and follows a channel, runs concurrent reads, fetches recent videos, and removes any subscription it created.

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.Smoke
```

Set `UTUNOTI_SMOKE_NOTIFY=1` with the shared notification fixture to verify acknowledgments, reconnection, and deduplication.
