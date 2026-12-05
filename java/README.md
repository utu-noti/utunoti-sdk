# utu-noti Java SDK

Requires Java 17 or later and Maven. [Download the Java SDK 0.1.1](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.1/utunoti-java-0.1.1.zip) from GitHub Releases.

## Install

Extract the archive and open the `utunoti-java-0.1.1` directory. Install the included JAR and POM into your local Maven repository. Maven uses the POM to resolve dependencies.

```sh
mvn install:install-file -Dfile=utunoti-sdk-0.1.1.jar -DpomFile=utunoti-sdk-0.1.1.pom
```

Add this dependency to your application's `pom.xml`.

```xml
<dependency>
  <groupId>com.utunoti</groupId>
  <artifactId>utunoti-sdk</artifactId>
  <version>0.1.1</version>
</dependency>
```

To test and install the SDK from source, run `mvn install` in `java/`.

## Get started

Create an API key in utu-noti. The SDK reads `UTUNOTI_API_KEY`, `UTUNOTI_BASE_URL`, `UTUNOTI_CACHE_DIR`, `UTUNOTI_REGISTRATION_URL`, and `UTUNOTI_REQUESTS_PER_SECOND`. Override them with `UtuNotiClient.Options`. The API URL uses HTTPS. For local development, HTTP is allowed on loopback only.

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

- Use `me()`, `getAccountQuota()`, `resolveChannel()`, `listSubscriptions()`, `follow()`, `unfollow()`, `getVideos()`, and `watch()`. Threads can share a client. Interrupting a thread cancels its current wait.
- The default rate is 4 requests per second, with at least 250 milliseconds between requests. This includes initial identity verification, REST requests, retries, and WebSocket handshakes. Verified clients in the same JVM share pacing for the same environment and account. Waiting counts toward the default 30-second operation deadline. Video queries honor `Retry-After` and `retry_at` and send at most three requests. REST uses Apache HttpClient 5 and WebSocket uses JDK HttpClient. Both reject redirects.
- The video cache is scoped to environment, account, and channel. The SDK revalidates with `ETag` after the soft expiration and removes the cached body at the hard expiration. Concurrent video queries on the same client share a request. A file lock protects writes when JVMs share a cache.
- `watch(event -> ...)` listens to the notification stream for the API key's account. The SDK saves the event ID and cursor and sends an ACK after the callback succeeds. Use the event ID to deduplicate external writes. List change notifications mark the cache for revalidation. If the replay window expires, the SDK rebuilds recent video lists for followed channels before processing subsequent events. Interrupt the listening thread to stop.
- `UtuNotiException` retains the HTTP status and error code where available and the time when a retry is allowed. When the service is still preparing a video list, it returns `RefreshPending`.

## Local integration example

Start the local test service and set these variables. The example checks quota, resolves a channel, subscribes, performs concurrent reads, retrieves recent videos, and removes the subscription it created.

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.Smoke
```

Set `UTUNOTI_SMOKE_NOTIFY=1` with the shared notification test service to verify ACKs, reconnection, and duplicate handling.
