# utu-noti Go SDK

Use Go 1.22 or later to look up your account, video list quota, channels, and subscriptions, and receive notifications over WebSocket. The module path is `github.com/utu-noti/utunoti-sdk/go`. Run `go test ./...` from this directory. Install the public module with `go get github.com/utu-noti/utunoti-sdk/go@v0.3.2`.

## Connecting

Create an API key in your [utu-noti](https://utu-noti.com/) account. The SDK reads `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_CACHE_DIR`, and `UTUNOTI_REQUESTS_PER_SECOND`. Use `Options` to override these settings. The API URL uses HTTPS. HTTP is allowed for local loopback testing. Both HTTP and WebSocket disable redirects and send the key in a Bearer authorization header.

```go
client, err := utunoti.New(utunoti.Options{})
if err != nil {
    return err
}
defer client.Close()

quota, err := client.GetAccountQuota(ctx)
if err != nil {
    return err
}
fmt.Println(quota.Remaining, quota.ResetAt)

channel, err := client.ResolveChannel(ctx, "@example")
if err != nil {
    return err
}
list, err := client.GetVideos(ctx, channel.ChannelID)
var pending *utunoti.RefreshPending
if errors.As(err, &pending) {
    fmt.Println(pending.RetryAt)
    return nil
}
if err != nil {
    return err
}
fmt.Println(len(list.Items))
```

## Rate limiting and local state

- The default rate is four requests per second, with at least 250 ms between requests. This applies to initial authentication, REST reads and writes, retries, and WebSocket handshakes. In one Go process, SDK clients for the same verified environment and account share a dispatch schedule. New credentials are associated with that schedule after `Me` verifies them. The service enforces quotas across processes.
- `ListSubscriptions` checks the service each time, using a private ETag and an in-memory snapshot for the verified credential. A 304 response reuses the snapshot. Both 200 and 304 use one of the account's 10 requests per rolling 60 seconds and leave the video-list quota unchanged.
- `RequestsPerSecond` paces request starts on the client. The rolling minute limit applies across the account's API keys and applicable MCP operations. When a 403 `LIST_RATE_LIMIT` reports `RateLimitScope` as `account_minute`, eligible requests share its cooldown. An operation with too little time left returns the limit and its retry time. The video-list quota has a separate reset time. A watch keeps its WebSocket active while snapshot requests wait for the account's retry time.
- Use `context.Context` for cancellation and deadlines. Queue time counts toward the operation deadline. The defaults are 30 seconds per operation and five seconds to connect. Video list requests allow up to three attempts and respect `Retry-After` and `retry_at`. `Follow` and `Unfollow` do not retry automatically.
- Video cache entries are scoped by environment, account, and channel. Use cached data until soft expiry, revalidate with an `ETag` after soft expiry, and remove the body at hard expiry. Concurrent video list calls on the same client share in-flight work. Canceling one call leaves other callers waiting for the same result.
- `Watch(ctx, handler)` delivers video events in order. After the handler succeeds, the SDK saves the cursor and event ID and sends an ACK. Use the event ID to deduplicate external side effects. List changes mark cached results for revalidation. If the replay window expires, the SDK uses the subscription list to rebuild the video lists. A cache directory permits one consumer per notification stream.
- Use `errors.As` to recognize `*utunoti.Error` and `*utunoti.RefreshPending`. Use `errors.Is` with standard context errors to detect cancellation and deadlines.

## Paged video catalogs

Start with `client.GetVideoPage(ctx, channelID, "")`. Each page contains up to 50 available videos. Save the first page's `ChangeCursor` and pass each `NextCursor` to `GetVideoPage(ctx, channelID, cursor)` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `client.GetVideoChanges(ctx, channelID, cursor)` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with `RefreshPending.RetryAt`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Event selection and recovery

These APIs are available in Cloud SDK v0.2.0 with a compatible utu-noti service.

`WatchWithOptions` takes a stable `ConsumerID` and an `EventTypes` slice. Use `[]string{utunoti.VideoPublished}` to receive only new videos, add `utunoti.VideoUpdated` to receive metadata updates, or use an empty slice to pause video callbacks. An omitted ID uses `default` when you pass event types. Each type starts at its server-recorded activation position. The watcher saves and acknowledges skipped frames and uses list-change hints to invalidate cached video lists. Supply only `ConsumerID` to keep a separate local cursor while watching both video types. This keeps the consumer's recovery selection. The original `Watch` continues to deliver new videos and updates. WebSocket automatically resumes for up to 24 hours and rebuilds video lists if the cursor expires.

`PullEvents` reads available events from the past seven days. Start without a cursor to read from the consumer's last confirmed position. The default query selects new videos. Use `EventTypes` to select updates. A first pull registers the requested types. Later pulls leave that selection in place and return only requested types that are enabled. Use `ConfigureEventTypes` to replace a consumer's selection explicitly. A new consumer or newly enabled type starts at the service's current event position. Retain the same consumer ID across restarts. Follow `NextCursor` while `HasMore` is true. Use `AckEvents` with each page's cursor after processing every event in order, including the final page. The same confirmation can be retried. A read without confirmation can return events again, so key work by `EventID`. Recovery is independent of WebSocket acknowledgements. `Gap` indicates unavailable history and gives the earliest available time. Use the video lists to rebuild current state when needed.

```sh
go run ./examples/events watch
go run ./examples/events pull
```

## Local integration example

Start the project's local test service, then set the following environment variables.

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
go run ./examples/smoke
```

The example checks quota, resolves and follows a channel, runs concurrent reads, fetches recent videos, and removes any subscription it created. Set `UTUNOTI_SMOKE_NOTIFY=1` with the shared notification fixture to verify WebSocket resumption and deduplication.
