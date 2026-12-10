# utu-noti Rust SDK

For Rust 2024 projects that use Tokio. Use an API key to check quota, follow public channels, cache video lists, and receive notifications. The Cargo package name is `utunoti-sdk`. Import it in Rust as `utunoti_sdk`.

```toml
[dependencies]
utunoti-sdk = { path = "/path/to/utunoti/sdk/rust" }
```

Set `UTUNOTI_BASE_URL` and `UTUNOTI_API_KEY`. Use an HTTPS origin or a loopback HTTP origin for local testing. You can also set `base_url`, `api_key`, `cache_dir`, `timeout`, and `requests_per_second` with `Client::builder()`. The default for `UTUNOTI_REQUESTS_PER_SECOND` is four.

```rust
use utunoti_sdk::{Client, Videos};

async fn check(client: &Client, input: &str) -> utunoti_sdk::Result<()> {
    let quota = client.get_account_quota().await?;
    println!("Remaining: {}", quota.remaining);

    let channel = client.resolve_channel(input).await?;
    client.subscribe(&channel.channel_id).await?;
    match client.get_videos(&channel.channel_id).await? {
        Videos::Ready(list) => println!("{} videos", list.items.len()),
        Videos::Pending(refresh) => println!("Try again at {}", refresh.retry_at),
    }
    Ok(())
}
```

- `me` verifies the environment, account, and notification stream before serving cached data. The Rust SDK stores its SQLite database under `utunoti/rust` in the user cache directory. Set `UTUNOTI_CACHE_DIR` to use a different directory.
- `get_account_quota` returns `phase`, `window_start`, `reset_at`, `observed_at`, `limit`, `used`, and `remaining`. Errors provide a `code` and, where available, HTTP `status`, `retry_at`, or `registration_url`.
- `get_videos` follows the service's retry timing. The default operation deadline is 30 seconds, with at most three video list requests. The SDK uses ETags to revalidate and removes cache entries at hard expiry. Overlapping requests on the same `Client` or its clones share in-flight work.
- REST requests, retries, and WebSocket handshakes are rate-limited before dispatch. Authenticated clients for the same environment and account share a dispatch schedule within the process. Drop an operation future to stop waiting. Other callers can still receive the result of a shared request.

`watch` delivers video events in order to an async callback. After the callback succeeds, the SDK saves `event_id` and the cursor, then sends an ACK. If the callback fails, call `watch` again to resume. Use `event_id` to deduplicate external writes in case the write succeeds and the process stops before the cursor is saved. Use `tokio::select!` or abort the Tokio task to stop watching. A cache directory permits one active watcher per notification stream. A list-change event marks the channel's cache for revalidation.

```rust
client.watch(|event| async move {
    println!("{} {}", event.channel_id, event.event_id);
    Ok::<(), std::io::Error>(())
}).await?;
```

### Account limits and followed channels

The service allows up to 10 rate-limited requests per account in any rolling 60 seconds. SDK keys and MCP operations that use this account limit share it. The requests-per-second setting controls local transport pacing. Video retrieval has its own quota.

After verifying the service environment and account, the SDK shares an account minute cooldown across clients in the same process. A rate-limited REST request waits if its deadline allows. Otherwise it returns `LIST_RATE_LIMIT` with the service's `retry_at`. Video quota retries apply only to video retrieval. HTTP event recovery and snapshot rebuild requests can wait for the account minute limit. WebSocket handshakes, automatic replay, and acknowledgements sent over the socket follow their existing rules.

Each call to `list_subscriptions()` checks with the service after verifying the credential. The SDK uses a private ETag and reuses its stored body when the service confirms it with 304. A 200 refreshes the list, including changes made by another client. Both responses use one request from the minute limit and leave the video quota unchanged.

## Paged video catalogs

Start with `client.get_video_page(channel_id, None).await`. Each page contains up to 50 available videos. Save the first page's `change_cursor` and pass each `next_cursor` to `get_video_page(channel_id, Some(cursor))` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `client.get_video_changes(channel_id, cursor).await` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with `VideoPageResult::Pending` and its `retry_at`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Event selection and recovery

These APIs are available in Cloud SDK v0.2.0 with a compatible utu-noti service.

`watch_with_options` takes a stable consumer ID and a list of event kinds. Use `Some(vec![EventKind::VideoPublished])` for new videos, add `EventKind::VideoUpdated` for metadata updates, or use `Some(vec![])` to pause video callbacks. An omitted ID uses `default` when you pass event kinds. The service records when each kind is enabled. The SDK saves and acknowledges skipped frames and uses list-change hints to invalidate cached video lists. Supply only `consumer_id` to keep a separate local cursor while watching both video types. This keeps the consumer's recovery selection. The original `watch` continues to deliver new videos and updates. `watch_with_observer` still passes list-change hints to its handler. WebSocket automatically resumes for up to 24 hours and rebuilds video lists if the cursor expires.

`pull_events` reads available events from the past seven days. Start without a cursor to read from the consumer's last confirmed position. The default query selects new videos. Use `event_types` to select updates. A first pull registers the requested types. Later pulls leave that selection in place and return only requested types that are enabled. Use `configure_event_types` to replace a consumer's selection explicitly. A new consumer or newly enabled type starts at the service's current event position. Retain the same consumer ID across restarts. Follow `next_cursor` while `has_more` is true. Use `ack_events` with each page's cursor after processing every event in order, including the final page. The same confirmation can be retried. A read without confirmation can return events again, so key work by `event_id`. Recovery is independent of WebSocket acknowledgements. A `gap` describes unavailable history and gives the earliest available time. Use the video lists to rebuild current state when needed.

```sh
cargo run --locked --example events -- watch
cargo run --locked --example events -- pull
```

## Local verification

Set `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_SMOKE_CHANNEL`, and an isolated `UTUNOTI_CACHE_DIR`. The example follows the specified channel under a test account, runs concurrent subscription lookups, fetches videos and quota, and removes any subscription it created. Set `UTUNOTI_SMOKE_NOTIFY=1` when using the shared WebSocket fixture.

```sh
cargo test --locked
cargo run --locked --example smoke
cargo package --locked
```
