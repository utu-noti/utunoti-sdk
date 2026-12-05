# utu-noti Rust SDK

For Rust 2024 projects that use Tokio. Use a utu-noti API key to check quota, follow public channels, cache video lists, and receive notifications.

## Install

Download the [Rust SDK source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-rust-0.1.0.zip) from GitHub Releases and extract it. Point your application's `Cargo.toml` to the directory that contains the SDK's `Cargo.toml`.

```toml
[dependencies]
utunoti-sdk = { path = "../utunoti-rust-0.1.0" }
```

If you cloned the [public repository](https://github.com/utu-noti/utunoti-sdk), you can use `../utunoti-sdk/rust` as the path. The Cargo package name is `utunoti-sdk` and the Rust code uses `utunoti_sdk`.

## Get started

Set `UTUNOTI_BASE_URL` and `UTUNOTI_API_KEY`. The base URL uses HTTPS, with HTTP allowed for loopback testing. Alternatively, configure `base_url`, `api_key`, `cache_dir`, `timeout`, and `requests_per_second` with `Client::builder()`. `UTUNOTI_REQUESTS_PER_SECOND` defaults to 4 requests per second.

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

- `me` verifies the environment, account, and notification stream before the SDK uses the cache. The SDK uses its own SQLite file under `utunoti/rust` in the user's cache directory. Set `UTUNOTI_CACHE_DIR` to choose another directory.
- `get_account_quota` returns seven fields, `phase`, `window_start`, `reset_at`, `observed_at`, `limit`, `used`, and `remaining`. Errors provide `code` and, when applicable, HTTP `status`, `retry_at`, or `registration_url`.
- `get_videos` retries at the time recommended by the service. The default overall deadline is 30 seconds, with a maximum of three video list requests. Conditional requests use ETags. The SDK removes cached lists that reach the hard expiration. Overlapping queries on the same `Client` or its clones share in-flight work.
- REST requests, retries, and WebSocket handshakes wait for a send slot. After verification, clients using the same environment and account share request pacing within a process. Drop a future to cancel the wait. A shared query continues serving the other callers.

`watch` passes video events to an asynchronous callback in order. Once the callback succeeds, the SDK saves `event_id` and the cursor, then sends an ACK. If a callback fails, call `watch` again to resume. Use `event_id` to deduplicate external writes if an interruption occurs after the write completes and before the cursor is saved. Use `tokio::select!` or abort the running Tokio task to stop listening. Each cache directory allows one active listener per stream. List change events mark the channel cache for refresh.

```rust
client.watch(|event| async move {
    println!("{} {}", event.channel_id, event.event_id);
    Ok::<(), std::io::Error>(())
}).await?;
```

## Test locally

Set `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_SMOKE_CHANNEL`, and an isolated `UTUNOTI_CACHE_DIR`. The example subscribes to the specified channel on a test account, reads subscriptions concurrently, retrieves videos and quota, and removes the subscription it created. Set `UTUNOTI_SMOKE_NOTIFY=1` when using the shared WebSocket fixture.

```sh
cargo test --locked
cargo run --locked --example smoke
cargo package --locked
```
