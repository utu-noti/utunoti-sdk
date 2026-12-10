# utu-noti Python SDK and CLI

Requires Python 3.12 or later. Sign in to the utu-noti website with Google and create a utu-noti API key on the member dashboard. The site uses Google OpenID Connect (OIDC). The SDK uses the utu-noti API key linked to your service account.

## Installation and first query

Download the wheel from the [utu-noti Cloud SDK v0.3.2 release](https://github.com/utu-noti/utunoti-sdk/releases/tag/v0.3.2), then run `python -m pip install ./utunoti-0.3.2-py3-none-any.whl`. To use the current source with a compatible local Core, run `python -m pip install .` from this directory. Use `python -m build` to build a wheel and source distribution.

Set `UTUNOTI_API_KEY` and `UTUNOTI_BASE_URL`. Use an HTTPS origin such as `https://api.example.invalid`. For local testing, you can use a loopback HTTP origin such as `http://127.0.0.1:8787`. Set `UTUNOTI_REGISTRATION_URL` to specify a separate sign-in URL. By default, the SDK uses the URL returned by the service or `/login` on the configured API origin.

```sh
utunoti me
utunoti quota
utunoti resolve @example
utunoti follow UCaaaaaaaaaaaaaaaaaaaaaa
utunoti subscriptions
utunoti videos UCaaaaaaaaaaaaaaaaaaaaaa
utunoti watch
utunoti unfollow UCaaaaaaaaaaaaaaaaaaaaaa
```

Replace the example handle with your channel's handle and use the channel ID returned by `resolve`. Follow a channel to receive its notifications. The CLI prints results as JSON and emits one JSON object per notification. Errors and sign-up instructions go to stderr. Exit code `0` means success or that you stopped watching with Ctrl+C, `1` means a service or processing error, and `2` means an argument error.

## Configuration

| Setting | CLI precedence |
| --- | --- |
| API key | `UTUNOTI_API_KEY`, then `api_key` in your private `config.toml`. |
| API URL | `--base-url`, then `UTUNOTI_BASE_URL`, then `base_url` in `config.toml`. |
| Sign-up URL | `--registration-url`, then `UTUNOTI_REGISTRATION_URL`, then `registration_url` in `config.toml`. |
| Cache directory | `--cache-dir`, then `UTUNOTI_CACHE_DIR`, then `cache_dir` in `config.toml`, then the OS user cache directory. |
| Request rate | `UTUNOTI_REQUESTS_PER_SECOND`, which defaults to four requests per second. In Python, the `requests_per_second` constructor argument takes precedence. |

Place global CLI options before the subcommand. On Linux and WSL, the configuration file lives at `$XDG_CONFIG_HOME/utunoti/config.toml` or `~/.config/utunoti/config.toml`. A file containing an API key must belong to the user running the CLI and have permissions set to `0600` or stricter. On native Windows, set the API key through the environment. In the SDK, constructor arguments for the API URL, sign-up URL, and API key take precedence over their environment variables. Pass `cache_dir` to use a different cache directory.

The SDK schedules REST requests and WebSocket handshakes before sending them. Once authenticated, clients for the same service environment and account share a dispatch schedule within an event loop. Queue time counts toward the request deadline. The SDK returns valid cached data directly. The service enforces usage and rate limits across processes, the website, and MCP.

## Async SDK

```python
import asyncio
from utunoti import RefreshPending, UtuNotiClient


async def main():
    async with UtuNotiClient() as client:
        channel = await client.resolve_channel("@example")
        result = await client.get_videos(channel.channel_id)
        if isinstance(result, RefreshPending):
            print(result.retry_at)
        else:
            for video in result.items:
                print(video.title, video.url)


asyncio.run(main())
```

- Use each client in a single event loop. Close it with `async with` or `await client.aclose()`.
- `me()` returns the environment, service account, and notification stream. Create a new client when rotating keys. After authentication, the same environment and account can reuse the cache, and the same notification stream can resume. The service meters usage by account across entry points.
- `get_account_quota()` and `utunoti quota` use the configured API key to check the shared video list quota without consuming it. The SDK returns an `AccountQuota`, and the CLI prints the same fields as JSON. `phase` identifies the billing or metering phase. `window_start`, `reset_at`, and `observed_at` are the window start, reset time, and observation time in UTC. `limit`, `used`, and `remaining` are the corresponding request counts.
- `get_videos()` returns a `VideoList` or a `RefreshPending` with `retry_at`. The local SQLite cache honors ETags and hard expiry. Overlapping queries on the same client can share work. Retries for transient network errors, `202`, and temporary `503` responses are bounded by the overall deadline and a limit of three list requests.
- `watch(async_handler)` delivers `video.published` and `video.updated` in order. List-change notifications mark the cache for revalidation. The SDK saves the event ID and cursor and then sends an ACK after the handler succeeds. Use `event_id` as the idempotency key for external side effects. Handler failures propagate to the caller. The SDK reconnects after temporary disconnections. If the cursor expires, it rebuilds the followed channels' video lists before delivering buffered notifications.
- `list_subscriptions()` checks the service each time, using a private ETag and an in-memory snapshot for the verified credential. A 304 response reuses the snapshot. Both 200 and 304 use one of the account's 10 requests per rolling 60 seconds and leave the video-list quota unchanged.
- `requests_per_second` paces request starts on the client. The rolling minute limit applies across the account's API keys and applicable MCP operations. When a 403 `LIST_RATE_LIMIT` reports `rate_limit_scope` as `account_minute`, eligible requests share its cooldown. An operation with too little time left returns the limit and its retry time. The video-list quota has a separate reset time. A watch keeps its WebSocket active while snapshot requests wait for the account's retry time.
- `UtuNotiError` exposes `code` and, where applicable, the HTTP `status`, `retry_at`, and `registration_url`. REST and WebSocket connections use the configured API origin and refuse redirects.

Run `examples/query.py` and `examples/watch.py` directly. The loopback receiver in `examples/webhook.py` checks timestamps, verifies signatures against the raw body, and persists event IDs for deduplication. It reads the signing secret from `UTUNOTI_WEBHOOK_SECRET`.

## Paged video catalogs

Start with `await client.get_video_page(channel_id)`. Each page contains up to 50 available videos. Save the first page's `change_cursor` and pass each `next_cursor` to `get_video_page(channel_id, cursor)` until it is absent.

Your application keeps and passes each page cursor. The service caches each channel page for 24 hours after a successful refresh. A YouTube update can expire the cache sooner. On a cache miss, the service fetches only the requested page. If the cursor refers to a page that is no longer available, the SDK returns an empty video page with no next cursor. After a WebSocket or webhook notification, you can reuse your cursor or request the first page again to see recent changes.

Then use `await client.get_video_changes(channel_id, cursor)` starting with the saved change cursor. Apply each `upsert` or `remove` before saving the new cursor. These calls read directly from the service. A refresh in progress reports HTTP 202 with `RefreshPending.retry_at`. Retry the same cursor after the indicated time. When the service returns HTTP 410 for a change page, restart with the first video page. A change page can also indicate that the video catalog needs to be refreshed.

## Event filtering and recovery

These examples require Cloud SDK v0.2.0 and a compatible utu-noti service.

```python
await client.watch(handle, consumer_id="workers", event_types=["video.published"])
```

- Name each durable consumer with 1–64 letters, digits, dots, underscores, or hyphens. The default is `default`. When `event_types` is supplied, the service saves the selection. Pass `[]` to suppress both video callbacks. The SDK continues to advance the transport cursor and to invalidate cached lists.
- Newly selected and re-enabled types take effect after the server's current event position. Reapplying the same selection preserves its original boundary. Legacy watches that omit the event options continue to call the handler for both video event types. WebSocket reconnects replay up to 24 hours. An expired WebSocket cursor triggers a recent-list refresh.
- `pull_events(consumer_id="workers", limit=50)` reads up to seven days of eligible retained events, starting after the consumer's activation or confirmed progress. A fresh query defaults to `video.published`. Set `event_types=["video.published", "video.updated"]` to include updates, or pass just the update type to recover it independently. On first use, pull registers the query's selected types. Later queries use only types already enabled for that consumer. Call `configure_event_types([...], consumer_id="workers")` to change the selection without starting a watcher.
- `pull_events()` returns `events`, `next_cursor`, `has_more`, and a nullable `gap`. A gap with reason `history_unavailable` and timestamp `available_since` identifies missing history. Refresh recent lists if the gap affects your application. Treat `event_id` as an idempotency key.
- Process all events in a page before calling `ack_events(page.next_cursor, consumer_id="workers")`. Confirm the final page too if it has a cursor. Unconfirmed events can be read again after restart. A successful confirmation can be retried and only advances recovery for that consumer and queried types. See `examples/pull_events.py`.

```sh
utunoti watch --consumer workers --event-type video.published
utunoti configure-events --consumer workers --event-type video.published
utunoti pull-events --consumer workers --limit 50
utunoti ack-events "$PAGE_CURSOR" --consumer workers
```

Use the returned `next_cursor` as `PAGE_CURSOR` after you finish processing its page. Run `utunoti pull-events --help` for the pagination and type options.

## Local tests and integration

```sh
python -m unittest discover -s tests -v
```

The tests connect to an aiohttp loopback server with synthetic accounts, channels, and events, and a controllable clock. The server models the REST and WebSocket contracts, including usage charges for `200` and `304`. Test live usage accounting, website sign-in, production HTTPS certificates, and replay windows in an integration environment.

The following commands build an isolated Rust `--demo` server and run a smoke test using a synthetic API key and a temporary database. The test covers the `/v1/me` sign-up response, channel resolution and following, usage charges for `200` and `304`, no charge for local cache hits, and WebSocket `ready` and cursor resumption.

```sh
cargo build --manifest-path ../../Cargo.toml -p utunoti-server --features local-demo
python tests/core_smoke.py ../../target/debug/utunoti-server
```
