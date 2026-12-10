# utu-noti SDK

Use the utu-noti SDK to receive notifications for new YouTube videos, retrieve recent videos and catalog changes, manage channel subscriptions, and check your quota. Create an API key on the [utu-noti account page](https://utu-noti.com/dashboard/keys). Set `UTUNOTI_BASE_URL=https://utu-noti.com` and `UTUNOTI_API_KEY` in your application environment.

## Download and install

[GitHub Releases v0.3.2](https://github.com/utu-noti/utunoti-sdk/releases/tag/v0.3.2) provides these downloads. Use [SHA256SUMS](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/SHA256SUMS) to verify them.

| Language | Download | Installation and examples |
| --- | --- | --- |
| Python | [Wheel](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-0.3.2-py3-none-any.whl) | [Python package and CLI](python/README.md) |
| JavaScript / TypeScript | [Node.js package](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-0.3.2.tgz) | [Node.js package](typescript/README.md) |
| Go | [Go source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-go-0.3.2.zip) | [Go module and go get](go/README.md) |
| Rust | [Rust source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-rust-0.3.2.zip) | [Cargo path dependency](rust/README.md) |
| PHP | [Composer package archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-php-0.3.2.zip) | [Composer package](php/README.md) |
| Java | [Maven package archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.3.2/utunoti-java-0.3.2.zip) | [Maven package](java/README.md) |

Clone the public repository at the `v0.3.2` tag to work with this version of the source.

```sh
git clone --branch v0.3.2 https://github.com/utu-noti/utunoti-sdk.git
```

## Video catalog and changes

Cloud SDK v0.3.1 supports catalog page cursors up to 12 KiB in all six languages. The catalog methods require a compatible utu-noti service. Each page returns up to 50 entries.

| Language | Video pages | Catalog changes |
| --- | --- | --- |
| [Python](python/README.md) and [Rust](rust/README.md) | `get_video_page` | `get_video_changes` |
| [JavaScript / TypeScript](typescript/README.md), [PHP](php/README.md), and [Java](java/README.md) | `getVideoPage` | `getVideoChanges` |
| [Go](go/README.md) | `GetVideoPage` | `GetVideoChanges` |

1. Omit the page cursor to request the first page. Keep each `next_cursor` in your application and pass it when you need that page.
2. The service shares each channel page across callers for 24 hours from a successful refresh. A WebSub notification can expire the cache sooner. Only the requested page is refreshed. If a page is being prepared, retry the same cursor at the time supplied with HTTP 202.
3. If the service can no longer resolve the position in a page cursor, it returns HTTP 200 with an empty `items` array and a null `next_cursor`. Start again from the first page when you need the latest listing.
4. Read catalog changes from the first page's `change_cursor`. Apply each `upsert` or `remove`, save the returned cursor, and continue while `has_more` is true. If a change cursor returns HTTP 410, begin again from the first video page. If `refresh_required` is true, request a video page to trigger a refresh.

## Event selection and recovery

Event selection and recovery are available in Cloud SDK v0.2.0 with a compatible utu-noti service. Existing watch calls deliver new uploads and video updates. WebSocket automatically resumes for up to 24 hours. When its cursor expires, the SDK refreshes recent video lists.

A watcher can select new videos, video updates, or both with a stable consumer ID. Newly enabled types start at the service's activation position. The SDK still advances the transport cursor for skipped events and uses list-change hints to maintain the local cache.

Each SDK can read up to seven days of valid events for its consumer. The first pull can register the consumer, and new videos are the default query. Later pulls query the consumer's enabled types without changing them. Read all events on a page before confirming it explicitly. Keep the same consumer ID across retries and use the original event ID to deduplicate work. Active recovery confirms its own progress. When a gap is reported, refresh recent video lists to rebuild current state.

## Tutorials

- [Receive YouTube notifications with the Python SDK](https://utu-noti.com/docs/python-quickstart?lang=en)
- [Use MCP to let an AI agent query followed channels](https://utu-noti.com/docs/mcp-followed-channels?lang=en)

## Caching, rate limits, and quota

Recent-video methods can serve fresh results from the local cache. Catalog pages and changes query the service directly. A successful video list response uses one unit of the video list quota for either `200` or `304`. Checking quota and reading followed channels use zero units of that quota.

The SDK revalidates the followed channels list on every call. With a compatible service, it sends a private ETag and reuses the saved body when the service replies `304`. Changes made in the website or another client are visible on the next call.

The shared limit accepts up to 10 applicable requests per account in a rolling 60-second window across API keys and service entry points. An account-minute `403 LIST_RATE_LIMIT` includes `retry_at` and `rate_limit_scope: "account_minute"`. The SDK uses that retry time for later applicable requests for the same account and environment, within each operation's deadline. The request pacing setting still controls how quickly the client sends requests.

WebSocket handshakes, reconnects, automatic replay, and WebSocket ACKs continue during an API cooldown. HTTP requests to rebuild a snapshot, pull events, or confirm a recovery page use the shared limit.

## Test the SDK

The language guides list package-specific tests. The shared smoke test uses synthetic data and an isolated cache to check account quota, reconnection, and duplicate handling. Create a Python 3.12 or newer virtual environment. From the repository root, run `python -m pip install ./python` and install the dependencies for the language you want to test.

```sh
python -B smoke.py --cwd python -- python examples/smoke.py
python -B smoke.py --cwd typescript -- npm run smoke
python -B smoke.py --cwd go -- go run ./examples/smoke
python -B smoke.py --cwd rust -- cargo run --locked --example smoke
python -B smoke.py --cwd php -- php examples/smoke.php
python -B smoke.py --cwd java -- mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.Smoke
```

Add `--expired-resume` to simulate an expired cursor, `--snapshot-limit` to check that snapshot rebuilds resume after an account-minute cooldown, or `--handshake-limit` to check retries when the service limits notification connections.
