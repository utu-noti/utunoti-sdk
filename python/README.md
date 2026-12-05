# utu-noti Python SDK and CLI

Requires Python 3.12 or later. Sign in to utu-noti with Google, then create a utu-noti API key from your account page. The website uses Google OIDC. The SDK authenticates with the API key tied to your service account.

The [Python quickstart](https://utu-noti.com/docs/python-quickstart?lang=en) covers installation, API key setup, channel subscriptions, and your first notification.

## Install and make your first request

Download the [Python wheel](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0-py3-none-any.whl) from GitHub Releases and install it in a Python 3.12 or newer virtual environment.

```sh
python -m pip install ./utunoti-0.1.0-py3-none-any.whl
utunoti --help
```

To install from source, run `python -m pip install ./python` from the repository root. Run `python -m build` in `python/` to build a wheel and source distribution.

Set `UTUNOTI_API_KEY` and `UTUNOTI_BASE_URL`. The public beta API base URL is `https://utu-noti.com`. For local development, a loopback HTTP URL such as `http://127.0.0.1:8787` is allowed. Set `UTUNOTI_REGISTRATION_URL` to use a separate sign-in page. Otherwise, the SDK uses the registration URL returned by the service or `/login` on the configured API origin.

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

Replace `@example` with your channel handle and use the resolved channel ID in the remaining commands. Follow a channel before listening for its notifications. The CLI writes results as JSON and emits one JSON object per notification line. Errors and sign-up guidance go to standard error. Exit code `0` means success or that you stopped the listener with Ctrl+C. Exit code `1` indicates a service or processing error, and `2` indicates invalid arguments.

## Configuration

| Setting | CLI precedence |
| --- | --- |
| API key | `UTUNOTI_API_KEY`, then `api_key` in the user's private `config.toml`. |
| API URL | `--base-url`, then `UTUNOTI_BASE_URL`, then `base_url` in `config.toml`. |
| Registration URL | `--registration-url`, then `UTUNOTI_REGISTRATION_URL`, then `registration_url` in `config.toml`. |
| Cache directory | `--cache-dir`, then `UTUNOTI_CACHE_DIR`, then `cache_dir` in `config.toml`, then the operating system's user cache directory. |
| Request rate | `UTUNOTI_REQUESTS_PER_SECOND`, which defaults to 4 requests per second. Python code can override it with the `requests_per_second` constructor argument. |

Put global CLI options before the subcommand. On Linux and WSL, the configuration file is `$XDG_CONFIG_HOME/utunoti/config.toml` or `~/.config/utunoti/config.toml`. If it stores a key, it must be owned by the current user and have mode `0600` or stricter. On native Windows, set the key through the environment variable. For the SDK, constructor arguments for the API URL, registration URL, and API key take precedence over the corresponding environment variables. Use the `cache_dir` constructor argument to select a different cache directory.

The SDK schedules REST requests and WebSocket handshakes before sending them. After identity verification, clients in the same event loop share request pacing if they use the same service environment and account. Waiting counts toward the request deadline. The SDK can serve valid cached lists locally. The service enforces overall usage and rate limits across processes, the website, and MCP.

## Asynchronous SDK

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

- Use each client on a single event loop. Close it with `async with` or `await client.aclose()`.
- `me()` returns the service environment, account, and notification stream. Create a new client when rotating a key. After identity verification, you can reuse the cache for the same environment and account and resume the same notification stream. The service tracks usage across entry points by account.
- `get_account_quota()` and `utunoti quota` use the current API key to read the shared video list quota without consuming it. The SDK returns `AccountQuota` and the CLI prints the same fields as JSON. `phase` identifies the metering phase. `window_start`, `reset_at`, and `observed_at` report the current window's start, its reset time, and when the quota was read, all in UTC. `limit`, `used`, and `remaining` report the current limit, usage, and available requests.
- `get_videos()` returns `VideoList` or `RefreshPending` with a `retry_at` timestamp. The SQLite cache respects ETags and the hard expiration time. Concurrent queries on the same client share in-flight work. Retryable network failures, `202` responses, and temporary `503` responses are subject to the overall deadline and a maximum of three video list requests. If the account reaches its limit, `UtuNotiError` exposes `LIST_RATE_LIMIT` and `retry_at`.
- `watch(async_handler)` delivers `video.published` and `video.updated` in order. List change notifications mark the cached list for refresh. The SDK stores the event ID and cursor and sends an ACK after the handler succeeds. Use `event_id` to deduplicate writes in external systems. Handler failures propagate to the caller. Temporary disconnections trigger a reconnect. If the cursor expires, the SDK rebuilds the tracked video lists before processing buffered notifications.
- `UtuNotiError` provides `code` and, where applicable, HTTP `status`, `retry_at`, and `registration_url`. REST and WebSocket connections use the configured API origin and reject redirects.

Run `examples/query.py` and `examples/watch.py` directly. `examples/webhook.py` demonstrates validating timestamps and signatures over the original request body and storing duplicate detection state. It binds to loopback and reads its signing secret from `UTUNOTI_WEBHOOK_SECRET`.

## Local tests and integration

```sh
python -m unittest discover -s tests -v
```

The tests use synthetic accounts, channels, and events with a configurable clock and an aiohttp loopback service. The service implements the REST and WebSocket test contracts and models quota charges for `200` and `304`. Verify production metering, website sign-in, HTTPS certificates, and the replay window in an integration environment.
