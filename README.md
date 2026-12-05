# utu-noti SDK

Use the utu-noti SDK to receive notifications for new YouTube videos, retrieve recent videos, manage channel subscriptions, and check your quota. Create an API key on the [utu-noti account page](https://utu-noti.com/dashboard/keys). Set `UTUNOTI_BASE_URL=https://utu-noti.com` and `UTUNOTI_API_KEY` in your application environment.

## Download and install

[GitHub Releases v0.1.0](https://github.com/utu-noti/utunoti-sdk/releases/tag/v0.1.0) provides these downloads. Use [SHA256SUMS](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/SHA256SUMS) to verify them.

| Language | Download | Installation and examples |
| --- | --- | --- |
| Python | [Wheel](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0-py3-none-any.whl) | [Python package and CLI](python/README.md#install-and-make-your-first-request) |
| JavaScript / TypeScript | [Node.js package](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0.tgz) | [Node.js package](typescript/README.md#install-and-configure) |
| Go | [Go source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-go-0.1.0.zip) | [Go module and go get](go/README.md#install) |
| Rust | [Rust source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-rust-0.1.0.zip) | [Cargo path dependency](rust/README.md#install) |
| PHP | [Composer package archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-php-0.1.0.zip) | [Composer package](php/README.md#install) |
| Java | [Maven package archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-java-0.1.0.zip) | [Maven package](java/README.md#install) |

Clone the public repository to work with the source. Use the `v0.1.0` tag to pin this version.

```sh
git clone https://github.com/utu-noti/utunoti-sdk.git
```

## Tutorials

- [Receive YouTube notifications with the Python SDK](https://utu-noti.com/docs/python-quickstart?lang=en)
- [Use MCP to let an AI agent query followed channels](https://utu-noti.com/docs/mcp-followed-channels?lang=en)

## Caching and quota

The SDK serves valid cached lists locally and limits how often it sends requests to the service. Checking your remaining quota does not consume video list quota. When a notification connection drops, the listener can reconnect and replay events still within the retention window.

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

Add `--expired-resume` to simulate an expired cursor or `--handshake-limit` to check retries when the service limits notification connections.
