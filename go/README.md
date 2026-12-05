# utu-noti Go SDK

Use Go 1.22 or later to look up your account and video list quota, manage channel subscriptions, and receive notifications.

## Install

Run this command from your Go project to install the module from the public repository.

```sh
go get github.com/utu-noti/utunoti-sdk/go@v0.1.0
```

This version uses the repository tag `go/v0.1.0`.

You can also extract the [Go SDK source archive](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-go-0.1.0.zip) and point your application's `go.mod` to the extracted directory that contains the SDK's `go.mod`.

```go
require github.com/utu-noti/utunoti-sdk/go v0.1.0

replace github.com/utu-noti/utunoti-sdk/go => ../utunoti-go-0.1.0
```

Use `import utunoti "github.com/utu-noti/utunoti-sdk/go"` in your code. Run `go test ./...` to test the SDK from source.

## Connect

Create an API key on the [utu-noti account page](https://utu-noti.com/dashboard/keys). The SDK reads `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_CACHE_DIR`, and `UTUNOTI_REQUESTS_PER_SECOND`. Use `Options` to override them. API URLs use HTTPS. For local development, HTTP is allowed on loopback only. HTTP and WebSocket both reject redirects and send the API key in the Bearer authorization header.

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

## Rate limits and local state

- The default rate is 4 requests per second with at least 250 milliseconds between sends. This applies to the first REST identity check, reads, writes, retries, and WebSocket handshakes. Verified clients with the same environment and account share pacing within a Go process. `Me` identifies the account when a client uses new credentials. The service enforces quota across processes.
- Use `context.Context` for cancellation and deadlines. Queuing counts toward the operation deadline. An operation defaults to 30 seconds, with a 5-second connection timeout. Video queries send at most three requests and honor `Retry-After` and `retry_at`. `Follow` and `Unfollow` are sent once.
- The video cache is scoped to the environment, account, and channel. The SDK serves cached lists until the soft expiration, revalidates with `ETag`, and removes the cached body at the hard expiration. Concurrent queries on the same client share an in-flight request. Other callers can still receive its result when one caller cancels.
- `Watch(ctx, handler)` processes video events in order. After a successful callback, it saves the cursor and event ID and sends an ACK. Use the event ID to deduplicate external writes. List changes mark the cache for revalidation. If the replay window expires, the SDK rebuilds lists for the subscribed channels. Each cache directory allows one listener per notification stream.
- Use `errors.As` to identify `*utunoti.Error` or `*utunoti.RefreshPending`. Use `errors.Is` to identify standard context cancellation and deadline errors.

## Local integration example

Start the local test service, then set these environment variables.

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
go run ./examples/smoke
```

The example checks quota, resolves a channel, subscribes, performs concurrent reads, retrieves recent videos, and removes the subscription it created. Set `UTUNOTI_SMOKE_NOTIFY=1` with the shared notification test service to verify WebSocket resume and duplicate handling.
