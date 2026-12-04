# UtuNoti Go SDK

用 Go 1.22 以上查詢帳號、取表額度、追蹤頻道與接收通知。

## 安裝

使用有此倉庫讀取權限的 GitHub 憑證。請在你的 Go 專案目錄設定私有模組路徑並安裝版本。

```sh
export GOPRIVATE=github.com/utu-noti/utunoti-sdk
go get github.com/utu-noti/utunoti-sdk/go@v0.1.0
```

從 [Go SDK 下載檔](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-go-0.1.0.zip) 安裝時，先解壓，再於應用程式的 `go.mod` 指向 ZIP 解壓後含有 `go.mod` 的目錄。

```go
require github.com/utu-noti/utunoti-sdk/go v0.1.0

replace github.com/utu-noti/utunoti-sdk/go => ../utunoti-go-0.1.0
```

程式可用 `import utunoti "github.com/utu-noti/utunoti-sdk/go"` 載入。用 `go test ./...` 驗證 SDK 原始碼。

## 連線

由 [UtuNoti](https://utunoti.com/) 帳號申請 API Key。SDK 讀取 `UTUNOTI_BASE_URL`、`UTUNOTI_API_KEY`、`UTUNOTI_CACHE_DIR` 和 `UTUNOTI_REQUESTS_PER_SECOND`。可用 `Options` 覆寫。API 網址接受 HTTPS，開發用的 HTTP 只接受 loopback。HTTP 與 WebSocket 皆關閉轉址，金鑰經 Bearer 標頭傳送。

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

## 節流與本機狀態

- 預設每秒 4 次，兩次傳送至少相隔 250 毫秒。REST 首次身分驗證、讀取、寫入、重試與 WebSocket 握手都經過節流。相同環境與帳號在同一 Go 程序共用節流；新憑證須待 `Me` 辨識身分。處理程序之間由服務端管理額度。
- 支援 `context.Context` 取消與期限，排隊時間包含在操作期限。預設單次操作 30 秒，連線階段 5 秒。影片查詢最多發出三次，遵從 `Retry-After` 和 `retry_at`。`Follow`、`Unfollow` 不自動重試。
- 影片快取依環境、帳號及頻道隔離。軟期限內用本機資料，軟期限外使用 `ETag` 驗證，硬期限到就移除本文。相同 Client 的並發取表共用進行中的查詢，個別呼叫取消時其他等待者仍可完成。
- `Watch(ctx, handler)` 依序接收影片事件，在回呼成功後保存游標與事件 ID，再送 ACK。請以事件 ID 實作外部操作的去重。列表異動會使快取進入待驗證狀態；回放過期會透過追蹤清單重建列表。每個快取目錄只允許一個同流消費者。
- 錯誤透過 `errors.As` 辨識 `*utunoti.Error` 或 `*utunoti.RefreshPending`。取消和逾時可用 `errors.Is` 判斷標準的 Context 錯誤。

## 本機整合範例

先啟動專案的本機測試服務，再設定下列環境變數：

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
go run ./examples/smoke
```

範例會查額度、解析頻道、追蹤、並發讀取、查近期影片，最後清理自己建立的追蹤。搭配共用通知測試服務時，設定 `UTUNOTI_SMOKE_NOTIFY=1` 可驗證 WebSocket 續傳與去重。
