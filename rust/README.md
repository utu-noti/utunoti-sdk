# UtuNoti Rust SDK

適用於使用 Tokio 的 Rust 2024 專案。使用 SDK 金鑰查詢額度、追蹤公開頻道、快取影片列表與接收通知。

## 安裝

從 GitHub Releases 下載 [Rust SDK 原始碼 ZIP](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-rust-0.1.0.zip) 並解壓。將應用程式的 `Cargo.toml` 指向含有 SDK `Cargo.toml` 的目錄。

```toml
[dependencies]
utunoti-sdk = { path = "../utunoti-rust-0.1.0" }
```

若已複製 [公開倉庫](https://github.com/utu-noti/utunoti-sdk)，可將路徑換成 `../utunoti-sdk/rust`。Cargo 套件名稱是 `utunoti-sdk`，Rust 程式使用 `utunoti_sdk`。

## 開始使用

設定 `UTUNOTI_BASE_URL` 和 `UTUNOTI_API_KEY`。基底網址使用 HTTPS；本機 loopback 測試可使用 HTTP。也可用 `Client::builder()` 的 `base_url`、`api_key`、`cache_dir`、`timeout` 和 `requests_per_second` 明確設定。環境變數 `UTUNOTI_REQUESTS_PER_SECOND` 預設為 4。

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

- `me` 在使用快取前驗證環境、帳號和通知流。Rust SDK 在使用者快取目錄中的 `utunoti/rust` 使用自己的 SQLite 檔案。用 `UTUNOTI_CACHE_DIR` 可指定目錄。
- `get_account_quota` 有七個欄位 `phase`、`window_start`、`reset_at`、`observed_at`、`limit`、`used`、`remaining`。錯誤提供 `code`、HTTP `status`、`retry_at` 或 `registration_url`。
- `get_videos` 會依服務建議時間重試。預設單次操作整體期限 30 秒，最多三次影片列表請求。條件查詢使用 ETag；快取超過硬期限時清除。共用同一個 `Client` 或其 clone 的重疊查詢共用進行中的工作。
- REST、重試及 WebSocket 握手都在送出前限速。驗證後，同程序中同環境與帳號的客戶端共用發送節奏。可丟棄操作 future 以取消等待；合併查詢仍會服務其他等候者。

`watch` 依順序把影片事件交給非同步回呼。成功回傳後才保存 `event_id` 和游標，再向服務送 ACK。若回呼失敗，重新呼叫 `watch` 可續傳。應用程式對外部寫入可使用 `event_id` 去重，涵蓋寫入完成而游標尚未儲存時的中斷。以 `tokio::select!` 或停止執行中的 Tokio task 結束收聽。每個快取目錄中的同一通知流限一個活躍的 `watch`。列表異動事件會讓該頻道快取待更新。

```rust
client.watch(|event| async move {
    println!("{} {}", event.channel_id, event.event_id);
    Ok::<(), std::io::Error>(())
}).await?;
```

## 本機驗證

設定 `UTUNOTI_BASE_URL`、`UTUNOTI_API_KEY`、`UTUNOTI_SMOKE_CHANNEL` 與獨立的 `UTUNOTI_CACHE_DIR`。範例會在測試帳號追蹤指定頻道、並發讀取訂閱、讀取影片與額度，最後移除範例新建的追蹤。共用 WebSocket fixture 另設 `UTUNOTI_SMOKE_NOTIFY=1`。

```sh
cargo test --locked
cargo run --locked --example smoke
cargo package --locked
```
