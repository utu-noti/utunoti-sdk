# UtuNoti SDK for Node.js

用 UtuNoti API Key 查詢近期影片、管理頻道追蹤與接收通知。適用 Node.js 22.13 以上，JavaScript 和 TypeScript 使用同一個套件。

## 安裝與設定

使用具有倉庫讀取權限的 GitHub 帳號下載 [Node.js 套件](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0.tgz)，在應用程式目錄安裝。

```sh
npm install ./utunoti-0.1.0.tgz
```

從倉庫原始碼建置時，在 `typescript/` 執行 `npm ci`、`npm test` 及 `npm pack`。

| 環境變數 | 用途 |
| --- | --- |
| `UTUNOTI_API_KEY` | 在 UtuNoti 網站申請的 API Key。 |
| `UTUNOTI_BASE_URL` | UtuNoti API 的 HTTPS origin，公測使用 `https://utu-noti.com`。HTTP 僅允許本機回送位址。 |
| `UTUNOTI_REGISTRATION_URL` | 選填。未設定時使用 API origin 的 `/login`。 |
| `UTUNOTI_REQUESTS_PER_SECOND` | 選填。預設 4，每次發送相隔 250 毫秒。 |
| `UTUNOTI_CACHE_DIR` | 選填。SQLite 快取與通知游標的本機目錄。預設位於目前使用者的快取目錄。 |

建構參數優先於環境變數。REST 和 WebSocket 使用同一個 origin 及 Bearer 金鑰，各自停用轉址。此套件使用 Node.js 的網路和檔案 API。在 Node.js 22，內建 SQLite 可能顯示實驗功能提示。[Node.js SQLite 文件](https://nodejs.org/api/sqlite.html)

## 查詢與管理追蹤

```js
import { UtuNotiClient } from "utunoti";

const client = new UtuNotiClient();
try {
  const identity = await client.me();
  const quota = await client.getAccountQuota();
  const channel = await client.resolveChannel("@your-channel");
  const result = await client.getVideos(channel.channel_id);
  if ("code" in result) {
    console.log("影片列表仍在更新，請於此時間後重試", result.retry_at);
  } else {
    console.log(identity.account_id, quota.remaining, result.items);
  }
} finally {
  await client.close();
}
```

- `listSubscriptions()` 回傳目前的追蹤列表。`subscribe(channelId)` 與 `unsubscribe(channelId)` 新增和移除追蹤。
- 額度回應包含 `phase`、`window_start`、`reset_at`、`observed_at`、`limit`、`used` 與 `remaining`。日期沿用 API 的 UTC 字串。
- `getVideos()` 在服務確認帳號後使用本機快取。軟期限過後依 ETag 驗證，硬期限過後重新抓取。空列表有效。
- 所有網路請求、實際重試與 WebSocket 握手會先等發送時段。已確認屬於同一服務環境與帳號的 client 在同一個 Node.js 執行緒共用排程，採用目前 client 中最保守的速率。程序間的額度由服務管理。
- 每次操作可加 `{ signal: controller.signal }` 取消。`timeoutMs` 預設 30 秒，涵蓋排隊和重試。`connectTimeoutMs` 預設 5 秒。設定在建構參數以毫秒表示。
- `UtuNotiError` 提供 `code`、`status`、`retry_at` 與 `registration_url`。取消會傳回呼叫端提供的 `signal.reason`。安全查詢依伺服器提示與剩餘期限重試，新增及移除追蹤各只發送一次。

## 通知

先追蹤想接收通知的頻道。`watch(handler, { signal })` 依序呼叫 handler。handler 成功後才保存去重紀錄和游標，然後向服務回覆 ACK。中斷會使用游標重連，服務提示游標過期時重新查詢追蹤頻道的列表。SDK 會用 `channel.list_changed` 更新列表快取狀態。應用程式可用 `event_id` 讓外部操作能安全重試。保留快取目錄可在重啟後續傳，同一個目錄中的通知流一次由一個監聽者使用。

設定環境變數後，可在原始碼目錄執行下列指令。

```sh
npm run build
node examples/query.mjs @your-channel
node examples/watch.mjs
```

本機綜合測試需要另設 `UTUNOTI_SMOKE_CHANNEL` 及 `UTUNOTI_CACHE_DIR`，再執行 `npm run smoke`。測試會暫時追蹤指定頻道並在結束後移除本次新增的追蹤。搭配提供預設測試事件的服務時，可加 `UTUNOTI_SMOKE_NOTIFY=1` 驗證通知重連。
