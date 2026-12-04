# UtuNoti Python SDK 與 CLI

需要 Python 3.12 以上。用 Google 帳號登入 UtuNoti 網站後，從會員頁申請 UtuNoti API Key。網站登入使用 Google OIDC。SDK 使用綁定服務帳號的 UtuNoti API Key。

[官網 Python 新片通知教學](https://utu-noti.com/docs/python-quickstart?lang=zh-Hant) 包含安裝、建立金鑰、追蹤頻道與收聽第一則通知。

## 安裝與第一次查詢

從 GitHub Releases 下載 [Python wheel](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0-py3-none-any.whl)，在 Python 3.12 以上的虛擬環境中安裝。

```sh
python -m pip install ./utunoti-0.1.0-py3-none-any.whl
utunoti --help
```

從儲存庫原始碼安裝時，在倉庫根目錄執行 `python -m pip install ./python`。在 `python/` 執行 `python -m build` 可建置 wheel 與原始碼發行檔。

設定 `UTUNOTI_API_KEY` 與 `UTUNOTI_BASE_URL`。公測的 API 基底網址為 `https://utu-noti.com`。開發測試可指定 loopback HTTP，例如 `http://127.0.0.1:8787`。本工作版本由使用環境提供 API 和註冊網址。若需另外指定網站入口，設定 `UTUNOTI_REGISTRATION_URL` 為會員登入頁。未設定該值時，SDK 使用服務回傳的註冊網址或已配置 API origin 的 `/login`。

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

請把範例中的 handle 和頻道 ID 換成解析結果。查詢只取得清單。先追蹤頻道，才能接收該頻道的通知。CLI 將結果輸出為 JSON，通知每行一筆。錯誤與註冊指引寫到 stderr。退出碼 `0` 代表成功或用 Ctrl+C 結束收聽，`1` 代表服務或處理失敗，`2` 代表參數錯誤。

## 設定

| 設定 | CLI 優先順序 |
| --- | --- |
| API Key | `UTUNOTI_API_KEY`，其次是使用者私有 `config.toml` 的 `api_key`。 |
| API 網址 | `--base-url`，`UTUNOTI_BASE_URL`，`config.toml` 的 `base_url`。 |
| 註冊網址 | `--registration-url`，`UTUNOTI_REGISTRATION_URL`，`config.toml` 的 `registration_url`。 |
| 快取目錄 | `--cache-dir`，`UTUNOTI_CACHE_DIR`，`config.toml` 的 `cache_dir`，作業系統的使用者快取目錄。 |
| 請求頻率 | `UTUNOTI_REQUESTS_PER_SECOND`，預設每秒 4 次。Python 可用 `requests_per_second` 建構參數覆蓋。 |

CLI 的全域參數放在子命令前。Linux／WSL 的設定檔在 `$XDG_CONFIG_HOME/utunoti/config.toml` 或 `~/.config/utunoti/config.toml`。含金鑰的檔案須由執行者擁有，模式為 `0600` 或更嚴格。Windows 原生 CLI 的金鑰使用環境變數。SDK 的 API 網址、註冊網址與金鑰以明確的建構參數優先，其次讀對應環境變數。SDK 以 `cache_dir` 建構參數改用其他快取目錄。

SDK 會在送出 REST 請求和發起 WebSocket 握手之前排程等候。身分驗證後，同一事件迴圈內屬於同一服務環境及帳號的 SDK 共用發送節奏。等候會計入請求期限。有效的本機快取可直接讀取。跨程序、網站和 MCP 的整體用量與頻率仍由服務端管控。

## 非同步 SDK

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

- 同一客戶端在同一事件迴圈使用。以 `async with` 或 `await client.aclose()` 關閉。
- `me()` 回傳環境、服務帳號與通知流。輪替金鑰時建立新客戶端。重新驗證成功後，相同環境與帳號可沿用快取，相同通知流可續傳。核心按帳號計算跨入口用量。
- `get_account_quota()` 和 `utunoti quota` 使用現有 API Key，即時查詢共用的影片列表額度。查詢本身不扣取表次數。SDK 回傳 `AccountQuota`，CLI 輸出同欄位的 JSON。`phase` 是計量階段，`window_start`、`reset_at`、`observed_at` 分別是本期起點、重置時間與讀取時間，皆為 UTC。`limit`、`used`、`remaining` 分別是本期上限、已用與剩餘次數。
- `get_videos()` 回傳 `VideoList` 或帶 `retry_at` 的 `RefreshPending`。本機快取使用 SQLite，尊重 ETag 和資料硬期限。同一客戶端的並發查詢共用工作。可重試的網路錯誤、`202` 與暫時性 `503` 受整體期限和三次列表請求限制。帳號達限時透過 `UtuNotiError` 回傳 `LIST_RATE_LIMIT` 和 `retry_at`。
- `watch(async_handler)` 按順序傳入 `video.published` 和 `video.updated`。列表異動提示由 SDK 設定待同步狀態。回呼成功後才保存事件 ID 和游標並 ACK。建議關聯外部副作用時使用 `event_id` 作為冪等鍵。回呼失敗會交還呼叫端。暫時斷線會重連。游標失效時先重建追蹤列表，再處理緩衝通知。
- `UtuNotiError` 提供 `code`、適用的 HTTP `status`、`retry_at` 和 `registration_url`。REST 和 WebSocket 限於已設定的 API origin，拒絕重新導向。

`examples/query.py`、`examples/watch.py` 可直接執行。`examples/webhook.py` 在 loopback 示範驗證時間、原始本文簽章和持久去重，從 `UTUNOTI_WEBHOOK_SECRET` 讀取簽章祕密。

## 本機驗證與整合

```sh
python -m unittest discover -s tests -v
```

測試以合成帳號、頻道、事件及可控制的時鐘對接 aiohttp loopback 測試服務。測試服務按規格回傳 REST 與 WebSocket 訊息。此組測試的 `200`／`304` 結算紀錄是測試模型。Rust 核心的正式用量、網站會員流程、正式 HTTPS 憑證與回放窗口需在整合環境驗收。
