# UtuNoti SDK

使用 UtuNoti SDK 接收 YouTube 新片通知、查詢近期影片、管理頻道追蹤及查看額度。到 [UtuNoti 會員頁](https://utu-noti.com/dashboard/keys) 建立 SDK 金鑰，並在程式環境中設定服務網址 `UTUNOTI_BASE_URL=https://utu-noti.com` 與 `UTUNOTI_API_KEY`。

## 下載與安裝

[GitHub Releases v0.1.0](https://github.com/utu-noti/utunoti-sdk/releases/tag/v0.1.0) 提供下列公開發行檔。可用 [SHA256SUMS](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/SHA256SUMS) 核對下載的檔案。

| 語言 | 下載 | 安裝與範例 |
| --- | --- | --- |
| Python | [Wheel](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0-py3-none-any.whl) | [Python 套件與 CLI](python/README.md#安裝與第一次查詢) |
| JavaScript／TypeScript | [Node.js 套件](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-0.1.0.tgz) | [Node.js 套件](typescript/README.md#安裝與設定) |
| Go | [Go 原始碼 ZIP](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-go-0.1.0.zip) | [Go 模組與 go get](go/README.md#安裝) |
| Rust | [Rust 原始碼 ZIP](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-rust-0.1.0.zip) | [Cargo 路徑相依套件](rust/README.md#安裝) |
| PHP | [Composer 套件 ZIP](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-php-0.1.0.zip) | [Composer 套件](php/README.md#安裝) |
| Java | [Maven 套件 ZIP](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-java-0.1.0.zip) | [Maven 套件](java/README.md#安裝) |

如需原始碼，可複製公開倉庫。需要固定版本時，使用 `v0.1.0` 標籤。

```sh
git clone https://github.com/utu-noti/utunoti-sdk.git
```

## 官網實作教學

- [用 Python SDK 接收 YouTube 新片通知](https://utu-noti.com/docs/python-quickstart?lang=zh-Hant)
- [用 MCP 讓 AI Agent 查詢追蹤頻道](https://utu-noti.com/docs/mcp-followed-channels?lang=zh-Hant)

## 快取與用量

有效的本機快取可直接讀取。SDK 會控制送往服務的請求頻率。透過 SDK 查詢剩餘額度，不扣取表次數。通知程式可以在連線中斷後重連並補收保留期間內的事件。

## 驗證 SDK

各語言的安裝頁包含單套測試指令。共用驗收使用合成資料，會建立獨立快取並測試額度、重連和去重。先準備 Python 3.12 以上的虛擬環境，從儲存庫根目錄執行 `python -m pip install ./python`，再安裝各語言的依賴。

```sh
python -B smoke.py --cwd python -- python examples/smoke.py
python -B smoke.py --cwd typescript -- npm run smoke
python -B smoke.py --cwd go -- go run ./examples/smoke
python -B smoke.py --cwd rust -- cargo run --locked --example smoke
python -B smoke.py --cwd php -- php examples/smoke.php
python -B smoke.py --cwd java -- mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.Smoke
```

可加 `--expired-resume` 模擬續傳位置失效，或加 `--handshake-limit` 驗證 SDK 遇到連線節流時的重試。
