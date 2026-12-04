# UtuNoti PHP SDK

需要 PHP 8.2 以上、Composer、cURL、PDO 及 PDO SQLite 擴充套件。請用有倉庫讀取權限的 GitHub 帳號登入後，[下載 PHP SDK 0.1.0](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-php-0.1.0.zip)。

## 安裝

解壓後，進入 `utunoti-php-0.1.0` 目錄並執行 `composer install`。在程式中載入該目錄的 `vendor/autoload.php`。從原始碼使用時，可在 `php/` 目錄執行相同指令。

若應用程式已由 Composer 管理，把 SDK 解壓至應用程式的 `packages/utunoti-php-0.1.0`，並將以下設定合併至應用程式的 `composer.json`。

```json
{
  "repositories": [
    {
      "type": "path",
      "url": "packages/utunoti-php-0.1.0",
      "options": {
        "versions": {"utunoti/sdk": "0.1.0"},
        "symlink": false
      }
    }
  ]
}
```

執行 `composer require utunoti/sdk:0.1.0` 安裝。應用程式可透過既有的 Composer autoloader 載入 `UtuNoti\Client`。

## 使用方式

在會員頁建立 SDK 金鑰，將它放在程式的私有設定，並指定服務網址及可寫入的本機快取目錄。

```php
use UtuNoti\Client;

$client = new Client($baseUrl, $apiKey, $localCacheDirectory);
$quota = $client->getAccountQuota();
echo $quota['remaining'], PHP_EOL;
$channel = $client->resolveChannel('@example');
$videos = $client->getVideos($channel['channel_id']);
if (($videos['code'] ?? null) === 'LIST_REFRESH_PENDING') {
    echo $videos['retry_at'], PHP_EOL;
}
```

- `me()` 驗證服務環境與帳號。`subscribe()`、`listSubscriptions()` 和 `unsubscribe()` 管理追蹤。額度查詢回傳本期上限、已用、剩餘次數及 UTC 時間，免扣取表額度。
- 預設最多每秒發送 4 筆請求，建構參數 `requestsPerSecond` 可調整。請求前的等待計入期限。共用同一快取目錄的 PHP 程序，在身分確認後按服務環境和帳號共用發送間隔。跨主機的整體額度仍由服務端執行。
- 有效列表直接讀取本機 SQLite。需要驗證時傳送 ETag。收到 `202` 時依 `retry_at` 或 `Retry-After` 重試，上限三次。可重試的網路錯誤與暫時性 `503` 同樣受查詢期限約束。
- `watch($handler, $shouldStop)` 適合常駐 CLI worker。回呼正常返回後保存事件 ID 和游標，再送 ACK。斷線按已保存游標重新連線，失效時重同步追蹤列表。請讓回呼快速完成，耗時工作可先送入應用程式的佇列，讓同一 worker 持續處理心跳。
- 服務錯誤透過 `ApiError` 提供 `errorCode`、HTTP `status` 及可適用的 `retryAt` 與註冊網址。請勿將金鑰放入程式輸出。連線使用 HTTPS／WSS，本機回環測試可用 HTTP。

`examples/smoke.php` 使用 `UTUNOTI_BASE_URL`、`UTUNOTI_API_KEY`、`UTUNOTI_SMOKE_CHANNEL` 與 `UTUNOTI_CACHE_DIR`。共用測試方式見 [SDK 驗收](../README.md)。
