# UtuNoti Java SDK

Java 17 以上與 Maven。請用有倉庫讀取權限的 GitHub 帳號登入後，[下載 Java SDK 0.1.0](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-java-0.1.0.zip)。

## 安裝

解壓後進入 `utunoti-java-0.1.0` 目錄，使用內附的 JAR 和 POM 安裝到本機 Maven 倉庫。Maven 會依 POM 解析 SDK 的相依套件。

```sh
mvn install:install-file -Dfile=utunoti-sdk-0.1.0.jar -DpomFile=utunoti-sdk-0.1.0.pom
```

將下列依賴加入應用程式 `pom.xml` 的 `dependencies`。

```xml
<dependency>
  <groupId>com.utunoti</groupId>
  <artifactId>utunoti-sdk</artifactId>
  <version>0.1.0</version>
</dependency>
```

從原始碼安裝時，可在 `java/` 目錄執行 `mvn install`，一起執行測試並完成本機安裝。

## 使用方式

先向 UtuNoti 申請 API Key。SDK 從 `UTUNOTI_API_KEY`、`UTUNOTI_BASE_URL`、`UTUNOTI_CACHE_DIR`、`UTUNOTI_REGISTRATION_URL` 及 `UTUNOTI_REQUESTS_PER_SECOND` 讀取設定。可用 `UtuNotiClient.Options` 覆寫。API 網址接受 HTTPS，開發用的 HTTP 只接受 loopback。

```java
import com.utunoti.sdk.UtuNotiClient;
import com.utunoti.sdk.UtuNotiException;

try (var client = new UtuNotiClient()) {
    var quota = client.getAccountQuota();
    System.out.println(quota.remaining());
    var channel = client.resolveChannel("@example");
    try {
        var videos = client.getVideos(channel.channelId());
        System.out.println(videos.items().size());
    } catch (UtuNotiException.RefreshPending pending) {
        System.out.println(pending.retryAt());
    }
}
```

- 可呼叫 `me()`、`getAccountQuota()`、`resolveChannel()`、`listSubscriptions()`、`follow()`、`unfollow()`、`getVideos()` 及 `watch()`。操作可跨執行緒共用同一個 Client。執行緒中斷會取消本次等待。
- 預設每秒最多 4 次送出，請求間隔至少 250 毫秒。首次身分驗證、REST、重試與 WebSocket 握手都納入。驗證後，同環境與帳號在同一 JVM 共用節流。等待納入預設 30 秒的單次操作期限。影片查詢遵從 `Retry-After` 和 `retry_at`，最多送出三次。REST 由 Apache HttpClient 5 傳送，WebSocket 使用 JDK HttpClient，兩者都拒絕轉址。
- 影片快取以環境、帳號及頻道隔離。軟期限到期會使用 `ETag` 重新驗證，硬期限到期會清除本文。相同 Client 的並發取表共用請求。JVM 間共用快取時會用檔案鎖保護寫入。
- `watch(event -> ...)` 使用 API Key 帳號的通知流。回呼成功後才保存事件 ID、游標與發送 ACK。請用事件 ID 為外部操作去重。列表異動提示會使快取進入待驗證狀態。回放過期會先重建追蹤頻道的近期列表，完成後再處理接續事件。中斷執行 `watch` 的執行緒可停止接收。
- `UtuNotiException` 保留可判定的 HTTP 狀態、錯誤代碼及可重試時間。服務仍在補查影片時會提供 `RefreshPending`。

## 本機整合範例

啟動專案的本機測試服務並設定下列變數。範例會查額度、解析頻道、追蹤、並發讀取、查近期影片，最後清理自己建立的追蹤。

```sh
export UTUNOTI_BASE_URL=http://127.0.0.1:8080
export UTUNOTI_API_KEY="$UTUNOTI_DEMO_KEY"
export UTUNOTI_SMOKE_CHANNEL=UC0000000000000000000001
export UTUNOTI_CACHE_DIR="$(mktemp -d)"
mvn -q compile exec:java -Dexec.mainClass=com.utunoti.sdk.Smoke
```

搭配共用通知測試服務時，設定 `UTUNOTI_SMOKE_NOTIFY=1` 即可驗證通知 ACK、重連及去重。
