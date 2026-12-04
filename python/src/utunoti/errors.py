from datetime import datetime


_MESSAGES = {
    "API_KEY_REQUIRED": "請先用 Google 帳號登入 UtuNoti 網站，再申請 API Key 並設定 UTUNOTI_API_KEY。",
    "INVALID_API_KEY": "API Key 無效或已撤銷。請設定有效的 UTUNOTI_API_KEY。",
    "SUBSCRIPTION_REQUIRED": "請到 UtuNoti 網站查閱此帳號的訂閱狀態。",
    "SUBSCRIPTION_LIMIT": "已達帳號的頻道追蹤上限。",
    "LIST_RATE_LIMIT": "已達帳號的影片列表查詢上限。",
    "LIST_REFRESH_PENDING": "服務正在補查影片列表。",
    "WS_CONNECTION_LIMIT": "已達帳號的通知連線上限。",
    "CHANNEL_NOT_FOUND": "找不到公開頻道，請確認頻道。",
    "INVALID_ARGUMENT": "請確認頻道 ID、handle 或 YouTube 頻道網址。",
    "SERVICE_UNAVAILABLE": "UtuNoti 服務暫時無法處理要求。",
    "HTTP_ERROR": "UtuNoti 服務拒絕要求。",
    "NETWORK_ERROR": "無法完成與 UtuNoti 的連線。",
    "TLS_ERROR": "無法驗證 UtuNoti 的 TLS 憑證或連線。",
    "TIMEOUT": "已達 UtuNoti 操作等待上限。",
    "PROTOCOL_ERROR": "UtuNoti 回應與協定不符。",
    "REDIRECT_BLOCKED": "UtuNoti 端點回傳轉址。請確認 API 基底網址。",
    "STORAGE_ERROR": "無法讀寫 UtuNoti 本機狀態。",
    "HANDLER_ERROR": "通知回呼執行失敗。",
    "STREAM_BUSY": "這個快取目錄已有人接收同一個通知流。",
    "CONFIG_KEY_PERMISSIONS": "請讓目前使用者獨自讀取 config.toml，或使用 UTUNOTI_API_KEY。",
    "INVALID_CONFIG": "UtuNoti 設定無效。請確認 API 網址、金鑰與本機設定。",
    "API_BASE_REQUIRED": "請設定 UTUNOTI_BASE_URL 或提供已配置的 UtuNoti API 網址。",
    "CLIENT_CLOSED": "UtuNoti client 已關閉。",
    "EVENT_LOOP_CHANGED": "UtuNoti client 須在同一個事件迴圈使用。",
}


class UtuNotiError(Exception):
    """SDK failure with a stable code and credential-safe summary."""

    def __init__(
        self,
        code: str,
        *,
        status: int | None = None,
        retry_at: datetime | None = None,
        registration_url: str | None = None,
    ) -> None:
        self.code = code
        self.status = status
        self.retry_at = retry_at
        self.registration_url = registration_url
        super().__init__(_MESSAGES.get(code, _MESSAGES["HTTP_ERROR"]))
