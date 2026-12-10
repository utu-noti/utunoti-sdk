from datetime import datetime


_MESSAGES = {
    "API_KEY_REQUIRED": "Sign in to utu-noti with Google, create an API key, and set UTUNOTI_API_KEY.",
    "INVALID_API_KEY": "The API key is invalid or revoked. Set UTUNOTI_API_KEY to a valid key.",
    "SUBSCRIPTION_REQUIRED": "Check the account's subscription on the utu-noti website.",
    "SUBSCRIPTION_LIMIT": "The account has reached its channel subscription limit.",
    "LIST_RATE_LIMIT": "The account has reached a request limit.",
    "LIST_REFRESH_PENDING": "The service is still refreshing the video list.",
    "WS_CONNECTION_LIMIT": "The account has reached its notification connection limit.",
    "CHANNEL_NOT_FOUND": "Public channel not found. Check the channel and try again.",
    "INVALID_ARGUMENT": "Check the channel ID, handle, or YouTube channel URL.",
    "SERVICE_UNAVAILABLE": "utu-noti is temporarily unable to handle the request.",
    "HTTP_ERROR": "utu-noti rejected the request.",
    "NETWORK_ERROR": "Could not connect to utu-noti.",
    "TLS_ERROR": "Could not verify the utu-noti TLS certificate or connection.",
    "TIMEOUT": "The utu-noti operation timed out.",
    "PROTOCOL_ERROR": "The utu-noti response does not match the protocol.",
    "REDIRECT_BLOCKED": "The utu-noti endpoint returned a redirect. Check the API base URL.",
    "STORAGE_ERROR": "Could not read or write utu-noti's local state.",
    "HANDLER_ERROR": "The notification handler failed.",
    "STREAM_BUSY": "Another watcher is using this notification stream in the same cache directory.",
    "CONFIG_KEY_PERMISSIONS": "Restrict config.toml to the current user or set UTUNOTI_API_KEY.",
    "INVALID_CONFIG": "Invalid utu-noti configuration. Check the API URL, API key, and local settings.",
    "API_BASE_REQUIRED": "Set UTUNOTI_BASE_URL or pass a utu-noti API base URL.",
    "CLIENT_CLOSED": "The utu-noti client is closed.",
    "EVENT_LOOP_CHANGED": "Use the utu-noti client in the same event loop.",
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
        rate_limit_scope: str | None = None,
    ) -> None:
        self.code = code
        self.status = status
        self.retry_at = retry_at
        self.registration_url = registration_url
        self.rate_limit_scope = rate_limit_scope
        super().__init__(_MESSAGES.get(code, _MESSAGES["HTTP_ERROR"]))
