const messages: Record<string, string> = {
  API_BASE_REQUIRED: "Please configure UTUNOTI_BASE_URL.",
  API_KEY_REQUIRED: "Sign in to utu-noti, create an API key, and set UTUNOTI_API_KEY.",
  INVALID_API_KEY: "The API key is invalid or no longer authorized.",
  INVALID_CONFIG: "Check the utu-noti URL, API key, and client settings.",
  INVALID_ARGUMENT: "Check the channel ID, handle, URL, or handler.",
  SUBSCRIPTION_REQUIRED: "Check the account's plan in utu-noti.",
  SUBSCRIPTION_LIMIT: "The account has reached its channel subscription limit.",
  LIST_RATE_LIMIT: "The account has reached a request limit.",
  WS_CONNECTION_LIMIT: "The account has reached its notification connection limit.",
  CHANNEL_NOT_FOUND: "The channel could not be found.",
  SERVICE_UNAVAILABLE: "The utu-noti service is temporarily unavailable.",
  HTTP_ERROR: "The utu-noti service rejected the request.",
  NETWORK_ERROR: "Could not complete the connection to utu-noti.",
  TLS_ERROR: "Could not verify the utu-noti TLS connection.",
  TIMEOUT: "The utu-noti operation timed out.",
  PROTOCOL_ERROR: "The utu-noti response did not match the protocol.",
  REDIRECT_BLOCKED: "The utu-noti endpoint returned a redirect.",
  STORAGE_ERROR: "Could not read or write local utu-noti state.",
  HANDLER_ERROR: "The notification handler failed.",
  STREAM_BUSY: "The notification stream already has a listener in this cache directory.",
  CLIENT_CLOSED: "The utu-noti client is closed.",
};

export interface UtuNotiErrorDetails {
  status?: number;
  retry_at?: string;
  registration_url?: string;
  rate_limit_scope?: string;
}

export class UtuNotiError extends Error {
  readonly code: string;
  readonly status?: number;
  readonly retry_at?: string;
  readonly registration_url?: string;
  readonly rate_limit_scope?: string;

  constructor(code: string, details: UtuNotiErrorDetails = {}) {
    super(Object.hasOwn(messages, code) ? messages[code] : messages.HTTP_ERROR);
    this.name = "UtuNotiError";
    this.code = code;
    this.status = details.status;
    this.retry_at = details.retry_at;
    this.registration_url = details.registration_url;
    this.rate_limit_scope = details.rate_limit_scope;
  }
}
