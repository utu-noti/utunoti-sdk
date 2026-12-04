const messages: Record<string, string> = {
  API_BASE_REQUIRED: "Please configure UTUNOTI_BASE_URL.",
  API_KEY_REQUIRED: "Sign in to UtuNoti, create an API key, and set UTUNOTI_API_KEY.",
  INVALID_API_KEY: "The API key is invalid or no longer authorized.",
  INVALID_CONFIG: "Check the UtuNoti URL, API key, and client settings.",
  INVALID_ARGUMENT: "Check the channel ID, handle, URL, or handler.",
  SUBSCRIPTION_REQUIRED: "Check the account's plan in UtuNoti.",
  SUBSCRIPTION_LIMIT: "The account has reached its channel subscription limit.",
  LIST_RATE_LIMIT: "The account has reached its video list quota.",
  WS_CONNECTION_LIMIT: "The account has reached its notification connection limit.",
  CHANNEL_NOT_FOUND: "The channel could not be found.",
  SERVICE_UNAVAILABLE: "The UtuNoti service is temporarily unavailable.",
  HTTP_ERROR: "The UtuNoti service rejected the request.",
  NETWORK_ERROR: "Could not complete the connection to UtuNoti.",
  TLS_ERROR: "Could not verify the UtuNoti TLS connection.",
  TIMEOUT: "The UtuNoti operation timed out.",
  PROTOCOL_ERROR: "The UtuNoti response did not match the protocol.",
  REDIRECT_BLOCKED: "The UtuNoti endpoint returned a redirect.",
  STORAGE_ERROR: "Could not read or write local UtuNoti state.",
  HANDLER_ERROR: "The notification handler failed.",
  STREAM_BUSY: "The notification stream already has a listener in this cache directory.",
  CLIENT_CLOSED: "The UtuNoti client is closed.",
};

export interface UtuNotiErrorDetails {
  status?: number;
  retry_at?: string;
  registration_url?: string;
}

export class UtuNotiError extends Error {
  readonly code: string;
  readonly status?: number;
  readonly retry_at?: string;
  readonly registration_url?: string;

  constructor(code: string, details: UtuNotiErrorDetails = {}) {
    super(Object.hasOwn(messages, code) ? messages[code] : messages.HTTP_ERROR);
    this.name = "UtuNotiError";
    this.code = code;
    this.status = details.status;
    this.retry_at = details.retry_at;
    this.registration_url = details.registration_url;
  }
}
