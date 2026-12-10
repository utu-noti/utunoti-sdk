import http, { type IncomingHttpHeaders, type IncomingMessage, type OutgoingHttpHeaders } from "node:http";
import https from "node:https";
import { isIP } from "node:net";
import { UtuNotiError } from "./errors.js";
import { object, type JsonObject, utcTimestamp } from "./models.js";
import { Pacer } from "./scheduling.js";

const REDIRECTS = new Set([301, 302, 303, 307, 308]);
const BODY_LIMIT = 1024 * 1024;
const UTF8 = new TextDecoder("utf-8", { fatal: true });

export function endpoint(value: string, originOnly = true): URL {
  try {
    if (typeof value !== "string" || !/^https?:\/\//i.test(value) || /[\s\\\p{Cc}]/u.test(value)) throw new Error();
    const url = new URL(value);
    const hostname = url.hostname;
    const loopback = hostname === "localhost" || hostname === "[::1]" ||
      (isIP(hostname) === 4 && hostname.startsWith("127."));
    if ((url.protocol !== "https:" && !(url.protocol === "http:" && loopback)) ||
        value.split("/")[2]?.includes("@") || url.username || url.password || value.includes("#") ||
        (originOnly && (url.pathname !== "/" || value.includes("?")))) throw new Error();
    return url;
  } catch {
    throw new UtuNotiError("INVALID_CONFIG");
  }
}

export interface Response {
  status: number;
  headers: IncomingHttpHeaders;
  raw?: Buffer;
  sent: number;
  received: number;
}

export function header(headers: IncomingHttpHeaders, name: string): string | undefined {
  const value = headers[name];
  return typeof value === "string" ? value : undefined;
}

function httpDate(value: string | undefined): number | undefined {
  if (!value || !/^(?:[A-Za-z]+, |[A-Za-z]{3} [A-Za-z]{3} )/.test(value)) return;
  const epoch = Date.parse(value);
  if (Number.isFinite(epoch)) return epoch;
}

export function retryAt(response: Response, body: JsonObject): number | undefined {
  const instructed = utcTimestamp(body.retry_at);
  const value = header(response.headers, "retry-after")?.trim() ?? "";
  const relative = /^\d{1,10}$/.test(value) ? response.received + Number(value) * 1000 : httpDate(value);
  if (instructed === undefined) return relative;
  if (relative === undefined) return instructed;
  return Math.max(relative, instructed);
}

export function cachePolicy(response: Response, hard: number): { soft: number; noStore: boolean } {
  const directives = new Map<string, string>();
  for (const part of (header(response.headers, "cache-control") ?? "").split(",")) {
    const [name, value = ""] = part.trim().split("=", 2);
    if (name) directives.set(name.trim().toLowerCase(), value.trim().replace(/^"|"$/g, ""));
  }
  const ageValue = header(response.headers, "age") ?? "";
  const age = /^\d{1,10}$/.test(ageValue) ? Number(ageValue) * 1000 : 0;
  const date = httpDate(header(response.headers, "date")) ?? response.received;
  const maxAge = directives.get("max-age") ?? "60";
  const lifetime = /^\d{1,10}$/.test(maxAge) && !directives.has("no-cache") ? Number(maxAge) * 1000 : 0;
  const correctedAge = Math.max(age + Math.max(0, response.received - response.sent), response.received - date);
  return { soft: Math.min(hard, response.received + Math.max(0, lifetime - correctedAge)),
    noStore: directives.has("no-store") };
}

export function networkError(error: unknown): UtuNotiError {
  const code = (error as NodeJS.ErrnoException | undefined)?.code ?? "";
  if (code === "ETIMEDOUT") return new UtuNotiError("TIMEOUT");
  if (/^(ERR_(?:TLS|SSL)|CERT_|UNABLE_TO_|DEPTH_ZERO_|SELF_SIGNED_)/.test(code)) {
    return new UtuNotiError("TLS_ERROR");
  }
  return new UtuNotiError("NETWORK_ERROR");
}

export async function readResponse(
  incoming: IncomingMessage, sent: number, signal: AbortSignal,
): Promise<Response> {
  const status = incoming.statusCode ?? 0;
  const headers = incoming.headers;
  if (REDIRECTS.has(status)) {
    incoming.destroy();
    throw new UtuNotiError("REDIRECT_BLOCKED", { status });
  }
  const chunks: Buffer[] = [];
  let size = 0;
  const abort = () => incoming.destroy();
  signal.addEventListener("abort", abort, { once: true });
  try {
    if (signal.aborted) abort();
    signal.throwIfAborted();
    for await (const chunk of incoming) {
      const buffer = Buffer.from(chunk);
      size += buffer.length;
      if (size > BODY_LIMIT) {
        incoming.destroy();
        if (status >= 400 || status === 202) return { status, headers, sent, received: Date.now() };
        throw new UtuNotiError("PROTOCOL_ERROR", { status });
      }
      chunks.push(buffer);
    }
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof UtuNotiError) throw error;
    if (status >= 400 || status === 202) return { status, headers, sent, received: Date.now() };
    throw networkError(error);
  } finally {
    signal.removeEventListener("abort", abort);
  }
  signal.throwIfAborted();
  return { status, headers, raw: Buffer.concat(chunks), sent, received: Date.now() };
}

export class Transport {
  readonly base?: URL;
  readonly signup?: string;
  readonly interval: number;
  readonly connectTimeoutMs: number;
  #apiKey?: string;

  constructor(base: URL | undefined, apiKey: string | undefined, signup: string | undefined,
    interval: number, connectTimeoutMs: number) {
    this.base = base;
    this.#apiKey = apiKey;
    this.interval = interval;
    this.connectTimeoutMs = connectTimeoutMs;
    this.signup = signup && !this.containsKey(signup) ? signup : undefined;
  }

  get hasKey(): boolean { return !!this.#apiKey; }

  containsKey(value: string): boolean {
    if (!this.#apiKey) return false;
    return this.#apiKey.length >= 8 ? value.includes(this.#apiKey) : value === this.#apiKey;
  }

  headers(): OutgoingHttpHeaders {
    return this.#apiKey ? { Authorization: "Bearer " + this.#apiKey } : {};
  }

  url(path: string): URL {
    if (!this.base) throw new UtuNotiError("API_BASE_REQUIRED");
    return new URL(path, this.base);
  }

  clean(parsed: unknown): void {
    const remaining: unknown[] = [parsed];
    while (remaining.length) {
      const item = remaining.pop();
      if (typeof item === "string" && this.containsKey(item)) throw new TypeError("Invalid response");
      if (typeof item === "object" && item !== null) {
        for (const [key, value] of Object.entries(item)) {
          if (this.containsKey(key)) throw new TypeError("Invalid response");
          remaining.push(value);
        }
      }
    }
  }

  json(raw: Buffer | undefined): JsonObject {
    const body = object(JSON.parse(UTF8.decode(raw)));
    this.clean(body);
    return body;
  }

  body(response: Response): JsonObject {
    try {
      return this.json(response.raw);
    } catch {
      throw new UtuNotiError("PROTOCOL_ERROR", { status: response.status });
    }
  }

  problem(response: Response): UtuNotiError {
    let body: JsonObject = {};
    try { body = this.json(response.raw); } catch { /* Preserve the HTTP status for invalid bodies. */ }
    const rawCode = body.code;
    let code = typeof rawCode === "string" && /^[A-Z][A-Z0-9_]{0,63}$/.test(rawCode) ? rawCode : "HTTP_ERROR";
    if (response.status === 401 && code === "HTTP_ERROR") {
      code = this.hasKey ? "INVALID_API_KEY" : "API_KEY_REQUIRED";
    }
    let registration_url = code === "API_KEY_REQUIRED" ? this.signup : undefined;
    if (code === "API_KEY_REQUIRED" && typeof body.registration_url === "string") {
      try { registration_url = endpoint(body.registration_url, false).href; } catch { /* Use configured URL. */ }
    }
    const retry = retryAt(response, body);
    return new UtuNotiError(code, {
      status: response.status,
      retry_at: retry === undefined ? undefined : new Date(retry).toISOString(),
      registration_url,
      rate_limit_scope: response.status === 403 && code === "LIST_RATE_LIMIT" &&
        body.rate_limit_scope === "account_minute" ? "account_minute" : undefined,
    });
  }

  request(
    pacer: Pacer, method: string, path: string, signal: AbortSignal, expires: number,
    payload?: JsonObject, prepare?: () => string | undefined,
  ): Promise<Response> {
    const url = this.url(path);
    return pacer.run(this.interval, signal, expires, () => {
      const etag = prepare?.();
      const sent = Date.now();
      const body = payload === undefined ? undefined : JSON.stringify(payload);
      const headers: OutgoingHttpHeaders = { Accept: "application/json", ...this.headers() };
      if (etag !== undefined) headers["If-None-Match"] = etag;
      if (body !== undefined) {
        headers["Content-Type"] = "application/json";
        headers["Content-Length"] = Buffer.byteLength(body);
      }
      return new Promise<Response>((resolve, reject) => {
        const secure = url.protocol === "https:";
        // A fresh direct request avoids agent-side queuing, proxy redirects and automatic replay.
        const requestOptions: https.RequestOptions = {
          agent: false, method, headers, signal, rejectUnauthorized: true,
        };
        const request = (secure ? https : http).request(url, requestOptions, (incoming) => {
          clearTimeout(connectTimer);
          readResponse(incoming, sent, signal).then(resolve, reject);
        });
        const connectTimer = setTimeout(
          () => request.destroy(new UtuNotiError("TIMEOUT")), this.connectTimeoutMs,
        );
        request.on("socket", (socket) => {
          socket.once(secure ? "secureConnect" : "connect", () => clearTimeout(connectTimer));
        });
        request.once("error", (error: unknown) => {
          clearTimeout(connectTimer);
          reject(signal.aborted ? signal.reason : error instanceof UtuNotiError ? error : networkError(error));
        });
        request.end(body);
      });
    });
  }
}
