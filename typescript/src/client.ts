import { createHash, randomUUID } from "node:crypto";
import { homedir, platform } from "node:os";
import { join, resolve } from "node:path";
import type { CacheEntry, CacheKey, Snapshot } from "./database.js";
import { UtuNotiError } from "./errors.js";
import * as models from "./models.js";
import type { AccountQuota, Channel, EventPage, EventType, Identity, JsonObject, RefreshPending, Subscription,
  VideoChanges, VideoList, VideoPage } from "./models.js";
import { type Account, accountFor, backoff, deadline, delay, Flights, isError, minuteNotice, originPacer, type Pacer, rememberAccount, rememberMinute, verifiedAccount, waitFor } from "./scheduling.js";
import { Storage } from "./storage.js";
import { cachePolicy, endpoint, header, type Response, retryAt, Transport } from "./transport.js";
import { receiveNotifications, type NotificationHandler } from "./watch.js";

const MAX_CATALOG_CURSOR_LENGTH = 12 * 1024;

export interface ClientOptions {
  apiKey?: string;
  baseUrl?: string;
  registrationUrl?: string;
  cacheDir?: string;
  timeoutMs?: number;
  connectTimeoutMs?: number;
  requestsPerSecond?: number;
  cacheEntries?: number;
  queueEvents?: number;
  queueBytes?: number;
}

export interface OperationOptions {
  signal?: AbortSignal;
}

export interface EventConsumerOptions extends OperationOptions {
  consumerId?: string;
}

export interface WatchOptions extends EventConsumerOptions {
  eventTypes?: readonly EventType[];
}

export interface PullEventsOptions extends WatchOptions {
  cursor?: string;
  limit?: number;
}

interface Session {
  identity: Identity;
  account: Account;
  controller: AbortController;
  subscriptions?: { etag: string; items: readonly Subscription[] };
}

type Deadline = ReturnType<typeof deadline>;
type VideoResult = VideoList | RefreshPending;

class MinuteDeferred extends Error {}

const MAX_TIMER_MS = 2_147_483_647;
const ATTEMPTS = 3;
const ETAG = /^(?:W\/)?"[\x21\x23-\x7e]*"$/;

function cacheDirectory(): string {
  const home = homedir();
  if (platform() === "win32") return join(process.env.LOCALAPPDATA || join(home, "AppData", "Local"), "utunoti", "Cache");
  if (platform() === "darwin") return join(home, "Library", "Caches", "utunoti");
  return join(process.env.XDG_CACHE_HOME || join(home, ".cache"), "utunoti");
}

function positiveInteger(value: number, limit = Number.MAX_SAFE_INTEGER): number {
  if (!Number.isSafeInteger(value) || value <= 0 || value > limit) throw new UtuNotiError("INVALID_CONFIG");
  return value;
}

function temporary(error: unknown): error is UtuNotiError {
  return error instanceof UtuNotiError && (
    isError(error, "NETWORK_ERROR", "TIMEOUT") ||
    error.status === 429 ||
    (error.status === 503 && (error.code === "SERVICE_UNAVAILABLE" || !!error.retry_at))
  );
}

function retryTime(error: UtuNotiError, attempt: number): number {
  return models.utcTimestamp(error.retry_at) ?? Date.now() + backoff(attempt);
}

function pending(retry: number): RefreshPending {
  return Object.freeze({ code: "LIST_REFRESH_PENDING", retry_at: new Date(retry).toISOString() });
}

export class UtuNotiClient {
  #lifetime = new AbortController();
  #clientId = Symbol();
  #transport: Transport;
  #origin: Pacer;
  #credential?: string;
  #storage: Storage;
  #timeoutMs: number;
  #queueEvents: number;
  #queueBytes: number;
  #session?: Session;
  #pacingAccount?: Account;
  #identityFlight = new Flights<string, Session>();
  #videoFlights = new Flights<string, VideoResult, RefreshPending>();

  constructor(options: ClientOptions = {}) {
    const apiKey = options.apiKey ?? process.env.UTUNOTI_API_KEY;
    if (apiKey !== undefined && (typeof apiKey !== "string" || /[^\x21-\x7e]/.test(apiKey))) {
      throw new UtuNotiError("INVALID_CONFIG");
    }
    const baseUrl = options.baseUrl ?? process.env.UTUNOTI_BASE_URL;
    const base = baseUrl === undefined ? undefined : endpoint(baseUrl);
    const registrationUrl = options.registrationUrl ?? process.env.UTUNOTI_REGISTRATION_URL;
    const signup = registrationUrl
      ? endpoint(registrationUrl, false).href
      : base && new URL("/login", base).href;
    const requestsPerSecond = options.requestsPerSecond ?? Number(process.env.UTUNOTI_REQUESTS_PER_SECOND ?? "4");
    const interval = 1000 / requestsPerSecond;
    if (typeof requestsPerSecond !== "number" || !Number.isFinite(interval) || interval <= 0 ||
        !Number.isFinite(requestsPerSecond) || requestsPerSecond <= 0) throw new UtuNotiError("INVALID_CONFIG");

    this.#timeoutMs = positiveInteger(options.timeoutMs ?? 30_000, MAX_TIMER_MS);
    const connectTimeoutMs = positiveInteger(options.connectTimeoutMs ?? 5_000, MAX_TIMER_MS);
    this.#queueEvents = positiveInteger(options.queueEvents ?? 1000);
    this.#queueBytes = positiveInteger(options.queueBytes ?? 4 * 1024 * 1024, 128 * 1024 * 1024);
    const capacity = positiveInteger(options.cacheEntries ?? 256);
    const cacheDir = options.cacheDir ?? process.env.UTUNOTI_CACHE_DIR ?? cacheDirectory();
    if (typeof cacheDir !== "string" || !cacheDir.trim() || cacheDir.includes("\0")) {
      throw new UtuNotiError("INVALID_CONFIG");
    }
    this.#storage = new Storage(resolve(cacheDir), capacity);
    this.#transport = new Transport(base, apiKey || undefined, signup, interval, connectTimeoutMs);
    this.#origin = originPacer(base?.origin ?? "");
    if (base && apiKey) {
      this.#credential = createHash("sha256").update(base.origin).update("\0").update(apiKey).digest("hex");
    }
  }

  async close(): Promise<void> {
    this.#lifetime.abort(new UtuNotiError("CLIENT_CLOSED"));
    this.#pacingAccount?.pacer.detach(this.#clientId);
    this.#pacingAccount = undefined;
    await this.#storage.close();
  }

  #operation(options: OperationOptions = {}): Deadline {
    this.#lifetime.signal.throwIfAborted();
    const parent = options.signal ? AbortSignal.any([options.signal, this.#lifetime.signal]) : this.#lifetime.signal;
    parent.throwIfAborted();
    return deadline(this.#timeoutMs, parent);
  }

  #sessionContext(session: Session, context: Deadline): Deadline {
    return { ...context, signal: AbortSignal.any([context.signal, session.controller.signal]) };
  }

  #blockIfUnauthorized(response: Response, session?: Session): never {
    const error = this.#transport.problem(response);
    if (error.status === 401 && session) this.#invalidate(session, error);
    throw error;
  }

  #invalidate(session: Session, error: UtuNotiError): void {
    if (this.#session === session) this.#session = undefined;
    session.controller.abort(error);
  }

  async #authenticate(signal: AbortSignal): Promise<Session> {
    signal.throwIfAborted();
    if (this.#session) return this.#session;
    return this.#identityFlight.run("identity", signal, async (sharedSignal) => {
      const context = deadline(this.#timeoutMs, AbortSignal.any([sharedSignal, this.#lifetime.signal]));
      try {
        let response: Response;
        const pacing = this.#pacingAccount ?? verifiedAccount(this.#credential);
        const pacer = pacing?.pacer ?? this.#origin;
        try {
          response = await this.#getSafe(pacer, context, () =>
            this.#transport.request(pacer, "GET", "/v1/me", context.signal, context.expires));
        } catch (error) {
          context.signal.throwIfAborted();
          if (!this.#transport.hasKey) {
            throw new UtuNotiError("API_KEY_REQUIRED", { registration_url: this.#transport.signup });
          }
          throw error;
        }
        context.signal.throwIfAborted();
        if (response.status === 401) this.#blockIfUnauthorized(response);
        if (!this.#transport.hasKey) {
          throw new UtuNotiError("API_KEY_REQUIRED", { registration_url: this.#transport.signup });
        }
        if (response.status !== 200) this.#blockIfUnauthorized(response);
        const identity = Object.freeze(this.#decode(response, models.identity));
        const account = accountFor(JSON.stringify([this.#transport.base?.origin, identity.environment_id, identity.account_id]));
        if (this.#pacingAccount !== account) this.#pacingAccount?.pacer.detach(this.#clientId);
        this.#pacingAccount = account;
        if (account.pacer !== pacer) account.pacer.inherit(pacer);
        if (this.#credential) rememberAccount(this.#credential, account);
        account.pacer.attach(this.#clientId, this.#transport.interval);
        const session: Session = { identity, account, controller: new AbortController() };
        this.#session = session;
        return session;
      } finally {
        context.dispose();
      }
    });
  }

  #decode<T>(response: Response, decode: (body: JsonObject) => T): T {
    try {
      return decode(this.#transport.body(response));
    } catch {
      throw new UtuNotiError("PROTOCOL_ERROR", { status: response.status });
    }
  }

  #checkChannel(channelId: string): void {
    if (!models.validChannelId(channelId) || this.#transport.containsKey(channelId)) {
      throw new UtuNotiError("INVALID_ARGUMENT");
    }
  }

  async #waitUntil(when: number, context: Deadline): Promise<boolean> {
    const wait = Math.max(0, when - Date.now());
    if (wait >= context.expires - performance.now()) return false;
    await delay(wait, context.signal);
    return true;
  }

  #deferThrottled(pacer: Pacer, error: UtuNotiError, attempt: number): number {
    const when = retryTime(error, attempt);
    if (error.status === 429) pacer.defer(performance.now() + Math.max(0, when - Date.now()));
    return when;
  }

  async #awaitAccount(account: Account, context: Deadline): Promise<void> {
    for (let notice = minuteNotice(account); notice; notice = minuteNotice(account)) {
      context.signal.throwIfAborted();
      if (notice.until >= context.expires) {
        throw new UtuNotiError("LIST_RATE_LIMIT", {
          status: 403, retry_at: new Date(notice.retryAt).toISOString(), rate_limit_scope: "account_minute",
        });
      }
      await delay(notice.until - performance.now(), context.signal);
    }
  }

  async #sendAccount(
    account: Account, method: string, path: string, context: Deadline,
    payload?: JsonObject, prepare?: () => string | undefined,
  ): Promise<Response> {
    for (;;) {
      await this.#awaitAccount(account, context);
      let response: Response;
      try {
        response = await this.#transport.request(
          account.pacer, method, path, context.signal, context.expires, payload, () => {
            if (minuteNotice(account)) throw new MinuteDeferred();
            return prepare?.();
          });
      } catch (error) {
        if (error instanceof MinuteDeferred) continue;
        throw error;
      }
      if (response.status === 403) {
        const problem = this.#transport.problem(response);
        const retry = models.utcTimestamp(problem.retry_at);
        if (problem.rate_limit_scope === "account_minute" && retry !== undefined) {
          rememberMinute(account, retry);
        }
      }
      return response;
    }
  }

  async #getSafe(pacer: Pacer, context: Deadline, send: () => Promise<Response>): Promise<Response> {
    for (let attempt = 0; ; attempt++) {
      let error: UtuNotiError;
      try {
        const response = await send();
        if (response.status !== 503 && response.status !== 429) return response;
        error = this.#transport.problem(response);
        if (!temporary(error)) return response;
      } catch (cause) {
        context.signal.throwIfAborted();
        if (!temporary(cause)) throw cause;
        error = cause;
      }
      const retry = this.#deferThrottled(pacer, error, attempt);
      if (attempt + 1 >= ATTEMPTS || !await this.#waitUntil(retry, context)) throw error;
    }
  }

  async me(options?: OperationOptions): Promise<Identity> {
    const context = this.#operation(options);
    try {
      return (await this.#authenticate(context.signal)).identity;
    } finally {
      context.dispose();
    }
  }

  async #call<T>(
    method: "GET" | "POST" | "PUT" | "DELETE", path: string, statuses: readonly number[],
    decode: (body: JsonObject, response: Response) => T,
    options?: OperationOptions, payload?: JsonObject,
  ): Promise<T> {
    const operation = this.#operation(options);
    try {
      const session = await this.#authenticate(operation.signal);
      const context = this.#sessionContext(session, operation);
      const pacer = session.account.pacer;
      const send = () => this.#sendAccount(session.account, method, path, context, payload);
      const response = method === "GET" ? await this.#getSafe(pacer, context, send) : await send();
      if (response.status === 429 && method !== "GET") this.#deferThrottled(pacer, this.#transport.problem(response), 0);
      context.signal.throwIfAborted();
      if (!statuses.includes(response.status)) this.#blockIfUnauthorized(response, session);
      return response.status === 204 ? decode({}, response) : this.#decode(response, (body) => decode(body, response));
    } finally {
      operation.dispose();
    }
  }

  getAccountQuota(options?: OperationOptions): Promise<AccountQuota> {
    return this.#call("GET", "/v1/usage", [200], models.quota, options);
  }

  async resolveChannel(input: string, options?: OperationOptions): Promise<Channel> {
    if (typeof input !== "string" || !input.trim() || this.#transport.containsKey(input)) {
      throw new UtuNotiError("INVALID_ARGUMENT");
    }
    return this.#call("POST", "/v1/channels/resolve", [200], models.channel, options, { input: input.trim() });
  }

  async listSubscriptions(options?: OperationOptions): Promise<readonly Subscription[]> {
    const operation = this.#operation(options);
    try {
      const session = await this.#authenticate(operation.signal);
      const context = this.#sessionContext(session, operation);
      const candidate = session.subscriptions;
      const query = (etag?: string) =>
        this.#sendAccount(session.account, "GET", "/v1/subscriptions", context, undefined, () => etag);
      let response = await this.#getSafe(session.account.pacer, context, () => query(candidate?.etag));
      if (response.status === 304 && candidate === undefined) response = await query();
      context.signal.throwIfAborted();
      if (response.status === 304) {
        const validator = header(response.headers, "etag");
        if (!candidate || (validator !== undefined && validator.replace(/^W\//, "") !== candidate.etag.replace(/^W\//, ""))) {
          throw new UtuNotiError("PROTOCOL_ERROR", { status: 304 });
        }
        return candidate.items;
      }
      if (response.status !== 200) this.#blockIfUnauthorized(response, session);
      const items = this.#decode(response, (body) => Object.freeze(models.items(body).map((item) =>
        Object.freeze(models.subscription(item)))));
      const etag = header(response.headers, "etag");
      if (session.subscriptions === candidate) {
        session.subscriptions = etag && ETAG.test(etag) && !this.#transport.containsKey(etag) ? { etag, items } : undefined;
      }
      return items;
    } finally {
      operation.dispose();
    }
  }

  async subscribe(channelId: string, options?: OperationOptions): Promise<Subscription> {
    this.#checkChannel(channelId);
    return this.#call("POST", "/v1/subscriptions", [200, 201], (body) => {
      const value = models.subscription(body);
      if (value.channel_id !== channelId) throw new TypeError("channel_id");
      return value;
    }, options, { channel_id: channelId });
  }

  async unsubscribe(channelId: string, options?: OperationOptions): Promise<void> {
    this.#checkChannel(channelId);
    return this.#call("DELETE", "/v1/subscriptions/" + channelId, [204], () => undefined, options);
  }

  async getVideos(channelId: string, options?: OperationOptions): Promise<VideoResult> {
    this.#checkChannel(channelId);
    return this.#videos(channelId, options);
  }

  /** Reads up to 50 available videos directly from the service. */
  async getVideoPage(channelId: string, cursor?: string, options?: OperationOptions): Promise<VideoPage | RefreshPending> {
    this.#checkChannel(channelId);
    const path = "/v1/channels/" + channelId + "/videos/page" + (cursor === undefined ? "" : this.#catalogQuery(cursor));
    return this.#call("GET", path, [200, 202], (body, response) => {
      if (response.status === 200) return models.videoPage(body, channelId);
      if (body.code !== "LIST_REFRESH_PENDING") throw new TypeError("refresh status");
      return pending(retryAt(response, body) ?? Date.now() + backoff(0));
    }, options);
  }

  /** Reads catalog changes after a cursor returned by the service. */
  async getVideoChanges(channelId: string, cursor: string, options?: OperationOptions): Promise<VideoChanges> {
    this.#checkChannel(channelId);
    const path = "/v1/channels/" + channelId + "/video-changes" + this.#catalogQuery(cursor);
    return this.#call("GET", path, [200], (body) => models.videoChanges(body, channelId), options);
  }

  #catalogQuery(cursor: string): string {
    if (typeof cursor !== "string" || !cursor || cursor.length > MAX_CATALOG_CURSOR_LENGTH || this.#transport.containsKey(cursor)) {
      throw new UtuNotiError("INVALID_ARGUMENT");
    }
    return "?" + new URLSearchParams({ cursor });
  }

  #readCached(entry: CacheEntry, channelId: string): VideoList {
    try {
      this.#transport.clean(entry.body);
      return this.#immutableList(models.videos(models.object(entry.body), channelId));
    } catch {
      throw new UtuNotiError("STORAGE_ERROR");
    }
  }

  #immutableList(result: VideoList): VideoList {
    result.items.forEach(Object.freeze);
    Object.freeze(result.items);
    return Object.freeze(result);
  }

  async #videos(channelId: string, options?: OperationOptions, background = false): Promise<VideoResult> {
    const operation = this.#operation(options);
    try {
      const session = await this.#authenticate(operation.signal);
      const context = this.#sessionContext(session, operation);
      const key: CacheKey = [session.identity.environment_id, session.identity.account_id, channelId];
      if (!background) {
        const { entry } = await waitFor(this.#storage.call("snapshot", key), context.signal);
        if (entry && Math.min(entry.soft, entry.hard) > Date.now()) return this.#readCached(entry, channelId);
      }
      await this.#awaitAccount(session.account, context);
      return await this.#videoFlights.run(JSON.stringify(key), context.signal, async (sharedSignal, report) => {
        const scope = deadline(this.#timeoutMs, AbortSignal.any([
          sharedSignal, session.controller.signal, this.#lifetime.signal,
        ]));
        try {
          return await this.#refresh(session, key, scope, background, report);
        } finally {
          scope.dispose();
        }
      }, (error, lastPending) => {
        if (lastPending && isError(error, "TIMEOUT") && !options?.signal?.aborted) return lastPending;
        throw error;
      });
    } finally {
      operation.dispose();
    }
  }

  async #fetchList(
    key: CacheKey, account: Account, context: Deadline, candidate: CacheEntry | undefined, background: boolean,
  ): Promise<{ response: Response; etag?: string }> {
    const limitError = () =>
      new UtuNotiError("LIST_RATE_LIMIT", { status: 403, retry_at: new Date(account.retryAt).toISOString() });
    for (;;) {
      if (account.retryAt > Date.now() && !await this.#waitUntil(account.retryAt, context)) throw limitError();
      let etag: string | undefined;
      const send = () => this.#sendAccount(account, "GET", "/v1/channels/" + key[2] + "/videos",
        context, undefined, () => {
          if (account.retryAt > Date.now()) throw limitError();
          etag = candidate && candidate.hard > Date.now() ? candidate.etag ?? undefined : undefined;
          return etag;
        });
      let response: Response;
      try {
        response = background ? await account.backgroundSlots.run(context.signal, send) : await send();
      } catch (error) {
        if (error instanceof UtuNotiError && error.code === "LIST_RATE_LIMIT" &&
            error.rate_limit_scope === undefined) continue;
        throw error;
      }
      if (response.status === 403) {
        const problem = this.#transport.problem(response);
        if (problem.code === "LIST_RATE_LIMIT" && problem.rate_limit_scope === undefined) {
          account.retryAt = Math.max(account.retryAt, retryTime(problem, 0));
        }
      }
      return { response, etag };
    }
  }

  async #refresh(
    session: Session, key: CacheKey, context: Deadline, background: boolean, report: (pending: RefreshPending) => void,
  ): Promise<VideoResult> {
    const signal = context.signal;
    let before = await waitFor(this.#storage.call("snapshot", key), signal);
    const channelId = key[2];
    if (!background && before.entry && Math.min(before.entry.soft, before.entry.hard) > Date.now()) {
      return this.#readCached(before.entry, channelId);
    }
    let unconditional = false;
    for (let attempt = 0; ; attempt++) {
      let outcome: UtuNotiError | RefreshPending;
      let next: number;
      try {
        const candidate = unconditional ? undefined : before.entry;
        const { response, etag } = await this.#fetchList(key, session.account, context, candidate, background);
        signal.throwIfAborted();
        if (response.status === 200) return await this.#acceptVideos(key, before, response, signal);
        if (response.status === 304) {
          const refreshed = await this.#accept304(key, before, response, etag, signal);
          if (refreshed) return refreshed;
          before = await waitFor(this.#storage.call("snapshot", key), signal);
          if (before.entry && Math.min(before.entry.soft, before.entry.hard) > Date.now()) {
            return this.#readCached(before.entry, channelId);
          }
          if (unconditional || etag === undefined || attempt + 1 >= ATTEMPTS) {
            throw new UtuNotiError("PROTOCOL_ERROR", { status: 304 });
          }
          unconditional = true;
          continue;
        }
        if (response.status === 202) {
          const body = this.#transport.body(response);
          if (body.code !== "LIST_REFRESH_PENDING") throw new UtuNotiError("PROTOCOL_ERROR", { status: 202 });
          next = retryAt(response, body) ?? Date.now() + backoff(attempt);
          outcome = pending(next);
          report(outcome);
        } else {
          const error = this.#transport.problem(response);
          if (response.status === 401) this.#invalidate(session, error);
          if (error.status === 403 && error.code === "LIST_RATE_LIMIT" &&
              error.rate_limit_scope === undefined && error.retry_at === undefined) {
            throw new UtuNotiError(error.code, {
              status: error.status, retry_at: new Date(session.account.retryAt).toISOString(),
            });
          }
          throw error;
        }
      } catch (error) {
        signal.throwIfAborted();
        if (!temporary(error)) throw error;
        outcome = error;
        next = this.#deferThrottled(session.account.pacer, error, attempt);
      }
      if (attempt + 1 >= ATTEMPTS || !await this.#waitUntil(next, context)) {
        if (outcome instanceof UtuNotiError) throw outcome;
        return outcome;
      }
      before = await waitFor(this.#storage.call("snapshot", key), signal);
    }
  }

  async #acceptVideos(key: CacheKey, before: Snapshot, response: Response, signal: AbortSignal): Promise<VideoList> {
    const body = this.#immutableList(this.#decode(response, (value) => models.videos(value, key[2])));
    const hard = models.utcTimestamp(header(response.headers, "utunoti-data-expires-at"));
    if (hard !== undefined && hard <= Date.now()) throw new UtuNotiError("PROTOCOL_ERROR", { status: 200 });
    let entry = null;
    if (hard !== undefined) {
      const { soft, noStore } = cachePolicy(response, hard);
      const etag = header(response.headers, "etag");
      if (!noStore) {
        entry = { body, soft, hard, version: randomUUID(),
          etag: etag && ETAG.test(etag) && !this.#transport.containsKey(etag) ? etag : null };
      }
    }
    await waitFor(this.#storage.call("replace", key, before, entry), signal);
    if (hard !== undefined && hard <= Date.now()) throw new UtuNotiError("PROTOCOL_ERROR", { status: 200 });
    return body;
  }

  async #accept304(
    key: CacheKey, before: Snapshot, response: Response, etag: string | undefined, signal: AbortSignal,
  ): Promise<VideoList | undefined> {
    const previous = before.entry;
    if (etag === undefined || !previous) return;
    const returned = header(response.headers, "etag");
    if (returned !== undefined && returned.replace(/^W\//, "") !== etag.replace(/^W\//, "")) {
      throw new UtuNotiError("PROTOCOL_ERROR", { status: 304 });
    }
    const expiry = header(response.headers, "utunoti-data-expires-at");
    const hard = expiry === undefined ? previous.hard : models.utcTimestamp(expiry);
    if (hard === undefined || Math.min(hard, previous.hard) <= Date.now()) return;
    const { soft, noStore } = cachePolicy(response, hard);
    const refreshed = await waitFor(
      this.#storage.call("revalidate", key, previous, before.revision, soft, hard, noStore), signal,
    );
    if (refreshed && hard > Date.now()) return this.#readCached(previous, key[2]);
  }

  #consumerName(consumerId = "default"): string {
    if (typeof consumerId !== "string" || !/^[A-Za-z0-9._-]{1,64}$/.test(consumerId) ||
        this.#transport.containsKey(consumerId)) throw new UtuNotiError("INVALID_ARGUMENT");
    return consumerId;
  }

  #eventTypes(eventTypes: readonly EventType[] | undefined): EventType[] | undefined {
    if (eventTypes === undefined) return undefined;
    if (!Array.isArray(eventTypes)) throw new UtuNotiError("INVALID_ARGUMENT");
    const selection = [...eventTypes];
    if (selection.some((type) => type !== "video.published" && type !== "video.updated")) {
      throw new UtuNotiError("INVALID_ARGUMENT");
    }
    return [...new Set(selection)];
  }

  #eventCursor(cursor: string): string {
    if (typeof cursor !== "string" || !cursor || this.#transport.containsKey(cursor)) {
      throw new UtuNotiError("INVALID_ARGUMENT");
    }
    return cursor;
  }

  #configureEvents(consumerId: string, selection: readonly EventType[], options: EventConsumerOptions) {
    return this.#call(
      "PUT", "/v1/events/consumer", [200], (body) => models.eventConfiguration(body, consumerId, selection), options,
      { consumer_id: consumerId, event_types: selection },
    );
  }

  /** Sets the active types for a durable consumer before watching or recovering. */
  async configureEventTypes(eventTypes: readonly EventType[], options: EventConsumerOptions = {}): Promise<void> {
    const selection = this.#eventTypes(eventTypes);
    if (selection === undefined) throw new UtuNotiError("INVALID_ARGUMENT");
    await this.#configureEvents(this.#consumerName(options.consumerId), selection, options);
  }

  /** Reads a page without advancing the consumer's recovery checkpoint. */
  async pullEvents(options: PullEventsOptions = {}): Promise<EventPage> {
    const { consumerId, eventTypes, cursor, limit } = options;
    const payload: JsonObject = { consumer_id: this.#consumerName(consumerId) };
    const selection = this.#eventTypes(eventTypes);
    if (selection !== undefined) payload.event_types = selection;
    if (cursor !== undefined) payload.cursor = this.#eventCursor(cursor);
    if (limit !== undefined) {
      if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw new UtuNotiError("INVALID_ARGUMENT");
      payload.limit = limit;
    }
    return this.#call("POST", "/v1/events/pull", [200], models.eventPage, options, payload);
  }

  /** Confirms a complete page after successfully processing its events. */
  async ackEvents(cursor: string, options: EventConsumerOptions = {}): Promise<void> {
    return this.#call("POST", "/v1/events/ack", [200], (body) => {
      if (body.confirmed !== true) throw new TypeError("confirmation");
    }, options, { consumer_id: this.#consumerName(options.consumerId), cursor: this.#eventCursor(cursor) });
  }

  async watch(handler: NotificationHandler, options: WatchOptions = {}): Promise<void> {
    if (typeof handler !== "function") throw new UtuNotiError("INVALID_ARGUMENT");
    const selection = this.#eventTypes(options.eventTypes);
    const consumerId = selection === undefined && options.consumerId === undefined
      ? undefined : this.#consumerName(options.consumerId);
    const operation = this.#operation(options);
    let session: Session;
    try {
      session = await this.#authenticate(operation.signal);
    } finally {
      operation.dispose();
    }
    const signal = AbortSignal.any([this.#lifetime.signal, session.controller.signal,
      ...(options.signal ? [options.signal] : [])]);
    const identity = consumerId === undefined ? session.identity : {
      ...session.identity,
      notification_stream_id: JSON.stringify([session.identity.notification_stream_id, consumerId]),
    };
    return receiveNotifications({
      handler, signal, identity, account: session.account, transport: this.#transport,
      configure: selection === undefined || consumerId === undefined
        ? undefined : () => this.#configureEvents(consumerId, selection, { signal }),
      storage: this.#storage, timeoutMs: this.#timeoutMs, queueEvents: this.#queueEvents, queueBytes: this.#queueBytes,
      listSubscriptions: (inner) => this.listSubscriptions({ signal: inner }),
      refill: (channel, inner) => this.#videos(channel, { signal: inner }, true),
      invalidate: (error) => this.#invalidate(session, error),
    });
  }
}
