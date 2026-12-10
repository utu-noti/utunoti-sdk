import WebSocket, { type RawData } from "ws";
import type { StreamState } from "./database.js";
import { UtuNotiError } from "./errors.js";
import { event, eventSequence, field, object, utcTimestamp } from "./models.js";
import type { EventBoundaries, EventConfiguration, Identity, JsonObject, NotificationEvent, RefreshPending, Subscription, VideoEvent, VideoList } from "./models.js";
import { type Account, backoff, deadline, delay, isError, waitFor } from "./scheduling.js";
import type { Storage } from "./storage.js";
import { networkError, readResponse, type Transport } from "./transport.js";

export type NotificationHandler = (event: VideoEvent, signal: AbortSignal) => void | Promise<void>;

interface WatchOptions {
  handler: NotificationHandler;
  configure?: () => Promise<EventConfiguration>;
  signal: AbortSignal;
  identity: Identity;
  account: Account;
  transport: Transport;
  storage: Storage;
  timeoutMs: number;
  queueEvents: number;
  queueBytes: number;
  listSubscriptions: (signal: AbortSignal) => Promise<readonly Subscription[]>;
  refill: (channelId: string, signal: AbortSignal) => Promise<VideoList | RefreshPending>;
  invalidate: (error: UtuNotiError) => void;
}

const IDLE_MS = 45_000;
const POLICY_ERRORS = new Set([1002, 1003, 1007, 1008]);

class Reconnect extends Error {
  constructor(readonly retryAt?: number) { super("Reconnect"); }
}

interface Frame {
  body: JsonObject;
  bytes: number;
}

class SocketSession {
  #socket: WebSocket;
  #ended = new AbortController();
  #frames: Frame[] = [];
  #bufferBytes = 0;
  #wake?: () => void;
  #idle?: NodeJS.Timeout;
  #removeListeners: () => void;
  opened: Promise<void>;

  constructor(options: WatchOptions, handshakeSignal: AbortSignal, url: URL) {
    const { transport, signal, queueEvents, queueBytes } = options;
    const sent = Date.now();
    const socket = this.#socket = new WebSocket(url, {
      headers: transport.headers(),
      agent: false,
      followRedirects: false,
      rejectUnauthorized: true,
      handshakeTimeout: transport.connectTimeoutMs,
      maxPayload: Math.max(4096, queueBytes + 1),
      perMessageDeflate: false,
    });
    this.opened = new Promise((resolve, reject) => {
      const fail = () => reject(this.#ended.signal.reason);
      this.#ended.signal.addEventListener("abort", fail, { once: true });
      socket.once("open", () => {
        this.#ended.signal.removeEventListener("abort", fail);
        this.#armIdle();
        resolve();
      });
    });
    // A synchronous abort can arrive before the paced opener starts awaiting the socket.
    void this.opened.catch(() => {});
    const cancel = () => this.#fail(signal.reason);
    const cancelHandshake = () => this.#fail(handshakeSignal.reason);
    signal.addEventListener("abort", cancel, { once: true });
    handshakeSignal.addEventListener("abort", cancelHandshake, { once: true });
    this.#removeListeners = () => {
      signal.removeEventListener("abort", cancel);
      handshakeSignal.removeEventListener("abort", cancelHandshake);
    };
    socket.on("ping", () => this.#armIdle());
    socket.on("pong", () => this.#armIdle());
    socket.on("message", (raw: RawData, binary) => {
      this.#armIdle();
      if (binary) {
        this.#fail(new UtuNotiError("PROTOCOL_ERROR"));
        return;
      }
      const data = Array.isArray(raw) ? Buffer.concat(raw) : Buffer.from(raw as Buffer);
      if (this.#frames.length >= queueEvents || this.#bufferBytes + data.length > queueBytes) {
        this.#fail(new Reconnect());
        return;
      }
      try {
        const body = transport.json(data);
        this.#frames.push({ body, bytes: data.length });
        this.#bufferBytes += data.length;
        this.#wake?.();
      } catch {
        this.#fail(new UtuNotiError("PROTOCOL_ERROR"));
      }
    });
    const refuse = (error: unknown) => {
      this.#fail(error);
      if (error instanceof UtuNotiError && error.status === 401) options.invalidate(error);
    };
    socket.once("unexpected-response", (_request, response) => {
      // Handle the failed upgrade here to capture the problem without following Location.
      void readResponse(response, sent, handshakeSignal).then(
        (reply) => refuse(transport.problem(reply)),
        refuse,
      );
    });
    socket.on("error", (error: NodeJS.ErrnoException) => {
      const code = error.code;
      if (code === "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH") this.#fail(new Reconnect());
      else if (code?.startsWith("WS_ERR_")) this.#fail(new UtuNotiError("PROTOCOL_ERROR"));
      else this.#fail(networkError(error));
    });
    socket.once("close", (code, reason) => {
      if (code === 1008 && reason.toString() === "API key is no longer authorized") {
        refuse(new UtuNotiError("INVALID_API_KEY", { status: 401 }));
      } else if (POLICY_ERRORS.has(code)) {
        this.#fail(new UtuNotiError("PROTOCOL_ERROR"));
      } else {
        this.#fail(new Reconnect(), true);
      }
    });
    if (signal.aborted) cancel();
    else if (handshakeSignal.aborted) cancelHandshake();
  }

  get ended(): AbortSignal { return this.#ended.signal; }

  #armIdle(): void {
    clearTimeout(this.#idle);
    this.#idle = setTimeout(() => this.#fail(new Reconnect()), IDLE_MS);
  }

  #fail(error: unknown, preserveBuffer = false): void {
    if (this.#ended.signal.aborted) return;
    clearTimeout(this.#idle);
    this.#removeListeners();
    if (!preserveBuffer) {
      this.#frames.length = 0;
      this.#bufferBytes = 0;
    }
    this.#ended.abort(error);
    this.#wake?.();
    if (this.#socket.readyState !== WebSocket.CLOSED) this.#socket.terminate();
  }

  close(): void { this.#fail(new Reconnect()); }

  async next(signal: AbortSignal): Promise<JsonObject> {
    for (;;) {
      signal.throwIfAborted();
      const frame = this.#frames.shift();
      if (frame) {
        this.#bufferBytes -= frame.bytes;
        return frame.body;
      }
      this.#ended.signal.throwIfAborted();
      try {
        await waitFor(new Promise<void>((resolve) => { this.#wake = resolve; }), signal);
      } finally {
        this.#wake = undefined;
      }
    }
  }

  send(body: JsonObject, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    this.#ended.signal.throwIfAborted();
    if (this.#socket.readyState !== WebSocket.OPEN) return Promise.reject(new Reconnect());
    const open = AbortSignal.any([signal, this.#ended.signal]);
    return waitFor(new Promise((resolve, reject) => {
      this.#socket.send(JSON.stringify(body), (error) => {
        if (error) reject(new Reconnect());
        else resolve();
      });
    }), open);
  }
}

async function openSocket(options: WatchOptions): Promise<SocketSession> {
  const { account, transport, signal } = options;
  const url = transport.url("/v1/ws");
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  const scope = deadline(options.timeoutMs, signal);
  let socket: SocketSession | undefined;
  try {
    socket = await account.pacer.run(transport.interval, scope.signal, scope.expires, () => new SocketSession(options, scope.signal, url));
    await socket.opened;
    return socket;
  } catch (error) {
    socket?.close();
    throw error;
  } finally {
    scope.dispose();
  }
}

function readyCursor(body: JsonObject, expected: string | null): string {
  try {
    if (body.type !== "ready") throw new TypeError("type");
    const cursor = field(body, "cursor");
    if (expected !== null && cursor !== expected) throw new TypeError("cursor");
    return cursor;
  } catch {
    throw new UtuNotiError("PROTOCOL_ERROR");
  }
}

function eventFrame(body: JsonObject, enabledAfter: EventBoundaries | undefined):
  { cursor: string; notification: NotificationEvent; deliver: boolean } {
  try {
    if (body.type !== "event") throw new TypeError("type");
    const notification = event(object(body.event));
    let deliver = true;
    if (enabledAfter !== undefined && notification.type !== "channel.list_changed") {
      const sequence = eventSequence(body.sequence);
      const boundary = enabledAfter.get(notification.type);
      deliver = boundary !== undefined && sequence > boundary;
    }
    return { cursor: field(body, "cursor"), notification, deliver };
  } catch {
    throw new UtuNotiError("PROTOCOL_ERROR");
  }
}

interface RebuildProgress {
  anchor?: string;
  channels?: readonly Subscription[];
  completed: Set<string>;
}

function resetRebuild(progress: RebuildProgress, anchor?: string): void {
  progress.anchor = anchor;
  progress.channels = undefined;
  progress.completed.clear();
}

async function retryMinute<T>(signal: AbortSignal, fetch: () => Promise<T>): Promise<T> {
  for (;;) {
    signal.throwIfAborted();
    try {
      return await fetch();
    } catch (error) {
      const retry = error instanceof UtuNotiError && error.rate_limit_scope === "account_minute"
        ? utcTimestamp(error.retry_at) : undefined;
      if (retry === undefined) throw error;
      await delay(retry - Date.now(), signal);
    }
  }
}

async function rebuild(
  options: WatchOptions, anchor: string, connectionSignal: AbortSignal, progress: RebuildProgress,
): Promise<void> {
  const group = new AbortController();
  const signal = AbortSignal.any([connectionSignal, group.signal]);
  if (progress.anchor !== anchor) {
    resetRebuild(progress, anchor);
    await delay(Math.random() * 5000, signal);
  }
  progress.channels ??= await retryMinute(signal, () => options.listSubscriptions(signal));
  const refills = progress.channels.filter(({ channel_id }) => !progress.completed.has(channel_id)).map(async ({ channel_id }) => {
    const result = await retryMinute(signal, () => options.refill(channel_id, signal));
    if ("code" in result) throw new Reconnect(utcTimestamp(result.retry_at));
    progress.completed.add(channel_id);
  });
  try {
    await Promise.all(refills);
    signal.throwIfAborted();
    await options.storage.call("setStream", options.identity, { cursor: anchor, rebuilding: false, anchor: null });
    resetRebuild(progress);
  } finally {
    group.abort();
    await Promise.allSettled(refills);
  }
}

async function connected(
  options: WatchOptions, socket: SocketSession, enabledAfter: EventBoundaries | undefined, progress: RebuildProgress,
): Promise<void> {
  const { storage, identity, signal } = options;
  const state = await storage.call("stream", identity);
  const cursor = state.rebuilding ? state.anchor : state.cursor;
  await socket.send({ type: "resume", cursor }, signal);
  const hello = deadline(10_000, signal);
  let frame: JsonObject;
  try {
    frame = await socket.next(hello.signal);
  } finally {
    hello.dispose();
  }
  if (frame.type === "resume_unavailable") {
    resetRebuild(progress);
    await storage.call("setStream", identity, { cursor: null, rebuilding: true, anchor: null });
    throw new Reconnect();
  }
  const ready = readyCursor(frame, cursor);
  const nextState: StreamState = state.rebuilding
    ? { cursor: null, rebuilding: true, anchor: ready }
    : { cursor: ready, rebuilding: false, anchor: null };
  await storage.call("setStream", identity, nextState);
  if (state.rebuilding) await rebuild(options, ready, AbortSignal.any([signal, socket.ended]), progress);

  for (;;) {
    const { cursor, notification, deliver } = eventFrame(await socket.next(signal), enabledAfter);
    const duplicate = await storage.call("seen", identity, notification.event_id);
    signal.throwIfAborted();
    let change = null;
    if (!duplicate) {
      if (notification.type === "channel.list_changed") change = notification.channel_id;
      else if (deliver) {
        try {
          await waitFor(Promise.resolve().then(() => {
            signal.throwIfAborted();
            return options.handler(notification, signal);
          }), signal);
        } catch {
          signal.throwIfAborted();
          throw new UtuNotiError("HANDLER_ERROR");
        }
      }
    }
    signal.throwIfAborted();
    if (socket.ended.reason instanceof UtuNotiError && socket.ended.reason.status === 401) {
      throw socket.ended.reason;
    }
    await storage.call("completeEvent", identity, cursor, notification.event_id, change);
    await socket.send({ type: "ack", cursor }, signal);
  }
}

function retryable(error: unknown): error is UtuNotiError {
  return error instanceof UtuNotiError && (
    isError(error, "NETWORK_ERROR", "TIMEOUT", "SERVICE_UNAVAILABLE", "LIST_RATE_LIMIT", "WS_CONNECTION_LIMIT") ||
    error.status === 429 || (error.status === 503 && !!error.retry_at)
  );
}

export async function receiveNotifications(options: WatchOptions): Promise<void> {
  const { signal, storage, identity } = options;
  signal.throwIfAborted();
  await storage.call("lockStream", identity);
  try {
    const selection = await options.configure?.();
    if (selection !== undefined) {
      const state = await storage.call("stream", identity);
      signal.throwIfAborted();
      if (state.cursor === null && !state.rebuilding) {
        await storage.call("setStream", identity, { cursor: selection.resumeCursor, rebuilding: false, anchor: null });
      }
    }
    let attempt = 0;
    const progress: RebuildProgress = { completed: new Set() };
    while (!signal.aborted) {
      let socket: SocketSession | undefined;
      let retryAt: number | undefined;
      const started = performance.now();
      try {
        socket = await openSocket(options);
        await connected(options, socket, selection?.enabledAfter, progress);
      } catch (error) {
        signal.throwIfAborted();
        if (error instanceof UtuNotiError && error.status === 401) options.invalidate(error);
        if (error instanceof Reconnect) retryAt = error.retryAt;
        else if (retryable(error)) {
          retryAt = utcTimestamp(error.retry_at);
          if (error.status === 429 && retryAt !== undefined) {
            options.account.pacer.defer(performance.now() + Math.max(0, retryAt - Date.now()));
          }
        } else throw error;
      } finally {
        socket?.close();
      }
      if (performance.now() - started >= IDLE_MS) attempt = 0;
      await delay(retryAt === undefined ? backoff(attempt) : retryAt - Date.now(), signal);
      attempt++;
    }
    signal.throwIfAborted();
  } finally {
    try {
      await storage.call("unlockStream", identity);
    } catch (error) {
      if (!isError(error, "CLIENT_CLOSED")) throw error;
    }
  }
}
