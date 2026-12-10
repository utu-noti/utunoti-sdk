import { setTimeout as sleep } from "node:timers/promises";
import { UtuNotiError } from "./errors.js";

const MAX_TIMER_MS = 2_147_483_647;

export function isError(error: unknown, ...codes: string[]): boolean {
  return error instanceof UtuNotiError && codes.includes(error.code);
}

export async function delay(ms: number, signal: AbortSignal): Promise<void> {
  const until = performance.now() + Math.max(0, ms);
  while (true) {
    signal.throwIfAborted();
    const wait = until - performance.now();
    if (wait <= 0) return;
    try {
      await sleep(Math.min(MAX_TIMER_MS, Math.ceil(wait)), undefined, { signal });
    } catch {
      signal.throwIfAborted();
      throw new UtuNotiError("NETWORK_ERROR");
    }
  }
}

export function deadline(timeoutMs: number, parent: AbortSignal) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new UtuNotiError("TIMEOUT")), timeoutMs);
  return {
    signal: AbortSignal.any([parent, controller.signal]),
    expires: performance.now() + timeoutMs,
    dispose: () => clearTimeout(timer),
  };
}

/** Abort one wait while keeping the underlying promise observed. */
export function waitFor<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    promise.then(
      (result) => {
        signal.removeEventListener("abort", abort);
        if (signal.aborted) reject(signal.reason);
        else resolve(result);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", abort);
        reject(signal.aborted ? signal.reason : error);
      },
    );
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
}

class Slots {
  #available: number;
  #waiters: (() => void)[] = [];

  constructor(limit: number) {
    this.#available = limit;
  }

  async run<T>(signal: AbortSignal, work: () => Promise<T>): Promise<T> {
    signal.throwIfAborted();
    if (this.#available > 0) {
      this.#available--;
    } else {
      await new Promise<void>((resolve, reject) => {
        const abort = () => {
          this.#waiters = this.#waiters.filter((waiter) => waiter !== ready);
          reject(signal.reason);
        };
        const ready = () => {
          signal.removeEventListener("abort", abort);
          resolve();
        };
        this.#waiters.push(ready);
        signal.addEventListener("abort", abort, { once: true });
      });
    }
    try {
      signal.throwIfAborted();
      return await work();
    } finally {
      const next = this.#waiters.shift();
      if (next) next();
      else this.#available++;
    }
  }
}

interface Job {
  signal: AbortSignal;
  interval: number;
  expires: number;
  reject: (reason: unknown) => void;
  abort: () => void;
  send: () => void;
}

/** A single queue spaces request starts even when the event loop wakes up late. */
export class Pacer {
  #clients = new Map<symbol, number>();
  #queue: Job[] = [];
  #last = -Infinity;
  #nextAt = 0;
  #timer?: NodeJS.Timeout;

  attach(id: symbol, interval: number): void {
    if (this.#clients.get(id) === interval) return;
    this.#clients.set(id, interval);
    this.#pump();
  }

  detach(id: symbol): void {
    this.#clients.delete(id);
    this.#pump();
  }

  inherit(other: Pacer): void {
    this.#last = Math.max(this.#last, other.#last);
    this.defer(other.#nextAt);
  }

  defer(until: number): void {
    this.#nextAt = Math.max(this.#nextAt, until);
    this.#pump();
  }

  run<T>(
    interval: number, signal: AbortSignal, expires: number, send: () => T | PromiseLike<T>,
  ): Promise<T> {
    signal.throwIfAborted();
    return new Promise((resolve, reject) => {
      const job: Job = {
        signal,
        interval,
        expires,
        reject,
        abort: () => {
          this.#queue = this.#queue.filter((candidate) => candidate !== job);
          reject(signal.reason);
          this.#pump();
        },
        send: () => {
          try {
            resolve(send());
          } catch (error) {
            reject(error);
          }
        },
      };
      this.#queue.push(job);
      signal.addEventListener("abort", job.abort, { once: true });
      this.#pump();
    });
  }

  #pump(): void {
    clearTimeout(this.#timer);
    for (let job = this.#queue[0]; job; job = this.#queue[0]) {
      const now = performance.now();
      if (job.signal.aborted || now >= job.expires) {
        this.#queue.shift();
        job.signal.removeEventListener("abort", job.abort);
        job.reject(job.signal.aborted ? job.signal.reason : new UtuNotiError("TIMEOUT"));
        continue;
      }
      let interval = job.interval;
      for (const rate of this.#clients.values()) interval = Math.max(interval, rate);
      const wait = Math.min(job.expires, Math.max(this.#nextAt, this.#last + interval)) - now;
      if (wait > 0) {
        this.#timer = setTimeout(() => this.#pump(), Math.min(MAX_TIMER_MS, Math.ceil(wait)));
        return;
      }
      this.#queue.shift();
      job.signal.removeEventListener("abort", job.abort);
      this.#last = now;
      this.#nextAt = now + interval;
      job.send();
    }
  }
}

export class Flights<K, T, P = never> {
  #flights = new Map<K, { promise: Promise<T>; controller: AbortController; waiters: number; partial?: P }>();

  async run(
    key: K, signal: AbortSignal, start: (signal: AbortSignal, report: (partial: P) => void) => Promise<T>,
    recover?: (error: unknown, partial: P | undefined) => T,
  ): Promise<T> {
    signal.throwIfAborted();
    let flight = this.#flights.get(key);
    if (!flight) {
      const controller = new AbortController();
      const record = {
        controller, waiters: 0, partial: undefined as P | undefined,
        promise: Promise.resolve().then(() => start(controller.signal, (partial) => { record.partial = partial; })),
      };
      flight = record;
      this.#flights.set(key, flight);
      void flight.promise.then(
        () => this.#forget(key, record),
        () => this.#forget(key, record),
      );
    }
    flight.waiters++;
    try {
      return await waitFor(flight.promise, signal);
    } catch (error) {
      if (recover) return recover(error, flight.partial);
      throw error;
    } finally {
      if (--flight.waiters === 0) {
        this.#forget(key, flight);
        flight.controller.abort();
      }
    }
  }

  #forget(key: K, current: { controller: AbortController }): void {
    if (this.#flights.get(key) === current) this.#flights.delete(key);
  }
}

export interface Account {
  key: string;
  pacer: Pacer;
  backgroundSlots: Slots;
  retryAt: number;
}

const accounts = new Map<string, WeakRef<Account>>();
const origins = new Map<string, WeakRef<Pacer>>();
const verifiedCredentials = new Map<string, WeakRef<Account>>();

// Retain only the retry information when all clients for an account close.
const MAX_MINUTE_NOTICES = 1024;
const minuteNotices = new Map<string, { until: number; retryAt: number }>();

export function minuteNotice(account: Account) {
  const notice = minuteNotices.get(account.key);
  if (notice && notice.until > performance.now()) return notice;
  if (notice) minuteNotices.delete(account.key);
  return undefined;
}

export function rememberMinute(account: Account, retryAt: number): void {
  const wait = retryAt - Date.now();
  if (wait <= 0) return;
  const until = performance.now() + wait;
  const previous = minuteNotice(account);
  if (previous && previous.until >= until) return;
  minuteNotices.delete(account.key);
  minuteNotices.set(account.key, { until, retryAt });
  if (minuteNotices.size > MAX_MINUTE_NOTICES) {
    const oldest = minuteNotices.keys().next();
    if (!oldest.done) minuteNotices.delete(oldest.value);
  }
}

export function verifiedAccount(credential: string | undefined): Account | undefined {
  return credential === undefined ? undefined : verifiedCredentials.get(credential)?.deref();
}

export function rememberAccount(credential: string, account: Account): void {
  if (verifiedCredentials.size >= 64) prune(verifiedCredentials);
  verifiedCredentials.set(credential, new WeakRef(account));
}

function prune<T extends object>(registry: Map<string, WeakRef<T>>): void {
  for (const [name, ref] of registry) {
    if (!ref.deref()) registry.delete(name);
  }
}

function shared<T extends object>(registry: Map<string, WeakRef<T>>, key: string, create: () => T): T {
  const existing = registry.get(key)?.deref();
  if (existing) return existing;
  if (registry.size >= 64) prune(registry);
  const value = create();
  registry.set(key, new WeakRef(value));
  return value;
}

export function accountFor(key: string): Account {
  return shared(accounts, key, () => ({ key, pacer: new Pacer(), backgroundSlots: new Slots(2), retryAt: 0 }));
}

export function originPacer(origin: string): Pacer {
  return shared(origins, origin, () => new Pacer());
}

export function backoff(attempt: number): number {
  return 50 + Math.random() * Math.min(29_950, 450 * 2 ** Math.min(attempt, 7));
}
