import { createHash, randomUUID } from "node:crypto";
import { closeSync, mkdirSync, openSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { UtuNotiError } from "./errors.js";
import type { Identity, VideoList } from "./models.js";

export type AccountKey = [environment: string, account: string];
export type CacheKey = [...AccountKey, channel: string];

export function accountKey(identity: Identity): AccountKey {
  return [identity.environment_id, identity.account_id];
}

export interface CacheEntry {
  body: VideoList;
  etag: string | null;
  soft: number;
  hard: number;
  version: string;
}

export interface Snapshot {
  entry?: CacheEntry;
  revision?: string;
}

export interface StreamState {
  cursor: string | null;
  rebuilding: boolean;
  anchor: string | null;
}

type CacheRow = {
  body: string; etag: string | null; soft: number; hard: number; version: string;
};

const NOTICE_RETENTION_MS = 25 * 24 * 60 * 60 * 1000;

export function streamKey(identity: Identity): [...AccountKey, string] {
  return [...accountKey(identity), identity.notification_stream_id];
}

export class StateDatabase {
  #db: DatabaseSync;
  #locks = new Map<string, DatabaseSync>();

  constructor(private directory: string, private capacity: number) {
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    const path = join(directory, "node-state.sqlite3");
    closeSync(openSync(path, "a", 0o600));
    this.#db = new DatabaseSync(path);
    this.#db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA secure_delete = ON;");
    this.#db.exec(
      "CREATE TABLE IF NOT EXISTS video_cache (" +
      "environment TEXT NOT NULL, account TEXT NOT NULL, channel TEXT NOT NULL, " +
      "body TEXT NOT NULL, etag TEXT, soft REAL NOT NULL, hard REAL NOT NULL, version TEXT NOT NULL, " +
      "accessed REAL NOT NULL, PRIMARY KEY (environment, account, channel));" +
      "CREATE INDEX IF NOT EXISTS by_expiry ON video_cache(hard);" +
      "CREATE TABLE IF NOT EXISTS list_changes (" +
      "environment TEXT NOT NULL, account TEXT NOT NULL, channel TEXT NOT NULL, " +
      "revision TEXT NOT NULL, observed REAL NOT NULL, PRIMARY KEY (environment, account, channel));" +
      "CREATE INDEX IF NOT EXISTS by_observed ON list_changes(observed);" +
      "CREATE TABLE IF NOT EXISTS streams (" +
      "environment TEXT NOT NULL, account TEXT NOT NULL, stream TEXT NOT NULL, " +
      "cursor TEXT, rebuilding INTEGER NOT NULL, anchor TEXT, PRIMARY KEY (environment, account, stream));" +
      "CREATE TABLE IF NOT EXISTS seen (" +
      "environment TEXT NOT NULL, account TEXT NOT NULL, stream TEXT NOT NULL, event TEXT NOT NULL, " +
      "PRIMARY KEY (environment, account, stream, event));",
    );
    this.#expire();
  }

  close(): void {
    for (const lock of this.#locks.values()) lock.close();
    this.#locks.clear();
    this.#db.close();
  }

  #transaction<T>(work: () => T): T {
    this.#db.exec("BEGIN IMMEDIATE");
    try {
      const result = work();
      this.#db.exec("COMMIT");
      return result;
    } catch (error) {
      this.#db.exec("ROLLBACK");
      throw error;
    }
  }

  #expire(): void {
    const now = Date.now();
    this.#db.prepare("DELETE FROM video_cache WHERE hard <= ?").run(now);
    // Keep each invalidation longer than the longest supported in-flight request.
    this.#db.prepare("DELETE FROM list_changes WHERE observed <= ?").run(now - NOTICE_RETENTION_MS);
  }

  #trim(): void {
    this.#db.prepare(
      "DELETE FROM video_cache WHERE rowid IN (SELECT rowid FROM video_cache " +
      "ORDER BY accessed DESC, rowid DESC LIMIT -1 OFFSET ?)",
    ).run(this.capacity);
  }

  #current(key: CacheKey): CacheRow | undefined {
    return this.#db.prepare(
      "SELECT body, etag, soft, hard, version FROM video_cache " +
      "WHERE environment = ? AND account = ? AND channel = ?",
    ).get(...key) as CacheRow | undefined;
  }

  #revision(key: CacheKey): string | undefined {
    const row = this.#db.prepare(
      "SELECT revision FROM list_changes WHERE environment = ? AND account = ? AND channel = ?",
    ).get(...key);
    return row?.revision as string | undefined;
  }

  snapshot(key: CacheKey): Snapshot {
    return this.#transaction(() => {
      this.#expire();
      const row = this.#current(key);
      const revision = this.#revision(key);
      if (!row) return { revision };
      this.#db.prepare("UPDATE video_cache SET accessed = ? WHERE environment = ? AND account = ? AND channel = ?")
        .run(Date.now(), ...key);
      const entry = { body: JSON.parse(row.body) as VideoList, etag: row.etag, soft: row.soft,
        hard: row.hard, version: row.version };
      return { entry, revision };
    });
  }

  replace(key: CacheKey, before: Snapshot, entry: CacheEntry | null): void {
    this.#transaction(() => {
      this.#expire();
      const current = this.#current(key);
      if (current && current.version !== before.entry?.version) return;
      if (!entry || entry.hard <= Date.now()) {
        this.#db.prepare(
          "DELETE FROM video_cache WHERE environment = ? AND account = ? AND channel = ?",
        ).run(...key);
        return;
      }
      const soft = this.#revision(key) === before.revision ? entry.soft : 0;
      this.#db.prepare(
        "INSERT INTO video_cache (environment, account, channel, body, etag, soft, hard, version, accessed) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT (environment, account, channel) DO UPDATE SET " +
        "body = excluded.body, etag = excluded.etag, soft = excluded.soft, hard = excluded.hard, " +
        "version = excluded.version, accessed = excluded.accessed",
      ).run(...key, JSON.stringify(entry.body), entry.etag, soft, entry.hard, entry.version, Date.now());
      this.#trim();
    });
  }

  revalidate(key: CacheKey, previous: CacheEntry, revision: string | undefined,
    soft: number, hard: number, discard: boolean): boolean {
    return this.#transaction(() => {
      this.#expire();
      const now = Date.now();
      if (hard <= now) return false;
      const where = " WHERE environment = ? AND account = ? AND channel = ? AND version = ? AND hard > ?";
      if (discard) {
        const changes = this.#db.prepare(
          "DELETE FROM video_cache" + where,
        ).run(...key, previous.version, now).changes;
        return changes === 1;
      }
      const refreshedSoft = this.#revision(key) === revision ? soft : 0;
      const changes = this.#db.prepare(
        "UPDATE video_cache SET soft = ?, hard = ?, accessed = ?" + where,
      ).run(refreshedSoft, hard, now, ...key, previous.version, now).changes;
      return changes === 1;
    });
  }

  lockStream(identity: Identity): void {
    const key = createHash("sha256").update(JSON.stringify(streamKey(identity))).digest("hex");
    if (this.#locks.has(key)) throw new UtuNotiError("STREAM_BUSY");
    const path = join(this.directory, "node-stream-" + key + ".sqlite3");
    closeSync(openSync(path, "a", 0o600));
    const lock = new DatabaseSync(path);
    try {
      // A dedicated database holds an OS-backed lock without blocking cache or cursor writes.
      lock.exec("BEGIN IMMEDIATE");
      this.#locks.set(key, lock);
    } catch (error) {
      lock.close();
      if ((error as { errcode?: number }).errcode === 5) throw new UtuNotiError("STREAM_BUSY");
      throw error;
    }
  }

  unlockStream(identity: Identity): void {
    const key = createHash("sha256").update(JSON.stringify(streamKey(identity))).digest("hex");
    this.#locks.get(key)?.close();
    this.#locks.delete(key);
  }

  stream(identity: Identity): StreamState {
    const row = this.#db.prepare(
      "SELECT cursor, rebuilding, anchor FROM streams WHERE environment = ? AND account = ? AND stream = ?",
    ).get(...streamKey(identity)) as { cursor: string | null; rebuilding: number; anchor: string | null } | undefined;
    return row ? { ...row, rebuilding: row.rebuilding === 1 } : { cursor: null, rebuilding: false, anchor: null };
  }

  setStream(identity: Identity, state: StreamState): void {
    this.#db.prepare(
      "INSERT INTO streams VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (environment, account, stream) " +
      "DO UPDATE SET cursor = excluded.cursor, rebuilding = excluded.rebuilding, anchor = excluded.anchor",
    ).run(...streamKey(identity), state.cursor, Number(state.rebuilding), state.anchor);
  }

  seen(identity: Identity, eventId: string): boolean {
    return this.#db.prepare(
      "SELECT 1 FROM seen WHERE environment = ? AND account = ? AND stream = ? AND event = ?",
    ).get(...streamKey(identity), eventId) !== undefined;
  }

  completeEvent(identity: Identity, cursor: string, eventId: string, change: string | null): void {
    this.#transaction(() => {
      if (change) {
        this.#expire();
        const key = [...accountKey(identity), change];
        this.#db.prepare(
          "INSERT INTO list_changes VALUES (?, ?, ?, ?, ?) " +
          "ON CONFLICT (environment, account, channel) DO UPDATE SET " +
          "revision = excluded.revision, observed = excluded.observed",
        ).run(...key, randomUUID(), Date.now());
        this.#db.prepare("UPDATE video_cache SET soft = 0 WHERE environment = ? AND account = ? AND channel = ?")
          .run(...key);
      }
      this.#db.prepare("INSERT OR IGNORE INTO seen VALUES (?, ?, ?, ?)").run(...streamKey(identity), eventId);
      this.setStream(identity, { cursor, rebuilding: false, anchor: null });
    });
  }
}
