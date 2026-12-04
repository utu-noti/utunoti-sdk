from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
from typing import TypeVar
from uuid import uuid4

from .errors import UtuNotiError
from .models import Identity


T = TypeVar("T")
CacheKey = tuple[str, str, str]


@dataclass(frozen=True)
class CacheEntry:
    body: str
    etag: str | None
    soft: float
    hard: float
    version: str


@dataclass(frozen=True)
class Snapshot:
    entry: CacheEntry | None
    revision: str | None


@dataclass(frozen=True)
class StreamState:
    cursor: str | None
    rebuilding: bool
    anchor: str | None

    @property
    def resume_cursor(self) -> str | None:
        return self.anchor if self.rebuilding else self.cursor


class Store:
    def __init__(self, directory: Path, clock: Callable[[], float], capacity: int):
        self.directory = directory
        self.clock = clock
        self.capacity = capacity
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="utunoti-sqlite")
        self.connection: sqlite3.Connection | None = None

    async def call(self, fn: Callable[..., T], *args: object) -> T:
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(self.executor, fn, *args)
        except (sqlite3.Error, OSError, UnicodeError):
            raise UtuNotiError("STORAGE_ERROR") from None

    def db(self) -> sqlite3.Connection:
        if self.connection is not None:
            return self.connection
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = self.directory / "state.sqlite3"
        os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
        db = sqlite3.connect(path, timeout=5, isolation_level="IMMEDIATE")
        try:
            db.execute("PRAGMA journal_mode = WAL")
            db.execute("PRAGMA secure_delete = ON")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS video_cache (
                    environment_id TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    body TEXT,
                    etag TEXT,
                    soft REAL,
                    hard REAL,
                    version TEXT,
                    revision TEXT NOT NULL,
                    accessed REAL NOT NULL,
                    PRIMARY KEY (environment_id, account_id, channel_id)
                );
                CREATE INDEX IF NOT EXISTS video_expiry ON video_cache(hard);
                CREATE TABLE IF NOT EXISTS notification_stream (
                    environment_id TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL,
                    cursor TEXT,
                    rebuilding INTEGER NOT NULL DEFAULT 0,
                    anchor TEXT,
                    PRIMARY KEY (environment_id, account_id, stream_id)
                );
                CREATE TABLE IF NOT EXISTS seen_event (
                    environment_id TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    PRIMARY KEY (environment_id, account_id, stream_id, event_id)
                );
            """)
            with db:
                self.expire(db, self.clock())
        except BaseException:
            db.close()
            raise
        self.connection = db
        return db

    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    async def aclose(self) -> None:
        try:
            await self.call(self.close)
        finally:
            self.executor.shutdown(wait=False)

    @staticmethod
    def expire(db: sqlite3.Connection, now: float) -> None:
        db.execute("DELETE FROM video_cache WHERE hard <= ?", (now,))

    def trim(self, db: sqlite3.Connection) -> None:
        db.execute("""
            DELETE FROM video_cache WHERE rowid IN (
                SELECT rowid FROM video_cache ORDER BY accessed DESC, rowid DESC LIMIT -1 OFFSET ?
            )
        """, (self.capacity,))

    def snapshot(self, key: CacheKey) -> Snapshot:
        db = self.db()
        now = self.clock()
        with db:
            self.expire(db, now)
            row = db.execute("""
                SELECT body, etag, soft, hard, version, revision FROM video_cache
                WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
            """, key).fetchone()
            if row is None:
                return Snapshot(None, None)
            db.execute("""
                UPDATE video_cache SET accessed = ?
                WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
            """, (now, *key))
        return Snapshot(CacheEntry(*row[:5]) if row[0] is not None else None, row[5])

    def replace(
        self, key: CacheKey, before: Snapshot, entry: CacheEntry | None,
    ) -> None:
        db = self.db()
        now = self.clock()
        with db:
            self.expire(db, now)
            current = db.execute("""
                SELECT version, revision FROM video_cache
                WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
            """, key).fetchone()
            version = before.entry.version if before.entry else None
            if current is not None and current[0] is not None and current[0] != version:
                return
            if entry is None or entry.hard <= now:
                db.execute("""
                    DELETE FROM video_cache WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
                """, key)
                return
            revision = current[1] if current is not None else uuid4().hex
            invalidated = current is not None and revision != before.revision
            db.execute("""
                INSERT INTO video_cache VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (environment_id, account_id, channel_id) DO UPDATE SET
                    body=excluded.body, etag=excluded.etag, soft=excluded.soft,
                    hard=excluded.hard, version=excluded.version, accessed=excluded.accessed
            """, (*key, entry.body, entry.etag, 0 if invalidated else entry.soft, entry.hard,
                  entry.version, revision, now))
            self.trim(db)

    def revalidate(
        self, key: CacheKey, before: Snapshot, soft: float, hard: float, discard: bool,
    ) -> bool:
        db = self.db()
        now = self.clock()
        assert before.entry is not None
        with db:
            self.expire(db, now)
            # An in-flight response may only renew the body actually sent for validation.
            if hard <= now:
                return False
            if discard:
                changed = db.execute("""
                    DELETE FROM video_cache WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
                    AND version = ? AND body IS NOT NULL AND hard > ?
                """, (*key, before.entry.version, now)).rowcount
            else:
                changed = db.execute("""
                    UPDATE video_cache SET soft = CASE WHEN revision = ? THEN ? ELSE 0 END,
                        hard = ?, accessed = ?
                    WHERE (environment_id, account_id, channel_id) = (?, ?, ?)
                    AND version = ? AND body IS NOT NULL AND hard > ?
                """, (before.revision, soft, hard, now, *key, before.entry.version, now)).rowcount
        return changed == 1

    def stream_state(self, identity: Identity) -> StreamState:
        row = self.db().execute("""
            SELECT cursor, rebuilding, anchor FROM notification_stream
            WHERE (environment_id, account_id, stream_id) = (?, ?, ?)
        """, identity.stream).fetchone()
        return StreamState(row[0], bool(row[1]), row[2]) if row else StreamState(None, False, None)

    def set_stream(self, identity: Identity, state: StreamState) -> None:
        db = self.db()
        with db:
            self.write_stream(db, identity, state)

    @staticmethod
    def write_stream(db: sqlite3.Connection, identity: Identity, state: StreamState) -> None:
        db.execute("""
            INSERT INTO notification_stream VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (environment_id, account_id, stream_id) DO UPDATE SET
                cursor=excluded.cursor, rebuilding=excluded.rebuilding, anchor=excluded.anchor
        """, (*identity.stream, state.cursor, state.rebuilding, state.anchor))

    def seen(self, identity: Identity, event_id: str) -> bool:
        return self.db().execute("""
            SELECT 1 FROM seen_event
            WHERE (environment_id, account_id, stream_id, event_id) = (?, ?, ?, ?)
        """, (*identity.stream, event_id)).fetchone() is not None

    def complete_event(
        self, identity: Identity, cursor: str, event_id: str, invalidate_channel: str | None,
    ) -> None:
        db = self.db()
        with db:
            if invalidate_channel is not None:
                self.invalidate(db, (*identity.account, invalidate_channel))
            db.execute("INSERT OR IGNORE INTO seen_event VALUES (?, ?, ?, ?)", (*identity.stream, event_id))
            self.write_stream(db, identity, StreamState(cursor, False, None))

    def invalidate(self, db: sqlite3.Connection, key: CacheKey) -> None:
        now = self.clock()
        self.expire(db, now)
        # A placeholder retains the notice even when the first GET is already in flight.
        db.execute("""
            INSERT INTO video_cache (environment_id, account_id, channel_id, soft, revision, accessed)
            VALUES (?, ?, ?, 0, ?, ?)
            ON CONFLICT (environment_id, account_id, channel_id) DO UPDATE SET
                soft=0, revision=excluded.revision, accessed=excluded.accessed
        """, (*key, uuid4().hex, now))
        self.trim(db)
