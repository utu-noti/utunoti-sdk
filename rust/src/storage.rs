use std::fs::{DirBuilder, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use fs2::FileExt;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::models::{Event, EventKind, Identity, VideoList};

#[derive(Clone)]
pub(crate) struct Store(Arc<Database>);

struct Database {
    directory: PathBuf,
    entries: usize,
    connection: Mutex<Option<Connection>>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct CacheKey {
    environment: String,
    account: String,
    channel: String,
}

impl CacheKey {
    pub(crate) fn new(identity: &Identity, channel: &str) -> Self {
        Self {
            environment: identity.environment_id.clone(),
            account: identity.account_id.clone(),
            channel: channel.into(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct CacheEntry {
    pub(crate) videos: VideoList,
    pub(crate) etag: Option<String>,
    pub(crate) soft: i64,
    pub(crate) hard: i64,
    pub(crate) version: String,
}

#[derive(Clone)]
pub(crate) struct Snapshot {
    pub(crate) entry: Option<CacheEntry>,
    epoch: i64,
}

#[derive(Default)]
pub(crate) struct StreamState {
    pub(crate) cursor: Option<String>,
    pub(crate) rebuilding: bool,
    pub(crate) anchor: Option<String>,
}

impl StreamState {
    pub(crate) fn resume_cursor(&self) -> Option<&str> {
        if self.rebuilding {
            self.anchor.as_deref()
        } else {
            self.cursor.as_deref()
        }
    }
}

#[derive(Clone)]
pub(crate) struct Stream {
    identity: Identity,
    store: Store,
    lock: Arc<File>,
}

impl Store {
    pub(crate) fn new(directory: PathBuf, entries: usize) -> Self {
        Self(Arc::new(Database {
            directory,
            entries,
            connection: Mutex::new(None),
        }))
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mut slot = db.connection.lock().map_err(|_| Error::storage())?;
            if slot.is_none() {
                *slot = Some(db.open()?);
            }
            work(slot.as_mut().unwrap()).map_err(|_| Error::storage())
        })
        .await
        .map_err(|_| Error::storage())?
    }

    pub(crate) async fn snapshot(&self, key: CacheKey) -> Result<Snapshot> {
        self.run(move |db| {
            transaction(db, |db| {
                let now = Utc::now().timestamp_millis();
                purge(db, now)?;
                let mut query = db.prepare_cached(
                    "SELECT body,etag,soft,hard,version FROM video_cache
                       WHERE environment=?1 AND account=?2 AND channel=?3",
                )?;
                let entry = query
                    .query_row(params![key.environment, key.account, key.channel], |row| {
                        let body = row.get::<_, String>(0)?;
                        let videos = serde_json::from_str::<VideoList>(&body)
                            .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                        Ok(CacheEntry {
                            videos,
                            etag: row.get(1)?,
                            soft: row.get(2)?,
                            hard: row.get(3)?,
                            version: row.get(4)?,
                        })
                    })
                    .optional()?;
                if entry.is_some() {
                    db.execute(
                        "UPDATE video_cache SET accessed=?4 WHERE environment=?1 AND account=?2 AND channel=?3",
                        params![key.environment, key.account, key.channel, now],
                    )?;
                }
                Ok(Snapshot { entry, epoch: epoch(db, &key)? })
            })
        })
        .await
    }

    pub(crate) async fn write(
        &self,
        key: CacheKey,
        snapshot: Snapshot,
        entry: Option<CacheEntry>,
        revalidating: bool,
    ) -> Result<bool> {
        let capacity = self.0.entries;
        self.run(move |db| {
            transaction(db, |db| {
                let now = Utc::now().timestamp_millis();
                let current = db.query_row(
                    "SELECT version, hard FROM video_cache WHERE environment=?1 AND account=?2 AND channel=?3",
                    params![key.environment, key.account, key.channel],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                ).optional()?;
                let expected = snapshot.entry.as_ref().map(|entry| entry.version.as_str());
                if current.as_ref().map(|(version, _)| version.as_str()) != expected
                    || (revalidating && current.is_none_or(|(_, hard)| hard <= now))
                {
                    return Ok(false);
                }
                if let Some(entry) = entry.filter(|entry| entry.hard > now) {
                    let soft = if epoch(db, &key)? == snapshot.epoch { entry.soft } else { 0 };
                    let body = serde_json::to_string(&entry.videos)
                        .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                    db.execute(
                        "INSERT INTO video_cache VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
                         ON CONFLICT(environment,account,channel) DO UPDATE
                         SET body=excluded.body,etag=excluded.etag,soft=excluded.soft,
                             hard=excluded.hard,version=excluded.version,accessed=excluded.accessed",
                        params![key.environment, key.account, key.channel, body, entry.etag,
                                soft, entry.hard, entry.version, now],
                    )?;
                } else {
                    db.execute(
                        "DELETE FROM video_cache WHERE environment=?1 AND account=?2 AND channel=?3",
                        params![key.environment, key.account, key.channel],
                    )?;
                }
                purge(db, now)?;
                db.execute(
                    "DELETE FROM video_cache WHERE rowid IN (
                       SELECT rowid FROM video_cache ORDER BY accessed DESC, rowid DESC LIMIT -1 OFFSET ?1
                    )",
                    [capacity],
                )?;
                Ok(true)
            })
        })
        .await
    }

    pub(crate) async fn lock_stream(
        &self,
        mut identity: Identity,
        consumer_id: Option<&str>,
    ) -> Result<Stream> {
        let consumer_id = consumer_id.map(str::to_owned);
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let directory = &store.0.directory;
            private_directory(directory)?;
            let key = serde_json::to_vec(&identity).map_err(|_| Error::storage())?;
            let file =
                private_file(&directory.join(format!("stream-{:x}.lock", Sha256::digest(key))))?;
            FileExt::try_lock_exclusive(&file).map_err(|error| {
                if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                    Error::new("STREAM_BUSY")
                } else {
                    Error::storage()
                }
            })?;
            if let Some(consumer_id) = consumer_id {
                // Keep the stream-wide lock and isolate the consumer's local cursor.
                let key = (identity.notification_stream_id.as_str(), consumer_id);
                let key = serde_json::to_vec(&key).map_err(|_| Error::storage())?;
                identity.notification_stream_id = format!("\0consumer:{:x}", Sha256::digest(key));
            }
            Ok(Stream {
                identity,
                store,
                lock: Arc::new(file),
            })
        })
        .await
        .map_err(|_| Error::storage())?
    }
}

impl Database {
    fn open(&self) -> Result<Connection> {
        private_directory(&self.directory)?;
        let path = self.directory.join("rust-state.sqlite3");
        private_file(&path)?;
        let db = Connection::open(path).map_err(|_| Error::storage())?;
        db.busy_timeout(Duration::from_secs(3))
            .map_err(|_| Error::storage())?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA secure_delete=ON;
             CREATE TABLE IF NOT EXISTS video_cache (
                environment TEXT NOT NULL, account TEXT NOT NULL, channel TEXT NOT NULL,
                body TEXT NOT NULL, etag TEXT, soft INTEGER NOT NULL, hard INTEGER NOT NULL,
                version TEXT NOT NULL, accessed INTEGER NOT NULL,
                PRIMARY KEY(environment, account, channel)
             );
             CREATE TABLE IF NOT EXISTS cache_epoch (
                environment TEXT NOT NULL, account TEXT NOT NULL, epoch INTEGER NOT NULL,
                PRIMARY KEY(environment, account)
             );
             CREATE TABLE IF NOT EXISTS notification_stream (
                environment TEXT NOT NULL, account TEXT NOT NULL, stream TEXT NOT NULL,
                cursor TEXT, rebuilding INTEGER NOT NULL, anchor TEXT,
                PRIMARY KEY(environment, account, stream)
             );
             CREATE TABLE IF NOT EXISTS seen_event (
                environment TEXT NOT NULL, account TEXT NOT NULL, stream TEXT NOT NULL,
                event_id TEXT NOT NULL,
                PRIMARY KEY(environment, account, stream, event_id)
             );",
        )
        .map_err(|_| Error::storage())?;
        purge(&db, Utc::now().timestamp_millis()).map_err(|_| Error::storage())?;
        Ok(db)
    }
}

impl Stream {
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection, &Identity) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T> {
        let identity = self.identity.clone();
        let lock = Arc::clone(&self.lock);
        self.store
            .run(move |db| {
                // Hold the file lock until this blocking job finishes, including cancellation.
                let result = work(db, &identity);
                drop(lock);
                result
            })
            .await
    }

    pub(crate) async fn state(&self) -> Result<StreamState> {
        self.run(|db, owner| {
            Ok(db
                .query_row(
                    "SELECT cursor,rebuilding,anchor FROM notification_stream
                   WHERE environment=?1 AND account=?2 AND stream=?3",
                    params![
                        owner.environment_id,
                        owner.account_id,
                        owner.notification_stream_id
                    ],
                    |row| {
                        Ok(StreamState {
                            cursor: row.get(0)?,
                            rebuilding: row.get(1)?,
                            anchor: row.get(2)?,
                        })
                    },
                )
                .optional()?
                .unwrap_or_default())
        })
        .await
    }

    pub(crate) async fn set(&self, state: StreamState) -> Result<()> {
        self.run(move |db, owner| save_stream(db, owner, state))
            .await
    }

    pub(crate) async fn seen(&self, event_id: String) -> Result<bool> {
        self.run(move |db, owner| {
            db.query_row(
                "SELECT EXISTS (SELECT 1 FROM seen_event
                 WHERE environment=?1 AND account=?2 AND stream=?3 AND event_id=?4)",
                params![
                    owner.environment_id,
                    owner.account_id,
                    owner.notification_stream_id,
                    event_id
                ],
                |row| row.get(0),
            )
        })
        .await
    }

    pub(crate) async fn complete(
        &self,
        cursor: String,
        event: Event,
        duplicate: bool,
    ) -> Result<()> {
        self.run(move |db, owner| {
            transaction(db, |db| {
                db.execute(
                    "INSERT OR IGNORE INTO seen_event VALUES (?1,?2,?3,?4)",
                    params![owner.environment_id, owner.account_id, owner.notification_stream_id, event.event_id],
                )?;
                if !duplicate && event.kind == EventKind::ChannelListChanged {
                    db.execute(
                        "INSERT INTO cache_epoch VALUES (?1,?2,1)
                         ON CONFLICT(environment,account) DO UPDATE SET epoch=epoch+1",
                        params![owner.environment_id, owner.account_id],
                    )?;
                    db.execute(
                        "UPDATE video_cache SET soft=0 WHERE environment=?1 AND account=?2 AND channel=?3",
                        params![owner.environment_id, owner.account_id, event.channel_id],
                    )?;
                }
                save_stream(db, owner, StreamState { cursor: Some(cursor), ..StreamState::default() })
            })
        }).await
    }
}

fn private_directory(path: &Path) -> Result<()> {
    let mut options = DirBuilder::new();
    options.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        options.mode(0o700);
    }
    options.create(path).map_err(|_| Error::storage())
}

fn private_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).map_err(|_| Error::storage())
}

fn transaction<T>(
    db: &mut Connection,
    work: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let result = work(&tx)?;
    tx.commit()?;
    Ok(result)
}

fn purge(db: &Connection, now: i64) -> rusqlite::Result<()> {
    db.execute("DELETE FROM video_cache WHERE hard<=?1", [now])?;
    Ok(())
}

fn epoch(db: &Connection, key: &CacheKey) -> rusqlite::Result<i64> {
    Ok(db
        .query_row(
            "SELECT epoch FROM cache_epoch WHERE environment=?1 AND account=?2",
            params![key.environment, key.account],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or_default())
}

fn save_stream(db: &Connection, owner: &Identity, state: StreamState) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO notification_stream VALUES (?1,?2,?3,?4,?5,?6)
         ON CONFLICT(environment,account,stream) DO UPDATE
         SET cursor=excluded.cursor,rebuilding=excluded.rebuilding,anchor=excluded.anchor",
        params![
            owner.environment_id,
            owner.account_id,
            owner.notification_stream_id,
            state.cursor,
            state.rebuilding,
            state.anchor
        ],
    )?;
    Ok(())
}
