//! Async Rust SDK for utu-noti.

mod error;
mod events;
mod flight;
mod models;
mod pacer;
mod storage;
mod transport;
mod videos;
mod watch;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

pub use crate::error::{Error, Result};
pub use crate::events::{EventPage, EventRecoveryGap, PullEventsOptions, WatchOptions};
pub use crate::models::{
    AccountQuota, Channel, Event, EventKind, Identity, RefreshPending, Subscription, Video,
    VideoChange, VideoChangeOperation, VideoChanges, VideoList, VideoPage, VideoPageResult, Videos,
};
pub use crate::watch::WatchStatus;

use crate::flight::Flights;
use crate::models::valid_channel;
use crate::pacer::Pacer;
use crate::storage::{CacheKey, Store};
use crate::transport::{Response, Transport, after, endpoint, jitter, retry_delay, wait};

/// A cloneable client for one API origin and credential.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

/// Overrides the utu-noti environment variables and SDK defaults.
#[derive(Default)]
pub struct ClientBuilder {
    base_url: Option<String>,
    api_key: Option<String>,
    registration_url: Option<String>,
    cache_dir: Option<PathBuf>,
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    requests_per_second: Option<f64>,
    cache_entries: Option<usize>,
}

struct Inner {
    transport: Transport,
    timeout: Duration,
    store: Store,
    bootstrap: Arc<Pacer>,
    auth: Mutex<Auth>,
    auth_flights: Flights<(), Arc<Session>>,
    video_flights: Flights<(CacheKey, usize), Videos>,
}

#[derive(Default)]
struct Auth {
    current: Option<Arc<Session>>,
    previous_account: Option<Arc<Account>>,
}

struct Session {
    identity: Identity,
    account: Arc<Account>,
    revoked: CancellationToken,
}

struct Account {
    pacer: Pacer,
    list_retry: Mutex<Option<DateTime<Utc>>>,
    background: Semaphore,
}

impl Default for Account {
    fn default() -> Self {
        Self {
            pacer: Pacer::default(),
            list_retry: Mutex::new(None),
            background: Semaphore::new(2),
        }
    }
}

type AccountKey = (String, String);

static ACCOUNTS: OnceLock<Mutex<HashMap<AccountKey, Weak<Account>>>> = OnceLock::new();
static BOOTSTRAP: OnceLock<Mutex<HashMap<[u8; 32], Weak<Pacer>>>> = OnceLock::new();

fn shared<K: Eq + std::hash::Hash, V: Default>(
    table: &OnceLock<Mutex<HashMap<K, Weak<V>>>>,
    key: K,
) -> Arc<V> {
    let mut table = table.get_or_init(Mutex::default).lock().unwrap();
    table.retain(|_, value| value.strong_count() > 0);
    if let Some(existing) = table.get(&key).and_then(Weak::upgrade) {
        return existing;
    }
    let value = Arc::new(V::default());
    table.insert(key, Arc::downgrade(&value));
    value
}

impl ClientBuilder {
    pub fn base_url(mut self, value: impl Into<String>) -> Self {
        self.base_url = Some(value.into());
        self
    }

    pub fn api_key(mut self, value: impl Into<String>) -> Self {
        self.api_key = Some(value.into());
        self
    }

    pub fn registration_url(mut self, value: impl Into<String>) -> Self {
        self.registration_url = Some(value.into());
        self
    }

    pub fn cache_dir(mut self, value: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(value.into());
        self
    }

    pub fn timeout(mut self, value: Duration) -> Self {
        self.timeout = Some(value);
        self
    }

    pub fn connect_timeout(mut self, value: Duration) -> Self {
        self.connect_timeout = Some(value);
        self
    }

    pub fn requests_per_second(mut self, value: f64) -> Self {
        self.requests_per_second = Some(value);
        self
    }

    pub fn cache_entries(mut self, value: usize) -> Self {
        self.cache_entries = Some(value);
        self
    }

    pub fn build(self) -> Result<Client> {
        let base = self
            .base_url
            .or_else(|| std::env::var("UTUNOTI_BASE_URL").ok())
            .ok_or_else(|| Error::new("API_BASE_REQUIRED"))?;
        let base = endpoint(&base, true)?;
        let key = self
            .api_key
            .or_else(|| std::env::var("UTUNOTI_API_KEY").ok())
            .filter(|key| !key.is_empty());
        let signup = self
            .registration_url
            .or_else(|| std::env::var("UTUNOTI_REGISTRATION_URL").ok())
            .filter(|value| !value.is_empty())
            .map(|value| endpoint(&value, false))
            .transpose()?
            .unwrap_or_else(|| base.join("/login").unwrap());
        let rate = match self.requests_per_second {
            Some(rate) => rate,
            None => std::env::var("UTUNOTI_REQUESTS_PER_SECOND")
                .unwrap_or_else(|_| "4".into())
                .parse()
                .map_err(|_| Error::new("INVALID_CONFIG"))?,
        };
        let interval =
            Duration::try_from_secs_f64(rate.recip()).map_err(|_| Error::new("INVALID_CONFIG"))?;
        let timeout = self.timeout.unwrap_or(Duration::from_secs(30));
        let connect = self.connect_timeout.unwrap_or(Duration::from_secs(5));
        let entries = self.cache_entries.unwrap_or(256);
        if !rate.is_finite()
            || entries == 0
            || entries > i64::MAX as usize
            || [interval, timeout, connect]
                .into_iter()
                .any(|value| value.is_zero() || Instant::now().checked_add(value).is_none())
            || key.as_ref().is_some_and(|key| {
                if key.len() >= 8 {
                    base.as_str().contains(key) || signup.as_str().contains(key)
                } else {
                    false
                }
            })
        {
            return Err(Error::new("INVALID_CONFIG"));
        }
        let directory = self
            .cache_dir
            .or_else(|| {
                std::env::var_os("UTUNOTI_CACHE_DIR")
                    .filter(|path| !path.is_empty())
                    .map(Into::into)
            })
            .or_else(default_cache_dir)
            .ok_or_else(Error::storage)?;
        let directory = std::path::absolute(directory).map_err(|_| Error::storage())?;
        let mut fingerprint = Sha256::new();
        fingerprint.update(base.as_str());
        fingerprint.update([0]);
        if let Some(key) = &key {
            fingerprint.update(key);
        }
        let bootstrap = shared(&BOOTSTRAP, fingerprint.finalize().into());
        let transport = Transport::new(base, key, signup.into(), interval, connect)?;
        Ok(Client(Arc::new(Inner {
            transport,
            timeout,
            store: Store::new(directory, entries),
            bootstrap,
            auth: Mutex::default(),
            auth_flights: Flights::default(),
            video_flights: Flights::default(),
        })))
    }
}

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    pub async fn me(&self) -> Result<Identity> {
        Ok(self.session(self.deadline()).await?.identity.clone())
    }

    pub async fn get_account_quota(&self) -> Result<AccountQuota> {
        let response = self.call(Method::GET, "/v1/usage", None, &[200]).await?;
        let quota: AccountQuota = self.0.transport.decode(&response)?;
        if quota.phase.is_empty() || quota.window_start >= quota.reset_at {
            return Err(Error::protocol(response.status));
        }
        Ok(quota)
    }

    pub async fn resolve_channel(&self, input: &str) -> Result<Channel> {
        let input = input.trim();
        if input.is_empty() || self.0.transport.contains_key(input) {
            return Err(Error::new("INVALID_ARGUMENT"));
        }
        let response = self
            .call(
                Method::POST,
                "/v1/channels/resolve",
                Some(json!({ "input": input })),
                &[200],
            )
            .await?;
        let channel: Channel = self.0.transport.decode(&response)?;
        if !valid_channel(&channel.channel_id) {
            return Err(Error::protocol(response.status));
        }
        Ok(channel)
    }

    pub async fn list_subscriptions(&self) -> Result<Vec<Subscription>> {
        let response = self
            .call(Method::GET, "/v1/subscriptions", None, &[200])
            .await?;
        #[derive(Deserialize)]
        struct Items {
            items: Vec<Subscription>,
        }
        let result: Items = self.0.transport.decode(&response)?;
        if result
            .items
            .iter()
            .any(|item| !valid_channel(&item.channel_id))
        {
            return Err(Error::protocol(response.status));
        }
        Ok(result.items)
    }

    pub async fn subscribe(&self, channel_id: &str) -> Result<Subscription> {
        self.check_channel(channel_id)?;
        let response = self
            .call(
                Method::POST,
                "/v1/subscriptions",
                Some(json!({ "channel_id": channel_id })),
                &[200, 201],
            )
            .await?;
        let result: Subscription = self.0.transport.decode(&response)?;
        if result.channel_id != channel_id {
            return Err(Error::protocol(response.status));
        }
        Ok(result)
    }

    pub async fn unsubscribe(&self, channel_id: &str) -> Result<()> {
        self.check_channel(channel_id)?;
        self.call(
            Method::DELETE,
            &format!("/v1/subscriptions/{channel_id}"),
            None,
            &[204],
        )
        .await?;
        Ok(())
    }

    fn deadline(&self) -> Instant {
        after(self.0.timeout)
    }

    fn check_channel(&self, channel_id: &str) -> Result<()> {
        if !valid_channel(channel_id) || self.0.transport.contains_key(channel_id) {
            return Err(Error::new("INVALID_ARGUMENT"));
        }
        Ok(())
    }

    async fn session(&self, deadline: Instant) -> Result<Arc<Session>> {
        if let Some(current) = &self.0.auth.lock().unwrap().current {
            return Ok(Arc::clone(current));
        }
        let client = self.clone();
        timeout_at(
            deadline,
            self.0.auth_flights.run((), move || async move {
                if let Some(current) = &client.0.auth.lock().unwrap().current {
                    return Ok(Arc::clone(current));
                }
                client.verify().await
            }),
        )
        .await
        .map_err(|_| Error::timeout())?
    }

    async fn verify(&self) -> Result<Arc<Session>> {
        let previous = self.0.auth.lock().unwrap().previous_account.clone();
        let pacer = previous
            .as_ref()
            .map(|account| &account.pacer)
            .unwrap_or(&self.0.bootstrap);
        let response = self
            .query(Method::GET, "/v1/me", None, pacer, self.deadline())
            .await;
        if self.0.transport.authorization.is_none()
            && !matches!(&response, Ok(response) if response.status == 401)
        {
            return Err(self.0.transport.missing_key());
        }
        let response = response?;
        if response.status != 200 {
            return Err(self.0.transport.problem(&response));
        }
        let identity: Identity = self.0.transport.decode(&response)?;
        if [
            &identity.account_id,
            &identity.environment_id,
            &identity.notification_stream_id,
        ]
        .into_iter()
        .any(|field| field.is_empty())
        {
            return Err(Error::protocol(response.status));
        }
        let account = shared(&ACCOUNTS, identity.account());
        account.pacer.inherit(pacer);
        let mut auth = self.0.auth.lock().unwrap();
        let session = Arc::new(Session {
            identity,
            account: account.clone(),
            revoked: CancellationToken::new(),
        });
        auth.previous_account = Some(account);
        auth.current = Some(Arc::clone(&session));
        Ok(session)
    }

    fn invalidate(&self, session: &Arc<Session>) {
        let mut auth = self.0.auth.lock().unwrap();
        if auth
            .current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, session))
        {
            session.revoked.cancel();
            auth.current = None;
        }
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        expected: &[u16],
    ) -> Result<Response> {
        let deadline = self.deadline();
        let session = self.session(deadline).await?;
        let response = tokio::select! {
            biased;
            _ = session.revoked.cancelled() => return Err(revoked()),
            response = self.query(method, path, body, &session.account.pacer, deadline) => response?,
        };
        if !expected.contains(&response.status) {
            return Err(self.problem(&response, &session));
        }
        session.guard()?;
        Ok(response)
    }

    fn problem(&self, response: &Response, session: &Arc<Session>) -> Error {
        let error = self.0.transport.problem(response);
        if response.status == 401 {
            self.invalidate(session);
        }
        error
    }

    async fn query(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        pacer: &Pacer,
        deadline: Instant,
    ) -> Result<Response> {
        let transport = &self.0.transport;
        let attempts = if method == Method::GET { 3 } else { 1 };
        for attempt in 0..attempts {
            let request = transport.build_request(method.clone(), path, body.clone(), None)?;
            let result = match pacer.acquire(transport.interval, deadline).await {
                Ok(()) => transport.send(request, deadline).await,
                Err(error) => Err(error),
            };
            let problem = match &result {
                Ok(response) if response.status >= 400 => Some(transport.problem(response)),
                Err(error) => Some(error.clone()),
                _ => None,
            };
            if let Some(error) = problem {
                let delay = error
                    .retry_at
                    .map(retry_delay)
                    .unwrap_or_else(|| jitter(attempt));
                if error.retry_at.is_some() && matches!(error.status, Some(429 | 503)) {
                    pacer.defer(after(delay));
                }
                if error.retryable() && attempt + 1 < attempts && wait(delay, deadline).await {
                    continue;
                }
            }
            return result;
        }
        unreachable!()
    }
}

impl Session {
    fn guard(&self) -> Result<()> {
        if self.revoked.is_cancelled() {
            return Err(revoked());
        }
        Ok(())
    }
}

fn revoked() -> Error {
    Error::new("INVALID_API_KEY").status(401)
}

fn default_cache_dir() -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    let directory = std::env::var_os("LOCALAPPDATA").map(PathBuf::from);
    #[cfg(target_os = "macos")]
    let directory = std::env::var_os("HOME").map(|home| PathBuf::from(home).join("Library/Caches"));
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    let directory = std::env::var_os("XDG_CACHE_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")));
    directory.map(|directory| directory.join("utunoti").join("rust"))
}
