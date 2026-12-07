use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use reqwest::Method;
use reqwest::header::{AGE, CACHE_CONTROL, DATE, ETAG};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::error::{Error, Result};
use crate::storage::{CacheEntry, CacheKey, Snapshot};
use crate::transport::{Response, after, http_date, jitter, retry_delay, timestamp, wait};
use crate::{
    Client, RefreshPending, Session, Video, VideoChangeOperation, VideoChanges, VideoList,
    VideoPage, VideoPageResult, Videos, revoked,
};

const EXPIRES: &str = "utunoti-data-expires-at";
const MAX_CATALOG_CURSOR_LENGTH: usize = 12 * 1024;
const ATTEMPTS: u32 = 3;

impl Client {
    /// Read up to 50 available videos directly from the service.
    pub async fn get_video_page(
        &self,
        channel_id: &str,
        cursor: Option<&str>,
    ) -> Result<VideoPageResult> {
        let path = self.catalog_path(channel_id, "/videos/page", cursor)?;
        let response = self.call(Method::GET, &path, None, &[200, 202]).await?;
        if response.status == 202 {
            return Ok(VideoPageResult::Pending(
                self.refresh_pending(&response, 0)?,
            ));
        }
        let page: VideoPage = self.0.transport.decode(&response)?;
        if page.channel_id != channel_id
            || page.items.len() > 50
            || page.items.iter().any(|video| !valid_video(video))
            || page.next_cursor.as_ref().is_some_and(String::is_empty)
            || page.change_cursor.is_empty()
            || page.history_status.is_empty()
        {
            return Err(Error::protocol(response.status));
        }
        Ok(VideoPageResult::Ready(page))
    }

    /// Read catalog changes after a cursor returned by the service.
    pub async fn get_video_changes(&self, channel_id: &str, cursor: &str) -> Result<VideoChanges> {
        let path = self.catalog_path(channel_id, "/video-changes", Some(cursor))?;
        let response = self.call(Method::GET, &path, None, &[200]).await?;
        let changes: VideoChanges = self.0.transport.decode(&response)?;
        if changes.channel_id != channel_id
            || changes.next_cursor.is_empty()
            || changes.items.len() > 50
        {
            return Err(Error::protocol(response.status));
        }
        for change in &changes.items {
            if change.video_id.is_empty()
                || change.reason.is_empty()
                || !change
                    .sequence
                    .parse::<u64>()
                    .is_ok_and(|seq| seq > 0 && seq.to_string() == change.sequence)
                || !match change.operation {
                    VideoChangeOperation::Upsert => change
                        .item
                        .as_ref()
                        .is_some_and(|item| item.video_id == change.video_id && valid_video(item)),
                    VideoChangeOperation::Remove => change.item.is_none(),
                }
            {
                return Err(Error::protocol(response.status));
            }
        }
        Ok(changes)
    }

    fn catalog_path(
        &self,
        channel_id: &str,
        operation: &str,
        cursor: Option<&str>,
    ) -> Result<String> {
        self.check_channel(channel_id)?;
        let mut path = format!("/v1/channels/{channel_id}{operation}");
        if let Some(cursor) = cursor {
            if cursor.is_empty() || cursor.len() > MAX_CATALOG_CURSOR_LENGTH || self.0.transport.contains_key(cursor) {
                return Err(Error::new("INVALID_ARGUMENT"));
            }
            path.push('?');
            path.push_str(
                &url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("cursor", cursor)
                    .finish(),
            );
        }
        Ok(path)
    }

    pub async fn get_videos(&self, channel_id: &str) -> Result<Videos> {
        self.check_channel(channel_id)?;
        let deadline = self.deadline();
        let session = self.session(deadline).await?;
        self.videos(&session, channel_id, false, deadline).await
    }

    pub(crate) async fn videos(
        &self,
        session: &Arc<Session>,
        channel_id: &str,
        background: bool,
        deadline: Instant,
    ) -> Result<Videos> {
        let key = CacheKey::new(&session.identity, channel_id);
        let flight_key = (key.clone(), Arc::as_ptr(session) as usize);
        let channel_id = channel_id.to_owned();
        let client = self.clone();
        let work_session = session.clone();
        let work = async {
            let snapshot = self.0.store.snapshot(key.clone()).await?;
            session.guard()?;
            if !background && let Some(videos) = self.cached(&snapshot, &channel_id)? {
                return Ok(Videos::Ready(videos));
            }
            self.0
                .video_flights
                .run(flight_key, move || async move {
                    client
                        .refresh(&work_session, key, &channel_id, background, deadline)
                        .await
                })
                .await
        };
        tokio::select! {
            biased;
            _ = session.revoked.cancelled() => Err(revoked()),
            result = timeout_at(deadline, work) => result.map_err(|_| Error::timeout())?,
        }
    }

    async fn refresh(
        &self,
        session: &Arc<Session>,
        key: CacheKey,
        channel: &str,
        background: bool,
        deadline: Instant,
    ) -> Result<Videos> {
        let mut snapshot = self.0.store.snapshot(key.clone()).await?;
        session.guard()?;
        let path = format!("/v1/channels/{channel}/videos");
        let mut unconditional = false;
        let mut last_pending = None;
        for attempt in 0..ATTEMPTS {
            let candidate = (!unconditional)
                .then_some(snapshot.entry.as_ref())
                .flatten();
            let result = self
                .request_list(session, &path, candidate, deadline, background)
                .await;
            session.guard()?;
            match result {
                Ok((response, etag)) => match response.status {
                    200 => {
                        return self
                            .accept_list(session, &key, snapshot, &response, channel)
                            .await;
                    }
                    304 => {
                        if let Some(videos) = self
                            .revalidate(&key, &snapshot, &response, etag.as_deref())
                            .await?
                        {
                            session.guard()?;
                            return Ok(Videos::Ready(videos));
                        }
                        if etag.is_none() || attempt + 1 == ATTEMPTS {
                            return Err(Error::protocol(304));
                        }
                        snapshot = self.0.store.snapshot(key.clone()).await?;
                        session.guard()?;
                        if let Some(videos) = self.cached(&snapshot, channel)? {
                            return Ok(Videos::Ready(videos));
                        }
                        unconditional = true;
                        continue;
                    }
                    202 => {
                        let pending = self.refresh_pending(&response, attempt)?;
                        if attempt + 1 == ATTEMPTS
                            || !wait(retry_delay(pending.retry_at), deadline).await
                        {
                            return Ok(Videos::Pending(pending));
                        }
                        last_pending = Some(pending);
                    }
                    _ => {
                        let mut error = self.problem(&response, session);
                        if error.status == Some(403) && error.code == "LIST_RATE_LIMIT" {
                            let retry = error
                                .retry_at
                                .unwrap_or_else(|| Utc::now() + TimeDelta::milliseconds(500));
                            let mut state = session.account.list_retry.lock().unwrap();
                            *state = (*state).max(Some(retry));
                            error.retry_at = Some(retry);
                            return Err(error);
                        }
                        let delay = error
                            .retry_at
                            .map(retry_delay)
                            .unwrap_or_else(|| jitter(attempt));
                        if error.retry_at.is_some() && matches!(error.status, Some(429 | 503)) {
                            session.account.pacer.defer(after(delay));
                        }
                        if !error.retryable()
                            || attempt + 1 == ATTEMPTS
                            || !wait(delay, deadline).await
                        {
                            return Err(error);
                        }
                    }
                },
                Err(error) => {
                    if error.code == "TIMEOUT"
                        && let Some(pending) = last_pending.take()
                    {
                        return Ok(Videos::Pending(pending));
                    }
                    if !error.retryable()
                        || attempt + 1 == ATTEMPTS
                        || !wait(jitter(attempt), deadline).await
                    {
                        return Err(error);
                    }
                }
            }
            snapshot = self.0.store.snapshot(key.clone()).await?;
            session.guard()?;
        }
        unreachable!()
    }

    fn refresh_pending(&self, response: &Response, attempt: u32) -> Result<RefreshPending> {
        let body = response
            .value()
            .filter(|value| self.0.transport.clean(value))
            .ok_or_else(|| Error::protocol(202))?;
        if body.get("code").and_then(serde_json::Value::as_str) != Some(RefreshPending::CODE) {
            return Err(Error::protocol(202));
        }
        let retry_at = response
            .retry_at(&body)
            .unwrap_or_else(|| Utc::now() + TimeDelta::from_std(jitter(attempt)).unwrap());
        Ok(RefreshPending { retry_at })
    }

    async fn request_list(
        &self,
        session: &Arc<Session>,
        path: &str,
        candidate: Option<&CacheEntry>,
        deadline: Instant,
        background: bool,
    ) -> Result<(Response, Option<String>)> {
        let transport = &self.0.transport;
        loop {
            if let Err(error) = check_list_gate(session) {
                if !wait(retry_delay(error.retry_at.unwrap()), deadline).await {
                    return Err(error);
                }
                continue;
            }
            let _slot = if background {
                Some(
                    timeout_at(deadline, session.account.background.acquire())
                        .await
                        .map_err(|_| Error::timeout())?
                        .map_err(|_| Error::new("CLIENT_CLOSED"))?,
                )
            } else {
                None
            };
            let allowed = session
                .account
                .pacer
                .acquire_checked(transport.interval, deadline, || {
                    session.guard()?;
                    check_list_gate(session)
                })
                .await;
            if allowed
                .as_ref()
                .is_err_and(|error| error.code == "LIST_RATE_LIMIT")
            {
                continue;
            }
            allowed?;
            let now = Utc::now().timestamp_millis();
            let etag = candidate
                .filter(|entry| entry.hard > now)
                .and_then(|entry| entry.etag.as_deref())
                .filter(|etag| !transport.contains_key(etag) && valid_etag(etag));
            let request = transport.build_request(Method::GET, path, None, etag)?;
            let response = transport.send(request, deadline).await?;
            return Ok((response, etag.map(str::to_owned)));
        }
    }

    fn cached(&self, snapshot: &Snapshot, channel: &str) -> Result<Option<VideoList>> {
        let now = Utc::now().timestamp_millis();
        let Some(entry) = snapshot
            .entry
            .as_ref()
            .filter(|entry| entry.soft.min(entry.hard) > now)
        else {
            return Ok(None);
        };
        let value = serde_json::to_value(&entry.videos).map_err(|_| Error::storage())?;
        if !valid_videos(&entry.videos, channel) || !self.0.transport.clean(&value) {
            return Err(Error::storage());
        }
        Ok(Some(entry.videos.clone()))
    }

    async fn accept_list(
        &self,
        session: &Arc<Session>,
        key: &CacheKey,
        snapshot: Snapshot,
        response: &Response,
        channel: &str,
    ) -> Result<Videos> {
        let videos: VideoList = self.0.transport.decode(response)?;
        if !valid_videos(&videos, channel) {
            return Err(Error::protocol(200));
        }
        let hard = header(response, EXPIRES)
            .and_then(timestamp)
            .map(|value| value.timestamp_millis());
        let entry = hard.and_then(|hard| {
            let (soft, no_store) = cache_policy(response, hard);
            (!no_store).then(|| CacheEntry {
                videos: videos.clone(),
                etag: header(response, ETAG.as_str())
                    .filter(|etag| valid_etag(etag) && !self.0.transport.contains_key(etag))
                    .map(str::to_owned),
                soft,
                hard,
                version: Uuid::new_v4().to_string(),
            })
        });
        self.0
            .store
            .write(key.clone(), snapshot, entry, false)
            .await?;
        session.guard()?;
        if hard.is_some_and(|hard| hard <= Utc::now().timestamp_millis()) {
            return Err(Error::protocol(200));
        }
        Ok(Videos::Ready(videos))
    }

    async fn revalidate(
        &self,
        key: &CacheKey,
        snapshot: &Snapshot,
        response: &Response,
        etag: Option<&str>,
    ) -> Result<Option<VideoList>> {
        let (Some(entry), Some(etag)) = (&snapshot.entry, etag) else {
            return Ok(None);
        };
        if header(response, ETAG.as_str())
            .is_some_and(|returned| weak_validator(returned) != weak_validator(etag))
        {
            return Err(Error::protocol(304));
        }
        let hard = match header(response, EXPIRES) {
            Some(value) => match timestamp(value) {
                Some(hard) => hard.timestamp_millis(),
                None => return Ok(None),
            },
            None => entry.hard,
        };
        let now = Utc::now().timestamp_millis();
        if entry.hard.min(hard) <= now {
            return Ok(None);
        }
        let (soft, no_store) = cache_policy(response, hard);
        let updated = (!no_store).then(|| CacheEntry {
            soft,
            hard,
            version: Uuid::new_v4().to_string(),
            ..entry.clone()
        });
        let videos = &entry.videos;
        let value = serde_json::to_value(videos).map_err(|_| Error::storage())?;
        if !self.0.transport.clean(&value) {
            return Err(Error::storage());
        }
        let expected = Snapshot::clone(snapshot);
        if self
            .0
            .store
            .write(key.clone(), expected, updated, true)
            .await?
            && hard > Utc::now().timestamp_millis()
        {
            return Ok(Some(videos.clone()));
        }
        Ok(None)
    }
}

fn check_list_gate(session: &Session) -> Result<()> {
    let retry = *session.account.list_retry.lock().unwrap();
    if let Some(retry) = retry.filter(|retry| *retry > Utc::now()) {
        let mut error = Error::new("LIST_RATE_LIMIT").status(403);
        error.retry_at = Some(retry);
        return Err(error);
    }
    Ok(())
}

fn valid_videos(videos: &VideoList, channel: &str) -> bool {
    videos.channel_id == channel && videos.items.iter().all(valid_video)
}

fn valid_video(video: &Video) -> bool {
    !video.video_id.is_empty() && !video.url.is_empty()
}

fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
    response
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
}

fn weak_validator(etag: &str) -> &str {
    etag.strip_prefix("W/").unwrap_or(etag)
}

fn valid_etag(etag: &str) -> bool {
    weak_validator(etag)
        .strip_prefix('"')
        .and_then(|etag| etag.strip_suffix('"'))
        .is_some_and(|etag| etag.bytes().all(|byte| matches!(byte, 0x21 | 0x23..=0x7e)))
}

fn cache_policy(response: &Response, hard: i64) -> (i64, bool) {
    let mut max_age = 60;
    let mut no_store = false;
    let mut no_cache = false;
    for value in response
        .headers
        .get_all(CACHE_CONTROL)
        .iter()
        .filter_map(|value| value.to_str().ok())
    {
        for directive in value.split(',') {
            let (name, value) = directive
                .trim()
                .split_once('=')
                .unwrap_or((directive.trim(), ""));
            match name.trim().to_ascii_lowercase().as_str() {
                "no-cache" => no_cache = true,
                "no-store" => no_store = true,
                "max-age" => max_age = value.trim().trim_matches('"').parse::<u32>().unwrap_or(0),
                _ => {}
            }
        }
    }
    let received = response.received.timestamp_millis();
    let apparent_age = header(response, DATE.as_str())
        .and_then(http_date)
        .map_or(0, |date| (received - date.timestamp_millis()).max(0));
    let age = header(response, AGE.as_str())
        .and_then(|age| age.parse::<u32>().ok())
        .map_or(0, |age| i64::from(age) * 1000);
    let corrected_age =
        apparent_age.max(age + (received - response.sent.timestamp_millis()).max(0));
    let lifetime = if no_cache {
        0
    } else {
        i64::from(max_age) * 1000
    };
    (
        hard.min(received + (lifetime - corrected_age).max(0)),
        no_store,
    )
}
