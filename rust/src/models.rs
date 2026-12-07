use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Identity {
    pub environment_id: String,
    pub account_id: String,
    pub notification_stream_id: String,
}

impl Identity {
    pub(crate) fn account(&self) -> (String, String) {
        (self.environment_id.clone(), self.account_id.clone())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountQuota {
    pub phase: String,
    pub window_start: DateTime<Utc>,
    pub reset_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub limit: u64,
    pub used: u64,
    pub remaining: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Channel {
    pub channel_id: String,
    pub title: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Subscription {
    pub channel_id: String,
    pub title: String,
    pub subscribed_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Video {
    pub video_id: String,
    pub title: String,
    pub published_at: DateTime<Utc>,
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VideoList {
    pub channel_id: String,
    pub items: Vec<Video>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VideoPage {
    pub channel_id: String,
    pub items: Vec<Video>,
    pub next_cursor: Option<String>,
    pub change_cursor: String,
    pub history_status: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VideoPageResult {
    Ready(VideoPage),
    Pending(RefreshPending),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoChangeOperation {
    Upsert,
    Remove,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VideoChange {
    pub sequence: String,
    pub video_id: String,
    pub operation: VideoChangeOperation,
    pub reason: String,
    pub item: Option<Video>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VideoChanges {
    pub channel_id: String,
    pub items: Vec<VideoChange>,
    pub next_cursor: String,
    pub has_more: bool,
    pub refresh_required: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RefreshPending {
    pub retry_at: DateTime<Utc>,
}

impl RefreshPending {
    pub const CODE: &str = "LIST_REFRESH_PENDING";
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Videos {
    Ready(VideoList),
    Pending(RefreshPending),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum EventKind {
    #[serde(rename = "video.published")]
    VideoPublished,
    #[serde(rename = "video.updated")]
    VideoUpdated,
    #[serde(rename = "channel.list_changed")]
    ChannelListChanged,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Event {
    pub event_id: String,
    #[serde(rename = "type")]
    pub kind: EventKind,
    pub channel_id: String,
    pub observed_at: DateTime<Utc>,
    pub video_id: Option<String>,
    pub published_at: Option<DateTime<Utc>>,
    pub list_version: Option<String>,
}

impl Event {
    pub(crate) fn valid(&self) -> bool {
        let details_present = match self.kind {
            EventKind::VideoPublished | EventKind::VideoUpdated => {
                self.video_id.as_ref().is_some_and(|id| !id.is_empty())
                    && self.published_at.is_some()
            }
            EventKind::ChannelListChanged => self
                .list_version
                .as_ref()
                .is_some_and(|version| !version.is_empty()),
        };
        !self.event_id.is_empty() && valid_channel(&self.channel_id) && details_present
    }
}

pub(crate) fn valid_channel(channel_id: &str) -> bool {
    channel_id.len() == 24
        && channel_id.starts_with("UC")
        && channel_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}
