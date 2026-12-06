use std::collections::HashMap;

use chrono::{DateTime, Utc};
use reqwest::Method;
use serde::Deserialize;
use serde_json::json;

use crate::{Client, Error, Event, EventKind, Result};

const MAX_EVENT_PAGE: usize = 100;

/// Select the video events handed to a watch callback.
/// A default value uses the original watch and its saved cursor.
#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    /// Defaults to the service's `default` consumer when a selection is provided.
    pub consumer_id: Option<String>,
    /// `None` watches both video types and keeps recovery settings.
    /// An empty vector pauses video callbacks.
    pub event_types: Option<Vec<EventKind>>,
}

/// Select a page of explicitly recoverable notifications.
#[derive(Clone, Debug, Default)]
pub struct PullEventsOptions {
    /// Defaults to the service's `default` consumer.
    pub consumer_id: Option<String>,
    /// `None` requests new videos on the first page and retains the scope when
    /// continuing from a cursor. A first pull registers the requested types.
    /// Later pulls query only enabled types.
    pub event_types: Option<Vec<EventKind>>,
    /// Start from the last confirmed position when omitted.
    pub cursor: Option<String>,
    /// The page size, from 1 to 100. Omitting it uses the server default.
    pub limit: Option<usize>,
}

/// Describes history that the service can no longer replay.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct EventRecoveryGap {
    pub reason: String,
    pub available_since: DateTime<Utc>,
}

/// Notifications in service order with a cursor for pagination and explicit confirmation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct EventPage {
    pub events: Vec<Event>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub gap: Option<EventRecoveryGap>,
}

pub(crate) struct EventSelection {
    pub(crate) resume_cursor: String,
    enabled_after: HashMap<EventKind, u64>,
}

impl EventSelection {
    pub(crate) fn delivers(&self, kind: EventKind, sequence: u64) -> bool {
        self.enabled_after
            .get(&kind)
            .is_some_and(|boundary| sequence > *boundary)
    }
}

impl Client {
    pub(crate) async fn register_event_consumer(
        &self,
        consumer_id: &str,
        event_types: &[EventKind],
    ) -> Result<EventSelection> {
        #[derive(Deserialize)]
        struct Consumer {
            consumer_id: String,
            resume_cursor: String,
            enabled_after: HashMap<EventKind, String>,
        }

        let response = self
            .call(
                Method::PUT,
                "/v1/events/consumer",
                Some(json!({ "consumer_id": consumer_id, "event_types": event_types })),
                &[200],
            )
            .await?;
        let consumer: Consumer = self.0.transport.decode(&response)?;
        let protocol = || Error::protocol(response.status);
        if consumer.consumer_id != consumer_id
            || consumer.resume_cursor.is_empty()
            || consumer.enabled_after.len() != event_types.len()
        {
            return Err(protocol());
        }
        let mut enabled_after = HashMap::with_capacity(event_types.len());
        for kind in event_types {
            let sequence = consumer
                .enabled_after
                .get(kind)
                .and_then(|sequence| sequence.parse().ok())
                .ok_or_else(protocol)?;
            enabled_after.insert(*kind, sequence);
        }
        Ok(EventSelection {
            resume_cursor: consumer.resume_cursor,
            enabled_after,
        })
    }

    /// Explicitly replace a consumer's enabled video event types. Existing
    /// types keep their activation position. An empty slice disables both types.
    pub async fn configure_event_types(
        &self,
        consumer_id: Option<&str>,
        event_types: &[EventKind],
    ) -> Result<()> {
        let consumer_id = checked_consumer(consumer_id)?;
        check_event_types(event_types)?;
        self.register_event_consumer(consumer_id, event_types)
            .await?;
        Ok(())
    }

    /// Read up to seven days of available notifications. Repeat without a
    /// cursor to retry from the last confirmed position.
    pub async fn pull_events(&self, options: PullEventsOptions) -> Result<EventPage> {
        let consumer_id = checked_consumer(options.consumer_id.as_deref())?;
        if options
            .limit
            .is_some_and(|limit| !(1..=MAX_EVENT_PAGE).contains(&limit))
            || options.cursor.as_ref().is_some_and(String::is_empty)
        {
            return Err(Error::new("INVALID_ARGUMENT"));
        }
        let mut body = json!({ "consumer_id": consumer_id });
        if let Some(types) = options.event_types {
            check_event_types(&types)?;
            body["event_types"] = json!(types);
        }
        if let Some(cursor) = options.cursor {
            body["cursor"] = cursor.into();
        }
        if let Some(limit) = options.limit {
            body["limit"] = limit.into();
        }
        let response = self
            .call(Method::POST, "/v1/events/pull", Some(body), &[200])
            .await?;
        let page: EventPage = self.0.transport.decode(&response)?;
        if page.events.len() > options.limit.unwrap_or(MAX_EVENT_PAGE)
            || page.next_cursor.as_ref().is_some_and(String::is_empty)
            || page.next_cursor.is_none() && (page.has_more || !page.events.is_empty())
            || page.gap.as_ref().is_some_and(|gap| gap.reason.is_empty())
            || page
                .events
                .iter()
                .any(|event| !event.valid() || event.kind == EventKind::ChannelListChanged)
        {
            return Err(Error::protocol(response.status));
        }
        Ok(page)
    }

    /// Confirm a fully processed page for the same consumer used to pull it.
    /// Confirm contiguous pages in order. A failed request can be retried with the same cursor.
    pub async fn ack_events(&self, consumer_id: Option<&str>, cursor: &str) -> Result<()> {
        #[derive(Deserialize)]
        struct Confirmation {
            confirmed: bool,
        }

        let consumer_id = checked_consumer(consumer_id)?;
        if cursor.is_empty() {
            return Err(Error::new("INVALID_ARGUMENT"));
        }
        let response = self
            .call(
                Method::POST,
                "/v1/events/ack",
                Some(json!({ "consumer_id": consumer_id, "cursor": cursor })),
                &[200],
            )
            .await?;
        let confirmation: Confirmation = self.0.transport.decode(&response)?;
        if !confirmation.confirmed {
            return Err(Error::protocol(response.status));
        }
        Ok(())
    }
}

pub(crate) fn checked_consumer(id: Option<&str>) -> Result<&str> {
    let id = id.unwrap_or("default");
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(Error::new("INVALID_ARGUMENT"));
    }
    Ok(id)
}

pub(crate) fn check_event_types(types: &[EventKind]) -> Result<()> {
    let mut checked = Vec::with_capacity(2);
    for kind in types {
        if *kind == EventKind::ChannelListChanged || checked.contains(kind) {
            return Err(Error::new("INVALID_ARGUMENT"));
        }
        checked.push(*kind);
    }
    Ok(())
}
