use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt, stream};
use reqwest::header::AUTHORIZATION;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as SocketError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

use crate::error::{Error, Result};
use crate::events::{EventSelection, check_event_types, checked_consumer};
use crate::storage::{Stream, StreamState};
use crate::transport::{Response, after, jitter, retry_delay};
use crate::{Client, Event, EventKind, Session, Videos, WatchOptions, revoked};

/// Observable stages of the notification socket. An acknowledgement means the
/// SDK sent the ACK after saving its cursor. The protocol has no ACK receipt.
#[derive(Clone, Debug)]
pub enum WatchStatus<'a> {
    Ready { rebuilding: bool },
    ResumeUnavailable,
    Reconnecting { error: &'a Error, delay: Duration },
    Acknowledged { event_id: &'a str, duplicate: bool },
    AcknowledgementFailed { event_id: &'a str, error: &'a Error },
}

struct WatchHooks<F, O> {
    handler: F,
    observer: O,
    selection: Option<EventSelection>,
    rebuild: Option<Rebuild>,
}

struct Rebuild {
    anchor: String,
    pending: Option<VecDeque<String>>,
}

const QUEUE_EVENTS: usize = 1000;
const QUEUE_BYTES: usize = 4 * 1024 * 1024;
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(45);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Writer = Mutex<SplitSink<Socket, Message>>;
type Reader = SplitStream<Socket>;

struct Queued {
    cursor: String,
    event: Event,
    sequence: Option<String>,
    received_at: DateTime<Utc>,
    _buffer_bytes: OwnedSemaphorePermit,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Frame {
    Ready {
        cursor: String,
    },
    ResumeUnavailable,
    Event {
        cursor: String,
        event: Event,
        sequence: Option<String>,
    },
}

impl Client {
    /// Receive published and updated notifications until the future is cancelled or errors.
    ///
    /// A failed callback stops the watch and leaves that event eligible for replay. Returning
    /// success saves its event ID and cursor before acknowledging it to utu-noti.
    pub async fn watch<F, Fut, E>(&self, handler: F) -> Result<()>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
    {
        self.watch_with_options(WatchOptions::default(), handler)
            .await
    }

    /// Select callbacks by video event type. Skipped events are saved and ACKed
    /// in sequence, and list change hints still invalidate cached video lists.
    pub async fn watch_with_options<F, Fut, E>(
        &self,
        options: WatchOptions,
        mut handler: F,
    ) -> Result<()>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
    {
        self.watch_internal(
            options,
            |event, _| {
                let future = (event.kind != EventKind::ChannelListChanged).then(|| handler(event));
                async move {
                    if let Some(future) = future {
                        future.await?;
                    }
                    Ok::<(), E>(())
                }
            },
            |_| {},
        )
        .await
    }

    /// Like `watch`, with socket lifecycle observations and the time a frame
    /// reached the SDK. The handler also receives channel list change hints.
    /// Keep the synchronous observer short as it runs on the watch task.
    pub async fn watch_with_observer<F, Fut, E, O>(&self, handler: F, observer: O) -> Result<()>
    where
        F: FnMut(Event, DateTime<Utc>) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        O: FnMut(WatchStatus<'_>),
    {
        self.watch_internal(WatchOptions::default(), handler, observer)
            .await
    }

    async fn watch_internal<F, Fut, E, O>(
        &self,
        options: WatchOptions,
        handler: F,
        observer: O,
    ) -> Result<()>
    where
        F: FnMut(Event, DateTime<Utc>) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        O: FnMut(WatchStatus<'_>),
    {
        let consumer_stream = options.consumer_id.is_some() || options.event_types.is_some();
        let consumer_id = checked_consumer(options.consumer_id.as_deref())?;
        let types = options.event_types.as_deref();
        if let Some(types) = types {
            check_event_types(types)?;
        }
        let session = self.session(self.deadline()).await?;
        let watch = async {
            let stream = self
                .0
                .store
                .lock_stream(
                    session.identity.clone(),
                    consumer_stream.then_some(consumer_id),
                )
                .await?;
            let mut selection = None;
            if let Some(types) = types {
                let configured = self.register_event_consumer(consumer_id, types).await?;
                let state = stream.state().await?;
                if state.cursor.is_none() && !state.rebuilding {
                    stream
                        .set(StreamState {
                            cursor: Some(configured.resume_cursor.clone()),
                            ..StreamState::default()
                        })
                        .await?;
                }
                selection = Some(configured);
            }
            let mut hooks = WatchHooks {
                handler,
                observer,
                selection,
                rebuild: None,
            };
            self.watch_loop(&session, &stream, &mut hooks).await
        };
        tokio::select! {
            biased;
            _ = session.revoked.cancelled() => Err(revoked()),
            result = watch => result,
        }
    }

    async fn watch_loop<F, Fut, E, O>(
        &self,
        session: &Arc<Session>,
        stream: &Stream,
        hooks: &mut WatchHooks<F, O>,
    ) -> Result<()>
    where
        F: FnMut(Event, DateTime<Utc>) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        O: FnMut(WatchStatus<'_>),
    {
        let mut attempt = 0;
        loop {
            let start = Instant::now();
            let result = match self.connect(session).await {
                Ok(socket) => self.connected(session, stream, socket, hooks).await,
                Err(error) => Err(error),
            };
            let error = match result {
                Ok(()) => {
                    attempt = 0;
                    continue;
                }
                Err(error) => error,
            };
            if error.status == Some(401) {
                self.invalidate(session);
                return Err(error);
            }
            let retryable = error.retryable()
                || error.code == "WS_CONNECTION_LIMIT"
                || (error.status == Some(403) && error.retry_at.is_some());
            if !retryable {
                return Err(error);
            }
            if start.elapsed() >= HEARTBEAT_TIMEOUT {
                attempt = 0;
            }
            let delay = error
                .retry_at
                .map(retry_delay)
                .unwrap_or_else(|| jitter(attempt));
            (hooks.observer)(WatchStatus::Reconnecting {
                error: &error,
                delay,
            });
            sleep(delay).await;
            attempt = attempt.saturating_add(1);
        }
    }

    async fn connect(&self, session: &Arc<Session>) -> Result<Socket> {
        let transport = &self.0.transport;
        let mut url = transport
            .base
            .join("/v1/ws")
            .map_err(|_| Error::new("INVALID_CONFIG"))?;
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|_| Error::new("INVALID_CONFIG"))?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| Error::new("INVALID_CONFIG"))?;
        if let Some(auth) = &transport.authorization {
            request.headers_mut().insert(AUTHORIZATION, auth.clone());
        }
        let deadline = after(transport.connect_timeout);
        session
            .account
            .pacer
            .acquire(transport.interval, deadline)
            .await?;
        session.guard()?;
        let config = WebSocketConfig::default()
            .max_frame_size(Some(QUEUE_BYTES))
            .max_message_size(Some(QUEUE_BYTES));
        let sent = chrono::Utc::now();
        match timeout_at(
            deadline,
            connect_async_with_config(request, Some(config), true),
        )
        .await
        {
            Ok(Ok((socket, _))) => Ok(socket),
            Ok(Err(SocketError::Http(response))) => {
                let (parts, body) = response.into_parts();
                let status = parts.status.as_u16();
                if matches!(status, 301 | 302 | 303 | 307 | 308) {
                    return Err(Error::new("REDIRECT_BLOCKED").status(status));
                }
                let response = Response {
                    status,
                    headers: parts.headers,
                    body: body.unwrap_or_default(),
                    sent,
                    received: chrono::Utc::now(),
                };
                Err(self.problem(&response, session))
            }
            Ok(Err(SocketError::Tls(_))) => Err(Error::new("TLS_ERROR")),
            Ok(Err(SocketError::Protocol(_) | SocketError::Url(_))) => {
                Err(Error::new("PROTOCOL_ERROR"))
            }
            Ok(Err(_)) => Err(network()),
            Err(_) => Err(Error::timeout()),
        }
    }

    async fn connected<F, Fut, E, O>(
        &self,
        session: &Arc<Session>,
        stream: &Stream,
        socket: Socket,
        hooks: &mut WatchHooks<F, O>,
    ) -> Result<()>
    where
        F: FnMut(Event, DateTime<Utc>) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        O: FnMut(WatchStatus<'_>),
    {
        let (writer, mut reader) = socket.split();
        let writer = Mutex::new(writer);
        let state = stream.state().await?;
        let cursor = state.resume_cursor();
        if cursor.is_some_and(|cursor| self.0.transport.contains_key(cursor)) {
            return Err(Error::storage());
        }
        send(
            &writer,
            Message::text(json!({ "type": "resume", "cursor": cursor }).to_string()),
        )
        .await?;
        let (frame, _) = timeout(Duration::from_secs(10), self.frame(&writer, &mut reader))
            .await
            .map_err(|_| Error::timeout())??;
        let anchor = match frame {
            Frame::ResumeUnavailable => {
                hooks.rebuild = None;
                (hooks.observer)(WatchStatus::ResumeUnavailable);
                stream
                    .set(StreamState {
                        rebuilding: true,
                        ..StreamState::default()
                    })
                    .await?;
                if cursor.is_some() {
                    return Ok(());
                }
                return Err(network());
            }
            Frame::Ready { cursor: ready }
                if !ready.is_empty() && cursor.is_none_or(|cursor| ready == cursor) =>
            {
                if state.rebuilding {
                    stream
                        .set(StreamState {
                            rebuilding: true,
                            anchor: Some(ready.clone()),
                            ..StreamState::default()
                        })
                        .await?;
                    Some(ready)
                } else {
                    stream
                        .set(StreamState {
                            cursor: Some(ready),
                            ..StreamState::default()
                        })
                        .await?;
                    None
                }
            }
            _ => return Err(protocol()),
        };
        (hooks.observer)(WatchStatus::Ready {
            rebuilding: anchor.is_some(),
        });
        let (tx, rx) = mpsc::channel(QUEUE_EVENTS);
        let consumer = self.consume(session, stream, &writer, rx, anchor, hooks);
        let receiver = self.receive(&writer, &mut reader, tx);
        tokio::select! {
            biased;
            result = consumer => result,
            result = receiver => result,
        }
    }

    async fn receive(
        &self,
        writer: &Writer,
        reader: &mut Reader,
        tx: mpsc::Sender<Queued>,
    ) -> Result<()> {
        let size_limit = Arc::new(Semaphore::new(QUEUE_BYTES));
        loop {
            let (frame, bytes) = self.frame(writer, reader).await?;
            let Frame::Event {
                cursor,
                event,
                sequence,
            } = frame
            else {
                return Err(protocol());
            };
            if cursor.is_empty() || !event.valid() {
                return Err(protocol());
            }
            let budget = Arc::clone(&size_limit)
                .try_acquire_many_owned(bytes as u32)
                .map_err(|_| network())?;
            tx.try_send(Queued {
                cursor,
                event,
                sequence,
                received_at: Utc::now(),
                _buffer_bytes: budget,
            })
            .map_err(|_| network())?;
        }
    }

    async fn consume<F, Fut, E, O>(
        &self,
        session: &Arc<Session>,
        stream: &Stream,
        writer: &Writer,
        mut rx: mpsc::Receiver<Queued>,
        anchor: Option<String>,
        hooks: &mut WatchHooks<F, O>,
    ) -> Result<()>
    where
        F: FnMut(Event, DateTime<Utc>) -> Fut,
        Fut: Future<Output = std::result::Result<(), E>>,
        O: FnMut(WatchStatus<'_>),
    {
        if let Some(anchor) = anchor {
            self.rebuild(session, &anchor, &mut hooks.rebuild).await?;
            session.guard()?;
            stream
                .set(StreamState {
                    cursor: Some(anchor),
                    ..StreamState::default()
                })
                .await?;
            hooks.rebuild = None;
        }
        while let Some(Queued {
            cursor,
            event,
            sequence,
            received_at,
            _buffer_bytes: budget,
        }) = rx.recv().await
        {
            drop(budget);
            let duplicate = stream.seen(event.event_id.clone()).await?;
            session.guard()?;
            let deliver = if let Some(selection) = &hooks.selection {
                let seq = sequence
                    .and_then(|sequence| sequence.parse::<u64>().ok())
                    .filter(|sequence| *sequence > 0)
                    .ok_or_else(protocol)?;
                selection.delivers(event.kind, seq)
            } else {
                true
            };
            if !duplicate && deliver {
                (hooks.handler)(event.clone(), received_at)
                    .await
                    .map_err(|_| Error::new("HANDLER_ERROR"))?;
            }
            session.guard()?;
            let event_id = event.event_id.clone();
            stream.complete(cursor.clone(), event, duplicate).await?;
            session.guard()?;
            if let Err(error) = send(
                writer,
                Message::text(json!({ "type": "ack", "cursor": cursor }).to_string()),
            )
            .await
            {
                (hooks.observer)(WatchStatus::AcknowledgementFailed {
                    event_id: &event_id,
                    error: &error,
                });
                return Err(error);
            }
            (hooks.observer)(WatchStatus::Acknowledged {
                event_id: &event_id,
                duplicate,
            });
        }
        Err(network())
    }

    async fn rebuild(
        &self,
        session: &Arc<Session>,
        anchor: &str,
        progress: &mut Option<Rebuild>,
    ) -> Result<()> {
        if progress
            .as_ref()
            .is_none_or(|current| current.anchor != anchor)
        {
            *progress = Some(Rebuild {
                anchor: anchor.to_owned(),
                pending: None,
            });
            sleep(Duration::from_secs_f64(rand::random::<f64>() * 5.0)).await;
        }
        let progress = progress.as_mut().unwrap();
        while progress.pending.is_none() {
            match self.subscriptions(session, self.deadline()).await {
                Ok(subscriptions) => {
                    progress.pending = Some(
                        subscriptions
                            .into_iter()
                            .map(|item| item.channel_id)
                            .collect(),
                    );
                }
                Err(error) => sleep(rebuild_delay(error)?).await,
            }
        }
        let pending = progress.pending.as_mut().unwrap();
        while !pending.is_empty() {
            let batch: Vec<_> = pending.iter().take(2).cloned().collect();
            let mut requests = stream::iter(batch)
                .map(|channel| async move {
                    let result = self.rebuild_channel(session, &channel).await;
                    (channel, result)
                })
                .buffer_unordered(2);
            let mut delay = None;
            while let Some((channel, result)) = requests.next().await {
                match result {
                    Ok(()) => pending.retain(|item| item != &channel),
                    Err(error) => delay = delay.max(Some(rebuild_delay(error)?)),
                }
            }
            if let Some(delay) = delay {
                sleep(delay).await;
            }
        }
        Ok(())
    }

    async fn rebuild_channel(&self, session: &Arc<Session>, channel: &str) -> Result<()> {
        match self.videos(session, channel, true, self.deadline()).await {
            Ok(Videos::Ready(_)) => Ok(()),
            Ok(Videos::Pending(pending)) => {
                let mut error = Error::new("LIST_REFRESH_PENDING").status(202);
                error.retry_at = Some(pending.retry_at);
                Err(error)
            }
            Err(error) if error.code == "CHANNEL_NOT_FOUND" => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn frame(&self, writer: &Writer, reader: &mut Reader) -> Result<(Frame, usize)> {
        loop {
            let message = timeout(HEARTBEAT_TIMEOUT, reader.next())
                .await
                .map_err(|_| Error::timeout())?
                .ok_or_else(network)?;
            match message {
                Ok(Message::Text(text)) => {
                    let value: Value = serde_json::from_str(&text).map_err(|_| protocol())?;
                    if !self.0.transport.clean(&value) {
                        return Err(protocol());
                    }
                    let frame = serde_json::from_value(value).map_err(|_| protocol())?;
                    return Ok((frame, text.len()));
                }
                Ok(Message::Ping(data)) => send(writer, Message::Pong(data)).await?,
                Ok(Message::Pong(_)) => {}
                Ok(Message::Close(Some(close))) => {
                    return Err(match close.code {
                        CloseCode::Policy if close.reason == "API key is no longer authorized" => revoked(),
                        CloseCode::Protocol | CloseCode::Unsupported | CloseCode::Invalid | CloseCode::Policy => protocol(),
                        _ => network(),
                    });
                }
                Err(SocketError::Protocol(
                    tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
                )) => return Err(network()),
                Err(SocketError::Protocol(_) | SocketError::Utf8(_)) | Ok(Message::Binary(_) | Message::Frame(_)) => {
                    return Err(protocol());
                }
                _ => return Err(network()),
            }
        }
    }
}

fn rebuild_delay(error: Error) -> Result<Duration> {
    if matches!(
        error.code.as_str(),
        "LIST_RATE_LIMIT" | "LIST_REFRESH_PENDING"
    ) {
        return Ok(error
            .retry_at
            .map(retry_delay)
            .unwrap_or(Duration::from_secs(1))
            .max(Duration::from_millis(50)));
    }
    Err(error)
}

async fn send(writer: &Writer, message: Message) -> Result<()> {
    timeout(Duration::from_secs(5), async {
        writer.lock().await.send(message).await
    })
    .await
    .map_err(|_| Error::timeout())?
    .map_err(|_| network())
}

fn network() -> Error {
    Error::new("NETWORK_ERROR")
}

fn protocol() -> Error {
    Error::new("PROTOCOL_ERROR")
}
