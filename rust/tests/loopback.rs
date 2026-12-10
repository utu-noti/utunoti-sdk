use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, Method};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::get};
use chrono::{TimeDelta, Utc};
use futures_util::future::try_join_all;
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use utunoti_sdk::{
    Client, EventKind, PullEventsOptions, VideoChangeOperation, VideoPageResult, Videos,
    WatchOptions,
};

const CHANNEL: &str = "UC0000000000000000000001";
const OTHER_CHANNEL: &str = "UC0000000000000000000002";
const KEY: &str = "synthetic-first-credential";
const ROTATED: &str = "synthetic-rotated-credential";
const OTHER: &str = "synthetic-other-credential";
const ETAG: &str = "W/\"fixture-list\"";

#[derive(Clone)]
struct Call {
    path: String,
    etag: Option<String>,
    arrived: Instant,
}

#[derive(Default)]
struct StateData {
    environment: String,
    calls: Mutex<Vec<Call>>,
    video_requests: AtomicUsize,
    usage_requests: AtomicUsize,
    subscription_mode: AtomicUsize,
    rebuild_retry: Mutex<Option<Instant>>,
    rebuilt_resume: Mutex<Option<Instant>>,
    behavior: AtomicUsize,
    auth_redirect: AtomicBool,
    resumes: Mutex<Vec<Value>>,
    acks: Mutex<Vec<Value>>,
    recovery_requests: Mutex<Vec<Value>>,
    recovery_confirmed: AtomicBool,
}

struct Fixture {
    data: Arc<StateData>,
    cache: TempDir,
    base: String,
    server: JoinHandle<()>,
}

impl Fixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let data = Arc::new(StateData {
            environment: base.clone(),
            ..StateData::default()
        });
        let app = Router::new()
            .route("/v1/ws", get(watch))
            .fallback(rest)
            .with_state(data.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            data,
            cache: tempfile::tempdir().unwrap(),
            base,
            server,
        }
    }

    fn client(&self, key: &str, rate: f64, budget: Duration) -> Client {
        Client::builder()
            .base_url(&self.base)
            .api_key(key)
            .cache_dir(self.cache.path())
            .timeout(budget)
            .requests_per_second(rate)
            .build()
            .unwrap()
    }

    fn videos(&self) -> Vec<Call> {
        self.data
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.path.ends_with("/videos"))
            .cloned()
            .collect()
    }

    fn database(&self) -> Connection {
        Connection::open(self.cache.path().join("rust-state.sqlite3")).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn rest(State(data): State<Arc<StateData>>, request: Request) -> Response {
    let path = request.uri().path();
    let etag = request
        .headers()
        .get("if-none-match")
        .map(|value| value.to_str().unwrap().into());
    data.calls.lock().unwrap().push(Call {
        path: path.into(),
        etag,
        arrived: Instant::now(),
    });
    let owner = match request.headers().get("authorization").and_then(|header| header.to_str().ok())
        .and_then(|raw| raw.strip_prefix("Bearer "))
    {
        Some(KEY | ROTATED) => "a",
        Some(OTHER) => "b",
        _ => return (axum::http::StatusCode::UNAUTHORIZED, Json(json!({
            "code": "API_KEY_REQUIRED", "registration_url": "https://membership.example.invalid/login"
        }))).into_response(),
    };
    match path {
        "/v1/me" if data.auth_redirect.load(Ordering::SeqCst) => (
            axum::http::StatusCode::TEMPORARY_REDIRECT, [("location", "/v1/elsewhere")]
        ).into_response(),
        "/v1/me" => Json(json!({
            "environment_id": data.environment, "account_id": owner, "notification_stream_id": "stream"
        })).into_response(),
        "/v1/subscriptions" => subscription_list(&data, owner, request.headers()),
        "/v1/events/consumer" | "/v1/events/pull" | "/v1/events/ack" => recovery(&data, owner, request).await,
        "/v1/channels/resolve" => problem(503, "SERVICE_UNAVAILABLE", None),
        "/v1/usage" => {
            let count = data.usage_requests.fetch_add(1, Ordering::SeqCst);
            if count == 0 && data.behavior.load(Ordering::SeqCst) == 3 {
                return problem(503, "SERVICE_UNAVAILABLE", Some("0"));
            }
            let now = Utc::now();
            Json(json!({
                "phase": "beta", "window_start": now - TimeDelta::minutes(10),
                "reset_at": now + TimeDelta::minutes(50), "observed_at": now,
                "limit": 60, "used": 2, "remaining": 58
            })).into_response()
        }
        _ if path.ends_with("/videos/page") => {
            assert!(request.headers().get("if-none-match").is_none());
            let cursor = request.uri().query().and_then(|query| {
                url::form_urlencoded::parse(query.as_bytes()).find(|(key, _)| key == "cursor")
            }).map(|(_, value)| value);
            match cursor.as_deref() {
                Some("stale") => problem(409, "LIST_REVISION_CHANGED", None),
                Some("pending") => problem(202, "LIST_REFRESH_PENDING", Some("12")),
                token if token.is_none_or(|token| {
                    token == "page+/=" || (token.len() == 12 * 1024 && token.bytes().all(|byte| byte == b'a'))
                }) => Json(json!({
                    "channel_id": CHANNEL, "items": [], "history_status": "ready",
                    "next_cursor": cursor.is_none().then_some("page+/="), "change_cursor": "changes-start"
                })).into_response(),
                other => panic!("unexpected catalog cursor {other:?}"),
            }
        }
        _ if path.ends_with("/video-changes") => {
            match request.uri().query() {
                Some("cursor=expired") => problem(410, "CATALOG_CURSOR_EXPIRED", None),
                Some("cursor=changes-start") => Json(json!({
                    "channel_id": CHANNEL, "items": [{
                        "sequence": "9007199254740993", "video_id": "00000000001", "operation": "remove",
                        "reason": "unavailable", "item": null,
                    }], "next_cursor": "changes-next", "has_more": false, "refresh_required": true,
                })).into_response(),
                other => panic!("unexpected changes query {other:?}"),
            }
        }
        _ if path.ends_with("/videos") => {
            let channel = path.split('/').nth(3).unwrap();
            let mode = data.behavior.load(Ordering::SeqCst);
            let count = data.video_requests.fetch_add(1, Ordering::SeqCst);
            match mode {
                1 => return (
                    axum::http::StatusCode::ACCEPTED, [("retry-after", "2")],
                    Json(json!({ "code": "LIST_REFRESH_PENDING", "retry_at": Utc::now() + TimeDelta::seconds(1) }))
                ).into_response(),
                2 if count == 0 => return problem(403, "LIST_RATE_LIMIT", Some("3")),
                4 => sleep(Duration::from_millis(130)).await,
                6 if channel == OTHER_CHANNEL => {
                    let mut retry = data.rebuild_retry.lock().unwrap();
                    if retry.is_none() {
                        *retry = Some(Instant::now() + Duration::from_secs(3));
                        return minute_limited(TimeDelta::seconds(3));
                    }
                }
                _ => {}
            }
            list_response(request.headers(), channel, count)
        }
        _ => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
}

fn subscription_list(data: &StateData, owner: &str, headers: &HeaderMap) -> Response {
    let mode = data.subscription_mode.load(Ordering::SeqCst);
    match mode {
        0 => return Json(json!({"items": []})).into_response(),
        3 if owner == "a" => return minute_limited(TimeDelta::seconds(12)),
        5 => {
            data.subscription_mode.store(1, Ordering::SeqCst);
            return axum::http::StatusCode::NOT_MODIFIED.into_response();
        }
        _ => {}
    }
    let etag = if mode == 2 {
        "W/\"subscriptions-v2\""
    } else {
        "W/\"subscriptions-v1\""
    };
    if headers
        .get("if-none-match")
        .is_some_and(|value| value == etag)
        && mode != 4
    {
        return (axum::http::StatusCode::NOT_MODIFIED, [("etag", etag)]).into_response();
    }
    let mut items = Vec::new();
    if owner == "a" {
        for channel in [CHANNEL, OTHER_CHANNEL] {
            items.push(json!({
                "channel_id": channel, "title": if mode == 2 { "renamed" } else { "fixture" },
                "subscribed_at": "2026-01-01T00:00:00Z",
            }));
        }
    }
    let mut response = Json(json!({"items": items})).into_response();
    if mode != 4 {
        response.headers_mut().insert("etag", etag.parse().unwrap());
    }
    response
}

fn minute_limited(delay: TimeDelta) -> Response {
    (
        axum::http::StatusCode::FORBIDDEN,
        [("retry-after", "60")],
        Json(json!({
            "code": "LIST_RATE_LIMIT", "rate_limit_scope": "account_minute",
            "retry_at": Utc::now() + delay,
        })),
    )
        .into_response()
}

#[tokio::test]
async fn subscriptions_revalidate_and_share_only_the_account_minute_cooldown() {
    let fixture = Fixture::start().await;
    let first = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let rotated = fixture.client(ROTATED, 100.0, Duration::from_secs(2));
    let other = fixture.client(OTHER, 100.0, Duration::from_secs(2));
    fixture.data.subscription_mode.store(5, Ordering::SeqCst);
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "fixture"
    );
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "fixture"
    );
    fixture.data.subscription_mode.store(2, Ordering::SeqCst);
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "renamed"
    );
    assert_eq!(
        rotated.list_subscriptions().await.unwrap()[0].title,
        "renamed"
    );
    fixture.data.subscription_mode.store(4, Ordering::SeqCst);
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "fixture"
    );
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "fixture"
    );

    fixture.data.behavior.store(2, Ordering::SeqCst);
    let video_limit = first.get_videos(CHANNEL).await.unwrap_err();
    assert_eq!(video_limit.code, "LIST_RATE_LIMIT");
    assert_eq!(
        first.list_subscriptions().await.unwrap()[0].title,
        "fixture"
    );

    fixture.data.subscription_mode.store(3, Ordering::SeqCst);
    let limit = first.list_subscriptions().await.unwrap_err();
    assert_eq!(limit.status, Some(403));
    assert!(limit.retry_at.unwrap() < Utc::now() + TimeDelta::seconds(13));
    assert_eq!(
        rotated.get_account_quota().await.unwrap_err().retry_at,
        limit.retry_at
    );
    assert!(other.list_subscriptions().await.unwrap().is_empty());

    let calls = fixture.data.calls.lock().unwrap();
    assert!(!calls.iter().any(|call| call.path == "/v1/usage"));
    let validators: Vec<_> = calls
        .iter()
        .filter(|call| call.path == "/v1/subscriptions")
        .map(|call| call.etag.as_deref())
        .collect();
    assert_eq!(
        validators,
        [
            None,
            None,
            Some("W/\"subscriptions-v1\""),
            Some("W/\"subscriptions-v1\""),
            None,
            Some("W/\"subscriptions-v2\""),
            None,
            None,
            None,
            None,
        ]
    );
}

fn list_response(headers: &HeaderMap, channel: &str, version: usize) -> Response {
    let expires_at = (Utc::now() + TimeDelta::hours(1)).to_rfc3339();
    let cache = [
        ("cache-control", "private, max-age=60"),
        ("utunoti-data-expires-at", expires_at.as_str()),
        ("etag", ETAG),
    ];
    if headers
        .get("if-none-match")
        .is_some_and(|value| value == ETAG)
    {
        return (axum::http::StatusCode::NOT_MODIFIED, cache).into_response();
    }
    (
        cache,
        Json(json!({
            "channel_id": channel,
            "items": [{
                "video_id": format!("video-{version}"), "title": "fixture",
                "published_at": Utc::now(), "url": "https://example.invalid/watch"
            }],
        })),
    )
        .into_response()
}

fn problem(status: u16, code: &str, retry: Option<&str>) -> Response {
    let mut response = (
        axum::http::StatusCode::from_u16(status).unwrap(),
        Json(json!({"code": code})),
    )
        .into_response();
    if let Some(retry) = retry {
        response
            .headers_mut()
            .insert("retry-after", retry.parse().unwrap());
    }
    response
}

#[tokio::test]
async fn catalog_paging_uses_fresh_requests_and_typed_responses() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 100.0, Duration::from_secs(5));
    let VideoPageResult::Ready(first) = client.get_video_page(CHANNEL, None).await.unwrap() else {
        panic!("expected a catalog page");
    };
    assert_eq!(first.next_cursor.as_deref(), Some("page+/="));
    let VideoPageResult::Ready(last) = client.get_video_page(CHANNEL, first.next_cursor.as_deref()).await.unwrap() else {
        panic!("expected a catalog page");
    };
    assert_eq!(last.next_cursor, None);
    let missing_cursor = "a".repeat(12 * 1024);
    let VideoPageResult::Ready(empty) = client.get_video_page(CHANNEL, Some(&missing_cursor)).await.unwrap() else {
        panic!("expected an empty catalog page");
    };
    assert!(empty.items.is_empty());
    assert_eq!(empty.next_cursor, None);
    assert_eq!(empty.change_cursor, first.change_cursor);
    let changes = client.get_video_changes(CHANNEL, &first.change_cursor).await.unwrap();
    assert!(changes.refresh_required);
    assert_eq!(changes.items[0].operation, VideoChangeOperation::Remove);
    assert_eq!(changes.items[0].sequence, "9007199254740993");
    let VideoPageResult::Pending(pending) = client.get_video_page(CHANNEL, Some("pending")).await.unwrap() else {
        panic!("expected a pending catalog response");
    };
    assert!(pending.retry_at > Utc::now() + TimeDelta::seconds(10));
    let stale = client.get_video_page(CHANNEL, Some("stale")).await.unwrap_err();
    assert_eq!(stale.status, Some(409));
    assert_eq!(stale.code, "LIST_REVISION_CHANGED");
    let expired = client.get_video_changes(CHANNEL, "expired").await.unwrap_err();
    assert_eq!(expired.status, Some(410));
    assert_eq!(expired.code, "CATALOG_CURSOR_EXPIRED");
}

#[tokio::test]
async fn network_requests_are_steady_across_verified_clients() {
    let fixture = Fixture::start().await;
    let first = fixture.client(KEY, 4.0, Duration::from_secs(6));
    let second = fixture.client(ROTATED, 4.0, Duration::from_secs(6));
    assert_eq!(first.me().await.unwrap(), second.me().await.unwrap());
    let work = (0..7).map(|n| {
        let client = if n % 2 == 0 { &first } else { &second };
        client.list_subscriptions()
    });
    let cancelled = timeout(Duration::from_millis(25), first.get_account_quota());
    let (lists, cancel_result) = tokio::join!(try_join_all(work), cancelled);
    assert_eq!(lists.unwrap().len(), 7);
    assert!(cancel_result.is_err());
    let calls = fixture.data.calls.lock().unwrap();
    assert!(!calls.iter().any(|call| call.path == "/v1/usage"));
    let network: Vec<_> = calls
        .iter()
        .filter(|call| call.path == "/v1/subscriptions")
        .collect();
    assert!(
        network
            .windows(2)
            .all(|pair| pair[1].arrived - pair[0].arrived >= Duration::from_millis(220))
    );
}

#[tokio::test]
async fn cached_data_is_revalidated_and_partitioned_by_account() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let first = client.get_videos(CHANNEL).await.unwrap();
    assert_eq!(first, client.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos().len(), 1);
    let db = fixture.database();
    db.execute("UPDATE video_cache SET soft=0", []).unwrap();
    assert_eq!(first, client.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos()[1].etag.as_deref(), Some(ETAG));

    let rotated = fixture.client(ROTATED, 100.0, Duration::from_secs(2));
    assert_eq!(first, rotated.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos().len(), 2);
    let outsider = fixture.client(OTHER, 100.0, Duration::from_secs(2));
    let other = outsider.get_videos(CHANNEL).await.unwrap();
    assert_ne!(other, first);
    assert_eq!(fixture.videos()[2].etag, None);

    db.execute("UPDATE video_cache SET hard=0 WHERE account='a'", [])
        .unwrap();
    let refreshed = client.get_videos(CHANNEL).await.unwrap();
    assert_ne!(refreshed, first);
    assert_eq!(fixture.videos()[3].etag, None);
    assert_eq!(other, outsider.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos().len(), 4);
}

#[tokio::test]
async fn overlapping_list_waiters_survive_cancellation() {
    let fixture = Fixture::start().await;
    fixture.data.behavior.store(4, Ordering::SeqCst);
    let client = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let first = timeout(Duration::from_millis(60), client.get_videos(CHANNEL));
    let second = client.get_videos(CHANNEL);
    let (discarded, result) = tokio::join!(first, second);
    assert!(discarded.is_err());
    assert!(matches!(result.unwrap(), Videos::Ready(_)));
    assert_eq!(fixture.videos().len(), 1);
}

#[tokio::test]
async fn pending_is_typed_and_rate_limits_apply_to_other_clients() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 10.0, Duration::from_millis(600));
    fixture.data.behavior.store(1, Ordering::SeqCst);
    let result = client.get_videos(CHANNEL).await.unwrap();
    let Videos::Pending(pending) = result else {
        panic!("expected a pending result");
    };
    assert!(pending.retry_at - Utc::now() >= TimeDelta::milliseconds(1700));
    assert_eq!(fixture.videos().len(), 1);

    fixture.data.behavior.store(2, Ordering::SeqCst);
    fixture.data.video_requests.store(0, Ordering::SeqCst);
    let peer = fixture.client(ROTATED, 10.0, Duration::from_millis(550));
    assert_eq!(client.me().await.unwrap(), peer.me().await.unwrap());
    let (one, two) = tokio::join!(client.get_videos(CHANNEL), peer.get_videos(OTHER_CHANNEL));
    let one = one.unwrap_err();
    let two = two.unwrap_err();
    assert_eq!(one.code, "LIST_RATE_LIMIT");
    assert_eq!(one, two);
    assert_eq!(one.status, Some(403));
    assert!(one.retry_at.is_some());
    assert_eq!(fixture.videos().len(), 2);
}

#[tokio::test]
async fn retries_get_but_does_not_retry_post() {
    let fixture = Fixture::start().await;
    fixture.data.behavior.store(3, Ordering::SeqCst);
    let client = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let quota = client.get_account_quota().await.unwrap();
    assert_eq!(
        (
            quota.phase.as_str(),
            quota.limit,
            quota.used,
            quota.remaining
        ),
        ("beta", 60, 2, 58)
    );
    assert!(quota.window_start < quota.observed_at && quota.observed_at < quota.reset_at);
    assert_eq!(fixture.data.usage_requests.load(Ordering::SeqCst), 2);
    let error = client.resolve_channel(CHANNEL).await.unwrap_err();
    assert_eq!(error.status, Some(503));
    let calls = fixture.data.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path == "/v1/channels/resolve")
            .count(),
        1
    );
}

#[tokio::test]
async fn blocks_redirects_and_keeps_registration_guidance() {
    let fixture = Fixture::start().await;
    let anonymous = fixture.client("", 100.0, Duration::from_secs(2));
    let error = anonymous.me().await.unwrap_err();
    assert_eq!(error.code, "API_KEY_REQUIRED");
    assert_eq!(
        error.registration_url.as_deref(),
        Some("https://membership.example.invalid/login")
    );
    fixture.data.auth_redirect.store(true, Ordering::SeqCst);
    let client = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let error = client.me().await.unwrap_err();
    assert_eq!(error.code, "REDIRECT_BLOCKED");
    assert_eq!(error.status, Some(307));
    assert_eq!(fixture.data.calls.lock().unwrap().len(), 2);
    let invalid = Client::builder()
        .base_url("http://example.invalid")
        .api_key(KEY)
        .build();
    assert!(invalid.is_err());
}

async fn watch(
    State(data): State<Arc<StateData>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    assert_eq!(
        headers.get("authorization").unwrap(),
        "Bearer synthetic-first-credential"
    );
    if data.behavior.load(Ordering::SeqCst) == 5 {
        return upgrade.on_upgrade(move |socket| filtered_watch(data, socket));
    }
    if data.behavior.load(Ordering::SeqCst) == 6 {
        return upgrade.on_upgrade(move |socket| rebuilding_watch(data, socket));
    }
    upgrade.on_upgrade(move |mut socket| async move {
        let resume = read_json(&mut socket).await;
        let first = {
            let mut resumes = data.resumes.lock().unwrap();
            resumes.push(resume);
            resumes.len() == 1
        };
        send_json(&mut socket, json!({"type":"ready","cursor":"base"})).await;
        send_json(
            &mut socket,
            json!({
                "type":"event", "cursor":"published", "event": {
                    "type":"video.published", "channel_id":CHANNEL, "event_id":"publication",
                    "observed_at":Utc::now(), "video_id":"synthetic", "published_at":Utc::now()
                }
            }),
        )
        .await;
        if first {
            assert!(!matches!(socket.recv().await, Some(Ok(Message::Text(_)))));
            return;
        }
        let ack = read_json(&mut socket).await;
        data.acks.lock().unwrap().push(ack);
        send_json(
            &mut socket,
            json!({
                "type":"event", "cursor":"changed", "event": {
                    "type":"channel.list_changed", "channel_id":CHANNEL, "event_id":"change",
                    "observed_at":Utc::now(), "list_version":"next"
                }
            }),
        )
        .await;
        let ack = read_json(&mut socket).await;
        data.acks.lock().unwrap().push(ack);
        while socket.recv().await.is_some_and(|message| message.is_ok()) {}
    })
}

async fn rebuilding_watch(data: Arc<StateData>, mut socket: WebSocket) {
    let resume = read_json(&mut socket).await;
    let connection = {
        let mut resumes = data.resumes.lock().unwrap();
        resumes.push(resume);
        resumes.len()
    };
    match connection {
        1 => {
            send_json(&mut socket, json!({"type": "ready", "cursor": "expired"})).await;
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
        2 => {
            send_json(&mut socket, json!({"type": "resume_unavailable"})).await;
            return;
        }
        4 => *data.rebuilt_resume.lock().unwrap() = Some(Instant::now()),
        _ => {}
    }
    send_json(&mut socket, json!({"type": "ready", "cursor": "anchor"})).await;
    send_json(
        &mut socket,
        json!({
            "type": "event", "cursor": "recovered",
            "event": {
                "type": "video.published", "channel_id": CHANNEL, "event_id": "recovered-event",
                "observed_at": Utc::now(), "video_id": "synthetic", "published_at": Utc::now()
            }
        }),
    )
    .await;
    if connection == 3 {
        while data.rebuild_retry.lock().unwrap().is_none() {
            sleep(Duration::from_millis(5)).await;
        }
        sleep(Duration::from_millis(250)).await;
        let _ = socket.send(Message::Close(None)).await;
        return;
    }
    let ack = read_json(&mut socket).await;
    data.acks.lock().unwrap().push(ack);
    while socket.recv().await.is_some_and(|message| message.is_ok()) {}
}

#[tokio::test]
async fn rebuilding_resumes_the_same_anchor_during_the_minute_cooldown() {
    let fixture = Fixture::start().await;
    fixture.data.behavior.store(6, Ordering::SeqCst);
    fixture.data.subscription_mode.store(1, Ordering::SeqCst);
    let client = fixture.client(KEY, 100.0, Duration::from_millis(1250));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let captured = delivered.clone();
    let watch = client.watch(move |event| {
        captured.lock().unwrap().push(event.event_id);
        async { Ok::<(), ()>(()) }
    });
    let confirmed = async {
        while fixture.data.acks.lock().unwrap().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(20), async {
        tokio::select! {
            result = watch => panic!("watch ended: {result:?}"),
            () = confirmed => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(*delivered.lock().unwrap(), ["recovered-event"]);
    assert_eq!(
        fixture.data.acks.lock().unwrap().as_slice(),
        [json!({"type": "ack", "cursor": "recovered"})]
    );
    let resumes: Vec<_> = fixture
        .data
        .resumes
        .lock()
        .unwrap()
        .iter()
        .map(|frame| frame["cursor"].clone())
        .collect();
    assert_eq!(
        resumes,
        [Value::Null, json!("expired"), Value::Null, json!("anchor")]
    );
    let retry_at = fixture.data.rebuild_retry.lock().unwrap().unwrap();
    assert!(fixture.data.rebuilt_resume.lock().unwrap().unwrap() < retry_at);
    let calls = fixture.data.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path == "/v1/subscriptions")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path == format!("/v1/channels/{CHANNEL}/videos"))
            .count(),
        1
    );
    let other: Vec<_> = calls
        .iter()
        .filter(|call| call.path == format!("/v1/channels/{OTHER_CHANNEL}/videos"))
        .collect();
    assert_eq!(other.len(), 2);
    assert!(other[1].arrived >= retry_at);
}

async fn send_json(socket: &mut WebSocket, value: Value) {
    socket
        .send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

async fn read_json(socket: &mut WebSocket) -> Value {
    let Message::Text(text) = socket.recv().await.unwrap().unwrap() else {
        panic!("expected a text frame");
    };
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn failed_watch_handler_replays_and_list_change_invalidates() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let initial = client.get_videos(CHANNEL).await.unwrap();
    let result = timeout(
        Duration::from_secs(3),
        client.watch(|event| async move {
            assert_eq!(event.event_id, "publication");
            Err::<(), _>("sentinel failure")
        }),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code, "HANDLER_ERROR");
    assert!(fixture.data.acks.lock().unwrap().is_empty());

    let handled = Arc::new(Mutex::new(Vec::new()));
    let restarted = fixture.client(KEY, 100.0, Duration::from_secs(2));
    let delivered = handled.clone();
    let replay = restarted.watch_with_observer(
        move |event, received_at| {
            let delivered = delivered.clone();
            async move {
                assert!(event.observed_at <= received_at);
                delivered.lock().unwrap().push(event.event_id);
                Ok::<(), ()>(())
            }
        },
        |_| {},
    );
    let confirmed = async {
        while fixture.data.acks.lock().unwrap().len() != 2 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(4), async {
        tokio::select! {
            result = replay => panic!("watch ended: {result:?}"),
            () = confirmed => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *fixture.data.resumes.lock().unwrap(),
        [
            json!({"type":"resume","cursor":null}),
            json!({"type":"resume","cursor":"base"}),
        ]
    );
    assert_eq!(
        *fixture.data.acks.lock().unwrap(),
        [
            json!({"type":"ack","cursor":"published"}),
            json!({"type":"ack","cursor":"changed"}),
        ]
    );
    assert_eq!(*handled.lock().unwrap(), ["publication", "change"]);
    assert_eq!(initial, restarted.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos()[1].etag.as_deref(), Some(ETAG));
}

async fn recovery(data: &StateData, owner: &str, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 16_384).await.unwrap();
    let input: Value = serde_json::from_slice(&body).unwrap();
    let path = parts.uri.path();
    data.recovery_requests
        .lock()
        .unwrap()
        .push(json!({"path": path, "body": input}));
    match (parts.method, path) {
        (Method::PUT, "/v1/events/consumer") => {
            let mut enabled = json!({"video.published": "9007199254740992"});
            if input["event_types"] == json!(["video.published", "video.updated"]) {
                enabled["video.updated"] = json!("9007199254740996");
            }
            Json(json!({
                "consumer_id": input["consumer_id"], "resume_cursor": "registered",
                "enabled_after": enabled
            }))
            .into_response()
        }
        (Method::POST, "/v1/events/pull") => {
            assert_eq!(input["consumer_id"], "fixture");
            assert_eq!(input["limit"], 1);
            let cont =
                input["cursor"] == "signed-first" || data.recovery_confirmed.load(Ordering::SeqCst);
            let (id, cursor) = if cont {
                ("second", "signed-second")
            } else {
                ("first", "signed-first")
            };
            let now = Utc::now();
            Json(json!({
                "events": [{
                    "type": "video.published", "event_id": id, "channel_id": CHANNEL,
                    "video_id": "fixture-video", "published_at": now, "observed_at": now
                }],
                "next_cursor": cursor, "has_more": !cont,
                "gap": { "reason": "history_unavailable", "available_since": now - TimeDelta::days(7) }
            })).into_response()
        }
        (Method::POST, "/v1/events/ack") => {
            if input["consumer_id"] != "fixture"
                || owner != "a"
                || input["cursor"] != "signed-first"
            {
                return problem(403, "CURSOR_NOT_AUTHORIZED", None);
            }
            data.recovery_confirmed.store(true, Ordering::SeqCst);
            Json(json!({"confirmed": true})).into_response()
        }
        _ => problem(405, "METHOD_NOT_ALLOWED", None),
    }
}

async fn filtered_watch(data: Arc<StateData>, mut socket: WebSocket) {
    let resume = read_json(&mut socket).await;
    let index = {
        let mut resumes = data.resumes.lock().unwrap();
        resumes.push(resume.clone());
        resumes.len()
    };
    let cursor = match index {
        1 => "registered",
        2 => "hint",
        _ => panic!("unexpected reconnect"),
    };
    assert_eq!(resume, json!({"type":"resume","cursor":cursor}));
    send_json(&mut socket, json!({"type":"ready","cursor":cursor})).await;
    match index {
        1 => {
            deliver_event(
                &data,
                &mut socket,
                "skip",
                "video.updated",
                "9007199254740993",
                true,
            )
            .await;
            deliver_event(
                &data,
                &mut socket,
                "hint",
                "channel.list_changed",
                "9007199254740994",
                true,
            )
            .await;
            deliver_event(
                &data,
                &mut socket,
                "published",
                "video.published",
                "9007199254740995",
                false,
            )
            .await;
            assert!(!matches!(socket.recv().await, Some(Ok(Message::Text(_)))));
        }
        2 => {
            deliver_event(
                &data,
                &mut socket,
                "published",
                "video.published",
                "9007199254740995",
                true,
            )
            .await;
            deliver_event(
                &data,
                &mut socket,
                "activation",
                "video.updated",
                "9007199254740996",
                true,
            )
            .await;
            deliver_event(
                &data,
                &mut socket,
                "updated",
                "video.updated",
                "9007199254740997",
                true,
            )
            .await;
            while socket.recv().await.is_some_and(|message| message.is_ok()) {}
        }
        _ => unreachable!(),
    }
}

async fn deliver_event(
    data: &StateData,
    socket: &mut WebSocket,
    id: &str,
    kind: &str,
    seq: &str,
    expect_ack: bool,
) {
    let now = Utc::now();
    send_json(
        socket,
        json!({
            "type": "event", "cursor": id, "sequence": seq,
            "event": {"type":kind, "channel_id":CHANNEL, "event_id":id,
                      "observed_at":now, "video_id":"fixture-video", "published_at": now,
                      "list_version":"changed"}
        }),
    )
    .await;
    if expect_ack {
        let ack = read_json(socket).await;
        assert_eq!(ack, json!({"type":"ack","cursor":id}));
        data.acks.lock().unwrap().push(ack);
    }
}

#[tokio::test]
async fn filtered_watch_skips_before_activation_and_resumes_failed_callback() {
    let fixture = Fixture::start().await;
    fixture.data.behavior.store(5, Ordering::SeqCst);
    let client = fixture.client(KEY, 100.0, Duration::from_secs(5));
    client.get_videos(CHANNEL).await.unwrap();
    let options = |event_types| WatchOptions {
        consumer_id: Some("fixture".into()),
        event_types: Some(event_types),
    };
    let failed = client.watch_with_options(
        options(vec![EventKind::VideoPublished]),
        |event| async move {
            assert_eq!(event.event_id, "published");
            Err::<(), _>("fixture failure")
        },
    );
    assert_eq!(
        timeout(Duration::from_secs(5), failed)
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "HANDLER_ERROR"
    );

    let restarted = fixture.client(KEY, 100.0, Duration::from_secs(5));
    let handled = Arc::new(Mutex::new(Vec::new()));
    let delivered = handled.clone();
    let replay = restarted.watch_with_options(
        options(vec![EventKind::VideoPublished, EventKind::VideoUpdated]),
        move |event| {
            let delivered = delivered.clone();
            async move {
                delivered.lock().unwrap().push(event.event_id);
                Ok::<(), ()>(())
            }
        },
    );
    let confirmed = async {
        while fixture.data.acks.lock().unwrap().len() != 5 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = replay => panic!("watch ended: {result:?}"),
            () = confirmed => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(*handled.lock().unwrap(), ["published", "updated"]);
    assert_eq!(
        *fixture.data.recovery_requests.lock().unwrap(),
        [
            json!({"path":"/v1/events/consumer","body":{"consumer_id":"fixture","event_types":["video.published"]}}),
            json!({"path":"/v1/events/consumer","body":{"consumer_id":"fixture","event_types":["video.published","video.updated"]}})
        ]
    );
    restarted.get_videos(CHANNEL).await.unwrap();
    assert_eq!(fixture.videos()[1].etag.as_deref(), Some(ETAG));
}

#[tokio::test]
async fn active_recovery_repeats_unconfirmed_pages_and_checks_ack_scope() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 100.0, Duration::from_secs(4));
    let options = PullEventsOptions {
        consumer_id: Some("fixture".into()),
        limit: Some(1),
        ..PullEventsOptions::default()
    };
    let first = client.pull_events(options.clone()).await.unwrap();
    assert!(first.has_more);
    assert_eq!(first.events[0].event_id, "first");
    assert_eq!(first.gap.unwrap().reason, "history_unavailable");
    let cursor = first.next_cursor.unwrap();
    let second = client
        .pull_events(PullEventsOptions {
            cursor: Some(cursor.clone()),
            ..options.clone()
        })
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_eq!(second.events[0].event_id, "second");
    assert!(second.next_cursor.is_some());

    let restarted = fixture.client(ROTATED, 100.0, Duration::from_secs(4));
    assert_eq!(
        restarted.pull_events(options.clone()).await.unwrap().events[0].event_id,
        "first"
    );
    let outsider = fixture.client(OTHER, 100.0, Duration::from_secs(4));
    assert_eq!(
        outsider
            .ack_events(Some("fixture"), &cursor)
            .await
            .unwrap_err()
            .status,
        Some(403)
    );
    assert_eq!(
        client
            .ack_events(Some("wrong"), &cursor)
            .await
            .unwrap_err()
            .status,
        Some(403)
    );
    restarted
        .ack_events(Some("fixture"), &cursor)
        .await
        .unwrap();
    restarted
        .ack_events(Some("fixture"), &cursor)
        .await
        .unwrap();
    assert_eq!(
        restarted.pull_events(options).await.unwrap().events[0].event_id,
        "second"
    );
    let requests = fixture.data.recovery_requests.lock().unwrap();
    assert_eq!(
        requests[0]["body"],
        json!({"consumer_id": "fixture", "limit": 1})
    );
    assert_eq!(
        requests[1]["body"],
        json!({"consumer_id": "fixture", "limit": 1, "cursor": "signed-first"})
    );
    assert_eq!(requests[5], requests[6]);
}

#[tokio::test]
#[ignore = "requires the local Core recovery harness"]
async fn recovery_fixture_cli() {
    let client = Client::builder().build().unwrap();
    let action = std::env::var("UTUNOTI_EVENT_ACTION").unwrap();
    let consumer_id = std::env::var("UTUNOTI_EVENT_CONSUMER")
        .ok()
        .filter(|id| !id.is_empty());
    let cursor = std::env::var("UTUNOTI_EVENT_CURSOR")
        .ok()
        .filter(|cursor| !cursor.is_empty());
    let response = match action.as_str() {
        "pull" => {
            let event_types = std::env::var("UTUNOTI_EVENT_TYPES").ok().map(|types| {
                types
                    .split(',')
                    .filter(|name| !name.is_empty())
                    .map(|name| serde_json::from_value(json!(name)).unwrap())
                    .collect()
            });
            let limit = std::env::var("UTUNOTI_EVENT_LIMIT")
                .ok()
                .filter(|limit| !limit.is_empty())
                .map(|limit| limit.parse().unwrap());
            client.pull_events(PullEventsOptions { consumer_id, event_types, cursor, limit }).await
                .map(|page| json!({
                    "event_ids": page.events.iter().map(|event| &event.event_id).collect::<Vec<_>>(),
                    "next_cursor": page.next_cursor,
                    "has_more": page.has_more,
                    "gap": page.gap.map(|gap| json!({"reason":gap.reason,"available_since":gap.available_since}))
                }))
        }
        "ack" => client
            .ack_events(
                consumer_id.as_deref(),
                cursor.as_deref().unwrap_or_default(),
            )
            .await
            .map(|()| json!({"confirmed": true})),
        _ => panic!("unknown fixture action"),
    };
    let response =
        response.unwrap_or_else(|error| json!({"error": error.code, "status": error.status}));
    println!("RECOVERY_FIXTURE {response}");
}

#[tokio::test]
async fn named_watch_without_selection_keeps_recovery_settings_and_legacy_cursor() {
    let fixture = Fixture::start().await;
    let client = fixture.client(KEY, 100.0, Duration::from_secs(4));
    let error = timeout(
        Duration::from_secs(4),
        client.watch_with_options(
            WatchOptions {
                consumer_id: Some("fixture".into()),
                event_types: None,
            },
            |event| async move {
                assert_eq!(event.event_id, "publication");
                Err::<(), _>("fixture callback failure")
            },
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, "HANDLER_ERROR");
    let legacy = client.watch(|_| async { Ok::<(), ()>(()) });
    let confirmed = async {
        while fixture.data.acks.lock().unwrap().len() != 2 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(4), async {
        tokio::select! {
            result = legacy => panic!("legacy watch ended: {result:?}"),
            () = confirmed => {}
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *fixture.data.resumes.lock().unwrap(),
        [
            json!({"type":"resume", "cursor":null}),
            json!({"type":"resume", "cursor":null})
        ]
    );
    assert!(fixture.data.recovery_requests.lock().unwrap().is_empty());
}
