use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Request, State, WebSocketUpgrade};
use axum::http::HeaderMap;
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
use utunoti_sdk::{Client, Videos};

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
    behavior: AtomicUsize,
    auth_redirect: AtomicBool,
    resumes: Mutex<Vec<Value>>,
    acks: Mutex<Vec<Value>>,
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
        "/v1/subscriptions" => Json(json!({"items": []})).into_response(),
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
                _ => {}
            }
            list_response(request.headers(), channel, count)
        }
        _ => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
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
    let replay = restarted.watch(move |event| {
        let delivered = delivered.clone();
        async move {
            delivered.lock().unwrap().push(event.event_id);
            Ok::<(), ()>(())
        }
    });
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
    assert_eq!(*handled.lock().unwrap(), ["publication"]);
    assert_eq!(initial, restarted.get_videos(CHANNEL).await.unwrap());
    assert_eq!(fixture.videos()[1].etag.as_deref(), Some(ETAG));
}
