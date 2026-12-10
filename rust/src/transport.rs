use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, IF_NONE_MATCH, RETRY_AFTER};
use reqwest::{Method, Url};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::error::{Error, Result};

const MAX_BODY: usize = 1024 * 1024;

pub(crate) struct Transport {
    pub(crate) base: Url,
    pub(crate) interval: Duration,
    pub(crate) connect_timeout: Duration,
    pub(crate) authorization: Option<HeaderValue>,
    api_key: Option<String>,
    signup: String,
    http: reqwest::Client,
}

pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Vec<u8>,
    pub(crate) sent: DateTime<Utc>,
    pub(crate) received: DateTime<Utc>,
}

impl Transport {
    pub(crate) fn new(
        base: Url,
        api_key: Option<String>,
        signup: String,
        interval: Duration,
        connect_timeout: Duration,
    ) -> Result<Self> {
        let authorization = api_key
            .as_ref()
            .map(|key| {
                if !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                    return Err(Error::new("INVALID_CONFIG"));
                }
                let mut value = HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| Error::new("INVALID_CONFIG"))?;
                value.set_sensitive(true);
                Ok(value)
            })
            .transpose()?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .connect_timeout(connect_timeout)
            .build()
            .map_err(|_| Error::new("INVALID_CONFIG"))?;
        Ok(Self {
            base,
            interval,
            connect_timeout,
            authorization,
            api_key,
            signup,
            http,
        })
    }

    pub(crate) fn build_request(
        &self,
        method: Method,
        path: &str,
        payload: Option<Value>,
        etag: Option<&str>,
    ) -> Result<reqwest::Request> {
        let url = self
            .base
            .join(path)
            .map_err(|_| Error::new("INVALID_CONFIG"))?;
        let mut request = self.http.request(method, url);
        if let Some(auth) = &self.authorization {
            request = request.header(AUTHORIZATION, auth);
        }
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        if let Some(payload) = payload {
            request = request.json(&payload);
        }
        request.build().map_err(|_| Error::new("INVALID_ARGUMENT"))
    }

    pub(crate) async fn send(
        &self,
        request: reqwest::Request,
        deadline: Instant,
    ) -> Result<Response> {
        if Instant::now() >= deadline {
            return Err(Error::timeout());
        }
        timeout_at(deadline, async {
            let sent = Utc::now();
            let mut response = self.http.execute(request).await.map_err(network_error)?;
            let status = response.status().as_u16();
            if matches!(status, 301 | 302 | 303 | 307 | 308) {
                return Err(Error::new("REDIRECT_BLOCKED").status(status));
            }
            let headers = response.headers().clone();
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(network_error)? {
                if chunk.len() > MAX_BODY.saturating_sub(body.len()) {
                    if status == 202 || status >= 400 {
                        body.clear();
                        break;
                    }
                    return Err(Error::protocol(status));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(Response {
                status,
                headers,
                body,
                sent,
                received: Utc::now(),
            })
        })
        .await
        .map_err(|_| Error::timeout())?
    }

    pub(crate) fn contains_key(&self, value: &str) -> bool {
        self.api_key.as_ref().is_some_and(|key| {
            if key.len() >= 8 {
                value.contains(key)
            } else {
                value == key
            }
        })
    }

    pub(crate) fn clean(&self, value: &Value) -> bool {
        match value {
            Value::String(value) => !self.contains_key(value),
            Value::Object(entries) => entries
                .iter()
                .all(|(key, value)| !self.contains_key(key) && self.clean(value)),
            Value::Array(entries) => entries.iter().all(|value| self.clean(value)),
            _ => true,
        }
    }

    pub(crate) fn decode<T: DeserializeOwned>(&self, response: &Response) -> Result<T> {
        let value = response
            .value()
            .filter(|value| self.clean(value))
            .ok_or_else(|| Error::protocol(response.status))?;
        serde_json::from_value(value).map_err(|_| Error::protocol(response.status))
    }

    pub(crate) fn missing_key(&self) -> Error {
        let mut error = Error::new("API_KEY_REQUIRED");
        error.registration_url = Some(self.signup.clone());
        error
    }

    pub(crate) fn problem(&self, response: &Response) -> Error {
        let body = response.value().unwrap_or(Value::Null);
        let code = body
            .get("code")
            .and_then(Value::as_str)
            .filter(|value| valid_code(value) && !self.contains_key(value))
            .unwrap_or(match (response.status, self.authorization.is_some()) {
                (401, false) => "API_KEY_REQUIRED",
                (401, true) => "INVALID_API_KEY",
                _ => "HTTP_ERROR",
            });
        let mut error = Error::new(code).status(response.status);
        error.retry_at = if response.account_minute_limited(&error) {
            body.get("retry_at")
                .and_then(Value::as_str)
                .and_then(timestamp)
        } else {
            None
        }
        .or_else(|| response.retry_at(&body));
        if code == "API_KEY_REQUIRED" {
            error.registration_url = body
                .get("registration_url")
                .and_then(Value::as_str)
                .filter(|value| !self.contains_key(value))
                .and_then(|value| endpoint(value, false).ok())
                .map(|url| url.into())
                .or_else(|| Some(self.signup.clone()));
        }
        error
    }
}

impl Response {
    pub(crate) fn account_minute_limited(&self, error: &Error) -> bool {
        error.status == Some(403)
            && error.code == "LIST_RATE_LIMIT"
            && self.value().and_then(|body| {
                body.get("rate_limit_scope")
                    .and_then(Value::as_str)
                    .map(|scope| scope == "account_minute")
            }) == Some(true)
    }

    pub(crate) fn value(&self) -> Option<Value> {
        serde_json::from_slice(&self.body)
            .ok()
            .filter(Value::is_object)
    }

    pub(crate) fn retry_at(&self, body: &Value) -> Option<DateTime<Utc>> {
        let stamp = body
            .get("retry_at")
            .and_then(Value::as_str)
            .and_then(timestamp);
        let hint = self
            .headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                let value = value.trim();
                if let Ok(seconds) = value.parse::<u32>() {
                    self.received
                        .checked_add_signed(chrono::TimeDelta::seconds(i64::from(seconds)))
                } else {
                    http_date(value)
                }
            });
        stamp.max(hint)
    }
}

pub(crate) fn timestamp(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

pub(crate) fn http_date(value: &str) -> Option<DateTime<Utc>> {
    httpdate::parse_http_date(value)
        .ok()
        .map(DateTime::<Utc>::from)
}

pub(crate) fn endpoint(input: &str, origin_only: bool) -> Result<Url> {
    if input
        .chars()
        .any(|char| char.is_whitespace() || char.is_control())
        || input.contains('\\')
    {
        return Err(Error::new("INVALID_CONFIG"));
    }
    let url = Url::parse(input).map_err(|_| Error::new("INVALID_CONFIG"))?;
    let loopback = match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(host)) => host.is_loopback(),
        Some(url::Host::Ipv6(host)) => host.is_loopback(),
        None => false,
    };
    if url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || (origin_only && (url.path() != "/" || url.query().is_some()))
        || !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
    {
        return Err(Error::new("INVALID_CONFIG"));
    }
    Ok(url)
}

pub(crate) fn jitter(attempt: u32) -> Duration {
    let ceiling = (0.5 * 2_f64.powi(attempt.min(6) as i32)).min(30.0);
    Duration::from_secs_f64(rand::random::<f64>() * ceiling)
}

pub(crate) fn retry_delay(at: DateTime<Utc>) -> Duration {
    (at - Utc::now()).to_std().unwrap_or_default()
}

pub(crate) fn after(delay: Duration) -> Instant {
    Instant::now() + delay
}

pub(crate) async fn wait(delay: Duration, deadline: Instant) -> bool {
    let wake = after(delay);
    if wake >= deadline {
        return false;
    }
    sleep_until(wake).await;
    true
}

fn network_error(error: reqwest::Error) -> Error {
    if error.is_timeout() {
        Error::timeout()
    } else {
        Error::new("NETWORK_ERROR")
    }
}

fn valid_code(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= 64
        && code.as_bytes()[0].is_ascii_uppercase()
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

pub(crate) fn weak_validator(etag: &str) -> &str {
    etag.strip_prefix("W/").unwrap_or(etag)
}

pub(crate) fn valid_etag(etag: &str) -> bool {
    weak_validator(etag)
        .strip_prefix('"')
        .and_then(|etag| etag.strip_suffix('"'))
        .is_some_and(|etag| etag.bytes().all(|byte| matches!(byte, 0x21 | 0x23..=0x7e)))
}
