use std::fmt;

use chrono::{DateTime, Utc};

pub type Result<T> = std::result::Result<T, Error>;

/// A redacted SDK or API error. Server bodies and underlying transport errors are omitted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Error {
    pub code: String,
    pub status: Option<u16>,
    pub retry_at: Option<DateTime<Utc>>,
    pub registration_url: Option<String>,
}

impl Error {
    pub(crate) fn new(code: &str) -> Self {
        Self {
            code: code.into(),
            status: None,
            retry_at: None,
            registration_url: None,
        }
    }

    pub(crate) fn status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }

    pub(crate) fn protocol(status: u16) -> Self {
        Self::new("PROTOCOL_ERROR").status(status)
    }

    pub(crate) fn storage() -> Self {
        Self::new("STORAGE_ERROR")
    }

    pub(crate) fn timeout() -> Self {
        Self::new("TIMEOUT")
    }

    pub(crate) fn retryable(&self) -> bool {
        matches!(self.code.as_str(), "NETWORK_ERROR" | "TIMEOUT")
            || (self.status == Some(503)
                && (self.code == "SERVICE_UNAVAILABLE" || self.retry_at.is_some()))
            || self.status == Some(429)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.code)?;
        if let Some(status) = self.status {
            write!(f, " (HTTP {status})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {}
