use std::sync::Mutex;
use std::time::Duration;

use tokio::time::{Instant, sleep_until, timeout_at};

use crate::error::{Error, Result};

#[derive(Default)]
pub(crate) struct Pacer {
    queue: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    last: Option<Instant>,
    not_before: Option<Instant>,
}

impl Pacer {
    pub(crate) async fn acquire(&self, interval: Duration, deadline: Instant) -> Result<()> {
        self.acquire_checked(interval, deadline, || Ok(())).await
    }

    pub(crate) async fn acquire_checked(
        &self,
        interval: Duration,
        deadline: Instant,
        before_send: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let _turn = timeout_at(deadline, self.queue.lock())
            .await
            .map_err(|_| Error::timeout())?;
        loop {
            before_send()?;
            let now = Instant::now();
            let next = {
                let mut state = self.state.lock().unwrap();
                let earliest = state.last.map(|last| last + interval).max(state.not_before);
                match earliest {
                    Some(next) if next > now => next,
                    _ if now < deadline => {
                        state.last = Some(now);
                        state.not_before = Some(now + interval);
                        return Ok(());
                    }
                    _ => return Err(Error::timeout()),
                }
            };
            if next >= deadline {
                return Err(Error::timeout());
            }
            sleep_until(next).await;
        }
    }

    pub(crate) fn defer(&self, until: Instant) {
        let mut state = self.state.lock().unwrap();
        state.not_before = state.not_before.max(Some(until));
    }

    pub(crate) fn inherit(&self, other: &Pacer) {
        if std::ptr::eq(self, other) {
            return;
        }
        let (last, not_before) = {
            let state = other.state.lock().unwrap();
            (state.last, state.not_before)
        };
        let mut state = self.state.lock().unwrap();
        state.last = state.last.max(last);
        state.not_before = state.not_before.max(not_before);
    }
}
