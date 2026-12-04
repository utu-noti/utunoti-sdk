use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex, Weak};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};

use crate::error::Result;

type Work<V> = Shared<BoxFuture<'static, Result<V>>>;

pub(crate) struct Flights<K, V>(Mutex<HashMap<K, Weak<Work<V>>>>);

impl<K, V> Default for Flights<K, V> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::new()))
    }
}

impl<K: Eq + Hash, V: Clone> Flights<K, V> {
    pub(crate) async fn run<F>(&self, key: K, start: impl FnOnce() -> F) -> Result<V>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let flight = {
            let mut flights = self.0.lock().unwrap();
            flights.retain(|_, value| value.strong_count() > 0);
            if let Some(existing) = flights.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let flight = Arc::new(start().boxed().shared());
                flights.insert(key, Arc::downgrade(&flight));
                flight
            }
        };
        // Only active callers own the future. The last cancellation drops the work.
        let result = flight.as_ref().clone().await;
        drop(flight);
        result
    }
}
