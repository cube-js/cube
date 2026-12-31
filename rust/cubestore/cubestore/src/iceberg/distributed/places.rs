//! Places for queries on workers. A query with a smaller turn gets a free place before others.

use crate::iceberg::distributed::lock;
use datafusion::common::internal_datafusion_err;
use datafusion::error::Result;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// How much earlier than a query another one may have arrived and still wait for it, for each GiB
/// that the first of them reads more.
const DELAY_PER_GIB: Duration = Duration::from_secs(10);

/// When a query is due: in the order of arrival, with a delay for what it reads. So short queries
/// overtake long ones, but none that has waited for `max_delay` longer.
pub fn turn(arrived: Instant, scanned: usize, max_delay: Duration) -> Instant {
    let gib = scanned as f64 / (1u64 << 30) as f64;
    arrived + DELAY_PER_GIB.mul_f64(gib.min(1e6)).min(max_delay)
}

/// The places that a worker has for one kind of queries.
pub struct Places {
    state: Mutex<State>,
}

struct State {
    free: usize,
    /// By their turn, and in the order in which they came for the same one.
    waiting: BTreeMap<(Instant, u64), oneshot::Sender<Place>>,
    next_id: u64,
}

/// Free again when it is dropped.
pub struct Place(Arc<Places>);

impl Places {
    pub fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                free: count,
                waiting: BTreeMap::new(),
                next_id: 0,
            }),
        })
    }

    pub fn has_free(&self) -> bool {
        lock(&self.state).free > 0
    }

    pub async fn take(self: &Arc<Self>, turn: Instant) -> Result<Place> {
        let place = {
            let mut state = lock(&self.state);
            // Nobody waits while a place is free.
            if state.free > 0 {
                state.free -= 1;
                return Ok(Place(self.clone()));
            }
            let (sender, place) = oneshot::channel();
            let id = state.next_id;
            state.next_id += 1;
            state.waiting.insert((turn, id), sender);
            place
        };
        place
            .await
            .map_err(|_| internal_datafusion_err!("The queue of an Iceberg worker is closed"))
    }

    fn next(&self) -> Option<oneshot::Sender<Place>> {
        let mut state = lock(&self.state);
        while let Some((_, next)) = state.waiting.pop_first() {
            // Queries can time out while they wait.
            if !next.is_closed() {
                return Some(next);
            }
        }
        state.free += 1;
        None
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(next) = self.0.next() {
            // If the query has just stopped to wait, this drops the new place, and the next one gets it.
            let _ = next.send(Place(self.0.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    const GIB: usize = 1 << 30;
    const MAX: Duration = Duration::from_secs(60);

    #[test]
    fn short_queries_overtake_long_ones_for_a_while() {
        let now = Instant::now();
        let turn = |arrived, gib| turn(now + Duration::from_secs(arrived), gib * GIB, MAX);
        assert!(turn(0, 0) < turn(1, 0));
        assert!(turn(30, 0) < turn(0, 100));
        assert!(turn(30, 1) < turn(0, 100));
        // It has waited long enough.
        assert!(turn(61, 0) > turn(0, 100));
        assert!(turn(11, 0) > turn(0, 1));
        assert!(turn(0, usize::MAX / GIB) == turn(0, 100));
    }

    #[tokio::test]
    async fn places_go_to_the_smallest_turn() {
        let places = Places::new(1);
        let now = Instant::now();
        let take = |seconds| {
            let places = places.clone();
            async move {
                places
                    .take(now + Duration::from_secs(seconds))
                    .await
                    .unwrap()
            }
            .boxed()
        };
        let running = take(9).await;
        assert!(!places.has_free());
        let mut waiting = [3, 1, 2, 1].map(take);
        for query in &mut waiting {
            assert!(query.now_or_never().is_none());
        }
        let [mut third, mut first, mut stopped, mut second] = waiting;
        drop(running);
        assert!((&mut third).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        drop((&mut first).now_or_never().unwrap());
        // It has its place already, but never asks for it.
        drop(second);
        assert!((&mut third).now_or_never().is_none());
        drop((&mut stopped).now_or_never().unwrap());
        let last = third.now_or_never().unwrap();
        let gone = take(1);
        assert!(!places.has_free());
        drop((gone, last));
        assert!(places.has_free());
    }

    #[tokio::test]
    async fn queries_that_stopped_to_wait_get_no_place() {
        let places = Places::new(1);
        let running = places.take(Instant::now()).await.unwrap();
        let mut stopped = places.take(Instant::now()).boxed();
        assert!((&mut stopped).now_or_never().is_none());
        drop(stopped);
        drop(running);
        assert!(places.has_free());
    }
}
