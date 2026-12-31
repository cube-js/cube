//! Places for queries on workers. A query with a smaller turn gets a free place before others.

use crate::iceberg::distributed::lock;
use datafusion::common::internal_datafusion_err;
use datafusion::error::Result;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;
use url::Url;

/// How much earlier than a query another one may have arrived and still wait for it, for each GiB
/// that the first of them reads more.
const DELAY_PER_GIB: Duration = Duration::from_secs(10);

/// When a query is due: in the order of arrival, with a delay for what it reads. So short queries
/// overtake long ones, but none that has waited for `max_delay` longer.
pub fn turn(arrived: Instant, scanned: usize, max_delay: Duration) -> Instant {
    let gib = scanned as f64 / (1u64 << 30) as f64;
    arrived + DELAY_PER_GIB.mul_f64(gib.min(1e6)).min(max_delay)
}

/// Queries of one kind that wait until each of their workers has a place for them. A query gets all
/// of its places at once, so none keeps a worker idle while others overtake it on another one.
#[derive(Default)]
pub struct PlaceQueue {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// How many queries a worker runs at once. Others have no limit.
    capacity: HashMap<Url, usize>,
    used: HashMap<Url, usize>,
    /// By their turn, and in the order in which they came for the same one.
    waiting: BTreeMap<(Instant, u64), Waiting>,
    next_id: u64,
}

struct Waiting {
    workers: Vec<Url>,
    sender: oneshot::Sender<Places>,
}

/// The places of a query, which are free again when it is dropped.
pub struct Places {
    workers: Vec<Url>,
    queue: Arc<PlaceQueue>,
}

/// Queries can time out while they wait. Others may have waited only for them.
struct LeaveOnDrop<'a> {
    key: (Instant, u64),
    queue: &'a Arc<PlaceQueue>,
}

impl Drop for LeaveOnDrop<'_> {
    fn drop(&mut self) {
        let waited = lock(&self.queue.state).waiting.remove(&self.key);
        if waited.is_some() {
            self.queue.start_waiting();
        }
    }
}

impl PlaceQueue {
    /// `None` if the worker has no limit.
    pub fn set_capacity(self: &Arc<Self>, worker: &Url, capacity: Option<usize>) {
        {
            let state = &mut *lock(&self.state);
            let previous = match capacity {
                Some(capacity) => state.capacity.insert(worker.clone(), capacity),
                None => state.capacity.remove(worker),
            };
            if previous == capacity {
                return;
            }
        }
        self.start_waiting();
    }

    /// Workers that have a limit.
    pub fn limited(&self) -> HashSet<Url> {
        lock(&self.state).capacity.keys().cloned().collect()
    }

    /// Waits for a place on each of `workers`.
    pub async fn take(self: &Arc<Self>, workers: &[Url], turn: Instant) -> Result<Places> {
        let (sender, mut places) = oneshot::channel();
        let key = {
            let mut state = lock(&self.state);
            let key = (turn, state.next_id);
            state.next_id += 1;
            let workers = workers.to_vec();
            state.waiting.insert(key, Waiting { workers, sender });
            key
        };
        let _leave = LeaveOnDrop { key, queue: self };
        self.start_waiting();
        if let Ok(places) = places.try_recv() {
            return Ok(places);
        }
        let names = workers.iter().map(Url::as_str).collect::<Vec<_>>();
        log::info!(
            "An Iceberg query waits until others end on some of {}",
            names.join(", ")
        );
        places
            .await
            .map_err(|_| internal_datafusion_err!("The queue of Iceberg queries is closed"))
    }

    /// Gives free places to those that wait.
    fn start_waiting(self: &Arc<Self>) {
        let next = lock(&self.state).take_next();
        for Waiting { workers, sender } in next {
            let queue = self.clone();
            // If the query has just stopped to wait, this drops its places, and others get them.
            let _ = sender.send(Places { workers, queue });
        }
    }
}

impl State {
    fn take_next(&mut self) -> Vec<Waiting> {
        let mut free = HashMap::new();
        for (worker, capacity) in &self.capacity {
            let used = self.used.get(worker).copied().unwrap_or(0);
            free.insert(worker, capacity.saturating_sub(used));
        }
        let mut next = Vec::new();
        for (key, query) in &self.waiting {
            let mut fits = true;
            for worker in &query.workers {
                match free.get_mut(worker) {
                    Some(0) => fits = false,
                    // If the query has to wait for others, those with a later turn leave this
                    // place to it. Otherwise, it could wait forever.
                    Some(free) => *free -= 1,
                    None => {}
                }
            }
            if fits {
                next.push(*key);
            }
        }
        let next = next.iter().filter_map(|key| self.waiting.remove(key));
        let next = next.collect::<Vec<_>>();
        for worker in next.iter().flat_map(|query| &query.workers) {
            *self.used.entry(worker.clone()).or_default() += 1;
        }
        next
    }
}

impl Drop for Places {
    fn drop(&mut self) {
        {
            let mut state = lock(&self.queue.state);
            for worker in &self.workers {
                if let Some(used) = state.used.get_mut(worker) {
                    *used = used.saturating_sub(1);
                }
            }
        }
        self.queue.start_waiting();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::{ready, BoxFuture};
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

    fn url(name: &str) -> Url {
        Url::parse(&format!("http://{}:1", name)).unwrap()
    }

    fn queue(capacity: usize) -> Arc<PlaceQueue> {
        let queue = Arc::new(PlaceQueue::default());
        for worker in ["a", "b"] {
            queue.set_capacity(&url(worker), Some(capacity));
        }
        queue
    }

    /// Asks for places on `workers`, and doesn't wait for them.
    fn take(
        queue: &Arc<PlaceQueue>,
        workers: &[&str],
        turn: Instant,
    ) -> BoxFuture<'static, Result<Places>> {
        let (queue, workers) = (queue.clone(), workers.iter().map(|w| url(w)));
        let workers = workers.collect::<Vec<_>>();
        let mut places = async move { queue.take(&workers, turn).await }.boxed();
        match (&mut places).now_or_never() {
            Some(places) => ready(places).boxed(),
            None => places,
        }
    }

    fn has(query: BoxFuture<'static, Result<Places>>) -> Option<Places> {
        query.now_or_never().map(|places| places.unwrap())
    }

    #[tokio::test]
    async fn places_go_to_the_smallest_turn() {
        let queue = queue(1);
        let now = Instant::now();
        let at = |seconds| now + Duration::from_secs(seconds);
        let running = has(take(&queue, &["a"], at(9))).unwrap();
        let mut third = take(&queue, &["a"], at(3));
        let first = take(&queue, &["a"], at(1));
        let stopped = take(&queue, &["a"], at(1));
        let mut second = take(&queue, &["a"], at(2));
        drop(running);
        let first = has(first).unwrap();
        assert!((&mut second).now_or_never().is_none());
        drop(first);
        // It has its place already, but never asks for it.
        drop(stopped);
        assert!((&mut third).now_or_never().is_none());
        drop(has(second).unwrap());
        let last = has(third).unwrap();
        drop(take(&queue, &["a"], at(1)));
        drop(last);
        assert!(has(take(&queue, &["a"], at(4))).is_some());
        assert!(lock(&queue.state).waiting.is_empty());
    }

    #[tokio::test]
    async fn queries_hold_no_place_while_they_wait_for_others() {
        let queue = queue(1);
        let now = Instant::now();
        let at = |seconds| now + Duration::from_secs(seconds);
        let running = has(take(&queue, &["b"], at(0))).unwrap();
        let mut long = take(&queue, &["a", "b"], at(60));
        // Overtake it on the free worker and on the busy one.
        let short_a = has(take(&queue, &["a"], at(5))).unwrap();
        let short_b = take(&queue, &["b"], at(5));
        // Would keep it waiting.
        let mut later = take(&queue, &["a"], at(61));
        drop(short_a);
        assert!((&mut later).now_or_never().is_none());
        drop(running);
        let short_b = has(short_b).unwrap();
        assert!((&mut long).now_or_never().is_none());
        drop(short_b);
        let long = has(long).unwrap();
        assert!((&mut later).now_or_never().is_none());
        drop(long);
        assert!(has(later).is_some());
    }

    #[tokio::test]
    async fn a_query_that_stops_to_wait_lets_others_start() {
        let queue = queue(1);
        let now = Instant::now();
        let running = has(take(&queue, &["b"], now)).unwrap();
        let stopped = take(&queue, &["a", "b"], now);
        let mut next = take(&queue, &["a"], now);
        assert!((&mut next).now_or_never().is_none());
        drop(stopped);
        assert!(has(next).is_some());
        drop(running);
        assert!(lock(&queue.state).waiting.is_empty());
    }

    #[tokio::test]
    async fn queries_leave_only_the_places_that_others_need() {
        let queue = queue(2);
        let now = Instant::now();
        let running = [(); 2].map(|_| has(take(&queue, &["b"], now)).unwrap());
        let long = take(&queue, &["a", "b"], now);
        let short = has(take(&queue, &["a"], now + MAX)).unwrap();
        assert!(take(&queue, &["a"], now + MAX).now_or_never().is_none());
        drop(running);
        assert!(has(long).is_some());
        drop(short);
    }

    #[tokio::test]
    async fn capacity_can_change_while_queries_wait() {
        let queue = queue(1);
        let now = Instant::now();
        let mut held = vec![has(take(&queue, &["a"], now)).unwrap()];
        let next = take(&queue, &["a"], now);
        queue.set_capacity(&url("a"), Some(2));
        held.push(has(next).unwrap());
        queue.set_capacity(&url("a"), Some(1));
        held.pop();
        let mut next = take(&queue, &["a"], now);
        assert!((&mut next).now_or_never().is_none());
        queue.set_capacity(&url("a"), None);
        assert!(has(next).is_some());
        assert_eq!(queue.limited(), HashSet::from([url("b")]));
    }
}
