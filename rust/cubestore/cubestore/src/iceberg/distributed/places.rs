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

/// A query that reads this much runs for seconds or longer.
const LONG: usize = 4 << 30;

/// When a query gets its places.
#[derive(Clone, Copy, Debug)]
pub struct Turn {
    pub due: Instant,
    /// Whether it leaves one place on each worker to others, if there are several.
    pub is_long: bool,
}

impl Turn {
    /// In the order of arrival, with a delay for what a query reads. So short queries overtake long
    /// ones, but none that has waited for `max_delay` longer.
    pub fn new(arrived: Instant, scanned: usize, max_delay: Duration) -> Self {
        let gib = scanned as f64 / (1u64 << 30) as f64;
        Self {
            due: arrived + DELAY_PER_GIB.mul_f64(gib.min(1e6)).min(max_delay),
            is_long: scanned >= LONG,
        }
    }
}

/// Queries of one kind that wait until each of their workers has a place for them. A query gets all
/// of its places at once, so none keeps a worker idle while others overtake it on another one.
pub struct PlaceQueue {
    /// What waits here, for logs.
    kind: &'static str,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// How many queries a worker runs at once. Others have no limit.
    capacity: HashMap<Url, usize>,
    used: HashMap<Url, Used>,
    /// By their turn, and in the order in which they came for the same one.
    waiting: BTreeMap<(Instant, u64), Waiting>,
    next_id: u64,
}

#[derive(Clone, Copy, Default)]
struct Used {
    all: usize,
    long: usize,
}

struct Waiting {
    workers: Vec<Url>,
    is_long: bool,
    sender: oneshot::Sender<Places>,
}

/// The places of a query, which are free again when it is dropped.
pub struct Places {
    id: u64,
    since: Instant,
    workers: Vec<Url>,
    is_long: bool,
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
    pub fn new(kind: &'static str) -> Self {
        Self {
            kind,
            state: Default::default(),
        }
    }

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
    pub async fn take(self: &Arc<Self>, workers: &[Url], turn: Turn) -> Result<Places> {
        let (sender, mut places) = oneshot::channel();
        let key = {
            let mut state = lock(&self.state);
            let key = (turn.due, state.next_id);
            state.next_id += 1;
            let waiting = Waiting {
                workers: workers.to_vec(),
                is_long: turn.is_long,
                sender,
            };
            state.waiting.insert(key, waiting);
            key
        };
        let _leave = LeaveOnDrop { key, queue: self };
        let arrived = Instant::now();
        self.start_waiting();
        if let Ok(places) = places.try_recv() {
            return Ok(places);
        }
        let names = workers.iter().map(Url::as_str).collect::<Vec<_>>();
        log::info!(
            "Iceberg {} {} waits until others end on some of {}",
            self.kind,
            key.1,
            names.join(", ")
        );
        let places = places
            .await
            .map_err(|_| internal_datafusion_err!("The queue of Iceberg queries is closed"))?;
        log::info!(
            "Iceberg {} {} starts after a wait of {:?}",
            self.kind,
            key.1,
            arrived.elapsed()
        );
        Ok(places)
    }

    /// Gives free places to those that wait.
    fn start_waiting(self: &Arc<Self>) {
        let next = lock(&self.state).take_next();
        for (id, query) in next {
            let places = Places {
                id,
                since: Instant::now(),
                workers: query.workers,
                is_long: query.is_long,
                queue: self.clone(),
            };
            // If the query has just stopped to wait, this drops its places, and others get them.
            let _ = query.sender.send(places);
        }
    }
}

impl State {
    fn take_next(&mut self) -> Vec<(u64, Waiting)> {
        let mut free = HashMap::new();
        for (worker, capacity) in &self.capacity {
            let used = self.used.get(worker).copied().unwrap_or_default();
            // Long queries keep all places for most of the time if they can, and then short ones
            // wait for them, whatever their turn is.
            let for_long = capacity.saturating_sub(1).max(1);
            let left = Used {
                all: capacity.saturating_sub(used.all),
                long: for_long.saturating_sub(used.long),
            };
            free.insert(worker, left);
        }
        let mut next = Vec::new();
        for (key, query) in &self.waiting {
            let mut fits = true;
            for worker in &query.workers {
                let Some(free) = free.get_mut(worker) else {
                    continue;
                };
                if free.all == 0 || (query.is_long && free.long == 0) {
                    fits = false;
                    continue;
                }
                // If the query has to wait for others, those with a later turn leave this place to
                // it. Otherwise, it could wait forever.
                free.all -= 1;
                if query.is_long {
                    free.long -= 1;
                }
            }
            if fits {
                next.push(*key);
            }
        }
        let next = next
            .iter()
            .filter_map(|key| Some((key.1, self.waiting.remove(key)?)));
        let next = next.collect::<Vec<_>>();
        for (_, query) in &next {
            for worker in &query.workers {
                let used = self.used.entry(worker.clone()).or_default();
                used.all += 1;
                used.long += usize::from(query.is_long);
            }
        }
        next
    }
}

impl Drop for Places {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            log::info!(
                "Iceberg {} {} frees its places after {:?}",
                self.queue.kind,
                self.id,
                self.since.elapsed()
            );
        }
        {
            let mut state = lock(&self.queue.state);
            for worker in &self.workers {
                if let Some(used) = state.used.get_mut(worker) {
                    used.all = used.all.saturating_sub(1);
                    used.long = used.long.saturating_sub(usize::from(self.is_long));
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
        let turn = |arrived, gib| Turn::new(now + Duration::from_secs(arrived), gib * GIB, MAX).due;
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
        let queue = Arc::new(PlaceQueue::new("query"));
        for worker in ["a", "b"] {
            queue.set_capacity(&url(worker), Some(capacity));
        }
        queue
    }

    /// Asks for places on `workers`, and doesn't wait for them.
    fn take(
        queue: &Arc<PlaceQueue>,
        workers: &[&str],
        due: Instant,
    ) -> BoxFuture<'static, Result<Places>> {
        let is_long = false;
        take_turn(queue, workers, Turn { due, is_long })
    }

    fn take_turn(
        queue: &Arc<PlaceQueue>,
        workers: &[&str],
        turn: Turn,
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
    async fn long_queries_leave_a_place_to_short_ones() {
        let now = Instant::now();
        let long =
            |queue: &Arc<PlaceQueue>| take_turn(queue, &["a", "b"], Turn::new(now, LONG, MAX));
        let queue = queue(2);
        let running = has(long(&queue)).unwrap();
        let mut waits = long(&queue);
        assert!((&mut waits).now_or_never().is_none());
        // It waits for the long one, not for this place.
        let short = has(take(&queue, &["a"], now + 2 * MAX)).unwrap();
        assert!(take(&queue, &["a"], now + 2 * MAX).now_or_never().is_none());
        drop(running);
        let running = has(waits).unwrap();
        drop(short);
        // Short ones can use all places.
        drop(running);
        let short = [(); 2].map(|_| has(take(&queue, &["a"], now)).unwrap());
        let mut waits = long(&queue);
        assert!((&mut waits).now_or_never().is_none());
        drop(short);
        assert!(has(waits).is_some());

        queue.set_capacity(&url("a"), Some(1));
        assert!(has(long(&queue)).is_some());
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
