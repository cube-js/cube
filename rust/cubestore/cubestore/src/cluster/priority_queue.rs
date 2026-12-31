use parking_lot::Mutex;
use std::collections::{BTreeSet, VecDeque};
use tokio::sync::Notify;

/// A queue of requests for a fixed set of consumers, numbered from 0. `Priority::Low` requests go to
/// the first `low_consumers` only, and wait until free consumers are left for all `Priority::High`
/// ones.
pub struct PriorityQueue<T> {
    low_consumers: usize,
    state: Mutex<State<T>>,
    changed: Notify,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Priority {
    High,
    Low,
}

struct State<T> {
    high: VecDeque<T>,
    low: VecDeque<T>,
    /// Consumers that wait for a request now.
    waiting: BTreeSet<usize>,
}

impl<T> State<T> {
    /// Requests of high priority go to the last consumers that wait, and the others to the first
    /// ones. So the last ones stay free of long requests, and the first ones use their caches again.
    fn take(&mut self, consumer: usize, low_consumers: usize) -> Option<T> {
        let after = self.waiting.range(consumer + 1..).count();
        let before = self.waiting.range(..consumer).count();
        let taken = if after < self.high.len() {
            self.high.pop_front()
        } else if consumer < low_consumers && before < self.low.len() {
            self.low.pop_front()
        } else {
            None
        };
        if taken.is_some() {
            self.waiting.remove(&consumer);
        }
        taken
    }
}

impl<T> PriorityQueue<T> {
    pub fn new(low_consumers: usize) -> Self {
        Self {
            low_consumers,
            state: Mutex::new(State {
                high: VecDeque::new(),
                low: VecDeque::new(),
                waiting: BTreeSet::new(),
            }),
            changed: Notify::new(),
        }
    }

    pub fn push(&self, request: T, priority: Priority) {
        let mut state = self.state.lock();
        match priority {
            Priority::High => state.high.push_back(request),
            Priority::Low => state.low.push_back(request),
        }
        drop(state);
        self.changed.notify_waiters();
    }

    /// No request is lost if the returned future is dropped.
    pub async fn pop(&self, consumer: usize) -> T {
        let _waiting = Waiting::new(self, consumer);
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            // Before the check, or a change right after it would be missed.
            changed.as_mut().enable();
            let taken = self.state.lock().take(consumer, self.low_consumers);
            if let Some(request) = taken {
                return request;
            }
            changed.await;
        }
    }
}

struct Waiting<'a, T> {
    queue: &'a PriorityQueue<T>,
    consumer: usize,
}

impl<'a, T> Waiting<'a, T> {
    fn new(queue: &'a PriorityQueue<T>, consumer: usize) -> Self {
        queue.state.lock().waiting.insert(consumer);
        queue.changed.notify_waiters();
        Self { queue, consumer }
    }
}

impl<T> Drop for Waiting<'_, T> {
    fn drop(&mut self) {
        self.queue.state.lock().waiting.remove(&self.consumer);
        // What this one would have taken goes to another.
        self.queue.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::BoxFuture;
    use futures::FutureExt;

    /// Lets all wait before the first of them can take a request.
    fn wait<'a>(
        queue: &'a PriorityQueue<&'static str>,
        consumers: impl IntoIterator<Item = usize>,
    ) -> Vec<BoxFuture<'a, &'static str>> {
        let waiting = consumers.into_iter().map(|consumer| {
            let mut request = queue.pop(consumer).boxed();
            assert!((&mut request).now_or_never().is_none());
            request
        });
        waiting.collect()
    }

    #[tokio::test]
    async fn low_priority_waits_for_high() {
        let queue = PriorityQueue::new(2);
        queue.push("iceberg", Priority::Low);
        queue.push("select 1", Priority::High);
        queue.push("select 2", Priority::High);
        assert_eq!(queue.pop(0).await, "select 1");
        assert_eq!(queue.pop(0).await, "select 2");
        // Not for the consumer that is kept free.
        assert!(queue.pop(2).now_or_never().is_none());
        assert_eq!(queue.pop(0).await, "iceberg");
    }

    #[tokio::test]
    async fn free_consumers_divide_the_requests() {
        let queue = PriorityQueue::new(2);
        let mut waiting = wait(&queue, 0..3);
        queue.push("select", Priority::High);
        queue.push("iceberg", Priority::Low);
        assert!((&mut waiting[1]).now_or_never().is_none());
        assert_eq!((&mut waiting[0]).now_or_never(), Some("iceberg"));
        assert_eq!((&mut waiting[2]).now_or_never(), Some("select"));
        queue.push("select 2", Priority::High);
        assert_eq!((&mut waiting[1]).now_or_never(), Some("select 2"));
    }

    #[tokio::test]
    async fn low_priority_leaves_consumers_for_waiting_selects() {
        let queue = PriorityQueue::new(2);
        let mut waiting = wait(&queue, 0..2);
        queue.push("iceberg 1", Priority::Low);
        queue.push("iceberg 2", Priority::Low);
        queue.push("select", Priority::High);
        assert_eq!((&mut waiting[1]).now_or_never(), Some("select"));
        assert_eq!((&mut waiting[0]).now_or_never(), Some("iceberg 1"));
        assert_eq!(queue.pop(1).now_or_never(), Some("iceberg 2"));
    }

    #[tokio::test]
    async fn requests_outlive_consumers_that_stop_waiting() {
        let queue = PriorityQueue::new(1);
        let mut waiting = wait(&queue, 0..2);
        queue.push("select", Priority::High);
        assert!((&mut waiting[0]).now_or_never().is_none());
        drop(waiting.pop());
        assert_eq!((&mut waiting[0]).now_or_never(), Some("select"));
    }
}
