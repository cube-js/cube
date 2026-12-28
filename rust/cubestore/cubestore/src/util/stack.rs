use std::future::{poll_fn, Future};
use std::pin::pin;

/// Enough for the 2,000 `UNION` and 4,000 operators that `sql::depth` allows. Only what is used of
/// it takes memory.
const LARGE_STACK_SIZE: usize = 64 << 20;
/// Far more than what a query uses before its planning starts.
const STACK_BEFORE_PLANNING: usize = 512 << 10;

/// DataFusion moves on to a new stack when it runs out, but clones and visits of expressions stay
/// on the one they start on. By default that can have 128 KiB left, enough for 100 terms of `OR`.
/// This leaves as much as threads with a stack of `stack_size` have when planning starts, so that
/// small queries don't need a new stack.
pub fn keep_stack_free(stack_size: usize) {
    let min_free = stack_size.saturating_sub(STACK_BEFORE_PLANNING);
    recursive::set_minimum_stack_size(min_free);
    recursive::set_stack_allocation_size(LARGE_STACK_SIZE.max(2 * min_free));
}

/// For the planner of SQL statements, which goes down to 256 KiB whatever `keep_stack_free` sets.
pub fn on_large_stack<R>(callback: impl FnOnce() -> R) -> R {
    stacker::grow(LARGE_STACK_SIZE, callback)
}

/// Like `on_large_stack`.
pub async fn poll_on_large_stack<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|context| on_large_stack(|| future.as_mut().poll(context))).await
}
