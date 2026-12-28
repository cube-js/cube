use std::future::{poll_fn, Future};
use std::pin::pin;

/// Enough for the 2,000 `UNION` and 4,000 operators that `sql::depth` allows. Only what is used of
/// it takes memory.
const LARGE_STACK_SIZE: usize = 64 << 20;
/// The rest of an 8 MiB stack is far more than what a query uses before its planning starts.
const MIN_FREE_STACK_SIZE: usize = 7680 << 10;

/// DataFusion moves on to a new stack when it runs out, but clones and visits of expressions stay
/// on the one they start on. By default that can have 128 KiB left, enough for 100 terms of `OR`.
/// For processes whose threads have a stack of 8 MiB: smaller ones would always need a new one.
pub fn keep_stack_free() {
    recursive::set_minimum_stack_size(MIN_FREE_STACK_SIZE);
    recursive::set_stack_allocation_size(LARGE_STACK_SIZE);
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
