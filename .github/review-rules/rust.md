# Review rules: Rust

Read when the diff touches `rust/` or the native extension.

## correctness

### Untrusted or optional data is unwrapped

Flag a new `unwrap()`, `expect()` or index on data from the wire, a query, the metastore or an optional config field. The panic takes down the connection or the process. Return an error.

### A gauge or counter is released on one exit path

Flag an increment whose decrement is a statement on the way out. An early return, a `?` or a cancelled future skips it and the value drifts. Use a guard that decrements in `Drop`.

### A group of loops hides the first one that dies

Flag waiting on several long-running tasks with `join_all` when some run until shutdown. A task that fails or panics never ends the wait, so the process looks alive and serves nothing. End on the first failure.

### A check after a write reports it as failed

Flag a memory, quota or timeout check that runs after a command has written and turns its result into an error. The client is told a committed write failed and may repeat it. Check before the command runs.

### A tokio file is read or uploaded before it is flushed

Flag a `tokio::fs::File` that is written with `write_all` and then dropped, uploaded or reopened without `flush().await`. `write_all` returns while a background thread is still writing, so the reader can see an empty file, and a write error is lost.

### A query plan changes and its version doesn't

Flag a DataFusion upgrade, or a change to how nodes write or read `SerializedPlan`, `WorkerPlanningParams` or plan extension nodes, after which old and new nodes fail on each other's plans or return other rows, when `SERIALIZED_PLAN_VERSION` isn't bumped.

## performance

### An object storage retry waits a flat or uncapped time

Flag a remote filesystem retry with a fixed delay, or one that doubles with no cap. Under throttling every attempt lands in the same window. Use the capped `retry_with_backoff` in `rust/cubestore/cubestore/src/remotefs/s3.rs`.

### An async mutex guards a section that never awaits

Flag a `tokio::sync::Mutex` or `RwLock` on a hot path whose guard is held across no `.await`. Handing it over waits for the next task to be polled, so waiters pile up. Use a synchronous lock.

### A metric label holds an unbounded value

Flag a metric label or tag taken from a query, a user, a table name or anything a client chooses. Each value is a new series kept for the life of the process. Map it to a fixed set.

### A client can hold a connection without authenticating

Flag a wait on a client's first bytes, TLS step or auth message with no deadline, or a per-connection buffer with no cap. Any host that can reach the port can then exhaust sockets and memory.

## exposure

### A debug log prints a credential

Flag a `debug!` or `trace!` that formats a whole request, startup message, config or connection struct. They carry tokens and passwords, and users share trace logs. Log named fields.
