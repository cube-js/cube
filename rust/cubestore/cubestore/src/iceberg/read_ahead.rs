//! Starts to read small files before their turn, as most of their time goes to waiting for storage.

use crate::iceberg::files::BatchStream;
use datafusion::arrow::array::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt};
use std::collections::VecDeque;
use std::future::Future;
use tokio_util::task::AbortOnDropHandle;

/// Files that a partition has open at most.
const MAX_FILES: usize = 16;
/// Bytes that the files a partition has open can have together. A larger file is read alone.
const MAX_BYTES: u64 = 8 << 20;

/// Holds the files that are open to `MAX_BYTES`.
struct Limit<T> {
    /// Its turn comes when there is space for it. It didn't fit next to the open ones.
    next: Option<(T, u64)>,
    bytes: u64,
}

impl<T> Limit<T> {
    fn new() -> Self {
        Self {
            next: None,
            bytes: 0,
        }
    }

    /// Returns the file if it can be opened now, and keeps it as the next one otherwise.
    fn admit(&mut self, (file, size): (T, u64), is_idle: bool) -> Option<(T, u64)> {
        if !is_idle && self.bytes.saturating_add(size) > MAX_BYTES {
            self.next = Some((file, size));
            return None;
        }
        self.bytes = self.bytes.saturating_add(size);
        Some((file, size))
    }

    fn release(&mut self, size: u64) {
        self.bytes = self.bytes.saturating_sub(size);
    }
}

/// A file up to its first rows.
type Started = AbortOnDropHandle<Result<(Option<Result<RecordBatch>>, BatchStream)>>;

struct ReadAhead<S, T, O> {
    files: S,
    limit: Limit<T>,
    started: VecDeque<(Started, u64)>,
    max_files: usize,
    open: O,
}

/// The rows of the files, in the order of the files, which come with their sizes. If the rows are
/// `limited`, the first files may have enough of them, so it starts with one file and then doubles.
pub fn read_ahead<T, F>(
    files: impl Stream<Item = Result<(T, u64)>> + Send + 'static,
    limited: bool,
    open: impl Fn(T) -> F + Send + 'static,
) -> BatchStream
where
    T: Send + 'static,
    F: Future<Output = Result<BatchStream>> + Send + 'static,
{
    let state = ReadAhead {
        files: files.boxed(),
        limit: Limit::new(),
        started: VecDeque::new(),
        max_files: if limited { 1 } else { MAX_FILES },
        open,
    };
    let files = futures::stream::try_unfold(state, |mut state| async move {
        let rows = state.next_file().await?;
        Ok::<_, DataFusionError>(rows.map(|rows| (rows, state)))
    });
    futures::TryStreamExt::try_flatten(files).boxed()
}

impl<S, T, O, F> ReadAhead<S, T, O>
where
    S: Stream<Item = Result<(T, u64)>> + Unpin,
    O: Fn(T) -> F,
    F: Future<Output = Result<BatchStream>> + Send + 'static,
{
    async fn next_file(&mut self) -> Result<Option<BatchStream>> {
        while self.started.len() < self.max_files {
            let next = match self.limit.next.take() {
                Some(next) => next,
                None => match self.files.next().await {
                    Some(next) => next?,
                    None => break,
                },
            };
            let Some((file, size)) = self.limit.admit(next, self.started.is_empty()) else {
                break;
            };
            let rows = (self.open)(file);
            let started = tokio::spawn(async move {
                let mut rows = rows.await?;
                Ok((rows.next().await, rows))
            });
            self.started
                .push_back((AbortOnDropHandle::new(started), size));
        }
        self.max_files = (self.max_files * 2).min(MAX_FILES);
        let Some((started, size)) = self.started.pop_front() else {
            return Ok(None);
        };
        let (first, rest) = started
            .await
            .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        self.limit.release(size);
        Ok(Some(futures::stream::iter(first).chain(rest).boxed()))
    }
}

/// Runs a job for each of the files, which come with their sizes, and for small ones together.
pub async fn for_each_file<T, F>(
    files: impl IntoIterator<Item = (T, u64)>,
    run: impl Fn(T) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let mut files = files.into_iter().fuse();
    let mut limit = Limit::new();
    let mut running = FuturesUnordered::new();
    loop {
        while running.len() < MAX_FILES {
            let next = limit.next.take().or_else(|| files.next());
            let next = next.and_then(|next| limit.admit(next, running.is_empty()));
            let Some((file, size)) = next else {
                break;
            };
            let job = run(file);
            running.push(async move { job.await.map(|()| size) });
        }
        match running.next().await {
            Some(size) => limit.release(size?),
            None => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::RecordBatchOptions;
    use datafusion::arrow::datatypes::Schema;
    use futures::TryStreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::Instant;

    fn rows(count: usize) -> RecordBatch {
        let options = RecordBatchOptions::new().with_row_count(Some(count));
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap()
    }

    /// Reads files that take a second each to open. Returns the stream and how many were opened.
    fn read(sizes: Vec<u64>, limited: bool) -> (BatchStream, Arc<AtomicUsize>) {
        let opened = Arc::new(AtomicUsize::new(0));
        let count = opened.clone();
        let files = sizes.into_iter().enumerate();
        let files = futures::stream::iter(files.map(|(i, size)| Ok((i + 1, size))));
        let batches = read_ahead(files, limited, move |file| {
            count.fetch_add(1, Ordering::Relaxed);
            async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if file == 100 {
                    return Err(DataFusionError::Execution("No such file".to_string()));
                }
                Ok(futures::stream::iter([Ok(rows(file)), Ok(rows(file))]).boxed())
            }
        });
        (batches, opened)
    }

    async fn seconds(sizes: Vec<u64>, limited: bool) -> u64 {
        let files = sizes.len();
        let started_at = Instant::now();
        let (batches, _) = read(sizes, limited);
        let batches = batches.try_collect::<Vec<_>>().await.unwrap();
        let counts = batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>();
        let expected = (1..=files).flat_map(|n| [n, n]).collect::<Vec<_>>();
        assert_eq!(counts, expected);
        started_at.elapsed().as_secs()
    }

    #[tokio::test(start_paused = true)]
    async fn small_files_are_read_together() {
        assert_eq!(seconds(vec![], false).await, 0);
        assert_eq!(seconds(vec![1000; 32], false).await, 2);
        // One, then two, four and eight more.
        assert_eq!(seconds(vec![1000; 15], true).await, 4);
        assert_eq!(seconds(vec![MAX_BYTES / 2; 4], false).await, 2);
        assert_eq!(seconds(vec![MAX_BYTES; 4], false).await, 4);
        assert_eq!(seconds(vec![u64::MAX, 1, u64::MAX, 1], false).await, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn files_start_only_near_their_turn() {
        for (limited, expected) in [(true, 1), (false, MAX_FILES)] {
            let (mut batches, opened) = read(vec![1000; 99], limited);
            batches.next().await.unwrap().unwrap();
            assert_eq!(opened.load(Ordering::Relaxed), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn errors_come_after_the_rows_before_them() {
        let (batches, _) = read(vec![1000; 120], false);
        let batches = batches.collect::<Vec<_>>().await;
        assert_eq!(batches.len(), 2 * 99 + 1);
        assert!(batches.last().unwrap().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn jobs_of_small_files_run_together() {
        let seconds = async |sizes: Vec<u64>| {
            let started_at = Instant::now();
            let count = AtomicUsize::new(0);
            let files = sizes.iter().map(|size| ((), *size));
            let job = |()| async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                count.fetch_add(1, Ordering::Relaxed);
                Ok(())
            };
            for_each_file(files, job).await.unwrap();
            assert_eq!(count.load(Ordering::Relaxed), sizes.len());
            started_at.elapsed().as_secs()
        };
        assert_eq!(seconds(vec![]).await, 0);
        assert_eq!(seconds(vec![1000; 2 * MAX_FILES]).await, 2);
        assert_eq!(seconds(vec![MAX_BYTES / 2; 4]).await, 2);
        assert_eq!(seconds(vec![u64::MAX, 1, u64::MAX, 1]).await, 4);

        let fail = |_| async { Err(DataFusionError::Execution("No such file".to_string())) };
        assert!(for_each_file([(1, 1)], fail).await.is_err());
    }
}
