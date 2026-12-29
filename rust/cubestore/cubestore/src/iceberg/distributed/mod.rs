//! Runs parts of a query on workers. `datafusion-distributed` cuts the plan into stages and moves
//! data between them over gRPC. This module picks the workers and divides the files.

mod channels;
mod codec;
mod connector;
mod server;

pub use codec::{iceberg_scan, IcebergCodec};
pub use connector::{NodeStream, TcpWorkerConnector, WorkerConnector};
pub use server::WorkerServer;

use crate::iceberg::cube_store::{worker_url, CubeStoreScanExec};
use crate::iceberg::distributed::channels::Channels;
use async_trait::async_trait;
use datafusion::common::exec_datafusion_err;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::{
    ChannelResolver, DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedExt,
    DistributedLeafExec, GetWorkerInfoRequest, RouteTaskEvent, RouteTaskEventResponse,
    RouteTaskHandler, ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse, SessionStateBuilderExt,
    WorkerResolver,
};
use futures::future::join_all;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::Instant;
use url::Url;

/// How long a worker is trusted to stay as it was when it last answered, or did not.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);
/// Bytes a query buffers of what workers send to this node, however slow its reader is. It takes more
/// only if one message of each partition is more than that, as a merge needs one of each.
const RESULT_BUFFER: usize = 64 << 20;
/// Slow readers that together may take up the memory limit with these buffers.
const SLOW_READERS: usize = 32;

/// Workers this node sends parts of queries to.
#[derive(Clone)]
pub struct Workers {
    urls: Vec<Url>,
    channels: Channels,
    check_timeout: Duration,
    checks: Arc<tokio::sync::Mutex<HashMap<Url, Check>>>,
    /// Queries that each worker takes part in now.
    running: Arc<Mutex<HashMap<Url, usize>>>,
}

#[derive(Clone, Copy)]
struct Check {
    at: Instant,
    is_available: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // The counters behind it are valid after a panic at any point.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Workers {
    /// `addresses` are those of the select workers, `host:port`. A task of a query has up to
    /// `target_partitions`, and `memory_limit` is that of this node.
    pub fn new(
        addresses: &[String],
        connector: Arc<dyn WorkerConnector>,
        memory_limit: usize,
        target_partitions: usize,
    ) -> Self {
        let urls = addresses.iter().filter_map(|address| {
            worker_url(address)
                .inspect_err(|e| log::error!("Invalid worker address '{}': {}", address, e))
                .ok()
        });
        let urls = urls.collect::<Vec<_>>();
        let buffer = RESULT_BUFFER.min(memory_limit / SLOW_READERS) / urls.len().max(1);
        Self {
            urls,
            check_timeout: connector.answer_timeout(),
            channels: Channels::new(connector).with_result_buffer(buffer, target_partitions),
            checks: Default::default(),
            running: Default::default(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.urls.is_empty()
    }

    /// Picks the workers for a query. `None` if it has to run on this node alone. A query that lost
    /// some of its `previous` workers is divided as before, or it could not use the results of the
    /// tasks that were done.
    pub async fn for_query(
        &self,
        query: &str,
        previous: Option<&QueryWorkers>,
    ) -> Option<Arc<QueryWorkers>> {
        let mut urls = self.available().await;
        if urls.is_empty() {
            return None;
        }
        if let Some(previous) = previous {
            let is_lost = |url: &&Url| !urls.contains(url);
            let lost = previous.urls.iter().filter(is_lost).cloned();
            let lost = lost.collect::<HashSet<_>>();
            if previous.urls.iter().any(|url| !lost.contains(url)) {
                return Some(Arc::new(QueryWorkers {
                    urls: previous.urls.clone(),
                    lost,
                    used: Default::default(),
                    running: self.running.clone(),
                }));
            }
        }
        // Stages of fewer tasks than workers go to the first ones: the least busy, and the same
        // for the same query.
        let running = lock(&self.running).clone();
        urls.sort_by_cached_key(|url| {
            let mut hasher = DefaultHasher::new();
            (query, url.as_str()).hash(&mut hasher);
            let running = running.get(url).copied().unwrap_or(0);
            (running, Reverse(hasher.finish()))
        });
        Some(Arc::new(QueryWorkers {
            urls,
            lost: Default::default(),
            used: Default::default(),
            running: self.running.clone(),
        }))
    }

    /// Workers that answer and run the same version. Plans of other versions may not be readable.
    async fn available(&self) -> Vec<Url> {
        // Held during the checks, so that queries which come together wait for the same ones.
        let mut checks = self.checks.lock().await;
        let mut to_wait_for = Vec::new();
        for url in &self.urls {
            match checks.get_mut(url) {
                Some(check) if check.at.elapsed() <= CHECK_INTERVAL => {}
                // Only the first query after a worker is lost waits for its answer.
                Some(check) if !check.is_available => {
                    check.at = Instant::now();
                    let (this, url) = (self.clone(), url.clone());
                    tokio::spawn(async move {
                        let result = this.check(&url).await;
                        record_check(&mut *this.checks.lock().await, &url, result);
                    });
                }
                _ => to_wait_for.push(url),
            }
        }
        let results = join_all(to_wait_for.iter().map(|url| self.check(url))).await;
        for (url, result) in to_wait_for.into_iter().zip(results) {
            record_check(&mut checks, url, result);
        }
        let is_available = |url: &&Url| checks.get(*url).is_some_and(|c| c.is_available);
        self.urls.iter().filter(is_available).cloned().collect()
    }

    /// Fails unless the node answers and runs this version. Others could ignore a part of a plan.
    pub async fn require_same_version(&self, node: &str) -> Result<()> {
        let url = worker_url(node).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let is_known = |check: &Check| check.is_available && check.at.elapsed() <= CHECK_INTERVAL;
        if self.checks.lock().await.get(&url).is_some_and(is_known) {
            return Ok(());
        }
        let result = self.check(&url).await;
        record_check(&mut *self.checks.lock().await, &url, result.clone());
        result.map_err(|e| {
            exec_datafusion_err!(
                "Unable to read a Cube Store table from node {}, which has its rows: {}",
                node,
                e
            )
        })
    }

    /// Whether a worker that a query used is gone. Later queries don't use it either.
    pub async fn lost_any(&self, query: &QueryWorkers) -> bool {
        let used = lock(&query.used).iter().cloned().collect::<Vec<_>>();
        let results = join_all(used.iter().map(|url| self.check(url))).await;
        let is_lost = results.iter().any(|result| result.is_err());
        let mut checks = self.checks.lock().await;
        for (url, result) in used.iter().zip(results) {
            record_check(&mut checks, url, result);
        }
        is_lost
    }

    async fn check(&self, url: &Url) -> std::result::Result<(), String> {
        let version = async {
            let mut worker = self.channels.get_worker_client_for_url(url).await?;
            worker.get_worker_info(GetWorkerInfoRequest {}).await
        };
        match tokio::time::timeout(self.check_timeout, version).await {
            Ok(Ok(info)) if info.version == crate::VERSION => Ok(()),
            Ok(Ok(info)) => Err(format!("it runs version '{}'", info.version)),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("no answer in time".to_string()),
        }
    }

    /// Makes a session run its queries on `workers`.
    pub fn configure(
        &self,
        builder: SessionStateBuilder,
        workers: Arc<QueryWorkers>,
        codec: IcebergCodec,
        task_size: usize,
    ) -> Result<SessionStateBuilder> {
        let for_scans = workers.clone();
        let mut builder = builder
            .with_distributed_planner()
            .with_distributed_user_codec(codec)
            .with_distributed_channel_resolver(self.channels.clone())
            .with_distributed_worker_resolver(AvailableWorkers(workers.clone()))
            .with_distributed_desired_task_count_handler(move |event: DesiredTaskCountEvent<'_>| {
                desired_tasks(event, task_size)
            })
            .with_distributed_scale_up_leaf_node_handler(move |event: ScaleUpLeafNodeEvent<'_>| {
                divide_scan(event, for_scans.urls())
            })
            .with_distributed_route_task_handler(TaskPlacement(workers.clone()))
            // Only for plans that are shown, and it sends all keys again.
            .with_distributed_dynamic_filter_collection(false)?;
        let config = builder.config().get_or_insert_default();
        // InterleaveExec needs the same partitions in all inputs, but the numbers of tasks that
        // are chosen for them later change those.
        config.options_mut().optimizer.prefer_existing_union = true;
        config.set_extension(workers);
        Ok(builder)
    }
}

fn record_check(
    checks: &mut HashMap<Url, Check>,
    url: &Url,
    result: std::result::Result<(), String>,
) {
    let check = Check {
        at: Instant::now(),
        is_available: result.is_ok(),
    };
    let previous = checks.insert(url.clone(), check);
    match result {
        Err(e) if previous.is_none_or(|p| p.is_available) => {
            log::warn!("Iceberg queries will not use worker {}: {}", url, e)
        }
        Ok(()) if previous.is_some_and(|p| !p.is_available) => {
            log::info!("Iceberg queries use worker {} again", url)
        }
        _ => {}
    }
}

/// Workers of one query, the preferred ones first.
pub struct QueryWorkers {
    urls: Vec<Url>,
    /// Other workers take the tasks of these ones.
    lost: HashSet<Url>,
    used: Mutex<HashSet<Url>>,
    running: Arc<Mutex<HashMap<Url, usize>>>,
}

impl QueryWorkers {
    pub fn urls(&self) -> &[Url] {
        &self.urls
    }

    /// Starts a task on its worker, or on the next one that takes it.
    async fn start_task<T, F: Future<Output = Result<T>>>(
        &self,
        task: usize,
        task_count: usize,
        start_on: impl Fn(Url) -> F,
    ) -> Option<Result<T>> {
        let mut result = None;
        let urls = workers_of_tasks(&self.urls, task_count);
        let urls = urls.iter().cycle().skip(task).take(urls.len());
        for url in urls.filter(|url| !self.lost.contains(*url)) {
            match start_on(url.clone()).await {
                Ok(started) => {
                    self.count_use(url);
                    return Some(Ok(started));
                }
                Err(e) => {
                    log::warn!(
                        "Unable to start a task of an Iceberg query on {}: {}",
                        url,
                        e
                    );
                    result = Some(Err(e));
                }
            }
        }
        result
    }

    fn count_use(&self, url: &Url) {
        if lock(&self.used).insert(url.clone()) {
            *lock(&self.running).entry(url.clone()).or_default() += 1;
        }
    }
}

impl Drop for QueryWorkers {
    fn drop(&mut self) {
        let mut running = lock(&self.running);
        for url in lock(&self.used).drain() {
            if let Some(count) = running.get_mut(&url) {
                *count = count.saturating_sub(1);
            }
        }
    }
}

struct AvailableWorkers(Arc<QueryWorkers>);

impl WorkerResolver for AvailableWorkers {
    fn get_urls(&self) -> Result<Vec<Url>> {
        Ok(self.0.urls.clone())
    }
}

/// A scan takes one task for every `task_size` bytes of files. The planner limits them to the
/// number of workers and leaves a query of a single task on this node.
fn desired_tasks(
    event: DesiredTaskCountEvent<'_>,
    task_size: usize,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let (size, max_workers) = if let Some(scan) = cube_store_scan(event.plan.as_ref()) {
        (scan.scan().size(), scan.scan().max_workers())
    } else {
        let (_, splits) = iceberg_scan(event.plan.as_ref())?;
        (splits.total_size(), splits.max_workers())
    };
    let tasks = (size as f64 / task_size.max(1) as f64).min(max_workers as f64);
    Some(Ok(DesiredTaskCountEventResponse::soft(tasks)))
}

fn divide_scan(
    event: ScaleUpLeafNodeEvent<'_>,
    workers: &[Url],
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    if event.task_count <= 1 {
        return None;
    }
    let workers = workers_of_tasks(workers, event.task_count);
    let workers = workers.into_iter().cycle().take(event.task_count);
    let workers = workers.collect::<Vec<_>>();
    let parts = if let Some(scan) = cube_store_scan(event.plan.as_ref()) {
        scan.for_workers(&workers)
    } else {
        let (source, splits) = iceberg_scan(event.plan.as_ref())?;
        splits
            .for_workers(&workers)
            .into_iter()
            .map(|part| source.with_splits(Arc::new(part)))
            .map(|part| DataSourceExec::from_data_source(part) as Arc<dyn ExecutionPlan>)
            .collect::<Vec<_>>()
    };
    let plan = DistributedLeafExec::try_new(event.plan.clone(), parts);
    Some(plan.map(|plan| ScaleUpLeafNodeEventResponse::new(Arc::new(plan))))
}

fn cube_store_scan(plan: &dyn ExecutionPlan) -> Option<&CubeStoreScanExec> {
    plan.downcast_ref()
}

/// The workers for the tasks of a stage, then the others, which take over if one is lost. The
/// order of the first ones is the same for all queries, as kept results depend on it.
fn workers_of_tasks(workers: &[Url], task_count: usize) -> Vec<Url> {
    let mut workers = workers.to_vec();
    let used = task_count.min(workers.len());
    workers[..used].sort();
    workers
}

/// Whether an error is from the connection to a worker and not from the query that runs there.
pub fn is_disconnected(error: &DataFusionError) -> bool {
    match error.find_root() {
        // A worker that loses another one sends the text of the status only.
        DataFusionError::External(e) => {
            e.is::<tonic::Status>() || e.to_string().starts_with("code: '")
        }
        _ => false,
    }
}

struct TaskPlacement(Arc<QueryWorkers>);

#[async_trait]
impl RouteTaskHandler for TaskPlacement {
    async fn handle(&self, event: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        self.0
            .start_task(event.task_key.task_number, event.task_count, |url| {
                event.dialer.dial(url)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CubeError;
    use datafusion::error::DataFusionError;
    use datafusion_distributed::Worker;
    use futures::StreamExt;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    /// Reaches workers without TCP. They take `start` before they answer.
    struct SlowConnector {
        start: Duration,
        /// Whether the connection opens before the worker has started.
        opens_early: bool,
        answer_timeout: Duration,
        connected: Mutex<Vec<String>>,
    }

    crate::di_service!(SlowConnector, [WorkerConnector]);

    #[async_trait]
    impl WorkerConnector for SlowConnector {
        async fn connect(&self, worker: &str) -> Result<Box<dyn NodeStream>, CubeError> {
            lock(&self.connected).push(worker.to_string());
            let (early, late) = match self.opens_early {
                true => (Duration::ZERO, self.start),
                false => (self.start, Duration::ZERO),
            };
            tokio::time::sleep(early).await;
            let (client, server) = tokio::io::duplex(1 << 16);
            let worker = Worker::default().with_version(crate::VERSION);
            let connections = futures::stream::iter([Ok::<_, std::io::Error>(
                connector::ServedStream(Box::new(server)),
            )])
            .chain(futures::stream::pending());
            let server = Server::builder().add_service(worker.into_worker_server());
            tokio::spawn(async move {
                tokio::time::sleep(late).await;
                server.serve_with_incoming(connections).await
            });
            Ok(Box::new(client))
        }

        fn answer_timeout(&self) -> Duration {
            self.answer_timeout
        }
    }

    #[tokio::test(start_paused = true)]
    async fn connectors_decide_how_workers_are_reached() {
        for (start, opens_early, answer_timeout, found) in [
            (10, false, 30, true),
            (10, false, 3, false),
            (40, true, 60, true),
            (40, true, 35, false),
        ] {
            let connector = Arc::new(SlowConnector {
                start: Duration::from_secs(start),
                opens_early,
                answer_timeout: Duration::from_secs(answer_timeout),
                connected: Default::default(),
            });
            let workers = Workers::new(&["worker:80".to_string()], connector.clone(), 1 << 30, 4);
            assert_eq!(workers.for_query("q", None).await.is_some(), found);
            assert_eq!(*lock(&connector.connected), ["worker:80"]);
        }
    }

    fn connect_to(addresses: &[String]) -> Workers {
        Workers::new(addresses, TcpWorkerConnector::new(), 1 << 30, 4)
    }

    #[test]
    fn only_broken_connections_are_disconnected() {
        let external = |e: Box<dyn std::error::Error + Send + Sync>| DataFusionError::External(e);
        let status = tonic::Status::unknown("h2 protocol error");
        assert!(is_disconnected(&external(status.to_string().into())));
        let broken = external(Box::new(status));
        assert!(is_disconnected(&broken));
        assert!(is_disconnected(&DataFusionError::Shared(Arc::new(broken))));
        // As a worker sends errors of its storage.
        assert!(!is_disconnected(&external("404 Not Found".into())));
        let storage = iceberg::Error::new(iceberg::ErrorKind::Unexpected, "404 Not Found");
        assert!(!is_disconnected(&iceberg_datafusion::to_datafusion_error(
            storage
        )));
    }

    #[tokio::test]
    async fn no_worker_answers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = listener.local_addr().unwrap().to_string();
        drop(listener);
        assert!(connect_to(&[closed]).for_query("q", None).await.is_none());
        assert!(connect_to(&[]).for_query("q", None).await.is_none());
    }

    #[tokio::test]
    async fn only_workers_of_this_version_are_used() {
        let mut addresses = Vec::new();
        for version in [crate::VERSION, "0.0.1"] {
            let worker = Worker::default().with_version(version);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addresses.push(listener.local_addr().unwrap().to_string());
            let server = Server::builder().add_service(worker.into_worker_server());
            tokio::spawn(server.serve_with_incoming(TcpListenerStream::new(listener)));
        }
        let workers = connect_to(&addresses);
        workers.require_same_version(&addresses[0]).await.unwrap();
        let error = workers.require_same_version(&addresses[1]).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("it runs version '0.0.1'"), "{}", error);

        let query = connect_to(&addresses).for_query("q", None).await.unwrap();
        let expected = Url::parse(&format!("http://{}", addresses[0])).unwrap();
        assert_eq!(query.urls(), [expected]);
    }

    #[tokio::test]
    async fn queries_prefer_the_least_busy_workers() {
        let workers = connect_to(&["a:1".to_string(), "b:1".to_string()]);
        for url in &workers.urls {
            record_check(&mut *workers.checks.lock().await, url, Ok(()));
        }
        let first = workers.for_query("q", None).await.unwrap();
        let again = workers.for_query("q", None).await.unwrap();
        assert_eq!(first.urls(), again.urls());
        first.count_use(&first.urls()[0]);
        let other = workers.for_query("q", None).await.unwrap();
        assert_eq!(other.urls()[0], first.urls()[1]);
    }

    #[test]
    fn stages_use_the_same_workers_in_the_same_order() {
        let url = |name: &str| Url::parse(&format!("http://{}:1", name)).unwrap();
        let workers = ["c", "b", "a"].map(url);
        assert_eq!(workers_of_tasks(&workers, 1), workers);
        assert_eq!(workers_of_tasks(&workers, 2), ["b", "c", "a"].map(url));
        for count in [3, 4] {
            assert_eq!(workers_of_tasks(&workers, count), ["a", "b", "c"].map(url));
        }
        assert!(workers_of_tasks(&[], 2).is_empty());
    }

    #[tokio::test]
    async fn tasks_of_a_lost_worker_count_for_the_one_that_takes_them() {
        let workers = connect_to(&["a:1", "b:1", "c:1"].map(str::to_string));
        for url in &workers.urls {
            record_check(&mut *workers.checks.lock().await, url, Ok(()));
        }
        let query = workers.for_query("q", None).await.unwrap();
        let [lost, next, _] = query.urls() else {
            panic!("Expected three workers")
        };
        let start_on = |url: Url| async move {
            if url == *lost {
                return Err(DataFusionError::Internal("lost".to_string()));
            }
            Ok(url)
        };
        let started = query.start_task(0, 1, start_on).await.unwrap().unwrap();
        assert_eq!(started, *next);
        assert_eq!(*lock(&workers.running), HashMap::from([(next.clone(), 1)]));

        let error = Err("lost".to_string());
        record_check(&mut *workers.checks.lock().await, lost, error);
        let again = workers.for_query("other", Some(&query)).await.unwrap();
        assert_eq!(again.urls(), query.urls());
        let start_on = |url: Url| async { Ok(url) };
        let started = again.start_task(0, 1, start_on).await.unwrap();
        assert_eq!(started.unwrap(), *next);

        // None of its workers are left, but others are.
        let lost_all = QueryWorkers {
            urls: vec![lost.clone()],
            lost: Default::default(),
            used: Default::default(),
            running: workers.running.clone(),
        };
        let again = workers.for_query("q", Some(&lost_all)).await.unwrap();
        assert_eq!(again.urls().len(), 2);
        assert!(!again.urls().contains(lost));
        let started = again.start_task(0, 1, start_on).await.unwrap();
        assert_ne!(started.unwrap(), *lost);

        let refuse = |_| async { Err::<(), _>(DataFusionError::Internal("lost".to_string())) };
        assert!(query.start_task(0, 1, refuse).await.unwrap().is_err());
    }

    #[tokio::test]
    async fn queries_do_not_wait_for_a_lost_worker() {
        // Accepts connections and never answers.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let workers = connect_to(&[listener.local_addr().unwrap().to_string()]);
        assert!(workers.for_query("q", None).await.is_none());
        let long_ago = Instant::now() - 2 * CHECK_INTERVAL;
        for check in workers.checks.lock().await.values_mut() {
            check.at = long_ago;
        }
        let start = Instant::now();
        assert!(workers.for_query("q", None).await.is_none());
        assert!(start.elapsed() < workers.check_timeout / 2);
    }

    #[test]
    fn busy_workers_are_counted_once_per_query() {
        let url = Url::parse("http://a:1").unwrap();
        let running = Arc::new(Mutex::new(HashMap::new()));
        let query = QueryWorkers {
            urls: vec![url.clone()],
            lost: Default::default(),
            used: Default::default(),
            running: running.clone(),
        };
        query.count_use(&url);
        query.count_use(&url);
        assert_eq!(lock(&running)[&url], 1);
        drop(query);
        assert_eq!(lock(&running)[&url], 0);
    }
}
