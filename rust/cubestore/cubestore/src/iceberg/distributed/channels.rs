use crate::iceberg::distributed::connector::WorkerConnector;
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::SessionConfig;
use datafusion_distributed::grpc::{create_worker_client, BoxCloneSyncChannel};
use datafusion_distributed::{
    ChannelResolver, CoordinatorToWorkerMsg, DistributedExt, ExecuteTaskRequest,
    GetWorkerInfoRequest, GetWorkerInfoResponse, ProducerHead, SetPlanRequest, WorkerChannel,
    WorkerToCoordinatorMsg,
};
use futures::stream::BoxStream;
use http_iceberg::HeaderMap;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tonic::transport::{Channel, Endpoint, Uri};
use url::Url;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Finds workers that are gone without closing the connection, and ends the queries they hold up.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// Steps of a query can hold up the answers of a busy worker, and a query that loses a connection
/// starts again.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_BUFFER: usize = 64 << 20;
/// What a worker sends ahead for one stream before anyone reads it. No memory pool counts it.
const STREAM_WINDOW: u32 = 256 << 10;
/// Smaller windows would make streams wait for the network.
const MIN_STREAM_WINDOW: u32 = 64 << 10;
/// The most that HTTP/2 allows. All queries share the connection, and streams that nobody reads now
/// would use up a smaller window and stop the others.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;

/// Connections to workers. One that breaks is opened again by the next request.
#[derive(Clone)]
pub struct Channels {
    connector: Arc<dyn WorkerConnector>,
    open: Arc<Mutex<HashMap<Url, Channel>>>,
    /// Bytes that a query keeps of the results of one worker, if this node only gathers results.
    result_buffer: Option<usize>,
    stream_window: u32,
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
}

impl Channels {
    pub fn new(connector: Arc<dyn WorkerConnector>) -> Self {
        Self::with_keepalive(connector, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT)
    }

    fn with_keepalive(
        connector: Arc<dyn WorkerConnector>,
        keepalive_interval: Duration,
        keepalive_timeout: Duration,
    ) -> Self {
        Self {
            connector,
            open: Default::default(),
            result_buffer: None,
            stream_window: STREAM_WINDOW,
            keepalive_interval,
            keepalive_timeout,
        }
    }

    /// `partitions` is the number of them in a task.
    pub fn with_result_buffer(mut self, bytes: usize, partitions: usize) -> Self {
        self.result_buffer = Some(bytes);
        let share = u32::try_from(bytes / partitions.max(1)).unwrap_or(u32::MAX);
        self.stream_window = share.clamp(MIN_STREAM_WINDOW, STREAM_WINDOW);
        self
    }

    fn get(&self, url: &Url) -> Result<Channel> {
        let mut channels = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(channel) = channels.get(url) {
            return Ok(channel.clone());
        }
        let connector = self.connector.clone();
        let connect = tower::service_fn(move |uri: Uri| {
            let connector = connector.clone();
            async move {
                // A URL leaves out the default port of its scheme.
                let port = uri.port_u16().unwrap_or(80);
                let worker = format!("{}:{}", uri.host().unwrap_or_default(), port);
                connector.connect(&worker).await.map(TokioIo::new)
            }
        });
        let answer_timeout = self.connector.answer_timeout();
        let channel = Endpoint::from_shared(url.to_string())
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .connect_timeout(CONNECT_TIMEOUT.max(answer_timeout))
            .initial_stream_window_size(self.stream_window)
            .initial_connection_window_size(CONNECTION_WINDOW)
            .http2_keep_alive_interval(self.keepalive_interval)
            // Otherwise the next query finds out that the worker is gone, and waits for it.
            .keep_alive_while_idle(true)
            // Workers that are starting may not answer pings of an open connection either.
            .keep_alive_timeout(self.keepalive_timeout.max(answer_timeout))
            .connect_with_connector_lazy(connect);
        channels.insert(url.clone(), channel.clone());
        Ok(channel)
    }
}

#[async_trait]
impl ChannelResolver for Channels {
    async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
        let channel = BoxCloneSyncChannel::new(self.get(url)?);
        Ok(Box::new(GatheringChannel {
            worker: create_worker_client(channel),
            result_buffer: self.result_buffer,
            stream_window: self.stream_window,
        }))
    }
}

/// Reads each partition on its own when a step gathers all of them. Together, partitions that come
/// early could fill the buffer while a merge of sorted partitions waits for another one.
struct GatheringChannel {
    worker: Box<dyn WorkerChannel>,
    result_buffer: Option<usize>,
    stream_window: u32,
}

#[async_trait]
impl WorkerChannel for GatheringChannel {
    async fn coordinator_channel(
        &mut self,
        headers: HeaderMap,
        set_plan_request: SetPlanRequest,
        c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
        metrics: ExecutionPlanMetricsSet,
        task_ctx: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        self.worker
            .coordinator_channel(headers, set_plan_request, c2w_stream, metrics, task_ctx)
            .await
    }

    async fn execute_task(
        &mut self,
        headers: HeaderMap,
        request: ExecuteTaskRequest,
        metrics: ExecutionPlanMetricsSet,
        task_ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        // Shuffles between workers have a reader for each partition, and many more partitions.
        let is_gathered = matches!(request.producer_head, ProducerHead::None);
        if self.result_buffer.is_none() && !is_gathered {
            let streams = self
                .worker
                .execute_task(headers, request, metrics, task_ctx);
            return streams.await;
        }
        let partitions = request.target_partition_start..request.target_partition_end;
        // One message is always let through, however large it is.
        let buffer = self.result_buffer.unwrap_or(DEFAULT_BUFFER) / partitions.len().max(1);
        let buffer = buffer.saturating_sub(self.stream_window as usize);
        let config = task_ctx.session_config().clone();
        let config =
            config.with_distributed_worker_connection_buffer_budget_bytes(buffer.max(1))?;
        let context = Arc::new(with_config(task_ctx, config));
        let mut streams = Vec::with_capacity(partitions.len());
        for partition in partitions {
            let request = ExecuteTaskRequest {
                task_key: request.task_key,
                target_partition_start: partition,
                target_partition_end: partition + 1,
                producer_head: request.producer_head.clone(),
            };
            let stream =
                self.worker
                    .execute_task(headers.clone(), request, metrics.clone(), &context);
            streams.extend(stream.await?);
        }
        Ok(streams)
    }

    async fn get_worker_info(
        &mut self,
        request: GetWorkerInfoRequest,
    ) -> Result<GetWorkerInfoResponse> {
        self.worker.get_worker_info(request).await
    }
}

fn with_config(context: &TaskContext, config: SessionConfig) -> TaskContext {
    TaskContext::new(
        context.task_id(),
        context.session_id(),
        config,
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        context.runtime_env(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::distributed::connector::{NodeStream, ServedStream};
    use crate::iceberg::distributed::TcpWorkerConnector;

    use crate::CubeError;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::{DistributedConfig, SessionStateBuilderExt, TaskKey, Worker};
    use futures::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio::time::Instant;
    use tonic::transport::Server;

    #[tokio::test]
    async fn silent_workers_are_given_up() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // Takes connections and never says anything on them.
        let _worker = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                connections.push(connection);
            }
        });
        let url = Url::parse(&format!("http://{}", address)).unwrap();
        let channels = Channels::with_keepalive(
            TcpWorkerConnector::new(),
            Duration::from_millis(50),
            Duration::from_millis(50),
        );
        let mut worker = channels.get_worker_client_for_url(&url).await.unwrap();
        let request = worker.get_worker_info(GetWorkerInfoRequest {});
        let result = tokio::time::timeout(Duration::from_secs(10), request).await;
        assert!(result.expect("the request hangs").is_err());
    }

    #[test]
    fn streams_send_no_more_ahead_than_their_part_of_the_buffer() {
        let window = |bytes, partitions| {
            let channels = Channels::new(TcpWorkerConnector::new());
            channels.with_result_buffer(bytes, partitions).stream_window
        };
        assert_eq!(window(64 << 20, 4), STREAM_WINDOW);
        assert_eq!(window(4 << 20, 32), 128 << 10);
        assert_eq!(window(4 << 20, 64), MIN_STREAM_WINDOW);
        assert_eq!(window(0, 0), MIN_STREAM_WINDOW);
    }

    /// Partitions of a request and the bytes that may wait for their reader.
    type RecordedRequest = (std::ops::Range<usize>, usize);

    /// Answers every request with one empty stream for each partition.
    struct RecordingWorker(Arc<Mutex<Vec<RecordedRequest>>>);

    #[async_trait]
    impl WorkerChannel for RecordingWorker {
        async fn coordinator_channel(
            &mut self,
            _headers: HeaderMap,
            _set_plan_request: SetPlanRequest,
            _c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
            _metrics: ExecutionPlanMetricsSet,
            _task_ctx: &Arc<TaskContext>,
        ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
            unimplemented!()
        }

        async fn execute_task(
            &mut self,
            _headers: HeaderMap,
            request: ExecuteTaskRequest,
            _metrics: ExecutionPlanMetricsSet,
            task_ctx: &Arc<TaskContext>,
        ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
            let partitions = request.target_partition_start..request.target_partition_end;
            let options = task_ctx.session_config().options();
            let config = options.extensions.get::<DistributedConfig>().unwrap();
            let buffer = config.worker_connection_buffer_budget_bytes;
            self.0.lock().unwrap().push((partitions.clone(), buffer));
            Ok(partitions
                .map(|_| futures::stream::empty().boxed())
                .collect())
        }

        async fn get_worker_info(
            &mut self,
            _request: GetWorkerInfoRequest,
        ) -> Result<GetWorkerInfoResponse> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn gathered_partitions_have_requests_of_their_own() {
        let requests = async |result_buffer, producer_head| {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let mut channel = GatheringChannel {
                worker: Box::new(RecordingWorker(requests.clone())),
                result_buffer,
                stream_window: STREAM_WINDOW,
            };
            let request = ExecuteTaskRequest {
                task_key: TaskKey {
                    query_id: Default::default(),
                    stage_id: 1,
                    task_number: 0,
                },
                target_partition_start: 2,
                target_partition_end: 5,
                producer_head,
            };
            let state = SessionStateBuilder::new()
                .with_distributed_planner()
                .build();
            let context = SessionContext::new_with_state(state).task_ctx();
            let streams = channel.execute_task(
                HeaderMap::new(),
                request,
                ExecutionPlanMetricsSet::new(),
                &context,
            );
            assert_eq!(streams.await.unwrap().len(), 3);
            let requests = requests.lock().unwrap().clone();
            requests
        };
        let shuffle = || ProducerHead::BroadcastExec {
            output_partitions: 8,
        };
        let own = |buffer| [(2..3, buffer), (3..4, buffer), (4..5, buffer)];
        let window = STREAM_WINDOW as usize;
        // Workers have no buffer for results.
        let default = DEFAULT_BUFFER / 3 - window;
        assert_eq!(requests(None, ProducerHead::None).await, own(default));
        assert_eq!(requests(None, shuffle()).await, [(2..5, DEFAULT_BUFFER)]);
        let router = Some(6 << 20);
        let share = (2 << 20) - window;
        assert_eq!(requests(router, ProducerHead::None).await, own(share));
        assert_eq!(requests(router, shuffle()).await, own(share));
        assert_eq!(requests(Some(window), shuffle()).await, own(1));
    }

    /// Reaches a worker that can vanish without closing its connections.
    struct VanishingWorker {
        vanish: Arc<Notify>,
        /// When the worker is back on the same connections.
        returns_after: Option<Duration>,
        connected: AtomicUsize,
    }

    crate::di_service!(VanishingWorker, [WorkerConnector]);

    #[async_trait]
    impl WorkerConnector for VanishingWorker {
        async fn connect(&self, _worker: &str) -> Result<Box<dyn NodeStream>, CubeError> {
            self.connected.fetch_add(1, Ordering::Relaxed);
            let (client, mut near) = tokio::io::duplex(1 << 16);
            let (mut far, server) = tokio::io::duplex(1 << 16);
            let server = Ok::<_, std::io::Error>(ServedStream(Box::new(server)));
            let connections = futures::stream::iter([server]).chain(futures::stream::pending());
            let worker = Worker::default().into_worker_server();
            let worker = Server::builder().add_service(worker);
            tokio::spawn(worker.serve_with_incoming(connections));
            let (vanish, returns_after) = (self.vanish.clone(), self.returns_after);
            tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut near, &mut far) => return,
                    _ = vanish.notified() => {}
                }
                match returns_after {
                    Some(time) => tokio::time::sleep(time).await,
                    // Keeps both ends open.
                    None => std::future::pending().await,
                }
                let _ = tokio::io::copy_bidirectional(&mut near, &mut far).await;
            });
            Ok(Box::new(client))
        }

        fn answer_timeout(&self) -> Duration {
            Duration::from_secs(2)
        }
    }

    /// Asks a worker before and after it vanishes for a while. Returns the time of the second answer
    /// and the number of connections.
    async fn ask_again(returns_after: Option<Duration>, wait: Duration) -> (Duration, usize) {
        let connector = Arc::new(VanishingWorker {
            vanish: Default::default(),
            returns_after,
            connected: Default::default(),
        });
        let channels = Channels::new(connector.clone());
        let url = Url::parse("http://worker:80").unwrap();
        let ask = async || {
            let mut worker = channels.get_worker_client_for_url(&url).await.unwrap();
            let started_at = Instant::now();
            let answer = worker.get_worker_info(GetWorkerInfoRequest {}).await;
            answer.unwrap();
            started_at.elapsed()
        };
        ask().await;
        connector.vanish.notify_waiters();
        tokio::time::sleep(wait).await;
        (ask().await, connector.connected.load(Ordering::Relaxed))
    }

    #[tokio::test(start_paused = true)]
    async fn idle_connections_to_lost_workers_are_closed() {
        let wait = 2 * (KEEPALIVE_INTERVAL + KEEPALIVE_TIMEOUT);
        let (answered_in, connections) = ask_again(None, wait).await;
        // It is reachable again, as after a restart.
        assert!(answered_in < Duration::from_secs(1));
        assert_eq!(connections, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn connections_to_busy_workers_stay_open() {
        let busy = Duration::from_secs(50);
        let (_, connections) = ask_again(Some(busy), 2 * busy).await;
        assert_eq!(connections, 1);
    }
}
