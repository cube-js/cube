use crate::iceberg::cube_store::{open_tables, CubeStoreTables};
use crate::iceberg::distributed::channels::Channels;
use crate::iceberg::distributed::codec::IcebergCodec;
use crate::iceberg::distributed::connector::{NodeStream, ServedStream, WorkerConnector};
use crate::iceberg::distributed::WRITE_HEADER;
use crate::iceberg::register_functions;
use crate::iceberg::stages::StageStore;
use crate::iceberg::storage::IcebergStorageFactory;
use crate::queryplanner::QueryPlannerImpl;
use crate::CubeError;
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_distributed::{
    DistributedExt, Worker, WorkerPlanRewriteEvent, WorkerPlanRewriteEventResponse,
    WorkerQueryContext,
};
use http_iceberg::{HeaderMap, HeaderName};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;

pub(super) const PENDING_CONNECTIONS: usize = 64;
/// Finds routers that are gone without closing the connection, and ends their queries.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);
/// Steps of a query can hold up the answers of the other end.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) fn builder() -> Server {
    Server::builder()
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
}

/// Runs the parts of queries that routers and other workers ask this node for.
pub struct WorkerServer {
    connections: mpsc::Sender<std::io::Result<ServedStream>>,
}

impl WorkerServer {
    /// Has to be called on the threads that queries run on.
    pub fn start(
        runtime_env: Arc<RuntimeEnv>,
        storage: Arc<IcebergStorageFactory>,
        runtime: iceberg::Runtime,
        stages: Option<Arc<StageStore>>,
        tables: CubeStoreTables,
        batch_size: usize,
        connector: Arc<dyn WorkerConnector>,
    ) -> Self {
        let channels = Channels::new(connector);
        let worker = Worker::from_session_builder(move |context: WorkerQueryContext| {
            let codec = IcebergCodec::new(
                storage.clone(),
                runtime.clone(),
                stages.clone(),
                tables.clone(),
            );
            let channels = channels.clone();
            async move {
                // The requests of this task to other workers can be the first ones that they get for a write.
                let kept = context.headers.get(WRITE_HEADER).cloned();
                let kept = kept.map(|value| (HeaderName::from_static(WRITE_HEADER), value));
                let mut builder = context
                    .builder
                    .with_distributed_passthrough_headers(HeaderMap::from_iter(kept))?
                    .with_distributed_user_codec(codec)
                    .with_distributed_channel_resolver(channels)
                    .with_distributed_worker_plan_rewrite_handler(
                        |event: WorkerPlanRewriteEvent<'_>| {
                            open_tables(event.plan.as_ref());
                            Ok(WorkerPlanRewriteEventResponse::new(event.plan))
                        },
                    );
                QueryPlannerImpl::register_functions(&mut builder);
                register_functions(&mut builder);
                let config = builder.config().take().unwrap_or_default();
                Ok::<_, DataFusionError>(
                    builder
                        .with_config(config.with_batch_size(batch_size))
                        .build(),
                )
            }
        })
        .with_runtime_env(runtime_env)
        .with_version(crate::VERSION);
        let (connections, incoming) = mpsc::channel(PENDING_CONNECTIONS);
        let server = builder()
            .add_service(worker.into_worker_server())
            .serve_with_incoming(ReceiverStream::new(incoming));
        // Ends when `connections` is dropped and the last of them is closed.
        tokio::spawn(async move {
            if let Err(e) = server.await {
                log::error!("Iceberg worker server failed: {}", e);
            }
        });
        Self { connections }
    }

    pub async fn serve(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError> {
        self.connections
            .send(Ok(ServedStream(connection)))
            .await
            .map_err(|_| CubeError::internal("Iceberg worker server is stopped".to_string()))
    }
}
