pub mod message;

#[cfg(not(target_os = "windows"))]
mod priority_queue;
pub mod transport;
#[cfg(not(target_os = "windows"))]
pub mod worker_pool;

#[cfg(not(target_os = "windows"))]
pub mod worker_services;

pub mod rate_limiter;

pub mod ingestion;

#[cfg(not(target_os = "windows"))]
use crate::cluster::priority_queue::Priority;
#[cfg(not(target_os = "windows"))]
use crate::cluster::worker_pool::{worker_main, WorkerPool};
#[cfg(not(target_os = "windows"))]
use crate::cluster::worker_services::{
    Callable, Configurator, DefaultServicesServerProcessor, DefaultServicesTransport,
    WorkerProcessing,
};

use crate::app_metrics;
use crate::cluster::message::NetworkMessage;
use crate::cluster::rate_limiter::{ProcessRateLimiter, TaskType, TraceIndex};
use crate::cluster::transport::{ClusterTransport, MetaStoreTransport, WorkerConnection};
use crate::config::injection::{DIService, Injector};
use crate::config::is_router;
#[allow(unused_imports)]
use crate::config::{Config, ConfigObj, RepartitionStrategy, TopKAggregateStrategy};
use crate::iceberg::{IcebergConnections, IcebergService};
use crate::metastore::chunks::chunk_file_name;
use crate::metastore::job::{Job, JobRunnerPool, JobStatus, JobType};
use crate::metastore::{
    deactivate_table_on_corrupt_data, Chunk, IdRow, MetaStore, MetaStoreEvent, Partition, RowKey,
    TableId,
};
use crate::metastore::{
    MetaStoreRpcClientTransport, MetaStoreRpcMethodCall, MetaStoreRpcMethodResult,
    MetaStoreRpcServer,
};
use crate::queryplanner::planning::get_worker_plan;
use crate::queryplanner::query_executor::{QueryExecutor, SerializedRecordBatchStream};
use crate::queryplanner::serialized_plan::SerializedPlan;
use crate::remotefs::local_disk::{touch_in_order, LocalDisk};
use crate::remotefs::queue::QueueRemoteFs;
use crate::remotefs::RemoteFs;
use crate::store::ChunkDataStore;
use crate::telemetry::tracing::{
    record_result, record_trace_obj, trace_obj_request_id, ProcessMemoryWindow, TraceIdAndSpanId,
    TracingHelper,
};
use crate::trace::{MainTrace, OpKind, SubprocessTrace, WorkerTrace};
use crate::util::memory::MemoryHandler;
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::cube_ext;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::{ExecutionPlan, RecordBatchStream, SendableRecordBatchStream};
use futures::future::join_all;
use futures::future::BoxFuture;
use futures::task::{Context, Poll};
use futures::{Future, Stream};
use futures_timer::Delay;
use ingestion::job_processor::JobProcessor;
use ingestion::job_runner::JobRunner;
use itertools::Itertools;
use log::{debug, error, info, warn};
use mockall::automock;
#[cfg(not(target_os = "windows"))]
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId};
#[cfg(not(target_os = "windows"))]
use opentelemetry::Context as OtelContext;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Weak;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::SystemTime;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::broadcast::{Receiver, Sender};
use tokio::sync::{oneshot, watch, Notify, RwLock};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{instrument, Instrument};
#[cfg(not(target_os = "windows"))]
use tracing_opentelemetry::OpenTelemetrySpanExt;

const REPARTITION_MIN_ROWS_PER_CHILD: u64 = 50_000;

#[automock]
#[async_trait]
pub trait Cluster: DIService + Send + Sync {
    async fn notify_job_runner(&self, node_name: String) -> Result<(), CubeError>;

    fn config(&self) -> Arc<dyn ConfigObj>;

    /// Send full select to a worker, which will act as the main node for the query.
    async fn route_select(
        &self,
        node_name: &str,
        plan: SerializedPlan,
    ) -> Result<(SchemaRef, Vec<SerializedRecordBatchStream>), CubeError>;

    /// Runs select on a single worker node to get partial results from that worker.
    async fn run_select(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<Vec<RecordBatch>, CubeError>;

    /// Runs explain analyze on a single worker node to get pretty printed physical plan
    /// from that worker.
    async fn run_explain_analyze(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<String, CubeError>;

    /// Detailed-trace path: ask a main worker to run the full router plan for real
    /// and return the assembled `MainTrace` (its ops + collected per-worker traces).
    async fn run_router_select_detailed(
        &self,
        node_name: &str,
        plan: SerializedPlan,
    ) -> Result<MainTrace, CubeError>;

    /// Detailed-trace mirror of [run_select]: runs the worker part for real and
    /// returns both the result rows (for the main to merge) and the worker's trace.
    async fn run_select_detailed(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<(Vec<RecordBatch>, WorkerTrace), CubeError>;

    /// Like [run_select], but streams results as they are requested.
    /// This allows to send only a limited number of results, if the caller does not need all.
    async fn run_select_stream(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<SendableRecordBatchStream, CubeError>;

    /// Plans the worker part of a select to run in this process, once its files and chunks are here.
    /// Returns `None` if `node_name` is another node.
    async fn plan_local_select(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, CubeError>;

    async fn available_nodes(&self) -> Result<Vec<String>, CubeError>;

    fn server_name(&self) -> &str;

    async fn warmup_download(
        &self,
        node_name: &str,
        remote_path: String,
        expected_file_size: Option<u64>,
    ) -> Result<(), CubeError>;

    async fn warmup_partition(
        &self,
        partition: IdRow<Partition>,
        chunks: Vec<IdRow<Chunk>>,
    ) -> Result<(), CubeError>;

    async fn add_memory_chunk(
        &self,
        node_name: &str,
        chunk_name: String,
        batch: RecordBatch,
    ) -> Result<(), CubeError>;

    async fn free_memory_chunk(&self, node_name: &str, chunk_name: String)
        -> Result<(), CubeError>;
    async fn free_deleted_memory_chunks(
        &self,
        node_name: &str,
        chunk_names: Vec<String>,
    ) -> Result<(), CubeError>;

    fn job_result_listener(&self) -> JobResultListener;

    /// Gives a process of this node to an Iceberg query until its connections are closed: a select
    /// worker that no select needs, or the one of a job if the query writes.
    async fn host_iceberg_query(
        &self,
        connections: IcebergConnections,
        is_write: bool,
    ) -> Result<(), CubeError>;

    fn node_name_by_partition(&self, p: &IdRow<Partition>) -> String;

    async fn node_name_for_chunk_repartition(
        &self,
        chunk: &IdRow<Chunk>,
    ) -> Result<String, CubeError>;

    async fn process_message_on_worker(&self, m: NetworkMessage) -> NetworkMessage;

    async fn process_metastore_message(&self, m: NetworkMessage) -> NetworkMessage;

    async fn schedule_repartition(&self, p: &IdRow<Partition>) -> Result<(), CubeError>;
}

crate::di_service!(MockCluster, [Cluster]);

#[derive(Clone, Debug, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum JobEvent {
    Started(RowKey, JobType),
    Success(RowKey, JobType),
    Orphaned(RowKey, JobType),
    Error(RowKey, JobType, String),
}

pub struct ClusterImpl {
    this: Weak<ClusterImpl>,
    // Used in order to avoid cycle dependencies.
    // Convention is every service can reference cluster but cluster shouldn't reference services.
    // TODO revisit cycle dependencies: try to extract cluster transport separately?
    // Weak to avoid cycle reference counting and memory leaks
    injector: Weak<Injector>,
    remote_fs: Arc<dyn RemoteFs>,
    meta_store: Arc<dyn MetaStore>,
    cluster_transport: Arc<dyn ClusterTransport>,
    connect_timeout: Duration,
    server_name: String,
    server_addresses: Vec<String>,
    job_notify: Arc<Notify>,
    long_running_job_notify: Arc<Notify>,
    csv_import_job_notify: Arc<Notify>,
    meta_store_sender: Sender<MetaStoreEvent>,
    #[cfg(not(target_os = "windows"))]
    select_process_pool: RwLock<Option<Arc<SelectWorkerPool>>>,
    config_obj: Arc<dyn ConfigObj>,
    query_executor: Arc<dyn QueryExecutor>,
    stop_token: CancellationToken,
    close_worker_socket_tx: watch::Sender<bool>,
    close_worker_socket_rx: RwLock<watch::Receiver<bool>>,
    tracing_helper: Arc<dyn TracingHelper>,
    process_rate_limiter: Arc<dyn ProcessRateLimiter>,
}

crate::di_service!(ClusterImpl, [Cluster]);

/// Planning decisions the sending node takes from its own configuration and that the receiving node
/// must reproduce. Each of these shapes both the worker subtree and the node that combines it, so a
/// receiver planning its half from a different value returns wrong rows instead of failing. They
/// travel with the query so that the sender's configuration decides for the whole plan.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanningFlags {
    pub group_by_limit_factor: usize,
    pub topk_strategy: TopKAggregateStrategy,
}

impl PlanningFlags {
    pub fn from_config(config: &dyn ConfigObj) -> PlanningFlags {
        PlanningFlags {
            group_by_limit_factor: config.group_by_limit_factor(),
            topk_strategy: config.topk_aggregate_strategy(),
        }
    }
}

/// Parameters that the worker node uses to plan queries.  Generally, it needs to construct the same
/// query plans as the router node (or if there are multiple levels of cluster send, the node from
/// which it received the query).  We include the necessary information here.
#[derive(Copy, Clone, Debug, Serialize, Deserialize)]
pub struct WorkerPlanningParams {
    pub worker_partition_count: usize,
    /// Absent from a sender that predates the flags. Such a sender planned its half from its own
    /// configuration, so the receiver falls back to its own -- the same value, as long as the two
    /// binaries still agree on the defaults.
    #[serde(default)]
    pub flags: Option<PlanningFlags>,
    /// Whether to fail with [ROWS_MOVED] if rows of the plan are gone. Cube Store's own queries start
    /// right after they are planned, and read a chunk that was lost from memory as empty. Those that
    /// can start much later would miss rows that compaction has moved in the meantime.
    #[serde(default)]
    pub requires_all_rows: bool,
}

/// Starts the message of an error after which a query can succeed if it's planned again.
pub const ROWS_MOVED: &str = "Rows of a Cube Store table were moved before the query read them";

impl WorkerPlanningParams {
    // TODO: We might simply avoid the need to call this function.
    pub fn no_worker() -> WorkerPlanningParams {
        WorkerPlanningParams {
            worker_partition_count: 1,
            flags: None,
            requires_all_rows: false,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum WorkerMessage {
    Select(
        SerializedPlan,
        WorkerPlanningParams,
        HashMap<String, String>,
        HashMap<u64, Vec<SerializedRecordBatchStream>>,
        Option<TraceIdAndSpanId>,
        /// When true the subprocess collects a `SubprocessTrace` for the run.
        bool,
    ),
    /// Serves the parts of an Iceberg query until its connections are closed.
    Iceberg(IcebergConnections),
}

#[cfg(not(target_os = "windows"))]
type SelectWorkerPool = WorkerPool<WorkerConfigurator, WorkerProcessor, WorkerServicesTransport>;

const SUBPROCESS_TYPE_ENV: &str = "_CUBESTORE_SUBPROCESS_TYPE";
const SELECT_WORKER: &str = "SELECT_WORKER";

/// How soon it is known that the job of an Iceberg query failed before the query could start.
const ICEBERG_JOB_CHECK_INTERVAL: Duration = Duration::from_secs(2);

/// Whether this process is one of those that a node starts for selects or jobs.
pub fn is_subprocess() -> bool {
    std::env::var_os(SUBPROCESS_TYPE_ENV).is_some()
}

#[cfg(not(target_os = "windows"))]
pub struct WorkerConfigurator;

#[cfg(not(target_os = "windows"))]
#[async_trait]
impl Configurator for WorkerConfigurator {
    type Config = Config;
    type ServicesRequest = ();
    type ServicesResponse = ();

    fn setup(runtime: &Runtime) {
        let startup = SELECT_WORKER_SETUP.read().unwrap();
        if startup.is_some() {
            startup.as_ref().unwrap()(runtime);
        }
    }

    async fn configure(
        _services_client: Arc<
            dyn Callable<Request = Self::ServicesRequest, Response = Self::ServicesResponse>,
        >,
    ) -> Result<Self::Config, CubeError> {
        let custom_fn = SELECT_WORKER_CONFIGURE_FN.read().unwrap().clone();
        let config = if let Some(func) = custom_fn.as_ref() {
            func().await
        } else {
            let config = Config::default();
            config.configure_injector().await;
            config
        };
        Ok(config)
    }

    fn teardown() {
        let teardown = SELECT_WORKER_SHUTDOWN.read().unwrap();
        if teardown.is_some() {
            teardown.as_ref().unwrap()();
        }
    }
}

#[cfg(not(target_os = "windows"))]
pub struct WorkerProcessor;

#[cfg(not(target_os = "windows"))]
#[async_trait]
impl WorkerProcessing for WorkerProcessor {
    type Request = WorkerMessage;
    type Response = (
        SchemaRef,
        Vec<SerializedRecordBatchStream>,
        usize,
        Option<SubprocessTrace>,
    );
    type Config = Config;

    fn spawn_background_processes(config: Self::Config) -> Result<(), CubeError> {
        let custom_fn = SELECT_WORKER_SPAWN_BACKGROUND_FN.read().unwrap();
        if let Some(func) = custom_fn.as_ref() {
            func(config);
        }
        Ok(())
    }

    fn is_single_job_process() -> bool {
        false
    }

    async fn process(
        config: &Self::Config,
        args: WorkerMessage,
    ) -> Result<
        (
            SchemaRef,
            Vec<SerializedRecordBatchStream>,
            usize,
            Option<SubprocessTrace>,
        ),
        CubeError,
    > {
        let services = config.worker_services().await;
        match args {
            WorkerMessage::Select(
                plan_node,
                worker_planning_params,
                remote_to_local_names,
                chunk_id_to_record_batches,
                trace_id_and_span_id,
                detailed,
            ) => {
                let memory_pool = detailed.then(|| {
                    crate::queryplanner::query_executor::TrackingMemoryPool::new(
                        config.config_obj().query_memory_limit(),
                    )
                });
                let memory_pool_for_exec = memory_pool.clone();
                let trace_obj = plan_node.trace_obj();
                let memory_handler: Arc<dyn MemoryHandler> =
                    config.injector().get_service_typed().await;
                let future = async move {
                    let time = SystemTime::now();
                    debug!("Running select in worker started");
                    let plan_node_to_send = plan_node.clone();
                    let result = tracing::trace_span!("Deserialize in_memory chunks").in_scope(
                        move || {
                            let _g = crate::trace::OpGuard::start(
                                OpKind::Deserialize,
                                "chunks.deserialize",
                            );
                            chunk_id_to_record_batches
                                .into_iter()
                                .map(|(id, batches)| -> Result<_, CubeError> {
                                    Ok((
                                        id,
                                        batches
                                            .into_iter()
                                            .map(|b| b.read())
                                            .collect::<Result<Vec<_>, _>>()?,
                                    ))
                                })
                                .collect::<Result<HashMap<_, _>, _>>()
                        },
                    )?;
                    let res = {
                        let _g = crate::trace::OpGuard::start_wrapper(
                            OpKind::Other,
                            "subprocess.execute",
                        );
                        services
                            .query_executor
                            .clone()
                            .execute_worker_plan(
                                plan_node_to_send,
                                worker_planning_params,
                                remote_to_local_names,
                                result,
                                memory_pool_for_exec,
                            )
                            .await
                    };
                    debug!(
                        "Running select in worker completed ({:?})",
                        time.elapsed().unwrap()
                    );
                    let (schema, records, data_loaded_size) = res?;
                    let records = {
                        let mut g =
                            crate::trace::OpGuard::start(OpKind::Serialize, "result.serialize");
                        let records = SerializedRecordBatchStream::write(schema.as_ref(), records)?;
                        g.set_bytes(records.iter().map(|r| r.byte_size() as u64).sum());
                        records
                    };
                    Ok::<_, CubeError>((schema, records, data_loaded_size))
                };

                let span = trace_id_and_span_id.map(|(t, s)| {
                    let trace_id = TraceId::from(t);
                    let span_id = SpanId::from(s);
                    let span_context = SpanContext::new(
                        trace_id,
                        span_id,
                        TraceFlags::SAMPLED,
                        true,
                        Default::default(),
                    );

                    let context = OtelContext::new().with_remote_span_context(span_context);
                    let span = crate::work_span!("Process on select worker");
                    record_trace_obj(&span, trace_obj.as_deref());

                    // Fails only when no OpenTelemetry layer is installed or the span is filtered
                    // out, and either way the span just stays untraced.
                    let _ = span.set_parent(context);
                    span
                });

                let run_span = span.clone();
                let run = async move {
                    if let Some(span) = run_span {
                        future.instrument(span).await
                    } else {
                        future.await
                    }
                };

                let ctx = detailed.then(crate::trace::TraceCtx::new);
                let started = std::time::Instant::now();
                // A select subprocess runs one select at a time, so the process heap is its own.
                let memory_window = ProcessMemoryWindow::start(memory_handler);
                let result = crate::trace::scoped(ctx.clone(), run).await;
                if let Some(span) = &span {
                    record_result(span, &result);
                    memory_window.usage().record(span);
                    if let Ok((_, _, data_loaded_size)) = &result {
                        span.record("cubestore.data_loaded_bytes", *data_loaded_size as u64);
                    }
                }
                let (schema, records, data_loaded_size) = result?;
                let total_us = started.elapsed().as_micros() as u64;
                let subtrace = ctx.map(|c| SubprocessTrace {
                    total_us,
                    physical_plan: c.take_plan_text(),
                    ops: c.take_ops(),
                    exec_memory_peak_bytes: memory_pool.as_ref().map(|p| p.peak() as u64),
                });
                Ok((schema, records, data_loaded_size, subtrace))
            }
            WorkerMessage::Iceberg(connections) => {
                start_remote_fs(config).await;
                let iceberg = config.injector().get_service_typed().await;
                connections.serve(iceberg).await?;
                Ok((Arc::new(Schema::empty()), Vec::new(), 0, None))
            }
        }
    }

    fn process_titile() -> String {
        std::env::var("CUBESTORE_SELECT_WORKER_TITLE")
            .ok()
            .unwrap_or("--sel-worker".to_string())
    }

    fn process_type() -> String {
        "sel-worker".to_string()
    }

    fn request_label(request: &WorkerMessage) -> Option<String> {
        match request {
            WorkerMessage::Select(plan, ..) => trace_obj_request_id(plan.trace_obj().as_deref())
                .map(|id| format!("request {}", id)),
            WorkerMessage::Iceberg(_) => Some("an Iceberg query".to_string()),
        }
    }

    fn has_time_limit(request: &WorkerMessage) -> bool {
        // Each query has a limit of its own.
        !matches!(request, WorkerMessage::Iceberg(_))
    }
}

/// Selects get their files from the node. Iceberg queries move files themselves.
#[cfg(not(target_os = "windows"))]
async fn start_remote_fs(config: &Config) {
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::Relaxed) {
        return;
    }
    let remote_fs = config.injector().get_service_typed::<QueueRemoteFs>().await;
    cube_ext::spawn(async move {
        if let Err(e) = QueueRemoteFs::wait_processing_loops(remote_fs).await {
            error!("Moving files of Iceberg queries stopped: {}", e);
        }
    });
}

#[cfg(not(target_os = "windows"))]
type WorkerServicesTransport = DefaultServicesTransport<DefaultServicesServerProcessor>;

#[cfg(not(target_os = "windows"))]
#[ctor::ctor]
fn proc_handler() {
    crate::util::respawn::register_handler(
        worker_main::<WorkerConfigurator, WorkerProcessor, WorkerServicesTransport>,
    );
}

lazy_static! {
    static ref SELECT_WORKER_CONFIGURE_FN: std::sync::RwLock<Option<Arc<dyn Fn() -> BoxFuture<'static, Config> + Send + Sync>>> =
        std::sync::RwLock::new(None);
}

lazy_static! {
    static ref SELECT_WORKER_SPAWN_BACKGROUND_FN: std::sync::RwLock<Option<Box<dyn Fn(Config) + Send + Sync>>> =
        std::sync::RwLock::new(None);
}

lazy_static! {
    static ref SELECT_WORKER_SETUP: std::sync::RwLock<Option<Box<dyn Fn(&Runtime) + Send + Sync>>> =
        std::sync::RwLock::new(None);
}

lazy_static! {
    static ref SELECT_WORKER_SHUTDOWN: std::sync::RwLock<Option<Box<dyn Fn() + Send + Sync>>> =
        std::sync::RwLock::new(None);
}

pub fn register_select_worker_setup(f: fn(&Runtime)) {
    let mut setup = SELECT_WORKER_SETUP.write().unwrap();
    assert!(setup.is_none(), "select worker setup already registered");
    *setup = Some(Box::new(f));
}

pub fn register_select_worker_teardown(f: fn()) {
    let mut setup = SELECT_WORKER_SHUTDOWN.write().unwrap();
    assert!(setup.is_none(), "select worker teardown already registered");
    *setup = Some(Box::new(f));
}

pub fn register_select_worker_configure_fn(f: fn() -> BoxFuture<'static, Config>) {
    let mut func = SELECT_WORKER_CONFIGURE_FN.write().unwrap();
    assert!(
        func.is_none(),
        "select worker configure function already registered"
    );
    *func = Some(Arc::new(f));
}

pub fn register_select_worker_spawn_background_fn(f: fn(Config)) {
    let mut func = SELECT_WORKER_SPAWN_BACKGROUND_FN.write().unwrap();
    assert!(
        func.is_none(),
        "select worker spawn background function already registered"
    );
    *func = Some(Box::new(f));
}

lazy_static! {
    static ref HEART_BEAT_NODE_REGEX: Regex =
        Regex::new(r"^node-heart-beats/(?P<node>.*)$").unwrap();
}

#[async_trait]
impl Cluster for ClusterImpl {
    async fn notify_job_runner(&self, node_name: String) -> Result<(), CubeError> {
        if self.server_name == node_name || is_self_reference(&node_name) {
            // TODO `notify_one()` was replaced by `notify_waiters()` here. Revisit in case of delays in job processing.
            self.job_notify.notify_one();
            self.long_running_job_notify.notify_one();
            self.csv_import_job_notify.notify_one();
        } else {
            self.send_to_worker(&node_name, NetworkMessage::NotifyJobListeners)
                .await?;
        }
        Ok(())
    }

    fn config(&self) -> Arc<dyn ConfigObj> {
        self.config_obj.clone()
    }

    async fn route_select(
        &self,
        node_name: &str,
        plan: SerializedPlan,
    ) -> Result<(SchemaRef, Vec<SerializedRecordBatchStream>), CubeError> {
        let response = self
            .send_or_process_locally(&node_name, NetworkMessage::RouterSelect(plan))
            .await?;
        match response {
            NetworkMessage::SelectResult(r) => r,
            _ => panic!("unexpected response for route select"),
        }
    }

    #[instrument(level = "trace", skip_all, fields(node_name = node_name))]
    async fn run_select(
        &self,
        node_name: &str,
        plan_node: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<Vec<RecordBatch>, CubeError> {
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::Select(plan_node, worker_planning_params),
            )
            .await?;
        match response {
            NetworkMessage::SelectResult(r) => {
                r.and_then(|(_, batches)| batches.into_iter().map(|b| b.read()).collect())
            }
            _ => panic!("unexpected response for select"),
        }
    }

    async fn run_explain_analyze(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<String, CubeError> {
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::ExplainAnalyze(plan, worker_planning_params),
            )
            .await?;
        match response {
            NetworkMessage::ExplainAnalyzeResult(r) => r,
            _ => panic!("unexpected result for explain analize"),
        }
    }

    async fn run_router_select_detailed(
        &self,
        node_name: &str,
        plan: SerializedPlan,
    ) -> Result<MainTrace, CubeError> {
        let response = self
            .send_or_process_locally(node_name, NetworkMessage::RouterSelectDetailed(plan))
            .await?;
        match response {
            NetworkMessage::RouterSelectDetailedResult(r) => r,
            _ => panic!("unexpected result for router select detailed"),
        }
    }

    async fn run_select_detailed(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<(Vec<RecordBatch>, WorkerTrace), CubeError> {
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::SelectDetailed(plan, worker_planning_params),
            )
            .await?;
        match response {
            NetworkMessage::SelectDetailedResult(r) => r.and_then(|(_, batches, trace)| {
                // NOTE: this main-side deserialization is not traced. It runs inside
                // ClusterSendExec on a DataFusion-spawned task where the task-local trace
                // ctx is not visible (the worker trace itself rides the collector in the
                // task context for that reason). Measuring it needs an explicit channel,
                // not an OpGuard — deferred.
                let records = batches
                    .into_iter()
                    .map(|b| b.read())
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((records, trace))
            }),
            _ => panic!("unexpected result for select detailed"),
        }
    }

    async fn run_select_stream(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<SendableRecordBatchStream, CubeError> {
        self.this
            .upgrade()
            .unwrap()
            .run_select_stream_impl(node_name, plan, worker_planning_params)
            .await
    }

    async fn plan_local_select(
        &self,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, CubeError> {
        if self.server_name != node_name && !is_self_reference(node_name) {
            return Ok(None);
        }
        // Rows in memory are those of the node's main process.
        if is_subprocess() && !plan.in_memory_chunks_to_load().is_empty() {
            return Ok(None);
        }
        plan.check_version()?;
        let (remote_to_local_names, chunks) =
            self.load_for_select(&plan, worker_planning_params).await?;
        let (plan, _) = self
            .query_executor
            .worker_plan(
                plan,
                worker_planning_params,
                remote_to_local_names,
                chunks,
                None,
            )
            .await?;
        let (plan, _) = get_worker_plan(&plan)
            .ok_or_else(|| CubeError::internal("No worker marker in the plan".to_string()))?;
        Ok(Some(plan))
    }

    async fn available_nodes(&self) -> Result<Vec<String>, CubeError> {
        Ok(vec![self.server_name.to_string()])
    }

    fn server_name(&self) -> &str {
        self.server_name.as_str()
    }

    async fn warmup_download(
        &self,
        node_name: &str,
        remote_path: String,
        expected_file_size: Option<u64>,
    ) -> Result<(), CubeError> {
        // We only wait for the result is to ensure our request is delivered.
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::WarmupDownload(remote_path, expected_file_size),
            )
            .await?;
        match response {
            NetworkMessage::WarmupDownloadResult(r) => r,
            _ => panic!("unexpected result for warmup download"),
        }
    }

    async fn add_memory_chunk(
        &self,
        node_name: &str,
        chunk_name: String,
        batch: RecordBatch,
    ) -> Result<(), CubeError> {
        let record_batch = SerializedRecordBatchStream::write(&batch.schema(), vec![batch])?;
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::AddMemoryChunk {
                    chunk_name,
                    data: record_batch.into_iter().next().unwrap(),
                },
            )
            .await?;
        match response {
            NetworkMessage::AddMemoryChunkResult(r) => r,
            x => panic!("Unexpected result for add chunk: {:?}", x),
        }
    }

    async fn free_memory_chunk(
        &self,
        node_name: &str,
        chunk_name: String,
    ) -> Result<(), CubeError> {
        let response = self
            .send_or_process_locally(node_name, NetworkMessage::FreeMemoryChunk { chunk_name })
            .await?;
        match response {
            NetworkMessage::FreeMemoryChunkResult(r) => r,
            x => panic!("Unexpected result for add chunk: {:?}", x),
        }
    }

    async fn free_deleted_memory_chunks(
        &self,
        node_name: &str,
        chunk_names: Vec<String>,
    ) -> Result<(), CubeError> {
        let response = self
            .send_or_process_locally(
                node_name,
                NetworkMessage::FreeDeletedMemoryChunks(chunk_names),
            )
            .await?;
        match response {
            NetworkMessage::FreeDeletedMemoryChunksResult(r) => r,
            x => panic!("Unexpected result for add chunk: {:?}", x),
        }
    }

    fn job_result_listener(&self) -> JobResultListener {
        JobResultListener {
            receiver: self.meta_store_sender.subscribe(),
            meta_store: self.meta_store.clone(),
        }
    }

    async fn host_iceberg_query(
        &self,
        connections: IcebergConnections,
        is_write: bool,
    ) -> Result<(), CubeError> {
        if is_write {
            return self.run_iceberg_write_job(connections).await;
        }
        #[cfg(not(target_os = "windows"))]
        {
            let pool = self.select_process_pool.read().await.clone();
            // The port can be open a moment before. The router asks again.
            let pool =
                pool.ok_or_else(|| CubeError::internal("Select workers are starting".to_string()))?;
            let message = WorkerMessage::Iceberg(connections);
            pool.process_with_priority(message, Priority::Low).await?;
            Ok(())
        }
        #[cfg(target_os = "windows")]
        Err(CubeError::internal(
            "Select workers don't run on Windows".to_string(),
        ))
    }

    fn node_name_by_partition(&self, p: &IdRow<Partition>) -> String {
        node_name_by_partition(self.config_obj.as_ref(), p)
    }

    async fn node_name_for_chunk_repartition(
        &self,
        chunk: &IdRow<Chunk>,
    ) -> Result<String, CubeError> {
        if chunk.get_row().in_memory() {
            Ok(self.node_name_by_partition(
                &self
                    .meta_store
                    .get_partition(chunk.get_row().get_partition_id())
                    .await?,
            ))
        } else {
            Ok(pick_worker_by_ids(self.config_obj.as_ref(), [chunk.get_id()]).to_string())
        }
    }

    async fn warmup_partition(
        &self,
        partition: IdRow<Partition>,
        chunks: Vec<IdRow<Chunk>>,
    ) -> Result<(), CubeError> {
        let node_name = self.node_name_by_partition(&partition);
        let mut futures = Vec::new();
        if let Some(name) = partition.get_row().get_full_name(partition.get_id()) {
            futures.push(self.warmup_download_with_corruption_check(
                &node_name,
                name,
                partition.get_row().file_size(),
                &partition,
                None,
            ));
        }
        for chunk in chunks.iter() {
            let name = chunk.get_row().get_full_name(chunk.get_id());
            futures.push(self.warmup_download_with_corruption_check(
                &node_name,
                name,
                chunk.get_row().file_size(),
                &partition,
                Some(chunk.get_id()),
            ));
        }
        let res = join_all(futures)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>();

        res?;
        Ok(())
    }

    #[instrument(level = "trace", skip_all)]
    async fn process_message_on_worker(&self, m: NetworkMessage) -> NetworkMessage {
        match m {
            NetworkMessage::RouterSelect(plan) => {
                let res = self
                    .query_executor
                    .execute_router_plan(plan, self.this.upgrade().unwrap())
                    .await
                    .and_then(|(schema, records)| {
                        let records = SerializedRecordBatchStream::write(&schema, records)?;
                        Ok((schema, records))
                    });
                NetworkMessage::SelectResult(res)
            }
            NetworkMessage::Select(plan, planning_params) => {
                let res = self.run_local_select_worker(plan, planning_params).await;
                NetworkMessage::SelectResult(res)
            }
            NetworkMessage::ExplainAnalyze(plan, planning_params) => {
                let res = self
                    .run_local_explain_analyze_worker(plan, planning_params)
                    .await;
                NetworkMessage::ExplainAnalyzeResult(res)
            }
            NetworkMessage::RouterSelectDetailed(plan) => {
                let res = self.run_local_router_select_detailed_main(plan).await;
                NetworkMessage::RouterSelectDetailedResult(res)
            }
            NetworkMessage::SelectDetailed(plan, planning_params) => {
                let res = self
                    .run_local_select_detailed_worker(plan, planning_params)
                    .await;
                NetworkMessage::SelectDetailedResult(res)
            }
            NetworkMessage::WarmupDownload(remote_path, expected_file_size) => {
                let res = self
                    .remote_fs
                    .download_file(remote_path, expected_file_size)
                    .await;
                NetworkMessage::WarmupDownloadResult(res.map(|_| ()))
            }
            NetworkMessage::SelectResult(_)
            | NetworkMessage::WarmupDownloadResult(_)
            | NetworkMessage::ExplainAnalyzeResult(_)
            | NetworkMessage::RouterSelectDetailedResult(_)
            | NetworkMessage::SelectDetailedResult(_) => {
                panic!("result sent to worker");
            }
            NetworkMessage::AddMemoryChunk { chunk_name, data } => {
                let res = match data.read() {
                    Ok(batch) => {
                        let chunk_store = self
                            .injector
                            .upgrade()
                            .unwrap()
                            .get_service_typed::<dyn ChunkDataStore>()
                            .await;
                        chunk_store.add_memory_chunk(chunk_name, batch).await
                    }
                    Err(e) => Err(e),
                };
                NetworkMessage::AddMemoryChunkResult(res)
            }
            NetworkMessage::AddMemoryChunkResult(_) => {
                panic!("AddChunkResult sent to worker");
            }
            NetworkMessage::FreeMemoryChunk { chunk_name } => {
                let chunk_store = self
                    .injector
                    .upgrade()
                    .unwrap()
                    .get_service_typed::<dyn ChunkDataStore>()
                    .await;
                let res = chunk_store.free_memory_chunk(chunk_name).await;
                NetworkMessage::FreeMemoryChunkResult(res)
            }
            NetworkMessage::FreeDeletedMemoryChunks(names) => {
                let chunk_store = self
                    .injector
                    .upgrade()
                    .unwrap()
                    .get_service_typed::<dyn ChunkDataStore>()
                    .await;
                let res = chunk_store.free_deleted_memory_chunks(names).await;
                NetworkMessage::FreeDeletedMemoryChunksResult(res)
            }
            NetworkMessage::FreeMemoryChunkResult(_) => {
                panic!("FreeMemoryChunkResult sent to worker");
            }
            NetworkMessage::FreeDeletedMemoryChunksResult(_) => {
                panic!("FreeDeletedMemoryChunksResult sent to worker");
            }
            NetworkMessage::MetaStoreCall(_) | NetworkMessage::MetaStoreCallResult(_) => {
                panic!("MetaStoreCall sent to worker");
            }
            NetworkMessage::NotifyJobListeners => {
                // TODO `notify_one()` was replaced by `notify_waiters()` here. Revisit in case of delays in job processing.
                self.job_notify.notify_one();
                self.long_running_job_notify.notify_one();
                self.csv_import_job_notify.notify_one();
                NetworkMessage::NotifyJobListenersSuccess
            }
            NetworkMessage::NotifyJobListenersSuccess => {
                panic!("NotifyJobListenersSuccess sent to worker")
            }
            NetworkMessage::SelectStart(..)
            | NetworkMessage::SelectResultSchema(..)
            | NetworkMessage::SelectResultBatch(..) => {
                panic!("streaming request passed to process_message")
            }
        }
    }

    async fn process_metastore_message(&self, m: NetworkMessage) -> NetworkMessage {
        match m {
            NetworkMessage::MetaStoreCall(method_call) => {
                let server = MetaStoreRpcServer::new(self.meta_store.clone());
                let res = server.invoke_method(method_call).await;
                NetworkMessage::MetaStoreCallResult(res)
            }
            x => panic!("Unexpected message: {:?}", x),
        }
    }

    async fn schedule_repartition(&self, p: &IdRow<Partition>) -> Result<(), CubeError> {
        let in_memory_node = self.node_name_by_partition(p);
        let in_memory_job = self
            .meta_store
            .add_job(Job::new(
                RowKey::Table(TableId::Partitions, p.get_id()),
                JobType::Repartition,
                in_memory_node.to_string(),
            ))
            .await?;
        if in_memory_job.is_some() {
            self.notify_job_runner(in_memory_node).await?;
        }

        let chunks = self
            .meta_store
            .get_chunks_by_partition(p.get_id(), false)
            .await?
            .into_iter()
            .filter(|c| !c.get_row().in_memory())
            .collect::<Vec<_>>();

        if self.config_obj.repartition_strategy() == RepartitionStrategy::Range {
            // Slice the parent's persisted chunks into RepartitionRange jobs. Walk ALL
            // chunks (active and inactive) sorted by id so the [start, end] boundaries
            // stay pinned to chunk ids and don't shift when chunks deactivate; cut a
            // range once its rows reach max_rows or its chunk count reaches the fan-in
            // cap, so a range never merges an unbounded number of chunks at once. A
            // range is only scheduled when it still has an active chunk; the end is
            // carried as the job's data, not its dedup key, so a tail that extends the
            // trailing range dedups on the start.
            // Clamp to >= 1 so a misconfigured 0 cap doesn't break the inner loop before
            // adding any chunk. Even 1 degrades to one chunk per range (no merge gain);
            // the sane range is >= 2.
            let children = self
                .meta_store
                .get_active_partitions_by_index_id(p.get_row().get_index_id())
                .await?
                .iter()
                .filter(|c| *c.get_row().parent_partition_id() == Some(p.get_id()))
                .count() as u64;
            // Every range writes one chunk per child, so a range sized for a few children
            // leaves a wide split with many tiny chunks, each its own upload and compaction input.
            let max_rows = self
                .config_obj
                .repartition_merge_max_rows()
                .max(children * REPARTITION_MIN_ROWS_PER_CHILD)
                .max(1);
            let max_files = self.config_obj.repartition_merge_max_input_files().max(1);
            let mut all = self
                .meta_store
                .get_chunks_by_partition(p.get_id(), true)
                .await?
                .into_iter()
                .filter(|c| !c.get_row().in_memory())
                .collect::<Vec<_>>();
            all.sort_by_key(|c| c.get_id());

            let mut i = 0;
            while i < all.len() {
                let start = all[i].get_id();
                let mut rows = 0u64;
                let mut count = 0usize;
                let mut end = start;
                let mut first_active = None;
                while i < all.len() {
                    let c = &all[i];
                    rows += c.get_row().get_row_count();
                    count += 1;
                    end = c.get_id();
                    if c.get_row().active() && first_active.is_none() {
                        first_active = Some(c.get_id());
                    }
                    i += 1;
                    if rows >= max_rows || count >= max_files {
                        break;
                    }
                }
                // Keyed on its first active chunk: an inactive one can be collected before the
                // job runs, which fails the job and its re-slicing.
                if let Some(first_active) = first_active {
                    let node =
                        pick_worker_by_ids(self.config_obj.as_ref(), [start, end]).to_string();
                    let job = self
                        .meta_store
                        .add_job(Job::new(
                            RowKey::Table(TableId::Chunks, first_active),
                            JobType::RepartitionRange(end),
                            node.clone(),
                        ))
                        .await?;
                    if job.is_some() {
                        self.notify_job_runner(node).await?;
                    }
                }
            }
        } else if self.config_obj.repartition_strategy() == RepartitionStrategy::PerPartition {
            // One job per partition, keyed on a chunk (RepartitionChunk) rather than a
            // dedicated per-partition JobType so an older binary can still deserialize it
            // across `latest`/`release` channel switches. The anchor is the smallest
            // persisted chunk id so add_job dedups to a single job per partition; the
            // worker resolves the partition from it and merges all its chunks (see
            // repartition_partition_chunks). An old binary just repartitions this one
            // chunk and drains the rest via its own per-chunk path.
            if let Some(anchor_chunk_id) = chunks.iter().map(|c| c.get_id()).min() {
                let node = self.node_name_by_partition(p);
                let job = self
                    .meta_store
                    .add_job(Job::new(
                        RowKey::Table(TableId::Chunks, anchor_chunk_id),
                        JobType::RepartitionChunk,
                        node.to_string(),
                    ))
                    .await?;
                if job.is_some() {
                    self.notify_job_runner(node).await?;
                }
            }
        } else {
            for chunk in chunks {
                let node = self.node_name_for_chunk_repartition(&chunk).await?;

                let job = self
                    .meta_store
                    .add_job(Job::new(
                        RowKey::Table(TableId::Chunks, chunk.get_id()),
                        JobType::RepartitionChunk,
                        node.to_string(),
                    ))
                    .await?;
                if job.is_some() {
                    self.notify_job_runner(node).await?;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
pub trait MessageStream: Send + Sync {
    async fn next(&mut self) -> (NetworkMessage, /*finished*/ bool);
}

pub struct JobResultListener {
    receiver: Receiver<MetaStoreEvent>,
    meta_store: Arc<dyn MetaStore>,
}

impl JobResultListener {
    pub fn into_receiver(self) -> Receiver<MetaStoreEvent> {
        self.receiver
    }

    pub async fn wait_for_job_result(
        self,
        row_key: RowKey,
        job_type: JobType,
    ) -> Result<JobEvent, CubeError> {
        Ok(self
            .wait_for_job_results(vec![(row_key, job_type)])
            .await?
            .into_iter()
            .nth(0)
            .unwrap())
    }

    /// Resolve the current outcome of each still-pending job directly from the metastore.
    /// Used when broadcast events can't be relied on (channel lag, or the periodic safety poll).
    /// A job that is gone from the metastore finished and was deleted, but after the fact we can't
    /// tell success from orphan/error — report Orphaned so the caller retries rather than treating
    /// a possibly-incomplete result as success.
    async fn resolve_pending_from_metastore(
        &self,
        results: Vec<(RowKey, JobType)>,
        res: &mut Vec<JobEvent>,
    ) -> Result<Vec<(RowKey, JobType)>, CubeError> {
        let mut still_pending = Vec::new();
        for (row_key, job_type) in results.into_iter() {
            match self
                .meta_store
                .get_job_by_ref(row_key.clone(), job_type.clone())
                .await?
            {
                Some(job) => match job.get_row().status() {
                    JobStatus::Completed => res.push(JobEvent::Success(row_key, job_type)),
                    JobStatus::Error(e) => {
                        res.push(JobEvent::Error(row_key, job_type, e.to_string()))
                    }
                    JobStatus::Timeout => res.push(JobEvent::Error(
                        row_key,
                        job_type,
                        "Job timed out".to_string(),
                    )),
                    JobStatus::Orphaned => res.push(JobEvent::Orphaned(row_key, job_type)),
                    JobStatus::Scheduled(_) | JobStatus::ProcessingBy(_) => {
                        still_pending.push((row_key, job_type))
                    }
                },
                None => res.push(JobEvent::Orphaned(row_key, job_type)),
            }
        }
        Ok(still_pending)
    }

    pub async fn wait_for_job_results(
        self,
        results: Vec<(RowKey, JobType)>,
    ) -> Result<Vec<JobEvent>, CubeError> {
        self.wait_for_job_results_with_poll(results, None).await
    }

    /// Like `wait_for_job_results`, but when `poll_interval` is set it also actively re-checks
    /// pending job statuses in the metastore whenever no event arrives within the interval. This
    /// keeps the wait live even if completion events are lost or dropped by the broadcast channel
    /// (used by the import finalize path, where a missed event would otherwise leave the table
    /// stuck "processing" forever).
    pub async fn wait_for_job_results_with_poll(
        mut self,
        mut results: Vec<(RowKey, JobType)>,
        poll_interval: Option<Duration>,
    ) -> Result<Vec<JobEvent>, CubeError> {
        let mut res = Vec::new();
        // Independent wall-clock timer for the safety re-check. It must NOT be a per-iteration
        // recv timeout: the receiver sees every metastore event, so on a busy router unrelated
        // events would reset such a timeout and it would never fire — exactly where a missed
        // completion event is most likely. An `interval` only advances its deadline when a tick
        // completes, so repeatedly cancelling tick() while recv wins keeps the cadence; with a
        // `biased` select the due tick wins even when the channel is saturated with ready events.
        let mut poll_timer = poll_interval.map(|interval| {
            let mut timer =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            timer
        });
        loop {
            if results.is_empty() {
                return Ok(res);
            }
            let mut needs_recheck = false;
            tokio::select! {
                biased;
                // Pends forever when no poll_interval, so this arm is effectively disabled then.
                _ = async {
                    match poll_timer.as_mut() {
                        Some(timer) => {
                            timer.tick().await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    needs_recheck = true;
                }
                recv_result = self.receiver.recv() => {
                    match recv_result {
                        Ok(event) => {
                            if let MetaStoreEvent::UpdateJob(old, new) = &event {
                                if old.get_row().status() != new.get_row().status() {
                                    let job_event = match new.get_row().status() {
                                        JobStatus::Scheduled(_) => None,
                                        JobStatus::ProcessingBy(_) => None,
                                        JobStatus::Completed => Some(JobEvent::Success(
                                            new.get_row().row_reference().clone(),
                                            new.get_row().job_type().clone(),
                                        )),
                                        JobStatus::Timeout => Some(JobEvent::Error(
                                            new.get_row().row_reference().clone(),
                                            new.get_row().job_type().clone(),
                                            "Job timed out".to_string(),
                                        )),
                                        JobStatus::Orphaned => Some(JobEvent::Orphaned(
                                            new.get_row().row_reference().clone(),
                                            new.get_row().job_type().clone(),
                                        )),
                                        JobStatus::Error(e) => Some(JobEvent::Error(
                                            new.get_row().row_reference().clone(),
                                            new.get_row().job_type().clone(),
                                            e.to_string(),
                                        )),
                                    };
                                    if let Some(event) = job_event {
                                        if let JobEvent::Success(k, t)
                                        | JobEvent::Orphaned(k, t)
                                        | JobEvent::Error(k, t, _) = &event
                                        {
                                            if let Some((index, _)) =
                                                results.iter().find_position(|(row_key, job_type)| {
                                                    k == row_key && t == job_type
                                                })
                                            {
                                                res.push(event);
                                                results.remove(index);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            // The channel overflowed and dropped messages — the completion events
                            // we were waiting for may have been among them. Re-derive pending jobs
                            // authoritatively instead of failing finalize.
                            log::warn!(
                                "JobResultListener lagged by {} events; re-checking {} pending job(s) from metastore",
                                n,
                                results.len()
                            );
                            needs_recheck = true;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            return Err(CubeError::internal(
                                "JobResultListener event channel closed".to_string(),
                            ));
                        }
                    }
                }
            }
            if needs_recheck {
                results = self
                    .resolve_pending_from_metastore(results, &mut res)
                    .await?;
            }
        }
    }
}

/// HTTP/2 connections start with `PRI`, those of `NetworkMessage` with a zero byte.
async fn is_http2(socket: &TcpStream) -> bool {
    let mut first = [0];
    matches!(socket.peek(&mut first).await, Ok(1)) && first[0] == b'P'
}

impl ClusterImpl {
    pub fn new(
        server_name: String,
        server_addresses: Vec<String>,
        injector: Weak<Injector>,
        remote_fs: Arc<dyn RemoteFs>,
        connect_timeout: Duration,
        meta_store: Arc<dyn MetaStore>,
        config_obj: Arc<dyn ConfigObj>,
        query_executor: Arc<dyn QueryExecutor>,
        meta_store_sender: Sender<MetaStoreEvent>,
        cluster_transport: Arc<dyn ClusterTransport>,
        tracing_helper: Arc<dyn TracingHelper>,
        process_rate_limiter: Arc<dyn ProcessRateLimiter>,
    ) -> Arc<ClusterImpl> {
        let (close_worker_socket_tx, close_worker_socket_rx) = watch::channel(false);
        Arc::new_cyclic(|this| ClusterImpl {
            this: this.clone(),
            injector,
            server_name,
            server_addresses,
            remote_fs,
            connect_timeout,
            meta_store,
            cluster_transport,
            job_notify: Arc::new(Notify::new()),
            long_running_job_notify: Arc::new(Notify::new()),
            csv_import_job_notify: Arc::new(Notify::new()),
            meta_store_sender,
            #[cfg(not(target_os = "windows"))]
            select_process_pool: RwLock::new(None),
            config_obj,
            query_executor,
            stop_token: CancellationToken::new(),
            close_worker_socket_tx,
            close_worker_socket_rx: RwLock::new(close_worker_socket_rx),
            tracing_helper,
            process_rate_limiter,
        })
    }

    /// The job ends when the connections are closed.
    async fn run_iceberg_write_job(
        &self,
        connections: IcebergConnections,
    ) -> Result<(), CubeError> {
        let job = Job::new(
            // It isn't about a table of Cube Store.
            RowKey::Table(TableId::Tables, 0),
            JobType::IcebergWrite(connections),
            self.server_name.clone(),
        );
        let job = self.meta_store.add_job(job).await?;
        let job = job.ok_or_else(|| {
            CubeError::internal("The job of an Iceberg query is there already".to_string())
        })?;
        self.notify_job_runner(self.server_name.clone()).await?;
        loop {
            tokio::time::sleep(ICEBERG_JOB_CHECK_INTERVAL).await;
            // Not found after it is completed.
            let job = self.meta_store.get_job(job.get_id()).await?;
            match job.get_row().status() {
                JobStatus::Scheduled(_) | JobStatus::ProcessingBy(_) => {}
                // Its runner deletes it.
                JobStatus::Completed => return Ok(()),
                status => {
                    // The query runs again with another job.
                    self.meta_store.delete_job(job.get_id()).await?;
                    return Err(CubeError::internal(format!(
                        "The job of an Iceberg query stopped: {:?}",
                        status
                    )));
                }
            }
        }
    }

    /// Subprocesses have the name of their node, but only its main process serves the others.
    fn is_this_process(&self, node_name: &str) -> bool {
        (self.server_name == node_name || is_self_reference(node_name)) && !is_subprocess()
    }

    pub fn is_select_worker(&self) -> bool {
        !is_router(self.config_obj.as_ref())
    }

    pub async fn wait_for_worker_to_close(&self) {
        let mut receiver = self.close_worker_socket_rx.read().await.clone();
        loop {
            if receiver.changed().await.is_err() {
                return;
            }
            if *receiver.borrow() {
                return;
            }
        }
    }

    pub async fn wait_processing_loops(&self) -> Result<(), CubeError> {
        let mut futures = Vec::new();
        #[cfg(not(target_os = "windows"))]
        if (self.config_obj.select_workers().is_empty()
            || self.config_obj.worker_bind_address().is_some())
            && self.config_obj.select_worker_pool_size() > 0
        {
            let mut pool = self.select_process_pool.write().await;
            let pool_size = self.config_obj.select_worker_pool_size();
            // Selects always have one, also those that read rows for Iceberg queries.
            let for_iceberg = self.config_obj.iceberg_config().select_workers;
            let arc = Arc::new(WorkerPool::with_low_priority(
                DefaultServicesServerProcessor::new(),
                pool_size,
                for_iceberg.min(pool_size - 1),
                Duration::from_secs(self.config_obj.query_timeout()),
                Duration::from_secs(self.config_obj.select_worker_idle_timeout()),
                "sel",
                vec![(SUBPROCESS_TYPE_ENV.to_string(), SELECT_WORKER.to_string())],
            ));
            *pool = Some(arc.clone());
            futures.push(cube_ext::spawn(
                async move { arc.wait_processing_loops().await },
            ));
        }
        let job_processor = {
            let job_processor = self
                .injector
                .upgrade()
                .unwrap()
                .get_service_typed::<dyn JobProcessor>()
                .await; //TODO - timeout
            let job_processor_to_move = job_processor.clone();
            futures.push(cube_ext::spawn(async move {
                job_processor_to_move.wait_processing_loops().await
            }));
            job_processor
        };

        let regular_count = self.config_obj.job_runners_count();
        let long_term_count = self.config_obj.long_term_job_runners_count();
        let csv_import_count = self.config_obj.csv_import_job_runners_count();
        for i in 0..regular_count + long_term_count + csv_import_count {
            // TODO number of job event loops
            let (pool, notify) = if i < regular_count {
                (JobRunnerPool::Regular, self.job_notify.clone())
            } else if i < regular_count + long_term_count {
                (
                    JobRunnerPool::LongTerm,
                    self.long_running_job_notify.clone(),
                )
            } else {
                (JobRunnerPool::CsvImport, self.csv_import_job_notify.clone())
            };
            let job_runner = JobRunner {
                config_obj: self.config_obj.clone(),
                meta_store: self.meta_store.clone(),
                chunk_store: self.injector.upgrade().unwrap().get_service_typed().await,
                compaction_service: self.injector.upgrade().unwrap().get_service_typed().await,
                import_service: self.injector.upgrade().unwrap().get_service_typed().await,
                process_rate_limiter: self.process_rate_limiter.clone(),
                server_name: self.server_name.clone(),
                notify,
                stop_token: self.stop_token.clone(),
                pool,
                job_processor: job_processor.clone(),
            };
            futures.push(cube_ext::spawn(async move {
                job_runner.processing_loop().await;
            }));
        }
        let process_rate_limiter = self.process_rate_limiter.clone();
        futures.extend(process_rate_limiter.spawn_processing_loop().await);

        let stop_token = self.stop_token.clone();
        let long_running_job_notify = self.long_running_job_notify.clone();
        let job_notify = self.job_notify.clone();
        let csv_import_job_notify = self.csv_import_job_notify.clone();

        futures.push(cube_ext::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_token.cancelled() => {
                        return;
                    }
                    _ = Delay::new(Duration::from_secs(5)) => {
                        job_notify.notify_one();
                        long_running_job_notify.notify_one();
                        csv_import_job_notify.notify_one();
                    }
                };
            }
        }));

        join_all(futures)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }

    /// Cancelled when the processing loops are stopped.
    pub fn stop_token(&self) -> CancellationToken {
        self.stop_token.clone()
    }

    pub async fn stop_processing_loops(&self) -> Result<(), CubeError> {
        self.stop_token.cancel();

        #[cfg(not(target_os = "windows"))]
        if let Some(pool) = self.select_process_pool.read().await.as_ref() {
            pool.stop_workers().await?;
        }

        self.process_rate_limiter.stop_processing_loops();

        self.close_worker_socket_tx.send(true)?;
        Ok(())
    }

    pub async fn send_to_worker(
        &self,
        worker_node: &str,
        m: NetworkMessage,
    ) -> Result<NetworkMessage, CubeError> {
        self.cluster_transport
            .send_to_worker(worker_node.to_string(), m)
            .await
    }

    pub async fn listen_on_worker_port(
        cluster: Arc<ClusterImpl>,
        on_socket_bound: oneshot::Sender<()>,
    ) -> Result<(), CubeError> {
        let address = match cluster.config_obj.worker_bind_address() {
            Some(a) => a,
            None => {
                let _ = on_socket_bound.send(());
                return Ok(());
            }
        };
        ClusterImpl::listen_on_port(
            "Worker",
            address,
            cluster.clone(),
            on_socket_bound,
            async move |c, mut socket| {
                if is_http2(&socket).await {
                    if let Err(e) = c.serve_iceberg(socket).await {
                        error!("Network error: {}", e);
                    }
                    return;
                }
                let m = match NetworkMessage::receive(&mut socket).await {
                    Ok(m) => m,
                    Err(e) => {
                        error!("Network error: {}", e);
                        return;
                    }
                };

                if !m.is_streaming_request() {
                    let response = c.process_message_on_worker(m).await;
                    if let Err(e) = response.send(&mut socket).await {
                        error!("Network error: {}", e);
                        return;
                    }
                } else {
                    let mut p = c.start_stream_on_worker(m).await;
                    loop {
                        let (response, finished) = p.next().await;
                        match response.maybe_send(&mut socket).await {
                            // All ok, continue streaming.
                            Ok(true) => {}
                            // Connection closed by client, stop streaming.
                            Ok(false) => {
                                break;
                            }
                            Err(e) => {
                                error!("Network error: {}", e);
                                return;
                            }
                        }
                        if finished {
                            break;
                        }
                    }
                }
            },
        )
        .await
    }

    /// Hands a connection over to the Iceberg engine, whose nodes talk gRPC on the worker port.
    async fn serve_iceberg(&self, socket: TcpStream) -> Result<(), CubeError> {
        let injector = self
            .injector
            .upgrade()
            .ok_or_else(|| CubeError::internal("Cluster is shut down".to_string()))?;
        let iceberg = injector.get_service_typed::<dyn IcebergService>().await;
        socket.set_nodelay(true)?;
        iceberg.serve_worker(Box::new(socket)).await
    }

    pub async fn listen_on_metastore_port(
        cluster: Arc<ClusterImpl>,
        on_socket_bound: oneshot::Sender<()>,
    ) -> Result<(), CubeError> {
        if let Some(address) = cluster.config_obj.metastore_bind_address() {
            ClusterImpl::process_on_port(
                "Meta store",
                address,
                cluster.clone(),
                on_socket_bound,
                async move |c, m| c.process_metastore_message(m).await,
            )
            .await?;
        } else {
            let _ = on_socket_bound.send(());
        }
        Ok(())
    }

    pub async fn listen_on_port<F: Future<Output = ()> + Send>(
        name: &str,
        address: &str,
        cluster: Arc<ClusterImpl>,
        on_socket_bound: oneshot::Sender<()>,
        process_fn: impl Fn(Arc<ClusterImpl>, TcpStream) -> F + Send + Sync + Clone + 'static,
    ) -> Result<(), CubeError> {
        let listener = TcpListener::bind(address).await?;
        let _ = on_socket_bound.send(());

        info!("{} port open on {}", name, address);

        loop {
            let mut stop_receiver = cluster.close_worker_socket_rx.write().await;
            let (socket, _) = tokio::select! {
                res = stop_receiver.changed() => {
                    if res.is_err() || *stop_receiver.borrow() {
                        return Ok(());
                    } else {
                        continue;
                    }
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok(res) => res,
                        Err(err) => {
                            error!("Network error: {}", err);
                            continue;
                        }
                    }
                }
            };
            let cluster_to_move = cluster.clone();
            let process_fn_to_move = process_fn.clone();

            cube_ext::spawn(async move {
                process_fn_to_move(cluster_to_move, socket).await;
            });
        }
    }

    pub async fn process_on_port<F: Future<Output = NetworkMessage> + Send>(
        name: &str,
        address: &str,
        cluster: Arc<ClusterImpl>,
        on_socket_bound: oneshot::Sender<()>,
        process_fn: impl Fn(Arc<ClusterImpl>, NetworkMessage) -> F + Send + Sync + Clone + 'static,
    ) -> Result<(), CubeError> {
        Self::listen_on_port(
            name,
            address,
            cluster,
            on_socket_bound,
            move |c, mut socket| {
                let cluster = c.clone();
                let process_fn = process_fn.clone();
                async move {
                    let request = NetworkMessage::receive(&mut socket).await;
                    let response;
                    match request {
                        Ok(m) => response = process_fn(cluster.clone(), m).await,
                        Err(e) => {
                            error!("Network error: {}", e);
                            return;
                        }
                    }

                    if let Err(e) = response.send(&mut socket).await {
                        error!("Network error: {}", e)
                    }
                }
            },
        )
        .await
    }

    async fn run_local_select_worker(
        &self,
        plan_node: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<(SchemaRef, Vec<SerializedRecordBatchStream>), CubeError> {
        let wait_ms = self
            .process_rate_limiter
            .wait_for_allow(
                TaskType::Select,
                Some(Duration::from_secs(self.config_obj.query_timeout())),
            )
            .await?;
        let trace_index = TraceIndex {
            table_id: None,
            trace_obj: plan_node.trace_obj(),
        };
        let res = self
            .run_local_select_worker_impl(plan_node, worker_planning_params, false)
            .await;
        match res {
            Ok((schema, records, data_loaded_size, _)) => {
                self.process_rate_limiter
                    .commit_task_usage(
                        TaskType::Select,
                        data_loaded_size as i64,
                        wait_ms,
                        trace_index,
                    )
                    .await;
                Ok((schema, records))
            }
            Err(e) => {
                self.process_rate_limiter
                    .commit_task_usage(TaskType::Select, 0, wait_ms, trace_index)
                    .await;
                Err(e)
            }
        }
    }
    #[instrument(level = "trace", skip_all)]
    async fn run_local_select_worker_impl(
        &self,
        plan_node: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
        detailed: bool,
    ) -> Result<
        (
            SchemaRef,
            Vec<SerializedRecordBatchStream>,
            usize,
            Option<SubprocessTrace>,
        ),
        CubeError,
    > {
        plan_node.check_version()?;
        let start = SystemTime::now();
        debug!("Running select");
        let warmup_guard = crate::trace::OpGuard::start(OpKind::WarmupIo, "worker.warmup");
        let remote_to_local_names = self
            .warmup_select_worker_files(&plan_node)
            .await
            .map_err(|e| missing_file(e, worker_planning_params))?;
        drop(warmup_guard);
        let warmup = start.elapsed()?;
        if warmup.as_millis() > 200 {
            warn!("Warmup download for select ({:?})", warmup);
        }

        let chunk_load_guard = crate::trace::OpGuard::start(OpKind::ChunkLoad, "chunks.load");
        let mut chunk_id_to_record_batches = self
            .load_in_memory_chunks(&plan_node, worker_planning_params)
            .await?;
        drop(chunk_load_guard);

        // Trim in-memory chunks by the dedup-safe pushable predicate before they cross
        // IPC to the select subprocess (which re-applies the same predicate anyway).
        if self.config_obj.prefilter_in_memory_chunks_enabled() {
            let chunk_filter_guard =
                crate::trace::OpGuard::start(OpKind::Execution, "chunks.prefilter");
            crate::queryplanner::query_executor::filter_in_memory_chunks_for_worker(
                &plan_node,
                &mut chunk_id_to_record_batches,
            );
            drop(chunk_filter_guard);
        }

        let local_files = match worker_planning_params.requires_all_rows {
            true => remote_to_local_names.values().cloned().collect(),
            false => Vec::new(),
        };
        let mut res = None;
        #[cfg(not(target_os = "windows"))]
        {
            if let Some(pool) = self
                .select_process_pool
                .read()
                .instrument(tracing::span!(
                    tracing::Level::TRACE,
                    "awaiting process_pool lock"
                ))
                .await
                .clone()
            {
                let span = tracing::span!(
                    tracing::Level::TRACE,
                    "Serialize chunks into SerializedRecordBatchStream"
                );
                let chunk_id_to_record_batches = span.in_scope(
                    || -> Result<HashMap<u64, Vec<SerializedRecordBatchStream>>, CubeError> {
                        let mut g =
                            crate::trace::OpGuard::start(OpKind::Serialize, "chunks.serialize");
                        let result =
                            chunk_id_to_record_batches
                                .iter()
                                .map(
                                    |(id, b)| -> Result<
                                        (u64, Vec<SerializedRecordBatchStream>),
                                        CubeError,
                                    > {
                                        Ok((
                                            *id,
                                            SerializedRecordBatchStream::write(
                                                &b.iter().next().unwrap().schema(),
                                                b.to_vec(),
                                            )?,
                                        ))
                                    },
                                )
                                .collect::<Result<HashMap<_, _>, _>>()?;
                        g.set_bytes(
                            result
                                .values()
                                .flatten()
                                .map(|r| r.byte_size() as u64)
                                .sum(),
                        );
                        Ok(result)
                    },
                )?;
                let pool_result = {
                    let _ipc_guard =
                        crate::trace::OpGuard::start_wrapper(OpKind::Transport, "ipc.select");
                    pool.process(WorkerMessage::Select(
                        plan_node.clone(),
                        worker_planning_params,
                        remote_to_local_names.clone(),
                        chunk_id_to_record_batches,
                        self.tracing_helper.trace_and_span_id(),
                        detailed,
                    ))
                    .instrument(tracing::span!(
                        tracing::Level::TRACE,
                        "execute_worker_plan_on_pool"
                    ))
                    .await
                };
                res = Some(pool_result)
            }
        }

        if res.is_none() {
            // TODO optimize for no double conversion
            let result = self
                .query_executor
                .execute_worker_plan(
                    plan_node.clone(),
                    worker_planning_params,
                    remote_to_local_names,
                    chunk_id_to_record_batches,
                    None,
                )
                .await;
            res = Some(result.and_then(|(schema, records, data_loaded_size)| {
                let records = SerializedRecordBatchStream::write(schema.as_ref(), records)?;
                Ok((schema, records, data_loaded_size, None))
            }))
        }

        info!("Running select completed ({:?})", start.elapsed()?);
        match res.unwrap() {
            Err(e) => Err(lost_file(e, &local_files).await),
            result => result,
        }
    }

    async fn run_local_select_detailed_worker(
        &self,
        plan_node: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<(SchemaRef, Vec<SerializedRecordBatchStream>, WorkerTrace), CubeError> {
        let ctx = crate::trace::TraceCtx::new();
        let node_name = self.server_name.clone();
        let started = std::time::Instant::now();
        let (schema, records, subprocess) = crate::trace::scoped(Some(ctx.clone()), async {
            self.run_local_select_worker_impl(plan_node, worker_planning_params, true)
                .await
                .map(|(schema, records, _size, subtrace)| (schema, records, subtrace))
        })
        .await?;
        let worker_trace = WorkerTrace {
            node_name,
            total_us: started.elapsed().as_micros() as u64,
            net_roundtrip_us: None,
            ops: ctx.take_ops(),
            subprocess,
        };
        Ok((schema, records, worker_trace))
    }

    async fn run_local_router_select_detailed_main(
        &self,
        plan_node: SerializedPlan,
    ) -> Result<MainTrace, CubeError> {
        let ctx = crate::trace::TraceCtx::new();
        let collector = crate::trace::WorkerTraceCollector::new();
        let node_name = self.server_name.clone();
        let cluster = self.this.upgrade().unwrap();
        let started = std::time::Instant::now();
        let memory_peak = crate::trace::scoped(Some(ctx.clone()), async {
            self.query_executor
                .execute_router_plan_detailed(plan_node, cluster, collector.clone())
                .await
        })
        .await?;
        Ok(MainTrace {
            node_name,
            total_us: started.elapsed().as_micros() as u64,
            physical_plan: ctx.take_plan_text(),
            ops: ctx.take_ops(),
            exec_memory_peak_bytes: memory_peak,
            workers: collector.take(),
        })
    }

    async fn run_local_explain_analyze_worker(
        &self,
        plan_node: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<String, CubeError> {
        plan_node.check_version()?;
        let remote_to_local_names = self.warmup_select_worker_files(&plan_node).await?;
        let chunk_id_to_record_batches = plan_node
            .in_memory_chunks_to_load()
            .into_iter()
            .map(|(c, _, _)| (c.get_id(), Vec::new()))
            .collect();

        self.query_executor
            .pp_worker_plan(
                plan_node,
                worker_planning_params,
                remote_to_local_names,
                chunk_id_to_record_batches,
            )
            .await
    }

    async fn load_for_select(
        &self,
        plan: &SerializedPlan,
        params: WorkerPlanningParams,
    ) -> Result<(HashMap<String, String>, HashMap<u64, Vec<RecordBatch>>), CubeError> {
        // First, because rows in memory are gone sooner.
        let chunks = self.load_in_memory_chunks(plan, params).await?;
        let files = self.warmup_select_worker_files(plan).await;
        Ok((files.map_err(|e| missing_file(e, params))?, chunks))
    }

    async fn load_in_memory_chunks(
        &self,
        plan_node: &SerializedPlan,
        params: WorkerPlanningParams,
    ) -> Result<HashMap<u64, Vec<RecordBatch>>, CubeError> {
        let chunk_store = self
            .injector
            .upgrade()
            .unwrap()
            .get_service_typed::<dyn ChunkDataStore>()
            .await;

        let in_memory_chunks_to_load = plan_node.in_memory_chunks_to_load();
        let in_memory_chunks_futures = in_memory_chunks_to_load
            .iter()
            .map(|(c, p, i)| {
                chunk_store
                    .get_chunk_columns_with_preloaded_meta(c.clone(), p.clone(), i.clone())
                    .instrument(tracing::span!(
                        tracing::Level::TRACE,
                        "get in memory chunk columns",
                        row_count = c.get_row().get_row_count()
                    ))
            })
            .collect::<Vec<_>>();

        let loaded = join_all(in_memory_chunks_futures)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        if params.requires_all_rows {
            for ((chunk, _, _), batches) in in_memory_chunks_to_load.iter().zip(&loaded) {
                let is_empty = batches.iter().all(|b| b.num_rows() == 0);
                if is_empty && chunk.get_row().get_row_count() > 0 {
                    return Err(CubeError::internal(format!(
                        "{}: chunk {} is not in memory anymore",
                        ROWS_MOVED,
                        chunk.get_id()
                    )));
                }
            }
        }

        Ok(in_memory_chunks_to_load
            .iter()
            .map(|(c, _, _)| c.get_id())
            .zip(loaded)
            .collect::<HashMap<_, _>>())
    }

    async fn warmup_select_worker_files(
        &self,
        plan_node: &SerializedPlan,
    ) -> Result<HashMap<String, String>, CubeError> {
        let to_download = plan_node.files_to_download();
        let file_futures = to_download
            .iter()
            .map(|(partition, remote, file_size, chunk_id)| {
                let meta_store = self.meta_store.clone();
                async move {
                    let res = self
                        .remote_fs
                        .download_file(remote.clone(), file_size.clone())
                        .await;
                    deactivate_table_on_corrupt_data(
                        meta_store,
                        &res,
                        &partition,
                        chunk_id.clone(),
                    )
                    .await;
                    res
                }
            })
            .collect::<Vec<_>>();

        let remote_to_local_names = to_download
            .clone()
            .into_iter()
            .zip(
                join_all(file_futures)
                    .instrument(tracing::span!(tracing::Level::TRACE, "warmup_download"))
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter(),
            )
            .map(|((_, remote_path, _, _), path)| (remote_path, path))
            .collect::<HashMap<_, _>>();

        Ok(remote_to_local_names)
    }

    async fn warmup_download_with_corruption_check(
        &self,
        node_name: &str,
        remote_path: String,
        expected_file_size: Option<u64>,
        partition: &IdRow<Partition>,
        chunk_id: Option<u64>,
    ) -> Result<(), CubeError> {
        let res = self
            .warmup_download(&node_name, remote_path, expected_file_size)
            .await;
        deactivate_table_on_corrupt_data(self.meta_store.clone(), &res, partition, chunk_id).await;
        res
    }

    pub async fn try_to_connect(&mut self) -> Result<(), CubeError> {
        let streams = self
            .server_addresses
            .iter()
            .filter(|a| *a != &self.server_name)
            .map(|a| timeout(self.connect_timeout, TcpStream::connect(a)))
            .collect::<Vec<_>>();
        let _ = join_all(streams).await;
        // TODO
        Ok(())
    }

    #[instrument(level = "trace", skip_all, fields(node_name = node_name))]
    async fn send_or_process_locally(
        &self,
        node_name: &str,
        m: NetworkMessage,
    ) -> Result<NetworkMessage, CubeError> {
        if self.is_this_process(node_name) {
            // TODO: query_timeout currently used for all messages.
            // TODO timeout config
            Ok(timeout(
                Duration::from_secs(self.config_obj.query_timeout()),
                self.process_message_on_worker(m),
            )
            .await?)
        } else {
            timeout(
                Duration::from_secs(self.config_obj.query_timeout()),
                self.send_to_worker(node_name, m),
            )
            .await?
        }
    }

    #[instrument(level = "trace", skip_all, fields(node_name = node_name))]
    async fn call_streaming(
        self: &Arc<Self>,
        node_name: &str,
        m: NetworkMessage,
    ) -> Result<Box<dyn WorkerConnection>, CubeError> {
        assert!(m.is_streaming_request());
        if self.is_this_process(node_name) {
            let c: Box<dyn WorkerConnection> = Box::new(LoopbackConnection {
                stream: ClusterImpl::start_stream_on_worker(self.clone(), m).await,
            });
            Ok(c)
        } else {
            let mut c = self
                .cluster_transport
                .connect_to_worker(node_name.to_string())
                .await?;
            c.send(m).await?;
            Ok(c)
        }
    }

    async fn start_stream_on_worker(self: Arc<Self>, m: NetworkMessage) -> Box<dyn MessageStream> {
        match m {
            NetworkMessage::SelectStart(p, worker_planning_params) => {
                let (schema, results) = match self
                    .run_local_select_worker(p, worker_planning_params)
                    .await
                {
                    Err(e) => return Box::new(QueryStream::new_error(e)),
                    Ok(x) => x,
                };
                Box::new(QueryStream::new(schema, results))
            }
            _ => panic!("non-streaming request passed to start_stream"),
        }
    }

    async fn run_select_stream_impl(
        self: &Arc<Self>,
        node_name: &str,
        plan: SerializedPlan,
        worker_planning_params: WorkerPlanningParams,
    ) -> Result<SendableRecordBatchStream, CubeError> {
        let init_message = NetworkMessage::SelectStart(plan, worker_planning_params);
        let mut c = self.call_streaming(node_name, init_message).await?;
        let schema = match c.receive().await? {
            NetworkMessage::SelectResultSchema(s) => s,
            _ => panic!("unexpected response to select stream"),
        }?;
        return Ok(Box::pin(SelectStream {
            schema,
            connection: Some(c),
            pending: Mutex::new(None),
            finished: false,
        }));

        type ConnPtr = Box<dyn WorkerConnection>;
        struct SelectStream {
            schema: SchemaRef,
            connection: Option<ConnPtr>,
            pending: Mutex<
                Option<
                    Pin<
                        Box<
                            dyn Future<Output = (Result<NetworkMessage, CubeError>, ConnPtr)>
                                + Send,
                        >,
                    >,
                >,
            >,
            finished: bool,
        }

        impl Stream for SelectStream {
            type Item = Result<RecordBatch, DataFusionError>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                if self.finished {
                    return Poll::Ready(None);
                }

                if self.pending.lock().unwrap().is_none() {
                    let mut connection = self.as_mut().connection.take().unwrap();
                    *self.pending.lock().unwrap() = Some(Box::pin(async move {
                        let res = connection.receive().await;
                        (res, connection)
                    }));
                }
                let (message, connection) = match self
                    .pending
                    .lock()
                    .unwrap()
                    .as_mut()
                    .unwrap()
                    .as_mut()
                    .poll(cx)
                {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(r) => r,
                };
                *self.pending.lock().unwrap() = None;
                self.connection = Some(connection);

                let r = match message {
                    Err(e) => return self.on_error(e.into()),
                    Ok(NetworkMessage::SelectResultBatch(r)) => r,
                    _ => panic!("invalid result message for select"),
                };
                match r {
                    Ok(Some(batch)) => match batch.read() {
                        Ok(batch) => Poll::Ready(Some(Ok(batch))),
                        Err(e) => return self.on_error(e.into()),
                    },
                    Ok(None) => {
                        self.finished = true;
                        Poll::Ready(None)
                    }
                    Err(e) => return self.on_error(e.into()),
                }
            }
        }

        impl SelectStream {
            fn on_error<T>(
                mut self: Pin<&mut Self>,
                e: DataFusionError,
            ) -> Poll<Option<Result<T, DataFusionError>>> {
                self.as_mut().finished = true;
                return Poll::Ready(Some(Err(e)));
            }
        }

        impl RecordBatchStream for SelectStream {
            fn schema(&self) -> SchemaRef {
                self.schema.clone()
            }
        }
    }

    /// Downloads missing data files for the current partition. Will do the downloads sequentially
    /// to avoid monopolizing the queue of selects that might follow.
    ///
    /// Can take awhile, use the passed cancellation token to stop the worker before it finishes.
    /// Designed to run in the background.
    pub async fn warmup_select_worker(&self) {
        if self.config_obj.select_workers().len() == 0 {
            log::error!("No select workers specified");
            return;
        }
        if !self.config_obj.select_workers().contains(&self.server_name) {
            log::error!("Current node is not a select worker");
            return;
        }
        if !self.config_obj.enable_startup_warmup() {
            log::info!("Startup warmup disabled");
            return;
        }

        log::debug!("Requesting partitions for startup warmup");
        let partitions = match self.meta_store.get_warmup_partitions().await {
            Ok(p) => p,
            Err(e) => {
                log::error!("Failed to get warmup partitions: {}", e);
                return;
            }
        };
        log::debug!("Got {} partitions, running the warmup", partitions.len());
        let config = self.config_obj.as_ref();
        let disk = config
            .evicts_local_files()
            .then(|| Arc::new(LocalDisk::new(config)));
        self.warm_up(partitions, disk).await;
    }

    /// With a disk, files are removed from it to make room.
    async fn warm_up(
        &self,
        mut partitions: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
        disk: Option<Arc<LocalDisk>>,
    ) {
        // From the most to the least wanted.
        let mut downloaded = Vec::new();
        if disk.is_some() {
            // Not all of them may fit, and queries mostly need new ones.
            partitions.sort_by_key(|(p, _)| std::cmp::Reverse(p.get_id()));
        }

        for (p, chunks) in partitions {
            if self.node_name_by_partition(&p) != self.server_name {
                continue;
            }
            if let Some(disk) = &disk {
                if !disk.has_room_for_warmup().await {
                    break;
                }
            }
            if let Some(file) = p.get_row().get_full_name(p.get_id()) {
                if self.stop_token.is_cancelled() {
                    log::debug!("Startup warmup cancelled");
                    return;
                }
                let size = p.get_row().file_size();
                downloaded.extend(self.warm_up_file(file, size, disk.is_some()).await);
            }
            for c in chunks {
                if self.stop_token.is_cancelled() {
                    log::debug!("Startup warmup cancelled");
                    return;
                }
                if c.get_row().in_memory() {
                    continue;
                }
                let file = chunk_file_name(c.get_id(), c.get_row().suffix());
                let size = c.get_row().file_size();
                downloaded.extend(self.warm_up_file(file, size, disk.is_some()).await);
            }
        }
        if disk.is_some() {
            // The first ones would be the first to go otherwise.
            let touched = cube_ext::spawn_blocking(move || touch_in_order(&downloaded)).await;
            if let Err(e) = touched {
                log::error!("Can't order the files of the startup warmup: {}", e);
            }
        }
        log::debug!("Startup warmup finished");
    }

    /// Returns the local path of a file that was downloaded. Where files are removed to make room,
    /// one that is there already is left alone, because this is no use of it.
    async fn warm_up_file(
        &self,
        file: String,
        size: Option<u64>,
        skip_local: bool,
    ) -> Option<String> {
        if skip_local {
            let local = self.remote_fs.local_file(file.clone()).await.ok()?;
            if tokio::fs::try_exists(&local).await.unwrap_or(false) {
                return None;
            }
        }
        let result = self.remote_fs.download_file(file.clone(), size).await;
        let local = result.as_ref().ok().cloned();
        self.report_warmup_download(result, &file);
        local
    }

    /// A file that is gone by the time the pass reaches it is the normal case: the walk takes as
    /// long as it takes and compaction removes what it replaces meanwhile, so its absence says how
    /// far behind the snapshot the pass ran rather than that anything is wrong. A file that is
    /// really missing is reported by the query that needs it, which is also the one that can tell,
    /// since by then the metastore either still names the file or does not.
    fn report_warmup_download(&self, result: Result<String, CubeError>, remote_path: &str) {
        match result {
            Ok(_) => {}
            Err(e) if e.is_file_not_found() => {
                app_metrics::WARMUP_MISSING.increment();
                log::debug!("Skipping warmup of {}: {}", remote_path, e.message);
            }
            Err(e) => log::error!("Warmup of {} failed: {:?}", remote_path, e),
        }
    }
}

struct LoopbackConnection {
    stream: Box<dyn MessageStream>,
}

#[async_trait]
impl WorkerConnection for LoopbackConnection {
    async fn maybe_send(&mut self, _: NetworkMessage) -> Result<bool, CubeError> {
        panic!("loopback used to send messages");
    }

    async fn maybe_receive(&mut self) -> Result<Option<NetworkMessage>, CubeError> {
        Ok(Some(self.stream.next().await.0))
    }
}

pub struct ClusterMetaStoreClient {
    meta_store_transport: Arc<dyn MetaStoreTransport>,
}

impl ClusterMetaStoreClient {
    pub fn new(meta_store_transport: Arc<dyn MetaStoreTransport>) -> Arc<Self> {
        Arc::new(Self {
            meta_store_transport,
        })
    }
}

#[async_trait]
impl MetaStoreRpcClientTransport for ClusterMetaStoreClient {
    async fn invoke_method(
        &self,
        method_call: MetaStoreRpcMethodCall,
    ) -> Result<MetaStoreRpcMethodResult, CubeError> {
        let m = NetworkMessage::MetaStoreCall(method_call);
        let message = self.meta_store_transport.meta_store_call(m).await?;
        Ok(match message {
            NetworkMessage::MetaStoreCallResult(res) => res,
            x => panic!("Unexpected message: {:?}", x),
        })
    }
}

pub struct QueryStream {
    schema: Option<Result<SchemaRef, CubeError>>,
    reversed_results: Vec<SerializedRecordBatchStream>,
}

impl QueryStream {
    pub fn new_error(e: CubeError) -> QueryStream {
        QueryStream {
            schema: Some(Err(e)),
            reversed_results: Vec::new(),
        }
    }

    pub fn new(schema: SchemaRef, mut results: Vec<SerializedRecordBatchStream>) -> QueryStream {
        // Reverse as we return items in reverse order later.
        results.reverse();
        QueryStream {
            schema: Some(Ok(schema)),
            reversed_results: results,
        }
    }
}

#[async_trait]
impl MessageStream for QueryStream {
    async fn next(&mut self) -> (NetworkMessage, bool) {
        if let Some(s) = self.schema.take() {
            let finished = s.is_err();
            return (NetworkMessage::SelectResultSchema(s), finished);
        }
        let batch = self.reversed_results.pop();
        let finished = batch.is_none();
        (NetworkMessage::SelectResultBatch(Ok(batch)), finished)
    }
}

/// The file of a partition or chunk is deleted some time after compaction replaced it.
fn missing_file(error: CubeError, params: WorkerPlanningParams) -> CubeError {
    if params.requires_all_rows && error.is_file_not_found() {
        return CubeError::internal(format!("{}: {}", ROWS_MOVED, error.message));
    }
    error
}

/// Files can also be deleted between their download and the read. A select process returns errors as
/// text, so this looks for the files instead.
async fn lost_file(error: CubeError, local_files: &[String]) -> CubeError {
    for file in local_files {
        if let Ok(false) = tokio::fs::try_exists(file).await {
            return CubeError::internal(format!("{}: {}", ROWS_MOVED, error.message));
        }
    }
    error
}

fn is_self_reference(name: &str) -> bool {
    name.starts_with("@loop:")
}

pub fn node_name_by_partition<'a>(config: &'a dyn ConfigObj, p: &IdRow<Partition>) -> String {
    if let Some(id) = p.get_row().multi_partition_id() {
        pick_worker_by_ids(config, [id]).to_string()
    } else {
        pick_worker_by_partitions(config, [p]).to_string()
    }
}
/// Picks a worker by opaque id for any distributing work in a cluster.
/// Ids usually come from multi-partitions of the metastore.
pub fn pick_worker_by_ids<'a>(
    config: &'a dyn ConfigObj,
    ids: impl IntoIterator<Item = u64>,
) -> &'a str {
    let workers = config.select_workers();
    if workers.is_empty() {
        return config.server_name().as_str();
    }

    let mut hasher = DefaultHasher::new();
    for p in ids {
        p.hash(&mut hasher);
    }
    workers[(hasher.finish() % workers.len() as u64) as usize].as_str()
}

/// Load-aware placement for a single CSV import: pick the worker with the fewest in-flight
/// imports (per `counts`), breaking ties with the stable hash of (table_id, location). Workers
/// absent from `counts` are treated as zero. The caller owns `counts` and increments the chosen
/// worker between calls so a batch placed in one loop spreads evenly without re-scanning.
pub fn pick_import_worker(
    config: &dyn ConfigObj,
    table_id: u64,
    location: &str,
    counts: &HashMap<String, u64>,
) -> String {
    let workers = config.select_workers();
    if workers.is_empty() {
        return config.server_name().to_string();
    }

    let min_count = workers
        .iter()
        .map(|w| counts.get(w).copied().unwrap_or(0))
        .min()
        .unwrap();
    let min_set: Vec<&String> = workers
        .iter()
        .filter(|w| counts.get(*w).copied().unwrap_or(0) == min_count)
        .collect();

    let mut hasher = DefaultHasher::new();
    table_id.hash(&mut hasher);
    location.hash(&mut hasher);
    min_set[(hasher.finish() % min_set.len() as u64) as usize].to_string()
}

/// Same as [pick_worker_by_ids], but uses ranges of partitions. This is a hack
/// to keep the same node for partitions produced by compaction that merged
/// chunks into the main table of a single partition.
pub fn pick_worker_by_partitions<'a>(
    config: &'a dyn ConfigObj,
    partitions: impl IntoIterator<Item = &'a IdRow<Partition>>,
) -> &'a str {
    let workers = config.select_workers();
    if workers.is_empty() {
        return config.server_name().as_str();
    }

    let mut hasher = DefaultHasher::new();
    for partition in partitions {
        partition.get_row().get_min_val().hash(&mut hasher);
        partition.get_row().get_max_val().hash(&mut hasher);
        partition.get_row().get_index_id().hash(&mut hasher);
    }
    workers[(hasher.finish() % workers.len() as u64) as usize].as_str()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, CubeServices};
    use std::fs;
    use std::path::PathBuf;

    #[tokio::test]
    async fn files_deleted_before_the_read_are_moved_rows() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("chunk.parquet");
        fs::write(&file, "").unwrap();
        let files = [file.to_str().unwrap().to_string()];
        let error = || CubeError::internal("reading failed".to_string());
        assert_eq!(lost_file(error(), &files).await.message, "reading failed");
        assert_eq!(lost_file(error(), &[]).await.message, "reading failed");
        fs::remove_file(&file).unwrap();
        let lost = lost_file(error(), &files).await.message;
        assert!(lost.starts_with(ROWS_MOVED), "{}", lost);
    }

    #[cfg(not(target_os = "windows"))]
    #[tokio::test]
    async fn failed_iceberg_write_jobs_are_deleted() {
        let config = Config::test("failed_iceberg_write_jobs");
        let test = async move |services: CubeServices| {
            let meta_store = &services.meta_store;
            for status in [
                JobStatus::Error("failed".to_string()),
                JobStatus::Timeout,
                JobStatus::Orphaned,
            ] {
                let dir = tempfile::tempdir()?;
                let socket = dir.path().join("socket");
                // Takes no connection, so a job that runs doesn't end by itself.
                let _listener = tokio::net::UnixListener::bind(&socket)?;
                let cluster = services.cluster.clone();
                let connections = IcebergConnections { socket };
                let hosted =
                    cube_ext::spawn(
                        async move { cluster.host_iceberg_query(connections, true).await },
                    );
                let added = async {
                    loop {
                        if let Some(job) = meta_store.all_jobs().await?.pop() {
                            return Ok::<_, CubeError>(job.get_id());
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let limit = Duration::from_secs(20);
                let id = tokio::time::timeout(limit, added).await??;
                meta_store.update_status(id, status.clone()).await?;
                let error = tokio::time::timeout(limit, hosted).await??.unwrap_err();
                let expected = format!("The job of an Iceberg query stopped: {:?}", status);
                assert_eq!(error.message, expected);
                assert!(meta_store.all_jobs().await?.is_empty());
            }
            Ok(())
        };
        config.start_test(test).await;
    }

    #[tokio::test]
    async fn the_warmup_keeps_the_newest_files_the_longest() {
        let test = async move |services: CubeServices| {
            let sql = &services.sql_service;
            sql.exec_query("CREATE SCHEMA s").await?;
            for i in 0..3 {
                let create = format!("CREATE TABLE s.t{} (a int)", i);
                sql.exec_query(&create).await?;
                let insert = format!("INSERT INTO s.t{} (a) VALUES (1)", i);
                sql.exec_query(&insert).await?;
            }
            let cluster = &services.cluster;
            let partitions = services.meta_store.get_warmup_partitions().await?;
            let mut files = Vec::new();
            for (partition, chunks) in &partitions {
                for c in chunks {
                    let file = chunk_file_name(c.get_id(), c.get_row().suffix());
                    let file = cluster.remote_fs.local_file(file).await?;
                    files.push((partition.get_id(), PathBuf::from(file)));
                }
            }
            files.sort();
            let files = files.into_iter().map(|(_, file)| file).collect::<Vec<_>>();
            let [oldest, middle, newest] = files.as_slice() else {
                panic!("one file for each table: {:?}", files);
            };
            let used_at = SystemTime::now() - Duration::from_secs(5000);
            let file = fs::File::options().write(true).open(oldest)?;
            file.set_modified(used_at)?;
            fs::remove_file(middle)?;
            fs::remove_file(newest)?;

            let data_dir = cluster.config_obj.data_dir();
            let disk = |max_size| Some(Arc::new(LocalDisk::of(data_dir, max_size)));
            cluster.warm_up(partitions.clone(), disk(Some(1))).await;
            assert!(!newest.exists() && !middle.exists());

            cluster.warm_up(partitions, disk(None)).await;
            let modified = |path: &PathBuf| fs::metadata(path)?.modified();
            assert!(modified(newest)? > modified(middle)?);
            assert_eq!(modified(oldest)?, used_at);
            Ok(())
        };
        Config::test("warmup_order").start_test(test).await;
    }

    /// The wire shape a node that predates the planning flags writes.
    #[derive(Serialize, Deserialize)]
    struct WorkerPlanningParamsWithoutFlags {
        worker_partition_count: usize,
    }

    fn to_flexbuffers<T: Serialize>(value: &T) -> Vec<u8> {
        let mut ser = flexbuffers::FlexbufferSerializer::new();
        value.serialize(&mut ser).unwrap();
        ser.take_buffer()
    }

    fn from_flexbuffers<'de, T: Deserialize<'de>>(buffer: &'de [u8]) -> T {
        T::deserialize(flexbuffers::Reader::get_root(buffer).unwrap()).unwrap()
    }

    #[test]
    fn planning_flags_absent_from_a_sender_that_omits_them() {
        // A message from a node that predates the flags must still be read, and must leave the
        // flags absent so that the receiver falls back to its own configuration -- which is what
        // that sender planned its half from.
        let buffer = to_flexbuffers(&WorkerPlanningParamsWithoutFlags {
            worker_partition_count: 3,
        });
        let params: WorkerPlanningParams = from_flexbuffers(&buffer);
        assert_eq!(params.worker_partition_count, 3);
        assert!(params.flags.is_none());
    }

    #[test]
    fn planning_flags_are_ignored_by_a_receiver_that_does_not_know_them() {
        // The reverse direction: a peer that predates the flags must still read the rest of the
        // message rather than fail on the field it does not know.
        let buffer = to_flexbuffers(&WorkerPlanningParams {
            worker_partition_count: 3,
            flags: Some(PlanningFlags {
                group_by_limit_factor: 2,
                topk_strategy: TopKAggregateStrategy::FullMerge,
            }),
            requires_all_rows: true,
        });
        let params: WorkerPlanningParamsWithoutFlags = from_flexbuffers(&buffer);
        assert_eq!(params.worker_partition_count, 3);
    }

    #[test]
    fn planning_flags_round_trip() {
        let flags = PlanningFlags {
            group_by_limit_factor: 5,
            topk_strategy: TopKAggregateStrategy::VectorizedStreaming,
        };
        let params: WorkerPlanningParams =
            from_flexbuffers(&to_flexbuffers(&WorkerPlanningParams {
                worker_partition_count: 7,
                flags: Some(flags),
                requires_all_rows: true,
            }));
        assert_eq!(params.worker_partition_count, 7);
        assert_eq!(params.flags, Some(flags));
    }

    #[test]
    fn planning_flags_strategy_wire_names() {
        // The names are the cross-node contract, so a renamed variant must not change them.
        #[derive(Serialize)]
        struct FlagsWithStrategyAsString {
            group_by_limit_factor: usize,
            topk_strategy: &'static str,
        }

        for (name, strategy) in [
            ("streaming", TopKAggregateStrategy::Streaming),
            (
                "vectorized_streaming",
                TopKAggregateStrategy::VectorizedStreaming,
            ),
            ("full_merge", TopKAggregateStrategy::FullMerge),
        ] {
            let buffer = to_flexbuffers(&FlagsWithStrategyAsString {
                group_by_limit_factor: 1,
                topk_strategy: name,
            });
            let flags: PlanningFlags = from_flexbuffers(&buffer);
            assert_eq!(flags.topk_strategy, strategy, "wire name {}", name);
        }
    }

    /// The values a receiver falls back to when the sender sends no flags.
    #[test]
    fn planning_flags_from_config() {
        let config = Config::test("planning_flags_from_config")
            .update_config(|mut c| {
                c.group_by_limit_factor = 4;
                c.topk_aggregate_strategy = TopKAggregateStrategy::FullMerge;
                c
            })
            .config_obj();
        let flags = PlanningFlags::from_config(config.as_ref());
        assert_eq!(flags.group_by_limit_factor, 4);
        assert_eq!(flags.topk_strategy, TopKAggregateStrategy::FullMerge);
    }

    fn config_with_workers(name: &str, workers: Vec<String>) -> Arc<dyn ConfigObj> {
        Config::test(name)
            .update_config(|mut c| {
                c.select_workers = workers;
                c
            })
            .config_obj()
    }

    #[test]
    fn pick_import_worker_load_aware() {
        let config = config_with_workers(
            "pick_import_worker_load_aware",
            vec![
                "worker1".to_string(),
                "worker2".to_string(),
                "worker3".to_string(),
            ],
        );
        // worker1 loaded, worker2 lightly loaded, worker3 absent (counts as 0).
        let counts = HashMap::from([("worker1".to_string(), 3), ("worker2".to_string(), 1)]);
        assert_eq!(
            pick_import_worker(config.as_ref(), 100, "new-loc", &counts),
            "worker3"
        );
    }

    #[test]
    fn pick_import_worker_converges_to_even_spread() {
        let config = config_with_workers(
            "pick_import_worker_converges_to_even_spread",
            (0..4).map(|i| format!("worker{}", i)).collect(),
        );
        // Emulate one placement loop: pick + locally increment, as the scheduler does.
        let mut counts: HashMap<String, u64> = HashMap::new();
        for i in 0..40u64 {
            let node = pick_import_worker(config.as_ref(), i, &format!("loc-{}", i), &counts);
            *counts.entry(node).or_insert(0) += 1;
        }
        assert_eq!(counts.values().sum::<u64>(), 40);
        for i in 0..4 {
            assert_eq!(counts.get(&format!("worker{}", i)).copied(), Some(10));
        }
    }

    #[test]
    fn pick_import_worker_tie_break_is_hash_stable() {
        let config = config_with_workers(
            "pick_import_worker_tie_break_is_hash_stable",
            vec![
                "worker1".to_string(),
                "worker2".to_string(),
                "worker3".to_string(),
            ],
        );
        // All workers tie at 0: pick is the stable hash over the full set, deterministic.
        let counts = HashMap::new();
        let first = pick_import_worker(config.as_ref(), 7, "loc-7", &counts);
        let second = pick_import_worker(config.as_ref(), 7, "loc-7", &counts);
        assert_eq!(first, second);
        assert!(config.select_workers().contains(&first));
    }

    #[test]
    fn pick_import_worker_empty_workers_fallback() {
        let config = config_with_workers("pick_import_worker_empty_workers_fallback", vec![]);
        assert!(config.select_workers().is_empty());
        let counts = HashMap::new();
        assert_eq!(
            &pick_import_worker(config.as_ref(), 1, "loc", &counts),
            config.server_name()
        );
    }

    #[tokio::test]
    async fn in_flight_import_jobs_by_node_counts_scheduled_and_processing() {
        async fn add_import_job(
            meta_store: &Arc<dyn MetaStore>,
            table_id: u64,
            location: &str,
            node: &str,
            processing: bool,
        ) {
            let job = meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Tables, table_id),
                    JobType::TableImportCSV(location.to_string()),
                    node.to_string(),
                ))
                .await
                .unwrap()
                .unwrap();
            if processing {
                meta_store
                    .update_status(job.get_id(), JobStatus::ProcessingBy(node.to_string()))
                    .await
                    .unwrap();
            }
        }

        // The jobs' nodes must be in select_workers, otherwise the scheduler's reconcile loop
        // (remove_jobs_on_non_exists_nodes) would drop them out from under the scan.
        let config = Config::test("in_flight_import_jobs_by_node_counts_scheduled_and_processing")
            .update_config(|mut c| {
                c.select_workers = vec![
                    "worker1".to_string(),
                    "worker2".to_string(),
                    "worker3".to_string(),
                ];
                c
            });
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());

        let services = config.configure().await;
        services.start_processing_loops().await.unwrap();
        let meta_store = services.meta_store.clone();

        // worker1 has 3 (mix of scheduled/processing), worker2 has 1, worker3 has none.
        add_import_job(&meta_store, 1, "loc-1", "worker1", false).await;
        add_import_job(&meta_store, 2, "loc-2", "worker1", true).await;
        add_import_job(&meta_store, 3, "loc-3", "worker1", false).await;
        add_import_job(&meta_store, 4, "loc-4", "worker2", true).await;
        // Stream imports must not be counted.
        add_import_job(&meta_store, 5, "stream:topic", "worker3", false).await;

        let counts = meta_store.in_flight_import_jobs_by_node().await.unwrap();
        assert_eq!(counts.get("worker1").copied(), Some(3));
        assert_eq!(counts.get("worker2").copied(), Some(1));
        assert_eq!(counts.get("worker3").copied(), None);

        services.stop_processing_loops().await.unwrap();
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());
    }
}
