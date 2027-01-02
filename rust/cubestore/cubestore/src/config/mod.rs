#![allow(deprecated)] // 'vtable' and 'TraitObject' are deprecated.confi
pub mod injection;
pub mod processing_loop;

use crate::cachestore::{
    CacheEvictionPolicy, CacheStore, CacheStoreSchedulerImpl, ClusterCacheStoreClient,
    LazyRocksCacheStore,
};
use crate::cluster::ingestion::job_processor::{JobProcessor, JobProcessorImpl};
use crate::cluster::rate_limiter::{BasicProcessRateLimiter, ProcessRateLimiter};
use crate::cluster::transport::{
    ClusterTransport, ClusterTransportImpl, MetaStoreTransport, MetaStoreTransportImpl,
};
use crate::cluster::{Cluster, ClusterImpl, ClusterMetaStoreClient};
use crate::config::injection::{DIService, Injector};
use crate::config::processing_loop::ProcessingLoop;
use crate::http::HttpServer;
use crate::iceberg::config::IcebergConfig;
use crate::iceberg::{IcebergService, IcebergServiceImpl, TcpWorkerConnector, WorkerConnector};
use crate::import::host_filter::LocationHostFilter;
use crate::import::limits::ConcurrencyLimits;
use crate::import::{ImportService, ImportServiceImpl, LocationsValidator, LocationsValidatorImpl};
use crate::metastore::{
    BaseRocksStoreFs, MetaStore, MetaStoreRpcClient, RocksMetaStore, RocksStoreConfig,
    TracedMetaStore,
};
use crate::mysql::{MySqlServer, SqlAuthDefaultImpl, SqlAuthService};
use crate::queryplanner::metadata_cache::BasicMetadataCacheFactory;
use crate::queryplanner::query_executor::{QueryExecutor, QueryExecutorImpl};
use crate::queryplanner::{QueryPlanner, QueryPlannerImpl, StateTables};
use crate::remotefs::cleanup::RemoteFsCleanup;
use crate::remotefs::gcs::GCSRemoteFs;
use crate::remotefs::local_disk::resolved;
use crate::remotefs::minio::MINIORemoteFs;
use crate::remotefs::queue::QueueRemoteFs;
use crate::remotefs::s3::S3RemoteFs;
use crate::remotefs::{ExtendedRemoteFs, LocalDirRemoteFs, RemoteFs};
use crate::scheduler::SchedulerImpl;
use crate::sql::cache::SqlResultCache;
use crate::sql::{SqlService, SqlServiceImpl};
use crate::sql::{TableExtensionService, TableExtensionServiceImpl};
use crate::store::compaction::{CompactionService, CompactionServiceImpl};
use crate::store::{ChunkDataStore, ChunkStore, WALDataStore, WALStore};
use crate::streaming::kafka::{KafkaClientService, KafkaClientServiceImpl};
use crate::streaming::{KsqlClient, KsqlClientImpl, StreamingService, StreamingServiceImpl};
use crate::table::parquet::{
    CubestoreMetadataCacheFactory, CubestoreMetadataCacheFactoryImpl,
    CubestoreParquetMetadataCache, CubestoreParquetMetadataCacheImpl,
};
use crate::telemetry::tracing::{TracingHelper, TracingHelperImpl};
use crate::telemetry::{
    start_agent_event_loop, start_track_event_loop, stop_agent_event_loop, stop_track_event_loop,
};
use crate::util::memory::{MemoryHandler, MemoryHandlerImpl};
use crate::CubeError;
use chrono::Utc;
use cuberockstore::rocksdb::{Options, DB};
use datafusion::cube_ext;
use futures::future::join_all;
use log::Level;
use log::{debug, error};
use mockall::automock;
use rand::Rng;
use serde::{Deserialize, Serialize};
use simple_logger::SimpleLogger;
use std::fmt::Display;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::{env, fs};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::{timeout_at, Duration, Instant};

const LOST_IN_MEMORY_CHUNKS_CLEANUP_ATTEMPTS: usize = 40;
const LOST_IN_MEMORY_CHUNKS_CLEANUP_RETRY_DELAY: Duration = Duration::from_secs(15);
// Also refreshes the held in-memory chunk gauge, so a restarted process overwrites the value its
// previous incarnation left in the metrics exporter.
const IN_MEMORY_CHUNK_STATES_INTERVAL: Duration = Duration::from_secs(60);

// Spreads the workers' lookups on the main node instead of keeping them aligned from boot.
pub fn jittered(interval: Duration) -> Duration {
    interval.mul_f64(rand::thread_rng().gen_range(0.8..1.2))
}

#[derive(Clone)]
pub struct CubeServices {
    pub injector: Arc<Injector>,
    pub sql_service: Arc<dyn SqlService>,
    pub rocks_meta_store: Option<Arc<RocksMetaStore>>,
    pub rocks_cache_store: Option<Arc<LazyRocksCacheStore>>,
    pub meta_store: Arc<dyn MetaStore>,
    pub cluster: Arc<ClusterImpl>,
}

#[derive(Clone)]
pub struct WorkerServices {
    pub query_executor: Arc<dyn QueryExecutor>,
}

impl CubeServices {
    pub async fn start_processing_loops(&self) -> Result<(), CubeError> {
        let futures = self.spawn_processing_loops().await?;
        cube_ext::spawn(async move {
            if let Err(e) = Self::wait_loops(futures).await {
                error!("Error in processing loop: {}", e);
            }
        });
        Ok(())
    }

    pub async fn wait_processing_loops(&self) -> Result<(), CubeError> {
        Self::wait_loops(self.spawn_processing_loops().await?).await
    }

    pub async fn wait_loops(loops: Vec<LoopHandle>) -> Result<(), CubeError> {
        join_all(loops)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }

    async fn spawn_processing_loops(&self) -> Result<Vec<LoopHandle>, CubeError> {
        let started_at = Utc::now();
        let mut futures = Vec::new();

        let cluster = self.cluster.clone();
        futures.push(cube_ext::spawn(async move {
            cluster.wait_processing_loops().await
        }));

        let remote_fs = self.injector.get_service_typed::<QueueRemoteFs>().await;
        futures.push(cube_ext::spawn(async move {
            QueueRemoteFs::wait_processing_loops(remote_fs.clone()).await
        }));

        if self.injector.has_service_typed::<RemoteFsCleanup>().await {
            let cleanup = self.injector.get_service_typed::<RemoteFsCleanup>().await;
            futures.push(cube_ext::spawn(async move {
                cleanup.wait_local_cleanup_loop().await;
                Ok(())
            }));
        }

        if !self.cluster.is_select_worker() {
            let rocks_meta_store = self.rocks_meta_store.clone().unwrap();
            futures.push(cube_ext::spawn(async move {
                rocks_meta_store.wait_upload_loop().await;
                Ok(())
            }));

            let rocks_cache_store = self.rocks_cache_store.clone().unwrap();
            futures.push(cube_ext::spawn(async move {
                rocks_cache_store.run_processing_loops().await
            }));

            let cluster = self.cluster.clone();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            futures.push(cube_ext::spawn(async move {
                ClusterImpl::listen_on_metastore_port(cluster, started_tx).await
            }));
            started_rx.await?;

            if self.injector.has_service_typed::<SchedulerImpl>().await {
                let scheduler = self.injector.get_service_typed::<SchedulerImpl>().await;
                futures.extend(scheduler.spawn_processing_loops());
            }

            if self
                .injector
                .has_service_typed::<CacheStoreSchedulerImpl>()
                .await
            {
                let scheduler = self
                    .injector
                    .get_service_typed::<CacheStoreSchedulerImpl>()
                    .await;
                futures.extend(scheduler.spawn_processing_loops());
            }

            if self.injector.has_service_typed::<MySqlServer>().await {
                let mysql_server = self.injector.get_service_typed::<MySqlServer>().await;
                futures.push(cube_ext::spawn(async move {
                    mysql_server.processing_loop().await
                }));
            }
            if self.injector.has_service_typed::<HttpServer>().await {
                let http_server = self.injector.get_service_typed::<HttpServer>().await;
                futures.push(cube_ext::spawn(
                    async move { http_server.run_server().await },
                ));
            }
        } else {
            let cluster = self.cluster.clone();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            futures.push(cube_ext::spawn(async move {
                ClusterImpl::listen_on_worker_port(cluster, started_tx).await
            }));
            started_rx.await?;

            let cluster = self.cluster.clone();
            futures.push(cube_ext::spawn(async move {
                cluster.warmup_select_worker().await;
                Ok(())
            }))
        }
        if self
            .injector
            .has_service_typed::<dyn CompactionService>()
            .await
        {
            let compaction_service = self
                .injector
                .get_service_typed::<dyn CompactionService>()
                .await;
            let node = self.cluster.server_name().to_string();
            let stop_token = self.cluster.stop_token();
            // In-memory chunks don't survive a restart, but the metastore still lists them as
            // active. Retried because a worker can start before the metastore node is reachable.
            cube_ext::spawn(async move {
                for _ in 0..LOST_IN_MEMORY_CHUNKS_CLEANUP_ATTEMPTS {
                    let cleanup = compaction_service
                        .deactivate_lost_in_memory_chunks(node.clone(), started_at);
                    tokio::select! {
                        _ = stop_token.cancelled() => return,
                        res = cleanup => match res {
                            Ok(()) => return,
                            Err(e) => log::error!("Error deactivating lost in-memory chunks: {}", e),
                        }
                    }
                    tokio::select! {
                        _ = stop_token.cancelled() => return,
                        _ = tokio::time::sleep(LOST_IN_MEMORY_CHUNKS_CLEANUP_RETRY_DELAY) => {}
                    }
                }
            });
        }

        if self
            .injector
            .has_service_typed::<dyn IcebergService>()
            .await
        {
            let iceberg = self
                .injector
                .get_service_typed::<dyn IcebergService>()
                .await;
            let is_router = !self.cluster.is_select_worker();
            let stop_token = self.cluster.stop_token();
            cube_ext::spawn(async move { iceberg.clean_up(is_router, stop_token).await });
        }

        if self
            .injector
            .has_service_typed::<dyn ChunkDataStore>()
            .await
        {
            let chunk_store = self
                .injector
                .get_service_typed::<dyn ChunkDataStore>()
                .await;
            let stop_token = self.cluster.stop_token();
            cube_ext::spawn(async move {
                loop {
                    if let Err(e) = chunk_store.report_memory_chunk_states().await {
                        log::error!("Error reporting in-memory chunk states: {}", e);
                    }
                    tokio::select! {
                        _ = stop_token.cancelled() => return,
                        _ = tokio::time::sleep(jittered(IN_MEMORY_CHUNK_STATES_INTERVAL)) => {}
                    }
                }
            });
        }

        futures.push(cube_ext::spawn(async move {
            start_track_event_loop().await;
            Ok(())
        }));

        futures.push(cube_ext::spawn(async move {
            start_agent_event_loop().await;
            Ok(())
        }));
        Ok(futures)
    }

    pub async fn stop_processing_loops(&self) -> Result<(), CubeError> {
        #[cfg(not(target_os = "windows"))]
        self.cluster.stop_processing_loops().await?;

        let remote_fs = self.injector.get_service_typed::<QueueRemoteFs>().await;
        remote_fs.stop_processing_loops()?;

        if let Some(rocks_meta) = &self.rocks_meta_store {
            rocks_meta.stop_processing_loops().await;
        }

        if let Some(rocks_cache) = &self.rocks_cache_store {
            rocks_cache.stop_processing_loops().await;
        }

        if self.injector.has_service_typed::<MySqlServer>().await {
            self.injector
                .get_service_typed::<MySqlServer>()
                .await
                .stop_processing()
                .await?;
        }

        if self.injector.has_service_typed::<HttpServer>().await {
            self.injector
                .get_service_typed::<HttpServer>()
                .await
                .stop_processing()
                .await;
        }

        if self.injector.has_service_typed::<SchedulerImpl>().await {
            let scheduler = self.injector.get_service_typed::<SchedulerImpl>().await;
            scheduler.stop_processing_loops()?;
        }

        if self.injector.has_service_typed::<RemoteFsCleanup>().await {
            let cleanup = self.injector.get_service_typed::<RemoteFsCleanup>().await;
            cleanup.stop();
        }

        if self
            .injector
            .has_service_typed::<CacheStoreSchedulerImpl>()
            .await
        {
            let scheduler = self
                .injector
                .get_service_typed::<CacheStoreSchedulerImpl>()
                .await;
            scheduler.stop_processing_loops()?;
        }

        stop_track_event_loop().await;
        stop_agent_event_loop().await;
        Ok(())
    }
}

pub struct ValidationMessages {
    /// Hard errors, config cannot be used. Application must report these and exit.
    pub errors: Vec<String>,
    /// Must be reported to the user, but does not stop application from working.
    pub warnings: Vec<String>,
}

impl ValidationMessages {
    pub fn report_and_abort_on_errors(&self) {
        for w in &self.warnings {
            log::warn!("{}", w);
        }
        for e in &self.errors {
            log::error!("{}", e);
        }
        if !self.errors.is_empty() {
            log::error!("Cannot proceed with invalid configuration, exiting");
            std::process::exit(1)
        }
    }
}

/// This method also looks at environment variables and assumes [c] was obtained by calling
/// `Config::default()`.
pub fn validate_config(c: &dyn ConfigObj) -> ValidationMessages {
    let mut warnings = Vec::new();
    let mut errors = Vec::new();
    if is_router(c) && c.metastore_remote_address().is_some() {
        errors.push(
            "Router node cannot use remote metastore. Try removing CUBESTORE_META_ADDR".to_string(),
        );
    }
    if !is_router(c) && !c.select_workers().contains(c.server_name()) {
        warnings.push(format!("Current worker '{}' is missing in CUBESTORE_WORKERS. Please check CUBESTORE_SERVER_NAME and CUBESTORE_WORKERS variables", c.server_name()));
    }

    let mut router_vars = vec![
        "CUBESTORE_HTTP_BIND_ADDR",
        "CUBESTORE_HTTP_PORT",
        "CUBESTORE_BIND_ADDR",
        "CUBESTORE_PORT",
        "CUBESTORE_META_BIND_ADDR",
        "CUBESTORE_META_PORT",
    ];
    router_vars.retain(|v| env::var(v).is_ok());
    if !is_router(c) && !router_vars.is_empty() {
        warnings.push(format!(
            "The following router variable{} ignored on worker node: {}",
            if 1 < router_vars.len() { "s" } else { "" },
            router_vars.join(", ")
        ));
    }

    let mut remote_vars = vec![
        "CUBESTORE_MINIO_BUCKET",
        "CUBESTORE_S3_BUCKET",
        "CUBESTORE_GCS_BUCKET",
        "CUBESTORE_REMOTE_DIR",
    ];
    remote_vars.retain(|v| env::var(v).is_ok());
    if 1 < remote_vars.len() {
        warnings.push(format!(
            "{} variables specified together. Using {}",
            remote_vars.join(" and "),
            remote_vars[0],
        ));
    }

    ValidationMessages { errors, warnings }
}

#[derive(Debug, Clone)]
pub enum FileStoreProvider {
    Local,
    Filesystem {
        remote_dir: Option<PathBuf>,
    },
    S3 {
        region: String,
        bucket_name: String,
        sub_path: Option<String>,
    },
    GCS {
        bucket_name: String,
        sub_path: Option<String>,
    },
    MINIO {
        bucket_name: String,
        sub_path: Option<String>,
    },
}

#[derive(Clone)]
pub struct Config {
    config_obj: Arc<ConfigObjImpl>,
    injector: Arc<Injector>,
}

/// How an inactive parent's persisted chunks are repartitioned into its children.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepartitionStrategy {
    /// One chunk at a time, each split independently into the children.
    PerChunk,
    /// One job per partition that k-way merges all its chunks in groups and splits the
    /// merged stream into the children at the wal-split limit.
    PerPartition,
    /// Many jobs sliced at schedule time, each merging an inclusive chunk-id range;
    /// spreads across workers by the hash of the range bounds.
    Range,
}

impl FromStr for RepartitionStrategy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "per_chunk" | "perchunk" | "per-chunk" => Ok(RepartitionStrategy::PerChunk),
            "per_partition" | "perpartition" | "per-partition" => {
                Ok(RepartitionStrategy::PerPartition)
            }
            "range" => Ok(RepartitionStrategy::Range),
            _ => Err(format!(
                "unknown repartition strategy '{}' (expected per_chunk, per_partition or range)",
                s
            )),
        }
    }
}

#[automock]
pub trait ConfigObj: DIService {
    fn partition_split_threshold(&self) -> u64;

    fn partition_size_split_threshold_bytes(&self) -> u64;

    fn max_partition_split_threshold(&self) -> u64;

    fn compaction_chunks_total_size_threshold(&self) -> u64;

    fn compaction_chunks_count_threshold(&self) -> u64;

    fn compaction_chunks_in_memory_size_threshold(&self) -> u64;

    fn compaction_chunks_max_lifetime_threshold(&self) -> u64;

    fn compaction_in_memory_chunks_max_lifetime_threshold(&self) -> u64;

    fn compaction_in_memory_chunks_size_limit(&self) -> u64;

    fn compaction_in_memory_chunks_total_size_limit(&self) -> u64;

    fn compaction_in_memory_chunks_count_threshold(&self) -> usize;

    fn compaction_in_memory_chunks_ratio_threshold(&self) -> u64;

    fn compaction_in_memory_chunks_ratio_check_threshold(&self) -> u64;

    fn compaction_in_memory_chunks_schedule_period_secs(&self) -> u64;

    fn wal_split_threshold(&self) -> u64;

    /// Optional in-flight WAL data frame byte size at which an import splits the frame, in
    /// addition to the row count threshold. `None` (env unset or `0`) disables the size check,
    /// leaving the row-count split as the only trigger.
    fn wal_split_size_threshold_bytes(&self) -> Option<u64>;

    /// Maximum number of logical plans built at the same time: `auto` by default, which is
    /// `max(4, 2 x cores)`. `0` disables the limit.
    fn max_concurrent_query_plans(&self) -> usize;

    /// Maximum number of queries waiting for a planning slot. Over that, a query is rejected
    /// instead of queued. `0` disables the limit.
    fn max_queued_query_plans(&self) -> usize;

    /// Nesting a query plan may reach: plan nodes, expression nodes and the roots of subqueries
    /// carried in expressions all count, because the protobuf encoding nests them the same way.
    /// Decoding recurses per level, so this bounds the stack a plan costs to move between nodes.
    fn max_query_plan_depth(&self) -> usize;

    fn select_worker_pool_size(&self) -> usize;

    fn select_worker_idle_timeout(&self) -> u64;

    fn job_runners_count(&self) -> usize;

    fn long_term_job_runners_count(&self) -> usize;

    fn csv_import_job_runners_count(&self) -> usize;

    fn bind_address(&self) -> &Option<String>;

    fn status_bind_address(&self) -> &Option<String>;

    fn http_bind_address(&self) -> &Option<String>;

    fn query_timeout(&self) -> u64;

    fn not_used_timeout(&self) -> u64;

    fn in_memory_not_used_timeout(&self) -> u64;

    fn import_job_timeout(&self) -> u64;

    /// How long a table may take to become ready after it is created.
    fn create_table_timeout(&self) -> Duration {
        Duration::from_secs(self.import_job_timeout() * 2)
    }

    /// Whether `CREATE TABLE ... LOCATION` may read a local filesystem path.
    /// `temp://` import locations are always allowed regardless of this setting.
    fn location_allow_local_fs(&self) -> bool;

    /// Hosts `http(s)://` import locations may point to: `host`, `host:port`, a pattern like
    /// `*.example.com` or a subnet. `*` (the default) allows every host, empty allows none.
    fn location_allow_hosts(&self) -> &Vec<String>;

    /// Whether `http(s)://` import locations are refused non-public IP addresses (also after
    /// DNS resolution) that `location_allow_hosts` does not list as a subnet or IP.
    fn location_deny_private_ips(&self) -> bool;

    /// Memory that operators of one query on one node may reserve. `None` is no limit.
    fn query_memory_limit(&self) -> Option<usize>;

    fn iceberg_config(&self) -> &IcebergConfig;

    fn meta_store_snapshot_interval(&self) -> u64;

    fn meta_store_log_upload_interval(&self) -> u64;

    fn meta_store_log_upload_size_limit(&self) -> u64;

    fn gc_loop_interval(&self) -> u64;

    fn stale_stream_timeout(&self) -> u64;

    fn streaming_lag_timeout_ms(&self) -> u64;

    fn select_workers(&self) -> &Vec<String>;

    fn worker_bind_address(&self) -> &Option<String>;

    fn metastore_bind_address(&self) -> &Option<String>;

    fn metastore_rocksdb_config(&self) -> &RocksStoreConfig;

    fn metastore_remote_address(&self) -> &Option<String>;

    fn cachestore_log_upload_interval(&self) -> u64;

    fn cachestore_log_enabled(&self) -> bool;

    fn cachestore_rocksdb_config(&self) -> &RocksStoreConfig;

    fn cachestore_gc_loop_interval(&self) -> u64;

    fn cachestore_cache_eviction_loop_interval(&self) -> u64;

    fn cachestore_cache_ttl_persist_loop_interval(&self) -> u64;

    fn cachestore_cache_threshold_to_force_eviction(&self) -> u8;

    fn cachestore_cache_max_size(&self) -> u64;

    fn cachestore_cache_max_entry_size(&self) -> usize;

    fn cachestore_cache_compaction_trigger_size(&self) -> u64;

    fn cachestore_cache_max_keys(&self) -> u32;

    fn cachestore_cache_eviction_policy(&self) -> CacheEvictionPolicy;

    fn cachestore_cache_eviction_batch_size(&self) -> usize;

    fn cachestore_cache_eviction_below_threshold(&self) -> u8;

    fn cachestore_cache_persist_batch_size(&self) -> usize;

    fn cachestore_cache_eviction_proactive_size_threshold(&self) -> u32;

    fn cachestore_cache_eviction_proactive_ttl_threshold(&self) -> u32;

    fn cachestore_cache_eviction_size_classes(&self) -> &[u32];

    fn cachestore_cache_ttl_notify_channel(&self) -> usize;

    fn cachestore_cache_ttl_buffer_max_size(&self) -> usize;

    fn cachestore_cache_lfu_log_factor(&self) -> u8;

    fn cachestore_cache_lfu_decay_time(&self) -> u32;

    fn cachestore_queue_results_expire(&self) -> u64;

    /// Pending items one queue (prefix) may hold before `QUEUE ADD` refuses a new one, 0 is no limit
    fn cachestore_queue_max_size(&self) -> u64;

    fn cachestore_metrics_interval(&self) -> u64;

    fn download_concurrency(&self) -> u64;

    fn upload_concurrency(&self) -> u64;

    fn data_dir(&self) -> &PathBuf;

    fn connection_timeout(&self) -> u64;

    fn server_name(&self) -> &String;

    fn max_ingestion_data_frames(&self) -> usize;

    /// Bytes of working memory that concurrent import index builds may use; 0 means unbounded.
    fn import_index_memory_budget(&self) -> usize;

    fn upload_to_remote(&self) -> bool;

    fn enable_topk(&self) -> bool;

    /// When enabled (default), a TableImportCSV job is placed on the worker with the fewest
    /// in-flight CSV imports (load-aware). When disabled, placement is the stateless hash of
    /// (table_id, location), which ignores in-flight load.
    fn load_aware_import_placement_enabled(&self) -> bool;

    /// Time budget for a single batch repartition job. The job yields its runner
    /// slot once the budget is exceeded (after the current chunk); the remainder
    /// is drained by a follow-up job via the cascade. Kept separate from
    /// import_job_timeout, which is the hard stuck-job kill, not a fairness knob.
    fn repartition_chunks_time_budget_secs(&self) -> u64;

    /// When enabled (default), the sorted partial aggregate is pushed below the partition merge
    /// so the merge carries partial aggregate states instead of all raw rows. Kept as a flag for
    /// emergency rollback to the pre-push plan shape.
    fn push_partial_aggregate_below_merge_enabled(&self) -> bool;

    /// When enabled, compaction sizes the partition split by the bytes actually being written
    /// (existing main table plus the pending chunks merged in this pass) instead of the main
    /// table alone, so a partition with large accumulated chunks splits in a single pass. Off
    /// by default; kept as a flag for rollout/rollback.
    fn compaction_split_by_total_file_size_enabled(&self) -> bool;

    /// When enabled, the worker trims in-memory chunks by the dedup-safe pushable predicate
    /// before they cross IPC to the select subprocess (which re-applies the same predicate).
    /// Off by default; when disabled, chunks are sent whole and filtered only in the subprocess.
    fn prefilter_in_memory_chunks_enabled(&self) -> bool;

    /// When enabled, a scan reads each partition's in-memory chunks through one plan node that
    /// merges them at execution, instead of one merge input per chunk. Off by default.
    fn merge_in_memory_chunks_enabled(&self) -> bool;

    /// When enabled (default), a merge group's chunk parquets (PerPartition / Range strategies)
    /// are downloaded concurrently before building the merge inputs, instead of one at a time.
    /// The group is already bounded by repartition_merge_max_input_files and the download
    /// pool by download_concurrency, so no extra budget is needed.
    fn repartition_concurrent_download(&self) -> bool;

    /// Which repartition strategy to use for an inactive parent's persisted chunks.
    /// Defaults to Range.
    fn repartition_strategy(&self) -> RepartitionStrategy;

    /// Cap on the number of chunks merged together in one Merge group / RepartitionRange.
    /// Bounds the concurrent parquet readers, the k-way merge width, the swap size and
    /// (since a range downloads its chunks sequentially) the per-job download time.
    fn repartition_merge_max_input_files(&self) -> usize;

    /// Cap on the total rows merged together in one Merge group / RepartitionRange.
    fn repartition_merge_max_rows(&self) -> u64;

    /// When enabled, the merge repartition path deactivates a table as corrupt if the
    /// active children resolved for an inactive parent overlap. Off by default: the
    /// streaming split never drops rows (the first child is the low catch-all, the last
    /// the high one), and the legacy per-chunk path performed no such metadata check.
    fn repartition_check_overlapping_children(&self) -> bool;
    /// Factor `f` controlling when the worker-side partial hash aggregate trims its output to the
    /// top-k groups. Trimming happens only when the number of local groups exceeds `f * k`, where
    /// `k = limit + offset`. `0` disables the optimization; the default is `2`. Whether the trim
    /// runs decides the shape of both halves of a split plan, so it rides in [`PlanningFlags`]; a
    /// worker uses its own value only when the sender sent no flags.
    fn group_by_limit_factor(&self) -> usize;

    /// When the worker group-by-limit hash trim is active, controls where the worker's hash table
    /// lives: `true` (default) keeps the raw multi-partition input so the aggregate runs per
    /// partition ("under merge"); `false` coalesces the partial aggregate's input to one partition
    /// (one hash table per worker, "over merge").
    ///
    /// Unlike [`ConfigObj::group_by_limit_factor`], this one stays node-local and is not part of
    /// [`PlanningFlags`]: it only moves a partition coalesce below the partial aggregate, leaving
    /// the subtree's schema and the partition count the router sees the same either way.
    fn group_by_limit_per_partition(&self) -> bool;

    /// Push the query's `LIMIT` into the workers for `GROUP BY ... ORDER BY ... LIMIT`. Off makes
    /// every worker emit all of its groups and leaves the cut to the router. Node-local and not in
    /// [`PlanningFlags`]: the worker receives the router's plan, descriptor included.
    fn limit_pushdown(&self) -> bool;

    /// Replace the sort-preserving merge feeding a grouped Linear (hash) aggregate with a plain
    /// partition coalesce (the hash aggregate ignores input order, so the per-row merge is wasted).
    fn coalesce_under_hash_aggregate(&self) -> bool;

    /// Rewrite `UNION ALL` before type coercion (`FlattenUnionRule`, `PruneUnionColumnsRule`).
    /// Off leaves unions to the stock DataFusion rules.
    fn union_planning_rewrites(&self) -> bool;

    /// Router-side merge strategy for distributed value-ordered top-k. Defaults to FullMerge; the
    /// router's value governs the whole query, see [`TopKAggregateStrategy`].
    fn topk_aggregate_strategy(&self) -> TopKAggregateStrategy;

    fn allow_decimal128(&self) -> bool;

    fn enable_remove_orphaned_remote_files(&self) -> bool;

    fn enable_startup_warmup(&self) -> bool;

    fn malloc_trim_every_secs(&self) -> u64;

    fn query_cache_max_capacity_bytes(&self) -> u64;

    fn query_queue_cache_max_capacity(&self) -> u64;

    fn query_cache_time_to_idle_secs(&self) -> Option<u64>;

    fn query_cache_stale_while_revalidate_secs(&self) -> Option<u64>;

    fn metadata_cache_max_capacity_bytes(&self) -> u64;

    fn metadata_cache_time_to_idle_secs(&self) -> u64;

    fn stream_replay_check_interval_secs(&self) -> u64;

    fn check_ws_orphaned_messages_interval_secs(&self) -> u64;

    /// Concurrent websocket connections allowed per authenticated user.
    /// 0 disables the limit.
    fn max_ws_connections_per_user(&self) -> usize;

    fn drop_ws_processing_messages_after_secs(&self) -> u64;

    fn drop_ws_complete_messages_after_secs(&self) -> u64;

    /// Total size of undelivered websocket results kept for reconnecting clients; 0 is unlimited.
    fn ws_complete_messages_max_size(&self) -> usize;

    fn skip_kafka_parsing_errors(&self) -> bool;

    fn dump_dir(&self) -> &Option<PathBuf>;

    fn snapshots_deletion_batch_size(&self) -> u64;

    fn minimum_metastore_snapshots_count(&self) -> u64;

    fn metastore_snapshots_lifetime(&self) -> u64;

    fn minimum_cachestore_snapshots_count(&self) -> u64;

    fn cachestore_snapshots_lifetime(&self) -> u64;

    fn max_disk_space(&self) -> u64;
    fn max_disk_space_per_worker(&self) -> u64;
    /// Whether local copies of remote files are removed when `max_disk_space_per_worker` or the
    /// end of the disk is near. The limit is then for what is on the disk, not for what is stored.
    fn evicts_local_files(&self) -> bool;
    /// Has the data directories of all tenants, which share one limit if local files are evicted.
    /// For programs that embed Cube Store and run a process for each tenant on one node.
    fn shared_data_dir(&self) -> Option<PathBuf>;
    /// The remote storage, if it is a directory.
    fn remote_dir(&self) -> Option<PathBuf>;

    fn disk_space_cache_duration_secs(&self) -> u64;

    fn disk_space_compute_lock_timeout_ms(&self) -> u64;

    fn metastore_batch_rpc(&self) -> bool;

    fn transport_max_message_size(&self) -> usize;
    fn transport_max_frame_size(&self) -> usize;

    fn local_files_cleanup_interval_secs(&self) -> u64;

    fn remote_files_cleanup_interval_secs(&self) -> u64;

    fn local_files_cleanup_size_threshold(&self) -> u64;
    fn local_files_cleanup_delay_secs(&self) -> u64;

    fn remote_files_cleanup_delay_secs(&self) -> u64;

    fn remote_files_cleanup_batch_size(&self) -> u64;

    fn remote_files_cleanup_delete_concurrency(&self) -> usize;

    fn create_table_max_retries(&self) -> u64;

    fn compaction_readiness_chunks_threshold(&self) -> Option<u64>;

    /// Defers partition builds of a not-ready table until its imports finish. Takes effect only
    /// with `compaction_readiness_chunks_threshold` set.
    fn deferred_table_build_enabled(&self) -> bool;

    /// Most chunks one deferred-build compaction reads at once.
    fn deferred_table_build_max_fanin(&self) -> usize;

    /// Most rows one deferred-build compaction rewrites, so it stays within the job timeout.
    fn deferred_table_build_max_rows(&self) -> u64;

    /// Picks the next job from the oldest table instead of in plain job-id order.
    fn job_order_by_table_enabled(&self) -> bool;

    fn max_joined_partitions(&self) -> usize;

    fn max_joined_partitions_message(&self) -> &str;
}

#[derive(Debug, Clone)]
pub struct ConfigObjImpl {
    pub partition_split_threshold: u64,
    pub partition_size_split_threshold_bytes: u64,
    pub max_partition_split_threshold: u64,
    pub compaction_chunks_total_size_threshold: u64,
    pub compaction_chunks_count_threshold: u64,
    pub compaction_chunks_threshold_multiplier: f64,
    pub compaction_chunks_in_memory_size_threshold: u64,
    pub compaction_chunks_max_lifetime_threshold: u64,
    pub compaction_in_memory_chunks_max_lifetime_threshold: u64,
    pub compaction_in_memory_chunks_size_limit: u64,
    pub compaction_in_memory_chunks_total_size_limit: u64,
    pub compaction_in_memory_chunks_count_threshold: usize,
    pub compaction_in_memory_chunks_ratio_threshold: u64,
    pub compaction_in_memory_chunks_ratio_check_threshold: u64,
    pub compaction_in_memory_chunks_schedule_period_secs: u64,
    pub wal_split_threshold: u64,
    pub wal_split_size_threshold_bytes: Option<u64>,
    pub data_dir: PathBuf,
    pub dump_dir: Option<PathBuf>,
    pub store_provider: FileStoreProvider,
    pub max_concurrent_query_plans: usize,
    pub max_queued_query_plans: usize,
    pub max_query_plan_depth: usize,
    pub select_worker_pool_size: usize,
    pub select_worker_idle_timeout: u64,
    pub job_runners_count: usize,
    pub long_term_job_runners_count: usize,
    pub csv_import_job_runners_count: usize,
    pub bind_address: Option<String>,
    pub status_bind_address: Option<String>,
    pub http_bind_address: Option<String>,
    pub query_timeout: u64,
    /// Must be set to 2*query_timeout in prod, only for overrides in tests.
    pub not_used_timeout: u64,
    pub in_memory_not_used_timeout: u64,
    pub import_job_timeout: u64,
    pub meta_store_log_upload_interval: u64,
    pub meta_store_log_upload_size_limit: u64,
    pub meta_store_snapshot_interval: u64,
    pub gc_loop_interval: u64,
    pub stale_stream_timeout: u64,
    pub streaming_lag_timeout_ms: u64,
    pub select_workers: Vec<String>,
    pub worker_bind_address: Option<String>,
    pub metastore_bind_address: Option<String>,
    pub metastore_remote_address: Option<String>,
    pub metastore_rocks_store_config: RocksStoreConfig,
    pub cachestore_log_upload_interval: u64,
    pub cachestore_log_enabled: bool,
    pub cachestore_rocks_store_config: RocksStoreConfig,
    pub cachestore_gc_loop_interval: u64,
    pub cachestore_cache_eviction_loop_interval: u64,
    pub cachestore_cache_ttl_persist_loop_interval: u64,
    pub cachestore_cache_max_size: u64,
    pub cachestore_cache_max_entry_size: usize,
    pub cachestore_cache_compaction_trigger_size: u64,
    pub cachestore_cache_threshold_to_force_eviction: u8,
    pub cachestore_queue_results_expire: u64,
    pub cachestore_queue_max_size: u64,
    pub cachestore_metrics_interval: u64,
    pub cachestore_cache_max_keys: u32,
    pub cachestore_cache_policy: CacheEvictionPolicy,
    pub cachestore_cache_eviction_batch_size: usize,
    pub cachestore_cache_eviction_below_threshold: u8,
    pub cachestore_cache_persist_batch_size: usize,
    pub cachestore_cache_eviction_proactive_size_threshold: u32,
    pub cachestore_cache_eviction_proactive_ttl_threshold: u32,
    pub cachestore_cache_eviction_size_classes: Vec<u32>,
    pub cachestore_cache_ttl_notify_channel: usize,
    pub cachestore_cache_ttl_buffer_max_size: usize,
    pub cachestore_cache_lfu_log_factor: u8,
    pub cachestore_cache_lfu_decay_time: u32,
    pub upload_concurrency: u64,
    pub download_concurrency: u64,
    pub connection_timeout: u64,
    pub server_name: String,
    pub max_ingestion_data_frames: usize,
    pub import_index_memory_budget: usize,
    pub upload_to_remote: bool,
    pub location_allow_local_fs: bool,
    pub location_allow_hosts: Vec<String>,
    pub location_deny_private_ips: bool,
    pub query_memory_limit: Option<usize>,
    pub iceberg: IcebergConfig,
    pub enable_topk: bool,
    pub load_aware_import_placement_enabled: bool,
    pub repartition_chunks_time_budget_secs: u64,
    pub push_partial_aggregate_below_merge_enabled: bool,
    pub compaction_split_by_total_file_size_enabled: bool,
    pub prefilter_in_memory_chunks_enabled: bool,
    pub merge_in_memory_chunks_enabled: bool,
    pub repartition_concurrent_download: bool,
    pub repartition_strategy: RepartitionStrategy,
    pub repartition_merge_max_input_files: usize,
    pub repartition_merge_max_rows: u64,
    pub repartition_check_overlapping_children: bool,
    pub group_by_limit_factor: usize,
    pub group_by_limit_per_partition: bool,
    pub limit_pushdown: bool,
    pub coalesce_under_hash_aggregate: bool,
    pub union_planning_rewrites: bool,
    pub topk_aggregate_strategy: TopKAggregateStrategy,
    pub allow_decimal128: bool,
    pub enable_remove_orphaned_remote_files: bool,
    pub enable_startup_warmup: bool,
    pub malloc_trim_every_secs: u64,
    pub query_cache_max_capacity_bytes: u64,
    pub query_queue_cache_max_capacity: u64,
    pub query_cache_time_to_idle_secs: Option<u64>,
    pub query_cache_stale_while_revalidate_secs: Option<u64>,
    pub metadata_cache_max_capacity_bytes: u64,
    pub metadata_cache_time_to_idle_secs: u64,
    pub stream_replay_check_interval_secs: u64,
    pub check_ws_orphaned_messages_interval_secs: u64,
    pub max_ws_connections_per_user: usize,
    pub drop_ws_processing_messages_after_secs: u64,
    pub drop_ws_complete_messages_after_secs: u64,
    pub ws_complete_messages_max_size: usize,
    pub skip_kafka_parsing_errors: bool,
    pub snapshots_deletion_batch_size: u64,
    pub minimum_metastore_snapshots_count: u64,
    pub metastore_snapshots_lifetime: u64,
    pub minimum_cachestore_snapshots_count: u64,
    pub cachestore_snapshots_lifetime: u64,
    pub max_disk_space: u64,
    pub max_disk_space_per_worker: u64,
    pub local_files_eviction: bool,
    pub shared_data_dir: Option<PathBuf>,
    pub disk_space_cache_duration_secs: u64,
    pub disk_space_compute_lock_timeout_ms: u64,
    pub metastore_batch_rpc: bool,
    pub transport_max_message_size: usize,
    pub transport_max_frame_size: usize,
    pub local_files_cleanup_interval_secs: u64,
    pub remote_files_cleanup_interval_secs: u64,
    pub local_files_cleanup_size_threshold: u64,
    pub local_files_cleanup_delay_secs: u64,
    pub remote_files_cleanup_delay_secs: u64,
    pub remote_files_cleanup_batch_size: u64,
    pub remote_files_cleanup_delete_concurrency: usize,
    pub create_table_max_retries: u64,
    pub compaction_readiness_chunks_threshold: Option<u64>,
    pub deferred_table_build_enabled: bool,
    pub deferred_table_build_max_fanin: usize,
    pub deferred_table_build_max_rows: u64,
    pub job_order_by_table_enabled: bool,
    pub max_joined_partitions: usize,
    pub max_joined_partitions_message: String,
}

crate::di_service!(ConfigObjImpl, [ConfigObj]);
crate::di_service!(MockConfigObj, [ConfigObj]);

impl ConfigObj for ConfigObjImpl {
    fn partition_split_threshold(&self) -> u64 {
        self.partition_split_threshold
    }

    fn partition_size_split_threshold_bytes(&self) -> u64 {
        self.partition_size_split_threshold_bytes
    }

    fn max_partition_split_threshold(&self) -> u64 {
        self.max_partition_split_threshold
    }

    fn compaction_chunks_total_size_threshold(&self) -> u64 {
        (self.compaction_chunks_total_size_threshold as f64
            * self.compaction_chunks_threshold_multiplier)
            .floor() as u64
    }

    fn compaction_chunks_count_threshold(&self) -> u64 {
        (self.compaction_chunks_count_threshold as f64
            * self.compaction_chunks_threshold_multiplier)
            .floor() as u64
    }

    fn compaction_chunks_in_memory_size_threshold(&self) -> u64 {
        self.compaction_chunks_in_memory_size_threshold
    }

    fn compaction_chunks_max_lifetime_threshold(&self) -> u64 {
        self.compaction_chunks_max_lifetime_threshold
    }

    fn compaction_in_memory_chunks_max_lifetime_threshold(&self) -> u64 {
        self.compaction_in_memory_chunks_max_lifetime_threshold
    }

    fn compaction_in_memory_chunks_size_limit(&self) -> u64 {
        self.compaction_in_memory_chunks_size_limit
    }

    fn compaction_in_memory_chunks_total_size_limit(&self) -> u64 {
        self.compaction_in_memory_chunks_total_size_limit
    }

    fn compaction_in_memory_chunks_count_threshold(&self) -> usize {
        self.compaction_in_memory_chunks_count_threshold
    }

    fn compaction_in_memory_chunks_ratio_threshold(&self) -> u64 {
        self.compaction_in_memory_chunks_ratio_threshold
    }

    fn compaction_in_memory_chunks_ratio_check_threshold(&self) -> u64 {
        self.compaction_in_memory_chunks_ratio_check_threshold
    }

    fn compaction_in_memory_chunks_schedule_period_secs(&self) -> u64 {
        self.compaction_in_memory_chunks_schedule_period_secs
    }

    fn wal_split_threshold(&self) -> u64 {
        self.wal_split_threshold
    }

    fn wal_split_size_threshold_bytes(&self) -> Option<u64> {
        self.wal_split_size_threshold_bytes
    }

    fn max_concurrent_query_plans(&self) -> usize {
        self.max_concurrent_query_plans
    }

    fn max_queued_query_plans(&self) -> usize {
        self.max_queued_query_plans
    }

    fn max_query_plan_depth(&self) -> usize {
        self.max_query_plan_depth
    }

    fn select_worker_pool_size(&self) -> usize {
        self.select_worker_pool_size
    }

    fn select_worker_idle_timeout(&self) -> u64 {
        self.select_worker_idle_timeout
    }

    fn job_runners_count(&self) -> usize {
        self.job_runners_count
    }

    fn long_term_job_runners_count(&self) -> usize {
        self.long_term_job_runners_count
    }

    fn csv_import_job_runners_count(&self) -> usize {
        self.csv_import_job_runners_count
    }

    fn bind_address(&self) -> &Option<String> {
        &self.bind_address
    }

    fn status_bind_address(&self) -> &Option<String> {
        &self.status_bind_address
    }

    fn http_bind_address(&self) -> &Option<String> {
        &self.http_bind_address
    }

    fn query_timeout(&self) -> u64 {
        self.query_timeout
    }

    fn not_used_timeout(&self) -> u64 {
        self.not_used_timeout
    }

    fn in_memory_not_used_timeout(&self) -> u64 {
        self.in_memory_not_used_timeout
    }

    fn import_job_timeout(&self) -> u64 {
        self.import_job_timeout
    }

    fn location_allow_local_fs(&self) -> bool {
        self.location_allow_local_fs
    }

    fn location_allow_hosts(&self) -> &Vec<String> {
        &self.location_allow_hosts
    }

    fn location_deny_private_ips(&self) -> bool {
        self.location_deny_private_ips
    }

    fn query_memory_limit(&self) -> Option<usize> {
        self.query_memory_limit
    }

    fn iceberg_config(&self) -> &IcebergConfig {
        &self.iceberg
    }

    fn meta_store_snapshot_interval(&self) -> u64 {
        self.meta_store_snapshot_interval
    }

    fn meta_store_log_upload_interval(&self) -> u64 {
        self.meta_store_log_upload_interval
    }

    fn meta_store_log_upload_size_limit(&self) -> u64 {
        self.meta_store_log_upload_size_limit
    }

    fn gc_loop_interval(&self) -> u64 {
        self.gc_loop_interval
    }

    fn stale_stream_timeout(&self) -> u64 {
        self.stale_stream_timeout
    }

    fn streaming_lag_timeout_ms(&self) -> u64 {
        self.streaming_lag_timeout_ms
    }

    fn select_workers(&self) -> &Vec<String> {
        &self.select_workers
    }

    fn worker_bind_address(&self) -> &Option<String> {
        &self.worker_bind_address
    }

    fn metastore_bind_address(&self) -> &Option<String> {
        &self.metastore_bind_address
    }

    fn metastore_rocksdb_config(&self) -> &RocksStoreConfig {
        &self.metastore_rocks_store_config
    }

    fn metastore_remote_address(&self) -> &Option<String> {
        &self.metastore_remote_address
    }

    fn cachestore_log_upload_interval(&self) -> u64 {
        self.cachestore_log_upload_interval
    }

    fn cachestore_log_enabled(&self) -> bool {
        self.cachestore_log_enabled
    }

    fn cachestore_rocksdb_config(&self) -> &RocksStoreConfig {
        &self.cachestore_rocks_store_config
    }

    fn cachestore_gc_loop_interval(&self) -> u64 {
        self.cachestore_gc_loop_interval
    }

    fn cachestore_cache_eviction_loop_interval(&self) -> u64 {
        self.cachestore_cache_eviction_loop_interval
    }

    fn cachestore_cache_ttl_persist_loop_interval(&self) -> u64 {
        self.cachestore_cache_ttl_persist_loop_interval
    }

    fn cachestore_cache_max_size(&self) -> u64 {
        self.cachestore_cache_max_size
    }

    fn cachestore_cache_max_entry_size(&self) -> usize {
        self.cachestore_cache_max_entry_size
    }

    fn cachestore_cache_compaction_trigger_size(&self) -> u64 {
        self.cachestore_cache_compaction_trigger_size
    }

    fn cachestore_cache_threshold_to_force_eviction(&self) -> u8 {
        self.cachestore_cache_threshold_to_force_eviction
    }

    fn cachestore_cache_max_keys(&self) -> u32 {
        self.cachestore_cache_max_keys
    }

    fn cachestore_cache_eviction_policy(&self) -> CacheEvictionPolicy {
        self.cachestore_cache_policy.clone()
    }

    fn cachestore_cache_eviction_batch_size(&self) -> usize {
        self.cachestore_cache_eviction_batch_size
    }

    fn cachestore_cache_persist_batch_size(&self) -> usize {
        self.cachestore_cache_persist_batch_size
    }

    fn cachestore_cache_eviction_proactive_ttl_threshold(&self) -> u32 {
        self.cachestore_cache_eviction_proactive_ttl_threshold
    }

    fn cachestore_cache_ttl_notify_channel(&self) -> usize {
        self.cachestore_cache_ttl_notify_channel
    }

    fn cachestore_cache_ttl_buffer_max_size(&self) -> usize {
        self.cachestore_cache_ttl_buffer_max_size
    }

    fn cachestore_cache_lfu_log_factor(&self) -> u8 {
        self.cachestore_cache_lfu_log_factor
    }

    fn cachestore_cache_lfu_decay_time(&self) -> u32 {
        self.cachestore_cache_lfu_decay_time
    }

    fn cachestore_queue_results_expire(&self) -> u64 {
        self.cachestore_queue_results_expire
    }

    fn cachestore_queue_max_size(&self) -> u64 {
        self.cachestore_queue_max_size
    }

    fn cachestore_metrics_interval(&self) -> u64 {
        self.cachestore_metrics_interval
    }

    fn download_concurrency(&self) -> u64 {
        self.download_concurrency
    }

    fn upload_concurrency(&self) -> u64 {
        self.upload_concurrency
    }

    fn data_dir(&self) -> &PathBuf {
        &self.data_dir
    }

    fn connection_timeout(&self) -> u64 {
        self.connection_timeout
    }

    fn server_name(&self) -> &String {
        &self.server_name
    }
    fn max_ingestion_data_frames(&self) -> usize {
        self.max_ingestion_data_frames
    }
    fn import_index_memory_budget(&self) -> usize {
        self.import_index_memory_budget
    }
    fn upload_to_remote(&self) -> bool {
        self.upload_to_remote
    }
    fn enable_topk(&self) -> bool {
        self.enable_topk
    }
    fn load_aware_import_placement_enabled(&self) -> bool {
        self.load_aware_import_placement_enabled
    }
    fn repartition_chunks_time_budget_secs(&self) -> u64 {
        self.repartition_chunks_time_budget_secs
    }
    fn push_partial_aggregate_below_merge_enabled(&self) -> bool {
        self.push_partial_aggregate_below_merge_enabled
    }
    fn compaction_split_by_total_file_size_enabled(&self) -> bool {
        self.compaction_split_by_total_file_size_enabled
    }
    fn prefilter_in_memory_chunks_enabled(&self) -> bool {
        self.prefilter_in_memory_chunks_enabled
    }
    fn merge_in_memory_chunks_enabled(&self) -> bool {
        self.merge_in_memory_chunks_enabled
    }
    fn repartition_concurrent_download(&self) -> bool {
        self.repartition_concurrent_download
    }
    fn repartition_strategy(&self) -> RepartitionStrategy {
        self.repartition_strategy
    }
    fn repartition_merge_max_input_files(&self) -> usize {
        self.repartition_merge_max_input_files
    }
    fn repartition_merge_max_rows(&self) -> u64 {
        self.repartition_merge_max_rows
    }
    fn repartition_check_overlapping_children(&self) -> bool {
        self.repartition_check_overlapping_children
    }

    fn group_by_limit_factor(&self) -> usize {
        self.group_by_limit_factor
    }

    fn group_by_limit_per_partition(&self) -> bool {
        self.group_by_limit_per_partition
    }

    fn limit_pushdown(&self) -> bool {
        self.limit_pushdown
    }

    fn coalesce_under_hash_aggregate(&self) -> bool {
        self.coalesce_under_hash_aggregate
    }

    fn union_planning_rewrites(&self) -> bool {
        self.union_planning_rewrites
    }

    fn topk_aggregate_strategy(&self) -> TopKAggregateStrategy {
        self.topk_aggregate_strategy
    }

    fn allow_decimal128(&self) -> bool {
        self.allow_decimal128
    }

    fn enable_remove_orphaned_remote_files(&self) -> bool {
        self.enable_remove_orphaned_remote_files
    }

    fn enable_startup_warmup(&self) -> bool {
        self.enable_startup_warmup
    }
    fn malloc_trim_every_secs(&self) -> u64 {
        self.malloc_trim_every_secs
    }
    fn query_cache_max_capacity_bytes(&self) -> u64 {
        self.query_cache_max_capacity_bytes
    }
    fn query_queue_cache_max_capacity(&self) -> u64 {
        self.query_queue_cache_max_capacity
    }
    fn query_cache_time_to_idle_secs(&self) -> Option<u64> {
        self.query_cache_time_to_idle_secs
    }
    fn query_cache_stale_while_revalidate_secs(&self) -> Option<u64> {
        self.query_cache_stale_while_revalidate_secs
    }

    fn metadata_cache_max_capacity_bytes(&self) -> u64 {
        self.metadata_cache_max_capacity_bytes
    }

    fn metadata_cache_time_to_idle_secs(&self) -> u64 {
        self.metadata_cache_time_to_idle_secs
    }

    fn stream_replay_check_interval_secs(&self) -> u64 {
        self.stream_replay_check_interval_secs
    }

    fn check_ws_orphaned_messages_interval_secs(&self) -> u64 {
        self.check_ws_orphaned_messages_interval_secs
    }

    fn max_ws_connections_per_user(&self) -> usize {
        self.max_ws_connections_per_user
    }

    fn drop_ws_processing_messages_after_secs(&self) -> u64 {
        self.drop_ws_processing_messages_after_secs
    }

    fn drop_ws_complete_messages_after_secs(&self) -> u64 {
        self.drop_ws_complete_messages_after_secs
    }

    fn ws_complete_messages_max_size(&self) -> usize {
        self.ws_complete_messages_max_size
    }

    fn skip_kafka_parsing_errors(&self) -> bool {
        self.skip_kafka_parsing_errors
    }

    fn dump_dir(&self) -> &Option<PathBuf> {
        &self.dump_dir
    }

    fn snapshots_deletion_batch_size(&self) -> u64 {
        self.snapshots_deletion_batch_size
    }

    fn minimum_metastore_snapshots_count(&self) -> u64 {
        self.minimum_metastore_snapshots_count
    }

    fn metastore_snapshots_lifetime(&self) -> u64 {
        self.metastore_snapshots_lifetime
    }

    fn minimum_cachestore_snapshots_count(&self) -> u64 {
        self.minimum_cachestore_snapshots_count
    }

    fn cachestore_snapshots_lifetime(&self) -> u64 {
        self.cachestore_snapshots_lifetime
    }

    fn max_disk_space(&self) -> u64 {
        self.max_disk_space
    }

    fn max_disk_space_per_worker(&self) -> u64 {
        self.max_disk_space_per_worker
    }

    fn evicts_local_files(&self) -> bool {
        let has_remote = || match &self.store_provider {
            FileStoreProvider::Local => false,
            // If the data directory is there too, its files are no copies.
            FileStoreProvider::Filesystem { remote_dir } => remote_dir
                .as_ref()
                .is_some_and(|remote| !resolved(&self.data_dir).starts_with(resolved(remote))),
            FileStoreProvider::S3 { .. }
            | FileStoreProvider::GCS { .. }
            | FileStoreProvider::MINIO { .. } => true,
        };
        self.local_files_eviction && self.upload_to_remote && has_remote()
    }

    fn shared_data_dir(&self) -> Option<PathBuf> {
        self.shared_data_dir.clone()
    }

    fn remote_dir(&self) -> Option<PathBuf> {
        match &self.store_provider {
            FileStoreProvider::Filesystem { remote_dir } => remote_dir.clone(),
            _ => None,
        }
    }

    fn disk_space_cache_duration_secs(&self) -> u64 {
        self.disk_space_cache_duration_secs
    }

    fn disk_space_compute_lock_timeout_ms(&self) -> u64 {
        self.disk_space_compute_lock_timeout_ms
    }

    fn metastore_batch_rpc(&self) -> bool {
        self.metastore_batch_rpc
    }

    fn transport_max_message_size(&self) -> usize {
        self.transport_max_message_size
    }

    fn transport_max_frame_size(&self) -> usize {
        self.transport_max_frame_size
    }

    fn local_files_cleanup_interval_secs(&self) -> u64 {
        self.local_files_cleanup_interval_secs
    }

    fn remote_files_cleanup_interval_secs(&self) -> u64 {
        self.remote_files_cleanup_interval_secs
    }

    fn local_files_cleanup_size_threshold(&self) -> u64 {
        self.local_files_cleanup_size_threshold
    }

    fn local_files_cleanup_delay_secs(&self) -> u64 {
        self.local_files_cleanup_delay_secs
    }

    fn remote_files_cleanup_delay_secs(&self) -> u64 {
        self.remote_files_cleanup_delay_secs
    }

    fn remote_files_cleanup_batch_size(&self) -> u64 {
        self.remote_files_cleanup_batch_size
    }

    fn remote_files_cleanup_delete_concurrency(&self) -> usize {
        self.remote_files_cleanup_delete_concurrency
    }

    fn create_table_max_retries(&self) -> u64 {
        self.create_table_max_retries
    }

    fn compaction_readiness_chunks_threshold(&self) -> Option<u64> {
        self.compaction_readiness_chunks_threshold
    }

    fn deferred_table_build_enabled(&self) -> bool {
        self.deferred_table_build_enabled
    }

    fn deferred_table_build_max_fanin(&self) -> usize {
        self.deferred_table_build_max_fanin
    }

    fn deferred_table_build_max_rows(&self) -> u64 {
        self.deferred_table_build_max_rows
    }

    fn job_order_by_table_enabled(&self) -> bool {
        self.job_order_by_table_enabled
    }

    fn max_joined_partitions(&self) -> usize {
        self.max_joined_partitions
    }

    fn max_joined_partitions_message(&self) -> &str {
        &self.max_joined_partitions_message
    }

    fn cachestore_cache_eviction_below_threshold(&self) -> u8 {
        self.cachestore_cache_eviction_below_threshold
    }

    fn cachestore_cache_eviction_proactive_size_threshold(&self) -> u32 {
        self.cachestore_cache_eviction_proactive_size_threshold
    }

    fn cachestore_cache_eviction_size_classes(&self) -> &[u32] {
        &self.cachestore_cache_eviction_size_classes
    }
}

lazy_static! {
    pub static ref TEST_LOGGING_INITIALIZED: tokio::sync::RwLock<bool> =
        tokio::sync::RwLock::new(false);
}

pub async fn init_test_logger() {
    if !*TEST_LOGGING_INITIALIZED.read().await {
        let mut initialized = TEST_LOGGING_INITIALIZED.write().await;
        if !*initialized {
            SimpleLogger::new()
                .with_level(Level::Error.to_level_filter())
                .with_module_level("cubestore", Level::Trace.to_level_filter())
                .init()
                .unwrap();
        }
        *initialized = true;
    }
}

/// Router-side merge strategy for distributed value-ordered top-k (`SELECT ... GROUP BY x ORDER BY
/// agg(...) LIMIT k`). Selected by `CUBESTORE_TOPK_STRATEGY`.
///
/// Both halves of a split plan must be planned from the same value, or the router combines a worker
/// stream whose ordering it does not have and returns wrong rows instead of failing. So it rides in
/// [`PlanningFlags`], and a worker uses its own value only when the sender sent no flags.
///
/// The wire names are the env names and must survive a variant rename. No catch-all variant: an
/// unknown strategy fails the message deserialize, which the receiver logs and the sender sees as a
/// dropped connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopKAggregateStrategy {
    /// Original streaming NRA merge with per-row state.
    #[serde(rename = "streaming")]
    Streaming,
    /// Same streaming NRA merge (keeps early termination, bounded router memory), but vectorized.
    #[serde(rename = "vectorized_streaming")]
    VectorizedStreaming,
    /// ClickHouse-style full re-aggregation on the router + fetch-limited sort (default). Drops
    /// early termination, so the router materializes every distinct group.
    #[serde(rename = "full_merge")]
    FullMerge,
}

/// Parses [`TopKAggregateStrategy`] from an env var. Lenient: an unset or unrecognized value falls
/// back to the default (`FullMerge`) with a warning rather than panicking -- a malformed perf toggle
/// must never take a node down.
fn env_topk_strategy(name: &str) -> TopKAggregateStrategy {
    match env::var(name) {
        Err(_) => TopKAggregateStrategy::FullMerge,
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "streaming" | "v1" => TopKAggregateStrategy::Streaming,
            "vectorized" | "vectorized_streaming" | "v2" => {
                TopKAggregateStrategy::VectorizedStreaming
            }
            "" | "default" | "full_merge" | "full-merge" | "fullmerge" => {
                TopKAggregateStrategy::FullMerge
            }
            other => {
                log::warn!(
                    "unknown {} value '{}', using default (full_merge)",
                    name,
                    other
                );
                TopKAggregateStrategy::FullMerge
            }
        },
    }
}

/// The oversubscription is deliberate: planning also waits on the metastore, and undershooting
/// costs throughput several times over while overshooting only costs memory.
fn auto_max_concurrent_query_plans() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|c| c.get())
        .unwrap_or(4);
    std::cmp::max(4, 2 * cores)
}

/// `auto` (the default) sizes the limit by the cores available to the process, an explicit number
/// overrides it and `0` turns the throttling off.
fn max_concurrent_query_plans_from_env() -> usize {
    const NAME: &str = "CUBESTORE_MAX_CONCURRENT_QUERY_PLANS";
    let value = match env::var(NAME) {
        Ok(value) => value,
        Err(_) => return auto_max_concurrent_query_plans(),
    };
    let value = value.trim();
    if value.eq_ignore_ascii_case("auto") {
        return auto_max_concurrent_query_plans();
    }
    value.parse().unwrap_or_else(|e: std::num::ParseIntError| {
        log::warn!(
            "Ignoring environment variable '{}' with '{}' value: {}; using auto",
            NAME,
            value,
            e
        );
        auto_max_concurrent_query_plans()
    })
}

/// Chosen against the smaller of the two stacks a plan is decoded on, the select worker's
/// (`CUBESTORE_SELECT_WORKER_STACK_SIZE`), with room to spare. Raising one without the other
/// trades a reportable error for the stack overflow the budget exists to prevent.
pub const DEFAULT_MAX_QUERY_PLAN_DEPTH: usize = 150;

fn env_bool(name: &str, default: bool) -> bool {
    env::var(name)
        .ok()
        .map(|x| match x.as_str() {
            "0" | "false" => false,
            "1" | "true" => true,
            _ => panic!("expected '0'/'1'/true/false for '{}', found '{}'", name, &x),
        })
        .unwrap_or(default)
}

/// Recognizes the usual boolean spellings in either case; `None` for anything else, including an
/// empty value.
fn parse_flag(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// Lenient boolean env read for toggles: falls back to `default` with a warning on a value
/// [`parse_flag`] does not recognize. Unlike [`env_bool`] it never panics -- a malformed value on a
/// performance flag must not take a node down on startup, and for a flag that is on by default the
/// value an operator writes to turn it off is the one path that must work.
fn env_flag(name: &str, default: bool) -> bool {
    match env::var(name) {
        Err(_) => default,
        Ok(v) => parse_flag(&v).unwrap_or_else(|| {
            log::warn!(
                "Ignoring {} value '{}', using default ({})",
                name,
                v,
                default
            );
            default
        }),
    }
}

/// Whether nodes send select plans' bytes as one byte string. Cube Store versions without this
/// flag can't read that, so it stays off until every node of a cluster can.
pub fn slim_select_plans() -> bool {
    static SLIM_SELECT_PLANS: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| env_strict_flag("CUBESTORE_SLIM_SELECT_PLANS", false));
    *SLIM_SELECT_PLANS
}

/// Whether select plans carry tables without their import locations, which queries never read.
pub fn select_plans_without_import_locations() -> bool {
    static WITHOUT_IMPORT_LOCATIONS: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
        env_strict_flag("CUBESTORE_SELECT_PLANS_WITHOUT_IMPORT_LOCATIONS", true)
    });
    *WITHOUT_IMPORT_LOCATIONS
}

/// A boolean env read that panics on a value [`parse_flag`] does not recognize, for switches where
/// falling back to the default could send nodes data they can't read.
fn env_strict_flag(name: &str, default: bool) -> bool {
    match env::var(name) {
        Err(_) => default,
        Ok(v) => parse_flag(&v)
            .unwrap_or_else(|| panic!("expected a boolean for '{}', found '{}'", name, v)),
    }
}

pub fn env_parse<T>(name: &str, default: T) -> T
where
    T: FromStr,
    T::Err: Display,
{
    env_optparse(name).unwrap_or(default)
}

/// Lenient read for a budget that has to be at least one. `0` reads as "no limit" to most
/// operators but would be the tightest possible setting, so it is rejected like a malformed
/// value: warn and keep the default rather than enforce something nobody asked for.
pub fn env_parse_positive_lenient(name: &str, default: usize) -> usize {
    match env_parse_lenient(name, default) {
        0 => {
            log::warn!(
                "Ignoring environment variable '{}' with '0' value: it must be at least 1; \
                 using default {}",
                name,
                default
            );
            default
        }
        value => value,
    }
}

/// Lenient numeric env read for opt-in performance toggles: an unparseable value logs a warning and
/// falls back to the default instead of panicking, so a typo can't take a node down on startup.
/// Surrounding whitespace is ignored, which a value coming from YAML easily carries.
pub fn env_parse_lenient<T>(name: &str, default: T) -> T
where
    T: FromStr,
    T::Err: Display,
{
    match env::var(name) {
        Ok(v) => match v.trim().parse::<T>() {
            Ok(n) => n,
            Err(e) => {
                log::warn!(
                    "Ignoring environment variable '{}' with '{}' value: {}; using default",
                    name,
                    v,
                    e
                );
                default
            }
        },
        Err(_) => default,
    }
}

pub fn env_parse_duration<T>(name: &str, default: T, max: Option<T>, min: Option<T>) -> T
where
    T: FromStr + PartialOrd + Display,
    T::Err: Display,
{
    let v = match env::var(name).ok() {
        None => {
            return default;
        }
        Some(v) => v,
    };

    let n = match v.parse::<T>() {
        Ok(n) => n,
        Err(e) => panic!(
            "could not parse environment variable '{}' with '{}' value: {}",
            name, v, e
        ),
    };

    if let Some(max) = max {
        if n > max {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: greater then max size {}",
                name, v,
                max
            )
        }
    };

    if let Some(min) = min {
        if n < min {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: lower then min size {}",
                name, v,
                min
            )
        }
    };

    n
}

/// Like [env_parse_lenient] for human-readable byte sizes such as `512M`.
pub fn env_parse_size_lenient(name: &str, default: usize) -> usize {
    match env::var(name) {
        Ok(v) => match parse_size::parse_size(v.trim()) {
            Ok(n) => n as usize,
            Err(e) => {
                log::warn!(
                    "Ignoring environment variable '{}' with '{}' value: {}; using default",
                    name,
                    v,
                    e
                );
                default
            }
        },
        Err(_) => default,
    }
}

pub fn env_parse_size(name: &str, default: usize, max: Option<usize>, min: Option<usize>) -> usize {
    let v = match env::var(name).ok() {
        None => {
            if cfg!(debug_assertions) {
                // It's needed to check that default values are correct
                default.to_string()
            } else {
                return default;
            }
        }
        Some(v) => v,
    };

    let n = match parse_size::parse_size(&v) {
        Ok(n) => n as usize,
        Err(e) => panic!(
            "could not parse environment variable '{}' with '{}' value: {}",
            name, v, e
        ),
    };

    if let Some(max) = max {
        if n > max {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: greater then max size {}",
                name, v,
                humansize::format_size(max, humansize::DECIMAL)
            )
        }
    };

    if let Some(min) = min {
        if n < min {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: lower then min size {}",
                name, v,
                humansize::format_size(min, humansize::DECIMAL)
            )
        }
    };

    n
}

/// Parses a human-readable byte size env var into `Some(bytes)`. Returns `None` when the var is
/// unset or set to `0`, which callers treat as "disabled".
pub fn env_parse_optional_size(
    name: &str,
    max: Option<usize>,
    min: Option<usize>,
) -> Option<usize> {
    let v = env::var(name).ok()?;

    let n = match parse_size::parse_size(&v) {
        Ok(n) => n as usize,
        Err(e) => panic!(
            "could not parse environment variable '{}' with '{}' value: {}",
            name, v, e
        ),
    };

    if n == 0 {
        return None;
    }

    if let Some(max) = max {
        if n > max {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: greater then max size {}",
                name, v,
                humansize::format_size(max, humansize::DECIMAL)
            )
        }
    };

    if let Some(min) = min {
        if n < min {
            panic!(
                "wrong configuration for environment variable '{}' with '{}' value: lower then min size {}",
                name, v,
                humansize::format_size(min, humansize::DECIMAL)
            )
        }
    };

    Some(n)
}

/// Blank items are skipped, so an empty value is an empty list.
fn parse_list<T>(
    v: &str,
    parse_item: impl Fn(&str) -> Result<T, String>,
) -> Result<Vec<T>, String> {
    v.split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(parse_item)
        .collect()
}

pub fn env_parse_list<T>(
    name: &str,
    default: Vec<T>,
    parse_item: impl Fn(&str) -> Result<T, String>,
) -> Vec<T> {
    match env::var(name).ok() {
        None => default,
        Some(v) => parse_list(&v, parse_item).unwrap_or_else(|e| {
            panic!(
                "could not parse environment variable '{}' with '{}' value: {}",
                name, v, e
            )
        }),
    }
}

/// Human-readable byte size, e.g. `256KiB`.
fn parse_size_value<T: TryFrom<u64>>(v: &str) -> Result<T, String> {
    let n = parse_size::parse_size(v).map_err(|e| e.to_string())?;

    T::try_from(n).map_err(|_| format!("'{}' is too large", v))
}

pub const CACHESTORE_CACHE_EVICTION_MAX_SIZE_CLASSES: usize = 4;

/// Strictly increasing size class boundaries (`1KiB,256KiB`). An empty value disables classes.
pub fn env_parse_size_classes(name: &str, default: Vec<u32>) -> Vec<u32> {
    let classes = env_parse_list(name, default, parse_size_value::<u32>);
    check_size_classes(name, &classes);

    classes
}

fn check_size_classes(name: &str, classes: &[u32]) {
    if classes.windows(2).any(|pair| pair[0] >= pair[1]) {
        panic!(
            "wrong configuration for environment variable '{}' with {:?} value: sizes must be strictly increasing",
            name, classes
        )
    }

    // N boundaries split keys into N + 1 classes
    if classes.len() + 1 > CACHESTORE_CACHE_EVICTION_MAX_SIZE_CLASSES {
        panic!(
            "wrong configuration for environment variable '{}' with {:?} value: at most {} size classes ({} boundaries) are allowed",
            name,
            classes,
            CACHESTORE_CACHE_EVICTION_MAX_SIZE_CLASSES,
            CACHESTORE_CACHE_EVICTION_MAX_SIZE_CLASSES - 1
        )
    }
}

fn env_optparse<T>(name: &str) -> Option<T>
where
    T: FromStr,
    T::Err: Display,
{
    env::var(name).ok().map(|x| match x.parse::<T>() {
        Ok(v) => v,
        Err(e) => panic!(
            "could not parse environment variable '{}' with '{}' value: {}",
            name, x, e
        ),
    })
}

// Unlike env_optparse, an unparseable value is not fatal: it logs a warning and falls
// back to range, so a typo in the strategy env never takes the process down.
fn env_repartition_strategy() -> RepartitionStrategy {
    match env::var("CUBESTORE_REPARTITION_STRATEGY") {
        Ok(v) => match v.parse::<RepartitionStrategy>() {
            Ok(s) => s,
            Err(e) => {
                log::warn!(
                    "Ignoring CUBESTORE_REPARTITION_STRATEGY: {}; using range",
                    e
                );
                RepartitionStrategy::Range
            }
        },
        Err(_) => RepartitionStrategy::Range,
    }
}

impl Config {
    fn calculate_cache_compaction_trigger_size(cache_max_size: usize) -> usize {
        let trigger_size = match cache_max_size >> 20 {
            d if d < 32 => 640 << 20,
            d if d < 64 => 1280 << 20,
            d if d < 512 => cache_max_size * 5,
            d if d < 1024 => cache_max_size * 4,
            d if d < 4096 => cache_max_size * 3,
            _ => cache_max_size * 2,
        };

        std::cmp::max(trigger_size, 512 << 20)
    }

    pub fn default() -> Config {
        // Read now so a malformed value stops the node at startup, not on its first select.
        slim_select_plans();
        select_plans_without_import_locations();
        let query_timeout = env_parse("CUBESTORE_QUERY_TIMEOUT", 120);
        let select_worker_pool_size = env_parse("CUBESTORE_SELECT_WORKERS", 4);
        let job_runners_count = env_parse("CUBESTORE_JOB_RUNNERS", 4);
        // One is left for selects.
        let max_iceberg_select_workers = match cfg!(target_os = "windows") {
            true => 0,
            false => usize::saturating_sub(select_worker_pool_size, 1),
        };
        let iceberg_select_workers = env_parse(
            "CUBESTORE_ICEBERG_SELECT_WORKERS",
            // Selects can still run next to each other.
            select_worker_pool_size / 2,
        );
        let query_cache_stale_while_revalidate_secs: u64 =
            env_parse("CUBESTORE_QUERY_CACHE_STALE_WHILE_REVALIDATE", 0);
        let query_cache_time_to_idle_secs = env_parse(
            "CUBESTORE_QUERY_CACHE_TIME_TO_IDLE",
            // 1 hour
            60 * 60,
        );

        let cachestore_cache_max_size = env_parse_size(
            "CUBESTORE_CACHE_MAX_SIZE",
            4096 << 20,
            // 16384 mb
            Some(16_384 << 20),
            // 32 mb
            Some(32 << 20),
        );

        let transport_max_message_size = env_parse_size(
            "CUBESTORE_TRANSPORT_MAX_MESSAGE_SIZE",
            64 << 20,
            Some(256 << 20),
            Some(16 << 20),
        );

        let cachestore_cache_max_entry_size = env_parse_size(
            "CUBESTORE_CACHE_MAX_ENTRY_SIZE",
            (64 << 20) - (1024 << 10),
            Some(transport_max_message_size - (1024 << 10)),
            None,
        );

        let cachestore_cache_compaction_trigger_size = env_parse_size(
            "CUBESTORE_CACHE_COMPACTION_TRIGGER_SIZE",
            Self::calculate_cache_compaction_trigger_size(cachestore_cache_max_size),
            None,
            // 256 mb
            Some(256 << 20),
        ) as u64;

        let result = Config {
            injector: Injector::new(),
            config_obj: Arc::new(ConfigObjImpl {
                data_dir: env::var("CUBESTORE_DATA_DIR")
                    .ok()
                    .map(|v| PathBuf::from(v))
                    .unwrap_or(env::current_dir().unwrap().join(".cubestore").join("data")),
                dump_dir: env::var("CUBESTORE_DUMP_DIR")
                    .ok()
                    .map(|v| PathBuf::from(v)),
                partition_split_threshold: env_parse(
                    "CUBESTORE_PARTITION_SPLIT_THRESHOLD",
                    1048576 * 2,
                ),
                partition_size_split_threshold_bytes: env_parse_size(
                    "CUBESTORE_PARTITION_SIZE_SPLIT_THRESHOLD",
                    100 * 1024 * 1024,
                    None,
                    Some(32 << 20),
                ) as u64,
                max_partition_split_threshold: env_parse(
                    "CUBESTORE_PARTITION_MAX_SPLIT_THRESHOLD",
                    1048576 * 8,
                ),
                compaction_chunks_count_threshold: env_parse("CUBESTORE_CHUNKS_COUNT_THRESHOLD", 4),
                compaction_chunks_threshold_multiplier: env_parse(
                    "CUBESTORE_COMPACTION_CHUNKS_THRESHOLD_MULTIPLIER",
                    1.0_f64,
                ),
                compaction_chunks_in_memory_size_threshold: env_parse_size(
                    "CUBESTORE_COMPACTION_CHUNKS_IN_MEMORY_SIZE_THRESHOLD",
                    1 * 1024 * 1024 * 1024,
                    None,
                    Some(1 * 1024 * 1024 * 1024),
                ) as u64,
                compaction_chunks_total_size_threshold: env_parse(
                    "CUBESTORE_CHUNKS_TOTAL_SIZE_THRESHOLD",
                    1048576 * 2,
                ),
                compaction_chunks_max_lifetime_threshold: env_parse(
                    "CUBESTORE_CHUNKS_MAX_LIFETIME_THRESHOLD",
                    600,
                ),
                compaction_in_memory_chunks_max_lifetime_threshold: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_MAX_LIFETIME_THRESHOLD",
                    60,
                ),
                compaction_in_memory_chunks_size_limit: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_SIZE_LIMIT",
                    262_144 / 4,
                ),
                compaction_in_memory_chunks_total_size_limit: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_TOTAL_SIZE_LIMIT",
                    262_144,
                ),
                compaction_in_memory_chunks_count_threshold: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_COUNT_THRESHOLD",
                    10,
                ),
                compaction_in_memory_chunks_ratio_threshold: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_RATIO_THRESHOLD",
                    3,
                ),
                compaction_in_memory_chunks_ratio_check_threshold: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_RATIO_CHECK_THRESHOLD",
                    1000,
                ),
                compaction_in_memory_chunks_schedule_period_secs: env_parse(
                    "CUBESTORE_IN_MEMORY_CHUNKS_SCHEDULE_PERIOD_SECS",
                    5,
                ),
                store_provider: {
                    if let Ok(bucket_name) = env::var("CUBESTORE_S3_BUCKET") {
                        FileStoreProvider::S3 {
                            bucket_name,
                            region: env::var("CUBESTORE_S3_REGION").expect(
                                "CUBESTORE_S3_REGION required when CUBESTORE_S3_BUCKET is set",
                            ),
                            sub_path: env::var("CUBESTORE_S3_SUB_PATH").ok(),
                        }
                    } else if let Ok(bucket_name) = env::var("CUBESTORE_MINIO_BUCKET") {
                        FileStoreProvider::MINIO {
                            bucket_name,
                            sub_path: env::var("CUBESTORE_MINIO_SUB_PATH").ok(),
                        }
                    } else if let Ok(bucket_name) = env::var("CUBESTORE_GCS_BUCKET") {
                        FileStoreProvider::GCS {
                            bucket_name,
                            sub_path: env::var("CUBESTORE_GCS_SUB_PATH").ok(),
                        }
                    } else if let Ok(remote_dir) = env::var("CUBESTORE_REMOTE_DIR") {
                        FileStoreProvider::Filesystem {
                            remote_dir: Some(PathBuf::from(remote_dir)),
                        }
                    } else {
                        FileStoreProvider::Filesystem { remote_dir: None }
                    }
                },
                max_concurrent_query_plans: max_concurrent_query_plans_from_env(),
                max_query_plan_depth: env_parse_positive_lenient(
                    "CUBESTORE_MAX_QUERY_PLAN_DEPTH",
                    DEFAULT_MAX_QUERY_PLAN_DEPTH,
                ),
                max_queued_query_plans: env_parse_lenient("CUBESTORE_MAX_QUEUED_QUERY_PLANS", 5000),
                select_worker_pool_size,
                select_worker_idle_timeout: env_parse_duration(
                    "CUBESTORE_SELECT_WORKERS_IDLE_TIMEOUT",
                    10 * 60,
                    Some(2 * 60 * 60),
                    None,
                ),
                bind_address: Some(
                    env::var("CUBESTORE_BIND_ADDR")
                        .ok()
                        .unwrap_or(format!("0.0.0.0:{}", env_parse("CUBESTORE_PORT", 3306))),
                ),
                status_bind_address: Some(env::var("CUBESTORE_STATUS_BIND_ADDR").ok().unwrap_or(
                    format!("0.0.0.0:{}", env_parse("CUBESTORE_STATUS_PORT", 3031)),
                )),
                http_bind_address: Some(env::var("CUBESTORE_HTTP_BIND_ADDR").ok().unwrap_or(
                    format!("0.0.0.0:{}", env_parse("CUBESTORE_HTTP_PORT", 3030)),
                )),
                query_timeout,
                not_used_timeout: 2 * query_timeout,
                in_memory_not_used_timeout: 30,
                import_job_timeout: env_parse("CUBESTORE_IMPORT_JOB_TIMEOUT", 600),
                meta_store_log_upload_interval: 30,
                meta_store_log_upload_size_limit: env_parse_size(
                    "CUBESTORE_METASTORE_UPLOAD_LOG_SIZE_LIMIT",
                    100 * 1024 * 1024,
                    Some(1024 * 1024 * 1024),
                    Some(1 * 1024 * 1024),
                ) as u64,
                meta_store_snapshot_interval: 300,
                gc_loop_interval: 60,
                stale_stream_timeout: env_parse("CUBESTORE_STALE_STREAM_TIMEOUT", 600),
                streaming_lag_timeout_ms: env_parse("CUBESTORE_STREAMING_LAG_TIMEOUT_MS", 5000),
                select_workers: env::var("CUBESTORE_WORKERS")
                    .ok()
                    .map(|v| v.split(",").map(|s| s.to_string()).collect())
                    .unwrap_or(Vec::new()),
                worker_bind_address: env::var("CUBESTORE_WORKER_BIND_ADDR").ok().or_else(|| {
                    env_optparse::<u16>("CUBESTORE_WORKER_PORT").map(|v| format!("0.0.0.0:{}", v))
                }),
                metastore_bind_address: env::var("CUBESTORE_META_BIND_ADDR").ok().or_else(|| {
                    env_optparse::<u16>("CUBESTORE_META_PORT").map(|v| format!("0.0.0.0:{}", v))
                }),
                metastore_remote_address: env::var("CUBESTORE_META_ADDR").ok(),
                metastore_rocks_store_config: RocksStoreConfig::metastore_default(),
                cachestore_log_upload_interval: env_parse_duration(
                    "CACHESTORE_LOG_UPLOAD_INTERVAL",
                    30,
                    Some(60),
                    Some(15),
                ),
                cachestore_log_enabled: env_bool("CUBESTORE_CACHESTORE_LOG_ENABLED", false),
                cachestore_rocks_store_config: RocksStoreConfig::cachestore_default(),
                cachestore_gc_loop_interval: env_parse_duration(
                    "CUBESTORE_CACHESTORE_GC_LOOP",
                    15,
                    // 1 minute
                    Some(60 * 1),
                    Some(1),
                ),
                cachestore_cache_eviction_loop_interval: env_parse_duration(
                    "CUBESTORE_CACHE_EVICTION_LOOP",
                    60,
                    // 2 h
                    Some(2 * 60 * 60),
                    // 0 to disable
                    Some(1),
                ),
                cachestore_cache_ttl_persist_loop_interval: env_parse_duration(
                    "CUBESTORE_CACHE_TTL_PERSIST_LOOP",
                    15,
                    // 5m
                    Some(5 * 60),
                    // 0 to disable
                    Some(0),
                ),
                cachestore_cache_max_size: cachestore_cache_max_size as u64,
                cachestore_cache_max_entry_size,
                cachestore_cache_compaction_trigger_size,
                cachestore_cache_threshold_to_force_eviction: 25,
                cachestore_queue_results_expire: env_parse_duration(
                    "CUBESTORE_QUEUE_RESULTS_EXPIRE",
                    60,
                    // 5 minutes = TTL of QueueResult
                    Some(60 * 5),
                    Some(1),
                ),
                cachestore_queue_max_size: env_parse("CUBESTORE_QUEUE_MAX_SIZE", 0),
                cachestore_metrics_interval: env_parse_duration(
                    "CUBESTORE_CACHESTORE_METRICS_LOOP",
                    15,
                    Some(60 * 10),
                    Some(0),
                ),
                cachestore_cache_max_keys: env_parse("CUBESTORE_CACHE_MAX_KEYS", 100_000),
                cachestore_cache_policy: env_parse(
                    "CUBESTORE_CACHE_POLICY",
                    CacheEvictionPolicy::AllKeysLru,
                ),
                cachestore_cache_eviction_batch_size: env_parse(
                    "CUBESTORE_CACHE_EVICTION_BATCH_SIZE",
                    150,
                ),
                cachestore_cache_eviction_below_threshold: 15,
                cachestore_cache_persist_batch_size: env_parse(
                    "CUBESTORE_CACHE_PERSIST_BATCH_SIZE",
                    150,
                ),
                cachestore_cache_eviction_proactive_size_threshold: env_parse_duration(
                    "CUBESTORE_CACHE_EVICTION_PROACTIVE_SIZE_THRESHOLD",
                    // 256 kb
                    256 << 10,
                    Some(cachestore_cache_max_entry_size as u32),
                    // It's not allowed to be less than 128 kb, because it can proactively evict refresh keys
                    Some(128 << 10),
                ),
                cachestore_cache_eviction_proactive_ttl_threshold: env_parse_duration(
                    "CUBESTORE_CACHE_EVICTION_PROACTIVE_TTL_THRESHOLD",
                    5,
                    Some(5 * 60),
                    Some(0),
                ),
                cachestore_cache_eviction_size_classes: env_parse_size_classes(
                    "CUBESTORE_CACHE_EVICTION_SIZE_CLASSES",
                    // Protects state (touch marks, refresh keys, locks), results keep plain LRU/LFU
                    vec![1 << 10],
                ),
                cachestore_cache_ttl_notify_channel: env_parse(
                    "CUBESTORE_CACHE_TTL_NOTIFY_CHANNEL",
                    4_096,
                ),
                cachestore_cache_ttl_buffer_max_size: env_parse(
                    "CUBESTORE_CACHE_TTL_BUFFER_MAX_SIZE",
                    16_384,
                ),
                cachestore_cache_lfu_log_factor: env_parse("CUBESTORE_CACHE_LFU_LOG_FACTOR", 10),
                cachestore_cache_lfu_decay_time: env_parse("CUBESTORE_CACHE_LFU_DECAY_TIME", 60),
                upload_concurrency: env_parse("CUBESTORE_MAX_ACTIVE_UPLOADS", 4),
                download_concurrency: env_parse("CUBESTORE_MAX_ACTIVE_DOWNLOADS", 8),
                max_ingestion_data_frames: env_parse("CUBESTORE_MAX_DATA_FRAMES", 4),
                import_index_memory_budget: env_parse_size_lenient(
                    "CUBESTORE_IMPORT_INDEX_MEMORY_BUDGET",
                    0,
                ),
                wal_split_threshold: env_parse("CUBESTORE_WAL_SPLIT_THRESHOLD", 1048576 / 2),
                wal_split_size_threshold_bytes: env_parse_optional_size(
                    "CUBESTORE_WAL_SPLIT_SIZE_THRESHOLD",
                    None,
                    None,
                )
                .map(|v| v as u64),
                job_runners_count,
                long_term_job_runners_count: env_parse("CUBESTORE_LONG_TERM_JOB_RUNNERS", 32),
                csv_import_job_runners_count: env_parse("CUBESTORE_CSV_IMPORT_JOB_RUNNERS", 1),
                connection_timeout: 60,
                server_name: env::var("CUBESTORE_SERVER_NAME")
                    .ok()
                    .unwrap_or("localhost".to_string()),
                upload_to_remote: !env::var("CUBESTORE_NO_UPLOAD").ok().is_some(),
                location_allow_local_fs: env_bool("CUBESTORE_LOCATION_ALLOW_LOCAL_FS", false),
                location_allow_hosts: env_parse_list(
                    "CUBESTORE_LOCATION_ALLOW_HOSTS",
                    vec!["*".to_string()],
                    |h| LocationHostFilter::validate_entry(h).map_err(|e| e.message),
                ),
                location_deny_private_ips: env_bool("CUBESTORE_LOCATION_DENY_PRIVATE_IPS", false),
                query_memory_limit: env_parse_optional_size(
                    "CUBESTORE_QUERY_MEMORY_LIMIT",
                    None,
                    None,
                ),
                iceberg: IcebergConfig {
                    memory_limit: env_parse_optional_size(
                        "CUBESTORE_ICEBERG_MEMORY_LIMIT",
                        None,
                        None,
                    )
                    .unwrap_or_else(IcebergConfig::default_memory_limit),
                    spill_dir: env::var("CUBESTORE_ICEBERG_SPILL_DIR").ok().map(PathBuf::from),
                    max_spill_size: env_parse_size(
                        "CUBESTORE_ICEBERG_MAX_SPILL_SIZE",
                        100 << 30,
                        None,
                        None,
                    ),
                    select_workers: iceberg_select_workers.min(max_iceberg_select_workers),
                    write_jobs: env_parse("CUBESTORE_ICEBERG_WRITE_JOBS", 2)
                        .clamp(1, usize::saturating_sub(job_runners_count, 1).max(1)),
                    nice: env_parse("CUBESTORE_ICEBERG_NICE", 10),
                    target_partitions: env_parse_positive_lenient(
                        "CUBESTORE_ICEBERG_TARGET_PARTITIONS",
                        IcebergConfig::default_target_partitions(),
                    ),
                    task_size: env_parse_size(
                        "CUBESTORE_ICEBERG_TASK_SIZE",
                        64 << 20,
                        None,
                        Some(1),
                    ),
                    broadcast_size: env_parse_size(
                        "CUBESTORE_ICEBERG_BROADCAST_SIZE",
                        32 << 20,
                        None,
                        None,
                    ),
                    join_filter_wait: Duration::from_millis(env_parse(
                        "CUBESTORE_ICEBERG_JOIN_FILTER_WAIT_MS",
                        10_000,
                    )),
                    join_reordering: env_bool("CUBESTORE_ICEBERG_JOIN_REORDERING", true),
                    stage_cache_size: env_parse_size(
                        "CUBESTORE_ICEBERG_STAGE_CACHE_SIZE",
                        10 << 30,
                        None,
                        None,
                    ),
                    stage_cache_ttl: Duration::from_secs(env_parse(
                        "CUBESTORE_ICEBERG_STAGE_CACHE_TTL_SECS",
                        24 * 60 * 60,
                    )),
                    stage_cache_min_time: Duration::from_millis(env_parse(
                        "CUBESTORE_ICEBERG_STAGE_CACHE_MIN_TIME_MS",
                        1000,
                    )),
                    file_cache: env_flag("CUBESTORE_ICEBERG_FILE_CACHE", true),
                    // Kubernetes evicts pods when less than 10% of the disk is free, or 15% if the
                    // disk has the container images too.
                    file_cache_free_percent: 20,
                    min_retention: Duration::from_secs(env_parse(
                        "CUBESTORE_ICEBERG_MIN_RETENTION_SECS",
                        7 * 24 * 60 * 60,
                    )),
                },
                enable_topk: env_bool("CUBESTORE_ENABLE_TOPK", true),
                load_aware_import_placement_enabled: env_flag(
                    "CUBESTORE_LOAD_AWARE_IMPORT_PLACEMENT",
                    true,
                ),
                repartition_chunks_time_budget_secs: env_parse(
                    "CUBESTORE_REPARTITION_TIME_BUDGET_SECS",
                    60,
                ),
                push_partial_aggregate_below_merge_enabled: env_bool(
                    "CUBESTORE_PUSH_PARTIAL_AGGREGATE_BELOW_MERGE",
                    true,
                ),
                compaction_split_by_total_file_size_enabled: env_bool(
                    "CUBESTORE_COMPACTION_SPLIT_BY_TOTAL_FILE_SIZE",
                    false,
                ),
                prefilter_in_memory_chunks_enabled: env_bool(
                    "CUBESTORE_PREFILTER_IN_MEMORY_CHUNKS",
                    false,
                ),
                merge_in_memory_chunks_enabled: env_flag("CUBESTORE_MERGE_IN_MEMORY_CHUNKS", false),
                repartition_concurrent_download: env_flag(
                    "CUBESTORE_REPARTITION_CONCURRENT_DOWNLOAD",
                    true,
                ),
                repartition_strategy: env_repartition_strategy(),
                repartition_merge_max_input_files: env_parse(
                    "CUBESTORE_REPARTITION_MERGE_MAX_INPUT_FILES",
                    50,
                ),
                repartition_merge_max_rows: env_parse(
                    "CUBESTORE_REPARTITION_MERGE_MAX_ROWS",
                    400_000,
                ),
                repartition_check_overlapping_children: env_bool(
                    "CUBESTORE_REPARTITION_CHECK_OVERLAPPING_CHILDREN",
                    false,
                ),
                group_by_limit_factor: env_parse_lenient("CUBESTORE_GROUP_BY_LIMIT_FACTOR", 2),
                group_by_limit_per_partition: env_flag("CUBESTORE_GROUP_BY_LIMIT_PER_PARTITION", true),
                limit_pushdown: env_flag("CUBESTORE_LIMIT_PUSHDOWN", true),
                coalesce_under_hash_aggregate: env_flag("CUBESTORE_COALESCE_UNDER_HASH_AGGREGATE", false),
                union_planning_rewrites: env_flag("CUBESTORE_UNION_PLANNING_REWRITES", true),
                topk_aggregate_strategy: env_topk_strategy("CUBESTORE_TOPK_STRATEGY"),
                allow_decimal128: env_bool("CUBESTORE_ALLOW_DECIMAL128", false),
                enable_remove_orphaned_remote_files: env_bool(
                    "CUBESTORE_ENABLE_REMOVE_ORPHANED_REMOTE_FILES",
                    false,
                ),
                enable_startup_warmup: env_bool("CUBESTORE_STARTUP_WARMUP", true),
                malloc_trim_every_secs: env_parse("CUBESTORE_MALLOC_TRIM_EVERY_SECS", 30),
                query_cache_max_capacity_bytes: env_parse_size(
                    "CUBESTORE_QUERY_CACHE_MAX_CAPACITY",
                    512 << 20,
                    Some(16384 << 20),
                    Some(0),
                ) as u64,
                query_queue_cache_max_capacity: env_parse(
                    "CUBESTORE_QUEUE_CACHE_MAX_CAPACITY",
                    10000,
                ),
                query_cache_time_to_idle_secs: if query_cache_time_to_idle_secs == 0 {
                    None
                } else {
                    Some(query_cache_time_to_idle_secs)
                },
                query_cache_stale_while_revalidate_secs: if query_cache_stale_while_revalidate_secs
                    == 0
                {
                    None
                } else {
                    Some(query_cache_stale_while_revalidate_secs)
                },
                metadata_cache_max_capacity_bytes: env_parse(
                    "CUBESTORE_METADATA_CACHE_MAX_CAPACITY_BYTES",
                    0,
                ),
                metadata_cache_time_to_idle_secs: env_parse(
                    "CUBESTORE_METADATA_CACHE_TIME_TO_IDLE_SECS",
                    0,
                ),
                stream_replay_check_interval_secs: env_parse(
                    "CUBESTORE_STREAM_REPLAY_CHECK_INTERVAL",
                    60,
                ),
                check_ws_orphaned_messages_interval_secs: env_parse(
                    "CUBESTORE_CHECK_WS_ORPHANED_MESSAGES_INTERVAL",
                    30,
                ),
                max_ws_connections_per_user: env_parse(
                    "CUBESTORE_MAX_WS_CONNECTIONS_PER_USER",
                    0,
                ),
                drop_ws_processing_messages_after_secs: env_parse(
                    "CUBESTORE_DROP_WS_PROCESSING_MESSAGES_AFTER",
                    60 * 60,
                ),
                drop_ws_complete_messages_after_secs: env_parse(
                    "CUBESTORE_DROP_WS_COMPLETE_MESSAGES_AFTER",
                    10 * 60,
                ),
                ws_complete_messages_max_size: env_parse_size(
                    "CUBESTORE_WS_COMPLETE_MESSAGES_MAX_SIZE",
                    1024 << 20,
                    None,
                    None,
                ),
                skip_kafka_parsing_errors: env_parse("CUBESTORE_SKIP_KAFKA_PARSING_ERRORS", false),
                // Presently, not useful to make more than upload_concurrency times constant
                snapshots_deletion_batch_size: env_parse(
                    "CUBESTORE_SNAPSHOTS_DELETION_BATCH_SIZE",
                    80,
                ),
                minimum_metastore_snapshots_count: env_parse(
                    "CUBESTORE_MINIMUM_METASTORE_SNAPSHOTS_COUNT",
                    5,
                ),
                metastore_snapshots_lifetime: env_parse(
                    "CUBESTORE_METASTORE_SNAPSHOTS_LIFETIME",
                    24 * 60 * 60,
                ),
                minimum_cachestore_snapshots_count: env_parse(
                    "CUBESTORE_MINIMUM_CACHESTORE_SNAPSHOTS_COUNT",
                    5,
                ),
                cachestore_snapshots_lifetime: env_parse(
                    "CUBESTORE_CACHESTORE_SNAPSHOTS_LIFETIME",
                    60 * 60,
                ),
                max_disk_space: env_parse("CUBESTORE_MAX_DISK_SPACE_GB", 0) * 1024 * 1024 * 1024,
                max_disk_space_per_worker: env_parse("CUBESTORE_MAX_DISK_SPACE_PER_WORKER_GB", 0)
                    * 1024
                    * 1024
                    * 1024,
                local_files_eviction: env_bool("CUBESTORE_LOCAL_FILES_EVICTION", false),
                shared_data_dir: None,
                disk_space_cache_duration_secs: 300,
                disk_space_compute_lock_timeout_ms: env_parse_duration(
                    "CUBESTORE_DISK_SPACE_LOCK_WAIT_MS",
                    1000,
                    Some(60_000),
                    None,
                ),
                metastore_batch_rpc: env_flag("CUBESTORE_METASTORE_BATCH_RPC", true),
                transport_max_message_size,
                transport_max_frame_size: env_parse_size(
                    "CUBESTORE_TRANSPORT_MAX_FRAME_SIZE",
                    64 << 20,
                    Some(256 << 20),
                    Some(4 << 20),
                ),
                local_files_cleanup_interval_secs: env_parse(
                    "CUBESTORE_LOCAL_FILES_CLEANUP_INTERVAL_SECS",
                    600,
                ),
                remote_files_cleanup_interval_secs: env_parse(
                    "CUBESTORE_REMOTE_FILES_CLEANUP_INTERVAL_SECS",
                    6 * 600,
                ),
                local_files_cleanup_size_threshold: env_parse_size(
                    "CUBESTORE_LOCAL_FILES_CLEANUP_SIZE_THRESHOLD",
                    1024 * 1024 * 1024,
                    None,
                    None,
                ) as u64,
                local_files_cleanup_delay_secs: env_parse(
                    "CUBESTORE_LOCAL_FILES_CLEANUP_DELAY_SECS",
                    600,
                ),
                remote_files_cleanup_delay_secs: env_parse(
                    "CUBESTORE_REMOTE_FILES_CLEANUP_DELAY_SECS",
                    3600,
                ),
                remote_files_cleanup_batch_size: env_parse(
                    "CUBESTORE_REMOTE_FILES_CLEANUP_BATCH_SIZE",
                    50000,
                ),
                // QueueRemoteFs runs deletes on its upload workers, so there the effective value is
                // capped by CUBESTORE_MAX_ACTIVE_UPLOADS and deletes queue alongside uploads.
                remote_files_cleanup_delete_concurrency: env_parse(
                    "CUBESTORE_REMOTE_FILES_CLEANUP_DELETE_CONCURRENCY",
                    1,
                ),
                create_table_max_retries: env_parse("CUBESTORE_CREATE_TABLE_MAX_RETRIES", 3),
                compaction_readiness_chunks_threshold: env_optparse(
                    "CUBESTORE_COMPACTION_READINESS_CHUNKS_THRESHOLD",
                ),
                deferred_table_build_enabled: env_flag("CUBESTORE_DEFERRED_TABLE_BUILD", true),
                // A merge of fewer than two chunks makes no progress.
                deferred_table_build_max_fanin: env_parse_lenient(
                    "CUBESTORE_DEFERRED_TABLE_BUILD_MAX_FANIN",
                    64,
                )
                .max(2),
                deferred_table_build_max_rows: env_parse_positive_lenient(
                    "CUBESTORE_DEFERRED_TABLE_BUILD_MAX_ROWS",
                    250_000_000,
                ) as u64,
                job_order_by_table_enabled: env_flag("CUBESTORE_JOB_ORDER_BY_TABLE", true),
                max_joined_partitions: env_parse("CUBESTORE_MAX_JOINED_PARTITIONS", 5),
                max_joined_partitions_message: "Please consider reducing right hand side join partition count and dataset size.".to_string(),
            }),
        };
        result.validate_config();
        result
    }

    pub fn test(name: &str) -> Config {
        Self::make_test_config(Self::test_config_obj(name))
    }

    pub fn migration_test(name: &str) -> Config {
        let config_obj_impl = Self::test_config_obj(name);
        Config {
            injector: Injector::new(),
            config_obj: Arc::new(config_obj_impl),
        }
    }

    /// Possibly there is nothing test-specific about this; its purpose is to be publicly used by Config::test.
    pub fn make_test_config(config_obj_impl: ConfigObjImpl) -> Config {
        Config {
            injector: Injector::new(),
            config_obj: Arc::new(config_obj_impl),
        }
    }

    /// Constructs the underlying ConfigObjImpl used in `Config::test`, so that you can modify it
    /// before passing it to Config::make_test_config.
    pub fn test_config_obj(name: &str) -> ConfigObjImpl {
        Self::test_config_obj_in_directory(&env::current_dir().unwrap(), name)
    }

    pub fn test_data_dir_path(directory: &Path, test_name: &str) -> PathBuf {
        directory.join(format!("{}-local-store", test_name))
    }

    pub fn test_remote_dir_path(directory: &Path, test_name: &str) -> PathBuf {
        directory.join(format!("{}-upstream", test_name))
    }

    /// `directory` is likely `env::current_dir().unwrap()`, but it might used to make data_dir and
    /// remote_dir be pre-existing locations.
    pub fn test_config_obj_in_directory(directory: &PathBuf, name: &str) -> ConfigObjImpl {
        let query_timeout = 15;
        // Git blame history preserving block
        {
            ConfigObjImpl {
                data_dir: Self::test_data_dir_path(directory, name),
                dump_dir: None,
                partition_split_threshold: 20,
                partition_size_split_threshold_bytes: 2 * 1024,
                max_partition_split_threshold: 20,
                compaction_chunks_count_threshold: 1,
                compaction_chunks_threshold_multiplier: 1.0,
                compaction_chunks_in_memory_size_threshold: 3 * 1024 * 1024 * 1024,
                compaction_chunks_total_size_threshold: 10,
                compaction_chunks_max_lifetime_threshold: 600,
                compaction_in_memory_chunks_max_lifetime_threshold: 60,
                compaction_in_memory_chunks_size_limit: 262_144 / 4,
                compaction_in_memory_chunks_total_size_limit: 262_144,
                compaction_in_memory_chunks_count_threshold: 10,
                compaction_in_memory_chunks_ratio_threshold: 3,
                compaction_in_memory_chunks_ratio_check_threshold: 1000,
                compaction_in_memory_chunks_schedule_period_secs: 5,
                store_provider: FileStoreProvider::Filesystem {
                    remote_dir: Some(Self::test_remote_dir_path(directory, name)),
                },
                max_concurrent_query_plans: 8,
                max_query_plan_depth: DEFAULT_MAX_QUERY_PLAN_DEPTH,
                max_queued_query_plans: 5000,
                select_worker_pool_size: 0,
                select_worker_idle_timeout: 600,
                job_runners_count: 4,
                long_term_job_runners_count: 8,
                csv_import_job_runners_count: 2,
                bind_address: None,
                status_bind_address: None,
                http_bind_address: None,
                query_timeout,
                not_used_timeout: 2 * query_timeout,
                in_memory_not_used_timeout: 30,
                import_job_timeout: 600,
                stale_stream_timeout: 60,
                streaming_lag_timeout_ms: 5000,
                select_workers: Vec::new(),
                worker_bind_address: None,
                metastore_bind_address: None,
                metastore_remote_address: None,
                metastore_rocks_store_config: RocksStoreConfig::metastore_default(),
                cachestore_log_upload_interval: 30,
                cachestore_log_enabled: true,
                cachestore_rocks_store_config: RocksStoreConfig::cachestore_default(),
                cachestore_gc_loop_interval: 30,
                cachestore_cache_eviction_loop_interval: 60,
                cachestore_cache_ttl_persist_loop_interval: 15,
                cachestore_cache_max_size: 4096 << 20,
                cachestore_cache_max_entry_size: 64 << 20,
                cachestore_cache_compaction_trigger_size: 4096 * 2 << 20,
                cachestore_cache_threshold_to_force_eviction: 25,
                cachestore_queue_results_expire: 90,
                cachestore_queue_max_size: 0,
                cachestore_metrics_interval: 15,
                cachestore_cache_max_keys: 100_000,
                cachestore_cache_policy: CacheEvictionPolicy::SampledLru,
                cachestore_cache_eviction_batch_size: 150,
                cachestore_cache_eviction_below_threshold: 15,
                cachestore_cache_persist_batch_size: 200,
                cachestore_cache_eviction_proactive_size_threshold: 4096,
                cachestore_cache_eviction_proactive_ttl_threshold: 5,
                cachestore_cache_eviction_size_classes: vec![1 << 10],
                cachestore_cache_ttl_notify_channel: 4_096,
                cachestore_cache_ttl_buffer_max_size: 16_384,
                cachestore_cache_lfu_log_factor: 10,
                cachestore_cache_lfu_decay_time: 60,
                upload_concurrency: 4,
                download_concurrency: 8,
                max_ingestion_data_frames: 4,
                import_index_memory_budget: 0,
                wal_split_threshold: 262144,
                wal_split_size_threshold_bytes: None,
                connection_timeout: 60,
                server_name: "localhost".to_string(),
                upload_to_remote: true,
                // Tests import CSV files straight from disk.
                location_allow_local_fs: true,
                location_allow_hosts: vec!["*".to_string()],
                location_deny_private_ips: false,
                query_memory_limit: None,
                iceberg: IcebergConfig {
                    memory_limit: 256 << 20,
                    spill_dir: None,
                    max_spill_size: 10 << 30,
                    select_workers: 0,
                    write_jobs: 1,
                    nice: 10,
                    target_partitions: 4,
                    task_size: 1,
                    broadcast_size: 1 << 20,
                    // Tests on a busy machine still have to see the filters.
                    join_filter_wait: Duration::from_secs(10),
                    join_reordering: true,
                    stage_cache_size: 1 << 30,
                    stage_cache_ttl: Duration::from_secs(60 * 60),
                    stage_cache_min_time: Duration::ZERO,
                    file_cache: true,
                    file_cache_free_percent: 0,
                    min_retention: Duration::ZERO,
                },
                enable_topk: true,
                load_aware_import_placement_enabled: true,
                repartition_chunks_time_budget_secs: 60,
                push_partial_aggregate_below_merge_enabled: true,
                compaction_split_by_total_file_size_enabled: false,
                // Production default is off; kept on in tests so prefilter_chunks_shared_scan
                // and the rest of the suite keep exercising the worker-side trim path.
                prefilter_in_memory_chunks_enabled: true,
                merge_in_memory_chunks_enabled: false,
                repartition_concurrent_download: true,
                repartition_strategy: RepartitionStrategy::Range,
                repartition_merge_max_input_files: 50,
                repartition_merge_max_rows: 400_000,
                repartition_check_overlapping_children: false,
                group_by_limit_factor: 2,
                group_by_limit_per_partition: true,
                limit_pushdown: true,
                coalesce_under_hash_aggregate: false,
                union_planning_rewrites: true,
                topk_aggregate_strategy: TopKAggregateStrategy::FullMerge,
                allow_decimal128: false,
                enable_remove_orphaned_remote_files: false,
                enable_startup_warmup: true,
                malloc_trim_every_secs: 0,
                query_cache_max_capacity_bytes: 512 << 20,
                query_queue_cache_max_capacity: 10000,
                query_cache_time_to_idle_secs: Some(600),
                query_cache_stale_while_revalidate_secs: None,
                metadata_cache_max_capacity_bytes: 0,
                metadata_cache_time_to_idle_secs: 1_000,
                meta_store_log_upload_interval: 30,
                meta_store_log_upload_size_limit: 100 * 1024 * 1024,
                meta_store_snapshot_interval: 300,
                gc_loop_interval: 60,
                stream_replay_check_interval_secs: 60,
                check_ws_orphaned_messages_interval_secs: 1,
                max_ws_connections_per_user: 0,
                drop_ws_processing_messages_after_secs: 60,
                drop_ws_complete_messages_after_secs: 10,
                ws_complete_messages_max_size: 1024 << 20,
                skip_kafka_parsing_errors: false,
                snapshots_deletion_batch_size: 80,
                minimum_metastore_snapshots_count: 3,
                metastore_snapshots_lifetime: 24 * 3600,
                minimum_cachestore_snapshots_count: 3,
                cachestore_snapshots_lifetime: 3600,
                max_disk_space: 0,
                max_disk_space_per_worker: 0,
                local_files_eviction: false,
                shared_data_dir: None,
                disk_space_cache_duration_secs: 0,
                disk_space_compute_lock_timeout_ms: 1000,
                metastore_batch_rpc: true,
                transport_max_message_size: 64 << 20,
                transport_max_frame_size: 16 << 20,
                local_files_cleanup_interval_secs: 600,
                remote_files_cleanup_interval_secs: 600,
                local_files_cleanup_size_threshold: 0,
                local_files_cleanup_delay_secs: 600,
                remote_files_cleanup_delay_secs: 3600,
                remote_files_cleanup_batch_size: 50000,
                remote_files_cleanup_delete_concurrency: 1,
                create_table_max_retries: 3,
                compaction_readiness_chunks_threshold: None,
                deferred_table_build_enabled: false,
                deferred_table_build_max_fanin: 64,
                deferred_table_build_max_rows: 250_000_000,
                job_order_by_table_enabled: false,
                max_joined_partitions: 5,
                max_joined_partitions_message: "Please consider reducing right hand side join partition count and dataset size.".to_string(),
            }
        }
    }

    pub fn update_config(
        &self,
        update_config: impl FnOnce(ConfigObjImpl) -> ConfigObjImpl,
    ) -> Config {
        let new_config = self.config_obj.as_ref().clone();
        let config = Self {
            injector: self.injector.clone(),
            config_obj: Arc::new(update_config(new_config)),
        };
        config.validate_config();
        config
    }

    fn validate_config(&self) {
        if let Some(readiness) = self.config_obj.compaction_readiness_chunks_threshold {
            let compaction = self.config_obj.compaction_chunks_count_threshold;
            if readiness < compaction {
                panic!(
                    "CUBESTORE_COMPACTION_READINESS_CHUNKS_THRESHOLD ({}) must not be lower than \
                     CUBESTORE_CHUNKS_COUNT_THRESHOLD ({}), otherwise compaction will never \
                     reduce chunks below the readiness threshold",
                    readiness, compaction,
                );
            }
        }
    }

    pub async fn start_test<T>(&self, test_fn: impl FnOnce(CubeServices) -> T)
    where
        T: Future<Output = Result<(), CubeError>> + Send,
    {
        self.start_test_with_options::<_, T, _, _>(
            true,
            Option::<
                Box<
                    dyn FnOnce(Arc<Injector>) -> Pin<Box<dyn Future<Output = ()> + Send>>
                        + Send
                        + Sync,
                >,
            >::None,
            test_fn,
        )
        .await
    }

    pub async fn start_migration_test<T>(&self, test_fn: impl FnOnce(CubeServices) -> T)
    where
        T: Future<Output = Result<(), CubeError>> + Send,
    {
        self.start_migration_test_with_options::<_, T, _, _>(
            Option::<
                Box<
                    dyn FnOnce(Arc<Injector>) -> Pin<Box<dyn Future<Output = ()> + Send>>
                        + Send
                        + Sync,
                >,
            >::None,
            test_fn,
        )
        .await
    }

    pub async fn start_test_worker<T>(&self, test_fn: impl FnOnce(CubeServices) -> T)
    where
        T: Future<Output = Result<(), CubeError>> + Send,
    {
        self.start_test_with_options::<_, T, _, _>(
            false,
            Option::<
                Box<
                    dyn FnOnce(Arc<Injector>) -> Pin<Box<dyn Future<Output = ()> + Send>>
                        + Send
                        + Sync,
                >,
            >::None,
            test_fn,
        )
        .await
    }

    pub async fn start_with_injector_override<T1, T2>(
        &self,
        configure_injector: impl FnOnce(Arc<Injector>) -> T1,
        test_fn: impl FnOnce(CubeServices) -> T2,
    ) where
        T1: Future<Output = ()> + Send,
        T2: Future<Output = Result<(), CubeError>> + Send,
    {
        self.start_test_with_options(true, Some(configure_injector), test_fn)
            .await
    }

    pub async fn start_test_with_options<T1, T2, I, F>(
        &self,
        clean_remote: bool,
        configure_injector: Option<I>,
        test_fn: F,
    ) where
        T1: Future<Output = ()> + Send,
        T2: Future<Output = Result<(), CubeError>> + Send,
        I: FnOnce(Arc<Injector>) -> T1,
        F: FnOnce(CubeServices) -> T2,
    {
        init_test_logger().await;

        let store_path = self.local_dir().clone();
        let remote_fs = self.remote_fs().await.unwrap();
        let _ = fs::remove_dir_all(store_path.clone());
        if clean_remote {
            let remote_files = remote_fs.list("".to_string()).await.unwrap();
            for file in remote_files {
                debug!("Cleaning {}", file);
                let _ = remote_fs.delete_file(file).await.unwrap();
            }
        }
        {
            self.configure_injector().await;
            if let Some(configure_injector) = configure_injector {
                configure_injector(self.injector.clone()).await;
            }
            let services = self.cube_services().await;
            services.start_processing_loops().await.unwrap();

            // Should be long enough even for CI.
            let timeout = Duration::from_secs(600);
            match timeout_at(Instant::now() + timeout, test_fn(services.clone())).await {
                Err(_) => panic!("Test timed out after {} seconds", timeout.as_secs()),
                Ok(Err(e)) => panic!("Test failed: {}", e.display_with_backtrace()),
                Ok(Ok(())) => {}
            }

            services.stop_processing_loops().await.unwrap();
        }

        let _ = DB::destroy(&Options::default(), self.meta_store_path());
        let _ = DB::destroy(&Options::default(), self.cache_store_path());
        let _ = fs::remove_dir_all(store_path.clone());
        if clean_remote {
            let remote_files = remote_fs.list("".to_string()).await.unwrap();
            for file in remote_files {
                let _ = remote_fs.delete_file(file).await;
            }
        }
    }

    pub async fn start_migration_test_with_options<T1, T2, I, F>(
        &self,
        configure_injector: Option<I>,
        test_fn: F,
    ) where
        T1: Future<Output = ()> + Send,
        T2: Future<Output = Result<(), CubeError>> + Send,
        I: FnOnce(Arc<Injector>) -> T1,
        F: FnOnce(CubeServices) -> T2,
    {
        init_test_logger().await;

        let store_path = self.local_dir().clone();
        let remote_fs = self.remote_fs().await.unwrap();

        {
            self.configure_injector().await;
            if let Some(configure_injector) = configure_injector {
                configure_injector(self.injector.clone()).await;
            }
            let services = self.cube_services().await;
            services.start_processing_loops().await.unwrap();

            // Should be long enough even for CI.
            let timeout = Duration::from_secs(600);
            match timeout_at(Instant::now() + timeout, test_fn(services.clone())).await {
                Err(_) => panic!("Test timed out after {} seconds", timeout.as_secs()),
                Ok(Err(e)) => panic!("Test failed: {}", e.display_with_backtrace()),
                Ok(Ok(())) => {}
            }

            services.stop_processing_loops().await.unwrap();
        }

        let _ = DB::destroy(&Options::default(), self.meta_store_path());
        let _ = DB::destroy(&Options::default(), self.cache_store_path());
        let _ = fs::remove_dir_all(store_path.clone());

        let remote_files = remote_fs.list("".to_string()).await.unwrap();
        for file in remote_files {
            let _ = remote_fs.delete_file(file).await;
        }
    }

    pub async fn run_test<T>(name: &str, test_fn: impl FnOnce(CubeServices) -> T)
    where
        T: Future<Output = Result<(), CubeError>> + Send,
    {
        Self::test(name).start_test(test_fn).await;
    }

    pub async fn run_migration_test<T>(name: &str, test_fn: impl FnOnce(CubeServices) -> T)
    where
        T: Future<Output = Result<(), CubeError>> + Send,
    {
        Self::migration_test(name)
            .start_migration_test(test_fn)
            .await;
    }

    pub fn config_obj(&self) -> Arc<dyn ConfigObj> {
        self.config_obj.clone()
    }

    pub fn local_dir(&self) -> &PathBuf {
        &self.config_obj.data_dir
    }

    pub fn remote_dir(&self) -> &PathBuf {
        match &self.config_obj.store_provider {
            FileStoreProvider::Filesystem { remote_dir } => remote_dir.as_ref().unwrap(),
            x => panic!("Remote dir called on {:?}", x),
        }
    }

    pub fn meta_store_path(&self) -> PathBuf {
        self.local_dir().join("metastore")
    }

    pub fn cache_store_path(&self) -> PathBuf {
        self.local_dir().join("cachestore")
    }

    pub async fn configure_remote_fs(&self) {
        let config_obj_to_register = self.config_obj.clone();
        self.injector
            .register_typed::<dyn ConfigObj, _, _, _>(async move |_| config_obj_to_register)
            .await;

        match &self.config_obj.store_provider {
            FileStoreProvider::Filesystem { remote_dir } => {
                let remote_dir = remote_dir.clone();
                let data_dir = self.config_obj.data_dir.clone();
                self.injector
                    .register("original_remote_fs", async move |_| {
                        let arc: Arc<dyn DIService> = LocalDirRemoteFs::new(remote_dir, data_dir);
                        arc
                    })
                    .await;
            }
            FileStoreProvider::S3 {
                region,
                bucket_name,
                sub_path,
            } => {
                let data_dir = self.config_obj.data_dir.clone();
                let region = region.to_string();
                let bucket_name = bucket_name.to_string();
                let sub_path = sub_path.clone();
                self.injector
                    .register("original_remote_fs", async move |_| {
                        // Startup retries obtaining credentials with sleeps; keep them off the runtime workers.
                        let fs = cube_ext::spawn_blocking(move || {
                            S3RemoteFs::new(data_dir, region, bucket_name, sub_path)
                        })
                        .await;
                        let arc: Arc<dyn DIService> = match fs {
                            Ok(Ok(fs)) => fs,
                            Ok(Err(e)) => panic!("Failed to initialize S3 remote fs: {}", e),
                            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                            Err(e) => panic!("S3 remote fs initialization was cancelled: {}", e),
                        };
                        arc
                    })
                    .await;
            }
            FileStoreProvider::GCS {
                bucket_name,
                sub_path,
            } => {
                let data_dir = self.config_obj.data_dir.clone();
                let bucket_name = bucket_name.to_string();
                let sub_path = sub_path.clone();
                self.injector
                    .register("original_remote_fs", async move |_| {
                        let arc: Arc<dyn DIService> =
                            GCSRemoteFs::new(data_dir, bucket_name, sub_path).unwrap();
                        arc
                    })
                    .await;
            }
            FileStoreProvider::MINIO {
                bucket_name,
                sub_path,
            } => {
                let data_dir = self.config_obj.data_dir.clone();
                let bucket_name = bucket_name.to_string();
                let sub_path = sub_path.clone();
                self.injector
                    .register("original_remote_fs", async move |_| {
                        let arc: Arc<dyn DIService> =
                            MINIORemoteFs::new(data_dir, bucket_name, sub_path).unwrap();
                        arc
                    })
                    .await;
            }
            FileStoreProvider::Local => unimplemented!(), // TODO
        };
    }

    pub async fn configure_cache_store(&self) {
        let (cachestore_event_sender, _) = broadcast::channel(2048); // TODO config
        let cachestore_event_sender_to_move = cachestore_event_sender.clone();

        if uses_remote_metastore(&self.injector).await {
            self.injector
                .register_typed::<dyn CacheStore, _, _, _>(async move |_| {
                    Arc::new(ClusterCacheStoreClient {})
                })
                .await;
        } else {
            self.injector
                .register("cachestore_fs", async move |i| {
                    // TODO metastore works with non queue remote fs as it requires loops to be started prior to load_from_remote call
                    let original_remote_fs: Arc<dyn ExtendedRemoteFs> =
                        i.get_service("original_remote_fs").await;
                    let arc: Arc<dyn DIService> = BaseRocksStoreFs::new_for_cachestore(
                        original_remote_fs,
                        i.get_service_typed().await,
                    );

                    arc
                })
                .await;
            let path = self.cache_store_path().to_str().unwrap().to_string();
            self.injector
                .register_typed_with_default::<dyn CacheStore, LazyRocksCacheStore, _, _>(
                    async move |i| {
                        let config = i.get_service_typed::<dyn ConfigObj>().await;
                        let cachestore_fs = i.get_service("cachestore_fs").await;
                        let cache_store = if let Some(dump_dir) = config.clone().dump_dir() {
                            LazyRocksCacheStore::load_from_dump(
                                &Path::new(&path),
                                dump_dir,
                                cachestore_fs,
                                config,
                                vec![cachestore_event_sender],
                            )
                            .await
                            .unwrap()
                        } else {
                            LazyRocksCacheStore::load_from_remote(
                                &path,
                                cachestore_fs,
                                config,
                                vec![cachestore_event_sender],
                            )
                            .await
                            .unwrap()
                        };
                        cache_store
                    },
                )
                .await;
        }

        self.injector
            .register_typed::<CacheStoreSchedulerImpl, _, _, _>(async move |i| {
                Arc::new(CacheStoreSchedulerImpl::new(
                    cachestore_event_sender_to_move.subscribe(),
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                ))
            })
            .await;
    }

    pub async fn configure_meta_store(&self) {
        // Bounded broadcast of metastore events; sized for bursts (e.g. orphaned-job cleanup
        // emitting hundreds of UpdateJob events at once). Listeners that still lag past this fall
        // back to authoritative metastore re-checks rather than failing.
        let (metastore_event_sender, _) = broadcast::channel(32768);
        let metastore_event_sender_to_move = metastore_event_sender.clone();

        if let Some(_) = self.config_obj.metastore_remote_address() {
            self.injector
                .register_typed::<dyn MetaStoreTransport, _, _, _>(async move |i| {
                    MetaStoreTransportImpl::new(i.get_service_typed().await)
                })
                .await;
        }

        if uses_remote_metastore(&self.injector).await {
            self.injector
                .register_typed::<dyn MetaStore, _, _, _>(async move |i| {
                    let transport = ClusterMetaStoreClient::new(i.get_service_typed().await);
                    TracedMetaStore::new(Arc::new(MetaStoreRpcClient::new(transport)))
                })
                .await;
        } else {
            self.injector
                .register("metastore_fs", async move |i| {
                    // TODO metastore works with non queue remote fs as it requires loops to be started prior to load_from_remote call
                    let original_remote_fs: Arc<dyn ExtendedRemoteFs> =
                        i.get_service("original_remote_fs").await;
                    let arc: Arc<dyn DIService> = BaseRocksStoreFs::new_for_metastore(
                        original_remote_fs,
                        i.get_service_typed().await,
                    );

                    arc
                })
                .await;
            let path = self.meta_store_path().to_str().unwrap().to_string();
            // Register the concrete RocksMetaStore (some code fetches it by type),
            // then expose `dyn MetaStore` wrapped in TracedMetaStore so local calls
            // are traced too.
            self.injector
                .register_typed::<RocksMetaStore, RocksMetaStore, _, _>(async move |i| {
                    let config = i.get_service_typed::<dyn ConfigObj>().await;
                    let metastore_fs = i.get_service("metastore_fs").await;
                    let meta_store = if let Some(dump_dir) = config.clone().dump_dir() {
                        RocksMetaStore::load_from_dump(
                            &Path::new(&path),
                            dump_dir,
                            metastore_fs,
                            config,
                        )
                        .await
                        .unwrap()
                    } else {
                        RocksMetaStore::load_from_remote(&path, metastore_fs, config)
                            .await
                            .unwrap()
                    };
                    meta_store.add_listener(metastore_event_sender).await;
                    meta_store
                })
                .await;
            self.injector
                .register_typed::<dyn MetaStore, TracedMetaStore, _, _>(async move |i| {
                    TracedMetaStore::new(i.get_service_typed::<RocksMetaStore>().await)
                })
                .await;
        };

        self.injector
            .register_typed::<dyn WALDataStore, _, _, _>(async move |i| {
                WALStore::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed::<dyn ConfigObj>()
                        .await
                        .wal_split_threshold() as usize,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn ChunkDataStore, _, _, _>(async move |i| {
                let metadata_cache_factory = i
                    .get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                    .await;
                ChunkStore::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    metadata_cache_factory,
                    i.get_service_typed::<dyn ConfigObj>()
                        .await
                        .wal_split_threshold() as usize,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn CubestoreParquetMetadataCache, _, _, _>(async move |i| {
                let c = i.get_service_typed::<dyn ConfigObj>().await;
                let cubestore_metadata_cache_factory = i
                    .get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                    .await;
                let metadata_cache_factory: &_ = cubestore_metadata_cache_factory.cache_factory();
                CubestoreParquetMetadataCacheImpl::new(
                    match c.metadata_cache_max_capacity_bytes() {
                        0 => metadata_cache_factory.make_noop_cache(),
                        max_cached_metadata => metadata_cache_factory.make_lru_cache(
                            max_cached_metadata,
                            Duration::from_secs(c.metadata_cache_time_to_idle_secs()),
                        ),
                    },
                )
            })
            .await;

        self.injector
            .register_typed::<dyn CompactionService, _, _, _>(async move |i| {
                let metadata_cache_factory = i
                    .get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                    .await;
                CompactionServiceImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    metadata_cache_factory,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn LocationsValidator, _, _, _>(async move |i| {
                let config = i.get_service_typed::<dyn ConfigObj>().await;
                let host_filter = LocationHostFilter::new(
                    config.location_allow_hosts(),
                    config.location_deny_private_ips(),
                )
                .expect("Invalid import location host allowlist");
                LocationsValidatorImpl::new(config.location_allow_local_fs(), host_filter)
                    .expect("Unable to create import HTTP client")
            })
            .await;

        self.injector
            .register_typed::<dyn ImportService, _, _, _>(async move |i| {
                ImportServiceImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn TableExtensionService, _, _, _>(async move |_| {
                TableExtensionServiceImpl::new()
            })
            .await;

        self.injector
            .register_typed::<dyn StreamingService, _, _, _>(async move |i| {
                StreamingServiceImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                        .await
                        .cache_factory()
                        .clone(),
                )
            })
            .await;

        self.injector
            .register_typed::<dyn KsqlClient, _, _, _>(async move |_| KsqlClientImpl::new())
            .await;

        self.injector
            .register_typed::<dyn KafkaClientService, _, _, _>(async move |i| {
                KafkaClientServiceImpl::new(i.get_service_typed().await)
            })
            .await;

        self.injector
            .register_typed::<dyn ProcessRateLimiter, _, _, _>(async move |_| {
                BasicProcessRateLimiter::new()
            })
            .await;

        let cluster_meta_store_sender = metastore_event_sender_to_move.clone();

        self.injector
            .register_typed_with_default::<dyn Cluster, _, _, _>(async move |i| {
                ClusterImpl::new(
                    i.get_service_typed::<dyn ConfigObj>()
                        .await
                        .server_name()
                        .to_string(),
                    vec!["localhost".to_string()],
                    Arc::downgrade(&i),
                    i.get_service_typed().await,
                    Duration::from_secs(30),
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    cluster_meta_store_sender,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                )
            })
            .await;

        self.injector
            .register_typed::<SchedulerImpl, _, _, _>(async move |i| {
                Arc::new(SchedulerImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    metastore_event_sender_to_move.subscribe(),
                    i.get_service_typed().await,
                ))
            })
            .await;

        self.injector
            .register_typed::<RemoteFsCleanup, _, _, _>(async move |i| {
                Arc::new(RemoteFsCleanup::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                ))
            })
            .await;
    }

    pub async fn configure_common(&self) {
        self.injector
            .register_typed::<dyn CubestoreMetadataCacheFactory, _, _, _>(async move |_| {
                CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new()))
            })
            .await;

        self.injector
            .register_typed_with_default::<dyn RemoteFs, QueueRemoteFs, _, _>(async move |i| {
                QueueRemoteFs::new(
                    i.get_service_typed::<dyn ConfigObj>().await,
                    i.get_service("original_remote_fs").await,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn ClusterTransport, _, _, _>(async move |i| {
                ClusterTransportImpl::new(i.get_service_typed().await)
            })
            .await;

        let query_cache = Arc::new(SqlResultCache::new(
            self.config_obj.query_cache_max_capacity_bytes(),
            self.config_obj.query_cache_time_to_idle_secs(),
            self.config_obj.query_queue_cache_max_capacity(),
            self.config_obj.query_cache_stale_while_revalidate_secs(),
        ));

        let query_cache_to_move = query_cache.clone();
        self.injector
            .register_typed::<dyn QueryPlanner, _, _, _>(async move |i| {
                let metadata_cache_factory = i
                    .get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                    .await
                    .cache_factory()
                    .clone();
                QueryPlannerImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    query_cache_to_move,
                    metadata_cache_factory,
                )
            })
            .await;

        self.injector
            .register_typed_with_default::<dyn QueryExecutor, _, _, _>(async move |i| {
                QueryExecutorImpl::new(
                    i.get_service_typed::<dyn CubestoreMetadataCacheFactory>()
                        .await
                        .cache_factory()
                        .clone(),
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed::<dyn ConfigObj>().await,
                )
            })
            .await;

        self.injector
            .register_typed::<ConcurrencyLimits, _, _, _>(async move |i| {
                Arc::new(ConcurrencyLimits::new(
                    i.get_service_typed::<dyn ConfigObj>()
                        .await
                        .max_ingestion_data_frames(),
                ))
            })
            .await;

        self.injector
            .register_typed_with_default::<dyn TracingHelper, _, _, _>(async move |_| {
                TracingHelperImpl::new()
            })
            .await;

        self.injector
            .register_typed::<dyn MemoryHandler, _, _, _>(async move |_| MemoryHandlerImpl::new())
            .await;

        self.injector
            .register_typed::<dyn WorkerConnector, _, _, _>(async move |_| {
                TcpWorkerConnector::new()
            })
            .await;

        let query_cache_to_move = query_cache.clone();
        self.injector
            .register_typed::<dyn IcebergService, _, _, _>(async move |i| {
                IcebergServiceImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service("original_remote_fs").await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    StateTables::new(
                        i.get_service_typed().await,
                        i.get_service_typed().await,
                        query_cache_to_move,
                    ),
                )
            })
            .await;

        let query_cache_to_move = query_cache.clone();
        self.injector
            .register_typed::<dyn SqlService, _, _, _>(async move |i| {
                let c = i.get_service_typed::<dyn ConfigObj>().await;
                SqlServiceImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    c.wal_split_threshold() as usize,
                    Duration::from_secs(c.query_timeout()),
                    c.create_table_timeout(),
                    query_cache_to_move,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                )
            })
            .await;

        self.injector
            .register_typed::<dyn JobProcessor, _, _, _>(async move |i| {
                JobProcessorImpl::new(
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    i.get_service_typed().await,
                    Arc::downgrade(&i),
                )
            })
            .await;

        if self.config_obj.bind_address().is_some() {
            self.injector
                .register_typed::<dyn SqlAuthService, _, _, _>(async move |_| {
                    Arc::new(SqlAuthDefaultImpl)
                })
                .await;

            self.injector
                .register_typed::<MySqlServer, _, _, _>(async move |i| {
                    MySqlServer::new(
                        i.get_service_typed::<dyn ConfigObj>()
                            .await
                            .bind_address()
                            .as_ref()
                            .unwrap()
                            .to_string(),
                        i.get_service_typed().await,
                        i.get_service_typed().await,
                    )
                })
                .await;

            self.injector
                .register_typed::<HttpServer, _, _, _>(async move |i| {
                    let config = i.get_service_typed::<dyn ConfigObj>().await;
                    HttpServer::new(
                        config.http_bind_address().as_ref().unwrap().to_string(),
                        i.get_service_typed().await,
                        i.get_service_typed().await,
                        Duration::from_secs(config.check_ws_orphaned_messages_interval_secs()),
                        Duration::from_secs(config.drop_ws_processing_messages_after_secs()),
                        Duration::from_secs(config.drop_ws_complete_messages_after_secs()),
                        config.ws_complete_messages_max_size(),
                        config.transport_max_message_size(),
                        config.transport_max_frame_size(),
                        config.max_ws_connections_per_user(),
                        Duration::from_secs(config.query_timeout()),
                    )
                })
                .await;
        }
    }

    async fn remote_fs(&self) -> Result<Arc<dyn RemoteFs + 'static>, CubeError> {
        self.configure_remote_fs().await;
        Ok(self.injector.get_service("original_remote_fs").await)
    }

    pub fn injector(&self) -> Arc<Injector> {
        self.injector.clone()
    }

    pub async fn configure_injector(&self) {
        self.configure_remote_fs().await;
        self.configure_cache_store().await;
        self.configure_meta_store().await;
        self.configure_common().await;
    }

    pub async fn cube_services(&self) -> CubeServices {
        CubeServices {
            injector: self.injector.clone(),
            sql_service: self.injector.get_service_typed().await,
            rocks_meta_store: if self.injector.has_service_typed::<RocksMetaStore>().await {
                Some(self.injector.get_service_typed().await)
            } else {
                None
            },
            rocks_cache_store: if self
                .injector
                .has_service_typed::<LazyRocksCacheStore>()
                .await
            {
                Some(self.injector.get_service_typed().await)
            } else {
                None
            },
            meta_store: self.injector.get_service_typed().await,
            cluster: self.injector.get_service_typed().await,
        }
    }

    pub async fn worker_services(&self) -> WorkerServices {
        WorkerServices {
            query_executor: self.injector.get_service_typed().await,
        }
    }

    pub async fn configure(&self) -> CubeServices {
        self.configure_injector().await;
        self.cube_services().await
    }
}

type LoopHandle = JoinHandle<Result<(), CubeError>>;

pub async fn uses_remote_metastore(i: &Injector) -> bool {
    i.has_service_typed::<dyn MetaStoreTransport>().await
}

pub fn is_router(c: &dyn ConfigObj) -> bool {
    !c.worker_bind_address().is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_copies_of_remote_files_are_evicted() {
        let evicts = |remote_dir: Option<&str>, upload_to_remote, local_files_eviction| {
            let config = Config::test("only_copies_are_evicted").update_config(|mut c| {
                c.data_dir = PathBuf::from("/cube/data");
                c.store_provider = FileStoreProvider::Filesystem {
                    remote_dir: remote_dir.map(PathBuf::from),
                };
                c.upload_to_remote = upload_to_remote;
                c.local_files_eviction = local_files_eviction;
                c
            });
            config.config_obj().evicts_local_files()
        };
        assert!(evicts(Some("/cube/remote"), true, true));
        assert!(evicts(Some("/cube/data/remote"), true, true));
        assert!(!evicts(Some("/cube/remote"), true, false));
        assert!(!evicts(Some("/cube/remote"), false, true));
        assert!(!evicts(None, true, true));
        assert!(!evicts(Some("/cube/data"), true, true));
        assert!(!evicts(Some("/cube"), true, true));
        let local = Config::test("only_copies_are_evicted").update_config(|mut c| {
            c.store_provider = FileStoreProvider::Local;
            c.local_files_eviction = true;
            c
        });
        assert!(!local.config_obj().evicts_local_files());
    }

    #[test]
    fn repartition_strategy_from_str() {
        assert_eq!(
            "per_chunk".parse::<RepartitionStrategy>().unwrap(),
            RepartitionStrategy::PerChunk
        );
        assert_eq!(
            "per_partition".parse::<RepartitionStrategy>().unwrap(),
            RepartitionStrategy::PerPartition
        );
        assert_eq!(
            "RANGE".parse::<RepartitionStrategy>().unwrap(),
            RepartitionStrategy::Range
        );
        assert!("nonsense".parse::<RepartitionStrategy>().is_err());
    }

    #[test]
    fn parse_flag_spellings() {
        for on in ["1", "true", "TRUE", "True", "yes", "on", " on "] {
            assert_eq!(parse_flag(on), Some(true), "{}", on);
        }
        for off in ["0", "false", "FALSE", "no", "off", " off "] {
            assert_eq!(parse_flag(off), Some(false), "{}", off);
        }
        // Unrecognized values leave the caller on its default rather than silently reading as off,
        // which for an on-by-default toggle would turn it off behind the operator's back.
        for unknown in ["", "  ", "enabled", "2", "-1", "nonsense"] {
            assert_eq!(parse_flag(unknown), None, "{}", unknown);
        }
    }

    #[test]
    fn parse_list_of_sizes() {
        let sizes = |v: &str| parse_list(v, parse_size_value::<u32>);

        assert_eq!(sizes(""), Ok(vec![]));
        assert_eq!(sizes("1KiB, 256KiB,"), Ok(vec![1 << 10, 256 << 10]));
        assert!(sizes("1KiB,lots").is_err());
        assert!(sizes("8GiB").is_err());
    }

    #[test]
    #[should_panic(expected = "at most 4 size classes")]
    fn check_size_classes_too_many() {
        check_size_classes("CUBESTORE_CACHE_EVICTION_SIZE_CLASSES", &[1, 2, 3, 4]);
    }

    #[test]
    #[should_panic(expected = "strictly increasing")]
    fn check_size_classes_not_increasing() {
        check_size_classes("CUBESTORE_CACHE_EVICTION_SIZE_CLASSES", &[256, 1]);
    }
}
