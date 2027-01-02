//! Queries over Iceberg tables. A query that names a table with three parts,
//! `source.namespace.table`, runs here instead of on the pre-aggregation planner.

mod admission;
mod alter;
mod analyze;
mod branches;
mod broadcast_join;
pub mod catalog;
mod changes;
mod client_storage;
mod commit;
pub mod config;
mod cooperative_joins;
mod count_with_distinct;
mod cube_store;
mod ddl;
mod distinct_sketch;
mod distributed;
mod estimates;
pub(crate) mod exact_numbers;
mod file_cache;
mod files;
mod filtered_groups;
mod glue_catalog;
mod grouping_sets;
mod hdfs;
mod hive_catalog;
mod hive_connection;
mod hive_tables;
mod information_schema;
mod join_filters;
mod join_order;
mod kerberos;
mod maintenance;
mod memory_pool;
mod metadata_tables;
mod metastore_catalog;
mod new_table;
mod output;
mod own_storage;
mod read_ahead;
mod rest_auth;
mod rest_catalog;
mod scan;
mod schema;
mod spill_dir;
mod spilling_aggregate;
mod spilling_join;
mod spilling_sort;
mod splits;
mod staged_commit;
mod stages;
mod statistics;
mod step_wrapper;
mod storage;
mod table;
mod vended;
mod versions;
pub(crate) mod views;
mod write;

use crate::cluster::{is_subprocess, Cluster};
use crate::config::injection::DIService;
use crate::config::{is_router, jittered, ConfigObj};
use crate::iceberg::admission::{turn_of, Admission, Admitted};
use crate::iceberg::alter::{change_metadata, rename_table};
use crate::iceberg::analyze::Analysis;
use crate::iceberg::catalog::{IcebergCatalogs, OpenedCatalog};
use crate::iceberg::changes::{
    changed_table, delete_files, is_volatile, read_data_files, truncate_table, truncated_table,
    Change, WrittenChanges, TARGET,
};
use crate::iceberg::commit::metadata::commit_metadata;
use crate::iceberg::commit::{CommitError, TableChange};
use crate::iceberg::config::IcebergConfig;
use crate::iceberg::cooperative_joins::CooperativeJoins;
use crate::iceberg::count_with_distinct::CountWithDistinct;
use crate::iceberg::cube_store::{
    is_moved, open_tables, reads_tables, CubeStoreTables, LocalCatalog,
};
use crate::iceberg::distinct_sketch::distinct_sketch;
use crate::iceberg::distributed::{
    is_disconnected, is_lost_process, IcebergCodec, NeededPlaces, QueryWorkers, WorkerServer,
    Workers,
};
#[cfg(not(target_os = "windows"))]
use crate::iceberg::distributed::{Capacity, HostServer};
pub use crate::iceberg::distributed::{
    IcebergConnections, NodeStream, TcpWorkerConnector, WorkerConnector,
};
use crate::iceberg::estimates::statistics_registry;
use crate::iceberg::exact_numbers::{keep_digits, DecimalComparisons, ExactDecimals};
use crate::iceberg::file_cache::FileCache;
use crate::iceberg::files::is_lost_file;
use crate::iceberg::filtered_groups::FilteredGroups;
use crate::iceberg::grouping_sets::{order_grouping_sets, rewrite_grouping_sets};
use crate::iceberg::hive_tables::{forget_files, reads_hive_files, HiveTable};
use crate::iceberg::information_schema::INFORMATION_SCHEMA;
use crate::iceberg::join_filters::{
    bloom_function, load_bounds, without_unsent_filters, JoinFilterWait, UsefulFilters,
};
use crate::iceberg::join_order::JoinOrder;
use crate::iceberg::maintenance::{
    check_metadata_directory, check_new_location, delete_new_metadata, Maintenance, Procedure,
};
use crate::iceberg::memory_pool::SharedPool;
use crate::iceberg::new_table::{
    stored_chunks, table_columns, ChunkWriter, NewTable, NewTableProvider, StoredChunk,
};
use crate::iceberg::output::OutputTypes;
use crate::iceberg::own_storage::OwnStorage;
pub use crate::iceberg::own_storage::OWN_SOURCE;
use crate::iceberg::schema::{
    check_not_reserved, is_metadata_table, is_missing, parse_namespace, without_metadata_table,
    QueryCatalog,
};
use crate::iceberg::spill_dir::{report_usage, SpillDir};
use crate::iceberg::spilling_aggregate::SpillingAggregates;
use crate::iceberg::spilling_sort::SpillingSorts;
use crate::iceberg::stages::{
    hash, is_missing_file, materialize_stages, Spool, SpoolReader, SpoolSpace, StageStore,
};
use crate::iceberg::statistics::StatisticsCache;
use crate::iceberg::storage::IcebergStorageFactory;
use crate::iceberg::table::IcebergTable;
use crate::iceberg::versions::TableVersions;
use crate::iceberg::write::DividePartitionedWrites;
use crate::import::host_filter::LocationHostFilter;
use crate::import::limits::ConcurrencyLimits;
use crate::metastore::iceberg::IcebergCatalogError;
use crate::metastore::source::{IcebergCatalogSettings, SourceCredentials};
use crate::metastore::MetaStore;
use crate::queryplanner::numeric_ops::ResolveNumericOps;
use crate::queryplanner::optimizations::compare_intervals::CompareIntervalsRule;
use crate::queryplanner::optimizations::is_not_distinct_from_join_keys::IsNotDistinctFromJoinKeysRule;
use crate::queryplanner::query_executor::InlineTableProvider;
use crate::queryplanner::{QueryPlannerImpl, StateTables};
use crate::remotefs::local_disk::{resolved, LocalDisk};
use crate::remotefs::{ExtendedRemoteFs, RemoteFs};
use crate::sql::alter_table::TableAlteration;
use crate::sql::branches::ReferenceStatement;
use crate::sql::parser::TwoPartNames;
use crate::sql::{InlineTables, QueryResult};
use crate::store::{ChunkDataStore, DataFrame};
use crate::sys::process::renice_thread;
use crate::table::{Row, TableValue};
use crate::util::stack::{on_large_stack, poll_on_large_stack};
use crate::{metastore, CubeError};
use async_trait::async_trait;
use chrono::Utc;
use datafusion::arrow::array::LargeBinaryArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProviderList, MemorySchemaProvider,
    SchemaProvider,
};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchemaRef, TableReference};
use datafusion::datasource::{provider_as_source, source_as_provider, TableProvider};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{
    SendableRecordBatchStream, SessionState, SessionStateBuilder, TaskContext,
};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::{Analyzer, Optimizer};
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{
    collect, execute_stream, with_new_children_if_necessary, ExecutionPlan,
};
use datafusion::prelude::SessionConfig;
use datafusion::sql::parser::Statement as DFStatement;
use datafusion_distributed::{explain_analyze, DistributedExec, DistributedMetricsFormat};
use futures::stream::BoxStream;
use futures::StreamExt;
use iceberg::spec::{DataFile, Operation, TableMetadata, MAIN_BRANCH};
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::write::IcebergCommitExec;
use itertools::Itertools;
use sqlparser::ast::{
    visit_relations, Analyze, CreateTable, Distinct, Ident, Insert, ObjectName, ObjectNamePart,
    ObjectType, Query, SetExpr, Statement, TableObject, Truncate, Value, Visit,
};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, OnceCell};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;

/// Holds inline tables and Cube Store's own ones. Not a name that anyone would give to a source.
const DEFAULT_CATALOG: &str = "(inline)";
const DEFAULT_SCHEMA: &str = "(inline)";

/// Batches that wait for the consumer before a query stops producing more.
const RESULT_BUFFER: usize = 2;
/// How long a query with places on workers waits for its reader in total, before the rest of its
/// result goes to the disk of the router.
const MAX_READER_WAIT: Duration = Duration::from_secs(2);
const BATCH_SIZE: usize = 8192;
/// Rows to gather before anyone sees them, because until then a query can run again. Only for those
/// that can lose a worker, rows of a Cube Store table or files of a Hive table.
const GATHERED_SIZE: usize = 16 << 20;
/// Planning and expression evaluation recurse over deep queries.
pub const THREAD_STACK_SIZE: usize = 8 << 20;
/// Time to undo a write that failed. Lets storage that didn't answer be asked once more.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2 * storage::IO_TIMEOUT.as_secs() + 30);
/// Bytes in a row of a join input whose columns are not known.
const ASSUMED_ROW_SIZE: usize = 64;
/// How often a query runs when it loses workers. The last time counts too.
const MAX_ATTEMPTS: usize = 3;
/// How often a statement that changes rows runs when others change the same ones.
const MAX_CHANGE_ATTEMPTS: usize = 5;
/// Before the second attempt, and as long again before each later one.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);
/// How long a plan that reads Cube Store tables can wait for its turn. Their rows in memory can be gone
/// 30 seconds after compaction.
const MAX_PLAN_AGE: Duration = Duration::from_secs(5);
const TOP_CONSUMERS: NonZeroUsize = NonZeroUsize::new(5).unwrap();

/// The error of an `IcebergService` that refuses everything, for servers where a deployment may not
/// use this engine. `CubeStoreDriver` matches this text in `createTableFromQuery` and downloads the
/// rows instead, so released drivers rely on the wording.
pub const DISABLED_MESSAGE: &str = "Iceberg tables are not enabled for this deployment";

#[async_trait]
pub trait IcebergService: DIService + Send + Sync {
    /// Starts a query and returns its results as they are produced.
    async fn execute(
        &self,
        query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<QueryResult, CubeError>;

    /// Shows the plan of a query. `analyze` runs it and adds what each step did.
    async fn explain(&self, query: Box<Query>, analyze: bool) -> Result<DataFrame, CubeError>;

    /// Runs `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `CREATE TABLE`, `CREATE VIEW`, `DROP TABLE`,
    /// `DROP VIEW` or `ANALYZE` on Iceberg tables and views. The first four return the number of
    /// rows they added or changed, and `ANALYZE` the number of distinct values of each column.
    async fn write(
        &self,
        statement: Statement,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError>;

    /// Plans a query whose rows go to a new table of Cube Store. The query can read tables of all
    /// kinds.
    async fn plan_new_table(
        &self,
        query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<NewTableQuery, CubeError>;

    /// Runs the query and writes its rows to chunks of the table, on the nodes that have them. The
    /// chunks are not active yet.
    async fn store_rows(
        &self,
        query: NewTableQuery,
        table_id: u64,
    ) -> Result<Vec<StoredChunk>, CubeError>;

    /// Runs `INSERT`, `DELETE`, `UPDATE` or `MERGE` on a branch of an Iceberg table. The rest of the
    /// statement reads the main branch.
    async fn write_to_branch(
        &self,
        statement: Statement,
        branch: &str,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError>;

    /// Creates, moves or drops a branch or tag of an Iceberg table.
    async fn change_reference(
        &self,
        table: &ObjectName,
        change: ReferenceStatement,
    ) -> Result<(), CubeError>;

    /// Runs a procedure that maintains an Iceberg table, and returns what it did.
    async fn maintain(
        &self,
        table: &ObjectName,
        procedure: &Ident,
        arguments: &[(Ident, Value)],
    ) -> Result<DataFrame, CubeError>;

    /// Changes the name, columns, partitioning or properties of an Iceberg table.
    async fn alter(
        &self,
        table: &ObjectName,
        if_exists: bool,
        alteration: TableAlteration,
    ) -> Result<(), CubeError>;

    /// Creates `source.namespace`. Returns false if the first part is not an Iceberg source.
    async fn create_namespace(
        &self,
        name: &ObjectName,
        if_not_exists: bool,
    ) -> Result<bool, CubeError>;

    /// Drops `source.namespace`. Returns false if the first part is not an Iceberg source. With a
    /// name of one part, drops the namespace of that schema's external tables, and returns whether
    /// that was all there is.
    async fn drop_namespace(&self, name: &ObjectName, if_exists: bool) -> Result<bool, CubeError>;

    /// Finds the names among `names` that tables of `OWN_SOURCE` have. Statements can leave out the
    /// source for those.
    async fn own_tables(&self, _names: TwoPartNames) -> Result<TwoPartNames, CubeError> {
        Ok(TwoPartNames::new())
    }

    /// Refuses a catalog that this node may not connect to.
    fn check_source(&self, settings: &IcebergCatalogSettings) -> Result<(), CubeError>;

    /// Answers a node that runs a query and needs this worker for a part of it.
    async fn serve_worker(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError>;

    /// Does the same, but always runs the parts of queries in this process.
    async fn serve_here(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError>;

    /// Deletes kept results of stages that are old, and kept files that take too much space. Runs
    /// until `stop_token` is cancelled.
    async fn clean_up(&self, is_router: bool, stop_token: CancellationToken);
}

/// Whether Cube Store has a table that is not an Iceberg table.
pub async fn has_table(
    meta_store: &dyn MetaStore,
    schema: &str,
    name: &str,
) -> Result<bool, CubeError> {
    let tables = meta_store.get_tables_with_path(true).await?;
    Ok(tables.iter().any(|table| {
        table.schema.get_row().get_name() == schema
            && table.table.get_row().get_table_name() == name
    }))
}

/// Whether the statement names any Iceberg table. Those have names of three parts; longer names are
/// a mistake that this module explains.
pub fn names_iceberg(statement: &impl Visit) -> bool {
    visit_relations(statement, |relation| {
        if relation.0.len() >= 3 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

/// Whether the statement changes an Iceberg table, which is one named with three parts.
pub fn writes_iceberg(statement: &Statement) -> bool {
    let is_iceberg = |name: &ObjectName| name.0.len() >= 3;
    match statement {
        Statement::Insert(Insert {
            table: TableObject::TableName(name),
            ..
        }) => is_iceberg(name),
        Statement::CreateTable(create) => is_iceberg(&create.name),
        Statement::CreateView(create) => is_iceberg(&create.name),
        Statement::Analyze(analyze) => analyze.table_name.as_ref().is_some_and(is_iceberg),
        Statement::Drop {
            object_type: ObjectType::Table | ObjectType::View,
            names,
            ..
        } => names.iter().any(is_iceberg),
        // Also those of Cube Store, which get an error that says why.
        Statement::Truncate(_) => true,
        statement => changed_table(statement).is_some_and(is_iceberg),
    }
}

/// Whether this is the main process of a worker that runs each query in a process of its own.
fn hosts_queries(config: &dyn ConfigObj) -> bool {
    config.iceberg_config().places().is_some() && !is_router(config) && !is_subprocess()
}

/// The settings of the queries that run in this process.
fn process_settings(config: &dyn ConfigObj) -> IcebergConfig {
    let mut settings = config.iceberg_config().clone();
    let max_disk_space = config.max_disk_space_per_worker();
    // Elsewhere, the files don't count.
    let is_limited = settings
        .spill_dir
        .as_ref()
        .is_none_or(|dir| resolved(dir).starts_with(resolved(config.data_dir())));
    if config.evicts_local_files() && max_disk_space > 0 && is_limited {
        settings.max_spill_size = settings.max_spill_size.min(max_disk_space as usize);
    }
    if is_subprocess() {
        return settings.with_places(1);
    }
    if is_router(config) {
        return settings;
    }
    // Jobs run here, unless there are processes for them too.
    let writes = settings.write_jobs;
    settings.with_places(writes)
}

pub struct IcebergServiceImpl {
    meta_store: Arc<dyn MetaStore>,
    config: Arc<dyn ConfigObj>,
    connector: Arc<dyn WorkerConnector>,
    workers: Workers,
    tables: CubeStoreTables,
    state: StateTables,
    own: Arc<OwnStorage>,
    stages: Arc<StageStore>,
    files: Option<Arc<FileCache>>,
    /// Started by the first query: most deployments have no Iceberg source.
    engine: OnceCell<Engine>,
    #[cfg(not(target_os = "windows"))]
    hosts: OnceCell<HostServer>,
}

crate::di_service!(IcebergServiceImpl, [IcebergService]);

struct Engine {
    catalogs: IcebergCatalogs,
    runtime_env: Arc<RuntimeEnv>,
    _spill_dir: SpillDir,
    _spill_usage: AbortOnDropHandle<()>,
    runtime: QueryRuntime,
    storage: Arc<IcebergStorageFactory>,
    workers: Workers,
    connector: Arc<dyn WorkerConnector>,
    server: OnceLock<WorkerServer>,
    target_partitions: usize,
    task_size: usize,
    broadcast_size: usize,
    join_filter_wait: Duration,
    join_reordering: bool,
    statistics: Arc<StatisticsCache>,
    admission: Admission,
    stages: Option<Arc<StageStore>>,
    tables: CubeStoreTables,
}

/// Why a query has to run again.
#[derive(Clone, Copy, PartialEq)]
enum Lost {
    /// A worker doesn't answer anymore.
    Worker,
    /// All workers answer the router, but a connection between two nodes broke.
    Connection,
    /// The process of the query on a worker ended. The router doesn't run such a query itself: it could
    /// end the same way.
    Process,
    /// The file with the kept result of a stage isn't there, or the disk has no space for a result
    /// that several stages read.
    KeptResult,
    /// Compaction replaced files or chunks of a Cube Store table before they were read.
    Rows,
    /// A file of a Hive table was deleted or replaced after it was listed.
    File,
}

/// The attempts to run a query so far.
struct Attempts {
    /// The number of the current one.
    current: usize,
    /// Whether one of them lost its process, even if it lost a worker too.
    lost_process: bool,
}

impl Attempts {
    fn new() -> Self {
        Self {
            current: 1,
            lost_process: false,
        }
    }

    fn is_last(&self) -> bool {
        self.current >= MAX_ATTEMPTS
    }

    fn record(&mut self, error: &DataFusionError) {
        self.lost_process |= is_lost_process(error);
    }

    /// The router doesn't run a query that lost its process: it could end the same way.
    fn can_run(&self, plan: &Arc<dyn ExecutionPlan>) -> bool {
        !self.lost_process || plan.is::<DistributedExec>()
    }

    /// Workers that all answer but lose each other would lose each other again.
    fn moves_to_router(&self, lost: Lost) -> bool {
        lost == Lost::Connection && self.is_last() && !self.lost_process
    }
}

/// Threads of Iceberg queries. They are apart from those of the metastore and the cluster, which
/// have to answer in time whatever queries run.
pub(crate) struct QueryRuntime(Option<tokio::runtime::Runtime>);

impl QueryRuntime {
    fn new(threads: usize, name: &str, nice: Option<i32>) -> Result<Self, CubeError> {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder
            .worker_threads(threads)
            .thread_name(name)
            .thread_stack_size(THREAD_STACK_SIZE)
            .enable_all();
        if let Some(nice) = nice {
            builder.on_thread_start(move || renice_thread(nice));
        }
        Ok(Self(Some(builder.build()?)))
    }

    fn get(&self) -> Result<&tokio::runtime::Runtime, CubeError> {
        self.0
            .as_ref()
            .ok_or_else(|| CubeError::internal("Iceberg runtime is shut down".to_string()))
    }

    /// Runs on the query threads and stops when the returned handle is dropped.
    fn spawn<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<AbortOnDropHandle<T>, CubeError> {
        Ok(AbortOnDropHandle::new(
            self.get()?.spawn(future.in_current_span()),
        ))
    }
}

impl Drop for QueryRuntime {
    fn drop(&mut self) {
        // Dropping a runtime inside another one panics, unless it does not wait for its threads.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl Engine {
    fn new(
        meta_store: Arc<dyn MetaStore>,
        config: &dyn ConfigObj,
        connector: Arc<dyn WorkerConnector>,
        own: Arc<OwnStorage>,
        stages: Option<Arc<StageStore>>,
        files: Option<Arc<FileCache>>,
        tables: CubeStoreTables,
        workers: Workers,
    ) -> Result<Self, CubeError> {
        let settings = process_settings(config);
        let spill_dir = match &settings.spill_dir {
            Some(dir) => SpillDir::create(dir)?,
            None => SpillDir::create(&config.data_dir().join("iceberg-spill"))?,
        };
        let memory_pool =
            TrackConsumersPool::new(SharedPool::new(settings.memory_limit), TOP_CONSUMERS);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(memory_pool))
            .with_temp_file_path(&spill_dir.path)
            .with_max_temp_directory_size(settings.max_spill_size as u64)
            .build_arc()?;
        // The router runs no selects that these could slow down.
        let nice = (!is_router(config)).then_some(settings.nice);
        let runtime = QueryRuntime::new(settings.target_partitions.max(1), "iceberg-query", nice)?;
        // Not in the span of the query that starts the engine, which would never end.
        let spill_usage = report_usage(runtime_env.disk_manager.clone());
        let spill_usage = AbortOnDropHandle::new(runtime.get()?.spawn(spill_usage));
        let storage = IcebergStorageFactory::new(
            config.location_allow_local_fs(),
            config.location_allow_hosts().clone(),
            config.location_deny_private_ips(),
        );
        let storage = Arc::new(storage.with_own_storage(own).with_cache(files));
        let catalogs = IcebergCatalogs::new(
            meta_store,
            storage.clone(),
            host_filter(config)?,
            iceberg::Runtime::new(runtime.get()?),
        )?;
        Ok(Self {
            catalogs,
            runtime_env,
            _spill_dir: spill_dir,
            _spill_usage: spill_usage,
            runtime,
            storage,
            workers,
            connector,
            server: OnceLock::new(),
            target_partitions: settings.target_partitions.max(1),
            task_size: settings.task_size,
            broadcast_size: settings.broadcast_size,
            join_filter_wait: settings.join_filter_wait,
            join_reordering: settings.join_reordering,
            statistics: Default::default(),
            admission: Admission::new(settings.memory_limit),
            stages,
            tables,
        })
    }

    fn server(&self) -> Result<&WorkerServer, CubeError> {
        let runtime = self.runtime.get()?;
        Ok(self.server.get_or_init(|| {
            let _guard = runtime.enter();
            WorkerServer::start(
                self.runtime_env.clone(),
                self.storage.clone(),
                iceberg::Runtime::new(runtime),
                self.stages.clone(),
                self.tables.clone(),
                BATCH_SIZE,
                self.connector.clone(),
            )
        }))
    }

    /// `workers` run what they can of the queries of the session.
    fn session(
        &self,
        catalogs: Arc<dyn CatalogProviderList>,
        workers: Option<Arc<QueryWorkers>>,
    ) -> Result<SessionState, CubeError> {
        let mut config = SessionConfig::new()
            .with_target_partitions(self.target_partitions)
            .with_batch_size(BATCH_SIZE)
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(DEFAULT_CATALOG, DEFAULT_SCHEMA);
        let options = config.options_mut();
        options.sql_parser.enable_ident_normalization = false;
        options.explain.show_statistics = true;
        // A join reads a side of up to this size whole, on every node, and doesn't move the other.
        options.optimizer.hash_join_single_partition_threshold = self.broadcast_size;
        options.optimizer.hash_join_single_partition_threshold_rows =
            self.broadcast_size / ASSUMED_ROW_SIZE;
        options.optimizer.use_statistics_registry = true;
        let has_join_filters = !self.join_filter_wait.is_zero();
        // Lets workers exchange filters. The others tell which steps make them.
        options.optimizer.enable_dynamic_filter_pushdown = has_join_filters;
        options.optimizer.enable_join_dynamic_filter_pushdown = has_join_filters;
        // These are never complete, so scans would wait for them in vain, and what they skip
        // depends on the files that were read before.
        options.optimizer.enable_topk_dynamic_filter_pushdown = false;
        options.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        options
            .optimizer
            .hash_join_inlist_pushdown_max_distinct_values = join_filters::MAX_VALUES;
        config.set_extension(Arc::new(JoinFilterWait(self.join_filter_wait)));
        let mut rules = PhysicalOptimizer::new().rules;
        if self.join_reordering {
            // Before the rules that choose how joins run.
            rules.insert(0, Arc::new(JoinOrder));
        }
        if has_join_filters {
            // After the rule that picks the sides of joins, and before those that push filters down.
            let sides = rules
                .iter()
                .position(|rule| rule.name() == "join_selection");
            let sides = sides.map_or(rules.len(), |position| position + 1);
            rules.insert(sides, Arc::new(FilteredGroups));
        }
        let mut analyzer_rules = Analyzer::new().rules;
        // Before and after the rule that makes the types of operands the same.
        analyzer_rules.insert(0, Arc::new(DecimalComparisons));
        analyzer_rules.push(Arc::new(ResolveNumericOps));
        analyzer_rules.push(Arc::new(ExactDecimals { only_wide: false }));
        analyzer_rules.push(Arc::new(CompareIntervalsRule {}));
        let mut logical_rules = Optimizer::new().rules;
        // Before the rule for DISTINCT.
        logical_rules.insert(0, Arc::new(CountWithDistinct));
        let mut builder = QueryPlannerImpl::minimal_session_state_from_final_config_with_runtime(
            config,
            self.runtime_env.clone(),
        )
        .with_catalog_list(catalogs)
        .with_analyzer_rules(analyzer_rules)
        .with_optimizer_rules(logical_rules)
        .with_optimizer_rule(Arc::new(IsNotDistinctFromJoinKeysRule {}))
        .with_statistics_registry(statistics_registry())
        .with_physical_optimizer_rules(rules)
        .with_physical_optimizer_rule(Arc::new(UsefulFilters))
        .with_physical_optimizer_rule(Arc::new(CooperativeJoins))
        .with_physical_optimizer_rule(Arc::new(SpillingAggregates))
        .with_physical_optimizer_rule(Arc::new(DividePartitionedWrites))
        .with_physical_optimizer_rule(Arc::new(SpillingSorts));
        register_functions(&mut builder);
        if let Some(workers) = workers {
            let runtime = iceberg::Runtime::new(self.runtime.get()?);
            let codec = IcebergCodec::new(
                self.storage.clone(),
                runtime,
                self.stages.clone(),
                self.tables.clone(),
            );
            builder = self
                .workers
                .configure(builder, workers, codec, self.task_size)?;
        }
        let mut state = builder.build();
        // The time that NOW() returns in the whole query.
        state.mark_start_execution();
        let started_at = state.execution_props().query_execution_start_time;
        state.register_relation_planner(Arc::new(TableVersions { started_at }))?;
        Ok(state)
    }
}

/// One for each query that a worker can run at once in a process of its own.
fn files_directories(config: &dyn ConfigObj) -> Vec<PathBuf> {
    let count = match is_router(config) {
        true => 1,
        false => config.iceberg_config().places().unwrap_or(1),
    };
    let name = |i| match i {
        1 => file_cache::DIRECTORY.to_string(),
        i => format!("{}-{}", file_cache::DIRECTORY, i),
    };
    (1..=count)
        .map(|i| config.data_dir().join(name(i)))
        .collect()
}

/// Those with files that no query can use anymore: the node ran more queries at once before, or its
/// cache was on.
fn unused_files_directories(config: &dyn ConfigObj) -> std::io::Result<Vec<PathBuf>> {
    let used = match config.iceberg_config().file_cache {
        true => files_directories(config),
        false => Vec::new(),
    };
    let mut unused = Vec::new();
    let entries = match std::fs::read_dir(config.data_dir()) {
        // The node starts for the first time.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(unused),
        entries => entries?,
    };
    for entry in entries {
        let path = entry?.path();
        let name = path.file_name().and_then(|name| name.to_str());
        let number = name.and_then(|name| name.strip_prefix(file_cache::DIRECTORY));
        let is_cache = number.is_some_and(|number| match number.strip_prefix('-') {
            Some(number) => number.parse::<usize>().is_ok(),
            None => number.is_empty(),
        });
        if is_cache && !used.contains(&path) {
            unused.push(path);
        }
    }
    Ok(unused)
}

/// Adds the functions that only this module uses. Workers need them too.
fn register_functions(builder: &mut SessionStateBuilder) {
    let functions = builder.aggregate_functions().get_or_insert_default();
    functions.push(Arc::new(distinct_sketch()));
    let functions = builder.scalar_functions().get_or_insert_default();
    functions.push(bloom_function());
}

fn host_filter(config: &dyn ConfigObj) -> Result<LocationHostFilter, CubeError> {
    LocationHostFilter::new(
        config.location_allow_hosts(),
        config.location_deny_private_ips(),
    )
}

#[derive(Clone)]
struct PlannedQuery {
    /// The statement, by which its workers are picked.
    text: Arc<str>,
    state: SessionState,
    logical: LogicalPlan,
    is_write: bool,
}

/// A query whose rows go to a new table of Cube Store.
pub struct NewTableQuery {
    planned: PlannedQuery,
    columns: Vec<metastore::Column>,
}

impl NewTableQuery {
    pub fn columns(&self) -> &Vec<metastore::Column> {
        &self.columns
    }
}

impl PlannedQuery {
    fn workers(&self) -> Option<Arc<QueryWorkers>> {
        self.state.config().get_extension()
    }
}

impl IcebergServiceImpl {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        remote_fs: Arc<dyn RemoteFs>,
        original_remote_fs: Arc<dyn ExtendedRemoteFs>,
        config: Arc<dyn ConfigObj>,
        connector: Arc<dyn WorkerConnector>,
        cluster: Arc<dyn Cluster>,
        chunk_store: Arc<dyn ChunkDataStore>,
        limits: Arc<ConcurrencyLimits>,
        state: StateTables,
    ) -> Arc<Self> {
        let settings = process_settings(config.as_ref());
        // Without uploads, the metastore would name files that are nowhere.
        let cache_size = if config.upload_to_remote() {
            settings.stage_cache_size as u64
        } else {
            0
        };
        let files = settings.file_cache.then(|| {
            Arc::new(FileCache::new(
                files_directories(config.as_ref()),
                LocalDisk::new(config.as_ref()),
                settings.file_cache_free_percent,
            ))
        });
        let writer = ChunkWriter::new(chunk_store, limits, config.as_ref());
        let workers = Workers::new(
            config.select_workers(),
            connector.clone(),
            settings.memory_limit,
            settings.target_partitions,
        );
        let tables = CubeStoreTables::new(meta_store.clone(), cluster, workers.clone(), writer);
        Arc::new(Self {
            tables,
            state,
            workers,
            files,
            stages: StageStore::new(
                meta_store.clone(),
                remote_fs,
                cache_size,
                settings.stage_cache_ttl,
                settings.stage_cache_min_time,
                SpoolSpace::new(settings.max_spill_size as u64 / 2),
            ),
            meta_store,
            config,
            connector,
            own: OwnStorage::new(original_remote_fs),
            engine: OnceCell::new(),
            #[cfg(not(target_os = "windows"))]
            hosts: OnceCell::new(),
        })
    }

    async fn engine(&self) -> Result<&Engine, CubeError> {
        self.engine
            .get_or_try_init(async || {
                let stages = Some(self.stages.clone()).filter(|stages| stages.is_on());
                let engine = Engine::new(
                    self.meta_store.clone(),
                    self.config.as_ref(),
                    self.connector.clone(),
                    self.own.clone(),
                    stages,
                    self.files.clone(),
                    self.tables.clone(),
                    self.workers.clone(),
                )?;
                // Others do it at their start.
                let is_late = is_subprocess() || hosts_queries(self.config.as_ref());
                if let Some(files) = self.files.clone().filter(|_| is_late) {
                    tokio::spawn(async move { files.maintain(CancellationToken::new()).await });
                }
                Ok(engine)
            })
            .await
    }

    async fn remove_unused_files(&self) {
        match unused_files_directories(self.config.as_ref()) {
            Ok(unused) => {
                for directory in unused {
                    FileCache::remove(directory).await
                }
            }
            Err(e) => log::warn!("Can't look for unused files of Iceberg tables: {}", e),
        }
    }

    async fn open_catalog(&self, name: &str) -> Result<OpenedCatalog, CubeError> {
        let settings = self.source_settings(name).await?;
        self.engine().await?.catalogs.get(name, &settings).await
    }

    /// For statements that change something, which can turn out to be there already.
    async fn open_catalog_to_change(&self, name: &str) -> Result<OpenedCatalog, CubeError> {
        self.check_changes_are_saved(name).await?;
        self.open_catalog(name).await
    }

    async fn check_changes_are_saved(&self, source: &str) -> Result<(), CubeError> {
        if self.source_settings(source).await?.catalog_type == "cubestore" {
            self.meta_store.check_iceberg_changes_are_saved().await?;
        }
        Ok(())
    }

    async fn source_settings(&self, name: &str) -> Result<IcebergCatalogSettings, CubeError> {
        if name == OWN_SOURCE {
            return self.own.catalog_settings();
        }
        let source = self
            .meta_store
            .find_source_by_name(name.to_string())
            .await?
            .ok_or_else(|| {
                CubeError::user(format!(
                    "Iceberg source '{}' is not found. Create it with CREATE SOURCE OR UPDATE.",
                    name
                ))
            })?;
        match source.get_row().source_type() {
            SourceCredentials::Iceberg(settings) => Ok(settings.clone()),
            _ => Err(CubeError::user(format!(
                "Source '{}' is not an iceberg source",
                name
            ))),
        }
    }

    /// Resolves a table that a statement creates or drops.
    async fn open_table_name(
        &self,
        name: &ObjectName,
    ) -> Result<(Arc<dyn Catalog>, TableIdent), CubeError> {
        let (opened, ident) = self.open_name(name).await?;
        Ok((opened.catalog, ident))
    }

    /// Resolves a table or view that a statement creates or drops.
    async fn open_name(&self, name: &ObjectName) -> Result<(OpenedCatalog, TableIdent), CubeError> {
        let source = source_name(name)?.ok_or_else(|| {
            CubeError::user(format!("'{}' is not the name of an iceberg table", name))
        })?;
        let [_, namespace, table] = name.0.as_slice() else {
            return Err(CubeError::internal(format!("Unexpected name '{}'", name)));
        };
        let ident = TableIdent::new(
            parse_namespace(&identifier(namespace)?)?,
            identifier(table)?,
        );
        Ok((self.open_catalog_to_change(&source).await?, ident))
    }

    /// Resolves `source.namespace` if `source` is an Iceberg source.
    async fn open_namespace(
        &self,
        name: &ObjectName,
    ) -> Result<Option<(Arc<dyn Catalog>, NamespaceIdent)>, CubeError> {
        let [source, schema, ..] = name.0.as_slice() else {
            return Ok(None);
        };
        let source = identifier(source)?;
        if source == OWN_SOURCE {
            return Err(CubeError::user(format!(
                "External tables are in the schemas of Cube Store. Use '{}' instead of '{}'.",
                schema, name
            )));
        }
        let found = self.meta_store.find_source_by_name(source.clone()).await?;
        let is_iceberg = found
            .is_some_and(|s| matches!(s.get_row().source_type(), SourceCredentials::Iceberg(_)));
        if !is_iceberg {
            return Ok(None);
        }
        let [_, namespace] = name.0.as_slice() else {
            return Err(CubeError::user(format!(
                "Invalid schema name '{}'. Iceberg schemas are named source.namespace; quote a namespace of several levels: source.\"a.b\"",
                name
            )));
        };
        let namespace = parse_namespace(&identifier(namespace)?)?;
        let opened = self.open_catalog_to_change(&source).await?;
        Ok(Some((opened.catalog, namespace)))
    }

    async fn plan(
        &self,
        statement: Statement,
        inline_tables: &InlineTables,
    ) -> Result<PlannedQuery, CubeError> {
        let catalogs = self.open_catalogs(source_names(&statement)?).await?;
        let local = self.local_catalog(inline_tables, None)?;
        catalogs.register_catalog(DEFAULT_CATALOG.to_string(), local);
        self.plan_with(statement, Arc::new(catalogs)).await
    }

    /// The tables of names without a source. `target` is the table that the statement changes.
    fn local_catalog(
        &self,
        inline_tables: &InlineTables,
        target: Option<IcebergTable>,
    ) -> Result<Arc<dyn CatalogProvider>, CubeError> {
        let inline = MemorySchemaProvider::new();
        for table in inline_tables {
            let provider = InlineTableProvider::new(table.id, table.data.clone(), vec![table.id]);
            inline.register_table(table.name.clone(), Arc::new(provider))?;
        }
        if let Some(target) = target {
            inline.register_table(TARGET.to_string(), Arc::new(target))?;
        }
        let tables = self.tables.clone();
        let catalog =
            LocalCatalog::new(DEFAULT_SCHEMA, Arc::new(inline), tables, self.state.clone());
        Ok(Arc::new(catalog))
    }

    async fn open_catalogs(
        &self,
        names: BTreeSet<String>,
    ) -> Result<MemoryCatalogProviderList, CubeError> {
        let catalogs = MemoryCatalogProviderList::new();
        for name in names {
            let catalog = self.open_query_catalog(&name).await?;
            catalogs.register_catalog(name, Arc::new(catalog));
        }
        Ok(catalogs)
    }

    async fn open_query_catalog(&self, name: &str) -> Result<QueryCatalog, CubeError> {
        let settings = self.source_settings(name).await?;
        let engine = self.engine().await?;
        let opened = engine.catalogs.get(name, &settings).await?;
        // Only the hash goes on, because the settings have secrets.
        let key = hash(&[name.as_bytes(), &serde_json::to_vec(&settings)?]).into_bytes();
        Ok(QueryCatalog::new(
            name.to_string(),
            key.into(),
            opened,
            engine.storage.clone(),
        ))
    }

    async fn plan_with(
        &self,
        mut statement: Statement,
        catalogs: Arc<dyn CatalogProviderList>,
    ) -> Result<PlannedQuery, CubeError> {
        rewrite_grouping_sets(&mut statement)?;
        let engine = self.engine().await?;
        let text: Arc<str> = statement.to_string().into();
        let is_write = matches!(statement, Statement::Insert(_));
        // Boxed, because most statements have no views, but all would need the stack for them.
        let views_read_metadata = Box::pin(self.plan_views(&statement, &catalogs)).await?;
        let workers = if views_read_metadata || reads_metadata_tables(&statement) {
            None
        } else {
            self.query_workers(&text, None).await?
        };
        let state = engine.session(catalogs, workers)?;
        keep_digits(&mut statement);
        let task = engine.runtime.spawn(async move {
            let statement = DFStatement::Statement(Box::new(statement));
            let logical = poll_on_large_stack(state.statement_to_plan(statement)).await?;
            views::limits::check_statement_plan(&logical)?;
            let logical = order_grouping_sets(logical)?;
            Ok::<_, DataFusionError>(PlannedQuery {
                text,
                state,
                logical,
                is_write,
            })
        })?;
        task.await?.map_err(query_error)
    }

    /// The columns of the rows that the query returns. Until the plan is analyzed, a `UNION` has the
    /// types of its first branch, even if that one has only a `NULL` for a column.
    async fn stored_rows(&self, query: &PlannedQuery) -> Result<DFSchemaRef, CubeError> {
        let engine = self.engine().await?;
        let PlannedQuery { state, logical, .. } = query.clone();
        let task = engine.runtime.spawn(async move {
            on_large_stack(|| {
                let options = state.config_options();
                let analyzed = state
                    .analyzer()
                    .execute_and_check(logical, options, |_, _| {})?;
                Ok::<_, DataFusionError>(analyzed.schema().clone())
            })
        })?;
        task.await?.map_err(query_error)
    }

    async fn query_workers(
        &self,
        query: &Arc<str>,
        previous: Option<Arc<QueryWorkers>>,
    ) -> Result<Option<Arc<QueryWorkers>>, CubeError> {
        let engine = self.engine().await?;
        if engine.workers.is_empty() {
            return Ok(None);
        }
        let query = query.clone();
        let service = engine.workers.clone();
        // Connections belong to the threads that open them.
        let task = engine
            .runtime
            .spawn(async move { service.for_query(&query, previous.as_deref()).await })?;
        Ok(task.await?)
    }

    /// Plans a query and starts to run it. `start` has to return before anyone sees results, because
    /// the query runs again if it loses a worker until then.
    async fn run<T, F>(
        &self,
        mut query: PlannedQuery,
        start: fn(Arc<dyn ExecutionPlan>, Arc<TaskContext>) -> F,
    ) -> Result<(T, Admitted), CubeError>
    where
        T: Send + 'static,
        F: Future<Output = datafusion::error::Result<T>> + Send + 'static,
    {
        let engine = self.engine().await?;
        let mut attempts = Attempts::new();
        let mut last_error = None;
        let mut reuse = true;
        let mut place = None;
        let first_arrived = Instant::now();
        loop {
            let mut planned = query.clone();
            if let Some(workers) = planned.workers().filter(|_| planned.is_write) {
                workers.run_as_jobs(&mut planned.state)?;
            }
            let statistics = engine.statistics.clone();
            let planning = engine.runtime.spawn(async move {
                create_physical_plan(planned.state, &planned.logical, statistics).await
            })?;
            let (mut plan, context) = planning.await?.map_err(query_error)?;
            if !attempts.can_run(&plan) {
                if let Some(error) = last_error.take() {
                    // Too few workers are left.
                    return Err(query_error(error));
                }
            }
            if let Some(stages) = engine
                .stages
                .clone()
                .filter(|_| plan.is::<DistributedExec>())
            {
                let lookup = async move { materialize_stages(plan, &stages, reuse).await };
                plan = engine.runtime.spawn(lookup)?.await??;
            }
            let workers = query.workers().filter(|_| plan.is::<DistributedExec>());
            let needed = match &workers {
                Some(workers) => workers.needed_places(&plan)?,
                None => NeededPlaces {
                    workers: Vec::new(),
                    shares_memory: true,
                },
            };
            // Another plan can need other workers.
            let kept = place.take().filter(|p: &Admitted| p.covers(&needed));
            let admitted = match kept {
                Some(admitted) => admitted,
                None => {
                    let arrived = Instant::now();
                    let places = match &workers {
                        Some(workers) => {
                            let turn = turn_of(&plan, first_arrived, self.timeout() / 2);
                            let places = workers.take_places(&needed.workers, query.is_write, turn);
                            Some(places.await?)
                        }
                        None => None,
                    };
                    let mut admitted = Admitted::on_workers(needed.workers, places);
                    if needed.shares_memory {
                        let memory = engine.admission.admit(&plan, query.is_write).await?;
                        admitted = admitted.with(memory);
                    }
                    if arrived.elapsed() > MAX_PLAN_AGE && reads_tables(plan.as_ref()) {
                        // Compaction may have moved the rows that the plan reads.
                        place = Some(admitted);
                        continue;
                    }
                    admitted
                }
            };
            if let Some(workers) = &workers {
                workers.stay_on(admitted.workers());
            }
            let started = async move {
                open_tables(plan.as_ref());
                start(plan, context).await
            };
            let error = match engine.runtime.spawn(started)?.await? {
                Ok(started) => return Ok((started, admitted)),
                Err(error) => error,
            };
            attempts.record(&error);
            let lost = match workers {
                _ if !attempts.is_last() && is_moved(&error) => Some(Lost::Rows),
                _ if is_lost_file(&error) => {
                    let runs_again = !attempts.is_last() && forget_files(&query.logical).await?;
                    runs_again.then_some(Lost::File)
                }
                Some(_) if reuse && is_missing_file(&error) => Some(Lost::KeptResult),
                Some(workers) if !attempts.is_last() => self.lost(&error, workers).await?,
                _ => None,
            };
            let Some(lost) = lost else {
                return Err(query_error(error));
            };
            log::warn!(
                "Running an Iceberg query again, it lost a worker, a kept result, rows or a file: {}",
                error
            );
            if lost == Lost::Rows {
                place = Some(admitted);
            } else {
                // Others can run while this one waits.
                drop(admitted);
            }
            if lost == Lost::KeptResult {
                // Others may be gone or lack space too.
                reuse = false;
            } else {
                tokio::time::sleep(jittered(RETRY_INTERVAL * attempts.current as u32)).await;
                attempts.current += 1;
            }
            let had_workers = query.workers().is_some();
            let workers = if !had_workers || attempts.moves_to_router(lost) {
                None
            } else {
                self.query_workers(&query.text, query.workers()).await?
            };
            last_error = Some(error);
            let started_at = query.state.execution_props().query_execution_start_time;
            query.state = engine.session(query.state.catalog_list().clone(), workers)?;
            // NOW() is a part of what identifies the results of the tasks that were done.
            query.state.execution_props_mut().query_execution_start_time = started_at;
        }
    }

    /// What a query failed for, if it's not its own fault.
    async fn lost(
        &self,
        error: &DataFusionError,
        workers: Arc<QueryWorkers>,
    ) -> Result<Option<Lost>, CubeError> {
        let is_own_fault = matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
                | DataFusionError::Plan(_)
                | DataFusionError::SchemaError(_, _)
                | DataFusionError::SQL(_, _)
                | DataFusionError::NotImplemented(_)
        );
        if is_own_fault {
            return Ok(None);
        }
        let engine = self.engine().await?;
        let service = engine.workers.clone();
        let task = engine
            .runtime
            .spawn(async move { service.lost_any(&workers).await })?;
        if task.await? {
            return Ok(Some(Lost::Worker));
        }
        if is_lost_process(error) {
            return Ok(Some(Lost::Process));
        }
        // A worker that is back already doesn't have the query anymore.
        Ok(is_disconnected(error).then_some(Lost::Connection))
    }

    /// Runs a planned insert to its end.
    async fn insert(&self, planned: PlannedQuery) -> Result<DataFrame, CubeError> {
        let target = insert_target(&planned.logical)?;
        // Others can run during the commit, which needs no worker.
        let (written, _) = self.run(planned, WrittenFiles::write).await?;
        // Never runs twice: a commit that fails may have been stored.
        let commit = async move { written.append_to(&target).await };
        let rows = self.engine().await?.runtime.spawn(commit)?.await?;
        rows.map(count_of)
            .map_err(|e| CubeError::user(e.to_string()))
    }

    async fn find_branch(
        &self,
        catalogs: &dyn CatalogProviderList,
        name: &ObjectName,
        branch: &str,
    ) -> Result<IcebergTable, CubeError> {
        let runtime = iceberg::Runtime::new(self.engine().await?.runtime.get()?);
        let table = find_table(catalogs, name).await?;
        table.on_branch(branch, runtime).map_err(query_error)
    }

    /// Runs an insert into a branch. The table goes by another name in the statement, so that other
    /// references to it read the main branch.
    async fn insert_into_branch(
        &self,
        mut insert: Insert,
        branch: &str,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError> {
        let TableObject::TableName(name) = insert.table.clone() else {
            return Err(CubeError::internal("No table to insert into".to_string()));
        };
        let sources = source_names(&Statement::Insert(insert.clone()))?;
        let catalogs = self.open_catalogs(sources).await?;
        let target = self.find_branch(&catalogs, &name, branch).await?;
        insert.table = TableObject::TableName(Ident::with_quote('"', TARGET).into());
        let local = self.local_catalog(inline_tables, Some(target))?;
        catalogs.register_catalog(DEFAULT_CATALOG.to_string(), local);
        let planned = self
            .plan_with(Statement::Insert(insert), Arc::new(catalogs))
            .await?;
        self.insert(planned).await
    }

    /// Runs a statement that changes rows. Others can change the same rows in the meantime, and then
    /// it runs again on what they left.
    async fn change_rows(
        &self,
        statement: Statement,
        branch: &str,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError> {
        let mut attempt = 1;
        loop {
            let (change, planned) = self
                .plan_change(statement.clone(), branch, inline_tables)
                .await?;
            // Others can run during the commit, which needs no worker.
            let (changes, _) = self.run(planned, WrittenChanges::gather).await?;
            let commit = async move { change.commit(changes).await };
            match self.engine().await?.runtime.spawn(commit)?.await? {
                Ok(rows) => return Ok(count_of(rows)),
                Err(CommitError::Conflict(reason)) if attempt < MAX_CHANGE_ATTEMPTS => {
                    log::info!("Running a change of an Iceberg table again: {}", reason);
                    tokio::time::sleep(jittered(RETRY_INTERVAL * attempt as u32)).await;
                    attempt += 1;
                }
                Err(e) => return Err(CubeError::user(e.to_string())),
            }
        }
    }

    async fn plan_change(
        &self,
        statement: Statement,
        branch: &str,
        inline_tables: &InlineTables,
    ) -> Result<(Change, PlannedQuery), CubeError> {
        let name = changed_table(&statement).cloned();
        let name = name.ok_or_else(|| CubeError::internal("No table to change".to_string()))?;
        if let Some(source) = source_name(&name)? {
            self.check_changes_are_saved(&source).await?;
        }
        let catalogs = self.open_catalogs(source_names(&statement)?).await?;
        let target = self.find_branch(&catalogs, &name, branch).await?;
        let state = self
            .engine()
            .await?
            .session(Arc::new(MemoryCatalogProviderList::new()), None)?;
        let (mut change, query) = Change::new(statement, target, |name| is_volatile(&state, name))?;
        let local = self.local_catalog(inline_tables, Some(change.target().clone()))?;
        catalogs.register_catalog(DEFAULT_CATALOG.to_string(), local);
        let planned = self
            .plan_with(Statement::Query(query), Arc::new(catalogs))
            .await?;
        let logical = change.plan(planned.logical).map_err(query_error)?;
        let planned = PlannedQuery {
            logical,
            is_write: true,
            ..planned
        };
        Ok((change, planned))
    }

    async fn create_table(
        &self,
        statement: CreateTable,
        inline_tables: &InlineTables,
        deadline: Instant,
    ) -> Result<DataFrame, CubeError> {
        let purge = is_in_own_source(&statement.name);
        let created = Box::pin(self.create_empty_table(statement, inline_tables));
        let Some((catalog, table, query)) = self.write_until(deadline, created).await? else {
            return Ok(DataFrame::empty());
        };
        let ident = table.identifier().clone();
        let created = table.metadata_ref();
        let inserted = self
            .write_until(deadline, async {
                let planned = insert_into_new_table(query, catalog.clone(), table)?;
                Box::pin(self.insert(planned)).await
            })
            .await;
        let Err(mut error) = inserted else {
            return inserted;
        };
        let dropped = drop_if_unused(catalog.as_ref(), &ident, &created, purge);
        let drop_error = match tokio::time::timeout(CLEANUP_TIMEOUT, dropped).await {
            Ok(Ok(true)) => return Err(error),
            Ok(Ok(false)) => {
                error.message = format!(
                    "{}. The iceberg table '{}' was kept, because it has rows or another statement created it. Check it before you repeat the statement.",
                    error.message.trim_end_matches('.'),
                    ident
                );
                return Err(error);
            }
            Ok(Err(e)) => e.to_string(),
            Err(e) => e.to_string(),
        };
        log::warn!(
            "Unable to drop iceberg table '{}' after its query failed: {}",
            ident,
            drop_error
        );
        error.message = format!(
            "{}. The new iceberg table '{}' could not be removed. Drop it before you repeat the statement.",
            error.message.trim_end_matches('.'),
            ident
        );
        Err(error)
    }

    /// Creates a table and returns it with the query whose result goes there, if there is one.
    async fn create_empty_table(
        &self,
        mut statement: CreateTable,
        inline_tables: &InlineTables,
    ) -> Result<Option<(Arc<dyn Catalog>, Table, PlannedQuery)>, CubeError> {
        let (catalog, ident) = self.open_table_name(&statement.name).await?;
        check_new_name(&ident)?;
        if statement.if_not_exists && catalog.table_exists(&ident).await.map_err(catalog_error)? {
            return Ok(None);
        }
        if is_in_own_source(&statement.name) {
            ddl::check_has_no_location(&statement)?;
            self.prepare_own_schema(catalog.as_ref(), &ident).await?;
        }
        if let Some(metadata_location) = ddl::metadata_location(&statement)? {
            let registered = catalog.register_table(&ident, metadata_location).await;
            return match registered {
                Err(e) if statement.if_not_exists && e.kind() == ErrorKind::TableAlreadyExists => {
                    Ok(None)
                }
                registered => {
                    let table = registered.map_err(catalog_error)?;
                    check_registered_table(catalog.as_ref(), &table).await?;
                    Ok(None)
                }
            };
        }
        let query = match statement.query.take() {
            Some(query) => Some(Box::pin(self.plan(Statement::Query(query), inline_tables)).await?),
            None => None,
        };
        let rows = match &query {
            Some(query) => Some(Box::pin(self.stored_rows(query)).await?),
            None => None,
        };
        let creation = ddl::table_creation(
            &statement,
            ident.name().to_string(),
            rows.as_ref().map(|rows| rows.as_arrow()),
        )?;
        let created = if creation.location.is_some() {
            let namespace = ident.namespace().clone();
            self.create_table_in_location(&statement.name, catalog.clone(), namespace, creation)
                .await?
        } else {
            catalog.create_table(ident.namespace(), creation).await
        };
        let table = match created {
            Err(e) if statement.if_not_exists && e.kind() == ErrorKind::TableAlreadyExists => {
                return Ok(None)
            }
            created => created.map_err(catalog_error)?,
        };
        Ok(query.map(|query| (catalog, table, query)))
    }

    /// Creates a table whose location the statement chose, unless there are files of others.
    async fn create_table_in_location(
        &self,
        name: &ObjectName,
        catalog: Arc<dyn Catalog>,
        namespace: NamespaceIdent,
        creation: TableCreation,
    ) -> Result<iceberg::Result<Table>, CubeError> {
        let engine = self.engine().await?;
        let storage = engine.storage.clone();
        let source = source_name(name)?.unwrap_or_default();
        let settings = self.open_catalog(&source).await?.storage;
        if let (Some(config), Some(location)) = (&settings, &creation.location) {
            let checked = check_new_location(&storage, config, location, None).await;
            let ident = TableIdent::new(namespace.clone(), creation.name.clone());
            // The files can be those of the table itself, which the catalog says then.
            if let Err(e) = checked {
                if !catalog.table_exists(&ident).await.map_err(catalog_error)? {
                    return Err(CubeError::user(e.to_string()));
                }
            }
        }
        // Some catalogs give access to a location only after they created the table. A statement
        // that runs out of time must not leave the table there without the check.
        let started_at = Utc::now().timestamp_millis();
        let create = async move {
            let table = match catalog.create_table(&namespace, creation).await {
                Ok(table) => table,
                Err(e) => return Ok(Err(e)),
            };
            keep_if_alone(&storage, catalog.as_ref(), &table, started_at).await?;
            Ok(Ok(table))
        };
        tokio::spawn(create.in_current_span()).await?
    }

    /// The schemas of Cube Store are there for external tables too. The two kinds of tables share
    /// their names.
    async fn prepare_own_schema(
        &self,
        catalog: &dyn Catalog,
        ident: &TableIdent,
    ) -> Result<(), CubeError> {
        let namespace = ident.namespace();
        let schema = namespace.as_ref().join(".");
        if has_table(self.meta_store.as_ref(), &schema, ident.name()).await? {
            return Err(CubeError::user(format!(
                "Cube Store already has a table '{}.{}' that is not an iceberg table",
                schema,
                ident.name()
            )));
        }
        if !self.has_schema(&schema).await? {
            return Err(CubeError::user(format!(
                "Schema '{}' does not exist. Create it with CREATE SCHEMA.",
                schema
            )));
        }
        let exists = catalog.namespace_exists(namespace).await;
        if exists.map_err(catalog_error)? {
            return Ok(());
        }
        match catalog.create_namespace(namespace, HashMap::new()).await {
            Err(e) if e.kind() == ErrorKind::NamespaceAlreadyExists => Ok(()),
            created => created.map(|_| ()).map_err(catalog_error),
        }
    }

    async fn has_schema(&self, name: &str) -> Result<bool, CubeError> {
        let schemas = self.meta_store.get_schemas().await?;
        Ok(schemas.iter().any(|s| s.get_row().get_name() == name))
    }

    /// Drops the namespace of the external tables in a Cube Store schema. Returns whether there is
    /// nothing else to drop.
    async fn drop_own_namespace(&self, schema: &ObjectNamePart) -> Result<bool, CubeError> {
        let schema = identifier(schema)?;
        let Ok(namespace) = parse_namespace(&schema) else {
            return Ok(false);
        };
        self.meta_store.check_iceberg_changes_are_saved().await?;
        let dropped = self
            .meta_store
            .drop_iceberg_namespace(OWN_SOURCE.to_string(), namespace.clone().inner())
            .await?;
        match dropped {
            Ok(_) => Ok(!self.has_schema(&schema).await?),
            Err(IcebergCatalogError::NamespaceNotFound) => Ok(false),
            Err(_) => {
                let tables = self
                    .meta_store
                    .iceberg_tables(OWN_SOURCE.to_string(), namespace.inner())
                    .await?;
                // The schema `a.b` is in the namespace of the schema `a`, but not in the schema.
                if tables.map_or(true, |tables| tables.is_empty()) {
                    return Ok(false);
                }
                Err(CubeError::user(format!(
                    "Schema '{}' contains external tables or views and cannot be deleted",
                    schema
                )))
            }
        }
    }

    async fn drop_tables(
        &self,
        names: Vec<ObjectName>,
        if_exists: bool,
        purge: bool,
    ) -> Result<DataFrame, CubeError> {
        // A name that is wrong is found before any table is gone.
        let mut tables = Vec::with_capacity(names.len());
        let values = |name: &ObjectName| {
            let idents = name.0.iter().map(ObjectNamePart::as_ident);
            idents
                .map(|ident| ident.map(|ident| ident.value.clone()))
                .collect_vec()
        };
        for name in names.iter().unique_by(|name| values(name)) {
            // External tables that exist have the source in their name by now.
            if let [schema, table] = name.0.as_slice() {
                let (schema, table) = (identifier(schema)?, identifier(table)?);
                if has_table(self.meta_store.as_ref(), &schema, &table).await? {
                    return Err(CubeError::user(format!(
                        "'{}' is not an iceberg table. Drop it in a statement of its own.",
                        name
                    )));
                }
                if if_exists {
                    continue;
                }
                return Err(CubeError::user(format!("Table '{}' does not exist", name)));
            }
            let (opened, ident) = self.open_name(name).await?;
            let catalog = opened.catalog.clone();
            let exists = match catalog.table_exists(&ident).await {
                Err(e) if if_exists && is_missing(e.kind()) => false,
                exists => exists.map_err(catalog_error)?,
            };
            if !exists {
                if views::is_view(&opened, &ident).await {
                    return Err(CubeError::user(format!(
                        "'{}' is a view. Drop it with DROP VIEW.",
                        name
                    )));
                }
                if if_exists {
                    continue;
                }
                return Err(CubeError::user(format!(
                    "Iceberg table '{}' does not exist",
                    ident
                )));
            }
            // Nobody else knows the files.
            let purge = purge || is_in_own_source(name);
            tables.push((catalog, ident, purge));
        }
        for (catalog, ident, purge) in tables {
            let dropped = if purge {
                catalog.purge_table(&ident).await
            } else {
                catalog.drop_table(&ident).await
            };
            match dropped {
                Err(e) if if_exists && is_missing(e.kind()) => {}
                dropped => dropped.map_err(catalog_error)?,
            }
        }
        Ok(DataFrame::empty())
    }

    async fn alter_table(
        &self,
        name: &ObjectName,
        if_exists: bool,
        alteration: TableAlteration,
        deadline: Instant,
    ) -> Result<(), CubeError> {
        let Some((catalog, table)) = self.find_table_to_change(name, if_exists).await? else {
            return Ok(());
        };
        let is_own = is_in_own_source(name);
        if let TableAlteration::Rename(new_name) = &alteration {
            let new_ident = new_ident(name, table.identifier(), new_name)?;
            if is_own {
                self.prepare_own_schema(catalog.as_ref(), &new_ident)
                    .await?;
            }
            // Some catalogs do it in steps, which a timeout must not come between.
            let rename =
                async move { rename_table(catalog.as_ref(), &table, &new_ident, deadline).await };
            return tokio::spawn(rename.in_current_span()).await?;
        }
        commit_metadata(catalog.as_ref(), table, |table| {
            change_metadata(table, &alteration, is_own)
        })
        .await?;
        Ok(())
    }

    /// Finds the table of a statement that changes tables of Iceberg only. Returns nothing if
    /// there is none and that is fine.
    async fn find_table_to_change(
        &self,
        name: &ObjectName,
        if_exists: bool,
    ) -> Result<Option<(Arc<dyn Catalog>, Table)>, CubeError> {
        // External tables that exist have the source in their name by now.
        if let [schema, table] = name.0.as_slice() {
            let (schema, table) = (identifier(schema)?, identifier(table)?);
            if has_table(self.meta_store.as_ref(), &schema, &table).await? {
                return Err(CubeError::user(format!(
                    "Only iceberg tables can be changed. '{}' is not one",
                    name
                )));
            }
            if if_exists {
                return Ok(None);
            }
            return Err(CubeError::user(format!("Table '{}' does not exist", name)));
        }
        let (opened, ident) = self.open_name(name).await?;
        let catalog = opened.catalog.clone();
        if is_metadata_table(ident.name()) {
            return Err(CubeError::user(format!("'{}' can't be changed", name)));
        }
        let table = match catalog.load_table(&ident).await {
            Err(_) if views::is_view(&opened, &ident).await => {
                return Err(views::is_not_a_table(name))
            }
            Err(e) if is_missing(e.kind()) && if_exists => return Ok(None),
            Err(e) if is_missing(e.kind()) => {
                return Err(CubeError::user(format!(
                    "Iceberg table '{}' does not exist",
                    ident
                )))
            }
            table => table.map_err(catalog_error)?,
        };
        Ok(Some((catalog, table)))
    }

    async fn truncate(&self, truncate: Truncate) -> Result<DataFrame, CubeError> {
        let (name, if_exists) = truncated_table(&truncate)?;
        if let Some((catalog, table)) = self.find_table_to_change(name, if_exists).await? {
            let truncate = async move { truncate_table(catalog.as_ref(), &table).await };
            let truncated = self.engine().await?.runtime.spawn(truncate)?.await?;
            truncated.map_err(|e| CubeError::user(e.to_string()))?;
        }
        Ok(DataFrame::new(vec![], vec![]))
    }

    /// Counts the distinct values of columns and adds the numbers to the table.
    async fn analyze(&self, statement: Analyze) -> Result<DataFrame, CubeError> {
        let (name, columns) = analyze::target(statement)?;
        let (catalog, _) = self.open_table_name(&name).await?;
        let scan = self
            .plan(analyze::scan(&name)?, &InlineTables::new())
            .await?;
        let counts = match Analysis::plan(scan.logical.clone(), &columns)? {
            Some((analysis, logical)) => {
                let query = PlannedQuery { logical, ..scan };
                let (counted, _admitted) = self.run(query, collect).await?;
                analysis.save(catalog.as_ref(), &counted).await?
            }
            None => Vec::new(),
        };
        Ok(named_counts(["column_name", "distinct_values"], counts))
    }

    /// Writes get as long as an import, which they are the counterpart of.
    fn write_timeout(&self) -> Duration {
        Duration::from_secs(self.config.import_job_timeout())
    }

    async fn write_until<T>(
        &self,
        deadline: Instant,
        write: impl Future<Output = Result<T, CubeError>>,
    ) -> Result<T, CubeError> {
        tokio::time::timeout_at(deadline, write).await.map_err(|_| {
            CubeError::user(format!(
                "The iceberg write did not finish in {} seconds, the limit set by CUBESTORE_IMPORT_JOB_TIMEOUT. Check its outcome before you repeat it: its last step may have been completed.",
                self.write_timeout().as_secs()
            ))
        })?
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.config.query_timeout())
    }
}

/// The part of the memory limit that a query result takes.
#[derive(Clone)]
pub struct ResultMemory {
    held: Arc<MemoryReservation>,
    /// The steps of a query may hold all memory until someone reads what they return, so this much
    /// is always granted.
    granted: usize,
}

impl ResultMemory {
    pub fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        let limit = match pool.memory_limit() {
            MemoryLimit::Finite(limit) => limit,
            _ => usize::MAX,
        };
        Self {
            held: Arc::new(MemoryConsumer::new("query result").register(pool)),
            granted: (limit / 4).min(GATHERED_SIZE),
        }
    }

    pub fn try_grow(&self, bytes: usize) -> Result<(), CubeError> {
        if self.held.size() + bytes <= self.granted {
            self.held.grow(bytes);
            return Ok(());
        }
        self.held.try_grow(bytes).map_err(query_error)
    }

    pub fn shrink(&self, bytes: usize) {
        self.held.shrink(bytes.min(self.held.size()));
    }
}

/// Bytes of the rows in a batch, without the rest of buffers it shares with others.
pub fn batch_size(batch: &RecordBatch) -> usize {
    let columns = batch.columns().iter();
    columns
        .map(|column| {
            let size = column.to_data().get_slice_memory_size();
            size.unwrap_or_else(|_| column.get_array_memory_size())
        })
        .sum()
}

/// Takes a table out of the catalog again if its metadata file is in the wrong place. The built-in
/// catalog checks this itself, others only after they read the file.
async fn check_registered_table(catalog: &dyn Catalog, table: &Table) -> Result<(), CubeError> {
    let path = table.metadata_location_result().map_err(catalog_error)?;
    let Err(error) = check_metadata_directory(table.metadata(), path) else {
        return Ok(());
    };
    let mut message = error.to_string();
    if let Err(e) = catalog.drop_table(table.identifier()).await {
        message = format!(
            "{}. The table '{}' could not be removed. Drop it without PURGE: {}",
            message,
            table.identifier(),
            e
        );
    }
    Err(CubeError::user(message))
}

/// Drops a new table again if there are files of others in its location.
async fn keep_if_alone(
    storage: &IcebergStorageFactory,
    catalog: &dyn Catalog,
    table: &Table,
    started_at: i64,
) -> Result<(), CubeError> {
    let location = table.metadata().location();
    let config = table.file_io().config();
    let check = check_new_location(storage, config, location, table.metadata_location());
    let mut error = match tokio::time::timeout(CLEANUP_TIMEOUT, check).await {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(e)) => CubeError::user(e.to_string()),
        Err(_) => CubeError::user(format!("Listing the files in {} took too long", location)),
    };
    match drop_refused(catalog, table, started_at).await {
        Ok(true) => {}
        // The log has their names. Who knows one could use it to add the table again.
        Ok(false) => {
            error.message = format!(
                "{}. Some metadata files of the new table are left in {}",
                error.message, location
            )
        }
        Err(e) => {
            error.message = format!(
                "{}. The new iceberg table '{}' could not be removed. Drop it without PURGE: {}",
                error.message,
                table.identifier(),
                e
            )
        }
    }
    Err(error)
}

/// Drops a refused table even if others added rows, and deletes its metadata files, or either
/// could be used to delete the files that are there. Returns whether all of these are gone.
async fn drop_refused(
    catalog: &dyn Catalog,
    created: &Table,
    started_at: i64,
) -> iceberg::Result<bool> {
    let ident = created.identifier();
    let mut paths: Vec<_> = created.metadata_location().into_iter().collect();
    let table = match catalog.load_table(ident).await {
        Err(e) if e.kind() == ErrorKind::TableNotFound => None,
        table => Some(table?),
    };
    let table = table.filter(|table| table.metadata().uuid() == created.metadata().uuid());
    if let Some(table) = &table {
        catalog.drop_table(ident).await?;
        let earlier = table.metadata().metadata_log().iter();
        paths.extend(table.metadata_location());
        paths.extend(earlier.map(|version| version.metadata_file.as_str()));
    }
    let mut are_gone = true;
    for path in paths {
        if let Err(e) = delete_new_metadata(created, path, started_at).await {
            log::warn!("Can't delete unused Iceberg metadata {}: {}", path, e);
            are_gone = false;
        }
    }
    Ok(are_gone)
}

/// Drops the empty table that a failed statement created. Others can write to it or replace it
/// while the statement runs, and then it stays and this returns false.
async fn drop_if_unused(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    created: &TableMetadata,
    purge: bool,
) -> iceberg::Result<bool> {
    let table = match catalog.load_table(ident).await {
        Err(e) if e.kind() == ErrorKind::TableNotFound => return Ok(true),
        table => table?,
    };
    let metadata = table.metadata();
    // Rows can also be on another branch than the main one.
    if metadata.uuid() != created.uuid() || metadata.snapshots().next().is_some() {
        return Ok(false);
    }
    if purge {
        return catalog.purge_table(ident).await.map(|_| true);
    }
    match catalog.drop_table(ident).await {
        // Some catalogs always delete the files of a table with it.
        Err(e) if e.kind() == ErrorKind::FeatureUnsupported => catalog.purge_table(ident).await?,
        dropped => dropped?,
    }
    Ok(true)
}

/// Removes the order of the rows, if it doesn't decide which rows there are.
fn drop_order(query: &mut Query) {
    if query.limit_clause.is_some() || query.fetch.is_some() || !query.pipe_operators.is_empty() {
        return;
    }
    match query.body.as_mut() {
        SetExpr::Select(select) if matches!(select.distinct, Some(Distinct::On(_))) => {}
        // A query in parentheses.
        SetExpr::Query(inner) => {
            query.order_by = None;
            drop_order(inner);
        }
        _ => query.order_by = None,
    }
}

/// Scans of a query with joins read the statistics of their tables, which can take longer than
/// planning the files. Other queries have nothing to choose by them.
async fn create_physical_plan(
    mut state: SessionState,
    logical: &LogicalPlan,
    statistics: Arc<StatisticsCache>,
) -> datafusion::error::Result<(Arc<dyn ExecutionPlan>, Arc<TaskContext>)> {
    let logical = state.optimize(logical)?;
    let mut has_joins = false;
    logical.apply_with_subqueries(|step| {
        has_joins |= matches!(step, LogicalPlan::Join(_));
        Ok(TreeNodeRecursion::Continue)
    })?;
    if has_joins {
        state.config_mut().set_extension(statistics.clone());
    }
    let planner = state.query_planner().clone();
    let mut plan = planner.create_physical_plan(&logical, &state).await?;
    if has_joins {
        plan = without_unsent_filters(plan)?;
        load_bounds(&plan, &statistics).await?;
    }
    Ok((plan, state.task_ctx()))
}

/// Plans to store the results of `query` in a table created for them.
fn insert_into_new_table(
    query: PlannedQuery,
    catalog: Arc<dyn Catalog>,
    table: Table,
) -> Result<PlannedQuery, CubeError> {
    let name = table.identifier().to_string();
    let target = IcebergTable::try_new(catalog, table)?;
    let columns = query
        .logical
        .schema()
        .iter()
        .zip(target.schema().fields())
        .map(|((qualifier, from), to)| {
            Expr::Column(Column::from((qualifier, from)))
                .cast_to(to.data_type(), query.logical.schema())
                .map(|e| e.alias(to.name()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let input = LogicalPlanBuilder::from(query.logical)
        .project(columns)?
        .build()?;
    let logical = LogicalPlanBuilder::insert_into(
        input,
        TableReference::bare(name),
        provider_as_source(Arc::new(target)),
        InsertOp::Append,
    )?
    .build()?;
    Ok(PlannedQuery {
        logical,
        is_write: true,
        ..query
    })
}

/// Loads the table that a statement changes. Other references to it see the same snapshot.
async fn find_table(
    catalogs: &dyn CatalogProviderList,
    name: &ObjectName,
) -> Result<IcebergTable, CubeError> {
    let [source, namespace, table] = name.0.as_slice() else {
        return Err(CubeError::user(format!(
            "'{}' is not the name of an iceberg table",
            name
        )));
    };
    let table = identifier(table)?;
    if is_metadata_table(&table) {
        return Err(CubeError::user(format!("'{}' can't be changed", name)));
    }
    let namespace = identifier(namespace)?;
    parse_namespace(&namespace)?;
    let catalog = catalogs.catalog(&identifier(source)?);
    let schema = catalog
        .as_ref()
        .and_then(|catalog| catalog.schema(&namespace));
    let found = match schema {
        Some(schema) => schema.table(&table).await.map_err(query_error)?,
        None => None,
    };
    let Some(found) = found else {
        let ident = TableIdent::new(parse_namespace(&namespace)?, table);
        let catalog = catalog.as_deref().and_then(|c| c.downcast_ref());
        views::check_not_view(catalog, name, &ident).await?;
        return Err(CubeError::user(format!(
            "Iceberg table '{}' is not found",
            name
        )));
    };
    if found.is::<HiveTable>() {
        return Err(CubeError::user(format!(
            "'{}' is a Hive table, which can only be read",
            name
        )));
    }
    let table = found.downcast_ref::<IcebergTable>();
    table
        .cloned()
        .ok_or_else(|| CubeError::internal(format!("'{}' is not an iceberg table", name)))
}

/// The table that a planned insert writes to.
fn insert_target(insert: &LogicalPlan) -> Result<IcebergTable, CubeError> {
    if let LogicalPlan::Dml(insert) = insert {
        let provider = source_as_provider(&insert.target)?;
        if let Some(table) = provider.downcast_ref::<IcebergTable>() {
            return Ok(table.clone());
        }
        if provider.is::<HiveTable>() {
            return Err(CubeError::user(format!(
                "'{}' is a Hive table, which can only be read",
                insert.table_name
            )));
        }
    }
    Err(CubeError::internal(
        "An insert has no iceberg table".to_string(),
    ))
}

/// The result of a statement that changes rows.
fn count_of(rows: u64) -> DataFrame {
    let column = metastore::Column::new("count".to_string(), metastore::ColumnType::Int, 0);
    let rows = i64::try_from(rows).unwrap_or(i64::MAX);
    DataFrame::new(vec![column], vec![Row::new(vec![TableValue::Int(rows)])])
}

fn named_counts<N: ToString, C: TryInto<i64>>(
    columns: [&str; 2],
    counts: impl IntoIterator<Item = (N, C)>,
) -> DataFrame {
    let types = [metastore::ColumnType::String, metastore::ColumnType::Int];
    let columns = columns.into_iter().zip(types).enumerate();
    let columns = columns.map(|(i, (name, t))| metastore::Column::new(name.to_string(), t, i));
    let rows = counts.into_iter().map(|(name, count)| {
        Row::new(vec![
            TableValue::String(name.to_string()),
            TableValue::Int(count.try_into().unwrap_or(i64::MAX)),
        ])
    });
    DataFrame::new(columns.collect(), rows.collect())
}

fn identifier(part: &ObjectNamePart) -> Result<String, CubeError> {
    match part.as_ident() {
        Some(ident) => Ok(ident.value.clone()),
        None => Err(CubeError::user(format!("Invalid name '{}'", part))),
    }
}

/// Where a table goes that gets the name `new_name`.
fn new_ident(
    name: &ObjectName,
    ident: &TableIdent,
    new_name: &ObjectName,
) -> Result<TableIdent, CubeError> {
    let namespace = |part| parse_namespace(&identifier(part)?);
    let new_ident = match new_name.0.as_slice() {
        [table] => TableIdent::new(ident.namespace().clone(), identifier(table)?),
        [schema, table] => TableIdent::new(namespace(schema)?, identifier(table)?),
        [source, schema, table] => {
            if Some(identifier(source)?) != source_name(name)? {
                return Err(CubeError::user(format!(
                    "'{}' can't be renamed to '{}', because a table can't move to another source",
                    name, new_name
                )));
            }
            TableIdent::new(namespace(schema)?, identifier(table)?)
        }
        _ => {
            return Err(CubeError::user(format!(
                "Invalid table name '{}'",
                new_name
            )))
        }
    };
    check_new_name(&new_ident)?;
    Ok(new_ident)
}

fn check_new_name(ident: &TableIdent) -> Result<(), CubeError> {
    if is_metadata_table(ident.name()) {
        return Err(CubeError::user(format!(
            "The name '{}' is reserved for the metadata of a table",
            ident.name()
        )));
    }
    check_not_reserved(ident.namespace())
}

/// `name` is `source.namespace.table`.
fn is_in_own_source(name: &ObjectName) -> bool {
    let source = name.0.first().and_then(|part| part.as_ident());
    source.is_some_and(|source| source.value == OWN_SOURCE)
}

fn catalog_error(error: iceberg::Error) -> CubeError {
    CubeError::user(format!("Iceberg catalog error: {}", error))
}

fn maintenance_error(error: iceberg::Error) -> CubeError {
    CubeError::user(format!("Iceberg maintenance failed: {}", error))
}

/// Sources a statement uses. Refuses names the engine does not resolve.
fn source_names(statement: &Statement) -> Result<BTreeSet<String>, CubeError> {
    let mut names = BTreeSet::new();
    let visited = visit_relations(statement, |relation| match source_name(relation) {
        Ok(name) => {
            names.extend(name);
            ControlFlow::Continue(())
        }
        Err(e) => ControlFlow::Break(e),
    });
    match visited {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(names),
    }
}

/// Metadata tables and those with the state of Cube Store are read by this node only.
fn reads_metadata_tables(statement: &Statement) -> bool {
    visit_relations(statement, |relation| {
        let is_metadata = match relation.0.as_slice() {
            [schema, _] if is_state_schema(schema) => true,
            [.., namespace, table] => {
                namespace
                    .as_ident()
                    .is_some_and(|n| n.value == INFORMATION_SCHEMA)
                    || table
                        .as_ident()
                        .is_some_and(|t| is_metadata_table(&t.value))
            }
            _ => false,
        };
        if is_metadata {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

fn is_state_schema(name: &ObjectNamePart) -> bool {
    let name = name.as_ident();
    name.is_some_and(|n| StateTables::SCHEMAS.contains(&n.value.as_str()))
}

fn source_name(relation: &ObjectName) -> Result<Option<String>, CubeError> {
    match relation.0.as_slice() {
        // An inline table, or one of Cube Store's own.
        [_] | [_, _] => Ok(None),
        [source, _, _] => match source.as_ident() {
            Some(ident) if ident.value != DEFAULT_CATALOG => Ok(Some(ident.value.clone())),
            _ => Err(CubeError::user(format!(
                "Invalid iceberg source name in '{}'",
                relation
            ))),
        },
        _ => Err(CubeError::user(format!(
            "Invalid table name '{}'. Iceberg tables are named source.namespace.table; quote a namespace of several levels: source.\"a.b\".table",
            relation
        ))),
    }
}

/// Tells the errors a user can act on from those of the engine.
fn query_error(error: DataFusionError) -> CubeError {
    match error.find_root() {
        DataFusionError::ResourcesExhausted(message) => CubeError::user(format!(
            "Iceberg query needs more resources than allowed. Raise CUBESTORE_ICEBERG_MEMORY_LIMIT or CUBESTORE_ICEBERG_MAX_SPILL_SIZE, or make the query read less. {}",
            message
        )),
        DataFusionError::Plan(_)
        | DataFusionError::SchemaError(_, _)
        | DataFusionError::SQL(_, _)
        // Values that the query or the table doesn't allow. Failures of storage are `External`.
        | DataFusionError::Execution(_)
        | DataFusionError::NotImplemented(_) => CubeError::user(error.strip_backtrace()),
        _ if is_lost_process(&error) => CubeError::internal(format!(
            "Iceberg query lost its process on a worker, which may have run out of memory. Make the query read less, or lower CUBESTORE_ICEBERG_MEMORY_LIMIT. {}",
            error.strip_backtrace()
        )),
        _ if is_disconnected(&error) => CubeError::internal(format!(
            "Iceberg query lost the connection to a worker, which may have restarted. Run the query again. {}",
            error.strip_backtrace()
        )),
        _ => error.into(),
    }
}

/// A query whose first rows are there.
struct StartedQuery {
    context: Arc<TaskContext>,
    first: Vec<RecordBatch>,
    /// Memory of the first batches.
    held: MemoryReservation,
    batches: SendableRecordBatchStream,
}

impl StartedQuery {
    async fn start(
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<Self> {
        let can_run_again = plan.is::<DistributedExec>()
            || reads_tables(plan.as_ref())
            || reads_hive_files(plan.as_ref());
        let limit = if can_run_again { GATHERED_SIZE } else { 0 };
        let mut batches = execute_stream(plan, context.clone())?;
        let held = MemoryConsumer::new("first rows of a result").register(context.memory_pool());
        let mut first = Vec::new();
        while let Some(batch) = batches.next().await.transpose()? {
            if batch.num_rows() == 0 {
                continue;
            }
            let is_held = held.try_grow(batch_size(&batch)).is_ok();
            first.push(batch);
            if !is_held || held.size() >= limit {
                break;
            }
        }
        Ok(Self {
            context,
            first,
            held,
            batches,
        })
    }
}

/// Hands the results of a query to its reader.
struct ResultSender {
    output: OutputTypes,
    memory: ResultMemory,
    sender: mpsc::Sender<Result<RecordBatch, CubeError>>,
    /// Disk space for results that wait for their reader.
    space: Arc<SpoolSpace>,
    deadline: Instant,
}

impl ResultSender {
    async fn send_all(self, started: StartedQuery, admitted: Admitted) {
        let sent = tokio::select! {
            _ = self.sender.closed() => Ok(()),
            sent = self.try_send_all(started, admitted) => sent,
        };
        if let Err(e) = sent {
            // Fails only when nobody reads the results anymore.
            let _ = self.sender.send(Err(e)).await;
        }
    }

    async fn try_send_all(
        &self,
        started: StartedQuery,
        admitted: Admitted,
    ) -> Result<(), CubeError> {
        let StartedQuery {
            context,
            first,
            held,
            batches,
        } = started;
        let first = futures::stream::iter(first.into_iter().map(Ok));
        let batches = first.chain(batches).map(move |batch| {
            let batch = batch.map_err(query_error)?;
            // Counted again when it is sent. Later batches find nothing left here.
            held.shrink(held.size().min(batch_size(&batch)));
            Ok(batch)
        });
        let mut batches = batches.boxed();
        let mut deadline = self.deadline;
        let mut waited = Duration::ZERO;
        while let Some(batch) = tokio::time::timeout_at(deadline, batches.next()).await? {
            let batch = self.convert(&batch?)?;
            let sent_at = Instant::now();
            let sending = self.sender.send(Ok(batch));
            tokio::pin!(sending);
            if admitted.workers().is_empty() {
                let _ = sending.await;
            } else {
                let patience = MAX_READER_WAIT.saturating_sub(waited);
                if tokio::time::timeout(patience, &mut sending).await.is_err() {
                    deadline += sent_at.elapsed();
                    let spool = Arc::new(Spool::new(1, &context, &self.space, false)?);
                    let reader = spool.reader(0)?;
                    let store = store_results(batches, spool, admitted, deadline);
                    let send = async {
                        let _ = sending.await;
                        self.send_stored(reader).await
                    };
                    return tokio::try_join!(store, send).map(|_| ());
                }
            }
            // The query isn't slower because its reader is.
            waited += sent_at.elapsed();
            deadline += sent_at.elapsed();
        }
        Ok(())
    }

    async fn send_stored(&self, mut reader: SpoolReader) -> Result<(), CubeError> {
        while let Some(batch) = reader.next().await.map_err(query_error)? {
            let batch = self.convert(&batch)?;
            let _ = self.sender.send(Ok(batch)).await;
        }
        Ok(())
    }

    /// The batch counts as memory until the reader has it.
    fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch, CubeError> {
        let batch = self.output.convert(batch)?;
        self.memory.try_grow(batch_size(&batch))?;
        Ok(batch)
    }
}

/// Moves the rest of a result to the disk, so that others get the query's places on workers while
/// its reader is slow. If the space runs out, the query waits for the reader with its places.
async fn store_results(
    mut batches: BoxStream<'static, Result<RecordBatch, CubeError>>,
    spool: Arc<Spool>,
    admitted: Admitted,
    mut deadline: Instant,
) -> Result<(), CubeError> {
    while let Some(batch) = tokio::time::timeout_at(deadline, batches.next()).await? {
        let batch = batch?;
        let written_at = Instant::now();
        spool.write(0, batch).await.map_err(query_error)?;
        deadline += written_at.elapsed();
    }
    spool.finish(0);
    // Ends the query on the workers before others get its places.
    drop(batches);
    drop(admitted);
    Ok(())
}

/// Data files of an insert that no snapshot has yet, as the writers describe them.
struct WrittenFiles(Vec<RecordBatch>);

impl WrittenFiles {
    /// Runs all steps of an insert but the last one, which commits the files.
    async fn write(
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<Self> {
        let is_distributed = plan.is::<DistributedExec>();
        let commit = match plan.children().as_slice() {
            [commit] if is_distributed => (*commit).clone(),
            _ => plan.clone(),
        };
        let write = match commit.children().as_slice() {
            [write] if commit.is::<IcebergCommitExec>() => (*write).clone(),
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "Unexpected last step of an insert: {}",
                    commit.name()
                )))
            }
        };
        let write = if is_distributed {
            with_new_children_if_necessary(plan, vec![write])?
        } else {
            write
        };
        collect(write, context).await.map(Self)
    }

    fn data_files(&self, table: &Table) -> iceberg::Result<Vec<DataFile>> {
        let mut files = Vec::new();
        for column in self.0.iter().flat_map(|batch| batch.columns()) {
            let lists = column.as_any().downcast_ref::<LargeBinaryArray>();
            let lists = lists.ok_or_else(|| {
                iceberg::Error::new(ErrorKind::Unexpected, "A write returned no data files")
            })?;
            files.extend(read_data_files(table, lists.iter().flatten())?);
        }
        Ok(files)
    }

    /// Commits the files and returns the number of their rows. The library's own step for this
    /// leaves files behind when it fails or tries again.
    async fn append_to(self, target: &IcebergTable) -> Result<u64, CommitError> {
        let table = target.table();
        let files = self.data_files(table)?;
        let rows = files.iter().map(|f| f.record_count()).sum();
        let paths = files.iter().map(|f| f.file_path().to_string());
        let paths = paths.collect::<Vec<_>>();
        let change = TableChange::new(table.clone(), Operation::Append)
            .on_branch(target.branch())
            .add_data_files(files);
        let result = change.commit(target.catalog().as_ref()).await;
        if matches!(&result, Err(e) if e.leaves_table_unchanged()) {
            delete_files(table, &paths).await;
        }
        result.map(|_| rows)
    }
}

/// Runs a query and describes what each step did.
async fn analyze_plan(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> datafusion::error::Result<String> {
    let mut batches = execute_stream(plan.clone(), context)?;
    while let Some(batch) = batches.next().await {
        batch?;
    }
    if plan.is::<DistributedExec>() {
        return explain_analyze(plan, DistributedMetricsFormat::Aggregated).await;
    }
    let display = DisplayableExecutionPlan::with_metrics(plan.as_ref()).set_show_statistics(true);
    Ok(display.indent(false).to_string())
}

#[async_trait]
impl IcebergService for IcebergServiceImpl {
    async fn execute(
        &self,
        query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<QueryResult, CubeError> {
        let deadline = Instant::now() + self.timeout();
        let (started, admitted) = tokio::time::timeout_at(deadline, async {
            let query = self.plan(Statement::Query(query), inline_tables).await?;
            self.run(query, StartedQuery::start).await
        })
        .await??;

        let output = OutputTypes::new(&started.batches.schema());
        let schema = output.schema().clone();
        let (sender, receiver) = mpsc::channel(RESULT_BUFFER);
        // Batches count until the consumer has converted them.
        let memory = ResultMemory::new(started.context.memory_pool());
        let results = ResultSender {
            output,
            memory: memory.clone(),
            sender,
            space: self.stages.spool_space().clone(),
            deadline,
        };
        let task = self
            .engine()
            .await?
            .runtime
            .spawn(results.send_all(started, admitted))?;

        let empty = RecordBatch::new_empty(schema.clone());
        let batches = futures::stream::unfold(
            (receiver, Some(task)),
            |(mut receiver, mut task)| async move {
                if let Some(batch) = receiver.recv().await {
                    return Some((batch, (receiver, task)));
                }
                // A panic closes the channel without a message.
                match task.take()?.await {
                    Ok(()) => None,
                    Err(e) => Some((Err(e.into()), (receiver, None))),
                }
            },
        );
        // Consumers take the columns from the batches, so there has to be at least one.
        let batches = futures::stream::iter([Ok(empty)]).chain(batches);
        Ok(QueryResult::Stream {
            schema,
            batches: batches.boxed(),
            memory: Some(memory),
        })
    }

    async fn explain(&self, query: Box<Query>, analyze: bool) -> Result<DataFrame, CubeError> {
        use metastore::ColumnType;

        let text = |s: String| TableValue::String(s);
        let explain = async {
            let planned = self
                .plan(Statement::Query(query), &InlineTables::new())
                .await?;
            if !analyze {
                let logical = planned
                    .state
                    .optimize(&planned.logical)
                    .map_err(query_error)?;
                return Ok(DataFrame::new(
                    vec![metastore::Column::new(
                        "logical plan".to_string(),
                        ColumnType::String,
                        0,
                    )],
                    vec![Row::new(vec![text(logical.display_indent().to_string())])],
                ));
            }
            let (plan, _admitted) = self.run(planned, analyze_plan).await?;
            Ok(DataFrame::new(
                ["node type", "node name", "physical plan"]
                    .iter()
                    .enumerate()
                    .map(|(i, name)| {
                        metastore::Column::new(name.to_string(), ColumnType::String, i)
                    })
                    .collect(),
                vec![Row::new(vec![
                    text("router".to_string()),
                    text(String::new()),
                    text(plan),
                ])],
            ))
        };
        tokio::time::timeout(self.timeout(), explain).await?
    }

    async fn write(
        &self,
        statement: Statement,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError> {
        let deadline = Instant::now() + self.write_timeout();
        // Boxed, because otherwise every statement takes the stack of all of them.
        match statement {
            insert @ Statement::Insert(_) => {
                let insert =
                    Box::pin(async { self.insert(self.plan(insert, inline_tables).await?).await });
                self.write_until(deadline, insert).await
            }
            Statement::CreateTable(create) => {
                Box::pin(self.create_table(create, inline_tables, deadline)).await
            }
            Statement::CreateView(create) => {
                let create = Box::pin(self.create_view(create));
                self.write_until(deadline, create).await
            }
            Statement::Drop {
                object_type: ObjectType::View,
                names,
                if_exists,
                ..
            } => {
                let drop = Box::pin(self.drop_views(names, if_exists));
                self.write_until(deadline, drop).await
            }
            Statement::Drop {
                names,
                if_exists,
                purge,
                ..
            } => {
                let drop = Box::pin(self.drop_tables(names, if_exists, purge));
                self.write_until(deadline, drop).await
            }
            change @ (Statement::Delete(_) | Statement::Update(_) | Statement::Merge(_)) => {
                let change = Box::pin(self.change_rows(change, MAIN_BRANCH, inline_tables));
                self.write_until(deadline, change).await
            }
            Statement::Truncate(truncate) => {
                let truncate = Box::pin(self.truncate(truncate));
                self.write_until(deadline, truncate).await
            }
            Statement::Analyze(analyze) => {
                let analyze = Box::pin(self.analyze(analyze));
                self.write_until(deadline, analyze).await
            }
            x => Err(CubeError::internal(format!(
                "Unexpected iceberg statement: {}",
                x
            ))),
        }
    }

    async fn plan_new_table(
        &self,
        mut query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<NewTableQuery, CubeError> {
        // The indexes of the table have orders of their own, and sorting here would bring all rows
        // to one node.
        drop_order(&mut query);
        let planned = self.plan(Statement::Query(query), inline_tables).await?;
        let rows = self.stored_rows(&planned).await?;
        Ok(NewTableQuery {
            columns: table_columns(rows.as_arrow(), self.config.allow_decimal128())?,
            planned,
        })
    }

    async fn store_rows(
        &self,
        query: NewTableQuery,
        table_id: u64,
    ) -> Result<Vec<StoredChunk>, CubeError> {
        let NewTableQuery { planned, columns } = query;
        let table = NewTable {
            id: table_id,
            columns,
        };
        let target = NewTableProvider::new(table, self.tables.writer().clone());
        let logical = LogicalPlanBuilder::insert_into(
            planned.logical,
            TableReference::bare(table_id.to_string()),
            provider_as_source(Arc::new(target)),
            InsertOp::Append,
        )?
        .build()?;
        let planned = PlannedQuery {
            logical,
            is_write: true,
            ..planned
        };
        let (results, _admitted) = self.run(planned, collect).await?;
        Ok(stored_chunks(&results))
    }

    async fn write_to_branch(
        &self,
        statement: Statement,
        branch: &str,
        inline_tables: &InlineTables,
    ) -> Result<DataFrame, CubeError> {
        let deadline = Instant::now() + self.write_timeout();
        match statement {
            Statement::Insert(insert) => {
                let insert = Box::pin(self.insert_into_branch(insert, branch, inline_tables));
                self.write_until(deadline, insert).await
            }
            change => {
                let change = Box::pin(self.change_rows(change, branch, inline_tables));
                self.write_until(deadline, change).await
            }
        }
    }

    async fn change_reference(
        &self,
        table: &ObjectName,
        change: ReferenceStatement,
    ) -> Result<(), CubeError> {
        if table.0.len() < 3 {
            return Err(CubeError::user(format!(
                "Only iceberg tables, named source.namespace.table, have branches and tags. '{}' is not one",
                table
            )));
        }
        let deadline = Instant::now() + self.write_timeout();
        self.write_until(deadline, async {
            let (opened, ident) = self.open_name(table).await?;
            let (catalog, name) = (opened.catalog.clone(), ident.clone());
            let run = async move {
                let changed = branches::change_reference(catalog.as_ref(), &name, &change);
                changed.await.map_err(|e| match e {
                    // The statement doesn't fit the table.
                    CommitError::Failed(e) if e.kind() == ErrorKind::PreconditionFailed => {
                        CubeError::user(e.message().to_string())
                    }
                    e => CubeError::user(e.to_string()),
                })
            };
            match self.engine().await?.runtime.spawn(run)?.await? {
                Err(_) if views::is_view(&opened, &ident).await => {
                    Err(views::is_not_a_table(table))
                }
                changed => changed,
            }
        })
        .await
    }

    async fn maintain(
        &self,
        table: &ObjectName,
        procedure: &Ident,
        arguments: &[(Ident, Value)],
    ) -> Result<DataFrame, CubeError> {
        if table.0.len() < 3 {
            return Err(CubeError::user(format!(
                "Only iceberg tables, named source.namespace.table, have procedures. '{}' is not one",
                table
            )));
        }
        let min_retention = self.config.iceberg_config().min_retention;
        let procedure = Procedure::parse(procedure, arguments, min_retention)?;
        let deadline = Instant::now() + self.write_timeout();
        self.write_until(deadline, async {
            let (opened, ident) = self.open_name(table).await?;
            let catalog = opened.catalog.clone();
            let engine = self.engine().await?;
            let maintenance = Maintenance {
                catalog: catalog.clone(),
                ident: ident.clone(),
                storage: engine.storage.clone(),
                runtime: iceberg::Runtime::new(engine.runtime.get()?),
            };
            let metrics = match procedure {
                Procedure::Optimize(options) => {
                    self.optimize(catalog, ident.clone(), options).await
                }
                _ => {
                    let run = async move { maintenance.run(procedure).await };
                    engine.runtime.spawn(run)?.await?
                }
            };
            let metrics = match metrics {
                Err(_) if views::is_view(&opened, &ident).await => {
                    return Err(views::is_not_a_table(table))
                }
                metrics => metrics?,
            };
            Ok(named_counts(["metric_name", "metric_value"], metrics))
        })
        .await
    }

    async fn alter(
        &self,
        table: &ObjectName,
        if_exists: bool,
        alteration: TableAlteration,
    ) -> Result<(), CubeError> {
        let deadline = Instant::now() + self.write_timeout();
        let alter = Box::pin(self.alter_table(table, if_exists, alteration, deadline));
        self.write_until(deadline, alter).await
    }

    async fn create_namespace(
        &self,
        name: &ObjectName,
        if_not_exists: bool,
    ) -> Result<bool, CubeError> {
        let deadline = Instant::now() + self.write_timeout();
        self.write_until(deadline, async {
            let Some((catalog, namespace)) = self.open_namespace(name).await? else {
                return Ok(false);
            };
            check_not_reserved(&namespace)?;
            match catalog.create_namespace(&namespace, HashMap::new()).await {
                Err(e) if if_not_exists && e.kind() == ErrorKind::NamespaceAlreadyExists => {}
                created => {
                    created.map_err(catalog_error)?;
                }
            }
            Ok(true)
        })
        .await
    }

    async fn drop_namespace(&self, name: &ObjectName, if_exists: bool) -> Result<bool, CubeError> {
        let deadline = Instant::now() + self.write_timeout();
        self.write_until(deadline, async {
            if let [schema] = name.0.as_slice() {
                return self.drop_own_namespace(schema).await;
            }
            let Some((catalog, namespace)) = self.open_namespace(name).await? else {
                return Ok(false);
            };
            match catalog.drop_namespace(&namespace).await {
                Err(e) if if_exists && is_missing(e.kind()) => {}
                dropped => dropped.map_err(catalog_error)?,
            }
            Ok(true)
        })
        .await
    }

    async fn own_tables(&self, mut names: TwoPartNames) -> Result<TwoPartNames, CubeError> {
        let key = |schema: &str, table: &str| {
            let namespace = parse_namespace(schema).ok()?.inner();
            Some((namespace, without_metadata_table(table).to_string()))
        };
        let keys = names
            .iter()
            .filter_map(|(schema, table)| key(schema, table));
        let found = self
            .meta_store
            .find_iceberg_tables(OWN_SOURCE.to_string(), keys.collect())
            .await?;
        names.retain(|(schema, table)| key(schema, table).is_some_and(|key| found.contains(&key)));
        Ok(names)
    }

    fn check_source(&self, settings: &IcebergCatalogSettings) -> Result<(), CubeError> {
        catalog::check_source(&host_filter(self.config.as_ref())?, settings)
    }

    async fn serve_worker(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError> {
        #[cfg(not(target_os = "windows"))]
        if hosts_queries(self.config.as_ref()) {
            let settings = self.config.iceberg_config();
            let capacity = Capacity {
                queries: settings.select_workers,
                writes: settings.write_jobs,
            };
            let start = async || HostServer::start(self.tables.cluster().clone(), capacity);
            let server = self.hosts.get_or_try_init(start).await?;
            return server.serve(connection).await;
        }
        self.serve_here(connection).await
    }

    async fn serve_here(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError> {
        self.engine().await?.server()?.serve(connection).await
    }

    async fn clean_up(&self, is_router: bool, stop_token: CancellationToken) {
        let files = async {
            self.remove_unused_files().await;
            match &self.files {
                Some(files) if hosts_queries(self.config.as_ref()) => {
                    files.maintain_unused(stop_token.clone()).await
                }
                Some(files) => files.maintain(stop_token.clone()).await,
                None => {}
            }
        };
        tokio::join!(files, self.stages.clean_up(is_router, stop_token.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::iceberg::maintenance::tests::{append, new_table, with_metadata};
    use crate::sql::branches::ReferenceKind;
    use datafusion::physical_plan::empty::EmptyExec;

    #[test]
    fn files_of_queries_fit_into_the_limit_of_their_disk() {
        let max_spill_size = |spill_dir: Option<&str>, evicts| {
            let config = Config::test("files_of_queries_fit").update_config(|mut c| {
                c.local_files_eviction = evicts;
                c.max_disk_space_per_worker = 1000;
                c.select_workers = Vec::new();
                c.iceberg.max_spill_size = 5000;
                c.iceberg.spill_dir = spill_dir.map(|dir| match dir {
                    "inside" => c.data_dir.join("spill"),
                    dir => dir.into(),
                });
                c
            });
            process_settings(config.config_obj().as_ref()).max_spill_size
        };
        assert_eq!(max_spill_size(None, true), 1000);
        assert_eq!(max_spill_size(Some("inside"), true), 1000);
        assert_eq!(max_spill_size(Some("/other/spill"), true), 5000);
        assert_eq!(max_spill_size(None, false), 5000);
    }

    #[test]
    fn queries_that_lost_their_process_stay_on_workers() {
        let status = |text: &str| {
            DataFusionError::External(Box::new(tonic::Status::unavailable(text.to_string())))
        };
        let broken = status("broken pipe");
        let killed = status("The process of an Iceberg query ended before it: killed");
        let after = |errors: &[&DataFusionError]| {
            let mut attempts = Attempts::new();
            for error in errors {
                attempts.record(error);
                attempts.current += 1;
            }
            attempts
        };
        assert!(!after(&[&broken]).moves_to_router(Lost::Connection));
        assert!(after(&[&broken, &broken]).moves_to_router(Lost::Connection));
        // The first attempt can have lost a worker as well.
        let attempts = after(&[&killed, &broken]);
        // The router would run the plan of a query that has a single worker left.
        let on_router: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(
            datafusion::arrow::datatypes::Schema::empty(),
        )));
        assert!(!attempts.can_run(&on_router));
        assert!(after(&[&broken]).can_run(&on_router));
        assert!(!attempts.moves_to_router(Lost::Connection));
    }

    #[test]
    fn directories_of_fewer_queries_are_unused() {
        let directory = tempfile::tempdir().unwrap();
        let config = Config::test("iceberg_unused_files").update_config(|mut c| {
            c.data_dir = directory.path().to_path_buf();
            c.worker_bind_address = Some("localhost:0".to_string());
            c.iceberg.select_workers = 1;
            c.iceberg.write_jobs = 1;
            c
        });
        let names = ["", "-2", "-3", "-other", "2"].map(|end| format!("iceberg-files{}", end));
        for name in &names {
            std::fs::create_dir(directory.path().join(name)).unwrap();
        }
        let unused = unused_files_directories(config.config_obj().as_ref()).unwrap();
        assert_eq!(unused, [directory.path().join(&names[2])]);
    }

    #[tokio::test]
    async fn refused_tables_are_dropped_with_their_rows() {
        let started_at = Utc::now().timestamp_millis();
        let directory = tempfile::tempdir().unwrap();
        let (catalog, created) = new_table(directory.path()).await;
        append(catalog.as_ref(), created.identifier(), "1").await;
        // Tables whose query failed stay if they have rows.
        let (ident, metadata) = (created.identifier(), created.metadata());
        let dropped = drop_if_unused(catalog.as_ref(), ident, metadata, false).await;
        assert!(!dropped.unwrap());
        let is_clean = drop_refused(catalog.as_ref(), &created, started_at).await;
        assert!(is_clean.unwrap());
        assert!(!catalog.table_exists(ident).await.unwrap());
        // Nobody can add the table again.
        let metadata = std::fs::read_dir(directory.path().join("db/t/metadata")).unwrap();
        let mut names = metadata.map(|file| file.unwrap().file_name().into_string().unwrap());
        assert!(!names.any(|name| name.ends_with(".metadata.json")));
        let is_clean = drop_refused(catalog.as_ref(), &created, started_at).await;
        assert!(is_clean.unwrap());
    }

    #[tokio::test]
    async fn unused_tables_with_a_branch_stay() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, created) = new_table(directory.path()).await;
        let (ident, metadata) = (created.identifier(), created.metadata());
        let create = ReferenceStatement::Create {
            kind: ReferenceKind::Branch,
            name: "audit".into(),
            or_replace: false,
            if_not_exists: false,
            retention: Vec::new(),
            from: None,
        };
        let changed = branches::change_reference(catalog.as_ref(), ident, &create).await;
        assert!(changed.is_ok());
        let table = catalog.load_table(ident).await.unwrap();
        assert!(table.metadata().current_snapshot().is_none());
        let dropped = drop_if_unused(catalog.as_ref(), ident, metadata, false).await;
        assert!(!dropped.unwrap());
        assert!(catalog.table_exists(ident).await.unwrap());
    }

    #[tokio::test]
    async fn catalogs_can_name_metadata_files_of_other_tables() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, other) = new_table(directory.path()).await;
        let path = other.metadata_location().unwrap();
        let created_at = other.metadata().last_updated_ms();
        // The other table is older than the statement.
        let started_at = created_at + 24 * 60 * 60 * 1000;
        assert!(delete_new_metadata(&other, path, started_at).await.is_err());
        let mut created = serde_json::to_value(other.metadata()).unwrap();
        created["table-uuid"] = serde_json::json!("9c12d441-03fe-4693-9a96-a0705ddf69c1");
        let created = with_metadata(&other, created.to_string());
        assert!(delete_new_metadata(&created, path, created_at)
            .await
            .is_err());
        assert!(other.file_io().exists(path).await.unwrap());

        let is_clean = drop_refused(catalog.as_ref(), &other, started_at).await;
        assert!(!is_clean.unwrap());
        assert!(other.file_io().exists(path).await.unwrap());
        // The table is gone already, but not its file.
        let is_clean = drop_refused(catalog.as_ref(), &other, created_at).await;
        assert!(is_clean.unwrap());
        assert!(!other.file_io().exists(path).await.unwrap());
    }

    #[tokio::test]
    async fn new_tables_get_rows_while_their_location_is_checked() {
        let started_at = Utc::now().timestamp_millis();
        let directory = tempfile::tempdir().unwrap();
        let (catalog, created) = new_table(directory.path()).await;
        append(catalog.as_ref(), created.identifier(), "1").await;
        let storage = IcebergStorageFactory::new(true, Vec::new(), false);
        let check = async || keep_if_alone(&storage, catalog.as_ref(), &created, started_at).await;
        check().await.unwrap();

        let path = directory.path().join("db/t/export.parquet");
        std::fs::write(&path, "rows of others").unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(std::time::SystemTime::now() - Duration::from_secs(60))
            .unwrap();
        let error = check().await.unwrap_err();
        assert!(error.message.contains("export.parquet"), "{}", error);
        let exists = catalog.table_exists(created.identifier()).await;
        assert!(!exists.unwrap());
        assert!(path.exists());
    }

    /// A replaced main node shows changes that the next one may not know.
    #[tokio::test]
    async fn repeated_statements_do_not_hide_lost_changes() {
        let warehouse = tempfile::tempdir().unwrap();
        let config = Config::test("iceberg_repeated_statements");
        let remote = config.remote_dir().clone();
        config
            .start_test(async move |services| {
                let sql = services.sql_service;
                for name in ["lake", "other"] {
                    sql.exec_query(&format!(
                        "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
                        name,
                        warehouse.path().display()
                    ))
                    .await?;
                }
                for query in [
                    "CREATE SCHEMA lake.db",
                    "CREATE TABLE lake.db.t (id int)",
                    "INSERT INTO lake.db.t VALUES (1)",
                ] {
                    sql.exec_query(query).await?;
                }
                let claim = format!("999999_start_{}", uuid::Uuid::new_v4());
                std::fs::write(remote.join("metastore-owner").join(claim), "claim")?;
                // Nothing to do, and nothing was refused yet.
                sql.exec_query("CREATE SCHEMA IF NOT EXISTS lake.db").await?;
                for query in [
                    "ALTER TABLE lake.db.t SET PROPERTIES a = '1'",
                    "CREATE SCHEMA IF NOT EXISTS lake.new",
                    "CREATE TABLE IF NOT EXISTS lake.db.new (id int)",
                    "DELETE FROM lake.db.t WHERE id = 1",
                    "DROP TABLE IF EXISTS lake.db.t",
                ] {
                    for _ in 0..2 {
                        let error = sql.exec_query(query).await.unwrap_err();
                        let is_told = error.message.contains("has taken over");
                        assert!(is_told, "{}: {}", query, error);
                    }
                }
                Ok(())
            })
            .await
    }

    #[tokio::test]
    async fn create_table_as_leaves_nothing_after_a_timeout() {
        let warehouse = tempfile::tempdir().unwrap();
        let config = Config::test("iceberg_create_table_as_timeout").update_config(|mut c| {
            c.import_job_timeout = 2;
            c
        });
        config
            .start_test(async |services| {
                let sql = services.sql_service;
                sql.exec_query(&format!(
                    "CREATE SOURCE OR UPDATE lake AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
                    warehouse.path().display()
                ))
                .await?;
                sql.exec_query("CREATE SCHEMA lake.db").await?;
                sql.exec_query("CREATE TABLE lake.db.n AS SELECT * FROM generate_series(1, 100000) AS t(n)")
                    .await?;
                let slow = "CREATE TABLE lake.db.slow AS SELECT sum(sqrt(a.n * b.n)) s FROM lake.db.n a CROSS JOIN lake.db.n b";
                let error = sql.exec_query(slow).await.unwrap_err();
                assert!(error.message.contains("CUBESTORE_IMPORT_JOB_TIMEOUT"), "{}", error);
                let error = sql.exec_query("SELECT * FROM lake.db.slow").await.unwrap_err();
                assert!(error.message.contains("not found"), "{}", error);
                Ok(())
            })
            .await
    }
}
