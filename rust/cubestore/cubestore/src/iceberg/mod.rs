//! Queries over Iceberg tables. A query that names a table with three parts,
//! `source.namespace.table`, runs here instead of on the pre-aggregation planner. The first part
//! is a source created with `CREATE SOURCE OR UPDATE ... AS 'iceberg'`.

pub mod catalog;
pub mod config;
mod output;
mod schema;
mod storage;
mod table;

use crate::config::injection::DIService;
use crate::config::ConfigObj;
use crate::iceberg::catalog::IcebergCatalogs;
use crate::iceberg::output::OutputTypes;
use crate::iceberg::schema::QueryCatalog;
use crate::iceberg::storage::IcebergStorageFactory;
use crate::import::host_filter::LocationHostFilter;
use crate::metastore::source::{IcebergCatalogSettings, SourceCredentials};
use crate::metastore::MetaStore;
use crate::queryplanner::optimizations::is_not_distinct_from_join_keys::IsNotDistinctFromJoinKeysRule;
use crate::queryplanner::query_executor::InlineTableProvider;
use crate::queryplanner::QueryPlannerImpl;
use crate::sql::{InlineTables, QueryResult};
use crate::store::DataFrame;
use crate::table::{Row, TableValue};
use crate::{metastore, CubeError};
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider,
};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{execute_stream, ExecutionPlan};
use datafusion::prelude::SessionConfig;
use datafusion::sql::parser::Statement as DFStatement;
use futures::StreamExt;
use sqlparser::ast::{visit_relations, ObjectName, Query, Statement};
use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, OnceCell};
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;

/// Holds inline tables. Not a name that anyone would give to a source.
const DEFAULT_CATALOG: &str = "(inline)";
const DEFAULT_SCHEMA: &str = "inline";

/// Batches that wait for the consumer before a query stops producing more.
const RESULT_BUFFER: usize = 2;
const BATCH_SIZE: usize = 8192;
/// Planning and expression evaluation recurse over deep queries.
const THREAD_STACK_SIZE: usize = 8 << 20;
const TOP_CONSUMERS: NonZeroUsize = NonZeroUsize::new(5).unwrap();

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

    /// Refuses a catalog that this node may not connect to.
    fn check_source(&self, settings: &IcebergCatalogSettings) -> Result<(), CubeError>;
}

/// Whether the query reads any Iceberg table. Those are named with three parts; longer names are
/// a mistake that this module explains.
pub fn reads_iceberg(query: &Query) -> bool {
    visit_relations(query, |relation| {
        if relation.0.len() >= 3 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

pub struct IcebergServiceImpl {
    meta_store: Arc<dyn MetaStore>,
    config: Arc<dyn ConfigObj>,
    /// Started by the first query: most deployments have no Iceberg source.
    engine: OnceCell<Engine>,
}

crate::di_service!(IcebergServiceImpl, [IcebergService]);

struct Engine {
    catalogs: IcebergCatalogs,
    runtime_env: Arc<RuntimeEnv>,
    runtime: QueryRuntime,
    target_partitions: usize,
}

/// Threads of Iceberg queries. They are apart from those of the metastore and the cluster, which
/// have to answer in time whatever queries run.
struct QueryRuntime(Option<tokio::runtime::Runtime>);

impl QueryRuntime {
    fn new(threads: usize) -> Result<Self, CubeError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("iceberg-query")
            .thread_stack_size(THREAD_STACK_SIZE)
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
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
    fn new(config: &dyn ConfigObj) -> Result<Self, CubeError> {
        let settings = config.iceberg_config();
        let spill_dir = prepare_spill_dir(
            &settings
                .spill_dir
                .clone()
                .unwrap_or_else(|| config.data_dir().join("iceberg-spill")),
            config.server_name(),
        )?;
        let memory_pool =
            TrackConsumersPool::new(FairSpillPool::new(settings.memory_limit), TOP_CONSUMERS);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(memory_pool))
            .with_temp_file_path(spill_dir)
            .with_max_temp_directory_size(settings.max_spill_size as u64)
            .build_arc()?;
        let runtime = QueryRuntime::new(settings.target_partitions.max(1))?;
        let storage = IcebergStorageFactory::new(
            config.location_allow_local_fs(),
            config.location_allow_hosts().clone(),
            config.location_deny_private_ips(),
        );
        let catalogs = IcebergCatalogs::new(
            Arc::new(storage),
            host_filter(config)?,
            iceberg::Runtime::new(runtime.get()?),
        )?;
        Ok(Self {
            catalogs,
            runtime_env,
            runtime,
            target_partitions: settings.target_partitions.max(1),
        })
    }

    fn session(&self, catalogs: Arc<dyn CatalogProviderList>) -> SessionState {
        let mut config = SessionConfig::new()
            .with_target_partitions(self.target_partitions)
            .with_batch_size(BATCH_SIZE)
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(DEFAULT_CATALOG, DEFAULT_SCHEMA);
        let options = config.options_mut();
        options.sql_parser.enable_ident_normalization = false;
        options.explain.show_statistics = true;
        let mut state = QueryPlannerImpl::minimal_session_state_from_final_config_with_runtime(
            config,
            self.runtime_env.clone(),
        )
        .with_catalog_list(catalogs)
        .with_optimizer_rule(Arc::new(IsNotDistinctFromJoinKeysRule {}))
        .build();
        // The time that NOW() returns in the whole query.
        state.mark_start_execution();
        state
    }
}

/// Makes the directory for this node's spill files and clears what a crash left there.
fn prepare_spill_dir(base: &Path, server_name: &str) -> Result<PathBuf, CubeError> {
    let server_name = server_name.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
    let dir = base.join(format!("cubestore-iceberg-{}", server_name));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn host_filter(config: &dyn ConfigObj) -> Result<LocationHostFilter, CubeError> {
    LocationHostFilter::new(
        config.location_allow_hosts(),
        config.location_deny_private_ips(),
    )
}

struct PlannedQuery {
    state: SessionState,
    logical: LogicalPlan,
}

impl IcebergServiceImpl {
    pub fn new(meta_store: Arc<dyn MetaStore>, config: Arc<dyn ConfigObj>) -> Arc<Self> {
        Arc::new(Self {
            meta_store,
            config,
            engine: OnceCell::new(),
        })
    }

    async fn engine(&self) -> Result<&Engine, CubeError> {
        self.engine
            .get_or_try_init(async || Engine::new(self.config.as_ref()))
            .await
    }

    async fn open_catalog(&self, name: &str) -> Result<Arc<dyn CatalogProvider>, CubeError> {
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
        let SourceCredentials::Iceberg(settings) = source.get_row().source_type() else {
            return Err(CubeError::user(format!(
                "Source '{}' is not an iceberg source",
                name
            )));
        };
        let catalog = self.engine().await?.catalogs.get(name, settings).await?;
        Ok(Arc::new(QueryCatalog::new(name.to_string(), catalog)))
    }

    async fn plan(
        &self,
        query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<PlannedQuery, CubeError> {
        let catalogs = MemoryCatalogProviderList::new();
        for name in source_names(&query)? {
            catalogs.register_catalog(name.clone(), self.open_catalog(&name).await?);
        }
        catalogs.register_catalog(DEFAULT_CATALOG.to_string(), inline_catalog(inline_tables)?);

        let engine = self.engine().await?;
        let state = engine.session(Arc::new(catalogs));
        let task = engine.runtime.spawn(async move {
            let statement = DFStatement::Statement(Box::new(Statement::Query(query)));
            let logical = state.statement_to_plan(statement).await?;
            Ok::<_, DataFusionError>(PlannedQuery { state, logical })
        })?;
        task.await?.map_err(query_error)
    }

    async fn physical_plan(
        &self,
        planned: PlannedQuery,
    ) -> Result<(Arc<dyn ExecutionPlan>, SessionState), CubeError> {
        let task = self.engine().await?.runtime.spawn(async move {
            let plan = planned.state.create_physical_plan(&planned.logical).await?;
            Ok::<_, DataFusionError>((plan, planned.state))
        })?;
        task.await?.map_err(query_error)
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.config.query_timeout())
    }
}

/// The part of the memory limit that a query result takes.
pub struct ResultMemory(Arc<MemoryReservation>);

impl ResultMemory {
    pub fn try_grow(&self, bytes: usize) -> Result<(), CubeError> {
        self.0.try_grow(bytes).map_err(query_error)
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

/// Sources a query reads. Refuses names the engine does not resolve.
fn source_names(query: &Query) -> Result<BTreeSet<String>, CubeError> {
    let mut names = BTreeSet::new();
    let visited = visit_relations(query, |relation| match source_name(relation) {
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

fn source_name(relation: &ObjectName) -> Result<Option<String>, CubeError> {
    match relation.0.as_slice() {
        [_] => Ok(None),
        [source, _, _] => match source.as_ident() {
            Some(ident) if ident.value != DEFAULT_CATALOG => Ok(Some(ident.value.clone())),
            _ => Err(CubeError::user(format!(
                "Invalid iceberg source name in '{}'",
                relation
            ))),
        },
        [_, _] => Err(CubeError::user(format!(
            "Table '{}' can't be used in one query with iceberg tables. Cube Store tables are not supported there yet.",
            relation
        ))),
        _ => Err(CubeError::user(format!(
            "Invalid table name '{}'. Iceberg tables are named source.namespace.table; quote a namespace of several levels: source.\"a.b\".table",
            relation
        ))),
    }
}

fn inline_catalog(inline_tables: &InlineTables) -> Result<Arc<dyn CatalogProvider>, CubeError> {
    let schema = MemorySchemaProvider::new();
    for table in inline_tables {
        schema.register_table(
            table.name.clone(),
            Arc::new(InlineTableProvider::new(
                table.id,
                table.data.clone(),
                vec![table.id],
            )),
        )?;
    }
    let catalog = MemoryCatalogProvider::new();
    catalog.register_schema(DEFAULT_SCHEMA, Arc::new(schema))?;
    Ok(Arc::new(catalog))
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
        | DataFusionError::NotImplemented(_) => CubeError::user(error.strip_backtrace()),
        _ => error.into(),
    }
}

#[async_trait]
impl IcebergService for IcebergServiceImpl {
    async fn execute(
        &self,
        query: Box<Query>,
        inline_tables: &InlineTables,
    ) -> Result<QueryResult, CubeError> {
        let deadline = Instant::now() + self.timeout();
        let (plan, state) = tokio::time::timeout_at(deadline, async {
            self.physical_plan(self.plan(query, inline_tables).await?)
                .await
        })
        .await??;

        let output = OutputTypes::new(&plan.schema());
        let schema = output.schema().clone();
        let (sender, receiver) = mpsc::channel(RESULT_BUFFER);
        let task_context = state.task_ctx();
        // Consumers gather the results before they answer, so batches count until they're converted.
        let held = MemoryConsumer::new("query result").register(task_context.memory_pool());
        let held = Arc::new(held);
        let memory = ResultMemory(held.clone());
        let task = self.engine().await?.runtime.spawn(async move {
            let run = async {
                let mut batches = execute_stream(plan, task_context).map_err(query_error)?;
                while let Some(batch) = batches.next().await {
                    let batch = output.convert(&batch.map_err(query_error)?)?;
                    held.try_grow(batch_size(&batch)).map_err(query_error)?;
                    if sender.send(Ok(batch)).await.is_err() {
                        break;
                    }
                }
                Ok::<_, CubeError>(())
            };
            let result = match tokio::time::timeout_at(deadline, run).await {
                Ok(result) => result,
                Err(elapsed) => Err(elapsed.into()),
            };
            if let Err(e) = result {
                // Fails only when nobody reads the results anymore.
                let _ = sender.send(Err(e)).await;
            }
        })?;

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
        use metastore::{Column, ColumnType};

        let text = |s: String| TableValue::String(s);
        let explain = async {
            let planned = self.plan(query, &InlineTables::new()).await?;
            if !analyze {
                let logical = planned
                    .state
                    .optimize(&planned.logical)
                    .map_err(query_error)?;
                return Ok(DataFrame::new(
                    vec![Column::new(
                        "logical plan".to_string(),
                        ColumnType::String,
                        0,
                    )],
                    vec![Row::new(vec![text(logical.display_indent().to_string())])],
                ));
            }
            let (plan, state) = self.physical_plan(planned).await?;
            let task_context = state.task_ctx();
            let task = self.engine().await?.runtime.spawn(async move {
                let mut batches = execute_stream(plan.clone(), task_context)?;
                while let Some(batch) = batches.next().await {
                    batch?;
                }
                let display =
                    DisplayableExecutionPlan::with_metrics(plan.as_ref()).set_show_statistics(true);
                Ok::<_, DataFusionError>(display.indent(false).to_string())
            })?;
            let plan = task.await?.map_err(query_error)?;
            Ok(DataFrame::new(
                ["node type", "node name", "physical plan"]
                    .iter()
                    .enumerate()
                    .map(|(i, name)| Column::new(name.to_string(), ColumnType::String, i))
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

    fn check_source(&self, settings: &IcebergCatalogSettings) -> Result<(), CubeError> {
        catalog::check_endpoints(&host_filter(self.config.as_ref())?, &settings.properties)
    }
}
