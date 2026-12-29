use sqlparser::ast::{CreateTableOptions, ValueWithSpan};
use std::collections::HashMap;
use std::convert::TryFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::telemetry::tracing::{record_result, record_trace_obj};
use async_trait::async_trait;
use chrono::format::Fixed::Nanosecond;
use chrono::format::Item::{Fixed, Literal, Numeric, Space};
use chrono::format::Numeric::{Day, Hour, Minute, Month, Second, Year};
use chrono::format::Pad::Zero;
use chrono::format::Parsed;
use chrono::{DateTime, ParseResult, TimeZone, Utc};
use datafusion::arrow::array::Array;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::kernels::cast_utils::string_to_timestamp_nanos;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::cube_ext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::parser::Statement as DFStatement;
use futures::future::join_all;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use hex::FromHex;
use itertools::Itertools;
use log::trace;
use rand::distributions::Uniform;
use rand::{thread_rng, Rng};
use serde::{Deserialize, Serialize};
use sqlparser::ast::*;
use sqlparser::dialect::Dialect;
use tempfile::TempDir;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::time::timeout;
use tracing::Instrument;
use tracing_futures::WithSubscriber;

use cubehll::HllSketch;
use parser::Statement as CubeStoreStatement;

use crate::cachestore::CacheStore;
use crate::cluster::{Cluster, WorkerPlanningParams};
use crate::config::injection::DIService;
use crate::config::ConfigObj;
use crate::iceberg::{self, batch_size, IcebergService, ResultMemory};
use crate::import::limits::ConcurrencyLimits;
use crate::import::{parse_space_separated_binstring, ImportService, Ingestion, LocationHelper};
use crate::metastore::multi_index::MultiIndex;
use crate::metastore::source::SourceCredentials;
use crate::metastore::{
    is_valid_plain_binary_hll, HllFlavour, IdRow, ImportFormat, Index, IndexDef, IndexType,
    MetaStoreTable, Schema,
};
use crate::queryplanner::info_schema::timestamp_nanos_or_panic;
use crate::queryplanner::panic::PanicWorkerNode;
use crate::queryplanner::pretty_printers::{pp_phys_plan, pp_plan};
use crate::queryplanner::query_executor::{
    batches_to_dataframe, find_topmost_cluster_send_exec, QueryExecutor,
};
use crate::queryplanner::serialized_plan::{PreSerializedPlan, RowFilter, SerializedPlan};
use crate::queryplanner::{PlanningMeta, QueryPlan, QueryPlanner};
use crate::remotefs::RemoteFs;
use crate::sql::cache::SqlResultCache;
use crate::sql::parser::{
    CubeStoreParser, DropCommand, MetaStoreCommand, StatementTokens, SystemCommand,
};
use crate::store::ChunkDataStore;
use crate::table::{data, Row, TableValue, TimestampValue};
use crate::util::decimal::{Decimal, Decimal96};
use crate::util::strings::{path_to_string, sql_for_log};
use crate::CubeError;
use crate::{
    app_metrics,
    metastore::{Column, ColumnType, MetaStore},
    store::DataFrame,
};
use data::create_array_builder;
use datafusion::cube_ext::catch_unwind::async_try_with_catch_unwind;
use deepsize::DeepSizeOf;

pub mod alter_table;
pub mod branches;
pub mod cache;
pub mod cachestore;
pub(crate) mod depth;
mod explain_detailed;
pub mod parser;
mod result_chunks;
pub(crate) mod table_creator;

use crate::cluster::rate_limiter::ProcessRateLimiter;
use crate::sql::cachestore::CacheStoreSqlService;
use crate::sql::result_chunks::{encode_arrow_ipc, rows_to_batch};
pub use crate::sql::result_chunks::{ArrowChunk, ArrowChunks};
use crate::util::metrics;
use mockall::automock;
use table_creator::{convert_columns_type, TableCreator, TableOfQuery};
pub use table_creator::{TableExtensionService, TableExtensionServiceImpl};

pub enum QueryResult {
    Frame(Arc<DataFrame>),
    Stream {
        schema: SchemaRef,
        batches: BoxStream<'static, Result<RecordBatch, CubeError>>,
        /// Counts the result against a memory limit until it's converted.
        memory: Option<ResultMemory>,
    },
}

/// Fails if there is no memory left to turn the batches into rows.
fn grow_for_rows(memory: &Option<ResultMemory>, batches: &[RecordBatch]) -> Result<(), CubeError> {
    let Some(memory) = memory else {
        return Ok(());
    };
    let row_size = |batch: &RecordBatch| {
        std::mem::size_of::<Row>() + batch.num_columns() * std::mem::size_of::<TableValue>()
    };
    let rows = batches.iter().map(|b| b.num_rows() * row_size(b));
    // Strings are copied out of the batches.
    memory.try_grow(rows.sum::<usize>() + batches.iter().map(batch_size).sum::<usize>())
}

impl QueryResult {
    pub fn schema(&self) -> SchemaRef {
        match self {
            QueryResult::Frame(df) => df.get_schema(),
            QueryResult::Stream { schema, .. } => schema.clone(),
        }
    }

    pub async fn collect(self) -> Result<Arc<DataFrame>, CubeError> {
        match self {
            QueryResult::Frame(df) => Ok(df),
            QueryResult::Stream {
                batches, memory, ..
            } => {
                let acc: Vec<RecordBatch> = batches.try_collect().await?;
                grow_for_rows(&memory, &acc)?;

                let df = cube_ext::spawn_blocking(move || -> Result<DataFrame, CubeError> {
                    let _memory = memory;
                    batches_to_dataframe(acc)
                })
                .await??;

                Ok(Arc::new(df))
            }
        }
    }

    pub async fn to_arrow_ipc_stream(self) -> Result<Vec<u8>, CubeError> {
        // It's used to handle conversion + write in single spawn_blocking
        enum Pending {
            // CPU-bound task should be converted on spawn_blocking
            Frame(Arc<DataFrame>),
            Batches {
                schema: SchemaRef,
                batches: Vec<RecordBatch>,
                memory: Option<ResultMemory>,
            },
        }
        let pending = match self {
            QueryResult::Frame(df) => Pending::Frame(df),
            QueryResult::Stream {
                schema,
                batches,
                memory,
            } => {
                let batches: Vec<RecordBatch> = batches.try_collect().await?;
                if let Some(memory) = &memory {
                    memory.try_grow(batches.iter().map(batch_size).sum())?;
                }
                Pending::Batches {
                    schema,
                    batches,
                    memory,
                }
            }
        };

        cube_ext::spawn_blocking(move || -> Result<Vec<u8>, CubeError> {
            let (schema, batches, _memory) = match pending {
                Pending::Frame(df) => {
                    let batch = rows_to_batch(&df, 0..df.get_rows().len())?;
                    (batch.schema(), vec![batch], None)
                }
                Pending::Batches {
                    schema,
                    batches,
                    memory,
                } => (schema, batches, memory),
            };
            encode_arrow_ipc(&schema, &batches)
        })
        .await?
    }

    /// Splits the result into messages of about `chunk_size` bytes, made as they are asked for.
    pub fn into_arrow_chunks(self, chunk_size: usize) -> ArrowChunks {
        ArrowChunks::new(self, chunk_size)
    }
}

impl std::fmt::Debug for QueryResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryResult::Frame(df) => f.debug_tuple("Frame").field(df).finish(),
            QueryResult::Stream { schema, .. } => f
                .debug_struct("Stream")
                .field("schema", schema)
                .finish_non_exhaustive(),
        }
    }
}

impl PartialEq for QueryResult {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (QueryResult::Frame(a), QueryResult::Frame(b)) => a == b,
            // Streaming results carry a live BoxStream and aren't comparable.
            _ => false,
        }
    }
}

impl From<DataFrame> for QueryResult {
    fn from(df: DataFrame) -> Self {
        QueryResult::Frame(Arc::new(df))
    }
}

impl From<Arc<DataFrame>> for QueryResult {
    fn from(df: Arc<DataFrame>) -> Self {
        QueryResult::Frame(df)
    }
}

#[automock]
#[async_trait]
pub trait SqlService: DIService + Send + Sync {
    async fn exec_query(&self, query: &str) -> Result<QueryResult, CubeError>;

    async fn exec_query_with_context(
        &self,
        context: SqlQueryContext,
        query: &str,
    ) -> Result<QueryResult, CubeError>;

    /// Exposed only for tests. Worker plan created as if all partitions are on the same worker.
    async fn plan_query(&self, query: &str) -> Result<QueryPlans, CubeError>;

    /// Exposed only for tests. Worker plan created as if all partitions are on the same worker.
    async fn plan_query_with_context(
        &self,
        context: SqlQueryContext,
        query: &str,
    ) -> Result<QueryPlans, CubeError>;

    async fn upload_temp_file(
        &self,
        context: SqlQueryContext,
        name: String,
        file_path: &Path,
    ) -> Result<(), CubeError>;

    async fn temp_uploads_dir(&self, context: SqlQueryContext) -> Result<String, CubeError>;
}

pub struct QueryPlans {
    pub router: Arc<dyn ExecutionPlan>,
    pub worker: Arc<dyn ExecutionPlan>,
}

#[derive(Serialize, Deserialize, Clone, Hash, Eq, PartialEq, Debug, DeepSizeOf)]
pub struct InlineTable {
    pub id: u64,
    pub name: String,
    pub data: Arc<DataFrame>,
}
pub type InlineTables = Vec<InlineTable>;

impl InlineTable {
    pub fn new(id: u64, name: String, data: Arc<DataFrame>) -> Self {
        Self { id, name, data }
    }
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub enum QueryParameter {
    Null,
    StringValue(String),
    BoolValue(bool),
    BinaryValue(Vec<u8>),
    Int64Value(i64),
    Float64Value(f64),
}

impl QueryParameter {
    pub fn get_type(&self) -> &'static str {
        match self {
            QueryParameter::Null => "null",
            QueryParameter::StringValue(_) => "string",
            QueryParameter::BoolValue(_) => "bool",
            QueryParameter::BinaryValue(_) => "binary",
            QueryParameter::Int64Value(_) => "int64",
            QueryParameter::Float64Value(_) => "float64",
        }
    }

    pub fn try_as_u64(&self) -> Result<u64, String> {
        match self {
            QueryParameter::Int64Value(v) => u64::try_from(*v)
                .map_err(|err| format!("value must be a valid unsigned integer, error: {}", err)),
            other => Err(format!(
                "Wrong parameters type, actual: {}, expected: integer parameter",
                other.get_type()
            )),
        }
    }
}

pub type QueryParameters = Vec<QueryParameter>;

/// Dialect a client writes its SQL in. SQL stored in the metastore is always `Legacy`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, Hash, Eq, PartialEq, DeepSizeOf)]
pub enum SqlDialect {
    /// [`MySqlDialectWithBackTicks`]
    #[default]
    Legacy,
    Postgres,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct SqlQueryContext {
    pub user: Option<String>,
    pub inline_tables: InlineTables,
    pub trace_obj: Option<String>,
    pub process_id: Option<String>,
    pub parameters: Option<QueryParameters>,
    #[serde(default)]
    pub dialect: SqlDialect,
    /// The caller reads a large result in parts, as the query makes them. Services that run
    /// queries in other processes gather the whole result where the query runs otherwise.
    #[serde(default)]
    pub stream_result: bool,
}

impl SqlQueryContext {
    pub fn with_user(&self, user: Option<String>) -> Self {
        let mut res = self.clone();
        res.user = user;
        res
    }

    pub fn with_inline_tables(&self, inline_tables: &InlineTables) -> Self {
        let mut res = self.clone();
        res.inline_tables = inline_tables.clone();
        res
    }

    pub fn with_trace_obj(&self, trace_obj: Option<String>) -> Self {
        let mut res = self.clone();
        res.trace_obj = trace_obj;
        res
    }

    pub fn with_process_id(&self, process_id: Option<String>) -> Self {
        let mut res = self.clone();
        res.process_id = process_id;
        res
    }

    pub fn with_parameters(&self, parameters: &Option<QueryParameters>) -> Self {
        let mut res = self.clone();
        res.parameters = parameters.clone();
        res
    }

    pub fn with_dialect(&self, dialect: SqlDialect) -> Self {
        let mut res = self.clone();
        res.dialect = dialect;
        res
    }

    pub fn with_stream_result(&self, stream_result: bool) -> Self {
        let mut res = self.clone();
        res.stream_result = stream_result;
        res
    }
}

pub struct SqlServiceImpl {
    db: Arc<dyn MetaStore>,
    cachestore: CacheStoreSqlService,
    chunk_store: Arc<dyn ChunkDataStore>,
    remote_fs: Arc<dyn RemoteFs>,
    limits: Arc<ConcurrencyLimits>,
    query_planner: Arc<dyn QueryPlanner>,
    query_executor: Arc<dyn QueryExecutor>,
    cluster: Arc<dyn Cluster>,
    config_obj: Arc<dyn ConfigObj>,
    rows_per_chunk: usize,
    query_timeout: Duration,
    cache: Arc<SqlResultCache>,
    table_creator: Arc<TableCreator>,
    iceberg: Arc<dyn IcebergService>,
}

crate::di_service!(SqlServiceImpl, [SqlService]);
crate::di_service!(MockSqlService, [SqlService]);

impl SqlServiceImpl {
    pub fn new(
        db: Arc<dyn MetaStore>,
        cachestore: Arc<dyn CacheStore>,
        chunk_store: Arc<dyn ChunkDataStore>,
        limits: Arc<ConcurrencyLimits>,
        query_planner: Arc<dyn QueryPlanner>,
        query_executor: Arc<dyn QueryExecutor>,
        cluster: Arc<dyn Cluster>,
        import_service: Arc<dyn ImportService>,
        table_extension_service: Arc<dyn TableExtensionService>,
        config_obj: Arc<dyn ConfigObj>,
        remote_fs: Arc<dyn RemoteFs>,
        rows_per_chunk: usize,
        query_timeout: Duration,
        create_table_timeout: Duration,
        cache: Arc<SqlResultCache>,
        process_rate_limiter: Arc<dyn ProcessRateLimiter>,
        iceberg: Arc<dyn IcebergService>,
    ) -> Arc<SqlServiceImpl> {
        Arc::new(SqlServiceImpl {
            cachestore: CacheStoreSqlService::new(
                cachestore,
                query_planner.clone(),
                process_rate_limiter,
            ),
            table_creator: TableCreator::new(
                db.clone(),
                cluster.clone(),
                import_service,
                table_extension_service,
                config_obj.clone(),
                create_table_timeout,
                cache.clone(),
            ),
            db,
            chunk_store,
            limits,
            query_planner,
            query_executor,
            cluster,
            config_obj,
            rows_per_chunk,
            query_timeout,
            remote_fs,
            cache,
            iceberg,
        })
    }

    async fn create_schema(
        &self,
        name: String,
        if_not_exists: bool,
    ) -> Result<IdRow<Schema>, CubeError> {
        self.db.create_schema(name, if_not_exists).await
    }

    async fn create_partitioned_index(
        &self,
        schema: String,
        name: String,
        columns: Vec<ColumnDef>,
        if_not_exists: bool,
    ) -> Result<IdRow<MultiIndex>, CubeError> {
        let columns = convert_columns_type(&columns, self.config_obj.allow_decimal128())?;
        self.db
            .create_partitioned_index(schema, name, columns, if_not_exists)
            .await
    }

    async fn create_index(
        &self,
        schema_name: String,
        table_name: String,
        name: String,
        columns: &Vec<Ident>,
    ) -> Result<IdRow<Index>, CubeError> {
        Ok(self
            .db
            .create_index(
                schema_name,
                table_name,
                IndexDef {
                    name,
                    multi_index: None,
                    columns: columns
                        .iter()
                        .map(|c| normalize_for_column_name(&c))
                        .collect(),
                    index_type: IndexType::Regular, //TODO realize aggregate index here too
                },
            )
            .await?)
    }

    async fn insert_data<'a>(
        &'a self,
        schema_name: String,
        table_name: String,
        columns: &'a Vec<Ident>,
        data: &'a Vec<Vec<Expr>>,
    ) -> Result<u64, CubeError> {
        let table = self
            .db
            .get_table(schema_name.clone(), table_name.clone())
            .await?;
        let table_columns = table.get_row().clone();
        let table_columns = table_columns.get_columns();
        let mut real_col: Vec<&Column> = Vec::new();
        for column in columns {
            let c = if let Some(item) = table_columns
                .iter()
                .find(|voc| *voc.get_name() == normalize_for_column_name(&column))
            {
                item
            } else {
                return Err(CubeError::user(format!(
                    "Column {} is not present in table {}.{}.",
                    normalize_for_column_name(&column),
                    schema_name,
                    table_name
                )));
            };
            real_col.push(c);
        }

        let mut ingestion = Ingestion::new(
            self.db.clone(),
            self.chunk_store.clone(),
            self.limits.clone(),
            table.clone(),
        );
        for rows_chunk in data.chunks(self.rows_per_chunk) {
            let rows = parse_chunk(rows_chunk, &real_col)?;
            ingestion.queue_data_frame(rows).await?;
        }
        ingestion.wait_completion().await?;
        Ok(data.len() as u64)
    }

    async fn dump_select_inputs(
        &self,
        query: &str,
        q: Box<Query>,
    ) -> Result<Arc<DataFrame>, CubeError> {
        // TODO: metastore snapshot must be consistent wrt the dumped data.
        let logical_plan = self
            .query_planner
            .logical_plan(
                DFStatement::Statement(Box::new(Statement::Query(q))),
                &InlineTables::new(),
                None,
            )
            .await?;

        let mut dump_dir = PathBuf::from(&self.remote_fs.local_path().await?);
        dump_dir.push("dumps");
        tokio::fs::create_dir_all(&dump_dir).await?;

        let dump_dir = TempDir::new_in(&dump_dir)?.into_path();
        let meta_dir = path_to_string(dump_dir.join("metastore-backup"))?;

        log::debug!("Dumping metastore to {}", meta_dir);
        self.db.debug_dump(meta_dir).await?;

        match logical_plan {
            QueryPlan::Select(p, _) => {
                let data_dir = dump_dir.join("data");
                tokio::fs::create_dir(&data_dir).await?;
                log::debug!("Dumping data files to {:?}", data_dir);
                // TODO: download in parallel.
                for (_, f, size, _) in p.all_required_files() {
                    let f = self.remote_fs.download_file(f, size).await?;
                    let name = Path::new(&f).file_name().ok_or_else(|| {
                        CubeError::internal(format!("Could not get filename of '{}'", f))
                    })?;
                    tokio::fs::copy(&f, data_dir.join(&name)).await?;
                }
            }
            QueryPlan::Meta(_) => {}
        }

        let query_file = dump_dir.join("query.sql");
        File::create(query_file)
            .await?
            .write_all(query.as_bytes())
            .await?;

        log::debug!("Wrote debug dump to {:?}", dump_dir);

        let dump_dir = path_to_string(dump_dir)?;
        let columns = vec![Column::new("dump_path".to_string(), ColumnType::String, 0)];
        Ok(Arc::new(DataFrame::new(
            columns,
            vec![Row::new(vec![TableValue::String(dump_dir)])],
        )))
    }

    /// `analyze` builds and shows the physical plans on the router and the workers.
    async fn explain(
        &self,
        statement: Statement,
        analyze: bool,
    ) -> Result<Arc<DataFrame>, CubeError> {
        fn extract_worker_plans(
            p: &Arc<dyn ExecutionPlan>,
        ) -> Result<Option<(Vec<(String, PreSerializedPlan)>, WorkerPlanningParams)>, CubeError>
        {
            if let Some(p) = find_topmost_cluster_send_exec(p) {
                Ok(Some((p.worker_plans()?, p.worker_planning_params())))
            } else {
                Ok(None)
            }
        }

        let query_plan = self
            .query_planner
            .logical_plan(
                DFStatement::Statement(Box::new(statement)),
                &InlineTables::new(),
                None,
            )
            .await?;
        let res = match query_plan {
            QueryPlan::Select(serialized, _) => {
                let res = if !analyze {
                    let logical_plan = serialized.logical_plan();

                    DataFrame::new(
                        vec![Column::new(
                            "logical plan".to_string(),
                            ColumnType::String,
                            0,
                        )],
                        vec![Row::new(vec![TableValue::String(pp_plan(&logical_plan))])],
                    )
                } else {
                    let cluster = self.cluster.clone();
                    let executor = self.query_executor.clone();
                    let headers: Vec<Column> = vec![
                        Column::new("node type".to_string(), ColumnType::String, 0),
                        Column::new("node name".to_string(), ColumnType::String, 1),
                        Column::new("physical plan".to_string(), ColumnType::String, 2),
                    ];
                    let mut rows = Vec::new();

                    let router_plan = executor
                        .router_plan(serialized.to_serialized_plan()?, cluster)
                        .await?
                        .0;
                    rows.push(Row::new(vec![
                        TableValue::String("router".to_string()),
                        TableValue::String("".to_string()),
                        TableValue::String(pp_phys_plan(router_plan.as_ref())),
                    ]));

                    if let Some((worker_plans, worker_planning_params)) =
                        extract_worker_plans(&router_plan)?
                    {
                        let worker_futures = worker_plans
                            .into_iter()
                            .map(|(name, plan)| async move {
                                self.cluster
                                    .run_explain_analyze(
                                        &name,
                                        plan.to_serialized_plan()?,
                                        worker_planning_params,
                                    )
                                    .await
                                    .map(|p| (name, p))
                            })
                            .collect::<Vec<_>>();
                        join_all(worker_futures)
                            .await
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?
                            .into_iter()
                            .for_each(|(name, pp_plan)| {
                                rows.push(Row::new(vec![
                                    TableValue::String("worker".to_string()),
                                    TableValue::String(name.to_string()),
                                    TableValue::String(pp_plan),
                                ]));
                            });
                    }

                    DataFrame::new(headers, rows)
                };
                Ok(res)
            }
            QueryPlan::Meta(logical_plan) => {
                if !analyze {
                    Ok(DataFrame::new(
                        vec![Column::new(
                            "logical plan".to_string(),
                            ColumnType::String,
                            0,
                        )],
                        vec![Row::new(vec![TableValue::String(pp_plan(&logical_plan))])],
                    ))
                } else {
                    Err(CubeError::user(
                        "EXPLAIN ANALYZE is not supported for selects from system tables"
                            .to_string(),
                    ))
                }
            }
        }?;
        Ok(Arc::new(res))
    }
}

// Cache and queue commands are not units of work to trace. The parser dispatches them on the
// leading word, so the same test tells them apart without parsing.
fn is_cachestore_command(query: &str) -> bool {
    let leading_word = query
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    leading_word.eq_ignore_ascii_case("cache") || leading_word.eq_ignore_ascii_case("queue")
}

fn statement_kind(statement: &CubeStoreStatement) -> &'static str {
    match statement {
        CubeStoreStatement::Statement(Statement::Query(_)) => "select",
        CubeStoreStatement::Statement(Statement::Insert(_)) => "insert",
        CubeStoreStatement::Statement(Statement::Drop { .. }) => "drop",
        CubeStoreStatement::Statement(Statement::CreateIndex(_)) => "create_index",
        CubeStoreStatement::Statement(Statement::Explain { .. }) => "explain",
        CubeStoreStatement::Statement(_) => "other",
        CubeStoreStatement::CreateTable { .. } => "create_table",
        CubeStoreStatement::CreateSchema { .. } => "create_schema",
        CubeStoreStatement::CreateSource { .. } => "create_source",
        CubeStoreStatement::ExecuteProcedure { .. } => "execute_procedure",
        CubeStoreStatement::AlterTable { .. } => "alter_table",
        CubeStoreStatement::ChangeReference { .. } => "change_reference",
        CubeStoreStatement::WriteToBranch {
            statement: Statement::Insert(_),
            ..
        } => "insert",
        CubeStoreStatement::WriteToBranch { .. } => "other",
        CubeStoreStatement::Cache(_) => "cache",
        CubeStoreStatement::Queue(_) => "queue",
        CubeStoreStatement::System(_) => "system",
        CubeStoreStatement::Dump(_) => "dump",
        CubeStoreStatement::ExplainAnalyzeDetailed(_) => "explain",
    }
}

fn filter_sql_option_key_value(opt: &SqlOption) -> Option<(&Ident, &Expr)> {
    if let SqlOption::KeyValue { key, value } = opt {
        Some((key, value))
    } else {
        None
    }
}

/// Reads the option of `CREATE TABLE` with the end of the time range that the rows are from.
fn build_range_end(options: &[SqlOption]) -> Result<Option<DateTime<Utc>>, CubeError> {
    options
        .iter()
        .filter_map(filter_sql_option_key_value)
        .find(|&(name, _)| name.value == "build_range_end")
        .map_or(Result::Ok(None), |(_, value)| match value {
            Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(build_range_end),
                ..
            }) => {
                let ts = timestamp_from_string(build_range_end.as_str())?;
                let utc = Utc.timestamp_nanos(ts.get_time_stamp());
                Result::Ok(Some(utc))
            }
            _ => Result::Err(CubeError::user(format!("Bad build_range_end {}", value))),
        })
}

pub fn string_prop(credentials: &Vec<SqlOption>, prop_name: &str) -> Option<String> {
    for credential in credentials {
        let SqlOption::KeyValue { key, value } = credential else {
            continue;
        };
        if key.value != prop_name {
            continue;
        }
        return if let Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(v),
            ..
        }) = value
        {
            Some(v.to_string())
        } else {
            None
        };
    }
    return None;
}

pub fn boolean_prop(credentials: &Vec<SqlOption>, prop_name: &str) -> Option<bool> {
    for credential in credentials {
        let SqlOption::KeyValue { key, value } = credential else {
            continue;
        };
        if key.value != prop_name {
            continue;
        }
        return if let Expr::Value(ValueWithSpan {
            value: Value::Boolean(v),
            ..
        }) = value
        {
            Some(*v)
        } else {
            None
        };
    }
    return None;
}

/// Normalizes an ident used for a column name -- hypothetically, by calling `to_ascii_lowercase()`
/// when it is unquoted.  But actually it does nothing -- unquoted column names are being treated
/// case sensitively, repeating our behavior for the DF upgrade.  This function serves as a marker
/// for specific places where we were calling `to_lowercase()` in the DF upgrade branch in case we
/// want to change those back.
///
/// See also:  our function `sql_to_rel_options()`, which turns off unqualified ident normalization
/// in DataFusion.
pub fn normalize_for_column_name(ident: &Ident) -> String {
    // Don't normalize.  We didn't pre-DF upgrade.
    ident.value.clone()

    // Uses to_ascii_lowercase on unquoted identifiers.
    // datafusion::sql::planner::IdentNormalizer::new(true).normalize(ident.clone())
}

/// Normalizes an ident used for "source" names -- hypothetically, this might call
/// `to_ascii_lowercase()`, but actually it does nothing.  See comment for
/// `normalize_for_column_name`.
pub fn normalize_for_source_name(ident: &Ident) -> String {
    ident.value.clone()
}

/// Normalizes an ident used for schema or table names.  This in particular ran into backwards
/// compatibility issues with pre-DF-upgrade Cubestores, or pre-upgrade Cube instances.  Using
/// `to_lowercase()` on unquoted identifiers used by CREATE SCHEMA didn't work so well because later
/// queries to information_schema used mixed-case quoted string values.  See also comment for
/// `normalize_for_column_name`.
pub fn normalize_for_schema_table_or_index_name(ident: &Ident) -> String {
    ident.value.clone()
}

#[derive(Debug)]
pub struct MySqlDialectWithBackTicks {}

impl Dialect for MySqlDialectWithBackTicks {
    // TODO upgrade DF: There are unimplemented functions as of sqlparser 0.50.0.

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' || ch == '`'
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        // See https://dev.mysql.com/doc/refman/8.0/en/identifiers.html.
        // We don't yet support identifiers beginning with numbers, as that
        // makes it hard to distinguish numeric literals.
        (ch >= 'a' && ch <= 'z')
            || (ch >= 'A' && ch <= 'Z')
            || ch == '_'
            || ch == '$'
            || (ch >= '\u{0080}' && ch <= '\u{ffff}')
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.is_identifier_start(ch) || (ch >= '0' && ch <= '9')
    }

    // Behavior we previously had hard-coded into sqlparser
    fn supports_string_literal_backslash_escape(&self) -> bool {
        true
    }
}

impl SqlServiceImpl {
    async fn exec_statement(
        &self,
        mut context: SqlQueryContext,
        query: &str,
    ) -> Result<QueryResult, CubeError> {
        if !query.to_lowercase().starts_with("insert") && !query.to_lowercase().contains("password")
        {
            trace!("Query: '{}'", sql_for_log(query));
        }

        if let Some(data_frame) = SqlServiceImpl::handle_workbench_queries(query) {
            return Ok(data_frame.into());
        }

        let ast = {
            let tokens = StatementTokens::new(query, context.parameters.take(), context.dialect)?;
            let names = tokens.two_part_names();
            let own_tables = if names.is_empty() {
                names
            } else {
                self.iceberg.own_tables(names).await?
            };
            let mut parser = CubeStoreParser::with_own_tables(tokens, own_tables);
            let ast = parser.parse_statement()?;
            if matches!(ast, CubeStoreStatement::Statement(Statement::Query(_))) {
                // The result cache tells apart queries by their parameters
                context.parameters = parser.into_parameters();
            }
            ast
        };
        // trace!("AST is: {:?}", ast);
        tracing::Span::current().record("cubestore.query.kind", statement_kind(&ast));
        match ast {
            CubeStoreStatement::Statement(Statement::ShowVariable { variable }) => {
                if variable.len() != 1 {
                    return Err(CubeError::user(format!(
                        "Only one variable supported in SHOW, but got {}",
                        variable.len()
                    )));
                }
                match variable[0].value.to_lowercase() {
                    s if s == "schemas" => Ok(DataFrame::from(self.db.get_schemas().await?).into()),
                    s if s == "tables" => Ok(DataFrame::from(self.db.get_tables().await?).into()),
                    s if s == "chunks" => {
                        Ok(DataFrame::from(self.db.chunks_table().all_rows().await?).into())
                    }
                    s if s == "indexes" => {
                        Ok(DataFrame::from(self.db.index_table().all_rows().await?).into())
                    }
                    s if s == "partitions" => {
                        Ok(DataFrame::from(self.db.partition_table().all_rows().await?).into())
                    }
                    x => Err(CubeError::user(format!("Unknown SHOW: {}", x))),
                }
            }
            CubeStoreStatement::System(command) => match command {
                SystemCommand::KillAllJobs => {
                    self.db.delete_all_jobs().await?;
                    Ok(DataFrame::empty().into())
                }
                SystemCommand::Repartition { partition_id } => {
                    let partition = self.db.get_partition(partition_id).await?;
                    self.cluster.schedule_repartition(&partition).await?;
                    Ok(DataFrame::empty().into())
                }
                SystemCommand::PanicWorker => {
                    let cluster = self.cluster.clone();
                    let workers = self.config_obj.select_workers();
                    let plan = SerializedPlan::try_new(
                        PanicWorkerNode {}.into_plan(),
                        PlanningMeta {
                            indices: Vec::new(),
                            multi_part_subtree: HashMap::new(),
                            pushable_chunk_filters: Vec::new(),
                        },
                        None,
                    )
                    .await?;
                    if workers.len() == 0 {
                        let executor = self.query_executor.clone();
                        match async_try_with_catch_unwind(
                            executor.execute_router_plan(plan, cluster),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(panic) => Err(CubeError::from(panic)),
                        }?;
                    } else {
                        let worker = &workers[0];
                        cluster
                            .run_select(worker, plan, WorkerPlanningParams::no_worker())
                            .await?;
                    }
                    panic!("worker did not panic")
                }
                SystemCommand::Drop(command) => match command {
                    DropCommand::DropQueryCache => {
                        self.cache.clear().await;

                        Ok(DataFrame::empty().into())
                    }
                    DropCommand::DropAllCache => {
                        self.cache.clear().await;

                        Ok(DataFrame::empty().into())
                    }
                },
                SystemCommand::MetaStore(command) => match command {
                    MetaStoreCommand::SetCurrent { id } => {
                        self.db.set_current_snapshot(id).await?;
                        Ok(DataFrame::empty().into())
                    }
                    MetaStoreCommand::Compaction => {
                        self.db.compaction().await?;
                        Ok(DataFrame::empty().into())
                    }
                    MetaStoreCommand::Healthcheck => {
                        self.db.healthcheck().await?;
                        Ok(DataFrame::empty().into())
                    }
                    MetaStoreCommand::Truncate => {
                        self.db.truncate().await?;
                        Ok(DataFrame::empty().into())
                    }
                },
                SystemCommand::CacheStore(command) => Ok(self
                    .cachestore
                    .exec_system_command_with_context(context, command)
                    .await?
                    .into()),
            },
            CubeStoreStatement::Statement(Statement::Set(_)) => Ok(DataFrame::empty().into()),
            CubeStoreStatement::CreateSchema {
                schema_name,
                if_not_exists,
            } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "create_schema")]),
                );

                if self
                    .iceberg
                    .create_namespace(&schema_name, if_not_exists)
                    .await?
                {
                    return Ok(DataFrame::empty().into());
                }
                if schema_name.0.len() > 1 {
                    return Err(CubeError::user(format!(
                        "Iceberg source '{}' is not found",
                        schema_name.0[0]
                    )));
                }

                let name =
                    normalize_for_schema_table_or_index_name(schema_name.0[0].as_ident().unwrap());
                let res = self.create_schema(name, if_not_exists).await?;
                Ok(DataFrame::from(vec![res]).into())
            }
            // Forms of CREATE TABLE that end up here, such as TEMPORARY, are not supported.
            CubeStoreStatement::Statement(statement)
                if iceberg::writes_iceberg(&statement)
                    && !matches!(statement, Statement::CreateTable(_)) =>
            {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "write_iceberg")]),
                );
                let written = self
                    .iceberg
                    .write(statement, &context.inline_tables)
                    .await?;
                Ok(written.into())
            }
            CubeStoreStatement::WriteToBranch { statement, branch } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "write_iceberg")]),
                );
                let written = self
                    .iceberg
                    .write_to_branch(statement, &branch.value, &context.inline_tables)
                    .await?;
                Ok(written.into())
            }
            CubeStoreStatement::ChangeReference { table, change } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "write_iceberg")]),
                );
                self.iceberg.change_reference(&table, change).await?;
                Ok(DataFrame::empty().into())
            }
            CubeStoreStatement::ExecuteProcedure {
                table,
                procedure,
                arguments,
            } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "maintain_iceberg")]),
                );
                let maintained = self.iceberg.maintain(&table, &procedure, &arguments);
                Ok(maintained.await?.into())
            }
            CubeStoreStatement::AlterTable {
                table,
                if_exists,
                alteration,
            } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "alter_iceberg_table")]),
                );
                self.iceberg.alter(&table, if_exists, alteration).await?;
                Ok(DataFrame::empty().into())
            }
            CubeStoreStatement::CreateTable {
                create_table,
                indexes,
                aggregates,
                locations,
                unique_key,
                partitioned_index,
            } if iceberg::writes_iceberg(&create_table) => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag(
                        "command",
                        "create_iceberg_table",
                    )]),
                );
                let only_for_cube_store = [
                    (!indexes.is_empty(), "INDEX"),
                    (aggregates.is_some(), "AGGREGATIONS"),
                    (locations.is_some(), "LOCATION"),
                    (unique_key.is_some(), "UNIQUE KEY"),
                    (partitioned_index.is_some(), "PARTITIONED INDEX"),
                ];
                if let Some((_, clause)) = only_for_cube_store.iter().find(|(used, _)| *used) {
                    return Err(CubeError::user(format!(
                        "Iceberg tables don't support {} in CREATE TABLE",
                        clause
                    )));
                }
                let created = self
                    .iceberg
                    .write(create_table, &context.inline_tables)
                    .await?;
                Ok(created.into())
            }
            CubeStoreStatement::CreateTable {
                create_table:
                    Statement::CreateTable(CreateTable {
                        name,
                        columns,
                        external,
                        table_options,
                        if_not_exists,
                        partition_by,
                        query,
                        ..
                    }),
                indexes,
                aggregates,
                locations,
                unique_key,
                partitioned_index,
            } => {
                let with_options = match table_options {
                    CreateTableOptions::With(options) => options,
                    _ => Vec::new(),
                };
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "create_table")]),
                );

                if partition_by.is_some() {
                    return Err(CubeError::user(
                        "PARTITION BY is supported for iceberg tables only".to_string(),
                    ));
                }
                let nv = &name.0;
                if nv.len() != 2 {
                    return Err(CubeError::user(format!(
                        "Schema's name should be present in table name but found: {}",
                        name
                    )));
                }
                let schema_name =
                    &normalize_for_schema_table_or_index_name(nv[0].as_ident().unwrap());
                let table_name =
                    &normalize_for_schema_table_or_index_name(nv[1].as_ident().unwrap());
                if let Some(query) = query {
                    let not_for_queries = [
                        (!columns.is_empty(), "a list of columns"),
                        (locations.is_some(), "LOCATION"),
                        (unique_key.is_some(), "UNIQUE KEY"),
                        (partitioned_index.is_some(), "PARTITIONED INDEX"),
                    ];
                    if let Some((_, clause)) = not_for_queries.iter().find(|(used, _)| *used) {
                        return Err(CubeError::user(format!(
                            "CREATE TABLE ... AS SELECT doesn't support {}",
                            clause
                        )));
                    }
                    let options = with_options.iter();
                    let mut options = options.filter_map(filter_sql_option_key_value);
                    if let Some((name, _)) =
                        options.find(|(name, _)| name.value != "build_range_end")
                    {
                        return Err(CubeError::user(format!(
                            "CREATE TABLE ... AS SELECT doesn't support the option {}",
                            name
                        )));
                    }
                    let table = TableOfQuery {
                        schema_name: schema_name.clone(),
                        table_name: table_name.clone(),
                        if_not_exists,
                        query,
                        inline_tables: context.inline_tables.clone(),
                        indexes,
                        aggregates,
                        build_range_end: build_range_end(&with_options)?,
                    };
                    let creator = self.table_creator.clone();
                    // Boxed, because otherwise every statement takes the stack of this one.
                    let created = creator.create_table_as(self.iceberg.clone(), table);
                    return Ok(DataFrame::from(vec![Box::pin(created).await?]).into());
                }
                let mut import_format = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "input_format")
                    .map_or(Result::Ok(ImportFormat::CSV), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(input_format),
                            ..
                        }) => match input_format.as_str() {
                            "csv" => Result::Ok(ImportFormat::CSV),
                            "csv_no_header" => Result::Ok(ImportFormat::CSVNoHeader),
                            _ => {
                                Result::Err(CubeError::user(format!("Bad input_format {}", value)))
                            }
                        },
                        _ => Result::Err(CubeError::user(format!("Bad input format {}", value))),
                    })?;

                let delimiter = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "delimiter")
                    .map_or(Ok(None), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(delimiter),
                            ..
                        }) => match delimiter.as_str() {
                            "tab" => Ok(Some('\t')),
                            "^A" => Ok(Some('\u{0001}')),
                            s if s.len() != 1 => {
                                Err(CubeError::user(format!("Bad delimiter {}", value)))
                            }
                            s => Ok(Some(s.chars().next().unwrap())),
                        },
                        _ => Err(CubeError::user(format!("Bad delimiter {}", value))),
                    })?;

                let disable_quoting = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "disable_quoting")
                    .map_or(Ok(false), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::Boolean(value),
                            ..
                        }) => Ok(value.clone()),
                        _ => Err(CubeError::user(format!(
                            "Bad disable_quoting flag (expected boolean) {}",
                            value
                        ))),
                    })?;

                if let Some(delimiter) = delimiter {
                    let quote = if disable_quoting { None } else { Some('"') };
                    import_format = match import_format {
                        ImportFormat::CSV => ImportFormat::CSVOptions {
                            delimiter: Some(delimiter),
                            has_header: true,
                            escape: None,
                            quote,
                        },
                        ImportFormat::CSVNoHeader => ImportFormat::CSVOptions {
                            delimiter: Some(delimiter),
                            has_header: false,
                            escape: None,
                            quote,
                        },
                        ImportFormat::CSVOptions {
                            has_header,
                            escape,
                            quote,
                            ..
                        } => ImportFormat::CSVOptions {
                            delimiter: Some(delimiter),
                            has_header,
                            escape,
                            quote,
                        },
                    }
                }
                let build_range_end = build_range_end(&with_options)?;

                let seal_at = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "seal_at")
                    .map_or(Result::Ok(None), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(seal_at),
                            ..
                        }) => {
                            let ts = timestamp_from_string(&seal_at)?;
                            let utc = Utc.timestamp_nanos(ts.get_time_stamp());
                            Result::Ok(Some(utc))
                        }
                        _ => Result::Err(CubeError::user(format!("Bad seal_at {}", value))),
                    })?;
                let select_statement = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "select_statement")
                    .map_or(Result::Ok(None), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(select_statement),
                            ..
                        }) => Result::Ok(Some(select_statement.clone())),
                        _ => {
                            Result::Err(CubeError::user(format!("Bad select_statement {}", value)))
                        }
                    })?;
                let source_table = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "source_table")
                    .map_or(Result::Ok(None), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(source_table),
                            ..
                        }) => Result::Ok(Some(source_table.clone())),
                        _ => Result::Err(CubeError::user(format!("Bad source_table {}", value))),
                    })?;
                let stream_offset = with_options
                    .iter()
                    .filter_map(filter_sql_option_key_value)
                    .find(|&(name, _)| name.value == "stream_offset")
                    .map_or(Result::Ok(None), |(_, value)| match value {
                        Expr::Value(ValueWithSpan {
                            value: Value::SingleQuotedString(select_statement),
                            ..
                        }) => Result::Ok(Some(select_statement.clone())),
                        _ => Result::Err(CubeError::user(format!(
                            "Bad stream_offset {}. Expected string.",
                            value
                        ))),
                    })?;

                let res = self
                    .table_creator
                    .clone()
                    .create_table(
                        schema_name.clone(),
                        table_name.clone(),
                        &columns,
                        external,
                        if_not_exists,
                        locations,
                        Some(import_format),
                        build_range_end,
                        seal_at,
                        select_statement,
                        source_table,
                        stream_offset,
                        indexes,
                        unique_key,
                        aggregates,
                        partitioned_index,
                        &context.trace_obj,
                    )
                    .await?;
                Ok(DataFrame::from(vec![res]).into())
            }
            CubeStoreStatement::Statement(Statement::CreateIndex(CreateIndex {
                name,
                table_name,
                columns,
                ..
            })) => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "create_index")]),
                );

                if table_name.0.len() != 2 {
                    return Err(CubeError::user(format!(
                        "Schema's name should be present in table name but found: {}",
                        table_name
                    )));
                }
                let schema_name =
                    &normalize_for_schema_table_or_index_name(table_name.0[0].as_ident().unwrap());
                let table_name =
                    &normalize_for_schema_table_or_index_name(table_name.0[1].as_ident().unwrap());
                let name = name.ok_or(CubeError::user(format!(
                    "Index name is not defined during index creation for {}.{}",
                    schema_name, table_name
                )))?;
                let res = self
                    .create_index(
                        schema_name.to_string(),
                        table_name.to_string(),
                        name.to_string(),
                        &columns
                            .iter()
                            .map(|c| -> Result<_, _> {
                                if let Expr::Identifier(ident) = &c.column.expr {
                                    Ok(ident.clone())
                                } else {
                                    Err(CubeError::user(format!(
                                        "Unsupported column expression in index: {:?}",
                                        c.column.expr
                                    )))
                                }
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                    .await?;
                Ok(DataFrame::from(vec![res]).into())
            }
            CubeStoreStatement::CreateSource {
                name,
                source_type,
                credentials,
                or_update,
            } => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "create_source")]),
                );

                if or_update {
                    let creds = match source_type.as_str() {
                        "ksql" => {
                            let user = string_prop(&credentials, "user");
                            let password = string_prop(&credentials, "password");
                            let url = string_prop(&credentials, "url");
                            Ok(SourceCredentials::KSql {
                                user,
                                password,
                                url: url.ok_or(CubeError::user(
                                    "url is required as credential for ksql source".to_string(),
                                ))?,
                            })
                        }
                        "kafka" => {
                            let user = string_prop(&credentials, "user");
                            let password = string_prop(&credentials, "password");
                            let host = string_prop(&credentials, "host");
                            let use_ssl = boolean_prop(&credentials, "use_ssl");
                            Ok(SourceCredentials::Kafka {
                                user,
                                password,
                                host: host.ok_or(CubeError::user(
                                    "host is required as credential for kafka source".to_string(),
                                ))?,
                                use_ssl: use_ssl.unwrap_or(false),
                            })
                        }
                        "iceberg" if normalize_for_source_name(&name) == iceberg::OWN_SOURCE => {
                            Err(CubeError::user(format!(
                                "The iceberg source '{}' always exists and keeps its tables in the storage of Cube Store. Choose another name.",
                                iceberg::OWN_SOURCE
                            )))
                        }
                        "iceberg" => {
                            // Cube lists the tables of the source in schemas named
                            // `source.namespace`
                            if name.value.contains('.') {
                                return Err(CubeError::user(format!(
                                    "The name of an iceberg source can't have a dot: '{}'",
                                    name.value
                                )));
                            }
                            let settings = iceberg::catalog::settings_from_options(&credentials)?;
                            self.iceberg.check_source(&settings)?;
                            Ok(SourceCredentials::Iceberg(settings))
                        }
                        x => Err(CubeError::user(format!("Not supported stream type: {}", x))),
                    };
                    let source = self
                        .db
                        .create_or_update_source(normalize_for_source_name(&name), creds?)
                        .await?;
                    Ok(DataFrame::from(vec![source]).into())
                } else {
                    Err(CubeError::user(
                        "CREATE SOURCE OR UPDATE should be used instead".to_string(),
                    ))
                }
            }
            CubeStoreStatement::Statement(Statement::CreatePartitionedIndex {
                name,
                columns,
                if_not_exists,
            }) => {
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag(
                        "command",
                        "create_partitioned_index",
                    )]),
                );

                if name.0.len() != 2 {
                    return Err(CubeError::user(format!(
                        "Expected name for PARTITIONED INDEX in the form '<SCHEMA>.<INDEX>', found: {}",
                        name
                    )));
                }
                let schema = &name.0[0].as_ident().unwrap().value;
                let index = &name.0[1].as_ident().unwrap().value;
                let res = self
                    .create_partitioned_index(
                        schema.to_string(),
                        index.to_string(),
                        columns,
                        if_not_exists,
                    )
                    .await?;
                Ok(DataFrame::from(vec![res]).into())
            }
            CubeStoreStatement::Statement(Statement::Drop {
                object_type,
                names,
                if_exists,
                ..
            }) => {
                let command = match object_type {
                    // A schema with a dot in its name is in an Iceberg catalog.
                    ObjectType::Schema
                        if names.len() > 1 && names.iter().any(|name| name.0.len() > 1) =>
                    {
                        return Err(CubeError::user(
                            "DROP SCHEMA takes one iceberg schema at a time".to_string(),
                        ))
                    }
                    ObjectType::Schema
                        if self.iceberg.drop_namespace(&names[0], if_exists).await? =>
                    {
                        &"drop_iceberg_namespace"
                    }
                    ObjectType::Schema => {
                        let name = names[0]
                            .0
                            .iter()
                            .map(|part| part.as_ident().unwrap().value.as_str())
                            .join(".");
                        self.db.delete_schema(name).await?;
                        &"drop_schema"
                    }
                    ObjectType::Table => {
                        // A name that is wrong is found before any table is gone.
                        let mut ids = Vec::with_capacity(names.len());
                        for name in &names {
                            let parts: Vec<_> =
                                name.0.iter().filter_map(ObjectNamePart::as_ident).collect();
                            let (2, [schema, table]) = (name.0.len(), parts.as_slice()) else {
                                return Err(CubeError::user(format!(
                                    "Expected a table name in the form '<SCHEMA>.<TABLE>', found: {}",
                                    name
                                )));
                            };
                            let found = self
                                .db
                                .get_table(schema.value.clone(), table.value.clone())
                                .await;
                            match &found {
                                Err(_)
                                    if if_exists
                                        && !iceberg::has_table(
                                            self.db.as_ref(),
                                            &schema.value,
                                            &table.value,
                                        )
                                        .await? => {}
                                _ => ids.push(found?.get_id()),
                            }
                        }
                        for id in ids.into_iter().unique() {
                            let dropped = self.db.drop_table(id).await;
                            // Another statement may have dropped it since it was found.
                            if dropped.is_err()
                                && if_exists
                                && self.db.get_table_by_id(id).await.is_err()
                            {
                                continue;
                            }
                            dropped?;
                        }
                        &"drop_table"
                    }
                    ObjectType::PartitionedIndex => {
                        let schema = names[0].0[0].as_ident().unwrap().value.clone();
                        let name = names[0].0[1].as_ident().unwrap().value.clone();
                        self.db.drop_partitioned_index(schema, name).await?;
                        &"drop_partitioned_index"
                    }
                    _ => return Err(CubeError::user("Unsupported drop operation".to_string())),
                };

                app_metrics::DATA_QUERIES
                    .add_with_tags(1, Some(&vec![metrics::format_tag("command", command)]));

                Ok(DataFrame::empty().into())
            }
            CubeStoreStatement::Statement(Statement::Insert(Insert {
                table,
                columns,
                source,
                ..
            })) => {
                app_metrics::DATA_QUERIES
                    .add_with_tags(1, Some(&vec![metrics::format_tag("command", "insert")]));

                let TableObject::TableName(table_name) = table else {
                    return Err(CubeError::user(format!(
                        "Insert target is required to be a table name, instead of {}",
                        table
                    )));
                };
                let source = source.ok_or(CubeError::user(format!(
                    "Insert source is required for {}",
                    table_name
                )))?;

                let data = if let SetExpr::Values(values) = *source.body {
                    values
                        .rows
                        .into_iter()
                        .map(|row| row.content)
                        .collect::<Vec<_>>()
                } else {
                    return Err(CubeError::user(format!(
                        "Data should be present in query. Your query was '{}'",
                        query
                    )));
                };

                let nv = &table_name.0;
                if nv.len() != 2 {
                    return Err(CubeError::user(format!("Schema's name should be present in query (boo.table1). Your query was '{}'", query)));
                }
                let schema_name =
                    &normalize_for_schema_table_or_index_name(nv[0].as_ident().unwrap());
                let table_name =
                    &normalize_for_schema_table_or_index_name(nv[1].as_ident().unwrap());

                let columns = columns
                    .iter()
                    .map(|c| {
                        c.0.last()
                            .and_then(|p| p.as_ident())
                            .cloned()
                            .ok_or_else(|| CubeError::user(format!("Invalid insert column {}", c)))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.insert_data(schema_name.clone(), table_name.clone(), &columns, &data)
                    .await?;
                Ok(DataFrame::empty().into())
            }
            CubeStoreStatement::Queue(command) => Ok(self
                .cachestore
                .exec_queue_command_with_context(context, command)
                .await?
                .into()),
            CubeStoreStatement::Cache(command) => Ok(self
                .cachestore
                .exec_cache_command_with_context(context, command)
                .await?
                .into()),
            CubeStoreStatement::Statement(Statement::Query(q)) if iceberg::names_iceberg(&q) => {
                // Not in DATA_QUERIES_INCOMING, which is compared with `command:select` alone.
                let result = self.iceberg.execute(q, &context.inline_tables).await?;
                app_metrics::DATA_QUERIES.add_with_tags(
                    1,
                    Some(&vec![metrics::format_tag("command", "select_iceberg")]),
                );
                Ok(result)
            }
            CubeStoreStatement::Statement(Statement::Query(q)) => {
                app_metrics::DATA_QUERIES_INCOMING.increment();

                let logical_plan_time_start = SystemTime::now();
                let logical_plan = self
                    .query_planner
                    .logical_plan(
                        DFStatement::Statement(Box::new(Statement::Query(q))),
                        &context.inline_tables,
                        context.trace_obj.clone(),
                    )
                    .await?;

                app_metrics::DATA_QUERY_LOGICAL_PLAN_TOTAL_CREATION_TIME_US
                    .report(logical_plan_time_start.elapsed()?.as_micros() as i64);

                // TODO distribute and combine
                let res: Arc<DataFrame> = match logical_plan {
                    QueryPlan::Meta(logical_plan) => {
                        app_metrics::META_QUERIES.increment();
                        Arc::new(self.query_planner.execute_meta_plan(logical_plan).await?)
                    }
                    QueryPlan::Select(serialized, workers) => {
                        app_metrics::DATA_QUERIES.add_with_tags(
                            1,
                            Some(&vec![metrics::format_tag("command", "select")]),
                        );

                        let cluster = self.cluster.clone();
                        let executor = self.query_executor.clone();
                        let serialized_plan_time_start = SystemTime::now();
                        let serialized_plan = serialized.to_serialized_plan()?;
                        app_metrics::DATA_QUERY_TO_SERIALIZED_PLAN_TIME_US
                            .report(serialized_plan_time_start.elapsed()?.as_micros() as i64);
                        timeout(
                            self.query_timeout,
                            self.cache
                                .get(query, context, serialized_plan, async move |plan| {
                                    let records;
                                    if workers.len() == 0 {
                                        records =
                                            executor.execute_router_plan(plan, cluster).await?.1;
                                    } else {
                                        // Pick one of the workers to run as main for the request.
                                        let i = thread_rng().sample(Uniform::new(0, workers.len()));
                                        let rs = cluster.route_select(&workers[i], plan).await?.1;
                                        records = rs
                                            .into_iter()
                                            .map(|r| r.read())
                                            .collect::<Result<Vec<_>, _>>()?;
                                    }
                                    Ok(cube_ext::spawn_blocking(
                                        move || -> Result<DataFrame, CubeError> {
                                            let df = batches_to_dataframe(records)?;
                                            Ok(df)
                                        },
                                    )
                                    .await??)
                                })
                                .with_current_subscriber(),
                        )
                        .await??
                    }
                };
                Ok(res.into())
            }
            CubeStoreStatement::Statement(Statement::Explain {
                analyze,
                verbose: _,
                statement,
                ..
            }) => match *statement {
                Statement::Query(q) if iceberg::names_iceberg(&q) => {
                    Ok(self.iceberg.explain(q, analyze).await?.into())
                }
                Statement::Query(q) => Ok(self
                    .explain(Statement::Query(q.clone()), analyze)
                    .await?
                    .into()),
                _ => Err(CubeError::user(format!(
                    "Unsupported explain request: '{}'",
                    query
                ))),
            },

            CubeStoreStatement::Dump(q) => Ok(self.dump_select_inputs(query, q).await?.into()),

            CubeStoreStatement::ExplainAnalyzeDetailed(q) if iceberg::names_iceberg(&q) => {
                Ok(self.iceberg.explain(q, true).await?.into())
            }
            CubeStoreStatement::ExplainAnalyzeDetailed(q) => {
                Ok(self.explain_detailed(Statement::Query(q)).await?.into())
            }

            _ => Err(CubeError::user(format!("Unsupported SQL: '{}'", query))),
        }
    }
}

#[async_trait]
impl SqlService for SqlServiceImpl {
    async fn exec_query(&self, q: &str) -> Result<QueryResult, CubeError> {
        self.exec_query_with_context(SqlQueryContext::default(), q)
            .await
    }

    async fn exec_query_with_context(
        &self,
        context: SqlQueryContext,
        query: &str,
    ) -> Result<QueryResult, CubeError> {
        let span = if is_cachestore_command(query) {
            tracing::trace_span!("exec_query_with_context")
        } else {
            crate::work_span!(
                "exec_query_with_context",
                "cubestore.process_id" = context.process_id.as_deref(),
                "cubestore.query.kind" = tracing::field::Empty,
            )
        };
        record_trace_obj(&span, context.trace_obj.as_deref());
        let result = self
            .exec_statement(context, query)
            .instrument(span.clone())
            .await;
        record_result(&span, &result);
        result
    }

    async fn plan_query(&self, q: &str) -> Result<QueryPlans, CubeError> {
        self.plan_query_with_context(SqlQueryContext::default(), q)
            .await
    }

    async fn plan_query_with_context(
        &self,
        context: SqlQueryContext,
        q: &str,
    ) -> Result<QueryPlans, CubeError> {
        let ast = {
            let query = match context.dialect {
                SqlDialect::Legacy => q.replace("\\'", "''"),
                SqlDialect::Postgres => q.to_string(),
            };
            let mut parser =
                CubeStoreParser::new_with_dialect(&query, context.parameters, context.dialect)?;
            parser.parse_statement()?
        };
        match ast {
            CubeStoreStatement::Statement(Statement::Query(q)) => {
                let logical_plan = self
                    .query_planner
                    .logical_plan(
                        DFStatement::Statement(Box::new(Statement::Query(q))),
                        &context.inline_tables,
                        None,
                    )
                    .await?;
                match logical_plan {
                    QueryPlan::Select(router_plan, _) => {
                        // For tests, pretend we have all partitions on the same worker.
                        let worker_plan: PreSerializedPlan = router_plan
                            .with_partition_id_to_execute(
                                router_plan
                                    .index_snapshots()
                                    .iter()
                                    .flat_map(|i| {
                                        i.partitions
                                            .iter()
                                            .map(|p| (p.partition.get_id(), RowFilter::default()))
                                    })
                                    .collect(),
                                context.inline_tables.into_iter().map(|i| i.id).collect(),
                            )?;
                        let worker_plan: SerializedPlan = worker_plan.to_serialized_plan()?;
                        let mut mocked_names = HashMap::new();
                        for (_, f, _, _) in worker_plan.files_to_download() {
                            let name = self.remote_fs.local_file(f.clone()).await?;
                            mocked_names.insert(f, name);
                        }
                        let chunk_ids_to_batches = worker_plan
                            .in_memory_chunks_to_load()
                            .into_iter()
                            .map(|(c, _, _)| (c.get_id(), Vec::new()))
                            .collect();
                        let (router_plan, _) = self
                            .query_executor
                            .router_plan(router_plan.to_serialized_plan()?, self.cluster.clone())
                            .await?;
                        let worker_planning_params =
                            if let Some(p) = find_topmost_cluster_send_exec(&router_plan) {
                                p.worker_planning_params()
                            } else {
                                WorkerPlanningParams::no_worker()
                            };
                        return Ok(QueryPlans {
                            router: router_plan,
                            worker: self
                                .query_executor
                                .worker_plan(
                                    worker_plan,
                                    worker_planning_params,
                                    mocked_names,
                                    chunk_ids_to_batches,
                                    None,
                                )
                                .await?
                                .0,
                        });
                    }
                    QueryPlan::Meta(_) => {
                        return Err(CubeError::internal(
                            "plan_query only works for data selects".to_string(),
                        ))
                    }
                };
            }
            _ => {
                return Err(CubeError::internal(
                    "plan_query only works for data selects".to_string(),
                ))
            }
        }
    }

    async fn upload_temp_file(
        &self,
        _context: SqlQueryContext,
        name: String,
        file_path: &Path,
    ) -> Result<(), CubeError> {
        // TODO persist file size
        self.remote_fs
            .upload_file(
                file_path.to_string_lossy().to_string(),
                LocationHelper::temp_upload_remote_path(&name)?,
            )
            .await?;
        Ok(())
    }

    async fn temp_uploads_dir(&self, _context: SqlQueryContext) -> Result<String, CubeError> {
        self.remote_fs.uploads_dir().await
    }
}

fn parse_chunk(chunk: &[Vec<Expr>], column: &Vec<&Column>) -> Result<Vec<ArrayRef>, CubeError> {
    let mut buffer = Vec::new();
    let mut builders = column
        .iter()
        .map(|c| create_array_builder(c.get_column_type()))
        .collect_vec();
    for r in chunk {
        for i in 0..r.len() {
            extract_data(&r[i], &column[i], &mut buffer, builders[i].as_mut())?;
        }
    }
    let mut order = (0..column.len()).collect_vec();
    order.sort_unstable_by_key(|i| column[*i].get_index());

    let mut arrays = Vec::with_capacity(builders.len());
    for i in order {
        let b = &mut builders[i];
        let a = b.finish();
        assert_eq!(
            a.len(),
            chunk.len(),
            "invalid number of rows: {} in array vs {} in input data. array: {:?}",
            a.len(),
            chunk.len(),
            a
        );
        arrays.push(a);
    }
    Ok(arrays)
}

fn parse_hyper_log_log<'a>(
    buffer: &'a mut Vec<u8>,
    v: &'a Value,
    f: HllFlavour,
) -> Result<&'a [u8], CubeError> {
    match f {
        HllFlavour::Snowflake => {
            let str = if let Value::SingleQuotedString(str) = v {
                str
            } else {
                return Err(CubeError::user(format!(
                    "Single quoted string is expected but {:?} found",
                    v
                )));
            };
            let hll = HllSketch::read_snowflake(str)?;
            *buffer = hll.write();
            Ok(buffer)
        }
        HllFlavour::Postgres => {
            let bytes = parse_binary_string(buffer, v)?;
            let hll = HllSketch::read_hll_storage_spec(bytes)?;
            *buffer = hll.write();
            Ok(buffer)
        }
        HllFlavour::Airlift | HllFlavour::ZetaSketch => {
            let bytes = parse_binary_string(buffer, v)?;
            is_valid_plain_binary_hll(bytes, f)?;
            Ok(bytes)
        }
        HllFlavour::DataSketches => {
            let bytes = parse_binary_string(buffer, v)?;
            is_valid_plain_binary_hll(bytes, f)?;
            Ok(bytes)
        }
    }
}

fn parse_binary_string<'a>(buffer: &'a mut Vec<u8>, v: &'a Value) -> Result<&'a [u8], CubeError> {
    match v {
        Value::Number(s, _) => Ok(s.as_bytes()),
        // We interpret strings of the form '0f 0a 14 ff' as a list of hex-encoded bytes.
        // MySQL will store bytes of the string itself instead and we should do the same.
        // TODO: Ensure CubeJS does not send strings of this form our way and match MySQL behavior.
        Value::SingleQuotedString(s) => parse_space_separated_binstring(buffer, s.as_ref()),
        // TODO: allocate directly on arena.
        Value::HexStringLiteral(s) => {
            *buffer = Vec::from_hex(s.as_bytes())?;
            Ok(buffer.as_slice())
        }
        _ => Err(CubeError::user(format!(
            "cannot convert value to binary string: {}",
            v
        ))),
    }
}

fn extract_data<'a>(
    cell: &'a Expr,
    column: &Column,
    buffer: &'a mut Vec<u8>,
    builder: &mut dyn ArrayBuilder,
) -> Result<(), CubeError> {
    let is_null = match cell {
        Expr::Value(ValueWithSpan {
            value: Value::Null, ..
        }) => true,
        _ => false,
    };
    match column.get_column_type() {
        ColumnType::String => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let val = if let Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(v),
                ..
            }) = cell
            {
                v
            } else {
                return Err(CubeError::user(format!(
                    "Single quoted string is expected but {:?} found",
                    cell
                )));
            };
            builder.append_value(val);
        }
        ColumnType::Int => {
            let builder = builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let val_int = match cell {
                Expr::Value(ValueWithSpan {
                    value: Value::Number(v, _),
                    ..
                })
                | Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(v),
                    ..
                }) => v.parse::<i64>(),
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr,
                } => {
                    if let Expr::Value(ValueWithSpan {
                        value: Value::Number(v, _),
                        ..
                    }) = expr.as_ref()
                    {
                        v.parse::<i64>().map(|v| v * -1)
                    } else {
                        return Err(CubeError::user(format!("Can't parse int from, {:?}", cell)));
                    }
                }
                _ => return Err(CubeError::user(format!("Can't parse int from, {:?}", cell))),
            };
            if let Err(e) = val_int {
                return Err(CubeError::user(format!(
                    "Can't parse int from, {:?}: {}",
                    cell, e
                )));
            }
            builder.append_value(val_int.unwrap());
        }
        ColumnType::Int96 => {
            // TODO: Probably some duplicate code between Int96, Decimal, and Decimal96 now.
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Decimal128Builder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let val_int = match cell {
                Expr::Value(ValueWithSpan {
                    value: Value::Number(v, _),
                    ..
                })
                | Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(v),
                    ..
                }) => v.parse::<i128>(),
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr,
                } => {
                    if let Expr::Value(ValueWithSpan {
                        value: Value::Number(v, _),
                        ..
                    }) = expr.as_ref()
                    {
                        v.parse::<i128>().map(|v| v * -1)
                    } else {
                        return Err(CubeError::user(format!(
                            "Can't parse int96 from, {:?}",
                            cell
                        )));
                    }
                }
                _ => {
                    return Err(CubeError::user(format!(
                        "Can't parse int96 from, {:?}",
                        cell
                    )))
                }
            };
            if let Err(e) = val_int {
                return Err(CubeError::user(format!(
                    "Can't parse int96 from, {:?}: {}",
                    cell, e
                )));
            }
            builder.append_value(val_int.unwrap());
        }
        t @ ColumnType::Decimal { .. } => {
            let scale = u8::try_from(t.target_scale()).unwrap();
            let d = match is_null {
                false => Some(parse_decimal(cell, scale)?),
                true => None,
            };
            let d = d.map(|d| d.raw_value());
            builder
                .as_any_mut()
                .downcast_mut::<Decimal128Builder>()
                .unwrap()
                .append_option(d)
        }
        t @ ColumnType::Decimal96 { .. } => {
            let scale = u8::try_from(t.target_scale()).unwrap();
            let d = match is_null {
                false => Some(parse_decimal_96(cell, scale)?),
                true => None,
            };
            let d = d.map(|d| d.raw_value());
            builder
                .as_any_mut()
                .downcast_mut::<Decimal128Builder>()
                .unwrap()
                .append_option(d)
        }
        ColumnType::Bytes => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<BinaryBuilder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let val;
            if let Expr::Value(v) = cell {
                val = parse_binary_string(buffer, v)?
            } else {
                return Err(CubeError::user("Corrupted data in query.".to_string()));
            };
            builder.append_value(val);
        }
        &ColumnType::HyperLogLog(f) => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<BinaryBuilder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let val;
            if let Expr::Value(v) = cell {
                val = parse_hyper_log_log(buffer, v, f)?
            } else {
                return Err(CubeError::user("Corrupted data in query.".to_string()));
            };
            builder
                .as_any_mut()
                .downcast_mut::<BinaryBuilder>()
                .unwrap()
                .append_value(val);
        }
        ColumnType::Timestamp => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<TimestampMicrosecondBuilder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            match cell {
                Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(v),
                    ..
                }) => {
                    builder.append_value(timestamp_from_string(v)?.get_time_stamp() / 1000);
                }
                x => {
                    return Err(CubeError::user(format!(
                        "Can't parse timestamp from, {:?}",
                        x
                    )))
                }
            }
        }
        ColumnType::Boolean => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<BooleanBuilder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let v = match cell {
                Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(v),
                    ..
                }) => v.eq_ignore_ascii_case("true"),
                Expr::Value(ValueWithSpan {
                    value: Value::Boolean(b),
                    ..
                }) => *b,
                x => {
                    return Err(CubeError::user(format!(
                        "Can't parse boolean from, {:?}",
                        x
                    )))
                }
            };
            builder.append_value(v);
        }
        ColumnType::Float => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .unwrap();
            if is_null {
                builder.append_null();
                return Ok(());
            }
            let v = parse_float(cell)?;
            builder.append_value(v);
        }
    }
    Ok(())
}

pub fn timestamp_from_string(v: &str) -> Result<TimestampValue, CubeError> {
    let nanos;
    if v.ends_with("UTC") {
        // TODO this parsed as nanoseconds instead of milliseconds
        // `%.f` and not `%.3f`, which needs exactly 3 digits: BigQuery drops trailing zeros.
        #[rustfmt::skip] // built from "%Y-%m-%d %H:%M:%S%.f UTC".
        const FORMAT: [chrono::format::Item; 14] = [Numeric(Year, Zero), Literal("-"), Numeric(Month, Zero), Literal("-"), Numeric(Day, Zero), Space(" "), Numeric(Hour, Zero), Literal(":"), Numeric(Minute, Zero), Literal(":"), Numeric(Second, Zero), Fixed(Nanosecond), Space(" "), Literal("UTC")];
        match parse_time(v, &FORMAT).and_then(|p| p.to_datetime_with_timezone(&Utc)) {
            Ok(ts) => nanos = timestamp_nanos_or_panic(&ts),
            Err(_) => return Err(CubeError::user(format!("Can't parse timestamp: {}", v))),
        }
    } else {
        match string_to_timestamp_nanos(v) {
            Ok(ts) => nanos = ts,
            Err(_) => return Err(CubeError::user(format!("Can't parse timestamp: {}", v))),
        }
    }
    Ok(TimestampValue::new(nanos))
}

fn parse_time(s: &str, format: &[chrono::format::Item]) -> ParseResult<Parsed> {
    let mut p = Parsed::new();
    chrono::format::parse(&mut p, s, format.into_iter())?;
    Ok(p)
}

fn parse_float(cell: &Expr) -> Result<f64, CubeError> {
    match cell {
        Expr::Value(ValueWithSpan {
            value: Value::Number(v, _),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(v),
            ..
        }) => Ok(v.parse::<f64>()?),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr:
                Expr::Value(ValueWithSpan {
                    value: Value::Number(v, _),
                    ..
                }),
        } => Ok(-v.parse::<f64>()?),
        _ => Err(CubeError::user(format!(
            "Can't parse float from, {:?}",
            cell
        ))),
    }
}
fn parse_decimal(cell: &Expr, scale: u8) -> Result<Decimal, CubeError> {
    match cell {
        Expr::Value(ValueWithSpan {
            value: Value::Number(v, _),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(v),
            ..
        }) => crate::import::parse_decimal(v, scale),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(ValueWithSpan {
                value: Value::Number(v, _),
                ..
            }) => Ok(crate::import::parse_decimal(v, scale)?.negate()),
            _ => Err(CubeError::user(format!(
                "Can't parse decimal from, {:?}",
                cell
            ))),
        },
        _ => Err(CubeError::user(format!(
            "Can't parse decimal from, {:?}",
            cell
        ))),
    }
}
fn parse_decimal_96(cell: &Expr, scale: u8) -> Result<Decimal96, CubeError> {
    match cell {
        Expr::Value(ValueWithSpan {
            value: Value::Number(v, _),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(v),
            ..
        }) => crate::import::parse_decimal_96(v, scale),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(ValueWithSpan {
                value: Value::Number(v, _),
                ..
            }) => Ok(crate::import::parse_decimal_96(v, scale)?.negate()),
            _ => Err(CubeError::user(format!(
                "Can't parse decimal from, {:?}",
                cell
            ))),
        },
        _ => Err(CubeError::user(format!(
            "Can't parse decimal from, {:?}",
            cell
        ))),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn cache_and_queue_commands_are_told_by_the_leading_word() {
        for query in ["CACHE GET 'key'", "  queue retrieve concurrency 1 'key'"] {
            assert!(super::is_cachestore_command(query), "{query}");
        }
        for query in ["SELECT 1", "CACHED", "select * from queue.cache", ""] {
            assert!(!super::is_cachestore_command(query), "{query}");
        }
    }

    use std::fs::File;
    use std::io::Write;
    use std::path::PathBuf;
    use std::time::Duration;
    use std::{env, fs};

    use crate::metastore::job::JobType;
    use crate::store::compaction::CompactionService;
    use crate::table::parquet::CubestoreMetadataCacheFactoryImpl;
    use async_compression::tokio::write::GzipEncoder;
    use cuberockstore::rocksdb::{Options, DB};
    use futures_timer::Delay;
    use itertools::Itertools;
    use pretty_assertions::assert_eq;
    use rand::distributions::Alphanumeric;
    use rand::{thread_rng, Rng};
    use table_creator::TableExtensionServiceImpl;
    use tokio::io::{AsyncWriteExt, BufWriter};
    use uuid::Uuid;

    use crate::cluster::MockCluster;
    use crate::config::{Config, CubeServices, FileStoreProvider};
    use crate::import::MockImportService;
    use crate::metastore::{BaseRocksStoreFs, RocksMetaStore, RowKey, TableId};
    use crate::queryplanner::query_executor::MockQueryExecutor;
    use crate::queryplanner::{MockQueryPlanner, StateTables};
    use crate::remotefs::{ExtendedRemoteFs, LocalDirRemoteFs, RemoteFile, RemoteFs};
    use crate::store::ChunkStore;

    use super::*;
    use crate::cachestore::RocksCacheStore;
    use crate::cluster::rate_limiter::BasicProcessRateLimiter;
    use crate::queryplanner::metadata_cache::BasicMetadataCacheFactory;
    use crate::queryplanner::pretty_printers::{pp_phys_plan, pp_phys_plan_ext, PPOptions};
    use crate::remotefs::queue::QueueRemoteFs;
    use crate::scheduler::SchedulerImpl;
    use crate::table::data::{cmp_min_rows, cmp_row_key_heap};
    use crate::table::TableValue;
    use regex::Regex;

    /// Reads `(precision, scale, bitWidth)` of a decimal field from the schema
    /// message (the first encapsulated message of an Arrow IPC stream).
    fn ipc_schema_decimal_field(
        data: &[u8],
        field_index: usize,
    ) -> Result<(i32, i32, i32), CubeError> {
        use datafusion::arrow::ipc;

        // Encapsulated message: optional 0xFFFFFFFF continuation marker,
        // i32 metadata length, then the flatbuffer message itself.
        let offset = if data[0..4] == [0xff, 0xff, 0xff, 0xff] {
            8
        } else {
            4
        };
        let metadata_len_bytes: [u8; 4] = data[offset - 4..offset]
            .try_into()
            .map_err(|e| CubeError::internal(format!("Malformed IPC message header: {}", e)))?;
        let metadata_len = i32::from_le_bytes(metadata_len_bytes) as usize;
        let message = ipc::root_as_message(&data[offset..offset + metadata_len])
            .map_err(|e| CubeError::internal(format!("Failed to parse IPC message: {}", e)))?;
        let schema = message
            .header_as_schema()
            .ok_or_else(|| CubeError::internal("IPC message is not a schema".to_string()))?;
        let field = schema
            .fields()
            .ok_or_else(|| CubeError::internal("IPC schema has no fields".to_string()))?
            .get(field_index);
        let decimal = field.type_as_decimal().ok_or_else(|| {
            CubeError::internal(format!("Field {:?} is not a decimal", field.name()))
        })?;
        Ok((decimal.precision(), decimal.scale(), decimal.bitWidth()))
    }

    /// Our arrow-rs fork advertises bitWidth 64/96 in IPC schemas for
    /// Decimal128 fields with precision <= 27 (cube-js/arrow-rs#48) while the
    /// buffers stay 16 bytes per value. Standard readers (the JS orchestrator
    /// uses upstream arrow) mis-stride such data: bitWidth 64 interleaves real
    /// values with zeros. The response stream must advertise the standard 128.
    #[tokio::test]
    async fn arrow_ipc_stream_advertises_standard_decimal_bit_width() -> Result<(), CubeError> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::arrow::ipc::reader::StreamReader;

        let df = DataFrame::new(
            vec![
                Column::new("name".to_string(), ColumnType::String, 0),
                Column::new(
                    "totalSales".to_string(),
                    ColumnType::Decimal {
                        scale: 2,
                        precision: 18,
                    },
                    1,
                ),
            ],
            vec![
                Row::new(vec![TableValue::String("a".to_string()), TableValue::Null]),
                Row::new(vec![
                    TableValue::String("b".to_string()),
                    TableValue::Decimal(Decimal::new(239996)),
                ]),
                Row::new(vec![
                    TableValue::String("c".to_string()),
                    TableValue::Decimal(Decimal::new(224991)),
                ]),
            ],
        );
        let data = QueryResult::Frame(Arc::new(df))
            .to_arrow_ipc_stream()
            .await?;

        assert_eq!(ipc_schema_decimal_field(&data, 1)?, (18, 2, 128));

        // Values, precision and scale come through unchanged.
        let mut reader = StreamReader::try_new(std::io::Cursor::new(data.as_slice()), None)?;
        let batch = reader
            .next()
            .transpose()?
            .ok_or_else(|| CubeError::internal("Empty IPC stream".to_string()))?;

        let column = batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| {
                CubeError::internal(format!(
                    "Expected Decimal128Array, got {:?}",
                    batch.column(1).data_type()
                ))
            })?;

        assert_eq!(column.data_type(), &DataType::Decimal128(18, 2));
        assert!(column.is_null(0));
        assert_eq!(column.value(1), 239996);
        assert_eq!(column.value(2), 224991);

        Ok(())
    }

    #[tokio::test]
    async fn arrow_ipc_stream_advertises_standard_decimal_bit_width_for_batches(
    ) -> Result<(), CubeError> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::ipc::reader::StreamReader;
        use futures::StreamExt;

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "v",
            DataType::Decimal128(20, 3),
            true,
        )]));
        let array = Decimal128Array::from(vec![Some(1500_i128), None, Some(-250)])
            .with_precision_and_scale(20, 3)?;
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)])?;
        let result = QueryResult::Stream {
            schema,
            batches: futures::stream::iter(vec![Ok(batch)]).boxed(),
            memory: None,
        };
        let data = result.to_arrow_ipc_stream().await?;

        assert_eq!(ipc_schema_decimal_field(&data, 0)?, (20, 3, 128));

        let mut reader = StreamReader::try_new(std::io::Cursor::new(data.as_slice()), None)?;
        let batch = reader
            .next()
            .transpose()?
            .ok_or_else(|| CubeError::internal("Empty IPC stream".to_string()))?;
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| {
                CubeError::internal(format!(
                    "Expected Decimal128Array, got {:?}",
                    batch.column(0).data_type()
                ))
            })?;
        assert_eq!(column.data_type(), &DataType::Decimal128(20, 3));
        assert_eq!(column.value(0), 1500);
        assert!(column.is_null(1));
        assert_eq!(column.value(2), -250);

        Ok(())
    }

    #[tokio::test]
    async fn create_schema_test() -> Result<(), CubeError> {
        let config = Config::test("create_schema_test");
        let path = "/tmp/test_create_schema";

        let store_path = path.to_string() + &"_store".to_string();
        let remote_store_path = path.to_string() + &"remote_store".to_string();

        let _ = fs::remove_dir_all(path);
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        {
            let remote_fs = LocalDirRemoteFs::new(
                Some(PathBuf::from(remote_store_path.clone())),
                PathBuf::from(store_path.clone()),
            );
            let meta_store = RocksMetaStore::new(
                &Path::new(path).join("metastore"),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let cache_store = RocksCacheStore::new(
                &Path::new(path).join("cachestore"),
                BaseRocksStoreFs::new_for_cachestore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let rows_per_chunk = 10;
            let query_timeout = Duration::from_secs(30);
            let store = ChunkStore::new(
                meta_store.clone(),
                remote_fs.clone(),
                Arc::new(MockCluster::new()),
                config.config_obj(),
                CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
                rows_per_chunk,
            );
            let limits = Arc::new(ConcurrencyLimits::new(4));
            let cache = Arc::new(SqlResultCache::new(
                config.config_obj().query_cache_max_capacity_bytes(),
                config.config_obj().query_cache_time_to_idle_secs(),
                1000,
                None,
            ));
            let state = StateTables::new(meta_store.clone(), cache_store.clone(), cache.clone());
            let service = SqlServiceImpl::new(
                meta_store.clone(),
                cache_store,
                store.clone(),
                limits.clone(),
                Arc::new(MockQueryPlanner::new()),
                Arc::new(MockQueryExecutor::new()),
                Arc::new(MockCluster::new()),
                Arc::new(MockImportService::new()),
                TableExtensionServiceImpl::new(),
                config.config_obj(),
                remote_fs.clone(),
                rows_per_chunk,
                query_timeout,
                query_timeout,
                cache,
                BasicProcessRateLimiter::new(),
                crate::iceberg::IcebergServiceImpl::new(
                    meta_store.clone(),
                    remote_fs.clone(),
                    remote_fs.clone(),
                    config.config_obj(),
                    crate::iceberg::TcpWorkerConnector::new(),
                    Arc::new(MockCluster::new()),
                    store,
                    limits,
                    state,
                ),
            );
            let i = service
                .exec_query("CREATE SCHEMA foo")
                .await?
                .collect()
                .await?;
            assert_eq!(
                i.get_rows()[0],
                Row::new(vec![
                    TableValue::Int(1),
                    TableValue::String("foo".to_string())
                ])
            );
        }

        let _ = DB::destroy(&Options::default(), Path::new(path).join("metastore"));
        let _ = DB::destroy(&Options::default(), Path::new(path).join("cachestore"));

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        Ok(())
    }

    #[tokio::test]
    async fn create_table_test() -> Result<(), CubeError> {
        let config = Config::test("create_table_test");
        let path = "/tmp/test_create_table";

        let store_path = path.to_string() + &"_store".to_string();
        let remote_store_path = path.to_string() + &"remote_store".to_string();

        let _ = fs::remove_dir_all(path);
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        {
            let remote_fs = LocalDirRemoteFs::new(
                Some(PathBuf::from(remote_store_path.clone())),
                PathBuf::from(store_path.clone()),
            );
            let meta_store = RocksMetaStore::new(
                &Path::new(path).join("metastore"),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let cache_store = RocksCacheStore::new(
                &Path::new(path).join("cachestore"),
                BaseRocksStoreFs::new_for_cachestore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let rows_per_chunk = 10;
            let query_timeout = Duration::from_secs(30);
            let chunk_store = ChunkStore::new(
                meta_store.clone(),
                remote_fs.clone(),
                Arc::new(MockCluster::new()),
                config.config_obj(),
                CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
                rows_per_chunk,
            );
            let limits = Arc::new(ConcurrencyLimits::new(4));
            let cache = Arc::new(SqlResultCache::new(
                config.config_obj().query_cache_max_capacity_bytes(),
                config.config_obj().query_cache_time_to_idle_secs(),
                1000,
                None,
            ));
            let state = StateTables::new(meta_store.clone(), cache_store.clone(), cache.clone());
            let service = SqlServiceImpl::new(
                meta_store.clone(),
                cache_store,
                chunk_store.clone(),
                limits.clone(),
                Arc::new(MockQueryPlanner::new()),
                Arc::new(MockQueryExecutor::new()),
                Arc::new(MockCluster::new()),
                Arc::new(MockImportService::new()),
                TableExtensionServiceImpl::new(),
                config.config_obj(),
                remote_fs.clone(),
                rows_per_chunk,
                query_timeout,
                query_timeout,
                cache,
                BasicProcessRateLimiter::new(),
                crate::iceberg::IcebergServiceImpl::new(
                    meta_store.clone(),
                    remote_fs.clone(),
                    remote_fs.clone(),
                    config.config_obj(),
                    crate::iceberg::TcpWorkerConnector::new(),
                    Arc::new(MockCluster::new()),
                    chunk_store,
                    limits,
                    state,
                ),
            );
            let i = service
                .exec_query("CREATE SCHEMA `Foo`")
                .await?
                .collect()
                .await?;
            assert_eq!(
                i.get_rows()[0],
                Row::new(vec![
                    TableValue::Int(1),
                    TableValue::String("Foo".to_string())
                ])
            );
            let query = "CREATE TABLE `Foo`.`Persons` (
                                `PersonID` int,
                                `LastName` varchar(255),
                                `FirstName` varchar(255),
                                `Address` varchar(255),
                                `City` varchar(255)
                              );";
            let i = service
                .exec_query(&query.to_string())
                .await?
                .collect()
                .await?;
            assert_eq!(i.get_rows()[0], Row::new(vec![
                TableValue::Int(1),
                TableValue::String("Persons".to_string()),
                TableValue::String("1".to_string()),
                TableValue::String("[{\"name\":\"PersonID\",\"column_type\":\"Int\",\"column_index\":0},{\"name\":\"LastName\",\"column_type\":\"String\",\"column_index\":1},{\"name\":\"FirstName\",\"column_type\":\"String\",\"column_index\":2},{\"name\":\"Address\",\"column_type\":\"String\",\"column_index\":3},{\"name\":\"City\",\"column_type\":\"String\",\"column_index\":4}]".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("false".to_string()),
                TableValue::String("true".to_string()),
                TableValue::String(meta_store.get_table("Foo".to_string(), "Persons".to_string()).await?.get_row().created_at().as_ref().unwrap().to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("false".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
            ]));
        }

        let _ = DB::destroy(&Options::default(), Path::new(path).join("metastore"));
        let _ = DB::destroy(&Options::default(), Path::new(path).join("cachestore"));

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        Ok(())
    }

    #[tokio::test]
    async fn create_table_test_seal_at() -> Result<(), CubeError> {
        let config = Config::test("create_table_test_seal_at");
        let path = "/tmp/test_create_table_seal_at";

        let store_path = path.to_string() + &"_store".to_string();
        let remote_store_path = path.to_string() + &"remote_store".to_string();

        let _ = fs::remove_dir_all(path);
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        {
            let remote_fs = LocalDirRemoteFs::new(
                Some(PathBuf::from(remote_store_path.clone())),
                PathBuf::from(store_path.clone()),
            );
            let meta_store = RocksMetaStore::new(
                &Path::new(path).join("metastore"),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let cache_store = RocksCacheStore::new(
                &Path::new(path).join("cachestore"),
                BaseRocksStoreFs::new_for_cachestore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )
            .unwrap();
            let rows_per_chunk = 10;
            let query_timeout = Duration::from_secs(30);
            let chunk_store = ChunkStore::new(
                meta_store.clone(),
                remote_fs.clone(),
                Arc::new(MockCluster::new()),
                config.config_obj(),
                CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
                rows_per_chunk,
            );
            let limits = Arc::new(ConcurrencyLimits::new(4));
            let cache = Arc::new(SqlResultCache::new(
                config.config_obj().query_cache_max_capacity_bytes(),
                config.config_obj().query_cache_time_to_idle_secs(),
                1000,
                None,
            ));
            let state = StateTables::new(meta_store.clone(), cache_store.clone(), cache.clone());
            let service = SqlServiceImpl::new(
                meta_store.clone(),
                cache_store,
                chunk_store.clone(),
                limits.clone(),
                Arc::new(MockQueryPlanner::new()),
                Arc::new(MockQueryExecutor::new()),
                Arc::new(MockCluster::new()),
                Arc::new(MockImportService::new()),
                TableExtensionServiceImpl::new(),
                config.config_obj(),
                remote_fs.clone(),
                rows_per_chunk,
                query_timeout,
                query_timeout,
                cache,
                BasicProcessRateLimiter::new(),
                crate::iceberg::IcebergServiceImpl::new(
                    meta_store.clone(),
                    remote_fs.clone(),
                    remote_fs.clone(),
                    config.config_obj(),
                    crate::iceberg::TcpWorkerConnector::new(),
                    Arc::new(MockCluster::new()),
                    chunk_store,
                    limits,
                    state,
                ),
            );
            let i = service
                .exec_query("CREATE SCHEMA `Foo`")
                .await?
                .collect()
                .await?;
            assert_eq!(
                i.get_rows()[0],
                Row::new(vec![
                    TableValue::Int(1),
                    TableValue::String("Foo".to_string())
                ])
            );
            let query = "CREATE TABLE `Foo`.`Persons` (
                                `PersonID` int,
                                `LastName` varchar(255),
                                `FirstName` varchar(255),
                                `Address` varchar(255),
                                `City` varchar(255)
                              ) WITH (seal_at='2022-10-05T01:00:00.000Z', select_statement='SELECT * FROM test WHERE created_at > ''2022-05-01 00:00:00''');";
            let i = service
                .exec_query(&query.to_string())
                .await?
                .collect()
                .await?;
            assert_eq!(i.get_rows()[0], Row::new(vec![
                TableValue::Int(1),
                TableValue::String("Persons".to_string()),
                TableValue::String("1".to_string()),
                TableValue::String("[{\"name\":\"PersonID\",\"column_type\":\"Int\",\"column_index\":0},{\"name\":\"LastName\",\"column_type\":\"String\",\"column_index\":1},{\"name\":\"FirstName\",\"column_type\":\"String\",\"column_index\":2},{\"name\":\"Address\",\"column_type\":\"String\",\"column_index\":3},{\"name\":\"City\",\"column_type\":\"String\",\"column_index\":4}]".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("false".to_string()),
                TableValue::String("true".to_string()),
                TableValue::String(meta_store.get_table("Foo".to_string(), "Persons".to_string()).await?.get_row().created_at().as_ref().unwrap().to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("2022-10-05 01:00:00 UTC".to_string()),
                TableValue::String("false".to_string()),
                TableValue::String("SELECT * FROM test WHERE created_at > '2022-05-01 00:00:00'".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
                TableValue::String("NULL".to_string()),
            ]));
        }

        let _ = DB::destroy(&Options::default(), Path::new(path).join("metastore"));
        let _ = DB::destroy(&Options::default(), Path::new(path).join("cachestore"));

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        Ok(())
    }

    //#[derive(Debug)]
    pub struct FailingRemoteFs(Arc<dyn RemoteFs>);

    crate::di_service!(FailingRemoteFs, [RemoteFs]);
    use crate::remotefs::CommonRemoteFsUtils;

    #[async_trait::async_trait]
    impl RemoteFs for FailingRemoteFs {
        async fn temp_upload_path(&self, remote_path: String) -> Result<String, CubeError> {
            CommonRemoteFsUtils::temp_upload_path(self, remote_path).await
        }

        async fn uploads_dir(&self) -> Result<String, CubeError> {
            CommonRemoteFsUtils::uploads_dir(self).await
        }

        async fn check_upload_file(
            &self,
            remote_path: String,
            expected_size: u64,
        ) -> Result<(), CubeError> {
            CommonRemoteFsUtils::check_upload_file(self, remote_path, expected_size).await
        }
        async fn upload_file(
            &self,
            _temp_upload_path: String,
            _remote_path: String,
        ) -> Result<u64, CubeError> {
            Err(CubeError::internal("Not allowed".to_string()))
        }

        async fn download_file(
            &self,
            remote_path: String,
            expected_file_size: Option<u64>,
        ) -> Result<String, CubeError> {
            self.0.download_file(remote_path, expected_file_size).await
        }

        async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
            self.0.delete_file(remote_path).await
        }

        async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
            self.0.list(remote_prefix).await
        }

        async fn list_with_metadata(
            &self,
            remote_prefix: String,
        ) -> Result<Vec<RemoteFile>, CubeError> {
            self.0.list_with_metadata(remote_prefix).await
        }

        async fn local_path(&self) -> Result<String, CubeError> {
            self.0.local_path().await
        }

        async fn local_file(&self, remote_path: String) -> Result<String, CubeError> {
            self.0.local_file(remote_path).await
        }
    }

    #[async_trait::async_trait]
    impl ExtendedRemoteFs for FailingRemoteFs {}

    #[tokio::test]
    async fn create_table_if_not_exists() -> Result<(), CubeError> {
        Config::test("create_table_if_not_exists").start_with_injector_override(async move |injector| {
            injector.register_typed::<dyn RemoteFs, _, _, _>(async move |injector| {
                Arc::new(FailingRemoteFs(
                    injector.get_service_typed::<QueueRemoteFs>().await,
                ))
            })
                .await
        }, async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let created_table = service
                .exec_query("CREATE TABLE foo.values (id int, dec_value decimal, dec_value_1 decimal(18, 2))")
                .await?.collect().await?;
            let res = service
                .exec_query("CREATE TABLE foo.values (id int, dec_value decimal, dec_value_1 decimal(18, 2))")
                .await;
            assert!(res.is_err());
            let res = service
                .exec_query("CREATE TABLE IF NOT EXISTS foo.values (id int, dec_value decimal, dec_value_1 decimal(18, 2))")
                .await;
            assert_eq!(res.unwrap().collect().await?, created_table);


            Ok::<(), CubeError>(())
        })
            .await;
        Ok(())
    }
    #[tokio::test]
    async fn failed_upload_drop() -> Result<(), CubeError> {
        Config::test("failed_upload_drop").start_with_injector_override(async move |injector| {
            injector.register_typed::<dyn RemoteFs, _, _, _>(async move |injector| {
                Arc::new(FailingRemoteFs(
                    injector.get_service_typed::<QueueRemoteFs>().await,
                ))
            })
                .await
        }, async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE foo.values (id int, dec_value decimal, dec_value_1 decimal(18, 2))")
                .await?.collect().await?;

            let res = service
                .exec_query("INSERT INTO foo.values (id, dec_value, dec_value_1) VALUES (1, -153, 1), (2, 20.01, 3.5), (3, 20.30, 12.3), (4, 120.30, 43.12), (5, NULL, NULL), (6, NULL, NULL), (7, NULL, NULL), (NULL, NULL, NULL)")
                .await;

            assert!(res.is_err(), "Expected {:?} to be not allowed error", res);

            let remote_fs = services.injector.get_service_typed::<QueueRemoteFs>().await;

            let temp_upload = remote_fs.temp_upload_path("".to_string()).await?;
            let res = fs::read_dir(temp_upload.clone()).unwrap();
            assert!(res.into_iter().next().is_none(), "Expected empty uploads directory but found: {:?}", fs::read_dir(temp_upload).unwrap().into_iter().map(|e| e.unwrap().path().to_string_lossy().to_string()).collect::<Vec<_>>());
            Ok::<(), CubeError>(())
        })
            .await;
        Ok(())
    }

    /// A single-threaded runtime: if acquiring a planning permit blocked the thread instead of
    /// parking the task, the first query would never release it.
    #[tokio::test]
    async fn planning_throttle_does_not_deadlock() -> Result<(), CubeError> {
        Config::test("planning_throttle_does_not_deadlock")
            .update_config(|mut c| {
                c.max_concurrent_query_plans = 1;
                c.max_queued_query_plans = 0;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                create_values_table(&service).await;

                let queries = (0..20).map(|_| {
                    let service = service.clone();
                    async move {
                        service
                            .exec_query("SELECT sum(id) FROM foo.values")
                            .await?
                            .collect()
                            .await
                    }
                });
                for result in join_all(queries).await {
                    assert_eq!(
                        result.unwrap().get_rows()[0],
                        Row::new(vec![TableValue::Int(6)])
                    );
                }

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    /// A table imported from a location is published only after the import
    /// succeeds, so a failed import can't leave a queryable empty table behind
    /// that would shadow the previous version of a pre-aggregation partition.
    #[tokio::test]
    async fn failed_location_import_leaves_no_table() -> Result<(), CubeError> {
        Config::test("failed_location_import_leaves_no_table")
            .start_test(async move |services| {
                let service = services.sql_service;

                let path = env::temp_dir().join("failed_location_import.csv.gz");
                // Not a gzip stream, so the import job fails while reading it
                fs::write(&path, b"this is not a gzip stream").unwrap();

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                let res = service
                    .exec_query(&format!(
                        "CREATE TABLE foo.orders (id int, amount int) LOCATION '{}'",
                        path.to_string_lossy()
                    ))
                    .await;
                assert!(res.is_err(), "Expected import to fail, got {:?}", res.err());

                let tables = service
                    .exec_query(
                        "SELECT table_name FROM information_schema.tables \
                         WHERE table_schema = 'foo'",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(tables.get_rows(), &Vec::<Row>::new());

                // Not published and not left behind in any state
                let all_tables = services.meta_store.get_tables_with_path(true).await?;
                assert!(
                    all_tables.is_empty(),
                    "Expected no tables left after a failed import, got {:?}",
                    all_tables
                );

                fs::remove_file(&path).unwrap();
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    /// A table created without a location becomes queryable right away, before
    /// any rows are inserted into it. Anything that treats table existence as
    /// proof of a finished import has to account for this window.
    #[tokio::test]
    async fn table_without_location_is_visible_while_empty() -> Result<(), CubeError> {
        Config::test("table_without_location_is_visible_while_empty")
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("CREATE TABLE foo.orders (id int, amount int)")
                    .await?
                    .collect()
                    .await?;

                let tables = service
                    .exec_query(
                        "SELECT table_name FROM information_schema.tables \
                         WHERE table_schema = 'foo'",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    tables.get_rows(),
                    &vec![Row::new(vec![TableValue::String("orders".to_string())])]
                );

                let count = service
                    .exec_query("SELECT count(*) FROM foo.orders")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(count.get_rows(), &vec![Row::new(vec![TableValue::Int(0)])]);

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn planning_throttle_rejects_over_queue_depth() -> Result<(), CubeError> {
        Config::test("planning_throttle_rejects_over_queue_depth")
            .update_config(|mut c| {
                c.max_concurrent_query_plans = 1;
                c.max_queued_query_plans = 1;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                create_values_table(&service).await;

                let queries = (0..20).map(|_| {
                    let service = service.clone();
                    async move {
                        service
                            .exec_query("SELECT sum(id) FROM foo.values")
                            .await?
                            .collect()
                            .await
                    }
                });
                let results = join_all(queries).await;
                let rejected = results
                    .iter()
                    .filter(|r| match r {
                        Err(e) => e.message.contains("waiting to be planned"),
                        Ok(_) => false,
                    })
                    .count();
                assert!(rejected > 0, "the queue depth of 1 rejected nothing");
                for result in results.into_iter().filter(|r| r.is_ok()) {
                    assert_eq!(
                        result.unwrap().get_rows()[0],
                        Row::new(vec![TableValue::Int(6)])
                    );
                }

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    async fn create_values_table(service: &Arc<dyn SqlService>) {
        service.exec_query("CREATE SCHEMA foo").await.unwrap();
        service
            .exec_query("CREATE TABLE foo.values (id int)")
            .await
            .unwrap();
        service
            .exec_query("INSERT INTO foo.values (id) VALUES (1), (2), (3)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn decimal() -> Result<(), CubeError> {
        Config::test("decimal").update_config(|mut c| {
            c.partition_split_threshold = 2;
            c
        }).start_test(async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE foo.values (id int, dec_value decimal, dec_value_1 decimal(18, 2))")
                .await?.collect().await?;

            service
                .exec_query("INSERT INTO foo.values (id, dec_value, dec_value_1) VALUES (1, -153, 1), (2, 20.01, 3.5), (3, 20.30, 12.3), (4, 120.30, 43.12), (5, NULL, NULL), (6, NULL, NULL), (7, NULL, NULL), (NULL, NULL, NULL)")
                .await?.collect().await?;

            let result = service
                .exec_query("SELECT sum(dec_value), sum(dec_value_1) from foo.values")
                .await?.collect().await?;

            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Decimal(Decimal::new(761000)), TableValue::Decimal(Decimal::new(5992))]));

            let result = service
                .exec_query("SELECT sum(dec_value), sum(dec_value_1) from foo.values where dec_value > 10")
                .await?.collect().await?;

            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Decimal(Decimal::new(16061000)), TableValue::Decimal(Decimal::new(5892))]));

            let result = service
                .exec_query("SELECT sum(dec_value), sum(dec_value_1) / 10 from foo.values where dec_value > 10")
                .await?.collect().await?;

            // For this test's purposes there is no a priori reason to expect (precision, scale) =
            // (32, 6) -- DF decided that on its own initiative.
            const EXPECTED_SCALE: i8 = 6;
            assert_eq!(result.get_schema().field(1).data_type(), &datafusion::arrow::datatypes::DataType::Decimal128(32, EXPECTED_SCALE));
            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Decimal(Decimal::new(16061000)), TableValue::Decimal(Decimal::new(5892 * 10i128.pow((EXPECTED_SCALE - 3) as u32)))]));

            let result = service
                .exec_query("SELECT sum(dec_value), sum(dec_value_1) / 10 from foo.values where dec_value_1 < 10")
                .await?.collect().await?;

            assert_eq!(result.get_schema().field(1).data_type(), &datafusion::arrow::datatypes::DataType::Decimal128(32, EXPECTED_SCALE));
            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Decimal(Decimal::new(-13299000)), TableValue::Decimal(Decimal::new(450 * 10i128.pow((EXPECTED_SCALE - 3) as u32)))]));

            let result = service
                .exec_query("SELECT sum(dec_value), sum(dec_value_1) / 10 from foo.values where dec_value_1 < decimal '10'")
                .await?.collect().await?;

            assert_eq!(result.get_schema().field(1).data_type(), &datafusion::arrow::datatypes::DataType::Decimal128(32, EXPECTED_SCALE));
            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Decimal(Decimal::new(-13299000)), TableValue::Decimal(Decimal::new(450 * 10i128.pow((EXPECTED_SCALE - 3) as u32)))]));
            Ok::<(), CubeError>(())
        })
            .await;
        Ok(())
    }

    /// Runs int96 test with write operations, or runs read-only on an existing store.
    async fn int96_helper(services: CubeServices, perform_writes: bool) -> Result<(), CubeError> {
        let service = services.sql_service;

        if perform_writes {
            let _ = service
                .exec_query("CREATE SCHEMA foo")
                .await?
                .collect()
                .await?;

            let _ = service
                .exec_query("CREATE TABLE foo.values (id int, value int96)")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values (id, value) VALUES (1, 10000000000000000000000), (2, 20000000000000000000000), (3, 10000000000000220000000), (4, 12000000000000000000024), (5, 123)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT * from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(10000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(20000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(10000000000000220000000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(12000000000000000000024))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(123))
            ])
        );

        let result = service
            .exec_query("SELECT sum(value) from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![TableValue::Decimal(Decimal::new(
                52000000000000220000147
            ))])
        );

        let result = service
            .exec_query("SELECT max(value), min(value) from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(20000000000000000000000)),
                TableValue::Decimal(Decimal::new(123))
            ])
        );

        let result = service
            .exec_query("SELECT value + 103, value + value, value = CAST('12000000000000000000024' AS DECIMAL(38, 0)) from foo.values where value = CAST('12000000000000000000024' AS DECIMAL(38, 0))")
            .await?.collect().await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(12000000000000000000127)),
                TableValue::Decimal(Decimal::new(2 * 12000000000000000000024)),
                TableValue::Boolean(true)
            ])
        );

        let result = service
            .exec_query(
                "SELECT value / 2, value * 2 from foo.values where value > 12000000000000000000024",
            )
            .await?
            .collect()
            .await?;

        // This value 4 just describes DataFusion behavior with Decimal.
        const EXPECTED_SCALE: i8 = 4;
        assert!(matches!(
            result.get_schema().field(0).data_type(),
            datafusion::arrow::datatypes::DataType::Decimal128(38, EXPECTED_SCALE)
        ));
        assert!(matches!(
            result.get_schema().field(1).data_type(),
            datafusion::arrow::datatypes::DataType::Decimal128(38, 0)
        ));
        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(
                    10000000000000000000000 * 10i128.pow(EXPECTED_SCALE as u32)
                )),
                TableValue::Decimal(Decimal::new(40000000000000000000000))
            ])
        );

        let result = service
            .exec_query("SELECT * from foo.values order by value")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(123))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(10000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(10000000000000220000000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(12000000000000000000024))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(20000000000000000000000))
            ])
        );

        if perform_writes {
            let _ = service
                .exec_query("CREATE TABLE foo.values2 (id int, value int96)")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values2 (id, value) VALUES (1, 10000000000000000000000), (2, 20000000000000000000000), (3, 10000000000000000000000), (4, 20000000000000000000000), (5, 123)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT value, count(*) from foo.values2 group by value order by value")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(123)),
                TableValue::Int(1)
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(10000000000000000000000)),
                TableValue::Int(2)
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(20000000000000000000000)),
                TableValue::Int(2)
            ])
        );

        if perform_writes {
            let _ = service
                .exec_query("CREATE TABLE foo.values3 (id int, value int96)")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values3 (id, value) VALUES (1, -10000000000000000000000), (2, -20000000000000000000000), (3, -10000000000000220000000), (4, -12000000000000000000024), (5, -123)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT * from foo.values3")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(-10000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(-20000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(-10000000000000220000000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(-12000000000000000000024))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(-123))
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn int96() -> Result<(), CubeError> {
        Config::test("int96")
            .update_config(|mut c| {
                c.partition_split_threshold = 2;
                c
            })
            .start_test(async move |services| int96_helper(services, true).await)
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn int96_read() -> Result<(), CubeError> {
        // Copy pre-DF store.
        let fixtures_path = env::current_dir()
            .unwrap()
            .join("testing-fixtures")
            .join("int96_read");
        crate::util::copy_dir_all(&fixtures_path, ".").unwrap();

        Config::test("int96_read")
            .update_config(|mut c| {
                c.partition_split_threshold = 2;
                c
            })
            .start_migration_test(async move |services| int96_helper(services, false).await)
            .await;
        Ok(())
    }

    async fn decimal96_helper(
        services: CubeServices,
        perform_writes: bool,
    ) -> Result<(), CubeError> {
        let service: Arc<dyn SqlService> = services.sql_service;

        if perform_writes {
            let _ = service
                .exec_query("CREATE SCHEMA foo")
                .await?
                .collect()
                .await?;

            let _ = service
                .exec_query("CREATE TABLE foo.values (id int, value decimal96)")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values (id, value) VALUES (1, 100000000000000000000.10), (2, 200000000000000000000), (3, 100000000000002200000.01), (4, 120000000000000000.10024), (5, 1.23)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT * from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_schema().field(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Decimal128(27, 5)
        );

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(10000000000000000000010000))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(20000000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(10000000000000220000001000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(12000000000000000010024))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(123000))
            ])
        );

        let result = service
            .exec_query("SELECT sum(value) from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![TableValue::Decimal(Decimal::new(
                40012000000000220000144024
            ))])
        );

        let result = service
            .exec_query("SELECT max(value), min(value) from foo.values")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(20000000000000000000000000)),
                TableValue::Decimal(Decimal::new(123000))
            ])
        );

        let result = service
            .exec_query("SELECT value + CAST('10.103' AS DECIMAL(27, 5)), value + value from foo.values where id = 4")
            .await?.collect().await?;

        // 27, 5 comes from Cube's convert_columns_type.  Precision = 28 here comes from DataFusion behavior.
        assert_eq!(
            result.get_schema().field(0).data_type(),
            &datafusion::arrow::datatypes::DataType::Decimal128(28, 5)
        );
        assert_eq!(
            result.get_schema().field(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Decimal128(28, 5)
        );
        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(12000000000000001020324)),
                TableValue::Decimal(Decimal::new(2 * 12000000000000000010024))
            ])
        );

        let result = service
            .exec_query(
                "SELECT value / 2, value * 2 from foo.values where value > 100000000000002200000",
            )
            .await?
            .collect()
            .await?;

        // 31, 9, and 38, 5 simply describes the DF behavior we see (starting from value being a
        // decimal(27, 5)).  Prior to DF upgrade, this returned a Float.
        assert_eq!(
            result.get_schema().field(0).data_type(),
            &datafusion::arrow::datatypes::DataType::Decimal128(31, 9)
        );
        assert_eq!(
            result.get_schema().field(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Decimal128(38, 5)
        );
        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(100000000000000000000000000000)),
                TableValue::Decimal(Decimal::new(40000000000000000000000000))
            ])
        );

        let result = service
            .exec_query("SELECT * from foo.values order by value")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(123000))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(12000000000000000010024))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(10000000000000000000010000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(10000000000000220000001000))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(20000000000000000000000000))
            ])
        );

        if perform_writes {
            let _ = service
                .exec_query("CREATE TABLE foo.values2 (id int, value decimal(27, 2))")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values2 (id, value) VALUES (1, 100000000000000000000.10), (2, 20000000000000000000000.1), (3, 100000000000000000000.10), (4, 20000000000000000000000.1), (5, 123)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT value, count(*) from foo.values2 group by value order by value")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(12300)),
                TableValue::Int(1)
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(10000000000000000000010)),
                TableValue::Int(2)
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Decimal(Decimal::new(2000000000000000000000010)),
                TableValue::Int(2)
            ])
        );

        if perform_writes {
            let _ = service
                .exec_query("CREATE TABLE foo.values3 (id int, value decimal96)")
                .await?
                .collect()
                .await?;

            service
                .exec_query("INSERT INTO foo.values3 (id, value) VALUES (1, -100000000000000000000.10), (2, -200000000000000000000), (3, -100000000000002200000.01), (4, -120000000000000000.10024), (5, -1.23)")
                .await?.collect().await?;
        }

        let result = service
            .exec_query("SELECT * from foo.values3")
            .await?
            .collect()
            .await?;

        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![
                TableValue::Int(1),
                TableValue::Decimal(Decimal::new(-10000000000000000000010000))
            ])
        );
        assert_eq!(
            result.get_rows()[1],
            Row::new(vec![
                TableValue::Int(2),
                TableValue::Decimal(Decimal::new(-20000000000000000000000000))
            ])
        );
        assert_eq!(
            result.get_rows()[2],
            Row::new(vec![
                TableValue::Int(3),
                TableValue::Decimal(Decimal::new(-10000000000000220000001000))
            ])
        );
        assert_eq!(
            result.get_rows()[3],
            Row::new(vec![
                TableValue::Int(4),
                TableValue::Decimal(Decimal::new(-12000000000000000010024))
            ])
        );
        assert_eq!(
            result.get_rows()[4],
            Row::new(vec![
                TableValue::Int(5),
                TableValue::Decimal(Decimal::new(-123000))
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn decimal96() -> Result<(), CubeError> {
        Config::test("decimal96")
            .update_config(|mut c| {
                c.partition_split_threshold = 2;
                c
            })
            .start_test(async move |services| decimal96_helper(services, true).await)
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn decimal96_read() -> Result<(), CubeError> {
        // Copy pre-DF store.
        let fixtures_path = env::current_dir()
            .unwrap()
            .join("testing-fixtures")
            .join("decimal96_read");
        crate::util::copy_dir_all(&fixtures_path, ".").unwrap();

        Config::test("decimal96_read")
            .update_config(|mut c| {
                c.partition_split_threshold = 2;
                c
            })
            .start_migration_test(async move |services| decimal96_helper(services, false).await)
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn over_2k_booleans() -> Result<(), CubeError> {
        Config::test("over_2k_booleans").update_config(|mut c| {
            c.partition_split_threshold = 1000000;
            c.compaction_chunks_count_threshold = 0;
            c
        }).start_test(async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let _ = service.exec_query("CREATE TABLE foo.bool_group (bool_value boolean)").await?.collect().await?;

            for batch in 0..25 {
                let mut bools = Vec::new();
                for i in 0..1000 {
                    bools.push(i % (batch + 1) == 0);

                }

                let values = bools.into_iter().map(|b| format!("({})", b)).join(", ");
                service.exec_query(
                    &format!("INSERT INTO foo.bool_group (bool_value) VALUES {}", values)
                ).await?.collect().await?;
            }

            let result = service.exec_query("SELECT count(*) from foo.bool_group").await?.collect().await?;
            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(25000)]));

            let result = service.exec_query("SELECT count(*) from foo.bool_group where bool_value = true").await?.collect().await?;
            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(3823)]));

            let result = service.exec_query("SELECT g.bool_value, count(*) from foo.bool_group g GROUP BY 1 ORDER BY 2 DESC").await?.collect().await?;

            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Boolean(false), TableValue::Int(21177)]));
            assert_eq!(result.get_rows()[1], Row::new(vec![TableValue::Boolean(true), TableValue::Int(3823)]));
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn flatten_union() -> Result<(), CubeError> {
        Config::test("flatten_union").start_test(async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let _ = service.exec_query("CREATE TABLE foo.a (a int, b int, c int)").await?.collect().await?;
            let _ = service.exec_query("CREATE TABLE foo.b (a int, b int, c int)").await?.collect().await?;

            let _ = service.exec_query("CREATE TABLE foo.a1 (a int, b int, c int)").await?.collect().await?;
            let _ = service.exec_query("CREATE TABLE foo.b1 (a int, b int, c int)").await?.collect().await?;

            service.exec_query(
                "INSERT INTO foo.a (a, b, c) VALUES (1, 1, 1)"
            ).await?.collect().await?;
            service.exec_query(
                "INSERT INTO foo.b (a, b, c) VALUES (2, 2, 1)"
            ).await?.collect().await?;
            service.exec_query(
                "INSERT INTO foo.a1 (a, b, c) VALUES (1, 1, 2)"
            ).await?.collect().await?;
            service.exec_query(
                "INSERT INTO foo.b1 (a, b, c) VALUES (2, 2, 2)"
            ).await?.collect().await?;

            let result = service.exec_query("EXPLAIN SELECT a `sel__a`, b `sel__b`, sum(c) `sel__c` from ( \
                         select * from ( \
                                        select * from foo.a \
                                        union all \
                                        select * from foo.b \
                                        ) \
                             union all
                             select * from
                                ( \
                                        select * from foo.a1 \
                                        union all \
                                        select * from foo.b1 \
                                        union all \
                                        select * from foo.b \
                                ) \
                         ) AS `lambda` where a = 1 group by 1, 2 order by 3 desc").await?.collect().await?;
            match &result.get_rows()[0].values()[0] {
                TableValue::String(s) => {
                    assert_eq!(s,
                                "Sort\
                                \n  Projection, [sel__a, sel__b, sel__c]\
                                \n    Aggregate\
                                \n      ClusterSend, indices: [[1, 2, 3, 4, 2]]\
                                \n        SubqueryAlias\
                                \n          Union, schema: fields:[a, b, c], metadata:{}\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a, source: CubeTable(index: default:1:[1]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a1, source: CubeTable(index: default:3:[3]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b1, source: CubeTable(index: default:4:[4]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a, b]), fields: *"

                               );
                }
                _ => assert!(false),
            };

            let result = service.exec_query("EXPLAIN SELECT a `sel__a`, b `sel__b`, sum(c) `sel__c` from ( \
                         select * from ( \
                                        select * from foo.a\
                                        ) \
                             union all
                             select * from
                                ( \
                                        select * from foo.a1 \
                                        union all \
                                        select * from foo.b1 \
                                ) \
                            union all
                            select * from foo.b \
                         ) AS `lambda` where a = 1 group by 1, 2 order by 3 desc").await?.collect().await?;
            match &result.get_rows()[0].values()[0] {
                TableValue::String(s) => {
                    assert_eq!(s,
                                "Sort\
                                \n  Projection, [sel__a, sel__b, sel__c]\
                                \n    Aggregate\
                                \n      ClusterSend, indices: [[1, 3, 4, 2]]\
                                \n        SubqueryAlias\
                                \n          Union, schema: fields:[a, b, c], metadata:{}\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a, source: CubeTable(index: default:1:[1]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a1, source: CubeTable(index: default:3:[3]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b1, source: CubeTable(index: default:4:[4]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a, b]), fields: *"

                               );
                }
                _ => assert!(false),
            };

            // Modified from pre-DF upgrade to use foo.a.a = foo.a.b in place of 1 = 0.
            let result = service.exec_query("EXPLAIN SELECT a `sel__a`, b `sel__b`, sum(c) `sel__c` from ( \
                         select * from ( \
                                        select * from foo.a where foo.a.a = foo.a.b \
                                        ) \
                             union all
                             select * from
                                ( \
                                        select * from foo.a1 \
                                        union all \
                                        select * from foo.b1 \
                                ) \
                            union all
                            select * from foo.b \
                         ) AS `lambda` where a = 1 group by 1, 2 order by 3 desc").await?.collect().await?;
            match &result.get_rows()[0].values()[0] {
                TableValue::String(s) => {
                    assert_eq!(s,
                                "Sort\
                                \n  Projection, [sel__a, sel__b, sel__c]\
                                \n    Aggregate\
                                \n      ClusterSend, indices: [[1, 3, 4, 2]]\
                                \n        SubqueryAlias\
                                \n          Union, schema: fields:[a, b, c], metadata:{}\
                                \n            Filter\
                                \n              Scan foo.a, source: CubeTable(index: default:1:[1]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a1, source: CubeTable(index: default:3:[3]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b1, source: CubeTable(index: default:4:[4]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a, b]), fields: *"

                               );
                }
                _ => assert!(false),
            };

            // Kept from the pre-DF upgrade (with modified query above) -- the select statement with
            // the 1 = 0 comparison now gets optimized out.  Interesting and perhaps out of scope
            // for this test.
            let result = service.exec_query("EXPLAIN SELECT a `sel__a`, b `sel__b`, sum(c) `sel__c` from ( \
                         select * from ( \
                                        select * from foo.a where 1 = 0\
                                        ) \
                             union all
                             select * from
                                ( \
                                        select * from foo.a1 \
                                        union all \
                                        select * from foo.b1 \
                                ) \
                            union all
                            select * from foo.b \
                         ) AS `lambda` where a = 1 group by 1, 2 order by 3 desc").await?.collect().await?;
            match &result.get_rows()[0].values()[0] {
                TableValue::String(s) => {
                    assert_eq!(s,
                                "Sort\
                                \n  Projection, [sel__a, sel__b, sel__c]\
                                \n    Aggregate\
                                \n      ClusterSend, indices: [[3, 4, 2]]\
                                \n        SubqueryAlias\
                                \n          Union, schema: fields:[a, b, c], metadata:{}\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.a1, source: CubeTable(index: default:3:[3]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b1, source: CubeTable(index: default:4:[4]:sort_on[a, b]), fields: *\
                                \n            SubqueryAlias\
                                \n              Filter\
                                \n                Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a, b]), fields: *"
                                );
                }
                _ => assert!(false),
            };

            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn union_rewrites_keep_columns() -> Result<(), CubeError> {
        Config::test("union_rewrites_keep_columns").start_test(async move |services| {
            let service = services.sql_service;
            let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;
            let _ = service.exec_query("CREATE TABLE foo.a (a int, b int, c int)").await?.collect().await?;
            let _ = service.exec_query("CREATE TABLE foo.b (a int, b int, c int)").await?.collect().await?;
            let _ = service.exec_query("CREATE TABLE foo.x (x int, y int, z int)").await?.collect().await?;
            service.exec_query("INSERT INTO foo.a (a, b, c) VALUES (1, 2, 3)").await?.collect().await?;
            service.exec_query("INSERT INTO foo.b (a, b, c) VALUES (10, 20, 30)").await?.collect().await?;
            service.exec_query("INSERT INTO foo.x (x, y, z) VALUES (100, 200, 300)").await?.collect().await?;

            let values = |r: &DataFrame| {
                r.get_rows()
                    .iter()
                    .map(|r| r.values().clone())
                    .collect::<Vec<_>>()
            };
            let int = |v: i64| TableValue::Int(v);

            // `BY NAME` inputs keep their own column order, so they must not be narrowed or flattened by
            // position. DataFusion itself still reads reordered `BY NAME` inputs by position, so only
            // planning and the row count are checked here.
            for (sql, rows) in [
                ("SELECT c FROM (SELECT c, a FROM foo.a UNION ALL BY NAME SELECT a, c FROM foo.b) AS o", 2),
                ("SELECT b FROM (SELECT b, a, c FROM foo.a UNION ALL BY NAME SELECT a, c, b FROM foo.b) AS o", 2),
                ("SELECT c FROM ((SELECT c, a FROM foo.a UNION ALL BY NAME SELECT a, c FROM foo.b) \
                  UNION ALL SELECT a, c FROM foo.a) AS o", 3),
            ] {
                let r = service.exec_query(sql).await?.collect().await?;
                assert_eq!(r.get_rows().len(), rows, "{}", sql);
            }

            // Inputs with other column names keep the projection that renames them.
            let r = service.exec_query(
                "SELECT a, sum(c) FROM (SELECT * FROM foo.a UNION ALL SELECT * FROM foo.x) AS o GROUP BY 1 ORDER BY 1"
            ).await?.collect().await?;
            assert_eq!(values(&r), vec![vec![int(1), int(3)], vec![int(100), int(300)]]);
            let r = service.exec_query(
                "EXPLAIN SELECT a, sum(c) FROM (SELECT * FROM foo.a UNION ALL SELECT * FROM foo.x) AS o GROUP BY 1"
            ).await?.collect().await?;
            assert_eq!(
                r.get_rows()[0].values()[0],
                TableValue::String(
                    "Aggregate\
                    \n  ClusterSend, indices: [[1, 3]]\
                    \n    SubqueryAlias\
                    \n      Union, schema: fields:[a, c], metadata:{}\
                    \n        Scan foo.a, source: CubeTable(index: default:1:[1]:sort_on[a]), fields: [a, c]\
                    \n        Projection, [a, c]\
                    \n          Scan foo.x, source: CubeTable(index: default:3:[3]), fields: [x, z]"
                        .to_string()
                )
            );

            // Inputs of different types are coerced level by level: `1` reaches text via `Float64`.
            let r = service.exec_query(
                "SELECT 1 AS x UNION ALL SELECT 2.5 AS x UNION ALL SELECT 'a' AS x"
            ).await?.collect().await?;
            assert_eq!(
                values(&r),
                vec![
                    vec![TableValue::String("1.0".to_string())],
                    vec![TableValue::String("2.5".to_string())],
                    vec![TableValue::String("a".to_string())],
                ]
            );

            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn union_planning_rewrites_off() -> Result<(), CubeError> {
        Config::test("union_planning_rewrites_off")
            .update_config(|mut c| {
                c.union_planning_rewrites = false;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let _ = service.exec_query("CREATE SCHEMA foo").await?.collect().await?;
                let _ = service.exec_query("CREATE TABLE foo.a (a int, b int, c int)").await?.collect().await?;
                let _ = service.exec_query("CREATE TABLE foo.b (a int, b int, c int)").await?.collect().await?;
                service.exec_query("INSERT INTO foo.a (a, b, c) VALUES (1, 2, 3)").await?.collect().await?;
                service.exec_query("INSERT INTO foo.b (a, b, c) VALUES (10, 20, 30)").await?.collect().await?;

                let sql = "SELECT a, sum(c) FROM (SELECT * FROM foo.a UNION ALL SELECT * FROM foo.b) AS o \
                           GROUP BY 1 ORDER BY 1";
                let r = service.exec_query(sql).await?.collect().await?;
                assert_eq!(
                    r.get_rows().iter().map(|r| r.values().clone()).collect::<Vec<_>>(),
                    vec![
                        vec![TableValue::Int(1), TableValue::Int(3)],
                        vec![TableValue::Int(10), TableValue::Int(30)],
                    ]
                );
                let r = service.exec_query(&format!("EXPLAIN {}", sql)).await?.collect().await?;
                // No alias on the union inputs: the rewrites did not run.
                assert_eq!(
                    r.get_rows()[0].values()[0],
                    TableValue::String(
                        "Sort\
                        \n  Aggregate\
                        \n    ClusterSend, indices: [[1, 2]]\
                        \n      SubqueryAlias\
                        \n        Union, schema: fields:[a, c], metadata:{}\
                        \n          Scan foo.a, source: CubeTable(index: default:1:[1]:sort_on[a]), fields: [a, c]\
                        \n          Scan foo.b, source: CubeTable(index: default:2:[2]:sort_on[a]), fields: [a, c]"
                            .to_string()
                    )
                );

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn topk_streaming_merge() -> Result<(), CubeError> {
        // The streaming strategy keeps the per-row top-k node instead of the default router-side
        // re-aggregation + fetch-limited sort, and is what an operator falls back to. Exercise it
        // end-to-end (UNION -> multi-partition ClusterSend, which is what required the explicit
        // CoalescePartitions fan-in) and check it returns the same top-k as the default full merge
        // across Sum/Min/Max, both directions, and HAVING.
        Config::test("topk_streaming_merge")
            .update_config(|mut c| {
                c.topk_aggregate_strategy = crate::config::TopKAggregateStrategy::Streaming;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                fn url_hits(df: &crate::store::DataFrame) -> Vec<(String, i64)> {
                    df.get_rows()
                        .iter()
                        .map(|r| {
                            let url = match &r.values()[0] {
                                TableValue::String(s) => s.clone(),
                                v => panic!("unexpected url value: {:?}", v),
                            };
                            let hits = match &r.values()[1] {
                                TableValue::Int(i) => *i,
                                v => panic!("unexpected hits value: {:?}", v),
                            };
                            (url, hits)
                        })
                        .collect()
                }

                service.exec_query("CREATE SCHEMA s").await?.collect().await?;
                service
                    .exec_query("CREATE TABLE s.Data1(url text, hits int)")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("INSERT INTO s.Data1(url, hits) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4), ('e', 5), ('z', 100)")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("CREATE TABLE s.Data2(url text, hits int)")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("INSERT INTO s.Data2(url, hits) VALUES ('b', 50), ('c', 45), ('d', 40), ('e', 35), ('y', 80)")
                    .await?
                    .collect()
                    .await?;

                let union = "(SELECT * FROM s.Data1 UNION ALL SELECT * FROM s.Data2) AS Data";

                // SUM, descending.
                let r = service
                    .exec_query(&format!("SELECT url, SUM(hits) hits FROM {union} GROUP BY 1 ORDER BY 2 DESC LIMIT 3"))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    url_hits(&r),
                    vec![("z".to_string(), 100), ("y".to_string(), 80), ("b".to_string(), 52)]
                );

                // SUM, ascending.
                let r = service
                    .exec_query(&format!("SELECT url, SUM(hits) hits FROM {union} GROUP BY 1 ORDER BY 2 ASC LIMIT 3"))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    url_hits(&r),
                    vec![("a".to_string(), 1), ("e".to_string(), 40), ("d".to_string(), 44)]
                );

                // MIN, descending.
                let r = service
                    .exec_query(&format!("SELECT url, MIN(hits) hits FROM {union} GROUP BY 1 ORDER BY 2 DESC LIMIT 3"))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    url_hits(&r),
                    vec![("z".to_string(), 100), ("y".to_string(), 80), ("e".to_string(), 5)]
                );

                // MAX, descending.
                let r = service
                    .exec_query(&format!("SELECT url, MAX(hits) hits FROM {union} GROUP BY 1 ORDER BY 2 DESC LIMIT 3"))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    url_hits(&r),
                    vec![("z".to_string(), 100), ("y".to_string(), 80), ("b".to_string(), 50)]
                );

                // HAVING (exercises the router-side FilterExec above the re-aggregate).
                let r = service
                    .exec_query(&format!("SELECT url, SUM(hits) hits FROM {union} GROUP BY 1 HAVING SUM(hits) > 50 ORDER BY 2 DESC LIMIT 5"))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    url_hits(&r),
                    vec![("z".to_string(), 100), ("y".to_string(), 80), ("b".to_string(), 52)]
                );

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn over_10k_join() -> Result<(), CubeError> {
        Config::test("over_10k_join").update_config(|mut c| {
            c.partition_split_threshold = 1000000;
            c.compaction_chunks_count_threshold = 50;
            // Eager split-by-file-size fragments the right table further; lift the join cap
            // above the resulting partition count (this test asserts join correctness, not the cap).
            c.max_joined_partitions = 50;
            c
        }).start_test(async move |services| {
            let service = services.sql_service;

            service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            service.exec_query("CREATE TABLE foo.orders (amount int, email text)").await?.collect().await?;

            service.exec_query("CREATE INDEX orders_by_email ON foo.orders (email)").await?.collect().await?;

            service.exec_query("CREATE TABLE foo.customers (email text, system text, uuid text)").await?.collect().await?;

            service.exec_query("CREATE INDEX customers_by_email ON foo.customers (email)").await?.collect().await?;

            let mut join_results = Vec::new();

            for batch in 0..25 {
                let mut orders = Vec::new();
                let mut customers = Vec::new();
                for i in 0..1000 {
                    let email = String::from_utf8(thread_rng()
                        .sample_iter(&Alphanumeric)
                        .take(5)
                        .collect()
                    ).unwrap();
                    let domain = String::from_utf8(thread_rng()
                        .sample_iter(&Alphanumeric)
                        .take(5)
                        .collect()
                    ).unwrap();
                    let email = format!("{}@{}.com", email, domain);
                    orders.push((i, email.clone()));
                    if i % (batch + 1) == 0 {
                        let uuid = Uuid::new_v4().to_string();
                        customers.push((email.clone(), uuid.clone()));
                        if i % (batch + 1 + 10) == 0 {
                            customers.push((email.clone(), uuid.clone()));
                            join_results.push(Row::new(vec![TableValue::String(email.clone()), TableValue::String(uuid), TableValue::Int(i * 2)]))
                        } else {
                            join_results.push(Row::new(vec![TableValue::String(email.clone()), TableValue::String(uuid), TableValue::Int(i)]))
                        }
                    } else {
                        join_results.push(Row::new(vec![TableValue::String(email.clone()), TableValue::Null, TableValue::Int(i)]))
                    }
                }

                let values = orders.into_iter().map(|(amount, email)| format!("({}, '{}')", amount, email)).join(", ");

                service.exec_query(
                    &format!("INSERT INTO foo.orders (amount, email) VALUES {}", values)
                ).await?.collect().await?;

                let values = customers.into_iter().map(|(email, uuid)| format!("('{}', 'system', '{}')", email, uuid)).join(", ");

                service.exec_query(
                    &format!("INSERT INTO foo.customers (email, system, uuid) VALUES {}", values)
                ).await?.collect().await?;
            }

            join_results.sort_by(|a, b| cmp_row_key_heap(1, &a.values(), &b.values()));

            let result = service.exec_query("SELECT o.email, c.uuid, sum(o.amount) from foo.orders o LEFT JOIN foo.customers c ON o.email = c.email GROUP BY 1, 2 ORDER BY 1 ASC").await?.collect().await?;

            assert_eq!(result.get_rows().len(), join_results.len());
            for i in 0..result.get_rows().len() {
                // println!("Actual {}: {:?}", i, &result.get_rows()[i]);
                // println!("Expected {}: {:?}", i, &join_results[i]);
                assert_eq!(&result.get_rows()[i], &join_results[i]);
            }
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    /// The limit pushdown is an optimization: turning it off may only cost time, never change a
    /// row. Runs the same queries with `CUBESTORE_LIMIT_PUSHDOWN` on and off and requires the two
    /// results to be identical, which catches a pushdown applied to a relation whose rows the
    /// limit does not count without having to know the right answer in advance.
    #[tokio::test]
    async fn limit_pushdown_differential() -> Result<(), CubeError> {
        const QUERIES: &[&str] = &[
            // Nested aggregate: the limit counts the outer groups, not the inner rows.
            "SELECT a, sum(v) FROM (SELECT a, b, sum(v) v FROM s.d GROUP BY 1, 2) i GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            "WITH i AS (SELECT a, b, sum(v) v FROM s.d GROUP BY 1, 2) SELECT a, sum(v) FROM i GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            // Expression in the inner group key, so the inner keys are not captured as columns.
            "SELECT k, sum(v) FROM (SELECT a + 1 k, b, sum(v) v FROM s.d GROUP BY 1, 2) i GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            // Aggregate inside a join branch.
            "SELECT x.a, sum(x.v) FROM (SELECT a, sum(v) v FROM s.d GROUP BY 1) x JOIN s.d y ON x.a = y.a GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            // DISTINCT over a UNION ALL feeding an outer aggregate -- the multi-stage key grid.
            "SELECT b, count(*) FROM (SELECT DISTINCT a, b FROM (SELECT a, b FROM s.d UNION ALL SELECT a, b FROM s.d) u) g GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            // Single-level shapes, where the pushdown is legitimate and must not change anything.
            "SELECT a, sum(v) FROM s.d GROUP BY 1 ORDER BY 1 ASC LIMIT 3",
            "SELECT a, b, sum(v) FROM s.d GROUP BY 1, 2 ORDER BY 2 ASC LIMIT 3",
            "SELECT a, sum(v) FROM s.d GROUP BY 1 HAVING sum(v) > 2 ORDER BY 1 ASC LIMIT 3",
            "SELECT a, sum(v) FROM s.d GROUP BY 1 LIMIT 3",
        ];

        async fn run(name: &'static str, limit_pushdown: bool) -> Vec<String> {
            let out = Arc::new(tokio::sync::Mutex::new(Vec::new()));
            let collected = out.clone();
            Config::test(name)
                .update_config(move |mut c| {
                    c.limit_pushdown = limit_pushdown;
                    c
                })
                .start_test(async move |services| {
                    let service = services.sql_service;
                    service
                        .exec_query("CREATE SCHEMA s")
                        .await?
                        .collect()
                        .await?;
                    service
                        .exec_query("CREATE TABLE s.d (a int, b int, v int)")
                        .await?
                        .collect()
                        .await?;
                    let values = (1..=5)
                        .flat_map(|a| (1..=4).map(move |b| format!("({}, {}, 1)", a, b)))
                        .join(", ");
                    service
                        .exec_query(&format!("INSERT INTO s.d (a, b, v) VALUES {}", values))
                        .await?
                        .collect()
                        .await?;
                    for q in QUERIES {
                        let r = service.exec_query(q).await?.collect().await?;
                        // Compared as a multiset: several of these order by a column with ties, and
                        // which of the tied rows a plan returns is not part of the answer. What must
                        // not move is the set of rows -- a truncated or duplicated relation shows up
                        // here whatever the order.
                        let mut rows = r
                            .get_rows()
                            .iter()
                            .map(|r| format!("{:?}", r))
                            .collect::<Vec<_>>();
                        rows.sort();
                        collected
                            .lock()
                            .await
                            .push(format!("{}\n  => {:?}", q, rows));
                    }
                    Ok::<(), CubeError>(())
                })
                .await;
            let r = out.lock().await.clone();
            r
        }

        let with = run("limit_pushdown_differential_on", true).await;
        let without = run("limit_pushdown_differential_off", false).await;
        assert_eq!(with.len(), QUERIES.len());
        assert_eq!(without.len(), QUERIES.len());
        for (a, b) in with.iter().zip(without.iter()) {
            assert_eq!(a, b, "result changed when the limit pushdown was disabled");
        }
        Ok(())
    }

    #[test]
    fn wide_union_all_time_series() {
        let days = 3000;
        std::thread::Builder::new()
            .stack_size(4 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(4 * 1024 * 1024)
                    .build()
                    .unwrap()
                    .block_on(async move {
                        Config::run_test("wide_union_all_time_series", async move |services| {
                            let service = services.sql_service;
                            service.exec_query("CREATE SCHEMA s").await?;
                            service
                                .exec_query("CREATE TABLE s.orders (created_at timestamp, amount int)")
                                .await?;
                            service
                                .exec_query(
                                    "INSERT INTO s.orders (created_at, amount) VALUES \
                                     ('2017-01-02T10:00:00Z', 5), ('2017-01-02T20:00:00Z', 7)",
                                )
                                .await?;

                            let first_day = chrono::NaiveDate::from_ymd_opt(2017, 1, 1).unwrap();
                            let time_series = (0..days)
                                .map(|i| {
                                    let day = first_day + chrono::Duration::days(i);
                                    format!(
                                        "select to_timestamp('{day}T00:00:00.000') date_from, \
                                         to_timestamp('{day}T23:59:59.999') date_to"
                                    )
                                })
                                .join(" UNION ALL\n");
                            let result = service
                                .exec_query(&format!(
                                    "WITH time_series AS ({time_series}) \
                                     SELECT ts.date_from, sum(o.amount) \
                                     FROM time_series ts LEFT JOIN s.orders o \
                                       ON o.created_at >= ts.date_from AND o.created_at <= ts.date_to \
                                     GROUP BY 1 ORDER BY 1 LIMIT 10000"
                                ))
                                .await?
                                .collect()
                                .await?;

                            let rows = result.get_rows();
                            assert_eq!(rows.len(), days as usize);
                            assert_eq!(rows[0].values()[1], TableValue::Null);
                            assert_eq!(rows[1].values()[1], TableValue::Int(12));
                            Ok(())
                        })
                        .await;
                    })
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Regression test for https://github.com/cube-js/cube/issues/11545, reduced.
    ///
    /// A `SELECT DISTINCT` over a `UNION ALL` stops deduplicating when the query also
    /// carries a top-level `ORDER BY ... LIMIT` and the input crosses a record batch
    /// (> 2048 rows): duplicate keys survive the DISTINCT, so a `count(*)` over the key
    /// set exceeds the number of distinct keys -- which this query's algebra cannot produce.
    ///
    /// The issue was reported against a Tesseract `multi_stage` measure whose plan joins
    /// two per-key leaf aggregations back to such a key set, but neither the join nor the
    /// multi-stage shape is required -- a bare `count(*)` over the deduplicated key set
    /// reproduces it. Removing either the `ORDER BY` or the `LIMIT` returns correct
    /// values, which points at the sort/limit pushdown into `ClusterSend`
    /// (`pull_up_cluster_send`'s `LogicalPlan::Sort` branch) rather than at the join.
    ///
    /// Cube emits `ORDER BY 1 ASC LIMIT 10000` on every query, so this is reachable from
    /// any query over a pre-aggregation whose plan deduplicates a key set.
    #[test]
    fn distinct_over_union_with_sort_and_limit() {
        // Planning this shape recurses deeply enough to overflow libtest's default 2 MiB
        // stack in a debug build (production gives select workers 4 MiB via
        // CUBESTORE_SELECT_WORKER_STACK_SIZE). Unrelated to the corruption under test.
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(32 * 1024 * 1024)
                    .build()
                    .unwrap()
                    .block_on(async {
                        Config::test("distinct_over_union_with_sort_and_limit")
                            .update_config(|mut c| {
                                // Keep it in a single partition, as an unpartitioned
                                // pre-aggregation table is.
                                c.partition_split_threshold = 1000000;
                                c.compaction_chunks_count_threshold = 50;
                                c
                            })
                            .start_test(async move |services| {
                                let service = services.sql_service;

                                service
                                    .exec_query("CREATE SCHEMA pre_aggregations")
                                    .await?
                                    .collect()
                                    .await?;
                                service
                                    .exec_query(
                                        "CREATE TABLE pre_aggregations.order_slices (
                                             sale_orders__id int,
                                             dates__date_day timestamp,
                                             base_sales__sale int)",
                                    )
                                    .await?
                                    .collect()
                                    .await?;

                                // 1100 orders in each of two months -- 2200 distinct
                                // (order, month) keys, just over the 2048-row record
                                // batch. Ids interleave across the months so scan order
                                // (by id) and the leaves' ORDER BY (by month) disagree,
                                // as they do for real order ids.
                                const ORDERS_PER_MONTH: usize = 1100;
                                let mut rows = Vec::with_capacity(ORDERS_PER_MONTH * 2);
                                let mut id = 1;
                                for i in 0..ORDERS_PER_MONTH {
                                    for (month, days) in [("02", 28), ("03", 31)] {
                                        rows.push(format!(
                                            "({}, '2026-{}-{:02}T00:00:00.000', 100)",
                                            id,
                                            month,
                                            1 + (i % days)
                                        ));
                                        id += 1;
                                    }
                                }
                                for chunk in rows.chunks(1000) {
                                    service
                                        .exec_query(&format!(
                                            "INSERT INTO pre_aggregations.order_slices (sale_orders__id, dates__date_day, base_sales__sale) VALUES {}",
                                            chunk.iter().join(", ")
                                        ))
                                        .await?
                                        .collect()
                                        .await?;
                                }

                                let query = |suffix: &str| {
                                    format!(
                                        r#"WITH
cte_0 AS (SELECT "sale_orders__id", date_trunc('month', "dates__date_day") "m", sum("base_sales__sale") "s"
  FROM pre_aggregations.order_slices
  GROUP BY 1, 2
  ORDER BY 2 ASC),
cte_1 AS (SELECT "sale_orders__id", date_trunc('month', "dates__date_day") "m", sum("base_sales__sale") "s"
  FROM pre_aggregations.order_slices
  GROUP BY 1, 2
  ORDER BY 2 ASC),
keys AS (SELECT DISTINCT "sale_orders__id", "m"
  FROM (SELECT "sale_orders__id", "m" FROM cte_0
        UNION ALL
        SELECT "sale_orders__id", "m" FROM cte_1) AS "u")
SELECT "m", count(*) "keys" FROM keys GROUP BY 1{}"#,
                                        suffix
                                    )
                                };

                                let counts = |result: &DataFrame| -> Vec<i64> {
                                    result
                                        .get_rows()
                                        .iter()
                                        .map(|row| match &row.values()[1] {
                                            TableValue::Int(v) => *v,
                                            v => panic!("unexpected count value: {:?}", v),
                                        })
                                        .collect()
                                };

                                let expected =
                                    vec![ORDERS_PER_MONTH as i64, ORDERS_PER_MONTH as i64];

                                // Controls: each alone deduplicates correctly.
                                for suffix in [" ORDER BY 1 ASC", " LIMIT 10000", ""] {
                                    let result =
                                        service.exec_query(&query(suffix)).await?.collect().await?;
                                    assert_eq!(counts(&result), expected, "suffix: {:?}", suffix);
                                }

                                // Both clauses together -- the case the controls above isolate.
                                let result = service
                                    .exec_query(&query(" ORDER BY 1 ASC LIMIT 10000"))
                                    .await?
                                    .collect()
                                    .await?;
                                assert_eq!(counts(&result), expected);

                                Ok::<(), CubeError>(())
                            })
                            .await;
                    });
            })
            .unwrap()
            .join()
            // Re-raise the original panic so the assertion diff is what gets reported.
            .unwrap_or_else(|e| std::panic::resume_unwind(e));
    }

    /// Each expression is short enough, but the optimizer makes one of them all.
    #[test]
    fn stacked_expressions_are_refused() {
        // Debug builds need far more stack than the 8 MiB of the threads in production.
        const STACK_SIZE: usize = 64 * 1024 * 1024;
        let test = async move |services: CubeServices| {
            let service = services.sql_service;
            for sql in ["CREATE SCHEMA s", "CREATE TABLE s.t (a int)"] {
                service.exec_query(sql).await?.collect().await?;
            }
            let sum = format!("a{}", " + 1".repeat(700));
            let stacked = (0..9).fold("s.t".to_string(), |from, i| {
                format!("(SELECT {sum} AS a FROM {from}) t{i}")
            });
            let sql = format!("SELECT a FROM {stacked}");
            let error = service.exec_query(&sql).await.err().unwrap();
            let message = error.to_string();
            assert!(message.contains("on top of each other"), "{}", message);
            Ok::<(), CubeError>(())
        };
        std::thread::Builder::new()
            .stack_size(STACK_SIZE)
            .spawn(move || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(STACK_SIZE)
                    .build()
                    .unwrap()
                    .block_on(Config::test("stacked_expressions_are_refused").start_test(test))
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn unions_with_long_filters() {
        // As in the main process
        const STACK_SIZE: usize = 8 * 1024 * 1024;
        struct RestoreSizes(usize, usize);
        impl Drop for RestoreSizes {
            fn drop(&mut self) {
                recursive::set_minimum_stack_size(self.0);
                recursive::set_stack_allocation_size(self.1);
            }
        }
        // Other tests need the sizes of the workers.
        let _restore = RestoreSizes(
            recursive::get_minimum_stack_size(),
            recursive::get_stack_allocation_size(),
        );
        crate::util::stack::keep_stack_free(STACK_SIZE);
        let test = async move |services: CubeServices| {
            let service = services.sql_service;
            for sql in [
                "CREATE SCHEMA s",
                "CREATE TABLE s.t (a int)",
                "INSERT INTO s.t (a) VALUES (1)",
            ] {
                service.exec_query(sql).await?.collect().await?;
            }
            let filters = vec!["a > 0"; 600].join(" OR ");
            let unions = " UNION ALL SELECT a FROM s.t".repeat(600);
            for sql in [
                format!("SELECT a FROM s.t WHERE {filters}{unions}"),
                format!(
                    "WITH x AS (SELECT a FROM s.t WHERE {filters}), y AS (SELECT a FROM x{unions}) SELECT a FROM y"
                ),
            ] {
                let result = service.exec_query(&sql).await?.collect().await?;
                assert_eq!(result.len(), 601);
            }
            Ok::<(), CubeError>(())
        };
        std::thread::Builder::new()
            .stack_size(STACK_SIZE)
            .spawn(move || {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(STACK_SIZE)
                    .build()
                    .unwrap()
                    .block_on(Config::test("unions_with_long_filters").start_test(test))
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Regression test for https://github.com/cube-js/cube/issues/11545.
    ///
    /// Cube's Tesseract planner emits this shape for a `multi_stage` measure whose SQL
    /// gates one base measure on another (`CASE WHEN {a} > 0 THEN {b} END` with
    /// `add_group_by`): two per-key leaf aggregations over the same rollup table, a
    /// DISTINCT key set built from their UNION ALL, a LEFT JOIN back to each leaf, and a
    /// top-level `ORDER BY ... LIMIT`.
    ///
    /// Each month holds 1100 orders, so each must return 1100 whatever date range is asked for.
    /// The sum can only exceed the number of keys feeding it if the key set carries duplicates,
    /// which happens when the CTEs are reordered under a merge planned against another ordering
    /// and the streaming DISTINCT above it stops seeing equal keys adjacent.
    ///
    /// The shape needs BOTH the top-level ORDER BY and the LIMIT: the LIMIT is what makes a
    /// descriptor exist at all, the ORDER BY is what makes it a non-trivial permutation of the
    /// group key. Neither may be dropped when trimming this query.
    #[test]
    fn multi_stage_gated_join_with_sort_and_limit() {
        // Planning this query recurses deeply enough to overflow libtest's default 2 MiB
        // stack in a debug build (production gives select workers 4 MiB via
        // CUBESTORE_SELECT_WORKER_STACK_SIZE, and release frames are much smaller), so run
        // it on a thread sized for debug frames. Unrelated to the corruption below.
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(32 * 1024 * 1024)
            .build()
            .unwrap()
            .block_on(async {
        Config::test("multi_stage_gated_join_with_sort_and_limit")
            .update_config(|mut c| {
                // Keep the rollup in a single partition, as a real unpartitioned
                // pre-aggregation table is.
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 50;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA pre_aggregations")
                    .await?
                    .collect()
                    .await?;

                // Column layout of a Cube rollup keyed on (client, order, staff, store, day).
                service
                    .exec_query(
                        "CREATE TABLE pre_aggregations.order_slices (
                             clients__id int,
                             sale_orders__id int,
                             staff__name text,
                             stores__name text,
                             dates__date_day timestamp,
                             base_sales__sale int,
                             base_sales__ticket_fraction int)",
                    )
                    .await?
                    .collect()
                    .await?;

                // 1100 orders in each of two months -- 2200 distinct (order, month) keys,
                // just over the 2048-row record batch. Order ids interleave across the two
                // months, so scan order (by id) and the leaves' ORDER BY (by month) disagree,
                // as they do for real order ids.
                const ORDERS_PER_MONTH: usize = 1100;
                let mut rows = Vec::with_capacity(ORDERS_PER_MONTH * 2);
                let mut id = 1;
                for i in 0..ORDERS_PER_MONTH {
                    for (month, days) in [("02", 28), ("03", 31)] {
                        rows.push(format!(
                            "(1033, {}, 'Staff', 'Store', '2026-{}-{:02}T00:00:00.000', 100, 1)",
                            id,
                            month,
                            1 + (i % days)
                        ));
                        id += 1;
                    }
                }
                for chunk in rows.chunks(1000) {
                    service
                        .exec_query(&format!(
                            "INSERT INTO pre_aggregations.order_slices (clients__id, sale_orders__id, staff__name, stores__name, dates__date_day, base_sales__sale, base_sales__ticket_fraction) VALUES {}",
                            chunk.iter().join(", ")
                        ))
                        .await?
                        .collect()
                        .await?;
                }

                // Verbatim from Cube's /v1/sql for {measures: ["store_day.tickets"],
                // timeDimensions: [{dimension: "store_day.date", granularity: "month",
                // dateRange: [from, to]}]}, with the rollup table name substituted in.
                let tickets_by_month = |from: &str, to: &str| {
                    format!(
                        r#"WITH
cte_0 AS (  SELECT "sale_orders__id" "sale_orders__id", date_trunc('month', "dates__date_day") "store_day__date_month", sum("base_sales__sale") "base_sales__sale"
  FROM  pre_aggregations.order_slices  AS "base_sales__order_slices"
  WHERE ("dates__date_day" >= CAST('{from}' as TIMESTAMP) AND "dates__date_day" <= CAST('{to}' as TIMESTAMP)) AND ("clients__id" = '1033')
  GROUP BY 1, 2
  ORDER BY  2  ASC),
cte_1 AS (  SELECT "sale_orders__id" "sale_orders__id", date_trunc('month', "dates__date_day") "store_day__date_month", sum("base_sales__ticket_fraction") "base_sales__ticket_fraction"
  FROM  pre_aggregations.order_slices  AS "base_sales__order_slices"
  WHERE ("dates__date_day" >= CAST('{from}' as TIMESTAMP) AND "dates__date_day" <= CAST('{to}' as TIMESTAMP)) AND ("clients__id" = '1033')
  GROUP BY 1, 2
  ORDER BY  2  ASC),
cte_2 AS (  SELECT "fk_aggregate_keys"."store_day__date_month" "store_day__date_month", CASE WHEN "q_0"."base_sales__sale" > 0 THEN "q_1"."base_sales__ticket_fraction" END "sale_orders__order_slice_gated"
  FROM (SELECT DISTINCT "sale_orders__id" "sale_orders__id", "store_day__date_month" "store_day__date_month"
  FROM (SELECT DISTINCT "sale_orders__id" "sale_orders__id", "store_day__date_month" "store_day__date_month"
  FROM  cte_0  AS "cte_0"
   UNION ALL
  SELECT DISTINCT "sale_orders__id" "sale_orders__id", "store_day__date_month" "store_day__date_month"
  FROM  cte_1  AS "cte_1") AS "fk_aggregate_keys_source") AS "fk_aggregate_keys"
  LEFT JOIN  cte_0  AS "q_0" ON (("fk_aggregate_keys"."sale_orders__id" IS NOT DISTINCT FROM "q_0"."sale_orders__id")) AND (("fk_aggregate_keys"."store_day__date_month" IS NOT DISTINCT FROM "q_0"."store_day__date_month"))
  LEFT JOIN  cte_1  AS "q_1" ON (("fk_aggregate_keys"."sale_orders__id" IS NOT DISTINCT FROM "q_1"."sale_orders__id")) AND (("fk_aggregate_keys"."store_day__date_month" IS NOT DISTINCT FROM "q_1"."store_day__date_month"))),
cte_3 AS (  SELECT "fk_aggregate"."store_day__date_month" "store_day__date_month", sum("fk_aggregate"."sale_orders__order_slice_gated") "sale_orders__tickets"
  FROM  cte_2  AS "fk_aggregate"
  GROUP BY 1
  ORDER BY  1  ASC)
SELECT "fk_aggregate"."store_day__date_month" "store_day__date_month", "fk_aggregate"."sale_orders__tickets" "store_day__tickets"
FROM  cte_3  AS "fk_aggregate"
ORDER BY  1  ASC
LIMIT 10000"#,
                        from = from,
                        to = to
                    )
                };

                let tickets = |result: &DataFrame| -> Vec<i64> {
                    result
                        .get_rows()
                        .iter()
                        .map(|row| match &row.values()[1] {
                            TableValue::Int(v) => *v,
                            v => panic!("unexpected tickets value: {:?}", v),
                        })
                        .collect()
                };

                let february = service
                    .exec_query(&tickets_by_month(
                        "2026-02-01T00:00:00.000",
                        "2026-02-28T23:59:59.999",
                    ))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(tickets(&february), vec![ORDERS_PER_MONTH as i64]);

                let march = service
                    .exec_query(&tickets_by_month(
                        "2026-03-01T00:00:00.000",
                        "2026-03-31T23:59:59.999",
                    ))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(tickets(&march), vec![ORDERS_PER_MONTH as i64]);

                // Same table and query as the two cases above; the range width is the only
                // difference, and it is what pushes the key set across a record batch.
                let both_months = service
                    .exec_query(&tickets_by_month(
                        "2026-02-01T00:00:00.000",
                        "2026-03-31T23:59:59.999",
                    ))
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    tickets(&both_months),
                    vec![ORDERS_PER_MONTH as i64, ORDERS_PER_MONTH as i64]
                );

                Ok::<(), CubeError>(())
            })
            .await;
            });
            })
            .unwrap()
            .join()
            // Re-raise the original panic so the assertion diff is what gets reported.
            .unwrap_or_else(|e| std::panic::resume_unwind(e));
    }

    #[tokio::test]
    async fn file_size_consistency() -> Result<(), CubeError> {
        // Reports `cs.tables.deactivated`, which a metastore test asserts on.
        let _exclusive = crate::util::metrics::test_capture::exclusive().await;
        Config::test("file_size_consistency")
            .start_test(async move |services| {
                let service = services.sql_service;

                let _ = service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                let _ = service
                    .exec_query("CREATE TABLE foo.ints (value int)")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("INSERT INTO foo.ints (value) VALUES (42)")
                    .await?
                    .collect()
                    .await?;

                let chunk = services.meta_store.get_chunk(1).await?;

                let path = {
                    let dir = env::temp_dir();

                    let path = dir.clone().join("1.chunk.parquet");
                    let mut file = File::create(path.clone()).unwrap();
                    file.write_all("Malformed parquet".as_bytes()).unwrap();
                    path
                };

                let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
                remote_fs
                    .upload_file(
                        path.to_str().unwrap().to_string(),
                        chunk.get_row().get_full_name(chunk.get_id()),
                    )
                    .await?;

                let result = service.exec_query("SELECT count(*) from foo.ints").await;
                println!("Result: {:?}", result);
                assert!(result.is_err(), "Expected error but {:?} found", result);

                let result = service.exec_query("SELECT count(*) from foo.ints").await;
                println!("Result: {:?}", result);
                let err_message = result
                    .as_ref()
                    .err()
                    .map(|e| e.to_string())
                    .unwrap_or_default();
                assert!(
                    err_message.contains("not found"),
                    "Expected table not found error but got {:?}",
                    result
                );
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn high_frequency_inserts() -> Result<(), CubeError> {
        Config::test("high_frequency_inserts")
            .update_config(|mut c| {
                c.partition_split_threshold = 100;
                c.compaction_chunks_count_threshold = 100;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (num int)")
                    .await?
                    .collect()
                    .await?;

                for i in 0..300 {
                    service
                        .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES ({})", i))
                        .await?
                        .collect()
                        .await?;
                }

                let result = service
                    .exec_query("SELECT count(*) from foo.numbers")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(300)]));

                let result = service
                    .exec_query("SELECT sum(num) from foo.numbers")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(44850)]));
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    async fn assert_repartition_drains_and_keeps_data(
        services: &CubeServices,
    ) -> Result<(), CubeError> {
        let service = &services.sql_service;

        service
            .exec_query("CREATE SCHEMA foo")
            .await?
            .collect()
            .await?;

        service
            .exec_query("CREATE TABLE foo.numbers (num int)")
            .await?
            .collect()
            .await?;

        let n: i64 = 200;
        for i in 0..n {
            service
                .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES ({})", i))
                .await?
                .collect()
                .await?;
        }

        // Wait until the partition has split and repartition jobs have drained every inactive
        // parent partition. Right after quick inserts, the split hasn't started yet.
        let mut drained = false;
        for _ in 0..300 {
            let pending = services
                .meta_store
                .all_inactive_partitions_to_repartition()
                .await?;
            let active = services
                .meta_store
                .get_active_partitions_by_index_id(1)
                .await?;
            if pending.is_empty() && active.len() > 1 {
                drained = true;
                break;
            }
            Delay::new(Duration::from_millis(50)).await;
        }
        assert!(
            drained,
            "inactive partitions were not fully repartitioned in time"
        );

        // The partition must have actually split.
        let active = services
            .meta_store
            .get_active_partitions_by_index_id(1)
            .await?;
        assert!(
            active.len() > 1,
            "expected partition to split, got {} active partitions",
            active.len()
        );

        // Data must be complete and correct after repartition.
        let result = service
            .exec_query("SELECT count(*) from foo.numbers")
            .await?
            .collect()
            .await?;
        assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(n)]));

        let result = service
            .exec_query("SELECT sum(num) from foo.numbers")
            .await?
            .collect()
            .await?;
        assert_eq!(
            result.get_rows()[0],
            Row::new(vec![TableValue::Int(n * (n - 1) / 2)])
        );

        Ok(())
    }

    // Same drain-and-verify flow, but on an aggregate-index table whose chunks share
    // dimension keys across inserts. The repartition merge groups those rows by the
    // sort key and emits fewer rows than it consumed, so the swap activates fewer rows
    // than it deactivates. This is the production scenario that failed with "Deactivated
    // row count (..) doesn't match activated row count (..) during swap"; the merge path
    // must commit with the unchecked swap. `sum(m)` is conserved by the aggregation, so it
    // is the invariant we assert end-to-end.
    async fn assert_repartition_drains_and_keeps_aggregate_data(
        services: &CubeServices,
    ) -> Result<(), CubeError> {
        let service = &services.sql_service;

        service
            .exec_query("CREATE SCHEMA foo")
            .await?
            .collect()
            .await?;

        service
            .exec_query(
                "CREATE TABLE foo.aggr (g int, m int) \
                 AGGREGATIONS (sum(m)) AGGREGATE INDEX byg (g)",
            )
            .await?
            .collect()
            .await?;

        // 200 single-row inserts cycling g over 0..40, so every g is inserted 5 times
        // across distinct chunks. Aggregated, the table holds 40 rows; sum(m) stays 200.
        let n: i64 = 200;
        let distinct: i64 = 40;
        for i in 0..n {
            service
                .exec_query(&format!(
                    "INSERT INTO foo.aggr (g, m) VALUES ({}, 1)",
                    i % distinct
                ))
                .await?
                .collect()
                .await?;
        }

        let aggr_index = services
            .meta_store
            .get_table_indexes(1)
            .await?
            .into_iter()
            .find(|i| i.get_row().get_name() == "byg")
            .expect("aggregate index byg must exist");

        let mut drained = false;
        for _ in 0..300 {
            let pending = services
                .meta_store
                .all_inactive_partitions_to_repartition()
                .await?;
            let active = services
                .meta_store
                .get_active_partitions_by_index_id(aggr_index.get_id())
                .await?;
            if pending.is_empty() && active.len() > 1 {
                drained = true;
                break;
            }
            Delay::new(Duration::from_millis(50)).await;
        }
        assert!(
            drained,
            "inactive partitions were not fully repartitioned in time"
        );

        // The aggregate index must have actually split into more than one partition.
        let active = services
            .meta_store
            .get_active_partitions_by_index_id(aggr_index.get_id())
            .await?;
        assert!(
            active.len() > 1,
            "expected aggregate index to split, got {} active partitions",
            active.len()
        );

        let result = service
            .exec_query("SELECT sum(m) from foo.aggr")
            .await?
            .collect()
            .await?;
        assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(n)]));

        let result = service
            .exec_query("SELECT g, sum(m) from foo.aggr GROUP BY g ORDER BY g")
            .await?
            .collect()
            .await?;
        assert_eq!(
            result.get_rows().len(),
            distinct as usize,
            "every distinct dimension value must survive the repartition"
        );
        for (g, row) in result.get_rows().iter().enumerate() {
            assert_eq!(
                row,
                &Row::new(vec![
                    TableValue::Int(g as i64),
                    TableValue::Int(n / distinct)
                ]),
                "aggregated sum for g={} must be conserved",
                g
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn repartition_range_jobs_aggregate_index_keeps_data_consistent() -> Result<(), CubeError>
    {
        // Range strategy on an aggregate-index table: the repartition merge dedups rows by
        // the sort key, so the commit must use the unchecked swap. Guards the production
        // RepartitionRange row-count-mismatch regression end-to-end.
        Config::test("repartition_range_jobs_aggregate_index_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::Range;
                c.repartition_merge_max_rows = 40;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_aggregate_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_merge_aggregate_index_keeps_data_consistent() -> Result<(), CubeError> {
        // PerPartition merge on an aggregate-index table; same dedup invariant as the range
        // variant above.
        Config::test("repartition_merge_aggregate_index_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerPartition;
                c.repartition_merge_max_input_files = 4;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_aggregate_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_keeps_data_consistent() -> Result<(), CubeError> {
        Config::test("repartition_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerChunk;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_legacy_per_chunk_path() -> Result<(), CubeError> {
        Config::test("repartition_legacy_per_chunk_path")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerChunk;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_sequential_download_keeps_data_consistent() -> Result<(), CubeError> {
        // Concurrent chunk download is the default, so this covers the fallback: a PerPartition
        // merge downloading its group one chunk at a time must drain and keep data consistent
        // end-to-end.
        Config::test("repartition_sequential_download_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerPartition;
                c.repartition_merge_max_input_files = 4;
                c.repartition_concurrent_download = false;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_merge_keeps_data_consistent() -> Result<(), CubeError> {
        // Streaming merge-repartition path (group cap >= 2): the parent's chunks are
        // merged and split into the children in one pass. Must drain and keep data
        // consistent end-to-end.
        Config::test("repartition_merge_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerPartition;
                c.repartition_merge_max_input_files = 4;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_range_jobs_keep_data_consistent() -> Result<(), CubeError> {
        // Range-job mechanism: schedule_repartition slices the parent's chunks into
        // RepartitionRange jobs (by row cap), each merging its range into the children
        // in one swap. Must drain and keep data consistent end-to-end.
        Config::test("repartition_range_jobs_keep_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::Range;
                c.repartition_merge_max_rows = 40;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_range_jobs_small_rows_keep_data_consistent() -> Result<(), CubeError> {
        // A tiny row cap plus a chunk-count cap forces many small RepartitionRange jobs.
        Config::test("repartition_range_jobs_small_rows_keep_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::Range;
                c.repartition_merge_max_rows = 10;
                c.repartition_merge_max_input_files = 2;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_merge_small_group_keeps_data_consistent() -> Result<(), CubeError> {
        // Group cap of exactly 2 forces many small merge+swap groups; data must stay
        // consistent and the parent must fully drain.
        Config::test("repartition_merge_small_group_keeps_data_consistent")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerPartition;
                c.repartition_merge_max_input_files = 2;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn repartition_small_time_budget_drains_via_cascade() -> Result<(), CubeError> {
        // A 1s budget forces most per-partition jobs to yield before draining all
        // chunks; the cascade must reschedule until the parent is empty.
        Config::test("repartition_small_time_budget_drains_via_cascade")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c.compaction_chunks_count_threshold = 10;
                c.repartition_strategy = crate::config::RepartitionStrategy::PerPartition;
                c.repartition_merge_max_input_files = 2;
                c.repartition_chunks_time_budget_secs = 1;
                c
            })
            .start_test(async move |services| {
                assert_repartition_drains_and_keeps_data(&services).await
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn decimal_partition_pruning() -> Result<(), CubeError> {
        Config::test("decimal_partition_pruning")
            .update_config(|mut c| {
                c.partition_split_threshold = 1;
                c.compaction_chunks_count_threshold = 0;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (num decimal)")
                    .await?.collect().await?;

                for i in 0..100 {
                    service
                        .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES ({})", i))
                        .await?.collect().await?;
                }

                Delay::new(Duration::from_millis(10000)).await;

                let result = service
                    .exec_query("SELECT count(*) from foo.numbers")
                    .await?.collect().await?;
                assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(100)]));

                let result = service
                    .exec_query("SELECT sum(num) from foo.numbers where num = 50")
                    .await?.collect().await?;
                assert_eq!(
                    result.get_rows()[0],
                    Row::new(vec![TableValue::Decimal(Decimal::new(5000000))])
                );

                let partitions = service
                    .exec_query("SELECT id, min_value, max_value FROM system.partitions")
                    .await?.collect().await?;

                println!("All partitions: {:#?}", partitions);

                // Semi-busy-wait for, or, seemingly, induce, compaction for 2000 ms.
                let num_attempts = 100;
                for i in 0..num_attempts {
                    tokio::time::sleep(Duration::from_millis(20)).await;

                    let plans = service
                        .plan_query("SELECT sum(num) from foo.numbers where num = 50")
                        .await?;

                    let worker_plan = pp_phys_plan(plans.worker.as_ref());
                    let parquet_regex = Regex::new(r"\d+-[a-z0-9]+\.parquet").unwrap();
                    let matches = parquet_regex.captures_iter(&worker_plan).count();
                    let chunk_parquet_regex = Regex::new(r"\d+-[a-z0-9]+\.chunk\.parquet").unwrap();
                    let chunk_matches = chunk_parquet_regex.captures_iter(&worker_plan).count();
                    if matches < 3 && matches > 0 && chunk_matches == 0 {
                        break;
                    } else if i == num_attempts - 1 {
                        panic!(
                            "{}\nshould have 2 and less partition scan nodes, matches = {}, chunk_matches = {}",
                            worker_plan,
                            matches,
                            chunk_matches,
                        );
                    }
                }
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn check_memory_test() -> Result<(), CubeError> {
        Config::test("check_memory_test")
            .update_config(|mut c| {
                c.partition_split_threshold = 25;
                c.compaction_chunks_count_threshold = 0;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (num decimal)")
                    .await?
                    .collect()
                    .await?;

                for _ in 0..2 {
                    let t = (0..100).map(|i| format!("({i})")).join(", ");
                    service
                        .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES {}", t))
                        .await?
                        .collect()
                        .await?;
                }

                let mut opts = PPOptions::default();
                opts.show_check_memory_nodes = true;

                let plans = service
                    .plan_query("SELECT sum(num) from foo.numbers where num = 50")
                    .await?;
                let plan_regexp = Regex::new(r"ParquetScan.*\.parquet").unwrap();

                let expected = "LinearFinalAggregate\
                \n  CoalescePartitions\
                \n    Worker\
                \n      CoalescePartitions\
                \n        LinearPartialAggregate\
                \n          Filter\
                \n            Scan, index: default:1:[1]:sort_on[num], fields: *\
                \n              FilterByKeyRange\
                \n                CheckMemoryExec\
                \n                  ParquetScan\
                \n              FilterByKeyRange\
                \n                CheckMemoryExec\
                \n                  ParquetScan";
                let plan = pp_phys_plan_ext(plans.worker.as_ref(), &opts);
                let p = plan_regexp.replace_all(&plan, "ParquetScan");
                println!("pp {}", p);
                assert_eq!(p, expected);
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn delete_middle_main() -> Result<(), CubeError> {
        Config::test("delete_middle_main")
            .update_config(|mut c| {
                c.partition_split_threshold = 10;
                c.compaction_chunks_count_threshold = 0;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (num int)")
                    .await?
                    .collect()
                    .await?;

                for i in 0..100 {
                    service
                        .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES ({})", i))
                        .await?
                        .collect()
                        .await?;

                    let partitions = services
                        .meta_store
                        .get_partitions_with_chunks_created_seconds_ago(0)
                        .await?;
                    for p in partitions.into_iter() {
                        services
                            .injector
                            .get_service_typed::<SchedulerImpl>()
                            .await
                            .schedule_partition_to_compact(&p)
                            .await?
                    }
                }

                let to_repartition = services
                    .meta_store
                    .all_inactive_partitions_to_repartition()
                    .await?;

                for p in to_repartition.into_iter() {
                    services
                        .injector
                        .get_service_typed::<SchedulerImpl>()
                        .await
                        .schedule_repartition_if_needed(&p)
                        .await?;
                }

                let chunks = services.meta_store.chunks_table().all_rows().await?;

                println!("All chunks: {:?}", chunks);

                for c in chunks.into_iter().filter(|c| !c.get_row().active()) {
                    let _ = services.meta_store.delete_chunk(c.get_id()).await;
                }

                let all_inactive_partitions = services
                    .meta_store
                    .all_inactive_middle_man_partitions()
                    .await?;
                println!("Middle man partitions: {:?}", all_inactive_partitions);
                let mut futures = Vec::new();
                for p in all_inactive_partitions.into_iter() {
                    futures.push(services.meta_store.delete_middle_man_partition(p.get_id()))
                }
                join_all(futures)
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();

                println!(
                    "All partitions: {:?}",
                    services.meta_store.partition_table().all_rows().await?
                );

                let result = service
                    .exec_query("SELECT count(*) from foo.numbers")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(100)]));
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn high_frequency_inserts_s3() -> Result<(), CubeError> {
        if !crate::remotefs::aws_s3_tests_enabled() {
            return Ok(());
        }
        Config::test("high_frequency_inserts_s3")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c.store_provider = FileStoreProvider::S3 {
                    region: "us-west-2".to_string(),
                    bucket_name: "cube-store-ci-test".to_string(),
                    sub_path: Some("high_frequency_inserts_s3".to_string()),
                };
                c.select_workers = vec!["127.0.0.1:4306".to_string()];
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("high_frequency_inserts_worker_1")
                    .update_config(|mut c| {
                        c.worker_bind_address = Some("127.0.0.1:4306".to_string());
                        c.server_name = "127.0.0.1:4306".to_string();
                        c.store_provider = FileStoreProvider::S3 {
                            region: "us-west-2".to_string(),
                            bucket_name: "cube-store-ci-test".to_string(),
                            sub_path: Some("high_frequency_inserts_s3".to_string()),
                        };
                        c
                    })
                    .start_test_worker(async move |_| {
                        service
                            .exec_query("CREATE SCHEMA foo")
                            .await?
                            .collect()
                            .await?;

                        service
                            .exec_query("CREATE TABLE foo.numbers (num int)")
                            .await?
                            .collect()
                            .await?;

                        for _ in 0..3 {
                            let mut values = Vec::new();
                            for i in 0..100000 {
                                values.push(i);
                            }

                            let values = values.into_iter().map(|v| format!("({})", v)).join(", ");
                            service
                                .exec_query(&format!(
                                    "INSERT INTO foo.numbers (num) VALUES {}",
                                    values
                                ))
                                .await?
                                .collect()
                                .await?;
                        }

                        let (first_query, second_query) = futures::future::join(
                            service.exec_query("SELECT count(*) from foo.numbers"),
                            service.exec_query("SELECT sum(num) from foo.numbers"),
                        )
                        .await;

                        let result = first_query.unwrap().collect().await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(300000)])
                        );

                        let result = second_query.unwrap().collect().await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(300000 / 2 * 99999)])
                        );
                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn high_frequency_inserts_gcs() -> Result<(), CubeError> {
        if env::var("SERVICE_ACCOUNT_JSON").is_err()
            && env::var("CUBESTORE_GCP_SERVICE_ACCOUNT_JSON").is_err()
        {
            return Ok(());
        }
        Config::test("high_frequency_inserts_gcs")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 0;
                c.store_provider = FileStoreProvider::GCS {
                    bucket_name: "cube-store-ci-test".to_string(),
                    sub_path: Some("high_frequency_inserts_gcs".to_string()),
                };
                c.select_workers = vec!["127.0.0.1:4312".to_string()];
                c.metastore_bind_address = Some("127.0.0.1:15312".to_string());
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("high_frequency_inserts_gcs_worker_1")
                    .update_config(|mut c| {
                        c.worker_bind_address = Some("127.0.0.1:4312".to_string());
                        c.server_name = "127.0.0.1:4312".to_string();
                        c.store_provider = FileStoreProvider::GCS {
                            bucket_name: "cube-store-ci-test".to_string(),
                            sub_path: Some("high_frequency_inserts_gcs".to_string()),
                        };
                        c.metastore_remote_address = Some("127.0.0.1:15312".to_string());
                        c
                    })
                    .start_test_worker(async move |_| {
                        service
                            .exec_query("CREATE SCHEMA foo")
                            .await?
                            .collect()
                            .await?;

                        service
                            .exec_query("CREATE TABLE foo.numbers (num int)")
                            .await?
                            .collect()
                            .await?;

                        for _ in 0..3 {
                            let mut values = Vec::new();
                            for i in 0..100000 {
                                values.push(i);
                            }

                            let values = values.into_iter().map(|v| format!("({})", v)).join(", ");
                            service
                                .exec_query(&format!(
                                    "INSERT INTO foo.numbers (num) VALUES {}",
                                    values
                                ))
                                .await?
                                .collect()
                                .await?;
                        }

                        let (first_query, second_query) = futures::future::join(
                            service.exec_query("SELECT count(*) from foo.numbers"),
                            service.exec_query("SELECT sum(num) from foo.numbers"),
                        )
                        .await;

                        let result = first_query.unwrap().collect().await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(300000)])
                        );

                        let result = second_query.unwrap().collect().await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(300000 / 2 * 99999)])
                        );
                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn inactive_partitions_cleanup() -> Result<(), CubeError> {
        Config::test("inactive_partitions_cleanup")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                // Keep a single active partition: this test covers inactive-file GC, not size split.
                c.partition_size_split_threshold_bytes = 1024 * 1024;
                c.compaction_chunks_count_threshold = 0;
                c.not_used_timeout = 0;
                c.meta_store_log_upload_interval = 1;
                c.meta_store_snapshot_interval = 1;
                c.gc_loop_interval = 1;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (num int)")
                    .await?
                    .collect()
                    .await?;

                for i in 0..10_u64 {
                    service
                        .exec_query(&format!("INSERT INTO foo.numbers (num) VALUES ({})", i))
                        .await?
                        .collect()
                        .await?;
                }

                // let listener = services.cluster.job_result_listener();
                // let active_partitions = services
                //     .meta_store
                //     .get_active_partitions_by_index_id(1)
                //     .await
                //     .unwrap();
                // let mut last_active_partition = active_partitions.iter().next().unwrap();
                // listener
                //     .wait_for_job_results(vec![(
                //         RowKey::Table(TableId::Partitions, last_active_partition.get_id()),
                //         JobType::Repartition,
                //     )])
                //     .await
                //     .unwrap();

                // TODO API to wait for all jobs to be completed and all events processed
                Delay::new(Duration::from_millis(500)).await;

                let result = service
                    .exec_query("SELECT count(*) from foo.numbers")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(10)]));

                let active_partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await?;
                let last_active_partition = active_partitions.iter().next().unwrap();

                // Wait for GC tasks to drop files
                Delay::new(Duration::from_millis(4000)).await;

                let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
                let files = remote_fs
                    .list("".to_string())
                    .await?
                    .into_iter()
                    .filter(|r| r.ends_with(".parquet"))
                    .collect::<Vec<_>>();
                assert_eq!(
                    files,
                    vec![format!(
                        "{}-{}.parquet",
                        last_active_partition.get_id(),
                        last_active_partition.get_row().suffix().as_ref().unwrap()
                    )]
                );
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    /// `cubestore-sql-tests` run with the production default (flag off); this covers the flag on.
    #[tokio::test]
    async fn merged_in_memory_chunks_dedup() -> Result<(), CubeError> {
        Config::test("merged_in_memory_chunks_dedup")
            .update_config(|mut c| {
                c.merge_in_memory_chunks_enabled = true;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service
                    .exec_query("CREATE SCHEMA s")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("CREATE TABLE s.Events (k int, ts int, val text) unique key (k)")
                    .await?
                    .collect()
                    .await?;
                // Each insert is a separate in-memory chunk of the same partition; newer
                // versions land in later chunks, some with a smaller `ts` than the one replaced.
                for insert in [
                    "INSERT INTO s.Events (k, ts, val, __seq) VALUES (1, 100, 'a1', 1), (2, 200, 'b1', 2), (3, 300, 'c1', 3)",
                    "INSERT INTO s.Events (k, ts, val, __seq) VALUES (2, 50, 'b2', 4), (4, 400, 'd1', 5)",
                    "INSERT INTO s.Events (k, ts, val, __seq) VALUES (1, 500, 'a2', 6), (3, 10, 'c2', 7), (5, 250, 'e1', 8)",
                ] {
                    service.exec_query(insert).await?.collect().await?;
                }

                let r = service
                    .exec_query("SELECT count(*), sum(ts) FROM s.Events")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    r.get_rows(),
                    &vec![Row::new(vec![TableValue::Int(5), TableValue::Int(1210)])]
                );

                // Stale versions (3, 300, 'c1') and (2, 200, 'b1') would win this top-k.
                let r = service
                    .exec_query("SELECT k, val FROM s.Events WHERE ts > 40 ORDER BY ts DESC LIMIT 3")
                    .await?
                    .collect()
                    .await?;
                let row = |k: i64, v: &str| {
                    Row::new(vec![TableValue::Int(k), TableValue::String(v.to_string())])
                };
                assert_eq!(
                    r.get_rows(),
                    &vec![row(1, "a2"), row(4, "d1"), row(5, "e1")]
                );
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn in_memory_compaction() -> Result<(), CubeError> {
        Config::test("inmemory_compaction")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 2;
                c.not_used_timeout = 0;
                c.compaction_in_memory_chunks_count_threshold = 5;
                c.compaction_in_memory_chunks_max_lifetime_threshold = 1;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;

                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE foo.numbers (a int, num int) UNIQUE KEY (a)")
                    .await?
                    .collect()
                    .await?;

                for i in 0..6 {
                    service
                        .exec_query(&format!(
                            "INSERT INTO foo.numbers (a, num, __seq) VALUES ({}, {}, {})",
                            i, i, i
                        ))
                        .await?
                        .collect()
                        .await?;
                }

                compaction_service.compact_in_memory_chunks(1).await?;

                let active_partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await?;
                assert_eq!(active_partitions.len(), 1);
                let partition = active_partitions.first().unwrap();
                assert_eq!(partition.get_row().main_table_row_count(), 0);
                let chunks = services
                    .meta_store
                    .get_chunks_by_partition(partition.get_id(), false)
                    .await?;
                assert_eq!(chunks.len(), 1);
                assert_eq!(chunks.first().unwrap().get_row().get_row_count(), 6);
                assert_eq!(chunks.first().unwrap().get_row().in_memory(), true);
                Delay::new(Duration::from_millis(2000)).await;
                for i in 0..6 {
                    service
                        .exec_query(&format!(
                            "INSERT INTO foo.numbers (a, num, __seq) VALUES ({}, {}, {})",
                            i + 1,
                            i + 1,
                            i + 1
                        ))
                        .await?
                        .collect()
                        .await?;
                }
                compaction_service.compact_in_memory_chunks(1).await?;
                Delay::new(Duration::from_millis(2000)).await;
                let active_partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await?;
                assert_eq!(active_partitions.len(), 1);
                let partition = active_partitions.first().unwrap();
                assert_eq!(partition.get_row().main_table_row_count(), 6);
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn cluster() -> Result<(), CubeError> {
        Config::test("cluster_router").update_config(|mut config| {
            config.select_workers = vec!["127.0.0.1:14306".to_string(), "127.0.0.1:14307".to_string()];
            config.metastore_bind_address = Some("127.0.0.1:15306".to_string());
            config.compaction_chunks_count_threshold = 0;
            config
        }).start_test(async move |services| {
            let service = services.sql_service;

            Config::test("cluster_worker_1").update_config(|mut config| {
                config.worker_bind_address = Some("127.0.0.1:14306".to_string());
                config.server_name = "127.0.0.1:14306".to_string();
                config.metastore_remote_address = Some("127.0.0.1:15306".to_string());
                config.store_provider = FileStoreProvider::Filesystem {
                    remote_dir: Some(env::current_dir()
                        .unwrap()
                        .join("cluster_router-upstream".to_string())),
                };
                config.compaction_chunks_count_threshold = 0;
                config
            }).start_test_worker(async move |_| {
                Config::test("cluster_worker_2").update_config(|mut config| {
                    config.worker_bind_address = Some("127.0.0.1:14307".to_string());
                    config.server_name = "127.0.0.1:14307".to_string();
                    config.metastore_remote_address = Some("127.0.0.1:15306".to_string());
                    config.store_provider = FileStoreProvider::Filesystem {
                        remote_dir: Some(env::current_dir()
                            .unwrap()
                            .join("cluster_router-upstream".to_string())),
                    };
                    config.compaction_chunks_count_threshold = 0;
                    config
                }).start_test_worker(async move |_| {
                    service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

                    service.exec_query("CREATE TABLE foo.orders_1 (orders_customer_id text, orders_product_id int, amount int)").await?.collect().await?;
                    service.exec_query("CREATE TABLE foo.orders_2 (orders_customer_id text, orders_product_id int, amount int)").await?.collect().await?;
                    service.exec_query("CREATE INDEX orders_by_product_1 ON foo.orders_1 (orders_product_id)").await?.collect().await?;
                    service.exec_query("CREATE INDEX orders_by_product_2 ON foo.orders_2 (orders_product_id)").await?.collect().await?;
                    service.exec_query("CREATE TABLE foo.customers (customer_id text, city text, state text)").await?.collect().await?;
                    service.exec_query("CREATE TABLE foo.products (product_id int, name text)").await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.orders_1 (orders_customer_id, orders_product_id, amount) VALUES ('a', 1, 10), ('b', 2, 2), ('b', 2, 3)"
                    ).await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.orders_1 (orders_customer_id, orders_product_id, amount) VALUES ('b', 1, 10), ('c', 2, 2), ('c', 2, 3)"
                    ).await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.orders_2 (orders_customer_id, orders_product_id, amount) VALUES ('c', 1, 10), ('d', 2, 2), ('d', 2, 3)"
                    ).await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.customers (customer_id, city, state) VALUES ('a', 'San Francisco', 'CA'), ('b', 'New York', 'NY')"
                    ).await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.customers (customer_id, city, state) VALUES ('c', 'San Francisco', 'CA'), ('d', 'New York', 'NY')"
                    ).await?.collect().await?;

                    service.exec_query(
                        "INSERT INTO foo.products (product_id, name) VALUES (1, 'Potato'), (2, 'Tomato')"
                    ).await?.collect().await?;

                    let result = service.exec_query(
                        "SELECT city, name, sum(amount) FROM (SELECT * FROM foo.orders_1 UNION ALL SELECT * FROM foo.orders_2) o \
                LEFT JOIN foo.customers c ON orders_customer_id = customer_id \
                LEFT JOIN foo.products p ON orders_product_id = product_id \
                WHERE customer_id = 'a' \
                GROUP BY 1, 2 ORDER BY 3 DESC, 1 ASC, 2 ASC"
                    ).await?.collect().await?;

                    let expected = vec![
                        Row::new(vec![TableValue::String("San Francisco".to_string()), TableValue::String("Potato".to_string()), TableValue::Int(10)]),
                    ];

                    assert_eq!(
                        result.get_rows(),
                        &expected
                    );
                    Ok::<(), CubeError>(())
                }).await;
                Ok::<(), CubeError>(())
            }).await;
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn table_partition_split_threshold() -> Result<(), CubeError> {
        let test_name = "table_partition_split_threshold";
        let port_base = 24406;
        Config::test(test_name).update_config(|mut config| {
            config.select_workers = vec![format!("127.0.0.1:{}", port_base + 1), format!("127.0.0.1:{}", port_base + 2)];
            config.metastore_bind_address = Some(format!("127.0.0.1:{}", port_base));
            config.compaction_chunks_count_threshold = 0;
            config.max_partition_split_threshold = 200;
            config
        }).start_test(async move |services| {
            let service = services.sql_service;

            Config::test(&format!("{}_cluster_worker_1", test_name)).update_config(|mut config| {
                config.worker_bind_address = Some(format!("127.0.0.1:{}", port_base + 1));
                config.server_name = format!("127.0.0.1:{}", port_base + 1);
                config.metastore_remote_address = Some(format!("127.0.0.1:{}", port_base));
                config.store_provider = FileStoreProvider::Filesystem {
                    remote_dir: Some(env::current_dir()
                        .unwrap()
                        .join(format!("{}-upstream", test_name))),
                };
                config.compaction_chunks_count_threshold = 0;
                config.max_partition_split_threshold = 200;
                config
            }).start_test_worker(async move |_| {
                Config::test(&format!("{}_cluster_worker_2", test_name)).update_config(|mut config| {
                    config.worker_bind_address = Some(format!("127.0.0.1:{}", port_base + 2));
                    config.server_name = format!("127.0.0.1:{}", port_base + 2);
                    config.metastore_remote_address = Some(format!("127.0.0.1:{}", port_base));
                    config.store_provider = FileStoreProvider::Filesystem {
                        remote_dir: Some(env::current_dir()
                            .unwrap()
                            .join(format!("{}-upstream", test_name))),
                    };
                    config.compaction_chunks_count_threshold = 0;
                    config.max_partition_split_threshold = 200;
                    config
                }).start_test_worker(async move |_| {
                    // The threshold is derived from the size of the location,
                    // not from its contents: see ImportServiceImpl::estimate_rows.
                    // Rows are padded so the estimate lands above
                    // max_partition_split_threshold per select worker, which is
                    // what makes the cap observable.
                    let path = env::temp_dir().join(format!("{}.csv", test_name));
                    let padding = "x".repeat(256);
                    let mut csv = "Response ID,Start Date,End Date\n".to_string();
                    for id in 0..813 {
                        csv += &format!("{},2020-01-01T00:00:00.000Z,{}\n", id, padding);
                    }
                    tokio::fs::write(&path, csv).await?;

                    service
                        .exec_query("CREATE SCHEMA IF NOT EXISTS foo")
                        .await?.collect().await?;

                    let create_table_sql = format!("CREATE TABLE foo.bikes (`Response ID` int, `Start Date` text, `End Date` text) LOCATION '{}'", path.to_string_lossy());

                    service.exec_query(&create_table_sql).await?.collect().await?;

                    let result = service
                        .exec_query("SELECT count(*) from foo.bikes")
                        .await?.collect().await?;

                    assert_eq!(
                        result.get_rows(),
                        &vec![Row::new(vec![TableValue::Int(813)])]
                    );

                    let result = service
                        .exec_query("SELECT partition_split_threshold from system.tables")
                        .await?.collect().await?;

                    assert_eq!(
                        result.get_rows(),
                        &vec![Row::new(vec![TableValue::Int(200)])]
                    );
                    Ok::<(), CubeError>(())
                }).await;
                Ok::<(), CubeError>(())
            }).await;
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn create_table_with_location_cluster() -> Result<(), CubeError> {
        if !crate::remotefs::aws_s3_tests_enabled() {
            return Ok(());
        }
        Config::test("create_table_with_location_cluster")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c.store_provider = FileStoreProvider::S3 {
                    region: "us-west-2".to_string(),
                    bucket_name: "cube-store-ci-test".to_string(),
                    sub_path: Some("create_table_with_location_cluster".to_string()),
                };
                c.select_workers = vec!["127.0.0.1:24306".to_string()];
                c.metastore_bind_address = Some("127.0.0.1:25312".to_string());
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("create_table_with_location_cluster_worker_1")
                    .update_config(|mut c| {
                        c.worker_bind_address = Some("127.0.0.1:24306".to_string());
                        c.server_name = "127.0.0.1:24306".to_string();
                        c.store_provider = FileStoreProvider::S3 {
                            region: "us-west-2".to_string(),
                            bucket_name: "cube-store-ci-test".to_string(),
                            sub_path: Some("create_table_with_location_cluster".to_string()),
                        };
                        c.metastore_remote_address = Some("127.0.0.1:25312".to_string());
                        c
                    })
                    .start_test_worker(async move |_| {
                        let paths = {
                            let dir = env::temp_dir();

                            let path_1 = dir.clone().join("foo-cluster-1.csv");
                            let path_2 = dir.clone().join("foo-cluster-2.csv.gz");
                            let mut file = File::create(path_1.clone()).unwrap();

                            file.write_all("id,city,arr,t\n".as_bytes()).unwrap();
                            file.write_all("1,San Francisco,\"[\"\"Foo\n\n\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n".as_bytes()).unwrap();
                            file.write_all("2,\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23.123 UTC\n".as_bytes()).unwrap();
                            file.write_all("3,New York,\"de Comunicación\",2021-01-25 19:12:23 UTC\n".as_bytes()).unwrap();

                            let mut file = GzipEncoder::new(BufWriter::new(tokio::fs::File::create(path_2.clone()).await?));

                            file.write_all("id,city,arr,t\n".as_bytes()).await?;
                            file.write_all("1,San Francisco,\"[\"\"Foo\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n".as_bytes()).await?;
                            file.write_all("2,\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23 UTC\n".as_bytes()).await?;
                            file.write_all("3,New York,,2021-01-25 19:12:23 UTC\n".as_bytes()).await?;
                            file.write_all("4,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes()).await?;
                            file.write_all("5,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes()).await?;

                            file.shutdown().await?;

                            vec![path_1, path_2]
                        };

                        let _ = service.exec_query("CREATE SCHEMA IF NOT EXISTS Foo").await?.collect().await?;
                        let _ = service.exec_query(
                            &format!(
                                "CREATE TABLE Foo.Persons (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                                paths.into_iter().map(|p| format!("'{}'", p.to_string_lossy())).join(",")
                            )
                        ).await?.collect().await?;

                        let result = service.exec_query("SELECT count(*) as cnt from Foo.Persons").await?.collect().await?;
                        assert_eq!(result.get_rows(), &vec![Row::new(vec![TableValue::Int(8)])]);
                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn disk_space_limit() -> Result<(), CubeError> {
        Config::test("disk_space_limit")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c.max_disk_space = 3000;
                c.select_workers = vec!["127.0.0.1:24308".to_string()];
                c.metastore_bind_address = Some("127.0.0.1:25314".to_string());
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("disk_space_limit_worker_1")
                    .update_config(|mut c| {
                        c.worker_bind_address = Some("127.0.0.1:24308".to_string());
                        c.server_name = "127.0.0.1:24308".to_string();
                        c.max_disk_space = 3000;
                        c.metastore_remote_address = Some("127.0.0.1:25314".to_string());
                        c.store_provider = FileStoreProvider::Filesystem {
                            remote_dir: Some(env::current_dir()
                                .unwrap()
                                .join("disk_space_limit-upstream")),
                        };
                        c
                    })
                    .start_test_worker(async move |_| {
                        let paths = {
                            let dir = env::temp_dir();

                            let path_1 = dir.clone().join("foo-cluster-1.csv");
                            let path_2 = dir.clone().join("foo-cluster-2.csv.gz");
                            let mut file = File::create(path_1.clone()).unwrap();

                            file.write_all("id,city,arr,t\n".as_bytes()).unwrap();
                            for i in 0..50
                            {
                                file.write_all(format!("{},\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23.123 UTC\n", i).as_bytes()).unwrap();
                            }


                            let mut file = GzipEncoder::new(BufWriter::new(tokio::fs::File::create(path_2.clone()).await?));

                            file.write_all("id,city,arr,t\n".as_bytes()).await?;
                            for i in 0..50
                            {
                                file.write_all(format!("{},San Francisco,\"[\"\"Foo\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n", i).as_bytes()).await?;
                            }

                            file.shutdown().await?;

                            vec![path_1, path_2]
                        };

                        let _ = service.exec_query("CREATE SCHEMA IF NOT EXISTS Foo").await?.collect().await?;
                        let _ = service.exec_query(
                            &format!(
                                "CREATE TABLE Foo.Persons (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                                paths.iter().map(|p| format!("'{}'", p.to_string_lossy())).join(",")
                            )
                        ).await?.collect().await?;

                        let res = service.exec_query(
                            &format!(
                                "CREATE TABLE Foo.Persons2 (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                                paths.iter().map(|p| format!("'{}'", p.to_string_lossy())).join(",")
                            )
                        ).await;
                        if let Err(err) = res {
                            assert!(err.message.starts_with("Exceeded available storage space:"));
                        } else {
                            assert!(false);
                        }

                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn disk_space_limit_per_worker() -> Result<(), CubeError> {
        Config::test("disk_space_limit_per_worker")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c.max_disk_space_per_worker = 3000;
                c.select_workers = vec!["127.0.0.1:24309".to_string()];
                c.metastore_bind_address = Some("127.0.0.1:25315".to_string());
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("disk_space_limit_per_worker_worker_1")
                    .update_config(|mut c| {
                        c.worker_bind_address = Some("127.0.0.1:24309".to_string());
                        c.server_name = "127.0.0.1:24309".to_string();
                        c.max_disk_space_per_worker = 3000;
                        c.metastore_remote_address = Some("127.0.0.1:25315".to_string());
                        c.store_provider = FileStoreProvider::Filesystem {
                            remote_dir: Some(env::current_dir()
                                .unwrap()
                                .join("disk_space_limit_per_worker-upstream")),
                        };
                        c
                    })
                    .start_test_worker(async move |_| {
                        let paths = {
                            let dir = env::temp_dir();

                            let path_1 = dir.clone().join("foo-cluster-1.csv");
                            let path_2 = dir.clone().join("foo-cluster-2.csv.gz");
                            let mut file = File::create(path_1.clone()).unwrap();

                            file.write_all("id,city,arr,t\n".as_bytes()).unwrap();
                            for i in 0..50
                            {
                                file.write_all(format!("{},\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23.123 UTC\n", i).as_bytes()).unwrap();
                            }


                            let mut file = GzipEncoder::new(BufWriter::new(tokio::fs::File::create(path_2.clone()).await?));

                            file.write_all("id,city,arr,t\n".as_bytes()).await?;
                            for i in 0..50
                            {
                                file.write_all(format!("{},San Francisco,\"[\"\"Foo\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n", i).as_bytes()).await?;
                            }

                            file.shutdown().await?;

                            vec![path_1, path_2]
                        };

                        let _ = service.exec_query("CREATE SCHEMA IF NOT EXISTS Foo").await?.collect().await?;
                        let _ = service.exec_query(
                            &format!(
                                "CREATE TABLE Foo.Persons (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                                paths.iter().map(|p| format!("'{}'", p.to_string_lossy())).join(",")
                            )
                        ).await?.collect().await?;

                        let res = service.exec_query(
                            &format!(
                                "CREATE TABLE Foo.Persons2 (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                                paths.iter().map(|p| format!("'{}'", p.to_string_lossy())).join(",")
                            )
                        ).await;
                        if let Err(err) = res {
                            assert!(err.message.contains("Exceeded available storage space on worker"));
                        } else {
                            assert!(false);
                        }

                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn csv_import_with_decimals_and_empty_strings() -> Result<(), CubeError> {
        Config::test("csv_import_with_decimals_and_empty_strings")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                let dir = env::temp_dir();
                let path = dir.join("csv_import_decimals_test.csv.gz");

                let mut file = GzipEncoder::new(BufWriter::new(
                    tokio::fs::File::create(path.clone()).await?,
                ));

                let csv_data = r#"id,product_name,order_date,discount,profit,quantity,total_amount
8673,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-02-01T00:00:00.000Z,0.200000000,6.19920,2,18.36800
2655,"Global Adaptabilites Bookcase, Cherry/Storm Gray Finish",2020-09-01T00:00:00.000Z,0E-9,77.57640,3,1292.94000
8425,"Global Adaptabilites Bookcase, Cherry/Storm Gray Finish",2020-10-01T00:00:00.000Z,0E-9,129.29400,5,2154.90000
6651,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-09-01T00:00:00.000Z,0.200000000,15.49800,5,45.92000
2595,Tyvek Side-Opening Peel & Seel Expanding Envelopes,2020-05-01T00:00:00.000Z,0E-9,81.43200,2,180.96000
4227,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-11-01T00:00:00.000Z,0E-9,21.58240,4,45.92000
8878,Lexmark 20R1285 X6650 Wireless All-in-One Printer,2020-09-01T00:00:00.000Z,0E-9,225.60000,4,600.00000
2455,Kingston Digital DataTraveler 16GB USB 2.2,2020-03-01T00:00:00.000Z,0E-9,13.60400,8,71.60000
2329,Wausau Papers Astrobrights Colored Envelopes,2020-09-01T00:00:00.000Z,0.200000000,5.20260,3,14.35200
6272,Panasonic KP-380BK Classic Electric Pencil Sharpener,2020-12-01T00:00:00.000Z,0E-9,44.97500,5,179.90000
9619,Panasonic KP-380BK Classic Electric Pencil Sharpener,2020-11-01T00:00:00.000Z,0.200000000,5.39700,3,86.35200
7310,Plymouth Boxed Rubber Bands by Plymouth,2020-06-01T00:00:00.000Z,0E-9,0.70650,3,14.13000
9473,Harbour Creations 67200 Series Stacking Chairs,2020-11-01T00:00:00.000Z,0.100000000,24.20120,2,128.12400
1995,Plymouth Boxed Rubber Bands by Plymouth,2020-06-01T00:00:00.000Z,0.200000000,-2.11950,3,11.30400
9618,Hewlett Packard 610 Color Digital Copier / Printer,2020-11-01T00:00:00.000Z,0.400000000,74.99850,3,899.98200
6125,Kingston Digital DataTraveler 16GB USB 2.1,2020-06-01T00:00:00.000Z,0E-9,8.50250,5,44.75000
3060,Anderson Hickey Conga Table Tops & Accessories,2020-10-01T00:00:00.000Z,0.200000000,-3.35060,2,24.36800
4012,Recycled Eldon Regeneration Jumbo File,2020-11-01T00:00:00.000Z,0.200000000,3.92960,4,39.29600
5277,Kingston Digital DataTraveler 16GB USB 2.0,2020-12-01T00:00:00.000Z,0E-9,8.50250,5,44.75000
3717,Plymouth Boxed Rubber Bands by Plymouth,2020-05-01T00:00:00.000Z,0E-9,1.17750,5,23.55000
2952,Harbour Creations 67200 Series Stacking Chairs,2020-11-01T00:00:00.000Z,0.200000000,9.96520,2,113.88800
5220,Harbour Creations 67200 Series Stacking Chairs,2020-09-01T00:00:00.000Z,0E-9,134.53020,7,498.26000
9584,DMI Eclipse Executive Suite Bookcases,2020-06-01T00:00:00.000Z,0.200000000,-5.00980,1,400.78400
4031,"Iceberg Nesting Folding Chair, 19w x 6d x 43h",2020-12-01T00:00:00.000Z,0E-9,60.54880,4,232.88000
8958,Lexmark 20R1285 X6650 Wireless All-in-One Printer,2020-12-01T00:00:00.000Z,0.500000000,-7.20000,2,""
3059,"Linden 10 Round Wall Clock, Black",2020-10-01T00:00:00.000Z,0E-9,10.39040,2,30.56000
4882,Logitech di_Novo Edge Keyboard,2020-11-01T00:00:00.000Z,0E-9,517.47930,9,2249.91000
7425,"Linden 10 Round Wall Clock, Black",2020-04-01T00:00:00.000Z,0.200000000,6.41760,3,36.67200
6205,Magna Visual Magnetic Picture Hangers,2020-12-01T00:00:00.000Z,0.200000000,1.73520,2,7.71200
1494,Magna Visual Magnetic Picture Hangers,2020-10-01T00:00:00.000Z,0E-9,3.66320,2,9.64000
1013,Project Tote Personal File,2020-06-01T00:00:00.000Z,0E-9,4.06870,1,14.03000
6459,"OIC #2 Pencils, Medium Soft",2020-05-01T00:00:00.000Z,0E-9,1.09040,2,3.76000
8621,"Linden 10 Round Wall Clock, Black",2020-11-01T00:00:00.000Z,0.600000000,-19.86400,5,30.56000
523,Balt Solid Wood Rectangular Table,2020-01-01T00:00:00.000Z,0E-9,21.09800,2,210.98000
849,"Linden 10 Round Wall Clock, Black",2020-01-01T00:00:00.000Z,0.200000000,8.55680,4,48.89600
3934,"OIC #2 Pencils, Medium Soft",2020-09-01T00:00:00.000Z,0E-9,2.72600,5,9.40000
7698,Canon PC1080F Personal Copier,2020-12-01T00:00:00.000Z,0E-9,467.99220,2,1199.98000
7174,Canon PC1080F Personal Copier,2020-03-01T00:00:00.000Z,0.200000000,569.99050,5,2399.96000
3448,"OIC #2 Pencils, Medium Soft",2020-06-01T00:00:00.000Z,0E-9,1.09040,2,3.76000
3083,Google Nexus 6,2020-05-01T00:00:00.000Z,0E-9,134.99250,3,539.97000
4161,Google Nexus 7,2020-05-01T00:00:00.000Z,0E-9,134.99250,3,539.97000
7293,Okidata C610n Printer,2020-12-01T00:00:00.000Z,0.500000000,-272.58000,2,649.00000
8697,HTC One,2020-06-01T00:00:00.000Z,0.200000000,26.99730,3,239.97600
2661,Google Nexus 5,2020-11-01T00:00:00.000Z,0E-9,494.97250,11,1979.89000
"#;
                file.write_all(csv_data.as_bytes()).await?;
                file.shutdown().await?;

                let _ = service
                    .exec_query("CREATE SCHEMA IF NOT EXISTS Test")
                    .await?.collect().await?;
                let _ = service
                    .exec_query(&format!(
                        "CREATE TABLE Test.Orders (\
                            id int, \
                            product_name text, \
                            order_date timestamp, \
                            discount decimal, \
                            profit decimal, \
                            quantity int, \
                            total_amount decimal96\
                        ) LOCATION '{}'",
                        path.to_string_lossy()
                    ))
                    .await?.collect().await?;

                let result = service
                    .exec_query("SELECT id, product_name, order_date, discount, profit, quantity, total_amount FROM Test.Orders ORDER BY id")
                    .await?.collect().await?;

                assert_eq!(result.get_rows().len(), 44);

                let expected: Vec<(i64, &str, Option<&str>)> = vec![
                    (523, "Balt Solid Wood Rectangular Table", Some("210.98000")),
                    (849, "Linden 10 Round Wall Clock, Black", Some("48.89600")),
                    (1013, "Project Tote Personal File", Some("14.03000")),
                    (1494, "Magna Visual Magnetic Picture Hangers", Some("9.64000")),
                    (1995, "Plymouth Boxed Rubber Bands by Plymouth", Some("11.30400")),
                    (2329, "Wausau Papers Astrobrights Colored Envelopes", Some("14.35200")),
                    (2455, "Kingston Digital DataTraveler 16GB USB 2.2", Some("71.60000")),
                    (2595, "Tyvek Side-Opening Peel & Seel Expanding Envelopes", Some("180.96000")),
                    (2655, "Global Adaptabilites Bookcase, Cherry/Storm Gray Finish", Some("1292.94000")),
                    (2661, "Google Nexus 5", Some("1979.89000")),
                    (2952, "Harbour Creations 67200 Series Stacking Chairs", Some("113.88800")),
                    (3059, "Linden 10 Round Wall Clock, Black", Some("30.56000")),
                    (3060, "Anderson Hickey Conga Table Tops & Accessories", Some("24.36800")),
                    (3083, "Google Nexus 6", Some("539.97000")),
                    (3448, "OIC #2 Pencils, Medium Soft", Some("3.76000")),
                    (3717, "Plymouth Boxed Rubber Bands by Plymouth", Some("23.55000")),
                    (3934, "OIC #2 Pencils, Medium Soft", Some("9.40000")),
                    (4012, "Recycled Eldon Regeneration Jumbo File", Some("39.29600")),
                    (4031, "Iceberg Nesting Folding Chair, 19w x 6d x 43h", Some("232.88000")),
                    (4161, "Google Nexus 7", Some("539.97000")),
                    (4227, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("45.92000")),
                    (4882, "Logitech di_Novo Edge Keyboard", Some("2249.91000")),
                    (5220, "Harbour Creations 67200 Series Stacking Chairs", Some("498.26000")),
                    (5277, "Kingston Digital DataTraveler 16GB USB 2.0", Some("44.75000")),
                    (6125, "Kingston Digital DataTraveler 16GB USB 2.1", Some("44.75000")),
                    (6205, "Magna Visual Magnetic Picture Hangers", Some("7.71200")),
                    (6272, "Panasonic KP-380BK Classic Electric Pencil Sharpener", Some("179.90000")),
                    (6459, "OIC #2 Pencils, Medium Soft", Some("3.76000")),
                    (6651, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("45.92000")),
                    (7174, "Canon PC1080F Personal Copier", Some("2399.96000")),
                    (7293, "Okidata C610n Printer", Some("649.00000")),
                    (7310, "Plymouth Boxed Rubber Bands by Plymouth", Some("14.13000")),
                    (7425, "Linden 10 Round Wall Clock, Black", Some("36.67200")),
                    (7698, "Canon PC1080F Personal Copier", Some("1199.98000")),
                    (8425, "Global Adaptabilites Bookcase, Cherry/Storm Gray Finish", Some("2154.90000")),
                    (8621, "Linden 10 Round Wall Clock, Black", Some("30.56000")),
                    (8673, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("18.36800")),
                    (8697, "HTC One", Some("239.97600")),
                    (8878, "Lexmark 20R1285 X6650 Wireless All-in-One Printer", Some("600.00000")),
                    (8958, "Lexmark 20R1285 X6650 Wireless All-in-One Printer", None),
                    (9473, "Harbour Creations 67200 Series Stacking Chairs", Some("128.12400")),
                    (9584, "DMI Eclipse Executive Suite Bookcases", Some("400.78400")),
                    (9618, "Hewlett Packard 610 Color Digital Copier / Printer", Some("899.98200")),
                    (9619, "Panasonic KP-380BK Classic Electric Pencil Sharpener", Some("86.35200")),
                ];

                let mut mismatch_count = 0;
                for (i, (exp_id, exp_name, exp_total)) in expected.iter().enumerate() {
                    let row = &result.get_rows()[i];
                    if row.values()[0] != TableValue::Int(*exp_id) {
                        println!("MISMATCH Row {}: id expected={}, got {:?}", i, exp_id, row.values()[0]);
                        mismatch_count += 1;
                    }
                    if row.values()[1] != TableValue::String(exp_name.to_string()) {
                        println!("MISMATCH Row {} (id={}): product_name expected='{}', got {:?}", i, exp_id, exp_name, row.values()[1]);
                        mismatch_count += 1;
                    }
                    match exp_total {
                        None => {
                            if row.values()[6] != TableValue::Null {
                                println!("MISMATCH Row {} (id={}): total_amount expected=Null, got {:?}", i, exp_id, row.values()[6]);
                                mismatch_count += 1;
                            }
                        }
                        Some(val) => {
                            let parts: Vec<&str> = val.split('.').collect();
                            let int_part: i128 = parts[0].parse().unwrap();
                            let frac_str = parts[1];
                            let frac_part: i128 = frac_str.parse().unwrap();
                            let scale = frac_str.len() as u32;
                            let raw = int_part * 10i128.pow(scale) + frac_part;
                            let matches = row.values()[6]
                                == TableValue::Decimal(Decimal::new(raw))
                                || row.values()[6]
                                    == TableValue::Decimal96(Decimal96::new(raw));
                            if !matches {
                                println!("MISMATCH Row {} (id={}): total_amount expected raw_value={}, got {:?}", i, exp_id, raw, row.values()[6]);
                                mismatch_count += 1;
                            }
                        }
                    }
                }
                assert_eq!(mismatch_count, 0);
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn csv_import_with_decimal_and_empty_strings() -> Result<(), CubeError> {
        Config::test("csv_import_with_decimal_and_empty_strings")
            .update_config(|mut c| {
                c.partition_split_threshold = 1000000;
                c.compaction_chunks_count_threshold = 100;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                let dir = env::temp_dir();
                let path = dir.join("csv_import_decimal_test.csv.gz");

                let mut file = GzipEncoder::new(BufWriter::new(
                    tokio::fs::File::create(path.clone()).await?,
                ));

                let csv_data = r#"id,product_name,order_date,discount,profit,quantity,total_amount
8673,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-02-01T00:00:00.000Z,0.200000000,6.19920,2,18.36800
2655,"Global Adaptabilites Bookcase, Cherry/Storm Gray Finish",2020-09-01T00:00:00.000Z,0E-9,77.57640,3,1292.94000
8425,"Global Adaptabilites Bookcase, Cherry/Storm Gray Finish",2020-10-01T00:00:00.000Z,0E-9,129.29400,5,2154.90000
6651,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-09-01T00:00:00.000Z,0.200000000,15.49800,5,45.92000
2595,Tyvek Side-Opening Peel & Seel Expanding Envelopes,2020-05-01T00:00:00.000Z,0E-9,81.43200,2,180.96000
4227,"Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box",2020-11-01T00:00:00.000Z,0E-9,21.58240,4,45.92000
8878,Lexmark 20R1285 X6650 Wireless All-in-One Printer,2020-09-01T00:00:00.000Z,0E-9,225.60000,4,600.00000
2455,Kingston Digital DataTraveler 16GB USB 2.2,2020-03-01T00:00:00.000Z,0E-9,13.60400,8,71.60000
2329,Wausau Papers Astrobrights Colored Envelopes,2020-09-01T00:00:00.000Z,0.200000000,5.20260,3,14.35200
6272,Panasonic KP-380BK Classic Electric Pencil Sharpener,2020-12-01T00:00:00.000Z,0E-9,44.97500,5,179.90000
9619,Panasonic KP-380BK Classic Electric Pencil Sharpener,2020-11-01T00:00:00.000Z,0.200000000,5.39700,3,86.35200
7310,Plymouth Boxed Rubber Bands by Plymouth,2020-06-01T00:00:00.000Z,0E-9,0.70650,3,14.13000
9473,Harbour Creations 67200 Series Stacking Chairs,2020-11-01T00:00:00.000Z,0.100000000,24.20120,2,128.12400
1995,Plymouth Boxed Rubber Bands by Plymouth,2020-06-01T00:00:00.000Z,0.200000000,-2.11950,3,11.30400
9618,Hewlett Packard 610 Color Digital Copier / Printer,2020-11-01T00:00:00.000Z,0.400000000,74.99850,3,899.98200
6125,Kingston Digital DataTraveler 16GB USB 2.1,2020-06-01T00:00:00.000Z,0E-9,8.50250,5,44.75000
3060,Anderson Hickey Conga Table Tops & Accessories,2020-10-01T00:00:00.000Z,0.200000000,-3.35060,2,24.36800
4012,Recycled Eldon Regeneration Jumbo File,2020-11-01T00:00:00.000Z,0.200000000,3.92960,4,39.29600
5277,Kingston Digital DataTraveler 16GB USB 2.0,2020-12-01T00:00:00.000Z,0E-9,8.50250,5,44.75000
3717,Plymouth Boxed Rubber Bands by Plymouth,2020-05-01T00:00:00.000Z,0E-9,1.17750,5,23.55000
2952,Harbour Creations 67200 Series Stacking Chairs,2020-11-01T00:00:00.000Z,0.200000000,9.96520,2,113.88800
5220,Harbour Creations 67200 Series Stacking Chairs,2020-09-01T00:00:00.000Z,0E-9,134.53020,7,498.26000
9584,DMI Eclipse Executive Suite Bookcases,2020-06-01T00:00:00.000Z,0.200000000,-5.00980,1,400.78400
4031,"Iceberg Nesting Folding Chair, 19w x 6d x 43h",2020-12-01T00:00:00.000Z,0E-9,60.54880,4,232.88000
8958,Lexmark 20R1285 X6650 Wireless All-in-One Printer,2020-12-01T00:00:00.000Z,0.500000000,-7.20000,2,""
3059,"Linden 10 Round Wall Clock, Black",2020-10-01T00:00:00.000Z,0E-9,10.39040,2,30.56000
4882,Logitech di_Novo Edge Keyboard,2020-11-01T00:00:00.000Z,0E-9,517.47930,9,2249.91000
7425,"Linden 10 Round Wall Clock, Black",2020-04-01T00:00:00.000Z,0.200000000,6.41760,3,36.67200
6205,Magna Visual Magnetic Picture Hangers,2020-12-01T00:00:00.000Z,0.200000000,1.73520,2,7.71200
1494,Magna Visual Magnetic Picture Hangers,2020-10-01T00:00:00.000Z,0E-9,3.66320,2,9.64000
1013,Project Tote Personal File,2020-06-01T00:00:00.000Z,0E-9,4.06870,1,14.03000
6459,"OIC #2 Pencils, Medium Soft",2020-05-01T00:00:00.000Z,0E-9,1.09040,2,3.76000
8621,"Linden 10 Round Wall Clock, Black",2020-11-01T00:00:00.000Z,0.600000000,-19.86400,5,30.56000
523,Balt Solid Wood Rectangular Table,2020-01-01T00:00:00.000Z,0E-9,21.09800,2,210.98000
849,"Linden 10 Round Wall Clock, Black",2020-01-01T00:00:00.000Z,0.200000000,8.55680,4,48.89600
3934,"OIC #2 Pencils, Medium Soft",2020-09-01T00:00:00.000Z,0E-9,2.72600,5,9.40000
7698,Canon PC1080F Personal Copier,2020-12-01T00:00:00.000Z,0E-9,467.99220,2,1199.98000
7174,Canon PC1080F Personal Copier,2020-03-01T00:00:00.000Z,0.200000000,569.99050,5,2399.96000
3448,"OIC #2 Pencils, Medium Soft",2020-06-01T00:00:00.000Z,0E-9,1.09040,2,3.76000
3083,Google Nexus 6,2020-05-01T00:00:00.000Z,0E-9,134.99250,3,539.97000
4161,Google Nexus 7,2020-05-01T00:00:00.000Z,0E-9,134.99250,3,539.97000
7293,Okidata C610n Printer,2020-12-01T00:00:00.000Z,0.500000000,-272.58000,2,649.00000
8697,HTC One,2020-06-01T00:00:00.000Z,0.200000000,26.99730,3,239.97600
2661,Google Nexus 5,2020-11-01T00:00:00.000Z,0E-9,494.97250,11,1979.89000
"#;
                file.write_all(csv_data.as_bytes()).await?;
                file.shutdown().await?;

                let _ = service
                    .exec_query("CREATE SCHEMA IF NOT EXISTS Test")
                    .await?.collect().await?;
                let _ = service
                    .exec_query(&format!(
                        "CREATE TABLE Test.Orders (\
                            id int, \
                            product_name text, \
                            order_date timestamp, \
                            discount decimal, \
                            profit decimal, \
                            quantity int, \
                            total_amount decimal\
                        ) LOCATION '{}'",
                        path.to_string_lossy()
                    ))
                    .await?.collect().await?;

                let result = service
                    .exec_query("SELECT id, product_name, order_date, discount, profit, quantity, total_amount FROM Test.Orders ORDER BY id")
                    .await?.collect().await?;

                assert_eq!(result.get_rows().len(), 44);

                let expected: Vec<(i64, &str, Option<&str>)> = vec![
                    (523, "Balt Solid Wood Rectangular Table", Some("210.98000")),
                    (849, "Linden 10 Round Wall Clock, Black", Some("48.89600")),
                    (1013, "Project Tote Personal File", Some("14.03000")),
                    (1494, "Magna Visual Magnetic Picture Hangers", Some("9.64000")),
                    (1995, "Plymouth Boxed Rubber Bands by Plymouth", Some("11.30400")),
                    (2329, "Wausau Papers Astrobrights Colored Envelopes", Some("14.35200")),
                    (2455, "Kingston Digital DataTraveler 16GB USB 2.2", Some("71.60000")),
                    (2595, "Tyvek Side-Opening Peel & Seel Expanding Envelopes", Some("180.96000")),
                    (2655, "Global Adaptabilites Bookcase, Cherry/Storm Gray Finish", Some("1292.94000")),
                    (2661, "Google Nexus 5", Some("1979.89000")),
                    (2952, "Harbour Creations 67200 Series Stacking Chairs", Some("113.88800")),
                    (3059, "Linden 10 Round Wall Clock, Black", Some("30.56000")),
                    (3060, "Anderson Hickey Conga Table Tops & Accessories", Some("24.36800")),
                    (3083, "Google Nexus 6", Some("539.97000")),
                    (3448, "OIC #2 Pencils, Medium Soft", Some("3.76000")),
                    (3717, "Plymouth Boxed Rubber Bands by Plymouth", Some("23.55000")),
                    (3934, "OIC #2 Pencils, Medium Soft", Some("9.40000")),
                    (4012, "Recycled Eldon Regeneration Jumbo File", Some("39.29600")),
                    (4031, "Iceberg Nesting Folding Chair, 19w x 6d x 43h", Some("232.88000")),
                    (4161, "Google Nexus 7", Some("539.97000")),
                    (4227, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("45.92000")),
                    (4882, "Logitech di_Novo Edge Keyboard", Some("2249.91000")),
                    (5220, "Harbour Creations 67200 Series Stacking Chairs", Some("498.26000")),
                    (5277, "Kingston Digital DataTraveler 16GB USB 2.0", Some("44.75000")),
                    (6125, "Kingston Digital DataTraveler 16GB USB 2.1", Some("44.75000")),
                    (6205, "Magna Visual Magnetic Picture Hangers", Some("7.71200")),
                    (6272, "Panasonic KP-380BK Classic Electric Pencil Sharpener", Some("179.90000")),
                    (6459, "OIC #2 Pencils, Medium Soft", Some("3.76000")),
                    (6651, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("45.92000")),
                    (7174, "Canon PC1080F Personal Copier", Some("2399.96000")),
                    (7293, "Okidata C610n Printer", Some("649.00000")),
                    (7310, "Plymouth Boxed Rubber Bands by Plymouth", Some("14.13000")),
                    (7425, "Linden 10 Round Wall Clock, Black", Some("36.67200")),
                    (7698, "Canon PC1080F Personal Copier", Some("1199.98000")),
                    (8425, "Global Adaptabilites Bookcase, Cherry/Storm Gray Finish", Some("2154.90000")),
                    (8621, "Linden 10 Round Wall Clock, Black", Some("30.56000")),
                    (8673, "Vinyl Coated Wire Paper Clips in Organizer Box, 800/Box", Some("18.36800")),
                    (8697, "HTC One", Some("239.97600")),
                    (8878, "Lexmark 20R1285 X6650 Wireless All-in-One Printer", Some("600.00000")),
                    (8958, "Lexmark 20R1285 X6650 Wireless All-in-One Printer", None),
                    (9473, "Harbour Creations 67200 Series Stacking Chairs", Some("128.12400")),
                    (9584, "DMI Eclipse Executive Suite Bookcases", Some("400.78400")),
                    (9618, "Hewlett Packard 610 Color Digital Copier / Printer", Some("899.98200")),
                    (9619, "Panasonic KP-380BK Classic Electric Pencil Sharpener", Some("86.35200")),
                ];

                let mut mismatch_count = 0;
                for (i, (exp_id, exp_name, exp_total)) in expected.iter().enumerate() {
                    let row = &result.get_rows()[i];
                    if row.values()[0] != TableValue::Int(*exp_id) {
                        println!("MISMATCH Row {}: id expected={}, got {:?}", i, exp_id, row.values()[0]);
                        mismatch_count += 1;
                    }
                    if row.values()[1] != TableValue::String(exp_name.to_string()) {
                        println!("MISMATCH Row {} (id={}): product_name expected='{}', got {:?}", i, exp_id, exp_name, row.values()[1]);
                        mismatch_count += 1;
                    }
                    match exp_total {
                        None => {
                            if row.values()[6] != TableValue::Null {
                                println!("MISMATCH Row {} (id={}): total_amount expected=Null, got {:?}", i, exp_id, row.values()[6]);
                                mismatch_count += 1;
                            }
                        }
                        Some(val) => {
                            let parts: Vec<&str> = val.split('.').collect();
                            let int_part: i128 = parts[0].parse().unwrap();
                            let frac_str = parts[1];
                            let frac_part: i128 = frac_str.parse().unwrap();
                            let scale = frac_str.len() as u32;
                            let raw = int_part * 10i128.pow(scale) + frac_part;
                            let matches = row.values()[6]
                                == TableValue::Decimal(Decimal::new(raw))
                                || row.values()[6]
                                    == TableValue::Decimal96(Decimal96::new(raw));
                            if !matches {
                                println!("MISMATCH Row {} (id={}): total_amount expected raw_value={}, got {:?}", i, exp_id, raw, row.values()[6]);
                                mismatch_count += 1;
                            }
                        }
                    }
                }
                assert_eq!(mismatch_count, 0);
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn compaction() -> Result<(), CubeError> {
        Config::test("compaction").update_config(|mut config| {
            config.partition_split_threshold = 5;
            config.compaction_chunks_count_threshold = 0;
            config.select_worker_pool_size = 1;
            config
        }).start_test(async move |services| {
            let service = services.sql_service;

            service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            service.exec_query("CREATE TABLE foo.table (t int)").await?.collect().await?;

            let listener = services.cluster.job_result_listener();

            service.exec_query(
                "INSERT INTO foo.table (t) VALUES (NULL), (1), (3), (5), (10), (20), (25), (25), (25), (25), (25), (NULL), (NULL), (NULL), (2), (4), (5), (27), (28), (29)"
            ).await?.collect().await?;

            let wait = listener.wait_for_job_results(vec![
                (RowKey::Table(TableId::Partitions, 1), JobType::PartitionCompaction),
            ]);
            timeout(Duration::from_secs(10), wait).await?.unwrap();

            let partitions = services.meta_store.get_active_partitions_by_index_id(1).await?;

            assert_eq!(partitions.len(), 4);
            let p_1 = partitions.iter().find(|r| r.get_id() == 2).unwrap();
            let p_2 = partitions.iter().find(|r| r.get_id() == 3).unwrap();
            let p_3 = partitions.iter().find(|r| r.get_id() == 4).unwrap();
            let p_4 = partitions.iter().find(|r| r.get_id() == 5).unwrap();
            let new_partitions = vec![p_1, p_2, p_3, p_4];
            let mut intervals_set = new_partitions.into_iter()
                .map(|p| (p.get_row().get_min_val().clone(), p.get_row().get_max_val().clone(), p.get_row().get_min().clone(), p.get_row().get_max().clone()))
                .collect::<Vec<_>>();
            intervals_set.sort_by(|(min_a, _, _, _), (min_b, _, _, _)| cmp_min_rows(1, min_a.as_ref(), min_b.as_ref()));
            let mut expected = vec![
                (
                    None, Some(Row::new(vec![TableValue::Int(2)])),
                    Some(Row::new(vec![TableValue::Null])), Some(Row::new(vec![TableValue::Int(1)]))
                    ),
                (
                    Some(Row::new(vec![TableValue::Int(2)])), Some(Row::new(vec![TableValue::Int(10)])),
                    Some(Row::new(vec![TableValue::Int(2)])), Some(Row::new(vec![TableValue::Int(5)]))
                ),
                (
                    Some(Row::new(vec![TableValue::Int(10)])), Some(Row::new(vec![TableValue::Int(27)])),
                    Some(Row::new(vec![TableValue::Int(10)])), Some(Row::new(vec![TableValue::Int(25)]))
                ),
                (
                    Some(Row::new(vec![TableValue::Int(27)])), None,
                    Some(Row::new(vec![TableValue::Int(27)])), Some(Row::new(vec![TableValue::Int(29)])),
                ),
            ].into_iter().collect::<Vec<_>>();
            expected.sort_by(|(min_a, _, _, _), (min_b, _, _, _)| cmp_min_rows(1, min_a.as_ref(), min_b.as_ref()));
            assert_eq!(intervals_set, expected);

            let result = service.exec_query("SELECT count(*) from foo.table").await?.collect().await?;

            assert_eq!(result.get_rows()[0], Row::new(vec![TableValue::Int(20)]));
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[test]
    fn create_table_with_temp_file() {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(4 * 1024 * 1024)
            .build()
            .unwrap()
            .block_on( async {
        Config::run_test("create_table_with_temp_file", async move |services| {
            let service = services.sql_service;

            let paths = {
                let dir = env::temp_dir();

                let path_2 = dir.clone().join("foo-3.csv.gz");

                let mut file = GzipEncoder::new(BufWriter::new(tokio::fs::File::create(path_2.clone()).await?));

                file.write_all("id,city,arr,t\n".as_bytes()).await?;
                file.write_all("1,San Francisco,\"[\"\"Foo\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n".as_bytes()).await?;
                file.write_all("2,\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23 UTC\n".as_bytes()).await?;
                file.write_all("3,New York,,2021-01-25 19:12:23 UTC\n".as_bytes()).await?;
                file.write_all("4,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes()).await?;
                file.write_all("5,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes()).await?;

                file.shutdown().await?;

                let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
                remote_fs.upload_file(path_2.to_str().unwrap().to_string(), "temp-uploads/foo-3.csv.gz".to_string()).await?;

                vec!["temp://foo-3.csv.gz".to_string()]
            };

            let _ = service.exec_query("CREATE SCHEMA IF NOT EXISTS Foo").await?.collect().await?;
            let _ = service.exec_query(
                &format!(
                    "CREATE TABLE Foo.Persons (id int, city text, t timestamp, arr text) INDEX persons_city (`city`, `id`) LOCATION {}",
                    paths.into_iter().map(|p| format!("'{}'", p)).join(",")
                )
            ).await?.collect().await?;

            let result = service.exec_query("SELECT count(*) as cnt from Foo.Persons").await?.collect().await?;
            assert_eq!(result.get_rows(), &vec![Row::new(vec![TableValue::Int(5)])]);

            let result = service.exec_query("SELECT count(*) as cnt from Foo.Persons WHERE arr = '[\"Foo\",\"Bar\",\"FooBar\"]' or arr = '[\"\"]' or arr is null").await?.collect().await?;
            assert_eq!(result.get_rows(), &vec![Row::new(vec![TableValue::Int(5)])]);
            Ok::<(), CubeError>(())
        }).await;

            }
            )
    }

    #[tokio::test]
    async fn explain_meta_logical_plan() -> Result<(), CubeError> {
        Config::run_test("explain_meta_logical_plan", async move |services| {
            let service = services.sql_service;
            service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            let result = service.exec_query(
                "EXPLAIN SELECT table_name FROM information_schema.tables WHERE table_schema = 'foo'"
            ).await?.collect().await?;
            assert_eq!(result.len(), 1);
            assert_eq!(result.get_columns().len(), 1);

            let pp_plan = match &result
                .get_rows()[0]
                .values()[0] {
                TableValue::String(pp_plan) => pp_plan,
                _ => {assert!(false); ""}
            };
            assert_eq!(
                pp_plan,
                "Projection, [information_schema.tables.table_name:table_name]\
                \n  Filter\
                \n    Scan information_schema.tables, source: InfoSchemaTableProvider(table: Tables), fields: [table_schema, table_name]"
            );
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn explain_logical_plan() -> Result<(), CubeError> {
        Config::run_test("explain_logical_plan", async move |services| {
            let service = services.sql_service;
            service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

            service.exec_query("CREATE TABLE foo.orders (id int, platform text, age int, amount int)").await?.collect().await?;

            service.exec_query(
                "INSERT INTO foo.orders (id, platform, age, amount) VALUES (1, 'android', 18, 4), (2, 'andorid', 17, 4), (3, 'ios', 20, 5)"
                ).await?.collect().await?;

            let result = service.exec_query(
                "EXPLAIN SELECT platform, sum(amount) from foo.orders where age > 15 group by platform"
            ).await?.collect().await?;
            assert_eq!(result.len(), 1);
            assert_eq!(result.get_columns().len(), 1);

            let pp_plan = match &result
                .get_rows()[0]
                .values()[0] {
                    TableValue::String(pp_plan) => pp_plan,
                    _ => {assert!(false); ""}
                };
            assert_eq!(
                pp_plan,
                "Aggregate\
                \n  ClusterSend, indices: [[1]]\
                \n    Projection, [foo.orders.platform:platform, foo.orders.amount:amount]\
                \n      Filter\
                \n        Scan foo.orders, source: CubeTable(index: default:1:[1]), fields: [platform, age, amount]"
            );
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn builtin_functions() -> Result<(), CubeError> {
        Config::run_test("builtin_functions", async move |services| {
            let service = services.sql_service;

            // ROUND
            {
                let result = service
                    .exec_query("SELECT round(42.4), round(42.4382, 2), round(1234.56, -1)")
                    .await?
                    .collect()
                    .await?;

                assert_eq!(result.len(), 1);
                assert_eq!(result.get_columns().len(), 3);

                assert_eq!(
                    result.get_rows(),
                    &vec![Row::new(vec![
                        TableValue::Float(42.0.into()),
                        TableValue::Float(42.44.into()),
                        TableValue::Float(1230.0.into())
                    ]),]
                )
            }
            Ok::<(), CubeError>(())
        })
        .await;
        Ok(())
    }

    #[tokio::test]
    async fn explain_physical_plan() -> Result<(), CubeError> {
        Config::test("explain_analyze_router").update_config(|mut config| {
            config.select_workers = vec!["127.0.0.1:14006".to_string()];
            config.metastore_bind_address = Some("127.0.0.1:15006".to_string());
            config.compaction_chunks_count_threshold = 0;
            config
        }).start_test(async move |services| {
            let service = services.sql_service;

            Config::test("explain_analyze_worker_1").update_config(|mut config| {
                config.worker_bind_address = Some("127.0.0.1:14006".to_string());
                config.server_name = "127.0.0.1:14006".to_string();
                config.metastore_remote_address = Some("127.0.0.1:15006".to_string());
                config.store_provider = FileStoreProvider::Filesystem {
                    remote_dir: Some(env::current_dir()
                        .unwrap()
                        .join("explain_analyze_router-upstream".to_string())),
                };
                config.compaction_chunks_count_threshold = 0;
                config
            }).start_test_worker(async move |_| {
                service.exec_query("CREATE SCHEMA foo").await?.collect().await?;

                service.exec_query("CREATE TABLE foo.orders (id int, platform text, age int, amount int)").await?.collect().await?;

                service.exec_query(
                    "INSERT INTO foo.orders (id, platform, age, amount) VALUES (1, 'android', 18, 4), (2, 'andorid', 17, 4), (3, 'ios', 20, 5)"
                    ).await?.collect().await?;

                let result = service.exec_query(
                    "EXPLAIN ANALYZE SELECT platform, sum(amount) from foo.orders where age > 15 group by platform"
                    ).await?.collect().await?;

                assert_eq!(result.len(), 2);

                assert_eq!(result.get_columns().len(), 3);

                let router_row = &result.get_rows()[0];
                match &router_row
                    .values()[0] {
                        TableValue::String(node_type) => {assert_eq!(node_type, "router");},
                        _ => {assert!(false);}
                    };
                match &router_row
                    .values()[1] {
                        TableValue::String(node_name) => {assert!(node_name.is_empty());},
                        _ => {assert!(false);}
                    };
                match &router_row
                    .values()[2] {
                        TableValue::String(pp_plan) => {
                            assert_eq!(
                                pp_plan,
                                "LinearFinalAggregate\
                                \n  CoalescePartitions\
                                \n    ClusterSend, partitions: [[1]]"
                            );
                        },
                        _ => {assert!(false);}
                    };

                let worker_row = &result.get_rows()[1];
                match &worker_row
                    .values()[0] {
                        TableValue::String(node_type) => {assert_eq!(node_type, "worker");},
                        _ => {assert!(false);}
                    };
                match &worker_row
                    .values()[1] {
                        TableValue::String(node_name) => {assert_eq!(node_name, "127.0.0.1:14006");},
                        _ => {assert!(false);}
                    };
                match &worker_row
                    .values()[2] {
                        TableValue::String(pp_plan) => {
                            // CoalesceBatches is disabled; if reenabled, it is expected above Filter.
                            let regex = Regex::new(
                                r"LinearPartialAggregate\s+Filter\s+Scan, index: default:1:\[1\], fields: \[platform, age, amount\]\s+ParquetScan, files: \S*\.chunk\.parquet"
                            ).unwrap();
                            let matches = regex.captures_iter(&pp_plan).count();
                            assert_eq!(matches, 1, "pp_plan = {}", pp_plan);
                            // EXPLAIN ANALYZE only shows the plan, it doesn't execute it.
                            assert!(!pp_plan.contains("metrics:"), "pp_plan = {}", pp_plan);
                        },
                        _ => {assert!(false);}
                    };

                Ok::<(), CubeError>(())
            }).await;
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn explain_analyze_detailed() -> Result<(), CubeError> {
        Config::test("explain_detailed_router").update_config(|mut config| {
            config.select_workers = vec!["127.0.0.1:14016".to_string()];
            config.metastore_bind_address = Some("127.0.0.1:15016".to_string());
            config.compaction_chunks_count_threshold = 0;
            config
        }).start_test(async move |services| {
            let service = services.sql_service;

            Config::test("explain_detailed_worker_1").update_config(|mut config| {
                config.worker_bind_address = Some("127.0.0.1:14016".to_string());
                config.server_name = "127.0.0.1:14016".to_string();
                config.metastore_remote_address = Some("127.0.0.1:15016".to_string());
                config.store_provider = FileStoreProvider::Filesystem {
                    remote_dir: Some(env::current_dir()
                        .unwrap()
                        .join("explain_detailed_router-upstream".to_string())),
                };
                config.compaction_chunks_count_threshold = 0;
                config
            }).start_test_worker(async move |_| {
                service.exec_query("CREATE SCHEMA foo").await?.collect().await?;
                service.exec_query("CREATE TABLE foo.orders (id int, platform text, age int, amount int)").await?.collect().await?;
                service.exec_query(
                    "INSERT INTO foo.orders (id, platform, age, amount) VALUES (1, 'android', 18, 4), (2, 'ios', 17, 4), (3, 'ios', 20, 5)"
                ).await?.collect().await?;

                let result = service.exec_query(
                    "EXPLAIN ANALYZE DETAILED SELECT platform, sum(amount) from foo.orders where age > 15 group by platform"
                ).await?.collect().await?;

                // Single "trace" cell holding the whole report.
                assert_eq!(result.get_columns().len(), 1);
                assert_eq!(result.get_rows().len(), 1);
                let trace = match &result.get_rows()[0].values()[0] {
                    TableValue::String(s) => s.clone(),
                    v => panic!("expected string trace, got {:?}", v),
                };

                // Smoke check: the whole path produced the levels + the summary.
                // (The test harness runs the worker in-process, without the select
                // subprocess pool, so no `subprocess ·` section here.)
                for marker in [
                    "summary by category",
                    "router",
                    "Metastore",
                    "main \u{b7}",
                    "worker \u{b7}",
                    "Planning",
                    "Execution",
                    "transport.",
                    "plan:",
                ] {
                    assert!(trace.contains(marker), "trace missing '{}':\n{}", marker, trace);
                }

                Ok::<(), CubeError>(())
            }).await;
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn create_aggr_index() -> Result<(), CubeError> {
        assert!(true);
        Config::test("aggregate_index")
            .update_config(|mut c| {
                c.partition_split_threshold = 10;
                c.compaction_chunks_count_threshold = 0;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service
                    .exec_query("CREATE SCHEMA foo")
                    .await?
                    .collect()
                    .await?;

                let paths = {
                    let dir = env::temp_dir();

                    let path_2 = dir.clone().join("orders.csv.gz");

                    let mut file = GzipEncoder::new(BufWriter::new(
                        tokio::fs::File::create(path_2.clone()).await?,
                    ));

                    file.write_all("platform,age,gender,cnt,max_id\n".as_bytes())
                        .await?;
                    file.write_all("\"ios\",20,\"M\",10,100\n".as_bytes())
                        .await?;
                    file.write_all("\"android\",20,\"M\",2,10\n".as_bytes())
                        .await?;
                    file.write_all("\"web\",20,\"M\",20,111\n".as_bytes())
                        .await?;

                    file.write_all("\"ios\",20,\"F\",10,100\n".as_bytes())
                        .await?;
                    file.write_all("\"android\",20,\"F\",2,10\n".as_bytes())
                        .await?;
                    file.write_all("\"web\",22,\"F\",20,115\n".as_bytes())
                        .await?;
                    file.write_all("\"web\",22,\"F\",20,222\n".as_bytes())
                        .await?;

                    file.shutdown().await?;

                    services
                        .injector
                        .get_service_typed::<dyn RemoteFs>()
                        .await
                        .upload_file(
                            path_2.to_str().unwrap().to_string(),
                            "temp-uploads/orders.csv.gz".to_string(),
                        )
                        .await?;

                    vec!["temp://orders.csv.gz".to_string()]
                };
                let query = format!(
                    "CREATE TABLE foo.Orders (
                                    platform varchar(255),
                                    age int,
                                    gender varchar(2),
                                    cnt int,
                                    max_id int
                                  )
                    AGGREGATIONS (sum(cnt), max(max_id))
                    INDEX index1 (platform, age)
                    AGGREGATE INDEX aggr_index (platform, age)
                    LOCATION {}",
                    paths.into_iter().map(|p| format!("'{}'", p)).join(",")
                );
                service.exec_query(&query).await?.collect().await?;

                let indices = services.meta_store.get_table_indexes(1).await?;

                let aggr_index = indices
                    .iter()
                    .find(|i| i.get_row().get_name() == "aggr_index")
                    .unwrap();

                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(aggr_index.get_id())
                    .await?;
                let chunks = services
                    .meta_store
                    .get_chunks_by_partition(partitions[0].get_id(), false)
                    .await?;

                assert_eq!(chunks.len(), 1);
                assert_eq!(chunks[0].get_row().get_row_count(), 4);

                let p = service
                    .plan_query(
                        "SELECT platform, age, sum(cnt) FROM foo.Orders GROUP BY platform, age",
                    )
                    .await?;

                let worker_plan = pp_phys_plan(p.worker.as_ref());
                assert!(worker_plan.find("aggr_index").is_some());
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn validate_ksql_location() -> Result<(), CubeError> {
        Config::test("validate_ksql_location").update_config(|mut c| {
            c.partition_split_threshold = 2;
            c
        }).start_test(async move |services| {
            let service = services.sql_service;

            let _ = service.exec_query("CREATE SCHEMA test").await?.collect().await?;

            service
                .exec_query("CREATE SOURCE OR UPDATE ksql AS 'ksql' VALUES (user = 'foo', password = 'bar', url = 'http://foo.com')")
                .await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE test.events_by_type_1 (`EVENT` text, `KSQL_COL_0` int) WITH (select_statement = 'SELECT * FROM EVENTS_BY_TYPE WHERE time >= ''2022-01-01'' AND time < ''2022-02-01''') unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE test.events_by_type_2 (`EVENT` text, `KSQL_COL_0` int) WITH (select_statement = 'SELECT * FROM EVENTS_BY_TYPE') unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE test.events_by_type_3 (`EVENT` text, `KSQL_COL_0` int) unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE test.events_by_type_fail_1 (`EVENT` text, `KSQL_COL_0` int) WITH (select_statement = 'SELECT * EVENTS_BY_TYPE WHERE time >= \\'2022-01-01\\' AND time < \\'2022-02-01\\'') unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await
                .expect_err("Validation should fail");

            let _ = service
                .exec_query("CREATE TABLE test.events_by_type_fail_2 (`EVENT` text, `KSQL_COL_0` int) WITH (select_statement = 'SELECT * FROM (SELECT * FROM EVENTS_BY_TYPE WHERE time >= \\'2022-01-01\\' AND time < \\'2022-02-01\\')') unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await
                .expect_err("Validation should fail");
            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn create_stream_table_with_projection() -> Result<(), CubeError> {
        Config::test("create_stream_table_with_projection").update_config(|mut c| {
            c.partition_split_threshold = 2;
            c
        }).start_test(async move |services| {
            let service = services.sql_service;
            let metastore = services.meta_store;

            let _ = service.exec_query("CREATE SCHEMA test").await?.collect().await?;

            service
                .exec_query("CREATE SOURCE OR UPDATE kafka AS 'kafka' VALUES (user = 'foo', password = 'bar', host = 'localhost:9092')")
                .await?.collect().await?;

            let _ = service
                .exec_query("CREATE TABLE test.events_1 (a int, b int) WITH (\
                select_statement = 'SELECT a as a, b + c as b FROM `EVENTS_BY_TYPE` WHERE c > 10',\
                source_table = 'CREATE TABLE events1 (a int, b int, c int)'
                            ) unique key (`a`) location 'stream://kafka/EVENTS_BY_TYPE/0'")
                .await?.collect().await?;
            let table = metastore.get_table("test".to_string(), "events_1".to_string()).await?;
            assert_eq!(
                table.get_row().source_columns(),
                &Some(vec![
                     Column::new("a".to_string(), ColumnType::Int, 0),
                     Column::new("b".to_string(), ColumnType::Int, 1),
                     Column::new("c".to_string(), ColumnType::Int, 2),
                ])
            );
            let _ = service
                .exec_query("CREATE TABLE test.events_1 (a int, b int) WITH (\
                select_statement = 'SELECT a as a, b + c  as b FROM EVENTS_BY_TYPE WHERE c > 10',\
                source_table = 'TABLE events1 (a int, b int, c int)'
                            ) unique key (`a`) location 'stream://kafka/EVENTS_BY_TYPE/0'")
                    .await
                    .expect_err("Validation should fail");

            let _ = service
                .exec_query("CREATE TABLE test.events_1 (a int, b int) WITH (\
                select_statement = 'SELECT a as a, b + c as b FROM EVENTS_BY_TYPE WHERE c > 10',\
                source_table = 'CREATE TABLE events1 (a int, b int, c int'
                            ) unique key (`a`) location 'stream://kafka/EVENTS_BY_TYPE/0'")
                    .await
                    .expect_err("Validation should fail");


            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn trace_obj_for_streaming_table() -> Result<(), CubeError> {
        Config::test("trace_obj_for_streaming_table").start_test(async move |services| {
            let service = services.sql_service;
            let meta_store = services.meta_store;

            let _ = service.exec_query("CREATE SCHEMA test").await?.collect().await?;

            service
                .exec_query("CREATE SOURCE OR UPDATE ksql AS 'ksql' VALUES (user = 'foo', password = 'bar', url = 'http://foo.com')").await?.collect().await?;
            let context = SqlQueryContext::default().with_trace_obj(Some("{\"test\":\"context\"}".to_string()));

            let _ = service
                .exec_query_with_context(context, "CREATE TABLE test.table_1 (`EVENT` text, `KSQL_COL_0` int) unique key (`EVENT`) location 'stream://ksql/EVENTS_BY_TYPE'")
                .await?.collect().await?;

            let table = meta_store.get_table("test".to_string(), "table_1".to_string()).await?;
            let trace_obj = meta_store.get_trace_obj_by_table_id(table.get_id()).await?;
            assert!(trace_obj.is_some());
            assert_eq!(trace_obj.unwrap(), "{\"test\":\"context\"}".to_string());

            let _ = service
                .exec_query("CREATE TABLE test.table_2 (`EVENT` text, `KSQL_COL_0` int) unique key (`EVENT`)")
                .await?.collect().await?;

            let table = meta_store.get_table("test".to_string(), "table_2".to_string()).await?;
            let trace_obj = meta_store.get_trace_obj_by_table_id(table.get_id()).await?;
            println!("tobj {:?}", trace_obj);
            assert!(trace_obj.is_none());

            Ok::<(), CubeError>(())
        }).await;
        Ok(())
    }

    #[tokio::test]
    async fn total_count_over_groupping() -> Result<(), CubeError> {
        Config::test("total_count_over_groupping")
            .start_test(async move |services| {
                let service = services.sql_service;

                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE test.test (id int, created timestamp, value int)")
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query("CREATE TABLE test.test1 (id int, created timestamp, value int)")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query(
                        "INSERT INTO test.test (id, created, value) values \
                            (1, '2022-01-01T00:00:00Z', 1),\
                            (2, '2022-01-02T00:00:00Z', 1),\
                            (1, '2022-02-03T00:00:00Z', 1),\
                            (2, '2022-02-03T00:00:00Z', 2),\
                            (2, '2022-01-02T00:00:00Z', 1)\
                            ",
                    )
                    .await?
                    .collect()
                    .await?;
                service
                    .exec_query(
                        "INSERT INTO test.test1 (id, created, value) values \
                            (1, '2022-01-01T00:00:00Z', 1),\
                            (2, '2022-01-02T00:00:00Z', 1),\
                            (1, '2022-02-03T00:00:00Z', 1),\
                            (2, '2022-02-03T00:00:00Z', 2),\
                            (2, '2022-01-02T00:00:00Z', 1)\
                            ",
                    )
                    .await?
                    .collect()
                    .await?;
                let res = service
                    .exec_query(
                        "SELECT count(*) cnt FROM \
                                (\
                                 SELECT \
                                 date_trunc('month', created) as month,
                                 sum(value) as v
                                 from test.test
                                 group by 1
                                 order by 2
                                 ) tmp",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(2)])]);

                let res = service
                    .exec_query(
                        "SELECT count(*) cnt FROM \
                                (\
                                 SELECT \
                                 created as month,
                                 sum(value) as v
                                 from test.test
                                 group by 1
                                 order by 2
                                 ) tmp",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(3)])]);

                let res = service
                    .exec_query(
                        "SELECT count(*) cnt FROM \
                        (\
                        SELECT \
                        id id,
                        created created,
                        sum(value) value
                        from (
                            select * from test.test
                            union all
                            select * from test.test1
                            )
                        group by 1, 2
                        ) tmp",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(4)])]);

                let res = service
                    .exec_query(
                        "SELECT count(*) cnt FROM \
                                (\
                                 SELECT \
                                 id id,
                                 date_trunc('month', created) as month,
                                 sum(value) as v,
                                 sum(id)
                                 from test.test
                                 group by 1, 2
                                 order by 1, 2
                                 ) tmp",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(4)])]);
                Ok::<(), CubeError>(())
            })
            .await;

        //assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(2)])]);
        Ok(())
    }

    #[tokio::test]
    async fn ungroupped_with_order_and_limit() -> Result<(), CubeError> {
        Config::test("ungroupped_with_order_and_limit")
            .start_test(async move |services| {
                let service = services.sql_service;

                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query(
                        "CREATE TABLE test.topk_test (id int, name varchar, total_sales int)",
                    )
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query(
                        "INSERT INTO test.topk_test (id, name, total_sales) VALUES
                        (121, 'Octavia', 58600),
                        (122, 'Parker', 15800),
                        (123, 'Quintessa', 79500),
                        (124, 'Reginald', 32100),
                        (125, 'Scarlett', 6900),
                        (126, 'Tristan', 91700),
                        (127, 'Unity', 48900),
                        (128, 'Valentina', 25300),
                        (129, 'Winston', 67200),
                        (130, 'Xiomara', 39800),
                        (131, 'Yesenia', 12100),
                        (132, 'Zephyr', 84300),
                        (133, 'Alessandra', 55900),
                        (134, 'Brendan', 20600),
                        (135, 'Cordelia', 76400),
                        (136, 'Darius', 43700),
                        (137, 'Emilia', 8600),
                        (138, 'Fletcher', 65800),
                        (139, 'Guadalupe', 36200),
                        (140, 'Hendrix', 97100),
                        (141, 'Imogen', 29000),
                        (142, 'Jameson', 72300),
                        (143, 'Kalani', 45500),
                        (144, 'Lennox', 17200),
                        (145, 'Magnolia', 88600),
                        (146, 'Nathaniel', 51800),
                        (147, 'Orion', 23900),
                        (148, 'Penelope', 69700),
                        (149, 'Quincey', 40400),
                        (150, 'Remington', 10400),
                        (151, 'Seraphina', 81200),
                        (152, 'Thaddeus', 54100),
                        (153, 'Ulysses', 27400),
                        (154, 'Vivienne', 92900),
                        (155, 'Weston', 47200),
                        (156, 'Ximena', 18900),
                        (157, 'Yannick', 75800),
                        (158, 'Zinnia', 34400),
                        (159, 'Atticus', 62700),
                        (160, 'Beatrix', 49800)",
                    )
                    .await?
                    .collect()
                    .await?;
                let res = service
                    .exec_query(
                        "SELECT name, total_sales FROM test.topk_test  ORDER BY 1 ASC limit 3",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    res.get_rows(),
                    &vec![
                        Row::new(vec![
                            TableValue::String("Alessandra".to_string()),
                            TableValue::Int(55900),
                        ]),
                        Row::new(vec![
                            TableValue::String("Atticus".to_string()),
                            TableValue::Int(62700),
                        ]),
                        Row::new(vec![
                            TableValue::String("Beatrix".to_string()),
                            TableValue::Int(49800),
                        ]),
                    ]
                );
                Ok::<(), CubeError>(())
            })
            .await;

        //assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(2)])]);
        Ok(())
    }

    #[tokio::test]
    async fn total_count_over_single_row() -> Result<(), CubeError> {
        Config::test("total_count_over_single_row")
            .start_test(async move |services| {
                let service = services.sql_service;

                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query("CREATE TABLE test.test (idd int, value int)")
                    .await?
                    .collect()
                    .await?;

                service
                    .exec_query(
                        "INSERT INTO test.test (idd, value) values \
                            (1, 10)\
                            ",
                    )
                    .await?
                    .collect()
                    .await?;
                let res = service
                    .exec_query(
                        "SELECT count(*) cnt FROM \
                                (\
                                 SELECT \
                                 sum(value) as s
                                 from test.test
                                 ) tmp",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(1)])]);
                Ok::<(), CubeError>(())
            })
            .await;

        //assert_eq!(res.get_rows(), &vec![Row::new(vec![TableValue::Int(2)])]);
        Ok(())
    }

    // Files of `id,value` rows with consecutive ids, `value` being ten times `id`.
    fn write_id_value_csvs(prefix: &str, files_count: usize, rows_per_file: usize) -> Vec<PathBuf> {
        (0..files_count)
            .map(|f| {
                let path = env::temp_dir().join(format!("{}-{}.csv", prefix, f));
                let mut file = File::create(path.clone()).unwrap();
                file.write_all("id,value\n".as_bytes()).unwrap();
                let start = f * rows_per_file;
                for i in start..start + rows_per_file {
                    file.write_all(format!("{},{}\n", i, i * 10).as_bytes())
                        .unwrap();
                }
                path
            })
            .collect()
    }

    fn locations(paths: &[PathBuf]) -> String {
        paths
            .iter()
            .map(|p| format!("'{}'", p.to_string_lossy()))
            .collect::<Vec<_>>()
            .join(",")
    }

    async fn table_partitions(
        meta_store: &Arc<dyn MetaStore>,
        table: &str,
    ) -> Result<
        Vec<
            Vec<(
                IdRow<crate::metastore::Partition>,
                Vec<IdRow<crate::metastore::Chunk>>,
            )>,
        >,
        CubeError,
    > {
        let table = meta_store
            .get_table("test".to_string(), table.to_string())
            .await?;
        let indexes = meta_store.get_table_indexes(table.get_id()).await?;
        meta_store
            .get_active_partitions_and_chunks_by_index_id_for_select(
                indexes.iter().map(|i| i.get_id()).collect(),
            )
            .await
    }

    #[test]
    fn compaction_readiness_threshold() {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(4 * 1024 * 1024)
            .build()
            .unwrap()
            .block_on(async {
                Config::test("compaction_readiness_threshold")
                    .update_config(|mut config| {
                        config.partition_split_threshold = 10;
                        config.compaction_chunks_count_threshold = 0;
                        config.compaction_readiness_chunks_threshold = Some(1);
                        config
                    })
                    .start_test(async move |services| {
                        let service = services.sql_service;

                        let total_rows = 200;
                        let files_count = 20;
                        let rows_per_file = total_rows / files_count;

                        let paths =
                            write_id_value_csvs("compaction-ready", files_count, rows_per_file);

                        service
                            .exec_query("CREATE SCHEMA IF NOT EXISTS test")
                            .await?
                            .collect()
                            .await?;
                        service
                            .exec_query(&format!(
                                "CREATE TABLE test.compaction_ready (`id` int, `value` int) \
                                 WITH (input_format = 'csv') LOCATION {}",
                                locations(&paths)
                            ))
                            .await?
                            .collect()
                            .await?;

                        let result = service
                            .exec_query("SELECT count(*) FROM test.compaction_ready")
                            .await?
                            .collect()
                            .await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(total_rows as i64)])
                        );

                        let partitions =
                            table_partitions(&services.meta_store, "compaction_ready").await?;
                        for index_partitions in &partitions {
                            for (_partition, chunks) in index_partitions {
                                let active = chunks.iter().filter(|c| c.get_row().active()).count();
                                assert!(
                                    active <= 1,
                                    "Expected at most 1 active chunk per partition after \
                                     compaction readiness, but found {}",
                                    active,
                                );
                            }
                        }
                        Ok::<(), CubeError>(())
                    })
                    .await;
            });
    }

    // A table filled by `CREATE TABLE ... AS` has no imports to wait for, so its first
    // compaction is the deferred build: one split of the root, past the 16-partition cap.
    #[tokio::test]
    async fn deferred_table_build_create_table_as() {
        Config::test("deferred_table_build_create_table_as")
            .update_config(|mut config| {
                config.partition_split_threshold = 10;
                config.compaction_chunks_count_threshold = 0;
                config.compaction_readiness_chunks_threshold = Some(0);
                config.deferred_table_build_enabled = true;
                config
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service
                    .exec_query("CREATE SCHEMA IF NOT EXISTS test")
                    .await?;
                service
                    .exec_query(
                        "CREATE TABLE test.ctas AS SELECT n AS id, n * 10 AS value \
                         FROM generate_series(0, 199) AS t(n)",
                    )
                    .await?;
                let result = service
                    .exec_query("SELECT count(*), sum(value) FROM test.ctas")
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    result.get_rows()[0],
                    Row::new(vec![TableValue::Int(200), TableValue::Int(199000)])
                );
                for index_partitions in table_partitions(&services.meta_store, "ctas").await? {
                    let root = index_partitions
                        .iter()
                        .find(|(p, _)| p.get_row().parent_partition_id().is_none())
                        .unwrap()
                        .0
                        .get_id();
                    let children = index_partitions
                        .iter()
                        .filter(|(p, _)| p.get_id() != root)
                        .collect::<Vec<_>>();
                    assert_eq!(children.len(), 20);
                    for (partition, chunks) in children {
                        assert!(chunks.is_empty(), "chunks left: {:?}", chunks);
                        assert_eq!(partition.get_row().parent_partition_id(), &Some(root));
                    }
                }
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[test]
    fn deferred_table_build() {
        deferred_table_build_case("deferred_table_build", 250_000_000);
    }

    // A capped first build splits the root from its first chunks and moves the rest down.
    #[test]
    fn deferred_table_build_row_cap() {
        deferred_table_build_case("deferred_table_build_row_cap", 60);
    }

    fn deferred_table_build_case(name: &str, max_rows: u64) {
        let name = name.to_string();
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(4 * 1024 * 1024)
            .build()
            .unwrap()
            .block_on(async {
                Config::test(&name)
                    .update_config(|mut config| {
                        config.partition_split_threshold = 50;
                        config.compaction_chunks_count_threshold = 0;
                        config.compaction_readiness_chunks_threshold = Some(0);
                        config.deferred_table_build_enabled = true;
                        // Well below the 20 imported chunks, so chunks are merged in tiers first.
                        config.deferred_table_build_max_fanin = 3;
                        config.deferred_table_build_max_rows = max_rows;
                        config
                    })
                    .start_test(async move |services| {
                        let service = services.sql_service;

                        let total_rows = 200;
                        let files_count = 20;
                        let rows_per_file = total_rows / files_count;

                        let paths = write_id_value_csvs(&name, files_count, rows_per_file);

                        service
                            .exec_query("CREATE SCHEMA IF NOT EXISTS test")
                            .await?
                            .collect()
                            .await?;
                        service
                            .exec_query(&format!(
                                "CREATE TABLE test.deferred (`id` int, `value` int) \
                                 WITH (input_format = 'csv') INDEX by_value (`value`) LOCATION {}",
                                locations(&paths)
                            ))
                            .await?
                            .collect()
                            .await?;

                        let result = service
                            .exec_query("SELECT count(*), sum(value) FROM test.deferred")
                            .await?
                            .collect()
                            .await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(200), TableValue::Int(199000)])
                        );

                        let partitions = table_partitions(&services.meta_store, "deferred").await?;
                        assert_eq!(partitions.len(), 2);
                        // A capped build re-splits its leftover rows, so only an uncapped one
                        // leaves every partition a direct child of the root.
                        let uncapped_build = max_rows >= total_rows as u64;
                        for index_partitions in &partitions {
                            let root = index_partitions
                                .iter()
                                .find(|(p, _)| p.get_row().parent_partition_id().is_none())
                                .unwrap()
                                .0
                                .get_id();
                            let children = index_partitions
                                .iter()
                                .filter(|(p, _)| p.get_id() != root)
                                .collect::<Vec<_>>();
                            for (partition, chunks) in &children {
                                assert!(chunks.is_empty(), "chunks left: {:?}", chunks);
                                if uncapped_build {
                                    assert_eq!(
                                        partition.get_row().parent_partition_id(),
                                        &Some(root)
                                    );
                                }
                            }
                            if uncapped_build {
                                assert_eq!(children.len(), 4);
                            }
                            let parents = index_partitions
                                .iter()
                                .filter_map(|(p, _)| *p.get_row().parent_partition_id())
                                .collect::<std::collections::HashSet<_>>();
                            assert_eq!(
                                children
                                    .iter()
                                    .filter(|(p, _)| !parents.contains(&p.get_id()))
                                    .map(|(p, _)| p.get_row().main_table_row_count())
                                    .sum::<u64>(),
                                200
                            );
                        }
                        Ok::<(), CubeError>(())
                    })
                    .await;
            });
    }

    #[test]
    fn compaction_readiness_without_threshold() {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(4 * 1024 * 1024)
            .build()
            .unwrap()
            .block_on(async {
                Config::test("compaction_readiness_no_threshold")
                    .update_config(|mut config| {
                        config.partition_split_threshold = 10;
                        config.compaction_chunks_count_threshold = 100;
                        config.compaction_chunks_total_size_threshold = 100_000_000;
                        config
                    })
                    .start_test(async move |services| {
                        let service = services.sql_service;

                        let total_rows = 200;
                        let files_count = 20;
                        let rows_per_file = total_rows / files_count;

                        let paths = {
                            let dir = env::temp_dir();
                            let mut paths = Vec::new();
                            for f in 0..files_count {
                                let path = dir.clone().join(format!("no-threshold-{}.csv", f));
                                let mut file = File::create(path.clone()).unwrap();
                                file.write_all("id,value\n".as_bytes()).unwrap();
                                let start = f * rows_per_file;
                                for i in start..start + rows_per_file {
                                    file.write_all(format!("{},{}\n", i, i * 10).as_bytes())
                                        .unwrap();
                                }
                                paths.push(path);
                            }
                            paths
                        };

                        service
                            .exec_query("CREATE SCHEMA IF NOT EXISTS test")
                            .await?
                            .collect()
                            .await?;
                        service
                            .exec_query(&format!(
                                "CREATE TABLE test.no_threshold (`id` int, `value` int) \
                                 WITH (input_format = 'csv') LOCATION {}",
                                locations(&paths)
                            ))
                            .await?
                            .collect()
                            .await?;

                        let result = service
                            .exec_query("SELECT count(*) FROM test.no_threshold")
                            .await?
                            .collect()
                            .await?;
                        assert_eq!(
                            result.get_rows()[0],
                            Row::new(vec![TableValue::Int(total_rows as i64)])
                        );

                        let indexes = services
                            .meta_store
                            .get_table_indexes(
                                services
                                    .meta_store
                                    .get_table("test".to_string(), "no_threshold".to_string())
                                    .await?
                                    .get_id(),
                            )
                            .await?;
                        let partitions = services
                            .meta_store
                            .get_active_partitions_and_chunks_by_index_id_for_select(
                                indexes.iter().map(|i| i.get_id()).collect(),
                            )
                            .await?;
                        let max_chunks = partitions
                            .iter()
                            .flat_map(|index_partitions| index_partitions.iter())
                            .map(|(_partition, chunks)| {
                                chunks.iter().filter(|c| c.get_row().active()).count()
                            })
                            .max()
                            .unwrap_or(0);
                        assert!(
                            max_chunks > 1,
                            "Without threshold, table should be ready with uncompacted chunks, \
                             but max active chunks per partition was {}",
                            max_chunks,
                        );
                        Ok::<(), CubeError>(())
                    })
                    .await;
            });
    }

    #[tokio::test]
    async fn worker_sort_and_limit_cluster() -> Result<(), CubeError> {
        // The workers run the group-by-limit trim with `group_by_limit_per_partition` off, the
        // non-default "over merge" shape: one hash table per worker over the coalesced input.
        // Both shapes must return the same rows, and the default one is what the rest of the
        // suite runs.
        Config::test("worker_sort_limit_router")
            .update_config(|mut config| {
                config.select_workers = vec![
                    "127.0.0.1:24106".to_string(),
                    "127.0.0.1:24107".to_string(),
                ];
                config.metastore_bind_address = Some("127.0.0.1:25106".to_string());
                config.compaction_chunks_count_threshold = 0;
                config.group_by_limit_per_partition = false;
                config
            })
            .start_test(async move |services| {
                let service = services.sql_service;

                Config::test("worker_sort_limit_worker_1")
                    .update_config(|mut config| {
                        config.worker_bind_address = Some("127.0.0.1:24106".to_string());
                        config.server_name = "127.0.0.1:24106".to_string();
                        config.metastore_remote_address =
                            Some("127.0.0.1:25106".to_string());
                        config.store_provider = FileStoreProvider::Filesystem {
                            remote_dir: Some(
                                env::current_dir()
                                    .unwrap()
                                    .join("worker_sort_limit_router-upstream".to_string()),
                            ),
                        };
                        config.compaction_chunks_count_threshold = 0;
                        config.group_by_limit_per_partition = false;
                        config
                    })
                    .start_test_worker(async move |_| {
                        Config::test("worker_sort_limit_worker_2")
                            .update_config(|mut config| {
                                config.worker_bind_address =
                                    Some("127.0.0.1:24107".to_string());
                                config.server_name = "127.0.0.1:24107".to_string();
                                config.metastore_remote_address =
                                    Some("127.0.0.1:25106".to_string());
                                config.store_provider = FileStoreProvider::Filesystem {
                                    remote_dir: Some(
                                        env::current_dir().unwrap().join(
                                            "worker_sort_limit_router-upstream".to_string(),
                                        ),
                                    ),
                                };
                                config.compaction_chunks_count_threshold = 0;
                                config.group_by_limit_per_partition = false;
                                config
                            })
                            .start_test_worker(async move |_| {
                                service
                                    .exec_query("CREATE SCHEMA foo")
                                    .await?
                                    .collect()
                                    .await?;

                                service
                                    .exec_query(
                                        "CREATE TABLE foo.data (category text, region text, amount int) \
                                         INDEX idx1 (category, region)",
                                    )
                                    .await?
                                    .collect()
                                    .await?;

                                service
                                    .exec_query(
                                        "INSERT INTO foo.data (category, region, amount) VALUES \
                                         ('A', 'East', 10), ('A', 'West', 20), ('B', 'East', 30), ('B', 'West', 40), \
                                         ('C', 'East', 50), ('C', 'West', 60), ('D', 'East', 70), ('D', 'West', 80), \
                                         ('A', 'North', 15), ('B', 'North', 25), ('C', 'North', 35), ('D', 'North', 45), \
                                         ('A', 'South', 55), ('B', 'South', 65), ('C', 'South', 75), ('D', 'South', 85)",
                                    )
                                    .await?
                                    .collect()
                                    .await?;

                                // Test 1: ORDER BY group-by column (matches index prefix) with LIMIT
                                // Should use limit_and_reverse on the worker
                                {
                                    let result = service
                                        .exec_query(
                                            "EXPLAIN ANALYZE SELECT category, sum(amount) \
                                             FROM foo.data GROUP BY 1 ORDER BY 1 LIMIT 2",
                                        )
                                        .await?
                                        .collect()
                                        .await?;

                                    let worker_row = &result.get_rows()[1];
                                    let worker_plan = match &worker_row.values()[2] {
                                        TableValue::String(s) => s.clone(),
                                        _ => panic!("expected string"),
                                    };
                                    assert!(
                                        !worker_plan.contains("Sort"),
                                        "When ORDER BY matches index prefix, worker should use \
                                         limit scan instead of Sort. Plan: {}",
                                        worker_plan
                                    );
                                }

                                // Test 2: ORDER BY non-prefix group-by column with LIMIT
                                // Should push Sort(fetch=N) to the worker
                                {
                                    let result = service
                                        .exec_query(
                                            "EXPLAIN ANALYZE SELECT category, region, sum(amount) \
                                             FROM foo.data GROUP BY 1, 2 ORDER BY 2 LIMIT 3",
                                        )
                                        .await?
                                        .collect()
                                        .await?;

                                    let worker_row = &result.get_rows()[1];
                                    let worker_plan = match &worker_row.values()[2] {
                                        TableValue::String(s) => s.clone(),
                                        _ => panic!("expected string"),
                                    };
                                    assert!(
                                        worker_plan.contains("Sort, fetch: 3"),
                                        "Worker should have Sort with fetch=3. Plan: {}",
                                        worker_plan
                                    );
                                }

                                // Test 3: Verify correctness of ORDER BY 2 LIMIT 3
                                {
                                    let result = service
                                        .exec_query(
                                            "SELECT category, region, sum(amount) \
                                             FROM foo.data GROUP BY 1, 2 ORDER BY 2 LIMIT 3",
                                        )
                                        .await?
                                        .collect()
                                        .await?;

                                    assert_eq!(result.len(), 3);
                                    // ORDER BY region ASC: East comes first
                                    for row in result.get_rows() {
                                        match &row.values()[1] {
                                            TableValue::String(region) => {
                                                assert_eq!(region, "East");
                                            }
                                            _ => panic!("expected string"),
                                        }
                                    }
                                }

                                // Test 4: ORDER BY DESC + LIMIT on a non-prefix column, grouped by a
                                // non-prefix column (hash aggregate). The hash path bounds the worker
                                // output with the trimming aggregate, not a Sort.
                                {
                                    let result = service
                                        .exec_query(
                                            "EXPLAIN ANALYZE SELECT region, sum(amount) \
                                             FROM foo.data GROUP BY 1 ORDER BY 1 DESC LIMIT 2",
                                        )
                                        .await?
                                        .collect()
                                        .await?;

                                    let worker_row = &result.get_rows()[1];
                                    let worker_plan = match &worker_row.values()[2] {
                                        TableValue::String(s) => s.clone(),
                                        _ => panic!("expected string"),
                                    };
                                    // Pin that the trim is actually configured to bound (fetch k=2,
                                    // factor>0), not merely that the node is present -- a factor of 0
                                    // would leave it a passthrough and reintroduce the memory pressure
                                    // this path exists to avoid.
                                    assert!(
                                        worker_plan.contains("GroupByLimitAggregate, k: 2, factor: 2"),
                                        "Hash-aggregate worker should bound output with a configured \
                                         GroupByLimitAggregate (k=2, factor=2). Plan: {}",
                                        worker_plan
                                    );
                                }

                                // Test 5: Verify correctness of ORDER BY 1 DESC LIMIT 2
                                {
                                    let result = service
                                        .exec_query(
                                            "SELECT region, sum(amount) \
                                             FROM foo.data GROUP BY 1 ORDER BY 1 DESC LIMIT 2",
                                        )
                                        .await?
                                        .collect()
                                        .await?;

                                    assert_eq!(result.len(), 2);
                                    let regions: Vec<&str> = result
                                        .get_rows()
                                        .iter()
                                        .map(|r| match &r.values()[0] {
                                            TableValue::String(s) => s.as_str(),
                                            _ => panic!("expected string"),
                                        })
                                        .collect();
                                    assert_eq!(regions, vec!["West", "South"]);
                                }

                                Ok::<(), CubeError>(())
                            })
                            .await;
                        Ok::<(), CubeError>(())
                    })
                    .await;
                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }
    /// A grouped aggregate over an index whose sort key does not start with the filtered
    /// columns: every group column is pinned to a single value by the filter, which makes the
    /// aggregate sorted and hands it to the streaming implementation. Its output partitioning
    /// must follow the scan's, otherwise only the first partition is read and the rows living
    /// in the others are silently dropped.
    #[tokio::test]
    async fn single_value_equals_scans_every_partition() -> Result<(), CubeError> {
        Config::test("single_value_equals_scans_every_partition")
            .update_config(|mut c| {
                c.compaction_chunks_count_threshold = 0;
                c.partition_split_threshold = 400;
                c.max_partition_split_threshold = 400;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service.exec_query("CREATE SCHEMA pa").await?.collect().await?;
                // The time dimension leads the sort key, so the equality-filtered columns are
                // not an index prefix -- the shape of a partitioned rollup.
                service
                    .exec_query(
                        "CREATE TABLE pa.rollup (date_code timestamp, equipment_type text, \
                         month_code text, site_id text, hours int)",
                    )
                    .await?
                    .collect()
                    .await?;

                let mut rows = Vec::new();
                for month in 1..=12 {
                    for day in 1..=8 {
                        for equipment_type in &["QC", "RTG", "STS"] {
                            for site_id in &["ABC", "PSE", "XYZ"] {
                                rows.push(format!(
                                    "('2026-{:02}-{:02}T00:00:00.000', '{}', '2026{:02}', '{}', {})",
                                    month, day, equipment_type, month, site_id, 10
                                ));
                            }
                        }
                    }
                }
                for chunk in rows.chunks(300) {
                    service
                        .exec_query(&format!(
                            "INSERT INTO pa.rollup (date_code, equipment_type, month_code, \
                             site_id, hours) VALUES {}",
                            chunk.join(", ")
                        ))
                        .await?
                        .collect()
                        .await?;
                }
                // Rows reachable only through the first of several scanned partitions is what
                // the regression is about, so wait for the data to be split across partitions
                // and fail loudly rather than silently testing a single-partition scan.
                // Compaction settles in a few iterations; the bound is a ceiling, not a wait.
                let mut scanned_partitions = TableValue::Int(0);
                for _ in 0..1200 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let partitions = service
                        .exec_query(
                            "SELECT count(*) FROM system.partitions \
                             WHERE active = true AND main_table_row_count > 0",
                        )
                        .await?
                        .collect()
                        .await?;
                    scanned_partitions = partitions.get_rows()[0].values()[0].clone();
                    if scanned_partitions > TableValue::Int(1) {
                        break;
                    }
                }
                assert!(
                    scanned_partitions > TableValue::Int(1),
                    "the scan must span several partitions, got {:?}",
                    scanned_partitions
                );

                // The last month of the range, so the matching rows sit in the last partition
                // the scan visits and never in the first one -- reading only the first partition
                // has to show up as a missing row rather than by chance returning the right one.
                let query = "SELECT site_id, CAST(month_code AS INT) mc, sum(hours) v \
                             FROM pa.rollup \
                             WHERE (equipment_type = 'QC') \
                             AND (CAST(month_code AS INT) = '202612') \
                             AND (site_id = 'PSE') GROUP BY 1, 2";

                // Pinning every group column to a single value is what hands the aggregate to
                // the streaming implementation, and only that one carried a stale partition
                // count. Without this the test would keep passing on a plan that never exercises
                // the fix.
                let worker_plan = pp_phys_plan(service.plan_query(query).await?.worker.as_ref());
                assert!(
                    worker_plan.contains("InlinePartialAggregate"),
                    "expected a streaming partial aggregate, got:\n{}",
                    worker_plan
                );

                let single_value = service.exec_query(query).await?.collect().await?;
                assert_eq!(
                    single_value.get_rows(),
                    &vec![Row::new(vec![
                        TableValue::String("PSE".to_string()),
                        TableValue::Int(202612),
                        TableValue::Int(80)
                    ])]
                );

                Ok::<(), CubeError>(())
            })
            .await;
        Ok(())
    }
}

impl SqlServiceImpl {
    fn handle_workbench_queries(q: &str) -> Option<DataFrame> {
        if q == "SHOW SESSION VARIABLES LIKE 'lower_case_table_names'" {
            return Some(DataFrame::new(
                vec![
                    Column::new("Variable_name".to_string(), ColumnType::String, 0),
                    Column::new("Value".to_string(), ColumnType::String, 1),
                ],
                vec![Row::new(vec![
                    TableValue::String("lower_case_table_names".to_string()),
                    TableValue::String("2".to_string()),
                ])],
            ));
        }
        if q == "SHOW SESSION VARIABLES LIKE 'sql_mode'" {
            return Some(DataFrame::new(
                vec![
                    Column::new("Variable_name".to_string(), ColumnType::String, 0),
                    Column::new("Value".to_string(), ColumnType::String, 1),
                ],
                vec![Row::new(vec![
                    TableValue::String("sql_mode".to_string()),
                    TableValue::String("TRADITIONAL".to_string()),
                ])],
            ));
        }
        if q.to_lowercase() == "select current_user()" {
            return Some(DataFrame::new(
                vec![Column::new("user".to_string(), ColumnType::String, 0)],
                vec![Row::new(vec![TableValue::String("root".to_string())])],
            ));
        }
        if q.to_lowercase() == "select connection_id()" {
            // TODO
            return Some(DataFrame::new(
                vec![Column::new(
                    "connection_id".to_string(),
                    ColumnType::String,
                    0,
                )],
                vec![Row::new(vec![TableValue::String("1".to_string())])],
            ));
        }
        if q.to_lowercase() == "select connection_id() as connectionid" {
            // TODO
            return Some(DataFrame::new(
                vec![Column::new(
                    "connectionId".to_string(),
                    ColumnType::String,
                    0,
                )],
                vec![Row::new(vec![TableValue::String("1".to_string())])],
            ));
        }
        if q.to_lowercase() == "set character set utf8" {
            return Some(DataFrame::empty());
        }
        if q.to_lowercase() == "set names utf8" {
            return Some(DataFrame::empty());
        }
        if q.to_lowercase() == "show character set where charset = 'utf8mb4'" {
            return Some(DataFrame::empty());
        }
        None
    }
}
