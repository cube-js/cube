//! Reads Cube Store's own tables in queries that use Iceberg tables too. Each piece of a table is
//! read by the node that owns its partitions, because only that node has the rows of a streaming
//! table that are only in memory.

use crate::cluster::{Cluster, WorkerPlanningParams, ROWS_MOVED};
use crate::iceberg::distributed::Workers;
use crate::iceberg::new_table::ChunkWriter;
use crate::metastore::table::TablePath;
use crate::metastore::MetaStore;
use crate::queryplanner::metadata_cache::NoopParquetMetadataCache;
use crate::queryplanner::planning::{
    choose_index_for_scan, ClusterSendNode, PlanningMeta, Snapshot,
};
use crate::queryplanner::query_executor::CubeTable;
use crate::queryplanner::serialized_plan::{
    IndexSnapshot, PartitionSnapshot, PreSerializedPlan, RowFilter, RowRange, SerializedPlan,
};
use crate::queryplanner::StateTables;
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, MemorySchemaProvider, SchemaProvider, Session, TableProvider,
};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, internal_err, plan_err, project_schema, Statistics};
use datafusion::datasource::{provider_as_source, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    execute_stream, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_distributed::{DistributedLeafExec, NetworkBoundaryExt};
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use serde_derive::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::task::AbortOnDropHandle;
use url::Url;

/// Pieces that a scan opens together. Their files may have to be downloaded.
const OPENED_AT_ONCE: usize = 8;
const PARAMS: WorkerPlanningParams = WorkerPlanningParams {
    worker_partition_count: 1,
    flags: None,
    requires_all_rows: true,
};
/// Bytes of a value whose type doesn't tell its size.
const ASSUMED_WIDTH: usize = 32;

/// Finds and reads Cube Store's own tables, and writes new ones.
#[derive(Clone)]
pub struct CubeStoreTables {
    meta_store: Arc<dyn MetaStore>,
    cluster: Arc<dyn Cluster>,
    workers: Workers,
    writer: ChunkWriter,
}

impl Debug for CubeStoreTables {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CubeStoreTables")
    }
}

impl CubeStoreTables {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        cluster: Arc<dyn Cluster>,
        workers: Workers,
        writer: ChunkWriter,
    ) -> Self {
        Self {
            meta_store,
            cluster,
            workers,
            writer,
        }
    }

    pub fn cluster(&self) -> &Arc<dyn Cluster> {
        &self.cluster
    }

    pub fn writer(&self) -> &ChunkWriter {
        &self.writer
    }

    /// Names are compared as in queries on Cube Store's tables alone.
    async fn find(&self, schema: &str, table: &str) -> Result<Option<TablePath>> {
        let (schema, table) = (schema.to_lowercase(), table.to_lowercase());
        let tables = self.meta_store.get_tables_with_path(false).await?;
        let mut tables = tables.iter();
        let found = tables.find(|t| t.schema_lower_name == schema && t.table_lower_name == table);
        Ok(found.cloned())
    }
}

/// Names of one and two parts: inline tables and Cube Store's own tables.
pub struct LocalCatalog {
    inline_name: &'static str,
    inline: Arc<MemorySchemaProvider>,
    tables: CubeStoreTables,
    state: StateTables,
}

impl Debug for LocalCatalog {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "LocalCatalog")
    }
}

impl LocalCatalog {
    /// `inline_name` stands for the schema of names of one part.
    pub fn new(
        inline_name: &'static str,
        inline: Arc<MemorySchemaProvider>,
        tables: CubeStoreTables,
        state: StateTables,
    ) -> Self {
        Self {
            inline_name,
            inline,
            tables,
            state,
        }
    }
}

impl CatalogProvider for LocalCatalog {
    fn schema_names(&self) -> Vec<String> {
        // Those of Cube Store are not listed, because nothing asks for them.
        vec![self.inline_name.to_string()]
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if name == self.inline_name {
            return Some(self.inline.clone());
        }
        Some(Arc::new(CubeStoreSchema {
            name: name.to_string(),
            tables: self.tables.clone(),
            state: self.state.clone(),
        }))
    }
}

struct CubeStoreSchema {
    name: String,
    tables: CubeStoreTables,
    state: StateTables,
}

impl Debug for CubeStoreSchema {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CubeStoreSchema: {}", self.name)
    }
}

#[async_trait]
impl SchemaProvider for CubeStoreSchema {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(path) = self.tables.find(&self.name, name).await? {
            return Ok(Some(Arc::new(CubeStoreTable::new(
                path,
                self.tables.clone(),
            ))));
        }
        let state = self.state.table(&self.name, name);
        if state.is_some() {
            return Ok(state);
        }
        plan_err!("Table '{}.{}' is not found", self.name, name)
    }

    fn table_exist(&self, _name: &str) -> bool {
        // Only asked before a table is added, and none can be.
        false
    }
}

#[derive(Debug)]
struct CubeStoreTable {
    path: TablePath,
    schema: SchemaRef,
    tables: CubeStoreTables,
}

impl CubeStoreTable {
    fn new(path: TablePath, tables: CubeStoreTables) -> Self {
        let columns = path.table.get_row().get_columns().iter();
        let fields = columns.map(|c| c.clone().into()).collect::<Vec<Field>>();
        Self {
            path,
            schema: Arc::new(Schema::new(fields)),
            tables,
        }
    }

    /// The column that costs the least to read.
    fn narrowest_column(&self) -> usize {
        let fields = self.schema.fields().iter().enumerate();
        let narrowest = fields.min_by_key(|(_, field)| width(field));
        narrowest.map_or(0, |(i, _)| i)
    }
}

#[async_trait]
impl TableProvider for CubeStoreTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut columns = match projection {
            Some(columns) => columns.clone(),
            None => (0..self.schema.fields().len()).collect(),
        };
        if columns.is_empty() {
            columns.push(self.narrowest_column());
        }
        let filters = filters.iter().filter(|f| is_simple(f)).cloned();
        let filters = filters.collect::<Vec<_>>();
        let store = self.tables.meta_store.as_ref();
        let mut index =
            choose_index_for_scan(&self.path, columns.clone(), filters.clone(), &store).await?;
        let config = self.tables.cluster.config();
        let row_size = columns.iter().map(|c| width(self.schema.field(*c)));
        let row_size = row_size.sum::<usize>();
        let has_unique_key = self.path.table.get_row().unique_key_columns().is_some();
        let partitions = std::mem::take(&mut index.partitions);
        let partitions = partitions.into_iter().filter(|p| row_count(p) > 0);
        let cluster = &self.tables.cluster;
        let partitions = partitions.map(|p| (cluster.node_name_by_partition(p.partition()), p));
        let mut pieces = Vec::new();
        for (node, partitions) in divide(partitions, has_unique_key) {
            let rows = partitions.iter().map(row_count).sum::<u64>();
            let partition_count = partitions.len();
            let index = IndexSnapshot {
                partitions,
                ..index.clone()
            };
            pieces.push(Piece {
                node,
                partitions: partition_count,
                rows,
                size: rows.saturating_mul(row_size as u64),
                plan: plan_piece(index, &columns, &filters, config.max_query_plan_depth())?,
            });
        }
        let partitions = state.config().target_partitions().min(pieces.len());
        let scan = CubeStoreScan {
            table: self.path.table_name(),
            index: index.index.get_row().get_name().clone(),
            is_sorted: has_unique_key,
            limit,
            groups: assign_to_groups(pieces, partitions.max(1)),
        };
        let schema = project_schema(&self.schema, projection)?;
        let scan = CubeStoreScanExec::new(scan, schema, self.tables.clone());
        Ok(Arc::new(scan))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // The query applies them again, and by that it knows how many rows to expect.
        let supported = filters.iter().map(|filter| match is_simple(filter) {
            true => TableProviderFilterPushDown::Inexact,
            false => TableProviderFilterPushDown::Unsupported,
        });
        Ok(supported.collect())
    }
}

/// Whether every node can apply a filter, and to rows that other filters drop as well.
fn is_simple(filter: &Expr) -> bool {
    let mut is_simple = true;
    let visited = filter.apply(|expr| {
        is_simple = match expr {
            Expr::Column(_)
            | Expr::Literal(_, _)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::Between(_)
            | Expr::Like(_)
            | Expr::InList(_) => true,
            Expr::BinaryExpr(binary) => matches!(
                binary.op,
                Operator::And
                    | Operator::Or
                    | Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ),
            _ => false,
        };
        Ok(match is_simple {
            true => TreeNodeRecursion::Continue,
            false => TreeNodeRecursion::Stop,
        })
    });
    visited.is_ok() && is_simple
}

fn width(field: &Field) -> usize {
    field.data_type().primitive_width().unwrap_or(ASSUMED_WIDTH)
}

/// Rows that are stored. Tables with a unique key can have old versions among them.
fn row_count(snapshot: &PartitionSnapshot) -> u64 {
    let partition = snapshot.partition();
    // One that was divided is listed for its chunks. Others have the rows of its file now.
    let rows = match partition.get_row().get_full_name(partition.get_id()) {
        Some(_) => partition.get_row().main_table_row_count(),
        None => 0,
    };
    let chunks = snapshot.chunks().iter();
    rows + chunks.map(|c| c.get_row().get_row_count()).sum::<u64>()
}

/// Groups the partitions that one plan has to read. The versions of a row with a unique key can be in
/// several partitions of a node: after a split, chunks stay with the old partition for a while.
fn divide<T>(
    partitions: impl Iterator<Item = (String, T)>,
    has_unique_key: bool,
) -> Vec<(String, Vec<T>)> {
    if !has_unique_key {
        return partitions.map(|(node, p)| (node, vec![p])).collect();
    }
    let mut nodes = BTreeMap::<_, Vec<_>>::new();
    for (node, partition) in partitions {
        nodes.entry(node).or_default().push(partition);
    }
    nodes.into_iter().collect()
}

/// Plans to read the partitions of `index` in the way that Cube Store's own queries do.
fn plan_piece(
    index: IndexSnapshot,
    columns: &[usize],
    filters: &[Expr],
    max_plan_depth: usize,
) -> Result<SerializedPlan> {
    let partitions = index.partitions().iter().map(|p| {
        let mut all_rows = RowFilter::default();
        all_rows.append_or(RowRange::default());
        (p.partition().get_id(), all_rows)
    });
    // Workers find a partition in this list by binary search.
    let partitions = partitions.sorted_by_key(|(id, _)| *id).collect();
    let table = CubeTable::try_new(
        index.clone(),
        HashMap::new(),
        Vec::new(),
        NoopParquetMetadataCache::new(),
    )?;
    let mut plan = LogicalPlanBuilder::scan_with_filters(
        "t",
        provider_as_source(Arc::new(table)),
        Some(columns.to_vec()),
        filters.to_vec(),
    )?;
    if let Some(filter) = conjunction(filters.to_vec()) {
        plan = plan.filter(filter)?;
    }
    let snapshots = vec![vec![Snapshot::Index(index.clone())]];
    let plan = ClusterSendNode::new(1, Arc::new(plan.build()?), snapshots, None).into_plan();
    let meta = PlanningMeta {
        indices: vec![index],
        multi_part_subtree: HashMap::new(),
        pushable_chunk_filters: Vec::new(),
    };
    let plan = PreSerializedPlan::try_new(plan, meta, None, max_plan_depth)?
        .with_partition_id_to_execute(partitions, Vec::new())?
        .to_serialized_plan()?;
    Ok(plan)
}

/// Partitions of a table that are read together.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Piece {
    /// The one that has the files on its disk, and the rows that are only in memory.
    node: String,
    partitions: usize,
    plan: SerializedPlan,
    rows: u64,
    /// Bytes of the columns that are read.
    size: u64,
}

/// Gives each piece to the group with the least to read.
fn assign_to_groups(mut pieces: Vec<Piece>, count: usize) -> Vec<Vec<Piece>> {
    pieces.sort_by_key(|piece| Reverse(piece.size));
    let mut groups = vec![Vec::new(); count];
    let mut sizes = vec![0u64; count];
    for piece in pieces {
        let least = (0..count).min_by_key(|i| sizes[*i]).unwrap_or(0);
        sizes[least] += piece.size;
        groups[least].push(piece);
    }
    groups
}

/// What a scan reads, as it is sent to workers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CubeStoreScan {
    table: String,
    index: String,
    /// Whether the rows of a piece have to be read in the order of the index.
    is_sorted: bool,
    limit: Option<usize>,
    /// The pieces that each partition of the plan reads.
    groups: Vec<Vec<Piece>>,
}

impl CubeStoreScan {
    fn pieces(&self) -> impl Iterator<Item = &Piece> {
        self.groups.iter().flatten()
    }

    /// Bytes to read.
    pub fn size(&self) -> u64 {
        self.pieces().map(|piece| piece.size).sum()
    }

    pub fn rows(&self) -> u64 {
        self.pieces().map(|piece| piece.rows).sum()
    }

    /// How many workers can take part. Others would only pass the rows on.
    pub fn max_workers(&self) -> usize {
        let nodes = self.pieces().map(|piece| &piece.node);
        nodes.collect::<HashSet<_>>().len()
    }

    /// Divides the scan between tasks that run on `workers`. Each part has as many partitions as
    /// the whole.
    fn for_workers(&self, workers: &[Url]) -> Vec<Self> {
        let pieces = self.pieces().cloned().map(|piece| {
            let node = worker_url(&piece.node).ok();
            let places = (0..workers.len()).filter(|i| Some(&workers[*i]) == node.as_ref());
            (piece, places.collect::<Vec<_>>())
        });
        let mut pieces = pieces.collect::<Vec<_>>();
        // Those that no worker has fill up what is left.
        pieces.sort_by_key(|(piece, places)| (places.is_empty(), Reverse(piece.size)));
        let mut parts = vec![Vec::new(); workers.len()];
        let mut sizes = vec![0u64; workers.len()];
        for (piece, mut places) in pieces {
            if places.is_empty() {
                places = (0..workers.len()).collect();
            }
            let Some(worker) = places.into_iter().min_by_key(|i| sizes[*i]) else {
                break;
            };
            sizes[worker] += piece.size;
            parts[worker].push(piece);
        }
        let parts = parts.into_iter().map(|pieces| Self {
            table: self.table.clone(),
            index: self.index.clone(),
            is_sorted: self.is_sorted,
            limit: self.limit,
            groups: assign_to_groups(pieces, self.groups.len()),
        });
        parts.collect()
    }
}

/// The address at which Iceberg queries reach a node.
pub fn worker_url(node: &str) -> std::result::Result<Url, url::ParseError> {
    Url::parse(&format!("http://{}", node))
}

/// Whether a query can succeed if it's planned again.
pub fn is_moved(error: &DataFusionError) -> bool {
    // Workers send the text only.
    error.to_string().contains(ROWS_MOVED)
}

/// Opens the tables that this node reads for a plan. A join can read them long after the query was
/// planned, and by then compaction may have replaced their files and chunks.
pub fn open_tables(plan: &dyn ExecutionPlan) {
    if let Some(scan) = plan.downcast_ref::<CubeStoreScanExec>() {
        scan.opening();
    }
    // Other nodes run what is below.
    if !plan.is_network_boundary() {
        plan.children().iter().for_each(|p| open_tables(p.as_ref()));
    }
}

pub fn reads_tables(plan: &dyn ExecutionPlan) -> bool {
    if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
        return reads_tables(leaf.original().as_ref());
    }
    let is_scan = plan.is::<CubeStoreScanExec>();
    is_scan || plan.children().iter().any(|p| reads_tables(p.as_ref()))
}

type Opening = AbortOnDropHandle<Result<Opened>>;

enum Opened {
    /// Holds the rows that were in memory, and its files are on the disk of this node.
    Here(Arc<dyn ExecutionPlan>),
    There(SendableRecordBatchStream),
    /// Another node would hold all rows until they are read, so it starts when they are.
    Later(Piece),
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The pieces of each partition, until they are read.
struct OpeningPieces(Vec<Mutex<Option<Vec<Opening>>>>);

impl Debug for OpeningPieces {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpeningPieces")
    }
}

#[derive(Debug)]
pub struct CubeStoreScanExec {
    scan: CubeStoreScan,
    tables: CubeStoreTables,
    opening: Arc<OnceLock<OpeningPieces>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl CubeStoreScanExec {
    pub fn new(scan: CubeStoreScan, schema: SchemaRef, tables: CubeStoreTables) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(scan.groups.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            scan,
            tables,
            opening: Default::default(),
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn scan(&self) -> &CubeStoreScan {
        &self.scan
    }

    /// One plan for each of the tasks that run on `workers`.
    pub fn for_workers(&self, workers: &[Url]) -> Vec<Arc<dyn ExecutionPlan>> {
        let scans = self.scan.for_workers(workers).into_iter();
        scans.map(|scan| self.with_scan(scan)).collect()
    }

    fn opening(&self) -> &OpeningPieces {
        self.opening.get_or_init(|| {
            let slots = Arc::new(Semaphore::new(OPENED_AT_ONCE));
            let groups = self.scan.groups.iter().map(|pieces| {
                let pieces = pieces.iter().cloned().map(|piece| {
                    let (slots, tables) = (slots.clone(), self.tables.clone());
                    let is_sorted = self.scan.is_sorted;
                    AbortOnDropHandle::new(tokio::spawn(async move {
                        let _slot = slots.acquire().await;
                        open_piece(&tables, piece, is_sorted).await
                    }))
                });
                Mutex::new(Some(pieces.collect()))
            });
            OpeningPieces(groups.collect())
        })
    }

    fn with_scan(&self, scan: CubeStoreScan) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self::new(scan, self.schema(), self.tables.clone()))
    }
}

impl DisplayAs for CubeStoreScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "CubeStoreScanExec: table={}, index={}, partitions={}",
            self.scan.table,
            self.scan.index,
            self.scan
                .pieces()
                .map(|piece| piece.partitions)
                .sum::<usize>()
        )?;
        match self.scan.limit {
            Some(limit) => write!(f, ", fetch={}", limit),
            None => Ok(()),
        }
    }
}

impl ExecutionPlan for CubeStoreScanExec {
    fn name(&self) -> &str {
        "CubeStoreScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("CubeStoreScanExec has no children");
        }
        Ok(self)
    }

    /// Recursive queries read their tables again in each step.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self.with_scan(self.scan.clone()))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(pieces) = self.opening().0.get(partition) else {
            return internal_err!("Invalid partition {} of a Cube Store table", partition);
        };
        let Some(pieces) = lock(pieces).take() else {
            return internal_err!(
                "Partition {} of a Cube Store table was read twice",
                partition
            );
        };
        let schema = self.schema();
        let tables = self.tables.clone();
        let output = schema.clone();
        let batches = futures::stream::iter(pieces)
            .then(move |piece| read_piece(tables.clone(), piece, context.clone()))
            .try_flatten()
            .map(move |batch| with_schema(batch.map_err(missing_file)?, &output));
        let batches = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
        Ok(Box::pin(LimitStream::new(
            batches,
            0,
            self.scan.limit,
            BaselineMetrics::new(&self.metrics, partition),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let groups = match partition {
            None => self.scan.groups.as_slice(),
            Some(i) => match self.scan.groups.get(i) {
                Some(group) => std::slice::from_ref(group),
                None => return internal_err!("Invalid partition {} of a Cube Store table", i),
            },
        };
        let sum = |value: fn(&Piece) -> u64| {
            let sum = groups.iter().flatten().map(value).sum::<u64>();
            match usize::try_from(sum) {
                Ok(0) => Precision::Exact(0),
                Ok(sum) => Precision::Inexact(sum),
                Err(_) => Precision::Absent,
            }
        };
        let mut statistics = Statistics::new_unknown(&self.schema());
        statistics.num_rows = sum(|piece| piece.rows);
        statistics.total_byte_size = sum(|piece| piece.size);
        // Each partition has the limit for itself.
        let fetch = self.scan.limit.map(|l| l.saturating_mul(groups.len()));
        Ok(Arc::new(statistics.with_fetch(fetch, 0, 1)?))
    }

    fn fetch(&self) -> Option<usize> {
        self.scan.limit
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let scan = CubeStoreScan {
            limit,
            ..self.scan.clone()
        };
        let scan = Self::new(scan, self.schema(), self.tables.clone());
        Some(Arc::new(Self {
            opening: self.opening.clone(),
            ..scan
        }))
    }
}

async fn open_piece(tables: &CubeStoreTables, piece: Piece, is_sorted: bool) -> Result<Opened> {
    let plan = piece.plan.clone();
    let local = tables.cluster.plan_local_select(&piece.node, plan, PARAMS);
    if let Some(plan) = local.await? {
        return Ok(Opened::Here(match is_sorted {
            true => plan,
            false => unsorted(plan)?,
        }));
    }
    // Compaction frees the memory of the rows it wrote to files soon.
    if piece.plan.in_memory_chunks_to_load().is_empty() {
        return Ok(Opened::Later(piece));
    }
    Ok(Opened::There(read_there(tables, piece).await?))
}

async fn read_piece(
    tables: CubeStoreTables,
    piece: Opening,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let opened = piece.await;
    match opened.map_err(|e| DataFusionError::External(Box::new(e)))?? {
        Opened::Here(plan) => execute_stream(plan, context),
        Opened::There(rows) => Ok(rows),
        Opened::Later(piece) => read_there(&tables, piece).await,
    }
}

async fn read_there(tables: &CubeStoreTables, piece: Piece) -> Result<SendableRecordBatchStream> {
    let cluster = &tables.cluster;
    let Piece { node, plan, .. } = piece;
    // Older ones would leave out rows that were moved, without an error.
    tables.workers.require_same_version(&node).await?;
    let limit = Duration::from_secs(cluster.config().query_timeout());
    let started = cluster.run_select_stream(&node, plan, PARAMS);
    let batches = in_time(limit, &node, started).await??;
    let schema = batches.schema();
    let batches =
        futures::stream::try_unfold((batches, node), move |(mut batches, node)| async move {
            let batch = in_time(limit, &node, batches.next()).await?.transpose()?;
            Ok(batch.map(|batch| (batch, (batches, node))))
        });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
}

/// The node may be gone without closing the connection.
async fn in_time<T>(limit: Duration, node: &str, answer: impl Future<Output = T>) -> Result<T> {
    match tokio::time::timeout(limit, answer).await {
        Ok(answer) => Ok(answer),
        Err(_) => exec_err!(
            "No answer in time from node {} with a Cube Store table",
            node
        ),
    }
}

/// A file that was there when the piece was opened can be deleted before it's read.
fn missing_file(error: DataFusionError) -> DataFusionError {
    let is_missing = match error.find_root() {
        DataFusionError::ObjectStore(e) => {
            matches!(e.as_ref(), object_store::Error::NotFound { .. })
        }
        // Has the error of the store as text.
        DataFusionError::ParquetError(e) => e.to_string().contains(" not found: "),
        DataFusionError::IoError(e) => e.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    };
    match is_missing {
        true => error.context(ROWS_MOVED),
        false => error,
    }
}

/// Reads files at the same time instead of merging their rows by the order of the index.
fn unsorted(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = plan.transform_down(|plan| {
        let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() else {
            return Ok(Transformed::no(plan));
        };
        let input = CoalescePartitionsExec::new(merge.input().clone());
        Ok(Transformed::yes(Arc::new(input) as Arc<dyn ExecutionPlan>))
    })?;
    Ok(plan.data)
}

/// A query that only counts rows gets no columns.
fn with_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = match schema.fields().is_empty() {
        true => Vec::new(),
        false => batch.columns().to_vec(),
    };
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, CubeServices};
    use crate::iceberg::distributed::TcpWorkerConnector;
    use crate::metastore::chunks::chunk_file_name;
    use crate::metastore::{deactivate_table_on_corrupt_data, Partition};
    use crate::remotefs::RemoteFs;
    use crate::store::ChunkDataStore;
    use crate::CubeError;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::{cast, col, lit};
    use datafusion::physical_plan::collect;
    use datafusion::prelude::random;

    fn piece(node: &str, size: u64) -> Piece {
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let meta = PlanningMeta {
            indices: Vec::new(),
            multi_part_subtree: HashMap::new(),
            pushable_chunk_filters: Vec::new(),
        };
        let plan = PreSerializedPlan::try_new(plan, meta, None, 100).unwrap();
        Piece {
            node: node.to_string(),
            partitions: 1,
            plan: plan.to_serialized_plan().unwrap(),
            rows: size / 8,
            size,
        }
    }

    fn sizes(scan: &CubeStoreScan) -> Vec<Vec<u64>> {
        let groups = scan.groups.iter();
        let sizes = groups.map(|group| group.iter().map(|piece| piece.size).collect());
        sizes.collect()
    }

    #[test]
    fn nodes_read_their_own_partitions() {
        let pieces = [
            ("a:1", 10),
            ("a:1", 30),
            ("b:1", 5),
            ("c:1", 40),
            ("a:1", 20),
        ];
        let pieces = pieces.map(|(node, size)| piece(node, size)).to_vec();
        let scan = CubeStoreScan {
            table: "s.t".to_string(),
            index: "default".to_string(),
            is_sorted: false,
            limit: None,
            groups: assign_to_groups(pieces, 2),
        };
        assert_eq!(sizes(&scan), [vec![40, 10, 5], vec![30, 20]]);
        assert_eq!((scan.size(), scan.max_workers()), (105, 3));

        let workers = ["a:1", "b:1"].map(|node| worker_url(node).unwrap());
        let parts = scan.for_workers(&workers);
        // No task runs on the node of the largest one.
        let expected = [vec![vec![30], vec![20, 10]], vec![vec![40], vec![5]]];
        assert_eq!(parts.iter().map(sizes).collect::<Vec<_>>(), expected);
        // Two tasks of the same worker.
        let parts = scan.for_workers(&[workers[0].clone(), workers[0].clone()]);
        let total = |part: &CubeStoreScan| part.size();
        assert_eq!(parts.iter().map(total).collect::<Vec<_>>(), [70, 35]);
    }

    #[test]
    fn only_filters_that_never_fail_are_sent() {
        let text = || cast(col("a"), datafusion::arrow::datatypes::DataType::Int64);
        for (filter, expected) in [
            (col("a").eq(lit(1)).or(col("b").is_null()), true),
            (col("a").in_list(vec![lit(1), lit(2)], true), true),
            (col("a").like(lit("x%")), true),
            (text().gt(lit(1)), false),
            ((lit(1) / col("a")).gt(lit(1)), false),
            (random().gt(lit(0.5)), false),
        ] {
            assert_eq!(is_simple(&filter), expected, "{}", filter);
        }
    }

    async fn scan(tables: &CubeStoreTables, name: &str) -> Arc<CubeStoreScanExec> {
        let path = tables.find("s", name).await.unwrap().unwrap();
        let table = CubeStoreTable::new(path, tables.clone());
        let state = SessionStateBuilder::new().with_default_features().build();
        let plan = table.scan(&state, None, &[], None).await.unwrap();
        let scan = plan.downcast_ref::<CubeStoreScanExec>().unwrap();
        Arc::new(CubeStoreScanExec::new(
            scan.scan().clone(),
            scan.schema(),
            tables.clone(),
        ))
    }

    async fn is_opened(scan: &CubeStoreScanExec) {
        open_tables(scan);
        for pieces in &scan.opening().0 {
            while !lock(pieces).iter().flatten().all(|p| p.is_finished()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    async fn read(scan: Arc<CubeStoreScanExec>) -> Result<usize> {
        let batches = collect(scan, Default::default()).await?;
        Ok(batches.iter().map(|b| b.num_rows()).sum())
    }

    #[tokio::test]
    async fn rows_that_compaction_moves_are_not_missed() {
        // The test does what the jobs would.
        let config = Config::test("iceberg_moved_cube_store_rows").update_config(|mut c| {
            c.job_runners_count = 0;
            c.long_term_job_runners_count = 0;
            c
        });
        let config_obj = config.config_obj();
        let test = |services: CubeServices| async move {
            for sql in [
                "CREATE SCHEMA s",
                "CREATE TABLE s.memory (id int) UNIQUE KEY (id)",
                "INSERT INTO s.memory (id, __seq) VALUES (1, 1), (2, 2)",
                "CREATE TABLE s.files (id int)",
                "INSERT INTO s.files (id) VALUES (1), (2), (3)",
            ] {
                services.sql_service.exec_query(sql).await?;
            }
            let store = services.meta_store.clone();
            let writer = ChunkWriter::new(
                services.injector.get_service_typed().await,
                services.injector.get_service_typed().await,
                config_obj.as_ref(),
            );
            let tables = CubeStoreTables::new(
                store.clone(),
                services.cluster.clone(),
                Workers::new(&[], TcpWorkerConnector::new(), 1 << 30, 4),
                writer,
            );
            let chunk_of = async |name: &str| {
                let table = store.get_table("s".to_string(), name.to_string()).await;
                let index = store.get_default_index(table.unwrap().get_id()).await;
                let index = index.unwrap().get_id();
                let partitions = store.get_active_partitions_by_index_id(index).await;
                let partition = partitions.unwrap()[0].get_id();
                let chunks = store.get_chunks_by_partition(partition, false).await;
                chunks.unwrap().remove(0)
            };

            let (opened, late) = (scan(&tables, "memory").await, scan(&tables, "memory").await);
            let task: Arc<dyn ExecutionPlan> = opened.clone();
            let divided = DistributedLeafExec::try_new(task.clone(), [task])?;
            assert!(reads_tables(&divided));
            is_opened(&opened).await;
            let chunk = chunk_of("memory").await;
            assert!(chunk.get_row().in_memory());
            let chunks = services.injector.get_service_typed::<dyn ChunkDataStore>();
            let chunk_name = chunk_file_name(chunk.get_id(), chunk.get_row().suffix());
            chunks.await.free_memory_chunk(chunk_name).await?;
            assert_eq!(read(opened).await?, 2);
            let error = read(late).await.unwrap_err();
            assert!(is_moved(&error), "{}", error);

            let (opened, late) = (scan(&tables, "files").await, scan(&tables, "files").await);
            is_opened(&opened).await;
            let chunk = chunk_of("files").await;
            assert!(!chunk.get_row().in_memory());
            store.deactivate_chunk(chunk.get_id()).await?;
            let file = chunk_file_name(chunk.get_id(), chunk.get_row().suffix());
            let files = services.injector.get_service_typed::<dyn RemoteFs>().await;
            files.delete_file(file).await?;
            for scan in [opened, late] {
                let error = read(scan).await.unwrap_err();
                assert!(is_moved(&error), "{}", error);
            }
            // It would be wrong to take a table for corrupt because of a file that was replaced.
            let table = store.get_table("s".to_string(), "files".to_string());
            assert!(table.await?.get_row().is_ready());

            let index = store
                .get_partition(chunk.get_row().get_partition_id())
                .await?;
            let index = index.get_row().get_index_id();
            let replaced = store
                .get_active_partitions_by_index_id(index)
                .await?
                .remove(0);
            let child = Partition::new_child(&replaced, None);
            let child = store.create_partition(child).await?;
            store
                .swap_active_partitions(
                    vec![(replaced.clone(), Vec::new())],
                    vec![(child.clone(), 1)],
                    vec![(0, (None, None), (None, None))],
                )
                .await?;
            let child = store.get_partition(child.get_id()).await?;
            for (partition, ready) in [(replaced, true), (child, false)] {
                let missing = Err::<(), _>(CubeError::file_not_found("gone".to_string()));
                deactivate_table_on_corrupt_data(store.clone(), &missing, &partition, None).await;
                let table = store.get_table("s".to_string(), "files".to_string());
                assert_eq!(table.await?.get_row().is_ready(), ready);
            }
            Ok(())
        };
        config.start_test(test).await;
    }
}
