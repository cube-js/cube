use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::files::BatchStream;
use crate::iceberg::join_filters::keys::{FileColumn, FilePart, NeededKeys};
use crate::iceberg::join_filters::rows::{RowDropper, RowFilters};
use crate::iceberg::scan::IcebergScan;
use crate::iceberg::splits::{and_predicate, is_partition_value, retyped_columns};
use crate::iceberg::statistics::{ColumnBounds, StatisticsCache};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::source::DataSource;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::snapshot_generation;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::DistributedLeafExec;
use futures::future::join_all;
use futures::StreamExt;
use iceberg::scan::FileScanTask;
use iceberg::spec::SnapshotRef;
use iceberg::table::Table;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

/// How long scans wait for the filters of joins, for the session.
pub struct JoinFilterWait(pub Duration);

/// What is known about the columns of files, by path and the id of the column.
pub type FileBounds = HashMap<String, HashMap<i32, ColumnBounds>>;

/// Filters that joins above a scan set while the query runs.
#[derive(Clone, Default)]
pub struct ScanFilters {
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    wait: Duration,
    /// The table and what the scan reads of it, known where the query is planned.
    table: Option<(Table, SnapshotRef)>,
    /// Ids of columns whose type changed.
    retyped: Arc<BTreeSet<i32>>,
    /// Of the columns that the filters use. Loaded once those are known.
    bounds: Arc<OnceLock<FileBounds>>,
}

impl Debug for ScanFilters {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.exprs.fmt(f)
    }
}

impl ScanFilters {
    /// None yet.
    pub fn of_table(table: Table, snapshot: Option<SnapshotRef>, wait: Duration) -> Self {
        Self {
            wait,
            retyped: Arc::new(retyped_columns(table.metadata())),
            table: snapshot.map(|snapshot| (table, snapshot)),
            ..Default::default()
        }
    }

    /// Those of a scan that another node planned.
    pub fn received(
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        wait: Duration,
        retyped: BTreeSet<i32>,
        bounds: FileBounds,
    ) -> Self {
        Self {
            exprs,
            wait,
            retyped: Arc::new(retyped),
            table: None,
            bounds: Arc::new(OnceLock::from(bounds)),
        }
    }

    pub fn add(&mut self, exprs: Vec<Arc<dyn PhysicalExpr>>) {
        self.exprs.extend(exprs);
    }

    /// Leaves out others.
    pub fn retain(&mut self, is_kept: impl FnMut(&Arc<dyn PhysicalExpr>) -> bool) {
        self.exprs.retain(is_kept);
    }

    pub fn exprs(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.exprs
    }

    pub fn wait(&self) -> Duration {
        self.wait
    }

    pub fn retyped(&self) -> &BTreeSet<i32> {
        &self.retyped
    }

    /// Bounds of these files.
    pub fn bounds_of<'a>(&self, files: impl Iterator<Item = &'a FileScanTask>) -> FileBounds {
        let Some(bounds) = self.bounds.get() else {
            return FileBounds::new();
        };
        let paths = files.map(|file| file.data_file_path());
        let known = paths.filter_map(|path| bounds.get_key_value(path));
        known.map(|(path, b)| (path.clone(), b.clone())).collect()
    }

    /// Indexes of the columns that they use.
    pub fn columns(&self) -> Result<BTreeSet<usize>> {
        let mut columns = BTreeSet::new();
        for expr in &self.exprs {
            expr.apply(|expr| {
                columns.extend(expr.downcast_ref::<Column>().map(Column::index));
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(columns)
    }
}

/// Loads what is known of the files of the scans in a plan that have filters.
pub async fn load_bounds(plan: &Arc<dyn ExecutionPlan>, cache: &StatisticsCache) -> Result<()> {
    let mut scans = Vec::new();
    plan.apply(|plan| {
        let leaf = plan.downcast_ref::<DistributedLeafExec>();
        let scan = leaf.map_or(plan, |leaf| leaf.original());
        let scan = iceberg_scan(scan.as_ref());
        scans.extend(scan.filter(|(scan, _)| !scan.filters().exprs.is_empty()));
        Ok(TreeNodeRecursion::Continue)
    })?;
    let loads = scans.into_iter().map(|(scan, splits)| async move {
        let files = splits.groups().iter().flatten();
        let versions = files.clone().map(|file| file.data_sequence_number());
        let versions = versions.collect::<Option<BTreeSet<_>>>();
        let file = files.clone().next();
        let files = files.map(|file| file.data_file_path());
        let files = files.collect::<HashSet<_>>();
        // A single file is opened to find its rows, whatever is known about it.
        let filters = scan.filters();
        let table = filters.table.as_ref().filter(|_| files.len() > 1);
        let Some(((table, snapshot), file)) = table.zip(file) else {
            return Ok(());
        };
        let schema = scan.schema();
        let columns = filters.columns()?.into_iter();
        let ids = columns.filter_map(|column| {
            let field = schema.fields().get(column)?;
            file.schema().field_id_by_name(field.name())
        });
        let ids = ids.collect::<Vec<_>>();
        let mut bounds = FileBounds::new();
        let source = splits.source().map(Arc::from);
        let known = cache.bounds(table, snapshot, source, &ids, versions.as_ref());
        let known = known.await;
        for (id, manifests) in known {
            let all = manifests.iter().flat_map(|files| files.iter());
            for (path, column) in all.filter(|(path, _)| files.contains(path.as_str())) {
                let file = bounds.entry(path.clone()).or_default();
                file.insert(id, column.clone());
            }
        }
        // Another scan of the plan can share them.
        let _ = filters.bounds.set(bounds);
        Ok(())
    });
    let results: Vec<Result<()>> = join_all(loads).await;
    results.into_iter().collect()
}

/// Filters as they are now.
struct CurrentFilters {
    keys: NeededKeys,
    rows: Arc<RowFilters>,
}

/// The filters of a scan while it runs, shared by its partitions.
pub struct RunningFilters {
    filters: ScanFilters,
    schema: SchemaRef,
    /// When the scan stops waiting. Set once it would start to read.
    deadline: OnceLock<Instant>,
    current: Mutex<Option<(u64, Arc<CurrentFilters>)>>,
    metrics: ExecutionPlanMetricsSet,
    skipped_splits: Count,
}

impl RunningFilters {
    /// `None` if there are no filters.
    pub fn of(scan: &IcebergScan) -> Option<Arc<Self>> {
        let metrics = scan.metrics();
        let filters = scan.filters().clone();
        (!filters.exprs.is_empty()).then(|| {
            Arc::new(Self {
                filters,
                schema: scan.schema().clone(),
                deadline: OnceLock::new(),
                current: Mutex::new(None),
                skipped_splits: MetricBuilder::new(&metrics).global_counter("skipped_splits"),
                metrics,
            })
        })
    }

    /// Drops rows of a partition.
    pub fn filter(
        self: Arc<Self>,
        partition: usize,
        rows: BatchStream,
        batch_size: usize,
    ) -> BatchStream {
        let rows = FilteredRows {
            rows,
            dropper: RowDropper::default(),
            coalescer: BatchCoalescer::new(self.schema.clone(), batch_size),
            is_done: false,
            filtered_rows: MetricBuilder::new(&self.metrics).counter("filtered_rows", partition),
            filters: self,
        };
        let rows = futures::stream::try_unfold(rows, |mut rows| async {
            Ok(rows.next().await?.map(|batch| (batch, rows)))
        });
        rows.boxed()
    }

    /// Waits until all filters are complete, but not long: the join may still need a while, or the
    /// node that makes the filter may never send it.
    async fn wait(&self) {
        let filters = self.filters.exprs.iter();
        let filters = filters.filter_map(|f| f.downcast_ref::<DynamicFilterPhysicalExpr>());
        let complete = join_all(filters.map(|filter| filter.wait_complete()));
        let deadline = *self
            .deadline
            .get_or_init(|| Instant::now() + self.filters.wait);
        let _ = tokio::time::timeout_at(deadline, complete).await;
    }

    fn current(&self) -> Result<Arc<CurrentFilters>> {
        let filters = self.filters.exprs.iter();
        // Before reading them, so that a change in between is seen the next time.
        let generation = filters.map(snapshot_generation).sum();
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, filters)) = current.as_ref().filter(|(g, _)| *g == generation) {
            return Ok(filters.clone());
        }
        let filters = self.filters.exprs.iter().map(|filter| {
            match filter.downcast_ref::<DynamicFilterPhysicalExpr>() {
                Some(filter) => filter.current(),
                None => Ok(filter.clone()),
            }
        });
        let filters = filters.collect::<Result<Vec<_>>>()?;
        let new = Arc::new(CurrentFilters {
            keys: NeededKeys::of_all(&filters, &self.schema),
            rows: Arc::new(RowFilters::of(&filters)),
        });
        *current = Some((generation, new.clone()));
        Ok(new)
    }

    /// The part of a split that has to be read. `None` if it's nothing.
    pub async fn narrow(&self, split: FileScanTask) -> Result<Option<FileScanTask>> {
        self.wait().await;
        let filters = self.current()?;
        if filters.keys.tells_nothing() {
            return Ok(Some(split));
        }
        let schema = &self.schema;
        let bounds = self.filters.bounds.get();
        let bounds = bounds.and_then(|bounds| bounds.get(split.data_file_path()));
        let part = filters.keys.in_file(|index| {
            let field = schema.field(index);
            let column = split.schema().field_by_name(field.name());
            FileColumn {
                name: field.name(),
                data_type: field.data_type(),
                bounds: column.and_then(|column| bounds?.get(&column.id)),
                is_comparable: column.is_some_and(|column| {
                    !self.filters.retyped.contains(&column.id)
                        && column.initial_default.is_none()
                        && split.partition_spec().is_some()
                        && !is_partition_value(split.partition_spec(), column.id)
                }),
            }
        });
        match part {
            FilePart::Skip => {
                self.skipped_splits.add(1);
                Ok(None)
            }
            FilePart::Read(None) => Ok(Some(split)),
            FilePart::Read(Some(predicate)) => and_predicate(&split, predicate).map(Some),
        }
    }
}

/// Rows of a scan that pass its filters.
struct FilteredRows {
    rows: BatchStream,
    filters: Arc<RunningFilters>,
    dropper: RowDropper,
    /// Makes whole batches of the rows that are left of others.
    coalescer: BatchCoalescer,
    is_done: bool,
    filtered_rows: Count,
}

impl FilteredRows {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.coalescer.next_completed_batch() {
                return Ok(Some(batch));
            }
            if self.is_done {
                return Ok(None);
            }
            // All rows of many batches can be dropped.
            tokio::task::coop::consume_budget().await;
            let Some(batch) = self.rows.next().await.transpose()? else {
                self.is_done = true;
                self.coalescer.finish_buffered_batch()?;
                continue;
            };
            let filters = self.filters.current()?;
            match self.dropper.drop_rows(&filters.rows, &batch)? {
                None if self.coalescer.is_empty() => return Ok(Some(batch)),
                None => self.coalescer.push_batch(batch)?,
                Some(left) => {
                    self.filtered_rows.add(batch.num_rows() - left.num_rows());
                    self.coalescer.push_batch(left)?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_expr::expressions::{col, in_list, lit};
    use iceberg::spec::{
        DataFileFormat, Datum, Literal, NestedField, PartitionSpec, PrimitiveType, Type,
    };

    fn split(path: &str) -> FileScanTask {
        let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
        split_with(path, id)
    }

    fn split_with(path: &str, id: NestedField) -> FileScanTask {
        let schema = iceberg::spec::Schema::builder().with_fields([Arc::new(id)]);
        FileScanTask::builder()
            .with_file_size_in_bytes(1)
            .with_start(0)
            .with_length(1)
            .with_data_file_path(path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(schema.build().unwrap()))
            .with_project_field_ids(vec![1])
            .with_partition_spec(Some(Arc::new(PartitionSpec::unpartition_spec())))
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    fn batch(ids: Vec<i64>) -> RecordBatch {
        let ids = Arc::new(Int64Array::from(ids)) as ArrayRef;
        RecordBatch::try_from_iter_with_nullable([("id", ids, true)]).unwrap()
    }

    #[tokio::test]
    async fn filters_can_come_while_a_scan_runs() {
        let schema: SchemaRef = batch(vec![]).schema();
        let id = |schema: &Schema| col("id", schema).unwrap();
        let filter = DynamicFilterPhysicalExpr::new(vec![id(&schema)], lit(true));
        let filter = Arc::new(filter);
        let bounds = |min, max| {
            let bounds = ColumnBounds::between(Datum::long(min), Datum::long(max), false);
            HashMap::from([(1, bounds)])
        };
        let bounds = [("low", bounds(0, 9)), ("high", bounds(10, 19))];
        let bounds = bounds.map(|(path, bounds)| (path.to_string(), bounds));
        let metrics = ExecutionPlanMetricsSet::new();
        let running = Arc::new(RunningFilters {
            filters: ScanFilters::received(
                vec![filter.clone()],
                Duration::from_millis(1),
                BTreeSet::new(),
                HashMap::from(bounds),
            ),
            schema: schema.clone(),
            deadline: OnceLock::new(),
            current: Mutex::new(None),
            skipped_splits: MetricBuilder::new(&metrics).global_counter("skipped_splits"),
            metrics,
        });
        let batches = (0..3).map(|_| Ok(batch((0..20).collect())));
        let rows = futures::stream::iter(batches).boxed();
        let mut rows = running.clone().filter(0, rows, 20);

        assert!(running.narrow(split("low")).await.unwrap().is_some());
        assert_eq!(rows.next().await.unwrap().unwrap().num_rows(), 20);
        let list = in_list(id(&schema), vec![lit(12i64)], &false, &schema);
        filter.update(list.unwrap()).unwrap();
        filter.mark_complete();
        assert!(running.narrow(split("low")).await.unwrap().is_none());
        let high = running.narrow(split("high")).await.unwrap().unwrap();
        assert!(high.predicate().is_some());
        // The reader would take rows of files without the column for NULL.
        let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
        let added = split_with("old", id.with_initial_default(Literal::long(12)));
        let added = running.narrow(added).await.unwrap().unwrap();
        assert!(added.predicate().is_none());
        let left = rows.map(|batch| batch.unwrap().num_rows());
        assert_eq!(left.collect::<Vec<_>>().await, [2]);
        assert_eq!(running.skipped_splits.value(), 1);
    }
}
