//! Reads the files of an Iceberg table.

use crate::iceberg::file_cache::ReadMetrics;
use crate::iceberg::files::FileReader;
use crate::iceberg::join_filters::{RunningFilters, ScanFilters};
use crate::iceberg::read_ahead::read_ahead;
use crate::iceberg::splits::IcebergSplits;
use crate::iceberg::stages::DividedSplits;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_err, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::source::{DataSource, OpenArgs};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{CastExpr, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    apply_expression_roots, DisplayFormatType, Partitioning, PhysicalExpr,
};
use datafusion::prelude::SessionConfig;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIO;
use iceberg_datafusion::read::{FileScanTaskProvider, FileScanTaskProviderContext};
use iceberg_datafusion::to_datafusion_error;
use std::any::Any;
use std::fmt::Formatter;
use std::sync::Arc;

/// Reads the splits of a table.
#[derive(Clone, Debug)]
pub struct IcebergScan {
    schema: SchemaRef,
    splits: Arc<dyn FileScanTaskProvider>,
    fetch: Option<usize>,
    filters: ScanFilters,
    files: FileReader,
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergScan {
    /// `schema` has the columns that the splits read, in the same order.
    pub fn new(
        config: &SessionConfig,
        schema: SchemaRef,
        file_io: FileIO,
        parquet: ArrowReaderBuilder,
        splits: Arc<dyn FileScanTaskProvider>,
    ) -> Self {
        Self {
            schema,
            splits,
            fetch: None,
            filters: Default::default(),
            files: FileReader::new(config, file_io, parquet),
            metrics: Default::default(),
        }
    }

    /// Stops each partition after so many rows.
    pub fn with_limit(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Skips what the joins above don't need.
    pub fn with_filters(mut self, filters: ScanFilters) -> Self {
        self.filters = filters;
        self
    }

    /// Reads files as those of a Hive table.
    pub fn with_hive_files(mut self) -> Self {
        self.files = self.files.of_hive();
        self
    }

    pub fn has_hive_files(&self) -> bool {
        self.files.is_of_hive()
    }

    pub fn filters(&self) -> &ScanFilters {
        &self.filters
    }

    pub fn limit(&self) -> Option<usize> {
        self.fetch
    }

    /// Reads other splits of the same columns.
    pub fn with_splits(&self, splits: Arc<dyn FileScanTaskProvider>) -> Self {
        Self {
            splits,
            metrics: Default::default(),
            ..self.clone()
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn file_io(&self) -> &FileIO {
        self.files.file_io()
    }

    /// The splits, unless they are read in another way than planned.
    pub fn splits(&self) -> Option<&IcebergSplits> {
        let splits: &dyn Any = self.splits.as_ref();
        splits.downcast_ref()
    }

    /// The splits as planned.
    pub fn planned_splits(&self) -> Option<&IcebergSplits> {
        let splits: &dyn Any = self.splits.as_ref();
        let divided = splits.downcast_ref::<DividedSplits>();
        divided.map(|d| d.undivided()).or_else(|| self.splits())
    }
}

impl DataSource for IcebergScan {
    fn open(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.open_with_args(OpenArgs::new(partition, context))
    }

    fn create_sibling_state(&self, _config: &ConfigOptions) -> Option<Arc<dyn Any + Send + Sync>> {
        Some(RunningFilters::of(self)?)
    }

    fn open_with_args(&self, args: OpenArgs) -> Result<SendableRecordBatchStream> {
        let shared = args.sibling_state;
        let shared = shared.and_then(|state| state.downcast::<RunningFilters>().ok());
        let filters = shared.or_else(|| RunningFilters::of(self));
        let memory = args.context.memory_pool().clone();
        let context = FileScanTaskProviderContext {
            task_context: &args.context,
        };
        let splits = self.splits.clone().open(args.partition, context)?;
        let (files, schema) = (self.files.clone(), self.schema.clone());
        let of_splits = filters.clone();
        // Takes a split only shortly before its turn, so a filter that comes late can still skip it.
        let splits = splits
            .map_err(to_datafusion_error)
            .try_filter_map(move |split| {
                let filters = of_splits.clone();
                async move {
                    match filters {
                        Some(filters) => filters.narrow(split).await,
                        None => Ok(Some(split)),
                    }
                }
            })
            .map_ok(|split| {
                let size = split.length();
                (split, size)
            });
        let reads = ReadMetrics::new(&self.metrics, args.partition);
        let batches = read_ahead(splits, self.fetch.is_some(), move |split| {
            let (files, schema, memory) = (files.clone(), schema.clone(), memory.clone());
            let reads = reads.clone();
            async move {
                let open = files.open(split, &schema, &memory);
                let mut batches = reads.count_in(open).await?;
                let batches =
                    futures::stream::poll_fn(move |cx| reads.count(|| batches.poll_next_unpin(cx)));
                Ok(batches.boxed())
            }
        });
        let batches = match filters {
            Some(filters) => {
                let batch_size = args.context.session_config().batch_size();
                filters.filter(args.partition, batches, batch_size)
            }
            None => batches,
        };
        Ok(Box::pin(LimitStream::new(
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches)),
            0,
            self.fetch,
            BaselineMetrics::new(&self.metrics, args.partition),
        )))
    }

    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let columns = self.schema.fields().iter().map(|c| c.name().as_str());
        let columns = columns.collect::<Vec<_>>().join(", ");
        let format = if self.has_hive_files() {
            "hive"
        } else {
            "iceberg"
        };
        write!(f, "format={}, projection=[{}]", format, columns)?;
        self.splits.fmt_as(f)?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={}", fetch)?;
        }
        let filtered = self.filters.columns().map_err(|_| std::fmt::Error)?;
        if !filtered.is_empty() {
            let names = filtered.into_iter().map(|c| self.schema.field(c).name());
            let names = names.map(|name| name.as_str()).collect::<Vec<_>>();
            write!(f, ", join_filters=[{}]", names.join(", "))?;
        }
        Ok(())
    }

    fn output_partitioning(&self) -> Partitioning {
        self.splits.partitioning()
    }

    fn eq_properties(&self) -> EquivalenceProperties {
        EquivalenceProperties::new(self.schema.clone())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let partitions = self.output_partitioning().partition_count();
        if partition.is_some_and(|p| p >= partitions) {
            return exec_err!("Invalid Iceberg scan partition {:?}", partition);
        }
        let mut statistics = self.splits.partition_statistics(partition, &self.schema)?;
        let mut fetch = self.fetch;
        if partition.is_none() && partitions > 1 && fetch.is_some() {
            // Each partition has the limit for itself, and it is not known how many reach it.
            statistics = statistics.to_inexact();
            fetch = fetch.and_then(|f| f.checked_mul(partitions));
        }
        statistics = statistics.with_fetch(fetch, 0, 1)?;
        if statistics.total_byte_size == Precision::Absent {
            statistics.calculate_total_byte_size(&self.schema);
        }
        Ok(Arc::new(statistics))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        if limit.is_some() && !self.filters.exprs().is_empty() {
            // The limit is for the rows before the join that sets the filter.
            return None;
        }
        Some(Arc::new(self.clone().with_limit(limit)))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn metrics(&self) -> ExecutionPlanMetricsSet {
        self.metrics.clone()
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        // The filters read columns by their place.
        Ok(None)
    }

    /// Takes the filters of joins, but doesn't promise to drop all rows that don't pass.
    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn DataSource>>> {
        let result = FilterPushdownPropagation::with_parent_pushdown_result(vec![
            PushedDown::No;
            filters.len()
        ]);
        let is_usable = |filter: &Arc<dyn PhysicalExpr>| {
            let mut keys = filter.children().into_iter();
            filter.is::<DynamicFilterPhysicalExpr>()
                && keys.all(|key| never_fails(key, &self.schema))
        };
        let new = filters.into_iter().filter(is_usable).collect::<Vec<_>>();
        // A limit is for the rows before the filter.
        if new.is_empty() || self.fetch.is_some() {
            return Ok(result);
        }
        let mut scan = self.clone();
        scan.filters.add(new);
        Ok(result.with_updated_node(Arc::new(scan)))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.filters.exprs().iter(), f)
    }
}

/// Whether a key of a join has a value for all rows. The scan computes it before the conditions of
/// the query drop the rows for which it may fail.
fn never_fails(key: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let Some(cast) = key.downcast_ref::<CastExpr>() else {
        return key.is::<Column>();
    };
    let from = cast.expr().data_type(schema);
    from.is_ok_and(|from| cast.is_bigger_cast(&from)) && never_fails(cast.expr(), schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::scan::FileScanTask;
    use iceberg::spec::{DataFileFormat, Schema as TableSchema};

    fn file(rows: u64) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(1)
            .with_start(0)
            .with_length(1)
            .with_record_count(Some(rows))
            .with_data_file_path(format!("memory:/{}", rows))
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(TableSchema::builder().build().unwrap()))
            .with_project_field_ids(vec![])
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn row_counts_of_limited_scans() {
        let splits = IcebergSplits::from_groups(vec![vec![file(1)], vec![file(2)], vec![file(10)]]);
        let io = FileIO::new_with_memory();
        let runtime = iceberg::Runtime::try_current().unwrap();
        let scan = IcebergScan::new(
            &SessionConfig::new(),
            Arc::new(Schema::empty()),
            io.clone(),
            ArrowReaderBuilder::new(io, runtime),
            Arc::new(splits),
        );
        let rows = |scan: &IcebergScan, partition| {
            let statistics = scan.partition_statistics(partition);
            statistics.map(|s| s.num_rows)
        };
        assert_eq!(rows(&scan, None).unwrap(), Precision::Exact(13));

        // Returns 1 + 2 + 5 rows, which the planner can't know.
        let limited = scan.with_limit(Some(5));
        assert_eq!(rows(&limited, None).unwrap(), Precision::Inexact(13));
        let limited = limited.with_limit(Some(4));
        assert_eq!(rows(&limited, None).unwrap(), Precision::Inexact(12));
        let of_partition = rows(&limited, Some(2)).unwrap();
        assert!(of_partition.get_value().is_none_or(|rows| *rows <= 4));
        assert!(rows(&limited, Some(3)).is_err());
    }
}
