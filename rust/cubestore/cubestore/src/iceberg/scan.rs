//! Reads the files of an Iceberg table.

use crate::iceberg::file_cache::ReadMetrics;
use crate::iceberg::files::FileReader;
use crate::iceberg::splits::IcebergSplits;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_err, Statistics};
use datafusion::datasource::source::DataSource;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayFormatType, Partitioning, PhysicalExpr};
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
            files: FileReader::new(config, file_io, parquet),
            metrics: Default::default(),
        }
    }

    /// Stops each partition after so many rows.
    pub fn with_limit(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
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
}

impl DataSource for IcebergScan {
    fn open(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let memory = context.memory_pool().clone();
        let context = FileScanTaskProviderContext {
            task_context: &context,
        };
        let splits = self.splits.clone().open(partition, context)?;
        let (files, schema) = (self.files.clone(), self.schema.clone());
        // Takes the next split only after the one before it is read.
        let mut batches = splits
            .map_err(to_datafusion_error)
            .and_then(move |split| {
                let (files, schema, memory) = (files.clone(), schema.clone(), memory.clone());
                async move { files.open(split, &schema, &memory).await }
            })
            .try_flatten()
            .boxed();
        let reads = ReadMetrics::new(&self.metrics, partition);
        let batches =
            futures::stream::poll_fn(move |cx| reads.count(|| batches.poll_next_unpin(cx)));
        Ok(Box::pin(LimitStream::new(
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches)),
            0,
            self.fetch,
            BaselineMetrics::new(&self.metrics, partition),
        )))
    }

    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let columns = self.schema.fields().iter().map(|c| c.name().as_str());
        let columns = columns.collect::<Vec<_>>().join(", ");
        write!(f, "format=iceberg, projection=[{}]", columns)?;
        self.splits.fmt_as(f)?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={}", fetch)?;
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
        Ok(None)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;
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
