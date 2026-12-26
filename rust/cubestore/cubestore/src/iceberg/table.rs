use crate::iceberg::output::mark_fixed;
use crate::iceberg::write::WriteInputExec;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::stats::Precision;
use datafusion::common::utils::project_schema;
use datafusion::common::Statistics;
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::scan::{FileScanTask, FileScanTaskStream};
use iceberg::spec::{DataFileFormat, PrimitiveType, Type};
use iceberg::table::Table;
use iceberg::Catalog;
use iceberg_datafusion::read::{
    convert_filters_to_predicate, FileScanTaskProvider, FileScanTaskProviderContext,
    IcebergDataSource,
};
use iceberg_datafusion::{to_datafusion_error, IcebergCatalogTableProvider};
use std::cmp::Reverse;
use std::fmt::Formatter;
use std::sync::Arc;

/// Files are read in ranges of at least this size: every range reads the file's footer again.
const MIN_SPLIT_SIZE: u64 = 16 << 20;
/// Smaller ranges than this even out the work of partitions better than they cost.
const MAX_SPLIT_SIZE: u64 = 128 << 20;
/// Ranges to aim for per partition, so that a slow one does not hold up the whole scan.
const SPLITS_PER_PARTITION: u64 = 2;

/// One snapshot of an Iceberg table. The table's metadata is not loaded again, so every scan of
/// a query sees the same snapshot.
#[derive(Debug)]
pub struct IcebergTable {
    catalog: Arc<dyn Catalog>,
    table: Table,
    schema: SchemaRef,
}

impl IcebergTable {
    pub fn try_new(catalog: Arc<dyn Catalog>, table: Table) -> Result<Self> {
        let iceberg_schema = table.metadata().current_schema();
        let schema = schema_to_arrow_schema(iceberg_schema).map_err(to_datafusion_error)?;
        let fields = schema
            .fields()
            .iter()
            .zip(iceberg_schema.as_struct().fields())
            .map(|(field, from)| match from.field_type.as_ref() {
                Type::Primitive(PrimitiveType::Fixed(_)) => {
                    Arc::new(mark_fixed(field.as_ref().clone()))
                }
                _ => field.clone(),
            })
            .collect::<Vec<_>>();
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        Ok(Self {
            catalog,
            table,
            schema: Arc::new(schema),
        })
    }

    async fn plan_files(&self, projected: &Schema, filters: &[Expr]) -> Result<Vec<FileScanTask>> {
        let columns = projected.fields().iter().map(|f| f.name());
        let mut scan = self.table.scan().select(columns);
        if let Some(predicate) = convert_filters_to_predicate(filters) {
            scan = scan.with_filter(predicate);
        }
        scan.build()
            .map_err(to_datafusion_error)?
            .plan_files()
            .await
            .map_err(to_datafusion_error)?
            .try_collect()
            .await
            .map_err(to_datafusion_error)
    }
}

#[async_trait]
impl TableProvider for IcebergTable {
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
        let schema = project_schema(&self.schema, projection)?;
        let files = self.plan_files(&schema, filters).await?;
        let splits = IcebergSplits::try_new(files, state.config().target_partitions())?;
        let source = IcebergDataSource::builder(
            state.config(),
            schema,
            self.table.file_io().clone(),
            self.table.reader_builder(),
            Arc::new(splits),
        )
        .with_fetch(limit)
        .build()?;
        Ok(DataSourceExec::from_data_source(source))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // The scan skips files and rows with the filters it can convert, and drops the others.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = Arc::new(WriteInputExec::try_new(input, &self.schema())?);
        let table = self.table.identifier();
        IcebergCatalogTableProvider::try_new(
            self.catalog.clone(),
            table.namespace().clone(),
            table.name(),
        )
        .await?
        .insert_into(state, input, insert_op)
        .await
    }
}

/// The file ranges a scan reads, by partition.
#[derive(Debug)]
pub struct IcebergSplits {
    groups: Vec<Vec<FileScanTask>>,
    files: usize,
    num_rows: Precision<usize>,
}

impl IcebergSplits {
    pub fn try_new(files: Vec<FileScanTask>, target_partitions: usize) -> Result<Self> {
        let num_rows = count_rows(&files);
        let num_files = files.len();
        let total_size = files.iter().map(|f| f.length()).sum::<u64>();
        let target_partitions = target_partitions.max(1);
        let split_size = (total_size / (target_partitions as u64 * SPLITS_PER_PARTITION))
            .clamp(MIN_SPLIT_SIZE, MAX_SPLIT_SIZE);
        let mut splits = Vec::with_capacity(num_files);
        for file in files {
            split_file(file, split_size, &mut splits)?;
        }
        Ok(Self {
            groups: assign_to_partitions(splits, target_partitions),
            files: num_files,
            num_rows,
        })
    }
}

/// Rows of whole files before splitting. Predicates and deletes can only remove some of them.
fn count_rows(files: &[FileScanTask]) -> Precision<usize> {
    let total = files.iter().try_fold(0usize, |sum, file| {
        sum.checked_add(usize::try_from(file.record_count()?).ok()?)
    });
    let is_exact = files
        .iter()
        .all(|f| f.predicate().is_none() && f.deletes().is_empty());
    match total {
        None => Precision::Absent,
        Some(0) => Precision::Exact(0),
        Some(rows) if is_exact => Precision::Exact(rows),
        Some(rows) => Precision::Inexact(rows),
    }
}

/// Cuts a file into consecutive byte ranges. The reader takes a row group in the range that
/// holds its middle, so each one is read exactly once.
fn split_file(file: FileScanTask, split_size: u64, splits: &mut Vec<FileScanTask>) -> Result<()> {
    // A last range of up to half a split more is better than an extra tiny one.
    if file.data_file_format() != DataFileFormat::Parquet
        || file.length() <= split_size + split_size / 2
    {
        splits.push(file);
        return Ok(());
    }
    let end = file.start() + file.length();
    let mut start = file.start();
    while start < end {
        let rest = end - start;
        let length = if rest <= split_size + split_size / 2 {
            rest
        } else {
            split_size
        };
        splits.push(file_range(&file, start, length)?);
        start += length;
    }
    Ok(())
}

fn file_range(file: &FileScanTask, start: u64, length: u64) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(file.file_size_in_bytes())
        .with_start(start)
        .with_length(length)
        // Counts the rows of the whole file, which this is not.
        .with_record_count(None)
        .with_first_row_id(file.first_row_id())
        .with_data_sequence_number(file.data_sequence_number())
        .with_data_file_path(file.data_file_path().to_string())
        .with_data_file_format(file.data_file_format())
        .with_schema(file.schema_ref())
        .with_project_field_ids(file.project_field_ids().to_vec())
        .with_predicate(file.predicate().cloned())
        .with_deletes(file.deletes().to_vec())
        .with_partition(file.partition().cloned())
        .with_partition_spec(file.partition_spec().cloned())
        .with_name_mapping(file.name_mapping().cloned())
        .with_unified_partition_type(file.unified_partition_type().cloned())
        .with_sort_order_id(file.sort_order_id())
        .with_sort_order(file.sort_order().cloned())
        .with_case_sensitive(file.case_sensitive())
        .with_key_metadata(file.key_metadata().map(Box::from))
        .build()
        .map_err(to_datafusion_error)
}

/// Gives the largest splits out first, each to the partition with the least to read.
fn assign_to_partitions(
    mut splits: Vec<FileScanTask>,
    target_partitions: usize,
) -> Vec<Vec<FileScanTask>> {
    // Planning yields files in no fixed order. The path and offset make the result repeatable.
    splits.sort_by(|a, b| {
        (Reverse(a.length()), a.data_file_path(), a.start()).cmp(&(
            Reverse(b.length()),
            b.data_file_path(),
            b.start(),
        ))
    });
    let partitions = target_partitions.min(splits.len()).max(1);
    let mut groups = vec![Vec::new(); partitions];
    let mut sizes = vec![0u64; partitions];
    for split in splits {
        let least = (0..partitions).min_by_key(|i| sizes[*i]).unwrap_or(0);
        // Counts empty files as well, or they would all go to one partition.
        sizes[least] += split.length().max(1);
        groups[least].push(split);
    }
    groups
}

impl FileScanTaskProvider for IcebergSplits {
    fn partitioning(&self) -> Partitioning {
        Partitioning::UnknownPartitioning(self.groups.len())
    }

    fn open(
        self: Arc<Self>,
        partition: usize,
        _context: FileScanTaskProviderContext,
    ) -> Result<FileScanTaskStream> {
        let Some(count) = self.groups.get(partition).map(|g| g.len()) else {
            return Err(DataFusionError::Internal(format!(
                "Invalid Iceberg scan partition {}",
                partition
            )));
        };
        Ok(futures::stream::iter(0..count)
            .map(move |i| Ok(self.groups[partition][i].clone()))
            .boxed())
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
        schema: &Schema,
    ) -> Result<Statistics> {
        let num_rows = match partition {
            None => self.num_rows,
            Some(partition) => match self.groups.get(partition) {
                Some(group) => count_rows(group),
                None => Precision::Absent,
            },
        };
        Ok(Statistics::new_unknown(schema).with_num_rows(num_rows))
    }

    fn fmt_as(&self, f: &mut Formatter) -> std::fmt::Result {
        let splits = self.groups.iter().map(|g| g.len()).sum::<usize>();
        write!(f, ", files={}, splits={}", self.files, splits)?;
        let with_deletes = self
            .groups
            .iter()
            .flatten()
            .filter(|s| !s.deletes().is_empty())
            .count();
        if with_deletes > 0 {
            write!(f, ", splits_with_deletes={}", with_deletes)?;
        }
        // Differs between files only in the parts that a file's partition already decides.
        if let Some(predicate) = self.groups.iter().flatten().find_map(|s| s.predicate()) {
            write!(f, ", predicate={}", predicate)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::Schema as IcebergSchema;

    const MB: u64 = 1 << 20;

    fn file(path: &str, size: u64, rows: Option<u64>) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(size)
            .with_start(0)
            .with_length(size)
            .with_record_count(rows)
            .with_data_file_path(path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(IcebergSchema::builder().build().unwrap()))
            .with_project_field_ids(vec![])
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    fn ranges(splits: &[FileScanTask]) -> Vec<(u64, u64)> {
        splits.iter().map(|s| (s.start(), s.length())).collect()
    }

    #[test]
    fn splits_cover_a_file_once() {
        let split = |size| {
            let mut splits = Vec::new();
            split_file(file("a", size, Some(1)), 10, &mut splits).unwrap();
            splits
        };
        assert_eq!(ranges(&split(15)), vec![(0, 15)]);
        assert_eq!(split(15)[0].record_count(), Some(1));
        assert_eq!(ranges(&split(16)), vec![(0, 10), (10, 6)]);
        assert_eq!(ranges(&split(34)), vec![(0, 10), (10, 10), (20, 14)]);
        assert_eq!(split(34)[0].record_count(), None);
    }

    #[test]
    fn work_is_spread_over_partitions() {
        let files = vec![
            file("a", 400 * MB, Some(4)),
            file("b", 10 * MB, Some(1)),
            file("c", 0, Some(0)),
        ];
        let splits = IcebergSplits::try_new(files, 4).unwrap();
        assert_eq!(splits.num_rows, Precision::Exact(5));
        assert_eq!(splits.groups.len(), 4);
        let sizes = splits
            .groups
            .iter()
            .map(|g| g.iter().map(|s| s.length()).sum::<u64>())
            .collect::<Vec<_>>();
        assert_eq!(sizes.iter().sum::<u64>(), 410 * MB);
        let (min, max) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
        assert!(max - min <= 52 * MB, "{:?}", sizes);
    }

    #[test]
    fn unknown_and_empty_row_counts() {
        let rows = |files| IcebergSplits::try_new(files, 2).unwrap().num_rows;
        assert_eq!(rows(vec![]), Precision::Exact(0));
        assert_eq!(rows(vec![file("a", 1, None)]), Precision::Absent);
        let empty = IcebergSplits::try_new(vec![], 2).unwrap();
        assert_eq!(empty.partitioning().partition_count(), 1);
    }
}
