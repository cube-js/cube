use datafusion::arrow::datatypes::Schema;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Statistics};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::Partitioning;
use futures::StreamExt;
use iceberg::expr::{Bind, BoundPredicate, Predicate};
use iceberg::metadata_columns::{RESERVED_FIELD_ID_POS, RESERVED_FIELD_ID_ROW_ID};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream};
use iceberg::spec::{
    DataContentType, DataFileFormat, NestedFieldRef, PartitionSpecRef, PrimitiveType, SchemaRef,
    Struct, TableMetadata, Transform, Type,
};
use iceberg_datafusion::read::{FileScanTaskProvider, FileScanTaskProviderContext};
use iceberg_datafusion::to_datafusion_error;
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Formatter;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use url::Url;

/// Files are read in ranges of at least this size: every range reads the file's footer again.
const MIN_SPLIT_SIZE: u64 = 16 << 20;
/// Smaller ranges than this even out the work of partitions better than they cost.
const MAX_SPLIT_SIZE: u64 = 128 << 20;
/// Ranges to aim for per partition, so that a slow one does not hold up the whole scan.
const SPLITS_PER_PARTITION: u64 = 2;

/// How much over an even share a worker may get to read a file it has read before.
const MAX_OVERLOAD: f64 = 1.1;

/// The file ranges a scan reads, by partition.
#[derive(Debug, Clone)]
pub struct IcebergSplits {
    groups: Vec<Vec<FileScanTask>>,
    files: usize,
    num_rows: Precision<usize>,
    /// For the planner. Not sent to workers.
    columns: Vec<ColumnStatistics>,
    /// Rows of all files of the table, also those that the scan skips. For the planner too.
    table_rows: Option<u64>,
    /// Tells tables of different sources apart. Not sent to workers either.
    source: Option<Arc<[u8]>>,
    /// Whether each partition has to be read by one worker, because it makes files of its own.
    keeps_groups: bool,
}

impl IcebergSplits {
    /// Splits files for a scan in `target_partitions` on each of `nodes`.
    pub fn try_new(
        files: Vec<FileScanTask>,
        target_partitions: usize,
        nodes: usize,
    ) -> Result<Self> {
        let num_rows = count_rows(files.iter());
        let num_files = files.len();
        let total_size = files.iter().map(|f| f.length()).sum::<u64>();
        let target_partitions = target_partitions.max(1);
        let all_partitions = (target_partitions * nodes.max(1)) as u64;
        let split_size = total_size / (all_partitions * SPLITS_PER_PARTITION);
        // Few sizes, so that parts of files stay the same when a table grows a little.
        let split_size = (split_size.max(MIN_SPLIT_SIZE) / MIN_SPLIT_SIZE + 1).next_power_of_two()
            / 2
            * MIN_SPLIT_SIZE;
        let split_size = split_size.min(MAX_SPLIT_SIZE);
        let mut splits = Vec::with_capacity(num_files);
        for file in files {
            split_file(file, split_size, &mut splits)?;
        }
        let partitions = target_partitions.min(splits.len()).max(1);
        Ok(Self {
            groups: assign_to_partitions(splits, partitions),
            files: num_files,
            num_rows,
            columns: Vec::new(),
            table_rows: None,
            source: None,
            keeps_groups: false,
        })
    }

    /// Lets results that are made of the splits be kept.
    pub fn with_source(mut self, source: Option<Arc<[u8]>>) -> Self {
        self.source = source;
        self
    }

    pub fn source(&self) -> Option<&[u8]> {
        self.source.as_deref()
    }

    pub fn first(&self) -> Option<&FileScanTask> {
        self.groups.iter().flatten().next()
    }

    /// Adds what is known about the columns that the scan reads, and about the whole table.
    pub fn with_statistics(
        mut self,
        columns: Vec<ColumnStatistics>,
        table_rows: Option<u64>,
    ) -> Self {
        self.columns = columns;
        self.table_rows = table_rows;
        self
    }

    /// For files that don't tell their rows before they are opened.
    pub fn with_estimated_rows(mut self, rows: Option<usize>) -> Self {
        if let (Precision::Absent, Some(rows)) = (self.num_rows, rows) {
            self.num_rows = Precision::Inexact(rows);
        }
        self
    }

    pub fn table_rows(&self) -> Option<u64> {
        self.table_rows
    }

    /// Splits that were assigned to partitions before.
    pub fn from_groups(groups: Vec<Vec<FileScanTask>>) -> Self {
        let files = groups
            .iter()
            .flatten()
            .map(|s| s.data_file_path())
            .collect::<HashSet<_>>()
            .len();
        let num_rows = count_rows(groups.iter().flatten());
        Self {
            groups,
            files,
            num_rows,
            columns: Vec::new(),
            table_rows: None,
            source: None,
            keeps_groups: false,
        }
    }

    /// Doesn't move files to other partitions when workers divide the scan.
    pub fn with_kept_groups(mut self) -> Self {
        self.keeps_groups = true;
        self
    }

    /// How many workers can take part in the scan.
    pub fn max_workers(&self) -> usize {
        if self.keeps_groups {
            self.groups.iter().filter(|g| !g.is_empty()).count()
        } else {
            self.len()
        }
    }

    pub fn groups(&self) -> &[Vec<FileScanTask>] {
        &self.groups
    }

    pub fn len(&self) -> usize {
        self.groups.iter().map(|g| g.len()).sum()
    }

    /// Rows of the files, if they are known.
    pub fn num_rows(&self) -> Option<usize> {
        self.num_rows.get_value().copied()
    }

    pub fn total_size(&self) -> u64 {
        self.groups.iter().flatten().map(|s| s.length()).sum()
    }

    /// Divides the scan between workers. Each part has as many partitions as the whole.
    pub fn for_workers(&self, workers: &[Url]) -> Vec<Self> {
        if self.keeps_groups {
            return assign_groups(&self.groups, workers.len())
                .into_iter()
                .map(|groups| Self::from_groups(groups).with_kept_groups())
                .collect();
        }
        let splits = self.groups.iter().flatten().cloned().collect();
        assign_to_workers(splits, workers)
            .into_iter()
            .map(|splits| Self::from_groups(assign_to_partitions(splits, self.groups.len())))
            .map(|part| part.with_source(self.source.clone()))
            .collect()
    }
}

/// Rows of whole files before splitting. Predicates and deletes can only remove some of them.
fn count_rows<'a>(files: impl Iterator<Item = &'a FileScanTask> + Clone) -> Precision<usize> {
    let total = files.clone().try_fold(0usize, |sum, file| {
        sum.checked_add(usize::try_from(file.record_count()?).ok()?)
    });
    let is_exact = { files }.all(|f| f.predicate().is_none() && f.deletes().is_empty());
    match total {
        None => Precision::Absent,
        Some(0) => Precision::Exact(0),
        Some(rows) if is_exact => Precision::Exact(rows),
        Some(rows) => Precision::Inexact(rows),
    }
}

/// Whether the column has one value in all rows of a file. The file may lack it then.
pub fn is_partition_value(spec: Option<&PartitionSpecRef>, field_id: i32) -> bool {
    let mut fields = spec.iter().flat_map(|s| s.fields());
    fields.any(|f| f.source_id == field_id && f.transform == Transform::Identity)
}

/// Whether parts of the file can be read on their own.
pub fn can_split(file: &FileScanTask) -> bool {
    match file.data_file_format() {
        DataFileFormat::Parquet | DataFileFormat::Orc => true,
        // Only reading all of the file before a row tells the position of the row.
        DataFileFormat::Avro => {
            let mut columns = file.project_field_ids().iter();
            let mut deletes = file.deletes().iter();
            !columns.any(|id| matches!(*id, RESERVED_FIELD_ID_POS | RESERVED_FIELD_ID_ROW_ID))
                && deletes.all(|d| d.file_type() == DataContentType::EqualityDeletes)
        }
        DataFileFormat::Puffin => false,
    }
}

/// Cuts a file into consecutive byte ranges. The reader takes a row group in the range that
/// holds its middle, and a stripe or block in the one that holds its start, so each is read
/// exactly once.
fn split_file(file: FileScanTask, split_size: u64, splits: &mut Vec<FileScanTask>) -> Result<()> {
    // A last range of up to half a split more is better than an extra tiny one.
    if !can_split(&file) || file.length() <= split_size + split_size / 2 {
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
    // The record count is of the whole file, which this is not.
    let mut parts = TaskParts::of(file);
    (parts.start, parts.length, parts.record_count) = (start, length, None);
    parts.build(file)
}

/// Ids of columns whose type was another one before, such as `int` for a `long`, or may have been.
/// The reader compares the old type of a file with values of the new one, and drops rows that match.
pub fn retyped_columns(metadata: &TableMetadata) -> BTreeSet<i32> {
    // The ids of schemas count up from 0. The files of a schema that was removed can still be there,
    // and nothing else surely tells their types: engines that rewrite manifests put the current
    // schema into them.
    let ids = metadata.schemas_iter().map(|schema| schema.schema_id());
    let has_all_schemas = (0..)
        .zip(ids.collect::<BTreeSet<_>>())
        .all(|(n, id)| n == id);
    // Not only of the current schema, as a query can read an earlier version of the table.
    let mut types = HashMap::new();
    let schemas = metadata.schemas_iter();
    let fields = schemas.flat_map(|schema| schema.as_struct().fields());
    let retyped = fields.filter(|field| {
        let first = types.entry(field.id).or_insert(&field.field_type);
        *first != &field.field_type || (!has_all_schemas && may_be_widened(&field.field_type))
    });
    retyped.map(|field| field.id).collect()
}

/// Whether a column of another type can become one of this type.
fn may_be_widened(field_type: &Type) -> bool {
    use PrimitiveType::*;
    matches!(
        field_type,
        Type::Primitive(
            Long | Double | Decimal { .. } | Timestamp | Timestamptz | TimestampNs | TimestamptzNs
        )
    )
}

/// Lets a task skip rows by one more predicate, unless its own is nested too deep to add one.
pub fn and_predicate(task: &FileScanTask, predicate: Predicate) -> Result<FileScanTask> {
    let schema = task.schema_ref();
    let bound = predicate.bind(schema.clone(), task.case_sensitive());
    let mut bound = bound.map_err(to_datafusion_error)?;
    if let Some(planned) = task.predicate() {
        // The library can't join predicates that are bound to a table, but it can read them.
        let external = |e: Box<dyn std::error::Error + Send + Sync>| DataFusionError::External(e);
        let both = rmp_serde::to_vec_named(&[planned, &bound]).map_err(|e| external(e.into()))?;
        let both = match rmp_serde::from_slice(&both) {
            Err(rmp_serde::decode::Error::DepthLimitExceeded) => return Ok(task.clone()),
            both => both.map_err(|e| external(e.into()))?,
        };
        bound = BoundPredicate::And(both);
    }
    with_predicate(task, Some(bound))
}

/// Makes a task use a schema it is equal to, so that tasks which came one by one share it.
pub fn share_schema(task: FileScanTask, schema: &SchemaRef) -> Result<FileScanTask> {
    if task.schema() != schema.as_ref() {
        return Ok(task);
    }
    with_schema(&task, schema.clone())
}

/// Forgets the values of partition columns that the table doesn't have anymore. Nothing needs them,
/// and without a type they can't be sent.
pub fn without_dropped_partitions(task: &FileScanTask) -> Result<FileScanTask> {
    let (Some(partition), Some(spec)) = (task.partition(), task.partition_spec()) else {
        return Ok(task.clone());
    };
    let types = spec.partition_type(task.schema());
    let types = types.map_err(to_datafusion_error)?;
    let is_dropped =
        |field: &NestedFieldRef| *field.field_type == Type::Primitive(PrimitiveType::Unknown);
    if !types.fields().iter().any(is_dropped) {
        return Ok(task.clone());
    }
    let values = partition.iter().zip(types.fields());
    let values = values.map(|(value, field)| value.filter(|_| !is_dropped(field)).cloned());
    with_partition(task, values.collect())
}

pub fn with_schema(task: &FileScanTask, schema: SchemaRef) -> Result<FileScanTask> {
    let mut parts = TaskParts::of(task);
    parts.schema = schema;
    parts.build(task)
}

/// Makes a task that reads other columns, and applies other deletes.
pub fn with_columns_and_deletes(
    task: &FileScanTask,
    field_ids: Vec<i32>,
    deletes: Vec<FileScanTaskDeleteFile>,
) -> Result<FileScanTask> {
    let mut parts = TaskParts::of(task);
    (parts.field_ids, parts.deletes) = (field_ids, deletes);
    parts.build(task)
}

pub fn with_predicate(
    task: &FileScanTask,
    predicate: Option<BoundPredicate>,
) -> Result<FileScanTask> {
    let mut parts = TaskParts::of(task);
    parts.predicate = predicate;
    parts.build(task)
}

/// Makes a task with other values of the partition.
pub fn with_partition(task: &FileScanTask, partition: Struct) -> Result<FileScanTask> {
    let mut parts = TaskParts::of(task);
    parts.partition = Some(partition);
    parts.build(task)
}

/// What can change in a task, which can only be made as a whole.
struct TaskParts {
    start: u64,
    length: u64,
    record_count: Option<u64>,
    schema: SchemaRef,
    field_ids: Vec<i32>,
    predicate: Option<BoundPredicate>,
    deletes: Vec<FileScanTaskDeleteFile>,
    partition: Option<Struct>,
}

impl TaskParts {
    fn of(task: &FileScanTask) -> Self {
        Self {
            start: task.start(),
            length: task.length(),
            record_count: task.record_count(),
            schema: task.schema_ref(),
            field_ids: task.project_field_ids().to_vec(),
            predicate: task.predicate().cloned(),
            deletes: task.deletes().to_vec(),
            partition: task.partition().cloned(),
        }
    }

    fn build(self, file: &FileScanTask) -> Result<FileScanTask> {
        FileScanTask::builder()
            .with_file_size_in_bytes(file.file_size_in_bytes())
            .with_start(self.start)
            .with_length(self.length)
            .with_record_count(self.record_count)
            .with_first_row_id(file.first_row_id())
            .with_data_sequence_number(file.data_sequence_number())
            .with_data_file_path(file.data_file_path().to_string())
            .with_data_file_format(file.data_file_format())
            .with_schema(self.schema)
            .with_project_field_ids(self.field_ids)
            .with_predicate(self.predicate)
            .with_deletes(self.deletes)
            .with_partition(self.partition)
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
}

/// Puts the largest first. Planning yields files in no fixed order, the path and offset make the
/// result repeatable.
fn sort_splits(splits: &mut [FileScanTask]) {
    splits.sort_by(|a, b| {
        (Reverse(a.length()), a.data_file_path(), a.start()).cmp(&(
            Reverse(b.length()),
            b.data_file_path(),
            b.start(),
        ))
    });
}

/// What reading a split costs. Counts empty files too, or they would all go to one place.
fn split_cost(split: &FileScanTask) -> u64 {
    split.length().max(1)
}

/// Gives each split to the partition with the least to read.
fn assign_to_partitions(
    mut splits: Vec<FileScanTask>,
    partitions: usize,
) -> Vec<Vec<FileScanTask>> {
    sort_splits(&mut splits);
    let mut groups = vec![Vec::new(); partitions];
    let mut costs = vec![0u64; partitions];
    for split in splits {
        let least = (0..partitions).min_by_key(|i| costs[*i]).unwrap_or(0);
        costs[least] += split_cost(&split);
        groups[least].push(split);
    }
    groups
}

/// Rendezvous hashing with a limit on the load. A split goes to the same worker in every query,
/// and few of them move when workers come or go, unless that worker has too much already.
fn assign_to_workers(mut splits: Vec<FileScanTask>, workers: &[Url]) -> Vec<Vec<FileScanTask>> {
    sort_splits(&mut splits);
    let total = splits.iter().map(split_cost).sum::<u64>();
    let limit = (total as f64 / workers.len().max(1) as f64 * MAX_OVERLOAD).ceil() as u64;
    let mut groups = vec![Vec::new(); workers.len()];
    let mut costs = vec![0u64; workers.len()];
    for split in splits {
        let cost = split_cost(&split);
        let preferred = (0..workers.len())
            .filter(|i| costs[*i] + cost <= limit)
            .max_by_key(|i| affinity(&split, &workers[*i]));
        let Some(worker) = preferred.or_else(|| (0..workers.len()).min_by_key(|i| costs[*i]))
        else {
            break;
        };
        costs[worker] += cost;
        groups[worker].push(split);
    }
    groups
}

/// Gives whole groups to the worker with the least to read. Each worker gets as many as there are,
/// most of them empty.
fn assign_groups(groups: &[Vec<FileScanTask>], workers: usize) -> Vec<Vec<Vec<FileScanTask>>> {
    let cost = |group: &Vec<FileScanTask>| group.iter().map(split_cost).sum::<u64>();
    let mut order = (0..groups.len()).collect::<Vec<_>>();
    order.sort_by_key(|i| Reverse(cost(&groups[*i])));
    let mut parts = vec![vec![Vec::new(); groups.len()]; workers];
    let mut costs = vec![0u64; workers];
    for i in order {
        let Some(worker) = (0..workers).min_by_key(|w| costs[*w]) else {
            break;
        };
        costs[worker] += cost(&groups[i]);
        parts[worker][i] = groups[i].clone();
    }
    parts
}

fn affinity(split: &FileScanTask, worker: &Url) -> u64 {
    let mut hasher = DefaultHasher::new();
    // Not the start itself: the size of splits depends on the query and the number of workers.
    let part = split.start() / MAX_SPLIT_SIZE;
    (split.data_file_path(), part, worker.as_str()).hash(&mut hasher);
    hasher.finish()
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
                Some(group) => count_rows(group.iter()),
                None => Precision::Absent,
            },
        };
        let mut statistics = Statistics::new_unknown(schema).with_num_rows(num_rows);
        if partition.is_none() && self.columns.len() == schema.fields().len() {
            let sizes = self
                .columns
                .iter()
                .map(|c| c.byte_size.get_value().copied());
            if let Some(size) = sizes.sum::<Option<usize>>() {
                statistics.total_byte_size = Precision::Inexact(size);
            }
            statistics.column_statistics = self.columns.clone();
        }
        Ok(statistics)
    }

    fn fmt_as(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, ", files={}, splits={}", self.files, self.len())?;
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
pub(super) mod tests {
    use super::*;
    use iceberg::expr::Reference;
    use iceberg::spec::{Datum, NestedField, PartitionSpec, Schema as IcebergSchema};

    const MB: u64 = 1 << 20;

    pub fn file(path: &str, size: u64, rows: Option<u64>) -> FileScanTask {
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

    fn with_format(file: &FileScanTask, format: DataFileFormat) -> FileScanTask {
        let mut json = serde_json::to_value(file).unwrap();
        json["data_file_format"] = serde_json::to_value(format).unwrap();
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn avro_files_are_whole_if_positions_matter() {
        let delete = |file_type, ids| {
            FileScanTaskDeleteFile::builder()
                .with_file_path("d".to_string())
                .with_file_size_in_bytes(1)
                .with_file_type(file_type)
                .with_file_format(DataFileFormat::Avro)
                .with_partition_spec_id(0)
                .with_equality_ids(ids)
                .build()
                .unwrap()
        };
        let by_position = delete(DataContentType::PositionDeletes, None);
        let by_value = delete(DataContentType::EqualityDeletes, Some(vec![1]));
        let can_split = |format, columns, deletes| {
            let file = with_format(&file("a", 1, None), format);
            can_split(&with_columns_and_deletes(&file, columns, deletes).unwrap())
        };
        assert!(can_split(
            DataFileFormat::Avro,
            vec![1],
            vec![by_value.clone()]
        ));
        for (columns, deletes) in [
            (vec![RESERVED_FIELD_ID_POS], vec![]),
            (vec![RESERVED_FIELD_ID_ROW_ID], vec![]),
            (vec![1], vec![by_value, by_position]),
        ] {
            assert!(!can_split(
                DataFileFormat::Avro,
                columns.clone(),
                deletes.clone()
            ));
            assert!(can_split(DataFileFormat::Orc, columns, deletes));
        }
    }

    fn ranges(splits: &[FileScanTask]) -> Vec<(u64, u64)> {
        splits.iter().map(|s| (s.start(), s.length())).collect()
    }

    #[test]
    fn only_values_of_identity_partitions_can_be_missing() {
        let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
        let schema = IcebergSchema::builder().with_fields([Arc::new(id)]);
        let schema = Arc::new(schema.build().unwrap());
        for (transform, is_missing) in [
            (Transform::Identity, true),
            (Transform::Bucket(4), false),
            (Transform::Truncate(10), false),
        ] {
            let spec = PartitionSpec::builder(schema.clone());
            let spec = spec.add_partition_field("id", "part", transform).unwrap();
            let spec = Some(Arc::new(spec.build().unwrap()));
            assert_eq!(is_partition_value(spec.as_ref(), 1), is_missing);
            assert!(!is_partition_value(spec.as_ref(), 2));
        }
    }

    #[test]
    fn predicates_are_joined() {
        let fields = [
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)),
            NestedField::optional(3, "at", Type::Primitive(PrimitiveType::Timestamptz)),
            NestedField::optional(4, "cost", Type::decimal(15, 2).unwrap()),
        ];
        let schema = IcebergSchema::builder().with_fields(fields.map(Arc::new));
        let schema = Arc::new(schema.build().unwrap());
        let column = Reference::new;
        let name = column("name").starts_with(Datum::string("a"));
        let time = column("at").less_than(Datum::timestamptz_micros(5));
        let planned = [
            column("id").not_equal_to(Datum::long(3)),
            column("id").is_null().or(name.clone()),
            column("id").is_not_in([1, 2].map(Datum::long)).and(time),
            !name,
        ];
        let ids = column("id").is_in([4, 5].map(Datum::long));
        let costs = ["-1.50", "2.25"].map(|cost| Datum::decimal_from_str(cost).unwrap());
        let needed = ids.and(column("cost").is_in(costs));
        for planned in planned {
            let bind = |predicate: &Predicate| predicate.bind(schema.clone(), true).unwrap();
            let task = file("a", 1, Some(1));
            let task = with_schema(&task, schema.clone()).unwrap();
            let task = with_predicate(&task, Some(bind(&planned))).unwrap();
            let both = and_predicate(&task, needed.clone()).unwrap();
            assert_eq!(both.predicate(), Some(&bind(&planned.and(needed.clone()))));
        }
    }

    #[test]
    fn predicate_that_is_nested_too_deep_stays() {
        let check = || {
            let field = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
            let schema = IcebergSchema::builder().with_fields([Arc::new(field)]);
            let task = with_schema(&file("a", 1, None), Arc::new(schema.build().unwrap())).unwrap();
            let equal = |value| Reference::new("id").equal_to(Datum::long(value));
            let long = (0..2000).map(equal).reduce(Predicate::or).unwrap();
            let task = and_predicate(&task, long).unwrap();
            let same = and_predicate(&task, equal(1)).unwrap();
            assert!(same.predicate() == task.predicate());
        };
        // The library recurses over predicates.
        let thread = std::thread::Builder::new().stack_size(256 << 20);
        thread.spawn(check).unwrap().join().unwrap();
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
        let splits = IcebergSplits::try_new(files, 4, 1).unwrap();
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
    fn kept_groups_go_to_one_worker_each() {
        let groups = vec![
            vec![file("a", 5, None), file("b", 5, None)],
            vec![file("c", 7, None)],
            vec![],
            vec![file("d", 2, None), file("e", 2, None)],
        ];
        let splits = IcebergSplits::from_groups(groups).with_kept_groups();
        assert_eq!(splits.max_workers(), 3);
        let url = |name: &str| Url::parse(&format!("http://{}", name)).unwrap();
        let parts = splits.for_workers(&[url("x"), url("y")]);
        let names = |part: &IcebergSplits| {
            let groups = part.groups().iter();
            groups
                .map(|g| g.iter().map(|f| f.data_file_path()).collect::<String>())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&parts[0]), ["ab", "", "", ""]);
        assert_eq!(names(&parts[1]), ["", "c", "", "de"]);
    }

    #[test]
    fn unknown_and_empty_row_counts() {
        let rows = |files| IcebergSplits::try_new(files, 2, 1).unwrap().num_rows;
        assert_eq!(rows(vec![]), Precision::Exact(0));
        assert_eq!(rows(vec![file("a", 1, None)]), Precision::Absent);
        let empty = IcebergSplits::try_new(vec![], 2, 1).unwrap();
        assert_eq!(empty.partitioning().partition_count(), 1);
    }

    fn workers(names: &[&str]) -> Vec<Url> {
        let url = |n| Url::parse(&format!("http://{}:3001", n)).unwrap();
        names.iter().map(url).collect()
    }

    #[test]
    fn workers_share_the_splits() {
        let files = (0..20)
            .map(|i| file(&format!("f{}", i), (i + 1) * 10 * MB, Some(1)))
            .collect::<Vec<_>>();
        let splits = IcebergSplits::try_new(files, 4, 3).unwrap();
        let parts = splits.for_workers(&workers(&["a", "b", "c"]));
        assert_eq!(parts.len(), 3);
        let mut all = Vec::new();
        for part in &parts {
            assert_eq!(part.groups.len(), splits.groups.len());
            let share = part.total_size() as f64 / splits.total_size() as f64;
            assert!((0.2..0.4).contains(&share), "{}", share);
            all.extend(part.groups.iter().flatten().cloned());
        }
        let mut expected = splits.groups.concat();
        sort_splits(&mut all);
        sort_splits(&mut expected);
        assert_eq!(ranges(&all), ranges(&expected));

        // One split and many workers: the others have nothing to read, in as many partitions.
        let one = IcebergSplits::try_new(vec![file("a", MB, Some(1))], 4, 3).unwrap();
        let parts = one.for_workers(&workers(&["a", "b", "c"]));
        let sizes = parts.iter().map(|p| p.total_size()).collect::<Vec<_>>();
        assert_eq!(sizes.iter().sum::<u64>(), MB);
        assert!(parts.iter().all(|p| p.groups.len() == 1));
    }

    #[test]
    fn most_splits_stay_when_a_worker_is_added() {
        let files = (0..200)
            .map(|i| file(&format!("f{}", i), MB, Some(1)))
            .collect::<Vec<_>>();
        let owners = |names: &[&str]| {
            let workers = workers(names);
            let mut owners = std::collections::HashMap::new();
            for (worker, splits) in assign_to_workers(files.clone(), &workers)
                .iter()
                .enumerate()
            {
                for split in splits {
                    owners.insert(split.data_file_path().to_string(), workers[worker].clone());
                }
            }
            owners
        };
        let before = owners(&["a", "b", "c", "d"]);
        assert_eq!(before.len(), 200);
        // Listed in another order, which does not matter.
        let after = owners(&["d", "e", "a", "c", "b"]);
        let moved = before.iter().filter(|(f, w)| after[*f] != **w).count();
        assert!(moved < 90, "{} of 200 files moved", moved);
    }

    #[test]
    fn parts_of_large_files_stay_when_a_worker_is_added() {
        const BLOCK: u64 = 16 * MB;
        let files = (0..40).map(|i| file(&format!("f{}", i), 512 * MB, Some(1)));
        let files = files.collect::<Vec<_>>();
        let owners = |files: &[FileScanTask], names: &[&str]| {
            let workers = workers(names);
            let splits = IcebergSplits::try_new(files.to_vec(), 40, workers.len()).unwrap();
            let mut owners = std::collections::HashMap::new();
            for (worker, part) in splits.for_workers(&workers).iter().enumerate() {
                for split in part.groups.iter().flatten() {
                    // Splits start anywhere, so blocks are compared by where they begin.
                    let end = split.start() + split.length();
                    for block in split.start().div_ceil(BLOCK)..end.div_ceil(BLOCK) {
                        let key = (split.data_file_path().to_string(), block);
                        owners.insert(key, workers[worker].clone());
                    }
                }
            }
            (splits.len(), owners)
        };
        let (splits, before) = owners(&files, &["a", "b", "c", "d"]);
        let (more_splits, after) = owners(&files, &["a", "b", "c", "d", "e"]);
        assert_ne!(splits, more_splits);
        assert_eq!(before.len(), 40 * 32);
        let moved = before.iter().filter(|(b, w)| after[*b] != **w).count();
        assert!(moved * 100 < before.len() * 45, "{} blocks moved", moved);
    }
}
