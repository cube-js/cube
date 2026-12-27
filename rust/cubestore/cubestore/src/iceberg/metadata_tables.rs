//! Tables such as `orders$files` that describe an Iceberg table. The Iceberg library has a few of
//! them, and the rest are here. Their columns are named as in Trino.

use crate::iceberg::statistics::{to_scalar, Bounds};
use async_trait::async_trait;
use datafusion::arrow::array::{
    new_empty_array, ArrayRef, AsArray, Int32Array, Int64Array, Int64Builder, ListArray,
    MapBuilder, RecordBatch, RecordBatchOptions, StringArray, StringBuilder, StructArray,
    TimestampMillisecondArray,
};
use datafusion::arrow::compute::kernels::cmp::eq;
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{plan_err, ScalarValue};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::arrow::{schema_to_arrow_schema, type_to_arrow_type};
use iceberg::spec::{
    DataContentType, DataFile, Datum, Literal, ManifestContentType, ManifestEntryRef, ManifestFile,
    NestedFieldRef, PrimitiveLiteral, PrimitiveType, Schema as IcebergSchema, SnapshotRef,
    SnapshotReference, SnapshotRetention, TableMetadata, Transform, Type, MAIN_BRANCH,
};
use iceberg::table::Table;
use iceberg::util::snapshot::snapshot_id_as_of_time;
use iceberg_datafusion::to_datafusion_error;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Manifests take up to 8 MiB by default, and several times that once they're decoded.
const CONCURRENT_MANIFESTS: usize = 4;
/// Lists of manifests are small.
const CONCURRENT_MANIFEST_LISTS: usize = 16;
const BATCH_SIZE: usize = 1024;
/// Bytes to count for a partition, and for each of its columns.
const PARTITION_SIZE: usize = 256;

const PARTITION: &str = "partition";
const READABLE_METRICS: &str = "readable_metrics";
const DATA_FILE: &str = "data_file";

/// What `$files` tells about a file.
const FILE_COLUMNS: &[&str] = &[
    "content",
    "file_path",
    "file_format",
    "spec_id",
    PARTITION,
    "record_count",
    "file_size_in_bytes",
    "column_sizes",
    "value_counts",
    "null_value_counts",
    "nan_value_counts",
    "lower_bounds",
    "upper_bounds",
    "split_offsets",
    "equality_ids",
    "sort_order_id",
    "referenced_data_file",
    "first_row_id",
    "content_offset",
    "content_size_in_bytes",
];
/// What `$files` tells about the place of a file in the table.
const PLACE_COLUMNS: &[&str] = &[
    READABLE_METRICS,
    "added_snapshot_id",
    "file_sequence_number",
    "data_sequence_number",
    "pos",
    "manifest_location",
];
const ENTRY_COLUMNS: &[&str] = &[
    "status",
    "snapshot_id",
    "sequence_number",
    "file_sequence_number",
    DATA_FILE,
    READABLE_METRICS,
];

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MetadataTableKind {
    Files,
    Entries,
    AllEntries,
    Partitions,
    Refs,
    Properties,
    MetadataLogEntries,
    Manifests,
}

impl MetadataTableKind {
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "files" => Self::Files,
            "entries" => Self::Entries,
            "all_entries" => Self::AllEntries,
            "partitions" => Self::Partitions,
            "refs" => Self::Refs,
            "properties" => Self::Properties,
            "metadata_log_entries" => Self::MetadataLogEntries,
            "manifests" => Self::Manifests,
            _ => return None,
        })
    }

    fn is_of_one_snapshot(self) -> bool {
        matches!(self, Self::Files | Self::Entries | Self::Partitions)
    }
}

#[derive(Debug, Clone)]
pub struct MetadataTable {
    kind: MetadataTableKind,
    table: Table,
    /// The one to describe, if there is any and the table is about a single one.
    snapshot: Option<SnapshotRef>,
    layout: Arc<Layout>,
    schema: SchemaRef,
}

impl MetadataTable {
    pub fn try_new(kind: MetadataTableKind, table: Table) -> Result<Self> {
        let snapshot = table.metadata().current_snapshot().cloned();
        let schema = table.metadata().current_schema().clone();
        Self::with_snapshot(kind, table, snapshot, &schema)
    }

    /// The same for another snapshot.
    pub fn at(&self, snapshot: SnapshotRef) -> Result<Self> {
        if !self.kind.is_of_one_snapshot() {
            return plan_err!(
                "Only '$files', '$entries' and '$partitions' of the metadata tables can be read as of a version or time"
            );
        }
        let schema = snapshot.schema(self.table.metadata());
        let schema = schema.map_err(to_datafusion_error)?;
        Self::with_snapshot(self.kind, self.table.clone(), Some(snapshot), &schema)
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    fn with_snapshot(
        kind: MetadataTableKind,
        table: Table,
        snapshot: Option<SnapshotRef>,
        schema: &IcebergSchema,
    ) -> Result<Self> {
        let layout = Arc::new(Layout::try_new(table.metadata(), schema)?);
        // Types follow from what is built, so they are written down once.
        let columns: Vec<(String, ArrayRef)> = match kind {
            MetadataTableKind::Files => {
                let names = FILE_COLUMNS.iter().chain(PLACE_COLUMNS);
                layout.columns(names, &[])?
            }
            MetadataTableKind::Entries | MetadataTableKind::AllEntries => {
                layout.columns(ENTRY_COLUMNS, &[])?
            }
            MetadataTableKind::Partitions => layout.partition_columns(&[])?,
            MetadataTableKind::Refs => refs(table.metadata())?,
            MetadataTableKind::Properties => properties(table.metadata()),
            MetadataTableKind::MetadataLogEntries => metadata_log(&table),
            MetadataTableKind::Manifests => {
                let schema = table.inspect().manifests().schema();
                let schema = schema_to_arrow_schema(&schema).map_err(to_datafusion_error)?;
                let fields = schema.fields().iter();
                fields
                    .map(|field| (field.name().clone(), new_empty_array(field.data_type())))
                    .collect()
            }
        };
        let fields = columns
            .iter()
            .map(|(name, column)| Field::new(name, column.data_type().clone(), true))
            .collect::<Vec<_>>();
        Ok(Self {
            kind,
            table,
            snapshot,
            layout,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    fn snapshots(&self) -> Vec<SnapshotRef> {
        if self.kind == MetadataTableKind::AllEntries {
            self.table.metadata().snapshots().cloned().collect()
        } else {
            self.snapshot.iter().cloned().collect()
        }
    }
}

#[async_trait]
impl TableProvider for MetadataTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema.clone(),
        };
        let rows = Arc::new(MetadataRows {
            table: self.clone(),
            schema: schema.clone(),
        });
        let scan = StreamingTableExec::try_new(schema, vec![rows], None, [], false, limit)?;
        Ok(Arc::new(scan))
    }
}

/// Reads some columns of a metadata table.
#[derive(Debug)]
struct MetadataRows {
    table: MetadataTable,
    schema: SchemaRef,
}

impl PartitionStream for MetadataRows {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let MetadataTable {
            kind,
            table,
            layout,
            ..
        } = self.table.clone();
        let schema = self.schema.clone();
        let batches = match kind {
            MetadataTableKind::Files
            | MetadataTableKind::Entries
            | MetadataTableKind::AllEntries => {
                let is_file = kind == MetadataTableKind::Files;
                read_entries(table, self.table.snapshots())
                    .map_ok(move |mut entries| {
                        entries.retain(|entry| !is_file || entry.entry.is_alive());
                        let (layout, schema) = (layout.clone(), schema.clone());
                        let chunks = entries.len().div_ceil(BATCH_SIZE);
                        futures::stream::iter(0..chunks).map(move |chunk| {
                            let rest = &entries[chunk * BATCH_SIZE..];
                            let rows = &rest[..rest.len().min(BATCH_SIZE)];
                            let names = schema.fields().iter().map(|field| field.name());
                            to_batch(&schema, rows.len(), layout.columns(names, rows)?)
                        })
                    })
                    .try_flatten()
                    .boxed()
            }
            MetadataTableKind::Partitions => {
                let entries = read_entries(table, self.table.snapshots());
                let batch = async move {
                    let held = MemoryConsumer::new("partitions of an iceberg table");
                    let held = held.register(context.memory_pool());
                    let size = PARTITION_SIZE * (1 + layout.data.len());
                    let partitions = summarize(entries, &layout, || held.try_grow(size)).await?;
                    let columns = layout.partition_columns(&partitions)?;
                    to_batch(&schema, partitions.len(), columns)
                };
                futures::stream::once(batch).boxed()
            }
            MetadataTableKind::Manifests => {
                let batches = async move { table.inspect().manifests().scan().await };
                futures::stream::once(batches)
                    .try_flatten()
                    .map_err(to_datafusion_error)
                    .and_then(move |batch| {
                        let columns = manifest_columns(&batch);
                        let batch = columns
                            .and_then(|columns| to_batch(&schema, batch.num_rows(), columns));
                        futures::future::ready(batch)
                    })
                    .boxed()
            }
            MetadataTableKind::Refs
            | MetadataTableKind::Properties
            | MetadataTableKind::MetadataLogEntries => {
                let columns = match kind {
                    MetadataTableKind::Refs => refs(table.metadata()),
                    MetadataTableKind::Properties => Ok(properties(table.metadata())),
                    _ => Ok(metadata_log(&table)),
                };
                let batch = columns.and_then(|columns| {
                    let rows = columns.first().map_or(0, |(_, column)| column.len());
                    to_batch(&schema, rows, columns)
                });
                futures::stream::iter([batch]).boxed()
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

/// The library counts the files of each manifest as both data files and delete files, but a
/// manifest has only one of them.
fn manifest_columns(batch: &RecordBatch) -> Result<Vec<(String, ArrayRef)>> {
    let content = batch.column_by_name("content").ok_or_else(|| {
        DataFusionError::Internal("Manifests of an Iceberg table lack their content".to_string())
    })?;
    let content = content.as_primitive::<Int32Type>();
    let none = Int32Array::new_scalar(0);
    let schema = batch.schema();
    let columns = schema.fields().iter().zip(batch.columns());
    let columns = columns.map(|(field, column)| {
        let name = field.name();
        let counted = if name.ends_with("_data_files_count") {
            ManifestContentType::Data
        } else if name.ends_with("_delete_files_count") {
            ManifestContentType::Deletes
        } else {
            return Ok((name.clone(), column.clone()));
        };
        let has_them = eq(content, &Int32Array::new_scalar(counted as i32))?;
        Ok((name.clone(), zip(&has_them, column, &none)?))
    });
    columns.collect()
}

/// Takes the columns of `schema` from `columns`, which can have more.
fn to_batch(
    schema: &SchemaRef,
    rows: usize,
    columns: Vec<(String, ArrayRef)>,
) -> Result<RecordBatch> {
    let mut columns = columns.into_iter().collect::<HashMap<_, _>>();
    let columns = schema.fields().iter().map(|field| {
        columns.remove(field.name()).ok_or_else(|| {
            DataFusionError::Internal(format!("Metadata table lacks column {}", field.name()))
        })
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

/// A file in a manifest.
struct ListedFile {
    entry: ManifestEntryRef,
    manifest: Arc<ManifestFile>,
    position: i64,
}

impl ListedFile {
    fn file(&self) -> &DataFile {
        self.entry.data_file()
    }
}

/// Entries of all manifests of the snapshots, each manifest once.
fn read_entries(
    table: Table,
    snapshots: Vec<SnapshotRef>,
) -> impl Stream<Item = Result<Vec<ListedFile>>> + Send {
    let manifests = async move {
        let lists = futures::stream::iter(snapshots).map(|snapshot| {
            let table = table.clone();
            async move { table.manifest_list_reader(&snapshot).load().await }
        });
        let mut lists = lists.buffered(CONCURRENT_MANIFEST_LISTS);
        let mut seen = HashSet::new();
        let mut manifests = Vec::new();
        while let Some(list) = lists.try_next().await? {
            let new = list.consume_entries().into_iter();
            manifests.extend(new.filter(|m| seen.insert(m.manifest_path.clone())));
        }
        drop(lists);
        let read = futures::stream::iter(manifests).map(move |manifest| {
            let table = table.clone();
            async move {
                let entries = table.manifest_reader().read(&manifest).await?;
                let manifest = Arc::new(manifest);
                let files = entries.into_parts().0.into_iter().zip(0..);
                let files = files.map(|(entry, position)| ListedFile {
                    entry,
                    manifest: manifest.clone(),
                    position,
                });
                Ok(files.collect())
            }
        });
        Ok::<_, iceberg::Error>(read.buffered(CONCURRENT_MANIFESTS))
    };
    futures::stream::once(manifests)
        .try_flatten()
        .map_err(to_datafusion_error)
}

/// What the types of columns depend on.
#[derive(Debug)]
struct Layout {
    /// Fields of all partition specs.
    partition: Vec<TypedField>,
    /// Ids of the partition fields in each spec, in the order of the values.
    specs: HashMap<i32, Vec<i32>>,
    /// Columns of the table that `$partitions` describes.
    data: Vec<TypedField>,
    schema: IcebergSchema,
}

#[derive(Debug)]
struct TypedField {
    id: i32,
    name: String,
    from: PrimitiveType,
    to: DataType,
}

impl TypedField {
    /// `None` for nested fields.
    fn of(field: &NestedFieldRef) -> Option<Result<Self>> {
        let Type::Primitive(from) = field.field_type.as_ref() else {
            return None;
        };
        let to = type_to_arrow_type(&field.field_type).map_err(to_datafusion_error);
        Some(to.map(|to| Self {
            id: field.id,
            name: field.name.clone(),
            from: from.clone(),
            to,
        }))
    }

    /// Files keep values in the type that the column had when they were written.
    fn value(&self, value: &PrimitiveLiteral) -> Option<ScalarValue> {
        let from = match (value, &self.from) {
            // Days, from when the column was a date.
            (PrimitiveLiteral::Int(_), PrimitiveType::Timestamp | PrimitiveType::TimestampNs) => {
                &PrimitiveType::Date
            }
            (_, from) => from,
        };
        to_scalar(value, from)?.cast_to(&self.to).ok()
    }
}

impl Layout {
    fn try_new(metadata: &TableMetadata, schema: &IcebergSchema) -> Result<Self> {
        // Has the columns of old specs too, unless `schema` lacks them.
        let partition = metadata
            .unified_partition_type(schema)
            .map_err(to_datafusion_error)?;
        let fields = |fields: &[NestedFieldRef]| {
            let fields = fields.iter().filter_map(TypedField::of);
            fields.collect::<Result<Vec<_>>>()
        };
        let mut data = fields(schema.as_struct().fields())?;
        let spec = metadata.default_partition_spec();
        let is_partition = |id: i32| {
            spec.fields()
                .iter()
                .any(|f| f.transform == Transform::Identity && f.source_id == id)
        };
        data.retain(|field| !is_partition(field.id));
        Ok(Self {
            partition: fields(partition.fields())?,
            specs: metadata
                .partition_specs_iter()
                .map(|spec| {
                    let ids = spec.fields().iter().map(|field| field.field_id);
                    (spec.spec_id(), ids.collect())
                })
                .collect(),
            data,
            schema: schema.clone(),
        })
    }

    /// Values of a file by the fields of `partition`.
    fn partition_of(&self, file: &ListedFile) -> Vec<Option<ScalarValue>> {
        let ids = self.specs.get(&file.manifest.partition_spec_id);
        let values = ids
            .into_iter()
            .flatten()
            .zip(file.file().partition().iter());
        let values = values.collect::<HashMap<_, _>>();
        let value = |field: &TypedField| match values.get(&field.id) {
            Some(Some(Literal::Primitive(value))) => field.value(value),
            _ => None,
        };
        self.partition.iter().map(value).collect()
    }

    fn partitions(&self, rows: &[&Vec<Option<ScalarValue>>]) -> Result<ArrayRef> {
        let fields = self.partition.iter().enumerate().map(|(i, field)| {
            let values = rows.iter().map(|row| row[i].clone());
            Ok((field.name.clone(), to_array(values, &field.to)?))
        });
        to_struct(fields.collect::<Result<Vec<_>>>()?)
    }

    fn columns(
        &self,
        names: impl IntoIterator<Item = impl AsRef<str>>,
        rows: &[ListedFile],
    ) -> Result<Vec<(String, ArrayRef)>> {
        let names = names.into_iter();
        names
            // There is no type without fields to give it.
            .filter(|name| name.as_ref() != PARTITION || !self.partition.is_empty())
            .map(|name| {
                let name = name.as_ref();
                Ok((name.to_string(), self.column(name, rows)?))
            })
            .collect()
    }

    /// A column of `$files` or `$entries`.
    fn column(&self, name: &str, rows: &[ListedFile]) -> Result<ArrayRef> {
        let long = |get: &dyn Fn(&ListedFile) -> Option<i64>| -> ArrayRef {
            Arc::new(rows.iter().map(get).collect::<Int64Array>())
        };
        let int = |get: &dyn Fn(&ListedFile) -> Option<i32>| -> ArrayRef {
            Arc::new(rows.iter().map(get).collect::<Int32Array>())
        };
        let text = |get: &dyn Fn(&ListedFile) -> Option<String>| -> ArrayRef {
            Arc::new(rows.iter().map(get).collect::<StringArray>())
        };
        let counts = |get: &dyn Fn(&DataFile) -> &HashMap<i32, u64>| {
            let mut builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
            for row in rows {
                for (id, count) in get(row.file()).iter().collect::<BTreeMap<_, _>>() {
                    builder.keys().append_value(id.to_string());
                    builder.values().append_value(*count as i64);
                }
                builder.append(true)?;
            }
            Ok::<ArrayRef, DataFusionError>(Arc::new(builder.finish()))
        };
        let bounds = |get: &dyn Fn(&DataFile) -> &HashMap<i32, Datum>| {
            let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
            for row in rows {
                for (id, bound) in get(row.file()).iter().collect::<BTreeMap<_, _>>() {
                    builder.keys().append_value(id.to_string());
                    builder.values().append_option(bound_text(bound));
                }
                builder.append(true)?;
            }
            Ok::<ArrayRef, DataFusionError>(Arc::new(builder.finish()))
        };
        Ok(match name {
            "content" => int(&|row| Some(row.file().content_type() as i32)),
            "file_path" => text(&|row| Some(row.file().file_path().to_string())),
            "file_format" => text(&|row| Some(row.file().file_format().to_string().to_uppercase())),
            "spec_id" => int(&|row| Some(row.manifest.partition_spec_id)),
            PARTITION => {
                let values = rows.iter().map(|row| self.partition_of(row));
                let values = values.collect::<Vec<_>>();
                self.partitions(&values.iter().collect::<Vec<_>>())?
            }
            "record_count" => long(&|row| Some(row.file().record_count() as i64)),
            "file_size_in_bytes" => long(&|row| Some(row.file().file_size_in_bytes() as i64)),
            "column_sizes" => counts(&|file| file.column_sizes())?,
            "value_counts" => counts(&|file| file.value_counts())?,
            "null_value_counts" => counts(&|file| file.null_value_counts())?,
            "nan_value_counts" => counts(&|file| file.nan_value_counts())?,
            "lower_bounds" => bounds(&|file| file.lower_bounds())?,
            "upper_bounds" => bounds(&|file| file.upper_bounds())?,
            "split_offsets" => {
                let offsets = rows.iter().map(|row| row.file().split_offsets());
                let offsets = offsets.map(|all| all.map(|all| all.iter().map(|n| Some(*n))));
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(offsets))
            }
            "equality_ids" => {
                let ids = rows.iter().map(|row| row.file().equality_ids());
                let ids = ids.map(|ids| ids.map(|ids| ids.into_iter().map(Some)));
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(ids))
            }
            "sort_order_id" => int(&|row| row.file().sort_order_id()),
            "referenced_data_file" => text(&|row| row.file().referenced_data_file()),
            "first_row_id" => long(&|row| row.file().first_row_id()),
            "content_offset" => long(&|row| row.file().content_offset()),
            "content_size_in_bytes" => long(&|row| row.file().content_size_in_bytes()),
            READABLE_METRICS => text(&|row| Some(self.readable_metrics(row.file()))),
            "added_snapshot_id" | "snapshot_id" => long(&|row| row.entry.snapshot_id()),
            "file_sequence_number" => long(&|row| row.entry.file_sequence_number),
            "data_sequence_number" | "sequence_number" => long(&|row| row.entry.sequence_number()),
            "pos" => long(&|row| Some(row.position)),
            "manifest_location" => text(&|row| Some(row.manifest.manifest_path.clone())),
            "status" => int(&|row| Some(row.entry.status() as i32)),
            DATA_FILE => to_struct(self.columns(FILE_COLUMNS, rows)?)?,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "Unknown column {} of a metadata table",
                    name
                )))
            }
        })
    }

    /// Statistics of a file as JSON, by the names of columns.
    fn readable_metrics(&self, file: &DataFile) -> String {
        let ids = file.column_sizes().keys().chain(file.value_counts().keys());
        let names = ids.filter_map(|id| Some((self.schema.name_by_field_id(*id)?, id)));
        let metrics = names.map(|(name, id)| {
            let bound = |bounds: &HashMap<i32, Datum>| bounds.get(id).and_then(bound_json);
            let metrics = serde_json::json!({
                "column_size": file.column_sizes().get(id),
                "value_count": file.value_counts().get(id),
                "null_value_count": file.null_value_counts().get(id),
                "nan_value_count": file.nan_value_counts().get(id),
                "lower_bound": bound(file.lower_bounds()),
                "upper_bound": bound(file.upper_bounds()),
            });
            (name.to_string(), metrics)
        });
        serde_json::Value::Object(metrics.collect()).to_string()
    }

    fn partition_columns(&self, rows: &[Partition]) -> Result<Vec<(String, ArrayRef)>> {
        let count = |name: &str, get: fn(&Partition) -> u64| {
            let values = rows.iter().map(|row| get(row) as i64);
            let values: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
            (name.to_string(), values)
        };
        let mut columns = Vec::new();
        if !self.partition.is_empty() {
            let values = rows.iter().map(|row| &row.values).collect::<Vec<_>>();
            columns.push((PARTITION.to_string(), self.partitions(&values)?));
        }
        columns.extend([
            count("record_count", |row| row.data.records),
            count("file_count", |row| row.data.files),
            count("total_size", |row| row.size),
            count("position_delete_record_count", |row| {
                row.position_deletes.records
            }),
            count("position_delete_file_count", |row| {
                row.position_deletes.files
            }),
            count("equality_delete_record_count", |row| {
                row.equality_deletes.records
            }),
            count("equality_delete_file_count", |row| {
                row.equality_deletes.files
            }),
        ]);
        let ranges = self.data.iter().enumerate().map(|(i, field)| {
            let bound = |is_max: bool| {
                let values = rows.iter().map(|row| match &row.columns.get(i)?.range {
                    Range::Between(min, max) => Some(if is_max { max } else { min }.clone()),
                    _ => None,
                });
                to_array(values, &field.to)
            };
            let count = |get: fn(&ColumnRange) -> Option<u64>| -> ArrayRef {
                let values = rows.iter().map(|row| get(row.columns.get(i)?));
                Arc::new(values.map(|n| n.map(|n| n as i64)).collect::<Int64Array>())
            };
            let range = to_struct(vec![
                ("min".to_string(), bound(false)?),
                ("max".to_string(), bound(true)?),
                ("null_count".to_string(), count(|column| column.nulls)),
                ("nan_count".to_string(), count(|column| column.nans)),
            ]);
            Ok((field.name.clone(), range?))
        });
        let ranges = ranges.collect::<Result<Vec<_>>>()?;
        if !ranges.is_empty() {
            columns.push(("data".to_string(), to_struct(ranges)?));
        }
        Ok(columns)
    }
}

#[derive(Default)]
struct FileCount {
    files: u64,
    records: u64,
}

/// A row of `$partitions`.
#[derive(Default)]
struct Partition {
    values: Vec<Option<ScalarValue>>,
    data: FileCount,
    position_deletes: FileCount,
    equality_deletes: FileCount,
    /// Bytes of the data files.
    size: u64,
    /// By the fields of `Layout::data`. Empty if there are only delete files.
    columns: Vec<ColumnRange>,
}

/// A column in the data files of a partition. `None` stands for what a file doesn't tell.
struct ColumnRange {
    nulls: Option<u64>,
    nans: Option<u64>,
    range: Range,
}

/// In the type that the column has now, so that files written before it changed compare.
enum Range {
    Unknown,
    OnlyNulls,
    Between(ScalarValue, ScalarValue),
}

impl ColumnRange {
    fn of_file(file: &DataFile, field: &TypedField) -> Self {
        let range = match Bounds::of_file(file, field.id) {
            Some(Bounds::OnlyNulls) => Range::OnlyNulls,
            Some(Bounds::Between(min, max)) => {
                match (field.value(min.literal()), field.value(max.literal())) {
                    (Some(min), Some(max)) => Range::Between(min, max),
                    _ => Range::Unknown,
                }
            }
            None => Range::Unknown,
        };
        Self {
            nulls: file.null_value_counts().get(&field.id).copied(),
            nans: file.nan_value_counts().get(&field.id).copied(),
            range,
        }
    }

    fn merge(self, other: Self) -> Self {
        let add = |a: Option<u64>, b: Option<u64>| Some(a? + b?);
        Self {
            nulls: add(self.nulls, other.nulls),
            nans: add(self.nans, other.nans),
            range: self.range.merge(other.range),
        }
    }
}

impl Range {
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::OnlyNulls, range) | (range, Self::OnlyNulls) => range,
            (Self::Between(min, max), Self::Between(other_min, other_max)) => Self::Between(
                if other_min < min { other_min } else { min },
                if other_max > max { other_max } else { max },
            ),
        }
    }
}

/// Adds up the files of each partition. Calls `reserve` before it adds a partition.
async fn summarize(
    entries: impl Stream<Item = Result<Vec<ListedFile>>>,
    layout: &Layout,
    reserve: impl Fn() -> Result<()>,
) -> Result<Vec<Partition>> {
    let mut entries = std::pin::pin!(entries);
    let mut partitions = Vec::<Partition>::new();
    let mut places = HashMap::new();
    while let Some(entries) = entries.try_next().await? {
        for listed in entries.iter().filter(|listed| listed.entry.is_alive()) {
            let values = layout.partition_of(listed);
            let place = match places.get(&values) {
                Some(place) => *place,
                None => {
                    reserve()?;
                    places.insert(values.clone(), partitions.len());
                    partitions.push(Partition {
                        values,
                        ..Default::default()
                    });
                    partitions.len() - 1
                }
            };
            let partition = &mut partitions[place];
            let file = listed.file();
            let count = match file.content_type() {
                DataContentType::Data => &mut partition.data,
                DataContentType::PositionDeletes => &mut partition.position_deletes,
                DataContentType::EqualityDeletes => &mut partition.equality_deletes,
            };
            count.files += 1;
            count.records += file.record_count();
            if file.content_type() != DataContentType::Data {
                continue;
            }
            partition.size += file.file_size_in_bytes();
            let fields = layout.data.iter();
            let columns = fields.map(|field| ColumnRange::of_file(file, field));
            let known = std::mem::take(&mut partition.columns);
            partition.columns = if known.is_empty() {
                columns.collect()
            } else {
                let both = known.into_iter().zip(columns);
                both.map(|(known, column)| known.merge(column)).collect()
            };
        }
    }
    Ok(partitions)
}

fn to_array(
    values: impl Iterator<Item = Option<ScalarValue>>,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let null = ScalarValue::try_from(data_type)?;
    let values = values.map(|value| value.unwrap_or_else(|| null.clone()));
    let mut values = values.peekable();
    if values.peek().is_none() {
        return Ok(new_empty_array(data_type));
    }
    ScalarValue::iter_to_array(values)
}

fn to_struct(columns: Vec<(String, ArrayRef)>) -> Result<ArrayRef> {
    let columns = columns.into_iter().map(|(name, column)| {
        let field = Field::new(name, column.data_type().clone(), true);
        (Arc::new(field), column)
    });
    Ok(Arc::new(StructArray::from(columns.collect::<Vec<_>>())))
}

/// `None` for values that have no text, such as dates out of the range of the calendar.
fn bound_text(bound: &Datum) -> Option<String> {
    match bound.literal() {
        PrimitiveLiteral::String(text) => Some(text.clone()),
        PrimitiveLiteral::UInt128(id) => Some(uuid::Uuid::from_u128(*id).to_string()),
        PrimitiveLiteral::Binary(bytes) => Some(hex::encode(bytes)),
        value => match to_scalar(value, bound.data_type())?.cast_to(&DataType::Utf8) {
            Ok(ScalarValue::Utf8(text)) => text,
            _ => None,
        },
    }
}

fn bound_json(bound: &Datum) -> Option<serde_json::Value> {
    let value = match (bound.literal(), bound.data_type()) {
        (PrimitiveLiteral::Boolean(value), _) => Some((*value).into()),
        (PrimitiveLiteral::Int(value), PrimitiveType::Int) => Some((*value).into()),
        (PrimitiveLiteral::Long(value), PrimitiveType::Long) => Some((*value).into()),
        _ => None,
    };
    value.or_else(|| bound_text(bound).map(Into::into))
}

fn refs(metadata: &TableMetadata) -> Result<Vec<(String, ArrayRef)>> {
    // The library has no other way to list them.
    let json = serde_json::to_value(metadata).map_err(|e| DataFusionError::External(e.into()))?;
    let mut refs: BTreeMap<String, SnapshotReference> = match json.get("refs") {
        Some(refs) => {
            serde_json::from_value(refs.clone()).map_err(|e| DataFusionError::External(e.into()))?
        }
        None => BTreeMap::new(),
    };
    // Tables of the first format version have only this one, and don't store it.
    if let (true, Some(current)) = (refs.is_empty(), metadata.current_snapshot_id()) {
        let main = SnapshotReference::new(current, SnapshotRetention::branch(None, None, None));
        refs.insert(MAIN_BRANCH.to_string(), main);
    }
    let retention = refs.values().map(|reference| match &reference.retention {
        SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            max_ref_age_ms,
        } => (
            *max_ref_age_ms,
            *min_snapshots_to_keep,
            *max_snapshot_age_ms,
        ),
        SnapshotRetention::Tag { max_ref_age_ms } => (*max_ref_age_ms, None, None),
    });
    let retention = retention.collect::<Vec<_>>();
    let types = refs.values().map(|reference| match reference.is_branch() {
        true => "BRANCH",
        false => "TAG",
    });
    let ids = refs.values().map(|reference| reference.snapshot_id);
    let ages = retention.iter().map(|(age, _, _)| *age);
    let kept = retention.iter().map(|(_, kept, _)| *kept);
    let snapshot_ages = retention.iter().map(|(_, _, age)| *age);
    Ok(named([
        ("name", Arc::new(StringArray::from_iter_values(refs.keys()))),
        ("type", Arc::new(StringArray::from_iter_values(types))),
        ("snapshot_id", Arc::new(Int64Array::from_iter_values(ids))),
        (
            "max_reference_age_in_ms",
            Arc::new(ages.collect::<Int64Array>()),
        ),
        (
            "min_snapshots_to_keep",
            Arc::new(kept.collect::<Int32Array>()),
        ),
        (
            "max_snapshot_age_in_ms",
            Arc::new(snapshot_ages.collect::<Int64Array>()),
        ),
    ]))
}

fn properties(metadata: &TableMetadata) -> Vec<(String, ArrayRef)> {
    let properties = metadata.properties().iter().collect::<BTreeMap<_, _>>();
    named([
        (
            "key",
            Arc::new(StringArray::from_iter_values(properties.keys())),
        ),
        (
            "value",
            Arc::new(StringArray::from_iter_values(properties.values())),
        ),
    ])
}

/// Metadata files of the table, the current one last.
fn metadata_log(table: &Table) -> Vec<(String, ArrayRef)> {
    let metadata = table.metadata();
    let log = metadata.metadata_log().iter();
    let log = log.map(|entry| (entry.timestamp_ms, entry.metadata_file.as_str()));
    let current = table.metadata_location();
    let current = current.map(|file| (metadata.last_updated_ms(), file));
    let log = log.chain(current).collect::<Vec<_>>();
    let ids = log.iter().map(|(time, _)| {
        // Fails for files that are older than the first snapshot.
        snapshot_id_as_of_time(&table.metadata_ref(), *time).ok()
    });
    let ids = ids.collect::<Vec<_>>();
    // Snapshots that expired are only known by their ids.
    let snapshots = ids.iter().map(|id| metadata.snapshot_by_id((*id)?));
    let snapshots = snapshots.collect::<Vec<_>>();
    let times = log.iter().map(|(time, _)| *time);
    let files = log.iter().map(|(_, file)| *file);
    let schemas = snapshots.iter().map(|snapshot| (*snapshot)?.schema_id());
    let sequence = snapshots.iter().map(|s| Some((*s)?.sequence_number()));
    named([
        (
            "timestamp",
            Arc::new(TimestampMillisecondArray::from_iter_values(times).with_timezone("+00:00")),
        ),
        ("file", Arc::new(StringArray::from_iter_values(files))),
        (
            "latest_snapshot_id",
            Arc::new(ids.iter().copied().collect::<Int64Array>()),
        ),
        (
            "latest_schema_id",
            Arc::new(schemas.collect::<Int32Array>()),
        ),
        (
            "latest_sequence_number",
            Arc::new(sequence.collect::<Int64Array>()),
        ),
    ])
}

fn named<const N: usize>(columns: [(&str, ArrayRef); N]) -> Vec<(String, ArrayRef)> {
    let columns = columns.into_iter();
    columns
        .map(|(name, column)| (name.to_string(), column))
        .collect()
}
