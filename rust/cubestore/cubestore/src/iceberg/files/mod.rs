//! Reads data files that are not Parquet, those of Hive tables, and applies delete files of every
//! format.

mod avro;
mod columns;
mod deletes;
mod hive_parquet;
mod orc;
mod orc_statistics;
mod source;
#[cfg(test)]
mod tests;

use crate::iceberg::files::columns::{ColumnMapper, ColumnValue, FileColumn};
use crate::iceberg::files::deletes::{DeleteFiles, RowFilter};
use crate::iceberg::files::hive_parquet::HiveFile;
use crate::iceberg::splits::{can_split, is_partition_value, with_columns_and_deletes};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::{exec_datafusion_err, exec_err, not_impl_err};
use datafusion::error::Result;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::prelude::SessionConfig;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{type_to_arrow_type, ArrowReader, ArrowReaderBuilder};
use iceberg::expr::BoundPredicate;
use iceberg::io::FileIO;
use iceberg::metadata_columns::{
    is_metadata_field, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_FILE,
    RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_POS,
    RESERVED_FIELD_ID_ROW_ID, RESERVED_FIELD_ID_SPEC_ID,
};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataContentType, DataFileFormat, Literal, NameMapping, NestedFieldRef, PrimitiveLiteral,
    StructType, Transform,
};
use iceberg_datafusion::to_datafusion_error;
use std::fmt::Formatter;
use std::ops::Range;
use std::sync::Arc;

pub use hive_parquet::{count_rows, is_lost_file};
pub use source::FileSource;

pub type BatchStream = BoxStream<'static, Result<RecordBatch>>;

/// Opens files by their format. Shared by the partitions of a scan, as are the delete files that
/// it has loaded.
#[derive(Clone)]
pub struct FileReader {
    file_io: FileIO,
    parquet: ArrowReader,
    deletes: Arc<DeleteFiles>,
    batch_size: usize,
    /// Whether the files are of a Hive table, and not of an Iceberg table.
    is_of_hive: bool,
}

impl std::fmt::Debug for FileReader {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.debug_struct("FileReader").finish_non_exhaustive()
    }
}

impl FileReader {
    pub fn new(config: &SessionConfig, file_io: FileIO, parquet: ArrowReaderBuilder) -> Self {
        let parquet = parquet
            .with_batch_size(config.batch_size())
            .with_row_selection_enabled(config.options().execution.parquet.enable_page_index)
            // Partitions already read at the same time.
            .with_data_file_concurrency_limit(1)
            .build();
        Self {
            deletes: Arc::new(DeleteFiles::new(file_io.clone(), config.batch_size())),
            file_io,
            parquet,
            batch_size: config.batch_size(),
            is_of_hive: false,
        }
    }

    pub fn of_hive(&self) -> Self {
        Self {
            is_of_hive: true,
            ..self.clone()
        }
    }

    pub fn is_of_hive(&self) -> bool {
        self.is_of_hive
    }

    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// The rows of a split that are not deleted, with the columns it asks for. `schema` is that
    /// of the scan. Delete files take from `memory`.
    pub async fn open(
        &self,
        split: FileScanTask,
        schema: &SchemaRef,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<BatchStream> {
        let path = split.data_file_path().to_string();
        if self.is_of_hive {
            return self.open_hive(split, schema, memory).await;
        }
        let opened = match split.data_file_format() {
            DataFileFormat::Parquet => {
                let batches = self.open_parquet(split, memory).await;
                batches.map(|batches| with_plain_sequence_numbers(batches, schema))
            }
            DataFileFormat::Avro | DataFileFormat::Orc => {
                self.open_other(split, schema, memory).await
            }
            format => exec_err!("Data files can't have the format {}", format),
        };
        let context = move |e: datafusion::error::DataFusionError| {
            e.context(format!("Can't read the data file {}", path))
        };
        match opened {
            Ok(batches) => Ok(batches.map_err(context).boxed()),
            Err(e) => Err(context(e)),
        }
    }

    async fn open_hive(
        &self,
        split: FileScanTask,
        schema: &SchemaRef,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<BatchStream> {
        let file = HiveFile::new(&self.file_io, &split);
        match self.open_other(split, schema, memory).await {
            Ok(batches) => Ok(batches
                .or_else(move |e| {
                    let file = file.clone();
                    async move { Err(file.explain(e).await) }
                })
                .boxed()),
            Err(e) => Err(file.explain(e).await),
        }
    }

    async fn open_parquet(
        &self,
        split: FileScanTask,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<BatchStream> {
        // Its reader takes care of the deletes in formats that it knows. But it compares a column
        // that the file lacks as null, even if it has a default or the value of the partition.
        let has_other_value = |id: &i32| {
            let field = split.schema().field_by_id(*id);
            field.is_some_and(|f| f.initial_default.is_some())
                || is_partition_value(split.partition_spec(), *id)
        };
        let (own, others): (Vec<_>, Vec<_>) = split.deletes().iter().cloned().partition(|d| {
            matches!(
                d.file_format(),
                DataFileFormat::Parquet | DataFileFormat::Puffin
            ) && !d
                .equality_ids()
                .unwrap_or_default()
                .iter()
                .any(has_other_value)
        });
        if others.is_empty() {
            return self.read_parquet(split);
        }
        let columns = split.project_field_ids().len();
        let field_ids = with_columns_for_deletes(split.project_field_ids(), &others);
        let filter = self
            .deletes
            .load(&split, &others, &field_ids, memory)
            .await?;
        let split = with_columns_and_deletes(&split, field_ids, own)?;
        Ok(filter_rows(self.read_parquet(split)?, filter, columns))
    }

    fn read_parquet(&self, split: FileScanTask) -> Result<BatchStream> {
        let split = futures::stream::iter([Ok(split)]).boxed();
        let result = self.parquet.clone().read(split);
        let batches = result.map_err(to_datafusion_error)?.stream();
        Ok(batches.map_err(to_datafusion_error).boxed())
    }

    async fn open_other(
        &self,
        split: FileScanTask,
        schema: &SchemaRef,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<BatchStream> {
        if split.key_metadata().is_some() {
            return not_impl_err!("Only Parquet files can be encrypted");
        }
        if split.start() > 0 && !can_split(&split) {
            return exec_err!("The positions of rows in a part of the file are not known");
        }
        let columns = split.project_field_ids().len();
        let field_ids = with_columns_for_deletes(split.project_field_ids(), split.deletes());
        let values = field_ids
            .iter()
            .map(|id| column_value(&split, *id))
            .collect::<Result<Vec<_>>>()?;
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
        for id in &field_ids[columns..] {
            fields.push(Arc::new(arrow_field(&split, *id)?));
        }
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());

        let request = FileRequest {
            range: split.start()..split.start().saturating_add(split.length()),
            fields: fields_to_read(&values),
            field_ids: values.iter().filter_map(ColumnValue::field_id).collect(),
            name_mapping: split.name_mapping().cloned(),
            table: split.schema().as_struct().clone(),
            predicate: split.predicate().cloned(),
            batch_size: self.batch_size,
        };
        let (path, size) = (split.data_file_path(), split.file_size_in_bytes());
        let file = async {
            if self.is_of_hive {
                let version = split.data_sequence_number();
                let source = FileSource::open_version(&self.file_io, path, size, version);
                return hive_parquet::open(source.await?, request).await;
            }
            let source = FileSource::open(&self.file_io, path, size).await?;
            open_file(source, split.data_file_format(), request).await
        };
        let filter = self
            .deletes
            .load(&split, split.deletes(), &field_ids, memory);
        let (file, filter) = futures::try_join!(file, filter)?;
        let batches = file.map(Arc::new(schema), values);
        Ok(filter_rows(batches, filter, columns))
    }
}

/// Removes deleted rows, and the columns after the first ones.
fn filter_rows(batches: BatchStream, filter: RowFilter, columns: usize) -> BatchStream {
    let columns = (0..columns).collect::<Vec<_>>();
    batches
        .and_then(move |batch| {
            let batch = filter.apply(batch);
            let batch = batch.and_then(|b| Ok(b.project(&columns)?));
            futures::future::ready(batch)
        })
        .try_filter(|batch| futures::future::ready(batch.num_rows() > 0))
        .boxed()
}

/// Adds the columns that tell which rows are deleted.
fn with_columns_for_deletes(field_ids: &[i32], deletes: &[FileScanTaskDeleteFile]) -> Vec<i32> {
    let mut result = field_ids.to_vec();
    for delete in deletes {
        let ids = match delete.file_type() {
            DataContentType::EqualityDeletes => delete.equality_ids().unwrap_or_default(),
            _ => &[RESERVED_FIELD_ID_POS],
        };
        for id in ids {
            if !result.contains(id) {
                result.push(*id);
            }
        }
    }
    result
}

fn table_field(split: &FileScanTask, id: i32) -> Result<&NestedFieldRef> {
    let mut fields = split.schema().as_struct().fields().iter();
    fields
        .find(|f| f.id == id)
        .ok_or_else(|| exec_datafusion_err!("The table has no top-level column with the id {}", id))
}

/// The Parquet reader returns `_last_updated_sequence_number` run-end encoded, which writers can't
/// take. A cast in the plan would let the optimizer divide the rows of one writer between several.
fn with_plain_sequence_numbers(batches: BatchStream, schema: &SchemaRef) -> BatchStream {
    let Some((i, field)) = schema.column_with_name(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
    else {
        return batches;
    };
    let (data_type, schema) = (field.data_type().clone(), schema.clone());
    let batches = batches.map(move |batch| {
        let mut columns = batch?.columns().to_vec();
        columns[i] = cast(&columns[i], &data_type)?;
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    });
    batches.boxed()
}

fn arrow_field(split: &FileScanTask, id: i32) -> Result<Field> {
    let field = match id {
        RESERVED_FIELD_ID_POS => iceberg::metadata_columns::pos_field(),
        _ => table_field(split, id)?,
    };
    let data_type = type_to_arrow_type(&field.field_type).map_err(to_datafusion_error)?;
    Ok(Field::new(&field.name, data_type, true))
}

fn column_value(split: &FileScanTask, id: i32) -> Result<ColumnValue> {
    // Files from before version 3 of the format, for which these are unknown.
    let stored = |otherwise| match split.first_row_id() {
        Some(_) => ColumnValue::Stored(id, Box::new(otherwise)),
        None => ColumnValue::Constant(None),
    };
    Ok(match id {
        RESERVED_FIELD_ID_FILE => {
            let path = split.data_file_path().to_string();
            ColumnValue::Constant(Some(PrimitiveLiteral::String(path)))
        }
        RESERVED_FIELD_ID_POS => ColumnValue::Position(0),
        RESERVED_FIELD_ID_SPEC_ID => {
            let Some(spec) = split.partition_spec() else {
                return exec_err!("The partition spec of the file is not known");
            };
            ColumnValue::Constant(Some(PrimitiveLiteral::Int(spec.spec_id())))
        }
        RESERVED_FIELD_ID_ROW_ID => {
            stored(ColumnValue::Position(split.first_row_id().unwrap_or(0)))
        }
        RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER => {
            let number = split.data_sequence_number().map(PrimitiveLiteral::Long);
            if split.first_row_id().is_some() && number.is_none() {
                return exec_err!("The file has row ids, but no sequence number");
            }
            stored(ColumnValue::Constant(number))
        }
        id if is_metadata_field(id) => {
            return not_impl_err!("This metadata column is only supported for Parquet files")
        }
        id => match partition_value(split, id) {
            Some(value) => ColumnValue::Constant(value),
            None => ColumnValue::Field(table_field(split, id)?.clone()),
        },
    })
}

/// The value that a column has in all rows of the file. The file may lack it then.
fn partition_value(split: &FileScanTask, id: i32) -> Option<Option<PrimitiveLiteral>> {
    let mut fields = split.partition_spec()?.fields().iter();
    let i = fields.position(|f| f.source_id == id && f.transform == Transform::Identity)?;
    match split.partition()?.fields().get(i)? {
        Some(Literal::Primitive(value)) => Some(Some(value.clone())),
        Some(_) => None,
        None => Some(None),
    }
}

fn fields_to_read(values: &[ColumnValue]) -> Vec<NestedFieldRef> {
    let fields = values.iter().filter_map(|v| match v {
        ColumnValue::Field(field) => Some(field.clone()),
        _ => None,
    });
    fields.collect()
}

/// What to read from a file.
struct FileRequest {
    /// The part of the file to read.
    range: Range<u64>,
    field_ids: Vec<i32>,
    /// The types of those that are columns of the table.
    fields: Vec<NestedFieldRef>,
    name_mapping: Option<Arc<NameMapping>>,
    /// All columns of the table.
    table: StructType,
    /// Rows that don't match can be left out, but don't have to be.
    predicate: Option<BoundPredicate>,
    batch_size: usize,
}

impl FileRequest {
    fn assign_missing_ids(&self, columns: &mut [FileColumn]) {
        columns::assign_missing_ids(columns, self.name_mapping.as_deref(), &self.table);
    }

    /// Which of the columns of the file to read.
    fn columns_to_read(&self, columns: &[FileColumn]) -> Vec<usize> {
        let wanted = |c: &FileColumn| c.id.is_some_and(|id| self.field_ids.contains(&id));
        (0..columns.len())
            .filter(|i| wanted(&columns[*i]))
            .collect()
    }
}

/// The rows of a file, each batch with the position of its first row. In a part of an Avro file,
/// positions count from the start of the part.
struct FileBatches {
    columns: Vec<FileColumn>,
    batches: BoxStream<'static, Result<(u64, RecordBatch)>>,
}

impl FileBatches {
    fn map(self, schema: SchemaRef, values: Vec<ColumnValue>) -> BatchStream {
        let mapper = ColumnMapper {
            schema,
            values,
            file: self.columns,
        };
        let batches = self.batches.map(move |batch| {
            let (first_row, batch) = batch?;
            mapper.map(first_row, &batch)
        });
        batches.boxed()
    }
}

async fn open_file(
    source: FileSource,
    format: DataFileFormat,
    request: FileRequest,
) -> Result<FileBatches> {
    match format {
        DataFileFormat::Avro => avro::open(source, request).await,
        DataFileFormat::Orc => orc::open(source, request).await,
        _ => exec_err!("Files of the format {} are not read here", format),
    }
}
