//! Reads Parquet files of Hive tables. Their columns have the names of those of the table, but
//! not always the same types, and no ids that mean anything to the table.

use crate::iceberg::files::columns::{assign_ids, names_of_fields, FileColumn};
use crate::iceberg::files::source::{FileParts, FileSource};
use crate::iceberg::files::{FileBatches, FileRequest};
use crate::iceberg::join_filters::is_ordered;
use crate::iceberg::maintenance::listing::LOST_FILE;
use crate::iceberg::statistics::scalar;
use crate::iceberg::storage::with_version;
use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef, TimeUnit};
use datafusion::common::{exec_err, DataFusionError, ScalarValue};
use datafusion::error::Result;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use datafusion::parquet::basic::Encoding;
use datafusion::parquet::basic::Type::{self as PhysicalType, INT96};
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use iceberg::arrow::type_to_arrow_type;
use iceberg::expr::{BoundPredicate, PredicateOperator};
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, PrimitiveLiteral, Type};
use iceberg_datafusion::to_datafusion_error;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// Enough for the footer of most files.
const TAIL_SIZE: usize = 64 << 10;

/// Size of the batches with long values. The steps of a query hold many batches at once.
const LONG_BATCH_SIZE: u64 = 4 << 20;

/// Rows of a batch with texts of unknown size. Older writers don't note the size of the texts
/// in a dictionary.
const UNKNOWN_TEXTS_ROWS: usize = 1024;

/// Texts of up to this many bytes don't make a full batch of 8192 rows too large.
const MAX_SHORT_TEXT: u64 = 512;

/// Whether the query can run if it lists the files again.
pub fn is_lost_file(error: &DataFusionError) -> bool {
    match error.find_root() {
        // Workers send the text only.
        DataFusionError::External(e) => e.to_string().contains(LOST_FILE),
        _ => false,
    }
}

/// A file as the query has listed it.
#[derive(Clone)]
pub struct HiveFile {
    file_io: FileIO,
    path: String,
    size: u64,
    version: Option<i64>,
}

impl HiveFile {
    pub fn new(file_io: &FileIO, split: &FileScanTask) -> Self {
        Self {
            file_io: file_io.clone(),
            path: split.data_file_path().to_string(),
            size: split.file_size_in_bytes(),
            version: split.data_sequence_number(),
        }
    }

    /// Tells whether reading failed because the file isn't there anymore.
    pub async fn explain(&self, error: DataFusionError) -> DataFusionError {
        let is_lost = error.to_string().contains(LOST_FILE)
            || match self.is_there().await {
                Ok(is_there) => !is_there,
                Err(e) => e.to_string().contains(LOST_FILE),
            };
        if !is_lost {
            return error.context(format!("Can't read the data file {}", self.path));
        }
        let message = format!("{}, repeat the query: {}", LOST_FILE, self.path);
        DataFusionError::External(message.into())
    }

    async fn is_there(&self) -> iceberg::Result<bool> {
        let find = async {
            let file = self.file_io.new_input(&self.path)?;
            if !file.exists().await? {
                return Ok(false);
            }
            Ok(file.metadata().await?.size == self.size)
        };
        with_version(self.version, find).await
    }
}

/// How many rows a file has.
pub async fn count_rows(source: FileSource) -> Result<u64> {
    let metadata = Reader::new(source).read_metadata().await?;
    Ok(u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0))
}

pub async fn open(source: FileSource, request: FileRequest) -> Result<FileBatches> {
    let mut reader = Reader::new(source);
    let metadata = arrow_metadata(reader.read_metadata().await?)?;
    let schema = metadata.schema().clone();
    let mut columns = schema
        .fields()
        .iter()
        .map(|field| lower_case(FileColumn::from_arrow(field)))
        .collect::<Vec<_>>();
    assign_ids(&mut columns, &names_of_fields(request.table.fields()));
    let read = request.columns_to_read(&columns);
    for i in &read {
        let field = request.fields.iter().find(|f| Some(f.id) == columns[*i].id);
        if let Some(field) = field {
            check_type(
                &columns[*i],
                schema.field(*i).data_type(),
                &field.field_type,
            )?;
        }
    }
    let row_groups = metadata.metadata().row_groups();
    let mut to_read = (0..row_groups.len())
        .filter(|i| is_in_range(&row_groups[*i], &request.range))
        .collect::<Vec<_>>();
    if let Some(predicate) = &request.predicate {
        let mut statistics = Statistics {
            metadata: &metadata,
            row_groups: to_read.iter().map(|i| &row_groups[*i]).collect(),
            columns: &columns,
            request: &request,
            known: HashMap::new(),
        };
        let may_match = statistics.may_match(predicate);
        let mut may_match = may_match.into_iter();
        to_read.retain(|_| may_match.next().unwrap_or(true));
    }
    let root = metadata.parquet_schema().clone();
    let projection = ProjectionMask::roots(&root, read.iter().copied());
    let rows = to_read
        .iter()
        .map(|i| rows_of_batch(&row_groups[*i], &projection));
    let batch_size = rows.fold(request.batch_size, usize::min);
    let batches = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata)
        .with_projection(projection)
        .with_row_groups(to_read)
        .with_batch_size(batch_size)
        .build()
        .map_err(parquet_error)?;
    let columns = read.iter().map(|i| columns[*i].clone()).collect();
    // Hive tables have no columns that need the position of a row.
    let batches = batches.map_ok(|batch| (0, batch)).map_err(parquet_error);
    Ok(FileBatches {
        columns,
        batches: batches.boxed(),
    })
}

/// Most rows of a batch, by their average size in memory as far as the file tells it.
fn rows_of_batch(row_group: &RowGroupMetaData, projection: &ProjectionMask) -> usize {
    let mut size = 0;
    let mut most = usize::MAX;
    for (i, column) in row_group.columns().iter().enumerate() {
        if !projection.leaf_included(i) {
            continue;
        }
        let pages = column.uncompressed_size().max(0) as u64;
        // Dictionaries store texts once, so the pages can be smaller than the texts.
        let texts = column.unencoded_byte_array_data_bytes();
        size += pages.max(texts.unwrap_or(0).max(0) as u64);
        // No text is longer than all pages together.
        let can_be_long = pages > MAX_SHORT_TEXT;
        if texts.is_none() && can_be_long && has_dictionary_of_texts(column) {
            most = UNKNOWN_TEXTS_ROWS;
        }
    }
    let row_size = size / row_group.num_rows().max(1) as u64;
    let rows = LONG_BATCH_SIZE / row_size.max(1);
    (rows.max(1) as usize).min(most)
}

fn has_dictionary_of_texts(column: &ColumnChunkMetaData) -> bool {
    let is_dictionary = |e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY);
    column.column_type() == PhysicalType::BYTE_ARRAY && column.encodings().any(is_dictionary)
}

fn parquet_error(error: ParquetError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// The columns of a file, without what Arrow writers note about them.
fn arrow_metadata(metadata: Arc<ParquetMetaData>) -> Result<ArrowReaderMetadata> {
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let read = ArrowReaderMetadata::try_new(metadata.clone(), options.clone());
    let read = read.map_err(parquet_error)?;
    let leaves = metadata.file_metadata().schema_descr().columns();
    if leaves.iter().all(|c| c.physical_type() != INT96) {
        return Ok(read);
    }
    let mut leaves = leaves.iter().map(|c| c.physical_type());
    let fields = read.schema().fields().iter();
    let fields = fields.map(|field| in_microseconds(field, &mut leaves));
    let schema = SchemaRef::new(Schema::new(fields.collect::<Vec<_>>()));
    ArrowReaderMetadata::try_new(metadata, options.with_schema(schema)).map_err(parquet_error)
}

/// Reads INT96 as microseconds, at any depth. Nanoseconds, the default, are only for the years 1677
/// to 2262. `leaves` are the types of the columns in the file that make up this field and those
/// after it.
fn in_microseconds(field: &FieldRef, leaves: &mut impl Iterator<Item = PhysicalType>) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => {
            let fields = fields.iter().map(|field| in_microseconds(field, leaves));
            DataType::Struct(fields.collect())
        }
        DataType::List(element) => DataType::List(in_microseconds(element, leaves)),
        DataType::Map(entries, is_sorted) => {
            DataType::Map(in_microseconds(entries, leaves), *is_sorted)
        }
        other => match leaves.next() {
            Some(INT96) => DataType::Timestamp(TimeUnit::Microsecond, None),
            _ => other.clone(),
        },
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// Hive ignores the case of names, and keeps them in lower case.
fn lower_case(column: FileColumn) -> FileColumn {
    FileColumn {
        id: None,
        name: column.name.to_lowercase(),
        children: column.children.into_iter().map(lower_case).collect(),
    }
}

/// Refuses columns whose values would mean something else in the type of the table. A number that
/// is too large for its new type is only found when it is read.
fn check_type(column: &FileColumn, from: &DataType, to: &Type) -> Result<()> {
    let children = |from: &[&DataType], to: &[&Type]| {
        let children = column.children.iter().zip(from).zip(to);
        for ((column, from), to) in children {
            check_type(column, from, to)?;
        }
        Ok(())
    };
    match (from, to) {
        (DataType::Struct(from), Type::Struct(to)) => {
            for (column, from) in column.children.iter().zip(from) {
                let to = to.fields().iter().find(|f| Some(f.id) == column.id);
                if let Some(to) = to {
                    check_type(column, from.data_type(), &to.field_type)?;
                }
            }
            return Ok(());
        }
        (DataType::List(from), Type::List(to)) => {
            return children(&[from.data_type()], &[&to.element_field.field_type]);
        }
        (DataType::Map(from, _), Type::Map(to)) => {
            if let DataType::Struct(from) = from.data_type() {
                let from = from.iter().map(|f| f.data_type()).collect::<Vec<_>>();
                return children(
                    &from,
                    &[&to.key_field.field_type, &to.value_field.field_type],
                );
            }
        }
        (from, Type::Primitive(_)) => {
            let arrow = type_to_arrow_type(to).map_err(to_datafusion_error)?;
            if has_same_meaning(from, &arrow) {
                return Ok(());
            }
        }
        _ => {}
    }
    exec_err!(
        "Column {} of the file has the type {}, which can't be read as {}",
        column.name,
        from,
        to
    )
}

fn has_same_meaning(from: &DataType, to: &DataType) -> bool {
    let is_text =
        |t: &DataType| matches!(t, DataType::Utf8 | DataType::Binary | DataType::LargeBinary);
    let is_time = |t: &DataType| matches!(t, DataType::Timestamp(_, _));
    from == to
        || from.is_integer() && to.is_numeric()
        || from.is_floating() && to.is_floating()
        || from.is_decimal() && to.is_decimal()
        || is_text(from) && is_text(to)
        || is_time(from) && is_time(to)
}

/// A row group belongs to the part of the file that has its middle, so that each is read once.
fn is_in_range(row_group: &RowGroupMetaData, range: &Range<u64>) -> bool {
    let Some(first) = row_group.columns().first() else {
        return range.start == 0;
    };
    let start = first.dictionary_page_offset();
    let start = start.map_or(first.data_page_offset(), |s| {
        s.min(first.data_page_offset())
    });
    let middle = start.saturating_add(row_group.compressed_size() / 2);
    range.contains(&u64::try_from(middle).unwrap_or(0))
}

/// What the footer tells about the values of columns, to skip row groups.
struct Statistics<'a> {
    metadata: &'a ArrowReaderMetadata,
    row_groups: Vec<&'a RowGroupMetaData>,
    columns: &'a [FileColumn],
    request: &'a FileRequest,
    known: HashMap<i32, Option<Arc<ColumnStatistics>>>,
}

/// Of one column in each row group, in the type of the table.
struct ColumnStatistics {
    min: ArrayRef,
    max: ArrayRef,
    /// Whether all rows are null.
    is_null: Vec<bool>,
}

impl Statistics<'_> {
    /// For each row group, false if no row in it matches.
    fn may_match(&mut self, predicate: &BoundPredicate) -> Vec<bool> {
        let combine = |mut a: Vec<bool>, b: Vec<bool>, both: fn(bool, bool) -> bool| {
            a.iter_mut().zip(b).for_each(|(a, b)| *a = both(*a, b));
            a
        };
        match predicate {
            BoundPredicate::AlwaysFalse => vec![false; self.row_groups.len()],
            BoundPredicate::And(p) => {
                let [a, b] = p.inputs().map(|p| self.may_match(p));
                combine(a, b, |a, b| a && b)
            }
            BoundPredicate::Or(p) => {
                let [a, b] = p.inputs().map(|p| self.may_match(p));
                combine(a, b, |a, b| a || b)
            }
            BoundPredicate::Unary(p) if p.op() == PredicateOperator::NotNull => {
                self.check(p.term().field().id, |column, i| !column.is_null[i])
            }
            BoundPredicate::Binary(p) => self.check(p.term().field().id, |column, i| {
                column.compare(i, p.op(), p.literal())
            }),
            BoundPredicate::Set(p) if p.op() == PredicateOperator::In => {
                self.check(p.term().field().id, |column, i| {
                    let mut values = p.literals().iter();
                    values.any(|value| column.compare(i, PredicateOperator::Eq, value))
                })
            }
            _ => vec![true; self.row_groups.len()],
        }
    }

    fn check(
        &mut self,
        id: i32,
        may_match: impl Fn(&ColumnStatistics, usize) -> bool,
    ) -> Vec<bool> {
        let column = match self.known.get(&id) {
            Some(known) => known.clone(),
            None => {
                let found = self.load(id).map(Arc::new);
                self.known.insert(id, found.clone());
                found
            }
        };
        let rows = 0..self.row_groups.len();
        match column {
            Some(column) => rows.map(|i| may_match(&column, i)).collect(),
            None => rows.map(|_| true).collect(),
        }
    }

    /// `None` if the footer doesn't tell enough, or not reliably.
    fn load(&self, id: i32) -> Option<ColumnStatistics> {
        // Not the partition columns: a file can have others of the same name.
        let field = self.request.fields.iter().find(|f| f.id == id)?;
        let to = type_to_arrow_type(&field.field_type).ok()?;
        let i = self.columns.iter().position(|c| c.id == Some(id))?;
        let schema = self.metadata.schema();
        let from = schema.field(i).data_type();
        if !is_ordered(&to) || !has_same_meaning(from, &to) {
            return None;
        }
        // Text in the order of bytes is that of the table, but other bytes may be no text.
        if to == DataType::Utf8 && from != &DataType::Utf8 {
            return None;
        }
        let root = self.metadata.parquet_schema();
        // The library finds columns by name, and takes the first one.
        let name = schema.field(i).name();
        if schema.index_of(name).ok() != Some(i) {
            return None;
        }
        let converter = StatisticsConverter::try_new(name, schema, root).ok()?;
        let leaf = converter.parquet_column_index()?;
        if root.column(leaf).physical_type() == INT96 {
            return None;
        }
        let of_leaf = |group: &&RowGroupMetaData| group.column(leaf).statistics().cloned();
        let is_reliable = |group: &&RowGroupMetaData| {
            // Old writers compared text as signed bytes.
            of_leaf(group).is_none_or(|s| !s.is_min_max_deprecated() || from.is_signed_integer())
        };
        if !self.row_groups.iter().all(is_reliable) {
            return None;
        }
        let groups = || self.row_groups.iter().copied();
        let bounds = |values: ParquetResult<ArrayRef>| cast(&values.ok()?, &to).ok();
        let nulls = converter
            .with_missing_null_counts_as_zero(false)
            .row_group_null_counts(groups())
            .ok()?;
        let is_null = |(i, group): (usize, &RowGroupMetaData)| {
            nulls.is_valid(i) && nulls.value(i) == group.num_rows() as u64
        };
        let is_null = groups().enumerate().map(is_null).collect();
        let converter = StatisticsConverter::try_new(name, schema, root).ok()?;
        Some(ColumnStatistics {
            min: bounds(converter.row_group_mins(groups()))?,
            max: bounds(converter.row_group_maxes(groups()))?,
            is_null,
        })
    }
}

impl ColumnStatistics {
    /// Whether the column may have a value in the row group for which the comparison is true.
    fn compare(&self, row_group: usize, op: PredicateOperator, value: &Datum) -> bool {
        if self.is_null[row_group] {
            return false;
        }
        let known = |bounds: &ArrayRef| {
            let bound = ScalarValue::try_from_array(bounds, row_group).ok();
            bound.filter(|bound| !bound.is_null())
        };
        let (Some(min), Some(max)) = (known(&self.min), known(&self.max)) else {
            return true;
        };
        if op == PredicateOperator::StartsWith {
            return match (min.try_as_str(), max.try_as_str(), value.literal()) {
                (Some(Some(min)), Some(Some(max)), PrimitiveLiteral::String(prefix)) => {
                    let prefix = prefix.as_str();
                    max >= prefix && (min <= prefix || min.starts_with(prefix))
                }
                _ => true,
            };
        }
        let value = scalar(value).and_then(|value| value.cast_to(self.min.data_type()).ok());
        let Some(value) = value.filter(|value| !value.is_null()) else {
            return true;
        };
        let (Some(min), Some(max)) = (min.partial_cmp(&value), max.partial_cmp(&value)) else {
            return true;
        };
        match op {
            PredicateOperator::Eq => min.is_le() && max.is_ge(),
            PredicateOperator::LessThan => min.is_lt(),
            PredicateOperator::LessThanOrEq => min.is_le(),
            PredicateOperator::GreaterThan => max.is_gt(),
            PredicateOperator::GreaterThanOrEq => max.is_ge(),
            _ => true,
        }
    }
}

/// Reads a file for the Parquet library.
struct Reader(FileSource);

impl Reader {
    fn new(source: FileSource) -> Self {
        Self(source)
    }

    async fn read_metadata(&mut self) -> Result<Arc<ParquetMetaData>> {
        self.get_metadata(None).await.map_err(parquet_error)
    }

    async fn read_ranges(&self, ranges: Vec<Range<u64>>) -> ParquetResult<Vec<Bytes>> {
        let external = |e: DataFusionError| ParquetError::External(Box::new(e));
        let read: FileParts = self.0.read_ranges(ranges.clone()).await.map_err(external)?;
        let parts = ranges.iter().map(|range| read.part(range));
        Ok(parts.collect::<std::io::Result<_>>()?)
    }
}

impl AsyncFileReader for Reader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            let mut read = self.read_ranges(vec![range]).await?;
            Ok(read.pop().unwrap_or_default())
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.read_ranges(ranges).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let size = self.0.size();
            let reader = ParquetMetaDataReader::new().with_prefetch_hint(Some(TAIL_SIZE));
            Ok(Arc::new(reader.load_and_finish(self, size).await?))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::files::FileReader;
    use datafusion::arrow::array::{
        AsArray, BinaryArray, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
        StringArray, StructArray, TimestampMillisecondArray,
    };
    use datafusion::arrow::datatypes::{Decimal128Type, Field, Int64Type};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::column::writer::ColumnWriter;
    use datafusion::parquet::data_type::{ByteArray, Int96};
    use datafusion::parquet::file::writer::SerializedFileWriter;
    use datafusion::parquet::schema::parser::parse_message_type;
    use datafusion::prelude::SessionConfig;
    use iceberg::arrow::{schema_to_arrow_schema, ArrowReaderBuilder};
    use iceberg::expr::{Bind, Predicate, Reference};
    use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema as TableSchema};
    use iceberg::spec::{ListType, StructType};

    const PATH: &str = "memory:/data";

    fn column(id: i32, name: &str, to: PrimitiveType) -> NestedField {
        NestedField::optional(id, name, Type::Primitive(to))
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true)))
            .unwrap()
    }

    struct File {
        io: FileIO,
        size: u64,
    }

    impl File {
        /// With a row group for each batch.
        async fn new(batches: &[RecordBatch]) -> Self {
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batches[0].schema(), None).unwrap();
            for batch in batches {
                writer.write(batch).unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
            Self::of(bytes).await
        }

        async fn of(bytes: Vec<u8>) -> Self {
            let io = FileIO::new_with_memory();
            let size = bytes.len() as u64;
            let output = io.new_output(PATH).unwrap();
            output.write(bytes.into()).await.unwrap();
            Self { io, size }
        }

        async fn read_range(
            &self,
            range: Range<u64>,
            columns: Vec<NestedField>,
            predicate: Option<Predicate>,
        ) -> Result<Vec<RecordBatch>> {
            let ids = columns.iter().map(|c| c.id).collect();
            let columns = columns.into_iter().map(Arc::new);
            let schema = TableSchema::builder().with_fields(columns).build().unwrap();
            let schema = Arc::new(schema);
            let predicate = predicate.map(|p| p.rewrite_not().bind(schema.clone(), true).unwrap());
            let split = FileScanTask::builder()
                .with_file_size_in_bytes(self.size)
                .with_start(range.start)
                .with_length(range.end - range.start)
                .with_data_file_path(PATH.to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(ids)
                .with_predicate(predicate)
                .with_case_sensitive(true)
                .build()
                .unwrap();
            let runtime = iceberg::Runtime::try_current().unwrap();
            let parquet = ArrowReaderBuilder::new(self.io.clone(), runtime);
            let reader = FileReader::new(&SessionConfig::new(), self.io.clone(), parquet).of_hive();
            let schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
            let memory = Arc::new(UnboundedMemoryPool::default()) as _;
            let batches = reader.open(split, &schema, &memory).await?;
            batches.try_collect().await
        }

        async fn read(&self, columns: Vec<NestedField>) -> Result<Vec<RecordBatch>> {
            self.read_range(0..self.size, columns, None).await
        }
    }

    fn numbers(ids: Range<i64>) -> RecordBatch {
        batch(vec![(
            "id",
            Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
        )])
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i64> {
        let ids = batches
            .iter()
            .map(|b| b.column(0).as_primitive::<Int64Type>());
        ids.flat_map(|ids| ids.values().to_vec()).collect()
    }

    #[tokio::test]
    async fn columns_are_found_by_name() {
        let inner = StructArray::from(vec![(
            Arc::new(Field::new("City", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec!["Oslo", "Rome"])) as ArrayRef,
        )]);
        // Has an id that is of another column of the table.
        let id = Field::new("ID", DataType::Int64, true);
        let id = id.with_metadata([("PARQUET:field_id".to_string(), "2".to_string())].into());
        let schema = Schema::new(vec![
            Field::new("other", DataType::Int32, true),
            Field::new("Address", inner.data_type().clone(), true),
            id,
            Field::new("raw", DataType::Binary, true),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
        ]);
        let at = TimestampMillisecondArray::from(vec![1500, 2500]).with_timezone("UTC");
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![7, 8])),
            Arc::new(inner),
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(BinaryArray::from(vec![&b"a"[..], b"b"])),
            Arc::new(at),
        ];
        let file = File::new(&[RecordBatch::try_new(Arc::new(schema), columns).unwrap()]).await;
        let city = Arc::new(column(5, "city", PrimitiveType::String));
        let zip = Arc::new(column(6, "zip", PrimitiveType::String));
        let address = Type::Struct(StructType::new(vec![zip, city]));
        let columns = vec![
            // Narrower than the column of the file.
            column(1, "id", PrimitiveType::Int),
            column(2, "added", PrimitiveType::String),
            NestedField::optional(3, "address", address),
            column(4, "raw", PrimitiveType::String),
            column(7, "at", PrimitiveType::Timestamp),
        ];
        let read = file.read(columns).await.unwrap();
        let expected = [
            "+----+-------+---------------------+-----+-------------------------+",
            "| id | added | address             | raw | at                      |",
            "+----+-------+---------------------+-----+-------------------------+",
            "| 1  |       | {zip: , city: Oslo} | a   | 1970-01-01T00:00:01.500 |",
            "| 2  |       | {zip: , city: Rome} | b   | 1970-01-01T00:00:02.500 |",
            "+----+-------+---------------------+-----+-------------------------+",
        ];
        let read = pretty_format_batches(&read).unwrap().to_string();
        assert_eq!(read.lines().collect::<Vec<_>>(), expected);
    }

    #[tokio::test]
    async fn values_that_mean_something_else_are_refused() {
        let file = File::new(&[numbers(0..3), numbers(i64::MAX - 2..i64::MAX)]).await;
        let read = |to| async {
            let error = file.read(vec![column(1, "id", to)]).await.unwrap_err();
            error.to_string()
        };
        let error = read(PrimitiveType::Timestamp).await;
        assert!(error.contains("can't be read as timestamp"), "{}", error);
        assert!(error.contains(PATH), "{}", error);
        let error = read(PrimitiveType::Int).await;
        assert!(error.contains("that are not Int32"), "{}", error);

        let values = |values: Vec<f64>| {
            let values = Float64Array::from(values);
            batch(vec![("id", Arc::new(values) as ArrayRef)])
        };
        let file = File::new(&[values(vec![0.5, f64::INFINITY])]).await;
        let to_float = || vec![column(1, "id", PrimitiveType::Float)];
        file.read(to_float()).await.unwrap();
        let file = File::new(&[values(vec![0.5, 1e300])]).await;
        let error = file.read(to_float()).await.unwrap_err().to_string();
        assert!(error.contains("that are not Float32"), "{}", error);
    }

    #[tokio::test]
    async fn decimals_are_rounded_but_not_cut() {
        let values = Decimal128Array::from(vec![12_349, 12_350, -12_350]);
        let values = values.with_precision_and_scale(10, 4).unwrap();
        let file = File::new(&[batch(vec![("id", Arc::new(values) as ArrayRef)])]).await;
        let decimal =
            |precision, scale| vec![column(1, "id", PrimitiveType::Decimal { precision, scale })];
        let read = file.read(decimal(4, 2)).await.unwrap();
        let read = read[0].column(0).as_primitive::<Decimal128Type>();
        assert_eq!(read.values().to_vec(), [123, 124, -124]);
        let error = file.read(decimal(2, 2)).await.unwrap_err().to_string();
        assert!(error.contains("that are not Decimal128(2, 2)"), "{}", error);
    }

    #[tokio::test]
    async fn row_groups_are_read_once_and_skipped_by_their_statistics() {
        let file = File::new(&[numbers(0..10), numbers(10..20), numbers(20..30)]).await;
        let id = || vec![column(1, "id", PrimitiveType::Long)];
        let mut all = Vec::new();
        for start in (0..file.size).step_by(50) {
            let range = start..(start + 50).min(file.size);
            all.extend(ids(&file.read_range(range, id(), None).await.unwrap()));
        }
        assert_eq!(all, (0..30).collect::<Vec<_>>());

        let long = Datum::long;
        let id_is = || Reference::new("id");
        for (predicate, expected) in [
            (id_is().equal_to(long(12)), 10..20),
            (id_is().greater_than(long(19)), 20..30),
            (id_is().less_than(long(10)), 0..10),
            (id_is().is_in([long(3), long(5)]), 0..10),
            (id_is().is_in([long(100)]), 0..0),
            (id_is().is_null(), 0..30),
            (id_is().not_equal_to(long(1)), 0..30),
            (
                id_is().less_than(long(3)).or(id_is().equal_to(long(9))),
                0..10,
            ),
            (
                id_is()
                    .greater_than(long(8))
                    .and(id_is().less_than(long(12))),
                0..20,
            ),
        ] {
            let name = predicate.to_string();
            let read = file.read_range(0..file.size, id(), Some(predicate)).await;
            assert_eq!(
                ids(&read.unwrap()),
                expected.collect::<Vec<_>>(),
                "{}",
                name
            );
        }

        // A column that the file lacks is null in all rows, but may be skipped only by the query.
        let columns = vec![
            column(1, "id", PrimitiveType::Long),
            column(2, "added", PrimitiveType::Long),
        ];
        let added = Reference::new("added").equal_to(long(1));
        let read = file.read_range(0..file.size, columns, Some(added)).await;
        assert_eq!(ids(&read.unwrap()).len(), 30);

        // Rows are counted without a column.
        let rows = file.read(vec![]).await.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 30);
        let source = FileSource::open(&file.io, PATH, file.size).await.unwrap();
        assert_eq!(count_rows(source).await.unwrap(), 30);
    }

    #[tokio::test]
    async fn long_values_are_read_in_small_batches() {
        let numbers = Arc::new(Int64Array::from_iter_values(0..2048)) as ArrayRef;
        let different = (0..2048).map(|i| format!("{:>16384}", i));
        let different = Arc::new(StringArray::from_iter_values(different)) as ArrayRef;
        // Stored once, in a dictionary.
        let same = (0..2048).map(|_| "a".repeat(16384));
        let same = Arc::new(StringArray::from_iter_values(same)) as ArrayRef;
        let columns = vec![("id", numbers), ("different", different), ("same", same)];
        let file = File::new(&[batch(columns)]).await;
        for text in ["different", "same"] {
            let columns = vec![
                column(1, "id", PrimitiveType::Long),
                column(2, text, PrimitiveType::String),
            ];
            let read = file.read(columns).await.unwrap();
            assert_eq!(ids(&read), (0..2048).collect::<Vec<_>>());
            let rows = read.iter().map(|b| b.num_rows()).collect::<Vec<_>>();
            assert!(rows.iter().all(|rows| *rows <= 256), "{}: {:?}", text, rows);
        }
        // Columns that the query doesn't read don't count.
        let read = file.read(vec![column(1, "id", PrimitiveType::Long)]).await;
        assert_eq!(read.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn dictionaries_of_unknown_size_limit_the_rows() {
        let rows = |texts: Vec<String>| async {
            let texts = Arc::new(StringArray::from(texts)) as ArrayRef;
            let file = File::new(&[batch(vec![("t", texts)])]).await;
            let source = FileSource::open(&file.io, PATH, file.size).await.unwrap();
            let metadata = Reader::new(source).read_metadata().await.unwrap();
            let row_group = metadata.row_group(0).clone();
            // Without what older writers leave out.
            let column = row_group.column(0).clone().into_builder();
            let column = column.set_unencoded_byte_array_data_bytes(None);
            let old = row_group.clone().into_builder();
            let old = old.set_column_metadata(vec![column.build().unwrap()]);
            let of = |group| rows_of_batch(group, &ProjectionMask::all());
            (of(&row_group), of(&old.build().unwrap()))
        };
        let long = (0..4096).map(|_| "a".repeat(16384)).collect();
        assert_eq!(rows(long).await, (256, UNKNOWN_TEXTS_ROWS));
        // Even the whole dictionary is too small for a long text.
        let short = (0..4096).map(|_| "a".to_string()).collect();
        let (new, old) = rows(short).await;
        assert!(new > 8192 && old > 8192, "{} {}", new, old);
    }

    /// As Hive and older versions of Spark write timestamps.
    #[tokio::test]
    async fn int96_timestamps() {
        let schema = "message m {
            optional int96 at;
            optional group s { optional binary name (UTF8); optional int96 at; }
            optional group l (LIST) { repeated group list { optional int96 element; } }
        }";
        let schema = Arc::new(parse_message_type(schema).unwrap());
        // The days since the epoch of Julian days, and 1.5 seconds.
        let timestamp = |days: u32| {
            let mut value = Int96::new();
            value.set_data(1_500_000_000, 0, 2_440_588 + days);
            value
        };
        let mut bytes = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut bytes, schema, Default::default()).unwrap();
        // 1970-01-02 and 9999-12-31.
        for days in [1, 2_932_896] {
            let mut group = writer.next_row_group().unwrap();
            for (definition, repetition) in [(1, None), (2, None), (2, None), (3, Some(&[0][..]))] {
                let mut column = group.next_column().unwrap().unwrap();
                match column.untyped() {
                    ColumnWriter::ByteArrayColumnWriter(names) => {
                        let name = ByteArray::from("a");
                        names.write_batch(&[name], Some(&[definition]), repetition)
                    }
                    ColumnWriter::Int96ColumnWriter(times) => {
                        times.write_batch(&[timestamp(days)], Some(&[definition]), repetition)
                    }
                    _ => unreachable!(),
                }
                .unwrap();
                column.close().unwrap();
            }
            group.close().unwrap();
        }
        writer.close().unwrap();
        let file = File::of(bytes).await;

        let timestamp = || Type::Primitive(PrimitiveType::Timestamp);
        let inner = Arc::new(NestedField::optional(3, "at", timestamp()));
        let element = Arc::new(NestedField::optional(5, "element", timestamp()));
        let columns = || {
            vec![
                column(1, "at", PrimitiveType::Timestamp),
                NestedField::optional(2, "s", Type::Struct(StructType::new(vec![inner.clone()]))),
                NestedField::optional(4, "l", Type::List(ListType::new(element.clone()))),
            ]
        };
        let last = "9999-12-31T00:00:01.500";
        let is_last = Reference::new("at").equal_to(Datum::timestamp_from_str(last).unwrap());
        for predicate in [None, Some(is_last)] {
            let read = file.read_range(0..file.size, columns(), predicate).await;
            let read = pretty_format_batches(&read.unwrap()).unwrap().to_string();
            for time in ["1970-01-02T00:00:01.500", last] {
                let row = format!("| {time} | {{at: {time}}} | [{time}] |");
                assert!(read.contains(&row), "{}", read);
            }
        }
    }

    #[tokio::test]
    async fn text_is_skipped_by_its_first_letters() {
        let texts = |texts: [&str; 2]| {
            let texts = Arc::new(StringArray::from(texts.to_vec())) as ArrayRef;
            batch(vec![("t", texts)])
        };
        let file = File::new(&[texts(["abc", "abd"]), texts(["b", "c"])]).await;
        let count = |predicate| {
            let columns = vec![column(1, "t", PrimitiveType::String)];
            let read = file.read_range(0..file.size, columns, Some(predicate));
            async {
                read.await
                    .unwrap()
                    .iter()
                    .map(|b| b.num_rows())
                    .sum::<usize>()
            }
        };
        let text = || Reference::new("t");
        assert_eq!(count(text().starts_with(Datum::string("ab"))).await, 2);
        assert_eq!(count(text().starts_with(Datum::string("d"))).await, 0);
        assert_eq!(count(text().equal_to(Datum::string("b"))).await, 2);
    }

    #[tokio::test]
    async fn lost_files_are_told_from_broken_ones() {
        let mut file = File::new(&[numbers(0..10)]).await;
        let id = || vec![column(1, "id", PrimitiveType::Long)];
        let output = file.io.new_output(PATH).unwrap();
        output
            .write(vec![0; file.size as usize].into())
            .await
            .unwrap();
        assert!(!is_lost_file(&file.read(id()).await.unwrap_err()));
        file.size += 1;
        assert!(is_lost_file(&file.read(id()).await.unwrap_err()));
        file.io.delete(PATH).await.unwrap();
        let error = file.read(id()).await.unwrap_err();
        assert!(is_lost_file(&error));
        // As it comes from a worker.
        let sent = DataFusionError::External(error.to_string().into());
        assert!(is_lost_file(&sent));
    }
}
