//! Tells which rows of a data file are deleted.

use crate::iceberg::files::columns::{assign_missing_ids, ColumnValue, FileColumn};
use crate::iceberg::files::source::FileSource;
use crate::iceberg::files::{open_file, BatchStream, FileBatches, FileRequest};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{exec_datafusion_err, exec_err, not_impl_err, HashSet};
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::arrow::ProjectionMask;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::type_to_arrow_type;
use iceberg::delete_vector::DeleteVector;
use iceberg::io::FileIO;
use iceberg::metadata_columns::{
    delete_file_path_field, delete_file_pos_field, RESERVED_FIELD_ID_POS,
};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{DataContentType, DataFileFormat, NestedFieldRef, StructType};
use iceberg_datafusion::to_datafusion_error;
use itertools::Itertools;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OnceCell;

const CONCURRENT_LOADS: usize = 8;
/// Allocators round up small sizes to a multiple of it.
const ALLOCATION_UNIT: usize = 16;

/// The path, and the offset that tells apart the deletion vectors of one file.
type DeleteKey = (String, Option<u64>);

type LoadedDeletes = OnceCell<Deletes>;

/// The delete files of a scan. One that many data files can need is loaded once.
pub struct DeleteFiles {
    file_io: FileIO,
    batch_size: usize,
    loaded: Mutex<HashMap<DeleteKey, Entry>>,
}

enum Entry {
    Kept(Arc<LoadedDeletes>),
    /// Deletes from a single data file. Only the readers of its parts keep them, or a scan of many
    /// files would hold those of all files at its end.
    InUse(Weak<LoadedDeletes>),
}

#[derive(Clone)]
enum Deletes {
    /// By the path of the data file.
    Positions(Arc<Held<Positions>>),
    /// The values of the deleted rows, in the encoding of `RowConverter`.
    Equal(Arc<Held<EqualKeys>>),
}

type Positions = HashMap<String, DeleteVector>;
type EqualKeys = HashSet<Box<[u8]>>;

/// Counts against the memory limit until it is dropped.
struct Held<T> {
    value: T,
    _memory: MemoryReservation,
}

impl<T> Deref for Held<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl DeleteFiles {
    pub fn new(file_io: FileIO, batch_size: usize) -> Self {
        Self {
            file_io,
            batch_size,
            loaded: Default::default(),
        }
    }

    /// `field_ids` are the columns of the batches that will be filtered.
    pub async fn load(
        &self,
        split: &FileScanTask,
        deletes: &[FileScanTaskDeleteFile],
        field_ids: &[i32],
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<RowFilter> {
        let loads = deletes
            .iter()
            .map(|delete| self.load_file(split, delete, memory));
        let loaded = futures::stream::iter(loads.collect::<Vec<_>>())
            .buffered(CONCURRENT_LOADS)
            .try_collect::<Vec<_>>()
            .await?;
        let mut filter = RowFilter {
            path: split.data_file_path().to_string(),
            position: field_ids.iter().position(|i| *i == RESERVED_FIELD_ID_POS),
            positions: Vec::new(),
            equal: Vec::new(),
            _in_use: Vec::new(),
        };
        for (delete, (cell, loaded)) in deletes.iter().zip(loaded) {
            filter._in_use.push(cell);
            match loaded {
                Deletes::Positions(p) if p.contains_key(&filter.path) => filter.positions.push(p),
                Deletes::Equal(rows) if !rows.is_empty() => {
                    let fields = equality_fields(split, delete)?;
                    let columns = fields.iter().map(|field| {
                        let i = field_ids.iter().position(|id| *id == field.id);
                        i.ok_or_else(|| exec_datafusion_err!("{} was not read", field.name))
                    });
                    let columns = columns.collect::<Result<Vec<_>>>()?;
                    match filter.equal.iter_mut().find(|e| e.columns == columns) {
                        Some(same) => same.rows.push(rows),
                        None => filter.equal.push(EqualRows {
                            columns,
                            encoder: RowEncoder::new(&fields)?,
                            rows: vec![rows],
                        }),
                    }
                }
                _ => {}
            }
        }
        Ok(filter)
    }

    async fn load_file(
        &self,
        split: &FileScanTask,
        delete: &FileScanTaskDeleteFile,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<(Arc<LoadedDeletes>, Deletes)> {
        let cell = self.cell(delete);
        let load = || async {
            if delete.key_metadata().is_some() {
                return not_impl_err!("Encrypted delete files are only supported if all are Parquet and the data file is too");
            }
            let memory = MemoryConsumer::new("Iceberg delete file").register(memory);
            match (delete.file_type(), delete.file_format()) {
                (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                    self.load_vector(delete, memory).await
                }
                (DataContentType::PositionDeletes, _) => self.load_positions(delete, memory).await,
                (DataContentType::EqualityDeletes, _) => {
                    self.load_equal(split, delete, memory).await
                }
                (DataContentType::Data, _) => exec_err!("It is a data file"),
            }
        };
        let loaded = cell.get_or_try_init(load).await.cloned();
        let loaded = loaded
            .map_err(|e| e.context(format!("Can't read the delete file {}", delete.file_path())))?;
        Ok((cell, loaded))
    }

    fn cell(&self, delete: &FileScanTaskDeleteFile) -> Arc<LoadedDeletes> {
        let key = (delete.file_path().to_string(), delete.content_offset());
        let mut loaded = self.loaded.lock().expect("No code panics with the lock");
        let known = match loaded.get(&key) {
            Some(Entry::Kept(cell)) => Some(cell.clone()),
            Some(Entry::InUse(cell)) => cell.upgrade(),
            None => None,
        };
        known.unwrap_or_else(|| {
            let cell = Arc::new(LoadedDeletes::new());
            let entry = match delete.referenced_data_file() {
                Some(_) => Entry::InUse(Arc::downgrade(&cell)),
                None => Entry::Kept(cell.clone()),
            };
            loaded.insert(key, entry);
            cell
        })
    }

    async fn load_vector(
        &self,
        delete: &FileScanTaskDeleteFile,
        memory: MemoryReservation,
    ) -> Result<Deletes> {
        let (Some(start), Some(length), Some(path)) = (
            delete.content_offset(),
            delete.content_size_in_bytes(),
            delete.referenced_data_file(),
        ) else {
            return exec_err!("The table doesn't say where the deletion vector is");
        };
        let source = self.open(delete).await?;
        memory.try_grow(usize::try_from(length).unwrap_or(usize::MAX))?;
        let bytes = source.read(start..start.saturating_add(length)).await?;
        let vector = DeleteVector::deserialize(&bytes).map_err(to_datafusion_error)?;
        if delete.record_count().is_some_and(|c| c != vector.len()) {
            return exec_err!("The deletion vector has another number of rows than expected");
        }
        let vectors = HashMap::from([(path.to_string(), vector)]);
        hold_positions(vectors, memory)
    }

    async fn load_positions(
        &self,
        delete: &FileScanTaskDeleteFile,
        memory: MemoryReservation,
    ) -> Result<Deletes> {
        let fields = vec![
            delete_file_path_field().clone(),
            delete_file_pos_field().clone(),
        ];
        let table = StructType::new(fields.clone());
        let mut batches = self.read(delete, fields, table, None, &memory).await?;
        let mut vectors = Positions::new();
        while let Some(batch) = batches.try_next().await? {
            let paths = batch.column(0).as_string::<i32>();
            let positions = batch.column(1).as_primitive::<Int64Type>();
            if paths.null_count() + positions.null_count() > 0 {
                return exec_err!("It has rows without a path or position");
            }
            let mut start = 0;
            // The rows are sorted by path.
            while start < batch.num_rows() {
                let path = paths.value(start);
                let same = (start..batch.num_rows()).take_while(|i| paths.value(*i) == path);
                let end = start + same.count();
                let vector = match vectors.get_mut(path) {
                    Some(vector) => vector,
                    None => vectors.entry(path.to_string()).or_default(),
                };
                let positions = &positions.values()[start..end];
                if positions.iter().any(|p| *p < 0) {
                    return exec_err!("It has a negative position");
                }
                let positions = positions.iter().map(|p| *p as u64);
                memory.try_grow(size_of_positions(path, positions.clone()))?;
                for position in positions {
                    vector.insert(position);
                }
                start = end;
            }
        }
        hold_positions(vectors, memory)
    }

    async fn load_equal(
        &self,
        split: &FileScanTask,
        delete: &FileScanTaskDeleteFile,
        memory: MemoryReservation,
    ) -> Result<Deletes> {
        let fields = equality_fields(split, delete)?;
        let encoder = RowEncoder::new(&fields)?;
        let table = split.schema().as_struct().clone();
        let mut batches = self
            .read(delete, fields, table, Some(split), &memory)
            .await?;
        let mut rows = EqualKeys::new();
        let mut table_size = 0;
        while let Some(batch) = batches.try_next().await? {
            let encoded = encoder.encode(batch.columns().iter())?;
            let mut keys_size = 0;
            for row in encoded.iter() {
                if rows.insert(Box::from(row.as_ref())) {
                    keys_size += row.as_ref().len().next_multiple_of(ALLOCATION_UNIT);
                }
            }
            memory.try_grow(keys_size + rows.allocation_size() - table_size)?;
            table_size = rows.allocation_size();
        }
        Ok(Deletes::Equal(Arc::new(Held {
            value: rows,
            _memory: memory,
        })))
    }

    async fn open(&self, delete: &FileScanTaskDeleteFile) -> Result<FileSource> {
        let size = delete.file_size_in_bytes();
        FileSource::open(&self.file_io, delete.file_path(), size).await
    }

    /// The rows of a delete file with these columns.
    async fn read(
        &self,
        delete: &FileScanTaskDeleteFile,
        fields: Vec<NestedFieldRef>,
        table: StructType,
        split: Option<&FileScanTask>,
        memory: &MemoryReservation,
    ) -> Result<BatchStream> {
        let schema = fields.iter().map(|field| {
            let data_type = type_to_arrow_type(&field.field_type).map_err(to_datafusion_error)?;
            Ok(Field::new(&field.name, data_type, true))
        });
        let schema = Schema::new(schema.collect::<Result<Vec<_>>>()?);
        let source = self.open(delete).await?;
        let request = FileRequest {
            range: 0..source.size(),
            field_ids: fields.iter().map(|f| f.id).collect(),
            fields: fields.clone(),
            name_mapping: split.and_then(|s| s.name_mapping().cloned()),
            table,
            predicate: None,
            batch_size: self.batch_size,
        };
        let file = match delete.file_format() {
            DataFileFormat::Parquet => open_parquet(source, request, memory.new_empty()).await?,
            format => open_file(source, format, request).await?,
        };
        let known = |id: i32| file.columns.iter().any(|c| c.id == Some(id));
        // Taking such a column for null would delete other rows.
        if let Some(missing) = fields.iter().find(|f| !known(f.id)) {
            return exec_err!("It lacks the column {}", missing.name);
        }
        let values = fields.into_iter().map(ColumnValue::Field).collect();
        Ok(file.map(Arc::new(schema), values))
    }
}

fn hold_positions(value: Positions, memory: MemoryReservation) -> Result<Deletes> {
    let sizes = value.iter().map(|(p, v)| size_of_positions(p, v.iter()));
    memory.try_resize(sizes.sum())?;
    Ok(Deletes::Positions(Arc::new(Held {
        value,
        _memory: memory,
    })))
}

/// About the memory that a `DeleteVector` takes for ascending positions. For each 65,536 rows of
/// the file it has 2 bytes per position or one bit per row.
fn size_of_positions(path: &str, positions: impl Iterator<Item = u64>) -> usize {
    const BLOCK_HEADER: usize = 64;
    let blocks = positions.chunk_by(|p| p >> 16);
    let blocks = blocks
        .into_iter()
        .map(|(_, block)| BLOCK_HEADER + (2 * block.count()).min(1 << 13));
    size_of::<(String, DeleteVector)>() + path.len() + blocks.sum::<usize>()
}

/// Parquet delete files of data files that are not Parquet.
async fn open_parquet(
    source: FileSource,
    request: FileRequest,
    memory: MemoryReservation,
) -> Result<FileBatches> {
    memory.try_grow(usize::try_from(source.size()).unwrap_or(usize::MAX))?;
    let bytes = source.read(0..source.size()).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let fields = builder.schema().fields().iter();
    let mut columns = fields
        .map(|f| FileColumn::from_arrow(f))
        .collect::<Vec<_>>();
    assign_missing_ids(
        &mut columns,
        request.name_mapping.as_deref(),
        &request.table,
    );
    let read = request.columns_to_read(&columns);
    let mask = ProjectionMask::roots(builder.parquet_schema(), read.iter().copied());
    let reader = builder
        .with_projection(mask)
        .with_batch_size(request.batch_size)
        .build()?;
    let mut rows = 0;
    let batches = reader.map(move |batch| {
        // Holds the file as long as the reader.
        let _ = &memory;
        let (first_row, batch) = (rows, batch?);
        rows += batch.num_rows() as u64;
        Ok((first_row, batch))
    });
    Ok(FileBatches {
        columns: read.into_iter().map(|i| columns[i].clone()).collect(),
        batches: futures::stream::iter(batches).boxed(),
    })
}

/// The columns by which a file deletes rows, in the order of their ids.
fn equality_fields(
    split: &FileScanTask,
    delete: &FileScanTaskDeleteFile,
) -> Result<Vec<NestedFieldRef>> {
    let ids = delete.equality_ids().unwrap_or_default();
    if ids.is_empty() {
        return exec_err!("The table doesn't say which columns of the delete file to compare");
    }
    ids.iter()
        .sorted()
        .dedup()
        .map(|id| super::table_field(split, *id).cloned())
        .collect()
}

/// Encodes rows so that equal ones, and only those, have the same bytes. Nulls are equal.
struct RowEncoder {
    types: Vec<DataType>,
    converter: RowConverter,
}

impl RowEncoder {
    fn new(fields: &[NestedFieldRef]) -> Result<Self> {
        let types = fields.iter().map(|f| type_to_arrow_type(&f.field_type));
        let types = types
            .collect::<iceberg::Result<Vec<_>>>()
            .map_err(to_datafusion_error)?;
        let fields = types.iter().cloned().map(SortField::new).collect();
        Ok(Self {
            types,
            converter: RowConverter::new(fields)?,
        })
    }

    fn encode<'a>(
        &self,
        columns: impl Iterator<Item = &'a ArrayRef>,
    ) -> Result<datafusion::arrow::row::Rows> {
        let columns = columns.zip(&self.types).map(|(c, to)| cast(c, to));
        let columns = columns.collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(self.converter.convert_columns(&columns)?)
    }
}

/// The deleted rows of one data file.
pub struct RowFilter {
    path: String,
    /// The column with the positions of rows in the file.
    position: Option<usize>,
    positions: Vec<Arc<Held<Positions>>>,
    equal: Vec<EqualRows>,
    /// Lets readers of other parts of the file find the deletes.
    _in_use: Vec<Arc<LoadedDeletes>>,
}

struct EqualRows {
    columns: Vec<usize>,
    encoder: RowEncoder,
    /// Of different delete files.
    rows: Vec<Arc<Held<EqualKeys>>>,
}

impl RowFilter {
    pub fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        if self.positions.is_empty() && self.equal.is_empty() || batch.num_rows() == 0 {
            return Ok(batch);
        }
        let mut deleted = vec![false; batch.num_rows()];
        if !self.positions.is_empty() {
            let Some(position) = self.position else {
                return exec_err!("The positions of rows were not read");
            };
            let positions = batch.column(position).as_primitive::<Int64Type>().values();
            for vector in self.positions.iter().filter_map(|p| p.get(&self.path)) {
                mark_positions(vector, positions, &mut deleted);
            }
        }
        for equal in &self.equal {
            let columns = equal.columns.iter().map(|i| batch.column(*i));
            let encoded = equal.encoder.encode(columns)?;
            for (deleted, row) in deleted.iter_mut().zip(encoded.iter()) {
                *deleted = *deleted || equal.rows.iter().any(|rows| rows.contains(row.as_ref()));
            }
        }
        if !deleted.contains(&true) {
            return Ok(batch);
        }
        let kept = BooleanBuffer::collect_bool(deleted.len(), |i| !deleted[i]);
        Ok(filter_record_batch(&batch, &BooleanArray::new(kept, None))?)
    }
}

/// Both are in ascending order.
fn mark_positions(vector: &DeleteVector, positions: &[i64], deleted: &mut [bool]) {
    let mut vector = vector.iter();
    vector.advance_to(positions[0] as u64);
    let mut next = vector.next();
    for (position, deleted) in positions.iter().zip(deleted) {
        let position = *position as u64;
        while next.is_some_and(|n| n < position) {
            next = vector.next();
        }
        match next {
            Some(next) => *deleted = *deleted || next == position,
            None => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deletes_of_one_file_are_shared_while_in_use() {
        let deletes = DeleteFiles::new(FileIO::new_with_memory(), 1);
        for of in [None, Some("memory:/data".to_string())] {
            let delete = FileScanTaskDeleteFile::builder()
                .with_file_path(format!("memory:/deletes-{}", of.is_some()))
                .with_file_size_in_bytes(1)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_referenced_data_file(of.clone())
                .build()
                .unwrap();
            let cell = deletes.cell(&delete);
            assert!(Arc::ptr_eq(&cell, &deletes.cell(&delete)));
            let weak = Arc::downgrade(&cell);
            drop(cell);
            assert_eq!(weak.upgrade().is_none(), of.is_some());
        }
    }
}
