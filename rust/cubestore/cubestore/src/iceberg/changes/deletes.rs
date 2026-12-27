//! Writes the files that delete rows by their position in a data file: Parquet files for tables of
//! format version 2, deletion vectors for later ones.

use crate::iceberg::changes::exec::Positions;
use crate::iceberg::commit::{
    current_manifests, is_deletion_vector, may_delete_from, read_manifests,
};
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::delete_vector::DeleteVector;
use iceberg::metadata_columns::RESERVED_FIELD_ID_POS;
use iceberg::puffin::{Blob, CompressionCodec, PuffinWriter, DELETION_VECTOR_V1};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, PartitionKey,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::position_delete_writer::{
    position_delete_schema, PositionDeleteFileWriterBuilder,
};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Error, ErrorKind, Result};
use roaring::RoaringTreemap;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

/// Delete files that are written or read at a time.
const CONCURRENCY: usize = 16;
/// Positions that are written at a time.
const BATCH_SIZE: usize = 1 << 16;
/// Batches that are read before the size of the bitmaps is measured again.
const MEASURED_BATCHES: usize = 16;
const DELETION_VECTOR_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// What a puffin file starts with.
const PUFFIN_MAGIC_SIZE: usize = 4;

/// The files that a statement which deletes rows adds and removes.
#[derive(Default)]
pub struct Deletes {
    /// Data files that have no rows left.
    pub removed_data_files: Vec<DataFile>,
    pub removed_delete_files: Vec<DataFile>,
    pub added: Vec<DataFile>,
    /// Data files that the added files are for.
    pub changed_data_files: Vec<DataFile>,
}

/// Writes the deletes of rows at `positions`. Adds each file to `written` before it is there.
pub async fn write_deletes(
    table: &Table,
    positions: Positions,
    memory: &MemoryReservation,
    written: &mut Vec<String>,
) -> Result<Deletes> {
    if positions.is_empty() {
        return Ok(Deletes::default());
    }
    let has_vectors = table.metadata().format_version() >= FormatVersion::V3;
    let mut files = find_files(table, &positions, has_vectors, memory).await?;
    let mut deletes = Deletes::default();
    let mut to_write = Vec::new();
    for (path, mut positions) in positions {
        let file = files.data.remove(&path);
        let file = file.ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("{} isn't a data file of the table", path),
            )
        })?;
        // The new file replaces those that were there for this data file.
        if let Some(vector) = files.vectors.remove(&path) {
            deletes.removed_delete_files.push(vector);
        }
        if let Some(older) = files.older.remove(&path) {
            positions |= older;
        }
        if positions.len() >= file.record_count() {
            deletes.removed_data_files.push(file);
        } else {
            to_write.push((file, positions));
        }
    }
    // Files with the deletes of one data file go with it, so the commit doesn't need to be told.
    deletes.removed_delete_files.extend(files.replaced);
    let removed = deletes.removed_data_files.iter().map(|f| f.file_path());
    let removed = removed.map(str::to_string).collect::<HashSet<_>>();
    deletes.removed_delete_files.retain(|vector| {
        let of = vector.referenced_data_file();
        of.is_none_or(|of| !removed.contains(&of))
    });
    if to_write.is_empty() {
        return Ok(deletes);
    }
    deletes.changed_data_files = to_write.iter().map(|(file, _)| file.clone()).collect();
    deletes.added = if has_vectors {
        write_vectors(table, &to_write, written).await?
    } else {
        let names = to_write.iter().map(|_| Uuid::new_v4().to_string());
        let names = names.collect::<Vec<_>>();
        let locations = DefaultLocationGenerator::new(table.metadata())?;
        for ((file, _), name) in to_write.iter().zip(&names) {
            let key = partition_key(table, file)?;
            let name = format!("{}-00000.parquet", name);
            written.push(locations.generate_location(Some(&key), &name));
        }
        let files = to_write.into_iter().zip(names);
        let files = files
            .map(|((file, positions), name)| write_position_deletes(table, file, positions, name));
        futures::stream::iter(files)
            .buffer_unordered(CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?
            .concat()
    };
    Ok(deletes)
}

#[derive(Default)]
struct FoundFiles {
    data: HashMap<String, DataFile>,
    /// Deletion vectors by the path of the data file.
    vectors: HashMap<String, DataFile>,
    /// Deletes in vectors and Parquet files. Before version 3 only those for one data file.
    older: HashMap<String, RoaringTreemap>,
    /// Those of these files that are only for one changed data file.
    replaced: Vec<DataFile>,
    /// For `older`.
    memory: Vec<MemoryReservation>,
}

async fn find_files(
    table: &Table,
    positions: &Positions,
    has_vectors: bool,
    reserved: &MemoryReservation,
) -> Result<FoundFiles> {
    let mut found = FoundFiles::default();
    let mut older = Vec::new();
    let manifests = current_manifests(table).await?;
    let manifests = manifests
        .into_iter()
        .filter(|m| m.has_added_files() || m.has_existing_files())
        .collect();
    let mut manifests = read_manifests(table, manifests);
    while let Some((_, manifest)) = manifests.try_next().await? {
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            let file = entry.data_file();
            match file.content_type() {
                DataContentType::Data => {
                    if positions.contains_key(file.file_path()) {
                        found
                            .data
                            .insert(file.file_path().to_string(), file.clone());
                    }
                }
                DataContentType::PositionDeletes if is_deletion_vector(file) => {
                    let of = file.referenced_data_file();
                    if let Some(of) = of.filter(|of| positions.contains_key(of)) {
                        found.vectors.insert(of, file.clone());
                    }
                }
                DataContentType::PositionDeletes => {
                    // Others stay in use, but not next to a deletion vector.
                    let is_replaced = file.referenced_data_file().is_some()
                        && file.file_format() == DataFileFormat::Parquet;
                    if has_vectors || is_replaced {
                        older.push(file.clone());
                    }
                }
                DataContentType::EqualityDeletes => {}
            }
        }
    }
    // Data files with a deletion vector don't use them.
    let data = found.data.iter();
    let data = data.filter(|(path, _)| !found.vectors.contains_key(*path));
    let data = data.map(|(_, file)| file).collect::<Vec<_>>();
    let paths = data.iter().map(|file| file.file_path());
    let paths = paths.collect::<HashSet<_>>();
    older.retain(|deletes| match deletes.referenced_data_file() {
        Some(path) => paths.contains(path.as_str()),
        None => {
            let mut data = data.iter();
            data.any(|file| may_delete_from(table.metadata(), deletes, file))
        }
    });
    let read = older.iter().map(|file| {
        let (held, paths) = (reserved.new_empty(), &paths);
        async move {
            let deletes = read_position_deletes(table, file, paths, &held).await?;
            Ok::<_, Error>((deletes, held))
        }
    });
    let mut read = futures::stream::iter(read.collect::<Vec<_>>()).buffer_unordered(CONCURRENCY);
    let mut all = HashMap::<String, RoaringTreemap>::new();
    let mut memory = Vec::new();
    while let Some((deletes, held)) = read.try_next().await? {
        memory.push(held);
        for (path, positions) in deletes {
            *all.entry(path).or_default() |= positions;
        }
    }
    drop(read);
    let read = found.vectors.iter().map(|(path, vector)| async move {
        let deletes = read_vector(table, vector, reserved).await?;
        Ok::<_, Error>((path.clone(), deletes))
    });
    let read = futures::stream::iter(read.collect::<Vec<_>>()).buffer_unordered(CONCURRENCY);
    // Data files with a vector have no other deletes here.
    all.extend(read.try_collect::<Vec<_>>().await?);
    older.retain(|deletes| deletes.referenced_data_file().is_some());
    found.older = all;
    found.replaced = older;
    found.memory = memory;
    Ok(found)
}

/// `held` grows by the size of the vector.
async fn read_vector(
    table: &Table,
    vector: &DataFile,
    held: &MemoryReservation,
) -> Result<RoaringTreemap> {
    let offset = vector.content_offset().map(u64::try_from);
    let size = vector.content_size_in_bytes().map(u64::try_from);
    let (Some(Ok(offset)), Some(Ok(size))) = (offset, size) else {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("{} has no place for a deletion vector", vector.file_path()),
        ));
    };
    let needed = usize::try_from(size).unwrap_or(usize::MAX);
    held.try_grow(needed).map_err(out_of_memory)?;
    let input = table.file_io().new_input(vector.file_path())?;
    let bytes = input.reader().await?.read(offset..offset + size).await?;
    let vector = DeleteVector::deserialize(&bytes)?;
    let positions = vector.iter().collect();
    Ok(positions)
}

fn out_of_memory(error: DataFusionError) -> Error {
    Error::new(ErrorKind::Unexpected, error.to_string())
}

fn size_of(positions: &Positions) -> usize {
    let sizes = positions.iter();
    let sizes = sizes.map(|(path, positions)| path.len() + positions.serialized_size());
    sizes.sum()
}

/// Reads the deletes from the data files at `paths`. `held` has their size afterwards.
async fn read_position_deletes(
    table: &Table,
    file: &DataFile,
    paths: &HashSet<&str>,
    held: &MemoryReservation,
) -> Result<Positions> {
    if file.file_format() != DataFileFormat::Parquet {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!("Deletes in {} files can't be changed", file.file_format()),
        ));
    }
    let invalid = |e: String| {
        let message = format!("Unable to read deletes from {}", file.file_path());
        Error::new(ErrorKind::DataInvalid, message).with_source(std::io::Error::other(e))
    };
    let size = usize::try_from(file.file_size_in_bytes()).unwrap_or(usize::MAX);
    held.try_resize(size).map_err(out_of_memory)?;
    let bytes = table.file_io().new_input(file.file_path())?.read().await?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .and_then(|reader| reader.with_batch_size(BATCH_SIZE).build())
        .map_err(|e| invalid(e.to_string()))?;
    let mut all = Positions::new();
    for (i, batch) in reader.enumerate() {
        if i % MEASURED_BATCHES == 0 {
            let needed = size.saturating_add(size_of(&all));
            held.try_resize(needed).map_err(out_of_memory)?;
        }
        let batch = batch.map_err(|e| invalid(e.to_string()))?;
        let column = |i: usize| (i < batch.num_columns()).then(|| batch.column(i));
        let files = column(0).and_then(|c| c.as_string_opt::<i32>());
        let positions = column(1).and_then(|c| c.as_primitive_opt::<Int64Type>());
        let (Some(files), Some(positions)) = (files, positions) else {
            return Err(invalid("unexpected columns".to_string()));
        };
        for (path, position) in files.iter().zip(positions).filter_map(|(a, b)| a.zip(b)) {
            let position = u64::try_from(position).map_err(|e| invalid(e.to_string()))?;
            if let Some(known) = all.get_mut(path) {
                known.insert(position);
            } else if paths.contains(path) {
                all.insert(path.to_string(), RoaringTreemap::from_iter([position]));
            }
        }
    }
    held.try_resize(size_of(&all)).map_err(out_of_memory)?;
    Ok(all)
}

fn partition_key(table: &Table, file: &DataFile) -> Result<PartitionKey> {
    let metadata = table.metadata();
    let spec = metadata.partition_spec_by_id(file.partition_spec_id());
    let spec = spec.ok_or_else(|| {
        let message = format!("{} has an unknown partition spec", file.file_path());
        Error::new(ErrorKind::DataInvalid, message)
    })?;
    let schema = crate::iceberg::commit::schema_of_spec(metadata, spec);
    Ok(PartitionKey::new(
        spec.as_ref().clone(),
        schema,
        file.partition().clone(),
    ))
}

/// Writes a file that is only for one data file, so that reads of others don't open it.
async fn write_position_deletes(
    table: &Table,
    file: DataFile,
    positions: RoaringTreemap,
    name: String,
) -> Result<Vec<DataFile>> {
    let schema = position_delete_schema();
    let arrow_schema = Arc::new(schema_to_arrow_schema(&schema)?);
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        // Readers tell from the statistics which file it is about.
        .set_statistics_truncate_length(None)
        .build();
    let writer = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(properties, schema),
        usize::MAX,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(name, None, DataFileFormat::Parquet),
    );
    let mut writer = PositionDeleteFileWriterBuilder::new(writer)
        .build(Some(partition_key(table, &file)?))
        .await?;
    let mut positions = positions.into_iter().map(|position| position as i64);
    loop {
        let batch = positions.by_ref().take(BATCH_SIZE).collect::<Vec<_>>();
        if batch.is_empty() {
            break;
        }
        let paths = std::iter::repeat_n(file.file_path(), batch.len());
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(paths)),
            Arc::new(Int64Array::from(batch)),
        ];
        let batch = RecordBatch::try_new(arrow_schema.clone(), columns);
        let batch = batch.map_err(|e| {
            Error::new(ErrorKind::Unexpected, "Unable to build deletes").with_source(e)
        })?;
        writer.write(batch).await?;
    }
    let written = writer.close().await?;
    written.iter().map(|w| only_for(w, &file)).collect()
}

/// Tells in the entry of a delete file which data file it is for.
fn only_for(deletes: &DataFile, file: &DataFile) -> Result<DataFile> {
    let entry = DataFileBuilder::default()
        .content(deletes.content_type())
        .file_path(deletes.file_path().to_string())
        .file_format(deletes.file_format())
        .partition(file.partition().clone())
        .partition_spec_id(file.partition_spec_id())
        .record_count(deletes.record_count())
        .file_size_in_bytes(deletes.file_size_in_bytes())
        .column_sizes(deletes.column_sizes().clone())
        .value_counts(deletes.value_counts().clone())
        .null_value_counts(deletes.null_value_counts().clone())
        .lower_bounds(deletes.lower_bounds().clone())
        .upper_bounds(deletes.upper_bounds().clone())
        .split_offsets(deletes.split_offsets().map(<[i64]>::to_vec))
        .referenced_data_file(Some(file.file_path().to_string()))
        .build();
    entry.map_err(invalid_entry)
}

fn invalid_entry(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(ErrorKind::Unexpected, "Unable to describe a delete file").with_source(error)
}

/// Writes one file with the deletion vectors of all changed data files.
async fn write_vectors(
    table: &Table,
    deletes: &[(DataFile, RoaringTreemap)],
    written: &mut Vec<String>,
) -> Result<Vec<DataFile>> {
    let name = format!("{}-deletes.puffin", Uuid::new_v4());
    let path = DefaultLocationGenerator::new(table.metadata())?.generate_location(None, &name);
    written.push(path.clone());
    let output = table.file_io().new_output(&path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await?;
    let mut offset = PUFFIN_MAGIC_SIZE;
    let mut places = Vec::with_capacity(deletes.len());
    for (file, positions) in deletes {
        let data = serialize_vector(positions)?;
        let size = data.len();
        let properties = [
            ("referenced-data-file", file.file_path().to_string()),
            ("cardinality", positions.len().to_string()),
        ];
        let blob = Blob::builder()
            .r#type(DELETION_VECTOR_V1.to_string())
            .fields(vec![RESERVED_FIELD_ID_POS])
            // Not known before the commit.
            .snapshot_id(-1)
            .sequence_number(-1)
            .data(data)
            .properties(properties.map(|(k, v)| (k.to_string(), v)).into())
            .build();
        writer.add(blob, CompressionCodec::None).await?;
        places.push((offset as i64, size as i64));
        offset += size;
    }
    let file_size = writer.close().await?.size;
    let entries = deletes.iter().zip(places);
    entries
        .map(|((file, positions), (offset, size))| {
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(path.clone())
                .file_format(DataFileFormat::Puffin)
                .partition(file.partition().clone())
                .partition_spec_id(file.partition_spec_id())
                .record_count(positions.len())
                .file_size_in_bytes(file_size)
                .referenced_data_file(Some(file.file_path().to_string()))
                .content_offset(Some(offset))
                .content_size_in_bytes(Some(size))
                .build()
                .map_err(invalid_entry)
        })
        .collect()
}

/// The length, a fixed value, the bitmaps and a checksum, as the Puffin specification has it.
fn serialize_vector(positions: &RoaringTreemap) -> Result<Vec<u8>> {
    let length = DELETION_VECTOR_MAGIC.len() + positions.serialized_size();
    let prefix = u32::try_from(length).map_err(|e| {
        Error::new(ErrorKind::DataInvalid, "Too many deleted rows in one file").with_source(e)
    })?;
    let mut bytes = Vec::with_capacity(length + 8);
    bytes.extend(prefix.to_be_bytes());
    bytes.extend(DELETION_VECTOR_MAGIC);
    positions.serialize_into(&mut bytes).map_err(|e| {
        Error::new(ErrorKind::Unexpected, "Unable to write a deletion vector").with_source(e)
    })?;
    let checksum = crc32fast::hash(&bytes[4..]);
    bytes.extend(checksum.to_be_bytes());
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vectors_can_be_read() {
        let positions = [0, 1, 70_000, 1 << 33, (1 << 33) + 1];
        let bytes = serialize_vector(&positions.into_iter().collect()).unwrap();
        let vector = DeleteVector::deserialize(&bytes).unwrap();
        assert_eq!(vector.iter().collect::<Vec<_>>(), positions);
    }
}
