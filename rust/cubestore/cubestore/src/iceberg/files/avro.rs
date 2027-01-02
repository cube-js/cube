//! Reads Avro files.

use crate::iceberg::files::columns::FileColumn;
use crate::iceberg::files::source::FileSource;
use crate::iceberg::files::{FileBatches, FileRequest};
use arrow_avro::reader::{read_header_info, HeaderInfo, Reader, ReaderBuilder};
use arrow_avro::schema::AvroSchema;
use bytes::Bytes;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{exec_err, DataFusionError};
use datafusion::error::Result;
use futures::StreamExt;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::io::{Chain, Cursor, Read};
use std::ops::Range;
use std::sync::Arc;

const HEADER_SIZE: u64 = 64 << 10;
const MAX_HEADER_SIZE: u64 = 64 << 20;
/// Blocks are read this many bytes at a time, or one by one if they are larger.
pub(super) const READ_SIZE: u64 = 8 << 20;
const SYNC_SIZE: usize = 16;
/// Two numbers of up to 10 bytes each.
const MAX_BLOCK_HEADER_SIZE: usize = 20;
/// Types can refer to others, which makes them larger than what the file has.
const MAX_SCHEMA_NODES: usize = 100_000;

pub async fn open(source: FileSource, request: FileRequest) -> Result<FileBatches> {
    let (header, info) = read_header(&source).await?;
    let schema = info.writer_schema().map_err(avro_error)?.json_string;
    let schema = FileSchema::parse(&schema)?;
    let mut columns = schema.columns;
    request.assign_missing_ids(&mut columns);
    let read = request.columns_to_read(&columns);
    let reader_schema = project(schema.json, &read)?;

    let start = match request.range.start {
        0 => Some(info.header_len()),
        start => find_block(&source, &info.sync(), start).await?,
    };
    let blocks = Blocks {
        source,
        header,
        sync: info.sync(),
        reader_schema,
        batch_size: request.batch_size,
        next: start.unwrap_or(request.range.end),
        end: request.range.end,
        rows: 0,
        reader: None,
        has_columns: !read.is_empty(),
        rows_left: 0,
    };
    let batches = futures::stream::try_unfold(blocks, |mut blocks| async move {
        let next = blocks.next_batch().await?;
        Ok(next.map(|batch| (batch, blocks)))
    });
    Ok(FileBatches {
        columns: read.into_iter().map(|i| columns[i].clone()).collect(),
        batches: batches.boxed(),
    })
}

fn avro_error(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

async fn read_header(source: &FileSource) -> Result<(Bytes, HeaderInfo)> {
    let mut size = HEADER_SIZE;
    loop {
        let bytes = source.read(0..size.min(source.size())).await?;
        match read_header_info(Cursor::new(&bytes)) {
            Ok(info) => return Ok((bytes.slice(..info.header_len() as usize), info)),
            // It has no length of its own.
            Err(_) if size < source.size().min(MAX_HEADER_SIZE) => size *= 4,
            Err(e) => return Err(avro_error(e)),
        }
    }
}

/// Finds the first block that starts at the offset or after it. Every block, and the header,
/// ends with the same random bytes.
async fn find_block(source: &FileSource, sync: &[u8], offset: u64) -> Result<Option<u64>> {
    let mut start = offset.saturating_sub(SYNC_SIZE as u64);
    while start < source.size() {
        let end = (start + (1 << 20)).min(source.size());
        let bytes = source.read(start..end).await?;
        if let Some(found) = bytes.windows(SYNC_SIZE).position(|b| b == sync) {
            return Ok(Some(start + (found + SYNC_SIZE) as u64));
        }
        if end == source.size() {
            break;
        }
        start = end - (SYNC_SIZE as u64 - 1);
    }
    Ok(None)
}

/// The size of a block with everything around it, and how many rows it has.
fn parse_block_header(bytes: &[u8]) -> Result<Option<(u64, u64)>> {
    let mut rest = bytes;
    let (Some(rows), Some(size)) = (read_long(&mut rest)?, read_long(&mut rest)?) else {
        return Ok(None);
    };
    let (Ok(rows), Ok(size)) = (u64::try_from(rows), u64::try_from(size)) else {
        return exec_err!("The file is corrupt: a block has a negative size");
    };
    let around = bytes.len() - rest.len() + SYNC_SIZE;
    Ok(Some((size.saturating_add(around as u64), rows)))
}

fn read_long(bytes: &mut &[u8]) -> Result<Option<i64>> {
    let mut value = 0u64;
    for i in 0..10 {
        let Some((byte, rest)) = bytes.split_first() else {
            return Ok(None);
        };
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Ok(Some((value >> 1) as i64 ^ -((value & 1) as i64)));
        }
    }
    exec_err!("The file is corrupt: a number is too long")
}

type BlocksReader = Reader<Chain<Cursor<Bytes>, Cursor<Bytes>>>;

struct Blocks {
    source: FileSource,
    header: Bytes,
    sync: [u8; SYNC_SIZE],
    reader_schema: AvroSchema,
    batch_size: usize,
    /// The first block that was not read yet, and where the last one has to start before.
    next: u64,
    end: u64,
    /// Rows in the blocks before the ones that are read now.
    rows: u64,
    reader: Option<BlocksReader>,
    /// Without columns, the rows are only counted.
    has_columns: bool,
    rows_left: u64,
}

impl Blocks {
    async fn next_batch(&mut self) -> Result<Option<(u64, RecordBatch)>> {
        loop {
            if let Some(reader) = &mut self.reader {
                if let Some(batch) = reader.next().transpose()? {
                    let first_row = self.rows;
                    self.rows += batch.num_rows() as u64;
                    return Ok(Some((first_row, batch)));
                }
                self.reader = None;
            }
            if self.rows_left > 0 {
                let rows = self.rows_left.min(self.batch_size as u64);
                let options = RecordBatchOptions::new().with_row_count(Some(rows as usize));
                let schema = Arc::new(Schema::empty());
                let batch = RecordBatch::try_new_with_options(schema, vec![], &options)?;
                let first_row = self.rows;
                self.rows += rows;
                self.rows_left -= rows;
                return Ok(Some((first_row, batch)));
            }
            let Some((blocks, rows)) = self.read_blocks().await? else {
                return Ok(None);
            };
            if !self.has_columns {
                self.rows_left = rows;
                continue;
            }
            // The reader takes whole files, so this makes one of the blocks.
            let file = Cursor::new(self.header.clone()).chain(Cursor::new(blocks));
            let reader = ReaderBuilder::new()
                .with_batch_size(self.batch_size)
                .with_reader_schema(self.reader_schema.clone())
                .build(file)?;
            self.reader = Some(reader);
        }
    }

    async fn read_blocks(&mut self) -> Result<Option<(Bytes, u64)>> {
        if self.next >= self.end.min(self.source.size()) {
            return Ok(None);
        }
        let mut size = READ_SIZE;
        loop {
            let range: Range<u64> =
                self.next..self.next.saturating_add(size).min(self.source.size());
            let bytes = self.source.read(range.clone()).await?;
            let (mut length, mut rows) = (0usize, 0u64);
            let mut missing = 0;
            while length < bytes.len() && self.next + (length as u64) < self.end {
                let rest = &bytes[length..];
                let header = &rest[..rest.len().min(MAX_BLOCK_HEADER_SIZE)];
                let (block, block_rows) = match parse_block_header(header)? {
                    Some(block) => block,
                    None => (MAX_BLOCK_HEADER_SIZE as u64, 0),
                };
                if block > rest.len() as u64 {
                    missing = block;
                    break;
                }
                let block = block as usize;
                if rest[block - SYNC_SIZE..block] != self.sync {
                    return exec_err!("The file is corrupt: a block doesn't end where it should");
                }
                length += block;
                rows = rows.saturating_add(block_rows);
            }
            if length > 0 {
                self.next += length as u64;
                return Ok(Some((bytes.slice(..length), rows)));
            }
            if range.end == self.source.size() || missing > self.source.size() - self.next {
                return exec_err!("The file is corrupt: its last block is cut off");
            }
            size = missing.max(size + 1);
        }
    }
}

#[cfg(test)]
pub fn columns_of_schema(schema: &str) -> Result<Vec<FileColumn>> {
    Ok(FileSchema::parse(schema)?.columns)
}

struct FileSchema {
    /// The record of a row, with every type written out where it is used.
    json: Map<String, Value>,
    columns: Vec<FileColumn>,
}

impl FileSchema {
    fn parse(schema: &str) -> Result<Self> {
        let mut schema = serde_json::from_str(schema).map_err(avro_error)?;
        let mut types = NamedTypes::default();
        types.expand(&mut schema, "")?;
        let Value::Object(json) = schema else {
            return exec_err!("The rows of the file are not records");
        };
        let columns = record_fields(&json);
        Ok(Self { json, columns })
    }
}

/// Columns can share a type that only the first of them defines, which may not be read.
#[derive(Default)]
struct NamedTypes {
    types: HashMap<String, Value>,
    nodes: usize,
}

impl NamedTypes {
    fn expand(&mut self, schema: &mut Value, namespace: &str) -> Result<()> {
        self.nodes += 1;
        if self.nodes > MAX_SCHEMA_NODES {
            return exec_err!("The schema of the file is too large");
        }
        match schema {
            Value::String(name) => {
                let full = full_name(name, namespace);
                let known = self.types.get(&full).or_else(|| self.types.get(name));
                if let Some(known) = known.cloned() {
                    self.nodes += count_nodes(&known);
                    *schema = known;
                }
            }
            Value::Array(variants) => {
                for variant in variants {
                    self.expand(variant, namespace)?;
                }
            }
            Value::Object(object) => {
                let kind = object.get("type").and_then(Value::as_str);
                let is_named = matches!(kind, Some("record" | "enum" | "fixed" | "error"));
                let name = object.get("name").and_then(Value::as_str);
                let name = name.filter(|_| is_named).map(|name| {
                    let own = object.get("namespace").and_then(Value::as_str);
                    full_name(name, own.unwrap_or(namespace))
                });
                let namespace = match name.as_ref() {
                    Some(name) => name.rsplit_once('.').map_or("", |(space, _)| space),
                    None => namespace,
                }
                .to_string();
                if let Some(Value::Array(fields)) = object.get_mut("fields") {
                    for field in fields {
                        if let Some(field_type) = field.get_mut("type") {
                            self.expand(field_type, &namespace)?;
                        }
                    }
                }
                for key in ["items", "values"] {
                    if let Some(child) = object.get_mut(key) {
                        self.expand(child, &namespace)?;
                    }
                }
                // Such as {"type": {"type": "array", ...}}.
                if let Some(child @ (Value::Object(_) | Value::Array(_))) = object.get_mut("type") {
                    self.expand(child, &namespace)?;
                }
                if let Some(name) = name {
                    self.types.insert(name, schema.clone());
                }
            }
            _ => {}
        }
        Ok(())
    }
}

fn count_nodes(value: &Value) -> usize {
    match value {
        Value::Array(values) => 1 + values.iter().map(count_nodes).sum::<usize>(),
        Value::Object(object) => 1 + object.values().map(count_nodes).sum::<usize>(),
        _ => 1,
    }
}

fn full_name(name: &str, namespace: &str) -> String {
    if name.contains('.') || namespace.is_empty() {
        name.to_string()
    } else {
        format!("{}.{}", namespace, name)
    }
}

/// The schema without the other columns.
fn project(mut schema: Map<String, Value>, read: &[usize]) -> Result<AvroSchema> {
    if let Some(Value::Array(fields)) = schema.get_mut("fields") {
        *fields = read.iter().map(|i| fields[*i].clone()).collect();
    }
    let json = serde_json::to_string(&schema).map_err(avro_error)?;
    Ok(AvroSchema::new(json))
}

fn id(object: &Map<String, Value>, key: &str) -> Option<i32> {
    object.get(key)?.as_i64()?.try_into().ok()
}

fn record_fields(record: &Map<String, Value>) -> Vec<FileColumn> {
    let Some(Value::Array(fields)) = record.get("fields") else {
        return Vec::new();
    };
    let fields = fields.iter().filter_map(Value::as_object);
    let fields = fields.map(|field| FileColumn {
        id: id(field, "field-id"),
        name: field
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        children: field.get("type").map(children).unwrap_or_default(),
    });
    fields.collect()
}

fn children(schema: &Value) -> Vec<FileColumn> {
    let object = match schema {
        // A type or null.
        Value::Array(variants) => {
            let mut types = variants.iter().filter(|v| v.as_str() != Some("null"));
            return match (types.next(), types.next()) {
                (Some(only), None) => children(only),
                _ => Vec::new(),
            };
        }
        Value::Object(object) => object,
        _ => return Vec::new(),
    };
    let child = |schema: &str, id_key: &str| FileColumn {
        id: id(object, id_key),
        name: String::new(),
        children: object.get(schema).map(children).unwrap_or_default(),
    };
    match object.get("type") {
        Some(Value::String(kind)) => match kind.as_str() {
            "record" => record_fields(object),
            "map" => FileColumn::map(
                FileColumn {
                    id: id(object, "key-id"),
                    ..Default::default()
                },
                child("values", "value-id"),
            ),
            "array" => {
                let is_map = object.get("logicalType").and_then(Value::as_str) == Some("map");
                let element = child("items", "element-id");
                match <[FileColumn; 2]>::try_from(element.children.clone()) {
                    Ok([key, value]) if is_map => FileColumn::map(key, value),
                    _ => FileColumn::list(element),
                }
            }
            _ => Vec::new(),
        },
        Some(nested) => children(nested),
        None => Vec::new(),
    }
}
