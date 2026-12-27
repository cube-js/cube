//! Reads ORC files.

use crate::iceberg::files::columns::FileColumn;
use crate::iceberg::files::orc_statistics::may_match;
use crate::iceberg::files::source::{FileParts, FileSource};
use crate::iceberg::files::{FileBatches, FileRequest};
use bytes::Bytes;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{exec_err, DataFusionError};
use datafusion::error::Result;
use futures::StreamExt;
use iceberg::expr::BoundPredicate;
use iceberg::spec::{NestedFieldRef, PrimitiveType, Type};
use orc_rust::array_decoder::NaiveStripeDecoder;
use orc_rust::compression::{Compression, Decompressor};
use orc_rust::projection::ProjectionMask;
use orc_rust::proto;
use orc_rust::reader::metadata::{read_metadata, FileMetadata};
use orc_rust::reader::ChunkReader;
use orc_rust::schema::{ArrowSchemaOptions, DataType, RootDataType, TimestampPrecision};
use orc_rust::stripe::{Stripe, StripeMetadata};
use prost_orc::Message;
use std::collections::VecDeque;
use std::io::Read;
use std::ops::Range;

const FIELD_ID: &str = "iceberg.id";
/// Enough for the footer of most files.
pub(super) const TAIL_SIZE: u64 = 256 << 10;
/// Of nested columns.
const MAX_TYPE_DEPTH: usize = 100;

pub async fn open(source: FileSource, request: FileRequest) -> Result<FileBatches> {
    let file = read_footer(&source).await?;
    let root = file.metadata.root_data_type();
    let mut columns = root
        .children()
        .iter()
        .map(|c| to_column(c.name(), c.data_type(), &file.types))
        .collect::<Vec<_>>();
    request.assign_missing_ids(&mut columns);
    let read = request.columns_to_read(&columns);
    let indices = read.iter().map(|i| &root.children()[*i]);
    let indices = indices.map(|c| c.data_type().column_index());
    let projected = root.project(&ProjectionMask::roots(root, indices.collect::<Vec<_>>()));

    let mut stripes = VecDeque::new();
    let mut rows = 0;
    for stripe in file.metadata.stripe_metadatas() {
        let first_row = rows;
        rows += stripe.number_of_rows();
        // A stripe belongs to the part of the file that it starts in.
        if request.range.contains(&stripe.offset())
            && file.may_match(&columns, stripe, request.predicate.as_ref())
        {
            stripes.push_back((first_row, stripe.clone()));
        }
    }
    let columns = read.iter().map(|i| columns[*i].clone()).collect::<Vec<_>>();
    let stripes = Stripes {
        schema: arrow_schema(&projected, &columns, &request.fields),
        source,
        metadata: file.metadata,
        projected,
        batch_size: request.batch_size,
        stripes,
        rows: 0,
        decoder: None,
    };
    let batches = futures::stream::try_unfold(stripes, |mut stripes| async move {
        let next = stripes.next_batch().await?;
        Ok(next.map(|batch| (batch, stripes)))
    });
    Ok(FileBatches {
        columns,
        batches: batches.boxed(),
    })
}

fn orc_error(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

struct Footer {
    metadata: FileMetadata,
    types: Vec<proto::Type>,
    has_reliable_statistics: bool,
}

async fn read_footer(source: &FileSource) -> Result<Footer> {
    let size = source.size();
    let mut tail = source
        .read_ranges(vec![size.saturating_sub(TAIL_SIZE)..size])
        .await?;
    let postscript_size = match size.checked_sub(1) {
        Some(last) => u64::from(tail.get_bytes(last, 1)?[0]),
        None => return exec_err!("The file is empty"),
    };
    // All of these are before one another at the end of the file.
    let before = |end: u64, length: u64| match end.checked_sub(length) {
        Some(start) => Ok(start),
        None => exec_err!("The file is corrupt: its footer is larger than the file"),
    };
    let postscript_start = before(size - 1, postscript_size)?;
    let postscript = tail.get_bytes(postscript_start, postscript_size)?;
    let postscript = proto::PostScript::decode(postscript).map_err(orc_error)?;
    let footer_start = before(postscript_start, postscript.footer_length())?;
    let start = before(footer_start, postscript.metadata_length())?;
    if start < size.saturating_sub(TAIL_SIZE) {
        tail = source.read_ranges(vec![start..size]).await?;
    }
    let bytes = tail.get_bytes(footer_start, postscript.footer_length())?;
    let footer: proto::Footer = decode(bytes, compression(&postscript)?)?;
    check_types(&footer.types)?;
    let metadata = read_metadata(&mut tail).map_err(orc_error)?;
    if !footer.encryption.is_none() {
        return exec_err!("Encrypted ORC files are not supported");
    }
    Ok(Footer {
        metadata,
        types: footer.types,
        // Older writers computed the largest value wrong (HIVE-8732).
        has_reliable_statistics: postscript.writer_version() > 0,
    })
}

/// The reader doesn't check that types are a tree before it walks them, and it overflows the stack
/// if they are not.
pub(super) fn check_types(types: &[proto::Type]) -> Result<()> {
    // Of each type below the root. Parents come before their children.
    let mut depths = vec![0; types.len()];
    for (i, parent) in types.iter().enumerate() {
        for child in &parent.subtypes {
            let child = *child as usize;
            if child <= i || depths.get(child) != Some(&0) || depths[i] == MAX_TYPE_DEPTH {
                return exec_err!("The file is corrupt: its types are not a tree, or too deep");
            }
            depths[child] = depths[i] + 1;
        }
    }
    Ok(())
}

/// The reader tells the compression only with the metadata of a file, so this makes a small file
/// that has the same.
fn compression(postscript: &proto::PostScript) -> Result<Option<Compression>> {
    let root = proto::Type {
        kind: Some(proto::r#type::Kind::Struct as i32),
        ..Default::default()
    };
    let footer = proto::Footer {
        types: vec![root],
        ..Default::default()
    };
    let footer = footer.encode_to_vec();
    let mut file = Vec::new();
    if postscript.compression() != proto::CompressionKind::None {
        // The header of a block that is not compressed.
        file.extend([(footer.len() as u8) << 1 | 1, 0, 0]);
    }
    file.extend(footer);
    let postscript = proto::PostScript {
        footer_length: Some(file.len() as u64),
        metadata_length: Some(0),
        ..postscript.clone()
    };
    let postscript = postscript.encode_to_vec();
    let size = postscript.len() as u8;
    file.extend(postscript);
    file.push(size);
    let metadata = read_metadata(&mut Bytes::from(file)).map_err(orc_error)?;
    Ok(metadata.compression())
}

fn decode<T: Message + Default>(bytes: Bytes, compression: Option<Compression>) -> Result<T> {
    let mut buffer = Vec::new();
    Decompressor::new(bytes, compression, Vec::new()).read_to_end(&mut buffer)?;
    T::decode(buffer.as_slice()).map_err(orc_error)
}

impl Footer {
    fn may_match(
        &self,
        columns: &[FileColumn],
        stripe: &StripeMetadata,
        predicate: Option<&BoundPredicate>,
    ) -> bool {
        let Some(predicate) = predicate.filter(|_| self.has_reliable_statistics) else {
            return true;
        };
        let root = self.metadata.root_data_type();
        may_match(predicate, &|id| {
            let i = columns.iter().position(|c| c.id == Some(id))?;
            let i = root.children()[i].data_type().column_index();
            stripe.column_statistics().get(i)
        })
    }
}

fn to_column(name: &str, column: &DataType, types: &[proto::Type]) -> FileColumn {
    let attributes = types
        .get(column.column_index())
        .map_or(&[][..], |t| &t.attributes);
    let id = attributes.iter().find(|a| a.key() == FIELD_ID);
    let children = match column {
        DataType::Struct { children, .. } => children
            .iter()
            .map(|c| to_column(c.name(), c.data_type(), types))
            .collect(),
        DataType::List { child, .. } => FileColumn::list(to_column("", child, types)),
        DataType::Map { key, value, .. } => {
            FileColumn::map(to_column("", key, types), to_column("", value, types))
        }
        _ => Vec::new(),
    };
    FileColumn {
        id: id.and_then(|a| a.value().parse().ok()),
        name: name.to_string(),
        children,
    }
}

/// Timestamps in ORC always have nanoseconds, but in that unit the range of years is small.
fn arrow_schema(
    root: &RootDataType,
    columns: &[FileColumn],
    fields: &[NestedFieldRef],
) -> SchemaRef {
    let fields = root.children().iter().zip(columns).map(|(from, column)| {
        let field = fields.iter().find(|f| Some(f.id) == column.id);
        let precision = match field {
            Some(field) if has_nanoseconds(&field.field_type) => TimestampPrecision::Nanosecond,
            _ => TimestampPrecision::Microsecond,
        };
        let options = ArrowSchemaOptions::new().with_timestamp_precision(precision);
        let data_type = from.data_type().to_arrow_data_type_with_options(options);
        Field::new(from.name(), data_type, true)
    });
    Schema::new(fields.collect::<Vec<_>>()).into()
}

fn has_nanoseconds(field_type: &Type) -> bool {
    match field_type {
        Type::Primitive(t) => {
            matches!(t, PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs)
        }
        Type::Struct(s) => s.fields().iter().any(|f| has_nanoseconds(&f.field_type)),
        Type::List(l) => has_nanoseconds(&l.element_field.field_type),
        Type::Map(m) => {
            has_nanoseconds(&m.key_field.field_type) || has_nanoseconds(&m.value_field.field_type)
        }
        _ => false,
    }
}

struct Stripes {
    source: FileSource,
    metadata: FileMetadata,
    projected: RootDataType,
    schema: SchemaRef,
    batch_size: usize,
    /// With the position of the first row in the file.
    stripes: VecDeque<(u64, StripeMetadata)>,
    /// The position of the next row of the decoder.
    rows: u64,
    decoder: Option<NaiveStripeDecoder>,
}

impl Stripes {
    async fn next_batch(&mut self) -> Result<Option<(u64, RecordBatch)>> {
        loop {
            if let Some(decoder) = &mut self.decoder {
                if let Some(batch) = decoder.next().transpose().map_err(orc_error)? {
                    let first_row = self.rows;
                    self.rows += batch.num_rows() as u64;
                    return Ok(Some((first_row, batch)));
                }
                self.decoder = None;
            }
            let Some((first_row, stripe)) = self.stripes.pop_front() else {
                return Ok(None);
            };
            let mut parts =
                read_stripe(&self.source, &self.metadata, &self.projected, &stripe).await?;
            let stripe = Stripe::new(&mut parts, &self.metadata, &self.projected, &stripe);
            let decoder = NaiveStripeDecoder::new(
                stripe.map_err(orc_error)?,
                self.schema.clone(),
                self.batch_size,
            );
            self.decoder = Some(decoder.map_err(orc_error)?);
            self.rows = first_row;
        }
    }
}

/// Reads what the columns need.
async fn read_stripe(
    source: &FileSource,
    metadata: &FileMetadata,
    projected: &RootDataType,
    stripe: &StripeMetadata,
) -> Result<FileParts> {
    let lengths = [
        stripe.index_length(),
        stripe.data_length(),
        stripe.footer_length(),
    ];
    let end = lengths
        .iter()
        .try_fold(stripe.offset(), |end, l| end.checked_add(*l));
    let Some(end) = end.filter(|end| *end <= source.size()) else {
        return exec_err!("The file is corrupt: a stripe ends after the file");
    };
    if end - stripe.offset() <= source.limits.small_stripe {
        return source.read_ranges(vec![stripe.offset()..end]).await;
    }
    let footer_range = stripe.footer_offset()..end;
    let footer = source.read(footer_range.clone()).await?;
    let footer: proto::StripeFooter = decode(footer, metadata.compression())?;
    let mut ranges: Vec<Range<u64>> = vec![footer_range];
    let mut offset = stripe.offset();
    for stream in &footer.streams {
        let start = offset;
        offset = offset.saturating_add(stream.length());
        if projected.contains_column_index(stream.column() as usize) {
            ranges.push(start..offset);
        }
    }
    source.read_ranges(ranges).await
}
