use core::mem;
use memchr;
use std::convert::TryFrom;
use std::io::SeekFrom;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_compression::tokio::bufread::GzipDecoder;
use async_trait::async_trait;
use bigdecimal::{BigDecimal, Num};
use datafusion::arrow::array::{ArrayBuilder, ArrayRef};
use datafusion::cube_ext;
use futures::future::join_all;
use futures::{Stream, StreamExt};
use itertools::Itertools;
use mockall::automock;
use num::ToPrimitive;
use pin_project_lite::pin_project;
use tempfile::TempPath;
use tokio::fs::File;
use tokio::io::{AsyncBufRead, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::task::JoinHandle;

use cubehll::HllSketch;

use crate::config::injection::DIService;
use crate::config::ConfigObj;
use crate::cube_ext::ordfloat::OrdF64;
use crate::import::host_filter::{HttpLocationError, LocationHostFilter, LocationHttpClient};
use crate::import::limits::ConcurrencyLimits;
use crate::metastore::table::Table;
use crate::metastore::{is_valid_plain_binary_hll, HllFlavour, IdRow};
use crate::metastore::{Column, ColumnType, ImportFormat, MetaStore};
use crate::queryplanner::trace_data_loaded::DataLoadedSize;
use crate::remotefs::RemoteFs;
use crate::sql::timestamp_from_string;
use crate::store::ChunkDataStore;
use crate::streaming::StreamingService;
use crate::table::data::{append_value, create_array_builders};
use crate::table::{Row, TableValue};
use crate::util::batch_memory::columns_vec_buffer_size;
use crate::util::decimal::{Decimal, Decimal96};
use crate::util::int96::Int96;
use crate::util::maybe_owned::MaybeOwnedStr;
use crate::CubeError;
use cubedatasketches::HLLDataSketch;
use tokio::time::{sleep, Duration};

pub mod host_filter;
pub mod limits;

impl ImportFormat {
    fn open_reader(file: File, location: &str) -> Pin<Box<dyn AsyncBufRead + Send>> {
        if location.contains(".gz") {
            Box::pin(BufReader::new(GzipDecoder::new(BufReader::new(file))))
        } else {
            Box::pin(BufReader::new(file))
        }
    }

    pub fn row_stream_from_reader<'a>(
        &self,
        reader: Pin<Box<dyn AsyncBufRead + Send + 'a>>,
        columns: Vec<Column>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Option<Row>, CubeError>> + Send + 'a>>, CubeError>
    {
        let mut parser = CsvImportParser::new(self, columns)?;
        let disable_quoting = parser.disable_quoting;
        let num_columns = parser.columns.len();
        let lines_stream = CsvLineStream::new(reader, disable_quoting);
        let rows = lines_stream.map(move |line| -> Result<Option<Row>, CubeError> {
            let line = line?;
            let mut row = vec![TableValue::Null; num_columns];
            let is_data_row = parser.visit_line(line.as_str(), |insert_pos, column, value| {
                if let Some(value) = value {
                    row[insert_pos] = ImportFormat::parse_column_value_str(column, value)
                        .map_err(|e| parse_value_error(value, column, e))?;
                }
                Ok(())
            })?;
            Ok(if is_data_row {
                Some(Row::new(row))
            } else {
                None
            })
        });
        Ok(rows.boxed())
    }

    /// Estimated in-memory Arrow buffer footprint of a single appended value, used to
    /// cap a data frame by size during import. Mirrors `columns_vec_buffer_size` accounting
    /// closely enough to drive the split; exactness is unnecessary for a threshold.
    fn estimate_arrow_value_size(column_type: &ColumnType, value: Option<&str>) -> usize {
        match column_type {
            ColumnType::String | ColumnType::Bytes | ColumnType::HyperLogLog(_) => {
                value.map_or(0, |v| v.len()) + 4
            }
            ColumnType::Int | ColumnType::Timestamp | ColumnType::Float => 8,
            ColumnType::Int96 | ColumnType::Decimal { .. } | ColumnType::Decimal96 { .. } => 16,
            ColumnType::Boolean => 1,
        }
    }

    pub fn parse_column_value_str(column: &Column, value: &str) -> Result<TableValue, CubeError> {
        Ok(match column.get_column_type() {
            ColumnType::String => TableValue::String(value.to_string()),
            ColumnType::Int => value
                .parse()
                .map(|v| TableValue::Int(v))
                .unwrap_or(TableValue::Null),
            ColumnType::Int96 => value
                .parse()
                .map(|v| TableValue::Int96(Int96::new(v)))
                .unwrap_or(TableValue::Null),
            t @ ColumnType::Decimal { .. } => TableValue::Decimal(parse_decimal(
                value,
                u8::try_from(t.target_scale()).unwrap(),
            )?),
            t @ ColumnType::Decimal96 { .. } => TableValue::Decimal96(parse_decimal_96(
                value,
                u8::try_from(t.target_scale()).unwrap(),
            )?),
            ColumnType::Bytes => TableValue::Bytes(parse_binary_data(value)?),
            ColumnType::HyperLogLog(HllFlavour::Snowflake) => {
                let hll = HllSketch::read_snowflake(value)?;
                TableValue::Bytes(hll.write())
            }
            ColumnType::HyperLogLog(HllFlavour::Postgres) => {
                let data = parse_binary_data(value)?;
                let hll = HllSketch::read_hll_storage_spec(&data)?;
                TableValue::Bytes(hll.write())
            }
            ColumnType::HyperLogLog(f @ (HllFlavour::Airlift | HllFlavour::ZetaSketch)) => {
                let data = parse_binary_data(value)?;
                is_valid_plain_binary_hll(&data, *f)?;
                TableValue::Bytes(data)
            }
            ColumnType::HyperLogLog(HllFlavour::DataSketches) => {
                let data = parse_binary_data(value)?;
                let hll = HLLDataSketch::read(&data)?;
                TableValue::Bytes(hll.write())
            }
            ColumnType::Timestamp => TableValue::Timestamp(timestamp_from_string(value)?),
            ColumnType::Float => TableValue::Float(OrdF64(value.parse::<f64>()?)),
            ColumnType::Boolean => {
                TableValue::Boolean(value.to_lowercase() == "true" || value.to_lowercase() == "t")
            }
        })
    }
}

pub(crate) fn parse_decimal(value: &str, scale: u8) -> Result<Decimal, CubeError> {
    // TODO: parse into Decimal directly.
    let bd = BigDecimal::from_str_radix(value, 10)?;
    let raw_value = match bd
        .with_scale(scale as i64)
        .into_bigint_and_exponent()
        .0
        .to_i128()
    {
        Some(d) => d,
        None => {
            return Err(CubeError::user(format!(
                "cannot represent '{}' with scale {} without loosing precision",
                value, scale
            )))
        }
    };
    Ok(Decimal::new(raw_value))
}

pub(crate) fn parse_decimal_96(value: &str, scale: u8) -> Result<Decimal96, CubeError> {
    // TODO: parse into Decimal directly.
    let bd = BigDecimal::from_str_radix(value, 10)?;
    let raw_value = match bd
        .with_scale(scale as i64)
        .into_bigint_and_exponent()
        .0
        .to_i128()
    {
        Some(d) => d,
        None => {
            return Err(CubeError::user(format!(
                "cannot represent '{}' with scale {} without loosing precision",
                value, scale
            )))
        }
    };
    Ok(Decimal96::new(raw_value))
}

fn decode_byte(s: &str) -> Option<u8> {
    let v = s.as_bytes();
    if v.len() != 2 {
        return None;
    }
    let decode_char = |c| match c {
        b'a'..=b'f' => Some(10 + c - b'a'),
        b'A'..=b'F' => Some(10 + c - b'A'),
        b'0'..=b'9' => Some(c - b'0'),
        _ => None,
    };
    let v0 = decode_char(v[0])?;
    let v1 = decode_char(v[1])?;
    return Some(v0 * 16 + v1);
}

pub(crate) fn parse_space_separated_binstring<'a>(
    buffer: &'a mut Vec<u8>,
    s: &'a str,
) -> Result<&'a [u8], CubeError> {
    *buffer = s
        .split(' ')
        .filter(|b| !b.is_empty())
        .map(|s| {
            decode_byte(s).ok_or_else(|| {
                CubeError::user(format!("cannot convert value to binary string: {}", s))
            })
        })
        .try_collect()?;
    Ok(buffer.as_slice())
}

fn parse_binary_data(value: &str) -> Result<Vec<u8>, CubeError> {
    let mut data = Vec::new();

    if value.contains(' ') {
        parse_space_separated_binstring(&mut data, value)?;
    } else {
        base64::decode_config_buf(value, base64::STANDARD, &mut data)?;
    };
    Ok(data)
}

struct CsvLineParser<'a> {
    delimiter: u8,
    disable_quoting: bool,
    line: &'a str,
    remaining: &'a str,
}

impl<'a> CsvLineParser<'a> {
    fn new(delimiter: u8, disable_quoting: bool, line: &'a str) -> Self {
        Self {
            delimiter,
            disable_quoting,
            line,
            remaining: line,
        }
    }

    fn next_value(&mut self) -> Result<MaybeOwnedStr<'_>, CubeError> {
        if !self.disable_quoting {
            if let Some(b'"') = self.remaining.as_bytes().iter().nth(0) {
                let mut closing_index = None;
                let mut seen_escapes = false;
                self.remaining = &self.remaining[1..];
                let mut first_quote_index = None;
                for (i, c) in self.remaining.char_indices() {
                    if c == '"' && first_quote_index.is_some() {
                        seen_escapes = true;
                        first_quote_index = None;
                    } else if c == '"' {
                        first_quote_index = Some(i);
                    } else if first_quote_index.is_some() {
                        closing_index = first_quote_index.take();
                        break;
                    }
                }
                if first_quote_index.is_some() {
                    closing_index = first_quote_index.take();
                }
                let closing_index = closing_index.ok_or(CubeError::user(format!(
                    "Malformed CSV string: {}",
                    self.line
                )))?;
                let res;
                if seen_escapes {
                    let unescaped = self.remaining[0..closing_index].replace("\"\"", "\"");
                    res = MaybeOwnedStr::Owned(unescaped)
                } else {
                    res = MaybeOwnedStr::Borrowed(&self.remaining[0..closing_index])
                }
                self.remaining = self.remaining[(closing_index + 1)..].as_ref();
                return Ok(res);
            }
        }
        let next_comma = self
            .remaining
            .as_bytes()
            .iter()
            .position(|c| *c == self.delimiter)
            .unwrap_or(self.remaining.len());
        let res = &self.remaining[0..next_comma];
        self.remaining = self.remaining[next_comma..].as_ref();
        Ok(MaybeOwnedStr::Borrowed(res))
    }

    fn advance(&mut self) -> Result<(), CubeError> {
        if let Some(c) = self.remaining.as_bytes().iter().nth(0) {
            if *c == self.delimiter {
                self.remaining = self.remaining[1..].as_ref()
            }
        }
        Ok(())
    }
}

pin_project! {
    struct CsvLineStream<R: AsyncBufRead> {
        #[pin]
        reader: R,
        disable_quoting: bool,
        buf: Vec<u8>,
        in_quotes: bool,
    }
}

impl<R: AsyncBufRead> CsvLineStream<R> {
    pub fn new(reader: R, disable_quoting: bool) -> Self {
        Self {
            reader,
            disable_quoting,
            buf: Vec::new(),
            in_quotes: false,
        }
    }
}

impl<R: AsyncBufRead> Stream for CsvLineStream<R> {
    type Item = Result<String, CubeError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut projected = self.project();
        let mut reader = projected.reader;
        loop {
            let (done, used) = {
                let available = match reader.as_mut().poll_fill_buf(cx) {
                    Poll::Ready(available) => available,
                    Poll::Pending => return Poll::Pending,
                };
                match available {
                    Err(err) => {
                        return Poll::Ready(Some(Err(CubeError::from_error(err))));
                    }
                    Ok(available) => {
                        if *projected.disable_quoting {
                            let new_line_pos = memchr::memchr(b'\n', available);
                            if let Some(i) = new_line_pos {
                                projected.buf.extend_from_slice(&available[..=i]);
                                (true, i + 1)
                            } else {
                                projected.buf.extend_from_slice(available);
                                (false, available.len())
                            }
                        } else {
                            if *projected.in_quotes {
                                let quote_pos = memchr::memchr(b'"', available);
                                if let Some(i) = quote_pos {
                                    // It consumes every pair of quotes.
                                    // Matching for escapes is unnecessary as it's double "" sequence
                                    *projected.in_quotes = false;
                                    projected.buf.extend_from_slice(&available[..=i]);
                                    (false, i + 1)
                                } else {
                                    projected.buf.extend_from_slice(available);
                                    (false, available.len())
                                }
                            } else {
                                let new_line_pos = memchr::memchr(b'\n', available);
                                let quote_pos = memchr::memchr(b'"', available);
                                let in_quotes = quote_pos.is_some()
                                    && (new_line_pos.is_some() && quote_pos < new_line_pos
                                        || new_line_pos.is_none());
                                if in_quotes {
                                    if let Some(i) = quote_pos {
                                        projected.buf.extend_from_slice(&available[..=i]);
                                        *projected.in_quotes = in_quotes;
                                        (false, i + 1)
                                    } else {
                                        unreachable!()
                                    }
                                } else if let Some(i) = new_line_pos {
                                    projected.buf.extend_from_slice(&available[..=i]);
                                    (true, i + 1)
                                } else {
                                    projected.buf.extend_from_slice(available);
                                    (false, available.len())
                                }
                            }
                        }
                    }
                }
            };

            reader.as_mut().consume(used);

            // The last line may have no line break.
            let is_last_line = used == 0 && !projected.buf.is_empty();
            if used == 0 && !is_last_line {
                return Poll::Ready(None);
            } else if done || is_last_line {
                if projected.buf.ends_with(&[b'\n']) {
                    projected.buf.pop();

                    if projected.buf.ends_with(&[b'\r']) {
                        projected.buf.pop();
                    }
                }
                let str = String::from_utf8(mem::replace(&mut projected.buf, Vec::new()));
                let res = str.map_err(|e| CubeError::from_error(e));
                return Poll::Ready(Some(res));
            }
        }
    }
}

/// Splits a CSV line into fields and resolves them to table column positions, lazily consuming
/// the header row on first call. The destination of each parsed value is left to the visitor, so
/// both the `Row`-producing path and the direct-to-builder import path share identical mapping,
/// header and null-marker handling.
struct CsvImportParser {
    delimiter: u8,
    disable_quoting: bool,
    columns: Vec<Column>,
    header_mapping: Option<Vec<(usize, Column)>>,
}

impl CsvImportParser {
    fn new(format: &ImportFormat, columns: Vec<Column>) -> Result<Self, CubeError> {
        let (delimiter, disable_quoting) = match format {
            ImportFormat::CSV | ImportFormat::CSVNoHeader => (',', false),
            ImportFormat::CSVOptions {
                delimiter, quote, ..
            } => (delimiter.unwrap_or(','), quote.is_none()),
        };
        if delimiter as u16 > 255 {
            return Err(CubeError::user(format!(
                "Non ASCII delimiters are unsupported: '{}'",
                delimiter
            )));
        }
        let header_mapping = match format {
            ImportFormat::CSVNoHeader
            | ImportFormat::CSVOptions {
                has_header: false, ..
            } => Some(
                columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (i, c.clone()))
                    .collect(),
            ),
            _ => None,
        };
        Ok(Self {
            delimiter: delimiter as u8,
            disable_quoting,
            columns,
            header_mapping,
        })
    }

    /// Returns `false` when the line was consumed as the header, `true` for a data row. The visitor
    /// is called once per table column (`None` value = null), so every builder advances exactly
    /// once per row. A header that resolves two fields to the same column is rejected, since that
    /// would append twice to one column and desync the builder lengths.
    fn visit_line<F>(&mut self, line: &str, mut visit: F) -> Result<bool, CubeError>
    where
        F: FnMut(usize, &Column, Option<&str>) -> Result<(), CubeError>,
    {
        let mut parser = CsvLineParser::new(self.delimiter, self.disable_quoting, line);
        if self.header_mapping.is_none() {
            let mut mapping = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for _ in 0..self.columns.len() {
                let next_column_buf = parser.next_value()?;
                let next_column = next_column_buf.as_ref();
                let (insert_pos, to_insert) = self
                    .columns
                    .iter()
                    .find_position(|c| c.get_name() == &next_column)
                    .map(|(i, c)| (i, c.clone()))
                    .ok_or_else(|| {
                        CubeError::user(format!(
                            "Column '{}' is not found during import in {:?}",
                            next_column, self.columns
                        ))
                    })?;
                if !seen.insert(insert_pos) {
                    return Err(CubeError::user(format!(
                        "Duplicate column '{}' in CSV header",
                        to_insert.get_name()
                    )));
                }
                mapping.push((insert_pos, to_insert));
                parser.advance()?;
            }
            self.header_mapping = Some(mapping);
            return Ok(false);
        }

        let mapping = self.header_mapping.as_ref().unwrap();
        for (insert_pos, column) in mapping.iter() {
            let value_buf = parser.next_value()?;
            let value = value_buf.as_ref();
            let value = if value == "" || value == "\\N" || value == "\\\\N" {
                None
            } else {
                Some(value)
            };
            visit(*insert_pos, column, value)?;
            parser.advance()?;
        }
        Ok(true)
    }
}

fn parse_value_error(value: &str, column: &Column, e: CubeError) -> CubeError {
    CubeError::user(format!(
        "Can't parse '{}' column value for '{}' column: {}",
        value,
        column.get_name(),
        e
    ))
}

/// Parses a CSV field and appends it directly into the Arrow builder, bypassing `Row`/`TableValue`.
/// Strings are appended verbatim (no `TableValue::String` allocation); other types reuse the shared
/// `parse_column_value_str` + `append_value` logic.
fn append_csv_value(
    builder: &mut dyn ArrayBuilder,
    column: &Column,
    value: &str,
) -> Result<(), CubeError> {
    if matches!(column.get_column_type(), ColumnType::String) {
        builder
            .as_any_mut()
            .downcast_mut::<datafusion::arrow::array::StringBuilder>()
            .ok_or_else(|| {
                CubeError::internal(format!(
                    "Expected StringBuilder for String column '{}' during CSV import",
                    column.get_name()
                ))
            })?
            .append_value(value);
        return Ok(());
    }
    let value = ImportFormat::parse_column_value_str(column, value)?;
    append_value(builder, column.get_column_type(), &value);
    Ok(())
}

#[async_trait]
pub trait LocationsValidator: DIService + Send + Sync {
    async fn validate(&self, locations: &Vec<String>) -> Result<(), CubeError>;

    /// The only client `http(s)://` locations may be requested with: it applies the host
    /// allowlist to the location, its redirects and the addresses it resolves to.
    fn http(&self) -> &LocationHttpClient;
}

/// How an import location is read. The validator, `resolve_location` and
/// `location_file_size` all classify locations through this enum so they cannot disagree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocationKind {
    Stream,
    Temp,
    Http,
    Local,
}

impl LocationKind {
    pub fn of(location: &str) -> LocationKind {
        if Table::is_stream_location(location) {
            LocationKind::Stream
        } else if location.starts_with("temp://") {
            LocationKind::Temp
        } else if location.starts_with("http://") || location.starts_with("https://") {
            LocationKind::Http
        } else {
            LocationKind::Local
        }
    }
}

pub struct LocationsValidatorImpl {
    location_allow_local_fs: bool,
    http: LocationHttpClient,
}

#[async_trait]
impl LocationsValidator for LocationsValidatorImpl {
    async fn validate(&self, locations: &Vec<String>) -> Result<(), CubeError> {
        for location in locations {
            self.validate_location(location)?;
        }
        Ok(())
    }

    fn http(&self) -> &LocationHttpClient {
        &self.http
    }
}

impl LocationsValidatorImpl {
    pub fn new(
        location_allow_local_fs: bool,
        host_filter: LocationHostFilter,
    ) -> Result<Arc<Self>, CubeError> {
        Ok(Arc::new(Self {
            location_allow_local_fs,
            http: LocationHttpClient::new(host_filter)?,
        }))
    }

    fn validate_location(&self, location: &str) -> Result<(), CubeError> {
        match LocationKind::of(location) {
            LocationKind::Stream => Ok(()),
            LocationKind::Http => self.http.check(location),
            LocationKind::Temp => {
                // Fails early on traversal instead of waiting for the import job to pick it up.
                LocationHelper::temp_uploads_path(location)?;
                Ok(())
            }
            LocationKind::Local if self.location_allow_local_fs => Ok(()),
            LocationKind::Local => Err(CubeError::user(format!(
                "Local filesystem import locations are disabled: '{}'. Set CUBESTORE_LOCATION_ALLOW_LOCAL_FS=true to allow them.",
                location
            ))),
        }
    }
}

crate::di_service!(LocationsValidatorImpl, [LocationsValidator]);

#[automock]
#[async_trait]
pub trait ImportService: DIService + Send + Sync {
    async fn import_table(&self, table_id: u64) -> Result<(), CubeError>;
    async fn import_table_part(
        &self,
        table_id: u64,
        location: &str,
        data_loaded_size: Option<Arc<DataLoadedSize>>,
    ) -> Result<(), CubeError>;
    async fn validate_table_location(&self, table_id: u64, location: &str)
        -> Result<(), CubeError>;
    async fn estimate_location_row_count(&self, location: &str) -> Result<u64, CubeError>;
    async fn validate_locations(&self, locations: &Vec<String>) -> Result<(), CubeError>;
}

crate::di_service!(MockImportService, [ImportService]);

pub struct ImportServiceImpl {
    meta_store: Arc<dyn MetaStore>,
    streaming_service: Arc<dyn StreamingService>,
    chunk_store: Arc<dyn ChunkDataStore>,
    remote_fs: Arc<dyn RemoteFs>,
    config_obj: Arc<dyn ConfigObj>,
    limits: Arc<ConcurrencyLimits>,
    validator: Arc<dyn LocationsValidator>,
}

crate::di_service!(ImportServiceImpl, [ImportService]);

impl ImportServiceImpl {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        streaming_service: Arc<dyn StreamingService>,
        chunk_store: Arc<dyn ChunkDataStore>,
        remote_fs: Arc<dyn RemoteFs>,
        config_obj: Arc<dyn ConfigObj>,
        limits: Arc<ConcurrencyLimits>,
        validator: Arc<dyn LocationsValidator>,
    ) -> Arc<ImportServiceImpl> {
        Arc::new(ImportServiceImpl {
            meta_store,
            streaming_service,
            chunk_store,
            remote_fs,
            config_obj,
            limits,
            validator,
        })
    }

    pub async fn resolve_location(
        &self,
        location: &str,
        table_id: u64,
        temp_dir: &Path,
    ) -> Result<(File, Option<TempPath>), CubeError> {
        // CREATE TABLE validates locations before scheduling import jobs, but a table that
        // was persisted before the setting changed can still have a pending job. Re-check
        // right before the location is read.
        self.validator.validate(&vec![location.to_string()]).await?;
        match LocationKind::of(location) {
            LocationKind::Http => {
                let (file, size, path) = self
                    .download_http_location(location, table_id, temp_dir)
                    .await?;
                log::info!("Import downloaded {} ({} bytes)", location, size);
                self.meta_store
                    .update_location_download_size(table_id, location.to_string(), size as u64)
                    .await?;
                Ok((file, Some(path)))
            }
            LocationKind::Temp => {
                let temp_file = self.download_temp_file(location).await?;
                let size = temp_file.metadata().await?.len();
                log::info!("Import downloaded {} ({} bytes)", location, size);
                self.meta_store
                    .update_location_download_size(table_id, location.to_string(), size as u64)
                    .await?;
                Ok((temp_file, None))
            }
            LocationKind::Stream => Err(CubeError::internal(format!(
                "Stream location cannot be imported as a file: {}",
                location
            ))),
            LocationKind::Local => Ok((
                File::open(location).await.map_err(|e| {
                    CubeError::internal(format!("Open location {}: {}", location, e))
                })?,
                None,
            )),
        }
    }

    async fn download_http_location(
        &self,
        location: &str,
        table_id: u64,
        temp_dir: &Path,
    ) -> Result<(File, usize, TempPath), CubeError> {
        let max_retries: i32 = 10;
        let mut retry_attempts = max_retries;
        let mut retries_sleep = Duration::from_millis(100);
        let sleep_multiplier = 2;
        loop {
            retry_attempts -= 1;
            let result = self
                .try_download_http_location(location, table_id, temp_dir)
                .await;

            let err = match result {
                Ok(downloaded) => return Ok(downloaded),
                Err(HttpLocationError::Denied(err)) => return Err(err),
                Err(HttpLocationError::Failed(err)) => err,
            };
            if retry_attempts <= 0 {
                return Err(err);
            }
            log::error!(
                "Import {} download error: {}. Retrying {}/{}...",
                location,
                err,
                retry_attempts,
                max_retries
            );
            sleep(retries_sleep).await;
            retries_sleep *= sleep_multiplier;
        }
    }

    async fn try_download_http_location(
        &self,
        location: &str,
        table_id: u64,
        temp_dir: &Path,
    ) -> Result<(File, usize, TempPath), HttpLocationError> {
        let res = self.validator.http().get(location).await?;
        Ok(Self::save_http_response(res, table_id, temp_dir).await?)
    }

    async fn save_http_response(
        res: reqwest::Response,
        table_id: u64,
        temp_dir: &Path,
    ) -> Result<(File, usize, TempPath), CubeError> {
        let (file, path) = tempfile::Builder::new()
            .prefix(&table_id.to_string())
            .tempfile_in(temp_dir)
            .map_err(|e| {
                CubeError::internal(format!(
                    "Open tempfile in {}: {}",
                    temp_dir.to_str().unwrap_or("<invalid>"),
                    e
                ))
            })?
            .into_parts();
        let mut file = File::from_std(file);

        if !res.status().is_success() {
            return Err(CubeError::user(format!(
                "Unable to import from http location, status code: {}",
                res.status()
            )));
        }

        let mut stream = res.bytes_stream();
        let mut size = 0;
        while let Some(bytes) = stream.next().await {
            let bytes = bytes?;
            let slice = bytes.as_ref();
            size += slice.len();
            file.write_all(slice).await?;
        }

        file.seek(SeekFrom::Start(0)).await?;

        Ok((file, size, path))
    }

    async fn download_temp_file(&self, location: &str) -> Result<File, CubeError> {
        let to_download = LocationHelper::temp_uploads_path(location)?;
        // TODO check file size
        let local_file = self.remote_fs.download_file(to_download, None).await?;
        Ok(File::open(local_file.clone())
            .await
            .map_err(|e| CubeError::internal(format!("Open temp_file {}: {}", local_file, e)))?)
    }

    async fn drop_temp_uploads(&self, location: &str) -> Result<(), CubeError> {
        // TODO There also should be a process which collects orphaned uploads due to failed imports
        if matches!(LocationKind::of(location), LocationKind::Temp) {
            self.remote_fs
                .delete_file(LocationHelper::temp_uploads_path(location)?)
                .await?;
        }
        Ok(())
    }

    async fn do_import(
        &self,
        table: &IdRow<Table>,
        format: ImportFormat,
        location: &str,
        data_loaded_size: Option<Arc<DataLoadedSize>>,
    ) -> Result<(), CubeError> {
        if LocationHelper::is_databricks_marker_file(location) {
            log::debug!("Import skipped a marker file of a Databricks export");
            return Ok(());
        }

        let temp_dir = self.config_obj.data_dir().join("tmp");
        tokio::fs::create_dir_all(temp_dir.clone())
            .await
            .map_err(|e| {
                CubeError::internal(format!(
                    "Create temp_dir {}: {}",
                    temp_dir.to_str().unwrap_or("<invalid>"),
                    e
                ))
            })?;

        let (file, tmp_path) = self
            .resolve_location(location, table.get_id(), &temp_dir)
            .await?;
        let reader = ImportFormat::open_reader(file, location);
        let mut parser = CsvImportParser::new(&format, table.get_row().get_columns().clone())?;
        let disable_quoting = parser.disable_quoting;
        let mut lines = Box::pin(CsvLineStream::new(reader, disable_quoting));

        let mut ingestion = Ingestion::new(
            self.meta_store.clone(),
            self.chunk_store.clone(),
            self.limits.clone(),
            table.clone(),
        );

        let finish = |builders: Vec<Box<dyn ArrayBuilder>>| {
            builders.into_iter().map(|mut b| b.finish()).collect_vec()
        };

        let table_cols = table.get_row().get_columns().as_slice();
        let row_threshold = self.config_obj.wal_split_threshold() as usize;
        let size_threshold = self
            .config_obj
            .wal_split_size_threshold_bytes()
            .map(|v| v as usize);
        let mut builders = create_array_builders(table_cols);
        let mut num_rows = 0;
        let mut estimated_bytes = 0;
        while let Some(line) = lines.next().await {
            let line = line?;
            let is_data_row = parser.visit_line(line.as_str(), |insert_pos, column, value| {
                let builder = builders[insert_pos].as_mut();
                if size_threshold.is_some() {
                    estimated_bytes +=
                        ImportFormat::estimate_arrow_value_size(column.get_column_type(), value);
                }
                match value {
                    None => {
                        append_value(builder, column.get_column_type(), &TableValue::Null);
                    }
                    Some(value) => {
                        append_csv_value(builder, column, value)
                            .map_err(|e| parse_value_error(value, column, e))?;
                    }
                }
                Ok(())
            })?;
            if !is_data_row {
                continue;
            }
            num_rows += 1;

            let over_size_threshold = size_threshold.map_or(false, |t| estimated_bytes >= t);
            if num_rows >= row_threshold || over_size_threshold {
                let mut to_add = create_array_builders(table_cols);
                mem::swap(&mut builders, &mut to_add);
                num_rows = 0;
                estimated_bytes = 0;

                let builded_rows = finish(to_add);

                if let Some(data_loaded_size) = &data_loaded_size {
                    data_loaded_size.add(columns_vec_buffer_size(&builded_rows));
                }

                ingestion.queue_data_frame(builded_rows).await?;
            }
        }

        mem::drop(tmp_path);

        ingestion.queue_data_frame(finish(builders)).await?;
        ingestion.wait_completion().await
    }

    fn estimate_rows(location: &str, size: Option<u64>) -> u64 {
        if let Some(size) = size {
            let uncompressed_size = if location.contains(".gz") {
                size * 5
            } else {
                size
            };
            let average_row_length = 256;
            uncompressed_size / average_row_length
        } else {
            7_000_000
        }
    }
}

#[async_trait]
impl ImportService for ImportServiceImpl {
    async fn import_table(&self, table_id: u64) -> Result<(), CubeError> {
        let table = self.meta_store.get_table_by_id(table_id).await?;
        let format = table
            .get_row()
            .import_format()
            .as_ref()
            .ok_or(CubeError::internal(format!(
                "Trying to import table without import format: {:?}",
                table
            )))?;
        let locations = table
            .get_row()
            .locations()
            .ok_or(CubeError::internal(format!(
                "Trying to import table without location: {:?}",
                table
            )))?;
        for location in locations.iter() {
            self.do_import(&table, *format, location, None).await?;
        }

        for location in locations.iter() {
            self.drop_temp_uploads(location).await?;
        }

        Ok(())
    }

    async fn import_table_part(
        &self,
        table_id: u64,
        location: &str,
        data_loaded_size: Option<Arc<DataLoadedSize>>,
    ) -> Result<(), CubeError> {
        let table = self.meta_store.get_table_by_id(table_id).await?;
        let format = table
            .get_row()
            .import_format()
            .as_ref()
            .ok_or(CubeError::internal(format!(
                "Trying to import table without import format: {:?}",
                table
            )))?;
        let locations = table
            .get_row()
            .locations()
            .ok_or(CubeError::internal(format!(
                "Trying to import table without location: {:?}",
                table
            )))?;

        if locations.iter().find(|l| **l == location).is_none() {
            return Err(CubeError::internal(format!(
                "Location not found in table spec: table = {:?}, location = {}",
                table, location
            )));
        }
        if Table::is_stream_location(location) {
            self.streaming_service.stream_table(table, location).await?;
        } else {
            self.do_import(&table, *format, location, data_loaded_size.clone())
                .await?;
            self.drop_temp_uploads(&location).await?;
        }

        Ok(())
    }

    async fn validate_table_location(
        &self,
        table_id: u64,
        location: &str,
    ) -> Result<(), CubeError> {
        let table = self.meta_store.get_table_by_id(table_id).await?;
        if Table::is_stream_location(location) {
            self.streaming_service
                .validate_table_location(table, location)
                .await?;
        }
        Ok(())
    }

    async fn estimate_location_row_count(&self, location: &str) -> Result<u64, CubeError> {
        let file_size = LocationHelper::location_file_size(
            location,
            self.remote_fs.clone(),
            self.validator.http(),
        )
        .await?;
        Ok(ImportServiceImpl::estimate_rows(location, file_size))
    }

    async fn validate_locations(&self, locations: &Vec<String>) -> Result<(), CubeError> {
        self.validator.validate(locations).await
    }
}

pub struct LocationHelper;

impl LocationHelper {
    /// Whether an HTTP location is `_started_<id>` or `_committed_<id>`, which Databricks writes
    /// next to the files of an export. They have JSON instead of rows, and the Databricks driver
    /// of older Cube versions lists them as data. Other names that start with `_` can have rows.
    fn is_databricks_marker_file(location: &str) -> bool {
        if LocationKind::of(location) != LocationKind::Http {
            return false;
        }
        let Ok(url) = url::Url::parse(location) else {
            return false;
        };
        let name = url.path().rsplit('/').next().unwrap_or_default();
        name.strip_prefix("_started_")
            .or_else(|| name.strip_prefix("_committed_"))
            .map(|id| id.strip_prefix("vacuum").unwrap_or(id))
            .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
    }

    pub async fn location_file_size(
        location: &str,
        remote_fs: Arc<dyn RemoteFs>,
        http: &LocationHttpClient,
    ) -> Result<Option<u64>, CubeError> {
        let res = match LocationKind::of(location) {
            LocationKind::Http => {
                // S3 doesn't support HEAD for pre signed urls with GetObject command
                if url::Url::parse(location)
                    .ok()
                    .and_then(|url| url.domain().map(|v| v.contains("amazonaws.com")))
                    .unwrap_or(false)
                {
                    return Ok(None);
                }

                let res = http.head(location).await?;

                let length = res.headers().get(reqwest::header::CONTENT_LENGTH);

                if let Some(length) = length {
                    Some(length.to_str()?.parse::<u64>()?)
                } else {
                    None
                }
            }
            LocationKind::Temp => {
                let remote_path = Self::temp_uploads_path(location)?;
                match remote_fs.list_with_metadata(remote_path).await {
                    Ok(list) => {
                        let list_res = list.iter().next().ok_or(CubeError::internal(format!(
                            "Location {} can't be listed in remote_fs",
                            location
                        )));
                        match list_res {
                            Ok(file) => Ok(Some(file.file_size)),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                }?
            }
            LocationKind::Stream => None,
            LocationKind::Local => Some(tokio::fs::metadata(location).await?.len()),
        };
        Ok(res)
    }
    pub fn temp_uploads_path(location: &str) -> Result<String, CubeError> {
        let name = location
            .strip_prefix("temp://")
            .ok_or_else(|| CubeError::internal(format!("Not a temp:// location: {}", location)))?;
        Self::temp_upload_remote_path(name)
    }

    /// Temp uploads live flat in `temp-uploads/`, so a name is a single file name. Anything that
    /// could step out of that directory is rejected before it reaches the remote fs.
    pub fn temp_upload_remote_path(name: &str) -> Result<String, CubeError> {
        let is_plain_file_name =
            !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0']);
        if !is_plain_file_name {
            return Err(CubeError::user(format!(
                "Invalid temp upload name: {:?}",
                name
            )));
        }
        Ok(format!("temp-uploads/{}", name))
    }
}

/// Handles row-based data ingestion, e.g. on CSV import and SQL insert.
pub struct Ingestion {
    meta_store: Arc<dyn MetaStore>,
    chunk_store: Arc<dyn ChunkDataStore>,
    limits: Arc<ConcurrencyLimits>,
    table: IdRow<Table>,

    partition_jobs: Vec<JoinHandle<Result<(), CubeError>>>,
}

impl Ingestion {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        chunk_store: Arc<dyn ChunkDataStore>,
        limits: Arc<ConcurrencyLimits>,
        table: IdRow<Table>,
    ) -> Ingestion {
        Ingestion {
            meta_store,
            chunk_store,
            limits,
            table,
            partition_jobs: Vec::new(),
        }
    }

    pub async fn queue_data_frame(&mut self, rows: Vec<ArrayRef>) -> Result<(), CubeError> {
        let active_data_frame = self.limits.acquire_data_frame().await?;

        let meta_store = self.meta_store.clone();
        let chunk_store = self.chunk_store.clone();
        let columns = self.table.get_row().get_columns().clone().clone();
        let table_id = self.table.get_id();
        // TODO In fact it should be only for inserts. Batch imports should still go straight to disk.
        let in_memory = self.table.get_row().in_memory_ingest();
        self.partition_jobs.push(cube_ext::spawn(async move {
            let new_chunks = chunk_store
                .partition_data(table_id, rows, &columns, in_memory)
                .await?;
            std::mem::drop(active_data_frame);

            // More data frame processing can proceed now as we dropped `active_data_frame`.
            // Time to wait to chunks to upload and activate them.
            let new_chunk_ids: Result<Vec<(u64, Option<u64>)>, CubeError> = join_all(new_chunks)
                .await
                .into_iter()
                .map(|c| {
                    let (c, file_size) = c??;
                    Ok((c.get_id(), file_size))
                })
                .collect();
            meta_store
                .activate_chunks(table_id, new_chunk_ids?, None)
                .await
        }));

        Ok(())
    }

    pub async fn wait_completion(self) -> Result<(), CubeError> {
        for j in self.partition_jobs {
            j.await??;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::cube_ext::ordfloat::OrdF64;
    use crate::import::{
        append_csv_value, parse_binary_data, parse_decimal, CsvImportParser, CsvLineStream,
    };
    use crate::metastore::{Column, ColumnType, HllFlavour, ImportFormat};
    use crate::table::data::{append_value, create_array_builders, rows_to_columns};
    use crate::table::{Row, TableValue, TimestampValue};
    use crate::util::decimal::{Decimal, Decimal96};
    use crate::util::int96::Int96;
    use cubehll::HllSketch;
    use datafusion::arrow::array::ArrayRef;
    use indoc::indoc;
    use std::pin::Pin;
    use tokio::io::{AsyncBufRead, BufReader};
    use tokio_stream::StreamExt;

    /// Runs the direct-to-builder import path (the one used by `do_import`) over a CSV reader and
    /// returns the finished Arrow columns, mirroring how `collect_rows` exercises the `Row` path.
    async fn collect_columns(
        format: ImportFormat,
        reader: Pin<Box<dyn AsyncBufRead + Send>>,
        columns: Vec<Column>,
    ) -> Vec<ArrayRef> {
        let mut parser = CsvImportParser::new(&format, columns.clone()).unwrap();
        let disable_quoting = parser.disable_quoting;
        let mut builders = create_array_builders(&columns);
        let mut lines = Box::pin(CsvLineStream::new(reader, disable_quoting));
        while let Some(line) = lines.next().await {
            let line = line.unwrap();
            parser
                .visit_line(line.as_str(), |insert_pos, column, value| {
                    let builder = builders[insert_pos].as_mut();
                    match value {
                        None => append_value(builder, column.get_column_type(), &TableValue::Null),
                        Some(value) => append_csv_value(builder, column, value)?,
                    }
                    Ok(())
                })
                .unwrap();
        }
        builders.into_iter().map(|mut b| b.finish()).collect()
    }

    fn arrays_to_rows(arrays: &[ArrayRef]) -> Vec<Row> {
        let num_rows = arrays.first().map(|a| a.len()).unwrap_or(0);
        (0..num_rows)
            .map(|ri| {
                Row::new(
                    arrays
                        .iter()
                        .map(|a| TableValue::from_array(a.as_ref(), ri))
                        .collect(),
                )
            })
            .collect()
    }

    async fn collect_rows(
        format: ImportFormat,
        reader: Pin<Box<dyn AsyncBufRead + Send>>,
        columns: Vec<Column>,
    ) -> Vec<Row> {
        let mut row_stream = format.row_stream_from_reader(reader, columns).unwrap();
        let mut rows = vec![];
        while let Some(row) = row_stream.next().await {
            if let Some(row) = row.unwrap() {
                rows.push(row);
            }
        }
        rows
    }

    #[test]
    fn parse_decimal_test() {
        assert_eq!(
            parse_decimal("-0.12345", 5).unwrap().to_string(5),
            "-0.12345",
        );
        assert_eq!(
            parse_decimal("-0.002694881400", 5).unwrap().to_string(5),
            "-0.00269",
        );
        assert_eq!(parse_decimal("-0.01", 5).unwrap().to_string(5), "-0.01",);
        assert_eq!(parse_decimal("200", 5).unwrap().to_string(5), "200",);
        assert_eq!(parse_decimal("200.35", 5).unwrap().to_string(5), "200.35",);
        assert_eq!(parse_decimal("-200.4", 5).unwrap().to_string(5), "-200.4",);
        assert_eq!(
            parse_decimal("-200.040000", 5).unwrap().to_string(5),
            "-200.04",
        );

        // A value too large to fit i128 at the target scale is an error, not a silent Null.
        let huge = format!("1{}", "0".repeat(40));
        let err = parse_decimal(&huge, 5).unwrap_err().to_string();
        assert!(err.contains("precision"), "unexpected error: {}", err);
    }

    #[tokio::test]
    async fn read_nulls() {
        // Every null marker ("", \N, \\N) must short-circuit to Null *before* type parsing,
        // including for Decimal/Timestamp where the parser would otherwise raise an error.
        let data = indoc! {r"
            real,42,1.50,2020-01-01T00:00:00.000Z
            ,,,
            \N,\N,\N,\N
            \\N,\\N,\\N,\\N
        "};
        let columns = vec![
            Column::new("A".to_string(), ColumnType::String, 0),
            Column::new("B".to_string(), ColumnType::Int, 1),
            Column::new(
                "C".to_string(),
                ColumnType::Decimal {
                    scale: 5,
                    precision: 18,
                },
                2,
            ),
            Column::new("D".to_string(), ColumnType::Timestamp, 3),
        ];
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            columns,
        )
        .await;
        let nulls = || Row::new(vec![TableValue::Null; 4]);
        assert_eq!(
            rows,
            vec![
                Row::new(vec![
                    TableValue::String("real".to_string()),
                    TableValue::Int(42),
                    TableValue::Decimal(Decimal::new(150000)), // 1.50 * 10^5
                    TableValue::Timestamp(TimestampValue::new(1577836800000000000)),
                ]),
                nulls(),
                nulls(),
                nulls(),
            ]
        );
    }

    #[tokio::test]
    async fn quoted_empty_is_null() {
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new("\"\",\"\"\n".as_bytes())),
            vec![
                Column::new("A".to_string(), ColumnType::String, 0),
                Column::new("B".to_string(), ColumnType::Int, 1),
            ],
        )
        .await;
        assert_eq!(
            rows,
            vec![Row::new(vec![TableValue::Null, TableValue::Null])]
        );
    }
    #[tokio::test]
    async fn parse_bools() {
        let data = "ff,gg,f,t,t\
                    \nf1f1,g1g1,false,false,t\
                    \nf2f2,g2g2,F,true,T\n";

        let csv_reader = Box::pin(BufReader::new(data.as_bytes()));
        let columns = vec![
            Column::new("A".to_string(), ColumnType::String, 0),
            Column::new("B".to_string(), ColumnType::String, 1),
            Column::new("C".to_string(), ColumnType::Boolean, 2),
            Column::new("D".to_string(), ColumnType::Boolean, 3),
            Column::new("E".to_string(), ColumnType::Boolean, 4),
        ];
        let mut row_stream = ImportFormat::CSVNoHeader
            .row_stream_from_reader(csv_reader, columns)
            .unwrap();
        let mut rows = vec![];
        while let Some(row) = row_stream.next().await {
            if let Some(row) = row.unwrap() {
                rows.push(row)
            }
        }
        assert_eq!(
            rows,
            vec![
                Row::new(vec![
                    TableValue::String("ff".to_string()),
                    TableValue::String("gg".to_string()),
                    TableValue::Boolean(false),
                    TableValue::Boolean(true),
                    TableValue::Boolean(true),
                ]),
                Row::new(vec![
                    TableValue::String("f1f1".to_string()),
                    TableValue::String("g1g1".to_string()),
                    TableValue::Boolean(false),
                    TableValue::Boolean(false),
                    TableValue::Boolean(true),
                ]),
                Row::new(vec![
                    TableValue::String("f2f2".to_string()),
                    TableValue::String("g2g2".to_string()),
                    TableValue::Boolean(false),
                    TableValue::Boolean(true),
                    TableValue::Boolean(true),
                ]),
            ]
        );
    }

    #[tokio::test]
    async fn parse_numeric_types() {
        let data = "123456789012345,3.5,200.35,-200.04\nabc,1.5,,\n";
        let columns = vec![
            Column::new("A".to_string(), ColumnType::Int96, 0),
            Column::new("B".to_string(), ColumnType::Float, 1),
            Column::new(
                "C".to_string(),
                ColumnType::Decimal {
                    scale: 5,
                    precision: 18,
                },
                2,
            ),
            Column::new(
                "D".to_string(),
                ColumnType::Decimal96 {
                    scale: 5,
                    precision: 30,
                },
                3,
            ),
        ];
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            columns,
        )
        .await;
        assert_eq!(
            rows,
            vec![
                Row::new(vec![
                    TableValue::Int96(Int96::new(123456789012345)),
                    TableValue::Float(OrdF64(3.5)),
                    TableValue::Decimal(Decimal::new(20035000)), // 200.35 * 10^5
                    TableValue::Decimal96(Decimal96::new(-20004000)), // -200.04 * 10^5
                ]),
                // Unparseable int -> Null, empty decimal cells -> Null.
                Row::new(vec![
                    TableValue::Null,
                    TableValue::Float(OrdF64(1.5)),
                    TableValue::Null,
                    TableValue::Null,
                ]),
            ]
        );
    }

    #[tokio::test]
    async fn parse_bytes_and_timestamp() {
        // "AQID" is base64 for [1, 2, 3]; "01 02 03" is the space-separated hex form.
        let data = "AQID,01 02 03,2020-01-01T00:00:00.000Z\n";
        let columns = vec![
            Column::new("A".to_string(), ColumnType::Bytes, 0),
            Column::new("B".to_string(), ColumnType::Bytes, 1),
            Column::new("C".to_string(), ColumnType::Timestamp, 2),
        ];
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            columns,
        )
        .await;
        assert_eq!(
            rows,
            vec![Row::new(vec![
                TableValue::Bytes(vec![1, 2, 3]),
                TableValue::Bytes(vec![1, 2, 3]),
                TableValue::Timestamp(TimestampValue::new(1577836800000000000)),
            ])]
        );
    }

    fn quoted_columns() -> Vec<Column> {
        vec![
            Column::new("A".to_string(), ColumnType::String, 0),
            Column::new("B".to_string(), ColumnType::String, 1),
            Column::new("C".to_string(), ColumnType::String, 2),
        ]
    }

    fn quoted_expected() -> Vec<Row> {
        // Field B carries a quoted newline; field C carries an escaped quote.
        vec![Row::new(vec![
            TableValue::String("a,b".to_string()),
            TableValue::String("line1\nline2".to_string()),
            TableValue::String("say \"hi\"".to_string()),
        ])]
    }

    #[tokio::test]
    async fn quoted_fields_with_delimiter_newline_and_escapes() {
        let data = "\"a,b\",\"line1\nline2\",\"say \"\"hi\"\"\"\n";
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            quoted_columns(),
        )
        .await;
        assert_eq!(rows, quoted_expected());
    }

    #[tokio::test]
    async fn quoting_survives_chunk_boundaries() {
        // A 1-byte read buffer forces quotes and newlines to straddle poll_fill_buf calls.
        let data = "\"a,b\",\"line1\nline2\",\"say \"\"hi\"\"\"\n";
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::with_capacity(1, data.as_bytes())),
            quoted_columns(),
        )
        .await;
        assert_eq!(rows, quoted_expected());
    }

    #[tokio::test]
    async fn parse_failures_are_typed() {
        // Int/Int96: an unparseable value is silently coerced to Null.
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new("xx,yy\n".as_bytes())),
            vec![
                Column::new("A".to_string(), ColumnType::Int, 0),
                Column::new("B".to_string(), ColumnType::Int96, 1),
            ],
        )
        .await;
        assert_eq!(
            rows,
            vec![Row::new(vec![TableValue::Null, TableValue::Null])]
        );

        // Float/Decimal/Timestamp: an unparseable value is a hard error, not Null.
        let failing = [
            ColumnType::Float,
            ColumnType::Decimal {
                scale: 5,
                precision: 18,
            },
            ColumnType::Timestamp,
        ];
        for col_type in failing {
            let columns = vec![Column::new("A".to_string(), col_type.clone(), 0)];
            let mut row_stream = ImportFormat::CSVNoHeader
                .row_stream_from_reader(Box::pin(BufReader::new("xx\n".as_bytes())), columns)
                .unwrap();
            let first = row_stream.next().await.unwrap();
            assert!(first.is_err(), "expected parse error for {:?}", col_type);
        }
    }

    #[tokio::test]
    async fn parse_hll_flavors_reserialize() {
        // HLL columns are not raw Bytes: the value is decoded and re-serialized via
        // HllSketch::write(). Pin the round-trip so a plain-Bytes path would regress.
        // Airlift/ZetaSketch store the decoded bytes verbatim, so the two re-serializing
        // flavors are used here: Postgres (binary input) and Snowflake (JSON input).
        let pg_expected = HllSketch::read_hll_storage_spec(&parse_binary_data("11 8b 7f").unwrap())
            .unwrap()
            .write();
        let sf_expected =
            HllSketch::read_snowflake(r#"{ "precision": 1, "dense": [0, 0], "version": 4 }"#)
                .unwrap()
                .write();

        // Field B is the Snowflake JSON, CSV-quoted with doubled inner quotes.
        let data = concat!(
            r#"11 8b 7f,"{ ""precision"": 1, ""dense"": [0, 0], ""version"": 4 }""#,
            "\n"
        );
        let rows = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            vec![
                Column::new(
                    "A".to_string(),
                    ColumnType::HyperLogLog(HllFlavour::Postgres),
                    0,
                ),
                Column::new(
                    "B".to_string(),
                    ColumnType::HyperLogLog(HllFlavour::Snowflake),
                    1,
                ),
            ],
        )
        .await;
        assert_eq!(
            rows,
            vec![Row::new(vec![
                TableValue::Bytes(pg_expected),
                TableValue::Bytes(sf_expected),
            ])]
        );
    }

    // Both paths are compared through identical Arrow reconstruction to neutralize any
    // representation differences and isolate "does the builder path produce the same data".
    fn assert_paths_match(columns: &[Column], row_path: Vec<Row>, builder_path: Vec<ArrayRef>) {
        assert_eq!(
            arrays_to_rows(&rows_to_columns(columns, &row_path)),
            arrays_to_rows(&builder_path)
        );
    }

    #[tokio::test]
    async fn builder_path_matches_row_path_no_header() {
        let data = concat!(
            "hello,42,1.50,2020-01-01T00:00:00.000Z,true,AQID\n",
            ",,,,,\n",
            r#""a,b",bad,2.5,2020-01-01T00:00:00.000Z,f,01 02"#,
            "\n"
        );
        let columns = vec![
            Column::new("A".to_string(), ColumnType::String, 0),
            Column::new("B".to_string(), ColumnType::Int, 1),
            Column::new(
                "C".to_string(),
                ColumnType::Decimal {
                    scale: 5,
                    precision: 18,
                },
                2,
            ),
            Column::new("D".to_string(), ColumnType::Timestamp, 3),
            Column::new("E".to_string(), ColumnType::Boolean, 4),
            Column::new("F".to_string(), ColumnType::Bytes, 5),
        ];
        let row_path = collect_rows(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            columns.clone(),
        )
        .await;
        let builder_path = collect_columns(
            ImportFormat::CSVNoHeader,
            Box::pin(BufReader::new(data.as_bytes())),
            columns.clone(),
        )
        .await;
        assert_paths_match(&columns, row_path, builder_path);
    }

    #[tokio::test]
    async fn last_line_without_line_break() {
        let columns = vec![
            Column::new("a".to_string(), ColumnType::String, 0),
            Column::new("b".to_string(), ColumnType::Int, 1),
        ];
        let row = |a: &str, b| Row::new(vec![TableValue::String(a.to_string()), b]);
        let unquoted = ImportFormat::CSVOptions {
            delimiter: None,
            escape: None,
            quote: None,
            has_header: true,
        };
        for (format, data, last) in [
            (
                ImportFormat::CSV,
                "a,b\nx,1\ny,2",
                row("y", TableValue::Int(2)),
            ),
            (
                ImportFormat::CSV,
                "a,b\nx,1\ny,2\n",
                row("y", TableValue::Int(2)),
            ),
            (
                ImportFormat::CSV,
                "a,b\r\nx,1\r\n\"y\nz\",2",
                row("y\nz", TableValue::Int(2)),
            ),
            (
                ImportFormat::CSV,
                "a,b\nx,1\ny,",
                row("y", TableValue::Null),
            ),
            (unquoted, "a,b\nx,1\ny,2", row("y", TableValue::Int(2))),
        ] {
            let expected = vec![row("x", TableValue::Int(1)), last];
            // A small buffer, so that lines come in parts.
            let reader = || Box::pin(BufReader::with_capacity(3, data.as_bytes()));
            let rows = collect_rows(format.clone(), reader(), columns.clone()).await;
            assert_eq!(rows, expected, "{:?}", data);
            let arrays = collect_columns(format, reader(), columns.clone()).await;
            assert_eq!(arrays_to_rows(&arrays), expected, "{:?}", data);
        }
    }

    #[tokio::test]
    async fn builder_path_matches_row_path_with_header() {
        // Header reorders columns; second data row carries nulls in the reordered positions.
        let data = "C,A,B\ntrue,hello,42\n,world,\n";
        let columns = vec![
            Column::new("A".to_string(), ColumnType::String, 0),
            Column::new("B".to_string(), ColumnType::Int, 1),
            Column::new("C".to_string(), ColumnType::Boolean, 2),
        ];
        let row_path = collect_rows(
            ImportFormat::CSV,
            Box::pin(BufReader::new(data.as_bytes())),
            columns.clone(),
        )
        .await;
        let builder_path = collect_columns(
            ImportFormat::CSV,
            Box::pin(BufReader::new(data.as_bytes())),
            columns.clone(),
        )
        .await;
        assert_paths_match(&columns, row_path, builder_path);
    }

    #[tokio::test]
    async fn duplicate_header_column_is_rejected() {
        // Two header fields resolving to the same column would append twice to one builder and
        // desync column lengths, so it must be a hard error rather than silent last-write-wins.
        let data = "A,A\n1,2\n";
        let columns = vec![
            Column::new("A".to_string(), ColumnType::Int, 0),
            Column::new("B".to_string(), ColumnType::Int, 1),
        ];
        let mut stream = ImportFormat::CSV
            .row_stream_from_reader(Box::pin(BufReader::new(data.as_bytes())), columns)
            .unwrap();
        let first = stream.next().await.unwrap();
        let err = first.unwrap_err().to_string();
        assert!(
            err.contains("Duplicate column"),
            "unexpected error: {}",
            err
        );
    }
}

#[cfg(test)]
mod temp_upload_name_tests {
    use super::LocationHelper;

    #[test]
    fn temp_uploads_path_accepts_driver_names() {
        assert_eq!(
            LocationHelper::temp_uploads_path("temp://dev_pre_aggregations.orders-0.csv.gz")
                .unwrap(),
            "temp-uploads/dev_pre_aggregations.orders-0.csv.gz"
        );
    }

    #[test]
    fn only_databricks_marker_files_are_skipped() {
        for marker in [
            "https://bucket.s3.us-east-1.amazonaws.com/a/t/_committed_3755188427518444807?X-Amz-Signature=1",
            "https://storage.googleapis.com/bucket/t/_started_3755188427518444807?X-Goog-Signature=a/b",
            "https://storage.googleapis.com/bucket/t/_committed_vacuum3755188427518444807",
        ] {
            assert!(LocationHelper::is_databricks_marker_file(marker), "{}", marker);
        }
        for data in [
            "https://bucket.s3.amazonaws.com/t/part-00000-tid-1-c000.csv?X-Amz-Signature=1",
            "https://bucket.s3.amazonaws.com/_committed_1/part-00000.csv",
            "https://bucket.s3.amazonaws.com/t/data?name=/_committed_1",
            "https://bucket.s3.amazonaws.com/t/_committed_1.csv",
            "https://bucket.s3.amazonaws.com/t/_committed_orders",
            "https://bucket.s3.amazonaws.com/t/_committed_",
            "https://bucket.s3.amazonaws.com/t/_orders",
            "temp://_committed_1",
            "/data/_committed_1",
        ] {
            assert!(!LocationHelper::is_databricks_marker_file(data), "{}", data);
        }
    }

    #[test]
    fn temp_uploads_path_rejects_traversal() {
        for bad in [
            "temp://",
            "temp://.",
            "temp://..",
            "temp://../../etc/passwd",
            "temp://a/b.csv",
            "temp://..\\x",
            "temp:///etc/passwd",
        ] {
            assert!(
                LocationHelper::temp_uploads_path(bad).is_err(),
                "accepted {:?}",
                bad
            );
        }
        assert!(LocationHelper::temp_upload_remote_path("../../tmp/pwn").is_err());
    }
}

#[cfg(test)]
mod location_validator_tests {
    use super::{
        Column, ColumnType, ImportFormat, ImportService, LocationHostFilter, LocationKind,
        LocationsValidatorImpl,
    };
    use crate::config::Config;
    use std::sync::Arc;

    fn validator(allow_local: bool) -> Arc<LocationsValidatorImpl> {
        LocationsValidatorImpl::new(allow_local, LocationHostFilter::default()).unwrap()
    }

    fn validator_with_hosts(hosts: &[&str]) -> Arc<LocationsValidatorImpl> {
        let filter = LocationHostFilter::new(
            &hosts.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            false,
        )
        .unwrap();
        LocationsValidatorImpl::new(false, filter).unwrap()
    }

    #[test]
    fn http_locations_are_checked_against_allowed_hosts() {
        let v = validator_with_hosts(&["127.0.0.1", "*.s3.amazonaws.com"]);
        assert!(v
            .validate_location("http://127.0.0.1:19099/data.csv")
            .is_ok());
        assert!(v
            .validate_location("https://bucket.s3.amazonaws.com/data.csv")
            .is_ok());
        let err = v
            .validate_location("http://169.254.169.254/latest/meta-data")
            .unwrap_err()
            .message;
        assert!(err.contains("CUBESTORE_LOCATION_ALLOW_HOSTS"), "{}", err);
        // The allowlist only covers http(s); other kinds keep their own rules.
        assert!(v.validate_location("temp://orders-0.csv").is_ok());
        assert!(v.validate_location("stream://kafka/events/0").is_ok());
        assert!(v.validate_location("/etc/passwd").is_err());
    }

    #[test]
    fn location_kind_is_shared_by_all_readers() {
        assert_eq!(LocationKind::of("stream:/etc/passwd"), LocationKind::Stream);
        assert_eq!(
            LocationKind::of("stream://kafka/events/0"),
            LocationKind::Stream
        );
        assert_eq!(LocationKind::of("temp://orders-0.csv"), LocationKind::Temp);
        assert_eq!(
            LocationKind::of("http://127.0.0.1/data.csv"),
            LocationKind::Http
        );
        assert_eq!(
            LocationKind::of("https://bucket.s3.amazonaws.com/data.csv"),
            LocationKind::Http
        );
        assert_eq!(LocationKind::of("/etc/passwd"), LocationKind::Local);
        assert_eq!(LocationKind::of("relative.csv"), LocationKind::Local);
    }

    #[test]
    fn temp_locations_are_always_allowed() {
        let denied = validator(false);
        assert!(denied.validate_location("temp://orders-0.csv.gz").is_ok());
        assert!(denied.validate_location("temp://../etc/passwd").is_err());

        let allowed = validator(true);
        assert!(allowed.validate_location("temp://orders-0.csv.gz").is_ok());
    }

    #[test]
    fn stream_locations_are_always_allowed() {
        let denied = validator(false);
        assert!(denied.validate_location("stream://kafka/events/0").is_ok());
    }

    #[test]
    fn http_locations_do_not_depend_on_the_local_setting() {
        let denied = validator(false);
        assert!(denied
            .validate_location("http://127.0.0.1:19099/data.csv")
            .is_ok());
        assert!(denied
            .validate_location("https://bucket.s3.amazonaws.com/data.csv")
            .is_ok());
    }

    #[test]
    fn local_locations_require_an_explicit_flag() {
        let denied = validator(false);
        for location in ["/etc/passwd", "relative.csv", "file:///etc/passwd"] {
            let err = denied.validate_location(location).unwrap_err().message;
            assert!(
                err.contains("CUBESTORE_LOCATION_ALLOW_LOCAL_FS"),
                "unexpected error for {:?}: {}",
                location,
                err
            );
        }

        let allowed = validator(true);
        for location in ["/etc/passwd", "relative.csv"] {
            assert!(allowed.validate_location(location).is_ok());
        }
    }

    #[tokio::test]
    async fn import_table_rechecks_local_locations_of_persisted_tables() {
        Config::test("import_table_rechecks_local_locations")
            .update_config(|mut c| {
                c.location_allow_local_fs = false;
                c
            })
            .start_test(async move |services| {
                let meta_store = services.meta_store.clone();
                meta_store.create_schema("test".to_string(), false).await?;
                let table = meta_store
                    .create_table(
                        "test".to_string(),
                        "local".to_string(),
                        vec![Column::new("line".to_string(), ColumnType::String, 0)],
                        Some(vec!["/etc/passwd".to_string()]),
                        Some(ImportFormat::CSVNoHeader),
                        vec![],
                        false,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        false,
                        None,
                    )
                    .await?;

                let import_service = services
                    .injector
                    .get_service_typed::<dyn ImportService>()
                    .await;
                let err = import_service
                    .import_table(table.get_id())
                    .await
                    .unwrap_err();
                assert!(
                    err.message.contains("CUBESTORE_LOCATION_ALLOW_LOCAL_FS"),
                    "unexpected error: {}",
                    err.message
                );
                Ok(())
            })
            .await;
    }

    #[tokio::test]
    async fn import_skips_databricks_marker_files() {
        Config::test("import_skips_databricks_marker_files")
            .start_test(async move |services| {
                let meta_store = services.meta_store.clone();
                meta_store.create_schema("test".to_string(), false).await?;
                // Nothing listens there, so the import fails if it requests the file.
                let location = "http://127.0.0.1:1/export/_committed_1?signature=a".to_string();
                let table = meta_store
                    .create_table(
                        "test".to_string(),
                        "export".to_string(),
                        vec![Column::new("line".to_string(), ColumnType::String, 0)],
                        Some(vec![location.clone()]),
                        Some(ImportFormat::CSVNoHeader),
                        vec![],
                        false,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        false,
                        None,
                    )
                    .await?;

                services
                    .injector
                    .get_service_typed::<dyn ImportService>()
                    .await
                    .import_table_part(table.get_id(), &location, None)
                    .await
            })
            .await;
    }
}
