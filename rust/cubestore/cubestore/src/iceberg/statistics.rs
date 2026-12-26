//! What the planner knows about the columns of a table, from its metadata. Sizes of join inputs
//! are estimated from it, so nothing here has to be exact, and a query runs without it too.

use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue};
use futures::{FutureExt, StreamExt};
use iceberg::spec::{
    DataFile, Datum, Manifest, ManifestContentType, ManifestFile, PrimitiveLiteral, PrimitiveType,
    SnapshotRef, TableMetadata,
};
use iceberg::table::Table;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Columns of manifests to remember, about 100 bytes each.
const CACHED_COLUMNS: u64 = 500_000;
/// Longer than this costs more than a better plan brings.
const LOAD_TIMEOUT: Duration = Duration::from_secs(5);
const CONCURRENT_LOADS: usize = 16;

type Columns = HashMap<i32, Column>;

/// A column in some data files.
#[derive(Debug, Clone, PartialEq)]
struct Column {
    rows: u64,
    nulls: u64,
    /// Compressed.
    bytes: u64,
    /// `None` if a file doesn't tell.
    bounds: Option<Bounds>,
}

#[derive(Debug, Clone, PartialEq)]
enum Bounds {
    OnlyNulls,
    Between(Datum, Datum),
}

impl Column {
    fn of_file(file: &DataFile, id: i32) -> Self {
        let rows = file.record_count();
        let count = |counts: &HashMap<i32, u64>| counts.get(&id).copied();
        let nulls = count(file.null_value_counts());
        let bounds = match (file.lower_bounds().get(&id), file.upper_bounds().get(&id)) {
            (Some(min), Some(max)) => Some(Bounds::Between(min.clone(), max.clone())),
            _ if nulls == Some(rows) => Some(Bounds::OnlyNulls),
            _ => None,
        };
        Self {
            rows,
            nulls: nulls.unwrap_or(0),
            bytes: count(file.column_sizes()).unwrap_or(0),
            bounds,
        }
    }

    fn merge(self, other: &Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            nulls: self.nulls + other.nulls,
            bytes: self.bytes + other.bytes,
            bounds: self
                .bounds
                .zip(other.bounds.as_ref())
                .and_then(merge_bounds),
        }
    }
}

fn merge_bounds((a, b): (Bounds, &Bounds)) -> Option<Bounds> {
    let (min, max, other_min, other_max) = match (a, b) {
        (Bounds::OnlyNulls, b) => return Some(b.clone()),
        (a, Bounds::OnlyNulls) => return Some(a),
        (Bounds::Between(min, max), Bounds::Between(other_min, other_max)) => {
            (min, max, other_min, other_max)
        }
    };
    // Values of a column that changed its type may not compare.
    let min = match min.partial_cmp(other_min)? {
        Ordering::Greater => other_min.clone(),
        _ => min,
    };
    let max = match max.partial_cmp(other_max)? {
        Ordering::Less => other_max.clone(),
        _ => max,
    };
    Some(Bounds::Between(min, max))
}

/// Merges columns of different files. A file that lacks a column says nothing about it.
fn merge_columns(mut all: Columns, other: &Columns) -> Columns {
    for (id, column) in other {
        let merged = match all.remove(id) {
            Some(known) => known.merge(column),
            None => column.clone(),
        };
        all.insert(*id, merged);
    }
    all
}

fn columns_of_manifest(manifest: &Manifest) -> Columns {
    let files = manifest.entries().iter().filter(|e| e.is_alive());
    files.fold(Columns::new(), |all, entry| {
        let file = entry.data_file();
        let ids = file.value_counts().keys().chain(file.column_sizes().keys());
        let columns = ids.map(|id| (*id, Column::of_file(file, *id))).collect();
        merge_columns(all, &columns)
    })
}

/// Numbers of distinct values that other engines computed, by column. Taken from the last
/// snapshot that has them, as most changes add little to them.
fn distinct_counts(metadata: &TableMetadata) -> HashMap<i32, u64> {
    let mut snapshot = metadata.current_snapshot();
    while let Some(current) = snapshot {
        if let Some(file) = metadata.statistics_for_snapshot(current.snapshot_id()) {
            let counts = file.blob_metadata.iter().filter_map(|blob| {
                let [column] = blob.fields.as_slice() else {
                    return None;
                };
                Some((*column, blob.properties.get("ndv")?.parse().ok()?))
            });
            return counts.collect();
        }
        snapshot = current
            .parent_snapshot_id()
            .and_then(|parent| metadata.snapshot_by_id(parent));
    }
    HashMap::new()
}

/// Statistics of a table's columns.
#[derive(Debug, Clone, Default)]
pub struct TableStatistics {
    columns: Arc<Columns>,
    distinct: HashMap<i32, u64>,
}

impl TableStatistics {
    /// Estimates the columns of `rows` rows from the table. `ids` are the ids of the fields.
    pub fn columns(
        &self,
        schema: &ArrowSchema,
        ids: &[i32],
        rows: Option<usize>,
    ) -> Vec<ColumnStatistics> {
        let fields = schema.fields().iter().zip(ids);
        fields
            .map(|(field, id)| self.column(field.data_type(), *id, rows))
            .collect()
    }

    fn column(&self, data_type: &DataType, id: i32, rows: Option<usize>) -> ColumnStatistics {
        let mut statistics = ColumnStatistics::new_unknown();
        let limit = rows.unwrap_or(usize::MAX);
        if let Some(count) = self.distinct.get(&id) {
            let count = usize::try_from(*count).unwrap_or(usize::MAX);
            statistics.distinct_count = Precision::Inexact(count.min(limit));
        }
        let column = self.columns.get(&id);
        if let Some(rows) = rows {
            if let Some(width) = width(data_type, column) {
                statistics.byte_size = Precision::Inexact(rows.saturating_mul(width));
            }
            if let Some(column) = column.filter(|c| c.rows > 0) {
                let nulls = rows as f64 * (column.nulls as f64 / column.rows as f64);
                statistics.null_count = Precision::Inexact(nulls as usize);
            }
        }
        if let Some(Bounds::Between(min, max)) = column.and_then(|c| c.bounds.as_ref()) {
            let min = scalar(min).and_then(|v| v.cast_to(data_type).ok());
            let max = scalar(max).and_then(|v| v.cast_to(data_type).ok());
            if let Some((min, max)) = min.zip(max) {
                statistics.min_value = Precision::Inexact(min);
                statistics.max_value = Precision::Inexact(max);
            }
        }
        statistics
    }
}

/// Bytes of a value in memory.
fn width(data_type: &DataType, column: Option<&Column>) -> Option<usize> {
    if let Some(width) = data_type.primitive_width() {
        return Some(width);
    }
    match data_type {
        DataType::Boolean => Some(1),
        DataType::Utf8 | DataType::Binary => {
            let column = column.filter(|c| c.rows > 0 && c.bytes > 0)?;
            // Text is often stored in a half or a third of its size.
            Some(size_of::<i32>() + (column.bytes * 2).div_ceil(column.rows) as usize)
        }
        _ => None,
    }
}

fn scalar(value: &Datum) -> Option<ScalarValue> {
    Some(match (value.literal(), value.data_type()) {
        (PrimitiveLiteral::Boolean(v), _) => ScalarValue::Boolean(Some(*v)),
        (PrimitiveLiteral::Int(v), PrimitiveType::Date) => ScalarValue::Date32(Some(*v)),
        (PrimitiveLiteral::Int(v), _) => ScalarValue::Int32(Some(*v)),
        (PrimitiveLiteral::Long(v), PrimitiveType::Long) => ScalarValue::Int64(Some(*v)),
        (PrimitiveLiteral::Long(v), PrimitiveType::Timestamp) => {
            ScalarValue::TimestampMicrosecond(Some(*v), None)
        }
        (PrimitiveLiteral::Long(v), PrimitiveType::Timestamptz) => {
            ScalarValue::TimestampMicrosecond(Some(*v), Some("+00:00".into()))
        }
        (PrimitiveLiteral::Float(v), _) => ScalarValue::Float32(Some(v.0)),
        (PrimitiveLiteral::Double(v), _) => ScalarValue::Float64(Some(v.0)),
        (PrimitiveLiteral::String(v), PrimitiveType::String) => ScalarValue::Utf8(Some(v.clone())),
        (PrimitiveLiteral::Int128(v), PrimitiveType::Decimal { precision, scale }) => {
            ScalarValue::Decimal128(
                Some(*v),
                u8::try_from(*precision).ok()?,
                i8::try_from(*scale).ok()?,
            )
        }
        _ => return None,
    })
}

/// Remembers the columns of manifests and manifest lists, whose files never change.
pub struct StatisticsCache(Cache);

impl Default for StatisticsCache {
    fn default() -> Self {
        let cache = moka::future::Cache::builder()
            .weigher(|_, columns: &Arc<Columns>| columns.len() as u32 + 1)
            .max_capacity(CACHED_COLUMNS);
        Self(cache.build())
    }
}

impl StatisticsCache {
    /// Statistics of the current snapshot, or what is known if they can't be read.
    pub async fn load(&self, table: &Table) -> TableStatistics {
        let metadata = table.metadata();
        let Some(snapshot) = metadata.current_snapshot() else {
            return TableStatistics::default();
        };
        let columns = tokio::time::timeout(LOAD_TIMEOUT, self.columns(table, snapshot)).await;
        let columns = match columns {
            Ok(Ok(columns)) => columns,
            Ok(Err(e)) => {
                log::warn!("Can't read statistics of {}: {}", table.identifier(), e);
                Default::default()
            }
            Err(_) => {
                log::warn!("Reading statistics of {} timed out", table.identifier());
                Default::default()
            }
        };
        TableStatistics {
            columns,
            distinct: distinct_counts(metadata),
        }
    }

    async fn columns(
        &self,
        table: &Table,
        snapshot: &SnapshotRef,
    ) -> Result<Arc<Columns>, Arc<iceberg::Error>> {
        let path = snapshot.manifest_list().to_string();
        let load = load_columns(self.0.clone(), table.clone(), snapshot.clone());
        self.0.try_get_with(path, load).await
    }
}

type Cache = moka::future::Cache<String, Arc<Columns>>;

async fn load_columns(
    cache: Cache,
    table: Table,
    snapshot: SnapshotRef,
) -> iceberg::Result<Arc<Columns>> {
    let manifests = table.manifest_list_reader(&snapshot).load().await?;
    let loads = manifests
        .consume_entries()
        .into_iter()
        .filter(|manifest| manifest.content == ManifestContentType::Data)
        .map(|manifest| columns_in(cache.clone(), table.clone(), manifest).boxed())
        .collect::<Vec<_>>();
    let mut loaded = futures::stream::iter(loads).buffer_unordered(CONCURRENT_LOADS);
    let mut all = Columns::new();
    while let Some(columns) = loaded.next().await {
        // The error is shared with other queries that wait for the same manifest.
        let columns = columns.map_err(|e| iceberg::Error::new(e.kind(), e.to_string()))?;
        all = merge_columns(all, &columns);
    }
    Ok(Arc::new(all))
}

async fn columns_in(
    cache: Cache,
    table: Table,
    file: ManifestFile,
) -> Result<Arc<Columns>, Arc<iceberg::Error>> {
    let path = file.manifest_path.clone();
    let load = async move {
        let manifest = table.manifest_reader().read(&file).await?;
        Ok(Arc::new(columns_of_manifest(&manifest)))
    };
    cache.try_get_with(path, load).await
}
