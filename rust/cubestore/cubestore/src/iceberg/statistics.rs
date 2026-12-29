//! What the planner knows about the columns of a table, from its metadata. Sizes of join inputs
//! are estimated from it, so nothing here has to be exact, and a query runs without it too.

use crate::iceberg::analyze::DISTINCT_COUNT_PROPERTY;
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue};
use futures::future::try_join_all;
use futures::{FutureExt, StreamExt};
use iceberg::spec::{
    DataFile, Datum, Manifest, ManifestContentType, ManifestFile, PrimitiveLiteral, PrimitiveType,
    SnapshotRef, TableMetadata,
};
use iceberg::table::Table;
use serde_derive::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Columns of manifests to remember, about 100 bytes each.
const CACHED_COLUMNS: u64 = 500_000;
/// Bytes of the bounds of files to remember.
const CACHED_BOUNDS: u64 = 64 << 20;
/// Entries of manifest lists to remember, a few hundred bytes each.
const CACHED_MANIFESTS: u64 = 50_000;
/// Longer than this costs more than a better plan brings.
const LOAD_TIMEOUT: Duration = Duration::from_secs(5);
/// Without the bounds, a scan only opens more files.
const BOUNDS_TIMEOUT: Duration = Duration::from_secs(2);
const CONCURRENT_LOADS: usize = 16;
/// Bytes that a text is taken for if it may be long.
const LONG_TEXT: usize = 64;
/// Engines cut the bounds of longer texts to this many characters, by default.
const BOUND_LENGTH: usize = 16;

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Bounds {
    OnlyNulls,
    Between(Datum, Datum),
}

impl Bounds {
    pub fn of_file(file: &DataFile, id: i32) -> Option<Self> {
        match (file.lower_bounds().get(&id), file.upper_bounds().get(&id)) {
            (Some(min), Some(max)) => Some(Self::Between(min.clone(), max.clone())),
            _ if file.null_value_counts().get(&id) == Some(&file.record_count()) => {
                Some(Self::OnlyNulls)
            }
            _ => None,
        }
    }
}

impl Column {
    fn of_file(file: &DataFile, id: i32) -> Self {
        let rows = file.record_count();
        let count = |counts: &HashMap<i32, u64>| counts.get(&id).copied();
        let nulls = count(file.null_value_counts());
        Self {
            rows,
            nulls: nulls.unwrap_or(0),
            bytes: count(file.column_sizes()).unwrap_or(0),
            bounds: Bounds::of_file(file, id),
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

/// What a file tells about the values of a column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnBounds {
    bounds: Bounds,
    has_nulls: bool,
}

impl ColumnBounds {
    fn of_file(file: &DataFile, id: i32) -> Option<Self> {
        Some(Self {
            bounds: Column::of_file(file, id).bounds?,
            // A file that doesn't count them may have some.
            has_nulls: file.null_value_counts().get(&id) != Some(&0),
        })
    }

    /// Bytes in memory.
    fn size(&self) -> usize {
        let of_value = |value: &Datum| match value.literal() {
            PrimitiveLiteral::String(text) => text.len(),
            PrimitiveLiteral::Binary(bytes) => bytes.len(),
            _ => 0,
        };
        let values = match &self.bounds {
            Bounds::OnlyNulls => 0,
            Bounds::Between(min, max) => of_value(min) + of_value(max),
        };
        size_of::<Self>() + values
    }

    pub fn has_nulls(&self) -> bool {
        self.has_nulls
    }

    pub fn is_only_null(&self) -> bool {
        self.bounds == Bounds::OnlyNulls
    }

    /// The bounds as values of the type that the column has now.
    pub fn range(&self, data_type: &DataType) -> Option<(ScalarValue, ScalarValue)> {
        let Bounds::Between(min, max) = &self.bounds else {
            return None;
        };
        let value = |bound| scalar(bound)?.cast_to(data_type).ok();
        value(min).zip(value(max))
    }

    pub fn between(min: Datum, max: Datum, has_nulls: bool) -> Self {
        let bounds = Bounds::Between(min, max);
        Self { bounds, has_nulls }
    }

    pub fn only_nulls() -> Self {
        Self {
            bounds: Bounds::OnlyNulls,
            has_nulls: true,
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

/// Numbers of distinct values that `ANALYZE` of this or another engine counted, by column. Each is taken from the last
/// snapshot that has it, as most changes add little to them.
fn distinct_counts(metadata: &TableMetadata, snapshot: &SnapshotRef) -> HashMap<i32, u64> {
    let mut all = HashMap::new();
    let schema = snapshot.schema(metadata);
    let schema = schema.unwrap_or_else(|_| metadata.current_schema().clone());
    let fields = schema.as_struct().fields();
    let mut snapshot = Some(snapshot);
    // Damaged metadata can have snapshots that are parents of each other.
    for _ in metadata.snapshots() {
        let Some(current) = snapshot else { break };
        if let Some(file) = metadata.statistics_for_snapshot(current.snapshot_id()) {
            for blob in &file.blob_metadata {
                let count = blob
                    .properties
                    .get(DISTINCT_COUNT_PROPERTY)
                    .and_then(|n| n.parse().ok());
                if let ([column], Some(count)) = (blob.fields.as_slice(), count) {
                    all.entry(*column).or_insert(count);
                }
            }
            if fields.iter().all(|field| all.contains_key(&field.id)) {
                break;
            }
        }
        snapshot = current
            .parent_snapshot_id()
            .and_then(|parent| metadata.snapshot_by_id(parent));
    }
    all
}

/// Statistics of a table's columns.
#[derive(Debug, Clone, Default)]
pub struct TableStatistics {
    columns: Arc<Columns>,
    distinct: HashMap<i32, u64>,
}

impl TableStatistics {
    /// Rows of all data files, if it is known.
    pub fn rows(&self) -> Option<u64> {
        // Files written before a column was added don't count for it.
        self.columns.values().map(|column| column.rows).max()
    }

    /// Estimates the columns of `rows` rows from the table. `ids` are the ids of the fields.
    /// Numbers of distinct values, like bounds, stay those of the whole table: `1 / count` of its
    /// rows have a value, however many of them are read.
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
        let column = self.columns.get(&id);
        let count = self.distinct.get(&id).copied();
        if let Some(count) = count.or_else(|| column.and_then(possible_values)) {
            let count = count.min(self.rows().unwrap_or(u64::MAX));
            let count = usize::try_from(count).unwrap_or(usize::MAX);
            statistics.distinct_count = Precision::Inexact(count);
        }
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

/// The number of whole numbers or dates in the range of a column, if the table has rows for all of
/// them. Those are mostly ids that were counted up, and then the table has most of them.
fn possible_values(column: &Column) -> Option<u64> {
    let Some(Bounds::Between(min, max)) = &column.bounds else {
        return None;
    };
    let range = match (min.literal(), max.literal()) {
        (PrimitiveLiteral::Boolean(min), PrimitiveLiteral::Boolean(max)) => {
            i128::from(*max) - i128::from(*min)
        }
        (PrimitiveLiteral::Int(min), PrimitiveLiteral::Int(max)) => {
            i128::from(*max) - i128::from(*min)
        }
        (PrimitiveLiteral::Long(min), PrimitiveLiteral::Long(max)) => {
            i128::from(*max) - i128::from(*min)
        }
        _ => return None,
    };
    let count = u64::try_from(range + 1).ok()?;
    (count <= column.rows).then_some(count)
}

/// Bytes of a value in memory.
fn width(data_type: &DataType, column: Option<&Column>) -> Option<usize> {
    if let Some(width) = data_type.primitive_width() {
        return Some(width);
    }
    match data_type {
        DataType::Boolean => Some(1),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        DataType::Utf8 | DataType::Binary | DataType::LargeBinary => {
            let column = column.filter(|c| c.rows > 0 && c.bytes > 0)?;
            // Text is often stored in a half or a third of its size. Repeated texts take almost
            // nothing, however long they are.
            let stored = (column.bytes * 2).div_ceil(column.rows) as usize;
            // The offset of a value is this long at most.
            Some(size_of::<i64>() + stored.max(shortest_width(column)))
        }
        _ => None,
    }
}

/// The length of a text column's values. Bounds only tell it if there is a single value: between
/// two short ones can be long ones.
fn shortest_width(column: &Column) -> usize {
    match &column.bounds {
        Some(Bounds::OnlyNulls) => 0,
        Some(Bounds::Between(min, max)) if min == max => match min.literal() {
            PrimitiveLiteral::String(text) if text.len() < BOUND_LENGTH => text.len(),
            _ => LONG_TEXT,
        },
        _ => LONG_TEXT,
    }
}

pub fn scalar(value: &Datum) -> Option<ScalarValue> {
    to_scalar(value.literal(), value.data_type())
}

pub fn to_scalar(value: &PrimitiveLiteral, data_type: &PrimitiveType) -> Option<ScalarValue> {
    Some(match (value, data_type) {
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
        (PrimitiveLiteral::Long(v), PrimitiveType::TimestampNs) => {
            ScalarValue::TimestampNanosecond(Some(*v), None)
        }
        (PrimitiveLiteral::Long(v), PrimitiveType::TimestamptzNs) => {
            ScalarValue::TimestampNanosecond(Some(*v), Some("+00:00".into()))
        }
        (PrimitiveLiteral::Long(v), PrimitiveType::Time) => {
            ScalarValue::Time64Microsecond(Some(*v))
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
        (PrimitiveLiteral::UInt128(v), PrimitiveType::Uuid) => {
            ScalarValue::FixedSizeBinary(16, Some(v.to_be_bytes().to_vec()))
        }
        (PrimitiveLiteral::Binary(v), PrimitiveType::Fixed(_)) => {
            ScalarValue::FixedSizeBinary(i32::try_from(v.len()).ok()?, Some(v.clone()))
        }
        (PrimitiveLiteral::Binary(v), PrimitiveType::Binary) => {
            ScalarValue::LargeBinary(Some(v.clone()))
        }
        _ => return None,
    })
}

/// Bounds of a column in the files of a manifest that have them, by path.
type FileBounds = Arc<HashMap<String, ColumnBounds>>;
/// The key has the source of the table, the path of the manifest and the id of the column. Sources
/// can have other files at the same paths.
type BoundsCache = moka::future::Cache<(Option<Arc<[u8]>>, String, i32), FileBounds>;

/// Manifests with data files. The key has the source of the table and the path of the list.
type ManifestsCache = moka::future::Cache<(Option<Arc<[u8]>>, String), Arc<Vec<ManifestFile>>>;

/// Loads statistics, and remembers the columns of manifests and manifest lists, whose files never change.
pub struct StatisticsCache {
    columns: Cache,
    bounds: BoundsCache,
    manifests: ManifestsCache,
}

impl Default for StatisticsCache {
    fn default() -> Self {
        let cache = moka::future::Cache::builder()
            .weigher(|_, columns: &Arc<Columns>| columns.len() as u32 + 1)
            .max_capacity(CACHED_COLUMNS);
        let bounds = moka::future::Cache::builder()
            .weigher(|(_, path, _): &(_, String, _), files: &FileBounds| {
                let sizes = files
                    .iter()
                    .map(|(path, bounds)| path.len() + bounds.size());
                u32::try_from(path.len() + sizes.sum::<usize>()).unwrap_or(u32::MAX)
            })
            .max_capacity(CACHED_BOUNDS);
        let manifests = moka::future::Cache::builder()
            .weigher(|_, manifests: &Arc<Vec<_>>| manifests.len() as u32 + 1)
            .max_capacity(CACHED_MANIFESTS);
        Self {
            columns: cache.build(),
            bounds: bounds.build(),
            manifests: manifests.build(),
        }
    }
}

impl StatisticsCache {
    /// Statistics of a snapshot, or what is known if they can't be read.
    pub async fn load(
        &self,
        table: &Table,
        snapshot: &SnapshotRef,
        source: Option<Arc<[u8]>>,
    ) -> TableStatistics {
        let columns = self.columns(table, snapshot, source);
        TableStatistics {
            columns: columns_or_none(table, columns, LOAD_TIMEOUT).await,
            distinct: distinct_counts(table.metadata(), snapshot),
        }
    }

    async fn columns(
        &self,
        table: &Table,
        snapshot: &SnapshotRef,
        source: Option<Arc<[u8]>>,
    ) -> Result<Arc<Columns>, Arc<iceberg::Error>> {
        let key = (source.clone(), snapshot.manifest_list().to_string());
        let cache = self.columns.clone();
        let load = load_columns(cache, table.clone(), snapshot.clone(), source);
        self.columns.try_get_with(key, load).await
    }

    /// Bounds of columns in files of a snapshot, by the ids of the columns. Has less if
    /// they can't be read in time, and may have more files. `versions` are the sequence numbers of
    /// the files, if all have one. Manifests without files of these versions are not read.
    pub async fn bounds(
        &self,
        table: &Table,
        snapshot: &SnapshotRef,
        source: Option<Arc<[u8]>>,
        ids: &[i32],
        versions: Option<&BTreeSet<i64>>,
    ) -> HashMap<i32, Vec<FileBounds>> {
        let mut all = HashMap::<_, Vec<_>>::new();
        let load = async {
            let manifests = self.data_manifests(table, snapshot, &source).await?;
            let manifests = manifests.iter().filter(|manifest| {
                let range = manifest.min_sequence_number..=manifest.sequence_number;
                let has_files = |versions: &BTreeSet<_>| {
                    range.is_empty() || versions.range(range).next().is_some()
                };
                versions.is_none_or(has_files)
            });
            let load = |manifest| self.bounds_in(table, &source, manifest, ids).boxed();
            let loads = manifests.map(load);
            let loads = loads.collect::<Vec<_>>();
            let mut loaded = futures::stream::iter(loads).buffer_unordered(CONCURRENT_LOADS);
            while let Some(columns) = loaded.next().await {
                for (id, files) in columns? {
                    all.entry(id).or_default().push(files);
                }
            }
            Ok::<_, Arc<iceberg::Error>>(())
        };
        match tokio::time::timeout(BOUNDS_TIMEOUT, load).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => log::warn!("Can't read bounds of {}: {}", table.identifier(), e),
            // The next query finds those that were read.
            Err(_) => log::warn!("Reading bounds of {} timed out", table.identifier()),
        }
        all
    }

    async fn data_manifests(
        &self,
        table: &Table,
        snapshot: &SnapshotRef,
        source: &Option<Arc<[u8]>>,
    ) -> Result<Arc<Vec<ManifestFile>>, Arc<iceberg::Error>> {
        let load = async {
            let manifests = table.manifest_list_reader(snapshot).load().await?;
            let manifests = manifests.consume_entries().into_iter();
            let manifests = manifests.filter(|m| m.content == ManifestContentType::Data);
            Ok(Arc::new(manifests.collect()))
        };
        let key = (source.clone(), snapshot.manifest_list().to_string());
        self.manifests.try_get_with(key, load).await
    }

    async fn bounds_in(
        &self,
        table: &Table,
        source: &Option<Arc<[u8]>>,
        file: &ManifestFile,
        ids: &[i32],
    ) -> Result<Vec<(i32, FileBounds)>, Arc<iceberg::Error>> {
        let manifest = OnceCell::new();
        let read = || table.manifest_reader().read(file);
        let columns = ids.iter().map(async |id| {
            let load = async {
                let manifest = manifest.get_or_try_init(read).await?;
                let files = manifest.entries().iter().filter(|entry| entry.is_alive());
                let files = files.filter_map(|entry| {
                    let file = entry.data_file();
                    let bounds = ColumnBounds::of_file(file, *id)?;
                    Some((file.file_path().to_string(), bounds))
                });
                Ok(Arc::new(files.collect::<HashMap<_, _>>()))
            };
            // Queries that need the same at the same time read it once.
            let key = (source.clone(), file.manifest_path.clone(), *id);
            Ok((*id, self.bounds.try_get_with(key, load).await?))
        });
        try_join_all(columns).await
    }
}

/// The key has the source of the table and the path of the manifest or the list.
type Cache = moka::future::Cache<(Option<Arc<[u8]>>, String), Arc<Columns>>;

/// A query doesn't wait long for statistics and doesn't need them.
async fn columns_or_none(
    table: &Table,
    load: impl Future<Output = Result<Arc<Columns>, Arc<iceberg::Error>>>,
    limit: Duration,
) -> Arc<Columns> {
    match tokio::time::timeout(limit, load).await {
        Ok(Ok(columns)) => return columns,
        Ok(Err(e)) => log::warn!("Can't read statistics of {}: {}", table.identifier(), e),
        Err(_) => log::warn!("Reading statistics of {} timed out", table.identifier()),
    }
    Default::default()
}

async fn load_columns(
    cache: Cache,
    table: Table,
    snapshot: SnapshotRef,
    source: Option<Arc<[u8]>>,
) -> iceberg::Result<Arc<Columns>> {
    let manifests = table.manifest_list_reader(&snapshot).load().await?;
    let loads = manifests
        .consume_entries()
        .into_iter()
        .filter(|manifest| manifest.content == ManifestContentType::Data)
        .map(|manifest| columns_in(cache.clone(), table.clone(), source.clone(), manifest).boxed())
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
    source: Option<Arc<[u8]>>,
    file: ManifestFile,
) -> Result<Arc<Columns>, Arc<iceberg::Error>> {
    let key = (source, file.manifest_path.clone());
    let load = async move {
        let manifest = table.manifest_reader().read(&file).await?;
        Ok(Arc::new(columns_of_manifest(&manifest)))
    };
    cache.try_get_with(key, load).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, TimeUnit};

    fn column(rows: u64, bytes: u64, bounds: Option<Bounds>) -> Column {
        Column {
            rows,
            nulls: 1,
            bytes,
            bounds,
        }
    }

    fn between(min: Datum, max: Datum) -> Option<Bounds> {
        Some(Bounds::Between(min, max))
    }

    #[test]
    fn files_are_merged() {
        let known = column(10, 100, between(Datum::long(3), Datum::long(5)));
        for (other, expected) in [
            (
                between(Datum::long(1), Datum::long(4)),
                between(Datum::long(1), Datum::long(5)),
            ),
            (
                between(Datum::long(4), Datum::long(9)),
                between(Datum::long(3), Datum::long(9)),
            ),
            (Some(Bounds::OnlyNulls), known.bounds.clone()),
            (None, None),
            (between(Datum::string("a"), Datum::string("b")), None),
        ] {
            let other = column(20, 50, other);
            for merged in [known.clone().merge(&other), other.merge(&known)] {
                let expected = Column {
                    nulls: 2,
                    ..column(30, 150, expected.clone())
                };
                assert_eq!(merged, expected);
            }
        }
    }

    fn metadata(snapshots: Vec<serde_json::Value>) -> serde_json::Value {
        serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "memory:/t",
            "last-sequence-number": snapshots.len(),
            "last-updated-ms": snapshots.len(),
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "n", "required": false, "type": "long"},
                {"id": 2, "name": "m", "required": false, "type": "long"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": snapshots.len(),
            "snapshots": snapshots
        })
    }

    fn table_without_files() -> Table {
        let metadata = metadata(vec![snapshot(1, None)]);
        let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();
        Table::builder()
            .metadata(metadata)
            .identifier(iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
            .file_io(iceberg::io::FileIO::new_with_memory())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn queries_do_not_wait_long_for_statistics() {
        let never = std::future::pending();
        let table = table_without_files();
        let columns = columns_or_none(&table, never, Duration::from_millis(10));
        // Fails instead of waiting forever.
        let columns = tokio::time::timeout(Duration::from_secs(10), columns).await;
        assert!(columns.unwrap().is_empty());
    }

    #[tokio::test]
    async fn unreadable_statistics_are_left_out() {
        let table = table_without_files();
        let statistics = StatisticsCache::default()
            .load(&table, table.metadata().current_snapshot().unwrap(), None)
            .await;
        assert!(statistics.columns.is_empty());
        let schema = ArrowSchema::new(vec![Field::new("n", DataType::Int64, true)]);
        let columns = statistics.columns(&schema, &[1], Some(10));
        assert_eq!(columns[0].byte_size, Precision::Inexact(80));
    }

    #[tokio::test]
    async fn sources_do_not_share_statistics() {
        let table = table_without_files();
        let snapshot = table.metadata().current_snapshot().unwrap();
        let cache = StatisticsCache::default();
        let source = |name: &str| Some(Arc::from(name.as_bytes()));
        let columns = Arc::new(Columns::from([(1, column(10, 100, None))]));
        let key = (source("first"), snapshot.manifest_list().to_string());
        cache.columns.insert(key, columns).await;
        let first = cache.load(&table, snapshot, source("first")).await;
        assert_eq!(first.columns.len(), 1);
        let second = cache.load(&table, snapshot, source("second")).await;
        assert!(second.columns.is_empty());
    }

    #[test]
    fn values_get_the_type_of_the_column() {
        for (value, data_type, expected) in [
            (
                Datum::date(3),
                DataType::Date32,
                ScalarValue::Date32(Some(3)),
            ),
            (
                Datum::timestamp_micros(5),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                ScalarValue::TimestampMicrosecond(Some(5), None),
            ),
            (
                Datum::decimal_from_str("12.50").unwrap(),
                DataType::Decimal128(10, 2),
                ScalarValue::Decimal128(Some(1250), 10, 2),
            ),
            (
                Datum::string("Oslo"),
                DataType::Utf8,
                ScalarValue::Utf8(Some("Oslo".to_string())),
            ),
            // The column was changed from int to long after the file was written.
            (Datum::int(7), DataType::Int64, ScalarValue::Int64(Some(7))),
        ] {
            let columns = Columns::from([(1, column(100, 10, between(value.clone(), value)))]);
            let statistics = TableStatistics {
                columns: Arc::new(columns),
                distinct: HashMap::from([(1, 40)]),
            };
            let column = statistics.column(&data_type, 1, Some(500));
            assert_eq!(column.min_value, Precision::Inexact(expected.clone()));
            assert_eq!(column.max_value, Precision::Inexact(expected));
            // One row in a hundred is null.
            assert_eq!(column.null_count, Precision::Inexact(5));
            assert_eq!(column.distinct_count, Precision::Inexact(40));
            // The table has them, even if fewer rows are read.
            let column = statistics.column(&data_type, 1, Some(10));
            assert_eq!(column.distinct_count, Precision::Inexact(40));
        }
    }

    #[test]
    fn ids_that_were_counted_up_are_distinct() {
        let count = |rows, bounds| {
            let columns = Columns::from([(1, column(rows, 10, bounds))]);
            let statistics = TableStatistics {
                columns: Arc::new(columns),
                distinct: HashMap::new(),
            };
            statistics
                .column(&DataType::Int64, 1, Some(500))
                .distinct_count
        };
        let ids = || between(Datum::long(1), Datum::long(300));
        assert_eq!(count(1000, ids()), Precision::Inexact(300));
        let ids = || between(Datum::long(1), Datum::long(800));
        assert_eq!(count(1000, ids()), Precision::Inexact(800));
        // Most numbers between them can't be there.
        assert_eq!(count(700, ids()), Precision::Absent);
        let all = between(Datum::long(i64::MIN), Datum::long(i64::MAX));
        assert_eq!(count(700, all), Precision::Absent);
        let texts = between(Datum::string("a"), Datum::string("b"));
        assert_eq!(count(700, texts), Precision::Absent);
    }

    #[test]
    fn repeated_texts_can_be_long() {
        let text = |value: &str| between(Datum::string(value), Datum::string(value));
        let width = |bounds, bytes| width(&DataType::Utf8, Some(&column(1000, bytes, bounds)));
        assert_eq!(width(text("Oslo"), 100), Some(8 + 4));
        assert_eq!(width(text("0123456789abcdef"), 100), Some(8 + LONG_TEXT));
        let short = between(Datum::string("-"), Datum::string("unknown"));
        assert_eq!(width(short, 100), Some(8 + LONG_TEXT));
        assert_eq!(width(Some(Bounds::OnlyNulls), 100), Some(8 + 1));
        assert_eq!(width(None, 100), Some(8 + LONG_TEXT));
        assert_eq!(width(None, 100_000), Some(8 + 200));
        assert_eq!(width(None, 0), None);
    }

    #[test]
    fn binary_values_have_a_size() {
        let column = column(1000, 100_000, None);
        assert_eq!(width(&DataType::FixedSizeBinary(16), None), Some(16));
        assert_eq!(width(&DataType::LargeBinary, Some(&column)), Some(8 + 200));
    }

    fn snapshot(id: i64, parent: Option<i64>) -> serde_json::Value {
        serde_json::json!({
            "snapshot-id": id,
            "parent-snapshot-id": parent,
            "timestamp-ms": id,
            "sequence-number": id,
            "summary": {"operation": "append"},
            "manifest-list": "memory:/t/missing.avro",
            "schema-id": 0
        })
    }

    #[test]
    fn snapshots_can_be_parents_of_each_other() {
        let metadata = metadata(vec![snapshot(1, Some(2)), snapshot(2, Some(1))]);
        let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();
        assert!(distinct_counts(&metadata, metadata.current_snapshot().unwrap()).is_empty());
    }

    #[test]
    fn distinct_counts_come_from_the_last_snapshot_that_has_them() {
        let statistics = |snapshot: i64, counts: &[(i32, &str)]| {
            let blobs = counts.iter().map(|(column, count)| {
                serde_json::json!({
                    "type": "apache-datasketches-theta-v1",
                    "snapshot-id": snapshot,
                    "sequence-number": snapshot,
                    "fields": [column],
                    "properties": {"ndv": count}
                })
            });
            serde_json::json!({
                "snapshot-id": snapshot,
                "statistics-path": "memory:/t/stats.puffin",
                "file-size-in-bytes": 1,
                "file-footer-size-in-bytes": 1,
                "blob-metadata": blobs.collect::<Vec<_>>()
            })
        };
        let snapshots = vec![
            snapshot(1, None),
            snapshot(2, Some(1)),
            snapshot(3, Some(2)),
        ];
        let mut metadata = metadata(snapshots);
        metadata["statistics"] = serde_json::json!([
            statistics(1, &[(1, "10"), (2, "20")]),
            statistics(2, &[(1, "11")])
        ]);
        let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();
        let expected = HashMap::from([(1, 11), (2, 20)]);
        assert_eq!(
            distinct_counts(&metadata, metadata.current_snapshot().unwrap()),
            expected
        );
        // An earlier version knows nothing of later ones.
        assert_eq!(
            distinct_counts(&metadata, metadata.snapshot_by_id(1).unwrap()),
            HashMap::from([(1, 10), (2, 20)])
        );
    }
}
