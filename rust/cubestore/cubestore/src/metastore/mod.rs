mod chunk_metrics;
pub mod chunks;
pub mod iceberg;
pub mod iceberg_stage;
pub mod index;
pub mod job;
pub mod listener;
pub mod multi_index;
mod ownership;
pub mod partition;
pub mod replay_handle;
mod rocks_fs;
mod rocks_store;
mod rocks_table;
pub mod schema;
pub mod snapshot_info;
pub mod source;
pub mod table;
pub mod trace_object;
pub mod wal;

pub use rocks_fs::*;
pub use rocks_store::*;
pub use rocks_table::*;

use crate::app_metrics;
use crate::cluster::node_name_by_partition;
use crate::metastore::partition::partition_file_name;
use crate::util::metrics;
use async_trait::async_trait;
use chunk_metrics::ChunkStats;
use cuberockstore::rocksdb::{BlockBasedOptions, Cache, Env, MergeOperands, Options, DB};
use log::info;
use serde::{Deserialize, Serialize};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::{env, io::Cursor, sync::Arc};

use crate::config::injection::DIService;
use crate::config::{Config, ConfigObj};
use crate::metastore::chunks::{ChunkIndexKey, ChunkRocksIndex};
use crate::metastore::iceberg::{
    IcebergCatalogError, IcebergCatalogResult, IcebergNamespace, IcebergNamespaceIndexKey,
    IcebergNamespaceRocksIndex, IcebergNamespaceRocksTable, IcebergTable, IcebergTableIndexKey,
    IcebergTableRocksIndex, IcebergTableRocksTable,
};
use crate::metastore::iceberg_stage::{
    IcebergStage, IcebergStageIndexKey, IcebergStageRocksIndex, IcebergStageRocksTable,
};
use crate::metastore::index::IndexIndexKey;
use crate::metastore::job::{
    Job, JobIndexKey, JobRocksIndex, JobRocksTable, JobRunnerPool, JobStatus, JobType,
};
use crate::metastore::multi_index::{
    MultiIndexIndexKey, MultiPartition, MultiPartitionIndexKey, MultiPartitionRocksIndex,
    MultiPartitionRocksTable,
};
use crate::metastore::ownership::{Confirmation, Ownership, OwnershipTiming};
use crate::metastore::partition::PartitionIndexKey;
use crate::metastore::replay_handle::{
    validate_seq_pointers_by_location, ReplayHandle, ReplayHandleIndexKey, ReplayHandleRocksIndex,
    ReplayHandleRocksTable, SeqPointer,
};
use crate::metastore::source::{
    Source, SourceCredentials, SourceIndexKey, SourceRocksIndex, SourceRocksTable,
};
use crate::metastore::table::{AggregateColumnIndex, StreamOffset, TableIndexKey, TablePath};
use crate::metastore::trace_object::{
    TraceObject, TraceObjectIndexKey, TraceObjectRocksIndex, TraceObjectRocksTable,
};
use crate::metastore::wal::{WALIndexKey, WALRocksIndex};

use crate::table::{Row, TableValue};

use crate::util::lock::acquire_lock_duration;
use crate::util::WorkerLoop;
use crate::{meta_store_table_impl, CubeError};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use chrono::{DateTime, Utc};
use chunks::ChunkRocksTable;
use core::fmt;
use cubehll::HllSketch;
use cuberockstore::rocksdb::backup::{BackupEngine, BackupEngineOptions};
use cubezetasketch::HyperLogLogPlusPlus;
use datafusion::arrow::datatypes::TimeUnit::Microsecond;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::cube_ext;
use datafusion::parquet::basic::{ConvertedType, Repetition};
use datafusion::parquet::{basic::Type, schema::types};
use futures_timer::Delay;
use index::{IndexRocksIndex, IndexRocksTable};
use itertools::Itertools;
use log::trace;
use multi_index::{MultiIndex, MultiIndexRocksIndex, MultiIndexRocksTable};
use partition::{PartitionRocksIndex, PartitionRocksTable};
use regex::Regex;

use schema::{SchemaRocksIndex, SchemaRocksTable};
use smallvec::alloc::fmt::Formatter;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::mem::take;

use std::path::Path;
use std::str::FromStr;

use crate::cachestore::{
    CacheItem, QueueItem, QueueItemPayload, QueueItemStatus, QueueResult, QueueResultAckEvent,
};
use crate::remotefs::LocalDirRemoteFs;
use cubedatasketches::HLLDataSketch;
use deepsize::DeepSizeOf;
use snapshot_info::SnapshotInfo;
use std::time::{Duration, Instant, SystemTime};
use table::Table;
use table::{TableRocksIndex, TableRocksTable};
use tokio::sync::broadcast::Sender;
use tokio::sync::RwLock;
use wal::WALRocksTable;

#[macro_export]
macro_rules! format_table_value {
    ($row:expr, $field:ident, $tt:ty) => {
        crate::metastore::DataFrameValue::value(&$row.$field)
    };
}

#[macro_export]
macro_rules! data_frame_from {
    (
        $( #[$struct_attr:meta] )*
        pub struct $name:ident {
            $( $( #[$field_attr:meta] )* $variant:ident : $tt:ty ),+
        }
    ) => {
        $( #[$struct_attr] )*
        pub struct $name {
            $( $( #[$field_attr] )* $variant : $tt ),+
        }

        impl From<Vec<crate::metastore::IdRow<$name>>> for crate::store::DataFrame {
            fn from(rows: Vec<crate::metastore::IdRow<$name>>) -> Self {
                crate::store::DataFrame::new(
                    vec![
                        crate::metastore::Column::new("id".to_string(), crate::metastore::ColumnType::Int, 0),
                        $( crate::metastore::Column::new(std::stringify!($variant).to_string(), crate::metastore::ColumnType::String, 1) ),+
                    ],
                    rows.iter().map(|r|
                        crate::table::Row::new(vec![
                            crate::table::TableValue::Int(r.get_id() as i64),
                            $(
                                crate::table::TableValue::String(crate::format_table_value!(r.get_row(), $variant, $tt))
                            ),+
                        ])
                    ).collect()
                )
            }
        }
    }
}

#[macro_export]
macro_rules! base_rocks_secondary_index {
    ($table: ty, $index: ty) => {
        impl crate::metastore::BaseRocksSecondaryIndex<$table> for $index {
            fn index_value(&self, row: &$table) -> Vec<u8> {
                RocksSecondaryIndex::index_value(self, row)
            }

            fn index_key_by(&self, row: &$table) -> Vec<u8> {
                RocksSecondaryIndex::index_key_by(self, row)
            }

            fn get_id(&self) -> u32 {
                crate::metastore::RocksSecondaryIndex::get_id(self)
            }

            fn value_version(&self) -> crate::metastore::RocksSecondaryIndexValueVersion {
                crate::metastore::RocksSecondaryIndex::value_version(self)
            }

            fn version(&self) -> u32 {
                crate::metastore::RocksSecondaryIndex::version(self)
            }

            fn is_unique(&self) -> bool {
                crate::metastore::RocksSecondaryIndex::is_unique(self)
            }

            fn is_ttl(&self) -> bool {
                RocksSecondaryIndex::is_ttl(self)
            }

            fn store_ttl_extended_info(&self) -> bool {
                RocksSecondaryIndex::store_ttl_extended_info(self)
            }

            fn get_expire(&self, row: &$table) -> Option<chrono::DateTime<chrono::Utc>> {
                RocksSecondaryIndex::get_expire(self, row)
            }

            fn should_index_row(&self, row: &$table) -> bool {
                RocksSecondaryIndex::should_index_row(self, row)
            }
        }
    };
}

pub trait DataFrameValue<T> {
    fn value(v: &Self) -> T;
}

impl DataFrameValue<String> for String {
    fn value(v: &Self) -> String {
        v.to_string()
    }
}

impl DataFrameValue<String> for u64 {
    fn value(v: &Self) -> String {
        format!("{}", v)
    }
}

impl DataFrameValue<String> for i64 {
    fn value(v: &Self) -> String {
        format!("{}", v)
    }
}

impl DataFrameValue<String> for bool {
    fn value(v: &Self) -> String {
        format!("{}", v)
    }
}

impl DataFrameValue<String> for Vec<Column> {
    fn value(v: &Self) -> String {
        serde_json::to_string(v).unwrap()
    }
}

impl DataFrameValue<String> for Option<Vec<Column>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| serde_json::to_string(v).unwrap())
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<String> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|s| s.to_string())
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<Vec<String>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|s| format!("{:?}", s))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<DateTime<Utc>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|s| s.to_string())
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for DateTime<Utc> {
    fn value(v: &Self) -> String {
        v.to_string()
    }
}

impl DataFrameValue<String> for Option<ImportFormat> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| format!("{:?}", v))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<Vec<Option<SeqPointer>>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| format!("{:?}", v))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for IndexType {
    fn value(v: &Self) -> String {
        format!("{:?}", v)
    }
}

impl DataFrameValue<String> for QueueItemStatus {
    fn value(v: &Self) -> String {
        format!("{:?}", v)
    }
}

impl DataFrameValue<String> for Option<u64> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| format!("{:?}", v))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<i64> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| format!("{:?}", v))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<Vec<u64>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| format!("{:?}", v))
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<Row> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| {
                format!(
                    "({})",
                    v.values()
                        .iter()
                        .map(|tv| match tv {
                            TableValue::Null => "NULL".to_string(),
                            TableValue::String(s) => format!("\"{}\"", s),
                            TableValue::Int(i) => i.to_string(),
                            TableValue::Int96(i) => i.to_string(),
                            TableValue::Timestamp(t) => format!("{:?}", t),
                            TableValue::Bytes(b) => format!("{:?}", b),
                            TableValue::Boolean(b) => format!("{:?}", b),
                            TableValue::Decimal(v) => format!("{}", v.raw_value()),
                            TableValue::Decimal96(v) => format!("{}", v.raw_value()),
                            TableValue::Float(v) => format!("{}", v),
                        })
                        .join(", ")
                )
            })
            .unwrap_or("NULL".to_string())
    }
}

impl DataFrameValue<String> for Option<Vec<AggregateFunction>> {
    fn value(v: &Self) -> String {
        v.as_ref()
            .map(|v| v.iter().map(|v| format!("{}", v)).join(", "))
            .unwrap_or("NULL".to_string())
    }
}

#[derive(
    Clone, Copy, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd, DeepSizeOf,
)]
pub enum HllFlavour {
    Airlift,      // Compatible with Presto, Athena, etc.
    Snowflake,    // Same storage as Airlift, imports from Snowflake JSON.
    Postgres,     // Same storage as Airlift, imports from HLL Storage Specification.
    ZetaSketch,   // Compatible with BigQuery.
    DataSketches, // Compatible with DataBricks.
}

pub fn is_valid_plain_binary_hll(data: &[u8], f: HllFlavour) -> Result<(), CubeError> {
    // TODO: do no memory allocations for better performance, this is run on hot path.
    match f {
        HllFlavour::Airlift => {
            HllSketch::read(data)?;
        }
        HllFlavour::ZetaSketch => {
            HyperLogLogPlusPlus::read(data)?;
        }
        HllFlavour::Postgres | HllFlavour::Snowflake => {
            panic!("string formats should be handled separately")
        }
        HllFlavour::DataSketches => {
            HLLDataSketch::read(data)?;
        }
    }
    return Ok(());
}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd, DeepSizeOf)]
pub enum ColumnType {
    String,
    Int,
    Int96,
    Bytes,
    HyperLogLog(HllFlavour), // HLL Sketches, compatible with presto.
    Timestamp,
    Decimal { scale: i32, precision: i32 },
    Decimal96 { scale: i32, precision: i32 },
    Float,
    Boolean,
}

impl Display for ColumnType {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let s = match self {
            ColumnType::Decimal { scale, .. } => return write!(f, "decimal({})", scale),
            ColumnType::Decimal96 { scale, .. } => return write!(f, "decimal96({})", scale),
            ColumnType::String => "text",
            ColumnType::Int => "int",
            ColumnType::Int96 => "int96",
            ColumnType::Bytes => "bytes",
            ColumnType::HyperLogLog(HllFlavour::Airlift) => "hyperloglog",
            ColumnType::HyperLogLog(HllFlavour::ZetaSketch) => "hyperloglogpp",
            ColumnType::HyperLogLog(HllFlavour::Postgres) => "hll_postgres",
            ColumnType::HyperLogLog(HllFlavour::Snowflake) => "hll_snowflake",
            ColumnType::HyperLogLog(HllFlavour::DataSketches) => "hll_datasketches",
            ColumnType::Timestamp => "timestamp",
            ColumnType::Float => "float",
            ColumnType::Boolean => "boolean",
        };
        f.write_str(s)
    }
}

impl ColumnType {
    pub fn from_string(s: &str) -> Result<ColumnType, CubeError> {
        lazy_static! {
            static ref DECIMAL_RE: Regex = Regex::new(r"decimal\((?P<scale>\d+)\)").unwrap();
            static ref DECIMAL_96_RE: Regex = Regex::new(r"decimal96\((?P<scale>\d+)\)").unwrap();
        }
        if let Some(captures) = DECIMAL_96_RE.captures(s) {
            let scale = captures
                .name("scale")
                .ok_or(CubeError::internal("missing scale capture".to_string()))?
                .as_str()
                .parse::<i32>()?;
            Ok(ColumnType::Decimal96 {
                scale,
                precision: 0,
            })
        } else if let Some(captures) = DECIMAL_RE.captures(s) {
            let scale = captures
                .name("scale")
                .ok_or(CubeError::internal("missing scale capture".to_string()))?
                .as_str()
                .parse::<i32>()?;
            Ok(ColumnType::Decimal {
                scale,
                precision: 0,
            })
        } else {
            match s {
                "text" => Ok(ColumnType::String),
                "int" => Ok(ColumnType::Int),
                "int96" => Ok(ColumnType::Int),
                "bigint" => Ok(ColumnType::Int),
                "bytes" => Ok(ColumnType::Bytes),
                "hyperloglog" => Ok(ColumnType::HyperLogLog(HllFlavour::Airlift)),
                "hyperloglogpp" => Ok(ColumnType::HyperLogLog(HllFlavour::ZetaSketch)),
                "hll_postgres" => Ok(ColumnType::HyperLogLog(HllFlavour::Postgres)),
                "hll_snowflake" => Ok(ColumnType::HyperLogLog(HllFlavour::Snowflake)),
                "hll_datasketches" => Ok(ColumnType::HyperLogLog(HllFlavour::DataSketches)),
                "timestamp" => Ok(ColumnType::Timestamp),
                "float" => Ok(ColumnType::Float),
                "boolean" => Ok(ColumnType::Boolean),
                _ => {
                    return Err(CubeError::user(format!(
                        "Column type '{}' is not supported",
                        s
                    )))
                }
            }
        }
    }

    pub fn target_scale(&self) -> i32 {
        match self {
            ColumnType::Decimal { scale, .. } => *scale,
            ColumnType::Decimal96 { scale, .. } => *scale,
            x => panic!("target_scale called on {:?}", x),
        }
    }
}

impl From<&Column> for types::Type {
    fn from(column: &Column) -> Self {
        match column.get_column_type() {
            ColumnType::String => {
                types::Type::primitive_type_builder(&column.get_name(), Type::BYTE_ARRAY)
                    .with_converted_type(ConvertedType::UTF8)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Int => types::Type::primitive_type_builder(&column.get_name(), Type::INT64)
                .with_converted_type(ConvertedType::INT_64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
            ColumnType::Int96 => {
                types::Type::primitive_type_builder(&column.get_name(), Type::INT96)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Decimal { precision, .. } => {
                types::Type::primitive_type_builder(&column.get_name(), Type::INT64)
                    .with_converted_type(ConvertedType::DECIMAL)
                    .with_precision(*precision)
                    .with_scale(column.get_column_type().target_scale())
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Decimal96 { precision, .. } => {
                types::Type::primitive_type_builder(&column.get_name(), Type::INT96)
                    .with_converted_type(ConvertedType::DECIMAL)
                    .with_precision(*precision)
                    .with_scale(column.get_column_type().target_scale())
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Bytes | ColumnType::HyperLogLog(_) => {
                types::Type::primitive_type_builder(&column.get_name(), Type::BYTE_ARRAY)
                    .with_converted_type(ConvertedType::NONE)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Timestamp => {
                types::Type::primitive_type_builder(&column.get_name(), Type::INT64)
                    //TODO MICROS?
                    .with_converted_type(ConvertedType::TIMESTAMP_MICROS)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Boolean => {
                types::Type::primitive_type_builder(&column.get_name(), Type::BOOLEAN)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
            ColumnType::Float => {
                types::Type::primitive_type_builder(&column.get_name(), Type::DOUBLE)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap()
            }
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd, DeepSizeOf)]
pub struct Column {
    name: String,
    column_type: ColumnType,
    column_index: usize,
}

impl Into<Field> for Column {
    fn into(self) -> Field {
        (&self).into()
    }
}

impl<'a> Into<Field> for &'a Column {
    fn into(self) -> Field {
        Field::new(
            self.name.as_str(),
            match self.column_type {
                ColumnType::String => DataType::Utf8,
                ColumnType::Int => DataType::Int64,
                ColumnType::Int96 => DataType::Decimal128(38, 0),
                ColumnType::Timestamp => DataType::Timestamp(Microsecond, None),
                ColumnType::Boolean => DataType::Boolean,
                ColumnType::Decimal { scale, precision } => {
                    DataType::Decimal128(precision as u8, scale as i8)
                }
                ColumnType::Decimal96 { scale, precision } => {
                    DataType::Decimal128(precision as u8, scale as i8)
                }
                ColumnType::Bytes => DataType::Binary,
                ColumnType::HyperLogLog(_) => DataType::Binary,
                ColumnType::Float => DataType::Float64,
            },
            true,
        )
    }
}

impl fmt::Display for Column {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let column_type = match &self.column_type {
            ColumnType::String => "STRING".to_string(),
            ColumnType::Int => "INT".to_string(),
            ColumnType::Int96 => "INT96".to_string(),
            ColumnType::Timestamp => "TIMESTAMP".to_string(),
            ColumnType::Boolean => "BOOLEAN".to_string(),
            ColumnType::Decimal { scale, precision } => {
                format!("DECIMAL({}, {})", precision, scale)
            }
            ColumnType::Decimal96 { scale, precision } => {
                format!("DECIMAL96({}, {})", precision, scale)
            }
            ColumnType::Bytes => "BYTES".to_string(),
            ColumnType::HyperLogLog(HllFlavour::Airlift) => "HYPERLOGLOG".to_string(),
            ColumnType::HyperLogLog(HllFlavour::ZetaSketch) => "HYPERLOGLOGPP".to_string(),
            ColumnType::HyperLogLog(HllFlavour::Postgres) => "HLL_POSTGRES".to_string(),
            ColumnType::HyperLogLog(HllFlavour::Snowflake) => "HLL_SNOWFLAKE".to_string(),
            ColumnType::HyperLogLog(HllFlavour::DataSketches) => "HLL_DATASKETCHES".to_string(),
            ColumnType::Float => "FLOAT".to_string(),
        };
        f.write_fmt(format_args!("{} {}", self.name, column_type))
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum ImportFormat {
    CSV,
    CSVNoHeader,
    CSVOptions {
        delimiter: Option<char>,
        escape: Option<char>,
        quote: Option<char>,
        has_header: bool,
    },
}

data_frame_from! {
#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct Schema {
    name: String
}
}

impl RocksEntity for Schema {}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum IndexType {
    Regular = 1,
    Aggregate = 2,
}

data_frame_from! {
#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct Index {
    name: String,
    table_id: u64,
    columns: Vec<Column>,
    sort_key_size: u64,
    #[serde(default)]
    partition_split_key_size: Option<u64>,
    #[serde(default)]
    multi_index_id: Option<u64>,
    #[serde(default = "Index::index_type_default")]
    index_type: IndexType
}
}

impl RocksEntity for Index {}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum AggregateFunction {
    SUM = 1,
    MAX = 2,
    MIN = 3,
    MERGE = 4,
}

impl FromStr for AggregateFunction {
    type Err = CubeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_ref() {
            "SUM" => Ok(AggregateFunction::SUM),
            "MAX" => Ok(AggregateFunction::MAX),
            "MIN" => Ok(AggregateFunction::MIN),
            "MERGE" => Ok(AggregateFunction::MERGE),
            _ => Err(CubeError::user(format!(
                "Function {} can't be used in aggregate index",
                s
            ))),
        }
    }
}

impl fmt::Display for AggregateFunction {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let res = match self {
            Self::SUM => "SUM",
            Self::MAX => "MAX",
            Self::MIN => "MIN",
            Self::MERGE => "MERGE",
        };

        f.write_fmt(format_args!("{}", res))
    }
}

impl AggregateFunction {
    pub fn allowed_for_type(&self, col_type: &ColumnType) -> bool {
        match self {
            Self::MAX | Self::MIN => match col_type {
                ColumnType::HyperLogLog(_) => false,
                _ => true,
            },
            Self::SUM => match col_type {
                ColumnType::Int
                | ColumnType::Decimal { .. }
                | ColumnType::Decimal96 { .. }
                | ColumnType::Float => true,
                _ => false,
            },
            Self::MERGE => match col_type {
                ColumnType::HyperLogLog(_) => true,
                ColumnType::Bytes => true,
                _ => false,
            },
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash)]
pub struct IndexDef {
    pub name: String,
    pub columns: Vec<String>,
    pub multi_index: Option<String>,
    pub index_type: IndexType,
}

data_frame_from! {
#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, PartialOrd, Hash)]
pub struct Partition {
    index_id: u64,
    parent_partition_id: Option<u64>,
    #[serde(default)]
    multi_partition_id: Option<u64>,
    min_value: Option<Row>,
    max_value: Option<Row>,
    active: bool,
    #[serde(default)]
    warmed_up: bool,
    main_table_row_count: u64,
    /// Not used or updated anymore.
    #[serde(default)]
    last_used: Option<DateTime<Utc>>,
    #[serde(default)]
    suffix: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
    #[serde(default)]
    min: Option<Row>,
    #[serde(default)]
    max: Option<Row>
}
}

impl RocksEntity for Partition {}

data_frame_from! {
#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct Chunk {
    partition_id: u64,
    row_count: u64,
    uploaded: bool,
    active: bool,
    /// Not used or updated anymore.
    #[serde(default)]
    last_used: Option<DateTime<Utc>>,
    #[serde(default)]
    in_memory: bool,
    #[serde(default)]
    created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    oldest_insert_at: Option<DateTime<Utc>>,
    #[serde(default)]
    deactivated_at: Option<DateTime<Utc>>,
    #[serde(default)]
    suffix: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
    #[serde(default)]
    replay_handle_id: Option<u64>,
    min: Option<Row>,
    #[serde(default)]
    max: Option<Row>
}
}

impl RocksEntity for Chunk {}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash)]
pub struct WAL {
    table_id: u64,
    row_count: u64,
    uploaded: bool,
}

impl RocksEntity for WAL {}

meta_store_table_impl!(SchemaMetaStoreTable, Schema, SchemaRocksTable);
meta_store_table_impl!(ChunkMetaStoreTable, Chunk, ChunkRocksTable);
meta_store_table_impl!(IndexMetaStoreTable, Index, IndexRocksTable);
meta_store_table_impl!(PartitionMetaStoreTable, Partition, PartitionRocksTable);
meta_store_table_impl!(TableMetaStoreTable, Table, TableRocksTable);

#[derive(Debug, Serialize, Deserialize)]
pub struct PartitionData {
    pub partition: IdRow<Partition>,
    pub index: IdRow<Index>,
    pub chunks: Vec<IdRow<Chunk>>,
}

#[cuberpc::service(trace_guard = crate::trace::metastore_trace_guard)]
pub trait MetaStore: DIService + Send + Sync {
    async fn wait_for_current_seq_to_sync(&self) -> Result<(), CubeError>;
    fn schemas_table(&self) -> SchemaMetaStoreTable;
    async fn create_schema(
        &self,
        schema_name: String,
        if_not_exists: bool,
    ) -> Result<IdRow<Schema>, CubeError>;
    async fn get_schemas(&self) -> Result<Vec<IdRow<Schema>>, CubeError>;
    async fn get_schema_by_id(&self, schema_id: u64) -> Result<IdRow<Schema>, CubeError>;
    //TODO Option
    async fn get_schema_id(&self, schema_name: String) -> Result<u64, CubeError>;
    //TODO Option
    async fn get_schema(&self, schema_name: String) -> Result<IdRow<Schema>, CubeError>;
    async fn rename_schema(
        &self,
        old_schema_name: String,
        new_schema_name: String,
    ) -> Result<IdRow<Schema>, CubeError>;
    async fn rename_schema_by_id(
        &self,
        schema_id: u64,
        new_schema_name: String,
    ) -> Result<IdRow<Schema>, CubeError>;
    async fn delete_schema(&self, schema_name: String) -> Result<(), CubeError>;
    async fn delete_schema_by_id(&self, schema_id: u64) -> Result<(), CubeError>;

    fn tables_table(&self) -> TableMetaStoreTable;
    async fn create_table(
        &self,
        schema_name: String,
        table_name: String,
        columns: Vec<Column>,
        locations: Option<Vec<String>>,
        import_format: Option<ImportFormat>,
        indexes: Vec<IndexDef>,
        is_ready: bool,
        build_range_end: Option<DateTime<Utc>>,
        seal_at: Option<DateTime<Utc>>,
        select_statement: Option<String>,
        source_coulumns: Option<Vec<Column>>,
        stream_offset: Option<StreamOffset>,
        unique_key_column_names: Option<Vec<String>>,
        aggregates: Option<Vec<(String, String)>>,
        partition_split_threshold: Option<u64>,
        trace_obj: Option<String>,
        drop_if_exists: bool,
        extension: Option<String>,
    ) -> Result<IdRow<Table>, CubeError>;
    async fn table_ready(&self, id: u64, is_ready: bool) -> Result<IdRow<Table>, CubeError>;
    async fn seal_table(&self, id: u64) -> Result<IdRow<Table>, CubeError>;
    async fn get_trace_obj_by_table_id(&self, table_id: u64) -> Result<Option<String>, CubeError>;
    async fn update_location_download_size(
        &self,
        id: u64,
        location: String,
        download_size: u64,
    ) -> Result<IdRow<Table>, CubeError>;
    async fn get_table(
        &self,
        schema_name: String,
        table_name: String,
    ) -> Result<IdRow<Table>, CubeError>;
    async fn get_table_by_id(&self, table_id: u64) -> Result<IdRow<Table>, CubeError>;
    async fn get_tables(&self) -> Result<Vec<IdRow<Table>>, CubeError>;
    async fn get_tables_with_path(
        &self,
        include_non_ready: bool,
    ) -> Result<Arc<Vec<TablePath>>, CubeError>;
    async fn not_ready_tables(
        &self,
        created_seconds_ago: i64,
    ) -> Result<Vec<IdRow<Table>>, CubeError>;
    async fn drop_table(&self, table_id: u64) -> Result<IdRow<Table>, CubeError>;

    fn partition_table(&self) -> PartitionMetaStoreTable;
    async fn create_partition(&self, partition: Partition) -> Result<IdRow<Partition>, CubeError>;
    async fn create_partitions(
        &self,
        partitions: Vec<Partition>,
    ) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn get_partition(&self, partition_id: u64) -> Result<IdRow<Partition>, CubeError>;
    async fn get_partition_out_of_queue(
        &self,
        partition_id: u64,
    ) -> Result<IdRow<Partition>, CubeError>;
    async fn get_partition_for_compaction(
        &self,
        partition_id: u64,
    ) -> Result<
        (
            IdRow<Partition>,
            IdRow<Index>,
            IdRow<Table>,
            Option<IdRow<MultiPartition>>,
        ),
        CubeError,
    >;
    async fn get_partition_chunk_sizes(&self, partition_id: u64) -> Result<u64, CubeError>;
    /// Swaps chunks inside the same partition.
    /// The operation will not be commited if partition_id is inside a multi-partition that started
    /// a multi-split. Returns true iff the operation is committed.
    async fn swap_compacted_chunks(
        &self,
        partition_id: u64,
        old_chunk_ids: Vec<u64>,
        new_chunk: u64,
        new_chunk_file_size: u64,
    ) -> Result<bool, CubeError>;
    async fn swap_active_partitions(
        &self,
        current_active: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
        new_active: Vec<(IdRow<Partition>, u64)>,
        new_active_min_max: Vec<(u64, (Option<Row>, Option<Row>), (Option<Row>, Option<Row>))>,
    ) -> Result<(), CubeError>;
    async fn delete_partition(&self, partition_id: u64) -> Result<IdRow<Partition>, CubeError>;
    async fn mark_partition_warmed_up(&self, partition_id: u64) -> Result<(), CubeError>;
    async fn delete_middle_man_partition(
        &self,
        partition_id: u64,
    ) -> Result<IdRow<Partition>, CubeError>;
    async fn can_delete_partition(&self, partition_id: u64) -> Result<bool, CubeError>;
    async fn can_delete_middle_man_partition(&self, partition_id: u64) -> Result<bool, CubeError>;
    async fn all_inactive_partitions_to_repartition(
        &self,
    ) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn all_inactive_middle_man_partitions(&self) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn all_just_created_partitions(&self) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn get_partitions_with_chunks_created_seconds_ago(
        &self,
        seconds_ago: i64,
    ) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn get_partitions_for_in_memory_compaction(
        &self,
        node: String,
    ) -> Result<
        Vec<(
            IdRow<Partition>,
            IdRow<Index>,
            IdRow<Table>,
            Vec<IdRow<Chunk>>,
        )>,
        CubeError,
    >;
    async fn get_all_node_in_memory_chunks(
        &self,
        node: String,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn get_chunks_without_partition_created_seconds_ago(
        &self,
        seconds_ago: i64,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError>;

    fn index_table(&self) -> IndexMetaStoreTable;
    async fn create_index(
        &self,
        schema_name: String,
        table_name: String,
        index_def: IndexDef,
    ) -> Result<IdRow<Index>, CubeError>;
    async fn get_default_index(&self, table_id: u64) -> Result<IdRow<Index>, CubeError>;
    async fn get_table_indexes(&self, table_id: u64) -> Result<Vec<IdRow<Index>>, CubeError>;
    async fn get_table_indexes_out_of_queue(
        &self,
        table_id: u64,
    ) -> Result<Vec<IdRow<Index>>, CubeError>;
    async fn get_active_partitions_by_index_id(
        &self,
        index_id: u64,
    ) -> Result<Vec<IdRow<Partition>>, CubeError>;
    /// Active partitions for each index id, positionally aligned with `index_ids`
    /// (result[i] corresponds to index_ids[i]). Returns a Vec rather than a map because the
    /// metastore RPC serializes with flexbuffers, which rejects non-string map keys.
    async fn get_active_partitions_for_indexes(
        &self,
        index_ids: Vec<u64>,
    ) -> Result<Vec<Vec<IdRow<Partition>>>, CubeError>;
    async fn get_index(&self, index_id: u64) -> Result<IdRow<Index>, CubeError>;

    async fn get_index_with_active_partitions_out_of_queue(
        &self,
        index_id: u64,
    ) -> Result<(IdRow<Index>, Vec<IdRow<Partition>>), CubeError>;

    async fn create_partitioned_index(
        &self,
        schema: String,
        name: String,
        columns: Vec<Column>,
        if_not_exists: bool,
    ) -> Result<IdRow<MultiIndex>, CubeError>;
    async fn drop_partitioned_index(&self, schema: String, name: String) -> Result<(), CubeError>;
    async fn get_multi_partition(&self, id: u64) -> Result<IdRow<MultiPartition>, CubeError>;
    async fn get_child_multi_partitions(
        &self,
        id: u64,
    ) -> Result<Vec<IdRow<MultiPartition>>, CubeError>;
    /// Retrieve a partial subtrees that contain common parents for all [multi_part_ids]. We
    /// guarantee that all nodes on the paths to common parents are in the results. No attempt is
    /// made to retrieve extra children, however.
    async fn get_multi_partition_subtree(
        &self,
        multi_part_ids: Vec<u64>,
    ) -> Result<HashMap<u64, MultiPartition>, CubeError>;
    async fn create_multi_partition(
        &self,
        p: MultiPartition,
    ) -> Result<IdRow<MultiPartition>, CubeError>;
    async fn prepare_multi_partition_for_split(
        &self,
        multi_partition_id: u64,
    ) -> Result<(IdRow<MultiIndex>, IdRow<MultiPartition>, Vec<PartitionData>), CubeError>;
    async fn commit_multi_partition_split(
        &self,
        multi_partition_id: u64,
        new_multi_partitions: Vec<u64>,
        new_multi_partition_rows: Vec<u64>,
        old_partitions: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
        new_partitions: Vec<(IdRow<Partition>, u64)>,
        new_partition_rows: Vec<u64>,
        initial_split: bool,
    ) -> Result<(), CubeError>;
    async fn find_unsplit_partitions(&self, multi_partition_id: u64)
        -> Result<Vec<u64>, CubeError>;
    async fn prepare_multi_split_finish(
        &self,
        multi_partition_id: u64,
        partition_id: u64,
    ) -> Result<(PartitionData, Vec<IdRow<MultiPartition>>), CubeError>;

    async fn get_active_partitions_and_chunks_by_index_id_for_select(
        &self,
        index_id: Vec<u64>,
    ) -> Result<Vec<Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>>, CubeError>;

    async fn get_warmup_partitions(
        &self,
    ) -> Result<Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>, CubeError>;

    async fn get_all_filenames(&self) -> Result<Vec<String>, CubeError>;

    fn chunks_table(&self) -> ChunkMetaStoreTable;
    async fn create_chunk(
        &self,
        partition_id: u64,
        row_count: usize,
        min: Option<Row>,
        max: Option<Row>,
        in_memory: bool,
    ) -> Result<IdRow<Chunk>, CubeError>;
    async fn insert_chunks(&self, chunks: Vec<Chunk>) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn get_chunk(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError>;
    async fn get_chunks_out_of_queue(&self, ids: Vec<u64>) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn get_partitions_out_of_queue(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<IdRow<Partition>>, CubeError>;
    async fn get_chunks_by_partition(
        &self,
        partition_id: u64,
        include_inactive: bool,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn get_used_disk_space_out_of_queue(
        &self,
        node: Option<String>,
    ) -> Result<u64, CubeError>;
    async fn get_all_partitions_and_chunks_out_of_queue(
        &self,
    ) -> Result<(Vec<IdRow<Partition>>, Vec<IdRow<Chunk>>), CubeError>;
    async fn get_chunks_by_partition_out_of_queue(
        &self,
        partition_id: u64,
        include_inactive: bool,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn chunk_uploaded(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError>;
    async fn chunk_update_last_inserted(
        &self,
        chunk_ids: Vec<u64>,
        last_inserted_at: Option<DateTime<Utc>>,
    ) -> Result<(), CubeError>;
    async fn deactivate_chunk(&self, chunk_id: u64) -> Result<(), CubeError>;
    async fn deactivate_chunks(&self, chunk_ids: Vec<u64>) -> Result<(), CubeError>;
    async fn swap_chunks(
        &self,
        deactivate_ids: Vec<u64>,
        uploaded_ids_and_sizes: Vec<(u64, Option<u64>)>,
        new_replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError>;
    async fn swap_chunks_without_check(
        &self,
        deactivate_ids: Vec<u64>,
        uploaded_ids_and_sizes: Vec<(u64, Option<u64>)>,
        new_replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError>;
    async fn deactivate_chunks_without_check(
        &self,
        deactivate_ids: Vec<u64>,
    ) -> Result<(), CubeError>;
    async fn activate_chunks(
        &self,
        table_id: u64,
        uploaded_chunk_ids: Vec<(u64, Option<u64>)>,
        replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError>;
    async fn delete_chunk(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError>;
    async fn delete_chunks_without_checks(&self, chunk_ids: Vec<u64>) -> Result<(), CubeError>;
    async fn all_inactive_chunks(&self) -> Result<Vec<IdRow<Chunk>>, CubeError>;
    async fn all_inactive_not_uploaded_chunks(&self) -> Result<Vec<IdRow<Chunk>>, CubeError>;

    async fn create_wal(&self, table_id: u64, row_count: usize) -> Result<IdRow<WAL>, CubeError>;
    async fn get_wal(&self, wal_id: u64) -> Result<IdRow<WAL>, CubeError>;
    async fn delete_wal(&self, wal_id: u64) -> Result<(), CubeError>;
    async fn wal_uploaded(&self, wal_id: u64) -> Result<IdRow<WAL>, CubeError>;
    async fn get_wals_for_table(&self, table_id: u64) -> Result<Vec<IdRow<WAL>>, CubeError>;

    async fn all_jobs(&self) -> Result<Vec<IdRow<Job>>, CubeError>;
    async fn in_flight_import_jobs_by_node(&self) -> Result<HashMap<String, u64>, CubeError>;
    async fn add_job(&self, job: Job) -> Result<Option<IdRow<Job>>, CubeError>;
    async fn get_job(&self, job_id: u64) -> Result<IdRow<Job>, CubeError>;
    async fn get_job_by_ref(
        &self,
        row_reference: RowKey,
        job_type: JobType,
    ) -> Result<Option<IdRow<Job>>, CubeError>;
    /// Whether a job of any of `job_types` on `row_reference` is scheduled or running.
    async fn has_active_jobs_by_ref(
        &self,
        row_reference: RowKey,
        job_types: Vec<JobType>,
    ) -> Result<bool, CubeError>;
    async fn get_orphaned_jobs(
        &self,
        orphaned_timeout: Duration,
    ) -> Result<Vec<IdRow<Job>>, CubeError>;
    async fn get_jobs_on_non_exists_nodes(&self) -> Result<Vec<IdRow<Job>>, CubeError>;
    async fn delete_job(&self, job_id: u64) -> Result<IdRow<Job>, CubeError>;
    async fn delete_unknown_jobs(&self) -> Result<u64, CubeError>;
    async fn start_processing_job(
        &self,
        server_name: String,
        pool: JobRunnerPool,
    ) -> Result<Option<IdRow<Job>>, CubeError>;
    async fn update_status(&self, job_id: u64, status: JobStatus) -> Result<IdRow<Job>, CubeError>;
    async fn update_heart_beat(&self, job_id: u64) -> Result<IdRow<Job>, CubeError>;
    async fn delete_all_jobs(&self) -> Result<Vec<IdRow<Job>>, CubeError>;

    async fn create_or_update_source(
        &self,
        name: String,
        credentials: SourceCredentials,
    ) -> Result<IdRow<Source>, CubeError>;
    async fn get_source(&self, id: u64) -> Result<IdRow<Source>, CubeError>;
    async fn get_source_by_name(&self, name: String) -> Result<IdRow<Source>, CubeError>;
    async fn find_source_by_name(&self, name: String) -> Result<Option<IdRow<Source>>, CubeError>;
    async fn all_sources(&self) -> Result<Vec<IdRow<Source>>, CubeError>;
    async fn delete_source(&self, id: u64) -> Result<IdRow<Source>, CubeError>;

    /// Fails if an earlier change of the built-in Iceberg catalog may be lost. This node still shows
    /// it, so a statement could find that there is nothing left to do.
    async fn check_iceberg_changes_are_saved(&self) -> Result<(), CubeError>;

    // The built-in Iceberg catalog. `catalog` is the name of its source.
    async fn iceberg_namespaces(
        &self,
        catalog: String,
    ) -> Result<Vec<IdRow<IcebergNamespace>>, CubeError>;
    async fn iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError>;
    async fn create_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
        properties: BTreeMap<String, String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError>;
    async fn update_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
        properties: BTreeMap<String, String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError>;
    async fn drop_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError>;
    async fn iceberg_tables(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<Vec<IdRow<IcebergTable>>>, CubeError>;
    async fn iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;
    /// Finds the tables and views among `names` that exist. Each has the levels of its namespace first.
    async fn find_iceberg_tables(
        &self,
        catalog: String,
        names: Vec<(Vec<String>, String)>,
    ) -> Result<Vec<(Vec<String>, String)>, CubeError>;
    async fn create_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;
    async fn create_iceberg_view(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;
    /// Replaces the metadata of a table or view if it still is `base_location`.
    async fn commit_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        base_location: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;
    async fn rename_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        new_namespace: Vec<String>,
        new_name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;
    async fn drop_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;

    // Kept results of stages of Iceberg queries.
    async fn iceberg_stages(&self) -> Result<Vec<IdRow<IcebergStage>>, CubeError>;
    /// Finds the stages among `keys` that are kept.
    async fn find_iceberg_stages(
        &self,
        keys: Vec<String>,
    ) -> Result<Vec<IdRow<IcebergStage>>, CubeError>;
    /// Finds the stages that have results of single splits of files for these steps.
    async fn find_iceberg_stage_parts(
        &self,
        steps: Vec<String>,
    ) -> Result<Vec<IdRow<IcebergStage>>, CubeError>;
    /// Keeps a stage instead of the one with the same key, and those whose parts it has too.
    async fn put_iceberg_stage(&self, stage: IcebergStage) -> Result<(), CubeError>;
    async fn use_iceberg_stages(
        &self,
        ids: Vec<u64>,
        used_at: DateTime<Utc>,
    ) -> Result<(), CubeError>;
    async fn delete_iceberg_stages(&self, ids: Vec<u64>) -> Result<(), CubeError>;

    async fn create_replay_handle(
        &self,
        table_id: u64,
        location_index: usize,
        seq_pointer: SeqPointer,
    ) -> Result<IdRow<ReplayHandle>, CubeError>;
    async fn create_replay_handle_from_seq_pointers(
        &self,
        table_id: u64,
        seq_pointer: Option<Vec<Option<SeqPointer>>>,
    ) -> Result<IdRow<ReplayHandle>, CubeError>;
    async fn get_replay_handles_by_table(
        &self,
        table_id: u64,
    ) -> Result<Vec<IdRow<ReplayHandle>>, CubeError>;
    async fn get_replay_handles_by_ids(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<IdRow<ReplayHandle>>, CubeError>;
    async fn all_replay_handles(&self) -> Result<Vec<IdRow<ReplayHandle>>, CubeError>;
    /// Returns `(handle, has_active_chunks)` tuple for all replay handles.
    async fn all_replay_handles_to_merge(
        &self,
    ) -> Result<Vec<(IdRow<ReplayHandle>, bool)>, CubeError>;
    async fn update_replay_handle_failed_if_exists(
        &self,
        id: u64,
        failed: bool,
    ) -> Result<(), CubeError>;
    async fn replace_replay_handles(
        &self,
        old_ids: Vec<u64>,
        new_seq_pointer: Option<Vec<Option<SeqPointer>>>,
    ) -> Result<Option<IdRow<ReplayHandle>>, CubeError>;

    async fn get_tables_with_indexes(
        &self,
        table_name: Vec<(String, String)>,
    ) -> Result<Vec<(IdRow<Schema>, IdRow<Table>, Vec<IdRow<Index>>)>, CubeError>;

    async fn debug_dump(&self, out_path: String) -> Result<(), CubeError>;
    // Force compaction for the whole RocksDB
    async fn compaction(&self) -> Result<(), CubeError>;
    // Wipe the whole metastore keyspace with a low-level RocksDB range delete.
    async fn truncate(&self) -> Result<(), CubeError>;
    async fn healthcheck(&self) -> Result<(), CubeError>;
    async fn rocksdb_properties(&self) -> Result<Vec<RocksPropertyRow>, CubeError>;

    async fn get_snapshots_list(&self) -> Result<Vec<SnapshotInfo>, CubeError>;
    async fn set_current_snapshot(&self, snapshot_id: u128) -> Result<(), CubeError>;
}

crate::di_service!(RocksMetaStore, [MetaStore]);
crate::di_service!(MetaStoreRpcClient, [MetaStore]);
crate::di_service!(TracedMetaStore, [MetaStore]);

#[derive(Clone, Debug)]
pub enum MetaStoreEvent {
    Insert(TableId, u64),
    Update(TableId, u64),
    Delete(TableId, u64),

    UpdateChunk(IdRow<Chunk>, IdRow<Chunk>),
    UpdateIndex(IdRow<Index>, IdRow<Index>),
    UpdateJob(IdRow<Job>, IdRow<Job>),
    UpdatePartition(IdRow<Partition>, IdRow<Partition>),
    UpdateSchema(IdRow<Schema>, IdRow<Schema>),
    UpdateTable(IdRow<Table>, IdRow<Table>),
    UpdateWAL(IdRow<WAL>, IdRow<WAL>),
    UpdateSource(IdRow<Source>, IdRow<Source>),
    UpdateReplayHandle(IdRow<ReplayHandle>, IdRow<ReplayHandle>),
    UpdateTraceObject(IdRow<TraceObject>, IdRow<TraceObject>),

    DeleteChunk(IdRow<Chunk>),
    DeleteIndex(IdRow<Index>),
    DeleteJob(IdRow<Job>),
    DeletePartition(IdRow<Partition>),
    DeleteSchema(IdRow<Schema>),
    DeleteTable(IdRow<Table>),
    DeleteWAL(IdRow<WAL>),
    DeleteSource(IdRow<Source>),
    DeleteReplayHandle(IdRow<ReplayHandle>),
    DeleteTraceObject(IdRow<TraceObject>),

    UpdateMultiIndex(IdRow<MultiIndex>, IdRow<MultiIndex>),
    DeleteMultiIndex(IdRow<MultiIndex>),

    UpdateMultiPartition(IdRow<MultiPartition>, IdRow<MultiPartition>),
    DeleteMultiPartition(IdRow<MultiPartition>),

    UpdateIcebergNamespace(IdRow<IcebergNamespace>, IdRow<IcebergNamespace>),
    DeleteIcebergNamespace(IdRow<IcebergNamespace>),

    UpdateIcebergTable(IdRow<IcebergTable>, IdRow<IcebergTable>),
    DeleteIcebergTable(IdRow<IcebergTable>),

    UpdateIcebergStage(IdRow<IcebergStage>, IdRow<IcebergStage>),
    DeleteIcebergStage(IdRow<IcebergStage>),

    // TODO: Split to CacheStoreEvent
    UpdateCacheItem(IdRow<CacheItem>, IdRow<CacheItem>),
    DeleteCacheItem(IdRow<CacheItem>),

    UpdateQueueItem(IdRow<QueueItem>, IdRow<QueueItem>),
    DeleteQueueItem(IdRow<QueueItem>),
    AckQueueItem(QueueResultAckEvent),

    UpdateQueueResult(IdRow<QueueResult>, IdRow<QueueResult>),
    DeleteQueueResult(IdRow<QueueResult>),

    UpdateQueueItemPayload(IdRow<QueueItemPayload>, IdRow<QueueItemPayload>),
    DeleteQueueItemPayload(IdRow<QueueItemPayload>),

    CompactionResult { table_id: u64 },
}

fn meta_store_merge(
    _new_key: &[u8],
    existing_val: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    let mut result: Vec<u8> = Vec::with_capacity(8);
    let mut counter = existing_val
        .map(|v| Cursor::new(v).read_u64::<BigEndian>().unwrap())
        .unwrap_or(0);

    for op in operands {
        counter += Cursor::new(op).read_u64::<BigEndian>().unwrap()
    }

    result.write_u64::<BigEndian>(counter).unwrap();
    Some(result)
}

struct RocksMetaStoreDetails {}

impl RocksStoreDetails for RocksMetaStoreDetails {
    fn open_db(&self, path: &Path, config: &Arc<dyn ConfigObj>) -> Result<DB, CubeError> {
        let rocksdb_config = config.metastore_rocksdb_config();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_prefix_extractor(cuberockstore::rocksdb::SliceTransform::create_fixed_prefix(
            13,
        ));
        opts.set_merge_operator_associative("meta_store merge", meta_store_merge);
        // TODO(ovr): Decrease after additional fix for get_updates_since
        opts.set_wal_ttl_seconds(
            config.meta_store_snapshot_interval() + config.meta_store_log_upload_interval(),
        );

        let block_opts = {
            let mut block_opts = BlockBasedOptions::default();
            // https://github.com/facebook/rocksdb/blob/v7.9.2/include/rocksdb/table.h#L524
            block_opts.set_format_version(5);
            block_opts.set_checksum_type(rocksdb_config.checksum_type.as_rocksdb_enum());

            let cache = Cache::new_lru_cache(rocksdb_config.cache_capacity)?;
            block_opts.set_block_cache(&cache);

            block_opts
        };

        opts.set_max_background_jobs(rocksdb_config.max_background_jobs as i32);
        opts.set_max_subcompactions(rocksdb_config.max_subcompactions);
        opts.set_block_based_table_factory(&block_opts);
        opts.set_compression_type(rocksdb_config.compression_type);
        opts.set_bottommost_compression_type(rocksdb_config.bottommost_compression_type);
        opts.increase_parallelism(rocksdb_config.parallelism as i32);

        DB::open(&opts, path)
            .map_err(|err| CubeError::internal(format!("DB::open error for metastore: {}", err)))
    }

    fn open_readonly_db(&self, path: &Path, config: &Arc<dyn ConfigObj>) -> Result<DB, CubeError> {
        let rocksdb_config = config.metastore_rocksdb_config();
        let mut opts = Options::default();
        opts.set_prefix_extractor(cuberockstore::rocksdb::SliceTransform::create_fixed_prefix(
            13,
        ));

        let block_opts = {
            let mut block_opts = BlockBasedOptions::default();
            // https://github.com/facebook/rocksdb/blob/v7.9.2/include/rocksdb/table.h#L524
            block_opts.set_format_version(5);
            block_opts.set_checksum_type(rocksdb_config.checksum_type.as_rocksdb_enum());

            let cache = Cache::new_lru_cache(rocksdb_config.cache_capacity)?;
            block_opts.set_block_cache(&cache);

            block_opts
        };

        opts.set_block_based_table_factory(&block_opts);
        opts.set_compression_type(rocksdb_config.compression_type);
        opts.set_bottommost_compression_type(rocksdb_config.bottommost_compression_type);

        DB::open_for_read_only(&opts, path, false).map_err(|err| {
            CubeError::internal(format!(
                "DB::open_for_read_only error for metastore: {}",
                err
            ))
        })
    }

    fn migrate(&self, table_ref: DbTableRef) -> Result<(), CubeError> {
        SchemaRocksTable::new(table_ref.clone()).migrate()?;
        TableRocksTable::new(table_ref.clone()).migrate()?;
        IndexRocksTable::new(table_ref.clone()).migrate()?;
        PartitionRocksTable::new(table_ref.clone()).migrate()?;
        ChunkRocksTable::new(table_ref.clone()).migrate()?;
        WALRocksTable::new(table_ref.clone()).migrate()?;
        JobRocksTable::new(table_ref.clone()).migrate()?;
        SourceRocksTable::new(table_ref.clone()).migrate()?;
        MultiIndexRocksTable::new(table_ref.clone()).migrate()?;
        MultiPartitionRocksTable::new(table_ref.clone()).migrate()?;
        IcebergNamespaceRocksTable::new(table_ref.clone()).migrate()?;
        IcebergTableRocksTable::new(table_ref.clone()).migrate()?;
        IcebergStageRocksTable::new(table_ref.clone()).migrate()?;

        Ok(())
    }

    fn get_name(&self) -> &'static str {
        &"metastore"
    }

    fn log_enabled(&self) -> bool {
        true
    }
}

const OVERTAKEN: &str = "Another main node of Cube Store has taken over";

/// Shorter than what the Iceberg module waits when it drops the table of a failed statement.
const ICEBERG_CATALOG_UPLOAD_TIMEOUT: Duration = Duration::from_secs(20);

fn find_iceberg_namespace(
    db: &DbTableRef<'_>,
    catalog: String,
    namespace: Vec<String>,
) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError> {
    let row = IcebergNamespaceRocksTable::new(db.clone()).get_single_opt_row_by_index(
        &IcebergNamespaceIndexKey::Name(catalog, namespace),
        &IcebergNamespaceRocksIndex::Name,
    )?;
    Ok(row.ok_or(IcebergCatalogError::NamespaceNotFound))
}

fn find_iceberg_stage(
    stages: &IcebergStageRocksTable<'_>,
    key: String,
) -> Result<Option<IdRow<IcebergStage>>, CubeError> {
    let key = IcebergStageIndexKey::Key(key);
    stages.get_single_opt_row_by_index(&key, &IcebergStageRocksIndex::Key)
}

fn find_iceberg_stage_parts(
    stages: &IcebergStageRocksTable<'_>,
    steps: String,
) -> Result<Vec<IdRow<IcebergStage>>, CubeError> {
    let steps = IcebergStageIndexKey::Steps(steps);
    stages.get_rows_by_index(&steps, &IcebergStageRocksIndex::Steps)
}

fn find_iceberg_table_in(
    tables: &IcebergTableRocksTable<'_>,
    namespace_id: u64,
    name: &str,
) -> Result<Option<IdRow<IcebergTable>>, CubeError> {
    tables.get_single_opt_row_by_index(
        &IcebergTableIndexKey::Name(namespace_id, name.to_string()),
        &IcebergTableRocksIndex::Name,
    )
}

fn find_iceberg_table(
    db: &DbTableRef<'_>,
    catalog: String,
    namespace: Vec<String>,
    name: String,
) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
    let namespace = match find_iceberg_namespace(db, catalog, namespace)? {
        Ok(row) => row,
        Err(e) => return Ok(Err(e)),
    };
    let tables = IcebergTableRocksTable::new(db.clone());
    let row = find_iceberg_table_in(&tables, namespace.get_id(), &name)?;
    Ok(row.ok_or(IcebergCatalogError::TableNotFound))
}

/// Adds the table or view that `new_row` returns for the id of its namespace.
fn create_iceberg_relation<'a>(
    db: DbTableRef<'a>,
    batch: &mut BatchPipe<'a, RocksMetaStore>,
    catalog: String,
    namespace: Vec<String>,
    new_row: impl FnOnce(u64) -> IcebergTable,
) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
    let namespace = match find_iceberg_namespace(&db, catalog, namespace)? {
        Ok(row) => row,
        Err(e) => return Ok(Err(e)),
    };
    let new = new_row(namespace.get_id());
    let tables = IcebergTableRocksTable::new(db);
    if let Some(row) = find_iceberg_table_in(&tables, namespace.get_id(), new.name())? {
        // The same request again, after its reply got lost.
        if *row.get_row() == new {
            return Ok(Ok(row));
        }
        return Ok(Err(IcebergCatalogError::TableExists));
    }
    tables.insert(new, batch).map(Ok)
}

pub struct CachedTables {
    tables: Mutex<Option<Arc<Vec<TablePath>>>>,
}

impl CachedTables {
    pub fn new() -> Self {
        Self {
            tables: Mutex::new(None),
        }
    }

    pub fn reset(&self) {
        *self.tables.lock().unwrap() = None;
    }

    pub fn get(&self) -> Option<Arc<Vec<TablePath>>> {
        self.tables.lock().unwrap().clone()
    }

    pub fn set(&self, tables: Arc<Vec<TablePath>>) {
        *self.tables.lock().unwrap() = Some(tables);
    }

    /// Surgically update a single entry in the cache by table ID.
    /// The closure receives a mutable reference to the entry for in-place mutation.
    /// If the entry is not found or the cache is not populated, resets the cache.
    #[inline(always)]
    pub fn update_table_by_id_or_reset<F>(&self, table_id: u64, f: F)
    where
        F: FnOnce(&mut TablePath),
    {
        let mut guard = self.tables.lock().unwrap();
        let Some(cached) = guard.as_mut() else {
            return;
        };

        // Check existence on the immutable Arc first to avoid a wasted
        // deep-clone from make_mut when the entry is absent.
        let Some(idx) = cached.iter().position(|tp| tp.table.get_id() == table_id) else {
            log::warn!(
                "Table with id: {} not found in cache, completely resetting cache",
                table_id
            );

            *guard = None;
            return;
        };

        let tables = Arc::make_mut(cached);
        f(&mut tables[idx]);

        // Remove entry if it's no longer ready (cache only stores ready tables)
        if !tables[idx].table.get_row().is_ready() {
            tables.swap_remove(idx);
        }
    }

    pub fn upsert_table_by_id(&self, table_id: u64, entry: TablePath) {
        let mut guard = self.tables.lock().unwrap();
        let Some(cached) = guard.as_mut() else {
            return;
        };

        let tables = Arc::make_mut(cached);
        if let Some(idx) = tables.iter().position(|tp| tp.table.get_id() == table_id) {
            tables.remove(idx);
        }

        // Paranoid check
        if entry.table.get_row().is_ready() {
            tables.push(entry);
        } else {
            debug_assert!(
                false,
                "upsert_table_by_id called with non-ready table (id: {})",
                table_id
            );
        }
    }

    pub fn remove_by_table_id_or_reset(&self, table_id: u64) {
        let mut guard = self.tables.lock().unwrap();
        let Some(cached) = guard.as_mut() else {
            return;
        };

        let tables = Arc::make_mut(cached);
        let Some(idx) = tables.iter().position(|tp| tp.table.get_id() == table_id) else {
            *guard = None;
            return;
        };

        tables.remove(idx);
    }
}

// Long enough for the first scan of a large chunk table, yet bounds waiters of a stuck one.
const IN_MEMORY_COMPACTION_FIRST_SCAN_WAIT: Duration = Duration::from_secs(600);

#[derive(Clone)]
pub struct RocksMetaStore {
    store: Arc<RocksStore>,
    /// Of the last change of the built-in Iceberg catalog.
    iceberg_change_seq: Arc<AtomicU64>,
    /// Changes up to here are known to be there for the next main node.
    saved_seq: Arc<AtomicU64>,
    cached_tables: Arc<CachedTables>,
    disk_space_cache: Arc<RwLock<Option<(HashMap<String, u64>, SystemTime)>>>,
    disk_space_compute_lock: Arc<tokio::sync::Mutex<()>>,
    in_memory_compaction_cache: Arc<RwLock<Option<(HashMap<String, Vec<u64>>, SystemTime)>>>,
    in_memory_compaction_compute_lock: Arc<tokio::sync::Mutex<()>>,
    job_tables: Arc<Mutex<HashMap<u64, JobTable>>>,
    upload_loop: Arc<WorkerLoop>,
}

impl RocksMetaStore {
    pub fn new(
        path: &Path,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
    ) -> Result<Arc<Self>, CubeError> {
        Ok(Self::new_from_store(RocksStore::with_listener(
            path,
            vec![],
            metastore_fs,
            config,
            Arc::new(RocksMetaStoreDetails {}),
        )?))
    }

    fn new_from_store(store: Arc<RocksStore>) -> Arc<Self> {
        Arc::new(Self {
            iceberg_change_seq: Arc::new(AtomicU64::new(0)),
            saved_seq: Arc::new(AtomicU64::new(0)),
            store,
            cached_tables: Arc::new(CachedTables::new()),
            disk_space_cache: Arc::new(RwLock::new(None)),
            disk_space_compute_lock: Arc::new(tokio::sync::Mutex::new(())),
            in_memory_compaction_cache: Arc::new(RwLock::new(None)),
            in_memory_compaction_compute_lock: Arc::new(tokio::sync::Mutex::new(())),
            job_tables: Arc::new(Mutex::new(HashMap::new())),
            upload_loop: Arc::new(WorkerLoop::new("Metastore upload")),
        })
    }

    pub fn reset_cached_tables(&self) {
        self.cached_tables.reset();
    }

    async fn disk_space_cached(&self) -> Result<Option<HashMap<String, u64>>, CubeError> {
        Ok(
            if let Some((sizes, time)) = self.disk_space_cache.read().await.as_ref() {
                let cache_duration =
                    Duration::from_secs(self.store.config.disk_space_cache_duration_secs());
                if time.elapsed()? < cache_duration {
                    Some(sizes.clone())
                } else {
                    None
                }
            } else {
                None
            },
        )
    }

    async fn in_memory_compaction_cached(
        &self,
        allow_stale: bool,
    ) -> Result<Option<HashMap<String, Vec<u64>>>, CubeError> {
        Ok(
            if let Some((by_node, time)) = self.in_memory_compaction_cache.read().await.as_ref() {
                // Kept short (one scheduling period) so freshly written in-memory chunks
                // are still discovered promptly and not left to pile up on workers.
                let cache_duration = Duration::from_secs(
                    self.store
                        .config
                        .compaction_in_memory_chunks_schedule_period_secs(),
                );
                let age = time.elapsed()?;
                if allow_stale || age < cache_duration {
                    app_metrics::IN_MEMORY_COMPACTION_DISCOVERY_AGE_MS
                        .report(age.as_millis() as i64);
                    Some(by_node.clone())
                } else {
                    None
                }
            } else {
                None
            },
        )
    }

    // Discovery of which partitions hold active in-memory chunks is a full chunks-table scan run
    // by every node's in-memory compaction job. Memoize it (short TTL + single-flight) so a burst
    // of concurrent jobs shares one scan instead of each scanning the whole table. Only per-node
    // partition ids are cached (no chunk data) — chunks are re-read fresh by the caller.
    async fn in_memory_compaction_partition_ids(
        &self,
        node: String,
    ) -> Result<Vec<u64>, CubeError> {
        // In-memory chunks are only produced by streaming ingestion, i.e. tables with
        // in_memory_ingest() (a seq column). With no such table there is nothing to discover, so
        // skip the full chunks-table scan entirely. The check reads the in-RAM table cache (kept
        // fresh on table changes), so it costs nothing in the common no-streaming case.
        let tables = self.get_tables_with_path(false).await?;
        if !tables.iter().any(|t| t.table.get_row().in_memory_ingest()) {
            app_metrics::IN_MEMORY_COMPACTION_PENDING_PARTITIONS.report(0);
            app_metrics::IN_MEMORY_COMPACTION_DISCOVERY_AGE_MS.report(0);
            return Ok(Vec::new());
        }

        if let Some(by_node) = self.in_memory_compaction_cached(false).await? {
            return Ok(by_node.get(&node).cloned().unwrap_or_default());
        }
        // A scan can outlast both the cache TTL and any lock deadline. While one is in flight,
        // serve the previous result: it only names candidate partitions, the caller re-reads
        // their chunks.
        let _compute_guard = match self.in_memory_compaction_compute_lock.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                if let Some(by_node) = self.in_memory_compaction_cached(true).await? {
                    return Ok(by_node.get(&node).cloned().unwrap_or_default());
                }
                acquire_lock_duration(
                    "in-memory compaction discovery",
                    self.in_memory_compaction_compute_lock.lock(),
                    IN_MEMORY_COMPACTION_FIRST_SCAN_WAIT,
                )
                .await?
            }
        };
        if let Some(by_node) = self.in_memory_compaction_cached(false).await? {
            return Ok(by_node.get(&node).cloned().unwrap_or_default());
        }

        let config = self.store.config.clone();
        let scan_started = Instant::now();
        let by_node = self
            .read_operation_out_of_queue("in_memory_compaction_partition_ids", move |db_ref| {
                let chunks_table = ChunkRocksTable::new(db_ref.clone());
                let mut partition_ids = HashSet::new();
                for c in chunks_table.scan_all_rows()? {
                    let c = c?;
                    if c.get_row().active() && c.get_row().in_memory() {
                        partition_ids.insert(c.get_row().get_partition_id());
                    }
                }

                let partitions_table = PartitionRocksTable::new(db_ref.clone());
                let mut by_node: HashMap<String, Vec<u64>> = HashMap::new();
                for id in partition_ids {
                    if let Some(partition) = partitions_table.get_row(id)? {
                        if partition.get_row().is_active()
                            && partition.get_row().multi_partition_id.is_none()
                        {
                            by_node
                                .entry(node_name_by_partition(config.as_ref(), &partition))
                                .or_default()
                                .push(id);
                        }
                    }
                }
                Ok(by_node)
            })
            .await?;

        app_metrics::IN_MEMORY_COMPACTION_DISCOVERY_MS
            .report(scan_started.elapsed().as_millis() as i64);
        app_metrics::IN_MEMORY_COMPACTION_PENDING_PARTITIONS
            .report(by_node.values().map(|ids| ids.len() as i64).sum());
        app_metrics::IN_MEMORY_COMPACTION_DISCOVERY_AGE_MS.report(0);
        *self.in_memory_compaction_cache.write().await = Some((by_node.clone(), SystemTime::now()));
        Ok(by_node.get(&node).cloned().unwrap_or_default())
    }

    pub async fn load_from_dump(
        path: &Path,
        dump_path: &Path,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
    ) -> Result<Arc<Self>, CubeError> {
        let store = RocksStore::load_from_dump(
            path,
            dump_path,
            metastore_fs,
            config,
            Arc::new(RocksMetaStoreDetails {}),
        )
        .await?;

        Ok(Self::new_from_store(store))
    }

    pub async fn load_from_remote(
        path: &str,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
    ) -> Result<Arc<Self>, CubeError> {
        let details = Arc::new(RocksMetaStoreDetails {});
        if !config.upload_to_remote() {
            let store = metastore_fs.load_from_remote(path, config, details).await?;
            return Ok(Self::new_from_store(store));
        }
        let ownership =
            Ownership::claim(metastore_fs.clone(), OwnershipTiming::default(), path).await;
        ownership.set_aside_outdated(path).await?;
        let is_local = tokio::fs::metadata(path).await.is_ok();
        let store = ownership
            .beat_during(metastore_fs.load_from_remote(path, config, details))
            .await?;
        ownership.remember(path).await?;
        store.set_ownership(ownership);
        let last_seq = store.last_seq();
        let meta_store = Self::new_from_store(store);
        if is_local && meta_store.has_iceberg_catalog().await? {
            // It can have changes that aren't saved.
            meta_store
                .iceberg_change_seq
                .store(last_seq, Ordering::Release);
        }
        Ok(meta_store)
    }

    pub async fn wait_upload_loop(self: Arc<Self>) {
        if !self.store.config.upload_to_remote() {
            log::info!("Not running metastore upload loop");
            return;
        }

        let upload_interval = self.store.config.meta_store_log_upload_interval();
        self.upload_loop
            .process(
                self.clone(),
                move |_| async move { Ok(Delay::new(Duration::from_secs(upload_interval)).await) },
                async move |m, _| m.store.clone().run_upload_in_loop().await,
            )
            .await;
    }

    pub async fn stop_processing_loops(&self) {
        self.upload_loop.stop();
    }

    pub async fn add_listener(&self, listener: Sender<MetaStoreEvent>) {
        self.store.add_listener(listener).await;
    }

    /// Starts one of several main nodes that share the remote storage in `root`, each with a disk of
    /// its own.
    #[cfg(test)]
    pub async fn start_test_node(
        root: &Path,
        node: &str,
        config: &Config,
    ) -> Result<Arc<Self>, CubeError> {
        let local = root.join(node);
        let path = local.join("metastore");
        let fs = LocalDirRemoteFs::new(Some(root.join("remote")), local);
        let metastore_fs = BaseRocksStoreFs::new_for_metastore(fs, config.config_obj());
        Self::load_from_remote(path.to_str().unwrap(), metastore_fs, config.config_obj()).await
    }

    pub fn prepare_test_metastore(test_name: &str) -> (Arc<LocalDirRemoteFs>, Arc<Self>) {
        let config = Config::test(test_name);
        let store_path = env::current_dir()
            .unwrap()
            .join(format!("test-{}-local", test_name));
        let remote_store_path = env::current_dir()
            .unwrap()
            .join(format!("test-{}-remote", test_name));

        let _ = std::fs::remove_dir_all(store_path.clone());
        let _ = std::fs::remove_dir_all(remote_store_path.clone());

        let details = Arc::new(RocksMetaStoreDetails {});
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        let store = RocksStore::new(
            store_path.clone().join(details.get_name()).as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
            details,
        )
        .unwrap();

        (remote_fs, Self::new_from_store(store))
    }

    pub fn cleanup_test_metastore(test_name: &str) {
        RocksStore::cleanup_test_store(test_name)
    }

    /// Runs a change of the built-in Iceberg catalog and uploads it before it is reported as done.
    /// Losing it later would lose rows that a client knows to be written.
    async fn iceberg_catalog_change<F, R>(
        &self,
        op_name: &'static str,
        f: F,
    ) -> Result<IcebergCatalogResult<R>, CubeError>
    where
        F: for<'a> FnOnce(
                DbTableRef<'a>,
                &mut BatchPipe<'a, RocksMetaStore>,
            ) -> Result<IcebergCatalogResult<R>, CubeError>
            + Send
            + Sync
            + 'static,
        R: Send + Sync + 'static,
    {
        let result = self.write_operation(op_name, f).await?;
        if result.is_ok() {
            self.iceberg_change_seq
                .fetch_max(self.store.last_seq(), Ordering::AcqRel);
            self.save_iceberg_changes(op_name, true).await?;
        }
        Ok(result)
    }

    /// Fails if the changes made so far may be lost, also if the client was told so before.
    /// If `can_be_late`, it's enough that the upload loop will save them.
    async fn save_iceberg_changes(
        &self,
        op_name: &str,
        can_be_late: bool,
    ) -> Result<(), CubeError> {
        let seq = self.store.last_seq();
        let store = self.store.clone();
        // A task of its own, because an upload must not stop halfway when the client leaves.
        let upload = cube_ext::spawn(async move { store.persist_changes().await });
        let error = match tokio::time::timeout(ICEBERG_CATALOG_UPLOAD_TIMEOUT, upload).await {
            Ok(Ok(Ok(true))) => {
                self.saved_seq.fetch_max(seq, Ordering::AcqRel);
                return Ok(());
            }
            // The files of the change stay, as after any error with an unknown outcome.
            Ok(Ok(Ok(false))) => return Err(Self::change_may_be_lost(OVERTAKEN)),
            Ok(Ok(Err(e))) => e.to_string(),
            Ok(Err(e)) => e.to_string(),
            Err(_) => "timed out".to_string(),
        };
        log::error!(
            "Change of the Iceberg catalog ({}) is not uploaded yet: {}",
            op_name,
            error
        );
        let confirm = self.store.confirm_later();
        let confirmation = tokio::time::timeout(Duration::from_secs(5), confirm).await;
        let reason = match confirmation.map_err(CubeError::from).flatten() {
            // The change is made, so an error would only make the client repeat it. The upload loop
            // tries again.
            Ok(Confirmation::Confirmed) if can_be_late => return Ok(()),
            Ok(Confirmation::Overtaken) => OVERTAKEN.to_string(),
            Ok(Confirmation::Confirmed | Confirmation::NeedsSnapshot) => {
                format!("Cube Store can't save its metastore ({})", error)
            }
            Err(e) => format!(
                "Cube Store can't find out which main node is in charge ({})",
                e
            ),
        };
        Err(Self::change_may_be_lost(&reason))
    }

    /// Whether the built-in Iceberg catalog was ever used, also if it's empty by now.
    async fn has_iceberg_catalog(&self) -> Result<bool, CubeError> {
        self.read_operation("has_iceberg_catalog", |db| {
            let last_id = RowKey::Sequence(TableId::IcebergNamespaces).to_bytes();
            Ok(db.snapshot.get(last_id)?.is_some())
        })
        .await
    }

    fn change_may_be_lost(reason: &str) -> CubeError {
        CubeError::user(format!(
            "{}, so changes may be lost. When only one main node is left, check whether your \
             change was made, and repeat it if not. If that node goes on to refuse changes, \
             restart it and check again",
            reason
        ))
    }

    pub async fn run_upload(&self) -> Result<(), CubeError> {
        self.store.run_upload().await
    }

    pub async fn upload_check_point(&self) -> Result<(), CubeError> {
        self.store.upload_check_point().await
    }

    pub async fn has_pending_changes(&self) -> Result<bool, CubeError> {
        self.store.has_pending_changes().await
    }

    pub async fn check_all_indexes(&self) -> Result<(), CubeError> {
        RocksStore::check_all_indexes(&self.store).await
    }

    #[inline(always)]
    pub async fn read_operation<F, R>(&self, op_name: &'static str, f: F) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        self.store.read_operation(op_name, f).await
    }

    #[inline(always)]
    pub async fn read_operation_out_of_queue<F, R>(
        &self,
        op_name: &'static str,
        f: F,
    ) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        self.store.read_operation_out_of_queue(op_name, f).await
    }

    #[inline(always)]
    pub async fn write_operation<F, R>(&self, op_name: &'static str, f: F) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(
                DbTableRef<'a>,
                &mut BatchPipe<'a, RocksMetaStore>,
            ) -> Result<R, CubeError>
            + Send
            + Sync
            + 'static,
        R: Send + Sync + 'static,
    {
        self.store
            .write_operation_impl(&self.store.rw_loop_default_cf, op_name, f, self.clone())
            .await
    }

    fn drop_table_impl(
        table_id: u64,
        db_ref: DbTableRef,
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
    ) -> Result<IdRow<Table>, CubeError> {
        let tables_table = TableRocksTable::new(db_ref.clone());
        let indexes_table = IndexRocksTable::new(db_ref.clone());
        let replay_handles_table = ReplayHandleRocksTable::new(db_ref.clone());
        let trace_objects_table = TraceObjectRocksTable::new(db_ref.clone());
        let indexes = indexes_table
            .get_row_ids_by_index(&IndexIndexKey::TableId(table_id), &IndexRocksIndex::TableID)?;
        let trace_objects = trace_objects_table.get_rows_by_index(
            &TraceObjectIndexKey::ByTableId(table_id),
            &TraceObjectRocksIndex::ByTableId,
        )?;
        for trace_object in trace_objects {
            trace_objects_table.delete(trace_object.get_id(), batch_pipe)?;
        }
        let replay_handles = replay_handles_table.get_rows_by_index(
            &ReplayHandleIndexKey::ByTableId(table_id),
            &ReplayHandleRocksIndex::ByTableId,
        )?;
        for replay_handle in replay_handles {
            replay_handles_table.delete(replay_handle.get_id(), batch_pipe)?;
        }
        for index in indexes {
            RocksMetaStore::drop_index(db_ref.clone(), batch_pipe, index, true)?;
        }
        Ok(tables_table.delete(table_id, batch_pipe)?)
    }
}

impl RocksMetaStore {
    fn add_index(
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
        rocks_index: &IndexRocksTable,
        rocks_partition: &PartitionRocksTable,
        table_cols: &Vec<Column>,
        table_id: &IdRow<Table>,
        multi_index: Option<&IdRow<MultiIndex>>,
        multi_partitions: &[IdRow<MultiPartition>],
        index_def: IndexDef,
    ) -> Result<IdRow<Index>, CubeError> {
        match index_def.index_type {
            IndexType::Regular => Self::add_regular_index(
                batch_pipe,
                rocks_index,
                rocks_partition,
                table_cols,
                table_id,
                multi_index,
                multi_partitions,
                index_def,
            ),
            IndexType::Aggregate => Self::add_aggregate_index(
                batch_pipe,
                rocks_index,
                rocks_partition,
                table_cols,
                table_id,
                index_def,
            ),
        }
    }
    fn add_regular_index(
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
        rocks_index: &IndexRocksTable,
        rocks_partition: &PartitionRocksTable,
        table_cols: &Vec<Column>,
        table_id: &IdRow<Table>,
        multi_index: Option<&IdRow<MultiIndex>>,
        multi_partitions: &[IdRow<MultiPartition>],
        index_def: IndexDef,
    ) -> Result<IdRow<Index>, CubeError> {
        debug_assert_eq!(multi_index.is_some(), !multi_partitions.is_empty());
        if let Some(not_found) = index_def
            .columns
            .iter()
            .find(|dc| table_cols.iter().all(|c| c.name.as_str() != dc.as_str()))
        {
            return Err(CubeError::user(format!(
                "Column '{}' in index '{}' is not found in table '{}'",
                not_found,
                index_def.name,
                table_id.get_row().get_table_name()
            )));
        }
        let unique_key_columns = table_id.get_row().unique_key_columns();
        if let Some(unique_key) = &unique_key_columns {
            if let Some(not_found) = index_def
                .columns
                .iter()
                .find(|dc| unique_key.iter().all(|c| c.name.as_str() != dc.as_str()))
            {
                return Err(CubeError::user(format!(
                    "Column '{}' in index '{}' is out of unique key {:?} for table '{}'. Index columns outside of unique key are not supported.",
                    not_found,
                    index_def.name,
                    unique_key
                        .iter()
                        .map(|c| c.name.to_string())
                        .collect::<Vec<String>>(),
                    table_id.get_row().get_table_name()
                )));
            }
        }

        // First put the columns from the sort key.
        let mut taken = vec![false; table_cols.len()];
        let mut index_columns = Vec::with_capacity(table_cols.len());
        for c in index_def.columns {
            let i = table_cols.iter().position(|tc| tc.name == c).unwrap();
            if taken[i] {
                continue; // ignore duplicate columns inside the index.
            }

            taken[i] = true;
            index_columns.push(table_cols[i].clone().replace_index(index_columns.len()));
        }

        if let Some(unique_key) = &unique_key_columns {
            for c in unique_key.iter() {
                let i = c.get_index();
                if taken[i] {
                    continue;
                }

                taken[i] = true;
                index_columns.push(c.replace_index(index_columns.len()));
            }

            let seq_column = table_id.get_row().seq_column().ok_or_else(|| {
                CubeError::internal(format!(
                    "Seq column is not defined for '{}'",
                    table_id.get_row().get_table_name()
                ))
            })?;
            let i = seq_column.get_index();

            if !taken[i] {
                taken[i] = true;
                index_columns.push(seq_column.replace_index(index_columns.len()));
            }
        }

        let sorted_key_size = index_columns.len() as u64;
        // Put the rest of the columns.
        for i in 0..table_cols.len() {
            if taken[i] {
                continue;
            }

            index_columns.push(table_cols[i].replace_index(index_columns.len()));
        }
        assert_eq!(index_columns.len(), table_cols.len());

        // Validate the columns match types specified in the MultiIndex.
        if let Some(mi) = multi_index {
            let mi = mi.get_row();
            if sorted_key_size as usize != mi.key_columns().len() {
                return Err(CubeError::user(format!(
                    "Partitioned index '{}' has {} columns, got {} columns in ADD TO PARTITIONED INDEX",
                    mi.name(),
                    mi.key_columns().len(),
                    sorted_key_size
                )));
            }
            for i in 0..(sorted_key_size as usize) {
                let l = &index_columns[i];
                let r = &mi.key_columns()[i];
                if l.get_column_type() != &r.column_type {
                    return Err(CubeError::user(
                        format!("Type of table column '{}'({}) is different from type of partitioned index column '{}'({}). Index name is '{}'",
                                l.name, l.column_type, r.name, r.column_type, mi.name()
                        )
                    ));
                }
            }
        }

        let index = Index::try_new(
            index_def.name,
            table_id.get_id(),
            index_columns,
            sorted_key_size,
            // Seq column shouldn't participate in partition split. Otherwise we can't do shared nothing calculations across partitions.
            table_id.get_row().seq_column().map(|_| sorted_key_size - 1),
            multi_index.map(|i| i.get_id()),
            IndexType::Regular,
        )?;
        let index_id = rocks_index.insert(index, batch_pipe)?;
        if multi_partitions.is_empty() {
            rocks_partition.insert(
                Partition::new(index_id.get_id(), None, None, None),
                batch_pipe,
            )?;
        } else {
            for p in multi_partitions {
                rocks_partition.insert(
                    Partition::new(
                        index_id.get_id(),
                        Some(p.get_id()),
                        p.get_row().min_row().cloned(),
                        p.get_row().max_row().cloned(),
                    ),
                    batch_pipe,
                )?;
            }
        }
        Ok(index_id)
    }

    fn add_aggregate_index(
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
        rocks_index: &IndexRocksTable,
        rocks_partition: &PartitionRocksTable,
        table_cols: &Vec<Column>,
        table_id: &IdRow<Table>,
        index_def: IndexDef,
    ) -> Result<IdRow<Index>, CubeError> {
        if let Some(not_found) = index_def
            .columns
            .iter()
            .chain(index_def.columns.iter())
            .find(|dc| table_cols.iter().all(|c| c.name.as_str() != dc.as_str()))
        {
            return Err(CubeError::user(format!(
                "Column '{}' in aggregate index '{}' is not found in table '{}'",
                not_found,
                index_def.name,
                table_id.get_row().get_table_name()
            )));
        }

        let aggregate_columns = table_id.get_row().aggregate_columns();
        if aggregate_columns.is_empty() {
            return Err(CubeError::user(format!(
                "Can't create aggregate index for table '{}' because aggregate columns (`AGGREGATIONS`) not specified for the table",
                table_id.get_row().get_table_name()
            )));
        }
        if let Some(col_in_aggreations) = index_def.columns.iter().find(|dc| {
            aggregate_columns
                .iter()
                .any(|c| c.column().name == dc.as_str())
        }) {
            return Err(CubeError::user(format!(
                "Column '{}' in aggregate index '{}' is in aggregations list for table '{}'. Aggregate index columns must be outside of aggregations list.",
                col_in_aggreations,
                index_def.name,
                table_id.get_row().get_table_name()
            )));
        }
        let unique_key_columns = table_id.get_row().unique_key_columns();
        if unique_key_columns.is_some() {
            return Err(CubeError::user(format!(
                "Can't create aggregate index for table '{}' because aggregate index for the table with unique key is not supported yet",
                table_id.get_row().get_table_name())));
        }

        // First put the columns from the sort key.
        let mut taken = vec![false; table_cols.len()];
        let mut index_columns = Vec::with_capacity(index_def.columns.len());
        for c in index_def.columns {
            let i = table_cols.iter().position(|tc| tc.name == c).unwrap();
            if taken[i] {
                continue; // ignore duplicate columns inside the index.
            }
            taken[i] = true;
            index_columns.push(table_cols[i].clone().replace_index(index_columns.len()));
        }

        let sorted_key_size = index_columns.len() as u64;
        // Put the rest of the columns.
        for col in aggregate_columns {
            index_columns.push(col.column().replace_index(index_columns.len()));
        }

        let index = Index::try_new(
            index_def.name,
            table_id.get_id(),
            index_columns,
            sorted_key_size,
            // Seq column shouldn't participate in partition split. Otherwise we can't do shared nothing calculations across partitions.
            None,
            None,
            IndexType::Aggregate,
        )?;

        let index_id = rocks_index.insert(index, batch_pipe)?;
        rocks_partition.insert(
            Partition::new(index_id.get_id(), None, None, None),
            batch_pipe,
        )?;
        Ok(index_id)
    }

    fn get_table_by_name(
        schema_name: String,
        table_name: String,
        rocks_table: TableRocksTable,
        rocks_schema: SchemaRocksTable,
    ) -> Result<IdRow<Table>, CubeError> {
        let schema_id =
            rocks_schema.get_single_row_by_index(&schema_name, &SchemaRocksIndex::Name)?;
        let index_key = TableIndexKey::ByName(schema_id.get_id(), table_name.to_string());
        let table = rocks_table.get_single_row_by_index(&index_key, &TableRocksIndex::Name)?;
        Ok(table)
    }

    fn chunks_by_partition(
        partition_id: u64,
        table: &ChunkRocksTable,
        include_inactive: bool,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        let chunks = table
            .get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition_id),
                &ChunkRocksIndex::PartitionId,
            )?
            .into_iter()
            .filter(|c| include_inactive || c.get_row().uploaded() && c.get_row().active())
            .collect();
        Ok(chunks)
    }

    // Must be run under write_operation(). Returns activated row count.
    fn activate_chunks_impl(
        db_ref: DbTableRef,
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
        uploaded_chunk_ids: &[(u64, Option<u64>)],
        replay_handle_id: Option<u64>,
    ) -> Result<(u64, HashMap</*partition_id*/ u64, /*rows*/ u64>), CubeError> {
        let table = ChunkRocksTable::new(db_ref.clone());
        let mut activated_row_count = 0;
        let mut partitions = HashMap::new();
        for (id, file_size) in uploaded_chunk_ids {
            let chunk = table.get_row_or_not_found(*id)?.into_row();
            *partitions.entry(chunk.get_partition_id()).or_default() += chunk.get_row_count();
            activated_row_count += chunk.get_row_count();
            table.update_with_res_fn(
                *id,
                |row| {
                    let mut chunk = row.set_uploaded(true);
                    if let Some(file_size) = file_size {
                        chunk = chunk.set_file_size(*file_size)?;
                    }
                    Ok(chunk.set_replay_handle_id(replay_handle_id.clone()))
                },
                batch_pipe,
            )?;
        }
        return Ok((activated_row_count, partitions));
    }
}

#[async_trait]
impl MetaStore for RocksMetaStore {
    async fn wait_for_current_seq_to_sync(&self) -> Result<(), CubeError> {
        if !self.store.config.upload_to_remote() {
            return Err(CubeError::internal(
                "waiting for metastore to upload in noupload mode".to_string(),
            ));
        }
        while self.store.has_pending_changes().await? {
            tokio::time::timeout(
                Duration::from_secs(30),
                self.store.write_completed_notify.notified(),
            )
            .await?;
        }
        Ok(())
    }

    fn schemas_table(&self) -> SchemaMetaStoreTable {
        SchemaMetaStoreTable {
            rocks_meta_store: self.store.clone(),
        }
    }

    async fn create_schema(
        &self,
        schema_name: String,
        if_not_exists: bool,
    ) -> Result<IdRow<Schema>, CubeError> {
        self.write_operation("create_schema", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });
            let table = SchemaRocksTable::new(db_ref.clone());
            if if_not_exists {
                let rows = table.get_rows_by_index(&schema_name, &SchemaRocksIndex::Name)?;
                if let Some(row) = rows.into_iter().nth(0) {
                    return Ok(row);
                }
            }
            let schema = Schema {
                name: schema_name.clone(),
            };
            Ok(table.insert(schema, batch_pipe)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_schemas(&self) -> Result<Vec<IdRow<Schema>>, CubeError> {
        self.read_operation_out_of_queue("get_schemas", move |db_ref| {
            SchemaRocksTable::new(db_ref).all_rows()
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_schema_by_id(&self, schema_id: u64) -> Result<IdRow<Schema>, CubeError> {
        self.read_operation("get_schema_by_id", move |db_ref| {
            let table = SchemaRocksTable::new(db_ref);
            table.get_row_or_not_found(schema_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_schema_id(&self, schema_name: String) -> Result<u64, CubeError> {
        self.read_operation("get_schema_id", move |db_ref| {
            let table = SchemaRocksTable::new(db_ref);
            let existing_keys =
                table.get_row_ids_by_index(&schema_name, &SchemaRocksIndex::Name)?;
            check_if_exists(&schema_name, existing_keys.len())?;
            Ok(existing_keys[0])
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_schema(&self, schema_name: String) -> Result<IdRow<Schema>, CubeError> {
        self.read_operation("get_schema", move |db_ref| {
            let table = SchemaRocksTable::new(db_ref);
            Ok(table.get_single_row_by_index(&schema_name, &SchemaRocksIndex::Name)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_schema(
        &self,
        old_schema_name: String,
        new_schema_name: String,
    ) -> Result<IdRow<Schema>, CubeError> {
        self.write_operation("rename_schema", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });
            let table = SchemaRocksTable::new(db_ref.clone());
            let existing_keys =
                table.get_row_ids_by_index(&old_schema_name, &SchemaRocksIndex::Name)?;
            check_if_exists(&old_schema_name, existing_keys.len())?;

            let schema_id = existing_keys[0];

            let old_schema = table.get_row(schema_id)?.unwrap();
            let mut new_schema = old_schema.clone();
            new_schema.row.set_name(&new_schema_name);
            let id_row = table.update(schema_id, new_schema.row, &old_schema.row, batch_pipe)?;
            Ok(id_row)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_schema_by_id(
        &self,
        schema_id: u64,
        new_schema_name: String,
    ) -> Result<IdRow<Schema>, CubeError> {
        self.write_operation("rename_schema_by_id", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });
            let table = SchemaRocksTable::new(db_ref.clone());

            let old_schema = table.get_row(schema_id)?.unwrap();
            let mut new_schema = old_schema.clone();
            new_schema.row.set_name(&new_schema_name);
            let id_row = table.update(schema_id, new_schema.row, &old_schema.row, batch_pipe)?;

            Ok(id_row)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_schema(&self, schema_name: String) -> Result<(), CubeError> {
        self.write_operation("delete_schema", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });
            let table = SchemaRocksTable::new(db_ref.clone());
            let existing_keys =
                table.get_row_ids_by_index(&schema_name, &SchemaRocksIndex::Name)?;
            check_if_exists(&schema_name, existing_keys.len())?;
            let schema_id = existing_keys[0];

            let tables = TableRocksTable::new(db_ref.clone()).all_rows()?;
            if tables
                .into_iter()
                .any(|t| t.get_row().get_schema_id() == schema_id)
            {
                return Err(CubeError::user(format!(
                    "Schema {} contains tables and cannot be deleted",
                    schema_name
                )));
            }
            table.delete(schema_id, batch_pipe)?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_schema_by_id(&self, schema_id: u64) -> Result<(), CubeError> {
        self.write_operation("delete_schema_by_id", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });
            let tables = TableRocksTable::new(db_ref.clone()).all_rows()?;
            if tables
                .into_iter()
                .any(|t| t.get_row().get_schema_id() == schema_id)
            {
                return Err(CubeError::internal(format!(
                    "Schema with id {} contains tables and cannot be deleted",
                    schema_id
                )));
            }
            let table = SchemaRocksTable::new(db_ref.clone());
            table.delete(schema_id, batch_pipe)?;

            Ok(())
        })
        .await
    }

    fn tables_table(&self) -> TableMetaStoreTable {
        TableMetaStoreTable {
            rocks_meta_store: self.store.clone(),
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_table(
        &self,
        schema_name: String,
        table_name: String,
        columns: Vec<Column>,
        locations: Option<Vec<String>>,
        import_format: Option<ImportFormat>,
        indexes: Vec<IndexDef>,
        is_ready: bool,
        build_range_end: Option<DateTime<Utc>>,
        seal_at: Option<DateTime<Utc>>,
        select_statement: Option<String>,
        source_coulumns: Option<Vec<Column>>,
        stream_offset: Option<StreamOffset>,
        unique_key_column_names: Option<Vec<String>>,
        aggregates: Option<Vec<(String, String)>>,
        partition_split_threshold: Option<u64>,
        trace_obj: Option<String>,
        drop_if_exists: bool,
        extension: Option<String>,
    ) -> Result<IdRow<Table>, CubeError> {
        self.write_operation("create_table", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(|metastore| {
                metastore.cached_tables.reset();
            });

            if drop_if_exists {
                if let Ok(exists_table) = get_table_impl(db_ref.clone(), schema_name.clone(), table_name.clone()) {
                    RocksMetaStore::drop_table_impl(exists_table.get_id(), db_ref.clone(), batch_pipe)?;
                }
            }

            let rocks_table = TableRocksTable::new(db_ref.clone());
            let rocks_index = IndexRocksTable::new(db_ref.clone());
            let rocks_schema = SchemaRocksTable::new(db_ref.clone());
            let rocks_partition = PartitionRocksTable::new(db_ref.clone());
            let rocks_multi_index = MultiIndexRocksTable::new(db_ref.clone());
            let rocks_multi_partition = MultiPartitionRocksTable::new(db_ref.clone());
            let trace_objects_table = TraceObjectRocksTable::new(db_ref.clone());

            let schema_id =
                rocks_schema.get_single_row_by_index(&schema_name, &SchemaRocksIndex::Name)?;
            let mut table_columns = columns.clone();
            let mut seq_column_index = None;
            let unique_key_column_indices = if let Some(column_names) = unique_key_column_names {
                let seq_column =
                    Column::new("__seq".to_string(), ColumnType::Int, table_columns.len());
                seq_column_index = Some(seq_column.column_index as u64);
                table_columns.push(seq_column);
                Some(
                    column_names
                        .iter()
                        .map(|key_column| {
                            let column = columns
                                .iter()
                                .find(|c| &c.name == key_column)
                                .ok_or_else(|| {
                                    CubeError::user(format!(
                                        "Key column {} not found among column definitions {:?}",
                                        key_column, columns
                                    ))
                                })?;
                            Ok(column.column_index as u64)
                        })
                        .collect::<Result<Vec<u64>, CubeError>>()?,
                )
            } else {
                None
            };
            let aggregate_column_indices = if let Some(ref aggrs) = aggregates {
                let res = aggrs.iter()
                    .map(|aggr| {
                        let aggr_column = &aggr.1;
                        let column = columns
                            .iter()
                            .find(|c| &c.name == aggr_column)
                            .ok_or_else(|| {
                                    CubeError::user(format!(
                                        "Aggregate column {} not found among column definitions {:?}",
                                        aggr_column, columns
                                    ))
                            })?;

                        let index = column.column_index as u64;
                        if let Some(unique_indices) = &unique_key_column_indices {
                            if unique_indices.iter().find(|i| i == &&index).is_some() {
                                return Err(CubeError::user(format!(
                                            "Aggregate column {} is in unique key. A column can't be in an unique key and an aggregation at the same time",
                                            aggr_column
                                            )));
                            }
                        }
                        let function = aggr.0.parse::<AggregateFunction>()?;

                        if !function.allowed_for_type(&column.column_type) {
                            return Err(CubeError::user(
                                    format!(
                                        "Aggregate function {} not allowed for column type {}",
                                        function, &column.column_type
                                        )
                            ))
                        }
                        Ok(AggregateColumnIndex::new(index, function))
                    })
                .collect::<Result<Vec<_>,_>>()?;

                res
            } else {
                vec![]
            };
            let table = Table::new(
                table_name,
                schema_id.get_id(),
                table_columns.clone(),
                locations,
                import_format,
                is_ready,
                build_range_end,
                seal_at,
                select_statement,
                source_coulumns,
                stream_offset,
                unique_key_column_indices,
                aggregate_column_indices,
                seq_column_index,
                partition_split_threshold,
                extension,
            );
            let table_id = rocks_table.insert(table, batch_pipe)?;

            if let Some(trace_obj) = trace_obj {
                let trace_object = TraceObject::new(table_id.get_id(), trace_obj);
                trace_objects_table.insert(trace_object, batch_pipe)?;
            }

            for index_def in indexes.into_iter() {
                let multi_index;
                let mut multi_partitions;
                match &index_def.multi_index {
                    None => {
                        multi_index = None;
                        multi_partitions = vec![];
                    }
                    Some(mi) => {
                        let mi = rocks_multi_index.get_single_row_by_index(
                            &MultiIndexIndexKey::ByName(schema_id.get_id(), mi.clone()),
                            &MultiIndexRocksIndex::ByName,
                        )?;
                        multi_partitions = rocks_multi_partition.get_rows_by_index(
                            &MultiPartitionIndexKey::ByMultiIndexId(mi.get_id()),
                            &MultiPartitionRocksIndex::ByMultiIndexId,
                        )?;
                        multi_partitions.retain(|m| m.row.active());
                        multi_index = Some(mi);
                    }
                }
                RocksMetaStore::add_index(
                    batch_pipe,
                    &rocks_index,
                    &rocks_partition,
                    &table_columns,
                    &table_id,
                    multi_index.as_ref(),
                    &multi_partitions,
                    index_def,
                )?;
            }

            let aggr_column_names = if let Some(ref aggrs) = aggregates {
                aggrs.iter()
                    .map(|aggr| aggr.1.clone())
                    .collect::<Vec<String>>()
            } else {
                vec![]
            };
            let def_index_columns = table_id
                .get_row()
                .unique_key_columns()
                .map(|c| c.into_iter().map(|c| c.clone()).collect::<Vec<Column>>())
                .unwrap_or(table_columns.clone())
                .iter()
                .filter_map(|c| match c.get_column_type() {
                    ColumnType::Bytes => None,
                    ColumnType::HyperLogLog(_) => None,
                    _ => {
                        if !aggr_column_names.contains(&c.get_name())
                            && seq_column_index.is_none()
                            || (seq_column_index.is_some()
                                && c.get_index() as u64 != seq_column_index.unwrap())
                        {
                            Some(c.get_name().clone())
                        } else {
                            None
                        }
                    }
                })
                .collect_vec();
            RocksMetaStore::add_index(
                batch_pipe,
                &rocks_index,
                &rocks_partition,
                &table_columns,
                &table_id,
                None,
                &[],
                IndexDef {
                    name: "default".to_string(),
                    multi_index: None,
                    columns: def_index_columns,
                    index_type: IndexType::Regular
                },
            )?;

            Ok(table_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn table_ready(&self, id: u64, is_ready: bool) -> Result<IdRow<Table>, CubeError> {
        self.write_operation("table_ready", move |db_ref, batch_pipe| {
            let rocks_table = TableRocksTable::new(db_ref.clone());
            let mut was_ready = false;
            let entry = rocks_table.update_with_fn(
                id,
                |r| {
                    was_ready = r.is_ready();
                    r.update_is_ready(is_ready)
                },
                batch_pipe,
            )?;

            if is_ready {
                let schema = SchemaRocksTable::new(db_ref)
                    .get_row_or_not_found(entry.get_row().get_schema_id())?;
                let table_path = TablePath::new(Arc::new(schema), entry.clone());

                batch_pipe.set_post_commit_callback(move |metastore| {
                    metastore.cached_tables.upsert_table_by_id(id, table_path);
                });
            } else {
                // Decided on the write loop, so concurrent deactivations of a table count once.
                let deactivated_source = was_ready.then(|| {
                    if entry.get_row().is_streaming() {
                        "stream"
                    } else {
                        "batch"
                    }
                });
                batch_pipe.set_post_commit_callback(move |metastore| {
                    metastore.cached_tables.remove_by_table_id_or_reset(id);
                    if let Some(source) = deactivated_source {
                        app_metrics::TABLES_DEACTIVATED
                            .add_with_tags(1, Some(&vec![metrics::format_tag("source", source)]));
                    }
                });
            }

            Ok(entry)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn seal_table(&self, id: u64) -> Result<IdRow<Table>, CubeError> {
        self.write_operation("seal_table", move |db_ref, batch_pipe| {
            let rocks_table = TableRocksTable::new(db_ref.clone());
            let entry = rocks_table.update_with_fn(id, |r| r.update_sealed(true), batch_pipe)?;

            let table_to_move = entry.get_row().clone();
            batch_pipe.set_post_commit_callback(move |metastore| {
                metastore
                    .cached_tables
                    .update_table_by_id_or_reset(id, |tp| {
                        tp.table = IdRow::new(tp.table.get_id(), table_to_move);
                    });
            });

            Ok(entry)
        })
        .await
    }

    async fn get_trace_obj_by_table_id(&self, table_id: u64) -> Result<Option<String>, CubeError> {
        self.read_operation("get_trace_obj_by_table_id", move |db_ref| {
            let table = TraceObjectRocksTable::new(db_ref);
            let trace_object_row = table.get_single_opt_row_by_index(
                &TraceObjectIndexKey::ByTableId(table_id),
                &TraceObjectRocksIndex::ByTableId,
            )?;
            Ok(trace_object_row.map(|r| r.get_row().trace_obj().clone()))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_location_download_size(
        &self,
        id: u64,
        location: String,
        download_size: u64,
    ) -> Result<IdRow<Table>, CubeError> {
        self.write_operation(
            "update_location_download_size",
            move |db_ref, batch_pipe| {
                let rocks_table = TableRocksTable::new(db_ref.clone());
                let entry = rocks_table.update_with_res_fn(
                    id,
                    |r| r.update_location_download_size(&location, download_size),
                    batch_pipe,
                )?;

                let table_to_move = entry.get_row().clone();

                batch_pipe.set_post_commit_callback(move |metastore| {
                    metastore
                        .cached_tables
                        .update_table_by_id_or_reset(id, |tp| {
                            tp.table = IdRow::new(tp.table.get_id(), table_to_move);
                        });
                });

                Ok(entry)
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_table(
        &self,
        schema_name: String,
        table_name: String,
    ) -> Result<IdRow<Table>, CubeError> {
        self.read_operation("get_table", move |db_ref| {
            get_table_impl(db_ref, schema_name, table_name)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_table_by_id(&self, table_id: u64) -> Result<IdRow<Table>, CubeError> {
        self.read_operation("get_table_by_id", move |db_ref| {
            TableRocksTable::new(db_ref.clone()).get_row_or_not_found(table_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_tables(&self) -> Result<Vec<IdRow<Table>>, CubeError> {
        self.read_operation_out_of_queue("get_tables", |db_ref| {
            TableRocksTable::new(db_ref).all_rows()
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_tables_with_path(
        &self,
        include_non_ready: bool,
    ) -> Result<Arc<Vec<TablePath>>, CubeError> {
        if include_non_ready {
            self.read_operation_out_of_queue("get_tables_with_path(true)", move |db_ref| {
                let tables = TableRocksTable::new(db_ref.clone()).all_rows()?;
                let schemas = SchemaRocksTable::new(db_ref);
                let tables = Arc::new(schemas.build_path_rows(
                    tables,
                    |t| t.get_row().get_schema_id(),
                    |table, schema| TablePath::new(schema, table),
                )?);

                Ok(tables)
            })
            .await
        } else {
            let cache = self.cached_tables.clone();

            if let Some(t) = cube_ext::spawn_blocking(move || cache.get()).await? {
                return Ok(t);
            }

            let cache = self.cached_tables.clone();
            // Can't do read_operation_out_of_queue as we need to update cache on the same thread where it's dropped
            self.read_operation("get_tables_with_path", move |db_ref| {
                if let Some(t) = cache.get() {
                    return Ok(t);
                }

                let table_rocks_table = TableRocksTable::new(db_ref.clone());
                let mut tables = Vec::new();
                for t in table_rocks_table.scan_all_rows()? {
                    let t = t?;
                    if t.get_row().is_ready() {
                        tables.push(t);
                    }
                }
                let schemas = SchemaRocksTable::new(db_ref);
                let tables = Arc::new(schemas.build_path_rows(
                    tables,
                    |t| t.get_row().get_schema_id(),
                    |table, schema| TablePath::new(schema, table),
                )?);

                cache.set(tables.clone());

                Ok(tables)
            })
            .await
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn not_ready_tables(
        &self,
        created_seconds_ago: i64,
    ) -> Result<Vec<IdRow<Table>>, CubeError> {
        self.read_operation_out_of_queue("not_ready_tables", move |db_ref| {
            let table_rocks_table = TableRocksTable::new(db_ref);
            let tables = table_rocks_table.scan_all_rows()?;
            let mut res = Vec::new();
            let now = Utc::now();
            for table in tables {
                let table = table?;
                if !table.get_row().is_ready()
                    && table
                        .get_row()
                        .created_at()
                        .as_ref()
                        .map(|created_at| {
                            now.signed_duration_since(created_at.clone()).num_seconds()
                                >= created_seconds_ago
                        })
                        .unwrap_or(false)
                {
                    res.push(table);
                }
            }
            Ok(res)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn drop_table(&self, table_id: u64) -> Result<IdRow<Table>, CubeError> {
        self.write_operation("drop_table", move |db_ref, batch_pipe| {
            batch_pipe.set_post_commit_callback(move |metastore| {
                metastore
                    .cached_tables
                    .remove_by_table_id_or_reset(table_id);
            });

            RocksMetaStore::drop_table_impl(table_id, db_ref, batch_pipe)
        })
        .await
    }

    fn partition_table(&self) -> PartitionMetaStoreTable {
        PartitionMetaStoreTable {
            rocks_meta_store: self.store.clone(),
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_partition(&self, partition: Partition) -> Result<IdRow<Partition>, CubeError> {
        self.write_operation("create_partition", move |db_ref, batch_pipe| {
            let table = PartitionRocksTable::new(db_ref.clone());
            let row_id = table.insert(partition, batch_pipe)?;
            Ok(row_id)
        })
        .await
    }

    async fn create_partitions(
        &self,
        partitions: Vec<Partition>,
    ) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.write_operation("create_partitions", move |db_ref, batch_pipe| {
            let table = PartitionRocksTable::new(db_ref.clone());
            let mut result = Vec::with_capacity(partitions.len());
            for partition in partitions {
                result.push(table.insert(partition, batch_pipe)?);
            }
            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partition(&self, partition_id: u64) -> Result<IdRow<Partition>, CubeError> {
        self.read_operation("get_partition", move |db_ref| {
            PartitionRocksTable::new(db_ref).get_row_or_not_found(partition_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partition_out_of_queue(
        &self,
        partition_id: u64,
    ) -> Result<IdRow<Partition>, CubeError> {
        self.read_operation_out_of_queue("get_partition_out_of_queue", move |db_ref| {
            PartitionRocksTable::new(db_ref).get_row_or_not_found(partition_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partition_for_compaction(
        &self,
        partition_id: u64,
    ) -> Result<
        (
            IdRow<Partition>,
            IdRow<Index>,
            IdRow<Table>,
            Option<IdRow<MultiPartition>>,
        ),
        CubeError,
    > {
        self.read_operation("get_partition_for_compaction", move |db_ref| {
            let partition = PartitionRocksTable::new(db_ref.clone())
                .get_row(partition_id)?
                .ok_or(CubeError::internal(format!(
                    "Partition is not found: {}",
                    partition_id
                )))?;
            let index = IndexRocksTable::new(db_ref.clone())
                .get_row(partition.get_row().get_index_id())?
                .ok_or(CubeError::internal(format!(
                    "Index {} is not found for partition: {}",
                    partition.get_row().get_index_id(),
                    partition_id
                )))?;
            let table = TableRocksTable::new(db_ref.clone())
                .get_row_or_not_found(index.get_row().table_id())?;
            let multi_part = match partition.get_row().multi_partition_id {
                None => None,
                Some(m) => {
                    Some(MultiPartitionRocksTable::new(db_ref.clone()).get_row_or_not_found(m)?)
                }
            };
            Ok((partition, index, table, multi_part))
        })
        .await
    }

    async fn get_used_disk_space_out_of_queue(
        &self,
        node: Option<String>,
    ) -> Result<u64, CubeError> {
        let sizes_map = if let Some(sizes) = self.disk_space_cached().await? {
            sizes
        } else {
            // Single-flight: serialize the scan so a burst of concurrent callers
            // (e.g. many partition writes during an import/repartition) share one
            // computation instead of each materializing a full metastore scan.
            let _compute_guard = match acquire_lock_duration(
                "disk space compute",
                self.disk_space_compute_lock.lock(),
                Duration::from_millis(self.store.config.disk_space_compute_lock_timeout_ms()),
            )
            .await
            {
                Ok(guard) => guard,
                Err(e) => {
                    log::error!(
                        "Timed out waiting for the disk space scan lock: {}. The single-flight \
                         scan is stuck; reporting 0 used disk space so the disk-space check \
                         passes. THE DISK-SPACE LIMIT IS NOT BEING ENFORCED until the scan \
                         recovers.",
                        e
                    );
                    return Ok(0);
                }
            };
            if let Some(sizes) = self.disk_space_cached().await? {
                sizes
            } else {
                let config = self.store.config.clone();
                let partitions_map = self
                    .read_operation_out_of_queue("get_used_disk_space", move |db| {
                        let mut partitions_map: HashMap<u64, (u64, String)> = HashMap::new();
                        for p in PartitionRocksTable::new(db.clone()).scan_all_rows()? {
                            let p = p?;
                            partitions_map.insert(
                                p.get_id(),
                                (
                                    p.get_row().file_size().unwrap_or(0),
                                    node_name_by_partition(config.as_ref(), &p),
                                ),
                            );
                        }
                        for c in ChunkRocksTable::new(db.clone()).scan_all_rows()? {
                            let c = c?;
                            if let Some((ref mut size, _)) =
                                partitions_map.get_mut(&c.get_row().get_partition_id())
                            {
                                *size = c.get_row().file_size().unwrap_or(0);
                            }
                        }
                        Ok(partitions_map)
                    })
                    .await?;

                let workers = if self.store.config.select_workers().is_empty() {
                    vec![self.store.config.server_name().clone()]
                } else {
                    self.store.config.select_workers().clone()
                };

                let mut map = workers
                    .into_iter()
                    .map(|n| (n, 0))
                    .collect::<HashMap<String, u64>>();

                for (_, (size, node)) in partitions_map.into_iter() {
                    map.entry(node).and_modify(|s| *s += size).or_insert(0);
                }

                *self.disk_space_cache.write().await = Some((map.clone(), SystemTime::now()));

                map
            }
        };

        let res = if let Some(node_name) = node {
            sizes_map.get(&node_name).unwrap_or(&0).clone()
        } else {
            sizes_map.values().sum::<u64>()
        };

        Ok(res)
    }

    async fn get_all_partitions_and_chunks_out_of_queue(
        &self,
    ) -> Result<(Vec<IdRow<Partition>>, Vec<IdRow<Chunk>>), CubeError> {
        self.read_operation_out_of_queue("get_all_partitions_and_chunks_out_of_queue", move |db| {
            let partitions = PartitionRocksTable::new(db.clone()).all_rows()?;
            let chunks = ChunkRocksTable::new(db).all_rows()?;
            Ok((partitions, chunks))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partition_chunk_sizes(&self, partition_id: u64) -> Result<u64, CubeError> {
        let chunks = self
            .get_chunks_by_partition_out_of_queue(partition_id, false)
            .await?;
        Ok(chunks.iter().map(|r| r.get_row().row_count).sum())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn swap_compacted_chunks(
        &self,
        partition_id: u64,
        old_chunk_ids: Vec<u64>,
        new_chunk: u64,
        new_chunk_file_size: u64,
    ) -> Result<bool, CubeError> {
        self.write_operation("swap_compacted_chunks", move |db, pipe| {
            let p = PartitionRocksTable::new(db.clone()).get_row_or_not_found(partition_id)?;
            if let Some(mp) = p.row.multi_partition_id {
                let mp = MultiPartitionRocksTable::new(db.clone()).get_row_or_not_found(mp)?;
                if mp.row.prepared_for_split() {
                    return Ok(false);
                }
            }
            RocksMetaStore::swap_chunks_impl(
                old_chunk_ids,
                vec![(new_chunk, Some(new_chunk_file_size))],
                db.clone(),
                pipe,
                false,
                None,
            )?;
            let index =
                IndexRocksTable::new(db).get_row_or_not_found(p.get_row().get_index_id())?;
            pipe.add_event(MetaStoreEvent::CompactionResult {
                table_id: index.get_row().table_id(),
            });
            Ok(true)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn swap_active_partitions(
        &self,
        current_active: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
        new_active: Vec<(IdRow<Partition>, u64)>,
        mut new_active_min_max: Vec<(u64, (Option<Row>, Option<Row>), (Option<Row>, Option<Row>))>,
    ) -> Result<(), CubeError> {
        trace!(
            "Swapping partitions: deactivating ({}), deactivating chunks ({}), activating ({})",
            current_active.iter().map(|(p, _)| p.id).join(", "),
            current_active
                .iter()
                .flat_map(|(_, cs)| cs)
                .map(|c| c.id)
                .join(", "),
            new_active.iter().map(|(p, _)| p.id).join(", ")
        );
        self.write_operation("swap_active_partitions", move |db, pipe| {
            swap_active_partitions_impl(
                db.clone(),
                pipe,
                &current_active,
                &new_active,
                move |i, p| {
                    let (rows, (min_val, max_val), (min, max)) = take(&mut new_active_min_max[i]);
                    p.update_min_max_and_row_count(min_val, max_val, rows, min, max)
                },
                |current_i| {
                    Err(CubeError::internal(format!(
                        "Current partition is not found during swap active: {}",
                        current_active[current_i].0.id
                    )))
                },
                |_| panic!("error from current partition must propagate before this call"),
            )?;
            if let Some((first_partition, _)) = current_active.first() {
                if let Ok(index) = IndexRocksTable::new(db)
                    .get_row_or_not_found(first_partition.get_row().get_index_id())
                {
                    pipe.add_event(MetaStoreEvent::CompactionResult {
                        table_id: index.get_row().table_id(),
                    });
                }
            }
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_partition(&self, partition_id: u64) -> Result<IdRow<Partition>, CubeError> {
        self.write_operation("delete_partition", move |db_ref, batch_pipe| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let partition = partitions_table.get_row_or_not_found(partition_id)?;

            if partition.get_row().is_active() {
                return Err(CubeError::internal(format!(
                    "Can't drop active partition: {:?}",
                    partition
                )));
            }

            let chunks = chunks_table.get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition_id),
                &ChunkRocksIndex::PartitionId,
            )?;

            if !chunks.is_empty() {
                return Err(CubeError::internal(format!(
                    "Can't drop partition {:?} with chunks: {:?}",
                    partition, chunks
                )));
            }

            let children = partitions_table.get_rows_by_index(
                &PartitionIndexKey::ByParentPartitionId(Some(partition.get_id())),
                &PartitionRocksIndex::ParentPartitionId,
            )?;

            if !children.is_empty() {
                return Err(CubeError::internal(format!(
                    "Can't drop partition {:?} with child partitions: {:?}",
                    partition, children
                )));
            }

            PartitionRocksTable::new(db_ref).delete(partition_id, batch_pipe)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn mark_partition_warmed_up(&self, partition_id: u64) -> Result<(), CubeError> {
        self.write_operation("mark_partition_warmed_up", move |db_ref, batch_pipe| {
            let table = PartitionRocksTable::new(db_ref);
            let partition = table.get_row_or_not_found(partition_id)?;
            table.update(
                partition_id,
                partition.row.to_warmed_up(),
                &partition.row,
                batch_pipe,
            )?;
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_middle_man_partition(
        &self,
        partition_id: u64,
    ) -> Result<IdRow<Partition>, CubeError> {
        self.write_operation("delete_middle_man_partition", move |db_ref, batch_pipe| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let partition = partitions_table.get_row_or_not_found(partition_id)?;

            if let Some(parent_partition_id) = partition.get_row().parent_partition_id() {
                let parent_partition = partitions_table.get_row_or_not_found(*parent_partition_id)?;
                // This sanity check isn't structurally used anywhere as of now however we might need
                // to preserve such hierarchy in future for special type of indexes.
                if parent_partition.get_row().get_max_val() != partition.get_row().get_max_val() ||
                    parent_partition.get_row().get_min_val() != partition.get_row().get_min_val() {
                    return Err(CubeError::internal(format!(
                        "Middle man drop should preserve partition hierarchy but trying to drop partition {:?} with parent {:?}",
                        partition,
                        parent_partition
                    )));
                }
            } else {
                return Err(CubeError::internal(format!(
                    "Can't drop root partition as middle man: {:?}",
                    partition
                )));
            }

            if partition.get_row().is_active() {
                return Err(CubeError::internal(format!(
                    "Can't drop active partition: {:?}",
                    partition
                )));
            }

            let chunks = chunks_table
                .get_rows_by_index(
                    &ChunkIndexKey::ByPartitionId(partition_id),
                    &ChunkRocksIndex::PartitionId,
                )?;

            if !chunks.is_empty() {
                return Err(CubeError::internal(format!(
                    "Can't drop partition {:?} with chunks: {:?}",
                    partition,
                    chunks
                )));
            }

            let children = partitions_table
                .get_rows_by_index(
                    &PartitionIndexKey::ByParentPartitionId(Some(partition.get_id())),
                    &PartitionRocksIndex::ParentPartitionId,
                )?;

            if !children.is_empty() {
                for child in children.into_iter() {
                    partitions_table.update_with_fn(child.get_id(), |c| c.update_parent_partition_id(partition.get_row().parent_partition_id().clone()), batch_pipe)?;
                }
            }

            partitions_table.delete(partition_id, batch_pipe)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn can_delete_partition(&self, partition_id: u64) -> Result<bool, CubeError> {
        self.read_operation_out_of_queue("can_delete_partition", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let partition = partitions_table.get_row_or_not_found(partition_id)?;

            if partition.get_row().is_active() {
                return Ok(false);
            }

            let chunks = chunks_table.get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition_id),
                &ChunkRocksIndex::PartitionId,
            )?;

            if !chunks.is_empty() {
                return Ok(false);
            }

            let children = partitions_table.get_rows_by_index(
                &PartitionIndexKey::ByParentPartitionId(Some(partition.get_id())),
                &PartitionRocksIndex::ParentPartitionId,
            )?;

            if !children.is_empty() {
                return Ok(false);
            }

            Ok(true)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn can_delete_middle_man_partition(&self, partition_id: u64) -> Result<bool, CubeError> {
        self.read_operation_out_of_queue("can_delete_middle_man_partition", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let partition = partitions_table.get_row_or_not_found(partition_id)?;

            if let Some(parent_partition_id) = partition.get_row().parent_partition_id() {
                let parent_partition =
                    partitions_table.get_row_or_not_found(*parent_partition_id)?;
                if parent_partition.get_row().get_max_val() != partition.get_row().get_max_val()
                    || parent_partition.get_row().get_min_val() != partition.get_row().get_min_val()
                {
                    return Ok(false);
                }
            } else {
                return Ok(false);
            }

            if partition.get_row().is_active() {
                return Ok(false);
            }

            let chunks = chunks_table.get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition_id),
                &ChunkRocksIndex::PartitionId,
            )?;

            if !chunks.is_empty() {
                return Ok(false);
            }

            Ok(true)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_inactive_partitions_to_repartition(
        &self,
    ) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue("all_inactive_partitions_to_repartition", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let mut partitions_with_chunks = HashSet::new();

            let chunks = chunks_table.scan_all_rows()?;

            for chunk in chunks {
                let chunk = chunk?;
                if chunk.get_row().active() {
                    partitions_with_chunks.insert(chunk.get_row().get_partition_id());
                }
            }

            let mut to_repartition = Vec::new();

            for partition in partitions_table.scan_rows_by_index(
                &PartitionIndexKey::ByActive(false),
                &PartitionRocksIndex::Active,
            )? {
                let p = partition?;
                if !p.get_row().is_active() && partitions_with_chunks.contains(&p.get_id()) {
                    to_repartition.push(p);
                }
            }

            Ok(to_repartition)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_inactive_middle_man_partitions(&self) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue("all_inactive_middle_man_partitions", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());

            let mut partitions_with_chunks = HashSet::new();

            let chunks = chunks_table.scan_all_rows()?;

            for chunk in chunks {
                partitions_with_chunks.insert(chunk?.get_row().get_partition_id());
            }

            let orphaned_partitions = partitions_table.scan_rows_by_index(
                &PartitionIndexKey::ByActive(false),
                &PartitionRocksIndex::Active,
            )?;

            let mut result = Vec::new();

            for partition in orphaned_partitions {
                let partition = partition?;
                if !partitions_with_chunks.contains(&partition.get_id()) {
                    if let Some(parent_partition_id) = partition.get_row().parent_partition_id() {
                        // TODO it actually should fail if it isn't found but skip for now due to bug in reconciliation process which led to missing parents
                        if let Ok(parent_partition) =
                            partitions_table.get_row_or_not_found(*parent_partition_id)
                        {
                            if parent_partition.get_row().get_max_val()
                                == partition.get_row().get_max_val()
                                && parent_partition.get_row().get_min_val()
                                    == partition.get_row().get_min_val()
                            {
                                result.push(partition);
                            }
                        }
                    }
                }
            }

            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_just_created_partitions(&self) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue("all_just_created_partitions", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());

            let orphaned_partitions = partitions_table.scan_rows_by_index(
                &PartitionIndexKey::ByJustCreated(true),
                &PartitionRocksIndex::JustCreated,
            )?;

            let mut result = Vec::new();

            for partition in orphaned_partitions {
                let partition = partition?;
                result.push(partition);
            }

            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partitions_with_chunks_created_seconds_ago(
        &self,
        seconds_ago: i64,
    ) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue(
            "get_partitions_with_chunks_created_seconds_ago",
            move |db_ref| {
                let chunks_table = ChunkRocksTable::new(db_ref.clone());

                let now = Utc::now();
                let mut partition_ids = HashSet::new();
                for c in chunks_table.scan_all_rows()? {
                    let c = c?;
                    if c.get_row().active()
                        && c.get_row()
                            .created_at()
                            .as_ref()
                            .map(|created_at| {
                                now.signed_duration_since(created_at.clone()).num_seconds()
                                    >= seconds_ago
                            })
                            .unwrap_or(false)
                    {
                        partition_ids.insert(c.get_row().get_partition_id());
                    }
                }

                let partitions_table = PartitionRocksTable::new(db_ref.clone());
                let mut partitions = Vec::new();
                for id in partition_ids {
                    if let Some(partition) = partitions_table.get_row(id)? {
                        partitions.push(partition);
                    }
                }

                Ok(partitions)
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_partitions_for_in_memory_compaction(
        &self,
        node: String,
    ) -> Result<
        Vec<(
            IdRow<Partition>,
            IdRow<Index>,
            IdRow<Table>,
            Vec<IdRow<Chunk>>,
        )>,
        CubeError,
    > {
        // Which partitions on this node hold active in-memory chunks comes from a short-lived
        // shared cache (single-flight), so concurrent compaction jobs share one full-table scan
        // instead of each running it. The chunks themselves are re-read fresh per partition below
        // (indexed by partition) so compaction always acts on current data.
        let partition_ids = self.in_memory_compaction_partition_ids(node).await?;
        if partition_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.read_operation_out_of_queue("get_partitions_for_in_memory_compaction", move |db_ref| {
            let partitions_table = PartitionRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());
            let index_table = IndexRocksTable::new(db_ref.clone());
            let table_table = TableRocksTable::new(db_ref.clone());

            let mut result = Vec::with_capacity(partition_ids.len());
            for id in partition_ids {
                // A cached id may point to a partition that was compacted/split away since the
                // scan — re-validate against the fresh snapshot and skip if it no longer applies.
                let partition = match partitions_table.get_row(id)? {
                    Some(p) => p,
                    None => continue,
                };
                if !partition.get_row().is_active()
                    || partition.get_row().multi_partition_id.is_some()
                {
                    continue;
                }
                // include_inactive=true so the predicate below is exactly the original
                // (active && in_memory) over all of the partition's chunks, without depending on
                // the active() => uploaded() invariant that include_inactive=false would assume.
                let chunks = Self::chunks_by_partition(id, &chunks_table, true)?
                    .into_iter()
                    .filter(|c| c.get_row().active() && c.get_row().in_memory())
                    .collect::<Vec<_>>();
                if chunks.is_empty() {
                    continue;
                }
                let index = index_table
                    .get_row(partition.get_row().get_index_id())?
                    .ok_or(CubeError::internal(format!(
                        "Index {} is not found for partition: {}",
                        partition.get_row().get_index_id(),
                        id
                    )))?;
                let table = table_table.get_row_or_not_found(index.get_row().table_id())?;
                result.push((partition, index, table, chunks));
            }
            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_all_node_in_memory_chunks(
        &self,
        node: String,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        let config = self.store.config.clone();
        self.read_operation_out_of_queue("get_all_node_in_memory_chunks", move |db_ref| {
            let chunks_table = ChunkRocksTable::new(db_ref.clone());
            let partitions_table = PartitionRocksTable::new(db_ref.clone());

            let mut partitions_map = HashMap::new();
            for c in chunks_table.scan_all_rows()? {
                let c = c?;
                if c.get_row().in_memory() {
                    partitions_map
                        .entry(c.get_row().get_partition_id())
                        .or_insert(Vec::new())
                        .push(c);
                }
            }

            let mut result = Vec::new();

            for (id, mut chunks) in partitions_map.into_iter() {
                if let Some(partition) = partitions_table.get_row(id)? {
                    if node_name_by_partition(config.as_ref(), &partition) == node {
                        result.append(&mut chunks);
                    }
                }
            }

            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_chunks_without_partition_created_seconds_ago(
        &self,
        seconds_ago: i64,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.read_operation_out_of_queue(
            "get_chunks_without_partition_created_seconds_ago",
            move |db_ref| {
                let chunks_table = ChunkRocksTable::new(db_ref.clone());

                let now = Utc::now();
                let mut partitions = HashMap::new();
                for c in chunks_table.scan_all_rows()? {
                    let c = c?;
                    if c.get_row().active()
                        && c.get_row()
                            .created_at()
                            .as_ref()
                            .map(|created_at| {
                                now.signed_duration_since(created_at.clone()).num_seconds()
                                    >= seconds_ago
                            })
                            .unwrap_or(false)
                    {
                        partitions
                            .entry(c.get_row().get_partition_id())
                            .or_insert(vec![])
                            .push(c);
                    }
                }

                let partitions_table = PartitionRocksTable::new(db_ref.clone());

                let mut result = Vec::new();
                for (id, mut chunks) in partitions {
                    if partitions_table.get_row(id)?.is_none() {
                        result.append(&mut chunks);
                    }
                }

                Ok(result)
            },
        )
        .await
    }

    fn index_table(&self) -> IndexMetaStoreTable {
        IndexMetaStoreTable {
            rocks_meta_store: self.store.clone(),
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_index(
        &self,
        schema_name: String,
        table_name: String,
        index_def: IndexDef,
    ) -> Result<IdRow<Index>, CubeError> {
        self.write_operation("create_index", move |db_ref, batch_pipe| {
            let rocks_index = IndexRocksTable::new(db_ref.clone());
            let rocks_partition = PartitionRocksTable::new(db_ref.clone());
            let rocks_table = TableRocksTable::new(db_ref.clone());
            let rocks_schema = SchemaRocksTable::new(db_ref.clone());

            let table = RocksMetaStore::get_table_by_name(
                schema_name,
                table_name,
                rocks_table,
                rocks_schema,
            )?;

            if *table.get_row().has_data() {
                return Err(CubeError::user(format!(
                    "Can't create '{}' index because '{}' table already has data",
                    index_def.name,
                    table.get_row().get_table_name()
                )));
            }

            Ok(RocksMetaStore::add_index(
                batch_pipe,
                &rocks_index,
                &rocks_partition,
                table.get_row().get_columns(),
                &table,
                None,
                &[],
                index_def,
            )?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_default_index(&self, table_id: u64) -> Result<IdRow<Index>, CubeError> {
        self.read_operation("get_default_index", move |db_ref| {
            get_default_index_impl(db_ref, table_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_table_indexes(&self, table_id: u64) -> Result<Vec<IdRow<Index>>, CubeError> {
        self.read_operation("get_table_indexes", move |db_ref| {
            let index_table = IndexRocksTable::new(db_ref);
            Ok(index_table
                .get_rows_by_index(&IndexIndexKey::TableId(table_id), &IndexRocksIndex::TableID)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_table_indexes_out_of_queue(
        &self,
        table_id: u64,
    ) -> Result<Vec<IdRow<Index>>, CubeError> {
        self.read_operation_out_of_queue("get_table_indexes_out_of_queue", move |db_ref| {
            let index_table = IndexRocksTable::new(db_ref);
            Ok(index_table
                .get_rows_by_index(&IndexIndexKey::TableId(table_id), &IndexRocksIndex::TableID)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_active_partitions_by_index_id(
        &self,
        index_id: u64,
    ) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue("get_active_partitions_by_index_id", move |db_ref| {
            let rocks_partition = PartitionRocksTable::new(db_ref);
            // TODO iterate over range
            Ok(rocks_partition
                .get_rows_by_index(
                    &PartitionIndexKey::ByIndexId(index_id),
                    &PartitionRocksIndex::IndexId,
                )?
                .into_iter()
                .filter(|r| r.get_row().active)
                .collect::<Vec<_>>())
        })
        .await
    }

    async fn get_active_partitions_for_indexes(
        &self,
        index_ids: Vec<u64>,
    ) -> Result<Vec<Vec<IdRow<Partition>>>, CubeError> {
        self.read_operation_out_of_queue("get_active_partitions_for_indexes", move |db_ref| {
            let rocks_partition = PartitionRocksTable::new(db_ref);
            let mut result = Vec::with_capacity(index_ids.len());
            for index_id in index_ids {
                let partitions = rocks_partition
                    .get_rows_by_index(
                        &PartitionIndexKey::ByIndexId(index_id),
                        &PartitionRocksIndex::IndexId,
                    )?
                    .into_iter()
                    .filter(|r| r.get_row().active)
                    .collect::<Vec<_>>();
                result.push(partitions);
            }
            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_index(&self, index_id: u64) -> Result<IdRow<Index>, CubeError> {
        self.read_operation("get_index", move |db_ref| {
            IndexRocksTable::new(db_ref).get_row_or_not_found(index_id)
        })
        .await
    }

    async fn get_index_with_active_partitions_out_of_queue(
        &self,
        index_id: u64,
    ) -> Result<(IdRow<Index>, Vec<IdRow<Partition>>), CubeError> {
        self.read_operation_out_of_queue(
            "get_index_with_active_partitions_out_of_queue",
            move |db_ref| {
                let index = IndexRocksTable::new(db_ref.clone()).get_row_or_not_found(index_id)?;
                let rocks_partition = PartitionRocksTable::new(db_ref);

                let partitions = rocks_partition
                    .get_rows_by_index(
                        &PartitionIndexKey::ByIndexId(index.get_id()),
                        &PartitionRocksIndex::IndexId,
                    )?
                    .into_iter()
                    .filter(|r| r.get_row().active)
                    .collect::<Vec<_>>();

                Ok((index, partitions))
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_partitioned_index(
        &self,
        schema: String,
        name: String,
        key_columns: Vec<Column>,
        if_not_exists: bool,
    ) -> Result<IdRow<MultiIndex>, CubeError> {
        self.write_operation("create_partitioned_index", move |db, pipe| {
            let mindexes = MultiIndexRocksTable::new(db.clone());
            let mpartitions = MultiPartitionRocksTable::new(db.clone());
            let schemas = SchemaRocksTable::new(db.clone());
            let schema_id = schemas
                .get_single_row_by_index(&schema, &SchemaRocksIndex::Name)?
                .id;
            if if_not_exists {
                let mut existing = mindexes.get_rows_by_index(
                    &MultiIndexIndexKey::ByName(schema_id, name.clone()),
                    &MultiIndexRocksIndex::ByName,
                )?;
                if !existing.is_empty() {
                    return Ok(existing.remove(0));
                }
            }
            let r = mindexes.insert(MultiIndex::new(schema_id, name, key_columns), pipe)?;
            mpartitions.insert(MultiPartition::new_root(r.id), pipe)?;
            Ok(r)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn drop_partitioned_index(&self, schema: String, name: String) -> Result<(), CubeError> {
        self.write_operation("drop_partitioned_index", move |db, pipe| {
            let schema_id = SchemaRocksTable::new(db.clone())
                .get_single_row_by_index(&schema, &SchemaRocksIndex::Name)?
                .id;

            let multi_index_t = MultiIndexRocksTable::new(db.clone());
            let multi_index_id = multi_index_t
                .get_single_row_by_index(
                    &MultiIndexIndexKey::ByName(schema_id, name),
                    &MultiIndexRocksIndex::ByName,
                )?
                .id;
            multi_index_t.delete(multi_index_id, pipe)?;

            let index_t = IndexRocksTable::new(db.clone());
            let indexes = index_t.get_row_ids_by_index(
                &IndexIndexKey::MultiIndexId(Some(multi_index_id)),
                &IndexRocksIndex::MultiIndexId,
            )?;
            for index in indexes {
                RocksMetaStore::drop_index(db.clone(), pipe, index, false)?;
            }

            let multi_part_t = MultiPartitionRocksTable::new(db.clone());
            let multi_partitions = multi_part_t.get_row_ids_by_index(
                &MultiPartitionIndexKey::ByMultiIndexId(multi_index_id),
                &MultiPartitionRocksIndex::ByMultiIndexId,
            )?;
            for mp in multi_partitions {
                multi_part_t.delete(mp, pipe)?;
            }

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_active_partitions_and_chunks_by_index_id_for_select(
        &self,
        index_id: Vec<u64>,
    ) -> Result<Vec<Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>>, CubeError> {
        self.read_operation_out_of_queue(
            "get_active_partitions_and_chunks_by_index_id_for_select",
            move |db_ref| {
                let rocks_chunk = ChunkRocksTable::new(db_ref.clone());
                let rocks_partition = PartitionRocksTable::new(db_ref);

                let mut results = Vec::with_capacity(index_id.len());
                for index_id in index_id {
                    let mut processed = HashSet::new();
                    let mut partitions = Vec::new();
                    let mut add_with_parents = |mut p: u64| -> Result<(), CubeError> {
                        loop {
                            if !processed.insert(p) {
                                break;
                            }
                            let r = rocks_partition.get_row_or_not_found(p)?;
                            let parent = r.row.parent_partition_id().clone();
                            partitions.push((r, Vec::new()));
                            match parent {
                                None => break,
                                Some(parent) => p = parent,
                            }
                        }
                        Ok(())
                    };
                    // TODO iterate over range.
                    for p in rocks_partition.get_row_ids_by_index(
                        &PartitionIndexKey::ByIndexId(index_id),
                        &PartitionRocksIndex::IndexId,
                    )? {
                        add_with_parents(p)?;
                    }

                    for (p, chunks) in &mut partitions {
                        *chunks = Self::chunks_by_partition(p.id, &rocks_chunk, false)?;
                    }
                    results.push(partitions)
                }
                Ok(results)
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_warmup_partitions(
        &self,
    ) -> Result<Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>, CubeError> {
        self.read_operation_out_of_queue("get_warmup_partitions", |db| {
            // Do full scan, likely only a small number chunks and partitions are inactive.
            let mut partition_to_chunks = HashMap::new();
            for c in ChunkRocksTable::new(db.clone()).table_scan(db.snapshot)? {
                let c = c?;
                if !c.row.active() {
                    continue;
                }
                partition_to_chunks
                    .entry(c.row.partition_id)
                    .or_insert(Vec::new())
                    .push(c.clone())
            }

            let mut partitions = Vec::new();
            for p in PartitionRocksTable::new(db.clone()).table_scan(db.snapshot)? {
                let p = p?;
                if p.row.is_active() {
                    let mut chunks = Vec::new();
                    chunks.extend(partition_to_chunks.entry(p.id).or_default().iter().cloned());
                    if let Some(parent_id) = p.row.parent_partition_id {
                        chunks.extend(
                            partition_to_chunks
                                .entry(parent_id)
                                .or_default()
                                .iter()
                                .cloned(),
                        );
                    }
                    partitions.push((p, chunks));
                }
            }
            Ok(partitions)
        })
        .await
    }
    async fn get_all_filenames(&self) -> Result<Vec<String>, CubeError> {
        self.read_operation_out_of_queue("get_all_filenames", |db| {
            let mut filenames = Vec::new();
            for c in ChunkRocksTable::new(db.clone()).table_scan(db.snapshot)? {
                let c = c?;
                if !c.row.in_memory {
                    filenames.push(c.row.get_full_name(c.id));
                }
            }

            for p in PartitionRocksTable::new(db.clone()).table_scan(db.snapshot)? {
                let p = p?;
                if p.row.active || p.row.main_table_row_count == 0 {
                    //maint_table_row_count == 0 means that partition is just created
                    filenames.push(partition_file_name(p.id, p.row.suffix()));
                }
            }
            Ok(filenames)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_chunk(
        &self,
        partition_id: u64,
        row_count: usize,
        min: Option<Row>,
        max: Option<Row>,
        in_memory: bool,
    ) -> Result<IdRow<Chunk>, CubeError> {
        self.write_operation("write_operation", move |db_ref, batch_pipe| {
            let rocks_chunk = ChunkRocksTable::new(db_ref.clone());

            let chunk = Chunk::new(partition_id, row_count, min, max, in_memory);
            let id_row = rocks_chunk.insert(chunk, batch_pipe)?;

            Ok(id_row)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn insert_chunks(&self, chunks: Vec<Chunk>) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.write_operation("insert_chunks", move |db_ref, batch_pipe| {
            let rocks_chunk = ChunkRocksTable::new(db_ref.clone());
            let mut result = Vec::with_capacity(chunks.len());

            for chunk in chunks.into_iter() {
                let id_row = rocks_chunk.insert(chunk, batch_pipe)?;
                result.push(id_row);
            }

            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_chunk(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError> {
        self.read_operation("get_chunk", move |db_ref| {
            ChunkRocksTable::new(db_ref).get_row_or_not_found(chunk_id)
        })
        .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_chunks_out_of_queue(&self, ids: Vec<u64>) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.read_operation_out_of_queue("get_chunks_out_of_queue", move |db| {
            let db = ChunkRocksTable::new(db.clone());
            let mut res = Vec::with_capacity(ids.len());
            for id in ids.into_iter() {
                if let Some(chunk) = db.get_row(id)? {
                    res.push(chunk);
                }
            }
            Ok(res)
        })
        .await
    }
    async fn get_partitions_out_of_queue(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<IdRow<Partition>>, CubeError> {
        self.read_operation_out_of_queue("get_partitions_out_of_queue", move |db| {
            let db = PartitionRocksTable::new(db.clone());
            let mut res = Vec::with_capacity(ids.len());
            for id in ids.into_iter() {
                if let Some(partition) = db.get_row(id)? {
                    res.push(partition);
                }
            }
            Ok(res)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_chunks_by_partition(
        &self,
        partition_id: u64,
        include_inactive: bool,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.read_operation("get_chunks_by_partition", move |db| {
            Self::chunks_by_partition(partition_id, &ChunkRocksTable::new(db), include_inactive)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_chunks_by_partition_out_of_queue(
        &self,
        partition_id: u64,
        include_inactive: bool,
    ) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.read_operation_out_of_queue("read_operation_out_of_queue", move |db| {
            Self::chunks_by_partition(partition_id, &ChunkRocksTable::new(db), include_inactive)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn chunk_uploaded(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError> {
        self.write_operation("chunk_uploaded", move |db_ref, batch_pipe| {
            let table = ChunkRocksTable::new(db_ref.clone());
            let row = table.get_row_or_not_found(chunk_id)?;
            let id_row = table.update(
                chunk_id,
                row.get_row().set_uploaded(true),
                row.get_row(),
                batch_pipe,
            )?;

            Ok(id_row)
        })
        .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn chunk_update_last_inserted(
        &self,
        chunk_ids: Vec<u64>,
        last_inserted_at: Option<DateTime<Utc>>,
    ) -> Result<(), CubeError> {
        self.write_operation("chunk_update_last_inserted", move |db_ref, batch_pipe| {
            let table = ChunkRocksTable::new(db_ref.clone());
            for chunk_id in chunk_ids {
                let row = table.get_row_or_not_found(chunk_id)?;
                table.update(
                    chunk_id,
                    row.get_row().set_oldest_insert_at(last_inserted_at),
                    row.get_row(),
                    batch_pipe,
                )?;
            }

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn deactivate_chunk(&self, chunk_id: u64) -> Result<(), CubeError> {
        self.write_operation("deactivate_chunk", move |db_ref, batch_pipe| {
            ChunkRocksTable::new(db_ref.clone()).update_with_fn(
                chunk_id,
                |row| row.deactivate(),
                batch_pipe,
            )?;
            Ok(())
        })
        .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn deactivate_chunks(&self, chunk_ids: Vec<u64>) -> Result<(), CubeError> {
        self.write_operation("deactivate_chunks", move |db_ref, batch_pipe| {
            let table = ChunkRocksTable::new(db_ref.clone());
            for chunk_id in chunk_ids {
                table.update_with_fn(chunk_id, |row| row.deactivate(), batch_pipe)?;
            }
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn activate_chunks(
        &self,
        table_id: u64,
        uploaded_chunk_ids: Vec<(u64, Option<u64>)>,
        replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError> {
        trace!(
            "Activating chunks ({})",
            uploaded_chunk_ids.iter().map(|(id, _)| id).join(", ")
        );
        self.write_operation("activate_chunks", move |db, pipe| {
            TableRocksTable::new(db.clone()).update_with_fn(
                table_id,
                |t| t.update_has_data(true),
                pipe,
            )?;
            let (_, partition_rows) = Self::activate_chunks_impl(
                db.clone(),
                pipe,
                &uploaded_chunk_ids,
                replay_handle_id,
            )?;
            let partition = PartitionRocksTable::new(db.clone());
            let mut mpartition_rows = HashMap::new();
            for (p, rows) in partition_rows {
                if let Some(mp) = partition.get_row_or_not_found(p)?.row.multi_partition_id {
                    *mpartition_rows.entry(mp).or_default() += rows;
                }
            }
            let mpartition = MultiPartitionRocksTable::new(db.clone());
            for (mp, rows) in mpartition_rows {
                mpartition.update_with_fn(mp, |p| p.add_rows(rows), pipe)?;
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn swap_chunks(
        &self,
        deactivate_ids: Vec<u64>,
        uploaded_ids_and_sizes: Vec<(u64, Option<u64>)>,
        new_replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError> {
        if uploaded_ids_and_sizes.is_empty() {
            return Err(CubeError::internal(format!(
                "Can't swap chunks: {:?} to {:?} empty",
                deactivate_ids, uploaded_ids_and_sizes
            )));
        }
        self.write_operation("swap_chunks", move |db_ref, batch_pipe| {
            RocksMetaStore::swap_chunks_impl(
                deactivate_ids,
                uploaded_ids_and_sizes,
                db_ref,
                batch_pipe,
                true,
                new_replay_handle_id,
            )
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn swap_chunks_without_check(
        &self,
        deactivate_ids: Vec<u64>,
        uploaded_ids_and_sizes: Vec<(u64, Option<u64>)>,
        new_replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError> {
        if uploaded_ids_and_sizes.is_empty() {
            return Err(CubeError::internal(format!(
                "Can't swap chunks: {:?} to {:?} empty",
                deactivate_ids, uploaded_ids_and_sizes
            )));
        }
        self.write_operation("swap_chunks_without_check", move |db_ref, batch_pipe| {
            RocksMetaStore::swap_chunks_impl(
                deactivate_ids,
                uploaded_ids_and_sizes,
                db_ref,
                batch_pipe,
                false,
                new_replay_handle_id,
            )
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn deactivate_chunks_without_check(
        &self,
        deactivate_ids: Vec<u64>,
    ) -> Result<(), CubeError> {
        self.write_operation(
            "deactivate_chunks_without_check",
            move |db_ref, batch_pipe| {
                RocksMetaStore::swap_chunks_impl(
                    deactivate_ids,
                    Vec::new(),
                    db_ref,
                    batch_pipe,
                    false,
                    None,
                )
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_chunk(&self, chunk_id: u64) -> Result<IdRow<Chunk>, CubeError> {
        self.write_operation("delete_chunk", move |db_ref, batch_pipe| {
            let chunks = ChunkRocksTable::new(db_ref.clone());
            let chunk = chunks.get_row_or_not_found(chunk_id)?;

            if chunk.get_row().active() {
                return Err(CubeError::internal(format!(
                    "Can't remove active chunk #{}. It should be deactivated first",
                    chunk_id
                )));
            }
            Ok(chunks.delete(chunk_id, batch_pipe)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_chunks_without_checks(&self, chunk_ids: Vec<u64>) -> Result<(), CubeError> {
        self.write_operation("delete_chunks_without_checks", move |db_ref, batch_pipe| {
            let chunks = ChunkRocksTable::new(db_ref.clone());
            for id in chunk_ids {
                chunks.delete(id, batch_pipe)?;
            }

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    // The scheduler's periodic chunk sweep is the only regular full chunk scan on every
    // deployment, so it also reports the metastore chunk gauges.
    async fn all_inactive_chunks(&self) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        let config = self.store.config.clone();
        let (res, stats, node_by_partition) = self
            .read_operation_out_of_queue("all_inactive_chunks", move |db_ref| {
                let table = ChunkRocksTable::new(db_ref.clone());
                let mut res = Vec::new();
                let mut stats = ChunkStats::default();
                for c in table.scan_all_rows()? {
                    let c = c?;
                    stats.observe(&c);
                    if !c.get_row().active() && c.get_row().uploaded() {
                        res.push(c);
                    }
                }
                let partitions = PartitionRocksTable::new(db_ref);
                let mut node_by_partition = HashMap::new();
                for id in stats.active_in_memory_by_partition.keys() {
                    if let Some(p) = partitions.get_row(*id)? {
                        node_by_partition.insert(*id, node_name_by_partition(config.as_ref(), &p));
                    }
                }
                Ok((res, stats, node_by_partition))
            })
            .await?;
        stats.report(&node_by_partition);
        Ok(res)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_inactive_not_uploaded_chunks(&self) -> Result<Vec<IdRow<Chunk>>, CubeError> {
        self.read_operation_out_of_queue("read_operation_out_of_queue", move |db_ref| {
            let table = ChunkRocksTable::new(db_ref);

            let mut res = Vec::new();

            for c in table.scan_all_rows()? {
                let c = c?;
                if !c.get_row().active() && !c.get_row().uploaded() {
                    res.push(c);
                }
            }

            Ok(res)
        })
        .await
    }

    fn chunks_table(&self) -> ChunkMetaStoreTable {
        ChunkMetaStoreTable {
            rocks_meta_store: self.store.clone(),
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_wal(&self, table_id: u64, row_count: usize) -> Result<IdRow<WAL>, CubeError> {
        self.write_operation("create_wal", move |db_ref, batch_pipe| {
            let rocks_wal = WALRocksTable::new(db_ref.clone());
            TableRocksTable::new(db_ref.clone()).update_with_fn(
                table_id,
                |t| t.update_has_data(true),
                batch_pipe,
            )?;

            let wal = WAL::new(table_id, row_count);
            let id_row = rocks_wal.insert(wal, batch_pipe)?;

            Ok(id_row)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_wal(&self, wal_id: u64) -> Result<IdRow<WAL>, CubeError> {
        self.read_operation("get_wal", move |db_ref| {
            WALRocksTable::new(db_ref).get_row_or_not_found(wal_id)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_wals_for_table(&self, table_id: u64) -> Result<Vec<IdRow<WAL>>, CubeError> {
        self.read_operation("get_wals_for_table", move |db_ref| {
            WALRocksTable::new(db_ref)
                .get_rows_by_index(&WALIndexKey::ByTable(table_id), &WALRocksIndex::TableID)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_wal(&self, wal_id: u64) -> Result<(), CubeError> {
        self.write_operation("delete_wal", move |db_ref, batch_pipe| {
            WALRocksTable::new(db_ref.clone()).delete(wal_id, batch_pipe)?;
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn wal_uploaded(&self, wal_id: u64) -> Result<IdRow<WAL>, CubeError> {
        self.write_operation("wal_uploaded", move |db_ref, batch_pipe| {
            let table = WALRocksTable::new(db_ref.clone());
            let row = table.get_row_or_not_found(wal_id)?;
            let id_row = table.update(
                wal_id,
                row.get_row().set_uploaded(true),
                row.get_row(),
                batch_pipe,
            )?;

            Ok(id_row)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_jobs(&self) -> Result<Vec<IdRow<Job>>, CubeError> {
        self.read_operation_out_of_queue("all_jobs", move |db_ref| {
            Ok(JobRocksTable::new(db_ref).all_rows()?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn in_flight_import_jobs_by_node(&self) -> Result<HashMap<String, u64>, CubeError> {
        self.read_operation_out_of_queue("in_flight_import_jobs_by_node", move |db_ref| {
            let jobs_table = JobRocksTable::new(db_ref);
            let mut counts: HashMap<String, u64> = HashMap::new();
            for job in jobs_table.scan_all_rows()? {
                let job = job?;
                if !job.get_row().is_csv_import() {
                    continue;
                }
                match job.get_row().status() {
                    JobStatus::Scheduled(node) | JobStatus::ProcessingBy(node) => {
                        *counts.entry(node.to_string()).or_insert(0) += 1;
                    }
                    _ => {}
                }
            }
            Ok(counts)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn add_job(&self, job: Job) -> Result<Option<IdRow<Job>>, CubeError> {
        let result = self
            .write_operation("add_job", move |db_ref, batch_pipe| {
                // Unknown is a read-time fallback for variants written by a newer binary;
                // this binary must never create one (the cleanup sweep would delete it).
                debug_assert!(
                    !matches!(job.job_type(), JobType::Unknown),
                    "refusing to add a job with an unknown type"
                );
                let table = JobRocksTable::new(db_ref.clone());

                let result = table.get_row_ids_by_index(
                    &JobIndexKey::RowReference(job.row_reference().clone(), job.job_type().clone()),
                    &JobRocksIndex::RowReference,
                )?;
                if result.len() > 0 {
                    return Ok(None);
                }

                let id_row = table.insert(job, batch_pipe)?;

                Ok(Some(id_row))
            })
            .await;
        if let Ok(Some(job)) = &result {
            app_metrics::JOBS_SCHEDULED.add_with_tags(
                1,
                Some(&vec![format!(
                    "job_type:{}",
                    job.get_row().job_type().name()
                )]),
            );
        }
        result
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_job(&self, job_id: u64) -> Result<IdRow<Job>, CubeError> {
        self.read_operation("get_job", move |db_ref| {
            Ok(JobRocksTable::new(db_ref).get_row_or_not_found(job_id)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_job_by_ref(
        &self,
        row_reference: RowKey,
        job_type: JobType,
    ) -> Result<Option<IdRow<Job>>, CubeError> {
        self.read_operation("get_job_by_ref", move |db_ref| {
            let jobs_table = JobRocksTable::new(db_ref);
            let result = jobs_table.get_rows_by_index(
                &JobIndexKey::RowReference(row_reference, job_type),
                &JobRocksIndex::RowReference,
            )?;
            Ok(result.into_iter().next())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn has_active_jobs_by_ref(
        &self,
        row_reference: RowKey,
        job_types: Vec<JobType>,
    ) -> Result<bool, CubeError> {
        self.read_operation("has_active_jobs_by_ref", move |db_ref| {
            let jobs_table = JobRocksTable::new(db_ref);
            for job_type in job_types {
                let jobs = jobs_table.get_rows_by_index(
                    &JobIndexKey::RowReference(row_reference.clone(), job_type),
                    &JobRocksIndex::RowReference,
                )?;
                if jobs.iter().any(|j| {
                    matches!(
                        j.get_row().status(),
                        JobStatus::Scheduled(_) | JobStatus::ProcessingBy(_)
                    )
                }) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_orphaned_jobs(
        &self,
        orphaned_timeout: Duration,
    ) -> Result<Vec<IdRow<Job>>, CubeError> {
        let duration = chrono::Duration::from_std(orphaned_timeout).unwrap();
        self.read_operation_out_of_queue("get_orphaned_jobs", move |db_ref| {
            let jobs_table = JobRocksTable::new(db_ref);
            let time = Utc::now();
            let all_jobs = jobs_table.all_rows()?;
            report_job_counts(&all_jobs);
            let orphaned_jobs = all_jobs
                .into_iter()
                .filter(|j| {
                    if let JobStatus::Scheduled(_) = j.get_row().status() {
                        return false;
                    }
                    let duration1 =
                        time.signed_duration_since(j.get_row().last_heart_beat().clone());
                    duration1 > duration
                })
                .collect::<Vec<_>>();
            Ok(orphaned_jobs)
        })
        .await
    }

    async fn get_jobs_on_non_exists_nodes(&self) -> Result<Vec<IdRow<Job>>, CubeError> {
        let workers = if self.store.config.select_workers().is_empty() {
            vec![self.store.config.server_name().clone()]
        } else {
            self.store.config.select_workers().clone()
        };
        let nodes = workers
            .iter()
            .map(|s| s.to_string())
            .collect::<HashSet<_>>();
        self.read_operation_out_of_queue("get_orphaned_jobs", move |db_ref| {
            let jobs_table = JobRocksTable::new(db_ref);
            let all_jobs = jobs_table
                .all_rows()?
                .into_iter()
                .filter(|j| match j.get_row().status() {
                    JobStatus::Scheduled(node) | JobStatus::ProcessingBy(node) => {
                        !nodes.contains(node)
                    }
                    _ => false,
                })
                .collect::<Vec<_>>();
            Ok(all_jobs)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_job(&self, job_id: u64) -> Result<IdRow<Job>, CubeError> {
        let job = self
            .write_operation("delete_job", move |db_ref, batch_pipe| {
                Ok(JobRocksTable::new(db_ref.clone()).delete(job_id, batch_pipe)?)
            })
            .await;
        self.job_tables.lock().unwrap().remove(&job_id);
        job
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_unknown_jobs(&self) -> Result<u64, CubeError> {
        // Cheap gate so the common steady state (no unknown jobs) doesn't take the
        // single-writer queue every reconcile tick: scan out of queue first.
        let has_unknown = self
            .read_operation_out_of_queue("scan_unknown_jobs", move |db_ref| {
                Ok(JobRocksTable::new(db_ref)
                    .all_rows()?
                    .into_iter()
                    .any(|j| matches!(j.get_row().job_type(), JobType::Unknown)))
            })
            .await?;
        if !has_unknown {
            return Ok(0);
        }

        self.write_operation("delete_unknown_jobs", move |db_ref, batch_pipe| {
            let table = JobRocksTable::new(db_ref);
            let unknown = table
                .all_rows()?
                .into_iter()
                .filter(|j| matches!(j.get_row().job_type(), JobType::Unknown))
                .collect::<Vec<_>>();
            if unknown.is_empty() {
                return Ok(0);
            }
            for job in unknown.iter() {
                log::warn!(
                    "Removing job {} with an unknown type (written by a newer CubeStore version): {:?}",
                    job.get_id(),
                    job.get_row()
                );
                table.delete(job.get_id(), batch_pipe)?;
            }
            // delete() recomputes the RowReference index key from the row's job_type,
            // which we read as Unknown — but the stored key was written by a newer
            // binary over the real variant, so that delete leaves the original
            // (unique) index entry dangling. Rebuild it in the same write so the
            // cleanup commits atomically and a later upgrade never sees a phantom job.
            let index: Box<dyn BaseRocksSecondaryIndex<Job>> =
                Box::new(JobRocksIndex::RowReference);
            table.rebuild_index(&index)?;
            Ok(unknown.len() as u64)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn start_processing_job(
        &self,
        server_name: String,
        pool: JobRunnerPool,
    ) -> Result<Option<IdRow<Job>>, CubeError> {
        let order_by_table = self.store.config.job_order_by_table_enabled();
        let compactions_first =
            crate::store::compaction::deferred_table_build(self.store.config.as_ref());
        let job_tables = self.job_tables.clone();
        // Past the create-table deadline a table can no longer become ready, so boosting its jobs
        // further would only delay everyone else.
        let max_table_boost =
            chrono::Duration::seconds(self.store.config.create_table_timeout().as_secs() as i64);
        self.write_operation("start_processing_job", move |db_ref, batch_pipe| {
            let table = JobRocksTable::new(db_ref.clone());
            let candidates = table
                .get_rows_by_index(
                    &JobIndexKey::ScheduledByShard(Some(server_name.to_string())),
                    &JobRocksIndex::ByShard,
                )?
                .into_iter()
                // Jobs with an unknown type were written by a newer binary; this
                // worker can't run them. Skip silently here — they are reported and
                // removed by the scheduler's cleanup_unknown_jobs sweep.
                .filter(|j| !matches!(j.get_row().job_type(), JobType::Unknown))
                .filter(|j| j.get_row().matches_pool(pool));
            let next_job = if order_by_table {
                let mut job_tables = job_tables.lock().unwrap();
                let mut arrival = JobArrival::new(db_ref, &mut job_tables, max_table_boost);
                let jobs = candidates
                    .map(|j| Ok((arrival.of(&j)?, j)))
                    .collect::<Result<Vec<_>, CubeError>>()?;
                pick_job_by_arrival(jobs, compactions_first)
            } else {
                //We use min_by instead of the max_by because of min_by returns the first element
                //if priority is equal while max_by returns the last element
                candidates.min_by(|a, b| b.get_row().priority().cmp(&a.get_row().priority()))
            };

            if let Some(job) = next_job {
                if let JobStatus::ProcessingBy(node) = job.get_row().status() {
                    return Err(CubeError::internal(format!(
                        "Job {:?} is already processing by {}",
                        job, node
                    )));
                }
                Ok(Some(table.update_with_fn(
                    job.get_id(),
                    |row| row.start_processing(server_name),
                    batch_pipe,
                )?))
            } else {
                Ok(None)
            }
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_heart_beat(&self, job_id: u64) -> Result<IdRow<Job>, CubeError> {
        self.write_operation("update_heart_beat", move |db_ref, batch_pipe| {
            Ok(JobRocksTable::new(db_ref).update_with_fn(
                job_id,
                |row| row.update_heart_beat(),
                batch_pipe,
            )?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_status(&self, job_id: u64, status: JobStatus) -> Result<IdRow<Job>, CubeError> {
        self.write_operation("update_status", move |db_ref, batch_pipe| {
            Ok(JobRocksTable::new(db_ref).update_with_fn(
                job_id,
                |row| row.update_status(status),
                batch_pipe,
            )?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_all_jobs(&self) -> Result<Vec<IdRow<Job>>, CubeError> {
        let jobs = self
            .write_operation("delete_all_jobs", move |db_ref, batch_pipe| {
                let jobs_table = JobRocksTable::new(db_ref);
                let all_jobs = jobs_table.all_rows()?;
                for job in all_jobs.iter() {
                    jobs_table.delete(job.get_id(), batch_pipe)?;
                }
                Ok(all_jobs)
            })
            .await;
        self.job_tables.lock().unwrap().clear();
        jobs
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_or_update_source(
        &self,
        name: String,
        credentials: SourceCredentials,
    ) -> Result<IdRow<Source>, CubeError> {
        self.write_operation("create_or_update_source", move |db_ref, batch_pipe| {
            let table = SourceRocksTable::new(db_ref.clone());

            let source = Source::new(name.to_string(), credentials);

            let row = table.get_single_row_by_index(
                &SourceIndexKey::Name(name.to_string()),
                &SourceRocksIndex::Name,
            );

            if row.is_err() {
                let id_row = table.insert(source, batch_pipe)?;
                Ok(id_row)
            } else {
                let updated = table.update_with_fn(row?.get_id(), |_| source, batch_pipe)?;
                Ok(updated)
            }
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_source(&self, id: u64) -> Result<IdRow<Source>, CubeError> {
        self.read_operation("get_source", move |db_ref| {
            Ok(SourceRocksTable::new(db_ref).get_row_or_not_found(id)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_source_by_name(&self, name: String) -> Result<IdRow<Source>, CubeError> {
        self.read_operation("get_source_by_name", move |db_ref| {
            Ok(SourceRocksTable::new(db_ref)
                .get_single_row_by_index(&SourceIndexKey::Name(name), &SourceRocksIndex::Name)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn find_source_by_name(&self, name: String) -> Result<Option<IdRow<Source>>, CubeError> {
        self.read_operation("find_source_by_name", move |db_ref| {
            Ok(SourceRocksTable::new(db_ref).get_single_opt_row_by_index(
                &SourceIndexKey::Name(name),
                &SourceRocksIndex::Name,
            )?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_sources(&self) -> Result<Vec<IdRow<Source>>, CubeError> {
        self.read_operation("all_sources", move |db_ref| {
            Ok(SourceRocksTable::new(db_ref).all_rows()?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_source(&self, id: u64) -> Result<IdRow<Source>, CubeError> {
        self.write_operation("delete_source", move |db_ref, batch_pipe| {
            Ok(SourceRocksTable::new(db_ref.clone()).delete(id, batch_pipe)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn iceberg_namespaces(
        &self,
        catalog: String,
    ) -> Result<Vec<IdRow<IcebergNamespace>>, CubeError> {
        self.read_operation("iceberg_namespaces", move |db| {
            IcebergNamespaceRocksTable::new(db).get_rows_by_index(
                &IcebergNamespaceIndexKey::Catalog(catalog),
                &IcebergNamespaceRocksIndex::Catalog,
            )
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError> {
        self.read_operation("iceberg_namespace", move |db| {
            find_iceberg_namespace(&db, catalog, namespace)
        })
        .await
    }

    async fn check_iceberg_changes_are_saved(&self) -> Result<(), CubeError> {
        let last_change = self.iceberg_change_seq.load(Ordering::Acquire);
        if last_change <= self.saved_seq.load(Ordering::Acquire) {
            return Ok(());
        }
        self.save_iceberg_changes("an earlier one", false).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
        properties: BTreeMap<String, String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError> {
        self.iceberg_catalog_change("create_iceberg_namespace", move |db, batch| {
            if find_iceberg_namespace(&db, catalog.clone(), namespace.clone())?.is_ok() {
                return Ok(Err(IcebergCatalogError::NamespaceExists));
            }
            let row = IcebergNamespace::new(catalog, namespace, properties);
            IcebergNamespaceRocksTable::new(db)
                .insert(row, batch)
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
        properties: BTreeMap<String, String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError> {
        self.iceberg_catalog_change("update_iceberg_namespace", move |db, batch| {
            let row = match find_iceberg_namespace(&db, catalog, namespace)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            IcebergNamespaceRocksTable::new(db)
                .update_with_fn(row.get_id(), |r| r.with_properties(properties), batch)
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn drop_iceberg_namespace(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergNamespace>>, CubeError> {
        self.iceberg_catalog_change("drop_iceberg_namespace", move |db, batch| {
            let row = match find_iceberg_namespace(&db, catalog.clone(), namespace.clone())? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            let namespaces = IcebergNamespaceRocksTable::new(db.clone());
            let has_children = namespaces
                .get_rows_by_index(
                    &IcebergNamespaceIndexKey::Catalog(catalog),
                    &IcebergNamespaceRocksIndex::Catalog,
                )?
                .iter()
                .map(|other| other.get_row().levels())
                .any(|other| other.len() > namespace.len() && other.starts_with(&namespace));
            let tables = IcebergTableRocksTable::new(db).get_rows_by_index(
                &IcebergTableIndexKey::NamespaceId(row.get_id()),
                &IcebergTableRocksIndex::NamespaceId,
            )?;
            if has_children || !tables.is_empty() {
                return Ok(Err(IcebergCatalogError::NamespaceNotEmpty));
            }
            namespaces.delete(row.get_id(), batch).map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn iceberg_tables(
        &self,
        catalog: String,
        namespace: Vec<String>,
    ) -> Result<IcebergCatalogResult<Vec<IdRow<IcebergTable>>>, CubeError> {
        self.read_operation("iceberg_tables", move |db| {
            let namespace = match find_iceberg_namespace(&db, catalog, namespace)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            IcebergTableRocksTable::new(db)
                .get_rows_by_index(
                    &IcebergTableIndexKey::NamespaceId(namespace.get_id()),
                    &IcebergTableRocksIndex::NamespaceId,
                )
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.read_operation("iceberg_table", move |db| {
            find_iceberg_table(&db, catalog, namespace, name)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn find_iceberg_tables(
        &self,
        catalog: String,
        names: Vec<(Vec<String>, String)>,
    ) -> Result<Vec<(Vec<String>, String)>, CubeError> {
        // Every query with a schema in it asks for this.
        self.read_operation_out_of_queue("find_iceberg_tables", move |db| {
            let namespaces = IcebergNamespaceRocksTable::new(db.clone()).get_rows_by_index(
                &IcebergNamespaceIndexKey::Catalog(catalog),
                &IcebergNamespaceRocksIndex::Catalog,
            )?;
            let namespaces = namespaces
                .iter()
                .map(|row| (row.get_row().levels(), row.get_id()))
                .collect::<HashMap<_, _>>();
            let tables = IcebergTableRocksTable::new(db);
            let mut found = Vec::new();
            for (namespace, name) in names {
                let Some(id) = namespaces.get(&namespace) else {
                    continue;
                };
                if find_iceberg_table_in(&tables, *id, &name)?.is_some() {
                    found.push((namespace, name));
                }
            }
            Ok(found)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.iceberg_catalog_change("create_iceberg_table", move |db, batch| {
            create_iceberg_relation(db, batch, catalog, namespace, |namespace_id| {
                IcebergTable::new(namespace_id, name, metadata_location)
            })
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_iceberg_view(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.iceberg_catalog_change("create_iceberg_view", move |db, batch| {
            create_iceberg_relation(db, batch, catalog, namespace, |namespace_id| {
                IcebergTable::new_view(namespace_id, name, metadata_location)
            })
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn commit_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        base_location: String,
        metadata_location: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.iceberg_catalog_change("commit_iceberg_table", move |db, batch| {
            let row = match find_iceberg_table(&db, catalog, namespace, name)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            let current = row.get_row().metadata_location();
            // The same request again, after its reply got lost.
            if *current == metadata_location {
                return Ok(Ok(row));
            }
            if *current != base_location {
                return Ok(Err(IcebergCatalogError::CommitConflict));
            }
            IcebergTableRocksTable::new(db)
                .update_with_fn(
                    row.get_id(),
                    |r| r.with_metadata_location(metadata_location),
                    batch,
                )
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
        new_namespace: Vec<String>,
        new_name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.iceberg_catalog_change("rename_iceberg_table", move |db, batch| {
            let row = match find_iceberg_table(&db, catalog.clone(), namespace, name)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            let new_namespace = match find_iceberg_namespace(&db, catalog, new_namespace)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            let tables = IcebergTableRocksTable::new(db);
            if find_iceberg_table_in(&tables, new_namespace.get_id(), &new_name)?.is_some() {
                return Ok(Err(IcebergCatalogError::TableExists));
            }
            tables
                .update_with_fn(
                    row.get_id(),
                    |r| r.renamed(new_namespace.get_id(), new_name),
                    batch,
                )
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn drop_iceberg_table(
        &self,
        catalog: String,
        namespace: Vec<String>,
        name: String,
    ) -> Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError> {
        self.iceberg_catalog_change("drop_iceberg_table", move |db, batch| {
            let row = match find_iceberg_table(&db, catalog, namespace, name)? {
                Ok(row) => row,
                Err(e) => return Ok(Err(e)),
            };
            IcebergTableRocksTable::new(db)
                .delete(row.get_id(), batch)
                .map(Ok)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn iceberg_stages(&self) -> Result<Vec<IdRow<IcebergStage>>, CubeError> {
        self.read_operation_out_of_queue("iceberg_stages", move |db| {
            IcebergStageRocksTable::new(db).all_rows()
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn find_iceberg_stages(
        &self,
        keys: Vec<String>,
    ) -> Result<Vec<IdRow<IcebergStage>>, CubeError> {
        self.read_operation_out_of_queue("find_iceberg_stages", move |db| {
            let stages = IcebergStageRocksTable::new(db);
            let mut found = Vec::new();
            for key in keys {
                found.extend(find_iceberg_stage(&stages, key)?);
            }
            Ok(found)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn find_iceberg_stage_parts(
        &self,
        steps: Vec<String>,
    ) -> Result<Vec<IdRow<IcebergStage>>, CubeError> {
        self.read_operation_out_of_queue("find_iceberg_stage_parts", move |db| {
            let stages = IcebergStageRocksTable::new(db);
            let mut found = Vec::new();
            for steps in steps {
                found.extend(find_iceberg_stage_parts(&stages, steps)?);
            }
            Ok(found)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn put_iceberg_stage(&self, stage: IcebergStage) -> Result<(), CubeError> {
        self.write_operation("put_iceberg_stage", move |db, batch| {
            let stages = IcebergStageRocksTable::new(db);
            if let Some(steps) = stage.steps() {
                let parts = stage.parts().iter().collect::<HashSet<_>>();
                for old in find_iceberg_stage_parts(&stages, steps.clone())? {
                    let is_covered = old.get_row().parts().iter().all(|p| parts.contains(p));
                    if is_covered && old.get_row().key() != stage.key() {
                        stages.delete(old.get_id(), batch)?;
                    }
                }
            }
            match find_iceberg_stage(&stages, stage.key().clone())? {
                Some(row) => stages.update_with_fn(row.get_id(), |_| stage.clone(), batch)?,
                None => stages.insert(stage, batch)?,
            };
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn use_iceberg_stages(
        &self,
        ids: Vec<u64>,
        used_at: DateTime<Utc>,
    ) -> Result<(), CubeError> {
        self.write_operation("use_iceberg_stages", move |db, batch| {
            let stages = IcebergStageRocksTable::new(db);
            for id in ids {
                // It may be deleted by now.
                if stages.get_row(id)?.is_some() {
                    stages.update_with_fn(id, |stage| stage.with_used_at(used_at), batch)?;
                }
            }
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_iceberg_stages(&self, ids: Vec<u64>) -> Result<(), CubeError> {
        self.write_operation("delete_iceberg_stages", move |db, batch| {
            let stages = IcebergStageRocksTable::new(db);
            for id in ids {
                if stages.get_row(id)?.is_some() {
                    stages.delete(id, batch)?;
                }
            }
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_replay_handle(
        &self,
        table_id: u64,
        location_index: usize,
        seq_pointer: SeqPointer,
    ) -> Result<IdRow<ReplayHandle>, CubeError> {
        self.write_operation("create_replay_handle", move |db_ref, batch_pipe| {
            let tables_table = TableRocksTable::new(db_ref.clone());
            let table = tables_table.get_row_or_not_found(table_id)?;
            let handle = ReplayHandle::new(&table, location_index, seq_pointer)?;
            Ok(ReplayHandleRocksTable::new(db_ref.clone()).insert(handle, batch_pipe)?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_replay_handle_from_seq_pointers(
        &self,
        table_id: u64,
        seq_pointers: Option<Vec<Option<SeqPointer>>>,
    ) -> Result<IdRow<ReplayHandle>, CubeError> {
        self.write_operation(
            "create_replay_handle_from_seq_pointers",
            move |db_ref, batch_pipe| {
                let table = TableRocksTable::new(db_ref.clone()).get_row_or_not_found(table_id)?;
                validate_seq_pointers_by_location(&table, &seq_pointers)?;
                let handle = ReplayHandle::new_from_seq_pointers(table_id, seq_pointers);
                Ok(ReplayHandleRocksTable::new(db_ref.clone()).insert(handle, batch_pipe)?)
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_replay_handles_by_table(
        &self,
        table_id: u64,
    ) -> Result<Vec<IdRow<ReplayHandle>>, CubeError> {
        self.read_operation_out_of_queue("read_operation_out_of_queue", move |db_ref| {
            Ok(ReplayHandleRocksTable::new(db_ref).get_rows_by_index(
                &ReplayHandleIndexKey::ByTableId(table_id),
                &ReplayHandleRocksIndex::ByTableId,
            )?)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_replay_handles_by_ids(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<IdRow<ReplayHandle>>, CubeError> {
        self.read_operation("get_replay_handles_by_ids", move |db_ref| {
            let table = ReplayHandleRocksTable::new(db_ref);
            let rows = ids
                .iter()
                .map(|id| table.get_row(*id))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .filter_map(|v| v)
                .collect::<Vec<_>>();
            Ok(rows)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_replay_handle_failed_if_exists(
        &self,
        id: u64,
        failed: bool,
    ) -> Result<(), CubeError> {
        self.write_operation(
            "update_replay_handle_failed_if_exists",
            move |db_ref, batch_pipe| {
                let table = ReplayHandleRocksTable::new(db_ref.clone());
                if table.get_row(id)?.is_some() {
                    table.update_with_fn(
                        id,
                        |h| h.set_failed_to_persist_chunks(failed),
                        batch_pipe,
                    )?;
                }

                Ok(())
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn replace_replay_handles(
        &self,
        old_ids: Vec<u64>,
        new_seq_pointer: Option<Vec<Option<SeqPointer>>>,
    ) -> Result<Option<IdRow<ReplayHandle>>, CubeError> {
        self.write_operation("replace_replay_handles", move |db_ref, batch_pipe| {
            if old_ids.is_empty() {
                return Err(CubeError::internal("Can't merge empty replay handles list".to_string()));
            }
            let table = ReplayHandleRocksTable::new(db_ref.clone());
            let chunks_table = ChunkRocksTable::new(db_ref.clone());
            let mut replay_handles: Vec<IdRow<ReplayHandle>> = Vec::new();
            for id in old_ids.into_iter() {
                let replay_handle = table.get_row_or_not_found(id)?;

                let chunks = chunks_table.get_rows_by_index(
                    &ChunkIndexKey::ByReplayHandleId(Some(replay_handle.get_id())),
                    &ChunkRocksIndex::ReplayHandleId,
                )?;

                let active_chunks = chunks.iter().filter(|c| c.get_row().active() || !c.get_row().uploaded()).collect::<Vec<_>>();
                if !active_chunks.is_empty() {
                    return Err(CubeError::internal(format!(
                        "Can't merge replay handle with chunks: {:?}, {}",
                        replay_handle, active_chunks[0].get_id()
                    )))
                }

                if !replay_handles.is_empty()
                    && replay_handles[0].get_row().table_id()
                        != replay_handle
                            .get_row()
                            .table_id()
                {
                    return Err(CubeError::internal(format!(
                        "All replay handles should reference one table but two found: {:?} and {:?}",
                        replay_handles[0].get_row(), replay_handle
                    )))
                }
                replay_handles.push(replay_handle);
            }
            let new_handle = if let Some(_) = new_seq_pointer {
                let table_id = replay_handles[0].get_row().table_id();
                let tables_table = TableRocksTable::new(db_ref.clone());
                let tables_row = tables_table.get_row_or_not_found(table_id)?;
                validate_seq_pointers_by_location(&tables_row, &new_seq_pointer)?;
                let new_replay_handle = ReplayHandle::new_from_seq_pointers(table_id, new_seq_pointer);
                Some(table.insert(new_replay_handle, batch_pipe)?)

            } else {
                None
            };

            for handle in replay_handles.iter() {
                table.delete(handle.get_id(), batch_pipe)?;
            }

            Ok(new_handle)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_replay_handles(&self) -> Result<Vec<IdRow<ReplayHandle>>, CubeError> {
        self.read_operation("all_replay_handles", move |db_ref| {
            ReplayHandleRocksTable::new(db_ref).all_rows()
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn all_replay_handles_to_merge(
        &self,
    ) -> Result<Vec<(IdRow<ReplayHandle>, bool)>, CubeError> {
        self.read_operation_out_of_queue("all_replay_handles_to_merge", move |db_ref| {
            let all_replay_handles = ReplayHandleRocksTable::new(db_ref.clone()).all_rows()?;
            let chunks_table = ChunkRocksTable::new(db_ref);
            let mut result = Vec::new();
            for replay_handle in all_replay_handles.into_iter() {
                let chunks = chunks_table.get_rows_by_index(
                    &ChunkIndexKey::ByReplayHandleId(Some(replay_handle.get_id())),
                    &ChunkRocksIndex::ReplayHandleId,
                )?;
                result.push((
                    replay_handle,
                    chunks
                        .iter()
                        .all(|c| !c.get_row().active() && c.get_row().uploaded()),
                ));
            }
            Ok(result)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_tables_with_indexes(
        &self,
        table_name: Vec<(String, String)>,
    ) -> Result<Vec<(IdRow<Schema>, IdRow<Table>, Vec<IdRow<Index>>)>, CubeError> {
        self.read_operation_out_of_queue("table_info_by_name", |db| {
            let mut r = Vec::with_capacity(table_name.len());
            for (schema, table) in table_name {
                let table = get_table_impl(db.clone(), schema, table)?;
                let schema = SchemaRocksTable::new(db.clone())
                    .get_row_or_not_found(table.get_row().get_schema_id())?;

                let mut indexes;
                indexes = IndexRocksTable::new(db.clone()).get_rows_by_index(
                    &IndexIndexKey::TableId(table.get_id()),
                    &IndexRocksIndex::TableID,
                )?;
                indexes.insert(0, get_default_index_impl(db.clone(), table.get_id())?);

                r.push((schema, table, indexes))
            }
            Ok(r)
        })
        .await
    }

    async fn debug_dump(&self, out_path: String) -> Result<(), CubeError> {
        self.read_operation("debug_dump", |db| {
            let opts = BackupEngineOptions::new(out_path)?;
            let mut e = BackupEngine::open(&opts, &Env::new()?)?;
            Ok(e.create_new_backup_flush(db.db, true)?)
        })
        .await
    }

    async fn compaction(&self) -> Result<(), CubeError> {
        self.write_operation("compaction", move |db_ref, _batch_pipe| {
            let start: Option<&[u8]> = None;
            let end: Option<&[u8]> = None;

            db_ref.db.compact_range(start, end);

            Ok(())
        })
        .await?;

        Ok(())
    }

    async fn truncate(&self) -> Result<(), CubeError> {
        // Low-level whole-keyspace wipe (no per-row reads) + compaction.
        self.store.truncate().await?;

        self.check_all_indexes().await?;
        self.cached_tables.reset();

        Ok(())
    }

    async fn rocksdb_properties(&self) -> Result<Vec<RocksPropertyRow>, CubeError> {
        self.store.rocksdb_properties()
    }

    async fn healthcheck(&self) -> Result<(), CubeError> {
        self.store.healthcheck().await?;

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_multi_partition(&self, id: u64) -> Result<IdRow<MultiPartition>, CubeError> {
        self.read_operation("get_multi_partition", move |db| {
            MultiPartitionRocksTable::new(db).get_row_or_not_found(id)
        })
        .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_child_multi_partitions(
        &self,
        id: u64,
    ) -> Result<Vec<IdRow<MultiPartition>>, CubeError> {
        self.read_operation("get_child_multi_partitions", move |db| {
            MultiPartitionRocksTable::new(db).get_rows_by_index(
                &MultiPartitionIndexKey::ByParentId(Some(id)),
                &MultiPartitionRocksIndex::ByParentId,
            )
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_multi_partition_subtree(
        &self,
        multi_part_ids: Vec<u64>,
    ) -> Result<HashMap<u64, MultiPartition>, CubeError> {
        self.read_operation_out_of_queue("multi_partitions_with_children", move |db| {
            let table = MultiPartitionRocksTable::new(db);
            let mut r = HashMap::new();
            for m in multi_part_ids {
                let mut curr = m;
                loop {
                    let e = match r.entry(m) {
                        Entry::Occupied(_) => break,
                        Entry::Vacant(e) => e,
                    };

                    let row = table.get_row_or_not_found(curr)?;
                    let parent = row.row.parent_multi_partition_id();

                    e.insert(row.row);
                    curr = match parent {
                        Some(parent) => parent,
                        None => break,
                    };
                }
            }
            Ok(r)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_multi_partition(
        &self,
        p: MultiPartition,
    ) -> Result<IdRow<MultiPartition>, CubeError> {
        self.write_operation("create_multi_partition", move |db, pipe| {
            MultiPartitionRocksTable::new(db).insert(p, pipe)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn prepare_multi_partition_for_split(
        &self,
        multi_partition_id: u64,
    ) -> Result<(IdRow<MultiIndex>, IdRow<MultiPartition>, Vec<PartitionData>), CubeError> {
        let (mi, mp, pds) = self
            .read_operation("prepare_multi_partition_for_split", move |db| {
                let mindex = MultiIndexRocksTable::new(db.clone());
                let mpartition = MultiPartitionRocksTable::new(db.clone());
                let index = IndexRocksTable::new(db.clone());
                let partition = PartitionRocksTable::new(db.clone());
                let chunk = ChunkRocksTable::new(db.clone());

                let mp = mpartition.get_row_or_not_found(multi_partition_id)?;
                if !mp.row.active() {
                    return Err(CubeError::internal(
                        "refusing to split inactive multi-partition".to_string(),
                    ));
                }
                let mi = mindex.get_row_or_not_found(mp.row.multi_index_id())?;
                let ps = partition.get_rows_by_index(
                    &PartitionIndexKey::ByMultiPartitionId(Some(multi_partition_id)),
                    &PartitionRocksIndex::MultiPartitionId,
                )?;

                let mut pds = Vec::with_capacity(ps.len());
                for partition in ps {
                    let index = index.get_row_or_not_found(partition.row.get_index_id())?;
                    let mut chunks = chunk.get_rows_by_index(
                        &ChunkIndexKey::ByPartitionId(partition.get_id()),
                        &ChunkRocksIndex::PartitionId,
                    )?;
                    chunks.retain(|c| c.row.active);
                    pds.push(PartitionData {
                        partition,
                        index,
                        chunks,
                    })
                }
                Ok((mi, mp, pds))
            })
            .await?;

        // We try to keep the write operation small.
        self.write_operation(
            "prepare_multi_partition_for_split->mark_prepared_for_split",
            move |db, pipe| {
                MultiPartitionRocksTable::new(db).update_with_fn(
                    mp.get_id(),
                    |p| p.mark_prepared_for_split(),
                    pipe,
                )?;
                Ok((mi, mp, pds))
            },
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn commit_multi_partition_split(
        &self,
        multi_partition_id: u64,
        new_multi_partitions: Vec<u64>,
        mut new_multi_partition_rows: Vec<u64>,
        old_partitions: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
        new_partitions: Vec<(IdRow<Partition>, u64)>,
        new_partition_rows: Vec<u64>,
        initial_split: bool,
    ) -> Result<(), CubeError> {
        assert_eq!(new_multi_partitions.len(), new_multi_partition_rows.len());
        assert_eq!(new_partition_rows.len(), new_partitions.len());
        assert!(new_multi_partitions.is_sorted());

        self.write_operation("commit_multi_partition_split", move |db, pipe| {
            log::trace!(
                "Committing {} split of multi-partition {} to {:?}. (preliminary counts) {} rows split into {:?}",
                if initial_split { "initial" }  else {"postponed"},
                multi_partition_id,
                new_multi_partitions,
                new_multi_partition_rows.iter().sum::<u64>(),
                new_multi_partition_rows
            );
            swap_active_partitions_impl(
                db.clone(),
                pipe,
                &old_partitions,
                &new_partitions,
                |i, p| p.update_row_count(new_partition_rows[i]),
                |_| Ok(()), // Concurrent 'DROP TABLE' might remove some partitions. That's ok.
                |new_i| {
                    let mi = new_multi_partitions.binary_search(
                        &new_partitions[new_i].0.row.multi_partition_id.unwrap())
                        .expect("could not find multi-partition");
                    assert!(new_partition_rows[new_i] <= new_multi_partition_rows[mi] ,
                            "{} <= {}", new_partition_rows[new_i], new_multi_partition_rows[mi]);
                    new_multi_partition_rows[mi] -= new_partition_rows[new_i];
                    Ok(())
                }
            )?;

            let total_new_rows = new_multi_partition_rows.iter().sum();
            log::trace!(
                "Committing {} split of multi-partition {} to {:?}. (final counts) {} rows split into {:?}",
                if initial_split { "initial" }  else {"postponed"},
                multi_partition_id,
                new_multi_partitions,
                total_new_rows,
                new_multi_partition_rows
            );
            let mpartitions = MultiPartitionRocksTable::new(db);
            mpartitions.update_with_fn(
                multi_partition_id,
                |p| {
                    if initial_split {
                        assert!(p.active(), "refusing to commit split of inactive multi-partition");
                        p.set_active(false).subtract_rows(total_new_rows)
                    } else {
                        assert!(!p.active(), "active multi-partition during postponed split");
                        p.subtract_rows(total_new_rows)
                    }
                },
                pipe,
            )?;
            for i in 0..new_multi_partitions.len() {
                mpartitions.update_with_fn(
                    new_multi_partitions[i],
                    |p| {
                        assert_eq!(p.parent_multi_partition_id(), Some(multi_partition_id));
                        if initial_split {
                            assert!(!p.active(), "new multi-partition active on initial split");
                            p.set_active(true).add_rows(new_multi_partition_rows[i])
                        } else {
                            p.add_rows(new_multi_partition_rows[i])
                        }
                    },
                    pipe,
                )?;
            }
            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn find_unsplit_partitions(
        &self,
        multi_partition_id: u64,
    ) -> Result<Vec<u64>, CubeError> {
        self.read_operation("find_unsplit_partitions", move |db| {
            let mparts = MultiPartitionRocksTable::new(db.clone());
            if mparts
                .get_row_or_not_found(multi_partition_id)?
                .row
                .active()
            {
                return Ok(Vec::new());
            }
            let mut mchildren = mparts.get_rows_by_index(
                &MultiPartitionIndexKey::ByParentId(Some(multi_partition_id)),
                &MultiPartitionRocksIndex::ByParentId,
            )?;
            // Some children might be leftovers from errors.
            mchildren.retain(|m| m.row.was_activated());

            let parts = PartitionRocksTable::new(db.clone());
            let mut with_children = HashSet::new();
            for c in mchildren {
                let c = c.id;
                let new_parts = parts.get_rows_by_index(
                    &PartitionIndexKey::ByMultiPartitionId(Some(c)),
                    &PartitionRocksIndex::MultiPartitionId,
                )?;
                for p in new_parts {
                    with_children.insert(p.row.parent_partition_id.unwrap());
                }
            }
            let mut ps = parts.get_row_ids_by_index(
                &PartitionIndexKey::ByMultiPartitionId(Some(multi_partition_id)),
                &PartitionRocksIndex::MultiPartitionId,
            )?;
            ps.retain(|p| !with_children.contains(p));
            Ok(ps)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn prepare_multi_split_finish(
        &self,
        multi_partition_id: u64,
        partition_id: u64,
    ) -> Result<(PartitionData, Vec<IdRow<MultiPartition>>), CubeError> {
        self.read_operation("prepare_multi_split_finish", move |db| {
            log::trace!(
                "Preparing to finish split of {} (partition {})",
                multi_partition_id,
                partition_id
            );
            let mpartitions = MultiPartitionRocksTable::new(db.clone());
            assert!(
                !mpartitions
                    .get_row_or_not_found(multi_partition_id)?
                    .row
                    .active(),
                "attempting to split active multi-partition"
            );
            let mut children = mpartitions.get_rows_by_index(
                &MultiPartitionIndexKey::ByParentId(Some(multi_partition_id)),
                &MultiPartitionRocksIndex::ByParentId,
            )?;
            children.retain(|c| c.row.was_activated());

            let partitions = PartitionRocksTable::new(db.clone());
            let partition = partitions.get_row_or_not_found(partition_id)?;

            let indexes = IndexRocksTable::new(db.clone());
            let index = indexes.get_row_or_not_found(partition.row.index_id)?;

            let chunks = ChunkRocksTable::new(db.clone());
            let mut chunks = chunks.get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition_id),
                &ChunkRocksIndex::PartitionId,
            )?;
            chunks.retain(|c| c.row.active);

            let d = PartitionData {
                partition,
                index,
                chunks,
            };
            Ok((d, children))
        })
        .await
    }
    async fn get_snapshots_list(&self) -> Result<Vec<SnapshotInfo>, CubeError> {
        self.store.get_snapshots_list().await
    }
    async fn set_current_snapshot(&self, snapshot_id: u128) -> Result<(), CubeError> {
        self.store.set_current_snapshot(snapshot_id).await
    }
}

pub async fn deactivate_table_on_corrupt_data<'a, T: 'static>(
    meta_store: Arc<dyn MetaStore>,
    e: &'a Result<T, CubeError>,
    partition: &'a IdRow<Partition>,
    chunk_id: Option<u64>,
) {
    if let Err(e) =
        deactivate_table_on_corrupt_data_res::<T>(meta_store, e, partition, chunk_id).await
    {
        log::error!("Error during deactivation of table on corrupt data: {}", e);
    }
}

pub async fn deactivate_table_on_corrupt_data_res<'a, T: 'static>(
    meta_store: Arc<dyn MetaStore>,
    result: &'a Result<T, CubeError>,
    partition: &'a IdRow<Partition>,
    chunk_id: Option<u64>,
) -> Result<(), CubeError> {
    if let Err(e) = &result {
        if e.is_corrupt_data() {
            //Firstly check if chunk and partition exists in metastore now, because they could have been deleted due to compaction and similar things
            if let Some(chunk_id) = chunk_id {
                match meta_store.get_chunk(chunk_id).await {
                    Ok(chunk) if chunk.get_row().deactivated_at().is_some() => {
                        log::info!(
                            "Chunk {} was replaced so deactivation is not required",
                            chunk_id
                        );
                        return Ok(());
                    }
                    Ok(_) => {}
                    Err(_) => {
                        log::info!(
                            "Chunk {} is no longer in metastore so deactivation is not required",
                            chunk_id
                        );
                        return Ok(());
                    }
                };
            } else {
                match meta_store.get_partition(partition.get_id()).await {
                    // The file of a partition that compaction replaced is deleted before its row.
                    Ok(current)
                        if partition.get_row().is_active() && !current.get_row().is_active() =>
                    {
                        log::info!(
                            "Partition {} was replaced so deactivation is not required",
                            partition.get_id()
                        );
                        return Ok(());
                    }
                    Ok(_) => {}
                    Err(_) => {
                        log::info!(
                            "Partition {} is no longer in metastore so deactivation is not required",
                            partition.get_id()
                        );
                        return Ok(());
                    }
                };
            }
            let table_id = meta_store
                .get_index(partition.get_row().get_index_id())
                .await?
                .get_row()
                .table_id();
            let message = e.message.to_string();
            deactivate_table_due_to_corrupt_data(meta_store, table_id, message).await?;
        }
    }
    Ok(())
}

pub async fn deactivate_table_due_to_corrupt_data(
    meta_store: Arc<dyn MetaStore>,
    table_id: u64,
    message: String,
) -> Result<(), CubeError> {
    let table = meta_store.get_table_by_id(table_id).await?;
    let schema = meta_store
        .get_schema_by_id(table.get_row().get_schema_id())
        .await?;
    info!(
        "Deactivating table {}.{} (#{}) due to corrupt data error: {}",
        schema.get_row().get_name(),
        table.get_row().get_table_name(),
        table_id,
        message,
    );
    meta_store.table_ready(table_id, false).await?;
    Ok(())
}

fn get_table_impl(
    db_ref: DbTableRef,
    schema_name: String,
    table_name: String,
) -> Result<IdRow<Table>, CubeError> {
    let rocks_table = TableRocksTable::new(db_ref.clone());
    let rocks_schema = SchemaRocksTable::new(db_ref);
    let table =
        RocksMetaStore::get_table_by_name(schema_name, table_name, rocks_table, rocks_schema)?;
    Ok(table)
}

fn get_default_index_impl(db_ref: DbTableRef, table_id: u64) -> Result<IdRow<Index>, CubeError> {
    let index = IndexRocksTable::new(db_ref);
    let indexes = index.get_rows_by_index(
        &IndexIndexKey::Name(table_id, "default".to_string()),
        &IndexRocksIndex::Name,
    )?;
    indexes
        .into_iter()
        .nth(0)
        .ok_or(CubeError::internal(format!(
            "Missing default index for table {}",
            table_id
        )))
}

/// Note that [current_active] and [new_active] are snapshots at some older point in time. The
/// relevant partitions might be dropped or changed by the time this function runs. Implementation
/// must take great care to avoid inconsistencies caused by this.
fn swap_active_partitions_impl(
    db_ref: DbTableRef,
    batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
    current_active: &[(IdRow<Partition>, Vec<IdRow<Chunk>>)],
    new_active: &[(IdRow<Partition>, u64)],
    mut update_new_partition_stats: impl FnMut(/*index*/ usize, &Partition) -> Partition,
    mut on_dropped_current_partition: impl FnMut(/*index*/ usize) -> Result<(), CubeError>,
    mut on_dropped_new_partition: impl FnMut(/*index*/ usize) -> Result<(), CubeError>,
) -> Result<(), CubeError> {
    let index_table = IndexRocksTable::new(db_ref.clone());
    let table_table = TableRocksTable::new(db_ref.clone());
    let table = PartitionRocksTable::new(db_ref.clone());
    let chunk_table = ChunkRocksTable::new(db_ref.clone());

    // Rows are compacted using unique key columns or aggregating index and totals don't match
    let skip_row_count_sanity_check = if let Some(current) = current_active.first() {
        let current_partition = table
            .get_row(current.0.get_id())?
            .ok_or(CubeError::internal(format!(
                "Current partition is not found during swap active: {}",
                current.0.get_id()
            )))?;
        let index = index_table.get_row_or_not_found(current_partition.get_row().get_index_id())?;
        let table = table_table.get_row_or_not_found(index.get_row().table_id())?;
        index.get_row().get_type() == IndexType::Aggregate
            || table.get_row().unique_key_columns().is_some()
    } else {
        false
    };

    let mut deactivated_row_count = 0;
    let mut activated_row_count = 0;

    let mut dropped_current = HashSet::new();
    for (current_i, (current, chunks)) in current_active.iter().enumerate() {
        let current_partition = match table.get_row(current.get_id())? {
            None => {
                on_dropped_current_partition(current_i)?;
                dropped_current.insert(current.get_id());
                continue;
            }
            Some(p) => p,
        };
        if !current_partition.get_row().is_active() {
            return Err(CubeError::internal(format!(
                "Current partition is not active: {:?}",
                current_partition.get_row()
            )));
        }
        table.update(
            current_partition.get_id(),
            current_partition.get_row().to_active(false),
            current_partition.get_row(),
            batch_pipe,
        )?;
        deactivated_row_count += current_partition.get_row().main_table_row_count();

        for chunk in chunks.iter() {
            let current_chunk = chunk_table.get_row_or_not_found(chunk.get_id())?;
            if !current_chunk.get_row().active() {
                return Err(CubeError::internal(format!(
                    "Current chunk is not active: {:?}",
                    chunk.get_row()
                )));
            }
            deactivated_row_count += current_chunk.get_row().get_row_count();
            chunk_table.update_with_fn(
                current_chunk.get_id(),
                |row| row.deactivate(),
                batch_pipe,
            )?;
        }
    }

    for i in 0..new_active.len() {
        let (new, new_file_size) = &new_active[i];
        if dropped_current.contains(&new.get_row().parent_partition_id.unwrap()) {
            on_dropped_new_partition(i)?;
            if let Err(e) = table.delete(new.get_id(), batch_pipe) {
                // This might happen during DROP TABLE.
                log::trace!(
                    "Failure when removing new partition, likely not an error: {}",
                    e.display_with_backtrace()
                );
            }
            continue;
        }
        let new_partition = table
            .get_row(new.get_id())?
            .ok_or(CubeError::internal(format!(
                "New partition is not found during swap active: {}",
                new.get_id()
            )))?;
        if new_partition.get_row().is_active() {
            return Err(CubeError::internal(format!(
                "New partition is already active: {:?}",
                new_partition.get_row()
            )));
        }
        let updated = update_new_partition_stats(i, new_partition.get_row())
            .to_active(true)
            .set_file_size(*new_file_size)?;
        activated_row_count += updated.main_table_row_count;
        table.update(
            new_partition.get_id(),
            updated,
            new_partition.get_row(),
            batch_pipe,
        )?;
    }

    // if it's chunk compaction only without split then just re-parent all chunks without going through repartition process
    if current_active.len() == 1
        && new_active.len() == 1
        && current_active[0].0.get_row().get_min_val() == new_active[0].0.get_row().get_min_val()
        && current_active[0].0.get_row().get_max_val() == new_active[0].0.get_row().get_max_val()
    {
        let chunks_to_repartition = chunk_table
            .get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(current_active[0].0.get_id()),
                &ChunkRocksIndex::PartitionId,
            )?
            .into_iter()
            .filter(|c| {
                current_active[0]
                    .1
                    .iter()
                    .find(|oc| oc.get_id() == c.get_id())
                    .is_none()
            });
        for chunk in chunks_to_repartition {
            chunk_table.update_with_fn(
                chunk.get_id(),
                |c| c.set_partition_id(new_active[0].0.get_id()),
                batch_pipe,
            )?;
        }
    }

    if !skip_row_count_sanity_check && activated_row_count != deactivated_row_count {
        return Err(CubeError::internal(format!(
            "Deactivated row count ({}) doesn't match activated row count ({}) during swap of partition ({}) and ({}) chunks to new partitions ({})",
            deactivated_row_count,
            activated_row_count,
            current_active.iter().map(|(p,_)| p.get_id()).join(", "),
            current_active.iter().flat_map(|(_, cs)| cs).map(|c| c.get_id()).join(", "),
            new_active.iter().map(|p| p.0.get_id()).join(", ")
        )));
    }

    Ok(())
}

// The table a job works on never changes, so it is resolved once per job.
#[derive(Clone, Copy)]
enum JobTable {
    None,
    Dropped,
    Table(u64),
}

#[derive(Clone, Copy)]
enum Arrival {
    Plain(DateTime<Utc>),
    Streaming(DateTime<Utc>),
}

// Picks by (priority, arrival). A job enqueued after the oldest streaming job of the same or lower
// priority never goes first, so streaming jobs wait exactly as long as in FIFO order.
fn pick_job_by_arrival(
    jobs: Vec<(Arrival, IdRow<Job>)>,
    compactions_first: bool,
) -> Option<IdRow<Job>> {
    let time = |a: &Arrival| match a {
        Arrival::Plain(t) | Arrival::Streaming(t) => *t,
    };
    let enqueued = |j: &IdRow<Job>| *j.get_row().last_heart_beat();
    // Jobs of one not-ready table share its arrival. Under a deferred build its compactions go
    // before its remaining imports, so it merges chunks while the imports still run; otherwise
    // they would split partitions early and make later chunks repartition through more levels.
    let key = |(a, j): &&(Arrival, IdRow<Job>)| {
        (
            std::cmp::Reverse(j.get_row().priority()),
            time(a),
            compactions_first && matches!(j.get_row().job_type(), JobType::TableImportCSV(_)),
            j.get_id(),
        )
    };
    let oldest_streaming = jobs
        .iter()
        .filter(|(a, _)| matches!(a, Arrival::Streaming(_)))
        .min_by_key(key);
    let best = jobs.iter().min_by_key(key)?;
    let pick = match oldest_streaming {
        Some((_, s))
            if enqueued(&best.1) > enqueued(s)
                && best.1.get_row().priority() <= s.get_row().priority() =>
        {
            jobs.iter()
                .filter(|(_, j)| enqueued(j) <= enqueued(s))
                .min_by_key(key)?
        }
        _ => best,
    };
    Some(pick.1.clone())
}

// Queue time for ordering jobs by table: a not-ready table's job takes the table's creation time,
// but no earlier than `max_table_boost` before its own enqueue time; other jobs keep their own.
struct JobArrival<'a, 'c> {
    db_ref: DbTableRef<'a>,
    job_tables: &'c mut HashMap<u64, JobTable>,
    max_table_boost: chrono::Duration,
    index_tables: HashMap<u64, Option<u64>>,
    partition_tables: HashMap<u64, Option<u64>>,
    tables: HashMap<u64, TableOrder>,
}

#[derive(Clone, Copy)]
enum TableOrder {
    Dropped,
    Streaming,
    NotReadySince(DateTime<Utc>),
    Regular,
}

impl<'a, 'c> JobArrival<'a, 'c> {
    fn new(
        db_ref: DbTableRef<'a>,
        job_tables: &'c mut HashMap<u64, JobTable>,
        max_table_boost: chrono::Duration,
    ) -> Self {
        Self {
            db_ref,
            job_tables,
            max_table_boost,
            index_tables: HashMap::new(),
            partition_tables: HashMap::new(),
            tables: HashMap::new(),
        }
    }

    fn of(&mut self, job: &IdRow<Job>) -> Result<Arrival, CubeError> {
        let job_table = match self.job_tables.get(&job.get_id()) {
            Some(t) => *t,
            None => {
                let t = self.resolve(job.get_row().row_reference())?;
                self.job_tables.insert(job.get_id(), t);
                t
            }
        };
        let enqueued = *job.get_row().last_heart_beat();
        Ok(match job_table {
            JobTable::None => Arrival::Plain(enqueued),
            // Sorts first so it fails fast, though still behind older streaming jobs.
            JobTable::Dropped => Arrival::Plain(DateTime::<Utc>::MIN_UTC),
            JobTable::Table(table_id) => match self.table_order(table_id)? {
                TableOrder::Dropped => Arrival::Plain(DateTime::<Utc>::MIN_UTC),
                TableOrder::Streaming => Arrival::Streaming(enqueued),
                TableOrder::NotReadySince(created) => {
                    Arrival::Plain(created.max(enqueued - self.max_table_boost))
                }
                TableOrder::Regular => Arrival::Plain(enqueued),
            },
        })
    }

    fn resolve(&mut self, key: &RowKey) -> Result<JobTable, CubeError> {
        let table_id = match key {
            RowKey::Table(TableId::Tables, id) => Some(*id),
            RowKey::Table(TableId::Partitions, id) => self.partition_table(*id)?,
            RowKey::Table(TableId::Chunks, id) => {
                match ChunkRocksTable::new(self.db_ref.clone()).get_row(*id)? {
                    Some(c) => self.partition_table(c.get_row().get_partition_id())?,
                    None => None,
                }
            }
            _ => return Ok(JobTable::None),
        };
        Ok(table_id.map_or(JobTable::Dropped, JobTable::Table))
    }

    fn partition_table(&mut self, partition_id: u64) -> Result<Option<u64>, CubeError> {
        if let Some(table_id) = self.partition_tables.get(&partition_id) {
            return Ok(*table_id);
        }
        let table_id = match PartitionRocksTable::new(self.db_ref.clone()).get_row(partition_id)? {
            Some(p) => self.index_table(p.get_row().get_index_id())?,
            None => None,
        };
        self.partition_tables.insert(partition_id, table_id);
        Ok(table_id)
    }

    fn index_table(&mut self, index_id: u64) -> Result<Option<u64>, CubeError> {
        if let Some(table_id) = self.index_tables.get(&index_id) {
            return Ok(*table_id);
        }
        let table_id = IndexRocksTable::new(self.db_ref.clone())
            .get_row(index_id)?
            .map(|i| i.get_row().table_id());
        self.index_tables.insert(index_id, table_id);
        Ok(table_id)
    }

    fn table_order(&mut self, table_id: u64) -> Result<TableOrder, CubeError> {
        if let Some(order) = self.tables.get(&table_id) {
            return Ok(*order);
        }
        let table = TableRocksTable::new(self.db_ref.clone()).get_row(table_id)?;
        let order = match table.as_ref().map(|t| t.get_row()) {
            None => TableOrder::Dropped,
            Some(t) if t.is_streaming() => TableOrder::Streaming,
            Some(t) if !t.is_ready() => t
                .created_at()
                .map_or(TableOrder::Regular, TableOrder::NotReadySince),
            Some(_) => TableOrder::Regular,
        };
        self.tables.insert(table_id, order);
        Ok(order)
    }
}

fn report_job_counts(jobs: &[IdRow<Job>]) {
    let mut counts: HashMap<(&'static str, &'static str), i64> = HashMap::new();
    for job in jobs {
        let row = job.get_row();
        *counts
            .entry((row.job_type().name(), row.status().name()))
            .or_default() += 1;
    }
    app_metrics::JOBS_FAMILY.report(counts.into_iter().map(|((job_type, status), count)| {
        (
            vec![
                format!("job_type:{}", job_type),
                format!("status:{}", status),
            ],
            count,
        )
    }));
}

#[cfg(test)]
mod tests {
    use super::table::AggregateColumn;
    use super::*;
    use crate::config::{init_test_logger, Config};
    use crate::remotefs::{LocalDirRemoteFs, RemoteFs};
    use cuberockstore::rocksdb::IteratorMode;
    use futures_timer::Delay;
    use std::thread::sleep;
    use std::time::Duration;
    use std::{env, fs};

    #[tokio::test]
    async fn test_post_commit_callback_on_success() -> Result<(), CubeError> {
        let config = Config::test("test_post_commit_callback_on_success");
        let store_path = env::current_dir()?.join("test_post_commit_callback_on_success-local");
        let remote_store_path =
            env::current_dir()?.join("test_post_commit_callback_on_success-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        let meta_store = RocksMetaStore::new(
            store_path.join("metastore").as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
        )?;

        // Test 1: callback fires on successful writing
        {
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let called_clone = called.clone();
            meta_store
                .write_operation("test_success", move |_db_ref, batch_pipe| {
                    batch_pipe.set_post_commit_callback(move |_metastore| {
                        called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    });
                    Ok(())
                })
                .await?;

            assert!(
                called.load(std::sync::atomic::Ordering::SeqCst),
                "post-commit callback should fire on successful write"
            );
        }

        // Test 2: callback does NOT fire when the closure returns Err
        {
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let called_clone = called.clone();
            let result: Result<(), _> = meta_store
                .write_operation("test_failure", move |_db_ref, batch_pipe| {
                    batch_pipe.set_post_commit_callback(move |_metastore| {
                        called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    });
                    Err(CubeError::user("intentional error".to_string()))
                })
                .await;

            assert!(result.is_err());
            assert!(
                !called.load(std::sync::atomic::Ordering::SeqCst),
                "post-commit callback should NOT fire when write fails"
            );
        }

        let _ = fs::remove_dir_all(store_path);
        let _ = fs::remove_dir_all(remote_store_path);

        Ok(())
    }

    #[test]
    fn macro_test() {
        let s = Schema {
            name: "foo".to_string(),
        };
        assert_eq!(format_table_value!(s, name, String), "foo");
    }

    #[test]
    fn test_structures_size() {
        assert_eq!(std::mem::size_of::<MetaStoreEvent>(), 640);
    }

    #[tokio::test]
    async fn truncate_test() -> Result<(), CubeError> {
        let config = Config::test("metastore_truncate_test");
        let store_path = env::current_dir()?.join("test-truncate-local");
        let remote_store_path = env::current_dir()?.join("test-truncate-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store.create_schema("foo".to_string(), false).await?;
            meta_store.create_schema("bar".to_string(), false).await?;
            assert_eq!(meta_store.get_schemas().await?.len(), 2);

            // Low-level whole-keyspace wipe (no per-row reads).
            meta_store.truncate().await?;

            assert_eq!(meta_store.get_schemas().await?.len(), 0);

            // The emptied store must remain usable and sequence ids restart.
            let schema = meta_store.create_schema("baz".to_string(), false).await?;
            assert_eq!(schema.id, 1);
            assert_eq!(meta_store.get_schemas().await?.len(), 1);
        }

        let _ = fs::remove_dir_all(store_path);
        let _ = fs::remove_dir_all(remote_store_path);

        Ok(())
    }

    #[tokio::test]
    async fn schema_test() -> Result<(), CubeError> {
        let config = Config::test("schema_test");
        let store_path = env::current_dir()?.join("test-local");
        let remote_store_path = env::current_dir()?.join("test-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            let schema_1 = meta_store.create_schema("foo".to_string(), false).await?;
            println!("New id: {}", schema_1.id);
            let schema_2 = meta_store.create_schema("bar".to_string(), false).await?;
            println!("New id: {}", schema_2.id);
            let schema_3 = meta_store.create_schema("boo".to_string(), false).await?;
            println!("New id: {}", schema_3.id);

            let schema_1_id = schema_1.id;
            let schema_2_id = schema_2.id;
            let schema_3_id = schema_3.id;

            assert!(meta_store
                .create_schema("foo".to_string(), false)
                .await
                .is_err());

            assert_eq!(meta_store.get_schema("foo".to_string()).await?, schema_1);
            assert_eq!(meta_store.get_schema("bar".to_string()).await?, schema_2);
            assert_eq!(meta_store.get_schema("boo".to_string()).await?, schema_3);

            assert_eq!(meta_store.get_schema_by_id(schema_1_id).await?, schema_1);
            assert_eq!(meta_store.get_schema_by_id(schema_2_id).await?, schema_2);
            assert_eq!(meta_store.get_schema_by_id(schema_3_id).await?, schema_3);

            assert_eq!(
                meta_store.get_schemas().await?,
                vec![
                    IdRow::new(
                        1,
                        Schema {
                            name: "foo".to_string()
                        }
                    ),
                    IdRow::new(
                        2,
                        Schema {
                            name: "bar".to_string()
                        }
                    ),
                    IdRow::new(
                        3,
                        Schema {
                            name: "boo".to_string()
                        }
                    ),
                ]
            );

            assert_eq!(
                meta_store
                    .rename_schema("foo".to_string(), "foo1".to_string())
                    .await?,
                IdRow::new(
                    schema_1_id,
                    Schema {
                        name: "foo1".to_string()
                    }
                )
            );
            assert!(meta_store.get_schema("foo".to_string()).await.is_err());
            assert_eq!(
                meta_store.get_schema("foo1".to_string()).await?,
                IdRow::new(
                    schema_1_id,
                    Schema {
                        name: "foo1".to_string()
                    }
                )
            );
            assert_eq!(
                meta_store.get_schema_by_id(schema_1_id).await?,
                IdRow::new(
                    schema_1_id,
                    Schema {
                        name: "foo1".to_string()
                    }
                )
            );

            assert!(meta_store
                .rename_schema("boo1".to_string(), "foo1".to_string())
                .await
                .is_err());

            assert_eq!(
                meta_store
                    .rename_schema_by_id(schema_2_id, "bar1".to_string())
                    .await?,
                IdRow::new(
                    schema_2_id,
                    Schema {
                        name: "bar1".to_string()
                    }
                )
            );
            assert!(meta_store.get_schema("bar".to_string()).await.is_err());
            assert_eq!(
                meta_store.get_schema("bar1".to_string()).await?,
                IdRow::new(
                    schema_2_id,
                    Schema {
                        name: "bar1".to_string()
                    }
                )
            );
            assert_eq!(
                meta_store.get_schema_by_id(schema_2_id).await?,
                IdRow::new(
                    schema_2_id,
                    Schema {
                        name: "bar1".to_string()
                    }
                )
            );

            meta_store.delete_schema("bar1".to_string()).await?;
            assert!(meta_store.delete_schema("bar1".to_string()).await.is_err());
            assert!(meta_store.delete_schema("bar".to_string()).await.is_err());

            assert!(meta_store.get_schema("bar1".to_string()).await.is_err());
            assert!(meta_store.get_schema("bar".to_string()).await.is_err());

            meta_store.delete_schema_by_id(schema_3_id).await?;
            assert!(meta_store.delete_schema_by_id(schema_2_id).await.is_err());
            meta_store.delete_schema_by_id(schema_1_id).await?;
            assert!(meta_store.delete_schema_by_id(schema_1_id).await.is_err());
            assert!(meta_store.get_schema("foo".to_string()).await.is_err());
            assert!(meta_store.get_schema("foo1".to_string()).await.is_err());
            assert!(meta_store.get_schema("boo".to_string()).await.is_err());
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn non_empty_schema_test() -> Result<(), CubeError> {
        let config = Config::test("non_empty_schema_test");
        let store_path = env::current_dir()?.join("test-local-ne-schema");
        let remote_store_path = env::current_dir()?.join("test-remote-ne-schema");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        let meta_store = RocksMetaStore::new(
            store_path.join("metastore").as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
        )?;

        let schema1 = meta_store.create_schema("foo".to_string(), false).await?;

        let _schema2 = meta_store.create_schema("foo2".to_string(), false).await?;
        let mut columns = Vec::new();
        columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));

        let _table1 = meta_store
            .create_table(
                "foo".to_string(),
                "boo".to_string(),
                columns.clone(),
                None,
                None,
                vec![],
                true,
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

        let _table2 = meta_store
            .create_table(
                "foo2".to_string(),
                "boo".to_string(),
                columns.clone(),
                None,
                None,
                vec![],
                true,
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

        assert!(meta_store
            .delete_schema_by_id(schema1.get_id())
            .await
            .is_err());
        assert!(meta_store.delete_schema("foo2".to_string()).await.is_err());

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn index_repair_test() -> Result<(), CubeError> {
        let config = Config::test("index_repair_test");
        let store_path = env::current_dir()?.join("index_repair_test-local");
        let remote_store_path = env::current_dir()?.join("index_repair_test-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store.create_schema("foo".to_string(), false).await?;

            meta_store
                .store
                .db
                .delete(RowKey::Table(TableId::Schemas, 1).to_bytes())?;

            let result = meta_store.get_schema("foo".to_string()).await;
            println!("{:?}", result);
            assert_eq!(result.is_err(), true);

            let iterator = meta_store.store.db.iterator(IteratorMode::Start);

            println!("Keys in db");
            for kv_res in iterator {
                let (key, _) = kv_res?;
                println!("Key {:?}", RowKey::from_bytes(&key));
            }

            sleep(Duration::from_millis(300));

            meta_store.create_schema("foo".to_string(), false).await?;
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn in_memory_compaction_discovery_streaming_gate() -> Result<(), CubeError> {
        init_test_logger().await;

        let config = Config::test("in_memory_compaction_discovery_gate");
        let store_path = env::current_dir()?.join("test-imcd-local");
        let remote_store_path = env::current_dir()?.join("test-imcd-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            // No select_workers in test config => node_name_by_partition resolves to server_name.
            let node = config.config_obj().server_name().clone();
            let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
            meta_store.create_schema("s".to_string(), false).await?;

            // Regular table (no unique key) => not in_memory_ingest. Even with in-memory chunks
            // present, node discovery is gated off and returns nothing (no full chunks scan).
            meta_store
                .create_table(
                    "s".to_string(),
                    "regular".to_string(),
                    cols.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
            let reg_partition = meta_store.get_partition(1).await?;
            let reg_chunk = meta_store
                .create_chunk(reg_partition.get_id(), 10, None, None, true)
                .await?;
            meta_store.chunk_uploaded(reg_chunk.get_id()).await?;
            assert!(meta_store
                .get_partitions_for_in_memory_compaction(node.clone())
                .await?
                .is_empty());

            // Streaming table (unique key => seq column => in_memory_ingest). Now discovery runs
            // and returns partitions holding active in-memory chunks.
            meta_store
                .create_table(
                    "s".to_string(),
                    "stream".to_string(),
                    cols.clone(),
                    None,
                    None,
                    vec![],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec!["name".to_string()]),
                    None,
                    None,
                    None,
                    false,
                    None,
                )
                .await?;
            let stream_partition = meta_store.get_partition(2).await?;
            let stream_chunk = meta_store
                .create_chunk(stream_partition.get_id(), 10, None, None, true)
                .await?;
            meta_store.chunk_uploaded(stream_chunk.get_id()).await?;
            let found = meta_store
                .get_partitions_for_in_memory_compaction(node.clone())
                .await?;
            assert!(found
                .iter()
                .any(|(p, _, _, _)| p.get_id() == stream_partition.get_id()));
        }
        let _ = fs::remove_dir_all(store_path);
        let _ = fs::remove_dir_all(remote_store_path);
        Ok(())
    }

    #[tokio::test]
    async fn in_memory_compaction_discovery_in_flight_scan() -> Result<(), CubeError> {
        init_test_logger().await;

        let (_remote_fs, meta_store) =
            RocksMetaStore::prepare_test_metastore("in_memory_compaction_discovery_in_flight");
        let node = meta_store.store.config.server_name().clone();
        meta_store.create_schema("s".to_string(), false).await?;
        meta_store
            .create_table(
                "s".to_string(),
                "stream".to_string(),
                vec![Column::new("name".to_string(), ColumnType::String, 0)],
                None,
                None,
                vec![],
                true,
                None,
                None,
                None,
                None,
                None,
                Some(vec!["name".to_string()]),
                None,
                None,
                None,
                false,
                None,
            )
            .await?;
        let partition = meta_store.get_partition(1).await?;
        let chunk = meta_store
            .create_chunk(partition.get_id(), 10, None, None, true)
            .await?;
        meta_store.chunk_uploaded(chunk.get_id()).await?;

        let scan_in_flight = meta_store.in_memory_compaction_compute_lock.clone();

        // Nothing cached yet: a caller waits for the in-flight scan, then runs its own.
        let guard = scan_in_flight.lock().await;
        let waiter = {
            let meta_store = meta_store.clone();
            let node = node.clone();
            tokio::spawn(async move { meta_store.in_memory_compaction_partition_ids(node).await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!waiter.is_finished());
        drop(guard);
        assert_eq!(waiter.await.unwrap()?, vec![partition.get_id()]);

        // Expired cache: a caller gets the previous result instead of waiting for the scan.
        let expired = SystemTime::now() - Duration::from_secs(3600);
        *meta_store.in_memory_compaction_cache.write().await =
            Some((HashMap::from([(node.clone(), vec![42])]), expired));
        let guard = scan_in_flight.lock().await;
        assert_eq!(
            meta_store
                .in_memory_compaction_partition_ids(node.clone())
                .await?,
            vec![42]
        );
        drop(guard);

        // No scan in flight: the expired cache is recomputed.
        assert_eq!(
            meta_store.in_memory_compaction_partition_ids(node).await?,
            vec![partition.get_id()]
        );

        RocksMetaStore::cleanup_test_metastore("in_memory_compaction_discovery_in_flight");
        Ok(())
    }

    #[tokio::test]
    async fn get_active_partitions_for_indexes_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let (_remote_fs, meta_store) =
            RocksMetaStore::prepare_test_metastore("get_active_partitions_for_indexes");

        meta_store.create_schema("foo".to_string(), false).await?;
        let columns = vec![
            Column::new("col1".to_string(), ColumnType::Int, 0),
            Column::new("col2".to_string(), ColumnType::String, 1),
        ];
        // Two tables → two default indexes, each with its own initial active partition.
        let table1 = meta_store
            .create_table(
                "foo".to_string(),
                "t1".to_string(),
                columns.clone(),
                None,
                None,
                vec![],
                true,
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
        let table2 = meta_store
            .create_table(
                "foo".to_string(),
                "t2".to_string(),
                columns.clone(),
                None,
                None,
                vec![],
                true,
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

        let index1 = meta_store.get_default_index(table1.get_id()).await?;
        let index2 = meta_store.get_default_index(table2.get_id()).await?;

        let single1 = meta_store
            .get_active_partitions_by_index_id(index1.get_id())
            .await?;
        let single2 = meta_store
            .get_active_partitions_by_index_id(index2.get_id())
            .await?;

        // Batch result is positionally aligned with the requested ids; it must match the
        // per-index calls and return an empty vec (not an error) for the unknown index.
        let unknown_index_id = index2.get_id() + 1000;
        let batch = meta_store
            .get_active_partitions_for_indexes(vec![
                index1.get_id(),
                index2.get_id(),
                unknown_index_id,
            ])
            .await?;

        let ids = |ps: &Vec<IdRow<Partition>>| ps.iter().map(|p| p.get_id()).collect::<Vec<_>>();
        assert_eq!(batch.len(), 3);
        assert_eq!(ids(&batch[0]), ids(&single1));
        assert_eq!(ids(&batch[1]), ids(&single2));
        assert!(batch[2].is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn table_deactivation_is_counted_by_source() -> Result<(), CubeError> {
        use crate::util::metrics::test_capture;
        init_test_logger().await;
        let _exclusive = test_capture::exclusive().await;
        test_capture::watch("cs.tables.deactivated");

        let (_remote_fs, meta_store) =
            RocksMetaStore::prepare_test_metastore("table_deactivation_is_counted_by_source");
        meta_store.create_schema("foo".to_string(), false).await?;
        let create = |name: &str, location: &str| {
            meta_store.create_table(
                "foo".to_string(),
                name.to_string(),
                vec![Column::new("col1".to_string(), ColumnType::Int, 0)],
                Some(vec![location.to_string()]),
                None,
                vec![],
                true,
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
        };
        let stream_table = create("streamed", "stream://source/topic").await?;
        let batch_table = create("imported", "temp://imported.csv").await?;

        for table in [&stream_table, &batch_table] {
            deactivate_table_due_to_corrupt_data(
                meta_store.clone(),
                table.get_id(),
                "corrupt".to_string(),
            )
            .await?;
            assert!(!meta_store
                .get_table_by_id(table.get_id())
                .await?
                .get_row()
                .is_ready());
        }

        let samples = test_capture::samples("cs.tables.deactivated");
        assert!(samples.contains(&(1, vec!["source:stream".to_string()])));
        assert!(samples.contains(&(1, vec!["source:batch".to_string()])));

        deactivate_table_due_to_corrupt_data(
            meta_store.clone(),
            batch_table.get_id(),
            "corrupt again".to_string(),
        )
        .await?;
        assert_eq!(test_capture::samples("cs.tables.deactivated"), samples);

        RocksMetaStore::cleanup_test_metastore("table_deactivation_is_counted_by_source");
        Ok(())
    }

    #[tokio::test]
    async fn create_partitions_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let (_remote_fs, meta_store) = RocksMetaStore::prepare_test_metastore("create_partitions");

        meta_store.create_schema("foo".to_string(), false).await?;
        let columns = vec![Column::new("col1".to_string(), ColumnType::Int, 0)];
        let table = meta_store
            .create_table(
                "foo".to_string(),
                "t1".to_string(),
                columns,
                None,
                None,
                vec![],
                true,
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
        let index = meta_store.get_default_index(table.get_id()).await?;
        let parent = meta_store
            .get_active_partitions_by_index_id(index.get_id())
            .await?[0]
            .clone();

        let created = meta_store
            .create_partitions(vec![
                Partition::new_child(&parent, None),
                Partition::new_child(&parent, None),
            ])
            .await?;

        assert_eq!(created.len(), 2);
        assert_ne!(created[0].get_id(), created[1].get_id());
        // Both rows must be persisted and point at the same parent partition.
        for child in &created {
            let fetched = meta_store.get_partition(child.get_id()).await?;
            assert_eq!(
                fetched.get_row().parent_partition_id(),
                &Some(parent.get_id())
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn table_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let config = Config::test("table_test");
        let store_path = env::current_dir()?.join("test-table-local");
        let remote_store_path = env::current_dir()?.join("test-table-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            let schema_1 = meta_store.create_schema("foo".to_string(), false).await?;
            let mut columns = Vec::new();
            columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));
            columns.push(Column::new("col2".to_string(), ColumnType::String, 1));
            columns.push(Column::new(
                "col3".to_string(),
                ColumnType::Decimal {
                    scale: 2,
                    precision: 18,
                },
                2,
            ));
            columns.push(Column::new("col4".to_string(), ColumnType::Bytes, 3));
            columns.push(Column::new(
                "col5".to_string(),
                ColumnType::HyperLogLog(HllFlavour::Airlift),
                4,
            ));

            let table1 = meta_store
                .create_table(
                    "foo".to_string(),
                    "boo".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
            let table1_id = table1.id;

            assert!(schema_1.id == table1.get_row().get_schema_id());
            assert!(meta_store
                .create_table(
                    "foo".to_string(),
                    "boo".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
                .await
                .is_err());

            assert_eq!(
                meta_store
                    .get_table("foo".to_string(), "boo".to_string())
                    .await?,
                table1
            );

            let expected_index = Index::try_new(
                "default".to_string(),
                table1_id,
                columns.clone(),
                columns.len() as u64 - 2,
                None,
                None,
                Index::index_type_default(),
            )?;
            let expected_res = vec![IdRow::new(1, expected_index)];
            assert_eq!(meta_store.get_table_indexes(1).await?, expected_res);
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }
    #[tokio::test]
    async fn default_index_field_positions_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let config = Config::test("default_index_field_positions_test");
        let store_path = env::current_dir()?.join("test-default-index-positions-local");
        let remote_store_path = env::current_dir()?.join("test-default-index-positions-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store.create_schema("foo".to_string(), false).await?;
            let mut columns = Vec::new();
            columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));
            columns.push(Column::new("col2".to_string(), ColumnType::Bytes, 1));
            columns.push(Column::new(
                "col3".to_string(),
                ColumnType::HyperLogLog(HllFlavour::Airlift),
                2,
            ));
            columns.push(Column::new("col4".to_string(), ColumnType::String, 3));
            columns.push(Column::new(
                "col5".to_string(),
                ColumnType::Decimal {
                    scale: 2,
                    precision: 18,
                },
                4,
            ));

            let table1 = meta_store
                .create_table(
                    "foo".to_string(),
                    "boo".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
            let table1_id = table1.id;

            let expected_columns = vec![
                columns[0].clone(),
                columns[3].replace_index(1),
                columns[4].replace_index(2),
                columns[1].replace_index(3),
                columns[2].replace_index(4),
            ];

            let expected_index = Index::try_new(
                "default".to_string(),
                table1_id,
                expected_columns,
                columns.len() as u64 - 2,
                None,
                None,
                Index::index_type_default(),
            )?;
            let expected_res = vec![IdRow::new(1, expected_index)];
            assert_eq!(meta_store.get_table_indexes(1).await?, expected_res);
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn table_with_aggregate_index_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let config = Config::test("table_with_aggregate_index_test");
        let store_path = env::current_dir()?.join("test-table-aggregate-local");
        let remote_store_path = env::current_dir()?.join("test-table-aggregate-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store.create_schema("foo".to_string(), false).await?;
            let mut columns = Vec::new();
            columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));
            columns.push(Column::new("col2".to_string(), ColumnType::String, 1));
            columns.push(Column::new("col3".to_string(), ColumnType::Int, 2));
            columns.push(Column::new("aggr_col1".to_string(), ColumnType::Int, 3));
            columns.push(Column::new("aggr_col2".to_string(), ColumnType::Int, 4));

            let aggr_index_def = IndexDef {
                name: "aggr_index".to_string(),
                columns: vec!["col2".to_string(), "col1".to_string()],
                multi_index: None,
                index_type: IndexType::Aggregate,
            };

            let table1 = meta_store
                .create_table(
                    "foo".to_string(),
                    "boo".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![aggr_index_def.clone()],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec![
                        ("sum".to_string(), "aggr_col2".to_string()),
                        ("max".to_string(), "aggr_col1".to_string()),
                    ]),
                    None,
                    None,
                    false,
                    None,
                )
                .await?;

            let table_id = table1.get_id();

            assert_eq!(
                meta_store
                    .get_table("foo".to_string(), "boo".to_string())
                    .await?,
                table1
            );

            let aggr_columns = table1.get_row().aggregate_columns();
            assert_eq!(
                aggr_columns[0],
                AggregateColumn::new(
                    Column::new("aggr_col2".to_string(), ColumnType::Int, 4),
                    AggregateFunction::SUM
                )
            );
            assert_eq!(
                aggr_columns[1],
                AggregateColumn::new(
                    Column::new("aggr_col1".to_string(), ColumnType::Int, 3),
                    AggregateFunction::MAX
                )
            );

            let indexes = meta_store.get_table_indexes(table_id).await?;
            assert_eq!(indexes.len(), 2);
            let ind = indexes
                .into_iter()
                .find(|ind| ind.get_row().get_name() == &aggr_index_def.name)
                .unwrap();

            let index = ind.get_row();
            assert!(match index.get_type() {
                IndexType::Aggregate => true,
                _ => false,
            });

            let expected_columns = vec![
                Column::new("col2".to_string(), ColumnType::String, 0),
                Column::new("col1".to_string(), ColumnType::Int, 1),
                Column::new("aggr_col2".to_string(), ColumnType::Int, 2),
                Column::new("aggr_col1".to_string(), ColumnType::Int, 3),
            ];
            assert_eq!(index.get_columns(), &expected_columns);

            assert!(meta_store
                .create_table(
                    "foo".to_string(),
                    "boo2".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![aggr_index_def.clone()],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec!["col2".to_string(), "col1".to_string()]),
                    Some(vec![
                        ("sum".to_string(), "aggr_col2".to_string()),
                        ("max".to_string(), "col1".to_string()),
                    ]),
                    None,
                    None,
                    false,
                    None,
                )
                .await
                .is_err());

            assert!(meta_store
                .create_table(
                    "foo".to_string(),
                    "boo3".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![aggr_index_def.clone()],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec!["col1".to_string()]),
                    None,
                    None,
                    None,
                    false,
                    None,
                )
                .await
                .is_err());

            assert!(meta_store
                .create_table(
                    "foo".to_string(),
                    "boo4".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![aggr_index_def.clone()],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec!["col1".to_string()]),
                    Some(vec![
                        ("sum".to_string(), "aggr_col2".to_string()),
                        ("max".to_string(), "aggr_col1".to_string()),
                    ]),
                    None,
                    None,
                    false,
                    None,
                )
                .await
                .is_err());
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn table_with_default_index_no_measures_test() -> Result<(), CubeError> {
        init_test_logger().await;

        let config = Config::test("table_with_default_index_no_measures_test");
        let store_path = env::current_dir()?.join("test-table-default-index-no-measure-local");
        let remote_store_path =
            env::current_dir()?.join("test-table-default-index-no-measure-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store.create_schema("foo".to_string(), false).await?;
            let mut columns = Vec::new();
            columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));
            columns.push(Column::new("col2".to_string(), ColumnType::String, 1));
            columns.push(Column::new("col3".to_string(), ColumnType::Int, 2));
            columns.push(Column::new("aggr_col1".to_string(), ColumnType::Int, 3));
            columns.push(Column::new("aggr_col2".to_string(), ColumnType::String, 4));
            columns.push(Column::new("aggr_col3".to_string(), ColumnType::Int, 5));

            let table1 = meta_store
                .create_table(
                    "foo".to_string(),
                    "boo".to_string(),
                    columns.clone(),
                    None,
                    None,
                    vec![],
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(vec![
                        ("sum".to_string(), "aggr_col1".to_string()),
                        ("max".to_string(), "aggr_col2".to_string()),
                        ("min".to_string(), "aggr_col3".to_string()),
                    ]),
                    None,
                    None,
                    false,
                    None,
                )
                .await?;

            let table_id = table1.get_id();

            assert_eq!(
                meta_store
                    .get_table("foo".to_string(), "boo".to_string())
                    .await?,
                table1
            );

            let indexes = meta_store.get_table_indexes(table_id).await?;
            assert_eq!(indexes.len(), 1);
            let ind = &indexes[0];

            let index = ind.get_row();
            assert_eq!(index.get_name(), &"default".to_string());
            assert!(match index.get_type() {
                IndexType::Regular => true,
                _ => false,
            });
            assert_eq!(index.sort_key_size(), 3); // The main test point is here, sort key should exclude all measures

            let expected_columns = vec![
                Column::new("col1".to_string(), ColumnType::Int, 0),
                Column::new("col2".to_string(), ColumnType::String, 1),
                Column::new("col3".to_string(), ColumnType::Int, 2),
                Column::new("aggr_col1".to_string(), ColumnType::Int, 3),
                Column::new("aggr_col2".to_string(), ColumnType::String, 4),
                Column::new("aggr_col3".to_string(), ColumnType::Int, 5),
            ];
            assert_eq!(index.get_columns(), &expected_columns);
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn cold_start_test() -> Result<(), CubeError> {
        init_test_logger().await;

        {
            let config = Config::test("cold_start_test");

            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());

            let services = config.configure().await;
            services.start_processing_loops().await?;
            services
                .meta_store
                .create_schema("foo1".to_string(), false)
                .await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .run_upload()
                .await?;
            services
                .meta_store
                .create_schema("foo".to_string(), false)
                .await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            services
                .meta_store
                .create_schema("bar".to_string(), false)
                .await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .run_upload()
                .await?;
            services.stop_processing_loops().await?;

            Delay::new(Duration::from_millis(2000)).await; // TODO logger init conflict
            fs::remove_dir_all(config.local_dir())?;
        }

        {
            let config = Config::test("cold_start_test");

            let services2 = config.configure().await;
            services2.meta_store.get_schema("foo1".to_string()).await?;
            services2.meta_store.get_schema("foo".to_string()).await?;
            services2.meta_store.get_schema("bar".to_string()).await?;

            fs::remove_dir_all(config.local_dir())?;
            fs::remove_dir_all(config.remote_dir())?;
        }

        Ok(())
    }

    /// Older versions meet the tables of newer ones after a downgrade. They must work as before and
    /// leave those tables alone.
    #[tokio::test]
    async fn unknown_tables_are_ignored() -> Result<(), CubeError> {
        const UNKNOWN_TABLE: u32 = 0x7F00;
        let config = Config::test("unknown_tables_are_ignored");
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());

        let key = |prefix: u8, suffix: &[u8]| {
            [&[prefix][..], &UNKNOWN_TABLE.to_be_bytes(), suffix].concat()
        };
        // Everything a table with one row and one index has.
        let unknown = [
            key(1, &[&[0; 8][..], &1u64.to_be_bytes()].concat()),
            key(2, &[]),
            key(3, &[&[7; 8][..], &1u64.to_be_bytes()].concat()),
            key(4, &[]),
            key(5, &[]),
        ];
        let services = config.configure().await;
        let store = services.rocks_meta_store.as_ref().unwrap();
        let mut batch = cuberockstore::rocksdb::WriteBatch::default();
        for key in &unknown {
            batch.put(key, b"unknown");
        }
        store.store.db.write(batch)?;
        check_all_tables(store).await?;
        // Goes to the snapshot, and the next change to its logs.
        store.upload_check_point().await?;
        store.store.db.put(&unknown[1], b"changed")?;
        services
            .meta_store
            .create_schema("foo".to_string(), false)
            .await?;
        store.run_upload().await?;

        let store = &restore_metastore(&config).await?;
        check_all_tables(store).await?;
        assert_eq!(store.get_schemas().await?.len(), 1);
        for (i, key) in unknown.iter().enumerate() {
            let expected: &[u8] = if i == 1 { b"changed" } else { b"unknown" };
            assert_eq!(store.store.db.get(key)?.as_deref(), Some(expected));
        }
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());
        Ok(())
    }

    /// The metastore as a node with an empty disk finds it in remote storage.
    async fn restore_metastore(config: &Config) -> Result<Arc<RocksMetaStore>, CubeError> {
        let local_dir = config.local_dir().join("restored");
        let remote_fs = LocalDirRemoteFs::new(Some(config.remote_dir().clone()), local_dir.clone());
        RocksMetaStore::load_from_remote(
            local_dir.join("metastore").to_str().unwrap(),
            BaseRocksStoreFs::new_for_metastore(remote_fs, config.config_obj()),
            config.config_obj(),
        )
        .await
    }

    async fn check_all_tables(store: &Arc<RocksMetaStore>) -> Result<(), CubeError> {
        store.check_all_indexes().await?;
        store
            .read_operation("check_all_tables", |db| {
                SchemaRocksTable::new(db.clone()).all_rows()?;
                TableRocksTable::new(db.clone()).all_rows()?;
                IndexRocksTable::new(db.clone()).all_rows()?;
                PartitionRocksTable::new(db.clone()).all_rows()?;
                ChunkRocksTable::new(db.clone()).all_rows()?;
                WALRocksTable::new(db.clone()).all_rows()?;
                JobRocksTable::new(db.clone()).all_rows()?;
                SourceRocksTable::new(db.clone()).all_rows()?;
                MultiIndexRocksTable::new(db.clone()).all_rows()?;
                MultiPartitionRocksTable::new(db.clone()).all_rows()?;
                ReplayHandleRocksTable::new(db.clone()).all_rows()?;
                TraceObjectRocksTable::new(db.clone()).all_rows()?;
                IcebergNamespaceRocksTable::new(db.clone()).all_rows()?;
                IcebergTableRocksTable::new(db).all_rows()?;
                Ok(())
            })
            .await
    }

    #[tokio::test]
    async fn iceberg_stages_are_found_by_their_steps() -> Result<(), CubeError> {
        let (_, meta_store) = RocksMetaStore::prepare_test_metastore("iceberg_stage_parts");
        let stage = |key: &str, steps: &str, parts: &[&str]| {
            let parts = parts.iter().map(|part| part.to_string()).collect();
            IcebergStage::new(key.to_string(), key.to_string(), String::new(), 1)
                .with_parts(steps.to_string(), parts)
        };
        let find = async |steps: &str| {
            let found = meta_store.find_iceberg_stage_parts(vec![steps.to_string()]);
            let found = found.await.unwrap().into_iter();
            let mut keys = found.map(|s| s.get_row().key().clone()).collect::<Vec<_>>();
            keys.sort();
            keys
        };
        let whole = IcebergStage::new("w".to_string(), "w".to_string(), String::new(), 1);
        meta_store.put_iceberg_stage(whole).await?;
        for (key, steps, parts) in [
            ("a", "s", &["1", "2"][..]),
            ("b", "s", &["3"]),
            ("c", "t", &["1"]),
        ] {
            meta_store
                .put_iceberg_stage(stage(key, steps, parts))
                .await?;
        }
        assert_eq!(find("s").await, ["a", "b"]);
        assert_eq!(find("t").await, ["c"]);
        assert!(find("").await.is_empty());
        // Has all that the first one has.
        let more = stage("d", "s", &["1", "2", "4"]);
        meta_store.put_iceberg_stage(more.clone()).await?;
        meta_store.put_iceberg_stage(more).await?;
        assert_eq!(find("s").await, ["b", "d"]);
        assert_eq!(find("t").await, ["c"]);
        assert_eq!(meta_store.iceberg_stages().await?.len(), 4);
        RocksMetaStore::cleanup_test_metastore("iceberg_stage_parts");
        Ok(())
    }

    #[tokio::test]
    async fn iceberg_stages_are_kept_by_key() -> Result<(), CubeError> {
        let (_, meta_store) = RocksMetaStore::prepare_test_metastore("iceberg_stages");
        let stage = |key: &str, run_id: &str| {
            IcebergStage::new(key.to_string(), run_id.to_string(), String::new(), 1)
        };
        meta_store.put_iceberg_stage(stage("a", "1")).await?;
        meta_store.put_iceberg_stage(stage("b", "2")).await?;
        meta_store.put_iceberg_stage(stage("a", "3")).await?;
        let keys = ["a", "c", "b"].map(String::from).to_vec();
        let found = meta_store.find_iceberg_stages(keys).await?;
        let runs = found.iter().map(|s| s.get_row().run_id().as_str());
        assert_eq!(runs.collect::<Vec<_>>(), ["3", "2"]);

        let later = Utc::now() + chrono::Duration::hours(1);
        let ids = found.iter().map(|s| s.get_id()).collect::<Vec<_>>();
        meta_store.delete_iceberg_stages(vec![ids[0]]).await?;
        // Others can delete a stage while a query uses it.
        meta_store.use_iceberg_stages(ids.clone(), later).await?;
        meta_store.delete_iceberg_stages(vec![ids[0]]).await?;
        let left = meta_store.iceberg_stages().await?;
        let left = left.iter().map(|s| (s.get_id(), *s.get_row().used_at()));
        assert_eq!(left.collect::<Vec<_>>(), [(ids[1], later)]);
        RocksMetaStore::cleanup_test_metastore("iceberg_stages");
        Ok(())
    }

    #[tokio::test]
    async fn replaced_main_node_confirms_no_catalog_changes() -> Result<(), CubeError> {
        let config = Config::test("replaced_main_node");
        let root = tempfile::tempdir()?;
        let start = |node| RocksMetaStore::start_test_node(root.path(), node, &config);
        let create = async |store: &Arc<RocksMetaStore>, name: &str| {
            let levels = vec![name.to_string()];
            store
                .create_iceberg_namespace("lake".to_string(), levels, BTreeMap::new())
                .await
        };
        let old = start("old").await?;
        create(&old, "before").await?.unwrap();
        let new = start("new").await?;
        let error = create(&old, "during").await.unwrap_err();
        assert!(error.message.contains("has taken over"), "{}", error);
        create(&new, "after").await?.unwrap();

        let next = start("next").await?;
        let namespaces = next.iceberg_namespaces("lake".to_string()).await?;
        let names = namespaces.iter().map(|n| n.get_row().levels()[0].as_str());
        assert_eq!(
            names.collect::<std::collections::BTreeSet<_>>(),
            ["after", "before"].into()
        );
        Ok(())
    }

    #[tokio::test]
    async fn outdated_local_metastore_is_not_used() -> Result<(), CubeError> {
        let config = Config::test("outdated_local_metastore");
        let root = tempfile::tempdir()?;
        let start = |node| RocksMetaStore::start_test_node(root.path(), node, &config);
        let old = start("old").await?;
        old.create_schema("not_uploaded".to_string(), false).await?;
        drop(old);
        // Nothing is confirmed yet, and nobody else was here.
        let old = start("old").await?;
        old.get_schema("not_uploaded".to_string()).await?;
        // Clusters without Iceberg tables don't become ones that confirm changes.
        old.check_iceberg_changes_are_saved().await?;
        let marker = root.path().join("remote/metastore-owner/confirms-changes");
        assert!(!marker.exists());
        let levels = |name: &str| vec![name.to_string()];
        let create = async |store: &Arc<RocksMetaStore>, name: &str| {
            store
                .create_iceberg_namespace("lake".to_string(), levels(name), BTreeMap::new())
                .await
        };
        create(&old, "first").await?.unwrap();
        old.drop_iceberg_namespace("lake".to_string(), levels("first"))
            .await?
            .unwrap();
        // The local metastore has the only copy of the changes.
        std::fs::remove_file(root.path().join("remote/metastore-current"))?;
        drop(old);
        let old = start("old").await?;
        old.check_iceberg_changes_are_saved().await?;
        assert!(root.path().join("remote/metastore-current").exists());
        create(&old, "first").await?.unwrap();
        drop(old);
        let old = start("old").await?;
        old.create_schema("kept".to_string(), false).await?;
        drop(old);
        // Starts that die right after their claim, or while they load the metastore.
        let local = root.path().join("old");
        let path = local.join("metastore");
        let path = path.to_str().unwrap();
        let claim = async || {
            let fs = LocalDirRemoteFs::new(Some(root.path().join("remote")), local.clone());
            let fs = BaseRocksStoreFs::new_for_metastore(fs, config.config_obj());
            Ownership::claim(fs, OwnershipTiming::default(), path).await
        };
        claim().await;
        claim().await.set_aside_outdated(path).await?;
        // A start that can't write its claim.
        let owners = root.path().join("remote/metastore-owner");
        let hidden = root.path().join("hidden");
        std::fs::rename(&owners, &hidden)?;
        std::fs::write(&owners, "")?;
        drop(start("old").await?);
        std::fs::remove_file(&owners)?;
        std::fs::rename(&hidden, &owners)?;
        let old = start("old").await?;
        old.get_schema("kept".to_string()).await?;

        create(&start("new").await?, "second").await?.unwrap();
        drop(old);
        // The local metastore stays outdated when a start dies.
        claim().await;
        let old = start("old").await?;
        for name in ["first", "second"] {
            let found = old.iceberg_namespace("lake".to_string(), levels(name));
            assert!(found.await?.is_ok(), "{}", name);
        }
        Ok(())
    }

    #[tokio::test]
    async fn iceberg_catalog_changes() -> Result<(), CubeError> {
        let (_, meta_store) = RocksMetaStore::prepare_test_metastore("iceberg_catalog_changes");
        let store = meta_store.as_ref();
        let lake = || "lake".to_string();
        let db = || vec!["db".to_string()];
        let name = |name: &str| name.to_string();
        use IcebergCatalogError::*;

        let created = store
            .create_iceberg_table(lake(), db(), name("t"), name("v0"))
            .await?;
        assert_eq!(created.unwrap_err(), NamespaceNotFound);
        let properties = BTreeMap::from([(name("location"), name("s3://a"))]);
        store
            .create_iceberg_namespace(lake(), db(), properties.clone())
            .await?
            .unwrap();
        let again = store
            .create_iceberg_namespace(lake(), db(), BTreeMap::new())
            .await?;
        assert_eq!(again.unwrap_err(), NamespaceExists);
        let found = store.iceberg_namespace(lake(), db()).await?.unwrap();
        assert_eq!(found.get_row().properties(), &properties);
        let replaced = BTreeMap::from([(name("owner"), name("me"))]);
        store
            .update_iceberg_namespace(lake(), db(), replaced.clone())
            .await?
            .unwrap();
        let found = store.iceberg_namespace(lake(), db()).await?.unwrap();
        assert_eq!(found.get_row().properties(), &replaced);
        let unknown = store
            .update_iceberg_namespace(lake(), vec![name("x")], replaced)
            .await?;
        assert_eq!(unknown.unwrap_err(), NamespaceNotFound);
        // Every source has names of its own.
        let other = store.iceberg_namespace(name("other"), db()).await?;
        assert_eq!(other.unwrap_err(), NamespaceNotFound);

        for _ in 0..2 {
            // The second request is a repetition of the first one.
            store
                .create_iceberg_table(lake(), db(), name("t"), name("v0"))
                .await?
                .unwrap();
        }
        let again = store
            .create_iceberg_table(lake(), db(), name("t"), name("x0"))
            .await?;
        assert_eq!(again.unwrap_err(), TableExists);

        for _ in 0..2 {
            let committed = store
                .commit_iceberg_table(lake(), db(), name("t"), name("v0"), name("v1"))
                .await?
                .unwrap()
                .into_row();
            assert_eq!(committed.metadata_location(), "v1");
        }
        let late = store
            .commit_iceberg_table(lake(), db(), name("t"), name("v0"), name("x1"))
            .await?;
        assert_eq!(late.unwrap_err(), CommitConflict);

        let dropped = store.drop_iceberg_namespace(lake(), db()).await?;
        assert_eq!(dropped.unwrap_err(), NamespaceNotEmpty);
        store
            .rename_iceberg_table(lake(), db(), name("t"), db(), name("u"))
            .await?
            .unwrap();
        let old = store.iceberg_table(lake(), db(), name("t")).await?;
        assert_eq!(old.unwrap_err(), TableNotFound);
        let tables = store.iceberg_tables(lake(), db()).await?.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].get_row().metadata_location(), "v1");
        store
            .drop_iceberg_table(lake(), db(), name("u"))
            .await?
            .unwrap();

        // Views share the names of tables.
        for _ in 0..2 {
            let view = store
                .create_iceberg_view(lake(), db(), name("v"), name("v0"))
                .await?
                .unwrap();
            assert!(view.get_row().is_view());
        }
        let again = store
            .create_iceberg_table(lake(), db(), name("v"), name("v0"))
            .await?;
        assert_eq!(again.unwrap_err(), TableExists);
        let replaced = store
            .commit_iceberg_table(lake(), db(), name("v"), name("v0"), name("v1"))
            .await?
            .unwrap();
        assert!(replaced.get_row().is_view());
        let dropped = store.drop_iceberg_namespace(lake(), db()).await?;
        assert_eq!(dropped.unwrap_err(), NamespaceNotEmpty);
        store
            .drop_iceberg_table(lake(), db(), name("v"))
            .await?
            .unwrap();

        let nested = vec![name("db"), name("inner")];
        store
            .create_iceberg_namespace(lake(), nested.clone(), BTreeMap::new())
            .await?
            .unwrap();
        let dropped = store.drop_iceberg_namespace(lake(), db()).await?;
        assert_eq!(dropped.unwrap_err(), NamespaceNotEmpty);
        for namespace in [nested, db()] {
            store
                .drop_iceberg_namespace(lake(), namespace)
                .await?
                .unwrap();
        }
        assert!(store.iceberg_namespaces(lake()).await?.is_empty());

        RocksMetaStore::cleanup_test_metastore("iceberg_catalog_changes");
        Ok(())
    }

    #[tokio::test]
    async fn iceberg_catalog_survives_disk_loss() -> Result<(), CubeError> {
        let config = Config::test("iceberg_catalog_survives_disk_loss");
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());
        let db = || vec!["db".to_string()];
        // Nothing uploads in the background, because the processing loops don't run.
        let services = config.configure().await;
        let store = &services.meta_store;
        store
            .create_iceberg_namespace("lake".to_string(), db(), BTreeMap::new())
            .await?
            .unwrap();
        store
            .create_iceberg_table("lake".to_string(), db(), "t".to_string(), "v0".to_string())
            .await?
            .unwrap();

        let table = restore_metastore(&config)
            .await?
            .iceberg_table("lake".to_string(), db(), "t".to_string())
            .await?
            .unwrap();
        assert_eq!(table.get_row().metadata_location(), "v0");
        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());
        Ok(())
    }

    #[tokio::test]
    async fn get_snapshots_list() -> Result<(), CubeError> {
        {
            let config = Config::test("get_snapshots_list");

            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());

            let services = config.configure().await;
            services.start_processing_loops().await?;
            let snapshots = services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .get_snapshots_list()
                .await?;
            assert_eq!(snapshots.len(), 0);
            services
                .meta_store
                .create_schema("foo1".to_string(), false)
                .await?;
            assert_eq!(snapshots.len(), 0);
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            let snapshots = services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .get_snapshots_list()
                .await?;
            assert_eq!(snapshots.len(), 1);
            assert!(snapshots[0].current);
            services
                .meta_store
                .create_schema("foo".to_string(), false)
                .await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            let snapshots = services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .get_snapshots_list()
                .await?;
            assert_eq!(snapshots.len(), 2);
            assert!(!snapshots[0].current);
            assert!(snapshots[1].current);
            services
                .meta_store
                .create_schema("bar".to_string(), false)
                .await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            let snapshots = services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .get_snapshots_list()
                .await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(!snapshots[1].current);
            assert!(snapshots[2].current);
            services.stop_processing_loops().await?;

            Delay::new(Duration::from_millis(2000)).await; // TODO logger init conflict
            fs::remove_dir_all(config.local_dir())?;
        }

        {
            let config = Config::test("get_snapshots_list");

            let services2 = config.configure().await;
            let snapshots = services2
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .get_snapshots_list()
                .await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(!snapshots[1].current);
            assert!(snapshots[2].current);
            fs::remove_dir_all(config.local_dir())?;
            fs::remove_dir_all(config.remote_dir())?;
        }

        Ok(())
    }
    #[tokio::test]
    async fn set_current_snapshot() -> Result<(), CubeError> {
        init_test_logger().await;

        {
            let config = Config::test("set_current_snapshot");

            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());

            let services = config.configure().await;
            services.start_processing_loops().await?;
            let rocks_meta_store = services.rocks_meta_store.as_ref().unwrap();
            services
                .meta_store
                .create_schema("foo1".to_string(), false)
                .await?;
            rocks_meta_store.upload_check_point().await?;
            services
                .meta_store
                .create_schema("foo".to_string(), false)
                .await?;
            rocks_meta_store.upload_check_point().await?;
            services
                .meta_store
                .create_schema("bar".to_string(), false)
                .await?;
            rocks_meta_store.upload_check_point().await?;
            let snapshots = services.meta_store.get_snapshots_list().await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(!snapshots[1].current);
            assert!(snapshots[2].current);

            let res = services.meta_store.set_current_snapshot(111).await;
            assert_eq!(
                res.unwrap_err().to_string(),
                "Metastore snapshot with id 111 don't exists".to_string()
            );

            let res = services
                .meta_store
                .set_current_snapshot(snapshots[2].id)
                .await;
            assert_eq!(
                res.unwrap_err().to_string(),
                format!(
                    "Metastore snapshot with id {} is already current snapshot",
                    snapshots[2].id
                )
            );

            let res = services
                .meta_store
                .set_current_snapshot(snapshots[1].id)
                .await;
            assert!(res.is_ok());

            services
                .meta_store
                .create_schema("bar_after".to_string(), false)
                .await?;
            rocks_meta_store.upload_check_point().await?;
            rocks_meta_store.run_upload().await?;

            let snapshots = services.meta_store.get_snapshots_list().await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(snapshots[1].current);
            assert!(!snapshots[2].current);

            services.stop_processing_loops().await?;

            Delay::new(Duration::from_millis(2000)).await; // TODO logger init conflict
            fs::remove_dir_all(config.local_dir())?;
        }

        {
            let config = Config::test("set_current_snapshot");

            let services2 = config.configure().await;
            let snapshots = services2.meta_store.get_snapshots_list().await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(snapshots[1].current);
            assert!(!snapshots[2].current);
            services2.meta_store.get_schema("foo1".to_string()).await?;
            services2.meta_store.get_schema("foo".to_string()).await?;
            assert!(services2
                .meta_store
                .get_schema("bar".to_string())
                .await
                .is_err());
            assert!(services2
                .meta_store
                .get_schema("bar_after".to_string())
                .await
                .is_err());

            let res = services2
                .meta_store
                .set_current_snapshot(snapshots[2].id)
                .await;
            assert!(res.is_ok());
            Delay::new(Duration::from_millis(2000)).await; // TODO logger init conflict
            fs::remove_dir_all(config.local_dir())?;
        }

        {
            let config = Config::test("set_current_snapshot");

            let services3 = config.configure().await;
            let snapshots = services3.meta_store.get_snapshots_list().await?;
            assert_eq!(snapshots.len(), 3);
            assert!(!snapshots[0].current);
            assert!(!snapshots[1].current);
            assert!(snapshots[2].current);
            services3.meta_store.get_schema("foo1".to_string()).await?;
            services3.meta_store.get_schema("foo".to_string()).await?;
            services3.meta_store.get_schema("bar".to_string()).await?;
            services3
                .meta_store
                .get_schema("bar_after".to_string())
                .await?;
            fs::remove_dir_all(config.local_dir())?;
            fs::remove_dir_all(config.remote_dir())?;
        }

        Ok(())
    }

    #[tokio::test]
    async fn upload_logs_without_snapshots() -> Result<(), CubeError> {
        let config = Config::test("upload_logs_without_snapshots");

        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());

        let services = config.configure().await;

        services.start_processing_loops().await?;
        let rocks_meta_store = services.rocks_meta_store.as_ref().unwrap();
        let remote_fs = services
            .injector
            .get_service::<dyn RemoteFs>("original_remote_fs")
            .await;
        services
            .meta_store
            .create_schema("foo1".to_string(), false)
            .await?;
        // The first upload has no snapshot to add a log to, so it uploads the snapshot itself.
        rocks_meta_store.run_upload().await?;
        let uploaded = remote_fs.list("metastore-".to_string()).await?;
        assert!(uploaded.contains(&"metastore-current".to_string()));
        assert!(!uploaded.iter().any(|n| n.contains("-logs")));

        services
            .meta_store
            .create_schema("bar".to_string(), false)
            .await?;

        rocks_meta_store.run_upload().await?;

        let uploaded = remote_fs.list("metastore-".to_string()).await?;

        let logs_uploaded = uploaded
            .into_iter()
            .filter(|n| n.contains("-logs"))
            .collect::<Vec<_>>();

        assert_eq!(logs_uploaded.len(), 1);

        rocks_meta_store.run_upload().await?;

        let uploaded = remote_fs.list("metastore-".to_string()).await?;

        let logs_uploaded = uploaded
            .into_iter()
            .filter(|n| n.contains("-logs"))
            .collect::<Vec<_>>();

        assert_eq!(logs_uploaded.len(), 1);

        services
            .meta_store
            .create_schema("bar2".to_string(), false)
            .await?;

        rocks_meta_store.run_upload().await?;

        let uploaded = remote_fs.list("metastore-".to_string()).await?;

        let logs_uploaded = uploaded
            .into_iter()
            .filter(|n| n.contains("-logs"))
            .collect::<Vec<_>>();

        assert_eq!(logs_uploaded.len(), 2);

        let _ = fs::remove_dir_all(config.local_dir());
        let _ = fs::remove_dir_all(config.remote_dir());

        Ok(())
    }

    #[tokio::test]
    async fn log_replay_ordering() -> Result<(), CubeError> {
        init_test_logger().await;

        {
            let config = Config::test("log_replay_ordering");

            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());

            let services = config.configure().await;
            services.start_processing_loops().await?;
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            for i in 0..100 {
                let schema = services
                    .meta_store
                    .create_schema(format!("foo{}", i), false)
                    .await?;
                services
                    .rocks_meta_store
                    .as_ref()
                    .unwrap()
                    .run_upload()
                    .await?;
                let table = services
                    .meta_store
                    .create_table(
                        format!("foo{}", i),
                        format!("table{}", i),
                        vec![Column::new("foo".to_string(), ColumnType::String, 0)],
                        None,
                        None,
                        Vec::new(),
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
                    .rocks_meta_store
                    .as_ref()
                    .unwrap()
                    .run_upload()
                    .await?;
                services.meta_store.drop_table(table.get_id()).await?;
                services
                    .rocks_meta_store
                    .as_ref()
                    .unwrap()
                    .run_upload()
                    .await?;
                services
                    .meta_store
                    .delete_schema_by_id(schema.get_id())
                    .await?;
                services
                    .rocks_meta_store
                    .as_ref()
                    .unwrap()
                    .run_upload()
                    .await?;
            }
            services.stop_processing_loops().await?;
            Delay::new(Duration::from_millis(2000)).await;
            fs::remove_dir_all(config.local_dir())?;
        }

        {
            let config = Config::test("log_replay_ordering");

            let services2 = config.configure().await;
            let tables = services2.meta_store.get_tables_with_path(true).await?;
            assert_eq!(tables.len(), 0);
            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());
        }

        Ok(())
    }

    #[tokio::test]
    async fn discard_logs() -> Result<(), CubeError> {
        {
            let config = Config::test("discard_logs");

            let _ = fs::remove_dir_all(config.local_dir());
            let _ = fs::remove_dir_all(config.remote_dir());

            let services = config.configure().await;
            services.start_processing_loops().await?;
            services
                .meta_store
                .create_schema("foo1".to_string(), false)
                .await?;
            while !services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .has_pending_changes()
                .await?
            {
                futures_timer::Delay::new(Duration::from_millis(100)).await;
            }
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .run_upload()
                .await?;
            services
                .meta_store
                .create_schema("foo".to_string(), false)
                .await?;
            while !services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .has_pending_changes()
                .await?
            {
                futures_timer::Delay::new(Duration::from_millis(100)).await;
            }
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .upload_check_point()
                .await?;
            services
                .meta_store
                .create_schema("bar".to_string(), false)
                .await?;
            while !services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .has_pending_changes()
                .await?
            {
                futures_timer::Delay::new(Duration::from_millis(100)).await;
            }
            services
                .rocks_meta_store
                .as_ref()
                .unwrap()
                .run_upload()
                .await?;
            services.stop_processing_loops().await?;

            Delay::new(Duration::from_millis(2000)).await; // TODO logger init conflict
            fs::remove_dir_all(config.local_dir())?;
            let list = LocalDirRemoteFs::list_recursive(
                config.remote_dir().clone(),
                "metastore-".to_string(),
            )
            .await?;
            let re = Regex::new(r"(\d+).flex")?;
            let last_log = list
                .iter()
                .filter(|f| re.captures(f.remote_path()).is_some())
                .max_by_key(|f| {
                    re.captures(f.remote_path())
                        .unwrap()
                        .get(1)
                        .map(|m| m.as_str().parse::<u64>().unwrap())
                })
                .unwrap();
            let file_path = config.remote_dir().join(last_log.remote_path());
            println!("Truncating {:?}", file_path);
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(file_path.clone())?;
            println!("Size {}", file.metadata()?.len());
            file.set_len(50)?;
        }

        {
            let config = Config::test("discard_logs");

            let services2 = config.configure().await;
            services2.meta_store.get_schema("foo1".to_string()).await?;
            services2.meta_store.get_schema("foo".to_string()).await?;

            fs::remove_dir_all(config.local_dir())?;
            fs::remove_dir_all(config.remote_dir())?;
        }

        Ok(())
    }

    #[tokio::test]
    async fn swap_chunks() -> Result<(), CubeError> {
        let config = Config::test("swap_chunks");
        let store_path = env::current_dir()?.join("swap_chunks_test-local");
        let remote_store_path = env::current_dir()?.join("swap_chunks_test-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            meta_store.create_schema("foo".to_string(), false).await?;
            let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
            meta_store
                .create_table(
                    "foo".to_string(),
                    "bar".to_string(),
                    cols.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
            let partition = meta_store.get_partition(1).await?;

            //============= trying to swap same source chunks twice ==============

            let mut source_ids: Vec<u64> = Vec::new();
            let ch = meta_store
                .create_chunk(partition.get_id(), 10, None, None, true)
                .await?;
            source_ids.push(ch.get_id());
            meta_store.chunk_uploaded(ch.get_id()).await?;

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            source_ids.push(ch.get_id());
            meta_store.chunk_uploaded(ch.get_id()).await?;

            let dest_chunk = meta_store
                .create_chunk(partition.get_id(), 26, None, None, true)
                .await?;
            assert_eq!(dest_chunk.get_row().active(), false);

            let dest_chunk2 = meta_store
                .create_chunk(partition.get_id(), 26, None, None, true)
                .await?;
            assert_eq!(dest_chunk2.get_row().active(), false);

            meta_store
                .swap_chunks(
                    source_ids.clone(),
                    vec![(dest_chunk.get_id(), Some(26))],
                    None,
                )
                .await?;

            for id in source_ids.iter() {
                let ch = meta_store.get_chunk(id.to_owned()).await?;
                assert_eq!(ch.get_row().active(), false);
            }

            let ch = meta_store.get_chunk(dest_chunk.get_id()).await?;
            assert_eq!(ch.get_row().active(), true);

            meta_store
                .swap_chunks(
                    source_ids.clone(),
                    vec![(dest_chunk2.get_id(), Some(26))],
                    None,
                )
                .await
                .expect_err("Source chunk 1 is not active when swapping of (1, 2) to (3) chunks");

            //============= trying to use already active chunk as destination of swap ==============
            let mut source_ids: Vec<u64> = Vec::new();
            let ch = meta_store
                .create_chunk(partition.get_id(), 10, None, None, true)
                .await?;
            source_ids.push(ch.get_id());
            meta_store.chunk_uploaded(ch.get_id()).await?;

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            source_ids.push(ch.get_id());
            meta_store.chunk_uploaded(ch.get_id()).await?;

            meta_store
                .swap_chunks(
                    source_ids.clone(),
                    vec![(dest_chunk.get_id(), Some(26))],
                    None,
                )
                .await
                .expect_err(
                    "Destination chunk 3 is already active when swapping of (5, 6) to (3) chunks",
                );

            for id in source_ids.iter() {
                let ch = meta_store.get_chunk(id.to_owned()).await?;
                assert_eq!(ch.get_row().active(), true);
            }
        }

        assert!(true);
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn delete_old_snapshots() -> Result<(), CubeError> {
        let metastore_snapshots_lifetime_secs = 1;
        let config = Config::test("delete_old_snapshots").update_config(|mut obj| {
            obj.metastore_snapshots_lifetime = metastore_snapshots_lifetime_secs;
            obj.minimum_metastore_snapshots_count = 2;
            obj
        });
        let store_path = env::current_dir()?.join("delete_old_snapshots-local");
        let remote_store_path = env::current_dir()?.join("delete_old_snapshots-remote");
        let _ = fs::remove_dir_all(&store_path);
        let _ = fs::remove_dir_all(&remote_store_path);
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            // let list = remote_fs.list("metastore-".to_owned()).await?;
            // assert_eq!(0, list.len(), "remote fs list: {:?}", list);

            let uploaded =
                BaseRocksStoreFs::list_files_by_snapshot(remote_fs.as_ref(), "metastore").await?;
            assert_eq!(uploaded.len(), 0);

            meta_store.create_schema("foo1".to_string(), false).await?;

            meta_store.upload_check_point().await?;
            let uploaded1 =
                BaseRocksStoreFs::list_files_by_snapshot(remote_fs.as_ref(), "metastore").await?;

            assert_eq!(uploaded1.len(), 1);

            meta_store.create_schema("foo2".to_string(), false).await?;

            meta_store.upload_check_point().await?;

            let uploaded2 =
                BaseRocksStoreFs::list_files_by_snapshot(remote_fs.as_ref(), "metastore").await?;

            assert_eq!(uploaded2.len(), 2);

            meta_store.create_schema("foo3".to_string(), false).await?;

            meta_store.upload_check_point().await?;

            let uploaded3 =
                BaseRocksStoreFs::list_files_by_snapshot(remote_fs.as_ref(), "metastore").await?;

            assert_eq!(
                uploaded3.len(),
                3,
                "uploaded3 keys: {}",
                uploaded3.keys().join(", ")
            );

            meta_store.create_schema("foo4".to_string(), false).await?;

            tokio::time::sleep(Duration::from_millis(
                metastore_snapshots_lifetime_secs * 1000 + 100,
            ))
            .await;
            meta_store.upload_check_point().await?;

            let uploaded4 =
                BaseRocksStoreFs::list_files_by_snapshot(remote_fs.as_ref(), "metastore").await?;

            // Should have 2 remaining snapshots because 2 is the minimum.
            assert_eq!(uploaded4.len(), 2);
        }

        let _ = fs::remove_dir_all(&store_path);
        let _ = fs::remove_dir_all(&remote_store_path);

        Ok(())
    }

    #[tokio::test]
    async fn swap_active_partitions() -> Result<(), CubeError> {
        let config = Config::test("swap_active_partitions");
        let store_path = env::current_dir()?.join("swap_active_partitions_test-local");
        let remote_store_path = env::current_dir()?.join("swap_active_partitions_test-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            meta_store.create_schema("foo".to_string(), false).await?;
            let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
            meta_store
                .create_table(
                    "foo".to_string(),
                    "bar".to_string(),
                    cols.clone(),
                    None,
                    None,
                    vec![],
                    true,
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
            let partition = meta_store.get_partition(1).await?;

            let mut source_chunks: Vec<IdRow<Chunk>> = Vec::new();
            let ch = meta_store
                .create_chunk(partition.get_id(), 10, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let dest_partition = meta_store
                .create_partition(Partition::new_child(&partition, None))
                .await?;

            meta_store
                .swap_active_partitions(
                    vec![(partition.clone(), source_chunks.clone())],
                    vec![(dest_partition.clone(), 10)],
                    vec![(26, (None, None), (None, None))],
                )
                .await?;
            assert_eq!(
                meta_store.get_partition(1).await?.get_row().is_active(),
                false
            );
            assert_eq!(
                meta_store
                    .get_partition(dest_partition.get_id())
                    .await?
                    .get_row()
                    .is_active(),
                true
            );
            for c in source_chunks.iter() {
                assert_eq!(
                    meta_store.get_chunk(c.get_id()).await?.get_row().active(),
                    false
                );
            }

            //==================  Source partition is not active ===============

            let mut source_chunks: Vec<IdRow<Chunk>> = Vec::new();
            let ch = meta_store
                .create_chunk(partition.clone().get_id(), 10, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let dest_partition = meta_store
                .create_partition(Partition::new_child(&partition, None))
                .await?;

            match meta_store
                .swap_active_partitions(
                    vec![(partition, source_chunks.clone())],
                    vec![(dest_partition.clone(), 10)],
                    vec![(26, (None, None), (None, None))],
                )
                .await
            {
                Ok(_) => assert!(false),
                Err(CubeError { message, .. }) => {
                    assert!(message.starts_with("Current partition is not active"))
                }
            };

            //==================  Source chunks is not active ===============

            let mut source_chunks: Vec<IdRow<Chunk>> = Vec::new();

            let partition = meta_store
                .get_active_partitions_by_index_id(1)
                .await?
                .first()
                .unwrap()
                .to_owned();
            let ch = meta_store
                .create_chunk(partition.clone().get_id(), 10, None, None, true)
                .await?;
            source_chunks.push(ch);

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            source_chunks.push(ch);

            let dest_partition = meta_store
                .create_partition(Partition::new_child(&partition, None))
                .await?;

            let dest_row_count = partition.get_row().main_table_row_count() + 26;

            match meta_store
                .swap_active_partitions(
                    vec![(partition, source_chunks.clone())],
                    vec![(dest_partition.clone(), 10)],
                    vec![(dest_row_count, (None, None), (None, None))],
                )
                .await
            {
                Ok(_) => assert!(false),
                Err(CubeError { message, .. }) => {
                    assert!(message.starts_with("Current chunk is not active"))
                }
            };

            //===================== Destination partition is active ================
            let mut source_chunks: Vec<IdRow<Chunk>> = Vec::new();

            let partition = meta_store
                .get_active_partitions_by_index_id(1)
                .await?
                .first()
                .unwrap()
                .to_owned();
            let ch = meta_store
                .create_chunk(partition.clone().get_id(), 10, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let ch = meta_store
                .create_chunk(partition.get_id(), 16, None, None, true)
                .await?;
            meta_store.chunk_uploaded(ch.get_id()).await?;
            source_chunks.push(ch);

            let dest_row_count = partition.get_row().main_table_row_count() + 26;

            match meta_store
                .swap_active_partitions(
                    vec![(partition.clone(), source_chunks.clone())],
                    vec![(partition.clone(), 10)],
                    vec![(dest_row_count, (None, None), (None, None))],
                )
                .await
            {
                Ok(_) => assert!(false),
                Err(CubeError { message, .. }) => {
                    assert!(message.starts_with("New partition is already active"))
                }
            };
        }

        assert!(true);
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn job_priority_test() -> Result<(), CubeError> {
        let config = Config::test("job_priority_test");
        let store_path = env::current_dir()?.join("test-job-priority-local");
        let remote_store_path = env::current_dir()?.join("test-job-priority-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 1),
                    JobType::InMemoryChunksCompaction,
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 1),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 2),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 3),
                    JobType::InMemoryChunksCompaction,
                    "node1".to_string(),
                ))
                .await?;

            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 11),
                    JobType::PartitionCompaction,
                    "node2".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 12),
                    JobType::PartitionCompaction,
                    "node2".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 13),
                    JobType::InMemoryChunksCompaction,
                    "node2".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 11),
                    JobType::InMemoryChunksCompaction,
                    "node2".to_string(),
                ))
                .await?;

            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::InMemoryChunksCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 1)
            );

            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::InMemoryChunksCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 3)
            );

            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::PartitionCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 1)
            );

            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::PartitionCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 2)
            );

            let job = meta_store
                .start_processing_job("node2".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::InMemoryChunksCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 13)
            );

            let job = meta_store
                .start_processing_job("node2".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::InMemoryChunksCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 11)
            );

            let job = meta_store
                .start_processing_job("node2".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::PartitionCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 11)
            );

            let job = meta_store
                .start_processing_job("node2".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(job.get_row().job_type(), &JobType::PartitionCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 12)
            );
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn job_pool_selector_test() -> Result<(), CubeError> {
        let config = Config::test("job_pool_selector_test");
        let store_path = env::current_dir()?.join("test-job-pool-selector-local");
        let remote_store_path = env::current_dir()?.join("test-job-pool-selector-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Tables, 1),
                    JobType::TableImportCSV("file.csv".to_string()),
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Tables, 2),
                    JobType::TableImportCSV("stream:topic".to_string()),
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 1),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?;

            // Short-term pool picks the non-stream CSV import and the compaction,
            // never the streaming import.
            let mut short_term = Vec::new();
            while let Some(job) = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
            {
                short_term.push((
                    job.get_row().row_reference().clone(),
                    job.get_row().job_type().clone(),
                ));
            }
            assert_eq!(short_term.len(), 2);
            assert!(short_term.contains(&(
                RowKey::Table(TableId::Tables, 1),
                JobType::TableImportCSV("file.csv".to_string())
            )));
            assert!(short_term.contains(&(
                RowKey::Table(TableId::Partitions, 1),
                JobType::PartitionCompaction
            )));

            // Long-term pool picks only the streaming CSV import.
            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::LongTerm)
                .await?
                .unwrap();
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Tables, 2)
            );
            assert_eq!(
                job.get_row().job_type(),
                &JobType::TableImportCSV("stream:topic".to_string())
            );
            assert!(meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::LongTerm)
                .await?
                .is_none());
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn csv_import_pool_test() -> Result<(), CubeError> {
        let config = Config::test("csv_import_pool_test");
        let store_path = env::current_dir()?.join("test-csv-import-pool-local");
        let remote_store_path = env::current_dir()?.join("test-csv-import-pool-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;

            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Tables, 1),
                    JobType::TableImportCSV("file.csv".to_string()),
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Tables, 2),
                    JobType::TableImportCSV("stream:topic".to_string()),
                    "node1".to_string(),
                ))
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 1),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?;

            // The reserved CSV pool picks only the non-stream CSV import and ignores
            // compaction and streaming imports.
            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::CsvImport)
                .await?
                .unwrap();
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Tables, 1)
            );
            assert!(meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::CsvImport)
                .await?
                .is_none());

            // The regular pool still handles the remaining compaction job; the CSV import
            // is already reserved above, so it is not picked twice.
            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .unwrap();
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 1)
            );
            assert!(meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .is_none());
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    #[tokio::test]
    async fn start_processing_job_skips_unknown() -> Result<(), CubeError> {
        let config = Config::test("start_processing_job_skips_unknown");
        let store_path = env::current_dir()?.join("test-skip-unknown-local");
        let remote_store_path = env::current_dir()?.join("test-skip-unknown-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            // Simulate a job written by a newer binary: insert an Unknown-typed row
            // directly (add_job intentionally refuses Unknown). It must not block the
            // worker from picking up its other scheduled jobs.
            meta_store
                .write_operation("test_insert_unknown_job", |db_ref, batch_pipe| {
                    JobRocksTable::new(db_ref).insert(
                        Job::new(
                            RowKey::Table(TableId::Partitions, 1),
                            JobType::Unknown,
                            "node1".to_string(),
                        ),
                        batch_pipe,
                    )?;
                    Ok(())
                })
                .await?;
            meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 2),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?;

            let job = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .expect("the known job must be selected, not blocked by the unknown one");
            assert_eq!(job.get_row().job_type(), &JobType::PartitionCompaction);
            assert_eq!(
                job.get_row().row_reference(),
                &RowKey::Table(TableId::Partitions, 2)
            );

            // The Unknown job is still scheduled but never selected.
            assert!(meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
                .is_none());

            // Scan paths over all jobs keep working (the unknown job is still present).
            assert!(meta_store
                .get_orphaned_jobs(Duration::from_secs(0))
                .await
                .is_ok());

            // The cleanup sweep removes the unknown job and leaves the known one.
            assert_eq!(meta_store.delete_unknown_jobs().await?, 1);
            assert_eq!(meta_store.delete_unknown_jobs().await?, 0);

            let remaining = meta_store.all_jobs().await?;
            assert_eq!(remaining.len(), 1);
            assert_eq!(
                remaining[0].get_row().job_type(),
                &JobType::PartitionCompaction
            );

            // The RowReference index is consistent after the cleanup-time rebuild:
            // re-adding a job for the freed reference works (no phantom dedup hit).
            assert!(meta_store
                .add_job(Job::new(
                    RowKey::Table(TableId::Partitions, 1),
                    JobType::PartitionCompaction,
                    "node1".to_string(),
                ))
                .await?
                .is_some());
        }
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    async fn picked_job_order(
        name: &str,
        order_by_table: bool,
        import_job_timeout: u64,
    ) -> Result<Vec<String>, CubeError> {
        let config = Config::test(name).update_config(|mut c| {
            c.job_order_by_table_enabled = order_by_table;
            c.import_job_timeout = import_job_timeout;
            c
        });
        let store_path = env::current_dir()?.join(format!("{}-local", name));
        let remote_store_path = env::current_dir()?.join(format!("{}-remote", name));
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());
        let mut picked = Vec::new();
        {
            let meta_store = RocksMetaStore::new(
                store_path.clone().join("metastore").as_path(),
                BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
                config.config_obj(),
            )?;
            let mut names = HashMap::new();
            let add = async |key: RowKey| {
                tokio::time::sleep(Duration::from_millis(2)).await;
                meta_store
                    .add_job(Job::new(
                        key,
                        JobType::PartitionCompaction,
                        "node1".to_string(),
                    ))
                    .await
            };
            let create = async |table: &str, is_ready: bool, locations: Option<Vec<String>>| {
                tokio::time::sleep(Duration::from_millis(2)).await;
                meta_store
                    .create_table(
                        "s".to_string(),
                        table.to_string(),
                        vec![Column::new("c".to_string(), ColumnType::Int, 0)],
                        locations,
                        None,
                        vec![],
                        is_ready,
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
                    .await
            };
            meta_store.create_schema("s".to_string(), false).await?;
            names.insert(RowKey::Table(TableId::WALs, 1), "wal_before");
            add(RowKey::Table(TableId::WALs, 1)).await?;
            let stream = create("stream", false, Some(vec!["stream://src/t".to_string()])).await?;
            let first = create("first", false, None).await?;
            let second = create("second", false, None).await?;
            let ready = create("ready", true, None).await?;
            let first_index = meta_store.get_table_indexes(first.get_id()).await?[0].get_id();
            let first_partition = meta_store
                .get_active_partitions_by_index_id(first_index)
                .await?[0]
                .get_id();
            for (key, name) in [
                // Its table is gone, as after a table drop.
                (RowKey::Table(TableId::Tables, 999), "dropped_table"),
                (RowKey::Table(TableId::Tables, second.get_id()), "second"),
                (RowKey::Table(TableId::Tables, ready.get_id()), "ready"),
                (RowKey::Table(TableId::Partitions, first_partition), "first"),
                (RowKey::Table(TableId::WALs, 2), "wal_after"),
                (RowKey::Table(TableId::Tables, stream.get_id()), "stream"),
                // Its partition is gone, as after a table drop.
                (RowKey::Table(TableId::Partitions, 999), "dropped"),
            ] {
                names.insert(key.clone(), name);
                add(key).await?;
            }
            while let Some(job) = meta_store
                .start_processing_job("node1".to_string(), JobRunnerPool::Regular)
                .await?
            {
                picked.push(names[job.get_row().row_reference()].to_string());
            }
        }
        let _ = fs::remove_dir_all(store_path);
        let _ = fs::remove_dir_all(remote_store_path);
        Ok(picked)
    }

    #[tokio::test]
    async fn start_processing_job_order_by_table() -> Result<(), CubeError> {
        assert_eq!(
            picked_job_order("start_processing_job_order_by_job_id", false, 600).await?,
            vec![
                "wal_before",
                "dropped_table",
                "second",
                "ready",
                "first",
                "wal_after",
                "stream",
                "dropped"
            ]
        );
        // A dropped table's job goes first and not-ready tables run in creation order; nothing
        // enqueued after the streaming job, not even a dropped partition's job, goes before it.
        assert_eq!(
            picked_job_order("start_processing_job_order_by_table", true, 600).await?,
            vec![
                "dropped_table",
                "wal_before",
                "first",
                "second",
                "ready",
                "wal_after",
                "stream",
                "dropped"
            ]
        );
        // With no time left before the create-table deadline, tables get no boost.
        assert_eq!(
            picked_job_order("start_processing_job_order_by_table_no_boost", true, 0).await?,
            vec![
                "dropped_table",
                "wal_before",
                "second",
                "ready",
                "first",
                "wal_after",
                "stream",
                "dropped"
            ]
        );
        Ok(())
    }

    #[test]
    fn pick_job_by_arrival_runs_table_compaction_before_its_imports_only_when_deferred() {
        let table_created = Utc::now();
        let job = |id: u64, job_type: JobType| {
            (
                Arrival::Plain(table_created),
                IdRow::new(
                    id,
                    Job::new(
                        RowKey::Table(TableId::Tables, 1),
                        job_type,
                        "node1".to_string(),
                    ),
                ),
            )
        };
        let jobs = || {
            vec![
                job(1, JobType::TableImportCSV("a.csv".to_string())),
                job(2, JobType::TableImportCSV("b.csv".to_string())),
                job(3, JobType::PartitionCompaction),
            ]
        };
        assert_eq!(pick_job_by_arrival(jobs(), true).unwrap().get_id(), 3);
        assert_eq!(pick_job_by_arrival(jobs(), false).unwrap().get_id(), 1);
    }

    #[tokio::test]
    async fn replay_handle_location_length_guard_test() -> Result<(), CubeError> {
        let config = Config::test("replay_handle_location_length_guard_test");
        let store_path = env::current_dir()?.join("rh-guard-local");
        let remote_store_path = env::current_dir()?.join("rh-guard-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        let meta_store = RocksMetaStore::new(
            store_path.join("metastore").as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
        )?;

        meta_store.create_schema("foo".to_string(), false).await?;
        let mut columns = Vec::new();
        columns.push(Column::new("col1".to_string(), ColumnType::Int, 0));

        let locations = vec![
            "stream://k/T/0".to_string(),
            "stream://k/T/1".to_string(),
            "stream://k/T/2".to_string(),
        ];
        let table = meta_store
            .create_table(
                "foo".to_string(),
                "boo".to_string(),
                columns.clone(),
                Some(locations),
                None,
                vec![],
                true,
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

        let mismatching = Some(vec![Some(SeqPointer::new(Some(0), Some(1))); 6]);
        assert!(meta_store
            .create_replay_handle_from_seq_pointers(table.get_id(), mismatching)
            .await
            .is_err());
        assert!(meta_store
            .get_replay_handles_by_table(table.get_id())
            .await?
            .is_empty());

        let matching = Some(vec![Some(SeqPointer::new(Some(0), Some(1))); 3]);
        meta_store
            .create_replay_handle_from_seq_pointers(table.get_id(), matching)
            .await?;
        assert_eq!(
            meta_store
                .get_replay_handles_by_table(table.get_id())
                .await?
                .len(),
            1
        );

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }
}

impl RocksMetaStore {
    fn swap_chunks_impl(
        deactivate_ids: Vec<u64>,
        uploaded_ids_and_sizes: Vec<(u64, Option<u64>)>,
        db_ref: DbTableRef,
        batch_pipe: &mut BatchPipe<'_, RocksMetaStore>,
        check_rows: bool,
        new_replay_handle_id: Option<u64>,
    ) -> Result<(), CubeError> {
        trace!(
            "Swapping chunks: deactivating ({}), activating ({})",
            deactivate_ids.iter().join(", "),
            uploaded_ids_and_sizes.iter().map(|(id, _)| id).join(", ")
        );
        let chunks = ChunkRocksTable::new(db_ref.clone());
        let mut partition_to_row_diffs = HashMap::<u64, i64>::new();
        let mut deactivated_row_count = 0;
        let mut activated_row_count = 0;
        for id in deactivate_ids.iter() {
            let chunk = chunks.get_row_or_not_found(*id)?;
            if !chunk.get_row().active() {
                return Err(CubeError::internal(format!(
                    "Source chunk {} is not active when swapping of ({}) to ({}) chunks",
                    id,
                    deactivate_ids.iter().join(", "),
                    uploaded_ids_and_sizes.iter().map(|(id, _)| id).join(", ")
                )));
            }
            deactivated_row_count += chunk.get_row().row_count;
            *partition_to_row_diffs
                .entry(chunk.get_row().partition_id)
                .or_default() -= chunk.get_row().row_count as i64;
            chunks.update_with_fn(*id, |row| row.deactivate(), batch_pipe)?;
        }
        for (id, file_size) in uploaded_ids_and_sizes.iter() {
            let chunk = chunks.get_row_or_not_found(*id)?;
            if chunk.get_row().active() {
                return Err(CubeError::internal(format!(
                    "Destination chunk {} is already active when swapiping of ({}) to ({}) chunks",
                    id,
                    deactivate_ids.iter().join(", "),
                    uploaded_ids_and_sizes.iter().map(|(id, _)| id).join(", ")
                )));
            }
            activated_row_count += chunk.get_row().row_count;
            *partition_to_row_diffs
                .entry(chunk.get_row().partition_id)
                .or_default() += chunk.get_row().row_count as i64;
            chunks.update_with_res_fn(
                *id,
                |row| {
                    let mut updated = row.set_uploaded(true);
                    if let Some(file_size) = file_size {
                        updated = updated.set_file_size(*file_size)?;
                    }
                    updated = updated.set_replay_handle_id(new_replay_handle_id);
                    Ok(updated)
                },
                batch_pipe,
            )?;
        }
        if check_rows && deactivate_ids.len() > 0 && activated_row_count != deactivated_row_count {
            return Err(CubeError::internal(format!(
                "Deactivated row count ({}) doesn't match activated row count ({}) during swap of ({}) to ({}) chunks",
                deactivated_row_count,
                activated_row_count,
                deactivate_ids.iter().join(", "),
                uploaded_ids_and_sizes.iter().map(|(id, _)| id).join(", ")
            )));
        }
        // Update row counts of multi partitions.
        let partitions = PartitionRocksTable::new(db_ref.clone());
        let mut multipart_to_row_diffs = HashMap::<u64, i64>::new();
        for (p, diff) in partition_to_row_diffs {
            let p = partitions.get_row_or_not_found(p)?;
            let m = match p.get_row().multi_partition_id {
                None => continue,
                Some(m) => m,
            };
            *multipart_to_row_diffs.entry(m).or_default() += diff;
        }
        let multi_partitions = MultiPartitionRocksTable::new(db_ref.clone());
        for (m, diff) in multipart_to_row_diffs {
            if diff == 0 {
                continue;
            }
            multi_partitions.update_with_fn(
                m,
                |m| {
                    if 0 < diff {
                        m.add_rows(diff as u64)
                    } else {
                        m.subtract_rows((-diff) as u64)
                    }
                },
                batch_pipe,
            )?;
        }
        Ok(())
    }
}

impl RocksMetaStore {
    fn drop_index(
        db: DbTableRef,
        pipe: &mut BatchPipe<'_, RocksMetaStore>,
        index_id: u64,
        update_multi_partitions: bool,
    ) -> Result<(), CubeError> {
        let partitions_table = PartitionRocksTable::new(db.clone());
        let partitions = partitions_table.get_rows_by_index(
            &PartitionIndexKey::ByIndexId(index_id),
            &PartitionRocksIndex::IndexId,
        )?;

        let chunks_table = ChunkRocksTable::new(db.clone());
        let multi_partitions_table = MultiPartitionRocksTable::new(db.clone());
        for partition in partitions.into_iter() {
            let mut removed_rows = 0;
            if partition.get_row().is_active() {
                removed_rows += partition.get_row().main_table_row_count;
            }
            let chunks = chunks_table.get_rows_by_index(
                &ChunkIndexKey::ByPartitionId(partition.get_id()),
                &ChunkRocksIndex::PartitionId,
            )?;
            for chunk in chunks.into_iter() {
                if chunk.get_row().active {
                    removed_rows += chunk.get_row().row_count;
                }
                chunks_table.delete(chunk.get_id(), pipe)?;
            }
            partitions_table.delete(partition.get_id(), pipe)?;

            if update_multi_partitions {
                if let Some(m) = partition.get_row().multi_partition_id {
                    multi_partitions_table.update_with_fn(
                        m,
                        |r| r.subtract_rows(removed_rows),
                        pipe,
                    )?;
                }
            }
        }
        IndexRocksTable::new(db.clone()).delete(index_id, pipe)?;
        Ok(())
    }
}
