use crate::config::ConfigObj;
use crate::metastore::ownership::{Confirmation, Ownership};
use crate::metastore::{MetaStoreEvent, MetaStoreFs};
use crate::util::time_span::warn_long;

use crate::CubeError;
use async_trait::async_trait;
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use datafusion::cube_ext;

use cuberockstore::rocksdb::backup::{BackupEngine, BackupEngineOptions, RestoreOptions};
use cuberockstore::rocksdb::checkpoint::Checkpoint;
use cuberockstore::rocksdb::{
    DBCompressionType, Env, Snapshot, WriteBatch, WriteBatchIterator, DB,
};
use log::{error, info, trace};
use serde::{Deserialize, Serialize};
use serde_repr::*;
use std::collections::HashMap;
use std::fmt::Debug;
use std::io::{Cursor, Read, Write};

use crate::app_metrics;
use crate::metastore::snapshot_info::SnapshotInfo;
use crate::util::metrics;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use cuberockstore::rocksdb;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};
use std::{env, mem, time};
use tokio::fs;
use tokio::fs::File;
use tokio::sync::broadcast::Sender;
use tokio::sync::{oneshot, Mutex as AsyncMutex, Notify, RwLock};

macro_rules! enum_from_primitive_impl {
    ($name:ident, $( $variant:ident )*) => {
        impl TryFrom<u32> for $name {
            type Error = crate::CubeError;

            fn try_from(n: u32) -> Result<Self, Self::Error> {
                $( if n == $name::$variant as u32 {
                    Ok($name::$variant)
                } else )* {
                    Err(crate::CubeError::internal(
                        format!("Unknown {}: {}", stringify!($name), n)
                    ))
                }
            }
        }
    };
}

macro_rules! enum_from_primitive {
    (
        $( #[$enum_attr:meta] )*
        pub enum $name:ident {
            $( $( $( #[$variant_attr:meta] )* $variant:ident ),+ = $discriminator:expr ),*
        }
    ) => {
        $( #[$enum_attr] )*
        pub enum $name {
            $( $( $( #[$variant_attr] )* $variant ),+ = $discriminator ),*
        }
        enum_from_primitive_impl! { $name, $( $( $variant )+ )* }
    };
}

enum_from_primitive! {
    #[derive(Copy, Clone, Eq, PartialEq, Debug, Serialize, Deserialize, Hash)]
    pub enum TableId {
        Schemas = 0x0100,
        Tables = 0x0200,
        Indexes = 0x0300,
        Partitions = 0x0400,
        Chunks = 0x0500,
        WALs = 0x0600,
        Jobs = 0x0700,
        Sources = 0x0800,
        MultiIndexes = 0x0900,
        MultiPartitions = 0x0A00,
        ReplayHandles = 0x0B00,
        CacheItems = 0x0C00,
        QueueItems = 0x0D00,
        QueueResults = 0x0E00,
        TraceObjects = 0x0F00,
        QueueItemPayload = 0x1000,
        IcebergNamespaces = 0x1100,
        IcebergTables = 0x1200,
        IcebergStages = 0x1300
    }
}

impl TableId {
    #[inline]
    pub fn has_ttl(&self) -> bool {
        match self {
            TableId::Schemas => false,
            TableId::Tables => false,
            TableId::Indexes => false,
            TableId::Partitions => false,
            TableId::Chunks => false,
            TableId::WALs => false,
            TableId::Jobs => false,
            TableId::Sources => false,
            TableId::MultiIndexes => false,
            TableId::MultiPartitions => false,
            TableId::ReplayHandles => false,
            TableId::CacheItems => true,
            TableId::QueueItems => true,
            TableId::QueueResults => true,
            TableId::TraceObjects => false,
            TableId::QueueItemPayload => true,
            TableId::IcebergNamespaces => false,
            TableId::IcebergTables => false,
            TableId::IcebergStages => false,
        }
    }

    #[inline]
    pub fn get_ttl_field(&self) -> &'static str {
        "expire"
    }
}

pub fn get_fixed_prefix() -> usize {
    13
}

pub type SecondaryKeyHash = [u8; 8];
pub type IndexId = u32;

#[derive(Clone)]
pub struct MemorySequence {
    seq_store: Arc<Mutex<HashMap<TableId, u64>>>,
}

impl MemorySequence {
    pub fn new(seq_store: Arc<Mutex<HashMap<TableId, u64>>>) -> Self {
        Self { seq_store }
    }

    pub fn next_seq(&self, table_id: TableId, snapshot_value: u64) -> Result<u64, CubeError> {
        let mut store = self.seq_store.lock()?;
        let mut current = *store.entry(table_id).or_insert(snapshot_value);
        current += 1;
        store.insert(table_id, current);
        Ok(current)
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct RocksSecondaryIndexValueTTLExtended {
    // Approximate counter of usage
    pub lfu: u8,
    // Last access time
    pub lru: Option<DateTime<Utc>>,
    // Raw size of table's value without compression
    pub raw_size: u32,
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct RocksTableStats {
    pub table_name: String,
    pub keys_total: u32,
    pub size_total: u64,
    pub expired_keys_total: u32,
    pub expired_size_total: u64,
    pub min_row_size: u64,
    pub avg_row_size: u64,
    pub max_row_size: u64,
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct RocksPropertyRow {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug)]
pub enum RocksSecondaryIndexValue<'a> {
    Hash(&'a [u8]),
    HashAndTTL(&'a [u8], Option<DateTime<Utc>>),
    HashAndTTLExtended(
        &'a [u8],
        Option<DateTime<Utc>>,
        RocksSecondaryIndexValueTTLExtended,
    ),
}

#[derive(Debug, Copy, Clone, Hash, Eq, PartialEq, Serialize_repr, Deserialize_repr)]
#[repr(u32)]
pub enum RocksSecondaryIndexValueVersion {
    OnlyHash = 1,
    WithTTLSupport = 2,
}

pub type PackedDateTime = u32;

fn base_date_epoch() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2022, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
}

pub trait RocksSecondaryIndexValueVersionEncoder {
    fn encode_value_as_u32(&self) -> Result<u32, CubeError>;
}

pub trait RocksSecondaryIndexValueVersionDecoder {
    fn decode_value_as_opt_datetime(self) -> Result<Option<DateTime<Utc>>, CubeError>;
}

impl RocksSecondaryIndexValueVersionDecoder for u32 {
    fn decode_value_as_opt_datetime(self) -> Result<Option<DateTime<Utc>>, CubeError> {
        if self == 0 {
            return Ok(None);
        }

        let timestamp = DateTime::<Utc>::from_naive_utc_and_offset(base_date_epoch(), Utc)
            + chrono::Duration::seconds(self as i64);

        Ok(Some(timestamp))
    }
}

impl RocksSecondaryIndexValueVersionEncoder for DateTime<Utc> {
    fn encode_value_as_u32(&self) -> Result<u32, CubeError> {
        let seconds = self
            .naive_local()
            .signed_duration_since(base_date_epoch())
            .num_seconds();

        u32::try_from(seconds).map_err(|err| {
            CubeError::internal(format!("Unable to represent datetime as u32: {}", err))
        })
    }
}

impl RocksSecondaryIndexValueVersionEncoder for Option<DateTime<Utc>> {
    fn encode_value_as_u32(&self) -> Result<u32, CubeError> {
        match self {
            None => Ok(0),
            Some(v) => v.encode_value_as_u32(),
        }
    }
}

/// RocksSecondaryIndexValue represent a value for secondary index keys
///
/// | hash | - hash only
/// | hash | ttl - 8 | - with ttl
/// | hash | ttl - 4 | raw_size - 4 | lru - 4 | lfu - 1 | - extended ttl
///
/// Where:
///
/// Hash is a set of character data of indeterminate length.
///
/// LRU/TTl (HashAndTTLExtended) is encoded as u32 (seconds since our epoch),
/// u32 = 4294967295 / (60 * 60 * 24 * 365) = 136 years from 2022/1/1.
impl<'a> RocksSecondaryIndexValue<'a> {
    pub fn from_bytes(
        bytes: &'a [u8],
        value_version: RocksSecondaryIndexValueVersion,
    ) -> Result<RocksSecondaryIndexValue<'a>, CubeError> {
        match value_version {
            RocksSecondaryIndexValueVersion::OnlyHash => Ok(RocksSecondaryIndexValue::Hash(bytes)),
            RocksSecondaryIndexValueVersion::WithTTLSupport => match bytes[0] {
                0 => Ok(RocksSecondaryIndexValue::Hash(bytes)),
                1 => {
                    let hash_size = bytes.len() - 8;
                    let (hash, mut expire_buf) = (&bytes[1..hash_size], &bytes[hash_size..]);
                    let expire_timestamp = expire_buf.read_i64::<BigEndian>()?;

                    let expire = if expire_timestamp == 0 {
                        None
                    } else {
                        Some(
                            DateTime::<Utc>::from_timestamp(expire_timestamp, 0).ok_or_else(
                                || CubeError::internal("timestamp out of range".to_owned()),
                            )?,
                        )
                    };

                    Ok(RocksSecondaryIndexValue::HashAndTTL(&hash, expire))
                }
                2 => {
                    let hash_size = bytes.len() - (4 + 4 + 4 + 1);
                    let (hash, mut expire_buf, extended_buf) = (
                        &bytes[1..hash_size],
                        &bytes[hash_size..hash_size + 4],
                        &bytes[hash_size + 4..],
                    );

                    let expire = expire_buf
                        .read_u32::<BigEndian>()?
                        .decode_value_as_opt_datetime()?;

                    let (mut size_buf, mut lru_buf, mut lfu_buf) = (
                        &extended_buf[0..4],
                        &extended_buf[4..8],
                        &extended_buf[8..9],
                    );

                    let raw_size = size_buf.read_u32::<BigEndian>()?;
                    let lru = lru_buf
                        .read_u32::<BigEndian>()?
                        .decode_value_as_opt_datetime()?;
                    let lfu = lfu_buf.read_u8()?;

                    Ok(RocksSecondaryIndexValue::HashAndTTLExtended(
                        &hash,
                        expire,
                        RocksSecondaryIndexValueTTLExtended { raw_size, lru, lfu },
                    ))
                }
                tid => Err(CubeError::internal(format!(
                    "Unsupported type \"{}\" of value for index",
                    tid
                ))),
            },
            #[allow(unreachable_patterns)]
            version => Err(CubeError::internal(format!(
                "Unsupported value_version {:?}",
                version
            ))),
        }
    }

    pub fn to_bytes(
        &self,
        value_version: RocksSecondaryIndexValueVersion,
    ) -> Result<Vec<u8>, CubeError> {
        match value_version {
            RocksSecondaryIndexValueVersion::OnlyHash => match *self {
                RocksSecondaryIndexValue::Hash(hash) => Ok(hash.to_vec()),
                RocksSecondaryIndexValue::HashAndTTL(_, _) => panic!(
                    "RocksSecondaryIndexValue::HashAndTTL is not supported for value_version = 1"
                ),
                RocksSecondaryIndexValue::HashAndTTLExtended(_, _, _) => panic!(
                    "RocksSecondaryIndexValue::HashAndTTLWithUsageInfo is not supported for value_version = 1"
                ),
            },
            RocksSecondaryIndexValueVersion::WithTTLSupport => match self {
                RocksSecondaryIndexValue::Hash(hash) => {
                    let mut buf = Cursor::new(Vec::with_capacity(hash.len() + 1));

                    buf.write_u8(0)?;
                    buf.write_all(&hash)?;

                    Ok(buf.into_inner())
                }
                RocksSecondaryIndexValue::HashAndTTL(hash, expire) => {
                    let mut buf = Cursor::new(Vec::with_capacity(hash.len() + 1 + 8));

                    buf.write_u8(1)?;
                    buf.write_all(&hash)?;

                    if let Some(ex) = expire {
                        buf.write_i64::<BigEndian>(ex.timestamp())?
                    } else {
                        buf.write_i64::<BigEndian>(0)?
                    }

                    Ok(buf.into_inner())
                },
                RocksSecondaryIndexValue::HashAndTTLExtended(hash, expire, info) => {
                    let mut buf = Cursor::new(Vec::with_capacity(hash.len() + 1 + 4 + 4 + 8 + 1));

                    buf.write_u8(2)?;
                    buf.write_all(&hash)?;
                    buf.write_u32::<BigEndian>(expire.encode_value_as_u32()?)?;

                    buf.write_u32::<BigEndian>(info.raw_size)?;
                    buf.write_u32::<BigEndian>(info.lru.encode_value_as_u32()?)?;
                    buf.write_u8(info.lfu)?;

                    Ok(buf.into_inner())
                }
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum RowKey {
    Table(TableId, /** row_id */ u64),
    Sequence(TableId),
    SecondaryIndex(IndexId, SecondaryKeyHash, /** row_id */ u64),
    SecondaryIndexInfo { index_id: IndexId },
    TableInfo { table_id: TableId },
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub struct SecondaryIndexInfo {
    // user specific version
    pub version: u32,
    #[serde(default = "secondary_index_info_default_value_version")]
    // serialization/deserialization version
    pub value_version: RocksSecondaryIndexValueVersion,
}

fn secondary_index_info_default_value_version() -> RocksSecondaryIndexValueVersion {
    RocksSecondaryIndexValueVersion::OnlyHash
}

#[derive(Debug, Clone, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub struct TableInfo {
    // user specific version
    pub version: u32,
    // serialization/deserialization version, reserved, not used
    pub value_version: u32,
}

impl RowKey {
    pub fn try_from_bytes(bytes: &[u8]) -> Result<RowKey, CubeError> {
        let mut reader = Cursor::new(bytes);
        match reader.read_u8()? {
            1 => Ok(RowKey::Table(
                TableId::try_from(reader.read_u32::<BigEndian>()?)?,
                {
                    // skip zero for fixed key padding
                    reader.read_u64::<BigEndian>()?;
                    reader.read_u64::<BigEndian>()?
                },
            )),
            2 => Ok(RowKey::Sequence(TableId::try_from(
                reader.read_u32::<BigEndian>()?,
            )?)),
            3 => {
                let table_id = IndexId::from(reader.read_u32::<BigEndian>()?);

                let mut secondary_key: SecondaryKeyHash = [0_u8; 8];
                reader.read_exact(&mut secondary_key)?;

                let row_id = reader.read_u64::<BigEndian>()?;

                Ok(RowKey::SecondaryIndex(table_id, secondary_key, row_id))
            }
            4 => {
                let index_id = IndexId::from(reader.read_u32::<BigEndian>()?);

                Ok(RowKey::SecondaryIndexInfo { index_id })
            }
            5 => {
                let table_id = TableId::try_from(reader.read_u32::<BigEndian>()?)?;

                Ok(RowKey::TableInfo { table_id })
            }
            v => Err(CubeError::internal(format!("Unknown key prefix: {}", v))),
        }
    }

    pub fn from_bytes(bytes: &[u8]) -> RowKey {
        RowKey::try_from_bytes(bytes).unwrap()
    }

    pub fn to_iterate_range(&self) -> std::ops::Range<Vec<u8>> {
        let mut min = Vec::with_capacity(5);
        let mut max = Vec::with_capacity(5);

        match self {
            RowKey::Table(table_id, _) => {
                min.write_u8(1).unwrap();
                max.write_u8(1).unwrap();

                min.write_u32::<BigEndian>(*table_id as u32).unwrap();
                max.write_u32::<BigEndian>((*table_id as u32) + 1).unwrap();
            }
            RowKey::Sequence(table_id) => {
                min.write_u8(2).unwrap();
                max.write_u8(2).unwrap();

                min.write_u32::<BigEndian>(*table_id as u32).unwrap();
                max.write_u32::<BigEndian>((*table_id as u32) + 1).unwrap();
            }
            RowKey::SecondaryIndex(index_id, _, _) => {
                min.write_u8(3).unwrap();
                max.write_u8(3).unwrap();

                min.write_u32::<BigEndian>(*index_id as IndexId).unwrap();
                max.write_u32::<BigEndian>((*index_id as IndexId) + 1)
                    .unwrap();
            }
            RowKey::SecondaryIndexInfo { index_id } => {
                min.write_u8(4).unwrap();
                max.write_u8(4).unwrap();

                min.write_u32::<BigEndian>(*index_id as IndexId).unwrap();
                max.write_u32::<BigEndian>((*index_id as IndexId) + 1)
                    .unwrap();
            }
            RowKey::TableInfo { table_id } => {
                min.write_u8(5).unwrap();
                max.write_u8(5).unwrap();

                min.write_u32::<BigEndian>(*table_id as u32).unwrap();
                max.write_u32::<BigEndian>((*table_id as u32) + 1).unwrap();
            }
        }

        min..max
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut wtr = vec![];
        match self {
            RowKey::Table(table_id, row_id) => {
                wtr.write_u8(1).unwrap();
                wtr.write_u32::<BigEndian>(*table_id as u32).unwrap();
                wtr.write_u64::<BigEndian>(0).unwrap();
                wtr.write_u64::<BigEndian>(row_id.clone()).unwrap();
            }
            RowKey::Sequence(table_id) => {
                wtr.write_u8(2).unwrap();
                wtr.write_u32::<BigEndian>(*table_id as u32).unwrap();
            }
            RowKey::SecondaryIndex(index_id, secondary_key, row_id) => {
                wtr.write_u8(3).unwrap();
                wtr.write_u32::<BigEndian>(*index_id as IndexId).unwrap();
                for &n in secondary_key {
                    wtr.write_u8(n).unwrap();
                }
                wtr.write_u64::<BigEndian>(row_id.clone()).unwrap();
            }
            RowKey::SecondaryIndexInfo { index_id } => {
                wtr.write_u8(4).unwrap();
                wtr.write_u32::<BigEndian>(*index_id as IndexId).unwrap();
            }
            RowKey::TableInfo { table_id } => {
                wtr.write_u8(5).unwrap();
                wtr.write_u32::<BigEndian>(*table_id as u32).unwrap();
            }
        }
        wtr
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum WriteBatchEntry {
    Put { key: Box<[u8]>, value: Box<[u8]> },
    Delete { key: Box<[u8]> },
}

impl WriteBatchEntry {
    pub fn size(&self) -> usize {
        match self {
            Self::Put { key, value } => key.len() + value.len(),
            Self::Delete { key } => key.len(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct WriteBatchContainer {
    entries: Vec<WriteBatchEntry>,
}

impl WriteBatchContainer {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn size(&self) -> usize {
        self.entries.iter().fold(0, |acc, i| acc + i.size())
    }

    pub fn write_batch(&self) -> WriteBatch {
        let mut batch = WriteBatch::default();
        for entry in self.entries.iter() {
            match entry {
                WriteBatchEntry::Put { key, value } => batch.put(key, value),
                WriteBatchEntry::Delete { key } => batch.delete(key),
            }
        }
        batch
    }

    pub async fn write_to_file(self, file_name: &str) -> Result<(), CubeError> {
        let serialized = flexbuffers::to_vec(self)?;

        let mut file = File::create(file_name).await?;
        tokio::io::AsyncWriteExt::write_all(&mut file, &serialized).await?;
        // `write_all` returns before the data is in the file, and an upload would read it empty.
        Ok(tokio::io::AsyncWriteExt::flush(&mut file).await?)
    }

    pub async fn read_from_file(file_name: &str) -> Result<Self, CubeError> {
        let mut file = File::open(file_name).await?;

        let mut buffer = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut file, &mut buffer).await?;
        let r = flexbuffers::Reader::get_root(&buffer)?;
        Ok(Self::deserialize(r)?)
    }
}

impl WriteBatchIterator for WriteBatchContainer {
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        self.entries.push(WriteBatchEntry::Put { key, value });
    }

    fn delete(&mut self, key: Box<[u8]>) {
        self.entries.push(WriteBatchEntry::Delete { key });
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct IdRow<T: Clone> {
    pub(crate) id: u64,
    pub(crate) row: T,
}

impl<T: Clone> IdRow<T> {
    pub fn new(id: u64, row: T) -> IdRow<T> {
        IdRow { id, row }
    }

    pub fn get_id(&self) -> u64 {
        self.id
    }

    pub fn get_row(&self) -> &T {
        &self.row
    }

    pub fn into_row(self) -> T {
        self.row
    }
}

pub struct KeyVal {
    pub key: Vec<u8>,
    pub val: Vec<u8>,
}

pub type PostCommitCallback<S> = Box<dyn FnOnce(&S) + Send + 'static>;

pub struct BatchPipe<'a, S = ()> {
    db: &'a DB,
    write_batch: WriteBatch,
    events: Vec<MetaStoreEvent>,
    post_commit_callback: Option<PostCommitCallback<S>>,
}

impl<'a, S> BatchPipe<'a, S> {
    pub fn new(db: &'a DB) -> BatchPipe<'a, S> {
        BatchPipe {
            db,
            write_batch: WriteBatch::default(),
            events: Vec::new(),
            post_commit_callback: None,
        }
    }

    pub fn batch(&mut self) -> &mut WriteBatch {
        &mut self.write_batch
    }

    pub fn add_event(&mut self, event: MetaStoreEvent) {
        self.events.push(event);
    }

    pub fn batch_write_rows(
        self,
    ) -> Result<(Vec<MetaStoreEvent>, Option<PostCommitCallback<S>>), CubeError> {
        let db = self.db;
        db.write(self.write_batch)?;

        Ok((self.events, self.post_commit_callback))
    }

    /// Set the callback that runs on the RW-loop thread after the RocksDB
    /// commit succeeds. Overwrites any previously set callback. The callback
    /// receives the store instance so it can reach shared state. Must not
    /// panic and must not block on async work.
    pub fn set_post_commit_callback<F>(&mut self, f: F)
    where
        F: FnOnce(&S) + Send + 'static,
    {
        self.post_commit_callback = Some(Box::new(f));
    }
}

#[derive(Clone)]
pub struct DbTableRef<'a> {
    pub db: &'a DB,
    pub snapshot: &'a Snapshot<'a>,
    pub mem_seq: MemorySequence,
    pub start_time: DateTime<Utc>,
}

#[async_trait]
pub trait MetaStoreTable: Send + Sync {
    type T: Serialize + Clone + Debug + 'static;

    async fn all_rows(&self) -> Result<Vec<IdRow<Self::T>>, CubeError>;

    async fn row_by_id_or_not_found(&self, id: u64) -> Result<IdRow<Self::T>, CubeError>;

    async fn delete(&self, id: u64) -> Result<IdRow<Self::T>, CubeError>;
}

#[macro_export]
macro_rules! meta_store_table_impl {
    ($name: ident, $table: ty, $rocks_table: ident) => {
        pub struct $name {
            rocks_meta_store: Arc<RocksStore>,
        }

        impl $name {
            fn table<'a>(db: DbTableRef<'a>) -> $rocks_table<'a> {
                <$rocks_table>::new(db)
            }
        }

        #[async_trait]
        impl MetaStoreTable for $name {
            type T = $table;

            async fn all_rows(&self) -> Result<Vec<IdRow<Self::T>>, CubeError> {
                self.rocks_meta_store
                    .read_operation_out_of_queue("all_rows", move |db_ref| {
                        Ok(Self::table(db_ref).all_rows()?)
                    })
                    .await
            }

            async fn row_by_id_or_not_found(&self, id: u64) -> Result<IdRow<Self::T>, CubeError> {
                self.rocks_meta_store
                    .read_operation("row_by_id_or_not_found", move |db_ref| {
                        Ok(Self::table(db_ref).get_row_or_not_found(id)?)
                    })
                    .await
            }

            async fn delete(&self, id: u64) -> Result<IdRow<Self::T>, CubeError> {
                self.rocks_meta_store
                    .write_operation("delete", move |db_ref, batch| {
                        Ok(Self::table(db_ref).delete(id, batch)?)
                    })
                    .await
            }
        }
    };
}

#[derive(Debug, Clone)]
pub enum RocksStoreChecksumType {
    NoChecksum = 0,
    CRC32c = 1,
    XXHash = 2,
    XXHash64 = 3,
    XXH3 = 4, // Supported since RocksDB 6.27
}

impl RocksStoreChecksumType {
    pub fn as_rocksdb_enum(&self) -> rocksdb::ChecksumType {
        match &self {
            RocksStoreChecksumType::NoChecksum => rocksdb::ChecksumType::NoChecksum,
            RocksStoreChecksumType::CRC32c => rocksdb::ChecksumType::CRC32c,
            RocksStoreChecksumType::XXHash => rocksdb::ChecksumType::XXHash,
            RocksStoreChecksumType::XXHash64 => rocksdb::ChecksumType::XXHash64,
            RocksStoreChecksumType::XXH3 => rocksdb::ChecksumType::XXH3,
        }
    }
}

pub type RocksStoreCompressionType = DBCompressionType;

#[derive(Debug, Clone)]
pub struct RocksStoreConfig {
    pub checksum_type: RocksStoreChecksumType,
    pub cache_capacity: usize,
    pub compression_type: RocksStoreCompressionType,
    pub bottommost_compression_type: RocksStoreCompressionType,
    // Sets maximum number of concurrent background jobs (compactions and flushes).
    pub max_background_jobs: u32,
    // Sets maximum number of threads that will concurrently perform a compaction job by breaking
    // it into multiple, smaller ones that are run simultaneously.
    pub max_subcompactions: u32,
    // By default, RocksDB uses only one background thread for flush and compaction.
    pub parallelism: u32,
}

impl RocksStoreConfig {
    pub fn metastore_default() -> Self {
        Self {
            // Supported since RocksDB 6.27
            checksum_type: RocksStoreChecksumType::XXH3,
            cache_capacity: 8 * 1024 * 1024,
            compression_type: RocksStoreCompressionType::None,
            bottommost_compression_type: RocksStoreCompressionType::None,
            max_background_jobs: 2,
            // Default: 1 (i.e. no subcompactions)
            max_subcompactions: 1,
            // Default: 1
            parallelism: 2,
        }
    }

    pub fn cachestore_default() -> Self {
        Self {
            // Supported since RocksDB 6.27
            checksum_type: RocksStoreChecksumType::XXH3,
            cache_capacity: 8 * 1024 * 1024,
            compression_type: RocksStoreCompressionType::None,
            bottommost_compression_type: RocksStoreCompressionType::None,
            max_background_jobs: 2,
            // Default: 1 (i.e. no subcompactions)
            max_subcompactions: 1,
            // Default: 1
            parallelism: 2,
        }
    }
}

pub trait RocksStoreDetails: Send + Sync {
    fn open_db(&self, path: &Path, config: &Arc<dyn ConfigObj>) -> Result<DB, CubeError>;

    fn open_readonly_db(&self, path: &Path, config: &Arc<dyn ConfigObj>) -> Result<DB, CubeError>;

    fn migrate(&self, table_ref: DbTableRef) -> Result<(), CubeError>;

    fn get_name(&self) -> &'static str;

    fn log_enabled(&self) -> bool;
}

pub type RocksStoreRWLoopFn = Box<dyn FnOnce() -> Result<(), CubeError> + Send + 'static>;

#[derive(Debug, Clone, Copy)]
pub enum RWLoopOperation {
    Read,
    Write,
}

const RW_LOOP_STATS_INTERVAL: Duration = Duration::from_secs(10);

// Loops run far too many operations to send a metric packet for each, so activity accumulates
// here and a separate thread reports it: a loop stuck on one task must still show its backlog.
#[derive(Debug)]
struct RWLoopStats {
    read_tags: Vec<String>,
    write_tags: Vec<String>,
    loop_tags: Vec<String>,
    reads: AtomicU64,
    read_time_us: AtomicU64,
    writes: AtomicU64,
    write_time_us: AtomicU64,
    busy_us: AtomicU64,
    epoch: Instant,
    // Microseconds since `epoch` plus one at which the running task's unreported time starts;
    // zero while the loop is idle.
    running_since_us: AtomicU64,
}

impl RWLoopStats {
    fn new(store_name: &'static str, name: &'static str) -> Self {
        let loop_tags = vec![
            metrics::format_tag("store", store_name),
            metrics::format_tag("loop", name),
        ];
        let with_kind = |kind: &str| {
            let mut tags = loop_tags.clone();
            tags.push(metrics::format_tag("kind", kind));
            tags
        };
        Self {
            read_tags: with_kind("read"),
            write_tags: with_kind("write"),
            loop_tags,
            reads: AtomicU64::new(0),
            read_time_us: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            write_time_us: AtomicU64::new(0),
            busy_us: AtomicU64::new(0),
            epoch: Instant::now(),
            running_since_us: AtomicU64::new(0),
        }
    }

    fn now_us(&self) -> u64 {
        self.epoch.elapsed().as_micros() as u64 + 1
    }

    fn record_operation(&self, operation: RWLoopOperation, elapsed: Duration) {
        let (count, time_us) = match operation {
            RWLoopOperation::Read => (&self.reads, &self.read_time_us),
            RWLoopOperation::Write => (&self.writes, &self.write_time_us),
        };
        count.fetch_add(1, Ordering::Relaxed);
        time_us.fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }

    fn task_started(&self) {
        self.running_since_us
            .store(self.now_us(), Ordering::Relaxed);
    }

    fn task_finished(&self) {
        let since = self.running_since_us.swap(0, Ordering::Relaxed);
        if since != 0 {
            self.busy_us
                .fetch_add(self.now_us().saturating_sub(since), Ordering::Relaxed);
        }
    }

    // Moves the running task's time so far into `busy_us`; the task itself adds only the rest.
    fn account_running_task(&self) {
        let since = self.running_since_us.load(Ordering::Relaxed);
        if since == 0 {
            return;
        }
        let now = self.now_us();
        if self
            .running_since_us
            .compare_exchange(since, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.busy_us
                .fetch_add(now.saturating_sub(since), Ordering::Relaxed);
        }
    }

    fn report(&self, queue_size: usize) {
        self.account_running_task();
        let report_sum = |metric: &metrics::Counter, value: &AtomicU64, tags: &Vec<String>| {
            let value = value.swap(0, Ordering::Relaxed);
            if value > 0 {
                metric.add_with_tags(value as i64, Some(tags));
            }
        };
        report_sum(
            &app_metrics::RW_LOOP_OPERATIONS,
            &self.reads,
            &self.read_tags,
        );
        report_sum(
            &app_metrics::RW_LOOP_OPERATION_TIME_US,
            &self.read_time_us,
            &self.read_tags,
        );
        report_sum(
            &app_metrics::RW_LOOP_OPERATIONS,
            &self.writes,
            &self.write_tags,
        );
        report_sum(
            &app_metrics::RW_LOOP_OPERATION_TIME_US,
            &self.write_time_us,
            &self.write_tags,
        );
        report_sum(
            &app_metrics::RW_LOOP_BUSY_US,
            &self.busy_us,
            &self.loop_tags,
        );
        app_metrics::RW_LOOP_QUEUE_SIZE.report_with_tags(queue_size as i64, Some(&self.loop_tags));
    }
}

#[derive(Debug, Clone)]
pub struct RocksStoreRWLoop {
    name: &'static str,
    tx: tokio::sync::mpsc::Sender<RocksStoreRWLoopFn>,
    stats: Arc<RWLoopStats>,
}

impl RocksStoreRWLoop {
    pub fn new(store_name: &'static str, name: &'static str) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<RocksStoreRWLoopFn>(32_768);
        let stats = Arc::new(RWLoopStats::new(store_name, name));
        let loop_stats = stats.clone();

        let thread_name = format!("{}-{}-rwloop", store_name, name);
        std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || loop {
                let Some(fun) = rx.blocking_recv() else {
                    return;
                };
                loop_stats.task_started();
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(fun)) {
                    Err(panic_payload) => {
                        let restore_error = CubeError::from_panic_payload(panic_payload);
                        log::error!("Panic during read write loop execution: {}", restore_error);
                    }
                    Ok(res) => {
                        if let Err(e) = res {
                            log::error!("Error during read write loop execution: {}", e);
                        }
                    }
                }
                loop_stats.task_finished();
            })
            .expect(&format!(
                "Failed to spawn RWLoop thread for store '{}', name '{}'",
                store_name, name
            ));

        // A weak sender, so the reporter does not keep the loop alive; it stops with the loop.
        let weak_tx = tx.downgrade();
        let reporter_stats = stats.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("{}-{}-rwloop-stats", store_name, name))
            .spawn(move || loop {
                std::thread::sleep(RW_LOOP_STATS_INTERVAL);
                let Some(tx) = weak_tx.upgrade() else {
                    return;
                };
                let queue_size = tx.max_capacity() - tx.capacity();
                drop(tx);
                reporter_stats.report(queue_size);
            });
        if let Err(e) = spawned {
            log::error!(
                "Failed to spawn RWLoop stats thread for store '{}', name '{}': {}",
                store_name,
                name,
                e
            );
        }

        // Thread handle is intentionally dropped - thread will exit when tx is dropped
        Self { name, tx, stats }
    }

    /// Records a finished operation, timed by its caller so that the time spent queued counts.
    pub fn record_operation(&self, operation: RWLoopOperation, elapsed: Duration) {
        self.stats.record_operation(operation, elapsed);
    }

    pub async fn schedule(&self, fun: RocksStoreRWLoopFn) -> Result<(), CubeError> {
        self.tx.send(fun).await.map_err(|err| {
            CubeError::user(format!(
                "Failed to schedule task to RWLoop ({}), error: {}",
                self.name, err
            ))
        })
    }

    pub fn get_name(&self) -> &'static str {
        self.name
    }
}

/// Delays the next snapshot after failed ones. A snapshot is a full copy of the store, so while
/// uploads keep failing the attempts get less frequent.
#[derive(Debug, Default)]
struct SnapshotRetry {
    failures: u32,
    next_attempt: Option<Instant>,
}

impl SnapshotRetry {
    fn delay(failures: u32, first: Duration, max: Duration) -> Duration {
        let factor = 2u32.saturating_pow(failures.saturating_sub(1));
        first.saturating_mul(factor).min(max)
    }

    fn failed(&mut self, first: Duration, max: Duration) {
        self.failures = self.failures.saturating_add(1);
        self.next_attempt = Some(Instant::now() + Self::delay(self.failures, first, max));
    }

    fn is_waiting(&self) -> bool {
        self.next_attempt.is_some_and(|at| Instant::now() < at)
    }

    fn is_due(&self) -> bool {
        self.next_attempt.is_some_and(|at| Instant::now() >= at)
    }
}

/// A snapshot sent to the remote storage.
#[derive(Debug, Clone, Copy)]
struct UploadedSnapshot {
    time: SystemTime,
    last_seq: u64,
    /// Last change in the logs that were uploaded with it.
    last_log_seq: u64,
}

/// Changes to upload as one file.
struct ChangeLog {
    first_seq: u64,
    last_seq: u64,
    changes: WriteBatchContainer,
}

#[derive(Clone)]
pub struct RocksStore {
    pub db: Arc<DB>,
    pub config: Arc<dyn ConfigObj>,
    seq_store: Arc<Mutex<HashMap<TableId, u64>>>,
    pub listeners: Arc<RwLock<Vec<Sender<MetaStoreEvent>>>>,
    metastore_fs: Arc<dyn MetaStoreFs>,
    /// Time of the last snapshot that became current, which names the directory of its logs. Before
    /// the first one it is the start time.
    last_checkpoint_time: Arc<RwLock<SystemTime>>,
    snapshot_retry: Arc<Mutex<SnapshotRetry>>,
    /// Set when an upload reported an error. The snapshot may be current anyway, e.g. when only the
    /// check after writing `metastore-current` failed, so which one new logs belong to is not known.
    unconfirmed_snapshot: Arc<Mutex<Option<UploadedSnapshot>>>,
    write_notify: Arc<Notify>,
    pub(crate) write_completed_notify: Arc<Notify>,
    last_upload_seq: Arc<RwLock<u64>>,
    last_check_seq: Arc<RwLock<u64>>,
    snapshot_uploaded: Arc<RwLock<bool>>,
    snapshots_upload_stopped: Arc<AtomicBool>,
    /// Held while a snapshot is uploaded or another one is made current.
    snapshot_lock: Arc<AsyncMutex<()>>,
    /// Logs are named after their first change, so two uploads at once could replace each other's.
    upload_lock: Arc<AsyncMutex<()>>,
    /// Set if other nodes can take over the store.
    ownership: Arc<OnceLock<Arc<Ownership>>>,
    /// Whether there may be old snapshots to delete. It takes long, so uploads don't wait for it.
    has_old_snapshots: Arc<AtomicBool>,
    /// Held while old snapshots are deleted, or one of them is made current.
    cleanup_lock: Arc<AsyncMutex<()>>,
    pub(crate) rw_loop_default_cf: RocksStoreRWLoop,
    details: Arc<dyn RocksStoreDetails>,
}

pub fn check_if_exists(name: &String, existing_keys_len: usize) -> Result<(), CubeError> {
    if existing_keys_len > 1 {
        let e = CubeError::user(format!(
            "Schema with name '{}' has more than one id. Something went wrong.",
            name
        ));
        return Err(e);
    } else if existing_keys_len == 0 {
        let e = CubeError::user(format!("Schema with name '{}' does not exist.", name));
        return Err(e);
    }
    Ok(())
}

impl RocksStore {
    pub fn with_listener(
        path: &Path,
        listeners: Vec<Sender<MetaStoreEvent>>,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
        details: Arc<dyn RocksStoreDetails>,
    ) -> Result<Arc<Self>, CubeError> {
        let meta_store = Self::with_listener_impl(path, listeners, metastore_fs, config, details)?;
        Ok(Arc::new(meta_store))
    }

    pub fn with_listener_impl(
        path: &Path,
        listeners: Vec<Sender<MetaStoreEvent>>,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
        details: Arc<dyn RocksStoreDetails>,
    ) -> Result<Self, CubeError> {
        let db = details.open_db(path, &config)?;
        let db_arc = Arc::new(db);

        let meta_store = RocksStore {
            db: db_arc.clone(),
            seq_store: Arc::new(Mutex::new(HashMap::new())),
            listeners: Arc::new(RwLock::new(listeners)),
            metastore_fs,
            last_checkpoint_time: Arc::new(RwLock::new(SystemTime::now())),
            snapshot_retry: Arc::new(Mutex::new(SnapshotRetry::default())),
            unconfirmed_snapshot: Arc::new(Mutex::new(None)),
            snapshot_uploaded: Arc::new(RwLock::new(false)),
            write_notify: Arc::new(Notify::new()),
            write_completed_notify: Arc::new(Notify::new()),
            last_upload_seq: Arc::new(RwLock::new(db_arc.latest_sequence_number())),
            last_check_seq: Arc::new(RwLock::new(db_arc.latest_sequence_number())),
            snapshots_upload_stopped: Arc::new(AtomicBool::new(false)),
            snapshot_lock: Arc::new(AsyncMutex::new(())),
            upload_lock: Arc::new(AsyncMutex::new(())),
            ownership: Arc::new(OnceLock::new()),
            has_old_snapshots: Arc::new(AtomicBool::new(false)),
            cleanup_lock: Arc::new(AsyncMutex::new(())),
            config,
            rw_loop_default_cf: RocksStoreRWLoop::new(details.get_name(), "default"),
            details,
        };

        Ok(meta_store)
    }

    pub fn new(
        path: &Path,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
        details: Arc<dyn RocksStoreDetails>,
    ) -> Result<Arc<Self>, CubeError> {
        Self::with_listener(path, vec![], metastore_fs, config, details)
    }

    pub async fn load_from_dump(
        path: &Path,
        dump_path: &Path,
        metastore_fs: Arc<dyn MetaStoreFs>,
        config: Arc<dyn ConfigObj>,
        details: Arc<dyn RocksStoreDetails>,
    ) -> Result<Arc<Self>, CubeError> {
        if !fs::metadata(path).await.is_ok() {
            let opts = BackupEngineOptions::new(dump_path)?;
            let mut backup = BackupEngine::open(&opts, &Env::new()?)?;
            backup.restore_from_latest_backup(&path, &path, &RestoreOptions::default())?;
        } else {
            info!(
                "Using existing {} in {}",
                details.get_name(),
                path.as_os_str().to_string_lossy()
            );
        }

        let meta_store = Self::new(path, metastore_fs, config, details)?;
        Self::check_all_indexes(&meta_store).await?;

        Ok(meta_store)
    }

    pub async fn check_all_indexes(meta_store: &Arc<Self>) -> Result<(), CubeError> {
        let meta_store_to_move = meta_store.clone();

        cube_ext::spawn_blocking(move || {
            trace!(
                "Migration for {}: started",
                meta_store_to_move.details.get_name()
            );

            let table_ref = DbTableRef {
                db: &meta_store_to_move.db,
                snapshot: &meta_store_to_move.db.snapshot(),
                mem_seq: MemorySequence::new(meta_store_to_move.seq_store.clone()),
                start_time: Utc::now(),
            };

            if let Err(e) = meta_store_to_move.details.migrate(table_ref) {
                log::error!(
                    "Error during {} migration: {}",
                    meta_store_to_move.details.get_name(),
                    e
                );
            } else {
                trace!(
                    "Migration for {}: done",
                    meta_store_to_move.details.get_name()
                );
            }
        })
        .await?;

        Ok(())
    }

    pub async fn add_listener(&self, listener: Sender<MetaStoreEvent>) {
        self.listeners.write().await.push(listener);
    }

    #[inline(always)]
    pub async fn write_operation<F, R>(&self, op_name: &'static str, f: F) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>, &mut BatchPipe<'a>) -> Result<R, CubeError>
            + Send
            + Sync
            + 'static,
        R: Send + Sync + 'static,
    {
        self.write_operation_impl::<F, R, ()>(&self.rw_loop_default_cf, op_name, f, ())
            .await
    }

    /// Wipe the entire keyspace of this store with a single low-level RocksDB
    /// range deletion (no per-row reads).
    pub async fn truncate(&self) -> Result<(), CubeError> {
        // Whole-keyspace `[low, high)` bounds for the range delete. Every key
        // this store writes begins with a `RowKey` tag byte in `1..=5` (see
        // `RowKey::to_bytes`), so `[0x00]` sorts at or below any real key and 32
        // `0xff` bytes sort strictly above any of them, covering the keyspace.
        const KEYSPACE_LOWER_BOUND: [u8; 1] = [0x00];
        const KEYSPACE_UPPER_BOUND: [u8; 32] = [0xffu8; 32];

        self.write_operation("truncate", move |_db_ref, batch_pipe| {
            batch_pipe.batch().delete_range(
                KEYSPACE_LOWER_BOUND.as_slice(),
                KEYSPACE_UPPER_BOUND.as_slice(),
            );
            Ok(())
        })
        .await?;

        self.seq_store.lock()?.clear();

        self.read_operation_out_of_queue("truncate_compaction", move |db_ref| {
            let start: Option<&[u8]> = None;
            let end: Option<&[u8]> = None;
            db_ref.db.compact_range(start, end);
            Ok(())
        })
        .await?;

        Ok(())
    }

    pub async fn write_operation_impl<F, R, S>(
        &self,
        rw_loop: &RocksStoreRWLoop,
        op_name: &'static str,
        f: F,
        store: S,
    ) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>, &mut BatchPipe<'a, S>) -> Result<R, CubeError>
            + Send
            + Sync
            + 'static,
        R: Send + Sync + 'static,
        S: Send + Sync + 'static,
    {
        let started = Instant::now();
        let db = self.db.clone();
        let mem_seq = MemorySequence::new(self.seq_store.clone());
        let db_to_send = db.clone();

        let loop_name = rw_loop.get_name();
        let store_name = self.details.get_name();
        let span_name = format!("{}({}) write operation: {}", store_name, loop_name, op_name);

        let (tx, rx) = oneshot::channel::<Result<(R, Vec<MetaStoreEvent>), CubeError>>();

        let res = rw_loop
            .schedule(Box::new(move || {
                let db_span = warn_long(&span_name, Duration::from_millis(100));

                let mut batch = BatchPipe::new(db_to_send.as_ref());
                let snapshot = db_to_send.snapshot();
                let res = f(
                    DbTableRef {
                        db: db_to_send.as_ref(),
                        snapshot: &snapshot,
                        mem_seq,
                        start_time: Utc::now(),
                    },
                    &mut batch,
                );
                match res {
                    Ok(res) => {
                        let (events, callback) = batch.batch_write_rows()?;
                        if let Some(cb) = callback {
                            cb(&store);
                        }
                        tx.send(Ok((res, events))).map_err(|_| {
                            CubeError::internal(format!(
                                "[{}-{}] Write operation result receiver has been dropped",
                                store_name, loop_name
                            ))
                        })?;
                    }
                    Err(e) => {
                        tx.send(Err(e)).map_err(|_| {
                            CubeError::internal(format!(
                                "[{}-{}] Write operation result receiver has been dropped",
                                store_name, loop_name
                            ))
                        })?;
                    }
                }

                mem::drop(db_span);

                Ok(())
            }))
            .await;
        if let Err(e) = res {
            log::error!(
                "[{}] Error during scheduling write task in loop: {}",
                store_name,
                e
            );

            return Err(CubeError::internal(format!(
                "Error during scheduling write task in loop: {}",
                e
            )));
        }

        let res = rx.await.map_err(|err| {
            CubeError::internal(format!("Unable to receive result for write task: {}", err))
        })?;
        rw_loop.record_operation(RWLoopOperation::Write, started.elapsed());
        let (spawn_res, events) = res?;

        self.write_notify.notify_waiters();

        if events.len() > 0 {
            for listener in self.listeners.read().await.clone().iter_mut() {
                for event in events.iter() {
                    // `send` fails only when nothing subscribes to the channel yet, e.g. a write
                    // that runs before the scheduler starts. The write has committed by then, so
                    // failing it would report an error for a change that was made.
                    let _ = listener.send(event.clone());
                }
            }
        }
        Ok(spawn_res)
    }

    /// Has to be called with what `Ownership::claim` returned before the store was loaded.
    pub(crate) fn set_ownership(self: &Arc<Self>, ownership: Arc<Ownership>) {
        let store = Arc::downgrade(self);
        let timing = ownership.timing();
        let _ = self.ownership.set(ownership.clone());
        cube_ext::spawn(async move {
            let started = Instant::now();
            while started.elapsed() < timing.beat_for {
                tokio::time::sleep(timing.beat).await;
                match store.upgrade() {
                    Some(store) if !store.snapshot_uploaded().await => ownership.beat().await,
                    _ => break,
                }
            }
        });
    }

    /// Uploads the changes made so far, so that they survive the loss of this node's disk. Returns
    /// false if another node has taken over and may not know them.
    pub async fn persist_changes(&self) -> Result<bool, CubeError> {
        if !self.config.upload_to_remote() {
            return Ok(true);
        }
        let last_seq = self.db.latest_sequence_number();
        loop {
            let uploaded = self.last_upload_seq().await;
            if !self.has_changes_between(uploaded, last_seq)? {
                break;
            }
            self.upload_changes(false).await?;
            if self.last_upload_seq().await == uploaded {
                return Err(CubeError::internal(format!(
                    "Changes of {} are not uploaded, because an earlier upload failed",
                    self.details.get_name()
                )));
            }
        }
        if self.snapshots_upload_stopped.load(Ordering::Acquire) {
            return Err(CubeError::internal(format!(
                "Changes of {} will be lost in the restart that restores the chosen snapshot",
                self.details.get_name()
            )));
        }
        let Some(ownership) = self.ownership.get() else {
            return Ok(true);
        };
        let mut confirmation = self.confirm_changes(ownership, last_seq).await?;
        if confirmation == Confirmation::NeedsSnapshot {
            let snapshot_lock = self.snapshot_lock.lock().await;
            // One snapshot is enough for all changes that waited for it.
            confirmation = self.confirm_changes(ownership, last_seq).await?;
            if confirmation == Confirmation::NeedsSnapshot {
                self.make_snapshot_locked(&snapshot_lock).await?;
                confirmation = self.confirm_changes(ownership, last_seq).await?;
            }
        }
        match confirmation {
            Confirmation::Confirmed => Ok(true),
            Confirmation::Overtaken => Ok(false),
            Confirmation::NeedsSnapshot => Err(CubeError::internal(format!(
                "The snapshots of {} are replaced by those of another node",
                self.details.get_name()
            ))),
        }
    }

    async fn confirm_changes(
        &self,
        ownership: &Ownership,
        uploaded_seq: u64,
    ) -> Result<Confirmation, CubeError> {
        // Held, because a snapshot would change what is current in the meantime.
        let checkpoint_time = self.last_checkpoint_time.read().await;
        let snapshot = self.own_snapshot(&checkpoint_time).await;
        ownership.confirm(uploaded_seq, snapshot).await
    }

    /// Confirmed if changes that couldn't be uploaded are only late, and not lost for the next main
    /// node.
    pub(crate) async fn confirm_later(&self) -> Result<Confirmation, CubeError> {
        if self.snapshots_upload_stopped.load(Ordering::Acquire) {
            return Ok(Confirmation::NeedsSnapshot);
        }
        match self.ownership.get() {
            Some(ownership) => ownership.confirm_later().await,
            None => Ok(Confirmation::Confirmed),
        }
    }

    async fn check_snapshot_allowed(&self, checkpoint_time: &SystemTime) -> Result<(), CubeError> {
        let Some(ownership) = self.ownership.get() else {
            return Ok(());
        };
        let snapshot = self.own_snapshot(checkpoint_time).await;
        if ownership.can_make_snapshot(snapshot).await? {
            return Ok(());
        }
        Err(CubeError::internal(format!(
            "No snapshot of {} is made, because another main node has taken over, or this one \
             couldn't own the metastore when it started. If this is the only one that still runs, \
             restart it",
            self.details.get_name()
        )))
    }

    /// The last snapshot that this process made current.
    async fn own_snapshot(&self, checkpoint_time: &SystemTime) -> Option<u128> {
        let is_uploaded = self.snapshot_uploaded().await;
        is_uploaded.then(|| Self::snapshot_id(checkpoint_time))
    }

    fn has_changes_between(&self, after: u64, until: u64) -> Result<bool, CubeError> {
        for update in self.db.get_updates_since(after)? {
            let (seq, _) = update?;
            if seq > after {
                return Ok(seq <= until);
            }
        }
        Ok(false)
    }

    pub async fn run_upload(&self) -> Result<(), CubeError> {
        self.upload_changes(true).await?;
        self.remove_old_snapshots().await;
        Ok(())
    }

    /// Doesn't wait until old snapshots are deleted, because the next changes have to be uploaded.
    pub async fn run_upload_in_loop(self: Arc<Self>) -> Result<(), CubeError> {
        self.upload_changes(true).await?;
        if self.has_old_snapshots.load(Ordering::Acquire) {
            cube_ext::spawn(async move { self.remove_old_snapshots().await });
        }
        Ok(())
    }

    async fn remove_old_snapshots(&self) {
        let _cleanup = self.cleanup_lock.lock().await;
        // A snapshot that `set_current_snapshot` chose may be old.
        if !self.snapshots_upload_stopped.load(Ordering::Acquire)
            && self.has_old_snapshots.swap(false, Ordering::AcqRel)
        {
            self.metastore_fs.remove_old_snapshots().await;
        }
    }

    /// Without `with_snapshots`, takes only the snapshot that logs can't do without.
    async fn upload_changes(&self, with_snapshots: bool) -> Result<(), CubeError> {
        let uploading = self.upload_lock.lock().await;
        let time = SystemTime::now();
        trace!("Persisting {}", self.details.get_name());

        let last_check_seq = self.last_check_seq().await;
        let last_db_seq = self.db.latest_sequence_number();
        if last_check_seq == last_db_seq {
            trace!("Persisting {}: nothing to update", self.details.get_name());
            return Ok(());
        }

        self.confirm_snapshot().await?;

        // Logs are replayed on top of the snapshot they belong to, so nothing written since the start
        // is durable until this process uploads its own snapshot. The logs of the snapshot it was
        // restored from can't take these changes: the node that uploaded it may still write there.
        if self.details.log_enabled() && !self.snapshot_uploaded().await {
            if self.snapshot_retry.lock().unwrap().is_waiting() {
                return Ok(());
            }
            self.make_snapshot().await?;
            // Still false when uploads are stopped by `set_current_snapshot`.
            if self.snapshot_uploaded().await {
                info!(
                    "Persisting {} first snapshot: done ({:?})",
                    self.details.get_name(),
                    time.elapsed()?
                );
                return Ok(());
            }
        }

        if self.details.log_enabled() {
            // Held until the end, so that no other snapshot becomes current in between.
            let checkpoint_time = loop {
                let checkpoint_time = self.last_checkpoint_time.read().await;
                // A snapshot that was uploaded while this waited may be current despite an error.
                if self.unconfirmed_snapshot.lock().unwrap().is_none() {
                    break checkpoint_time;
                }
                drop(checkpoint_time);
                self.confirm_snapshot().await?;
            };
            if let Some(log) = self.changes_since(self.last_upload_seq().await)? {
                if self.snapshot_uploaded().await {
                    self.upload_log(&checkpoint_time, log.first_seq, log.changes)
                        .await?;
                }
                let mut seq = self.last_upload_seq.write().await;
                *seq = log.last_seq;
                self.write_completed_notify.notify_waiters();
            }
        } else {
            trace!("Persisting {}: logs are disabled", self.details.get_name());
        }
        if !with_snapshots && self.details.log_enabled() {
            return Ok(());
        }
        // Snapshots take long. Logs go to the current one until the new one takes its place.
        drop(uploading);

        let last_checkpoint_time: SystemTime = self.last_checkpoint_time.read().await.clone();
        let interval_passed = last_checkpoint_time
            + time::Duration::from_secs(self.config.meta_store_snapshot_interval())
            < SystemTime::now();
        let (retry_waiting, retry_due) = {
            let retry = self.snapshot_retry.lock().unwrap();
            (retry.is_waiting(), retry.is_due())
        };
        if retry_due || interval_passed && !retry_waiting {
            self.make_snapshot().await?;
        }

        info!(
            "Persisting {} snapshot: done ({:?})",
            self.details.get_name(),
            time.elapsed()?
        );

        Ok(())
    }

    /// Changes after the one with the number `seq`, up to the size that a log may have.
    fn changes_since(&self, seq: u64) -> Result<Option<ChangeLog>, CubeError> {
        let mut changes = WriteBatchContainer::new();
        let mut seq_numbers = None;
        let size_limit = self.config.meta_store_log_upload_size_limit() as usize;
        for update in self.db.get_updates_since(seq)? {
            let (n, write_batch) = update?;
            let (first, _) = seq_numbers.unwrap_or((n, n));
            seq_numbers = Some((first, n));
            write_batch.iterate(&mut changes);
            if changes.size() > size_limit {
                break;
            }
        }
        Ok(seq_numbers.map(|(first_seq, last_seq)| ChangeLog {
            first_seq,
            last_seq,
            changes,
        }))
    }

    async fn upload_log(
        &self,
        snapshot_time: &SystemTime,
        first_seq: u64,
        changes: WriteBatchContainer,
    ) -> Result<(), CubeError> {
        let dir_name = format!("{}-logs", self.get_store_path(snapshot_time));
        self.metastore_fs
            .upload_log(&dir_name, first_seq, changes)
            .await?;
        Ok(())
    }

    pub fn rocksdb_properties(&self) -> Result<Vec<RocksPropertyRow>, CubeError> {
        let to_collect = [
            rocksdb::properties::BLOCK_CACHE_CAPACITY,
            rocksdb::properties::BLOCK_CACHE_USAGE,
            rocksdb::properties::BLOCK_CACHE_PINNED_USAGE,
            rocksdb::properties::LEVELSTATS,
            &rocksdb::properties::compression_ratio_at_level(0),
            &rocksdb::properties::compression_ratio_at_level(1),
            &rocksdb::properties::compression_ratio_at_level(2),
            &rocksdb::properties::compression_ratio_at_level(3),
            &rocksdb::properties::compression_ratio_at_level(4),
            &rocksdb::properties::compression_ratio_at_level(6),
            rocksdb::properties::DBSTATS,
            // rocksdb::properties::SSTABLES,
            rocksdb::properties::NUM_RUNNING_FLUSHES,
            rocksdb::properties::COMPACTION_PENDING,
            rocksdb::properties::NUM_RUNNING_COMPACTIONS,
            rocksdb::properties::BACKGROUND_ERRORS,
            rocksdb::properties::CUR_SIZE_ACTIVE_MEM_TABLE,
            rocksdb::properties::CUR_SIZE_ALL_MEM_TABLES,
            rocksdb::properties::SIZE_ALL_MEM_TABLES,
            rocksdb::properties::NUM_ENTRIES_ACTIVE_MEM_TABLE,
            rocksdb::properties::NUM_ENTRIES_IMM_MEM_TABLES,
            rocksdb::properties::NUM_DELETES_ACTIVE_MEM_TABLE,
            rocksdb::properties::NUM_DELETES_IMM_MEM_TABLES,
            rocksdb::properties::ESTIMATE_NUM_KEYS,
            rocksdb::properties::NUM_SNAPSHOTS,
            rocksdb::properties::OLDEST_SNAPSHOT_TIME,
            rocksdb::properties::NUM_LIVE_VERSIONS,
            rocksdb::properties::ESTIMATE_LIVE_DATA_SIZE,
            rocksdb::properties::LIVE_SST_FILES_SIZE,
            rocksdb::properties::ESTIMATE_PENDING_COMPACTION_BYTES,
            rocksdb::properties::ESTIMATE_TABLE_READERS_MEM,
            rocksdb::properties::BASE_LEVEL,
            rocksdb::properties::AGGREGATED_TABLE_PROPERTIES,
        ];

        let mut result = Vec::with_capacity(to_collect.len());

        for property_name in to_collect {
            result.push(RocksPropertyRow {
                key: property_name.to_string_lossy().to_string(),
                value: self.db.property_value(property_name)?,
            })
        }

        Ok(result)
    }

    pub async fn healthcheck(&self) -> Result<(), CubeError> {
        self.read_operation("healthcheck", move |_| {
            // read_operation will call getSnapshot, which is enough to test that RocksDB works
            Ok(())
        })
        .await?;

        let db_path = self.db.path();

        // read/write operation doesnt check fs status
        tokio::fs::metadata(db_path).await.map_err(|err| {
            CubeError::internal(format!(
                "Error while checking database for {}: {}",
                self.details.get_name(),
                err
            ))
        })?;

        self.check_live_files(self.db.live_files()?).await
    }

    async fn check_live_files(&self, live_files: Vec<rocksdb::LiveFile>) -> Result<(), CubeError> {
        let db_path = self.db.path();

        for live_file in live_files {
            let file_name = live_file.name.trim_start_matches(std::path::MAIN_SEPARATOR);
            let Err(err) = tokio::fs::metadata(db_path.join(file_name).as_path()).await else {
                continue;
            };
            // A compaction can replace and delete a file after it was listed
            if err.kind() == std::io::ErrorKind::NotFound
                && !self
                    .db
                    .live_files()?
                    .iter()
                    .any(|f| f.name == live_file.name)
            {
                continue;
            }
            return Err(CubeError::internal(format!(
                "Error while checking live file \"{}\" for {}: {}",
                file_name,
                self.details.get_name(),
                err
            )));
        }

        Ok(())
    }

    pub async fn upload_check_point(&self) -> Result<(), CubeError> {
        self.make_snapshot().await?;
        self.remove_old_snapshots().await;
        Ok(())
    }

    async fn make_snapshot(&self) -> Result<(), CubeError> {
        let snapshot_lock = self.snapshot_lock.lock().await;
        self.make_snapshot_locked(&snapshot_lock).await
    }

    /// Takes the guard of `snapshot_lock`.
    async fn make_snapshot_locked(
        &self,
        _snapshot_lock: &tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<(), CubeError> {
        info!("Uploading {} check point", self.details.get_name());
        if !self.snapshots_upload_stopped.load(Ordering::Acquire) {
            // The next snapshot replaces the record of the unconfirmed one.
            self.confirm_snapshot().await?;

            if let Err(e) = self.upload_snapshot().await {
                self.snapshot_retry.lock().unwrap().failed(
                    Duration::from_secs(self.config.meta_store_log_upload_interval()),
                    Duration::from_secs(self.config.meta_store_snapshot_interval()),
                );
                return Err(e);
            }
        }
        Ok(())
    }

    /// Makes a snapshot, uploads it and makes it current.
    async fn upload_snapshot(&self) -> Result<(), CubeError> {
        let time = SystemTime::now();
        let remote_path = self.get_store_path(&time);
        let checkpoint_path = self.db.path().join("..").join(&remote_path);

        let res = self
            .upload_snapshot_from(time, remote_path, checkpoint_path.clone())
            .await;
        match res {
            Ok(()) => {
                self.has_old_snapshots.store(true, Ordering::Release);
                Ok(())
            }
            Err(e) => {
                // The next attempt makes a new checkpoint, and nothing else removes this one.
                match fs::remove_dir_all(&checkpoint_path).await {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        error!("Error removing {}: {}", checkpoint_path.display(), e)
                    }
                    _ => {}
                }
                Err(e)
            }
        }
    }

    async fn upload_snapshot_from(
        &self,
        time: SystemTime,
        remote_path: String,
        checkpoint_path: PathBuf,
    ) -> Result<(), CubeError> {
        // Checked again later, but a snapshot that can't be used shouldn't be uploaded.
        let checkpoint_time = self.last_checkpoint_time.read().await;
        self.check_snapshot_allowed(&checkpoint_time).await?;
        drop(checkpoint_time);
        self.prepare_checkpoint(checkpoint_path.clone()).await?;

        let details = self.details.clone();
        let config = self.config.clone();
        let path_to_move = checkpoint_path.clone();
        let last_seq = cube_ext::spawn_blocking(move || -> Result<u64, CubeError> {
            let snap_db = details.open_readonly_db(&path_to_move, &config)?;
            Ok(snap_db.latest_sequence_number())
        })
        .await??;

        self.metastore_fs
            .upload_checkpoint(remote_path.clone(), checkpoint_path)
            .await?;

        // Logs wait from here on, because they belong to the snapshot that is current.
        let mut last_checkpoint_time = self.last_checkpoint_time.write().await;
        let last_log_seq = if self.details.log_enabled() {
            self.upload_logs_of_new_snapshot(&time, last_seq).await?
        } else {
            last_seq
        };
        // Right before the snapshot becomes current, because nothing keeps another node from taking
        // over in between.
        self.check_snapshot_allowed(&last_checkpoint_time).await?;
        let snapshot = UploadedSnapshot {
            time,
            last_seq,
            last_log_seq,
        };
        *self.unconfirmed_snapshot.lock().unwrap() = Some(snapshot);
        self.metastore_fs
            .write_metastore_current(&remote_path)
            .await?;
        self.set_snapshot_uploaded(&mut last_checkpoint_time, snapshot)
            .await;
        Ok(())
    }

    /// Changes made while a snapshot was uploaded are only in the logs of the previous one, which
    /// a restart doesn't read once the new one is current. Returns the last change it uploads.
    async fn upload_logs_of_new_snapshot(
        &self,
        time: &SystemTime,
        last_seq: u64,
    ) -> Result<u64, CubeError> {
        let mut uploaded = last_seq;
        let until = self.db.latest_sequence_number();
        while uploaded < until {
            let Some(log) = self.changes_since(uploaded)? else {
                break;
            };
            uploaded = log.last_seq;
            self.upload_log(time, log.first_seq, log.changes).await?;
        }
        Ok(uploaded)
    }

    /// Finds out whether a snapshot whose upload reported an error is current. Fails while that
    /// can't be read, and logs must not be uploaded until then: a restart would replay only the logs
    /// of the current snapshot.
    async fn confirm_snapshot(&self) -> Result<(), CubeError> {
        // Taken first, because a snapshot that is about to be current sets the same record.
        let mut last_checkpoint_time = self.last_checkpoint_time.write().await;
        let Some(snapshot) = *self.unconfirmed_snapshot.lock().unwrap() else {
            return Ok(());
        };
        let current = self.metastore_fs.get_current_snapshot_id().await?;
        if current == Some(Self::snapshot_id(&snapshot.time)) {
            self.set_snapshot_uploaded(&mut last_checkpoint_time, snapshot)
                .await;
        } else {
            *self.unconfirmed_snapshot.lock().unwrap() = None;
        }
        Ok(())
    }

    async fn set_snapshot_uploaded(
        &self,
        last_checkpoint_time: &mut SystemTime,
        snapshot: UploadedSnapshot,
    ) {
        *last_checkpoint_time = snapshot.time;
        *self.snapshot_uploaded.write().await = true;
        *self.last_check_seq.write().await = snapshot.last_seq;
        *self.last_upload_seq.write().await = snapshot.last_log_seq;
        *self.snapshot_retry.lock().unwrap() = SnapshotRetry::default();
        *self.unconfirmed_snapshot.lock().unwrap() = None;
        self.write_completed_notify.notify_waiters();
    }

    async fn snapshot_uploaded(&self) -> bool {
        *self.snapshot_uploaded.read().await
    }

    async fn last_upload_seq(&self) -> u64 {
        *self.last_upload_seq.read().await
    }

    async fn last_check_seq(&self) -> u64 {
        *self.last_check_seq.read().await
    }

    pub fn last_seq(&self) -> u64 {
        self.db.latest_sequence_number()
    }

    fn snapshot_id(checkpoint_time: &SystemTime) -> u128 {
        checkpoint_time
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    }

    fn get_store_path(&self, checkpoint_time: &SystemTime) -> String {
        format!(
            "{}-{}",
            self.details.get_name(),
            Self::snapshot_id(checkpoint_time)
        )
    }

    async fn prepare_checkpoint(&self, checkpoint_path: PathBuf) -> Result<(), CubeError> {
        let db_to_move = self.db.clone();

        cube_ext::spawn_blocking(move || -> Result<(), CubeError> {
            let checkpoint = Checkpoint::new(db_to_move.as_ref())?;
            checkpoint.create_checkpoint(checkpoint_path.as_path())?;
            Ok(())
        })
        .await??;

        Ok(())
    }

    #[inline(always)]
    pub async fn read_operation<F, R>(&self, op_name: &'static str, f: F) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        self.read_operation_impl::<F, R>(&self.rw_loop_default_cf, op_name, f)
            .await
    }

    pub async fn read_operation_impl<F, R>(
        &self,
        rw_loop: &RocksStoreRWLoop,
        op_name: &'static str,
        f: F,
    ) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        let started = Instant::now();
        let mem_seq = MemorySequence::new(self.seq_store.clone());
        let db_to_send = self.db.clone();
        let (tx, rx) = oneshot::channel::<Result<R, CubeError>>();

        let loop_name = rw_loop.get_name();
        let store_name = self.details.get_name();
        let span_name = format!("{}({}) read operation: {}", store_name, loop_name, op_name);

        let res = rw_loop.schedule(Box::new(move || {
            let db_span = warn_long(&span_name, Duration::from_millis(100));

            let snapshot = db_to_send.snapshot();
            let res = f(DbTableRef {
                db: db_to_send.as_ref(),
                snapshot: &snapshot,
                mem_seq,
                start_time: Utc::now(),
            });

            tx.send(res).map_err(|_| {
                CubeError::internal(format!(
                    "[{}-{}] Read operation result receiver has been dropped",
                    store_name, loop_name
                ))
            })?;

            mem::drop(db_span);

            Ok(())
        }));
        if let Err(e) = res.await {
            log::error!("Error during scheduling read task in loop: {}", e);

            return Err(CubeError::internal(format!(
                "Error during scheduling read task in loop: {}",
                e
            )));
        }

        let res = rx.await.map_err(|err| {
            CubeError::internal(format!("Unable to receive result for read task: {}", err))
        })?;
        rw_loop.record_operation(RWLoopOperation::Read, started.elapsed());
        res
    }

    pub async fn read_operation_out_of_queue_opt<F, R>(
        &self,
        op_name: &'static str,
        f: F,
        timeout: Duration,
    ) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        let mem_seq = MemorySequence::new(self.seq_store.clone());
        let db_to_send = self.db.clone();
        let span_name = format!(
            "{} read operation out of queue: {}",
            self.details.get_name(),
            op_name
        );

        cube_ext::spawn_blocking(move || {
            let db_span = warn_long(&span_name, timeout);
            let span = tracing::trace_span!("store read operation out of queue");
            let span_holder = span.enter();

            let snapshot = db_to_send.snapshot();
            let res = f(DbTableRef {
                db: db_to_send.as_ref(),
                snapshot: &snapshot,
                mem_seq,
                start_time: Utc::now(),
            });

            mem::drop(span_holder);
            mem::drop(db_span);

            res
        })
        .await?
    }

    pub async fn read_operation_out_of_queue<F, R>(
        &self,
        op_name: &'static str,
        f: F,
    ) -> Result<R, CubeError>
    where
        F: for<'a> FnOnce(DbTableRef<'a>) -> Result<R, CubeError> + Send + Sync + 'static,
        R: Send + Sync + 'static,
    {
        self.read_operation_out_of_queue_opt::<F, R>(op_name, f, Duration::from_millis(100))
            .await
    }

    pub fn cleanup_test_store(test_name: &str) {
        let store_path = env::current_dir()
            .unwrap()
            .join(format!("test-{}-local", test_name));
        let remote_store_path = env::current_dir()
            .unwrap()
            .join(format!("test-{}-remote", test_name));
        let _ = std::fs::remove_dir_all(store_path.clone());
        let _ = std::fs::remove_dir_all(remote_store_path.clone());
    }

    pub async fn has_pending_changes(&self) -> Result<bool, CubeError> {
        let db = self.db.clone();
        Ok(db
            .get_updates_since(self.last_upload_seq().await)?
            .next()
            .is_some())
    }

    pub async fn get_snapshots_list(&self) -> Result<Vec<SnapshotInfo>, CubeError> {
        self.metastore_fs.get_snapshots_list().await
    }

    pub async fn set_current_snapshot(&self, snapshot_id: u128) -> Result<(), CubeError> {
        let _snapshot = self.snapshot_lock.lock().await;
        let _cleanup = self.cleanup_lock.lock().await;

        let snapshots = self.get_snapshots_list().await?;
        let snapshot = snapshots.iter().find(|info| info.id == snapshot_id);
        if snapshot.is_none() {
            return Err(CubeError::user(format!(
                "Metastore snapshot with id {} don't exists",
                snapshot_id
            )));
        }
        let snapshot = snapshot.unwrap();
        if snapshot.current {
            return Err(CubeError::user(format!(
                "Metastore snapshot with id {} is already current snapshot",
                snapshot_id
            )));
        }

        let remote_path = format!("{}-{}", self.details.get_name(), snapshot_id);
        self.metastore_fs
            .write_metastore_current(&remote_path)
            .await?;

        self.snapshots_upload_stopped.store(true, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::metastore::ownership::OwnershipTiming;
    use crate::metastore::rocks_table::RocksTable;
    use crate::metastore::schema::SchemaRocksTable;
    use crate::metastore::Schema;
    use crate::metastore::{BaseRocksStoreFs, MetaStore, RocksMetaStore, RocksMetaStoreDetails};
    use crate::remotefs::{ExtendedRemoteFs, LocalDirRemoteFs, RemoteFile, RemoteFs};
    use chrono::Timelike;
    use futures::stream::BoxStream;
    use std::{env, fs};

    #[tokio::test]
    async fn test_write_with_unsubscribed_listener() -> Result<(), CubeError> {
        let (_remote_fs, meta_store) =
            RocksMetaStore::prepare_test_metastore("write_with_unsubscribed_listener");
        let (sender, receiver) = tokio::sync::broadcast::channel(16);
        drop(receiver);
        meta_store.add_listener(sender).await;

        let schema = meta_store.create_schema("foo".to_string(), false).await?;
        assert_eq!(meta_store.get_schema("foo".to_string()).await?, schema);

        RocksMetaStore::cleanup_test_metastore("write_with_unsubscribed_listener");
        Ok(())
    }

    #[test]
    fn test_rocks_secondary_index_encoding_with_ttl() -> Result<(), CubeError> {
        let hash = &[1, 2, 3, 4, 5];
        let expire = Some(
            Utc::now()
                .with_nanosecond(0)
                .expect("Should truncate nanos, because we dont truncate it"),
        );

        let index_v = RocksSecondaryIndexValue::HashAndTTL(hash, expire);
        let index_v_as_bytes = index_v.to_bytes(RocksSecondaryIndexValueVersion::WithTTLSupport)?;

        let index_v_decoded = RocksSecondaryIndexValue::from_bytes(
            &index_v_as_bytes,
            RocksSecondaryIndexValueVersion::WithTTLSupport,
        )?;
        match index_v_decoded {
            RocksSecondaryIndexValue::HashAndTTL(h, ex) => {
                assert_eq!(h, hash, "decoded hash should match encoded");
                assert_eq!(ex, expire, "decoded expire should match encoded");
            }
            other => panic!("Wrong decoded value: {:?}", other),
        };

        Ok(())
    }

    #[test]
    fn test_rocks_secondary_index_encoding_with_ttl_and_info() -> Result<(), CubeError> {
        let hash = &[1, 2, 3, 4, 5];
        let expire = Some(
            Utc::now()
                .with_nanosecond(0)
                .expect("Should truncate nanos, because we dont truncate it"),
        );
        let info = RocksSecondaryIndexValueTTLExtended {
            lfu: 1,
            lru: Some(
                Utc::now()
                    .with_nanosecond(0)
                    .expect("Should truncate nanos, because we dont truncate it"),
            ),
            raw_size: 1024,
        };

        let index_v = RocksSecondaryIndexValue::HashAndTTLExtended(hash, expire, info.clone());
        let index_v_as_bytes = index_v.to_bytes(RocksSecondaryIndexValueVersion::WithTTLSupport)?;

        let index_v_decoded = RocksSecondaryIndexValue::from_bytes(
            &index_v_as_bytes,
            RocksSecondaryIndexValueVersion::WithTTLSupport,
        )?;
        match index_v_decoded {
            RocksSecondaryIndexValue::HashAndTTLExtended(h, ex, inf) => {
                assert_eq!(h, hash, "decoded hash should match encoded");
                assert_eq!(ex, expire, "decoded expire should match encoded");
                assert_eq!(inf, info, "decoded expire should match encoded");
            }
            other => panic!("Wrong decoded value: {:?}", other),
        };

        Ok(())
    }

    #[tokio::test]
    async fn test_loop_panic() -> Result<(), CubeError> {
        let config = Config::test("test_loop_panic");
        let store_path = env::current_dir().unwrap().join("test_loop_panic-local");
        let remote_store_path = env::current_dir().unwrap().join("test_loop_panic-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        let details = Arc::new(RocksMetaStoreDetails {});
        let rocks_store = RocksStore::new(
            store_path.join("metastore").as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
            details,
        )?;

        // read operation
        {
            let r = rocks_store
                .read_operation("unnamed", |_| -> Result<(), CubeError> {
                    panic!("panic - task 1");
                })
                .await;
            assert_eq!(
                r.err().expect("must be error").message,
                "Unable to receive result for read task: channel closed".to_string()
            );

            let r = rocks_store
                .read_operation("unnamed", |_| -> Result<(), CubeError> {
                    Err(CubeError::user("error - task 3".to_string()))
                })
                .await;
            assert_eq!(
                r.err().expect("must be error").message,
                "error - task 3".to_string()
            );
        }

        // write operation
        {
            let r = rocks_store
                .write_operation("unnamed", |_, _| -> Result<(), CubeError> {
                    panic!("panic - task 1");
                })
                .await;
            assert_eq!(
                r.err().expect("must be error").message,
                "Unable to receive result for write task: channel closed".to_string()
            );

            let r = rocks_store
                .write_operation("unnamed", |_, _| -> Result<(), CubeError> {
                    panic!("panic - task 2");
                })
                .await;
            assert_eq!(
                r.err().expect("must be error").message,
                "Unable to receive result for write task: channel closed".to_string()
            );

            let r = rocks_store
                .write_operation("unnamed", |_, _| -> Result<(), CubeError> {
                    Err(CubeError::user("error - task 3".to_string()))
                })
                .await;
            assert_eq!(
                r.err().expect("must be error").message,
                "error - task 3".to_string()
            );
        }

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    async fn write_test_data(rocks_store: &Arc<RocksStore>, name: String) {
        rocks_store
            .write_operation("write_test_data", move |db_ref, batch_pipe| {
                let table = SchemaRocksTable::new(db_ref.clone());
                let schema = Schema { name };
                Ok(table.insert(schema, batch_pipe)?)
            })
            .await
            .unwrap();
    }

    #[test]
    fn test_row_key_to_iterate_range() -> Result<(), CubeError> {
        {
            let row_key = RowKey::Table(TableId::CacheItems, 0);
            let range = row_key.to_iterate_range();

            assert_eq!(range.start, vec![1, 0, 0, 12, 0]);

            assert_eq!(range.end, vec![1, 0, 0, 12, 1]);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_uploads() -> Result<(), CubeError> {
        let config = Config::test("test_snapshots_uploads").update_config(|mut c| {
            c.meta_store_log_upload_size_limit = 300;
            c
        });
        let store_path = env::current_dir()
            .unwrap()
            .join("test_snapshots_uploads-local");
        let remote_store_path = env::current_dir()
            .unwrap()
            .join("test_snapshots_uploads-remote");
        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());
        let remote_fs = LocalDirRemoteFs::new(Some(remote_store_path.clone()), store_path.clone());

        let details = Arc::new(RocksMetaStoreDetails {});

        let rocks_store = RocksStore::new(
            store_path.join("metastore").as_path(),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
            details.clone(),
        )?;

        assert_eq!(rocks_store.last_upload_seq().await, 0);
        assert_eq!(rocks_store.last_check_seq().await, 0);

        write_test_data(&rocks_store, "test".to_string()).await;
        write_test_data(&rocks_store, "test2".to_string()).await;

        rocks_store.upload_check_point().await.unwrap();

        let last_seq = rocks_store.last_seq();

        assert_eq!(rocks_store.last_upload_seq().await, last_seq);
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        write_test_data(&rocks_store, "test3".to_string()).await;

        rocks_store.run_upload().await.unwrap();

        assert_eq!(
            rocks_store.last_upload_seq().await,
            rocks_store.last_seq() - 1
        );
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        write_test_data(&rocks_store, "test4".to_string()).await;

        rocks_store.run_upload().await.unwrap();

        assert_eq!(
            rocks_store.last_upload_seq().await,
            rocks_store.last_seq() - 1
        );
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        let last_upl = rocks_store.last_seq();

        write_test_data(&rocks_store, "a".repeat(150)).await;
        write_test_data(&rocks_store, "b".repeat(150)).await;

        rocks_store.run_upload().await.unwrap();

        assert_eq!(rocks_store.last_upload_seq().await, last_upl + 2); // +1 is seq number write and +1 first insert batch
        assert!(rocks_store.last_upload_seq().await < rocks_store.last_seq() - 1);
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        rocks_store.run_upload().await.unwrap();
        assert_eq!(
            rocks_store.last_upload_seq().await,
            rocks_store.last_seq() - 1
        );
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        write_test_data(&rocks_store, "c".repeat(150)).await;
        write_test_data(&rocks_store, "e".repeat(150)).await;

        rocks_store.run_upload().await.unwrap();
        assert_eq!(
            rocks_store.last_upload_seq().await,
            rocks_store.last_seq() - 4
        );
        assert_eq!(rocks_store.last_check_seq().await, last_seq);

        let _ = fs::remove_dir_all(store_path.clone());
        drop(rocks_store);

        let rocks_fs = BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj());
        let path = store_path.join("metastore").to_string_lossy().to_string();
        let rocks_store = rocks_fs
            .load_from_remote(&path, config.config_obj(), details)
            .await
            .unwrap();
        let all_schemas = rocks_store
            .read_operation_out_of_queue("test_snapshot_uplaods", move |db_ref| {
                SchemaRocksTable::new(db_ref).all_rows()
            })
            .await
            .unwrap();
        let expected = vec![
            "test".to_string(),
            "test2".to_string(),
            "test3".to_string(),
            "test4".to_string(),
            "a".repeat(150),
            "b".repeat(150),
            "c".repeat(150),
        ];

        assert_eq!(expected.len(), all_schemas.len());

        for (exp, row) in expected.into_iter().zip(all_schemas.into_iter()) {
            assert_eq!(&exp, row.get_row().get_name());
        }

        let _ = fs::remove_dir_all(store_path.clone());
        let _ = fs::remove_dir_all(remote_store_path.clone());

        Ok(())
    }

    /// Local and remote directories of a test, removed when it starts and when it ends.
    struct UploadTestDirs {
        local: PathBuf,
        remote: PathBuf,
    }

    impl UploadTestDirs {
        fn new(name: &str) -> Self {
            let base = env::current_dir().unwrap();
            let dirs = Self {
                local: base.join(format!("{}-local", name)),
                remote: base.join(format!("{}-remote", name)),
            };
            dirs.remove();
            dirs
        }

        fn remove(&self) {
            let _ = fs::remove_dir_all(&self.local);
            let _ = fs::remove_dir_all(&self.remote);
        }

        fn remote_fs(&self) -> Arc<LocalDirRemoteFs> {
            LocalDirRemoteFs::new(Some(self.remote.clone()), self.local.clone())
        }

        /// Starts a metastore on a node that has no local copy, so it restores the remote one.
        async fn start_on_new_node(
            &self,
            config: &Config,
            remote_fs: Arc<dyn ExtendedRemoteFs>,
        ) -> Arc<RocksStore> {
            let _ = fs::remove_dir_all(&self.local);
            BaseRocksStoreFs::new_for_metastore(remote_fs, config.config_obj())
                .load_from_remote(
                    self.local.join("metastore").to_str().unwrap(),
                    config.config_obj(),
                    Arc::new(RocksMetaStoreDetails {}),
                )
                .await
                .unwrap()
        }

        fn remote_snapshots(&self) -> Vec<String> {
            Self::snapshots_in(&self.remote)
        }

        fn local_snapshots(&self) -> Vec<String> {
            Self::snapshots_in(&self.local)
        }

        fn snapshots_in(dir: &Path) -> Vec<String> {
            let mut names = fs::read_dir(dir)
                .map(|dir| {
                    dir.map(|e| e.unwrap().file_name().into_string().unwrap())
                        .filter(|n| n.starts_with("metastore-") && n != "metastore-current")
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            names.sort();
            names
        }
    }

    impl Drop for UploadTestDirs {
        fn drop(&mut self) {
            self.remove();
        }
    }

    async fn schema_names(rocks_store: &Arc<RocksStore>) -> Vec<String> {
        rocks_store
            .read_operation_out_of_queue("schema_names", move |db_ref| {
                SchemaRocksTable::new(db_ref).all_rows()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.get_row().get_name().clone())
            .collect()
    }

    #[tokio::test]
    async fn test_restart_before_snapshot_interval() -> Result<(), CubeError> {
        let config = Config::test("restart_before_snapshot_interval");
        let dirs = UploadTestDirs::new("restart_before_snapshot_interval");

        // Every node stops long before the snapshot interval (300 seconds) passes.
        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        write_test_data(&store, "first_node".to_string()).await;
        store.run_upload().await?;
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(schema_names(&store).await, vec!["first_node"]);
        write_test_data(&store, "second_node".to_string()).await;
        store.run_upload().await?;
        // Goes to the log of the snapshot uploaded above.
        write_test_data(&store, "second_node_log".to_string()).await;
        store.run_upload().await?;
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(
            schema_names(&store).await,
            vec!["first_node", "second_node", "second_node_log"]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_overlapping_nodes_do_not_mix_logs() -> Result<(), CubeError> {
        let config = Config::test("overlapping_nodes");
        let dirs = UploadTestDirs::new("overlapping_nodes");
        let new_node_dirs = UploadTestDirs {
            local: dirs.local.with_file_name("overlapping_nodes_new-local"),
            remote: dirs.remote.clone(),
        };

        let old_node = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        write_test_data(&old_node, "before_overlap".to_string()).await;
        old_node.run_upload().await?;

        let new_node = new_node_dirs
            .start_on_new_node(&config, new_node_dirs.remote_fs())
            .await;
        write_test_data(&new_node, "new_node".to_string()).await;
        new_node.run_upload().await?;
        // The old node is still running and keeps writing to its own snapshot.
        write_test_data(&old_node, "old_node".to_string()).await;
        old_node.run_upload().await?;
        write_test_data(&new_node, "new_node_log".to_string()).await;
        new_node.run_upload().await?;
        drop(old_node);
        drop(new_node);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(
            schema_names(&store).await,
            vec!["before_overlap", "new_node", "new_node_log"]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_healthcheck_during_compaction() -> Result<(), CubeError> {
        let config = Config::test("healthcheck_compaction");
        let dirs = UploadTestDirs::new("healthcheck_compaction");
        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        for name in ["first", "second"] {
            write_test_data(&store, name.to_string()).await;
            store.db.flush()?;
        }

        let listed = store.db.live_files()?;
        store.db.compact_range(None::<&[u8]>, None::<&[u8]>);
        let path = |file: &rocksdb::LiveFile| {
            let name = file.name.trim_start_matches(std::path::MAIN_SEPARATOR);
            store.db.path().join(name)
        };
        assert!(listed.iter().any(|file| !path(file).exists()));
        store.check_live_files(listed).await?;
        store.healthcheck().await?;

        // A file that is still in use must not be missing
        fs::remove_file(path(&store.db.live_files()?[0]))?;
        let error = store.healthcheck().await.unwrap_err();
        assert!(error.message.contains("live file"), "{}", error);

        Ok(())
    }

    #[tokio::test]
    async fn test_first_upload_with_snapshots_stopped() -> Result<(), CubeError> {
        let config = Config::test("first_upload_snapshots_stopped");
        let dirs = UploadTestDirs::new("first_upload_snapshots_stopped");

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        // What `set_current_snapshot` does, so that the snapshot it picked stays current.
        store
            .snapshots_upload_stopped
            .store(true, Ordering::Release);
        write_test_data(&store, "discarded".to_string()).await;
        store.run_upload().await?;

        assert_eq!(dirs.remote_snapshots(), Vec::<String>::new());
        // `wait_for_current_seq_to_sync` waits for this sequence number.
        assert_eq!(store.last_upload_seq().await, store.last_seq() - 1);
        let error = store.persist_changes().await.unwrap_err();
        assert!(error.message.contains("will be lost"), "{}", error);
        assert_eq!(store.confirm_later().await?, Confirmation::NeedsSnapshot);

        Ok(())
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Fault {
        None,
        /// The listing that the cleanup of old snapshots starts with fails.
        Cleanup,
        /// That listing waits while it has this fault.
        SlowCleanup,
        /// One of the files of a snapshot fails to upload.
        SnapshotFile,
        /// Files of a snapshot don't get to the storage while it has this fault.
        SlowSnapshot,
        /// `metastore-current` is written, but the upload reports an error.
        CurrentReported,
        /// The same, but it takes until the test has another fault.
        SlowCurrentReported,
        /// The same, and `metastore-current` can't be read either.
        CurrentUnknown,
        /// The new main node makes a snapshot right before the old one claims the metastore back.
        SnapshotDuringTakeover,
    }

    #[derive(Debug)]
    struct FaultyRemoteFs {
        base: Arc<LocalDirRemoteFs>,
        fault: Mutex<Fault>,
        snapshot_attempts: AtomicU64,
        empty_uploads: Mutex<Vec<String>>,
    }

    impl FaultyRemoteFs {
        fn new(base: Arc<LocalDirRemoteFs>, fault: Fault) -> Arc<Self> {
            Arc::new(Self {
                base,
                fault: Mutex::new(fault),
                snapshot_attempts: AtomicU64::new(0),
                empty_uploads: Mutex::new(Vec::new()),
            })
        }

        fn set_fault(&self, fault: Fault) {
            *self.fault.lock().unwrap() = fault;
        }

        fn has_fault(&self, fault: Fault) -> bool {
            *self.fault.lock().unwrap() == fault
        }

        fn snapshot_attempts(&self) -> u64 {
            self.snapshot_attempts.load(Ordering::Relaxed)
        }
    }

    crate::di_service!(FaultyRemoteFs, [RemoteFs, ExtendedRemoteFs]);

    #[async_trait::async_trait]
    impl RemoteFs for FaultyRemoteFs {
        async fn temp_upload_path(&self, remote_path: String) -> Result<String, CubeError> {
            self.base.temp_upload_path(remote_path).await
        }

        async fn uploads_dir(&self) -> Result<String, CubeError> {
            self.base.uploads_dir().await
        }

        async fn check_upload_file(&self, path: String, size: u64) -> Result<(), CubeError> {
            self.base.check_upload_file(path, size).await
        }

        async fn upload_file(&self, from: String, to: String) -> Result<u64, CubeError> {
            let is_current = to == "metastore-current";
            // Every snapshot has exactly one file with this name.
            let is_snapshot_file = to.ends_with("/CURRENT");
            if (is_current || to.ends_with(".flex")) && fs::metadata(&from)?.len() == 0 {
                self.empty_uploads.lock().unwrap().push(to.clone());
            }
            if is_snapshot_file {
                self.snapshot_attempts.fetch_add(1, Ordering::Relaxed);
                while self.has_fault(Fault::SlowSnapshot) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let is_slow_current = is_current && self.has_fault(Fault::SlowCurrentReported);
            while is_slow_current && self.has_fault(Fault::SlowCurrentReported) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if to.contains("_back_") && self.has_fault(Fault::SnapshotDuringTakeover) {
                let other = self.base.uploads_dir().await? + "/other";
                fs::write(&other, "metastore-1")?;
                let current = "metastore-current".to_string();
                self.base.upload_file(other, current).await?;
            }
            let size = self.base.upload_file(from, to).await?;
            if is_snapshot_file && self.has_fault(Fault::SnapshotFile)
                || is_current
                    && (self.has_fault(Fault::CurrentReported)
                        || self.has_fault(Fault::CurrentUnknown))
            {
                return Err(CubeError::internal("test upload error".to_string()));
            }
            Ok(size)
        }

        async fn download_file(
            &self,
            path: String,
            size: Option<u64>,
        ) -> Result<String, CubeError> {
            self.base.download_file(path, size).await
        }

        async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
            self.base.delete_file(remote_path).await
        }

        async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
            if remote_prefix == "metastore-current" && self.has_fault(Fault::CurrentUnknown) {
                return Err(CubeError::internal("test listing error".to_string()));
            }
            self.base.list(remote_prefix).await
        }

        async fn list_with_metadata(&self, prefix: String) -> Result<Vec<RemoteFile>, CubeError> {
            self.base.list_with_metadata(prefix).await
        }

        async fn local_path(&self) -> Result<String, CubeError> {
            self.base.local_path().await
        }

        async fn local_file(&self, remote_path: String) -> Result<String, CubeError> {
            self.base.local_file(remote_path).await
        }
    }

    #[async_trait::async_trait]
    impl ExtendedRemoteFs for FaultyRemoteFs {
        async fn list_by_page(
            &self,
            remote_prefix: String,
        ) -> Result<BoxStream<'static, Result<Vec<String>, CubeError>>, CubeError> {
            if self.has_fault(Fault::Cleanup) {
                return Err(CubeError::internal("test listing error".to_string()));
            }
            while self.has_fault(Fault::SlowCleanup) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            self.base.list_by_page(remote_prefix).await
        }
    }

    #[tokio::test]
    async fn changes_are_uploaded_while_old_snapshots_are_deleted() -> Result<(), CubeError> {
        let config = Config::test("changes_during_cleanup");
        let dirs = UploadTestDirs::new("changes_during_cleanup");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::SlowCleanup);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        for name in ["first", "second"] {
            write_test_data(&store, name.to_string()).await;
            let upload = store.clone().run_upload_in_loop();
            tokio::time::timeout(Duration::from_secs(5), upload).await??;
        }
        while store.has_old_snapshots.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(store.cleanup_lock.try_lock().is_err());
        write_test_data(&store, "third".to_string()).await;
        tokio::time::timeout(Duration::from_secs(5), store.persist_changes()).await??;
        assert!(!store.has_pending_changes().await?);
        remote_fs.set_fault(Fault::None);
        Ok(())
    }

    /// Main nodes that share the remote storage, each with a disk of its own.
    struct MainNodes {
        root: tempfile::TempDir,
        config: Config,
        timing: OwnershipTiming,
    }

    impl MainNodes {
        fn new(name: &str, dead_after: Duration, no_snapshots: Duration) -> Self {
            Self {
                root: tempfile::tempdir().unwrap(),
                config: Config::test(name),
                timing: OwnershipTiming {
                    beat: Duration::from_millis(50),
                    beat_for: Duration::from_secs(600),
                    dead_after,
                    no_snapshots,
                },
            }
        }

        fn metastore_fs(&self, node: &str) -> Arc<BaseRocksStoreFs> {
            let remote = self.root.path().join("remote");
            let remote_fs = LocalDirRemoteFs::new(Some(remote), self.root.path().join(node));
            BaseRocksStoreFs::new_for_metastore(remote_fs, self.config.config_obj())
        }

        /// The first step of a start. Nothing else follows if the node dies.
        async fn claim(&self, node: &str) -> Arc<Ownership> {
            let path = self.root.path().join(node).join("metastore");
            let path = path.to_str().unwrap();
            Ownership::claim(self.metastore_fs(node), self.timing, path).await
        }

        async fn load(&self, node: &str) -> Arc<RocksStore> {
            let path = self.root.path().join(node).join("metastore");
            self.metastore_fs(node)
                .load_from_remote(
                    path.to_str().unwrap(),
                    self.config.config_obj(),
                    Arc::new(RocksMetaStoreDetails {}),
                )
                .await
                .unwrap()
        }

        async fn start(&self, node: &str) -> Arc<RocksStore> {
            let ownership = self.claim(node).await;
            let store = self.load(node).await;
            store.set_ownership(ownership);
            store
        }
    }

    #[tokio::test]
    async fn replaced_node_confirms_nothing_and_makes_no_snapshot() -> Result<(), CubeError> {
        let nodes = MainNodes::new("replaced_node", Duration::ZERO, Duration::from_secs(600));
        let old = nodes.start("old").await;
        write_test_data(&old, "before".to_string()).await;
        assert!(old.persist_changes().await?);
        write_test_data(&old, "last".to_string()).await;
        assert!(old.persist_changes().await?);

        let new = nodes.start("new").await;
        write_test_data(&new, "after".to_string()).await;
        assert!(new.persist_changes().await?);
        // The new node has a snapshot, so the old one can't take the metastore back, however long
        // the new one is silent.
        for name in ["lost", "lost_too"] {
            write_test_data(&old, name.to_string()).await;
            assert!(!old.persist_changes().await?);
        }
        assert!(old.upload_check_point().await.is_err());

        let restored = schema_names(&nodes.load("next").await).await;
        assert_eq!(restored, vec!["before", "last", "after"]);
        Ok(())
    }

    #[tokio::test]
    async fn node_takes_the_metastore_back_from_a_dead_one() -> Result<(), CubeError> {
        let dead_after = Duration::from_millis(500);
        let nodes = MainNodes::new("dead_node", dead_after, Duration::from_secs(600));
        let old = nodes.start("old").await;
        write_test_data(&old, "before".to_string()).await;
        assert!(old.persist_changes().await?);

        let dead = nodes.claim("dead").await;
        // Alive as long as it loads the snapshot.
        let loading = dead.beat_during(tokio::time::sleep(dead_after * 3));
        let changes = async {
            write_test_data(&old, "during".to_string()).await;
            for _ in 0..5 {
                assert!(!old.persist_changes().await?);
                tokio::time::sleep(dead_after / 2).await;
            }
            Ok::<_, CubeError>(())
        };
        let (_, refused) = tokio::join!(loading, changes);
        refused?;

        // Sees the last sign of life, and nothing new after it.
        assert!(!old.persist_changes().await?);
        tokio::time::sleep(dead_after).await;
        assert!(old.persist_changes().await?);
        write_test_data(&old, "after".to_string()).await;
        assert!(old.persist_changes().await?);
        // It isn't the owner any more, even if it was only slow. It doesn't know the changes that
        // were confirmed in the meantime, so it can't take the metastore back either.
        dead.beat().await;
        for _ in 0..3 {
            assert!(!dead.is_owner().await?);
            assert!(!dead.can_make_snapshot(None).await?);
            tokio::time::sleep(dead_after).await;
        }
        write_test_data(&old, "last".to_string()).await;
        assert!(old.persist_changes().await?);

        let restored = schema_names(&nodes.load("next").await).await;
        assert_eq!(restored, vec!["before", "during", "after", "last"]);
        Ok(())
    }

    #[tokio::test]
    async fn new_node_without_changes_stays_the_owner() -> Result<(), CubeError> {
        let dead_after = Duration::from_millis(500);
        let nodes = MainNodes::new("idle_new_node", dead_after, Duration::from_secs(600));
        let old = nodes.start("old").await;
        write_test_data(&old, "before".to_string()).await;
        assert!(old.persist_changes().await?);
        let _new = nodes.start("new").await;
        write_test_data(&old, "during".to_string()).await;
        for _ in 0..6 {
            assert!(!old.persist_changes().await?);
            tokio::time::sleep(dead_after / 2).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn replaced_node_makes_snapshots_again_if_it_stays() -> Result<(), CubeError> {
        let nodes = MainNodes::new("node_stays", Duration::from_secs(600), Duration::ZERO);
        let old = nodes.start("old").await;
        write_test_data(&old, "first".to_string()).await;
        old.run_upload().await?;
        nodes.claim("other").await;
        write_test_data(&old, "second".to_string()).await;
        old.upload_check_point().await?;
        assert!(!old.persist_changes().await?);
        old.upload_check_point().await?;
        // From here on, a snapshot can have changes that a client knows to be saved.
        let fs = nodes.metastore_fs("other");
        fs.write_owner_file("confirms-changes").await?;
        assert!(old.upload_check_point().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn replaced_node_without_a_snapshot_confirms_nothing() -> Result<(), CubeError> {
        let day = Duration::from_secs(86400);
        let nodes = MainNodes::new("replaced_idle_node", day, day);
        let old = nodes.start("old").await;
        nodes.start("new").await;
        write_test_data(&old, "lost".to_string()).await;
        assert!(old.persist_changes().await.is_err());
        assert_eq!(old.confirm_later().await?, Confirmation::Overtaken);
        // Nothing of the refused snapshot is uploaded.
        let remote = nodes.metastore_fs("any").remote_fs();
        let files = remote.list("metastore-".to_string()).await?;
        assert!(files.iter().all(|f| f.starts_with("metastore-owner/")));
        Ok(())
    }

    #[tokio::test]
    async fn idle_node_takes_the_metastore_back() -> Result<(), CubeError> {
        let nodes = MainNodes::new("idle_node", Duration::ZERO, Duration::from_secs(600));
        let old = nodes.start("old").await;
        nodes.claim("dead").await;
        write_test_data(&old, "first".to_string()).await;
        assert!(old.persist_changes().await?);
        Ok(())
    }

    /// Versions without claims do that.
    #[tokio::test]
    async fn owner_repeats_a_snapshot_that_another_node_replaced() -> Result<(), CubeError> {
        let day = Duration::from_secs(86400);
        let nodes = MainNodes::new("replaced_snapshot", day, day);
        let older = nodes.load("older").await;
        write_test_data(&older, "before".to_string()).await;
        older.run_upload().await?;
        let new = nodes.start("new").await;
        write_test_data(&new, "first".to_string()).await;
        assert!(new.persist_changes().await?);
        older.upload_check_point().await?;
        write_test_data(&new, "second".to_string()).await;
        assert!(new.persist_changes().await?);

        let restored = schema_names(&nodes.load("next").await).await;
        assert_eq!(restored, vec!["before", "first", "second"]);
        Ok(())
    }

    #[tokio::test]
    async fn nodes_that_start_at_once_have_one_owner() -> Result<(), CubeError> {
        let day = Duration::from_secs(86400);
        let nodes = MainNodes::new("nodes_at_once", day, day);
        let claims = futures::future::join_all(["a", "b", "c"].map(|node| nodes.claim(node))).await;
        let mut owners = 0;
        for claim in &claims {
            owners += claim.is_owner().await? as u32;
        }
        assert_eq!(owners, 1);
        let last = nodes.claim("d").await;
        assert!(last.is_owner().await?);
        // Claims don't pile up.
        let files = nodes.metastore_fs("any").list_owner_files().await?;
        assert_eq!(files.len(), 1);
        Ok(())
    }

    /// Nodes whose delay between attempts depends on the id can collide on each attempt.
    #[tokio::test]
    async fn nodes_with_similar_ids_have_one_owner() -> Result<(), CubeError> {
        let day = Duration::from_secs(86400);
        let nodes = MainNodes::new("similar_ids", day, day);
        let claims = [("a", 1000), ("b", 2000)].map(|(node, id)| {
            let fs = nodes.metastore_fs(node);
            Ownership::claim_with_id(fs, nodes.timing, "", uuid::Uuid::from_u128(id))
        });
        let claims = futures::future::join_all(claims).await;
        let mut owners = 0;
        for claim in &claims {
            owners += claim.is_owner().await? as u32;
        }
        assert_eq!(owners, 1);
        Ok(())
    }

    /// The upload loop saves the change later without another look at the claims.
    #[tokio::test]
    async fn late_change_counts_as_confirmed() -> Result<(), CubeError> {
        let config = Config::test("late_change");
        let dirs = UploadTestDirs::new("late_change");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::SnapshotFile);
        let metastore_fs =
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj());
        let timing = OwnershipTiming::default();
        let ownership = Ownership::claim(metastore_fs.clone(), timing, "").await;
        let store = dirs.start_on_new_node(&config, remote_fs).await;
        store.set_ownership(ownership);
        write_test_data(&store, "late".to_string()).await;
        assert!(store.persist_changes().await.is_err());
        assert_eq!(store.confirm_later().await?, Confirmation::Confirmed);
        let files = metastore_fs.list_owner_files().await?;
        let mut names = files.iter().map(|f| f.remote_path());
        assert!(names.any(|name| name.ends_with("/confirms-changes")));
        Ok(())
    }

    #[tokio::test]
    async fn changes_need_a_snapshot_after_a_takeover() -> Result<(), CubeError> {
        let config = Config::test("snapshot_after_takeover");
        let dirs = UploadTestDirs::new("snapshot_after_takeover");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);
        let metastore_fs =
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj());
        let timing = OwnershipTiming {
            dead_after: Duration::ZERO,
            ..Default::default()
        };
        let ownership = Ownership::claim(metastore_fs.clone(), timing, "").await;
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        store.set_ownership(ownership);
        write_test_data(&store, "first".to_string()).await;
        assert!(store.persist_changes().await?);
        assert_eq!(store.confirm_later().await?, Confirmation::Confirmed);

        Ownership::claim(metastore_fs.clone(), timing, "").await;
        remote_fs.set_fault(Fault::SnapshotFile);
        write_test_data(&store, "second".to_string()).await;
        assert!(store.persist_changes().await.is_err());
        assert_eq!(store.confirm_later().await?, Confirmation::NeedsSnapshot);
        remote_fs.set_fault(Fault::None);
        // One snapshot is enough for changes that wait at the same time.
        let before = store.get_snapshots_list().await?.len();
        let changes = futures::future::join_all((0..5).map(|_| store.persist_changes())).await;
        assert!(changes.into_iter().all(|change| change == Ok(true)));
        assert_eq!(store.get_snapshots_list().await?.len(), before + 1);
        assert_eq!(store.confirm_later().await?, Confirmation::Confirmed);

        Ownership::claim(metastore_fs.clone(), timing, "").await;
        remote_fs.set_fault(Fault::SnapshotDuringTakeover);
        write_test_data(&store, "third".to_string()).await;
        for _ in 0..2 {
            assert!(!store.persist_changes().await?);
            assert!(store.upload_check_point().await.is_err());
        }
        assert_eq!(metastore_fs.get_current_snapshot_id().await?, Some(1));
        assert_eq!(metastore_fs.list_owner_files().await?.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn changes_are_confirmed_without_a_remote_storage() -> Result<(), CubeError> {
        let config = Config::test("no_remote_storage");
        let root = tempfile::tempdir()?;
        let path = root.path().join("metastore");
        let start = async || {
            let fs = LocalDirRemoteFs::new(None, root.path().to_path_buf());
            let fs = BaseRocksStoreFs::new_for_metastore(fs, config.config_obj());
            RocksMetaStore::load_from_remote(path.to_str().unwrap(), fs, config.config_obj()).await
        };
        for name in ["first", "second"] {
            let store = start().await?;
            for change in ["a", "b"] {
                store
                    .create_schema(format!("{}_{}", name, change), false)
                    .await?;
                assert!(store.store.persist_changes().await?);
            }
            assert!(root.path().join("metastore-current").exists());
        }
        assert_eq!(start().await?.get_schemas().await?.len(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn node_without_a_claim_confirms_nothing() -> Result<(), CubeError> {
        let day = Duration::from_secs(86400);
        let nodes = MainNodes::new("no_claim", day, day);
        // The directory of the claims can't be made.
        let remote = nodes.root.path().join("remote");
        std::fs::create_dir_all(&remote)?;
        std::fs::write(remote.join("metastore-owner"), "")?;
        let store = nodes.start("node").await;
        std::fs::remove_file(remote.join("metastore-owner"))?;
        // As before there were claims.
        write_test_data(&store, "first".to_string()).await;
        store.run_upload().await?;
        write_test_data(&store, "second".to_string()).await;
        assert!(!store.persist_changes().await?);
        assert_eq!(store.confirm_later().await?, Confirmation::Overtaken);
        store.upload_check_point().await?;
        Ok(())
    }

    #[tokio::test]
    async fn chosen_snapshot_is_not_deleted() -> Result<(), CubeError> {
        let config = Config::test("chosen_snapshot").update_config(|mut c| {
            c.minimum_metastore_snapshots_count = 1;
            c.metastore_snapshots_lifetime = 0;
            c
        });
        let dirs = UploadTestDirs::new("chosen_snapshot");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::Cleanup);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        for name in ["first", "second"] {
            write_test_data(&store, name.to_string()).await;
            store.upload_check_point().await?;
        }
        remote_fs.set_fault(Fault::None);
        store.has_old_snapshots.store(true, Ordering::Release);
        let chosen = store.get_snapshots_list().await?[0].id;
        store.set_current_snapshot(chosen).await?;
        store.run_upload().await?;
        store.remove_old_snapshots().await;
        assert!(store
            .get_snapshots_list()
            .await?
            .iter()
            .any(|s| s.id == chosen));
        Ok(())
    }

    #[tokio::test]
    async fn test_logs_after_failed_snapshot() -> Result<(), CubeError> {
        let config = Config::test("logs_after_failed_snapshot");
        let dirs = UploadTestDirs::new("logs_after_failed_snapshot");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);

        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "snapshot".to_string()).await;
        store.run_upload().await?;

        remote_fs.set_fault(Fault::SnapshotFile);
        write_test_data(&store, "during_failure".to_string()).await;
        assert!(store.upload_check_point().await.is_err());
        write_test_data(&store, "after_failure".to_string()).await;
        store.run_upload().await?;
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(
            schema_names(&store).await,
            vec!["snapshot", "during_failure", "after_failure"]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_failed_snapshot_removes_local_checkpoint() -> Result<(), CubeError> {
        let config = Config::test("failed_snapshot_local_checkpoint");
        let dirs = UploadTestDirs::new("failed_snapshot_local_checkpoint");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::SnapshotFile);

        let store = dirs.start_on_new_node(&config, remote_fs).await;
        write_test_data(&store, "test".to_string()).await;
        assert!(store.run_upload().await.is_err());
        assert_eq!(dirs.local_snapshots(), Vec::<String>::new());

        Ok(())
    }

    #[test]
    fn test_snapshot_retry_delay() {
        let delay = |failures| {
            SnapshotRetry::delay(failures, Duration::from_secs(30), Duration::from_secs(300))
                .as_secs()
        };
        let delays = [1, 2, 3, 4, 5, 6, u32::MAX].map(delay);
        assert_eq!(delays, [30, 60, 120, 240, 300, 300, 300]);
    }

    #[tokio::test]
    async fn test_failed_first_snapshot_retry() -> Result<(), CubeError> {
        let config = Config::test("failed_first_snapshot_retry").update_config(|mut c| {
            c.meta_store_log_upload_interval = 1;
            c
        });
        let dirs = UploadTestDirs::new("failed_first_snapshot_retry");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::SnapshotFile);

        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "test".to_string()).await;
        assert!(store.run_upload().await.is_err());
        assert_eq!(remote_fs.snapshot_attempts(), 1);

        // Not due yet, and the change must not be reported as uploaded meanwhile.
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 1);
        assert!(store.has_pending_changes().await?);

        remote_fs.set_fault(Fault::None);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 2);
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(schema_names(&store).await, vec!["test"]);

        Ok(())
    }

    #[tokio::test]
    async fn iceberg_catalog_change_before_a_failed_upload() -> Result<(), CubeError> {
        let config = Config::test("iceberg_change_failed_upload").update_config(|mut c| {
            c.meta_store_log_upload_interval = 1;
            c
        });
        let dirs = UploadTestDirs::new("iceberg_change_failed_upload");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::SnapshotFile);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        let meta_store = RocksMetaStore::new_from_store(store.clone());
        let db = |name: &str| vec![name.to_string()];

        // The first change attempts the upload, the second one finds that it is not due again.
        for name in ["a", "b"] {
            meta_store
                .create_iceberg_namespace("lake".to_string(), db(name), Default::default())
                .await?
                .unwrap();
            assert!(store.persist_changes().await.is_err());
            // Accepted, but not saved yet.
            let saved = meta_store.check_iceberg_changes_are_saved().await;
            assert!(saved.unwrap_err().message.contains("can't save"));
        }
        assert_eq!(remote_fs.snapshot_attempts(), 1);

        remote_fs.set_fault(Fault::None);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        meta_store.check_iceberg_changes_are_saved().await?;
        drop(meta_store);
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        let restored = RocksMetaStore::new_from_store(store)
            .iceberg_namespaces("lake".to_string())
            .await?;
        assert_eq!(restored.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn iceberg_catalog_change_does_not_wait_for_a_snapshot() -> Result<(), CubeError> {
        let config = Config::test("iceberg_change_snapshot").update_config(|mut c| {
            c.meta_store_snapshot_interval = 0;
            c
        });
        let dirs = UploadTestDirs::new("iceberg_change_snapshot");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        let meta_store = RocksMetaStore::new_from_store(store.clone());

        for name in ["a", "b"] {
            meta_store
                .create_iceberg_namespace(
                    "lake".to_string(),
                    vec![name.to_string()],
                    Default::default(),
                )
                .await?
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(remote_fs.snapshot_attempts(), 1);
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn changes_are_uploaded_during_a_snapshot() -> Result<(), CubeError> {
        let config = Config::test("changes_during_snapshot").update_config(|mut c| {
            c.meta_store_snapshot_interval = 0;
            c
        });
        let dirs = UploadTestDirs::new("changes_during_snapshot");
        let other_dirs = UploadTestDirs {
            local: dirs
                .local
                .with_file_name("changes_during_snapshot_other-local"),
            remote: dirs.remote.clone(),
        };
        let restore = async || {
            let store = other_dirs
                .start_on_new_node(&config, other_dirs.remote_fs())
                .await;
            schema_names(&store).await
        };
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "first".to_string()).await;
        store.persist_changes().await?;

        remote_fs.set_fault(Fault::SlowSnapshot);
        write_test_data(&store, "second".to_string()).await;
        let uploading = store.clone();
        let snapshot = cube_ext::spawn(async move { uploading.run_upload().await });
        while remote_fs.snapshot_attempts() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for name in ["third", "fourth"] {
            write_test_data(&store, name.to_string()).await;
            tokio::time::timeout(Duration::from_secs(5), store.persist_changes()).await??;
        }
        let names = vec!["first", "second", "third", "fourth"];
        assert_eq!(restore().await, names);

        // The new snapshot was made before the last changes.
        remote_fs.set_fault(Fault::None);
        snapshot.await??;
        assert_eq!(restore().await, names);
        assert!(!store.has_pending_changes().await?);
        Ok(())
    }

    /// Fails the second snapshot and checks when `run_upload` attempts the next one.
    async fn check_later_snapshot_retry(
        name: &str,
        snapshot_interval: u64,
    ) -> Result<(), CubeError> {
        let config = Config::test(name).update_config(|mut c| {
            c.meta_store_log_upload_interval = 1;
            c.meta_store_snapshot_interval = snapshot_interval;
            c
        });
        let dirs = UploadTestDirs::new(name);
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);

        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "first".to_string()).await;
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 1);

        tokio::time::sleep(Duration::from_millis(1100)).await;
        remote_fs.set_fault(Fault::SnapshotFile);
        write_test_data(&store, "second".to_string()).await;
        assert!(store.upload_check_point().await.is_err());
        assert_eq!(remote_fs.snapshot_attempts(), 2);

        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 2);

        remote_fs.set_fault(Fault::None);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_later_snapshot_retry_before_interval() -> Result<(), CubeError> {
        check_later_snapshot_retry("later_snapshot_retry_before_interval", 300).await
    }

    #[tokio::test]
    async fn test_later_snapshot_retry_after_interval() -> Result<(), CubeError> {
        // The interval has passed by the time of the failure, and the retry still has to wait.
        check_later_snapshot_retry("later_snapshot_retry_after_interval", 1).await
    }

    #[tokio::test]
    async fn test_logs_after_current_reported_as_failed() -> Result<(), CubeError> {
        let config = Config::test("current_reported_as_failed");
        let dirs = UploadTestDirs::new("current_reported_as_failed");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);

        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "first_snapshot".to_string()).await;
        store.run_upload().await?;

        remote_fs.set_fault(Fault::CurrentReported);
        write_test_data(&store, "second_snapshot".to_string()).await;
        // A restart restores this snapshot whatever the result, so the logs have to follow it.
        let _ = store.upload_check_point().await;
        write_test_data(&store, "log".to_string()).await;
        store.run_upload().await?;
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(
            schema_names(&store).await,
            vec!["first_snapshot", "second_snapshot", "log"]
        );

        Ok(())
    }

    #[tokio::test]
    async fn changes_that_wait_for_a_snapshot_follow_it() -> Result<(), CubeError> {
        let config = Config::test("changes_wait_for_snapshot");
        let dirs = UploadTestDirs::new("changes_wait_for_snapshot");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);
        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "first".to_string()).await;
        store.persist_changes().await?;

        remote_fs.set_fault(Fault::SlowSnapshot);
        let uploading = store.clone();
        let snapshot = cube_ext::spawn(async move { uploading.upload_check_point().await });
        while remote_fs.snapshot_attempts() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        write_test_data(&store, "second".to_string()).await;
        // The lock goes to those who wait in the order in which they came. So the snapshot gets it
        // when the change has checked the last snapshot, and before it uploads its log.
        let lock = store.last_checkpoint_time.write().await;
        let changed = store.clone();
        let persisted = cube_ext::spawn(async move { changed.persist_changes().await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        remote_fs.set_fault(Fault::SlowCurrentReported);
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(lock);
        while store.unconfirmed_snapshot.lock().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        write_test_data(&store, "third".to_string()).await;
        remote_fs.set_fault(Fault::CurrentReported);
        assert!(snapshot.await?.is_err());
        persisted.await??;
        store.persist_changes().await?;
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(schema_names(&store).await, vec!["first", "second", "third"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_logs_wait_for_unknown_current() -> Result<(), CubeError> {
        let config = Config::test("logs_wait_for_unknown_current");
        let dirs = UploadTestDirs::new("logs_wait_for_unknown_current");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);

        let store = dirs.start_on_new_node(&config, remote_fs.clone()).await;
        write_test_data(&store, "first_snapshot".to_string()).await;
        store.run_upload().await?;

        remote_fs.set_fault(Fault::CurrentUnknown);
        write_test_data(&store, "second_snapshot".to_string()).await;
        assert!(store.upload_check_point().await.is_err());
        write_test_data(&store, "log".to_string()).await;
        // Which snapshot the log belongs to is not known, so it must not be reported as uploaded.
        let _ = store.run_upload().await;
        assert!(store.has_pending_changes().await?);

        remote_fs.set_fault(Fault::None);
        store.run_upload().await?;
        assert_eq!(remote_fs.snapshot_attempts(), 2);
        drop(store);

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(
            schema_names(&store).await,
            vec!["first_snapshot", "second_snapshot", "log"]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_uploaded_files_are_flushed() -> Result<(), CubeError> {
        let config = Config::test("uploaded_files_are_flushed");
        let dirs = UploadTestDirs::new("uploaded_files_are_flushed");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::None);
        let metastore_fs =
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj());

        // An unflushed file is empty only when the upload wins a race, hence the repetitions.
        for i in 0..200 {
            let _ = metastore_fs
                .upload_log("metastore-1-logs", i, WriteBatchContainer::new())
                .await;
            let _ = metastore_fs.write_metastore_current("metastore-1").await;
        }
        assert_eq!(
            *remote_fs.empty_uploads.lock().unwrap(),
            Vec::<String>::new()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_failed_cleanup_does_not_repeat_snapshot() -> Result<(), CubeError> {
        let config = Config::test("failed_snapshot_cleanup");
        let dirs = UploadTestDirs::new("failed_snapshot_cleanup");
        let remote_fs = FaultyRemoteFs::new(dirs.remote_fs(), Fault::Cleanup);

        let store = dirs.start_on_new_node(&config, remote_fs).await;
        write_test_data(&store, "snapshot".to_string()).await;
        store.run_upload().await?;
        write_test_data(&store, "log".to_string()).await;
        store.run_upload().await?;
        drop(store);

        // One snapshot and its log, not a full snapshot per upload.
        let snapshots = dirs.remote_snapshots();
        assert_eq!(snapshots.len(), 2, "{:?}", snapshots);
        assert_eq!(snapshots[1], format!("{}-logs", snapshots[0]));

        let store = dirs.start_on_new_node(&config, dirs.remote_fs()).await;
        assert_eq!(schema_names(&store).await, vec!["snapshot", "log"]);

        Ok(())
    }

    #[test]
    fn rw_loop_stats_report_sums_since_last_report() {
        use crate::util::metrics::test_capture;
        for name in [
            "cs.metastore.operations",
            "cs.metastore.operation_time.us",
            "cs.metastore.rw_loop.busy.us",
            "cs.metastore.rw_loop.queue_size",
        ] {
            test_capture::watch(name);
        }
        let of_this_loop = |name: &str| {
            test_capture::samples(name)
                .into_iter()
                .filter(|(_, tags)| tags.contains(&"store:stats_test".to_string()))
                .collect::<Vec<_>>()
        };
        let tags = |kind: Option<&str>| {
            let mut tags = vec!["store:stats_test".to_string(), "loop:default".to_string()];
            tags.extend(kind.map(|kind| format!("kind:{}", kind)));
            tags
        };

        let stats = RWLoopStats::new("stats_test", "default");
        stats.record_operation(RWLoopOperation::Read, Duration::from_micros(300));
        stats.record_operation(RWLoopOperation::Read, Duration::from_micros(200));
        stats.busy_us.fetch_add(400, Ordering::Relaxed);
        stats.report(7);
        // Nothing happened since: only the queue size is reported again.
        stats.report(0);

        assert_eq!(
            of_this_loop("cs.metastore.operations"),
            vec![(2, tags(Some("read")))]
        );
        assert_eq!(
            of_this_loop("cs.metastore.operation_time.us"),
            vec![(500, tags(Some("read")))]
        );
        assert_eq!(
            of_this_loop("cs.metastore.rw_loop.busy.us"),
            vec![(400, tags(None))]
        );
        assert_eq!(
            of_this_loop("cs.metastore.rw_loop.queue_size"),
            vec![(7, tags(None)), (0, tags(None))]
        );
    }

    #[test]
    fn rw_loop_stats_report_time_of_a_task_still_running() {
        use crate::util::metrics::test_capture;
        test_capture::watch("cs.metastore.rw_loop.busy.us");
        let busy_reports = || {
            test_capture::samples("cs.metastore.rw_loop.busy.us")
                .into_iter()
                .filter(|(_, tags)| tags.contains(&"store:running_test".to_string()))
                .map(|(value, _)| value)
                .collect::<Vec<_>>()
        };

        let stats = RWLoopStats::new("running_test", "default");
        stats.task_started();
        std::thread::sleep(Duration::from_millis(20));
        stats.report(1);
        assert_eq!(busy_reports().len(), 1);
        assert!(busy_reports()[0] >= 20_000);

        std::thread::sleep(Duration::from_millis(5));
        stats.task_finished();
        stats.report(0);
        let reports = busy_reports();
        assert_eq!(reports.len(), 2);
        assert!(reports[1] >= 5_000);
    }
}
