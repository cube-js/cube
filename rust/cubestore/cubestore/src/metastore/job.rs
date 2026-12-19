use super::{IndexId, RocksSecondaryIndex, TableId};
use crate::base_rocks_secondary_index;
use crate::metastore::table::Table;
use crate::metastore::{IdRow, RocksEntity, RowKey};
use crate::rocks_table_impl;
use byteorder::{BigEndian, WriteBytesExt};
use chrono::{DateTime, Utc};

use serde::{Deserialize, Deserializer, Serialize};
use std::io::{Cursor, Write};

#[derive(Clone, Debug, Serialize, Deserialize, Hash, Eq, PartialEq)]
pub enum JobType {
    WalPartitioning,
    PartitionCompaction,
    TableImport,
    Repartition,
    TableImportCSV(/*location*/ String),
    MultiPartitionSplit,
    FinishMultiSplit,
    RepartitionChunk,
    InMemoryChunksCompaction,
    NodeInMemoryChunksCompaction(/*node*/ String),
    // Repartition an inclusive [start, end] chunk-id range of an inactive parent in
    // one merge+swap. row_reference carries the start chunk; the end is data only and
    // is deliberately excluded from the job index key (see key_to_bytes) so a tail
    // that extends the trailing range dedups on the start instead of spawning a
    // second job for the same start.
    RepartitionRange(/*end_chunk_id*/ u64),
    /// Fallback for job types written by a newer binary that this binary does
    /// not know about. Lets the read path decode such rows instead of failing
    /// the whole job scan; the worker ignores `Unknown` jobs.
    #[serde(other)]
    Unknown,
}

fn get_job_type_index(j: &JobType) -> u32 {
    match j {
        JobType::WalPartitioning => 1,
        JobType::PartitionCompaction => 2,
        JobType::TableImport => 3,
        JobType::Repartition => 4,
        JobType::TableImportCSV(_) => 5,
        JobType::MultiPartitionSplit => 6,
        JobType::FinishMultiSplit => 7,
        JobType::RepartitionChunk => 8,
        JobType::InMemoryChunksCompaction => 9,
        JobType::NodeInMemoryChunksCompaction(_) => 10,
        JobType::Unknown => 11,
        JobType::RepartitionRange(_) => 12,
    }
}

/// Get the priority of a job type. Higher numbers are higher priority.
fn get_job_type_priority(j: &JobType) -> u32 {
    match j {
        JobType::WalPartitioning => 1000,
        JobType::PartitionCompaction => 1000,
        JobType::TableImport => 1000,
        JobType::Repartition => 1000,
        JobType::TableImportCSV(_) => 1000,
        JobType::MultiPartitionSplit => 1000,
        JobType::FinishMultiSplit => 1000,
        JobType::RepartitionChunk => 1000,
        JobType::RepartitionRange(_) => 1000,
        JobType::InMemoryChunksCompaction => 10000,
        JobType::NodeInMemoryChunksCompaction(_) => 10000,
        JobType::Unknown => 0,
    }
}

/// A job runner pool. Each runner serves exactly one pool and only picks up jobs that
/// belong to it. `CsvImport` overlaps with `Regular`: non-stream CSV imports stay eligible
/// for regular runners and additionally get a reserved pool so they progress even when all
/// regular runners are busy with compaction/repartition.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum JobRunnerPool {
    Regular,
    LongTerm,
    CsvImport,
}

#[derive(Clone, Serialize, Deserialize, Debug, Hash, Eq, PartialEq)]
pub enum JobStatus {
    Scheduled(String),
    ProcessingBy(String),
    Completed,
    Timeout,
    Error(String),
    Orphaned,
}

impl JobStatus {
    /// The variant without its payload, which can be a node address or an error message.
    pub fn name(&self) -> &'static str {
        match self {
            JobStatus::Scheduled(_) => "Scheduled",
            JobStatus::ProcessingBy(_) => "ProcessingBy",
            JobStatus::Completed => "Completed",
            JobStatus::Timeout => "Timeout",
            JobStatus::Error(_) => "Error",
            JobStatus::Orphaned => "Orphaned",
        }
    }
}

/// Error message of a job that exceeded its timeout.
pub const JOB_TIMED_OUT_MESSAGE: &str = "timed out";
/// Error message of a job interrupted by the process shutting down.
pub const JOB_SHUTTING_DOWN_MESSAGE: &str = "shutting down";

/// A bounded label for a job failure message, for metrics.
pub fn job_error_class(message: &str, is_panic: bool) -> &'static str {
    if message.contains("offset overflow") {
        "offset_overflow"
    } else if message.contains("partition is not active") {
        // Checked first: the message prints the partition's bounds, which may contain "chunk".
        "partition_not_active"
    } else if message.contains("chunk") && message.contains("is not active") {
        "source_chunk_not_active"
    } else if message.contains("Stale stream timeout") {
        "stale_stream"
    } else if message == JOB_TIMED_OUT_MESSAGE {
        "timeout"
    } else if message == JOB_SHUTTING_DOWN_MESSAGE {
        "shutdown"
    } else if is_panic {
        "panic"
    } else {
        "other"
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Hash)]
pub struct Job {
    row_reference: RowKey,
    job_type: JobType,
    last_heart_beat: DateTime<Utc>,
    status: JobStatus,
    #[serde(default)]
    order_key: Option<u64>,
}

impl RocksEntity for Job {}

impl JobType {
    /// The variant without its payload, which can be a location or a node address.
    pub fn name(&self) -> &'static str {
        match self {
            JobType::WalPartitioning => "WalPartitioning",
            JobType::PartitionCompaction => "PartitionCompaction",
            JobType::TableImport => "TableImport",
            JobType::Repartition => "Repartition",
            JobType::TableImportCSV(_) => "TableImportCSV",
            JobType::MultiPartitionSplit => "MultiPartitionSplit",
            JobType::FinishMultiSplit => "FinishMultiSplit",
            JobType::RepartitionChunk => "RepartitionChunk",
            JobType::InMemoryChunksCompaction => "InMemoryChunksCompaction",
            JobType::NodeInMemoryChunksCompaction(_) => "NodeInMemoryChunksCompaction",
            JobType::RepartitionRange(_) => "RepartitionRange",
            JobType::Unknown => "Unknown",
        }
    }
}

impl Job {
    pub fn new(row_reference: RowKey, job_type: JobType, shard: String) -> Job {
        Job {
            row_reference,
            job_type,
            last_heart_beat: Utc::now(),
            status: JobStatus::Scheduled(shard),
            order_key: None,
        }
    }

    pub fn with_order_key(mut self, order_key: Option<u64>) -> Job {
        self.order_key = order_key;
        self
    }

    pub fn order_key(&self) -> Option<u64> {
        self.order_key
    }

    pub fn job_type(&self) -> &JobType {
        &self.job_type
    }

    pub fn row_reference(&self) -> &RowKey {
        &self.row_reference
    }

    pub fn last_heart_beat(&self) -> &DateTime<Utc> {
        &self.last_heart_beat
    }

    pub fn status(&self) -> &JobStatus {
        &self.status
    }

    pub fn update_status(&self, status: JobStatus) -> Job {
        Job {
            row_reference: self.row_reference.clone(),
            job_type: self.job_type.clone(),
            last_heart_beat: Utc::now(),
            status,
            order_key: self.order_key,
        }
    }

    pub fn start_processing(&self, node_name: String) -> Job {
        self.update_status(JobStatus::ProcessingBy(node_name))
    }

    pub fn update_heart_beat(&self) -> Job {
        self.update_status(self.status.clone())
    }

    pub fn completed(&self) -> Job {
        self.update_status(JobStatus::Completed)
    }

    pub fn is_long_term(&self) -> bool {
        match &self.job_type {
            JobType::TableImportCSV(location) if Table::is_stream_location(location) => true,
            _ => false,
        }
    }

    pub fn is_csv_import(&self) -> bool {
        matches!(
            &self.job_type,
            JobType::TableImportCSV(location) if !Table::is_stream_location(location)
        )
    }

    pub fn matches_pool(&self, pool: JobRunnerPool) -> bool {
        match pool {
            JobRunnerPool::Regular => !self.is_long_term(),
            JobRunnerPool::LongTerm => self.is_long_term(),
            JobRunnerPool::CsvImport => self.is_csv_import(),
        }
    }

    pub fn priority(&self) -> u32 {
        get_job_type_priority(&self.job_type)
    }
}

/// The shard of CSV file imports that any worker may take. No worker is named this.
pub const SHARED_IMPORT_QUEUE: &str = "shared-import-queue";

// A job processed by a node outside the worker list is deleted as orphaned, so only workers
// (or the single node of a cluster without them) take shared imports.
pub fn takes_shared_imports(workers: &[String], server_name: &str) -> bool {
    workers.is_empty() || workers.iter().any(|w| w == server_name)
}

/// Picks the job a runner takes next from `jobs` in scheduling order: the oldest job of the
/// highest type priority, except that among the keyed jobs queued before the oldest unkeyed
/// one, the lowest key runs first. No job ever runs ahead of an older unkeyed job.
pub fn pick_next_job(jobs: impl IntoIterator<Item = IdRow<Job>>) -> Option<IdRow<Job>> {
    let jobs = jobs.into_iter().collect::<Vec<_>>();
    let top_priority = jobs.iter().map(|j| j.get_row().priority()).max()?;
    let mut candidates = jobs
        .into_iter()
        .filter(|j| j.get_row().priority() == top_priority);
    let oldest = candidates.next()?;
    let mut lowest_key = match oldest.get_row().order_key {
        None => return Some(oldest),
        Some(key) => key,
    };
    let mut next = oldest;
    for job in candidates {
        let Some(key) = job.get_row().order_key else {
            break;
        };
        if key < lowest_key {
            lowest_key = key;
            next = job;
        }
    }
    Some(next)
}

#[derive(Clone, Copy, Debug)]
pub enum JobRocksIndex {
    RowReference = 1,
    ByShard,
}

base_rocks_secondary_index!(Job, JobRocksIndex);

rocks_table_impl!(Job, JobRocksTable, TableId::Jobs, {
    vec![
        Box::new(JobRocksIndex::RowReference),
        Box::new(JobRocksIndex::ByShard),
    ]
});

#[derive(Hash, Clone, Debug)]
pub enum JobIndexKey {
    RowReference(RowKey, JobType),
    ScheduledByShard(Option<String>),
}

impl RocksSecondaryIndex<Job, JobIndexKey> for JobRocksIndex {
    fn typed_key_by(&self, row: &Job) -> JobIndexKey {
        match self {
            JobRocksIndex::RowReference => {
                JobIndexKey::RowReference(row.row_reference.clone(), row.job_type.clone())
            }
            JobRocksIndex::ByShard => match &row.status {
                JobStatus::Scheduled(shard) => {
                    JobIndexKey::ScheduledByShard(Some(shard.to_string()))
                }
                _ => JobIndexKey::ScheduledByShard(None),
            },
        }
    }

    fn key_to_bytes(&self, key: &JobIndexKey) -> Vec<u8> {
        match key {
            JobIndexKey::RowReference(row_key, job_type) => {
                let mut buf = Cursor::new(Vec::new());
                buf.write_all(row_key.to_bytes().as_slice()).unwrap();
                buf.write_u32::<BigEndian>(get_job_type_index(job_type))
                    .unwrap();
                match job_type {
                    JobType::TableImportCSV(l) | JobType::NodeInMemoryChunksCompaction(l) => {
                        buf.write_u64::<BigEndian>(l.len() as u64).unwrap();
                        buf.write(l.as_bytes()).unwrap();
                    }
                    _ => {}
                }
                buf.into_inner()
            }
            JobIndexKey::ScheduledByShard(shard) => {
                let mut buf = Cursor::new(Vec::new());
                buf.write_u32::<BigEndian>(shard.as_ref().map(|s| s.len() as u32).unwrap_or(0))
                    .unwrap();
                if let Some(v) = shard {
                    buf.write_all(v.as_bytes()).unwrap();
                }
                buf.into_inner()
            }
        }
    }

    fn is_unique(&self) -> bool {
        match self {
            JobRocksIndex::RowReference => true,
            JobRocksIndex::ByShard => false,
        }
    }

    fn version(&self) -> u32 {
        match self {
            JobRocksIndex::RowReference => 1,
            JobRocksIndex::ByShard => 1,
        }
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[test]
    fn job_error_classes() {
        for (message, is_panic, class) in [
            ("Reason: offset overflow", true, "offset_overflow"),
            (
                "Source chunk 1 is not active when swapping of (1, 2) to (3) chunks",
                false,
                "source_chunk_not_active",
            ),
            (
                "Current chunk is not active: 5",
                false,
                "source_chunk_not_active",
            ),
            (
                "Current partition is not active: 5",
                false,
                "partition_not_active",
            ),
            (
                "Current partition is not active: Partition { min_value: Some(Row { values: [String(\"chunk\")] }) }",
                false,
                "partition_not_active",
            ),
            (JOB_TIMED_OUT_MESSAGE, false, "timeout"),
            ("S3 request: operation timed out", false, "other"),
            (
                "Stale stream timeout: deadline has elapsed",
                false,
                "stale_stream",
            ),
            (JOB_SHUTTING_DOWN_MESSAGE, false, "shutdown"),
            ("Reason: index out of bounds", true, "panic"),
            ("Panic in a message is not a panic", false, "other"),
            ("No such file", false, "other"),
        ] {
            assert_eq!(job_error_class(message, is_panic), class, "{}", message);
        }
    }

    fn job(job_type: JobType) -> Job {
        Job::new(
            RowKey::Table(TableId::Tables, 1),
            job_type,
            "node".to_string(),
        )
    }

    #[test]
    fn only_workers_take_shared_imports() {
        let workers = vec!["worker-1".to_string(), "worker-2".to_string()];
        assert!(takes_shared_imports(&workers, "worker-2"));
        assert!(!takes_shared_imports(&workers, "router"));
        assert!(takes_shared_imports(&[], "single-node"));
    }

    #[test]
    fn matches_pool_routing() {
        let file_import = job(JobType::TableImportCSV("file.csv".to_string()));
        let stream_import = job(JobType::TableImportCSV("stream:topic".to_string()));
        let compaction = job(JobType::PartitionCompaction);

        // Non-stream CSV import stays eligible for the regular pool and additionally
        // for the reserved CSV pool, but is never long-term.
        assert!(file_import.matches_pool(JobRunnerPool::Regular));
        assert!(file_import.matches_pool(JobRunnerPool::CsvImport));
        assert!(!file_import.matches_pool(JobRunnerPool::LongTerm));

        // Streaming CSV import is long-term only.
        assert!(!stream_import.matches_pool(JobRunnerPool::Regular));
        assert!(!stream_import.matches_pool(JobRunnerPool::CsvImport));
        assert!(stream_import.matches_pool(JobRunnerPool::LongTerm));

        // Everything else belongs to the regular pool only.
        assert!(compaction.matches_pool(JobRunnerPool::Regular));
        assert!(!compaction.matches_pool(JobRunnerPool::CsvImport));
        assert!(!compaction.matches_pool(JobRunnerPool::LongTerm));
    }

    /// Mirrors `JobType` as it might look in a newer binary: it carries extra
    /// variants this binary does not know about (one unit, one data-carrying).
    /// We serialize with this enum and deserialize with the real `JobType` to
    /// emulate a forward version skew across `latest`/`release` channels.
    #[derive(Serialize)]
    enum NewerJobType {
        #[allow(dead_code)]
        WalPartitioning,
        #[allow(dead_code)]
        NodeInMemoryChunksCompaction(String),
        BrandNewUnitVariant,
        BrandNewDataVariant(String),
    }

    fn flex_roundtrip<S: Serialize, D: for<'de> Deserialize<'de>>(value: &S) -> Result<D, String> {
        let mut ser = flexbuffers::FlexbufferSerializer::new();
        value.serialize(&mut ser).map_err(|e| e.to_string())?;
        let buffer = ser.take_buffer();
        let reader = flexbuffers::Reader::get_root(buffer.as_slice()).map_err(|e| e.to_string())?;
        D::deserialize(reader).map_err(|e| e.to_string())
    }

    #[test]
    fn unknown_unit_variant_decodes_to_unknown() {
        let decoded: JobType =
            flex_roundtrip(&NewerJobType::BrandNewUnitVariant).expect("unit variant must decode");
        assert_eq!(decoded, JobType::Unknown);
    }

    #[test]
    fn unknown_data_variant_decodes_to_unknown() {
        // A data-carrying unknown variant. flexbuffers must skip the payload and
        // land on `Unknown` rather than erroring; if this fails, `#[serde(other)]`
        // is insufficient for the job read path and Option B is required.
        let decoded: JobType =
            flex_roundtrip(&NewerJobType::BrandNewDataVariant("loc".to_string()))
                .expect("data variant must decode");
        assert_eq!(decoded, JobType::Unknown);
    }

    #[test]
    fn known_variants_still_roundtrip() {
        for jt in [
            JobType::WalPartitioning,
            JobType::TableImportCSV("s3://x".to_string()),
            JobType::NodeInMemoryChunksCompaction("node-1".to_string()),
        ] {
            let decoded: JobType = flex_roundtrip(&jt).expect("known variant must decode");
            assert_eq!(decoded, jt);
        }
    }

    #[test]
    fn unknown_variant_inside_job_struct_decodes() {
        // The real read path deserializes the whole `Job` struct, so verify the
        // fallback also works when the unknown enum is a nested field.
        #[derive(Serialize)]
        struct NewerJob {
            row_reference: RowKey,
            job_type: NewerJobType,
            last_heart_beat: DateTime<Utc>,
            status: JobStatus,
        }

        let newer = NewerJob {
            row_reference: RowKey::Table(TableId::Jobs, 1),
            job_type: NewerJobType::BrandNewDataVariant("payload".to_string()),
            last_heart_beat: Utc::now(),
            status: JobStatus::Scheduled("shard-1".to_string()),
        };
        let decoded: Job = flex_roundtrip(&newer).expect("job with unknown type must decode");
        assert_eq!(decoded.job_type(), &JobType::Unknown);
        assert!(matches!(decoded.status(), JobStatus::Scheduled(s) if s == "shard-1"));
    }
}
