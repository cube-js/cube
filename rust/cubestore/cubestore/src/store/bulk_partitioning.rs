//! Partitioning of a fresh CSV import done once, after every file of the table is loaded:
//! the root partition is split at boundaries sampled from all of its chunks, its chunks are
//! shuffled into the children, and each child is compacted once.

use crate::cluster::Cluster;
use crate::config::{ConfigObj, RepartitionStrategy};
use crate::metastore::job::{Job, JobStatus, JobType};
use crate::metastore::table::Table;
use crate::metastore::{Chunk, IdRow, Index, KeySample, MetaStore, Partition, RowKey, TableId};
use crate::table::data::cmp_min_rows;
use crate::table::{Row, TableValue};
use crate::CubeError;
use datafusion::arrow::array::ArrayRef;
use futures::future::join_all;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

const SHUFFLE_POLL_INTERVAL: Duration = Duration::from_secs(2);
// Each poll reads every partition and chunk of the table, and a compaction runs for minutes.
const COMPACTION_POLL_INTERVAL: Duration = Duration::from_secs(10);

/// Whether a table is a not-yet-ready import that is partitioned in bulk. The router decides
/// it once, when it creates the table, so every node agrees whatever its own settings.
pub fn is_bulk_import_table(table: &Table) -> bool {
    table.bulk_import() && !table.is_ready()
}

/// Whether a table about to be created should be partitioned in bulk. Bulk partitioning delays
/// readiness until the table is compacted, so it applies only when CREATE TABLE waits for
/// compaction anyway, and it shuffles with range jobs only.
pub fn should_bulk_import(table: &Table, config: &dyn ConfigObj) -> bool {
    if !bulk_import_enabled(config) || table.is_ready() || table.in_memory_ingest() {
        return false;
    }
    match table.locations() {
        Some(locations) => {
            !locations.is_empty() && locations.iter().all(|l| !Table::is_stream_location(l))
        }
        None => false,
    }
}

fn bulk_import_enabled(config: &dyn ConfigObj) -> bool {
    config.bulk_import_partitioning()
        && config.compaction_readiness_chunks_threshold().is_some()
        && config.repartition_strategy() == RepartitionStrategy::Range
}

/// The indexes of the tables whose bulk import runs on this router, from CREATE TABLE until
/// its finalization returns. Lets the scheduler tell a bulk import partition without reading
/// the metastore.
#[derive(Default)]
pub struct BulkImports {
    table_by_index: std::sync::Mutex<HashMap<u64, u64>>,
    // Per table, how many times its shuffle ranges were halved after a range job timed out.
    range_halvings: std::sync::Mutex<HashMap<u64, u32>>,
}

crate::di_service!(BulkImports, []);

impl BulkImports {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Tracks the table until the returned guard is dropped.
    pub fn track(self: &Arc<Self>, table_id: u64, index_ids: Vec<u64>) -> BulkImportGuard {
        let mut table_by_index = self.table_by_index.lock().unwrap();
        for index_id in index_ids.iter() {
            table_by_index.insert(*index_id, table_id);
        }
        BulkImportGuard {
            imports: self.clone(),
            table_id,
            index_ids,
        }
    }

    pub fn table_of_index(&self, index_id: u64) -> Option<u64> {
        self.table_by_index.lock().unwrap().get(&index_id).copied()
    }

    /// Makes the table's later shuffle ranges half as large, so a range that timed out is not
    /// retried at the same size until CREATE TABLE times out.
    pub fn halve_ranges(&self, table_id: u64) {
        let mut halvings = self.range_halvings.lock().unwrap();
        let count = halvings.entry(table_id).or_insert(0);
        *count = (*count + 1).min(MAX_RANGE_HALVINGS);
    }

    /// The factor to divide the table's shuffle range limits by.
    pub fn range_divisor(&self, table_id: u64) -> u64 {
        1 << self
            .range_halvings
            .lock()
            .unwrap()
            .get(&table_id)
            .copied()
            .unwrap_or(0)
    }
}

const MAX_RANGE_HALVINGS: u32 = 16;

pub struct BulkImportGuard {
    imports: Arc<BulkImports>,
    table_id: u64,
    index_ids: Vec<u64>,
}

impl Drop for BulkImportGuard {
    fn drop(&mut self) {
        let mut table_by_index = self.imports.table_by_index.lock().unwrap();
        for index_id in self.index_ids.iter() {
            table_by_index.remove(index_id);
        }
        self.imports
            .range_halvings
            .lock()
            .unwrap()
            .remove(&self.table_id);
    }
}

/// The id of the bulk import table whose root partition `p` is, if it is one.
pub fn bulk_import_root_table(imports: &BulkImports, p: &IdRow<Partition>) -> Option<u64> {
    if p.get_row().parent_partition_id().is_some() || p.get_row().multi_partition_id().is_some() {
        return None;
    }
    imports.table_of_index(p.get_row().get_index_id())
}

/// Whether the scheduler must leave compaction of `p` alone: while a bulk import runs, its
/// finalization schedules the compaction of every partition of the table itself, once the
/// shuffle has drained the roots.
pub fn bulk_import_holds_compaction(imports: &BulkImports, p: &IdRow<Partition>) -> bool {
    p.get_row().multi_partition_id().is_none()
        && imports.table_of_index(p.get_row().get_index_id()).is_some()
}

/// The range jobs already queued over `chunks`, by the id of their first chunk.
pub async fn range_jobs_by_start(
    meta_store: &dyn MetaStore,
    chunks: &[IdRow<Chunk>],
) -> Result<HashMap<u64, IdRow<Job>>, CubeError> {
    let refs = chunks
        .iter()
        .map(|c| {
            (
                RowKey::Table(TableId::Chunks, c.get_id()),
                JobType::RepartitionRange(0),
            )
        })
        .collect();
    let mut jobs = HashMap::new();
    for job in meta_store.get_jobs_by_refs(refs).await? {
        if let RowKey::Table(TableId::Chunks, start) = job.get_row().row_reference() {
            jobs.insert(*start, job);
        }
    }
    Ok(jobs)
}

/// Splits `chunks`, sorted by id, into the runs that lie between chunks a range job in `jobs`
/// already covers.
pub fn uncovered_chunk_runs(
    chunks: Vec<IdRow<Chunk>>,
    jobs: &HashMap<u64, IdRow<Job>>,
) -> Vec<Vec<IdRow<Chunk>>> {
    let mut runs = vec![Vec::new()];
    let mut covered_until = None;
    for chunk in chunks {
        let id = chunk.get_id();
        if let Some(job) = jobs.get(&id) {
            if let JobType::RepartitionRange(end) = job.get_row().job_type() {
                // A range nested in a longer one must not shrink the coverage.
                covered_until = covered_until.max(Some(*end));
            }
        }
        if covered_until.map_or(false, |end| id <= end) {
            if !runs.last().unwrap().is_empty() {
                runs.push(Vec::new());
            }
        } else {
            runs.last_mut().unwrap().push(chunk);
        }
    }
    runs.retain(|run| !run.is_empty());
    runs
}

/// Samples the sort key of `data`, which must be sorted, at about `samples` evenly spaced rows.
/// The last row is always sampled, so the last rank equals the row count.
pub fn sample_sorted_keys(data: &[ArrayRef], key_size: usize, samples: usize) -> Vec<KeySample> {
    let num_rows = data.first().map_or(0, |c| c.len());
    if num_rows == 0 || key_size == 0 {
        return Vec::new();
    }
    let step = num_rows.div_ceil(samples.max(1)).max(1);
    let key_columns = &data[0..key_size];
    let mut result = Vec::with_capacity(num_rows / step + 1);
    let mut row = step - 1;
    loop {
        let row_index = row.min(num_rows - 1);
        result.push(KeySample {
            rank: row_index as u64 + 1,
            key: Row::new(TableValue::from_columns(key_columns, row_index)),
        });
        if row_index == num_rows - 1 {
            break;
        }
        row += step;
    }
    result
}

/// Picks the boundaries that cut `samples` (the samples of every chunk, ranks cumulative per
/// chunk) into `ceil(total_rows / target_rows)` parts of about equal row counts. Keys are
/// compared on their first `split_key_size` columns; the boundaries ascend strictly.
pub fn pick_boundaries(
    chunk_samples: Vec<Vec<KeySample>>,
    total_rows: u64,
    target_rows: u64,
    split_key_size: usize,
) -> Vec<Row> {
    let parts = total_rows.div_ceil(target_rows.max(1));
    if parts <= 1 {
        return Vec::new();
    }
    let mut weighted = Vec::new();
    for samples in chunk_samples {
        let mut previous_rank = 0;
        for sample in samples {
            weighted.push((sample.rank - previous_rank, sample.key));
            previous_rank = sample.rank;
        }
    }
    weighted.sort_by(|(_, a), (_, b)| cmp_min_rows(split_key_size, Some(a), Some(b)));
    let total_weight: u64 = weighted.iter().map(|(w, _)| *w).sum();

    let rows_before_part = |part: u64| (total_weight as u128 * part as u128 / parts as u128) as u64;

    let mut boundaries: Vec<Row> = Vec::with_capacity(parts as usize - 1);
    let mut accumulated = 0u64;
    let mut next_part = 1u64;
    for (weight, key) in weighted {
        if next_part >= parts {
            break;
        }
        accumulated += weight;
        if accumulated < rows_before_part(next_part) {
            continue;
        }
        while next_part < parts && accumulated >= rows_before_part(next_part) {
            next_part += 1;
        }
        let is_new = boundaries.last().map_or(true, |last| {
            cmp_min_rows(split_key_size, Some(last), Some(&key)) == Ordering::Less
        });
        if is_new {
            boundaries.push(key);
        }
    }
    boundaries
}

// Samples of a chunk written without them: its min and max, half of the rows each.
fn fallback_samples(chunk: &Chunk) -> Vec<KeySample> {
    let rows = chunk.get_row_count();
    match (chunk.min(), chunk.max()) {
        (Some(min), Some(max)) => vec![
            KeySample {
                rank: rows / 2,
                key: min.clone(),
            },
            KeySample {
                rank: rows,
                key: max.clone(),
            },
        ],
        _ => Vec::new(),
    }
}

pub struct BulkPartitioner {
    meta_store: Arc<dyn MetaStore>,
    cluster: Arc<dyn Cluster>,
    config: Arc<dyn ConfigObj>,
}

impl BulkPartitioner {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        cluster: Arc<dyn Cluster>,
        config: Arc<dyn ConfigObj>,
    ) -> Self {
        Self {
            meta_store,
            cluster,
            config,
        }
    }

    /// Splits the root of every index, waits until the shuffle drains every inactive partition,
    /// then waits until every partition is compacted.
    pub async fn partition_table(&self, table: &IdRow<Table>) -> Result<(), CubeError> {
        let indexes = self.meta_store.get_table_indexes(table.get_id()).await?;
        join_all(indexes.iter().map(|index| self.split_index(table, index)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let index_ids = indexes
            .iter()
            .filter(|i| i.get_row().multi_index_id().is_none())
            .map(|i| i.get_id())
            .collect::<Vec<_>>();
        self.wait_shuffle_drained(&index_ids).await?;
        self.compact_children(table, &index_ids).await
    }

    async fn split_index(
        &self,
        table: &IdRow<Table>,
        index: &IdRow<Index>,
    ) -> Result<(), CubeError> {
        if index.get_row().multi_index_id().is_some() {
            return Ok(());
        }
        let partitions = self
            .meta_store
            .get_active_partitions_by_index_id(index.get_id())
            .await?;
        let root = match partitions.as_slice() {
            [root]
                if root.get_row().parent_partition_id().is_none()
                    && root.get_row().main_table_row_count() == 0 =>
            {
                root.clone()
            }
            _ => {
                log::warn!(
                    "Bulk partitioning skips index {} of table {}: expected a single root without a partition file, found {} active partitions",
                    index.get_id(),
                    table.get_id(),
                    partitions.len()
                );
                return Ok(());
            }
        };
        let chunks = self
            .meta_store
            .get_chunks_by_partition(root.get_id(), false)
            .await?
            .into_iter()
            .filter(|c| !c.get_row().in_memory())
            .collect::<Vec<_>>();
        let total_rows: u64 = chunks.iter().map(|c| c.get_row().get_row_count()).sum();
        if total_rows == 0 {
            return Ok(());
        }

        let target_rows = self.target_partition_rows(table, &chunks, total_rows);
        let split_key_size = index
            .get_row()
            .partition_split_key_size()
            .unwrap_or(index.get_row().sort_key_size()) as usize;
        let chunk_samples = chunks
            .iter()
            .map(|c| match c.get_row().key_samples() {
                Some(samples) if !samples.is_empty() => samples.clone(),
                _ => fallback_samples(c.get_row()),
            })
            .collect::<Vec<_>>();
        let boundaries = pick_boundaries(chunk_samples, total_rows, target_rows, split_key_size);
        log::info!(
            "Bulk partitioning index {} of table {}: {} rows in {} chunks into {} partitions",
            index.get_id(),
            table.get_id(),
            total_rows,
            chunks.len(),
            boundaries.len() + 1
        );
        if let Err(e) = self
            .meta_store
            .split_partition_by_keys(root.get_id(), boundaries)
            .await
        {
            // A compaction scheduled before the import was tracked may have changed the root
            // meanwhile; the partitions it left drain and compact like any other.
            let current = self.meta_store.get_partition(root.get_id()).await?;
            if current.get_row().is_active() && current.get_row().main_table_row_count() == 0 {
                return Err(e);
            }
            log::warn!(
                "Bulk partitioning skips index {} of table {}: the root changed before the split: {}",
                index.get_id(),
                table.get_id(),
                e
            );
        }
        Ok(())
    }

    // Sized below the split thresholds by the worst-case sampling error, so compaction of a
    // child does not split it again, as long as that error stays under half the target.
    fn target_partition_rows(
        &self,
        table: &IdRow<Table>,
        chunks: &[IdRow<Chunk>],
        total_rows: u64,
    ) -> u64 {
        let by_rows = table
            .get_row()
            .partition_split_threshold_or_default(self.config.partition_split_threshold());
        let total_bytes: u64 = chunks
            .iter()
            .map(|c| c.get_row().file_size().unwrap_or(0))
            .sum();
        let by_bytes = if total_bytes > 0 {
            (self.config.partition_size_split_threshold_bytes() as u128 * total_rows as u128
                / total_bytes as u128) as u64
        } else {
            u64::MAX
        };
        let target = by_rows.min(by_bytes).max(1);
        let samples = self.config.bulk_import_samples_per_chunk().max(1) as u64;
        let sampling_error: u64 = chunks
            .iter()
            .map(|c| c.get_row().get_row_count().div_ceil(samples))
            .sum();
        target.saturating_sub(sampling_error).max(target / 2).max(1)
    }

    // Queries read only active partitions, so the rows of any inactive one, not only of a root
    // split here, stay invisible until the shuffle moves them.
    async fn wait_shuffle_drained(&self, index_ids: &[u64]) -> Result<(), CubeError> {
        loop {
            let draining = self
                .meta_store
                .get_draining_partitions(index_ids.to_vec())
                .await?;
            if draining.is_empty() {
                return Ok(());
            }
            for partition_id in draining {
                let remaining = self
                    .meta_store
                    .get_chunks_by_partition_out_of_queue(partition_id, false)
                    .await?
                    .into_iter()
                    .filter(|c| !c.get_row().in_memory())
                    .collect::<Vec<_>>();
                for job in range_jobs_by_start(self.meta_store.as_ref(), &remaining)
                    .await?
                    .values()
                {
                    fail_on_permanent_error(job)?;
                }
            }
            tokio::time::sleep(SHUFFLE_POLL_INTERVAL).await;
        }
    }

    // Compacts every partition with more chunks than the readiness threshold, the same rule the
    // readiness check applies. A partition gets a job only while it has none in flight, so
    // polling adds no writes while a compaction runs.
    async fn compact_children(
        &self,
        table: &IdRow<Table>,
        index_ids: &[u64],
    ) -> Result<(), CubeError> {
        let index_ids = index_ids.to_vec();
        let threshold = self
            .config
            .compaction_readiness_chunks_threshold()
            .unwrap_or(0);
        // A small import compacts in seconds, so polling starts often and backs off.
        let mut poll_interval = Duration::from_secs(1);
        loop {
            // Lists every partition of the indexes, inactive ones included, in one snapshot, so
            // a swap between two reads can't make the table look done.
            let partitions = self
                .meta_store
                .get_active_partitions_and_chunks_by_index_id_for_select(index_ids.clone())
                .await?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            let persisted = |chunks: &[IdRow<Chunk>]| {
                chunks.iter().filter(|c| !c.get_row().in_memory()).count() as u64
            };
            let pending = partitions
                .iter()
                .filter(|(p, chunks)| p.get_row().is_active() && persisted(chunks) > threshold)
                .map(|(p, _)| p.clone())
                .collect::<Vec<_>>();
            if pending.is_empty() {
                // A compaction that splits a partition deactivates it while its chunks still move.
                let draining = partitions
                    .iter()
                    .any(|(p, chunks)| !p.get_row().is_active() && persisted(chunks) > 0);
                if !draining {
                    return Ok(());
                }
                tokio::time::sleep(SHUFFLE_POLL_INTERVAL).await;
                continue;
            }
            let in_flight = self
                .meta_store
                .get_jobs_by_refs(
                    pending
                        .iter()
                        .map(|p| {
                            (
                                RowKey::Table(TableId::Partitions, p.get_id()),
                                JobType::PartitionCompaction,
                            )
                        })
                        .collect(),
                )
                .await?;
            let mut busy = HashSet::new();
            for job in in_flight {
                fail_on_permanent_error(&job)?;
                if let RowKey::Table(TableId::Partitions, id) = job.get_row().row_reference() {
                    busy.insert(*id);
                }
            }
            for partition in pending.iter() {
                if !busy.contains(&partition.get_id()) {
                    self.schedule_compaction(table, partition).await?;
                }
            }
            tokio::time::sleep(poll_interval).await;
            poll_interval = (poll_interval * 2).min(COMPACTION_POLL_INTERVAL);
        }
    }

    async fn schedule_compaction(
        &self,
        table: &IdRow<Table>,
        partition: &IdRow<Partition>,
    ) -> Result<(), CubeError> {
        let node = self.cluster.node_name_by_partition(partition);
        let job = self
            .meta_store
            .add_job(
                Job::new(
                    RowKey::Table(TableId::Partitions, partition.get_id()),
                    JobType::PartitionCompaction,
                    node.clone(),
                )
                .with_order_key(Some(table.get_id())),
            )
            .await?;
        // The job is queued already; a missed wake-up only delays it until the runner polls.
        if job.is_some() {
            if let Err(e) = self.cluster.notify_job_runner(node.clone()).await {
                log::warn!(
                    "Can't notify job runner {} of a bulk compaction: {}",
                    node,
                    e
                );
            }
        }
        Ok(())
    }
}

// Other failures are retried: the orphaned-job sweep deletes a failed job, and the deletion
// re-slices the root or lets the compaction be queued again.
fn fail_on_permanent_error(job: &IdRow<Job>) -> Result<(), CubeError> {
    match job.get_row().status() {
        JobStatus::Error(e)
            if e.contains("Exceeded available storage space") || e.contains("CorruptData") =>
        {
            Err(CubeError::user(format!(
                "Bulk partitioning job {} failed: {}",
                job.get_row().job_type().name(),
                e
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    fn key(v: i64) -> Row {
        Row::new(vec![TableValue::Int(v)])
    }

    #[test]
    fn only_fresh_file_imports_without_a_unique_key_are_bulk() {
        use crate::config::Config;
        use crate::metastore::{Column, ColumnType};
        let table = |locations: Option<Vec<&str>>, is_ready: bool, seq: Option<u64>| {
            Table::new(
                "t".to_string(),
                1,
                vec![Column::new("n".to_string(), ColumnType::Int, 0)],
                locations.map(|l| l.into_iter().map(|l| l.to_string()).collect()),
                None,
                is_ready,
                None,
                None,
                None,
                None,
                None,
                None,
                vec![],
                seq,
                None,
                None,
            )
        };
        let config = |update: fn(&mut crate::config::ConfigObjImpl)| {
            Config::test("only_fresh_file_imports_are_bulk")
                .update_config(|mut c| {
                    c.bulk_import_partitioning = true;
                    c.compaction_readiness_chunks_threshold = Some(1);
                    c.repartition_strategy = RepartitionStrategy::Range;
                    update(&mut c);
                    c
                })
                .config_obj()
        };
        let enabled = config(|_| {});
        assert!(should_bulk_import(
            &table(Some(vec!["a.csv"]), false, None),
            enabled.as_ref()
        ));

        for excluded in [
            table(Some(vec!["a.csv"]), false, Some(1)),
            table(Some(vec!["stream:topic"]), false, None),
            table(Some(vec!["a.csv", "stream:topic"]), false, None),
            table(Some(vec![]), false, None),
            table(None, false, None),
            table(Some(vec!["a.csv"]), true, None),
        ] {
            assert!(
                !should_bulk_import(&excluded, enabled.as_ref()),
                "{:?}",
                excluded
            );
        }
        let eligible = table(Some(vec!["a.csv"]), false, None);
        for disabled in [
            config(|c| c.bulk_import_partitioning = false),
            config(|c| c.compaction_readiness_chunks_threshold = None),
            config(|c| c.repartition_strategy = RepartitionStrategy::PerPartition),
        ] {
            assert!(!should_bulk_import(&eligible, disabled.as_ref()));
        }
        assert!(!is_bulk_import_table(&eligible));
        assert!(is_bulk_import_table(
            &eligible.clone().with_bulk_import(true)
        ));
    }

    #[test]
    fn range_halvings_last_until_the_import_ends() {
        let imports = BulkImports::new();
        let guard = imports.track(7, vec![1]);
        assert_eq!(imports.range_divisor(7), 1);
        imports.halve_ranges(7);
        imports.halve_ranges(7);
        assert_eq!(imports.range_divisor(7), 4);
        assert_eq!(imports.range_divisor(8), 1);
        drop(guard);
        assert_eq!(imports.range_divisor(7), 1);
    }

    #[test]
    fn only_storage_and_corrupt_data_errors_fail_the_import() {
        let job_with = |status: JobStatus| {
            let job = Job::new(
                RowKey::Table(TableId::Chunks, 1),
                JobType::RepartitionRange(2),
                "node".to_string(),
            );
            IdRow::new(1, job.update_status(status))
        };
        for permanent in [
            "Exceeded available storage space: 10 GB",
            "CorruptData: Parquet error: invalid footer",
        ] {
            assert!(
                fail_on_permanent_error(&job_with(JobStatus::Error(permanent.to_string())))
                    .is_err()
            );
        }
        for retried in [
            JobStatus::Error("connection closed before message completed".to_string()),
            JobStatus::Timeout,
            JobStatus::Orphaned,
            JobStatus::Scheduled("node".to_string()),
            JobStatus::Completed,
        ] {
            assert!(fail_on_permanent_error(&job_with(retried)).is_ok());
        }
    }

    fn samples_of(sorted: &[i64], samples: usize) -> Vec<KeySample> {
        let column: ArrayRef = Arc::new(Int64Array::from(sorted.to_vec()));
        sample_sorted_keys(&[column], 1, samples)
    }

    fn value(row: &Row) -> i64 {
        match &row.values()[0] {
            TableValue::Int(v) => *v,
            v => panic!("unexpected {:?}", v),
        }
    }

    // Row counts of the parts the boundaries cut `all` into.
    fn part_sizes(all: &[i64], boundaries: &[Row]) -> Vec<u64> {
        let cuts = boundaries.iter().map(value).collect::<Vec<_>>();
        let mut sizes = vec![0u64; cuts.len() + 1];
        for v in all {
            sizes[cuts.iter().filter(|c| **c <= *v).count()] += 1;
        }
        sizes
    }

    #[test]
    fn samples_every_step_and_the_last_row() {
        let samples = samples_of(&(0..10).collect::<Vec<_>>(), 3);
        let ranks = samples.iter().map(|s| s.rank).collect::<Vec<_>>();
        assert_eq!(ranks, vec![4, 8, 10]);
        assert_eq!(
            samples.iter().map(|s| value(&s.key)).collect::<Vec<_>>(),
            vec![3, 7, 9]
        );
        assert!(samples_of(&[], 3).is_empty());
        assert_eq!(samples_of(&[5], 3)[0].rank, 1);
    }

    fn check_balanced(chunks: Vec<Vec<i64>>, target: u64, samples: usize) {
        let all = chunks.iter().flatten().copied().collect::<Vec<_>>();
        let total = all.len() as u64;
        let max_error: u64 = chunks
            .iter()
            .map(|c| (c.len() as u64).div_ceil(samples as u64))
            .sum();
        let chunk_samples = chunks
            .into_iter()
            .map(|mut c| {
                c.sort();
                samples_of(&c, samples)
            })
            .collect::<Vec<_>>();
        let boundaries = pick_boundaries(chunk_samples, total, target, 1);
        let parts = total.div_ceil(target);
        assert_eq!(boundaries.len() as u64, parts - 1);
        let ideal = total / parts;
        for size in part_sizes(&all, &boundaries) {
            assert!(
                size.abs_diff(ideal) <= max_error + 1,
                "part of {} rows, ideal {}, allowed error {}",
                size,
                ideal,
                max_error
            );
        }
    }

    #[test]
    fn balances_chunks_spanning_the_whole_range() {
        let chunks = (0..20)
            .map(|c| (0..1000).map(|i| i * 20 + c).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        check_balanced(chunks, 2500, 64);
    }

    #[test]
    fn balances_chunks_sorted_across_files() {
        let chunks = (0..20)
            .map(|c| (0..1000).map(|i| c * 1000 + i).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        check_balanced(chunks, 2500, 64);
    }

    #[test]
    fn balances_skewed_chunks() {
        let mut chunks = vec![(0..15000).map(|i| i % 3000).collect::<Vec<_>>()];
        chunks.extend((0..5).map(|c| (0..100).map(|i| 3000 + c * 100 + i).collect::<Vec<_>>()));
        check_balanced(chunks, 4000, 128);
    }

    #[test]
    fn a_heavy_key_yields_strictly_ascending_boundaries() {
        let mut chunk = vec![7; 9000];
        chunk.extend(0..1000);
        chunk.sort();
        let boundaries = pick_boundaries(vec![samples_of(&chunk, 64)], 10000, 1000, 1);
        let values = boundaries.iter().map(value).collect::<Vec<_>>();
        assert!(values.windows(2).all(|w| w[0] < w[1]), "{:?}", values);
        assert!(values.len() < 9);
    }

    #[test]
    fn no_boundaries_when_the_data_fits_one_partition() {
        let samples = samples_of(&(0..100).collect::<Vec<_>>(), 8);
        assert!(pick_boundaries(vec![samples.clone()], 100, 100, 1).is_empty());
        assert!(pick_boundaries(vec![samples], 100, 1000, 1).is_empty());
    }

    #[test]
    fn bulk_imports_track_roots_until_the_guard_drops() {
        let imports = BulkImports::new();
        let root = IdRow::new(1, Partition::new(10, None, None, None));
        let other = IdRow::new(2, Partition::new(30, None, None, None));
        assert_eq!(bulk_import_root_table(&imports, &root), None);

        let guard = imports.track(7, vec![10, 20]);
        assert_eq!(bulk_import_root_table(&imports, &root), Some(7));
        assert_eq!(bulk_import_root_table(&imports, &other), None);
        let child = IdRow::new(
            3,
            Partition::new(10, None, None, None).update_parent_partition_id(Some(1)),
        );
        assert_eq!(bulk_import_root_table(&imports, &child), None);

        drop(guard);
        assert_eq!(bulk_import_root_table(&imports, &root), None);
    }

    #[test]
    fn uncovered_runs_skip_chunks_of_queued_ranges() {
        let chunks = (1..=8)
            .map(|id| IdRow::new(id, Chunk::new(1, 10, None, None, false)))
            .collect::<Vec<_>>();
        let range_job = |start, end| {
            (
                start,
                IdRow::new(
                    start,
                    Job::new(
                        RowKey::Table(TableId::Chunks, start),
                        JobType::RepartitionRange(end),
                        "node".to_string(),
                    ),
                ),
            )
        };
        let runs_of = |jobs: HashMap<u64, IdRow<Job>>| {
            uncovered_chunk_runs(chunks.clone(), &jobs)
                .into_iter()
                .map(|run| run.iter().map(|c| c.get_id()).collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };

        let jobs = HashMap::from([range_job(3, 4), range_job(7, 8)]);
        assert_eq!(runs_of(jobs), vec![vec![1, 2], vec![5, 6]]);

        // Overlapping slicings can leave a range nested in a longer one.
        let nested = HashMap::from([range_job(2, 6), range_job(3, 4)]);
        assert_eq!(runs_of(nested), vec![vec![1], vec![7, 8]]);
    }

    #[test]
    fn fallback_samples_use_chunk_bounds() {
        let chunk = Chunk::new(1, 10, Some(key(1)), Some(key(9)), false);
        let samples = fallback_samples(&chunk);
        assert_eq!(
            samples.iter().map(|s| s.rank).collect::<Vec<_>>(),
            vec![5, 10]
        );
        assert_eq!(value(&samples[1].key), 9);
    }
}
