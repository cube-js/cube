//! Partitioning of a fresh CSV import done once, after every file of the table is loaded:
//! the root partition is split at boundaries sampled from all of its chunks, its chunks are
//! shuffled into the children, and each child is compacted once.

use crate::cluster::Cluster;
use crate::config::ConfigObj;
use crate::metastore::job::{Job, JobStatus, JobType};
use crate::metastore::table::Table;
use crate::metastore::{Chunk, IdRow, Index, KeySample, MetaStore, Partition, RowKey, TableId};
use crate::table::data::cmp_min_rows;
use crate::table::{Row, TableValue};
use crate::CubeError;
use datafusion::arrow::array::ArrayRef;
use futures::future::join_all;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Whether a table is a not-yet-ready batch CSV import that is partitioned in bulk.
pub fn is_bulk_import_table(table: &Table, config: &dyn ConfigObj) -> bool {
    if !config.bulk_import_partitioning() || table.is_ready() || table.in_memory_ingest() {
        return false;
    }
    match table.locations() {
        Some(locations) => {
            !locations.is_empty() && locations.iter().all(|l| !Table::is_stream_location(l))
        }
        None => false,
    }
}

/// The id of the bulk import table whose root partition `p` is, if it is one.
pub async fn bulk_import_root_table(
    meta_store: &dyn MetaStore,
    config: &dyn ConfigObj,
    p: &IdRow<Partition>,
) -> Result<Option<u64>, CubeError> {
    if !config.bulk_import_partitioning()
        || p.get_row().parent_partition_id().is_some()
        || p.get_row().multi_partition_id().is_some()
    {
        return Ok(None);
    }
    let index = meta_store.get_index(p.get_row().get_index_id()).await?;
    let table = meta_store
        .get_table_by_id(index.get_row().table_id())
        .await?;
    Ok(is_bulk_import_table(table.get_row(), config).then(|| table.get_id()))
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

    /// Splits the root of every index, waits until the shuffle drains the roots, then
    /// compacts the children. With `wait_compaction` it also waits until every child is
    /// fully compacted.
    pub async fn partition_table(
        &self,
        table: &IdRow<Table>,
        wait_compaction: bool,
    ) -> Result<(), CubeError> {
        let indexes = self.meta_store.get_table_indexes(table.get_id()).await?;
        let roots = join_all(indexes.iter().map(|index| self.split_index(table, index)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        self.wait_shuffle_drained(&roots).await?;
        self.compact_children(table, &indexes, wait_compaction)
            .await
    }

    // Returns the id of the root that was split, if any.
    async fn split_index(
        &self,
        table: &IdRow<Table>,
        index: &IdRow<Index>,
    ) -> Result<Option<u64>, CubeError> {
        if index.get_row().multi_index_id().is_some() {
            return Ok(None);
        }
        let partitions = self
            .meta_store
            .get_active_partitions_by_index_id(index.get_id())
            .await?;
        let root = match partitions.as_slice() {
            [root] if root.get_row().parent_partition_id().is_none() => root.clone(),
            _ => {
                log::warn!(
                    "Bulk partitioning skips index {} of table {}: expected a single root, found {} active partitions",
                    index.get_id(),
                    table.get_id(),
                    partitions.len()
                );
                return Ok(None);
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
            return Ok(None);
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
        self.meta_store
            .split_partition_by_keys(root.get_id(), boundaries)
            .await?;
        Ok(Some(root.get_id()))
    }

    // Sized below the split thresholds by the worst-case sampling error, so compaction of a
    // child never splits it again.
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

    async fn wait_shuffle_drained(&self, roots: &[u64]) -> Result<(), CubeError> {
        for root in roots {
            loop {
                let mut remaining = self
                    .meta_store
                    .get_chunks_by_partition(*root, false)
                    .await?
                    .into_iter()
                    .filter(|c| !c.get_row().in_memory())
                    .collect::<Vec<_>>();
                if remaining.is_empty() {
                    break;
                }
                remaining.sort_by_key(|c| c.get_id());
                // A range job is keyed by its first chunk and covers ids up to its end.
                let mut covered_until = None;
                for chunk in remaining.iter() {
                    if covered_until.map_or(false, |end| chunk.get_id() <= end) {
                        continue;
                    }
                    let job = self
                        .meta_store
                        .get_job_by_ref(
                            RowKey::Table(TableId::Chunks, chunk.get_id()),
                            JobType::RepartitionRange(0),
                        )
                        .await?;
                    if let Some(job) = job {
                        fail_on_permanent_error(&job)?;
                        if let JobType::RepartitionRange(end) = job.get_row().job_type() {
                            covered_until = Some(*end);
                        }
                    }
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
        Ok(())
    }

    // A compaction whose gate check ran while the root still drained is a no-op, and a job we
    // add deduplicates into it. So a child is queued only by a job of ours added once no other
    // is in flight, and without `wait_compaction` we return when every pending child has one.
    async fn compact_children(
        &self,
        table: &IdRow<Table>,
        indexes: &[IdRow<Index>],
        wait_compaction: bool,
    ) -> Result<(), CubeError> {
        let index_ids = indexes
            .iter()
            .filter(|i| i.get_row().multi_index_id().is_none())
            .map(|i| i.get_id())
            .collect::<Vec<_>>();
        let mut queued = HashSet::new();
        loop {
            let pending = self
                .meta_store
                .get_active_partitions_and_chunks_by_index_id_for_select(index_ids.clone())
                .await?
                .into_iter()
                .flatten()
                .filter(|(_, chunks)| chunks.iter().any(|c| !c.get_row().in_memory()))
                .map(|(p, _)| p)
                .collect::<Vec<_>>();
            let mut all_queued = true;
            for partition in pending.iter() {
                if !wait_compaction && queued.contains(&partition.get_id()) {
                    continue;
                }
                let in_flight = self
                    .meta_store
                    .get_job_by_ref(
                        RowKey::Table(TableId::Partitions, partition.get_id()),
                        JobType::PartitionCompaction,
                    )
                    .await?;
                match in_flight {
                    Some(job) => {
                        fail_on_permanent_error(&job)?;
                        all_queued = false;
                    }
                    None => {
                        if self.schedule_compaction(table, partition).await? {
                            queued.insert(partition.get_id());
                        } else {
                            all_queued = false;
                        }
                    }
                }
            }
            if pending.is_empty() || (!wait_compaction && all_queued) {
                return Ok(());
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    // Returns whether a new job was added.
    async fn schedule_compaction(
        &self,
        table: &IdRow<Table>,
        partition: &IdRow<Partition>,
    ) -> Result<bool, CubeError> {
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
        if job.is_none() {
            return Ok(false);
        }
        self.cluster.notify_job_runner(node).await?;
        Ok(true)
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
