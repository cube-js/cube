//! Aggregates each split of a table apart from the others. Files never change, so after new ones
//! are added or some of their rows are deleted, only the splits that are new have to be read.

use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::read_ahead::for_each_file;
use crate::iceberg::splits::IcebergSplits;
use crate::iceberg::stages::key::split_key;
use crate::iceberg::stages::spool::{read_chunk, Place, Spool, StageFile};
use crate::iceberg::stages::store::{missing_file, KeptFile, StageStore};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::Statistics;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, InputOrderMode, Partitioning};
use datafusion_distributed::DistributedLeafExec;
use futures::StreamExt;
use iceberg::scan::{FileScanTask, FileScanTaskStream};
use iceberg_datafusion::read::{FileScanTaskProvider, FileScanTaskProviderContext};
use serde_derive::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Formatter;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::OnceCell;

/// Larger results save little: the rest of the query still has to merge them.
const MAX_PART_SIZE: u64 = 1 << 20;
/// Results of all splits of a task. Aggregating splits together makes fewer rows of more groups.
const MAX_TASK_SIZE: u64 = 64 << 20;
/// The metastore keeps a key for each.
const MAX_PARTS: usize = 4096;

/// How a task aggregates each split apart from the others.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskParts {
    /// Identifies the steps without the splits.
    pub steps: String,
    /// Files with results that the task can use.
    pub kept: Vec<KeptParts>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeptParts {
    pub file: KeptFile,
    /// Keys of the splits whose results the task takes from the file.
    pub splits: Vec<String>,
}

/// Whether a stage is an aggregation whose result for a split depends on nothing but the split.
pub fn is_divisible(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
        return false;
    };
    *aggregate.mode() == AggregateMode::Partial
        && *aggregate.input_order_mode() == InputOrderMode::Linear
        && aggregate.limit_options().is_none()
        // Skips rows of a split because of what is in others.
        && aggregate.dynamic_filter_expr().is_none()
        && reads_apart(aggregate.input())
}

/// Whether the steps down to the scan don't mix the rows of splits.
fn reads_apart(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
        return reads_apart(leaf.original());
    }
    if let Some((source, _)) = iceberg_scan(plan.as_ref()) {
        return source.limit().is_none();
    }
    let is_allowed =
        plan.is::<FilterExec>() || plan.is::<ProjectionExec>() || plan.is::<CooperativeExec>();
    match plan.children().as_slice() {
        [input] => is_allowed && plan.fetch().is_none() && reads_apart(input),
        _ => false,
    }
}

/// The splits of a scan with a partition for each. More partitions, one for each partition of the
/// scan, read the splits that are left to aggregate together.
#[derive(Debug)]
pub struct DividedSplits {
    splits: IcebergSplits,
    /// Which splits those are, by their place in the partition of the scan.
    together: Mutex<Vec<Vec<usize>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Values are only replaced or added, which a panic doesn't leave half done.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl DividedSplits {
    pub fn undivided(&self) -> &IcebergSplits {
        &self.splits
    }

    /// The partition that reads only this split.
    fn partition_of(&self, partition: usize, split: usize) -> usize {
        let before = self.splits.groups().iter().take(partition);
        before.map(Vec::len).sum::<usize>() + split
    }

    /// The partition that reads these splits.
    fn read_together(&self, partition: usize, splits: Vec<usize>) -> usize {
        lock(&self.together)[partition] = splits;
        self.splits.len() + partition
    }
}

impl FileScanTaskProvider for DividedSplits {
    fn partitioning(&self) -> Partitioning {
        Partitioning::UnknownPartitioning(self.splits.len() + self.splits.groups().len())
    }

    fn open(
        self: Arc<Self>,
        partition: usize,
        _context: FileScanTaskProviderContext,
    ) -> Result<FileScanTaskStream> {
        let groups = self.splits.groups();
        let splits: Vec<FileScanTask> = match partition.checked_sub(self.splits.len()) {
            None => groups
                .iter()
                .flatten()
                .nth(partition)
                .cloned()
                .into_iter()
                .collect(),
            Some(partition) => {
                let together = lock(&self.together);
                let splits = together[partition].iter();
                splits.map(|i| groups[partition][*i].clone()).collect()
            }
        };
        Ok(futures::stream::iter(splits.into_iter().map(Ok)).boxed())
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
        schema: &Schema,
    ) -> Result<Statistics> {
        match partition {
            None => self.splits.partition_statistics(None, schema),
            Some(_) => Ok(Statistics::new_unknown(schema)),
        }
    }

    fn fmt_as(&self, f: &mut Formatter) -> std::fmt::Result {
        self.splits.fmt_as(f)
    }
}

/// Makes the scan of an aggregation read each split in its own partition.
pub fn divide(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Option<Arc<DividedSplits>>)> {
    let mut divided = None;
    let plan = plan.transform_up(|plan| {
        let Some((source, splits)) = iceberg_scan(plan.as_ref()) else {
            return Ok(Transformed::no(plan));
        };
        let splits = Arc::new(DividedSplits {
            splits: splits.clone(),
            together: Mutex::new(vec![Vec::new(); splits.groups().len()]),
        });
        let source = source.with_splits(splits.clone());
        divided = Some(splits);
        Ok(Transformed::yes(
            DataSourceExec::from_data_source(source) as _
        ))
    });
    Ok((plan.data()?, divided))
}

/// A run of a task that aggregates each split apart from the others.
pub struct PartsRun {
    pub input: Arc<dyn ExecutionPlan>,
    pub splits: Arc<DividedSplits>,
    pub context: Arc<TaskContext>,
    pub store: Arc<StageStore>,
    pub reused: Count,
    pub read: Count,
    files: Vec<PartsFile>,
    /// Which of the files has the result of a split.
    kept: HashMap<String, usize>,
    /// False once the results are too large to keep them apart.
    is_divided: AtomicBool,
    /// Bytes of the results that are apart.
    size: AtomicU64,
    done: Mutex<HashMap<String, Vec<Place>>>,
}

struct PartsFile {
    kept: KeptFile,
    opened: OnceCell<(PathBuf, StageFile)>,
}

impl PartsRun {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        splits: Arc<DividedSplits>,
        parts: TaskParts,
        context: Arc<TaskContext>,
        store: Arc<StageStore>,
        reused: Count,
        read: Count,
    ) -> Self {
        let mut files = Vec::new();
        let mut kept = HashMap::new();
        for parts in parts.kept {
            kept.extend(parts.splits.into_iter().map(|split| (split, files.len())));
            files.push(PartsFile {
                kept: parts.file,
                opened: OnceCell::new(),
            });
        }
        Self {
            is_divided: AtomicBool::new(splits.splits.len() <= MAX_PARTS),
            input,
            splits,
            context,
            store,
            reused,
            read,
            files,
            kept,
            size: AtomicU64::new(0),
            done: Default::default(),
        }
    }

    /// Where the results of the splits are, if all of them are apart.
    pub fn take_places(&self) -> HashMap<String, Vec<Place>> {
        let places = std::mem::take(&mut *lock(&self.done));
        if self.is_divided.load(Ordering::Acquire) {
            places
        } else {
            HashMap::new()
        }
    }

    /// Writes the results of a partition of the task.
    pub async fn write(&self, partition: usize, spool: &Spool) -> Result<()> {
        let Some(splits) = self.splits.splits.groups().get(partition) else {
            return Ok(());
        };
        let mut new = Vec::new();
        for (index, split) in splits.iter().enumerate() {
            let key = split_key(split)?;
            match self.kept.get(&key) {
                Some(file) => {
                    self.copy(partition, &self.files[*file], key, spool).await?;
                    self.reused.add(1);
                }
                None => new.push((index, key)),
            }
        }
        self.read.add(new.len());
        let mut new = new.into_iter();
        let apart = std::iter::from_fn(|| {
            let is_divided = self.is_divided.load(Ordering::Acquire);
            let (index, key) = is_divided.then(|| new.next())??;
            Some(((index, key), splits[index].length()))
        });
        for_each_file(apart, |(index, key)| {
            self.aggregate(partition, index, key, spool)
        })
        .await?;
        let rest = new.map(|(index, _)| index).collect::<Vec<_>>();
        if !rest.is_empty() {
            let rest = self.splits.read_together(partition, rest);
            let mut batches = self.input.execute(rest, self.context.clone())?;
            while let Some(batch) = batches.next().await.transpose()? {
                if batch.num_rows() > 0 {
                    spool.write(partition, batch).await?;
                }
            }
        }
        Ok(())
    }

    /// Writes a batch of the result of a split, whose other batches are in `places`.
    async fn write_part(
        &self,
        partition: usize,
        batch: RecordBatch,
        places: &mut Vec<Place>,
        spool: &Spool,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let place = spool.write(partition, batch).await?;
        places.extend(place);
        let bytes = place.map_or(0, |(_, length)| length);
        let all = self.size.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let part = places.iter().map(|(_, length)| length).sum::<u64>();
        // Without a place there will be no file to keep.
        if place.is_none() || part > MAX_PART_SIZE || all > MAX_TASK_SIZE {
            self.is_divided.store(false, Ordering::Release);
        }
        Ok(())
    }

    async fn aggregate(
        &self,
        partition: usize,
        index: usize,
        key: String,
        spool: &Spool,
    ) -> Result<()> {
        let split = self.splits.partition_of(partition, index);
        let mut batches = self.input.execute(split, self.context.clone())?;
        let mut places = Vec::new();
        while let Some(batch) = batches.next().await.transpose()? {
            self.write_part(partition, batch, &mut places, spool)
                .await?;
        }
        lock(&self.done).insert(key, places);
        Ok(())
    }

    /// Takes the result of a split from a file.
    async fn copy(
        &self,
        partition: usize,
        file: &PartsFile,
        key: String,
        spool: &Spool,
    ) -> Result<()> {
        let open = async || self.store.open(&file.kept).await;
        let (path, stage) = file.opened.get_or_try_init(open).await?;
        let batches = stage.part(&key).map(|places| {
            let mut file = File::open(path)?;
            let batches = places.iter().map(|place| read_chunk(&mut file, *place));
            batches.collect::<Result<Vec<_>>>()
        });
        let batches = match batches {
            Some(Ok(batches)) => batches,
            Some(Err(e)) => return Err(self.store.forget(&file.kept, e.to_string()).await),
            None => return Err(missing_file(format!("no split {}", key))),
        };
        let mut places = Vec::new();
        for batch in batches {
            // Neither reading nor writing the results waits for anything.
            tokio::task::coop::consume_budget().await;
            self.write_part(partition, batch, &mut places, spool)
                .await?;
        }
        lock(&self.done).insert(key, places);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, CubeServices};
    use crate::iceberg::splits::tests::file;
    use crate::iceberg::stages::spool::SpoolSpace;
    use crate::remotefs::RemoteFs;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::physical_plan::SendableRecordBatchStream;
    use std::time::Duration;
    use tokio::sync::Barrier;

    /// Has its row once all of the splits that wait for each other are being read.
    #[derive(Debug)]
    struct Waiting {
        row: RecordBatch,
        schema: SchemaRef,
        all: Arc<Barrier>,
    }

    impl PartitionStream for Waiting {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _context: Arc<TaskContext>) -> SendableRecordBatchStream {
            let (row, all) = (self.row.clone(), self.all.clone());
            let row = futures::stream::once(async move {
                all.wait().await;
                Ok(row)
            });
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), row))
        }
    }

    #[tokio::test]
    async fn small_splits_are_aggregated_together() {
        let test = async |services: CubeServices| {
            const SPLITS: usize = 8;
            let splits = (0..SPLITS).map(|i| file(&format!("{}.parquet", i), 1000, None));
            let splits = Arc::new(DividedSplits {
                splits: IcebergSplits::from_groups(vec![splits.collect()]),
                together: Mutex::new(vec![vec![]]),
            });
            let all = Arc::new(Barrier::new(SPLITS));
            let partitions = (0..SPLITS as i64).map(|i| {
                let column = Arc::new(Int64Array::from(vec![i])) as ArrayRef;
                let row = RecordBatch::try_from_iter([("n", column)]).unwrap();
                let (schema, all) = (row.schema(), all.clone());
                Arc::new(Waiting { row, schema, all }) as Arc<dyn PartitionStream>
            });
            let partitions = partitions.collect::<Vec<_>>();
            let schema = partitions[0].schema().clone();
            let input = StreamingTableExec::try_new(schema, partitions, None, [], false, None);

            let space = SpoolSpace::new(u64::MAX);
            let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
            let (day, meta_store) = (Duration::from_secs(86400), services.meta_store.clone());
            let store = StageStore::new(meta_store, remote_fs, 1 << 20, day, day, space.clone());
            let context = Arc::new(TaskContext::default());
            let parts = TaskParts {
                steps: String::new(),
                kept: vec![],
            };
            let run = PartsRun::new(
                Arc::new(input.unwrap()),
                splits,
                parts,
                context.clone(),
                store,
                Count::new(),
                Count::new(),
            );
            let spool = Spool::new(1, &context, &space, false).unwrap();
            let written = tokio::time::timeout(Duration::from_secs(10), run.write(0, &spool));
            written.await.expect("reads one after the other").unwrap();
            let places = run.take_places();
            assert_eq!(places.len(), SPLITS);
            assert!(places.values().all(|places| places.len() == 1));
            Ok(())
        };
        Config::test("iceberg_small_splits").start_test(test).await;
    }
}
