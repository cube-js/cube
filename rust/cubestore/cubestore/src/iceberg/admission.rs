//! Queues queries until the memory they are likely to need is free. Queries that run together share
//! one memory limit, so too many of them would all go to disk or fail.

use crate::iceberg::distributed::{iceberg_scan, NeededPlaces, Places, Turn};
use crate::iceberg::stages::{split_key, KeptFile, MaterializeExec, StageTask};
use crate::CubeError;
use datafusion::arrow::datatypes::Schema;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, InputOrderMode};
use datafusion_distributed::{DistributedLeafExec, NetworkBoundaryExt};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use url::Url;

/// Shares that the memory limit is divided into.
const SHARES: u32 = 1024;
/// What the smallest queries take: connections, buffers and a thread's time cost something too.
const MIN_SHARES: u32 = SHARES / 64;
/// What the largest queries take. Steps that hold more than this use the disk.
const MAX_SHARES: u32 = SHARES / 2;
/// Bytes in memory for a byte in a file, which is compressed.
const DECODED_SIZE: usize = 4;
/// Rows of an aggregation for a group. Statistics only tell that there can't be more groups than
/// rows, and with that few large aggregations could run together.
const ROWS_IN_GROUP: usize = 16;
/// Bytes in memory for a value whose type has no fixed size, such as a string.
const VARIABLE_SIZE: usize = 64;

pub struct Admission {
    memory_limit: usize,
    shares: Arc<Semaphore>,
    /// Shares for writes. They run long, and would keep queries out if they could take all.
    write_shares: Arc<Semaphore>,
}

/// The place of a query among the running ones, until it is dropped.
pub struct Admitted {
    /// Workers that have a place for it.
    workers: Vec<Url>,
    /// Whether it has a part of the memory that queries share.
    shares_memory: bool,
    _places: Option<Places>,
    _permits: Vec<OwnedSemaphorePermit>,
}

impl Admitted {
    pub fn on_workers(workers: Vec<Url>, places: Option<Places>) -> Self {
        Self {
            workers,
            shares_memory: false,
            _places: places,
            _permits: Vec::new(),
        }
    }

    pub fn workers(&self) -> &[Url] {
        &self.workers
    }

    /// Whether a query can run with another plan and keep its place.
    pub fn covers(&self, needed: &NeededPlaces) -> bool {
        (self.shares_memory || !needed.shares_memory)
            && needed.workers.iter().all(|url| self.workers.contains(url))
    }

    /// Adds a part of the memory.
    pub fn with(mut self, memory: Admitted) -> Self {
        self.shares_memory |= memory.shares_memory;
        self._permits.extend(memory._permits);
        self
    }
}

impl Admission {
    pub fn new(memory_limit: usize) -> Self {
        Self {
            memory_limit,
            shares: Arc::new(Semaphore::new(SHARES as usize)),
            write_shares: Arc::new(Semaphore::new(MAX_SHARES as usize)),
        }
    }

    /// Waits for its turn in the order of arrival.
    pub async fn admit(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        is_write: bool,
    ) -> Result<Admitted, CubeError> {
        let shares = self.shares(needed_memory(plan));
        let mut permits = Vec::with_capacity(2);
        if is_write {
            permits.push(acquire(&self.write_shares, shares).await?);
        }
        permits.push(acquire(&self.shares, shares).await?);
        Ok(Admitted {
            workers: Vec::new(),
            shares_memory: true,
            _places: None,
            _permits: permits,
        })
    }

    fn shares(&self, bytes: usize) -> u32 {
        let share = (self.memory_limit / SHARES as usize).max(1);
        let shares = u32::try_from(bytes / share).unwrap_or(u32::MAX);
        shares.clamp(MIN_SHARES, MAX_SHARES)
    }
}

async fn acquire(
    semaphore: &Arc<Semaphore>,
    shares: u32,
) -> Result<OwnedSemaphorePermit, CubeError> {
    if let Ok(permit) = semaphore.clone().try_acquire_many_owned(shares) {
        return Ok(permit);
    }
    log::info!("An Iceberg query waits until others release memory");
    let permit = semaphore.clone().acquire_many_owned(shares).await;
    permit.map_err(|_| CubeError::internal("Iceberg queue is closed".to_string()))
}

/// Estimates the bytes that the steps of a plan hold together on one node.
fn needed_memory(plan: &Arc<dyn ExecutionPlan>) -> usize {
    measure_plan(plan).held
}

pub fn turn_of(plan: &Arc<dyn ExecutionPlan>, arrived: Instant, max_delay: Duration) -> Turn {
    Turn::new(arrived, scanned_bytes(plan), max_delay)
}

/// Estimates the bytes that a plan reads from tables on all nodes.
fn scanned_bytes(plan: &Arc<dyn ExecutionPlan>) -> usize {
    measure_plan(plan).read
}

fn measure_plan(plan: &Arc<dyn ExecutionPlan>) -> Measure {
    let mut shared = HashMap::new();
    find_shared(plan.as_ref(), &mut shared);
    measure(plan.as_ref(), 1, &StatisticsContext::new(), &mut shared)
}

/// A stage whose result others read.
enum SharedStage<'a> {
    Steps(&'a dyn ExecutionPlan),
    /// What its steps read, once that is known.
    Scanned(usize),
}

/// By the id that the readers have too.
type SharedStages<'a> = HashMap<&'a str, SharedStage<'a>>;

fn find_shared<'a>(plan: &'a dyn ExecutionPlan, found: &mut SharedStages<'a>) {
    let stage = plan.downcast_ref::<MaterializeExec>();
    if let Some(shared) = stage.and_then(|s| s.shared()).filter(|s| !s.is_reader) {
        found.insert(&shared.id, SharedStage::Steps(plan));
    }
    for input in plan.children() {
        find_shared(input.as_ref(), found);
    }
}

#[derive(Default)]
struct Measure {
    /// Bytes that come from tables below a step. Statistics may be missing or be far too high.
    scanned: usize,
    /// The part of `scanned` that these steps read themselves, so not from a stage that others run.
    read: usize,
    held: usize,
}

impl Measure {
    fn table(scanned: usize) -> Self {
        Measure {
            scanned,
            read: scanned,
            held: 0,
        }
    }
}

/// What a stage reads if it takes a part of its result from files. `read` is for all of its input.
fn read_without_kept(stage: &MaterializeExec, read: usize) -> usize {
    let tasks = stage.tasks();
    let kept_parts = || {
        let parts = tasks.iter().filter_map(|task| task.parts.as_ref());
        parts.flat_map(|parts| &parts.kept)
    };
    let kept_tasks = tasks.iter().filter(|task| task.kept.is_some()).count();
    if kept_tasks == 0 && kept_parts().next().is_none() {
        return read;
    }
    let mut own = OwnInput::default();
    let keys = kept_parts().flat_map(|parts| &parts.splits);
    own.find(stage, &keys.map(String::as_str).collect());
    let mut skipped = 0.0;
    if own.bytes > 0 {
        skipped += own.kept_bytes as f64 / own.bytes as f64;
    }
    // Tasks divide the files evenly. A task that runs needs all tasks of the stages below.
    if !own.has_stages {
        skipped += kept_tasks as f64 / tasks.len() as f64;
    }
    let file_of = |task: &StageTask| task.kept.map(|size| (task.key.clone(), size));
    let mut files = tasks.iter().filter_map(file_of).collect::<HashMap<_, _>>();
    let part_file = |file: &KeptFile| (file.key.clone(), file.size);
    files.extend(kept_parts().map(|parts| part_file(&parts.file)));
    let files = usize::try_from(files.values().sum::<u64>()).unwrap_or(usize::MAX);
    let left = (read as f64 * (1.0 - skipped).max(0.0)) as usize;
    left.saturating_add(files.saturating_mul(DECODED_SIZE))
        .min(read)
}

/// What a stage gets without its network boundaries.
#[derive(Default)]
struct OwnInput {
    /// Size of the files that it scans.
    bytes: u64,
    /// The part of `bytes` whose results are kept.
    kept_bytes: u64,
    has_stages: bool,
}

impl OwnInput {
    fn find(&mut self, plan: &dyn ExecutionPlan, kept: &HashSet<&str>) {
        if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
            return self.find(leaf.original().as_ref(), kept);
        }
        if plan.as_network_boundary().is_some() {
            self.has_stages = true;
            return;
        }
        if let Some((_, splits)) = iceberg_scan(plan) {
            self.bytes += splits.total_size();
            if !kept.is_empty() {
                let splits = splits.groups().iter().flatten();
                let is_kept = |key: String| kept.contains(key.as_str());
                let splits = splits.filter(|split| split_key(split).is_ok_and(is_kept));
                self.kept_bytes += splits.map(|split| split.length()).sum::<u64>();
            }
        }
        for input in plan.children() {
            self.find(input.as_ref(), kept);
        }
    }
}

/// `nodes` divide the work of the step.
fn measure<'a>(
    plan: &'a dyn ExecutionPlan,
    nodes: usize,
    statistics: &StatisticsContext,
    shared: &mut SharedStages<'a>,
) -> Measure {
    if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
        return measure(leaf.original().as_ref(), nodes, statistics, shared);
    }
    if let Some((_, splits)) = iceberg_scan(plan) {
        let files = usize::try_from(splits.total_size()).unwrap_or(usize::MAX);
        let scanned = size(plan, files.saturating_mul(DECODED_SIZE), statistics);
        return Measure::table(scanned);
    }
    if let Some(kept) = plan.downcast_ref::<MaterializeExec>() {
        if let Some(size) = kept.kept_size() {
            let files = usize::try_from(size).unwrap_or(usize::MAX);
            let scanned = files.saturating_mul(DECODED_SIZE);
            return Measure::table(scanned);
        }
    }
    let stage = plan.downcast_ref::<MaterializeExec>();
    if let Some(reader) = stage.and_then(|s| s.shared()).filter(|s| s.is_reader) {
        let id = reader.id.as_str();
        let scanned = match shared.get(id) {
            Some(SharedStage::Steps(steps)) => {
                let scanned = measure(*steps, nodes, statistics, shared).scanned;
                shared.insert(id, SharedStage::Scanned(scanned));
                scanned
            }
            Some(SharedStage::Scanned(scanned)) => *scanned,
            None => 0,
        };
        return Measure {
            scanned,
            ..Measure::default()
        };
    }
    if plan.children().is_empty() {
        let scanned = known_size(plan, statistics).unwrap_or(0);
        return Measure::table(scanned);
    }
    let input_nodes = match plan.as_network_boundary() {
        Some(boundary) => boundary.input_stage().task_count().max(1),
        None => nodes,
    };
    let inputs = plan.children().into_iter();
    let inputs = inputs
        .map(|input| {
            (
                input,
                measure(input.as_ref(), input_nodes, statistics, shared),
            )
        })
        .collect::<Vec<_>>();
    let first = inputs.first().map_or(0, |(input, measure)| {
        size(input.as_ref(), measure.scanned, statistics)
    });
    let scanned = inputs
        .iter()
        .fold(0usize, |sum, (_, m)| sum.saturating_add(m.scanned));
    let read = inputs
        .iter()
        .fold(0usize, |sum, (_, m)| sum.saturating_add(m.read));
    let read = match stage {
        Some(stage) => read_without_kept(stage, read),
        None => read,
    };
    let own = if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        match join.partition_mode() {
            // Every node has all of the build side.
            PartitionMode::CollectLeft => first,
            _ => first / nodes,
        }
    } else if plan.is::<CrossJoinExec>() || plan.is::<NestedLoopJoinExec>() {
        first
    } else if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let all = first / nodes;
        // Every partition keeps as many rows as the limit has.
        sort.fetch().map_or(all, |rows| {
            let partitions = plan.properties().partitioning.partition_count();
            let rows = rows.saturating_mul(partitions);
            all.min(rows.saturating_mul(row_size(&plan.schema())))
        })
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        if aggregate.group_expr().is_empty()
            || *aggregate.input_order_mode() == InputOrderMode::Sorted
        {
            0
        } else {
            size(plan, scanned, statistics) / ROWS_IN_GROUP / nodes
        }
    } else {
        0
    };
    let held = inputs
        .iter()
        .fold(own, |sum, (_, m)| sum.saturating_add(m.held));
    Measure {
        scanned,
        read,
        held,
    }
}

fn row_size(schema: &Schema) -> usize {
    let sizes = schema.fields().iter().map(|field| {
        let size = field.data_type().primitive_width();
        size.unwrap_or(VARIABLE_SIZE)
    });
    sizes.sum()
}

fn size(plan: &dyn ExecutionPlan, scanned: usize, statistics: &StatisticsContext) -> usize {
    known_size(plan, statistics).map_or(scanned, |bytes| bytes.min(scanned))
}

fn known_size(plan: &dyn ExecutionPlan, statistics: &StatisticsContext) -> Option<usize> {
    let statistics = statistics.compute(plan, &StatisticsArgs::new()).ok()?;
    statistics.total_byte_size.get_value().copied()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::scan::IcebergScan;
    use crate::iceberg::splits::{tests::file, IcebergSplits};
    use crate::iceberg::stages::{KeptParts, Shared, TaskParts};
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::datasource::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_distributed::{
        DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedExt, ScaleUpLeafNodeEvent,
        ScaleUpLeafNodeEventResponse, SessionStateBuilderExt, WorkerResolver,
    };
    use futures::FutureExt;
    use iceberg::arrow::ArrowReaderBuilder;
    use iceberg::io::FileIO;
    use url::Url;

    const LIMIT: usize = SHARES as usize;

    fn small() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::empty())))
    }

    #[tokio::test]
    async fn queries_wait_for_memory_in_order() {
        let admission = Admission::new(LIMIT);
        let running = acquire(&admission.shares, SHARES - MIN_SHARES);
        let running = running.await.unwrap();
        let mut large = Box::pin(acquire(&admission.shares, MAX_SHARES));
        assert!((&mut large).now_or_never().is_none());
        // Would fit, but came later.
        let plan = small();
        let mut small = Box::pin(admission.admit(&plan, false));
        assert!((&mut small).now_or_never().is_none());
        drop(running);
        let large = large.now_or_never().unwrap().unwrap();
        let small = small.now_or_never().unwrap();
        assert!(small.is_ok());
        drop((large, small));
        assert_eq!(admission.shares.available_permits(), SHARES as usize);
    }

    #[tokio::test]
    async fn writes_leave_room_for_queries() {
        let admission = Admission::new(LIMIT);
        let _writes = acquire(&admission.write_shares, MAX_SHARES).await.unwrap();
        let plan = small();
        assert!(admission.admit(&plan, true).now_or_never().is_none());
        assert!(admission.admit(&plan, false).now_or_never().is_some());
    }

    #[test]
    fn shares_have_bounds() {
        let admission = Admission::new(LIMIT);
        assert_eq!(admission.shares(0), MIN_SHARES);
        assert_eq!(admission.shares(100), 100);
        assert_eq!(admission.shares(usize::MAX), MAX_SHARES);
        assert_eq!(Admission::new(1).shares(100), 100);
    }

    /// Bytes that a query on two tables of 1000 rows needs, if every scan runs on `nodes` of 20.
    async fn needed(sql: &str, nodes: usize) -> usize {
        let mut builder = SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(2));
        if nodes > 1 {
            builder = builder
                .with_distributed_planner()
                .with_distributed_worker_resolver(Resolver)
                .with_distributed_desired_task_count_handler(
                    move |event: DesiredTaskCountEvent<'_>| {
                        let is_scan = event.plan.children().is_empty();
                        is_scan.then(|| Ok(DesiredTaskCountEventResponse::soft(nodes as f64)))
                    },
                )
                .with_distributed_scale_up_leaf_node_handler(|event: ScaleUpLeafNodeEvent<'_>| {
                    let parts = vec![event.plan.clone(); event.task_count];
                    let leaf = DistributedLeafExec::try_new(event.plan.clone(), parts);
                    Some(leaf.map(|leaf| ScaleUpLeafNodeEventResponse::new(Arc::new(leaf))))
                });
        }
        let context = SessionContext::new_with_state(builder.build());
        for table in ["a", "b"] {
            let numbers = Arc::new(Int64Array::from_iter_values(1..=500)) as ArrayRef;
            let rows = RecordBatch::try_from_iter([("k", numbers.clone()), ("v", numbers)]);
            let rows = rows.unwrap();
            let rows = MemTable::try_new(rows.schema(), vec![vec![rows.clone()], vec![rows]]);
            context
                .register_table(table, Arc::new(rows.unwrap()))
                .unwrap();
        }
        let plan = context.sql(sql).await.unwrap();
        let plan = plan.create_physical_plan().await.unwrap();
        needed_memory(&plan)
    }

    struct Resolver;

    impl WorkerResolver for Resolver {
        fn get_urls(&self) -> datafusion::error::Result<Vec<Url>> {
            let urls = (0..20).map(|n| Url::parse(&format!("http://worker{}", n)).unwrap());
            Ok(urls.collect())
        }
    }

    #[test]
    fn kept_results_need_memory_too() {
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let input = Arc::new(EmptyExec::new(Arc::new(schema)));
        let needed = |kept: [Option<u64>; 2]| {
            let tasks = kept.map(|kept| StageTask {
                key: String::new(),
                run_id: String::new(),
                inputs: String::new(),
                kept,
                is_wanted: false,
                parts: None,
                can_keep: true,
                shared: None,
            });
            let stage = MaterializeExec::new(input.clone(), tasks.to_vec(), None);
            let order = PhysicalSortExpr::new_default(Arc::new(Column::new("n", 0)));
            let sort = SortExec::new([order].into(), Arc::new(stage));
            let sort = Arc::new(sort) as Arc<dyn ExecutionPlan>;
            assert_eq!(scanned_bytes(&sort), needed_memory(&sort));
            needed_memory(&sort)
        };
        assert_eq!(needed([Some(1000), Some(500)]), 1500 * DECODED_SIZE);
        // The input tells how much there is if a task has to run.
        assert_eq!(needed([Some(1000), None]), 0);
    }

    #[tokio::test]
    async fn kept_parts_of_a_stage_are_not_read() {
        const SIZE: u64 = 1 << 20;
        let files = ["a", "b", "c", "d"].map(|path| file(path, SIZE, None));
        let keys = files.each_ref().map(|file| split_key(file).unwrap());
        let groups = files.map(|file| vec![file]).to_vec();
        let io = FileIO::new_with_memory();
        let runtime = iceberg::Runtime::try_current().unwrap();
        let scan = DataSourceExec::from_data_source(IcebergScan::new(
            &SessionConfig::new(),
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)])),
            io.clone(),
            ArrowReaderBuilder::new(io, runtime),
            Arc::new(IcebergSplits::from_groups(groups)),
        ));
        let measure = |tasks: [(Option<u64>, &[String]); 2]| {
            let tasks = tasks
                .into_iter()
                .enumerate()
                .map(|(index, (kept, splits))| {
                    let kept_parts = KeptParts {
                        file: KeptFile {
                            key: "parts".to_string(),
                            run_id: String::new(),
                            size: 100,
                        },
                        splits: splits.to_vec(),
                    };
                    StageTask {
                        key: index.to_string(),
                        run_id: String::new(),
                        inputs: String::new(),
                        kept,
                        is_wanted: false,
                        parts: Some(TaskParts {
                            steps: String::new(),
                            kept: Vec::from_iter((!splits.is_empty()).then_some(kept_parts)),
                        }),
                        can_keep: true,
                        shared: None,
                    }
                });
            let stage = MaterializeExec::new(scan.clone(), tasks.collect(), None);
            let stage = Arc::new(stage) as Arc<dyn ExecutionPlan>;
            measure_plan(&stage)
        };
        let split = SIZE as usize * DECODED_SIZE;
        let result = 100 * DECODED_SIZE;
        assert_eq!(measure([(None, &[]), (None, &[])]).read, 4 * split);
        // Both tasks take their results from the same file.
        let parts = measure([(None, &keys[..2]), (None, &keys[2..3])]);
        assert_eq!(parts.read, split + result);
        assert_eq!(parts.scanned, 4 * split);
        assert_eq!(
            measure([(Some(100), &[]), (None, &[])]).read,
            2 * split + result
        );
        let both = measure([(Some(100), &[]), (None, &keys[2..3])]);
        assert_eq!(both.read, split + 2 * result);
    }

    #[test]
    fn readers_need_as_much_as_the_stage_that_runs() {
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let empty = Arc::new(EmptyExec::new(Arc::new(schema)));
        let stage = |input: Arc<dyn ExecutionPlan>, kept, shared: Option<(&str, bool)>| {
            let task = StageTask {
                key: String::new(),
                run_id: String::new(),
                inputs: String::new(),
                kept,
                is_wanted: false,
                parts: None,
                can_keep: true,
                shared: shared.map(|(id, is_reader)| Shared {
                    id: id.to_string(),
                    is_reader,
                }),
            };
            let stage = MaterializeExec::new(input, vec![task], None);
            Arc::new(stage) as Arc<dyn ExecutionPlan>
        };
        let sort = |input| {
            let order = PhysicalSortExpr::new_default(Arc::new(Column::new("n", 0)));
            Arc::new(SortExec::new([order].into(), input)) as Arc<dyn ExecutionPlan>
        };
        let runs = stage(
            stage(empty.clone(), Some(1000), None),
            None,
            Some(("a", false)),
        );
        let readers = [(); 2].map(|_| sort(stage(empty.clone(), None, Some(("a", true)))));
        let [first, second] = readers;
        let union = UnionExec::try_new(vec![first, runs, second]).unwrap();
        assert_eq!(needed_memory(&union), 2 * 1000 * DECODED_SIZE);
        // The tables are read once.
        assert_eq!(scanned_bytes(&union), 1000 * DECODED_SIZE);
        // A short query that comes a bit later goes before one that reads 4 GiB.
        let long = stage(empty.clone(), Some(1 << 30), None);
        let (now, max) = (Instant::now(), Duration::from_secs(60));
        let due = |plan, seconds| turn_of(plan, now + Duration::from_secs(seconds), max).due;
        assert!(due(&union, 39) < due(&long, 0));
        assert!(due(&union, 41) > due(&long, 0));
        // Its stage isn't in the plan.
        assert_eq!(
            needed_memory(&sort(stage(empty, None, Some(("b", true))))),
            0
        );
    }

    #[tokio::test]
    async fn steps_that_hold_rows_need_memory() {
        for sql in ["SELECT * FROM a", "SELECT sum(v) FROM a"] {
            assert_eq!(needed(sql, 1).await, 0, "{}", sql);
        }
        let sort = needed("SELECT * FROM a ORDER BY v", 1).await;
        assert!(sort >= 1000 * 16, "{}", sort);
        // Not a twentieth of it, although there are that many workers.
        assert_eq!(needed("SELECT * FROM a ORDER BY v", 2).await, sort / 2);
        // At most the rows of the limit in each of the two partitions.
        let limited = needed("SELECT * FROM a ORDER BY v LIMIT 3", 1).await;
        assert!((3 * 16..=2 * 3 * 16).contains(&limited), "{}", limited);
        let limited = needed("SELECT * FROM a ORDER BY v LIMIT 1000000", 1).await;
        assert_eq!(limited, sort);
        // Groups are fewer than rows.
        let groups = needed("SELECT v, count(*) FROM a GROUP BY v", 1).await;
        assert!(groups > 0 && groups < sort / 2, "{} {}", groups, sort);
        let join = "SELECT a.v, count(*) FROM a JOIN b ON a.k = b.k GROUP BY a.v";
        assert!(needed(join, 1).await > 0);
    }
}
