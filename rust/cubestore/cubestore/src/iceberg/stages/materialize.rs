use crate::iceberg::join_filters::finish_without_run;
use crate::iceberg::stages::parts::{divide, DividedSplits, PartsRun, TaskParts};
use crate::iceberg::stages::spool::{read_chunk, Spool, StageFile};
use crate::iceberg::stages::store::{missing_file, KeptFile, StageStore};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_distributed::DistributedTaskContext;
use futures::StreamExt;
use serde_derive::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Formatter;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{watch, OnceCell};
use tokio::task::JoinSet;

/// What to do for a task of a stage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StageTask {
    pub key: String,
    pub run_id: String,
    pub inputs: String,
    /// Size of the file with the result, if there is one.
    pub kept: Option<u64>,
    /// Whether to keep the result of a quick task too, for the results that are kept of the other
    /// tasks of its stage. They can only be used together.
    pub is_wanted: bool,
    /// For steps that can aggregate each split of a table apart from the others.
    pub parts: Option<TaskParts>,
    /// Whether its result is worth to be kept for other queries.
    pub can_keep: bool,
    /// If other stages of the query return the same.
    pub shared: Option<Shared>,
}

/// One of several stages that return the same runs, and the others read its result. Tasks with the
/// same index run on the same node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Shared {
    /// Identifies the stage that runs.
    pub id: String,
    pub is_reader: bool,
}

/// Writes the result of a task to a file as fast as it comes, and returns it from there. Reads the
/// file of an earlier run if there is one.
pub struct MaterializeExec {
    input: Arc<dyn ExecutionPlan>,
    tasks: Vec<StageTask>,
    /// Set if each partition of the input reads one split.
    divided: Option<Arc<DividedSplits>>,
    /// `None` on a node that has it turned off.
    store: Option<Arc<StageStore>>,
    /// Those of the steps that made the result, which the input lacks if it's empty.
    properties: Arc<PlanProperties>,
    run: Arc<TaskRun>,
    /// Where stages that return the same find each other.
    shared: Option<Arc<SharedRun>>,
    metrics: ExecutionPlanMetricsSet,
}

/// Runs a task at most once.
#[derive(Default)]
struct TaskRun(Mutex<Option<Arc<Run>>>);

/// What a stage needs to run a task for the stages that read its result.
#[derive(Clone)]
struct Runnable {
    stage: Arc<MaterializeExec>,
    context: Arc<TaskContext>,
}

/// A task whose result several stages of a query read. The one that is asked first starts it, as
/// the others may wait for that one. A join, for example, reads one of its sides first.
#[derive(Default)]
pub struct SharedRun(watch::Sender<Option<Runnable>>);

/// The tasks on this node whose results several stages read.
#[derive(Default)]
pub struct SharedRuns(Mutex<HashMap<String, Weak<SharedRun>>>);

impl SharedRuns {
    /// Lasts as long as one of the stages.
    fn get(&self, task: String) -> Arc<SharedRun> {
        let mut runs = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(run) = runs.get(&task).and_then(Weak::upgrade) {
            return run;
        }
        runs.retain(|_, run| run.strong_count() > 0);
        let run = Arc::default();
        runs.insert(task, Arc::downgrade(&run));
        run
    }
}

impl SharedRun {
    async fn run(&self) -> Result<Arc<Run>> {
        let mut runnable = self.0.subscribe();
        let runnable = tokio::time::timeout(SHARED_TIMEOUT, runnable.wait_for(Option::is_some));
        let Ok(Ok(runnable)) = runnable.await.map(|r| r.map(|r| r.clone())) else {
            return Err(missing_file(
                "the stage that has it isn't on this node".to_string(),
            ));
        };
        let Some(Runnable { stage, context }) = runnable else {
            return Err(DataFusionError::Internal("No stage to run".to_string()));
        };
        let Some(store) = &stage.store else {
            return Err(DataFusionError::Internal(
                "A shared stage has no storage".to_string(),
            ));
        };
        stage.run(store, stage.task(&context)?, &context)
    }
}

/// How long to wait for a stage that all nodes get at about the same time as its readers.
const SHARED_TIMEOUT: Duration = Duration::from_secs(10);

/// All partitions of a task that this node runs.
enum Run {
    Kept(Kept),
    New(New),
}

struct Kept {
    store: Arc<StageStore>,
    kept: KeptFile,
    file: OnceCell<(PathBuf, StageFile)>,
}

struct New {
    spool: Arc<Spool>,
    /// Stops the writers when the query ends early.
    _writers: JoinSet<()>,
}

/// Tells the reader of a partition when its writer ends in any way, such as a panic.
struct Writer {
    spool: Arc<Spool>,
    partition: usize,
    is_done: bool,
}

impl Drop for Writer {
    fn drop(&mut self) {
        if !self.is_done {
            self.spool.fail(DataFusionError::Execution(
                "A stage of the query was stopped".to_string(),
            ));
        }
    }
}

impl MaterializeExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        tasks: Vec<StageTask>,
        store: Option<Arc<StageStore>>,
    ) -> Self {
        Self {
            properties: input.properties().clone(),
            input,
            tasks,
            divided: None,
            store,
            run: Arc::default(),
            shared: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Leaves out the steps that no task has to run.
    pub fn without_input(mut self) -> Self {
        let partitions = self.properties.partitioning.partition_count();
        let empty = EmptyExec::new(self.input.schema()).with_partitions(partitions);
        self.input = Arc::new(empty);
        self
    }

    /// Prepares the steps on the node that runs them.
    pub fn for_worker(mut self, context: &TaskContext) -> Result<Self> {
        let Some(store) = self.store.clone() else {
            return Ok(self);
        };
        if self.tasks.iter().any(|task| task.parts.is_some()) {
            // The number of partitions that others see stays the same.
            (self.input, self.divided) = divide(self.input)?;
        }
        if self.tasks.iter().any(|task| task.shared.is_some()) {
            let context = Arc::new(copy_of(context));
            let Some(shared) = self.task(&context)?.shared.clone() else {
                return Ok(self);
            };
            let task = DistributedTaskContext::from_ctx(&context).task_index;
            let run = store.shared_runs().get(format!("{} {}", shared.id, task));
            if !shared.is_reader {
                run.0.send_replace(Some(self.runnable(context)));
            }
            self.shared = Some(run);
        }
        Ok(self)
    }

    /// Takes the place of another copy of the stage.
    fn shared_as(mut self, other: &Self) -> Self {
        if let Some(shared) = &other.shared {
            let runnable = shared.0.borrow().clone();
            let is_reader = |context: &Arc<TaskContext>| {
                let shared = self
                    .task(context)
                    .ok()
                    .and_then(|task| task.shared.as_ref());
                shared.is_some_and(|shared| shared.is_reader)
            };
            if let Some(Runnable { context, .. }) = runnable.filter(|r| !is_reader(&r.context)) {
                shared.0.send_replace(Some(self.runnable(context)));
            }
            self.shared = Some(shared.clone());
        }
        self
    }

    /// The same stage without a way back to its readers, which would keep each other alive.
    fn runnable(&self, context: Arc<TaskContext>) -> Runnable {
        let stage = Self {
            input: self.input.clone(),
            tasks: self.tasks.clone(),
            divided: self.divided.clone(),
            store: self.store.clone(),
            properties: self.properties.clone(),
            run: self.run.clone(),
            shared: None,
            metrics: self.metrics.clone(),
        };
        Runnable {
            stage: Arc::new(stage),
            context,
        }
    }

    fn task(&self, context: &Arc<TaskContext>) -> Result<&StageTask> {
        let index = DistributedTaskContext::from_ctx(context).task_index;
        self.tasks.get(index).ok_or_else(|| {
            DataFusionError::Internal(format!("Task {} of a stage is not planned", index))
        })
    }

    /// Bytes of all files that it reads, if none of its tasks has to run.
    pub fn kept_size(&self) -> Option<u64> {
        self.tasks.iter().map(|task| task.kept).sum()
    }

    /// If other stages of the query return the same.
    pub fn shared(&self) -> Option<&Shared> {
        self.tasks.iter().find_map(|task| task.shared.as_ref())
    }

    pub fn tasks(&self) -> &[StageTask] {
        &self.tasks
    }

    /// Counts a task once, with its first partition.
    fn count(&self, name: &'static str, partition: usize) {
        let counter = MetricBuilder::new(&self.metrics).global_counter(name);
        counter.add((partition == 0) as usize);
    }

    /// Starts the task with the first partition that is asked for.
    fn run(
        &self,
        store: &Arc<StageStore>,
        task: &StageTask,
        context: &Arc<TaskContext>,
    ) -> Result<Arc<Run>> {
        let mut run = self.run.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(run) = run.as_ref() {
            return Ok(run.clone());
        }
        let count = |name| MetricBuilder::new(&self.metrics).global_counter(name);
        let new = if let Some(size) = task.kept {
            count("reused_tasks").add(1);
            finish_without_run(&self.input)?;
            Run::Kept(Kept {
                store: store.clone(),
                kept: KeptFile {
                    key: task.key.clone(),
                    run_id: task.run_id.clone(),
                    size,
                },
                file: OnceCell::new(),
            })
        } else {
            count("materialized_tasks").add(1);
            let parts = self.divided.clone().zip(task.parts.clone());
            let parts = parts.map(|(splits, parts)| {
                let (reused, read) = (count("reused_splits"), count("materialized_splits"));
                let (input, store) = (self.input.clone(), store.clone());
                PartsRun::new(input, splits, parts, context.clone(), store, reused, read)
            });
            let partitions = self.properties.partitioning.partition_count();
            Run::New(New::start(
                &self.input,
                partitions,
                parts.map(Arc::new),
                store.clone(),
                task.clone(),
                context,
            )?)
        };
        Ok(run.insert(Arc::new(new)).clone())
    }
}

impl New {
    fn start(
        input: &Arc<dyn ExecutionPlan>,
        partitions: usize,
        parts: Option<Arc<PartsRun>>,
        store: Arc<StageStore>,
        task: StageTask,
        context: &Arc<TaskContext>,
    ) -> Result<Self> {
        let is_shared = task.shared.is_some();
        let spool = Spool::new(partitions, context, store.spool_space(), is_shared)?;
        let spool = Arc::new(spool);
        let running = Arc::new(AtomicUsize::new(partitions));
        let started_at = Instant::now();
        let mut writers = JoinSet::new();
        for partition in 0..partitions {
            let rows = match &parts {
                Some(parts) => Rows::Parts(parts.clone()),
                None => Rows::Whole(input.execute(partition, context.clone())?),
            };
            let mut writer = Writer {
                spool: spool.clone(),
                partition,
                is_done: false,
            };
            let (running, store, task) = (running.clone(), store.clone(), task.clone());
            writers.spawn(async move {
                let mut rows = rows;
                if let Err(e) = writer.write(&mut rows).await {
                    return writer.spool.fail(e);
                }
                // Before the reader of the last partition knows, because the query may end then.
                let is_last = running.fetch_sub(1, Ordering::AcqRel) == 1;
                let is_wanted = task.is_wanted || store.is_worth(started_at);
                if is_last && is_wanted && task.can_keep {
                    writer.keep(&store, task, &rows);
                }
                writer.is_done = true;
                writer.spool.finish(partition);
            });
        }
        Ok(Self {
            spool,
            _writers: writers,
        })
    }
}

/// What the steps of a stage return in a partition.
enum Rows {
    Whole(SendableRecordBatchStream),
    Parts(Arc<PartsRun>),
}

impl Writer {
    async fn write(&self, rows: &mut Rows) -> Result<()> {
        let batches = match rows {
            Rows::Whole(batches) => batches,
            Rows::Parts(parts) => return parts.write(self.partition, &self.spool).await,
        };
        while let Some(batch) = batches.next().await.transpose()? {
            if batch.num_rows() > 0 {
                self.spool.write(self.partition, batch).await?;
            }
        }
        Ok(())
    }

    fn keep(&self, store: &Arc<StageStore>, task: StageTask, rows: &Rows) {
        let places = match rows {
            Rows::Whole(_) => HashMap::new(),
            Rows::Parts(parts) => parts.take_places(),
        };
        let splits = places.keys().cloned().collect();
        match self.spool.complete(places) {
            Ok(Some(file)) => store.keep(task, file, splits),
            Ok(None) => {}
            // The query has its rows all the same.
            Err(e) => log::warn!("Can't keep the result of an Iceberg stage: {}", e),
        }
    }
}

impl Kept {
    async fn file(&self) -> Result<&(PathBuf, StageFile)> {
        let open = async || self.store.open(&self.kept).await;
        self.file.get_or_try_init(open).await
    }
}

impl std::fmt::Debug for MaterializeExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaterializeExec")
            .field("input", &self.input)
            .field("tasks", &self.tasks)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for MaterializeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let kept = self.tasks.iter().filter(|t| t.kept.is_some()).count();
        write!(
            f,
            "MaterializeExec: tasks={}, kept={}",
            self.tasks.len(),
            kept
        )?;
        let parts = self.tasks.iter().filter_map(|task| task.parts.as_ref());
        let splits = parts.flat_map(|parts| &parts.kept).map(|k| k.splits.len());
        match splits.sum::<usize>() {
            0 => {}
            splits => write!(f, ", kept_splits={}", splits)?,
        }
        match self.shared() {
            Some(Shared {
                is_reader: true,
                id,
            }) => write!(f, ", reads_stage={}", id),
            Some(Shared { id, .. }) => write!(f, ", shared_as={}", id),
            None => Ok(()),
        }
    }
}

impl ExecutionPlan for MaterializeExec {
    fn name(&self) -> &str {
        "MaterializeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(
                Self {
                    properties: self.properties.clone(),
                    divided: self.divided.clone(),
                    ..Self::new(input, self.tasks.clone(), self.store.clone())
                }
                .shared_as(self.as_ref()),
            )),
            _ => Err(DataFusionError::Internal(
                "MaterializeExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task = self.task(&context)?;
        let Some(store) = &self.store else {
            let is_reader = task.shared.as_ref().is_some_and(|s| s.is_reader);
            if task.kept.is_some() || is_reader {
                return Err(missing_file(
                    "CUBESTORE_ICEBERG_STAGE_CACHE_SIZE is 0 on this worker but not on the router"
                        .to_string(),
                ));
            }
            return self.input.execute(partition, context);
        };
        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let batches = match (&self.shared, &task.shared) {
            (
                Some(shared),
                Some(Shared {
                    is_reader: true, ..
                }),
            ) => {
                self.count("shared_tasks", partition);
                let shared = shared.clone();
                futures::stream::once(async move { read(shared.run().await?, partition).await })
                    .flat_map(or_error)
                    .boxed()
            }
            _ => {
                let run = self.run(store, task, &context)?;
                futures::stream::once(read(run, partition))
                    .flat_map(or_error)
                    .boxed()
            }
        };
        let batches = batches.inspect(move |batch| {
            if let Ok(batch) = batch {
                rows.add(batch.num_rows());
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

type Batches = futures::stream::BoxStream<'static, Result<datafusion::arrow::array::RecordBatch>>;

fn or_error(batches: Result<Batches>) -> Batches {
    batches.unwrap_or_else(|e| futures::stream::iter([Err(e)]).boxed())
}

async fn read(run: Arc<Run>, partition: usize) -> Result<Batches> {
    let kept = match run.as_ref() {
        Run::New(new) => {
            let reader = new.spool.reader(partition)?;
            // The reader holds on to the run, whose writers stop when it is dropped.
            let batches = futures::stream::try_unfold((reader, run), |(mut reader, run)| async {
                tokio::task::coop::consume_budget().await;
                let batch = reader.next().await?;
                Ok(batch.map(|batch| (batch, (reader, run))))
            });
            return Ok(batches.boxed());
        }
        Run::Kept(kept) => kept,
    };
    let (path, stage) = kept.file().await?;
    let places = stage.places(partition).into_iter();
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) => return Err(kept.store.forget(&kept.kept, e.to_string()).await),
    };
    let (store, kept) = (kept.store.clone(), kept.kept.clone());
    let state = (file, places, store, kept);
    let batches = futures::stream::try_unfold(state, |mut state| async {
        tokio::task::coop::consume_budget().await;
        let (file, places, store, kept) = &mut state;
        let Some(place) = places.next() else {
            return Ok(None);
        };
        match read_chunk(file, place) {
            Ok(batch) => Ok(Some((batch, state))),
            Err(e) => Err(store.forget(kept, e.to_string()).await),
        }
    });
    Ok(batches.boxed())
}

fn copy_of(context: &TaskContext) -> TaskContext {
    TaskContext::new(
        context.task_id(),
        context.session_id(),
        context.session_config().clone(),
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        context.runtime_env(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::stages::is_missing_file;

    #[tokio::test(start_paused = true)]
    async fn readers_do_not_wait_long_for_a_stage_on_another_node() {
        let shared = SharedRun::default();
        let run = tokio::time::timeout(2 * SHARED_TIMEOUT, shared.run()).await;
        assert!(is_missing_file(&run.unwrap().err().unwrap()));
    }
}
