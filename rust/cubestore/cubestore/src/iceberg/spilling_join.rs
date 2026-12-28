use crate::iceberg::join_filters::BuildKeys;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{take_record_batch, BatchCoalescer};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::{estimate_memory_size, RecordBatchMemoryCounter};
use datafusion::common::{NullEquality, Statistics};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation, UnboundedMemoryPool};
use datafusion::execution::spill_file::SpillFile;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::EmissionType;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::future::BoxFuture;
use futures::{FutureExt, Stream, StreamExt, TryFutureExt, TryStreamExt};
use std::fmt::Formatter;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// Parts that both sides of a join are divided into when the build side doesn't fit in memory, and
/// groups when they don't.
pub(super) const PARTS: usize = 16;
/// How often a part that still doesn't fit is divided again.
pub(super) const MAX_LEVEL: u64 = 4;
/// Rows of a part to collect before they are written.
const SPILL_BATCH_ROWS: usize = 2048;
/// Bytes of all parts to collect before they are written.
const SPILL_BUFFER_SIZE: usize = 8 << 20;

/// Runs a partitioned hash join. When the build side doesn't fit in memory, both sides go to disk,
/// divided by the join keys, and the parts are joined one after another.
#[derive(Debug)]
pub struct SpillingJoinExec {
    /// Describes the join. This step reads its inputs and builds the joins that run.
    join: Arc<dyn ExecutionPlan>,
    /// Sets the filter for the probe side. The joins that run are apart, and see only a part of
    /// the keys.
    build_keys: OnceLock<Option<Arc<BuildKeys>>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SpillingJoinExec {
    pub fn try_new(join: Arc<dyn ExecutionPlan>) -> Result<Self> {
        if !Self::supports(join.as_ref()) {
            return Err(DataFusionError::Internal(format!(
                "SpillingJoinExec can't run {}",
                join.name()
            )));
        }
        let properties = join.properties();
        let properties = PlanProperties::new(
            properties.equivalence_properties().clone(),
            properties.output_partitioning().clone(),
            EmissionType::Final,
            properties.boundedness,
        );
        Ok(Self {
            join,
            build_keys: OnceLock::new(),
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Joins whose rows have an order can't be divided, because it would be lost.
    pub fn supports(plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<HashJoinExec>().is_some_and(|join| {
            *join.partition_mode() == PartitionMode::Partitioned
                && !join.null_aware
                && join.properties().output_ordering().is_none()
        })
    }
}

impl DisplayAs for SpillingJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SpillingJoinExec")
    }
}

impl ExecutionPlan for SpillingJoinExec {
    fn name(&self) -> &str {
        "SpillingJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.join]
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
            // The planner may have turned the join into one that doesn't need this step.
            (Some(join), true) if !Self::supports(join.as_ref()) => Ok(join),
            (Some(join), true) => Ok(Arc::new(Self::try_new(join)?)),
            _ => Err(DataFusionError::Internal(
                "SpillingJoinExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(join) = self.join.downcast_ref::<HashJoinExec>() else {
            return self.join.execute(partition, context);
        };
        let mut build = join.left().execute(partition, context.clone())?;
        if let Some(keys) = self.build_keys.get_or_init(|| BuildKeys::of(join)) {
            build = keys.clone().observe(partition, build, &context)?;
        }
        let probe = join.right().execute(partition, context.clone())?;
        let parts = PartsJoin {
            join: self.join.clone(),
            unlimited: Arc::new(without_memory_limit(&context)),
            context,
            spills: SpillMetrics::new(&self.metrics, partition),
            partition,
        };
        let joined = Arc::new(parts).run(build, probe, 0).try_flatten_stream();
        let joined = Box::pin(RecordBatchStreamAdapter::new(self.schema(), joined));
        Ok(Box::pin(LimitStream::new(
            joined,
            0,
            join.fetch(),
            BaselineMetrics::new(&self.metrics, partition),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.join.partition_statistics(partition)
    }
}

/// Joins one partition.
struct PartsJoin {
    join: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    /// For the joins in memory, whose memory is reserved before they start.
    unlimited: Arc<TaskContext>,
    spills: SpillMetrics,
    partition: usize,
}

pub(super) type Spilled = Option<Arc<dyn SpillFile>>;

/// What the rows of a part have as their keys.
#[derive(Default, Clone)]
pub(super) struct PartKeys {
    hash: Option<u64>,
    has_others: bool,
    rows: usize,
    nulls: usize,
}

impl PartKeys {
    fn add(&mut self, hash: u64) {
        self.has_others |= *self.hash.get_or_insert(hash) != hash;
        self.rows += 1;
    }

    /// Rows of a single key all go to the same part again.
    pub fn can_be_divided(&self) -> bool {
        self.has_others || self.nulls >= self.rows
    }
}

impl PartsJoin {
    fn run(
        self: Arc<Self>,
        mut build: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
        level: u64,
    ) -> BoxFuture<'static, Result<SendableRecordBatchStream>> {
        async move {
            let reservation = MemoryConsumer::new(format!("HashJoinInput[{}]", self.partition))
                // The last level can use all that is free, not only a share of it.
                .with_can_spill(level < MAX_LEVEL)
                .register(self.context.memory_pool());
            let mut batches = Vec::new();
            let mut counter = RecordBatchMemoryCounter::new();
            let mut bytes = 0;
            let mut rows = 0;
            while let Some(batch) = build.try_next().await? {
                bytes += counter.count_batch(&batch);
                rows += batch.num_rows();
                batches.push(batch);
                match reservation.try_resize(build_size(bytes, rows)?) {
                    Ok(()) => {}
                    Err(DataFusionError::ResourcesExhausted(e)) if level == MAX_LEVEL => {
                        return Err(DataFusionError::ResourcesExhausted(format!(
                            "A part of a join doesn't fit in memory and can't be divided further. Many rows may have the same key, or other queries use the memory: {}",
                            e
                        )))
                    }
                    Err(DataFusionError::ResourcesExhausted(_)) => {
                        drop(counter);
                        return self
                            .run_in_parts(batches, build, probe, reservation, level)
                            .await;
                    }
                    Err(e) => return Err(e),
                }
            }
            self.run_in_memory(batches, build.schema(), probe, reservation)
        }
        .boxed()
    }

    fn run_in_memory(
        &self,
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
        probe: SendableRecordBatchStream,
        reservation: MemoryReservation,
    ) -> Result<SendableRecordBatchStream> {
        let batches = futures::stream::iter(batches.into_iter().map(Ok));
        let build = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
        let join = self
            .hash_join()?
            .builder()
            .reset_state()
            .recompute_properties()
            .with_new_children(vec![read_once(build)?, read_once(probe)?])?
            .build()?;
        let joined = join.execute(0, self.unlimited.clone())?;
        let schema = joined.schema();
        let joined = joined.inspect(move |_| {
            let _held_while_the_join_runs = &reservation;
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, joined)))
    }

    async fn run_in_parts(
        self: Arc<Self>,
        batches: Vec<RecordBatch>,
        rest: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
        reservation: MemoryReservation,
        level: u64,
    ) -> Result<SendableRecordBatchStream> {
        let nulls = self.hash_join()?.null_equality();
        let on = self.hash_join()?.on().iter().cloned();
        let (build_keys, probe_keys): (Vec<_>, Vec<_>) = on.unzip();
        let build_spills = self.spill_manager(rest.schema());
        let batches = futures::stream::iter(batches.into_iter().map(Ok)).chain(rest);
        let buffer = MemoryConsumer::new(format!("HashJoinParts[{}]", self.partition))
            .register(self.context.memory_pool());
        let (build, keys) =
            divide(batches, &build_keys, &build_spills, level, nulls, &buffer).await?;
        drop(reservation);
        let probe_spills = self.spill_manager(probe.schema());
        let (probe, _) = divide(probe, &probe_keys, &probe_spills, level, nulls, &buffer).await?;
        drop(buffer);

        let schema = self.join.schema();
        let parts = build
            .into_iter()
            .zip(probe)
            .zip(keys)
            .filter(|((build, probe), _)| build.is_some() || probe.is_some());
        let joined = futures::stream::iter(parts)
            .then(move |((build, probe), keys)| {
                let next = if keys.can_be_divided() {
                    level + 1
                } else {
                    MAX_LEVEL
                };
                let this = self.clone();
                let build = read_part(&build_spills, build);
                let probe = read_part(&probe_spills, probe);
                async move { this.run(build?, probe?, next).await }
            })
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, joined)))
    }

    fn hash_join(&self) -> Result<&HashJoinExec> {
        self.join.downcast_ref::<HashJoinExec>().ok_or_else(|| {
            DataFusionError::Internal(format!("{} is not a hash join", self.join.name()))
        })
    }

    fn spill_manager(&self, schema: SchemaRef) -> SpillManager {
        let compression = self.context.session_config().spill_compression();
        SpillManager::new(self.context.runtime_env(), self.spills.clone(), schema)
            .with_compression_type(compression)
    }
}

fn without_memory_limit(context: &TaskContext) -> TaskContext {
    let mut runtime = context.runtime_env().as_ref().clone();
    runtime.memory_pool = Arc::new(UnboundedMemoryPool::default());
    TaskContext::new(
        context.task_id(),
        context.session_id(),
        context.session_config().clone(),
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        Arc::new(runtime),
    )
}

/// Memory a hash join needs for its build side. The rows are there twice while they are copied
/// into one batch.
fn build_size(bytes: usize, rows: usize) -> Result<usize> {
    let table = if rows > u32::MAX as usize {
        estimate_memory_size::<(u64, u64)>(rows, 0)? + rows * size_of::<u64>()
    } else {
        estimate_memory_size::<(u32, u64)>(rows, 0)? + rows * size_of::<u32>()
    };
    Ok(2 * bytes + table)
}

/// Not the hash that divided the rows into partitions, or into parts at the level before. Those
/// rows all have the same rest there.
pub(super) fn part_hash(level: u64) -> RandomState {
    RandomState::with_seed(level + 1)
}

/// The rows of each part, `None` if it gets none. Equal keys are in the same part. Rows with
/// `is_null` match nothing and can be in any, so they don't all go to one.
pub(super) fn divide_rows(
    batch: &RecordBatch,
    keys: &[ArrayRef],
    random_state: &RandomState,
    part_keys: &mut [PartKeys],
    is_null: impl Fn(usize) -> bool,
) -> Result<Vec<Option<RecordBatch>>> {
    let mut hashes = vec![0; batch.num_rows()];
    create_hashes(keys, random_state, &mut hashes)?;
    let mut indices = vec![Vec::new(); PARTS];
    for (row, hash) in hashes.into_iter().enumerate() {
        let is_null = is_null(row);
        let part = (if is_null { row as u64 } else { hash } % PARTS as u64) as usize;
        indices[part].push(row as u32);
        if is_null {
            part_keys[part].nulls += 1;
        } else {
            part_keys[part].add(hash);
        }
    }
    let parts = indices.into_iter().map(|indices| {
        let rows = (!indices.is_empty()).then(|| UInt32Array::from(indices));
        Ok(rows
            .map(|rows| take_record_batch(batch, &rows))
            .transpose()?)
    });
    parts.collect()
}

/// Writes rows to a file for each part. Equal keys are in the same part. `buffer` counts the rows
/// that wait to be written.
async fn divide(
    mut rows: impl Stream<Item = Result<RecordBatch>> + Unpin,
    keys: &[Arc<dyn PhysicalExpr>],
    spills: &SpillManager,
    level: u64,
    null_equality: NullEquality,
    buffer: &MemoryReservation,
) -> Result<(Vec<Spilled>, Vec<PartKeys>)> {
    let random_state = part_hash(level);
    let mut parts = (0..PARTS)
        .map(|_| {
            let coalescer = BatchCoalescer::new(spills.schema().clone(), SPILL_BATCH_ROWS);
            Ok((coalescer, spills.create_in_progress_file("hash join")?))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut part_keys = vec![PartKeys::default(); PARTS];
    while let Some(batch) = rows.try_next().await? {
        let keys = keys
            .iter()
            .map(|key| key.evaluate(&batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        let is_null = |row| {
            null_equality == NullEquality::NullEqualsNothing
                && keys.iter().any(|key| key.is_null(row))
        };
        let divided = divide_rows(&batch, &keys, &random_state, &mut part_keys, is_null)?;
        for ((coalescer, _), rows) in parts.iter_mut().zip(divided) {
            if let Some(rows) = rows {
                // There is no way back when memory runs out here, so this doesn't ask for it.
                buffer.grow(rows.get_array_memory_size());
                coalescer.push_batch(rows)?;
            }
        }
        let is_full = buffer.size() >= SPILL_BUFFER_SIZE;
        for (coalescer, file) in &mut parts {
            if is_full {
                coalescer.finish_buffered_batch()?;
            }
            while let Some(batch) = coalescer.next_completed_batch() {
                file.append_batch(&batch)?;
            }
        }
        if is_full {
            buffer.free();
        }
    }
    let files = parts.into_iter().map(|(mut coalescer, mut file)| {
        coalescer.finish_buffered_batch()?;
        while let Some(batch) = coalescer.next_completed_batch() {
            file.append_batch(&batch)?;
        }
        file.finish()
    });
    let files = files.collect::<Result<Vec<_>>>();
    buffer.free();
    Ok((files?, part_keys))
}

pub(super) fn read_part(spills: &SpillManager, file: Spilled) -> Result<SendableRecordBatchStream> {
    match file {
        Some(file) => spills.read_spill_as_stream(file, None),
        None => Ok(Box::pin(RecordBatchStreamAdapter::new(
            spills.schema().clone(),
            futures::stream::empty(),
        ))),
    }
}

/// An input of a join that runs once.
struct Once {
    schema: SchemaRef,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

impl std::fmt::Debug for Once {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Once").finish_non_exhaustive()
    }
}

impl PartitionStream for Once {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut stream = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
        stream.take().unwrap_or_else(|| {
            let error = DataFusionError::Internal("A join input was read twice".to_string());
            let error = futures::stream::once(async { Err(error) });
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), error))
        })
    }
}

fn read_once(stream: SendableRecordBatchStream) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = stream.schema();
    let once = Once {
        schema: schema.clone(),
        stream: Mutex::new(Some(stream)),
    };
    let plan = StreamingTableExec::try_new(schema, vec![Arc::new(once)], None, [], false, None)?;
    Ok(Arc::new(plan))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::JoinType;
    use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::joins::utils::JoinFilter;
    use datafusion::prelude::SessionConfig;

    fn side(name: &str, keys: impl Iterator<Item = Option<i64>>) -> Arc<dyn ExecutionPlan> {
        let keys = keys.collect::<Vec<_>>();
        let batches = keys.chunks(1000).enumerate().map(|(n, keys)| {
            let rows = (0..keys.len()).map(|i| Some(format!("{:0>50}{}", n * 1000 + i, name)));
            let columns = [
                (
                    format!("{}_key", name),
                    Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef,
                    true,
                ),
                (
                    name.to_string(),
                    Arc::new(StringArray::from_iter(rows)) as ArrayRef,
                    true,
                ),
            ];
            RecordBatch::try_from_iter_with_nullable(columns).unwrap()
        });
        let batches = batches.collect::<Vec<_>>();
        let schema = batches[0].schema();
        let batches = futures::stream::iter(batches.into_iter().map(Ok));
        read_once(Box::pin(RecordBatchStreamAdapter::new(schema, batches))).unwrap()
    }

    fn join(join_type: JoinType, build_keys: i64, fetch: Option<usize>) -> Arc<dyn ExecutionPlan> {
        let nulls = NullEquality::NullEqualsNothing;
        join_with(join_type, build_keys, fetch, nulls, None)
    }

    /// On top of equal keys, the row of the left side has to come later than that of the right one.
    fn later_on_the_left() -> JoinFilter {
        let texts = ["l", "r"].map(|name| Field::new(name, DataType::Utf8, true));
        let text = |name, n| Arc::new(Column::new(name, n)) as Arc<dyn PhysicalExpr>;
        JoinFilter::new(
            Arc::new(BinaryExpr::new(text("l", 0), Operator::Gt, text("r", 1))),
            JoinFilter::build_column_indices(vec![1], vec![1]),
            Arc::new(Schema::new(texts.to_vec())),
        )
    }

    fn join_with(
        join_type: JoinType,
        build_keys: i64,
        fetch: Option<usize>,
        nulls: NullEquality,
        filter: Option<JoinFilter>,
    ) -> Arc<dyn ExecutionPlan> {
        // Some keys are NULL, and both sides have keys that the other lacks.
        let keys = |from: i64, keys: i64| {
            (0..20_000).map(move |i| (i % 200 != 0).then_some(from + i % keys))
        };
        let left = side("l", keys(0, build_keys));
        let right = side("r", keys(5000, 15_000));
        let on = vec![(
            Arc::new(Column::new("l_key", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("r_key", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let join = HashJoinExec::try_new(
            left,
            right,
            on,
            filter,
            &join_type,
            None,
            PartitionMode::Partitioned,
            nulls,
            false,
        )
        .unwrap();
        Arc::new(join.builder().with_fetch(fetch).build().unwrap())
    }

    async fn run(plan: &dyn ExecutionPlan, memory: usize) -> Result<Vec<RecordBatch>> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(memory)))
            .build_arc()?;
        let context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(1000))
            .with_runtime(runtime.clone());
        let batches = plan.execute(0, Arc::new(context))?.try_collect().await?;
        assert_eq!(runtime.memory_pool.reserved(), 0);
        Ok(batches)
    }

    fn sorted(batches: &[RecordBatch]) -> Vec<String> {
        let text = pretty_format_batches(batches).unwrap().to_string();
        let mut lines = text.lines().map(str::to_string).collect::<Vec<_>>();
        lines.sort();
        lines
    }

    fn spilled_files(plan: &SpillingJoinExec) -> usize {
        plan.metrics().unwrap().spill_count().unwrap_or(0)
    }

    #[tokio::test]
    async fn all_join_types_spill() {
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftAnti,
            JoinType::RightAnti,
            JoinType::LeftMark,
            JoinType::RightMark,
        ] {
            let memory = [(usize::MAX, false), (1 << 20, true), (100 << 10, true)];
            for (nulls, filter, memory) in [
                (NullEquality::NullEqualsNothing, None, &memory[..]),
                (NullEquality::NullEqualsNull, None, &memory[1..2]),
                (
                    NullEquality::NullEqualsNothing,
                    Some(later_on_the_left()),
                    &memory[1..2],
                ),
            ] {
                let name = format!("{} {:?} {}", join_type, nulls, filter.is_some());
                let join = || join_with(join_type, 15_000, None, nulls, filter.clone());
                let expected = sorted(&run(join().as_ref(), usize::MAX).await.unwrap());
                for &(memory, spills) in memory {
                    let plan = SpillingJoinExec::try_new(join()).unwrap();
                    let actual = sorted(&run(&plan, memory).await.unwrap());
                    assert!(actual == expected, "{} with {}", name, memory);
                    assert_eq!(spilled_files(&plan) > 0, spills, "{}", memory);
                    // Parts that don't fit are divided again.
                    assert_eq!(spilled_files(&plan) > 2 * PARTS, memory < 1 << 20);
                }
            }
        }
    }

    #[tokio::test]
    async fn limits_the_whole_partition() {
        let plan = SpillingJoinExec::try_new(join(JoinType::Inner, 15_000, Some(10))).unwrap();
        let batches = run(&plan, 1 << 20).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 10);
        assert!(spilled_files(&plan) > 0);
    }

    #[tokio::test]
    async fn one_key_can_not_be_divided() {
        let plan = SpillingJoinExec::try_new(join(JoinType::LeftSemi, 1, None)).unwrap();
        let error = run(&plan, 1 << 20).await.unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        assert!(error.to_string().contains("same key"), "{}", error);
    }

    #[tokio::test]
    async fn one_key_can_use_all_free_memory() {
        let pool = Arc::new(FairSpillPool::new(16 << 20)) as Arc<dyn MemoryPool>;
        let idle = (0..15).map(|n| MemoryConsumer::new(format!("idle {}", n)).with_can_spill(true));
        let _idle = idle.map(|c| c.register(&pool)).collect::<Vec<_>>();
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(pool).build_arc();
        let context = TaskContext::default().with_runtime(runtime.unwrap());
        let plan = SpillingJoinExec::try_new(join(JoinType::LeftSemi, 1, None)).unwrap();
        let joined = plan.execute(0, Arc::new(context)).unwrap();
        joined.try_collect::<Vec<_>>().await.unwrap();
        assert!(spilled_files(&plan) > 0);
        // Dividing the rows of the key again would only write them again.
        assert!(spilled_files(&plan) <= 2 * PARTS);
    }

    #[test]
    fn only_partitioned_joins_are_supported() {
        let plan = join(JoinType::Inner, 1, None);
        assert!(SpillingJoinExec::supports(plan.as_ref()));
        let join = plan.downcast_ref::<HashJoinExec>().unwrap().builder();
        let collected = join.with_partition_mode(PartitionMode::CollectLeft).build();
        assert!(!SpillingJoinExec::supports(&collected.unwrap()));
    }

    #[test]
    fn joins_that_keep_an_order_are_not_divided() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let key = Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>;
        let supports = |is_ordered: bool, join_type, null_aware| {
            let order = PhysicalSortExpr::new_default(key.clone());
            let order = is_ordered.then(|| LexOrdering::from([order]));
            let side = |order: Option<LexOrdering>| {
                let plan =
                    StreamingTableExec::try_new(schema.clone(), vec![], None, order, false, None);
                Arc::new(plan.unwrap()) as Arc<dyn ExecutionPlan>
            };
            let join = HashJoinExec::try_new(
                side(None),
                side(order),
                vec![(key.clone(), key.clone())],
                None,
                &join_type,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                null_aware,
            );
            SpillingJoinExec::supports(&join.unwrap())
        };
        assert!(supports(false, JoinType::Inner, false));
        assert!(!supports(true, JoinType::Inner, false));
        assert!(supports(false, JoinType::LeftAnti, false));
        assert!(!supports(false, JoinType::LeftAnti, true));
    }
}
