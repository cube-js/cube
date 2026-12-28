//! GROUP BY of more groups than fit in memory.

use crate::iceberg::spilling_join::{
    divide_rows, part_hash, read_part, PartKeys, Spilled, MAX_LEVEL, PARTS,
};
use async_stream::try_stream;
use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::hash_utils::RandomState;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::Statistics;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::{GroupsAccumulatorAdapter, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::aggregates::{
    aggregate_expressions, evaluate_group_by, AggregateExec, AggregateInputMode, AggregateMode,
    AggregateOutputMode, PhysicalGroupBy,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PlanProperties,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::fmt::Formatter;
use std::ops::Range;
use std::sync::Arc;

/// More chunks take less memory, but functions may move all groups that are left after each.
const MAX_CHUNKS: usize = 8;

#[derive(Debug, Clone, Copy)]
struct Sizes {
    /// A table of this size is always kept, so that a full pool can't make a query divide its
    /// groups until nothing is left of them.
    min_table: usize,
    /// Groups leave a table in chunks of about this size, because some functions copy them.
    chunk: usize,
    /// Results with long values have fewer rows than others.
    result_batch: usize,
}

const SIZES: Sizes = Sizes {
    min_table: 8 << 20,
    chunk: 64 << 20,
    result_batch: 16 << 20,
};

/// Lets the last step of each GROUP BY use the disk in a way that works with long values.
#[derive(Debug)]
pub struct SpillingAggregates;

impl PhysicalOptimizerRule for SpillingAggregates {
    fn name(&self) -> &str {
        "SpillingAggregates"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if !SpillingAggregateExec::supports(plan.as_ref()) {
                return Ok(Transformed::no(plan));
            }
            let plan = SpillingAggregateExec::try_new(plan)?;
            Ok(Transformed::yes(Arc::new(plan) as _))
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Runs a GROUP BY. Groups that don't fit in memory go to disk, divided by their keys. DataFusion
/// sorts and merges them instead, which needs memory for thousands of rows of every file at once.
#[derive(Debug)]
pub struct SpillingAggregateExec {
    /// Describes the aggregation. This step reads its input and does its work.
    aggregate: Arc<dyn ExecutionPlan>,
    sizes: Sizes,
    metrics: ExecutionPlanMetricsSet,
}

impl SpillingAggregateExec {
    pub fn try_new(aggregate: Arc<dyn ExecutionPlan>) -> Result<Self> {
        if !Self::supports(aggregate.as_ref()) {
            return Err(DataFusionError::Internal(format!(
                "SpillingAggregateExec can't run {}",
                aggregate.name()
            )));
        }
        Ok(Self {
            aggregate,
            sizes: SIZES,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Steps before the last one pass on what they have when memory runs out. Those with ordered
    /// input or a limit hold few groups.
    pub fn supports(plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<AggregateExec>().is_some_and(|plan| {
            let grouping = plan.group_expr();
            plan.mode().output_mode() == AggregateOutputMode::Final
                && *plan.input_order_mode() == InputOrderMode::Linear
                && plan.properties().output_ordering().is_none()
                && plan.limit_options().is_none()
                && !grouping.is_empty()
                && grouping.is_single()
        })
    }
}

impl DisplayAs for SpillingAggregateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SpillingAggregateExec")
    }
}

impl ExecutionPlan for SpillingAggregateExec {
    fn name(&self) -> &str {
        "SpillingAggregateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.aggregate.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.aggregate]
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
            // The planner may have turned it into one that doesn't need this step.
            (Some(plan), true) if !Self::supports(plan.as_ref()) => Ok(plan),
            (Some(plan), true) => Ok(Arc::new(Self::try_new(plan)?)),
            _ => Err(DataFusionError::Internal(
                "SpillingAggregateExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(aggregate) = self.aggregate.downcast_ref::<AggregateExec>() else {
            return self.aggregate.execute(partition, context);
        };
        let input = aggregate.input().execute(partition, context.clone())?;
        let grouping = Grouping {
            steps: Steps::of_input(aggregate)?,
            later_steps: Steps::of_states(aggregate)?,
            result: self.schema(),
            sizes: self.sizes,
            metrics: BaselineMetrics::new(&self.metrics, partition),
            spills: SpillMetrics::new(&self.metrics, partition),
            context,
            partition,
        };
        let results = Arc::new(grouping).run(input, 0);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            results,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let aggregated = input_stats.first().cloned();
        Ok(aggregated.unwrap_or_else(|| Arc::new(Statistics::new_unknown(&self.schema()))))
    }
}

/// How to aggregate rows of one form.
struct Steps {
    group_by: PhysicalGroupBy,
    keys: SchemaRef,
    /// The keys, and what the functions know about each group.
    states: SchemaRef,
    functions: Vec<Function>,
    /// Whether the rows are such states.
    are_states: bool,
}

struct Function {
    function: Arc<AggregateFunctionExpr>,
    arguments: Vec<Arc<dyn PhysicalExpr>>,
    filter: Option<Arc<dyn PhysicalExpr>>,
}

impl Steps {
    fn of_input(plan: &AggregateExec) -> Result<Self> {
        let group_by = plan.group_expr().clone();
        let keys = group_by.group_schema(&plan.input().schema())?;
        let mut states = keys.fields().iter().cloned().collect::<Vec<_>>();
        for function in plan.aggr_expr() {
            states.extend(function.state_fields()?);
        }
        let states = Arc::new(Schema::new(states));
        let are_states = plan.mode().input_mode() == AggregateInputMode::Partial;
        Self::new(plan, plan.mode(), group_by, states, are_states)
    }

    /// Continues with what was written to disk.
    fn of_states(plan: &AggregateExec) -> Result<Self> {
        let states = Self::of_input(plan)?.states;
        let group_by = plan.group_expr().as_final();
        Self::new(plan, &AggregateMode::Final, group_by, states, true)
    }

    fn new(
        plan: &AggregateExec,
        mode: &AggregateMode,
        group_by: PhysicalGroupBy,
        states: SchemaRef,
        are_states: bool,
    ) -> Result<Self> {
        let count = group_by.num_group_exprs();
        let arguments = aggregate_expressions(plan.aggr_expr(), mode, count)?;
        let functions = plan.aggr_expr().iter().zip(arguments);
        let functions = functions.zip(plan.filter_expr());
        let functions = functions.map(|((function, arguments), filter)| Function {
            function: function.clone(),
            arguments,
            // States are only of the rows that passed it.
            filter: filter.clone().filter(|_| !are_states),
        });
        Ok(Self {
            keys: Arc::new(states.project(&(0..count).collect::<Vec<_>>())?),
            functions: functions.collect(),
            group_by,
            states,
            are_states,
        })
    }
}

/// Groups of rows in memory.
struct Table<'a> {
    steps: &'a Steps,
    keys: Box<dyn GroupValues>,
    /// One for each function.
    groups: Vec<Box<dyn GroupsAccumulator>>,
    /// The group of each row of a batch.
    indices: Vec<usize>,
}

impl<'a> Table<'a> {
    fn new(steps: &'a Steps) -> Result<Self> {
        let groups = steps.functions.iter().map(|f| {
            let function = f.function.clone();
            if function.groups_accumulator_supported() {
                function.create_groups_accumulator()
            } else {
                let group = move || function.create_accumulator();
                Ok(Box::new(GroupsAccumulatorAdapter::new(group)) as _)
            }
        });
        Ok(Self {
            keys: new_group_values(steps.keys.clone(), &GroupOrdering::None)?,
            groups: groups.collect::<Result<_>>()?,
            indices: Vec::new(),
            steps,
        })
    }

    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let evaluate = |e: &Arc<dyn PhysicalExpr>| e.evaluate(batch)?.into_array(batch.num_rows());
        for keys in evaluate_group_by(&self.steps.group_by, batch)? {
            self.keys.intern(&keys, &mut self.indices)?;
            let count = self.keys.len();
            for (groups, function) in self.groups.iter_mut().zip(&self.steps.functions) {
                let values = function.arguments.iter().map(evaluate);
                let values = values.collect::<Result<Vec<_>>>()?;
                if self.steps.are_states {
                    groups.merge_batch(&values, &self.indices, count)?;
                } else {
                    let filter = function.filter.as_ref().map(evaluate).transpose()?;
                    let filter = filter.as_ref().map(|filter| filter.as_boolean());
                    groups.update_batch(&values, &self.indices, filter, count)?;
                }
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        let groups = self.groups.iter().map(|g| g.size()).sum::<usize>();
        self.keys.size() + groups + self.indices.capacity() * size_of::<usize>()
    }

    fn into_chunks(mut self, chunk_size: usize) -> Result<Chunks> {
        let rows = self.keys.len();
        let chunks = (self.size() / chunk_size).clamp(1, MAX_CHUNKS);
        Ok(Chunks {
            keys: self.keys.emit(EmitTo::All)?,
            groups: self.groups,
            chunk_rows: rows.div_ceil(chunks).max(1),
            rows: 0..rows,
        })
    }
}

/// Takes the groups out of a table.
struct Chunks {
    keys: Vec<ArrayRef>,
    groups: Vec<Box<dyn GroupsAccumulator>>,
    chunk_rows: usize,
    /// Those that are left.
    rows: Range<usize>,
}

impl Chunks {
    /// `None` after the last one.
    fn next(
        &mut self,
        schema: &SchemaRef,
        columns: impl Fn(&mut dyn GroupsAccumulator, EmitTo) -> Result<Vec<ArrayRef>>,
    ) -> Result<Option<RecordBatch>> {
        if self.rows.is_empty() {
            return Ok(None);
        }
        let start = self.rows.start;
        let count = self.chunk_rows.min(self.rows.len());
        self.rows.start += count;
        let emitted = if self.rows.is_empty() {
            EmitTo::All
        } else {
            EmitTo::First(count)
        };
        let keys = self.keys.iter().map(|keys| keys.slice(start, count));
        let mut chunk = keys.collect::<Vec<_>>();
        for groups in &mut self.groups {
            chunk.extend(columns(groups.as_mut(), emitted)?);
        }
        Ok(Some(RecordBatch::try_new(schema.clone(), chunk)?))
    }

    fn next_states(&mut self, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        self.next(schema, |groups, emitted| groups.state(emitted))
    }

    fn next_results(&mut self, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        self.next(schema, |groups, emitted| {
            Ok(vec![groups.evaluate(emitted)?])
        })
    }

    fn size(&self) -> usize {
        array_size(&self.keys) + self.groups.iter().map(|g| g.size()).sum::<usize>()
    }
}

fn array_size(arrays: &[ArrayRef]) -> usize {
    arrays.iter().map(|a| a.get_array_memory_size()).sum()
}

/// Aggregates one partition.
struct Grouping {
    steps: Steps,
    later_steps: Steps,
    result: SchemaRef,
    sizes: Sizes,
    metrics: BaselineMetrics,
    spills: SpillMetrics,
    context: Arc<TaskContext>,
    partition: usize,
}

impl Grouping {
    fn run(
        self: Arc<Self>,
        mut input: SendableRecordBatchStream,
        level: u64,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let results = try_stream! {
            let steps = if level == 0 { &self.steps } else { &self.later_steps };
            let compute = self.metrics.elapsed_compute();
            let reservation = MemoryConsumer::new(format!("GroupBy[{}]", self.partition))
                // The last level can use all that is free, not only a share of it.
                .with_can_spill(level < MAX_LEVEL)
                .register(self.context.memory_pool());
            let mut table = Table::new(steps)?;
            let mut parts = None;
            while let Some(batch) = input.try_next().await? {
                let _timer = compute.timer();
                table.add(&batch)?;
                if !self.fits(&reservation, table.size(), level)? {
                    let parts = match &mut parts {
                        Some(parts) => parts,
                        None => parts.insert(self.parts(level)?),
                    };
                    parts.write(std::mem::replace(&mut table, Table::new(steps)?))?;
                    reservation.free();
                }
            }
            drop(input);

            if let Some(mut parts) = parts {
                let timer = compute.timer();
                parts.write(table)?;
                // The pool would keep a share for it while the parts run.
                drop(reservation);
                let spills = parts.spills.clone();
                let parts = parts.finish()?;
                drop(timer);
                for (file, keys) in parts {
                    let level = if keys.can_be_divided() { level + 1 } else { MAX_LEVEL };
                    let mut results = self.clone().run(read_part(&spills, file)?, level);
                    while let Some(batch) = results.try_next().await? {
                        yield batch;
                    }
                }
                return;
            }

            let timer = compute.timer();
            let mut chunks = table.into_chunks(self.sizes.chunk)?;
            let all_rows = chunks.rows.len();
            let key_size = array_size(&chunks.keys) / all_rows.max(1);
            drop(timer);
            loop {
                let timer = compute.timer();
                let chunk = chunks.next_results(&self.result)?;
                drop(timer);
                let Some(chunk) = chunk else {
                    break;
                };
                // The keys are slices of those that `chunks` keeps.
                let values = array_size(&chunk.columns()[chunks.keys.len()..]);
                reservation.resize(chunks.size() + values);
                let row_size = key_size + values / chunk.num_rows();
                let rows = (self.sizes.result_batch / row_size.max(1))
                    .clamp(1, self.context.session_config().batch_size());
                for start in (0..chunk.num_rows()).step_by(rows) {
                    let timer = compute.timer();
                    let rows = start..(start + rows).min(chunk.num_rows());
                    let batch = if rows.len() == all_rows {
                        chunk.clone()
                    } else {
                        copy_rows(&chunk, rows)?
                    };
                    drop(timer);
                    self.metrics.record_output(batch.num_rows());
                    yield batch;
                }
            }
        };
        results.boxed()
    }

    /// Whether the table can stay in memory.
    fn fits(&self, reservation: &MemoryReservation, size: usize, level: u64) -> Result<bool> {
        match reservation.try_resize(size) {
            Ok(()) => Ok(true),
            Err(DataFusionError::ResourcesExhausted(_)) if size <= self.sizes.min_table => {
                reservation.resize(size);
                Ok(true)
            }
            Err(DataFusionError::ResourcesExhausted(e)) if level == MAX_LEVEL => {
                Err(DataFusionError::ResourcesExhausted(format!(
                    "A part of a GROUP BY doesn't fit in memory and can't be divided further. A group may hold many values, or other queries use the memory: {}",
                    e
                )))
            }
            Err(DataFusionError::ResourcesExhausted(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn parts(&self, level: u64) -> Result<Parts> {
        let compression = self.context.session_config().spill_compression();
        let states = self.steps.states.clone();
        let spills = SpillManager::new(self.context.runtime_env(), self.spills.clone(), states)
            .with_compression_type(compression);
        let writers = (0..PARTS).map(|_| {
            let mut file = spills.create_in_progress_file("group by")?;
            Ok(Box::new(move |rows: Option<&RecordBatch>| match rows {
                Some(rows) => file.append_batch(rows).map(|_| None),
                None => file.finish(),
            }) as PartWriter)
        });
        Ok(Parts {
            writers: writers.collect::<Result<_>>()?,
            keys: vec![PartKeys::default(); PARTS],
            key_columns: self.steps.keys.fields().len(),
            random_state: part_hash(level),
            spills,
            chunk_size: self.sizes.chunk,
        })
    }
}

/// Rows that don't share memory with others, which steps after this one would count for each batch.
fn copy_rows(chunk: &RecordBatch, rows: Range<usize>) -> Result<RecordBatch> {
    let rows = UInt32Array::from_iter_values(rows.start as u32..rows.end as u32);
    let rows = take_record_batch(chunk, &rows)?;
    // Copies of views still refer to all text of the chunk.
    let columns = rows
        .columns()
        .iter()
        .map(|column| match column.data_type() {
            DataType::Utf8View => Arc::new(column.as_string_view().gc()) as ArrayRef,
            DataType::BinaryView => Arc::new(column.as_binary_view().gc()),
            _ => column.clone(),
        });
    Ok(RecordBatch::try_new(rows.schema(), columns.collect())?)
}

/// Appends rows to a file, or finishes it. DataFusion doesn't export the type of an open file.
type PartWriter = Box<dyn FnMut(Option<&RecordBatch>) -> Result<Spilled> + Send>;

/// Groups on disk. All states of a group are in the same part.
struct Parts {
    writers: Vec<PartWriter>,
    keys: Vec<PartKeys>,
    key_columns: usize,
    random_state: RandomState,
    spills: SpillManager,
    chunk_size: usize,
}

impl Parts {
    fn write(&mut self, table: Table) -> Result<()> {
        let mut chunks = table.into_chunks(self.chunk_size)?;
        while let Some(states) = chunks.next_states(self.spills.schema())? {
            let keys = &states.columns()[..self.key_columns];
            // A NULL key is a group like any other.
            let divided =
                divide_rows(&states, keys, &self.random_state, &mut self.keys, |_| false)?;
            for (write, rows) in self.writers.iter_mut().zip(divided) {
                if let Some(rows) = rows {
                    write(Some(&rows))?;
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Vec<(Spilled, PartKeys)>> {
        let files = self.writers.into_iter().map(|mut write| write(None));
        let parts = files.zip(self.keys).map(|(file, keys)| Ok((file?, keys)));
        let parts = parts.filter(|part| !matches!(part, Ok((None, _))));
        parts.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::memory_pool::SharedPool;
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray, StringViewArray};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::MemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::functions_aggregate::any_value::any_value_udaf;
    use datafusion::functions_aggregate::array_agg::array_agg_udaf;
    use datafusion::functions_aggregate::average::avg_udaf;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::functions_aggregate::min_max::max_udaf;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::{AggregateUDF, Operator};
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
    use datafusion::physical_plan::aggregates::LimitOptions;
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::prelude::SessionConfig;

    const ROWS: i64 = 10_000;
    const UNLIMITED: usize = 1 << 40;

    /// Every group of `n` has two rows, which are far apart. Some keys are NULL.
    fn rows() -> Arc<dyn ExecutionPlan> {
        let batches = (0..ROWS).collect::<Vec<_>>();
        let batches = batches.chunks(1000).map(|rows| {
            let n = rows.iter().map(|n| n % (ROWS / 2));
            let texts = n.clone().map(|n| format!("{:0>200}", n));
            let views = StringViewArray::from_iter_values(texts.clone());
            let columns = [
                ("view", Arc::new(views) as ArrayRef),
                ("one", Arc::new(Int64Array::from(vec![1; 1000])) as ArrayRef),
                (
                    "n",
                    Arc::new(
                        n.map(|n| (n % 500 != 0).then_some(n))
                            .collect::<Int64Array>(),
                    ),
                ),
                ("text", Arc::new(StringArray::from_iter_values(texts))),
                ("row", Arc::new(Int64Array::from(rows.to_vec()))),
                (
                    "float",
                    Arc::new(
                        rows.iter()
                            .map(|row| Some(*row as f64))
                            .collect::<Float64Array>(),
                    ),
                ),
            ];
            RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true))).unwrap()
        });
        let batches = batches.collect::<Vec<_>>();
        let schema = batches[0].schema();
        MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap()
    }

    fn aggregate(
        mode: AggregateMode,
        keys: &[&str],
        functions: &[(Arc<AggregateUDF>, &str)],
        is_filtered: bool,
    ) -> Arc<dyn ExecutionPlan> {
        let rows = rows();
        let schema = rows.schema();
        let keys = keys
            .iter()
            .map(|k| (col(k, &schema).unwrap(), k.to_string()));
        let keys = PhysicalGroupBy::new_single(keys.collect());
        let functions = functions.iter().map(|(function, column)| {
            let argument = col(column, &schema).unwrap();
            let function = AggregateExprBuilder::new(function.clone(), vec![argument])
                .schema(schema.clone())
                .alias(format!("{}({})", function.name(), column));
            Arc::new(function.build().unwrap())
        });
        let functions = functions.collect::<Vec<_>>();
        let filter = is_filtered.then(|| {
            let row = col("row", &schema).unwrap();
            Arc::new(BinaryExpr::new(row, Operator::Gt, lit(5000i64))) as Arc<dyn PhysicalExpr>
        });
        let filters = vec![filter; functions.len()];
        let step = |mode, keys, filters, input| {
            let functions = functions.clone();
            let plan =
                AggregateExec::try_new(mode, keys, functions, filters, input, schema.clone());
            Arc::new(plan.unwrap())
        };
        if mode.input_mode() == AggregateInputMode::Raw {
            return step(mode, keys, filters, rows);
        }
        let last_keys = keys.as_final();
        let partial = step(AggregateMode::Partial, keys, filters.clone(), rows);
        step(mode, last_keys, filters, partial)
    }

    async fn run(plan: &dyn ExecutionPlan, memory: usize) -> Result<Vec<RecordBatch>> {
        let pool = Arc::new(SharedPool::new(memory)) as Arc<dyn MemoryPool>;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .build_arc()?;
        let context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(1000))
            .with_runtime(runtime);
        let batches = plan.execute(0, Arc::new(context))?.try_collect().await;
        assert_eq!(pool.reserved(), 0);
        batches
    }

    fn sorted(batches: &[RecordBatch]) -> Vec<String> {
        let text = pretty_format_batches(batches).unwrap().to_string();
        let mut lines = text.lines().map(str::to_string).collect::<Vec<_>>();
        lines.sort();
        lines
    }

    fn spilling(plan: Arc<dyn ExecutionPlan>) -> SpillingAggregateExec {
        let mut plan = SpillingAggregateExec::try_new(plan).unwrap();
        plan.sizes.min_table = 0;
        plan
    }

    fn spilled_files(plan: &SpillingAggregateExec) -> usize {
        plan.metrics().unwrap().spill_count().unwrap_or(0)
    }

    #[tokio::test]
    async fn groups_can_be_larger_than_memory() {
        let functions = [
            (any_value_udaf(), "text"),
            (max_udaf(), "text"),
            (sum_udaf(), "row"),
            (count_udaf(), "row"),
            (avg_udaf(), "float"),
        ];
        for (mode, is_filtered) in [
            (AggregateMode::Single, false),
            (AggregateMode::Single, true),
            (AggregateMode::FinalPartitioned, true),
        ] {
            for keys in [&["n"][..], &["text"], &["view", "n"]] {
                for functions in [&functions[..], &[]] {
                    let name = format!("{:?} {:?} {}", mode, keys, functions.len());
                    let plan = || aggregate(mode, keys, functions, is_filtered);
                    let expected = sorted(&run(plan().as_ref(), UNLIMITED).await.unwrap());
                    let is_small = keys == ["n"] && functions.is_empty();
                    for memory in [UNLIMITED, 800 << 10, 50 << 10] {
                        let is_tight = memory == 50 << 10;
                        let spills = is_tight || memory < UNLIMITED && !is_small;
                        let plan = spilling(plan());
                        let actual = run(&plan, memory).await.unwrap();
                        assert!(actual.iter().all(|batch| batch.num_rows() <= 1000));
                        let rows = plan.metrics().unwrap().output_rows().unwrap();
                        assert_eq!(rows, actual.iter().map(|b| b.num_rows()).sum::<usize>());
                        assert!(sorted(&actual) == expected, "{} with {}", name, memory);
                        assert_eq!(spilled_files(&plan) > 0, spills, "{} {}", name, memory);
                        // Parts that don't fit are divided again.
                        let is_divided_again = spilled_files(&plan) > PARTS;
                        assert_eq!(is_divided_again, is_tight && !is_small, "{}", name);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn a_group_can_not_be_divided() {
        let functions = [(array_agg_udaf(), "text")];
        let plan = spilling(aggregate(
            AggregateMode::Single,
            &["one"],
            &functions,
            false,
        ));
        let error = run(&plan, 1 << 20).await.unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        assert!(error.to_string().contains("many values"), "{}", error);
        // Dividing the only group again would only write it again.
        assert_eq!(spilled_files(&plan), 1);
    }

    #[tokio::test]
    async fn small_tables_do_not_depend_on_others() {
        let functions = [(max_udaf(), "text")];
        let plan = aggregate(AggregateMode::Single, &["n"], &functions, false);
        let plan = SpillingAggregateExec::try_new(plan).unwrap();
        run(&plan, 1).await.unwrap();
        assert_eq!(spilled_files(&plan), 0);
    }

    #[tokio::test]
    async fn results_do_not_share_memory() {
        for (key, function) in [("n", (max_udaf(), "text")), ("view", (count_udaf(), "row"))] {
            let plan = spilling(aggregate(AggregateMode::Single, &[key], &[function], false));
            let batches = run(&plan, UNLIMITED).await.unwrap();
            assert!(batches.len() > 1);
            for batch in batches {
                assert!(batch.get_array_memory_size() < 1000 * 300, "{}", key);
            }
        }
    }

    #[tokio::test]
    async fn keys_of_results_are_counted_once() {
        // 5000 keys of 200 bytes.
        const KEYS: usize = 1_000_000;
        let functions = [(count_udaf(), "row")];
        let single = AggregateMode::Single;
        for chunk in [KEYS / 5, UNLIMITED] {
            let mut plan = spilling(aggregate(single, &["text"], &functions, false));
            plan.sizes.chunk = chunk;
            plan.sizes.result_batch = KEYS / 10;
            let pool = Arc::new(SharedPool::new(UNLIMITED)) as Arc<dyn MemoryPool>;
            let runtime = RuntimeEnvBuilder::new().with_memory_pool(pool.clone());
            let context = TaskContext::default().with_runtime(runtime.build_arc().unwrap());
            let mut results = plan.execute(0, Arc::new(context)).unwrap();
            let mut batches = 0;
            while let Some(batch) = results.try_next().await.unwrap() {
                batches += 1;
                assert!(pool.reserved() < KEYS * 3 / 2, "{}", pool.reserved());
                assert!(batch.get_array_memory_size() < KEYS / 5);
            }
            assert!((10..=20).contains(&batches), "{}", batches);
        }
    }

    #[test]
    fn has_the_statistics_of_the_aggregation() {
        let plan = aggregate(AggregateMode::Single, &["n"], &[], false);
        let statistics = |plan: &dyn ExecutionPlan| {
            let context = StatisticsContext::new();
            context.compute(plan, &StatisticsArgs::new()).unwrap()
        };
        let expected = statistics(plan.as_ref());
        assert_ne!(expected.num_rows, Precision::Absent);
        assert_eq!(statistics(&spilling(plan)), expected);
    }

    #[test]
    fn only_last_steps_with_groups_are_supported() {
        let functions = [(max_udaf(), "text")];
        let supports = |mode, keys: &[&str]| {
            SpillingAggregateExec::supports(aggregate(mode, keys, &functions, false).as_ref())
        };
        assert!(supports(AggregateMode::Single, &["n"]));
        assert!(supports(AggregateMode::FinalPartitioned, &["n"]));
        assert!(!supports(AggregateMode::Single, &[]));
        let last = aggregate(AggregateMode::Final, &["n"], &functions, false);
        assert!(!SpillingAggregateExec::supports(
            last.children()[0].as_ref()
        ));
        let last = last.downcast_ref::<AggregateExec>().unwrap().clone();
        let limited = last.with_limit_options(Some(LimitOptions::new(10)));
        assert!(!SpillingAggregateExec::supports(&limited));
    }
}
