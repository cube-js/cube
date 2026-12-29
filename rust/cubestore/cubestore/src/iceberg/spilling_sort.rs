//! Sorts of rows that may be long. DataFusion sorts and merges in batches of a number of rows,
//! whatever their size, and fails if some batches of long rows don't fit in memory.

use crate::iceberg::spilling_aggregate::compact_views;
use crate::iceberg::step_wrapper::{child_statistics, WrappedStep};
use async_stream::try_stream;
use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, OffsetSizeTrait, RecordBatch};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Statistics;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryReservation, UnboundedMemoryPool,
};
use datafusion::execution::spill_file::SpillFile;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::sorts::sort::{sort_batch, SortExec};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder;
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::stream::BoxStream;
use futures::{stream, Stream, StreamExt, TryStreamExt};
use std::collections::VecDeque;
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Files that are merged at once, if there is memory for that many.
const MAX_FILES: usize = 128;
/// A batch to merge is in memory up to this many times: as rows, as keys to compare and as the
/// next one, which is read ahead.
const COPIES_OF_BATCH: usize = 3;

/// Merging fewer rows at once is slow.
const MIN_ROWS: usize = 64;

/// Sorts with a smaller limit always keep their rows in memory.
const MAX_ROWS_IN_MEMORY: usize = 1000;

#[derive(Debug, Clone, Copy)]
struct Sizes {
    /// This much is always sorted in memory, so that a full pool can't lead to tiny files.
    min_memory: usize,
    /// Rows are collected up to this size before they are sorted.
    run: usize,
    /// Batches in files. The smaller they are, the more files can be merged at once.
    file_batch: usize,
    /// Results with long rows have fewer rows than others.
    result_batch: usize,
    /// All files that a partition reads. Steps after the sort need memory while it reads them.
    read: usize,
}

impl Sizes {
    /// With little memory they are smaller, so that some steps and partitions fit in it.
    fn of(limit: MemoryLimit, partitions: usize) -> Self {
        let limit = match limit {
            MemoryLimit::Finite(limit) => limit,
            _ => usize::MAX,
        };
        Self {
            min_memory: (limit / 16).min(8 << 20),
            run: 1 << 20,
            file_batch: (limit / 256).min(1 << 20),
            result_batch: (limit / 64).min(4 << 20),
            read: limit / 2 / partitions.max(1),
        }
    }
}

/// Lets sorts use the disk in a way that works with long rows.
#[derive(Debug)]
pub struct SpillingSorts;

impl PhysicalOptimizerRule for SpillingSorts {
    fn name(&self) -> &str {
        "SpillingSorts"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        SpillingSortExec::wrap_all(plan)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Runs a sort, or a merge of sorted partitions, with batches that are limited by their size.
#[derive(Debug)]
pub struct SpillingSortExec {
    /// Describes the sort or merge. This step reads its input and does its work.
    sort: Arc<dyn ExecutionPlan>,
    /// Only tests set them.
    sizes: Option<Sizes>,
    metrics: ExecutionPlanMetricsSet,
}

impl WrappedStep for SpillingSortExec {
    const NAME: &'static str = "SpillingSortExec";

    /// Rows of numbers are never long.
    fn supports(plan: &dyn ExecutionPlan) -> bool {
        let is_supported = if let Some(sort) = plan.downcast_ref::<SortExec>() {
            sort.fetch().is_none_or(|rows| rows > MAX_ROWS_IN_MEMORY)
        } else if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
            merge.input().output_partitioning().partition_count() > 1
        } else {
            false
        };
        is_supported && can_be_long(&plan.schema())
    }

    fn wrap(sort: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            sort,
            sizes: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl SpillingSortExec {
    fn sizes(&self, context: &TaskContext) -> Sizes {
        let partitions = self.properties().partitioning.partition_count();
        let limit = context.memory_pool().memory_limit();
        self.sizes.unwrap_or_else(|| Sizes::of(limit, partitions))
    }

    fn sort(
        &self,
        sort: &SortExec,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let ordering = sort.input().equivalence_properties();
        if ordering.ordering_satisfy(sort.expr().clone())? {
            // DataFusion returns the rows as they come. A limit would end before all are read.
            let metrics = BaselineMetrics::new(&self.metrics, partition);
            let rows = self.sort.execute(partition, context)?;
            let rows = rows.inspect_ok(move |b| metrics.record_output(b.num_rows()));
            return Ok(rows.boxed());
        }
        let sizes = self.sizes(&context);
        let input = sort.input().execute(partition, context.clone())?;
        let spills = SpillMetrics::new(&self.metrics, partition);
        let spills = SpillManager::new(context.runtime_env(), spills, self.schema())
            .with_compression_type(context.session_config().spill_compression())
            .with_batch_read_buffer_capacity(1);
        let sorting = Sorting {
            merge: Merge {
                order: sort.expr().clone(),
                schema: self.schema(),
                fetch: sort.fetch(),
                batch_size: context.session_config().batch_size(),
                result_size: sizes.result_batch,
            },
            sizes,
            metrics: BaselineMetrics::new(&self.metrics, partition),
            reservation: MemoryConsumer::new(format!("Sort[{}]", partition))
                .with_can_spill(true)
                .register(context.memory_pool()),
            spills,
            cutoff: None,
        };
        match sort.fetch() {
            Some(fetch) => self.sort_first(fetch, sorting, input, partition, context),
            None => Ok(sorting.run(input)),
        }
    }

    /// DataFusion's sort with a limit is faster, but needs memory for all rows that it returns, and
    /// for as many that it no longer needs. So it only gets rows while any of them would fit. If more
    /// follow, the disk is used for its results and them.
    fn sort_first(
        &self,
        fetch: usize,
        sorting: Sorting,
        mut input: SendableRecordBatchStream,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let source = self.sort.children()[0].clone();
        let schema = source.schema();
        let max_size = sorting.sizes.read / 2;
        let rest = Arc::new(Mutex::new(None));
        let rest_of_input = rest.clone();
        let fitting = try_stream! {
            let mut lengths = RowLengths::default();
            while let Some(batch) = input.try_next().await? {
                lengths.add_all(&RowSizes::of(&batch).lengths());
                if lengths.size_of_longest(fetch) > max_size {
                    let rest = stream::iter([Ok(batch)]).chain(input);
                    *lock(&rest_of_input) = Some(rest);
                    return;
                }
                yield batch;
            }
        };
        let fitting = RecordBatchStreamAdapter::new(schema.clone(), fitting);
        let fitting = StartedExec {
            source,
            stream: Mutex::new(Some(Box::pin(fitting))),
        };
        let sort = self
            .sort
            .clone()
            .with_new_children(vec![Arc::new(fitting)])?;
        let mut first = sort.execute(partition, context)?;
        let results = try_stream! {
            // Comes when the sort has read all that it gets.
            let start = first.try_next().await?;
            let first = stream::iter(start.map(Ok)).chain(first);
            let rest = lock(&rest).take();
            let mut results = match rest {
                Some(rest) => {
                    let input = RecordBatchStreamAdapter::new(schema, first.chain(rest));
                    sorting.run(Box::pin(input))
                }
                None => {
                    let metrics = sorting.metrics;
                    first.inspect_ok(move |b| metrics.record_output(b.num_rows())).boxed()
                }
            };
            while let Some(batch) = results.try_next().await? {
                yield batch;
            }
        };
        Ok(results.boxed())
    }

    fn merge(
        &self,
        plan: &SortPreservingMergeExec,
        context: Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let partitions = plan.input().output_partitioning().partition_count();
        let inputs = (0..partitions).map(|partition| {
            let mut input = plan.input().execute(partition, context.clone())?;
            // Partitions are sorted at the same time.
            let mut ahead = RecordBatchReceiverStreamBuilder::new(self.schema(), 1);
            let sender = ahead.tx();
            ahead.spawn(async move {
                while let Some(batch) = input.next().await {
                    if sender.send(batch).await.is_err() {
                        break;
                    }
                }
                Ok(())
            });
            Ok(ahead.build())
        });
        let inputs = inputs.collect::<Result<Vec<_>>>()?;
        let batch_size = context.session_config().batch_size();
        let mut merge = Merge {
            order: plan.expr().clone(),
            schema: self.schema(),
            fetch: plan.fetch(),
            batch_size,
            result_size: self.sizes(&context).result_batch,
        };
        let metrics = BaselineMetrics::new(&self.metrics, 0);
        let reservation = MemoryConsumer::new("Merge").register(context.memory_pool());
        let results = try_stream! {
            let starts = inputs.into_iter().map(|mut input| async move {
                let start = [input.try_next().await?, input.try_next().await?];
                Ok::<_, DataFusionError>((start, input))
            });
            let inputs = futures::future::try_join_all(starts).await?;
            let mut lengths = RowLengths::default();
            let mut size = 0;
            let inputs = inputs.into_iter().map(|(start, input)| {
                for batch in start.iter().flatten() {
                    let rows = RowSizes::of(batch);
                    lengths.add_all(&rows.lengths());
                    size = size.max(rows.total());
                }
                merge.batch_size = merge.batch_size.min(rows_to_expect(&start));
                let start = start.into_iter().flatten().map(Ok);
                merge.stream(stream::iter(start.collect::<Vec<_>>()).chain(input))
            });
            let inputs = inputs.collect::<Vec<_>>();
            // This step can't wait for memory: those that have it wait for this one.
            reservation.resize(COPIES_OF_BATCH * size * inputs.len());
            let results = merge.run(inputs, &lengths, metrics)?;
            let results = join_batches(results, merge.result_size, batch_size);
            let mut results = std::pin::pin!(results);
            while let Some(batch) = results.try_next().await? {
                yield compact_views(batch)?;
            }
        };
        Ok(results.boxed())
    }
}

impl DisplayAs for SpillingSortExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SpillingSortExec")
    }
}

impl ExecutionPlan for SpillingSortExec {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.sort.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.sort]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn fetch(&self) -> Option<usize> {
        self.sort.fetch()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::with_child(children)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let results = if let Some(sort) = self.sort.downcast_ref::<SortExec>() {
            self.sort(sort, partition, context)?
        } else if let Some(merge) = self.sort.downcast_ref::<SortPreservingMergeExec>() {
            self.merge(merge, context)?
        } else {
            return self.sort.execute(partition, context);
        };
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
        Ok(child_statistics(input_stats, &self.schema()))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Stands for a step of which one partition already runs.
struct StartedExec {
    source: Arc<dyn ExecutionPlan>,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

impl Debug for StartedExec {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "StartedExec({:?})", self.source)
    }
}

impl DisplayAs for StartedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "StartedExec")
    }
}

impl ExecutionPlan for StartedExec {
    fn name(&self) -> &str {
        "StartedExec"
    }

    /// The same as those of the step. Otherwise a sort forgets what it shares with its other
    /// partitions when this becomes its input.
    fn properties(&self) -> &Arc<PlanProperties> {
        self.source.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        lock(&self.stream)
            .take()
            .ok_or_else(|| DataFusionError::Internal("StartedExec runs only once".to_string()))
    }
}

/// How many rows of an input to merge at once, as longer ones than those of its first batches may
/// follow. Sorts have seen them all, and return as many at once as are always possible. Batches of
/// other steps may be small by chance, so a few rows are always merged.
fn rows_to_expect(start: &[Option<RecordBatch>; 2]) -> usize {
    match start {
        [Some(first), Some(second)] => first.num_rows().max(second.num_rows()).max(MIN_ROWS),
        _ => usize::MAX,
    }
}

fn can_be_long(schema: &Schema) -> bool {
    let mut types = schema.fields().iter().map(|field| field.data_type());
    types.any(|t| {
        let is_fixed = matches!(
            t,
            DataType::Boolean | DataType::Null | DataType::FixedSizeBinary(_)
        );
        t.primitive_width().is_none() && !is_fixed
    })
}

/// The bytes of values, without what a buffer has besides them.
struct RowSizes {
    /// Of each row.
    fixed: usize,
    /// What each row has besides that. Empty if no value has a variable size.
    variable: Vec<usize>,
    rows: usize,
}

impl RowSizes {
    fn empty(rows: usize) -> Self {
        Self {
            fixed: 0,
            variable: Vec::new(),
            rows,
        }
    }

    fn of(batch: &RecordBatch) -> Self {
        let mut sizes = Self::empty(batch.num_rows());
        for column in batch.columns() {
            sizes.add(column);
        }
        sizes
    }

    fn add(&mut self, column: &ArrayRef) {
        match column.data_type() {
            DataType::Utf8 => self.add_offsets(column.as_string::<i32>().value_offsets()),
            DataType::LargeUtf8 => self.add_offsets(column.as_string::<i64>().value_offsets()),
            DataType::Binary => self.add_offsets(column.as_binary::<i32>().value_offsets()),
            DataType::LargeBinary => self.add_offsets(column.as_binary::<i64>().value_offsets()),
            DataType::Utf8View => self.add_lengths(column.as_string_view().lengths()),
            DataType::BinaryView => self.add_lengths(column.as_binary_view().lengths()),
            DataType::Boolean | DataType::Null => self.fixed += 1,
            DataType::FixedSizeBinary(width) => self.fixed += *width as usize,
            DataType::List(_) => {
                let list = column.as_list::<i32>();
                self.add_lists(list.value_offsets(), list.values());
            }
            DataType::LargeList(_) => {
                let list = column.as_list::<i64>();
                self.add_lists(list.value_offsets(), list.values());
            }
            DataType::Map(_, _) => {
                let map = column.as_map();
                self.add_lists(map.value_offsets(), &(Arc::new(map.entries().clone()) as _));
            }
            DataType::Struct(_) => {
                for column in column.as_struct().columns() {
                    self.add(column);
                }
            }
            data_type => match data_type.primitive_width() {
                Some(width) => self.fixed += width,
                // On average, for other types.
                None => {
                    let size = column.to_data().get_slice_memory_size().unwrap_or(0);
                    self.fixed += size.div_ceil(self.rows.max(1));
                }
            },
        }
    }

    fn add_lists<O: OffsetSizeTrait>(&mut self, offsets: &[O], values: &ArrayRef) {
        self.fixed += size_of::<O>();
        let start = offsets[0].as_usize();
        let end = offsets[self.rows].as_usize();
        // A slice of lists has the values of all.
        let mut sizes = Self::empty(end - start);
        sizes.add(&values.slice(start, end - start));
        let lists = offsets.windows(2).map(|list| {
            let list = list[0].as_usize() - start..list[1].as_usize() - start;
            let variable = sizes.variable.get(list.clone()).unwrap_or(&[]);
            list.len() * sizes.fixed + variable.iter().sum::<usize>()
        });
        self.add_sizes(lists);
    }

    fn add_offsets<O: OffsetSizeTrait>(&mut self, offsets: &[O]) {
        self.fixed += size_of::<O>();
        self.add_sizes(offsets.windows(2).map(|o| (o[1] - o[0]).as_usize()));
    }

    fn add_lengths(&mut self, lengths: impl Iterator<Item = u32>) {
        self.fixed += size_of::<u128>();
        self.add_sizes(lengths.map(|length| length as usize));
    }

    fn add_sizes(&mut self, sizes: impl Iterator<Item = usize>) {
        self.variable.resize(self.rows, 0);
        for (sum, size) in self.variable.iter_mut().zip(sizes) {
            *sum += size;
        }
    }

    fn total(&self) -> usize {
        self.rows * self.fixed + self.variable.iter().sum::<usize>()
    }

    fn lengths(&self) -> RowLengths {
        let mut lengths = RowLengths::default();
        if self.variable.is_empty() {
            lengths.add(self.fixed, self.rows);
        }
        for variable in &self.variable {
            lengths.add(self.fixed + variable, 1);
        }
        lengths
    }

    /// Divides the rows into ranges of up to `size` bytes. A longer row has its own.
    fn ranges(&self, size: usize) -> Vec<Range<usize>> {
        let mut ranges = Vec::new();
        let mut start = 0;
        let mut bytes = 0;
        for row in 0..self.rows {
            let row_size = self.fixed + self.variable.get(row).copied().unwrap_or(0);
            if row > start && bytes + row_size > size {
                ranges.push(start..row);
                start = row;
                bytes = 0;
            }
            bytes += row_size;
        }
        if start < self.rows {
            ranges.push(start..self.rows);
        }
        ranges
    }
}

/// How many rows are how long. Rows of up to 1, 2, 4 and so on bytes are counted together.
#[derive(Clone)]
struct RowLengths {
    counts: [usize; Self::GROUPS],
    totals: [usize; Self::GROUPS],
    longest: usize,
}

impl Default for RowLengths {
    fn default() -> Self {
        Self {
            counts: [0; Self::GROUPS],
            totals: [0; Self::GROUPS],
            longest: 0,
        }
    }
}

impl RowLengths {
    const GROUPS: usize = usize::BITS as usize;

    fn add(&mut self, length: usize, rows: usize) {
        if rows == 0 {
            return;
        }
        let group = length.max(1).next_power_of_two().trailing_zeros() as usize;
        self.counts[group] += rows;
        self.totals[group] += length * rows;
        self.longest = self.longest.max(length);
    }

    fn add_all(&mut self, other: &Self) {
        for group in 0..Self::GROUPS {
            self.counts[group] += other.counts[group];
            self.totals[group] += other.totals[group];
        }
        self.longest = self.longest.max(other.longest);
    }

    /// At most this much is needed for any `rows` of them.
    fn size_of_longest(&self, mut rows: usize) -> usize {
        let mut size = 0;
        for group in (0..Self::GROUPS).rev() {
            if self.counts[group] >= rows {
                let longest = self.longest.min(1 << group);
                return size + self.totals[group].min(rows.saturating_mul(longest));
            }
            size += self.totals[group];
            rows -= self.counts[group];
        }
        size
    }

    /// Any this many of the rows have up to `size` bytes together, also the longest ones. More than there
    /// are if all fit, as others may follow.
    fn rows_within(&self, mut size: usize) -> usize {
        let mut rows = 0;
        for group in (0..Self::GROUPS).rev() {
            if self.totals[group] > size {
                return rows + size / self.longest.min(1 << group);
            }
            size -= self.totals[group];
            rows += self.counts[group];
        }
        usize::MAX
    }
}

/// Makes larger batches of small ones, up to `size` bytes or `rows` rows.
fn join_batches(
    batches: SendableRecordBatchStream,
    size: usize,
    rows: usize,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    try_stream! {
        let mut batches = batches;
        let schema = batches.schema();
        let mut small = Vec::new();
        let mut small_size = 0;
        let mut small_rows = 0;
        while let Some(batch) = batches.try_next().await? {
            let batch_size = RowSizes::of(&batch).total();
            if small_size + batch_size > size || small_rows + batch.num_rows() > rows {
                if !small.is_empty() {
                    yield concat_batches(&schema, &std::mem::take(&mut small))?;
                }
                small_size = 0;
                small_rows = 0;
            }
            small_size += batch_size;
            small_rows += batch.num_rows();
            small.push(batch);
        }
        if !small.is_empty() {
            yield concat_batches(&schema, &small)?;
        }
    }
}

/// How to merge sorted rows.
struct Merge {
    order: LexOrdering,
    schema: SchemaRef,
    fetch: Option<usize>,
    batch_size: usize,
    result_size: usize,
}

impl Merge {
    fn stream(
        &self,
        batches: impl stream::Stream<Item = Result<RecordBatch>> + Send + 'static,
    ) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }

    /// Any rows can meet in a batch, also the longest ones.
    fn rows_at_once(&self, lengths: &RowLengths) -> usize {
        let size = self.result_size.max(2 * lengths.longest);
        lengths.rows_within(size).clamp(1, self.batch_size)
    }

    fn run(
        &self,
        inputs: Vec<SendableRecordBatchStream>,
        lengths: &RowLengths,
        metrics: BaselineMetrics,
    ) -> Result<SendableRecordBatchStream> {
        let rows = self.rows_at_once(lengths);
        let pool = Arc::new(UnboundedMemoryPool::default()) as _;
        StreamingMergeBuilder::new()
            .with_streams(inputs)
            .with_schema(self.schema.clone())
            .with_expressions(&self.order)
            .with_metrics(metrics)
            .with_batch_size(rows)
            .with_fetch(self.fetch)
            // Those who call this count the memory.
            .with_reservation(MemoryConsumer::new("merge").register(&pool))
            .build()
    }
}

/// Batches of rows in memory.
#[derive(Default)]
struct Rows {
    batches: Vec<RecordBatch>,
    rows: usize,
    size: usize,
    lengths: RowLengths,
}

impl Rows {
    fn add(&mut self, batch: RecordBatch, size: usize, lengths: &RowLengths) {
        self.rows += batch.num_rows();
        self.batches.push(batch);
        self.size += size;
        self.lengths.add_all(lengths);
    }
}

/// Sorted rows on disk.
struct File {
    file: Arc<dyn SpillFile>,
    rows: usize,
    lengths: RowLengths,
    largest_batch: usize,
}

/// A row that has enough others before it to reach the limit.
struct Cutoff {
    order: LexOrdering,
    converter: RowConverter,
    row: OwnedRow,
}

impl Cutoff {
    fn new(order: LexOrdering, row: &RecordBatch) -> Result<Self> {
        let schema = row.schema();
        let fields = order.iter().map(|key| {
            let data_type = key.expr.data_type(&schema)?;
            Ok(SortField::new_with_options(data_type, key.options))
        });
        let converter = RowConverter::new(fields.collect::<Result<_>>()?)?;
        let row = converter
            .convert_columns(&keys(&order, row)?)?
            .row(0)
            .owned();
        Ok(Self {
            order,
            converter,
            row,
        })
    }

    /// The rows that come before it.
    fn filter(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let keys = keys(&self.order, batch)?;
        let keys = self.converter.convert_columns(&keys)?;
        let is_before = keys.iter().map(|row| Some(row < self.row.row()));
        let is_before = is_before.collect::<BooleanArray>();
        if !is_before.has_false() {
            return Ok(batch.clone());
        }
        compact_views(filter_record_batch(batch, &is_before)?)
    }
}

fn keys(order: &LexOrdering, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
    let keys = order.iter().map(|key| {
        let key = key.expr.evaluate(batch)?;
        key.into_array(batch.num_rows())
    });
    keys.collect()
}

/// Sorts one partition.
struct Sorting {
    merge: Merge,
    sizes: Sizes,
    metrics: BaselineMetrics,
    reservation: MemoryReservation,
    spills: SpillManager,
    /// Known once a file has as many rows as the limit.
    cutoff: Option<Cutoff>,
}

impl Sorting {
    fn run(
        mut self,
        mut input: SendableRecordBatchStream,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let results = try_stream! {
            let compute = self.metrics.elapsed_compute().clone();
            let mut unsorted = Rows::default();
            // Every batch is sorted.
            let mut runs = Rows::default();
            let mut files = VecDeque::new();
            while let Some(mut batch) = input.try_next().await? {
                let timer = compute.timer();
                if let Some(cutoff) = &self.cutoff {
                    batch = cutoff.filter(&batch)?;
                }
                if batch.num_rows() == 0 {
                    continue;
                }
                let sizes = RowSizes::of(&batch);
                unsorted.add(batch, sizes.total(), &sizes.lengths());
                // More but smaller runs are faster to sort by several columns, but not by one.
                let is_enough = self.merge.order.len() > 1 && unsorted.rows >= self.merge.batch_size;
                if unsorted.size < self.sizes.run && !is_enough {
                    continue;
                }
                self.sort(&mut unsorted, &mut runs)?;
                drop(timer);
                if !self.fits(runs.size)? {
                    files.extend(self.write_runs(std::mem::take(&mut runs)).await?);
                    self.keep_first(&mut files).await?;
                    self.reservation.free();
                }
            }
            drop(input);
            let timer = compute.timer();
            self.sort(&mut unsorted, &mut runs)?;
            drop(timer);

            let (inputs, lengths) = if files.is_empty() {
                self.reservation.resize(runs.size);
                self.inputs(runs)
            } else {
                files.extend(self.write_runs(runs).await?);
                self.reservation.free();
                self.merge_files(&mut files).await?;
                self.read(files)?
            };
            if inputs.is_empty() {
                return;
            }
            let mut results = self.merge.run(inputs, &lengths, self.metrics.clone())?;
            // A step that merges partitions needs batches with the same number of rows.
            while let Some(batch) = results.try_next().await? {
                yield compact_views(batch)?;
            }
        };
        results.boxed()
    }

    /// Makes one sorted batch of the rows. It has no unused memory, unlike what steps before this
    /// may return.
    fn sort(&self, unsorted: &mut Rows, runs: &mut Rows) -> Result<()> {
        let unsorted = std::mem::take(unsorted);
        let sorted = match unsorted.batches.as_slice() {
            [] => return Ok(()),
            [batch] => sort_batch(batch, &self.merge.order, None)?,
            batches => {
                let batch = concat_batches(&self.merge.schema, batches)?;
                sort_batch(&batch, &self.merge.order, None)?
            }
        };
        let batch = compact_views(sorted)?;
        let size = unsorted.size + self.keys_size(&batch)?;
        runs.add(batch, size, &unsorted.lengths);
        Ok(())
    }

    /// A merge makes a copy of the keys, unless it compares the values of a single column.
    fn keys_size(&self, batch: &RecordBatch) -> Result<usize> {
        if let [key] = self.merge.order.as_ref() {
            let data_type = key.expr.data_type(&self.merge.schema)?;
            let is_compared = matches!(
                data_type,
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Binary
                    | DataType::LargeBinary
            );
            if is_compared || data_type.is_primitive() {
                return Ok(0);
            }
        }
        let mut keys = RowSizes::empty(batch.num_rows());
        for key in self::keys(&self.merge.order, batch)? {
            keys.add(&key);
        }
        Ok(keys.total())
    }

    /// Whether the rows can stay in memory. They are counted in any case.
    fn fits(&self, size: usize) -> Result<bool> {
        match self.reservation.try_resize(size) {
            Ok(()) => Ok(true),
            Err(DataFusionError::ResourcesExhausted(_)) => {
                self.reservation.resize(size);
                Ok(size <= self.sizes.min_memory)
            }
            Err(e) => Err(e),
        }
    }

    fn inputs(&self, runs: Rows) -> (Vec<SendableRecordBatchStream>, RowLengths) {
        let inputs = runs.batches.into_iter();
        let inputs = inputs.map(|run| self.merge.stream(stream::iter([Ok(run)])));
        (inputs.collect(), runs.lengths)
    }

    fn read(
        &self,
        files: impl IntoIterator<Item = File>,
    ) -> Result<(Vec<SendableRecordBatchStream>, RowLengths)> {
        let mut lengths = RowLengths::default();
        let files = files.into_iter().map(|file| {
            lengths.add_all(&file.lengths);
            self.spills.read_spill_as_stream(file.file, None)
        });
        Ok((files.collect::<Result<_>>()?, lengths))
    }

    async fn write_runs(&mut self, runs: Rows) -> Result<Option<File>> {
        if runs.batches.is_empty() {
            return Ok(None);
        }
        let (inputs, lengths) = self.inputs(runs);
        self.write(inputs, lengths).await
    }

    async fn write(
        &mut self,
        inputs: Vec<SendableRecordBatchStream>,
        lengths: RowLengths,
    ) -> Result<Option<File>> {
        let rows = self
            .merge
            .run(inputs, &lengths, self.metrics.intermediate())?;
        let mut file = self.spills.create_in_progress_file("sort")?;
        let mut largest_batch = 0;
        let mut row_count = 0;
        let mut last = None;
        // Those of the rows that a limit leaves.
        let mut lengths = RowLengths::default();
        let rows = join_batches(rows, self.sizes.file_batch, self.merge.batch_size);
        let mut rows = std::pin::pin!(rows);
        while let Some(batch) = rows.try_next().await? {
            let sizes = RowSizes::of(&batch);
            lengths.add_all(&sizes.lengths());
            row_count += batch.num_rows();
            last = batch
                .num_rows()
                .checked_sub(1)
                .map(|row| batch.slice(row, 1));
            for rows in sizes.ranges(self.sizes.file_batch) {
                let size = file.append_batch(&batch.slice(rows.start, rows.len()))?;
                largest_batch = largest_batch.max(size);
            }
        }
        if let (Some(fetch), Some(last)) = (self.merge.fetch, last) {
            if row_count >= fetch {
                self.cutoff = Some(Cutoff::new(self.merge.order.clone(), &last)?);
            }
        }
        Ok(file.finish()?.map(|file| File {
            file,
            rows: row_count,
            lengths,
            largest_batch,
        }))
    }

    /// Drops rows after the limit when there are many, so that the disk only has to have space for
    /// a few times as many rows as the limit, and later rows can be compared with the last one.
    async fn keep_first(&mut self, files: &mut VecDeque<File>) -> Result<()> {
        let rows = files.iter().map(|file| file.rows).sum::<usize>();
        let is_enough = |fetch: usize| rows >= fetch.saturating_mul(2);
        if !self.merge.fetch.is_some_and(is_enough) {
            return Ok(());
        }
        self.merge_files(files).await?;
        let (inputs, lengths) = self.read(files.drain(..))?;
        files.extend(self.write(inputs, lengths).await?);
        Ok(())
    }

    /// Merges files until there is memory to read all that are left at once.
    async fn merge_files(&mut self, files: &mut VecDeque<File>) -> Result<()> {
        loop {
            let count = self.count_readable(files)?;
            if count == files.len() {
                return Ok(());
            }
            // A merge replaces these files with one, so this may already be enough.
            let count = count.min(files.len() - count + 1).max(2);
            let (inputs, lengths) = self.read(files.drain(..count))?;
            files.extend(self.write(inputs, lengths).await?);
        }
    }

    /// Takes memory for the first files. Two are always possible.
    fn count_readable(&self, files: &VecDeque<File>) -> Result<usize> {
        self.reservation.free();
        for (i, file) in files.iter().take(MAX_FILES).enumerate() {
            let size = COPIES_OF_BATCH * file.largest_batch;
            if i >= 2 && self.reservation.size() + size > self.sizes.read {
                return Ok(i);
            }
            match self.reservation.try_grow(size) {
                Ok(()) => {}
                Err(DataFusionError::ResourcesExhausted(_)) if i < 2 => self.reservation.grow(size),
                Err(DataFusionError::ResourcesExhausted(_)) => return Ok(i),
                Err(e) => return Err(e),
            }
        }
        Ok(files.len().min(MAX_FILES))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::step_wrapper::tests::run_with_memory;
    use datafusion::arrow::array::{Int64Array, StringArray, StringViewArray, StructArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::datasource::memory::{DataSourceExec, MemorySourceConfig};
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::displayable;

    const ROWS: i64 = 10_000;
    const PARTITIONS: i64 = 2;
    const BATCH_SIZE: usize = 1000;
    const UNLIMITED: usize = 1 << 40;
    const SMALL: Sizes = Sizes {
        min_memory: 0,
        run: 20 << 10,
        file_batch: 10 << 10,
        result_batch: 50 << 10,
        read: UNLIMITED,
    };

    /// About 200 bytes each, but one in 1000 has 30 KB. `n` has every number once, in no order.
    fn rows() -> Arc<dyn ExecutionPlan> {
        let partitions = (0..PARTITIONS).map(|partition| {
            let rows = (partition..ROWS).step_by(PARTITIONS as usize);
            let numbers = rows.map(|row| row * 7919 % ROWS).collect::<Vec<_>>();
            let batches = numbers.chunks(BATCH_SIZE).map(|numbers| {
                let texts = numbers.iter().map(|n| {
                    let length = if n % 1000 == 7 { 30_000 } else { 200 };
                    (n % 500 != 0).then(|| format!("{:0>1$}", n / 3, length))
                });
                let texts = texts.collect::<Vec<_>>();
                let columns = [
                    (
                        "n",
                        Arc::new(Int64Array::from(numbers.to_vec())) as ArrayRef,
                    ),
                    ("text", Arc::new(StringArray::from(texts.clone()))),
                    ("view", Arc::new(StringViewArray::from(texts))),
                ];
                RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true)))
                    .unwrap()
            });
            batches.collect::<Vec<_>>()
        });
        let partitions = partitions.collect::<Vec<_>>();
        let schema = partitions[0][0].schema();
        MemorySourceConfig::try_new_exec(&partitions, schema, None).unwrap()
    }

    fn order(keys: &[&str], is_descending: bool) -> LexOrdering {
        let schema = rows().schema();
        let keys = keys.iter().map(|key| {
            let key = PhysicalSortExpr::new_default(col(key, &schema).unwrap());
            if is_descending {
                key.desc()
            } else {
                key
            }
        });
        LexOrdering::new(keys).unwrap()
    }

    fn with_sizes(plan: Arc<dyn ExecutionPlan>, sizes: Sizes) -> SpillingSortExec {
        let mut plan = SpillingSortExec::try_new(plan).unwrap();
        plan.sizes = Some(sizes);
        plan
    }

    fn sort(order: LexOrdering) -> SpillingSortExec {
        let sort = SortExec::new(order, rows()).with_preserve_partitioning(true);
        with_sizes(Arc::new(sort), SMALL)
    }

    async fn run(plan: &dyn ExecutionPlan, memory: usize) -> Result<Vec<RecordBatch>> {
        run_with_memory(plan, memory, BATCH_SIZE).await
    }

    fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
        let numbers = batches.iter().flat_map(|batch| {
            let numbers = batch["n"].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            numbers.values().to_vec()
        });
        numbers.collect()
    }

    fn assert_small(batches: &[RecordBatch]) {
        for batch in batches {
            let rows = RowSizes::of(batch);
            assert!(rows.total() <= SMALL.result_batch.max(2 * rows.lengths().longest));
        }
    }

    fn spilled_files(plan: &SpillingSortExec) -> usize {
        plan.metrics().unwrap().spill_count().unwrap_or(0)
    }

    #[tokio::test]
    async fn rows_can_be_larger_than_memory() {
        for keys in [&["n"][..], &["text", "n"], &["view", "n"]] {
            for is_descending in [false, true] {
                let order = order(keys, is_descending);
                let expected =
                    SortExec::new(order.clone(), rows()).with_preserve_partitioning(true);
                let expected = numbers(&run(&expected, UNLIMITED).await.unwrap());
                assert_eq!(expected.len() as i64, ROWS / PARTITIONS);
                for memory in [UNLIMITED, 500 << 10, 50 << 10, 1] {
                    let plan = sort(order.clone());
                    let sorted = run(&plan, memory).await.unwrap();
                    assert_small(&sorted);
                    assert!(numbers(&sorted) == expected, "{:?} {}", keys, memory);
                    let rows = plan.metrics().unwrap().output_rows().unwrap();
                    assert_eq!(rows, expected.len());
                    assert_eq!(spilled_files(&plan) > 0, memory < UNLIMITED);
                }
            }
        }
    }

    #[tokio::test]
    async fn first_rows_can_be_larger_than_memory() {
        for keys in [&["n"][..], &["text", "n"], &["view", "n"]] {
            for (is_descending, fetch) in [(false, 1001), (true, 1500), (false, 4500), (true, 9000)]
            {
                let sort = SortExec::new(order(keys, is_descending), rows())
                    .with_preserve_partitioning(true);
                let mut expected = numbers(&run(&sort, UNLIMITED).await.unwrap());
                expected.truncate(fetch);
                // A sort can run once.
                let first = || Arc::new(sort.with_fetch(Some(fetch)));
                let rows = fetch.min(ROWS as usize / PARTITIONS as usize);
                assert_eq!(expected.len(), rows);
                for memory in [UNLIMITED, 50 << 10, 1] {
                    let sizes = Sizes { read: 0, ..SMALL };
                    let plan = with_sizes(first(), sizes);
                    assert_eq!(plan.fetch(), Some(fetch));
                    let sorted = run(&plan, memory).await.unwrap();
                    assert_small(&sorted);
                    assert!(
                        numbers(&sorted) == expected,
                        "{:?} {} {}",
                        keys,
                        fetch,
                        memory
                    );
                    assert_eq!(spilled_files(&plan) > 0, memory < UNLIMITED);
                }
                // Only DataFusion's sort updates the filter that its partitions share.
                let sort = first();
                let plan = with_sizes(sort.clone(), SMALL);
                assert!(numbers(&run(&plan, UNLIMITED).await.unwrap()) == expected);
                assert_eq!(plan.metrics().unwrap().output_rows(), Some(rows));
                let filter = format!("{}", displayable(sort.as_ref()).one_line());
                assert_eq!(filter.contains("filter=["), fetch < 5000, "{}", filter);
            }
        }
    }

    #[tokio::test]
    async fn long_rows_can_follow_short_ones() {
        let length = |n: usize| if n < 3000 { 1 } else { 1000 };
        let values = (0..6000).map(|n| format!("{:0>1$}", n, length(n)));
        let rows = texts(&values.collect::<Vec<_>>());
        let batches = (0..6).map(|i| compact_views(rows.slice(i * 1000, 1000)).unwrap());
        let batches = batches.collect::<Vec<_>>();
        let input = MemorySourceConfig::try_new_exec(&[batches], rows.schema(), None).unwrap();
        for (is_descending, fetch) in [(true, 2000), (true, 4000), (false, 4000)] {
            let order = order(&["n"], is_descending);
            let sort = Arc::new(SortExec::new(order, input.clone()).with_fetch(Some(fetch)));
            let memory = 1 << 20;
            assert!(run(sort.as_ref(), memory).await.is_err());
            let sizes = Sizes {
                read: memory / 2,
                ..SMALL
            };
            let plan = with_sizes(sort, sizes);
            let sorted = run(&plan, memory).await.unwrap();
            let mut expected = (0..6000).collect::<Vec<_>>();
            if is_descending {
                expected.reverse();
            }
            assert_eq!(numbers(&sorted), expected[..fetch]);
            assert_eq!(plan.metrics().unwrap().output_rows(), Some(fetch));
            assert!(spilled_files(&plan) > 0);
        }
    }

    #[tokio::test]
    async fn ordered_rows_are_not_sorted_again() {
        let rows = texts(
            &(0..5000)
                .map(|n| format!("{:0>1000}", n))
                .collect::<Vec<_>>(),
        );
        let batches = (0..5).map(|i| compact_views(rows.slice(i * 1000, 1000)).unwrap());
        let batches = batches.collect::<Vec<_>>();
        let order = order(&["n"], false);
        let input = MemorySourceConfig::try_new(&[batches], rows.schema(), None).unwrap();
        let input = input.try_with_sort_information(vec![order.clone()]);
        let input = DataSourceExec::from_data_source(input.unwrap());
        for fetch in [None, Some(3500)] {
            let sort = SortExec::new(order.clone(), input.clone()).with_fetch(fetch);
            // Only the first batches are small enough for DataFusion's sort with a limit.
            let sizes = Sizes {
                read: 5 << 20,
                ..SMALL
            };
            let plan = with_sizes(Arc::new(sort), sizes);
            let sorted = numbers(&run(&plan, 1).await.unwrap());
            assert_eq!(
                sorted,
                (0..fetch.unwrap_or(5000) as i64).collect::<Vec<_>>()
            );
            assert_eq!(plan.metrics().unwrap().output_rows(), Some(sorted.len()));
        }
    }

    #[test]
    fn rows_before_the_cutoff_have_no_memory_of_others() {
        let values = (0..1000).map(|n| format!("{:0>1000}", n));
        let rows = texts(&values.collect::<Vec<_>>());
        let filter = |row| {
            let cutoff = Cutoff::new(order(&["n"], false), &rows.slice(row, 1)).unwrap();
            cutoff.filter(&rows).unwrap()
        };
        let before = filter(3);
        assert_eq!(numbers(&[before.clone()]), [0, 1, 2]);
        assert!(before.get_array_memory_size() < 10_000);
        assert_eq!(filter(0).num_rows(), 0);
        assert_eq!(filter(999).num_rows(), 999);
    }

    #[tokio::test]
    async fn rows_after_the_limit_are_not_kept_on_disk() {
        // Of 40 MB, the first 2000 rows have 2 MB.
        let batches = (0..40).map(|batch| {
            let numbers = (0..1000).map(|row| (batch * 1000 + row) * 7919 % 40_000);
            let numbers = numbers.collect::<Vec<i64>>();
            let texts = numbers.iter().map(|n| format!("{:0>1000}", n));
            let columns = [
                ("n", Arc::new(Int64Array::from(numbers.clone())) as ArrayRef),
                ("text", Arc::new(StringViewArray::from_iter_values(texts))),
            ];
            RecordBatch::try_from_iter(columns).unwrap()
        });
        let batches = batches.collect::<Vec<_>>();
        let input = MemorySourceConfig::try_new_exec(&[batches.clone()], batches[0].schema(), None);
        let sort = SortExec::new(order(&["n"], false), input.unwrap()).with_fetch(Some(2000));
        let sizes = Sizes { read: 0, ..SMALL };
        let plan = with_sizes(Arc::new(sort), sizes);
        let sorted = run(&plan, 1 << 20).await.unwrap();
        assert_eq!(numbers(&sorted), (0..2000).collect::<Vec<_>>());
        let written = plan.metrics().unwrap().spilled_rows().unwrap();
        assert!(written < 40_000, "{}", written);
    }

    #[tokio::test]
    async fn sorted_partitions_are_merged() {
        let order = order(&["text", "n"], false);
        for fetch in [None, Some(4321)] {
            let sort = Arc::new(sort(order.clone()));
            let merge = SortPreservingMergeExec::new(order.clone(), sort).with_fetch(fetch);
            let expected = numbers(&run(&merge, UNLIMITED).await.unwrap());
            assert_eq!(expected.len(), fetch.unwrap_or(ROWS as usize));
            let plan = with_sizes(Arc::new(merge), SMALL);
            assert_eq!(plan.fetch(), fetch);
            for memory in [UNLIMITED, 1] {
                let merged = run(&plan, memory).await.unwrap();
                assert_small(&merged);
                assert!(numbers(&merged) == expected);
            }
        }
    }

    #[tokio::test]
    async fn small_sorts_do_not_depend_on_others() {
        let mut plan = sort(order(&["n"], false));
        plan.sizes = Some(Sizes {
            min_memory: 100 << 20,
            ..SMALL
        });
        run(&plan, 1).await.unwrap();
        assert_eq!(spilled_files(&plan), 0);
    }

    /// Rows with a number in order, and with these texts.
    fn texts(texts: &[String]) -> RecordBatch {
        let numbers = Int64Array::from_iter_values(0..texts.len() as i64);
        let columns = [
            ("n", Arc::new(numbers) as ArrayRef),
            ("text", Arc::new(StringViewArray::from_iter_values(texts))),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn sort_of(partitions: &[Vec<RecordBatch>]) -> SpillingSortExec {
        let schema = partitions[0][0].schema();
        let input = MemorySourceConfig::try_new_exec(partitions, schema, None).unwrap();
        let sort = SortExec::new(order(&["n"], false), input).with_preserve_partitioning(true);
        with_sizes(Arc::new(sort), SMALL)
    }

    #[tokio::test]
    async fn one_long_row_does_not_make_all_batches_small() {
        let mut values = vec!["short".to_string(); 5000];
        values[2500] = "a".repeat(60_000);
        let plan = sort_of(&[vec![texts(&values)]]);
        for memory in [UNLIMITED, 1] {
            let sorted = run(&plan, memory).await.unwrap();
            assert_eq!(numbers(&sorted), (0..5000).collect::<Vec<_>>());
            assert!(sorted.len() < 10, "{}", sorted.len());
        }
    }

    #[tokio::test]
    async fn small_first_batches_do_not_make_all_batches_small() {
        let rows = texts(&vec!["short".to_string(); 5000]);
        let batches = [0..1, 1..2, 2..900, 900..1700, 1700..2500, 2500..5000];
        let batches = batches.map(|r| rows.slice(r.start, r.len())).to_vec();
        let schema = rows.schema();
        let order = order(&["n"], false);
        let input = MemorySourceConfig::try_new(&[batches.clone(), batches], schema, None);
        let input = input.unwrap();
        let input = input
            .try_with_sort_information(vec![order.clone()])
            .unwrap();
        let input = DataSourceExec::from_data_source(input);
        let plan = SortPreservingMergeExec::new(order, input);
        let merged = run(&with_sizes(Arc::new(plan), SMALL), UNLIMITED).await;
        let merged = merged.unwrap();
        assert_eq!(numbers(&merged).len(), 10_000);
        assert!(merged.len() < 25, "{}", merged.len());
    }

    #[test]
    fn small_first_batches_do_not_make_merges_slow() {
        let rows = texts(&vec!["short".to_string(); 1000]);
        let start = |first, second| [first, second].map(|n: Option<usize>| Some(rows.slice(0, n?)));
        assert_eq!(rows_to_expect(&start(Some(1), Some(1))), MIN_ROWS);
        assert_eq!(rows_to_expect(&start(Some(1), Some(900))), 900);
        assert_eq!(rows_to_expect(&start(Some(500), Some(100))), 500);
        // All rows are known.
        assert_eq!(rows_to_expect(&start(Some(1), None)), usize::MAX);
        assert_eq!(rows_to_expect(&start(None, None)), usize::MAX);
        let mut merge = Merge {
            order: order(&["n"], false),
            schema: rows.schema(),
            fetch: None,
            batch_size: BATCH_SIZE,
            result_size: SMALL.result_batch,
        };
        merge.batch_size = rows_to_expect(&start(Some(1), Some(1)));
        // Only the first rows are measured, and they don't limit how many can follow.
        let mut lengths = RowSizes::of(&rows.slice(0, 2)).lengths();
        assert_eq!(merge.rows_at_once(&lengths), MIN_ROWS);
        lengths.add(20_000, 10);
        assert_eq!(merge.rows_at_once(&lengths), 2);
    }

    #[tokio::test]
    async fn results_do_not_share_memory() {
        let values = (0..5000).map(|n| format!("{:0>1000}", n));
        let rows = texts(&values.collect::<Vec<_>>());
        // Every batch refers to all text.
        let batches = (0..50).map(|i| rows.slice(i * 100, 10));
        let plan = sort_of(&[batches.collect()]);
        for memory in [UNLIMITED, 1] {
            let sorted = run(&plan, memory).await.unwrap();
            assert_eq!(numbers(&sorted).len(), 500);
            let size = sorted.iter().map(|b| b.get_array_memory_size());
            assert!(size.sum::<usize>() < 1 << 20);
        }
    }

    #[test]
    fn values_of_nested_columns_count_once() {
        use datafusion::arrow::array::{FixedSizeBinaryArray, ListBuilder, StringBuilder};
        let mut lists = ListBuilder::new(StringBuilder::new());
        for row in 0..3000 {
            for _ in 0..row % 3 {
                lists.values().append_value("12345678");
            }
            lists.append(true);
        }
        let lists = Arc::new(lists.finish()) as ArrayRef;
        let ids = FixedSizeBinaryArray::try_from_iter((0..3000).map(|_| [0; 16])).unwrap();
        let columns = [("lists", lists.clone()), ("ids", Arc::new(ids) as ArrayRef)];
        let columns = columns.map(|(name, column)| {
            let field = Field::new(name, column.data_type().clone(), true);
            (Arc::new(field), column)
        });
        let nested = Arc::new(StructArray::from(columns.to_vec())) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("nested", nested)]).unwrap();
        let sizes = RowSizes::of(&batch.slice(1000, 6));
        assert_eq!(sizes.fixed, 4 + 16);
        // 1000 % 3 is 1. A text has an offset and 8 bytes.
        assert_eq!(sizes.variable, [12, 24, 0, 12, 24, 0]);
        assert_eq!(RowSizes::of(&batch).total(), 3000 * (20 + 12));
    }

    #[test]
    fn any_rows_fit() {
        let mut lengths = RowLengths::default();
        lengths.add(100, 1000);
        assert_eq!(lengths.rows_within(1000), 10);
        assert_eq!(lengths.rows_within(100_000), usize::MAX);
        let mut long = RowLengths::default();
        long.add(4000, 1);
        lengths.add_all(&long);
        assert_eq!(lengths.longest, 4000);
        assert_eq!(lengths.rows_within(3000), 0);
        assert_eq!(lengths.rows_within(4000 + 1280), 11);
        assert_eq!(lengths.rows_within(usize::MAX), usize::MAX);
        assert_eq!(lengths.size_of_longest(0), 0);
        assert_eq!(lengths.size_of_longest(1), 4000);
        assert_eq!(lengths.size_of_longest(11), 4000 + 1280);
        assert_eq!(lengths.size_of_longest(usize::MAX), 4000 + 100_000);
    }

    #[tokio::test]
    async fn copies_of_keys_count() {
        // The rows of a partition have 2.6 MB, and the texts are half of that.
        for (keys, spills) in [(&["text"][..], false), (&["text", "n"], true)] {
            let plan = sort(order(keys, false));
            run(&plan, 3 << 20).await.unwrap();
            assert_eq!(spilled_files(&plan) > 0, spills, "{:?}", keys);
        }
        // Tables partitioned by a text are sorted by a struct with it.
        let values = (0..2000).map(|n| format!("{:0>1000}", n));
        let text = Arc::new(StringArray::from_iter_values(values)) as ArrayRef;
        let field = Arc::new(Field::new("text", DataType::Utf8, false));
        let key = StructArray::from(vec![(field, text.clone())]);
        let rows = [("text", text), ("key", Arc::new(key))];
        let rows = RecordBatch::try_from_iter(rows).unwrap();
        for (key, spills) in [("text", false), ("key", true)] {
            let batches = (0..20)
                .map(|i| rows.slice(i * 100, 100))
                .collect::<Vec<_>>();
            let input = MemorySourceConfig::try_new_exec(&[batches], rows.schema(), None);
            let key = PhysicalSortExpr::new_default(col(key, &rows.schema()).unwrap());
            let sort = SortExec::new([key].into(), input.unwrap());
            let plan = with_sizes(Arc::new(sort), SMALL);
            run(&plan, 5 << 20).await.unwrap();
            assert_eq!(spilled_files(&plan) > 0, spills);
        }
    }

    #[test]
    fn sizes_depend_on_the_limit() {
        let sizes = Sizes::of(MemoryLimit::Finite(4 << 30), 4);
        assert_eq!(sizes.min_memory, 8 << 20);
        assert_eq!(sizes.file_batch, 1 << 20);
        assert_eq!(sizes.read, 512 << 20);
        let sizes = Sizes::of(MemoryLimit::Finite(16 << 20), 4);
        assert_eq!(sizes.min_memory, 1 << 20);
        // Two files are always read.
        assert!(2 * COPIES_OF_BATCH * sizes.file_batch <= sizes.read);
    }

    #[test]
    fn rows_are_divided_by_size() {
        let texts = ["", "a", "bb", "cccccccc", "d", "e"];
        let columns = [
            (
                "text",
                Arc::new(StringArray::from_iter_values(texts)) as ArrayRef,
            ),
            ("n", Arc::new(Int64Array::from(vec![1; 6]))),
        ];
        let sizes = RowSizes::of(&RecordBatch::try_from_iter(columns).unwrap());
        assert_eq!(sizes.fixed, 12);
        assert_eq!(sizes.lengths().longest, 20);
        assert_eq!(sizes.total(), 6 * 12 + 13);
        assert_eq!(sizes.ranges(26), [0..2, 2..3, 3..4, 4..6]);
        assert_eq!(sizes.ranges(1).len(), 6);
        assert_eq!(sizes.ranges(1000), [0..6]);
    }

    #[test]
    fn only_steps_with_long_rows_are_supported() {
        let sort = SortExec::new(order(&["n"], false), rows()).with_preserve_partitioning(true);
        assert!(SpillingSortExec::supports(&sort));
        assert!(!SpillingSortExec::supports(&sort.with_fetch(Some(10))));
        assert!(SpillingSortExec::supports(&sort.with_fetch(Some(5000))));
        let schema = |data_type| {
            let field = Field::new("a", data_type, true);
            Schema::new(vec![field])
        };
        assert!(can_be_long(&schema(DataType::Utf8)));
        assert!(!can_be_long(&schema(DataType::Float64)));
        assert!(!can_be_long(&schema(DataType::Boolean)));
        assert!(!can_be_long(&schema(DataType::FixedSizeBinary(16))));
        let one = SortExec::new(order(&["n"], false), rows());
        let merge = SortPreservingMergeExec::new(order(&["n"], false), Arc::new(one));
        assert!(!SpillingSortExec::supports(&merge));
    }
}
