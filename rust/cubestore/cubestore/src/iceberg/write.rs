use crate::iceberg::batch_size;
use crate::iceberg::changes::ChangeWriteExec;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{ColumnStatistics, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use datafusion_distributed::DistributedTaskContext;
use futures::StreamExt;
use iceberg::arrow::PROJECTED_PARTITION_VALUE_COLUMN;
use iceberg::table::Table;
use iceberg::Catalog;
use iceberg_datafusion::to_datafusion_error;
use iceberg_datafusion::write::{IcebergCommitExec, IcebergWriteExec, PartitionExpr};
use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::{Arc, Mutex};

/// Writes rows to a table without partitions and commits their files, in the same steps as the
/// library.
pub fn insert_without_partitions(
    catalog: Arc<dyn Catalog>,
    table: Table,
    input: Arc<dyn ExecutionPlan>,
    partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let rows = RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(partitions))?;
    let write = IcebergWriteExec::new(table.clone(), Arc::new(rows));
    let files = CoalescePartitionsExec::new(Arc::new(write));
    let commit = IcebergCommitExec::new(table, catalog, Arc::new(files));
    Ok(Arc::new(commit))
}

/// Adds a column with the partition of each row that a write gets.
///
/// `PartitionExpr` reads columns by position without declaring them. In a plain projection, the
/// optimizer would merge the projection below into it and make it read the wrong ones.
#[derive(Debug)]
pub struct PartitionValuesExec {
    partition: PartitionExpr,
    projection: ProjectionExec,
    is_clustered: bool,
}

impl PartitionValuesExec {
    pub fn try_new(partition: PartitionExpr, input: Arc<dyn ExecutionPlan>) -> Result<Self> {
        let schema = input.schema();
        let columns = schema.fields().iter().enumerate().map(|(i, field)| {
            let column = Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>;
            (column, field.name().clone())
        });
        let value = Arc::new(partition.clone()) as Arc<dyn PhysicalExpr>;
        let columns = columns
            .chain([(value, PROJECTED_PARTITION_VALUE_COLUMN.to_string())])
            .collect::<Vec<_>>();
        Ok(Self {
            partition,
            projection: ProjectionExec::try_new(columns, input)?,
            is_clustered: false,
        })
    }

    /// Tells that rows of a partition come one after the other already, so writes needn't divide or
    /// sort them.
    pub fn with_clustered_rows(mut self, is_clustered: bool) -> Self {
        self.is_clustered = is_clustered;
        self
    }

    /// Puts this step in the place of the projections that compute partitions in a write.
    pub fn replace_projections(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(plan));
            };
            let mut exprs = projection.expr().iter();
            match exprs.find_map(|e| e.expr.downcast_ref::<PartitionExpr>()) {
                Some(partition) => {
                    let values = Self::try_new(partition.clone(), projection.input().clone())?;
                    Ok(Transformed::yes(Arc::new(values) as _))
                }
                None => Ok(Transformed::no(plan)),
            }
        })
        .data()
    }

    pub fn partition(&self) -> &PartitionExpr {
        &self.partition
    }
}

impl DisplayAs for PartitionValuesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "PartitionValuesExec: {}", self.partition)
    }
}

impl ExecutionPlan for PartitionValuesExec {
    fn name(&self) -> &str {
        "PartitionValuesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.projection.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    /// The files that a write makes depend on the partitions of its input.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.projection.input()]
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
            (Some(input), true) => {
                let values = Self::try_new(self.partition.clone(), input)?;
                Ok(Arc::new(values.with_clustered_rows(self.is_clustered)))
            }
            _ => Err(DataFusionError::Internal(
                "PartitionValuesExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.projection.execute(partition, context)
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.projection.partition_statistics(partition)
    }
}

/// The number of the writer that a row goes to, among those of its partition of the table.
const SHARE_COLUMN: &str = "(share)";

/// What a writer gets of a partition of the table, in memory, before others take over. Files are
/// smaller.
const SHARE_SIZE: usize = 128 << 20;
/// How many times more writers a partition gets each time it is too large for those it has. Slower
/// growth would leave most of a large partition to the first ones.
const WRITER_GROWTH: usize = 4;

/// Adds a column that is 0 until a partition of the table gets large, and then one of several
/// numbers. Rows are divided by it and by the partition, so that small partitions have one file, and
/// large ones have several writers.
#[derive(Debug)]
pub struct PartitionSharesExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Of all streams of the task, because one of them can have all rows of a partition.
    shares: Arc<PartitionShares>,
}

impl PartitionSharesExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let share = Arc::new(Field::new(SHARE_COLUMN, DataType::UInt64, false));
        let schema = input.schema();
        let fields = schema.fields().iter().cloned().chain([share]);
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let partitions = input.output_partitioning().partition_count();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partitions),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        Self {
            input,
            schema,
            properties: Arc::new(properties),
            shares: Arc::default(),
        }
    }
}

impl DisplayAs for PartitionSharesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "PartitionSharesExec")
    }
}

impl ExecutionPlan for PartitionSharesExec {
    fn name(&self) -> &str {
        "PartitionSharesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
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
            (Some(input), true) => Ok(Arc::new(Self::new(input))),
            _ => Err(DataFusionError::Internal(
                "PartitionSharesExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task = DistributedTaskContext::from_ctx(&context);
        let sender = Sender {
            task: task.task_index,
            tasks: task.task_count.max(1),
            stream: partition,
        };
        let shares = self.shares.clone();
        let schema = self.schema.clone();
        let rows = self.input.execute(partition, context)?.map(move |batch| {
            let batch = batch?;
            let values = batch
                .column_by_name(PROJECTED_PARTITION_VALUE_COLUMN)
                .ok_or_else(|| DataFusionError::Internal("Rows without a partition".to_string()))?;
            let share = shares.of_rows(values, batch_size(&batch), sender, SHARE_SIZE)?;
            let columns = batch.columns().iter().cloned().chain([share]);
            Ok(RecordBatch::try_new(schema.clone(), columns.collect())?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            rows,
        )))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let statistics = self.input.partition_statistics(partition)?;
        let mut statistics = Arc::unwrap_or_clone(statistics);
        statistics
            .column_statistics
            .push(ColumnStatistics::new_unknown());
        Ok(Arc::new(statistics))
    }
}

#[derive(Debug, Default)]
struct PartitionShares {
    /// Sizes of the partitions so far, by hash. Those with the same hash only change writers sooner.
    sizes: Mutex<HashMap<u64, usize>>,
    random_state: RandomState,
}

impl PartitionShares {
    fn of_rows(
        &self,
        partitions: &ArrayRef,
        size: usize,
        sender: Sender,
        share_size: usize,
    ) -> Result<ArrayRef> {
        let mut hashes = vec![0; partitions.len()];
        create_hashes([partitions], &self.random_state, &mut hashes)?;
        let row_size = size / partitions.len().max(1);
        let mut sizes = self.sizes.lock().unwrap();
        let shares = hashes.chunk_by(|a, b| a == b).flat_map(|rows| {
            let sent = sizes.entry(rows[0]).or_default();
            let before = *sent;
            *sent += rows.len() * row_size;
            (0..rows.len()).map(move |i| sender.share(before + i * row_size, share_size) as u64)
        });
        Ok(Arc::new(shares.collect::<UInt64Array>()))
    }
}

/// The stream that rows come from.
#[derive(Clone, Copy)]
struct Sender {
    task: usize,
    tasks: usize,
    stream: usize,
}

impl Sender {
    /// Tasks don't know how much the others have, so each assumes that they have as much as itself.
    /// It uses only as many shares as its own rows need: a partition that is in one task only would
    /// have many small files otherwise.
    fn share(&self, sent_by_task: usize, share_size: usize) -> usize {
        let all = writers(sent_by_task.saturating_mul(self.tasks), share_size);
        if all == 1 {
            return 0;
        }
        let own = writers(sent_by_task, share_size);
        // Moves on in halves of a share, because one stream can have all rows.
        let nth = (self.stream + sent_by_task / (share_size / 2).max(1)) % own;
        // Tasks start evenly apart. Shares below `all` belong to the time when the partition had
        // fewer writers.
        all + (self.task * all / self.tasks + nth) % all
    }
}

/// The number of writers for a partition of this size.
fn writers(size: usize, share_size: usize) -> usize {
    let mut writers = 1usize;
    while size / share_size >= writers {
        writers = writers.saturating_mul(WRITER_GROWTH);
    }
    writers
}

/// Divides the rows of writes to partitioned tables between the writers, and sorts them for writers
/// that have one file open at a time. Only the last rule can do this: `IcebergWriteExec` doesn't tell
/// the optimizer what it needs, so other rules would undo it.
#[derive(Debug)]
pub struct DividePartitionedWrites;

impl PhysicalOptimizerRule for DividePartitionedWrites {
    fn name(&self) -> &str {
        "DividePartitionedWrites"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let table = if let Some(write) = plan.downcast_ref::<IcebergWriteExec>() {
                write.table()
            } else if let Some(write) = plan.downcast_ref::<ChangeWriteExec>() {
                write.table()
            } else {
                return Ok(Transformed::no(plan));
            };
            let Some(rows) = rows_with_partitions(plan.children()[0]) else {
                return Ok(Transformed::no(plan));
            };
            let is_clustered = rows
                .downcast_ref::<PartitionValuesExec>()
                .is_some_and(|values| values.is_clustered);
            if is_clustered {
                return Ok(Transformed::no(plan));
            }
            let properties = table.metadata().table_properties();
            let keeps_files_open = properties
                .write_datafusion_fanout_enabled()
                .map_err(to_datafusion_error)?;
            let mut input = divide(rows, config.execution.target_partitions)?;
            if !keeps_files_open {
                let partition =
                    Column::new_with_schema(PROJECTED_PARTITION_VALUE_COLUMN, &input.schema())?;
                let order = LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(partition))]);
                input = Arc::new(SortExec::new(order, input).with_preserve_partitioning(true));
            }
            let is_single = plan.output_partitioning().partition_count() == 1;
            let mut write = plan.with_new_children(vec![input])?;
            if is_single {
                // The optimizer has removed the step that did this before.
                write = Arc::new(CoalescePartitionsExec::new(write));
            }
            Ok(Transformed::yes(write))
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The input of a write before other steps divided and sorted it.
fn rows_with_partitions(input: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if input.is::<PartitionValuesExec>() {
        return Some(input.clone());
    }
    let is_arrangement = input.is::<SortExec>()
        || input.is::<RepartitionExec>()
        || input.is::<CoalescePartitionsExec>()
        || input.is::<SortPreservingMergeExec>();
    if is_arrangement {
        rows_with_partitions(input.children().first()?)
    } else {
        None
    }
}

fn divide(rows: Arc<dyn ExecutionPlan>, writers: usize) -> Result<Arc<dyn ExecutionPlan>> {
    let columns = rows.schema().fields().len();
    let shares = Arc::new(PartitionSharesExec::new(rows));
    let schema = shares.schema();
    let column =
        |i: usize| Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>;
    let by = [
        column(schema.index_of(PROJECTED_PARTITION_VALUE_COLUMN)?),
        column(columns),
    ];
    let divided = RepartitionExec::try_new(shares, Partitioning::Hash(by.to_vec(), writers))?;
    let columns = (0..columns).map(|i| (column(i), schema.field(i).name().clone()));
    let columns = columns.collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(
        columns,
        Arc::new(divided),
    )?))
}

#[derive(Debug)]
pub struct WriteInputExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl WriteInputExec {
    pub fn try_new(input: Arc<dyn ExecutionPlan>, nullable: &[bool]) -> Result<Self> {
        let input_schema = input.schema();
        if input_schema.fields().len() != nullable.len() {
            return Err(DataFusionError::Internal(format!(
                "An insert has {} columns, but the table has {}",
                input_schema.fields().len(),
                nullable.len()
            )));
        }
        let fields = input_schema.fields().iter().zip(nullable);
        let fields = fields
            .map(|(field, nullable)| field.as_ref().clone().with_nullable(*nullable))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.properties().output_partitioning().clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        Ok(Self {
            input,
            schema,
            properties: Arc::new(properties),
        })
    }

    pub fn nullable(&self) -> Vec<bool> {
        nullable_columns(&self.schema)
    }
}

impl DisplayAs for WriteInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "WriteInputExec")
    }
}

impl ExecutionPlan for WriteInputExec {
    fn name(&self) -> &str {
        "WriteInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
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
            (Some(input), true) => Ok(Arc::new(Self::try_new(input, &self.nullable())?)),
            _ => Err(DataFusionError::Internal(
                "WriteInputExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema.clone();
        let rows = self
            .input
            .execute(partition, context)?
            .map(move |batch| with_schema(batch?, &schema));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            rows,
        )))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.input.partition_statistics(partition)
    }
}

pub fn with_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && column.logical_null_count() > 0 {
            return Err(DataFusionError::Execution(format!(
                "Column '{}' of the iceberg table can't be null",
                field.name()
            )));
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        batch.columns().to_vec(),
        &options,
    )?)
}

pub fn nullable_columns(schema: &Schema) -> Vec<bool> {
    schema.fields().iter().map(|f| f.is_nullable()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, StringArray};
    use datafusion::arrow::datatypes::UInt64Type;
    use std::collections::HashSet;

    #[test]
    fn large_partitions_get_more_writers() {
        let shares = PartitionShares::default();
        let shares_of = |partitions: &[&str], size: usize, stream: usize| {
            let partitions: ArrayRef = Arc::new(StringArray::from(partitions.to_vec()));
            let sender = Sender {
                task: 0,
                tasks: 1,
                stream,
            };
            let shares = shares.of_rows(&partitions, size, sender, 100).unwrap();
            shares.as_primitive::<UInt64Type>().values().to_vec()
        };
        // Four rows, each half a share. All streams count together.
        assert_eq!(shares_of(&["a", "b", "a", "a"], 200, 0), [0, 0, 0, 6]);
        assert_eq!(shares_of(&["a", "a", "b", "c"], 200, 1), [4, 5, 0, 0]);
        assert_eq!(shares_of(&[], 0, 0), [0u64; 0]);
    }

    /// Sizes of the shares of a partition, when each of these tasks has `size` of it in four streams.
    fn share_sizes(with_rows: usize, tasks: usize, size: usize) -> Vec<usize> {
        let mut sizes = HashMap::<usize, usize>::new();
        for task in 0..with_rows {
            for sent in 0..size {
                let stream = sent % 4;
                let sender = Sender {
                    task,
                    tasks,
                    stream,
                };
                *sizes.entry(sender.share(sent, 128)).or_default() += 1;
            }
        }
        let mut sizes = sizes.into_values().collect::<Vec<_>>();
        sizes.sort();
        sizes
    }

    #[test]
    fn tasks_divide_large_partitions() {
        // Small ones have one file.
        assert_eq!(share_sizes(16, 16, 8), [128]);
        // No writer gets much more than the others, whether many tasks have the rows or one.
        for (tasks, size) in [(16, 100), (16, 1000), (3, 500), (1, 2000)] {
            let sizes = share_sizes(tasks, tasks, size);
            assert!(
                *sizes.last().unwrap() <= 2 * 128,
                "{tasks} tasks: {sizes:?}"
            );
        }
        assert!(share_sizes(16, 16, 100).len() <= 1 + 4 + 16);
        // A partition of one task only has a few small files, although there are other tasks.
        assert_eq!(share_sizes(1, 16, 100), [8, 24, 68]);
        assert!(share_sizes(1, 16, 2000).len() < 40);
    }

    #[test]
    fn streams_use_different_writers_at_once() {
        for tasks in [1, 2, 3, 8, 16] {
            // Large enough for more writers than streams.
            let shares = (0..tasks).flat_map(|task| {
                (0..4).map(move |stream| {
                    let sender = Sender {
                        task,
                        tasks,
                        stream,
                    };
                    sender.share(20 * 128, 128)
                })
            });
            assert_eq!(shares.collect::<HashSet<_>>().len(), tasks * 4);
        }
    }
}
