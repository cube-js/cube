use datafusion::arrow::array::{Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::Statistics;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::StreamExt;
use iceberg::arrow::PROJECTED_PARTITION_VALUE_COLUMN;
use iceberg_datafusion::to_datafusion_error;
use iceberg_datafusion::write::{IcebergWriteExec, PartitionExpr};
use std::fmt::Formatter;
use std::sync::Arc;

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

    /// Tells that rows of a partition come one after the other already, so writes needn't sort.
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

/// Sorts the input of writes that have one file open at a time. `IcebergWriteExec` doesn't tell the
/// optimizer that it needs this, so the sort that a write is planned with is lost.
#[derive(Debug)]
pub struct SortPartitionedWrites;

impl PhysicalOptimizerRule for SortPartitionedWrites {
    fn name(&self) -> &str {
        "SortPartitionedWrites"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(write) = plan.downcast_ref::<IcebergWriteExec>() else {
                return Ok(Transformed::no(plan));
            };
            let metadata = write.table().metadata();
            let properties = metadata.table_properties();
            let keeps_files_open = properties
                .write_datafusion_fanout_enabled()
                .map_err(to_datafusion_error)?;
            let input = write.children()[0].clone();
            let is_clustered = input
                .downcast_ref::<PartitionValuesExec>()
                .is_some_and(|values| values.is_clustered);
            if metadata.default_partition_spec().is_unpartitioned()
                || keeps_files_open
                || is_clustered
            {
                return Ok(Transformed::no(plan));
            }
            let partition =
                Column::new_with_schema(PROJECTED_PARTITION_VALUE_COLUMN, &input.schema())?;
            let order = LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(partition))]);
            if input
                .equivalence_properties()
                .ordering_satisfy(order.clone())?
            {
                return Ok(Transformed::no(plan));
            }
            let input = Arc::new(SortExec::new(order, input).with_preserve_partitioning(true));
            Ok(Transformed::yes(plan.with_new_children(vec![input])?))
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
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
