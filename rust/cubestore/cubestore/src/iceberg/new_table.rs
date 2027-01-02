//! Stores the rows of a query in a new table of Cube Store.
//!
//! Every worker writes its own rows. Nobody reads a chunk before it is activated, so a query that
//! ran twice leaves nothing but files that are deleted later.

use crate::config::ConfigObj;
use crate::iceberg::batch_size;
use crate::iceberg::output::OutputTypes;
use crate::import::limits::ConcurrencyLimits;
use crate::metastore::{Column, ColumnType};
use crate::queryplanner::numeric_ops::stored_decimal;
use crate::sql::table_creator::decimal_type;
use crate::store::ChunkDataStore;
use crate::{CubeError, CubeErrorCauseType};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch, UInt64Array};
use datafusion::arrow::compute::{cast_with_options, concat_batches, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, UInt64Type};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::internal_err;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties,
};
use futures::TryStreamExt;
use itertools::Itertools;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument;

/// Bytes of the rows of a chunk before they are compressed, if the configuration has no limit.
const CHUNK_SIZE: usize = 128 << 20;

/// An id of a chunk, and the size of its file.
pub type StoredChunk = (u64, Option<u64>);

/// Writes chunks from this node.
#[derive(Clone)]
pub struct ChunkWriter {
    chunk_store: Arc<dyn ChunkDataStore>,
    limits: Arc<ConcurrencyLimits>,
    chunk_rows: usize,
    chunk_size: usize,
}

impl Debug for ChunkWriter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "ChunkWriter")
    }
}

impl ChunkWriter {
    pub fn new(
        chunk_store: Arc<dyn ChunkDataStore>,
        limits: Arc<ConcurrencyLimits>,
        config: &dyn ConfigObj,
    ) -> Self {
        let chunk_size = config.wal_split_size_threshold_bytes();
        let chunk_size = chunk_size.and_then(|size| usize::try_from(size).ok());
        Self {
            chunk_store,
            limits,
            chunk_rows: usize::try_from(config.wal_split_threshold()).unwrap_or(usize::MAX),
            chunk_size: chunk_size.unwrap_or(CHUNK_SIZE),
        }
    }
}

/// The table that rows are written to.
#[derive(Clone, Debug)]
pub struct NewTable {
    pub id: u64,
    pub columns: Vec<Column>,
}

/// The columns of a table for these rows, with the types that clients get for them.
pub fn table_columns(rows: &Schema, allow_decimal128: bool) -> Result<Vec<Column>, CubeError> {
    // Clients get these as text, but in a table they stay numbers.
    let fields = rows.fields().iter().map(|field| match field.data_type() {
        DataType::Decimal256(precision, scale) => {
            let stored = stored_decimal(*precision, *scale);
            Arc::new(field.as_ref().clone().with_data_type(stored))
        }
        _ => field.clone(),
    });
    let output = OutputTypes::new(&Schema::new(fields.collect::<Fields>()));
    let fields = output.schema().fields();
    if let Some(name) = fields.iter().map(|field| field.name()).duplicates().next() {
        return Err(CubeError::user(format!(
            "The query of CREATE TABLE returns several columns named '{}'. Give them different aliases.",
            name
        )));
    }
    let columns = fields.iter().enumerate().map(|(i, field)| {
        let column_type = column_type(field.data_type(), allow_decimal128).ok_or_else(|| {
            CubeError::user(format!(
                "Column '{}' has the type {}, which tables of Cube Store can't have",
                field.name(),
                field.data_type()
            ))
        })?;
        Ok(Column::new(field.name().clone(), column_type, i))
    });
    columns.collect()
}

fn column_type(output: &DataType, allow_decimal128: bool) -> Option<ColumnType> {
    Some(match output {
        // Columns of nothing but nulls.
        DataType::Utf8 | DataType::Null => ColumnType::String,
        DataType::Binary => ColumnType::Bytes,
        DataType::Boolean => ColumnType::Boolean,
        DataType::Timestamp(_, _) => ColumnType::Timestamp,
        DataType::Decimal128(precision, scale) => {
            let (mut precision, scale) =
                (u64::from(*precision), u64::try_from(*scale).unwrap_or(0));
            // These get a scale of 10, which must not take digits from the integer part.
            if !allow_decimal128 && (6..10).contains(&scale) {
                precision += 10 - scale;
            }
            decimal_type(Some(precision), Some(scale), allow_decimal128)
        }
        output if output.is_integer() => ColumnType::Int,
        output if output.is_floating() => ColumnType::Float,
        _ => return None,
    })
}

fn result_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("chunk", DataType::UInt64, false),
        Field::new("file_size", DataType::UInt64, true),
    ]))
}

fn result(chunks: &[StoredChunk]) -> Result<RecordBatch> {
    let ids = chunks.iter().map(|(id, _)| *id).collect::<UInt64Array>();
    let sizes = chunks.iter().map(|(_, size)| *size);
    let columns: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(sizes.collect::<UInt64Array>())];
    Ok(RecordBatch::try_new(result_schema(), columns)?)
}

/// Reads what all parts of a write returned.
pub fn stored_chunks(results: &[RecordBatch]) -> Vec<StoredChunk> {
    let chunks = results.iter().flat_map(|batch| {
        let ids = batch.column(0).as_primitive::<UInt64Type>();
        let sizes = batch.column(1).as_primitive::<UInt64Type>();
        ids.values().iter().copied().zip(sizes)
    });
    chunks.collect()
}

/// Stands for the table at the end of the plan.
#[derive(Debug)]
pub struct NewTableProvider {
    table: NewTable,
    schema: SchemaRef,
    writer: ChunkWriter,
}

impl NewTableProvider {
    pub fn new(table: NewTable, writer: ChunkWriter) -> Self {
        Self {
            schema: table_schema(&table.columns),
            table,
            writer,
        }
    }
}

fn table_schema(columns: &[Column]) -> SchemaRef {
    let fields = columns.iter().map(|column| column.into());
    Arc::new(Schema::new(fields.collect::<Vec<Field>>()))
}

#[async_trait]
impl TableProvider for NewTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        internal_err!("A new table can only be written")
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let write = StoreRowsExec::new(self.table.clone(), input, self.writer.clone());
        Ok(Arc::new(CoalescePartitionsExec::new(Arc::new(write))))
    }
}

/// Writes its input to chunks of a new table and returns their ids.
#[derive(Debug)]
pub struct StoreRowsExec {
    table: NewTable,
    input: Arc<dyn ExecutionPlan>,
    writer: ChunkWriter,
    properties: Arc<PlanProperties>,
}

impl StoreRowsExec {
    pub fn new(table: NewTable, input: Arc<dyn ExecutionPlan>, writer: ChunkWriter) -> Self {
        // As many partitions as the input has, although only the first returns something: this
        // tells the planner that the step runs where its input does.
        let properties = PlanProperties::new(
            EquivalenceProperties::new(result_schema()),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            table,
            input,
            writer,
            properties: Arc::new(properties),
        }
    }

    pub fn table(&self) -> &NewTable {
        &self.table
    }
}

impl DisplayAs for StoreRowsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "StoreRowsExec: table={}", self.table.id)
    }
}

impl ExecutionPlan for StoreRowsExec {
    fn name(&self) -> &str {
        "StoreRowsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// All rows of the node go to the same chunks.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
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
            (Some(input), true) => Ok(Arc::new(Self::new(
                self.table.clone(),
                input,
                self.writer.clone(),
            ))),
            _ => internal_err!("StoreRowsExec needs exactly one child"),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition > 0 {
            return Ok(Box::pin(EmptyRecordBatchStream::new(result_schema())));
        }
        // One stream for all rows of the node. Each partition would make small chunks of its own
        // otherwise, and queries are slow until they are merged.
        let rows = if self.input.output_partitioning().partition_count() > 1 {
            CoalescePartitionsExec::new(self.input.clone()).execute(0, context.clone())?
        } else {
            self.input.execute(0, context.clone())?
        };
        // It gives memory back by writing what it has.
        let memory = MemoryConsumer::new("rows of a new table")
            .with_can_spill(true)
            .register(context.memory_pool());
        let store = Storing {
            table: self.table.clone(),
            writer: self.writer.clone(),
            pending: Vec::new(),
            pending_rows: 0,
            memory,
            jobs: JoinSet::new(),
            chunks: Vec::new(),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            result_schema(),
            futures::stream::once(store.run(rows)),
        )))
    }
}

struct Storing {
    table: NewTable,
    writer: ChunkWriter,
    /// Rows for the next chunk.
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    /// Of the pending rows.
    memory: MemoryReservation,
    jobs: JoinSet<Result<Vec<StoredChunk>, CubeError>>,
    chunks: Vec<StoredChunk>,
}

impl Storing {
    async fn run(mut self, mut rows: SendableRecordBatchStream) -> Result<RecordBatch> {
        let output = OutputTypes::new(&rows.schema());
        let schema = table_schema(&self.table.columns);
        while let Some(batch) = rows.try_next().await? {
            // Finds failures before the query ends.
            while let Some(job) = self.jobs.try_join_next() {
                self.finish(job)?;
            }
            if batch.num_rows() > 0 {
                let batch = output.convert(&batch).map_err(store_error)?;
                self.add(to_table_types(&batch, &schema)?).await?;
            }
        }
        self.flush().await?;
        while let Some(job) = self.jobs.join_next().await {
            self.finish(job)?;
        }
        result(&self.chunks)
    }

    async fn add(&mut self, batch: RecordBatch) -> Result<()> {
        let size = batch_size(&batch);
        let mut is_held = self.memory.try_grow(size).is_ok();
        while !is_held {
            // Chunks that are written give their memory back.
            let Some(job) = self.jobs.join_next().await else {
                break;
            };
            self.finish(job)?;
            is_held = self.memory.try_grow(size).is_ok();
        }
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
        let is_full = self.pending_rows >= self.writer.chunk_rows
            || self.memory.size() >= self.writer.chunk_size;
        if is_full || !is_held {
            self.flush().await?;
        }
        Ok(())
    }

    /// Starts to write the pending rows.
    async fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let limits = self.writer.limits.clone();
        // Imports take turns with this.
        let permit = limits.acquire_data_frame().await.map_err(store_error)?;
        let batches = std::mem::take(&mut self.pending);
        self.pending_rows = 0;
        let memory = self.memory.take();
        let chunk_store = self.writer.chunk_store.clone();
        let table = self.table.clone();
        let write = async move {
            let concat = move || concat_batches(&batches[0].schema(), &batches);
            let rows = tokio::task::spawn_blocking(concat).await??;
            let rows = rows.columns().to_vec();
            let written = chunk_store.partition_data(table.id, rows, &table.columns, false);
            let uploads = written.await?;
            drop((memory, permit));
            let mut chunks = Vec::with_capacity(uploads.len());
            for upload in uploads {
                let (chunk, size) = upload.await??;
                chunks.push((chunk.get_id(), size));
            }
            Ok(chunks)
        };
        self.jobs.spawn(write.in_current_span());
        Ok(())
    }

    fn finish(
        &mut self,
        job: Result<Result<Vec<StoredChunk>, CubeError>, JoinError>,
    ) -> Result<()> {
        let chunks = job.map_err(CubeError::from).and_then(|chunks| chunks);
        self.chunks.extend(chunks.map_err(store_error)?);
        Ok(())
    }
}

fn store_error(error: CubeError) -> DataFusionError {
    match error.cause {
        // Something that the user can act on, such as a full disk.
        CubeErrorCauseType::User => DataFusionError::Execution(error.message),
        _ => DataFusionError::External(Box::new(error)),
    }
}

/// A value that doesn't fit is an error, or it would silently be null.
fn to_table_types(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = batch.columns().iter().zip(schema.fields());
    let columns = columns.map(|(column, field)| {
        if column.data_type() == field.data_type() {
            return Ok(column.clone());
        }
        cast_with_options(column, field.data_type(), &options).map_err(|e| {
            DataFusionError::Execution(format!(
                "Can't store a value of the column '{}': {}",
                field.name(),
                e
            ))
        })
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Decimal128Array;

    #[test]
    fn columns_have_types_of_cube_store() {
        let field = |name: &str, data_type| Field::new(name, data_type, true);
        let rows = Schema::new(vec![
            field("text", DataType::Utf8View),
            field("small", DataType::Int16),
            field("date", DataType::Date32),
            field("sketch", DataType::LargeBinary),
            field("price", DataType::Decimal128(18, 2)),
            field("total", DataType::Decimal128(38, 2)),
            field("rate", DataType::Decimal128(18, 6)),
            field("ratio", DataType::Float32),
            field("nothing", DataType::Null),
        ]);
        let types = |allow_decimal128| {
            let columns = table_columns(&rows, allow_decimal128).unwrap();
            let types = columns.iter().map(|column| column.get_column_type());
            types.cloned().collect::<Vec<_>>()
        };
        let decimal96 = |precision| ColumnType::Decimal96 {
            precision,
            scale: 2,
        };
        let expected = |total, rate| {
            vec![
                ColumnType::String,
                ColumnType::Int,
                ColumnType::Timestamp,
                ColumnType::Bytes,
                ColumnType::Decimal {
                    precision: 18,
                    scale: 2,
                },
                total,
                rate,
                ColumnType::Float,
                ColumnType::String,
            ]
        };
        let widened = ColumnType::Decimal96 {
            precision: 22,
            scale: 10,
        };
        assert_eq!(types(false), expected(decimal96(27), widened));
        let declared = ColumnType::Decimal {
            precision: 18,
            scale: 6,
        };
        assert_eq!(types(true), expected(decimal96(38), declared));

        let twice = Schema::new(vec![
            field("a", DataType::Int64),
            field("a", DataType::Boolean),
        ]);
        let error = table_columns(&twice, false).unwrap_err();
        assert!(error.message.contains("'a'"), "{}", error);
    }

    #[test]
    fn values_that_do_not_fit_are_errors() {
        let values = Decimal128Array::from(vec![Some(10i128.pow(30)), None]);
        let values = values.with_precision_and_scale(38, 0).unwrap();
        let schema = Schema::new(vec![Field::new("n", DataType::Decimal128(38, 0), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(values)]).unwrap();
        let narrow = table_schema(&table_columns(&schema, false).unwrap());
        let error = to_table_types(&batch, &narrow).unwrap_err().to_string();
        assert!(error.contains("column 'n'"), "{}", error);
        let wide = table_schema(&table_columns(&schema, true).unwrap());
        assert_eq!(to_table_types(&batch, &wide).unwrap().num_rows(), 2);
    }

    #[test]
    fn results_are_gathered() {
        let results = [
            result(&[(3, Some(10)), (4, None)]).unwrap(),
            result(&[]).unwrap(),
            result(&[(1, Some(5))]).unwrap(),
        ];
        assert_eq!(
            stored_chunks(&results),
            [(3, Some(10)), (4, None), (1, Some(5))]
        );
    }
}
