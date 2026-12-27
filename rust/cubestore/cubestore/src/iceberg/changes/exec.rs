//! Writes the new versions of changed rows, and gathers where the old ones are.

use crate::iceberg::write::with_schema;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, LargeBinaryArray, RecordBatch, StringArray,
};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
    collect, execute_stream, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{schema_to_arrow_schema, PROJECTED_PARTITION_VALUE_COLUMN};
use iceberg::metadata_columns::{
    row_id_field, RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::{FormatVersion, NestedFieldRef};
use iceberg::table::Table;
use iceberg::Runtime;
use iceberg_datafusion::to_datafusion_error;
use iceberg_datafusion::write::IcebergWriteExec;
use parking_lot::Mutex;
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::Arc;

/// True for rows that are written, false for those that are only deleted.
pub const IS_WRITTEN_COLUMN: &str = "(written)";

/// Bytes that a position takes at most, unless it is alone in its part of a bitmap.
const POSITION_SIZE: usize = 8;
/// Estimated bytes to gather before the size of the bitmaps is measured again.
const MEASURE_INTERVAL: usize = 1 << 20;

/// Positions of changed rows by the path of their file.
pub type Positions = HashMap<String, RoaringTreemap>;

/// The input has the columns of the table, if rows are written, and then `_file`, `_pos` and
/// `IS_WRITTEN_COLUMN`. The first two are null in rows that are new. A column `_row_id` with the ids
/// of the old rows can follow.
#[derive(Debug)]
pub struct ChangeWriteExec {
    table: Table,
    input: Arc<dyn ExecutionPlan>,
    writes_rows: bool,
    properties: Arc<PlanProperties>,
}

impl ChangeWriteExec {
    pub fn new(table: Table, input: Arc<dyn ExecutionPlan>, writes_rows: bool) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(result_schema()),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            table,
            input,
            writes_rows,
            properties: Arc::new(properties),
        }
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn writes_rows(&self) -> bool {
        self.writes_rows
    }
}

/// Each row has either data files that were written, as `IcebergWriteExec` returns them, or the
/// positions in a file, or how many rows are changed.
fn result_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("data_files", DataType::LargeBinary, true),
        Field::new("file", DataType::Utf8, true),
        Field::new("positions", DataType::LargeBinary, true),
        Field::new("rows", DataType::Int64, true),
    ]))
}

fn result(
    data_files: Vec<Option<&[u8]>>,
    positions: Vec<(String, RoaringTreemap)>,
    rows: Option<u64>,
) -> Result<RecordBatch> {
    let (files, others) = (data_files.len(), positions.len());
    let total = files + others + rows.is_some() as usize;
    let mut serialized = Vec::with_capacity(others);
    for (_, positions) in &positions {
        let mut bytes = Vec::with_capacity(positions.serialized_size());
        positions.serialize_into(&mut bytes)?;
        serialized.push(bytes);
    }
    let paths = positions.iter().map(|(path, _)| Some(path.as_str()));
    let rows = rows.map(|rows| i64::try_from(rows).unwrap_or(i64::MAX));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(LargeBinaryArray::from_iter(
            data_files.into_iter().chain((files..total).map(|_| None)),
        )),
        Arc::new(StringArray::from_iter(padded(paths, files, total))),
        Arc::new(LargeBinaryArray::from_iter(padded(
            serialized.iter().map(|bytes| Some(bytes.as_slice())),
            files,
            total,
        ))),
        Arc::new(Int64Array::from_iter(
            (0..files + others).map(|_| None).chain(rows.map(Some)),
        )),
    ];
    Ok(RecordBatch::try_new(result_schema(), columns)?)
}

fn padded<T>(
    values: impl ExactSizeIterator<Item = Option<T>>,
    before: usize,
    total: usize,
) -> impl Iterator<Item = Option<T>> {
    let after = total - before - values.len();
    let nulls = |count| std::iter::repeat_with(|| None).take(count);
    nulls(before).chain(values).chain(nulls(after))
}

/// What the parts of a statement did together.
pub struct WrittenChanges {
    /// Avro files with the entries of data files.
    pub data_files: Vec<Vec<u8>>,
    pub positions: Positions,
    pub rows: u64,
    /// A row was changed twice, so nothing can be committed.
    pub has_repeated: bool,
    /// Held until the commit ends.
    pub memory: MemoryReservation,
}

impl WrittenChanges {
    pub async fn gather(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Result<Self> {
        let mut all = Self::new(&context);
        let mut results = execute_stream(plan, context)?;
        while let Some(batch) = results.try_next().await? {
            all.add(&batch)?;
        }
        Ok(all)
    }

    fn new(context: &TaskContext) -> Self {
        Self {
            data_files: Vec::new(),
            positions: Positions::new(),
            rows: 0,
            has_repeated: false,
            memory: MemoryConsumer::new("changes to commit").register(context.memory_pool()),
        }
    }

    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let data_files = batch.column(0).as_binary::<i64>();
        let paths = batch.column(1).as_string::<i32>();
        let positions = batch.column(2).as_binary::<i64>();
        let rows = batch.column(3).as_primitive::<Int64Type>();
        let sizes = data_files
            .iter()
            .chain(positions)
            .flatten()
            .map(<[u8]>::len);
        self.memory.try_grow(sizes.sum())?;
        self.data_files
            .extend(data_files.iter().flatten().map(<[u8]>::to_vec));
        for (path, positions) in paths.iter().zip(positions).filter_map(|(p, b)| p.zip(b)) {
            let positions = RoaringTreemap::deserialize_from(positions)?;
            let known = self.positions.entry(path.to_string()).or_default();
            self.has_repeated |= !known.is_disjoint(&positions);
            *known |= positions;
        }
        let rows = rows.iter().flatten().map(|rows| rows.unsigned_abs());
        self.rows = rows.fold(self.rows, u64::saturating_add);
        Ok(())
    }
}

pub const MATCHED_TWICE: &str =
    "MERGE can't change a row of the iceberg table twice: it matched more than one source row";

struct Gathered {
    positions: Positions,
    rows: u64,
    memory: MemoryReservation,
    unmeasured: usize,
}

impl Gathered {
    fn new(context: &TaskContext) -> Self {
        Self {
            positions: Positions::new(),
            rows: 0,
            memory: MemoryConsumer::new("positions of changed rows")
                .register(context.memory_pool()),
            unmeasured: 0,
        }
    }

    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let paths = column(batch, RESERVED_COL_NAME_FILE)?;
        let paths = paths.as_string_view_opt().ok_or_else(|| {
            DataFusionError::Internal(format!("Paths of files are {}", paths.data_type()))
        })?;
        let positions = column(batch, RESERVED_COL_NAME_POS)?;
        let positions = positions
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| DataFusionError::Internal("Positions aren't integers".to_string()))?;
        let path_of = |row: usize| paths.is_valid(row).then(|| paths.value(row));
        let mut start = 0;
        while start < batch.num_rows() {
            let path = path_of(start);
            let rows = start..batch.num_rows();
            let end = { rows }.find(|row| path_of(*row) != path);
            let end = end.unwrap_or(batch.num_rows());
            if let Some(path) = path {
                self.add_positions(path, &positions.values()[start..end])?;
            }
            start = end;
        }
        self.rows += batch.num_rows() as u64;
        self.unmeasured += batch.num_rows() * POSITION_SIZE;
        if self.unmeasured >= MEASURE_INTERVAL {
            let sizes = self.positions.iter();
            let size = sizes.map(|(path, positions)| path.len() + positions.serialized_size());
            self.memory.try_resize(size.sum())?;
            self.unmeasured = 0;
        }
        Ok(())
    }

    fn add_positions(&mut self, path: &str, positions: &[i64]) -> Result<()> {
        if !self.positions.contains_key(path) {
            self.positions
                .insert(path.to_string(), RoaringTreemap::new());
        }
        let Some(known) = self.positions.get_mut(path) else {
            return Ok(());
        };
        for position in positions {
            let position = u64::try_from(*position).map_err(|_| {
                DataFusionError::Internal(format!("Position {} in {}", position, path))
            })?;
            if !known.insert(position) {
                return Err(DataFusionError::Execution(MATCHED_TWICE.to_string()));
            }
        }
        Ok(())
    }

    fn take_result(&mut self) -> Result<RecordBatch> {
        let positions = std::mem::take(&mut self.positions);
        result(Vec::new(), positions.into_iter().collect(), Some(self.rows))
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| DataFusionError::Internal(format!("Changed rows have no column {}", name)))
}

/// The table for a writer that stores metadata of rows too, such as their ids. Rows with null there
/// get their id from the place in the file. This schema is never committed.
pub fn with_stored_metadata(
    table: &Table,
    fields: impl IntoIterator<Item = NestedFieldRef>,
) -> iceberg::Result<Table> {
    let metadata = table.metadata().clone();
    let schema = metadata.current_schema().as_ref().clone();
    let schema = schema.into_builder().with_fields(fields).build()?;
    let metadata = metadata
        .into_builder(None)
        .add_current_schema(schema)?
        .build()?
        .metadata;
    Table::builder()
        .identifier(table.identifier().clone())
        .file_io(table.file_io().clone())
        .metadata(metadata)
        .runtime(Runtime::try_current()?)
        .build()
}

/// Takes the rows to write from a batch, without the columns that are not in the table.
fn rows_to_write(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let is_written = column(batch, IS_WRITTEN_COLUMN)?;
    let is_written = is_written
        .as_boolean_opt()
        .ok_or_else(|| DataFusionError::Internal("Unknown rows to write".to_string()))?;
    let columns = schema.fields().iter();
    let columns = columns.map(|field| Ok(batch.schema_ref().index_of(field.name())?));
    let batch = batch.project(&columns.collect::<Result<Vec<_>>>()?)?;
    let batch = if is_written.null_count() == 0 && is_written.true_count() == batch.num_rows() {
        batch
    } else {
        filter_record_batch(&batch, is_written)?
    };
    with_schema(batch, schema)
}

/// Passes on rows that are read elsewhere, once.
struct RowsToWrite {
    schema: SchemaRef,
    rows: Mutex<Option<SendableRecordBatchStream>>,
}

impl std::fmt::Debug for RowsToWrite {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowsToWrite").finish_non_exhaustive()
    }
}

impl PartitionStream for RowsToWrite {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _context: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.rows.lock().take().unwrap_or_else(|| {
            let error = DataFusionError::Internal("Changed rows were read twice".to_string());
            let error = futures::stream::iter([Err(error)]);
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), error))
        })
    }
}

impl DisplayAs for ChangeWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "ChangeWriteExec: table={}, writes_rows={}",
            self.table.identifier(),
            self.writes_rows
        )
    }
}

impl ExecutionPlan for ChangeWriteExec {
    fn name(&self) -> &str {
        "ChangeWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// Rows have to come partition by partition, unless a file of each partition is open.
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        let properties = self.table.metadata().table_properties();
        let keeps_files_open = properties.write_datafusion_fanout_enabled();
        if !self.writes_rows || matches!(keeps_files_open, Ok(true)) {
            return vec![None];
        }
        let partition =
            Column::new_with_schema(PROJECTED_PARTITION_VALUE_COLUMN, &self.input.schema());
        let order = partition.ok().map(|partition| {
            LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(partition))])
        });
        vec![order.map(OrderingRequirements::from)]
    }

    /// Every partition writes at least one file.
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
                self.writes_rows,
            ))),
            _ => Err(DataFusionError::Internal(
                "ChangeWriteExec needs exactly one child".to_string(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut changed = self.input.execute(partition, context.clone())?;
        let mut gathered = Gathered::new(&context);
        if !self.writes_rows {
            let result = async move {
                while let Some(batch) = changed.try_next().await? {
                    gathered.add(&batch)?;
                }
                gathered.take_result()
            };
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                result_schema(),
                futures::stream::once(result),
            )));
        }

        // Tables of earlier versions can have a column of their own with this name.
        let has_row_ids = self.table.metadata().format_version() >= FormatVersion::V3
            && self
                .input
                .schema()
                .index_of(RESERVED_COL_NAME_ROW_ID)
                .is_ok();
        let table = if has_row_ids {
            with_stored_metadata(&self.table, [row_id_field().clone()])
                .map_err(to_datafusion_error)?
        } else {
            self.table.clone()
        };
        let schema = schema_to_arrow_schema(table.metadata().current_schema())
            .map_err(to_datafusion_error)?;
        let partition_values = self.input.schema();
        let partition_values = partition_values
            .column_with_name(PROJECTED_PARTITION_VALUE_COLUMN)
            .map(|(_, field)| Arc::new(field.clone()));
        let fields = schema.fields().iter().cloned().chain(partition_values);
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));

        let gathered = Arc::new(Mutex::new(gathered));
        let (gather, to_write) = (gathered.clone(), schema.clone());
        let rows = changed.map(move |batch| {
            let batch = batch?;
            gather.lock().add(&batch)?;
            rows_to_write(&batch, &to_write)
        });
        let rows = rows.try_filter(|batch| futures::future::ready(batch.num_rows() > 0));
        let rows = RowsToWrite {
            schema: schema.clone(),
            rows: Mutex::new(Some(Box::pin(RecordBatchStreamAdapter::new(
                schema.clone(),
                rows,
            )))),
        };
        let rows = StreamingTableExec::try_new(schema, vec![Arc::new(rows)], None, [], false, None);
        let write = IcebergWriteExec::new(table, Arc::new(rows?));
        let results = async move {
            let written = collect(Arc::new(write), context).await?;
            let mut results = Vec::with_capacity(written.len() + 1);
            for batch in &written {
                let files = batch.column(0).as_binary_opt::<i64>().ok_or_else(|| {
                    DataFusionError::Internal("Unexpected result of a write".to_string())
                })?;
                results.push(Ok(result(files.iter().collect(), Vec::new(), None)?));
            }
            results.push(gathered.lock().take_result());
            Ok::<_, DataFusionError>(futures::stream::iter(results))
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            result_schema(),
            futures::stream::once(results).try_flatten(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    fn positions(path: &str, positions: &[u64]) -> Vec<(String, RoaringTreemap)> {
        vec![(path.to_string(), positions.iter().copied().collect())]
    }

    #[test]
    fn results_are_gathered() {
        let results = [
            result(vec![Some(b"x")], Vec::new(), None).unwrap(),
            result(Vec::new(), positions("a", &[1, 1 << 40]), Some(2)).unwrap(),
            result(Vec::new(), positions("a", &[2]), Some(1)).unwrap(),
        ];
        let gather = |results: &[RecordBatch]| {
            let mut all = WrittenChanges::new(&TaskContext::default());
            results.iter().for_each(|batch| all.add(batch).unwrap());
            all
        };
        let all = gather(&results);
        assert_eq!(all.data_files, vec![b"x".to_vec()]);
        assert_eq!(all.rows, 3);
        assert_eq!(
            all.positions["a"].iter().collect::<Vec<_>>(),
            [1, 2, 1 << 40]
        );

        let twice = result(Vec::new(), positions("a", &[2]), Some(1)).unwrap();
        assert!(!all.has_repeated);
        let all = gather(&[results[2].clone(), twice]);
        assert!(all.has_repeated);
    }

    #[test]
    fn gathered_results_count_as_memory() {
        let runtime = RuntimeEnvBuilder::new().with_memory_limit(10_000, 1.0);
        let context = TaskContext::default().with_runtime(runtime.build_arc().unwrap());
        let mut all = WrittenChanges::new(&context);
        // Bitmaps of about 6 KB.
        let batch = |path| {
            let scattered = (0..3000).map(|n| n * 20).collect::<Vec<_>>();
            result(Vec::new(), positions(path, &scattered), None).unwrap()
        };
        all.add(&batch("a")).unwrap();
        assert!(all.memory.size() >= 6000, "{}", all.memory.size());
        let error = all.add(&batch("b")).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        drop(all);
        assert_eq!(context.memory_pool().reserved(), 0);
    }
}
