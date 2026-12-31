use crate::iceberg::broadcast_join::BroadcastJoinExec;
use crate::iceberg::changes::ChangeWriteExec;
use crate::iceberg::cube_store::{CubeStoreScan, CubeStoreScanExec, CubeStoreTables};
use crate::iceberg::join_filters::{FileBounds, ScanFilters};
use crate::iceberg::new_table::{NewTable, StoreRowsExec};
use crate::iceberg::scan::IcebergScan;
use crate::iceberg::spilling_aggregate::SpillingAggregateExec;
use crate::iceberg::spilling_join::SpillingJoinExec;
use crate::iceberg::spilling_sort::SpillingSortExec;
use crate::iceberg::splits::{
    share_schema, with_partition, without_dropped_partitions, IcebergSplits,
};
use crate::iceberg::stages::{MaterializeExec, StageStore, StageTask};
use crate::iceberg::step_wrapper::WrappedStep;
use crate::iceberg::storage::IcebergStorageFactory;
use crate::iceberg::write::{PartitionSharesExec, PartitionValuesExec, WriteInputExec};
use crate::metastore::Column;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{internal_err, DataFusionError};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{self, PhysicalExprNode};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::scan::FileScanTask;
use iceberg::spec::{Literal, PartitionSpec, PrimitiveLiteral, Schema, Struct, TableMetadata};
use iceberg::table::Table;
use iceberg::TableIdent;
use iceberg_datafusion::to_datafusion_error;
use iceberg_datafusion::write::{IcebergWriteExec, PartitionExpr};
use prost::Message;
use serde::de::DeserializeOwned;
use serde::ser::Serialize as SerializeTrait;
use serde_bytes::ByteBuf;
use serde_derive::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

/// Sends the Iceberg steps of a plan to workers. A worker opens files with storage settings from
/// the plan and the rules on allowed locations of its own.
#[derive(Debug)]
pub struct IcebergCodec {
    storage: Arc<IcebergStorageFactory>,
    runtime: iceberg::Runtime,
    stages: Option<Arc<StageStore>>,
    tables: CubeStoreTables,
}

impl IcebergCodec {
    pub fn new(
        storage: Arc<IcebergStorageFactory>,
        runtime: iceberg::Runtime,
        stages: Option<Arc<StageStore>>,
        tables: CubeStoreTables,
    ) -> Self {
        Self {
            storage,
            runtime,
            stages,
            tables,
        }
    }

    fn file_io(&self, properties: HashMap<String, String>) -> FileIO {
        FileIOBuilder::new(self.storage.clone())
            .with_props(properties)
            .build()
    }
}

/// Workers run only plans of their own version, so this can change freely.
#[derive(Serialize, Deserialize)]
enum Step {
    Scan(ScanStep),
    Write(WriteStep),
    PartitionValues(PartitionStep),
    PartitionShares,
    WriteInput(WriteInputStep),
    WriteChanges(ChangeStep),
    SpillingJoin,
    SpillingAggregate,
    BroadcastJoin,
    SpillingSort,
    Materialize(Vec<StageTask>),
    CubeStoreScan(CubeStoreScanStep),
    StoreRows(StoreRowsStep),
}

#[derive(Serialize, Deserialize)]
struct StoreRowsStep {
    table: u64,
    columns: Vec<Column>,
}

#[derive(Serialize, Deserialize)]
struct CubeStoreScanStep {
    #[serde(with = "serde_bytes")]
    schema: Vec<u8>,
    scan: CubeStoreScan,
}

#[derive(Serialize, Deserialize)]
struct ScanStep {
    #[serde(with = "serde_bytes")]
    schema: Vec<u8>,
    storage: HashMap<String, String>,
    limit: Option<usize>,
    groups: Vec<Vec<FileScanTask>>,
    decimals: Vec<PartitionDecimal>,
    /// Those that joins set, and what they need.
    filters: Vec<ByteBuf>,
    filter_wait: Duration,
    retyped: BTreeSet<i32>,
    bounds: FileBounds,
    is_hive: bool,
}

/// A value of the partition of a split. Tasks write decimals in a form that they can't read.
#[derive(Serialize, Deserialize)]
struct PartitionDecimal {
    group: usize,
    split: usize,
    field: usize,
    value: i128,
}

/// The metadata is JSON because other formats lose the difference between its versions.
#[derive(Serialize, Deserialize)]
struct WriteStep {
    table: TableIdent,
    metadata: String,
    metadata_location: Option<String>,
    storage: HashMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct ChangeStep {
    write: WriteStep,
    writes_rows: bool,
}

#[derive(Serialize, Deserialize)]
struct PartitionStep {
    spec: String,
    schema: String,
}

#[derive(Serialize, Deserialize)]
struct WriteInputStep {
    nullable: Vec<bool>,
}

fn encode_error(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Compressed because every split repeats the schema and the filter.
fn encode<T: SerializeTrait>(value: &T) -> Result<Vec<u8>> {
    let bytes = rmp_serde::to_vec_named(value).map_err(encode_error)?;
    Ok(zstd::encode_all(bytes.as_slice(), 1)?)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let decoder = zstd::Decoder::new(bytes)?;
    rmp_serde::from_read(decoder).map_err(encode_error)
}

fn decode_schema(bytes: &[u8]) -> Result<SchemaRef> {
    let schema = protobuf::Schema::decode(bytes).map_err(encode_error)?;
    let schema = datafusion::arrow::datatypes::Schema::try_from(&schema)?;
    Ok(Arc::new(schema))
}

fn encode_scan(
    source: &IcebergScan,
    splits: &IcebergSplits,
    filters: Vec<ByteBuf>,
) -> Result<ScanStep> {
    let schema = protobuf::Schema::try_from(source.schema().as_ref())?;
    let groups = splits.groups().iter();
    let groups = groups.map(|splits| splits.iter().map(without_dropped_partitions).collect());
    let mut groups = groups.collect::<Result<Vec<_>>>()?;
    let decimals = take_decimals(&mut groups)?;
    Ok(ScanStep {
        schema: schema.encode_to_vec(),
        storage: source.file_io().config().props().clone(),
        limit: source.limit(),
        groups,
        decimals,
        filters,
        filter_wait: source.filters().wait(),
        retyped: source.filters().retyped().clone(),
        bounds: source.filters().bounds_of(splits.groups().iter().flatten()),
        is_hive: source.has_hive_files(),
    })
}

/// Leaves null in the place of each decimal.
fn take_decimals(groups: &mut [Vec<FileScanTask>]) -> Result<Vec<PartitionDecimal>> {
    let mut decimals = Vec::new();
    for (group, splits) in groups.iter_mut().enumerate() {
        for (split, task) in splits.iter_mut().enumerate() {
            let known = decimals.len();
            let values = task.partition().into_iter().flat_map(|p| p.fields());
            let values = values.enumerate().map(|(field, value)| match value {
                Some(Literal::Primitive(PrimitiveLiteral::Int128(value))) => {
                    decimals.push(PartitionDecimal {
                        group,
                        split,
                        field,
                        value: *value,
                    });
                    None
                }
                other => other.clone(),
            });
            let partition = values.collect::<Struct>();
            if decimals.len() > known {
                *task = with_partition(task, partition)?;
            }
        }
    }
    Ok(decimals)
}

fn put_decimals(groups: &mut [Vec<FileScanTask>], decimals: Vec<PartitionDecimal>) -> Result<()> {
    for decimal in decimals {
        let task = groups.get_mut(decimal.group);
        let task = task.and_then(|splits| splits.get_mut(decimal.split));
        let Some((task, partition)) = task.and_then(|t| t.partition().cloned().map(|p| (t, p)))
        else {
            return internal_err!("A scan has a decimal of an unknown split");
        };
        let mut values = partition.into_iter().collect::<Vec<_>>();
        let Some(value) = values.get_mut(decimal.field) else {
            return internal_err!("A scan has a decimal of an unknown partition field");
        };
        *value = Some(Literal::decimal(decimal.value));
        *task = with_partition(task, Struct::from_iter(values))?;
    }
    Ok(())
}

fn encode_write(table: &Table) -> Result<WriteStep> {
    Ok(WriteStep {
        table: table.identifier().clone(),
        metadata: serde_json::to_string(table.metadata()).map_err(encode_error)?,
        metadata_location: table.metadata_location().map(str::to_string),
        storage: table.file_io().config().props().clone(),
    })
}

impl IcebergCodec {
    fn decode_scan(
        &self,
        mut step: ScanStep,
        ctx: &TaskContext,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = decode_schema(&step.schema)?;
        put_decimals(&mut step.groups, step.decimals)?;
        let shared = step.groups.iter().flatten().next().map(|s| s.schema_ref());
        let groups = match shared {
            Some(shared) => step
                .groups
                .into_iter()
                .map(|splits| {
                    splits
                        .into_iter()
                        .map(|s| share_schema(s, &shared))
                        .collect()
                })
                .collect::<Result<Vec<_>>>()?,
            None => step.groups,
        };
        let file_io = self.file_io(step.storage);
        // The converter gives a join in the same plan and its scans the same filter.
        let filters = step.filters.iter().map(|filter| {
            let filter = PhysicalExprNode::decode(filter.as_slice()).map_err(encode_error)?;
            let ctx = PhysicalPlanDecodeContext::new(ctx, self);
            converter.proto_to_physical_expr(&filter, &schema, &ctx)
        });
        let filters = filters.collect::<Result<Vec<_>>>()?;
        let source = IcebergScan::new(
            ctx.session_config(),
            schema,
            file_io.clone(),
            ArrowReaderBuilder::new(file_io, self.runtime.clone()),
            Arc::new(IcebergSplits::from_groups(groups)),
        )
        .with_limit(step.limit)
        .with_filters(ScanFilters::received(
            filters,
            step.filter_wait,
            step.retyped,
            step.bounds,
        ));
        let source = if step.is_hive {
            source.with_hive_files()
        } else {
            source
        };
        Ok(DataSourceExec::from_data_source(source))
    }

    fn decode_table(&self, step: WriteStep) -> Result<Table> {
        let metadata: TableMetadata = serde_json::from_str(&step.metadata).map_err(encode_error)?;
        let mut table = Table::builder()
            .identifier(step.table)
            .metadata(metadata)
            .file_io(self.file_io(step.storage))
            .runtime(self.runtime.clone());
        if let Some(location) = step.metadata_location {
            table = table.metadata_location(location);
        }
        table.build().map_err(to_datafusion_error)
    }
}

fn encode_partition_values(values: &PartitionValuesExec) -> Result<PartitionStep> {
    let partition = values.partition();
    Ok(PartitionStep {
        spec: serde_json::to_string(partition.partition_spec()).map_err(encode_error)?,
        schema: serde_json::to_string(partition.table_schema()).map_err(encode_error)?,
    })
}

fn decode_partition_values(
    step: PartitionStep,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let spec: PartitionSpec = serde_json::from_str(&step.spec).map_err(encode_error)?;
    let schema: Schema = serde_json::from_str(&step.schema).map_err(encode_error)?;
    let partition = PartitionExpr::try_new(Arc::new(spec), Arc::new(schema))?;
    Ok(Arc::new(PartitionValuesExec::try_new(partition, input)?))
}

fn encode_write_input(input: &WriteInputExec) -> WriteInputStep {
    WriteInputStep {
        nullable: input.nullable(),
    }
}

fn decode_write_input(
    step: WriteInputStep,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(WriteInputExec::try_new(input, &step.nullable)?))
}

fn only_input(inputs: &[Arc<dyn ExecutionPlan>]) -> Result<Arc<dyn ExecutionPlan>> {
    match inputs {
        [input] => Ok(input.clone()),
        _ => Err(DataFusionError::Internal(format!(
            "Iceberg step has {} inputs",
            inputs.len()
        ))),
    }
}

/// The Iceberg scan of a plan step, if it is one.
pub fn iceberg_scan(plan: &dyn ExecutionPlan) -> Option<(&IcebergScan, &IcebergSplits)> {
    let source = plan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<IcebergScan>()?;
    Some((source, source.splits()?))
}

/// The scan of a stage that was prepared for a worker is sent as it was before, and prepared again.
fn scan_to_send(plan: &dyn ExecutionPlan) -> Option<(&IcebergScan, &IcebergSplits)> {
    let source = plan.downcast_ref::<DataSourceExec>()?.data_source();
    let source = source.downcast_ref::<IcebergScan>()?;
    Some((source, source.planned_splits()?))
}

impl PhysicalExtensionCodec for IcebergCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match decode(buf)? {
            Step::Scan(step) => self.decode_scan(step, ctx, proto_converter),
            Step::Write(step) => {
                let table = self.decode_table(step)?;
                Ok(Arc::new(IcebergWriteExec::new(table, only_input(inputs)?)))
            }
            Step::WriteChanges(step) => {
                let table = self.decode_table(step.write)?;
                let input = only_input(inputs)?;
                let write = ChangeWriteExec::new(table, input, step.writes_rows);
                Ok(Arc::new(write))
            }
            Step::PartitionValues(step) => decode_partition_values(step, only_input(inputs)?),
            Step::PartitionShares => Ok(Arc::new(PartitionSharesExec::new(only_input(inputs)?))),
            Step::WriteInput(step) => decode_write_input(step, only_input(inputs)?),
            Step::Materialize(tasks) => {
                let input = only_input(inputs)?;
                let stage = MaterializeExec::new(input, tasks, self.stages.clone());
                Ok(Arc::new(stage.for_worker(ctx)?))
            }
            Step::CubeStoreScan(step) => {
                let schema = decode_schema(&step.schema)?;
                let scan = CubeStoreScanExec::new(step.scan, schema, self.tables.clone());
                Ok(Arc::new(scan))
            }
            Step::StoreRows(step) => {
                let table = NewTable {
                    id: step.table,
                    columns: step.columns,
                };
                let writer = self.tables.writer().clone();
                let write = StoreRowsExec::new(table, only_input(inputs)?, writer);
                Ok(Arc::new(write))
            }
            Step::SpillingJoin => Ok(Arc::new(SpillingJoinExec::try_new(only_input(inputs)?)?)),
            Step::SpillingSort => Ok(Arc::new(SpillingSortExec::try_new(only_input(inputs)?)?)),
            Step::SpillingAggregate => {
                let step = SpillingAggregateExec::try_new(only_input(inputs)?)?;
                Ok(Arc::new(step))
            }
            Step::BroadcastJoin => Ok(Arc::new(BroadcastJoinExec::try_new(only_input(inputs)?)?)),
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let step = if let Some((scan, splits)) = scan_to_send(node.as_ref()) {
            let filters = scan.filters().exprs().iter().map(|filter| {
                let filter = proto_converter.physical_expr_to_proto(filter, self)?;
                Ok(ByteBuf::from(filter.encode_to_vec()))
            });
            Step::Scan(encode_scan(scan, splits, filters.collect::<Result<_>>()?)?)
        } else if let Some(write) = node.downcast_ref::<IcebergWriteExec>() {
            Step::Write(encode_write(write.table())?)
        } else if let Some(write) = node.downcast_ref::<ChangeWriteExec>() {
            Step::WriteChanges(ChangeStep {
                write: encode_write(write.table())?,
                writes_rows: write.writes_rows(),
            })
        } else if let Some(values) = node.downcast_ref::<PartitionValuesExec>() {
            Step::PartitionValues(encode_partition_values(values)?)
        } else if node.is::<PartitionSharesExec>() {
            Step::PartitionShares
        } else if let Some(input) = node.downcast_ref::<WriteInputExec>() {
            Step::WriteInput(encode_write_input(input))
        } else if let Some(stage) = node.downcast_ref::<MaterializeExec>() {
            Step::Materialize(stage.tasks().to_vec())
        } else if let Some(scan) = node.downcast_ref::<CubeStoreScanExec>() {
            Step::CubeStoreScan(CubeStoreScanStep {
                schema: protobuf::Schema::try_from(scan.schema().as_ref())?.encode_to_vec(),
                scan: scan.scan().clone(),
            })
        } else if let Some(write) = node.downcast_ref::<StoreRowsExec>() {
            Step::StoreRows(StoreRowsStep {
                table: write.table().id,
                columns: write.table().columns.clone(),
            })
        } else if node.is::<SpillingJoinExec>() {
            Step::SpillingJoin
        } else if node.is::<SpillingAggregateExec>() {
            Step::SpillingAggregate
        } else if node.is::<BroadcastJoinExec>() {
            Step::BroadcastJoin
        } else if node.is::<SpillingSortExec>() {
            Step::SpillingSort
        } else {
            return Err(DataFusionError::Internal(format!(
                "{} can't run on workers",
                node.name()
            )));
        };
        buf.extend(encode(&step)?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::statistics::ColumnBounds;
    use iceberg::spec::{Datum, PrimitiveType};

    fn decimal(precision: u32, scale: u32) -> PrimitiveType {
        PrimitiveType::Decimal { precision, scale }
    }

    #[test]
    fn bounds_of_all_types_can_be_sent() {
        let values = [
            Datum::bool(true),
            Datum::int(-1),
            Datum::long(i64::MIN),
            Datum::float(f32::INFINITY),
            Datum::double(-0.5),
            Datum::date(-3),
            Datum::timestamp_micros(1),
            Datum::timestamp_nanos(2),
            Datum::timestamptz_micros(3),
            Datum::timestamptz_nanos(4),
            Datum::string("a"),
            Datum::try_from_bytes(&[5; 16], PrimitiveType::Uuid).unwrap(),
            Datum::fixed([0, 255]),
            Datum::binary([0, 255]),
            Datum::decimal_from_str("-123.45").unwrap(),
            Datum::try_from_bytes(&[0xCF, 0xC7], decimal(15, 2)).unwrap(),
            Datum::try_from_bytes(&[0x30, 0x39], decimal(4, 2)).unwrap(),
        ];
        for value in values {
            let bounds = ColumnBounds::between(value.clone(), value, true);
            let sent = encode(&bounds).unwrap();
            assert_eq!(decode::<ColumnBounds>(&sent).unwrap(), bounds);
        }
    }
}
