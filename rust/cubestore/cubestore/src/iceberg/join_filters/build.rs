use crate::iceberg::join_filters::bloom::{hash_keys, is_in_bloom, Bloom, Share};
use crate::iceberg::join_filters::keys::is_ordered;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch};
use datafusion::arrow::compute::{concat, filter, is_not_null};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::NullEquality;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, EmitTo, Operator};
use datafusion::physical_expr::expressions::{
    lit, BinaryExpr, DynamicFilterPhysicalExpr, InListExpr, IsNullExpr,
};
use datafusion::physical_expr::{conjunction, PhysicalExpr};
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::scalar::ScalarValue;
use datafusion_distributed::DistributedTaskContext;
use futures::StreamExt;
use std::sync::{Arc, Mutex, PoisonError};

/// Up to this many keys are sent as they are, which finds files and row groups that lack all of
/// them.
pub const MAX_VALUES: usize = 1000;
/// Bytes of the sets of keys that all tasks of a join make together. Each scan gets all of them.
const MAX_SIZE: usize = 16 << 20;
/// The same if the set that can have a key is not known, so keys are looked up in all of them.
const MAX_WHOLE_SIZE: usize = 4 << 20;
/// What one task can use at most. Adding keys gets slow when a set is larger than the CPU's cache.
const MAX_TASK_SIZE: usize = 1 << 20;

/// Makes a filter of the keys on the build side of a join, once all its partitions in a task have
/// read theirs.
pub struct BuildKeys {
    filter: Arc<DynamicFilterPhysicalExpr>,
    build_keys: Vec<Arc<dyn PhysicalExpr>>,
    probe_keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Has the types of the keys.
    schema: SchemaRef,
    probe_schema: SchemaRef,
    null_equality: NullEquality,
    partitions: usize,
    /// Each task reads all rows of the build side, and the keys of one are enough.
    is_broadcast: bool,
    parts: Mutex<Parts>,
}

struct Parts {
    /// Partitions that are not done.
    left: usize,
    /// `None` once a partition ended without having read all.
    done: Option<Vec<PartKeys>>,
}

/// The keys of a partition.
struct PartKeys {
    rows: usize,
    columns: Vec<KeyColumn>,
    /// `None` if there are too many.
    keys: Option<Keys>,
    /// Memory of the keys.
    _reservation: MemoryReservation,
}

struct KeyColumn {
    min: ScalarValue,
    max: ScalarValue,
    has_nulls: bool,
}

enum Keys {
    /// All different ones, by column.
    Few(Vec<ArrayRef>),
    Many(Bloom),
}

impl std::fmt::Debug for BuildKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut f = f.debug_struct("BuildKeys");
        f.field("filter", &self.filter).finish_non_exhaustive()
    }
}

impl BuildKeys {
    /// `None` if nothing uses the filter, or if it can't be made. The scans don't wait for it then.
    pub fn of(join: &HashJoinExec) -> Option<Arc<Self>> {
        Self::try_of(join)
            .inspect_err(|e| log::warn!("Can't make a filter of join keys: {}", e))
            .ok()
            .flatten()
            .map(Arc::new)
    }

    fn try_of(join: &HashJoinExec) -> Result<Option<Self>> {
        let Some(filter) = join.dynamic_filter_expr() else {
            return Ok(None);
        };
        let id = filter.expression_id();
        let mut is_used = false;
        join.right().apply(|plan| {
            plan.apply_expressions(&mut |expr| {
                is_used |= expr.exists(|expr| Ok(expr.expression_id() == id))?;
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(if is_used {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if !is_used {
            return Ok(None);
        }
        let (build_keys, probe_keys) = join.on().iter().cloned().unzip::<_, _, Vec<_>, Vec<_>>();
        let probe_schema = join.right().schema();
        let Some(types) = filter_types(join)? else {
            // A broadcast join then sets the filter itself.
            if *join.partition_mode() != PartitionMode::CollectLeft {
                set(filter, lit(true))?;
            }
            return Ok(None);
        };
        let fields = types.into_iter().enumerate();
        let fields = fields.map(|(n, t)| Field::new(n.to_string(), t, true));
        let partitions = join.left().output_partitioning().partition_count();
        let keys = Self {
            filter: filter.clone(),
            build_keys,
            probe_keys,
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
            probe_schema,
            null_equality: join.null_equality(),
            partitions,
            is_broadcast: *join.partition_mode() == PartitionMode::CollectLeft,
            parts: Mutex::new(Parts {
                left: partitions,
                done: Some(vec![]),
            }),
        };
        Ok(Some(keys))
    }

    /// Takes the keys of the rows of a partition while the join reads them.
    pub fn observe(
        self: Arc<Self>,
        partition: usize,
        rows: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = rows.schema();
        let task = DistributedTaskContext::from_ctx(context);
        let tasks = match self.is_broadcast {
            true => 1,
            false => task.task_count.max(1),
        };
        let share = Share::of_task(task.task_index, tasks, self.partitions);
        let max_size = (MAX_SIZE / tasks).min(MAX_TASK_SIZE);
        let reservation = MemoryConsumer::new(format!("JoinFilter[{}]", partition));
        let part = Part {
            collector: Some(Collector::try_new(
                &self,
                max_size,
                tasks,
                share,
                reservation.register(context.memory_pool()),
            )?),
            max_size,
            tasks,
            share,
            config: context.session_config().options().clone(),
            keys: self,
        };
        let rows = futures::stream::try_unfold((rows, part), |(mut rows, mut part)| async {
            match rows.next().await.transpose()? {
                Some(batch) => {
                    part.add(&batch)?;
                    Ok(Some((batch, (rows, part))))
                }
                None => {
                    part.finish()?;
                    Ok(None)
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Parts> {
        self.parts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a partition, and returns all of them after the last one.
    fn add(&self, part: Option<PartKeys>) -> Option<Option<Vec<PartKeys>>> {
        let mut parts = self.lock();
        parts.left = parts.left.checked_sub(1)?;
        match (part, parts.done.as_mut()) {
            (Some(part), Some(done)) => done.push(part),
            _ => parts.done = None,
        }
        (parts.left == 0).then(|| parts.done.take())
    }

    /// Whether rows of the probe side can have a match in one of the parts.
    fn has_match(
        &self,
        parts: Vec<PartKeys>,
        max_size: usize,
        tasks: usize,
        share: Share,
        config: Arc<ConfigOptions>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let parts = parts.into_iter().filter(|part| part.rows > 0);
        let parts = parts.collect::<Vec<_>>();
        if parts.is_empty() {
            return Ok(lit(false));
        }
        let or_null = |filter, key: usize| {
            let has_nulls = parts.iter().any(|part| part.columns[key].has_nulls);
            if self.null_equality == NullEquality::NullEqualsNothing || !has_nulls {
                return filter;
            }
            let is_null = Arc::new(IsNullExpr::new(self.probe_keys[key].clone()));
            binary(is_null, Operator::Or, filter)
        };
        let keys = parts.iter().map(|part| part.keys.as_ref());
        let keys = keys.collect::<Option<Vec<_>>>();
        let values = keys.as_ref().and_then(|keys| {
            let values = keys.iter().map(|keys| match keys {
                Keys::Few(columns) if columns.len() == 1 => Some(columns[0].as_ref()),
                _ => None,
            });
            values.collect::<Option<Vec<_>>>()
        });
        if let Some(values) = values {
            let values = concat(&values)?;
            // Texts can be long.
            if values.len() <= MAX_VALUES && values.get_array_memory_size() <= max_size {
                let key = self.probe_keys[0].clone();
                // A list can't have one. There is a condition of its own for it.
                let values = without_nulls(vec![values])?.remove(0);
                if values.is_empty() {
                    return Ok(or_null(lit(false), 0));
                }
                let list = InListExpr::try_new_from_array(key, values, false, &self.probe_schema)?;
                return Ok(or_null(Arc::new(list), 0));
            }
        }
        let mut filters = Vec::new();
        for (key, field) in self.schema.fields().iter().enumerate() {
            if !is_ordered(field.data_type()) {
                continue;
            }
            let columns = parts.iter().map(|part| &part.columns[key]);
            let columns = columns.filter(|column| !column.min.is_null());
            let range = columns.map(|c| (&c.min, &c.max)).reduce(|(min, max), c| {
                let min = if c.0 < min { c.0 } else { min };
                (min, if c.1 > max { c.1 } else { max })
            });
            let probe_key = &self.probe_keys[key];
            let filter = match range {
                Some((min, max)) => binary(
                    binary(probe_key.clone(), Operator::GtEq, lit(min.clone())),
                    Operator::And,
                    binary(probe_key.clone(), Operator::LtEq, lit(max.clone())),
                ),
                None => lit(false),
            };
            filters.push(or_null(filter, key));
        }
        if let Some(keys) = keys {
            let mut bloom = Bloom::with_size(max_size, share);
            for keys in keys {
                match keys {
                    Keys::Few(columns) => bloom.insert(&hash_rows(columns)?),
                    Keys::Many(other) => bloom.insert_all(other),
                }
            }
            bloom.limit_whole(MAX_WHOLE_SIZE / tasks);
            if !bloom.is_too_dense(1, tasks) {
                let bloom = bloom.shrink(tasks);
                filters.push(is_in_bloom(&bloom, self.probe_keys.clone(), config));
            }
        }
        Ok(conjunction(filters))
    }
}

fn hash_rows(columns: &[ArrayRef]) -> Result<Vec<u64>> {
    hash_keys(columns, columns.first().map_or(0, |column| column.len()))
}

fn binary(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(left, op, right))
}

fn set(filter: &DynamicFilterPhysicalExpr, value: Arc<dyn PhysicalExpr>) -> Result<()> {
    filter.update(value)?;
    filter.mark_complete();
    Ok(())
}

/// The types of a join's keys, or `None` if no filter can be made for them.
pub fn filter_types(join: &HashJoinExec) -> Result<Option<Vec<DataType>>> {
    let (build, probe) = (join.left().schema(), join.right().schema());
    let mut types = Vec::with_capacity(join.on().len());
    for (build_key, probe_key) in join.on() {
        let data_type = build_key.data_type(&build)?;
        if !has_one_form(&data_type) || data_type != probe_key.data_type(&probe)? {
            return Ok(None);
        }
        types.push(data_type);
    }
    Ok(Some(types))
}

/// Whether equal values of a type always have the same bytes, unlike the zeros of floats.
fn has_one_form(data_type: &DataType) -> bool {
    use DataType::*;
    is_ordered(data_type) || matches!(data_type, Binary | LargeBinary | FixedSizeBinary(_))
}

/// A partition of the build side while it is read.
struct Part {
    keys: Arc<BuildKeys>,
    /// `None` when it's done.
    collector: Option<Collector>,
    max_size: usize,
    tasks: usize,
    share: Share,
    config: Arc<ConfigOptions>,
}

impl Part {
    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        // Nothing is made of the keys if another partition was stopped.
        if self.keys.lock().done.is_none() {
            return Ok(());
        }
        match &mut self.collector {
            Some(collector) => collector.add(&self.keys, batch),
            None => Ok(()),
        }
    }

    fn finish(&mut self) -> Result<()> {
        let Some(collector) = self.collector.take() else {
            return Ok(());
        };
        let part = collector.finish(&self.keys)?;
        if let Some(parts) = self.keys.add(Some(part)) {
            let config = self.config.clone();
            let filter = match parts {
                Some(parts) => {
                    self.keys
                        .has_match(parts, self.max_size, self.tasks, self.share, config)?
                }
                None => lit(true),
            };
            set(&self.keys.filter, filter)?;
        }
        Ok(())
    }
}

impl Drop for Part {
    fn drop(&mut self) {
        // The scans don't need to wait for a partition that was stopped.
        if self.collector.is_some() && self.keys.add(None).is_some() {
            let _ = set(&self.keys.filter, lit(true));
        }
    }
}

struct Collector {
    rows: usize,
    columns: Vec<ColumnCollector>,
    keys: KeyCollector,
    /// Bytes of a set of many keys.
    max_size: usize,
    /// How many of them are put together. Each has other keys.
    partitions: usize,
    tasks: usize,
    /// The keys that the exchange below the join sends to this task.
    share: Share,
    reservation: MemoryReservation,
}

enum KeyCollector {
    /// With the key of each row of a batch, which only saves an allocation.
    Few(Box<dyn GroupValues>, Vec<usize>),
    /// With the number of rows to look at it again.
    Many(Bloom, usize),
    /// There are too many, or the filter isn't made.
    None,
}

struct ColumnCollector {
    /// `None` for types that have no order.
    range: Option<(MinAccumulator, MaxAccumulator)>,
    has_nulls: bool,
}

impl Collector {
    fn try_new(
        keys: &BuildKeys,
        max_size: usize,
        tasks: usize,
        share: Share,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let columns = keys.schema.fields().iter().map(|field| {
            let data_type = field.data_type();
            let range = is_ordered(data_type).then(|| {
                let min = MinAccumulator::try_new(data_type)?;
                Ok::<_, datafusion::error::DataFusionError>((
                    min,
                    MaxAccumulator::try_new(data_type)?,
                ))
            });
            Ok(ColumnCollector {
                range: range.transpose()?,
                has_nulls: false,
            })
        });
        let is_supported = keys.lock().done.is_some();
        let few = is_supported
            .then(|| new_group_values(keys.schema.clone(), &GroupOrdering::None))
            .transpose()?;
        Ok(Self {
            rows: 0,
            columns: columns.collect::<Result<_>>()?,
            keys: few.map_or(KeyCollector::None, |few| KeyCollector::Few(few, Vec::new())),
            max_size,
            partitions: keys.partitions,
            tasks,
            share,
            reservation,
        })
    }

    fn add(&mut self, keys: &BuildKeys, batch: &RecordBatch) -> Result<()> {
        let values = keys.build_keys.iter();
        let values = values.map(|key| key.evaluate(batch)?.into_array(batch.num_rows()));
        let values = values.collect::<Result<Vec<_>>>()?;
        self.rows += batch.num_rows();
        for (column, values) in self.columns.iter_mut().zip(&values) {
            column.has_nulls |= values.null_count() > 0;
            if let Some((min, max)) = &mut column.range {
                min.update_batch(std::slice::from_ref(values))?;
                max.update_batch(std::slice::from_ref(values))?;
            }
        }
        match &mut self.keys {
            KeyCollector::Few(few, key_of_row) => {
                few.intern(&values, key_of_row)?;
                let size = few.size();
                if few.len() > MAX_VALUES || size > MAX_TASK_SIZE {
                    let few = few.emit(EmitTo::All)?;
                    self.keys = if self.reservation.try_resize(self.max_size).is_ok() {
                        let mut bloom = Bloom::with_size(self.max_size, self.share);
                        bloom.insert(&hash_rows(&few)?);
                        KeyCollector::Many(bloom, self.max_size / 4)
                    } else {
                        self.reservation.free();
                        KeyCollector::None
                    };
                } else if self.reservation.try_resize(size).is_err() {
                    self.reservation.free();
                    self.keys = KeyCollector::None;
                }
            }
            KeyCollector::Many(bloom, check_at) => {
                bloom.insert(&hash_rows(&values)?);
                if self.rows > *check_at {
                    *check_at = 2 * self.rows;
                    if bloom.is_too_dense(self.partitions, self.tasks) {
                        self.keys = KeyCollector::None;
                        self.reservation.free();
                    }
                }
            }
            KeyCollector::None => {}
        }
        Ok(())
    }

    fn finish(self, keys: &BuildKeys) -> Result<PartKeys> {
        let all = match self.keys {
            KeyCollector::Few(mut few, _) => {
                let mut columns = few.emit(EmitTo::All)?;
                if keys.null_equality == NullEquality::NullEqualsNothing {
                    columns = without_nulls(columns)?;
                }
                Some(Keys::Few(columns))
            }
            KeyCollector::Many(bloom, _) => Some(Keys::Many(bloom)),
            KeyCollector::None => None,
        };
        let columns = self.columns.into_iter().zip(keys.schema.fields());
        let columns = columns.map(|(column, field)| {
            let (min, max) = match column.range {
                Some((mut min, mut max)) => (min.evaluate()?, max.evaluate()?),
                None => {
                    let null = ScalarValue::try_from(field.data_type())?;
                    (null.clone(), null)
                }
            };
            Ok(KeyColumn {
                min,
                max,
                has_nulls: column.has_nulls,
            })
        });
        Ok(PartKeys {
            rows: self.rows,
            columns: columns.collect::<Result<_>>()?,
            keys: all,
            _reservation: self.reservation,
        })
    }
}

/// Rows without a NULL in any of the columns.
fn without_nulls(columns: Vec<ArrayRef>) -> Result<Vec<ArrayRef>> {
    if columns.iter().all(|column| column.null_count() == 0) {
        return Ok(columns);
    }
    let mut has_all: Option<BooleanArray> = None;
    for column in &columns {
        let has = is_not_null(column)?;
        has_all = Some(match has_all {
            Some(all) => datafusion::arrow::compute::and(&all, &has)?,
            None => has,
        });
    }
    let Some(has_all) = has_all else {
        return Ok(columns);
    };
    let columns = columns.iter().map(|column| Ok(filter(column, &has_all)?));
    columns.collect()
}

/// Tells scans not to wait for the partitioned joins of steps that don't run. Rows for those joins
/// have to pass, because the result of a scan may be kept.
pub fn finish_without_run(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    plan.apply(|plan| {
        let join = plan.downcast_ref::<HashJoinExec>();
        // The other tasks of a broadcast join make the same filter.
        let join = join.filter(|join| *join.partition_mode() == PartitionMode::Partitioned);
        if let Some(filter) = join.and_then(|join| join.dynamic_filter_expr()) {
            set(filter, lit(true))?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        AsArray, Float64Array, Int64Array, LargeBinaryArray, StringArray,
    };
    use datafusion::common::JoinType;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::filter::FilterExec;
    use futures::FutureExt;

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let columns = columns.into_iter().enumerate();
        let columns = columns.map(|(n, column)| (n.to_string(), column, true));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    }

    fn ids(ids: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from_iter(ids))
    }

    fn names(names: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(names.to_vec()))
    }

    /// A join of partitions with these rows on all columns, whose filter is used.
    fn join(build: Vec<RecordBatch>, null_equality: NullEquality) -> HashJoinExec {
        let schema = build[0].schema();
        let rows = |parts: Vec<Vec<RecordBatch>>| {
            MemorySourceConfig::try_new_exec(&parts, schema.clone(), None).unwrap()
        };
        let keys = schema
            .fields()
            .iter()
            .map(|field| col(field.name(), &schema));
        let keys = keys.collect::<Result<Vec<_>>>().unwrap();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(keys.clone(), lit(true)));
        let probe = rows(vec![vec![]; build.len()]);
        let probe = FilterExec::try_new(filter.clone(), probe).unwrap();
        let join = HashJoinExec::try_new(
            rows(build.into_iter().map(|batch| vec![batch]).collect()),
            Arc::new(probe),
            keys.iter().cloned().zip(keys.clone()).collect(),
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            null_equality,
            false,
        );
        join.unwrap().with_dynamic_filter_expr(filter).unwrap()
    }

    fn passed(join: &HashJoinExec, probe: &RecordBatch) -> Vec<bool> {
        let filter = join.dynamic_filter_expr().unwrap().current().unwrap();
        let passed = filter.evaluate(probe).unwrap();
        let passed = passed.into_array(probe.num_rows()).unwrap();
        passed
            .as_boolean()
            .iter()
            .map(|p| p == Some(true))
            .collect()
    }

    /// Which rows pass after the join has read its build side.
    async fn filter(
        build: Vec<RecordBatch>,
        null_equality: NullEquality,
        probe: RecordBatch,
    ) -> Vec<bool> {
        let join = join(build, null_equality);
        read_build_side(&join).await;
        passed(&join, &probe)
    }

    async fn read_build_side(join: &HashJoinExec) {
        let keys = BuildKeys::of(join).unwrap();
        let context = Arc::new(TaskContext::default());
        let filter = join.dynamic_filter_expr().unwrap();
        for partition in 0..keys.partitions {
            assert!(filter.wait_complete().now_or_never().is_none());
            let rows = join.left().execute(partition, context.clone()).unwrap();
            let rows = keys.clone().observe(partition, rows, &context).unwrap();
            rows.for_each(|batch| async { drop(batch.unwrap()) }).await;
        }
        assert!(filter.wait_complete().now_or_never().is_some());
    }

    #[tokio::test]
    async fn binary_keys_pass() {
        let binary = |values: Vec<i64>| {
            let values = values.iter().map(|v| v.to_be_bytes());
            batch(vec![Arc::new(LargeBinaryArray::from_iter_values(values))])
        };
        for last in [20, 4000] {
            let build = vec![binary(vec![1]), binary((10..last).collect())];
            let probe = binary(vec![1, 2, 15, 5000]);
            let found = filter(build, NullEquality::NullEqualsNothing, probe).await;
            assert_eq!([found[0], found[2]], [true, true]);
            assert!(!found[1] || !found[3]);
        }
    }

    #[tokio::test]
    async fn keys_of_all_partitions_pass() {
        let probe = || batch(vec![ids([Some(1), Some(2), None, Some(5000)])]);
        let build = |more: std::ops::Range<i64>| {
            let more = more.map(Some);
            vec![
                batch(vec![ids([Some(1), None])]),
                batch(vec![ids(more.chain([Some(5000)]))]),
            ]
        };
        // As a list, and as a set.
        for more in [10..20, 10..4000] {
            let nothing = NullEquality::NullEqualsNothing;
            let found = filter(build(more.clone()), nothing, probe()).await;
            assert_eq!([found[0], found[2], found[3]], [true, false, true]);
            assert!(!found[1] || more.end > 20);
            let null = NullEquality::NullEqualsNull;
            let found = filter(build(more), null, probe()).await;
            assert_eq!([found[0], found[2], found[3]], [true, true, true]);
        }
        let empty = vec![batch(vec![ids([])]); 2];
        let nothing = NullEquality::NullEqualsNothing;
        assert_eq!(filter(empty, nothing, probe()).await, [false; 4]);

        let nulls = vec![batch(vec![ids([None, None])]); 2];
        let found = filter(nulls.clone(), NullEquality::NullEqualsNull, probe()).await;
        assert_eq!(found, [false, false, true, false]);
        // No file has to be read.
        let join = join(nulls, nothing);
        read_build_side(&join).await;
        let filter = join.dynamic_filter_expr().unwrap().current().unwrap();
        assert_eq!(filter.to_string(), lit(false).to_string());
    }

    #[tokio::test]
    async fn long_keys_are_not_sent() {
        let texts = |from: usize, to: usize, length: usize| {
            let texts = (from..to).map(|n| Some(format!("{:0>1$}", n, length)));
            batch(vec![Arc::new(StringArray::from_iter(texts))])
        };
        // All of them are too large together, or those of one partition are.
        for (length, is_list) in [(10, true), (3_000, false), (20_000, false)] {
            let build = vec![texts(0, 200, length), texts(200, 400, length)];
            let join = join(build, NullEquality::NullEqualsNothing);
            read_build_side(&join).await;
            let filter = join.dynamic_filter_expr().unwrap().current().unwrap();
            assert_eq!(filter.is::<InListExpr>(), is_list, "{}", length);
            let found = passed(&join, &texts(0, 800, length));
            assert!(found[..400].iter().all(|passed| *passed));
            assert!(found[400..].iter().filter(|passed| **passed).count() < 40);
        }
    }

    #[tokio::test]
    async fn pairs_of_keys_can_have_nulls() {
        let build = batch(vec![
            ids([Some(1), None, Some(3)]),
            names(&[Some("a"), Some("b"), None]),
        ]);
        let probe = batch(vec![
            ids([Some(1), None, Some(3), Some(9)]),
            names(&[Some("a"), Some("b"), None, Some("a")]),
        ]);
        let found = filter(
            vec![build.clone()],
            NullEquality::NullEqualsNull,
            probe.clone(),
        );
        assert_eq!(found.await, [true, true, true, false]);
        let found = filter(vec![build], NullEquality::NullEqualsNothing, probe);
        assert_eq!(found.await, [true, false, false, false]);
    }

    #[tokio::test]
    async fn all_rows_pass_if_keys_are_not_known() {
        let floats = batch(vec![Arc::new(Float64Array::from(vec![0.0, 1.0]))]);
        let probe = batch(vec![Arc::new(Float64Array::from(vec![-0.0, 7.0]))]);
        let nothing = NullEquality::NullEqualsNothing;
        let of_floats = join(vec![floats], nothing);
        assert!(BuildKeys::of(&of_floats).is_none());
        // The scans don't wait until the join has read its build side.
        let complete = of_floats.dynamic_filter_expr().unwrap().wait_complete();
        assert!(complete.now_or_never().is_some());
        assert_eq!(passed(&of_floats, &probe), [true, true]);

        // One partition is stopped before its end.
        let rows = batch(vec![ids([Some(1)])]);
        let join = join(vec![rows.clone(), rows], nothing);
        let keys = BuildKeys::of(&join).unwrap();
        let context = Arc::new(TaskContext::default());
        let open = |partition| {
            let rows = join.left().execute(partition, context.clone()).unwrap();
            keys.clone().observe(partition, rows, &context).unwrap()
        };
        let (mut stopped, whole) = (open(0), open(1));
        assert!(stopped.next().await.is_some());
        drop(stopped);
        whole.for_each(|batch| async { drop(batch.unwrap()) }).await;
        let filter = join.dynamic_filter_expr().unwrap();
        assert!(filter.wait_complete().now_or_never().is_some());
        assert_eq!(passed(&join, &batch(vec![ids([Some(2)])])), [true]);
    }

    #[tokio::test]
    async fn scans_do_not_wait_for_joins_that_do_not_run() {
        let rows = batch(vec![ids([Some(1)])]);
        let join = Arc::new(join(vec![rows], NullEquality::NullEqualsNothing));
        finish_without_run(&(join.clone() as Arc<dyn ExecutionPlan>)).unwrap();
        let filter = join.dynamic_filter_expr().unwrap();
        assert!(filter.wait_complete().now_or_never().is_some());
        assert_eq!(passed(&join, &batch(vec![ids([Some(2)])])), [true]);
    }
}
