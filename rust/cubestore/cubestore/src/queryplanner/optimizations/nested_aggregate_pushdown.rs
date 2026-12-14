use crate::metastore::{ColumnType, Partition};
use crate::queryplanner::merge_sort::LastRowByUniqueKeyExec;
use crate::queryplanner::planning::WorkerExec;
use crate::queryplanner::query_executor::{ClusterSendExec, CubeTableExec};
use crate::queryplanner::serialized_plan::IndexSnapshot;
use crate::table::data::{cmp_min_rows, cmp_row_key_heap, rows_to_columns};
use crate::table::Row;
use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::DataFusionError;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::{AggregateUDF, ColumnarValue};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{CaseExpr, CastExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::any::Any;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Computes an aggregate over an aggregate of an index scan on the workers when the inner group
/// keys cover a sort key prefix: only inner groups at a partition bound can span workers, so they
/// keep their inner key and state and are merged on the router before the outer aggregate.
pub fn push_nested_aggregate_to_workers(
    p: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    Ok(try_push_nested_aggregate(&p)?.unwrap_or(p))
}

fn try_push_nested_aggregate(
    p: &Arc<dyn ExecutionPlan>,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let Some(outer_final) = p.as_any().downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if !plain_aggregate(outer_final) {
        return Ok(None);
    }
    let outer_partial = match outer_final.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => outer_final,
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            match partial_aggregate(outer_final.input()) {
                Some(partial) => partial,
                None => return Ok(None),
            }
        }
        AggregateMode::Partial => return Ok(None),
    };
    let mut projections = Vec::new();
    let mut node = outer_partial.input();
    while let Some(projection) = node.as_any().downcast_ref::<ProjectionExec>() {
        projections.push(projection.expr().to_vec());
        node = projection.input();
    }
    let Some(inner_final) = final_aggregate(node) else {
        return Ok(None);
    };
    let send = inner_final.input();
    // The worker drops the scans of a union it holds no partitions of, so its plan can match where
    // the router's doesn't; the snapshots are the same on both. A worker limit is planned for the
    // inner aggregate's groups, which the workers no longer emit.
    let worker_input = if let Some(cs) = send.as_any().downcast_ref::<ClusterSendExec>() {
        if !cs.single_index_scan
            || cs.limit_and_reverse.is_some()
            || cs.worker_sort_and_limit.is_some()
        {
            return Ok(None);
        }
        &cs.input_for_optimizations
    } else if let Some(w) = send.as_any().downcast_ref::<WorkerExec>() {
        if !w.single_index_scan
            || w.limit_and_reverse.is_some()
            || w.worker_sort_and_limit.is_some()
        {
            return Ok(None);
        }
        &w.input
    } else {
        return Ok(None);
    };
    let Some(inner_partial) = partial_aggregate(worker_input) else {
        return Ok(None);
    };

    let inner_group_count = inner_final.group_expr().expr().len();
    let Some(outer_groups) = outer_partial
        .group_expr()
        .expr()
        .iter()
        .map(|(e, name)| {
            let e = through_projections(e, &projections)?;
            collect_columns(&e)
                .iter()
                .all(|c| c.index() < inner_group_count)
                .then(|| (e, name.clone()))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(outer_aggregates) = outer_partial
        .aggr_expr()
        .iter()
        .map(|a| {
            let outer_kind = AggregateKind::of(a)?;
            if outer_kind == AggregateKind::Count {
                return None;
            }
            let [arg] = a.expressions().try_into().ok()?;
            let arg = through_projections(&arg, &projections)?;
            let column = arg.as_any().downcast_ref::<Column>()?;
            let inner = inner_final
                .aggr_expr()
                .get(column.index().checked_sub(inner_group_count)?)?;
            let inner_merge = AggregateKind::of(inner)?.merge_udaf();
            Some((a.clone(), column.index(), inner_merge))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };

    let Some((table, prefix_group_columns)) = sort_key_prefix_groups(inner_partial) else {
        return Ok(None);
    };
    let Some(boundaries) = partition_bounds(&table.index_snapshot, prefix_group_columns.len())
    else {
        return Ok(None);
    };

    // The inner aggregate finishes on the worker, which needs all of the worker's rows in one
    // partition.
    let inner_partial_plan = worker_input.clone();
    let merged: Arc<dyn ExecutionPlan> =
        if inner_partial_plan.output_partitioning().partition_count() <= 1 {
            inner_partial_plan
        } else if let Some(ordering) = inner_partial_plan.output_ordering() {
            Arc::new(SortPreservingMergeExec::new(
                LexOrdering::new(ordering.to_vec()),
                inner_partial_plan,
            ))
        } else {
            Arc::new(CoalescePartitionsExec::new(inner_partial_plan))
        };
    let worker_inner: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        inner_final.group_expr().clone(),
        inner_final.aggr_expr().to_vec(),
        inner_final.filter_expr().to_vec(),
        merged,
        inner_final.input_schema(),
    )?);
    let inner_schema = worker_inner.schema();

    let prefix_keys = prefix_group_columns
        .iter()
        .map(|i| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(inner_schema.field(*i).name(), *i))
        })
        .collect::<Vec<_>>();
    let Some(boundary) = PartitionBoundaryExpr::try_new(
        prefix_keys,
        &table.index_snapshot,
        boundaries,
        &inner_schema,
    )?
    else {
        return Ok(None);
    };

    let flag_column = inner_schema.fields().len();
    let mut flagged_exprs = (0..flag_column)
        .map(|i| -> (Arc<dyn PhysicalExpr>, String) {
            let name = inner_schema.field(i).name();
            (Arc::new(Column::new(name, i)), name.clone())
        })
        .collect::<Vec<_>>();
    flagged_exprs.push((Arc::new(boundary), "__boundary".to_string()));
    let flagged: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(flagged_exprs, worker_inner)?);

    let mut mid_input_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = outer_groups.clone();
    let boundary_index = mid_input_exprs.len();
    let flag =
        |index: usize| -> Arc<dyn PhysicalExpr> { Arc::new(Column::new("__boundary", index)) };
    mid_input_exprs.push((flag(flag_column), "__boundary".to_string()));
    for i in 0..inner_group_count {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new(inner_schema.field(i).name(), i));
        mid_input_exprs.push((
            Arc::new(CaseExpr::try_new(
                None,
                vec![(flag(flag_column), key)],
                None,
            )?),
            format!("__boundary_key_{}", i),
        ));
    }
    let mid_group_count = mid_input_exprs.len();
    let mut value_columns = Vec::new();
    for (_, inner_column, _) in &outer_aggregates {
        value_columns.push(mid_input_exprs.len());
        mid_input_exprs.push((
            Arc::new(Column::new(
                inner_schema.field(*inner_column).name(),
                *inner_column,
            )),
            format!("__value_{}", value_columns.len() - 1),
        ));
    }
    let mid_input: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(mid_input_exprs, flagged)?);
    let mid_input_schema = mid_input.schema();

    let mid_groups = PhysicalGroupBy::new_single(
        (0..mid_group_count)
            .map(|i| -> (Arc<dyn PhysicalExpr>, String) {
                let name = mid_input_schema.field(i).name();
                (Arc::new(Column::new(name, i)), name.clone())
            })
            .collect(),
    );
    let mut mid_aggregates = Vec::new();
    for (i, ((outer, _, inner_merge), value_column)) in outer_aggregates
        .iter()
        .zip(value_columns.iter())
        .enumerate()
    {
        let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new(
            mid_input_schema.field(*value_column).name(),
            *value_column,
        ));
        mid_aggregates.push(build_aggregate(
            Arc::new(outer.fun().clone()),
            value.clone(),
            &mid_input_schema,
            format!("__outer_{}", i),
        )?);
        mid_aggregates.push(build_aggregate(
            inner_merge.clone(),
            value,
            &mid_input_schema,
            format!("__inner_{}", i),
        )?);
    }
    let mid_partial = AggregateExec::try_new(
        AggregateMode::Partial,
        mid_groups.clone(),
        mid_aggregates.clone(),
        vec![None; mid_aggregates.len()],
        mid_input,
        mid_input_schema.clone(),
    )?;
    let mid_final_groups = mid_partial.group_expr().as_final();
    let mid_partial: Arc<dyn ExecutionPlan> = Arc::new(mid_partial);

    let new_send: Arc<dyn ExecutionPlan> =
        if let Some(cs) = send.as_any().downcast_ref::<ClusterSendExec>() {
            Arc::new(cs.with_changed_schema(mid_partial, None))
        } else {
            let w = send
                .as_any()
                .downcast_ref::<WorkerExec>()
                .expect("checked above");
            Arc::new(WorkerExec::new(
                mid_partial,
                w.max_batch_rows,
                None,
                None,
                None,
                w.properties().output_partitioning().partition_count(),
                w.single_index_scan,
            ))
        };
    let mid_final: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        mid_final_groups,
        mid_aggregates.clone(),
        vec![None; mid_aggregates.len()],
        new_send,
        mid_input_schema,
    )?);
    let mid_schema = mid_final.schema();

    let mut values_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = (0..outer_groups.len())
        .map(|i| -> (Arc<dyn PhysicalExpr>, String) {
            let name = mid_schema.field(i).name();
            (Arc::new(Column::new(name, i)), name.clone())
        })
        .collect();
    let mid_aggregates_start = mid_group_count;
    for i in 0..outer_aggregates.len() {
        let outer_column = mid_aggregates_start + 2 * i;
        let inner_column = outer_column + 1;
        let outer_value: Arc<dyn PhysicalExpr> = Arc::new(Column::new(
            mid_schema.field(outer_column).name(),
            outer_column,
        ));
        let mut inner_value: Arc<dyn PhysicalExpr> = Arc::new(Column::new(
            mid_schema.field(inner_column).name(),
            inner_column,
        ));
        let outer_type = mid_schema.field(outer_column).data_type();
        if mid_schema.field(inner_column).data_type() != outer_type {
            inner_value = Arc::new(CastExpr::new(inner_value, outer_type.clone(), None));
        }
        values_exprs.push((
            Arc::new(CaseExpr::try_new(
                None,
                vec![(flag(boundary_index), inner_value)],
                Some(outer_value),
            )?),
            format!("__value_{}", i),
        ));
    }
    let values: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(values_exprs, mid_final)?);
    let values_schema = values.schema();

    let new_outer_groups = PhysicalGroupBy::new_single(
        outer_groups
            .iter()
            .enumerate()
            .map(|(i, (_, name))| -> (Arc<dyn PhysicalExpr>, String) {
                (
                    Arc::new(Column::new(values_schema.field(i).name(), i)),
                    name.clone(),
                )
            })
            .collect(),
    );
    let new_outer_aggregates = outer_aggregates
        .iter()
        .enumerate()
        .map(|(i, (outer, _, _))| {
            let column = outer_groups.len() + i;
            build_aggregate(
                Arc::new(outer.fun().clone()),
                Arc::new(Column::new(values_schema.field(column).name(), column)),
                &values_schema,
                outer.name().to_string(),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let new_outer = AggregateExec::try_new(
        AggregateMode::Single,
        new_outer_groups,
        new_outer_aggregates.clone(),
        vec![None; new_outer_aggregates.len()],
        values,
        values_schema,
    )?;
    let new_outer = narrow_decimals(Arc::new(new_outer), &outer_final.schema())?;
    if !same_fields(&new_outer.schema(), &outer_final.schema()) {
        return Ok(None);
    }
    Ok(Some(new_outer))
}

// A decimal SUM over the partial SUM widens the precision a second time. The values are the
// original outer sums, so they fit the precision the original plan declared.
fn narrow_decimals(
    p: Arc<dyn ExecutionPlan>,
    expected: &Schema,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let schema = p.schema();
    if schema.fields().len() != expected.fields().len() {
        return Ok(p);
    }
    let mut changed = false;
    let mut exprs = Vec::with_capacity(schema.fields().len());
    for (i, (actual, wanted)) in schema
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .enumerate()
    {
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(actual.name(), i));
        let expr = match (actual.data_type(), wanted.data_type()) {
            (DataType::Decimal128(p, s), DataType::Decimal128(wp, ws)) if s == ws && wp < p => {
                changed = true;
                Arc::new(CastExpr::new(column, wanted.data_type().clone(), None))
            }
            _ => column,
        };
        exprs.push((expr, actual.name().clone()));
    }
    if !changed {
        return Ok(p);
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, p)?))
}

fn final_aggregate(p: &Arc<dyn ExecutionPlan>) -> Option<&AggregateExec> {
    let a = p.as_any().downcast_ref::<AggregateExec>()?;
    (matches!(
        a.mode(),
        AggregateMode::Final | AggregateMode::FinalPartitioned
    ) && plain_aggregate(a))
    .then_some(a)
}

fn partial_aggregate(p: &Arc<dyn ExecutionPlan>) -> Option<&AggregateExec> {
    let a = p.as_any().downcast_ref::<AggregateExec>()?;
    (*a.mode() == AggregateMode::Partial && plain_aggregate(a)).then_some(a)
}

fn plain_aggregate(a: &AggregateExec) -> bool {
    a.group_expr().is_single()
        && !a.group_expr().expr().is_empty()
        && a.filter_expr().iter().all(|f| f.is_none())
        && a.limit().is_none()
}

fn through_projections(
    e: &Arc<dyn PhysicalExpr>,
    projections: &[Vec<(Arc<dyn PhysicalExpr>, String)>],
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut e = e.clone();
    for projection in projections {
        e = e
            .transform_up(|n| {
                let Some(c) = n.as_any().downcast_ref::<Column>() else {
                    return Ok(Transformed::no(n));
                };
                let Some((replacement, _)) = projection.get(c.index()) else {
                    return Err(DataFusionError::Internal(
                        "projection column out of range".to_string(),
                    ));
                };
                Ok(Transformed::yes(replacement.clone()))
            })
            .ok()?
            .data;
    }
    Some(e)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AggregateKind {
    Sum,
    Min,
    Max,
    Count,
}

impl AggregateKind {
    fn of(a: &AggregateFunctionExpr) -> Option<AggregateKind> {
        if a.is_distinct() || a.order_bys().map_or(false, |o| !o.is_empty()) {
            return None;
        }
        match a.fun().name().to_lowercase().as_str() {
            "sum" => Some(AggregateKind::Sum),
            "min" => Some(AggregateKind::Min),
            "max" => Some(AggregateKind::Max),
            "count" => Some(AggregateKind::Count),
            _ => None,
        }
    }

    // Combines finished values of this aggregate computed over disjoint parts of a group.
    fn merge_udaf(self) -> Arc<AggregateUDF> {
        match self {
            AggregateKind::Sum | AggregateKind::Count => sum_udaf(),
            AggregateKind::Min => min_udaf(),
            AggregateKind::Max => max_udaf(),
        }
    }
}

fn build_aggregate(
    fun: Arc<AggregateUDF>,
    arg: Arc<dyn PhysicalExpr>,
    schema: &Arc<Schema>,
    name: String,
) -> Result<Arc<AggregateFunctionExpr>, DataFusionError> {
    Ok(Arc::new(
        AggregateExprBuilder::new(fun, vec![arg])
            .schema(schema.clone())
            .alias(name)
            .build()?,
    ))
}

fn same_fields(l: &Schema, r: &Schema) -> bool {
    l.fields().len() == r.fields().len()
        && l.fields().iter().zip(r.fields().iter()).all(|(l, r)| {
            l.name() == r.name()
                && l.data_type() == r.data_type()
                && l.is_nullable() == r.is_nullable()
        })
}

// The scan under the inner aggregate and the inner group columns covering the longest prefix of
// its index sort key, in sort key order.
fn sort_key_prefix_groups(inner_partial: &AggregateExec) -> Option<(&CubeTableExec, Vec<usize>)> {
    let mut table: Option<&CubeTableExec> = None;
    let mut group_columns = Vec::new();
    for (i, (e, _)) in inner_partial.group_expr().expr().iter().enumerate() {
        let Some(c) = e.as_any().downcast_ref::<Column>() else {
            continue;
        };
        let Some((t, name)) = scan_column(inner_partial.input(), c.index()) else {
            continue;
        };
        if let Some(prev) = table {
            if !std::ptr::eq(prev, t) {
                return None;
            }
        }
        table = Some(t);
        group_columns.push((name, i));
    }
    let table = table?;
    let index = table.index_snapshot.index.get_row();
    let mut prefix = Vec::new();
    for column in index
        .get_columns()
        .iter()
        .take(index.sort_key_size() as usize)
    {
        if matches!(
            column.get_column_type(),
            ColumnType::Float | ColumnType::HyperLogLog(_)
        ) {
            break;
        }
        let Some((_, i)) = group_columns.iter().find(|(n, _)| n == column.get_name()) else {
            break;
        };
        prefix.push(*i);
    }
    (!prefix.is_empty()).then_some((table, prefix))
}

// Follows a column down to the index scan it reads, if it is passed through unchanged.
fn scan_column(
    mut p: &Arc<dyn ExecutionPlan>,
    mut index: usize,
) -> Option<(&CubeTableExec, String)> {
    loop {
        let any = p.as_any();
        if let Some(t) = any.downcast_ref::<CubeTableExec>() {
            return Some((t, t.schema().field(index).name().clone()));
        }
        if let Some(f) = any.downcast_ref::<FilterExec>() {
            if let Some(projection) = f.projection() {
                index = *projection.get(index)?;
            }
            p = f.input();
            continue;
        }
        if let Some(merge) = any.downcast_ref::<SortPreservingMergeExec>() {
            p = merge.input();
            continue;
        }
        if let Some(coalesce) = any.downcast_ref::<CoalescePartitionsExec>() {
            p = coalesce.input();
            continue;
        }
        if let Some(last_row) = any.downcast_ref::<LastRowByUniqueKeyExec>() {
            p = last_row.input();
            continue;
        }
        if let Some(projection) = any.downcast_ref::<ProjectionExec>() {
            let (e, _) = projection.expr().get(index)?;
            index = e.as_any().downcast_ref::<Column>()?.index();
            p = projection.input();
            continue;
        }
        return None;
    }
}

// Prefixes of partition bounds, the only keys an inner group spanning partitions can have. `None`
// when partition ranges overlap (a partition being split still holds chunks over its children's
// ranges), since then any group can span them.
fn partition_bounds(snapshot: &IndexSnapshot, key_len: usize) -> Option<Vec<Row>> {
    let index = snapshot.index.get_row();
    if index.multi_index_id().is_some() {
        return None;
    }
    let sort_key_size = index.sort_key_size() as usize;
    let mut partitions: Vec<&Partition> = snapshot
        .partitions
        .iter()
        .filter(|p| p.partition.get_row().has_main_table_file() || !p.chunks.is_empty())
        .map(|p| p.partition.get_row())
        .collect();
    let full_bound = |b: &Option<Row>| b.as_ref().map_or(true, |b| b.len() >= sort_key_size);
    if partitions.iter().any(|p| {
        p.multi_partition_id().is_some()
            || !full_bound(p.get_min_val())
            || !full_bound(p.get_max_val())
    }) {
        return None;
    }
    partitions.sort_by(|l, r| {
        cmp_min_rows(
            sort_key_size,
            l.get_min_val().as_ref(),
            r.get_min_val().as_ref(),
        )
    });
    for pair in partitions.windows(2) {
        match (pair[0].get_max_val(), pair[1].get_min_val()) {
            (Some(max), Some(min))
                if cmp_row_key_heap(sort_key_size, max.values(), min.values())
                    != Ordering::Greater => {}
            _ => return None,
        }
    }
    let mut bounds = Vec::new();
    for p in partitions {
        for bound in [p.get_min_val(), p.get_max_val()].into_iter().flatten() {
            bounds.push(Row::new(bound.values()[..key_len].to_vec()));
        }
    }
    bounds.sort_by(|l, r| cmp_row_key_heap(key_len, l.values(), r.values()));
    bounds.dedup_by(|l, r| cmp_row_key_heap(key_len, l.values(), r.values()) == Ordering::Equal);
    Some(bounds)
}

/// True for rows whose key equals one of the given partition bound prefixes, NULLs equal.
#[derive(Debug)]
pub struct PartitionBoundaryExpr {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    converter: Arc<RowConverter>,
    bounds: Arc<HashSet<Box<[u8]>>>,
}

impl PartitionBoundaryExpr {
    // `None` when the bound values can't be represented in the key columns' types.
    fn try_new(
        keys: Vec<Arc<dyn PhysicalExpr>>,
        snapshot: &IndexSnapshot,
        bounds: Vec<Row>,
        input_schema: &Schema,
    ) -> Result<Option<Self>, DataFusionError> {
        let types = keys
            .iter()
            .map(|k| k.data_type(input_schema))
            .collect::<Result<Vec<DataType>, _>>()?;
        let columns = &snapshot.index.get_row().get_columns()[..keys.len()];
        let mut bound_arrays = Vec::with_capacity(keys.len());
        for (array, data_type) in rows_to_columns(columns, &bounds)
            .into_iter()
            .zip(types.iter())
        {
            if array.data_type() == data_type {
                bound_arrays.push(array);
            } else {
                match cast(&array, data_type) {
                    Ok(a) if a.null_count() == array.null_count() => bound_arrays.push(a),
                    _ => return Ok(None),
                }
            }
        }
        let converter = RowConverter::new(types.into_iter().map(SortField::new).collect())?;
        let rows = converter.convert_columns(&bound_arrays)?;
        Ok(Some(Self {
            keys,
            converter: Arc::new(converter),
            bounds: Arc::new(rows.iter().map(|r| r.as_ref().into()).collect()),
        }))
    }

    fn is_boundary(&self, keys: &[ArrayRef]) -> Result<BooleanArray, DataFusionError> {
        let rows = self.converter.convert_columns(keys)?;
        Ok(rows
            .iter()
            .map(|r| Some(self.bounds.contains(r.as_ref())))
            .collect())
    }
}

impl Display for PartitionBoundaryExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "partition_boundary(")?;
        for (i, k) in self.keys.iter().enumerate() {
            if i != 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", k)?;
        }
        write!(f, "; {} bounds)", self.bounds.len())
    }
}

impl PartialEq for PartitionBoundaryExpr {
    fn eq(&self, other: &Self) -> bool {
        self.keys == other.keys && Arc::ptr_eq(&self.bounds, &other.bounds)
    }
}

impl Eq for PartitionBoundaryExpr {}

impl Hash for PartitionBoundaryExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.keys.hash(state);
        self.bounds.len().hash(state);
    }
}

impl PhysicalExpr for PartitionBoundaryExpr {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType, DataFusionError> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool, DataFusionError> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue, DataFusionError> {
        let keys = self
            .keys
            .iter()
            .map(|k| k.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ColumnarValue::Array(Arc::new(self.is_boundary(&keys)?)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.keys.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
        Ok(Arc::new(PartitionBoundaryExpr {
            keys: children,
            converter: self.converter.clone(),
            bounds: self.bounds.clone(),
        }))
    }
}
