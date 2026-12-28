use crate::iceberg::estimates::{
    distinct_rows, grouped_keys, rows, statistics_registry, table_rows,
};
use crate::iceberg::join_filters::filter_types;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::JoinType;
use datafusion::config::ConfigOptions;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// How many times more rows a `GROUP BY` has to read than the other side of the join returns. One
/// condition about which nothing is known is enough: it's estimated to keep a fifth of the rows.
const MORE_ROWS: f64 = 4.0;

/// How many times more keys the groups must have than the other side. To compute some groups that
/// nobody needs takes less than to keep the rows of the other side in memory.
const MORE_KEYS: f64 = 2.0;

/// Reads the other side of a join first if one side is a `GROUP BY` of many rows by the join's
/// keys. The join's filter then drops the rows of groups that the other side doesn't have before
/// they are grouped.
#[derive(Debug)]
pub struct FilteredGroups;

impl PhysicalOptimizerRule for FilteredGroups {
    fn name(&self) -> &str {
        "FilteredGroups"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let default = statistics_registry();
        let registry = context.statistics_registry().unwrap_or(&default);
        plan.transform_up(|plan| {
            Ok(match plan.downcast_ref::<HashJoinExec>() {
                Some(join) if computes_unneeded_groups(join, registry)? => {
                    Transformed::yes(join.swap_inputs(PartitionMode::Partitioned)?)
                }
                _ => Transformed::no(plan),
            })
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether a join reads the results of a `GROUP BY` first, and most of them are likely not needed.
fn computes_unneeded_groups(join: &HashJoinExec, registry: &StatisticsRegistry) -> Result<bool> {
    // With the other types, groups without a match matter too.
    let can_filter = matches!(
        join.join_type(),
        JoinType::Inner | JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
    );
    if *join.partition_mode() != PartitionMode::Partitioned || !can_filter || join.null_aware {
        return Ok(false);
    }
    if filter_types(join)?.is_none() {
        return Ok(false);
    }
    let Some(input) = grouped_input(join.left()) else {
        return Ok(false);
    };
    let keys = join.on().iter();
    let keys = keys.map(|(left, right)| (column_index(left), column_index(right)));
    let (left, right) = keys.unzip::<_, _, Vec<_>, Vec<_>>();
    if !left.iter().all(|key| is_read_column(join.left(), *key)) {
        return Ok(false);
    }
    let groups = registry.compute(join.left().as_ref())?;
    let other = registry.compute(join.right().as_ref())?;
    let estimates = (
        grouped_keys(&groups, &left),
        rows(registry.compute(input.as_ref())?.base()),
        rows(other.base()),
        table_rows(&other),
    );
    let (Some(keys), Some(grouped), Some(other_rows), Some(other_table)) = estimates else {
        return Ok(false);
    };
    // A key without a count may be another one in each row.
    let other_keys = distinct_rows(&other.base().column_statistics, &right);
    let other_keys = other_keys.map_or(other_rows, |count| count.min(other_rows));
    // A side with all rows of its table most likely has all keys.
    Ok(other_rows < other_table
        && other_rows * MORE_ROWS < grouped
        && other_keys * MORE_KEYS < keys)
}

/// What the `GROUP BY` reads whose results `plan` returns.
fn grouped_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        // Results of the nodes are put together by a second step.
        return grouped_input(aggregate.input()).or(Some(aggregate.input()));
    }
    let returns_rows =
        plan.is::<ProjectionExec>() || plan.is::<FilterExec>() || plan.is::<RepartitionExec>();
    match plan.children()[..] {
        [input] if returns_rows => grouped_input(input),
        _ => None,
    }
}

fn column_index(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    expr.downcast_ref::<Column>().map(|column| column.index())
}

/// Whether a filter by a column of `plan` can go down to the scan that reads it. No filter goes
/// below a limit, and scans don't filter by values that are computed from their columns. Scans of
/// Cube Store tables take no filters of joins.
fn is_read_column(plan: &Arc<dyn ExecutionPlan>, column: Option<usize>) -> bool {
    let Some(column) = column.filter(|_| plan.fetch().is_none()) else {
        return false;
    };
    let below = if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let expr = aggregate.group_expr().expr().get(column);
        expr.and_then(|(expr, _)| column_index(expr))
    } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let expr = projection.expr().get(column);
        expr.and_then(|expr| column_index(&expr.expr))
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        match filter.projection() {
            Some(projection) => projection.get(column).copied(),
            None => Some(column),
        }
    } else {
        let returns_same = plan.is::<RepartitionExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<DataSourceExec>();
        returns_same.then_some(column)
    };
    match plan.children()[..] {
        [] => below.is_some(),
        [input] => is_read_column(input, below),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{binary, cast, col, lit};
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::HashJoinExecBuilder;
    use datafusion::physical_plan::limit::GlobalLimitExec;

    fn table(rows: i64, keys: i64) -> Arc<dyn ExecutionPlan> {
        table_of(rows, keys, &DataType::Int64)
    }

    fn table_of(rows: i64, keys: i64, key_type: &DataType) -> Arc<dyn ExecutionPlan> {
        let keys = Int64Array::from_iter_values((0..rows).map(|n| n % keys));
        let keys = datafusion::arrow::compute::cast(&keys, key_type).unwrap();
        let values = Arc::new(Int64Array::from_iter_values(0..rows));
        let columns = [("key", keys), ("value", values as ArrayRef)];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn filter(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let column = input.schema().field(1).name().clone();
        let column = col(&column, &input.schema()).unwrap();
        let condition = binary(column, Operator::Eq, lit(1i64), &input.schema()).unwrap();
        Arc::new(FilterExec::try_new(condition, input).unwrap())
    }

    fn grouped(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema).unwrap()])
            .schema(schema.clone())
            .alias("total")
            .build()
            .unwrap();
        let key = (col("key", &schema).unwrap(), "key".to_string());
        let aggregate = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![key]),
            vec![Arc::new(sum)],
            vec![None],
            input,
            schema,
        );
        Arc::new(aggregate.unwrap())
    }

    /// Whether the groups, which are read first, are read last after the rule.
    fn moves(
        groups: Arc<dyn ExecutionPlan>,
        key: &str,
        other: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> bool {
        let left = col(key, &groups.schema()).unwrap();
        let on = vec![(left, col("key", &other.schema()).unwrap())];
        let join = HashJoinExecBuilder::new(groups, other, on, join_type)
            .with_partition_mode(PartitionMode::Partitioned)
            .build_exec()
            .unwrap();
        let optimized = FilteredGroups
            .optimize(join.clone(), &ConfigOptions::new())
            .unwrap();
        assert_eq!(optimized.schema(), join.schema());
        !Arc::ptr_eq(&optimized, &join)
    }

    #[test]
    fn groups_are_read_last_if_the_other_side_has_few_keys() {
        let all = || table(10_000, 1_000);
        let few = || filter(table(1_000, 1_000));
        for join_type in [
            JoinType::Inner,
            JoinType::Right,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            assert!(moves(grouped(all()), "key", few(), join_type));
        }
    }

    #[test]
    fn groups_stay_first_if_no_filter_can_be_made() {
        let with_keys = |plan: Arc<dyn ExecutionPlan>, data_type: DataType| {
            let schema = plan.schema();
            let key = cast(col("key", &schema).unwrap(), &schema, data_type).unwrap();
            let value = col("value", &schema).unwrap();
            let columns = vec![(key, "key".to_string()), (value, "value".to_string())];
            Arc::new(ProjectionExec::try_new(columns, plan).unwrap()) as Arc<dyn ExecutionPlan>
        };
        let all = || table(10_000, 1_000);
        let few = || filter(table(1_000, 1_000));
        // A key that is computed below the GROUP BY.
        let computed = with_keys(all(), DataType::Int32);
        let of_same_type = with_keys(few(), DataType::Int32);
        assert!(!moves(
            grouped(computed),
            "key",
            of_same_type,
            JoinType::Inner
        ));
        // Other groups would be left after a limit.
        let limited: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(all(), 0, Some(9_000)));
        assert!(!moves(grouped(limited), "key", few(), JoinType::Inner));
        // Zeros of floats have two forms.
        for (data_type, is_moved) in [(DataType::Int64, true), (DataType::Float64, false)] {
            let all = table_of(10_000, 1_000, &data_type);
            let few = filter(table_of(1_000, 1_000, &data_type));
            assert_eq!(moves(grouped(all), "key", few, JoinType::Inner), is_moved);
        }
    }

    #[test]
    fn only_data_sources_take_filters_of_joins() {
        let source = table(10, 10);
        let other: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(source.schema()));
        for (scan, takes_filter) in [(source, true), (other, false)] {
            assert_eq!(is_read_column(&scan, Some(0)), takes_filter);
            assert_eq!(is_read_column(&grouped(scan), Some(0)), takes_filter);
        }
    }

    #[test]
    fn groups_stay_first_if_most_of_them_are_needed_or_few_are_left() {
        let all = || table(10_000, 1_000);
        let few = || filter(table(1_000, 1_000));
        // The join returns groups without a match.
        assert!(!moves(grouped(all()), "key", few(), JoinType::Left));
        // No filter by this key can go below the GROUP BY.
        assert!(!moves(grouped(all()), "total", few(), JoinType::Inner));
        assert!(!moves(
            filter(grouped(all())),
            "key",
            few(),
            JoinType::Inner
        ));
        let whole = table(100, 100);
        assert!(!moves(grouped(all()), "key", whole, JoinType::Inner));
        let many = filter(table(20_000, 1_000));
        assert!(!moves(grouped(all()), "key", many, JoinType::Inner));
    }
}
