use crate::iceberg::estimates::{distinct, is_grouped_by, rows, statistics_registry, table_rows};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::JoinType;
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::AggregateExec;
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

/// How many times more groups there have to be than keys on the other side. To compute some that
/// nobody needs takes less than to keep the rows of the other side in memory.
const MORE_GROUPS: f64 = 2.0;

/// Reads the other side of a join first if one side is a `GROUP BY` of many rows by the join's
/// keys. Only the groups of keys that the other side has are needed then, and the join's filter
/// drops the rows of the others before they are grouped. The usual choice reads the smaller result
/// first, which are often the groups, and computes all of them. A subquery such as
/// `x < (SELECT avg(x) FROM t WHERE t.key = u.key)` becomes such a join.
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
    let Some(input) = grouped_input(join.left()) else {
        return Ok(false);
    };
    let index = |key: &Arc<dyn PhysicalExpr>| key.downcast_ref::<Column>().map(|c| c.index());
    let keys = join.on().iter().map(|(left, _)| index(left));
    let groups = registry.compute(join.left().as_ref())?;
    if !is_grouped_by(&groups, &keys.collect::<Vec<_>>()) {
        return Ok(false);
    }
    let other = registry.compute(join.right().as_ref())?;
    let grouped = rows(registry.compute(input.as_ref())?.base());
    let estimates = (rows(other.base()), table_rows(&other), grouped);
    let (Some(other_rows), Some(other_table), Some(grouped)) = estimates else {
        return Ok(false);
    };
    let Some(groups) = rows(groups.base()) else {
        return Ok(false);
    };
    let columns = &other.base().column_statistics;
    let counts = join.on().iter().map(|(_, right)| {
        let column = index(right).and_then(|index| columns.get(index));
        column.and_then(distinct)
    });
    // A key without a count may be another one in each row.
    let other_keys = counts.collect::<Option<Vec<_>>>();
    let other_keys = other_keys.map_or(other_rows, |counts| counts.iter().product());
    // A side with all rows of its table most likely has all keys.
    Ok(other_rows < other_table
        && other_rows * MORE_ROWS < grouped
        && other_keys.min(other_rows) * MORE_GROUPS < groups)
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{binary, col, lit};
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::HashJoinExecBuilder;

    fn table(rows: i64, keys: i64) -> Arc<dyn ExecutionPlan> {
        let keys = Arc::new(Int64Array::from_iter_values((0..rows).map(|n| n % keys)));
        let values = Arc::new(Int64Array::from_iter_values(0..rows));
        let columns = [("key", keys as ArrayRef), ("value", values as ArrayRef)];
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
