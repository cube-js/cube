//! Lets more aggregations with DISTINCT run as two GROUP BYs.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::Column;
use datafusion::error::Result;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::sum;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    cast, ident, lit, when, Aggregate, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::collections::HashSet;
use std::sync::Arc;

/// DataFusion's `SingleDistinctToGroupBy` groups by the distinct values first, so that no group holds
/// all of its values. It only knows sums, minimums and maximums next to the DISTINCT. This turns
/// counts and averages into sums.
#[derive(Debug)]
pub struct CountWithDistinct;

impl OptimizerRule for CountWithDistinct {
    fn name(&self) -> &str {
        "count_with_distinct"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match with_sums(aggregate)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(plan)),
        }
    }
}

/// What a result is made of. The numbers are positions among the new aggregates.
enum Output {
    Same(usize),
    Count(usize),
    Average { sum: usize, count: usize },
}

fn with_sums(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    let is_grouping_set = |e: &Expr| matches!(e, Expr::GroupingSet(_));
    if aggregate.group_expr.iter().any(is_grouping_set) {
        return Ok(None);
    }
    let input = aggregate.input.schema();
    let mut distinct = None;
    let mut sums = Vec::new();
    // Get names of their own, as `sum(n)` stands for sums of `n` with and without a cast.
    let mut averaged = Vec::new();
    let mut names = (0..)
        .map(|n| format!("averaged_{}", n))
        .filter(|name| !input.has_column_with_unqualified_name(name));
    let mut outputs = Vec::new();
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(AggregateFunction { func, params }) = expr else {
            return Ok(None);
        };
        let [argument] = params.args.as_slice() else {
            return Ok(None);
        };
        if params.filter.is_some() || !params.order_by.is_empty() {
            return Ok(None);
        }
        if params.distinct {
            if distinct.is_some_and(|d| d != argument) {
                return Ok(None);
            }
            distinct = Some(argument);
            outputs.push(Output::Same(position(&mut sums, expr.clone())));
            continue;
        }
        outputs.push(match func.name() {
            "sum" | "min" | "max" => Output::Same(position(&mut sums, expr.clone())),
            "count" => Output::Count(position(&mut sums, count(argument, aggregate)?)),
            // Averages of decimals have their own rounding.
            "avg" if argument.get_type(input)? == DataType::Float64 => {
                let Some(name) = names.next() else {
                    return Ok(None);
                };
                averaged.push(argument.clone().alias(name.clone()));
                Output::Average {
                    sum: position(&mut sums, sum(ident(name))),
                    count: position(&mut sums, count(argument, aggregate)?),
                }
            }
            _ => return Ok(None),
        });
    }
    if distinct.is_none() || outputs.iter().all(|o| matches!(o, Output::Same(_))) {
        return Ok(None);
    }

    let names = sums.iter().map(|s| s.schema_name().to_string());
    if names.collect::<HashSet<_>>().len() < sums.len() {
        return Ok(None);
    }

    let mut new_input = LogicalPlanBuilder::new_from_arc(aggregate.input.clone());
    if !averaged.is_empty() {
        let columns = input.iter().map(|f| Expr::from(Column::from(f)));
        new_input = new_input.project(columns.chain(averaged))?;
    }
    let groups = aggregate.group_expr.len();
    let rewritten = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::new(new_input.build()?),
        aggregate.group_expr.clone(),
        sums,
    )?);
    let columns = rewritten
        .schema()
        .iter()
        .map(|f| Expr::from(Column::from(f)));
    let columns = columns.collect::<Vec<_>>();
    let mut results = columns[..groups].to_vec();
    for (i, output) in outputs.into_iter().enumerate() {
        let column = |i: usize| columns[groups + i].clone();
        let result = match output {
            Output::Same(i) => column(i),
            // There is nothing to sum without rows.
            Output::Count(i) => coalesce(vec![column(i), lit(0i64)]),
            Output::Average { sum, count } => column(sum) / cast(column(count), DataType::Float64),
        };
        let (qualifier, field) = aggregate.schema.qualified_field(groups + i);
        results.push(result.alias_qualified(qualifier.cloned(), field.name()));
    }
    let plan = LogicalPlanBuilder::new_from_arc(Arc::new(rewritten)).project(results)?;
    Ok(Some(plan.build()?))
}

/// A sum that counts the values.
fn count(mut argument: &Expr, aggregate: &Aggregate) -> Result<Expr> {
    // Casts don't turn values into NULL. An average has one that the count of the column doesn't.
    while let Expr::Cast(cast) = argument {
        argument = &cast.expr;
    }
    if !argument.nullable(aggregate.input.schema())? {
        return Ok(sum(lit(1i64)));
    }
    let mut one = when(argument.clone().is_not_null(), lit(1i64));
    Ok(sum(one.otherwise(lit(0i64))?))
}

/// The position of the aggregate, which is added if it is new. Aggregates can't repeat.
fn position(aggregates: &mut Vec<Expr>, new: Expr) -> usize {
    match aggregates.iter().position(|a| *a == new) {
        Some(position) => position,
        None => {
            aggregates.push(new);
            aggregates.len() - 1
        }
    }
}
