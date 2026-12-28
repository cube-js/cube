use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::functions::datetime::expr_fn::date_part;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    lit, Between, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator,
};
use datafusion::optimizer::AnalyzerRule;

/// Compares intervals by their length, with 30 days in a month and 24 hours in a day, as Postgres
/// does. Arrow compares the months first, then the days, then the time, so that no difference of
/// two timestamps, which has only time, reaches `INTERVAL '1 day'`.
///
/// Goes after type coercion, which turns differences of timestamps into intervals.
#[derive(Debug)]
pub struct CompareIntervalsRule {}

impl AnalyzerRule for CompareIntervalsRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                Ok(expr
                    .transform_up(|expr| Ok(compare_lengths(expr, &schema)))?
                    .update_data(|expr| name.restore(expr)))
            })
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "compare_intervals"
    }
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

fn compare_lengths(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let is_interval = |expr: &Expr| matches!(expr.get_type(schema), Ok(DataType::Interval(_)));
    let length = |expr: Box<Expr>| Box::new(date_part(lit("epoch"), *expr));
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if is_comparison(op) && is_interval(&left) && is_interval(&right) =>
        {
            Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: length(left),
                op,
                right: length(right),
            }))
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if is_interval(&expr) && is_interval(&low) && is_interval(&high) => {
            Transformed::yes(Expr::Between(Between {
                expr: length(expr),
                negated,
                low: length(low),
                high: length(high),
            }))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if is_interval(&expr) && list.iter().all(is_interval) => {
            Transformed::yes(Expr::InList(InList {
                expr: length(expr),
                list: list.into_iter().map(|e| *length(Box::new(e))).collect(),
                negated,
            }))
        }
        expr => Transformed::no(expr),
    }
}
