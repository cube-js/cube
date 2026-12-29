use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNano};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::functions::datetime::expr_fn::date_part;
use datafusion::logical_expr::expr::{Case, InList};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    lit, Between, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator,
};
use datafusion::optimizer::AnalyzerRule;

const DAYS_PER_MONTH: i64 = 30;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Compares intervals by their length (30-day months, 24-hour days), as Postgres does. Arrow
/// compares months, then days, then time, so a difference of timestamps never reaches
/// `INTERVAL '1 day'`.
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

/// An interval without months and days, which Arrow compares right. `None` if it can have them.
fn time_only(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    match expr {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(value), metadata) => {
            let value = match value {
                Some(v) => {
                    let days = v.months as i64 * DAYS_PER_MONTH + v.days as i64;
                    let nanos = days
                        .checked_mul(NANOS_PER_DAY)?
                        .checked_add(v.nanoseconds)?;
                    Some(IntervalMonthDayNano::new(0, 0, nanos))
                }
                None => None,
            };
            Some(Expr::Literal(
                ScalarValue::IntervalMonthDayNano(value),
                metadata.clone(),
            ))
        }
        Expr::Cast(cast) if matches!(cast.expr.get_type(schema), Ok(DataType::Duration(_))) => {
            Some(expr.clone())
        }
        _ => None,
    }
}

/// Replaces the operands of a comparison with values that sort by length. `None` if one of them
/// isn't an interval.
fn lengths(operands: Vec<&Expr>, schema: &DFSchema) -> Option<Vec<Expr>> {
    let is_interval = |e: &&Expr| matches!(e.get_type(schema), Ok(DataType::Interval(_)));
    if !operands.iter().all(is_interval) {
        return None;
    }
    let time_only: Option<Vec<Expr>> = operands.iter().map(|e| time_only(e, schema)).collect();
    time_only.or_else(|| {
        // Seconds as Float64, so fractions of a second are rounded in intervals of some years
        let epoch = |e: &Expr| date_part(lit("epoch"), e.clone());
        Some(operands.into_iter().map(epoch).collect())
    })
}

fn compare_lengths(mut expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let operands: Vec<&mut Expr> = match &mut expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(*op) => {
            vec![left.as_mut(), right.as_mut()]
        }
        Expr::Between(Between {
            expr, low, high, ..
        }) => vec![expr.as_mut(), low.as_mut(), high.as_mut()],
        Expr::InList(InList { expr, list, .. }) => {
            std::iter::once(expr.as_mut()).chain(list).collect()
        }
        Expr::Case(Case {
            expr: Some(expr),
            when_then_expr,
            ..
        }) => std::iter::once(expr.as_mut())
            .chain(when_then_expr.iter_mut().map(|(when, _)| when.as_mut()))
            .collect(),
        _ => return Transformed::no(expr),
    };
    match lengths(operands.iter().map(|e| &**e).collect(), schema) {
        Some(lengths) => {
            for (operand, length) in operands.into_iter().zip(lengths) {
                *operand = length;
            }
            Transformed::yes(expr)
        }
        None => Transformed::no(expr),
    }
}
