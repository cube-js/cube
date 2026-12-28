//! Numbers with a decimal point are doubles, as in the rest of Cube Store, but keep all of their
//! digits where they become a `DECIMAL`: in a column, a cast or a comparison.

use datafusion::arrow::datatypes::{DataType, DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    cast, lit, Cast, Distinct, Expr as LogicalExpr, ExprSchemable, LogicalPlan, Operator, TryCast,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::scalar::ScalarValue;
use sqlparser::ast::{
    CastKind, DataType as SqlType, ExactNumberInfo, Expr, Statement, UnaryOperator, Value,
    VisitMut, VisitorMut,
};
use std::convert::Infallible;
use std::ops::ControlFlow;

/// A double keeps this many digits of any number.
const DOUBLE_DIGITS: usize = 15;
/// What type coercion takes for the largest integers.
const MAX_INTEGER_DIGITS: i32 = 20;

/// Writes numbers that a double can't hold as text that is cast to a double, so that
/// `ExactDecimals` still finds their digits.
pub fn keep_digits(statement: &mut Statement) {
    let _ = statement.visit(&mut KeepDigits);
}

struct KeepDigits;

impl VisitorMut for KeepDigits {
    type Break = Infallible;

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Infallible> {
        let digits = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => long_number(expr).map(|number| format!("-{}", number)),
            _ => long_number(expr).map(str::to_string),
        };
        if let Some(digits) = digits {
            *expr = Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::value(Value::SingleQuotedString(digits))),
                data_type: SqlType::Double(ExactNumberInfo::None),
                array: false,
                format: None,
            };
        }
        ControlFlow::Continue(())
    }
}

/// The number if it's planned as a double and has too many digits for it.
fn long_number(expr: &Expr) -> Option<&str> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::Number(number, _) = &value.value else {
        return None;
    };
    let is_integer = number.parse::<i64>().is_ok() || number.parse::<u64>().is_ok();
    if is_integer || !is_plain_number(number) {
        return None;
    }
    let digits = number.trim_start_matches(['0', '.']).bytes();
    let digits = digits.filter(u8::is_ascii_digit).count();
    (digits > DOUBLE_DIGITS).then_some(number)
}

/// Whether it has only digits and at most one point, so no exponent.
fn is_plain_number(number: &str) -> bool {
    let has_digit = number.bytes().any(|b| b.is_ascii_digit());
    let mut others = number.bytes().filter(|b| !b.is_ascii_digit());
    has_digit && matches!((others.next(), others.next()), (None | Some(b'.'), None))
}

/// Compares decimals with numbers as decimals that have just the digits of the number. Otherwise the
/// rule that adds casts takes 15 digits after the point for the number, and large decimals don't fit
/// into the common type.
#[derive(Debug)]
pub struct DecimalComparisons;

impl AnalyzerRule for DecimalComparisons {
    fn name(&self) -> &str {
        "decimal_comparisons"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let expr = expr.transform_up(|expr| Ok(compare_decimals(expr, &schema)))?;
                Ok(expr.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

fn compare_decimals(mut expr: LogicalExpr, schema: &DFSchema) -> Transformed<LogicalExpr> {
    let operands: Vec<&mut LogicalExpr> = match &mut expr {
        LogicalExpr::BinaryExpr(binary) if is_comparison(binary.op) => {
            vec![&mut binary.left, &mut binary.right]
        }
        LogicalExpr::Between(between) => {
            vec![&mut between.expr, &mut between.low, &mut between.high]
        }
        LogicalExpr::InList(list) => {
            let values = list.list.iter_mut();
            std::iter::once(list.expr.as_mut()).chain(values).collect()
        }
        _ => return Transformed::no(expr),
    };
    let types = operands.iter().filter_map(|e| e.get_type(schema).ok());
    let types = types.collect::<Vec<_>>();
    if !types.iter().any(DataType::is_decimal) {
        return Transformed::no(expr);
    }
    let numbers = operands.iter().map(|e| digits(e)).collect::<Vec<_>>();
    // Digits before and after the point that the common type needs.
    let known = types.iter().filter_map(|t| match t {
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            Some((i32::from(*p) - i32::from(*s), i32::from(*s)))
        }
        t if t.is_integer() => Some((MAX_INTEGER_DIGITS, 0)),
        _ => None,
    });
    let used = numbers.iter().flatten().map(|number| {
        let (whole, fraction) = whole_and_fraction(number);
        (whole as i32, fraction as i32)
    });
    let (whole, fraction) = known.chain(used).fold((0, 0), |(w, f), (whole, fraction)| {
        (w.max(whole), f.max(fraction))
    });
    let precision = whole + fraction;
    if precision > i32::from(DECIMAL256_MAX_PRECISION) {
        return Transformed::no(expr);
    }
    let fits_128 = precision <= i32::from(DECIMAL128_MAX_PRECISION);

    let mut changed = false;
    for (operand, number) in operands.into_iter().zip(numbers) {
        if let Some(number) = number.map(|number| decimal(number, fits_128)) {
            *operand = number;
            changed = true;
        }
    }
    Transformed::new_transformed(expr, changed)
}

/// The digits before and after the point.
fn whole_and_fraction(number: &str) -> (usize, usize) {
    let number = number.trim_start_matches('-');
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    (whole.trim_start_matches('0').len(), fraction.len())
}

/// The number as the smallest decimal that holds it. A `Decimal256` makes the common type one too.
fn decimal(digits: String, fits_128: bool) -> LogicalExpr {
    let (whole, fraction) = whole_and_fraction(&digits);
    let precision = (whole + fraction).max(1) as u8;
    let scale = fraction as i8;
    let data_type = if fits_128 {
        DataType::Decimal128(precision, scale)
    } else {
        DataType::Decimal256(precision, scale)
    };
    cast(lit(digits), data_type)
}

fn is_comparison(op: Operator) -> bool {
    use Operator::*;
    matches!(
        op,
        Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom
    )
}

/// Casts numbers of the query to `DECIMAL` by their digits. A cast of the double multiplies it by
/// the scale, which changes the last digits. Runs after the rule that adds casts.
#[derive(Debug)]
pub struct ExactDecimals;

impl AnalyzerRule for ExactDecimals {
    fn name(&self) -> &str {
        "exact_decimals"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            // Rows that a statement writes are selected as doubles before they're cast.
            let input = match &plan {
                LogicalPlan::Projection(projection) => Some(projection.input.clone()),
                _ => None,
            };
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let expr = expr.transform_up(|expr| Ok(cast_digits(expr, input.as_deref())))?;
                Ok(expr.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

fn cast_digits(mut expr: LogicalExpr, input: Option<&LogicalPlan>) -> Transformed<LogicalExpr> {
    let (LogicalExpr::Cast(Cast {
        expr: number,
        field,
    })
    | LogicalExpr::TryCast(TryCast {
        expr: number,
        field,
    })) = &mut expr
    else {
        return Transformed::no(expr);
    };
    if !field.data_type().is_decimal() {
        return Transformed::no(expr);
    }
    let digits = match (number.as_ref(), input) {
        (LogicalExpr::Column(column), Some(input)) => selected_digits(input, column),
        (number, _) => digits(number),
    };
    let Some(digits) = digits else {
        return Transformed::no(expr);
    };
    **number = lit(digits);
    Transformed::yes(expr)
}

/// The digits if the column has the same number of the query in each row.
fn selected_digits(plan: &LogicalPlan, column: &Column) -> Option<String> {
    let index = plan.schema().maybe_index_of_column(column)?;
    match plan {
        LogicalPlan::Projection(projection) => {
            match projection.expr[index].clone().unalias_nested().data {
                LogicalExpr::Column(column) => selected_digits(&projection.input, &column),
                expr => digits(&expr),
            }
        }
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_) => {
            let input = plan.inputs()[0];
            let column = Column::from(input.schema().qualified_field(index));
            selected_digits(input, &column)
        }
        _ => None,
    }
}

/// The digits of a number of the query that is a double.
fn digits(number: &LogicalExpr) -> Option<String> {
    match number {
        // The shortest text that gives this double, never with an exponent.
        LogicalExpr::Literal(ScalarValue::Float64(Some(number)), _) if number.is_finite() => {
            Some(number.to_string())
        }
        LogicalExpr::Cast(Cast { expr, field }) if field.data_type() == &DataType::Float64 => {
            let LogicalExpr::Literal(ScalarValue::Utf8(Some(text)), _) = expr.as_ref() else {
                return None;
            };
            let number = text.strip_prefix('-').unwrap_or(text);
            is_plain_number(number).then(|| text.clone())
        }
        _ => None,
    }
}
