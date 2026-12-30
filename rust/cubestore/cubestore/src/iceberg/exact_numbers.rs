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
    cast, Cast, Distinct, Expr as LogicalExpr, ExprSchemable, LogicalPlan, Operator, TryCast,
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
        let Some((is_negative, number)) = signed_number(expr) else {
            return ControlFlow::Continue(());
        };
        let sign = if is_negative { "-" } else { "" };
        let signed = format!("{}{}", sign, number);
        // As DataFusion plans integers.
        if signed.parse::<i64>().is_ok() || signed.parse::<u64>().is_ok() {
            return ControlFlow::Continue(());
        }
        let digits = if is_long(number) {
            Some(signed)
        } else {
            without_exponent(number).map(|digits| format!("{}{}", sign, digits))
        };
        if let Some(digits) = digits {
            let digits = Value::SingleQuotedString(digits);
            *expr = Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::value(digits)),
                data_type: SqlType::Double(ExactNumberInfo::None),
                array: false,
                format: None,
            };
        } else {
            // Without brackets and other signs, it's planned as a number and not as a negation.
            let number = Expr::value(Value::Number(number.to_string(), false));
            *expr = if is_negative {
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(number),
                }
            } else {
                number
            };
        }
        ControlFlow::Continue(())
    }
}

/// The digits of a number, with whether it's negative.
pub fn signed_number(expr: &Expr) -> Option<(bool, &str)> {
    match expr {
        Expr::Nested(expr) => signed_number(expr),
        Expr::UnaryOp { op, expr } => {
            let (is_negative, number) = signed_number(expr)?;
            match op {
                UnaryOperator::Minus => Some((!is_negative, number)),
                UnaryOperator::Plus => Some((is_negative, number)),
                _ => None,
            }
        }
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => Some((false, number)),
            _ => None,
        },
        _ => None,
    }
}

/// Whether a double can't hold all digits.
fn is_long(number: &str) -> bool {
    let digits = number.trim_start_matches(['0', '.']).bytes();
    let digits = digits.filter(u8::is_ascii_digit).count();
    is_plain_number(number) && digits > DOUBLE_DIGITS
}

/// Writes a number that has an exponent without it, unless no decimal could hold it. Its double can
/// differ from it also if it's short, such as `1e23`.
fn without_exponent(number: &str) -> Option<String> {
    let (number, exponent) = number.split_once(['e', 'E'])?;
    let exponent = exponent.parse::<i32>().ok()?;
    if !is_plain_number(number) || exponent.unsigned_abs() > DECIMAL256_MAX_PRECISION.into() {
        return None;
    }
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let mut digits = format!("{}{}", whole, fraction);
    let point = whole.len() as i32 + exponent;
    if point < 0 {
        digits.insert_str(0, &"0".repeat(point.unsigned_abs() as usize));
    }
    let point = point.max(0) as usize;
    while digits.len() < point {
        digits.push('0');
    }
    digits.insert(point, '.');
    Some(digits)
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
            // Casts don't change the names of expressions, by which other plans find them.
            plan.map_expressions(|expr| {
                expr.transform_up(|expr| Ok(compare_decimals(expr, &schema)))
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
    let numbers = operands.iter().map(|e| number(e)).collect::<Vec<_>>();
    // Digits before and after the point that the common type needs.
    let known = types.iter().filter_map(|t| match t {
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            Some((i32::from(*p) - i32::from(*s), i32::from(*s)))
        }
        t if t.is_integer() => Some((MAX_INTEGER_DIGITS, 0)),
        _ => None,
    });
    let used = numbers.iter().flatten();
    let used = used.map(|number| (number.whole as i32, number.fraction as i32));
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
        if let Some(number) = number {
            *operand = number.decimal(fits_128);
            changed = true;
        }
    }
    Transformed::new_transformed(expr, changed)
}

/// A number of the query that is a double.
struct Number {
    /// The double, or the text with all digits.
    value: LogicalExpr,
    is_text: bool,
    /// The digits before and after the point.
    whole: usize,
    fraction: usize,
}

impl Number {
    fn new(value: &LogicalExpr, digits: &str, is_text: bool) -> Self {
        let digits = digits.trim_start_matches('-');
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        Self {
            value: value.clone(),
            is_text,
            whole: whole.trim_start_matches('0').len(),
            fraction: fraction.len(),
        }
    }

    fn precision(&self) -> usize {
        (self.whole + self.fraction).max(1)
    }

    /// The smallest decimal that holds the number. Casting a double to a larger scale changes its
    /// last digits.
    fn decimal(self, fits_128: bool) -> LogicalExpr {
        let precision = self.precision() as u8;
        let scale = self.fraction as i8;
        let data_type = if fits_128 {
            DataType::Decimal128(precision, scale)
        } else {
            DataType::Decimal256(precision, scale)
        };
        cast(self.value, data_type)
    }

    /// What to cast to a decimal in place of the double.
    fn exact(self) -> Option<LogicalExpr> {
        if self.is_text {
            Some(self.value)
        } else if self.precision() <= DECIMAL128_MAX_PRECISION as usize {
            Some(self.decimal(true))
        } else {
            None
        }
    }
}

fn is_comparison(op: Operator) -> bool {
    use Operator::*;
    matches!(
        op,
        Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom
    )
}

/// Casts numbers of the query to `DECIMAL` with all of their digits. A cast of the double
/// multiplies it by the scale, which changes the last digits. Runs after the rule that adds casts.
#[derive(Debug)]
pub struct ExactDecimals {
    /// Leaves out casts to decimals of up to 38 digits. Only quotients in the Postgres dialect need
    /// the others, so results of all other queries stay as they are.
    pub only_wide: bool,
}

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
                let expr = expr.transform_up(|expr| match &expr {
                    LogicalExpr::Cast(Cast { field, .. })
                    | LogicalExpr::TryCast(TryCast { field, .. })
                        if self.only_wide
                            && !matches!(field.data_type(), DataType::Decimal256(_, _)) =>
                    {
                        Ok(Transformed::no(expr))
                    }
                    _ => Ok(cast_number(expr, input.as_deref())),
                })?;
                Ok(expr.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

fn cast_number(mut expr: LogicalExpr, input: Option<&LogicalPlan>) -> Transformed<LogicalExpr> {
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
    let found = match (number.as_ref(), input) {
        (LogicalExpr::Column(column), Some(input)) => selected_number(input, column),
        (value, _) => self::number(value),
    };
    let Some(exact) = found.and_then(Number::exact) else {
        return Transformed::no(expr);
    };
    **number = exact;
    Transformed::yes(expr)
}

/// The number of the query that the column has in each row.
fn selected_number(plan: &LogicalPlan, column: &Column) -> Option<Number> {
    let index = plan.schema().maybe_index_of_column(column)?;
    match plan {
        LogicalPlan::Projection(projection) => {
            match projection.expr[index].clone().unalias_nested().data {
                LogicalExpr::Column(column) => selected_number(&projection.input, &column),
                expr => number(&expr),
            }
        }
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_) => {
            let input = plan.inputs()[0];
            let column = Column::from(input.schema().qualified_field(index));
            selected_number(input, &column)
        }
        _ => None,
    }
}

fn number(expr: &LogicalExpr) -> Option<Number> {
    match expr {
        // The shortest text that gives this double, never with an exponent.
        LogicalExpr::Literal(ScalarValue::Float64(Some(double)), _) if double.is_finite() => {
            Some(Number::new(expr, &double.to_string(), false))
        }
        LogicalExpr::Cast(Cast { expr, field }) if field.data_type() == &DataType::Float64 => {
            let LogicalExpr::Literal(ScalarValue::Utf8(Some(text)), _) = expr.as_ref() else {
                return None;
            };
            let digits = text.strip_prefix('-').unwrap_or(text);
            is_plain_number(digits).then(|| Number::new(expr, digits, true))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_without_exponent() {
        for (number, expected) in [
            ("1e3", "1000."),
            ("1E23", "100000000000000000000000."),
            ("1.25e1", "12.5"),
            ("1.25e+2", "125."),
            ("1.5e-3", ".0015"),
            (".5e-1", ".05"),
            ("12e-1", "1.2"),
            ("12e-2", ".12"),
        ] {
            let digits = without_exponent(number).unwrap();
            assert_eq!(digits.parse::<f64>(), number.parse::<f64>(), "{number}");
            assert_eq!(digits, expected, "{number}");
        }
        for number in ["1.5", "1e77", "1e99999999999"] {
            assert_eq!(without_exponent(number), None, "{number}");
        }
    }
}
