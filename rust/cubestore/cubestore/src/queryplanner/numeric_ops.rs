//! Division of decimals as Postgres does it, for statements in the Postgres dialect.
//!
//! DataFusion gives the result 4 more digits after the point than the left operand has and cuts off
//! the rest, so a small ratio loses most of its digits. Postgres keeps at least 16 significant
//! digits and rounds.
//!
//! The parser marks operators of the Postgres dialect with [`mark_numeric_ops`], and
//! [`NumericOpPlanner`] plans them as functions, because the types of operands are only known after
//! type coercion. [`ResolveNumericOps`] then turns those that need nothing special back into
//! operators.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal256Array, StringArray};
use datafusion::arrow::compute::kernels::numeric::{div, mul_wrapping};
use datafusion::arrow::datatypes::{
    i256, DataType, DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION,
};
use datafusion::arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, internal_err, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    binary_expr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_plan::ColumnarValue;
use num::BigInt;
use sqlparser::ast::{BinaryOperator, Expr as SqlExpr, VisitMut, VisitorMut};
use std::convert::Infallible;
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// `NUMERIC_MIN_SIG_DIGITS` of Postgres.
const MIN_SIGNIFICANT_DIGITS: i32 = 16;
/// Postgres stores numbers in base 10000, and counts significant digits in groups of this many.
const GROUP_DIGITS: i32 = 4;
/// Digits after the point in the type of a quotient, unless an operand has more. Types have a fixed
/// scale, and Postgres picks one for each value: this holds all of its digits for ratios down to
/// about 1e-12. A larger scale would leave products of ratios no room before the point.
const DIVISION_SCALE: i8 = 28;
const MAX_DIVISION_SCALE: i8 = DECIMAL128_MAX_PRECISION as i8;
/// Products keep all digits of their operands up to this scale.
const MAX_PRODUCT_SCALE: i32 = 2 * DIVISION_SCALE as i32;
/// Digits after the point that a column of a table gets even if some values may not fit then.
const MIN_STORED_SCALE: i8 = 6;

static POWERS_OF_TEN: LazyLock<Vec<i256>> = LazyLock::new(|| {
    let powers = 0..=u32::from(DECIMAL256_MAX_PRECISION);
    powers
        .map(|n| i256::from_i128(10).wrapping_pow(n))
        .collect()
});

/// Marks the operators that Postgres computes in another way than DataFusion. Their text stays the
/// same.
pub fn mark_numeric_ops(statement: &mut impl VisitMut) {
    struct Mark;

    impl VisitorMut for Mark {
        type Break = Infallible;

        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Infallible> {
            if let SqlExpr::BinaryOp { op, .. } = expr {
                if matches!(op, BinaryOperator::Divide | BinaryOperator::Multiply) {
                    *op = BinaryOperator::Custom(op.to_string());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let _ = statement.visit(&mut Mark);
}

/// Plans the operators that [`mark_numeric_ops`] marked.
#[derive(Debug)]
pub struct NumericOpPlanner;

impl ExprPlanner for NumericOpPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let function = match &expr.op {
            BinaryOperator::Custom(op) if op == "/" => NumericOp::divide(),
            BinaryOperator::Custom(op) if op == "*" => NumericOp::multiply(),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let function = Arc::new(ScalarUDF::new_from_impl(function));
        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(function, vec![expr.left, expr.right]),
        )))
    }
}

/// Runs after type coercion, which gives the operands their types.
#[derive(Debug)]
pub struct ResolveNumericOps;

impl AnalyzerRule for ResolveNumericOps {
    fn name(&self) -> &str {
        "resolve_numeric_ops"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let mut marked = false;
            plan.apply_expressions(|expr| {
                marked |= expr.exists(|expr| Ok(is_numeric_op(expr)))?;
                Ok(TreeNodeRecursion::Continue)
            })?;
            if !marked {
                return Ok(Transformed::no(plan));
            }
            let schema = merge_schema(&plan.inputs());
            // The function has the name of the operator, so other plans still find the expression.
            plan.map_expressions(|expr| expr.transform_up(|expr| resolve(expr, &schema)))
        })
        .data()
    }
}

fn is_numeric_op(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(ScalarFunction { func, .. })
        if func.inner().downcast_ref::<NumericOp>().is_some())
}

fn resolve(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = &expr else {
        return Ok(Transformed::no(expr));
    };
    let Some(function) = func.inner().downcast_ref::<NumericOp>() else {
        return Ok(Transformed::no(expr));
    };
    let [left, right] = args.as_slice() else {
        return internal_err!("{} takes two arguments", function.name());
    };
    if function.op == Operator::Divide
        && left.get_type(schema)?.is_decimal()
        && right.get_type(schema)?.is_decimal()
    {
        return Ok(Transformed::no(expr));
    }
    Ok(Transformed::yes(binary_expr(
        left.clone(),
        function.op,
        right.clone(),
    )))
}

pub fn numeric_op_udfs() -> impl Iterator<Item = ScalarUDF> {
    [NumericOp::divide(), NumericOp::multiply()]
        .into_iter()
        .map(ScalarUDF::new_from_impl)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericOp {
    name: &'static str,
    op: Operator,
    signature: Signature,
}

impl NumericOp {
    fn divide() -> Self {
        Self::new("numeric_divide", Operator::Divide)
    }

    fn multiply() -> Self {
        Self::new("numeric_multiply", Operator::Multiply)
    }

    fn new(name: &'static str, op: Operator) -> Self {
        Self {
            name,
            op,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NumericOp {
    fn name(&self) -> &str {
        self.name
    }

    fn display_name(&self, args: &[Expr]) -> Result<String> {
        self.schema_name(args)
    }

    /// The same as of the operator, because clients see it and other plans refer to it.
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let names = args.iter().map(|arg| arg.schema_name().to_string());
        let names = names.collect::<Vec<_>>();
        Ok(names.join(&format!(" {} ", self.op)))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = types else {
            return internal_err!("{} takes two arguments", self.name);
        };
        if let Some((l, r)) = numerics(left, right) {
            if self.op == Operator::Divide {
                return Ok(vec![l.data_type(), r.data_type()]);
            }
            let is_wide = matches!(left, DataType::Decimal256(_, _))
                || matches!(right, DataType::Decimal256(_, _));
            if is_wide {
                let (l, r) = l.fit_product(r);
                return Ok(vec![l.data_type(), r.data_type()]);
            }
        }
        let (left, right) = BinaryTypeCoercer::new(left, &self.op, right).get_input_types()?;
        Ok(vec![left, right])
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [left, right] = types else {
            return internal_err!("{} takes two arguments", self.name);
        };
        match numerics(left, right) {
            Some((l, r)) if self.op == Operator::Divide => Ok(l.quotient(r).data_type()),
            _ => BinaryTypeCoercer::new(left, &self.op, right).get_result_type(),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let is_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [left, right] = arrays.as_slice() else {
            return internal_err!("{} takes two arguments", self.name);
        };
        let result: ArrayRef = match (self.op, left.data_type(), right.data_type()) {
            (Operator::Divide, DataType::Decimal256(_, _), DataType::Decimal256(_, _)) => {
                Arc::new(divide(left.as_primitive(), right.as_primitive())?)
            }
            // Expressions that are computed while a statement is planned skip `ResolveNumericOps`.
            (Operator::Divide, _, _) => div(left, right)?,
            _ => mul_wrapping(left, right)?,
        };
        if is_scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?));
        }
        Ok(ColumnarValue::Array(result))
    }
}

/// Precision and scale of an operand. The scale isn't negative.
#[derive(Clone, Copy)]
struct Numeric {
    precision: i32,
    scale: i8,
}

/// The operands as decimals, if at least one of them is a decimal and the other one is a decimal,
/// an integer or `NULL`.
fn numerics(left: &DataType, right: &DataType) -> Option<(Numeric, Numeric)> {
    if !left.is_decimal() && !right.is_decimal() {
        return None;
    }
    Some((Numeric::of(left)?, Numeric::of(right)?))
}

impl Numeric {
    fn of(data_type: &DataType) -> Option<Self> {
        use DataType::*;
        let (precision, scale) = match data_type {
            Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) | Decimal256(p, s) => (*p, *s),
            Null => (1, 0),
            Int8 | UInt8 => (3, 0),
            Int16 | UInt16 => (5, 0),
            Int32 | UInt32 => (10, 0),
            Int64 | UInt64 => (20, 0),
            _ => return None,
        };
        Some(Self {
            precision: i32::from(precision) - i32::from(scale.min(0)),
            scale: scale.max(0),
        })
    }

    fn data_type(self) -> DataType {
        let precision = self.precision.clamp(1, DECIMAL256_MAX_PRECISION.into());
        DataType::Decimal256(precision as u8, self.scale)
    }

    fn quotient(self, divisor: Self) -> Self {
        let scale = self.scale.max(divisor.scale);
        let scale = scale.clamp(DIVISION_SCALE, MAX_DIVISION_SCALE);
        let whole = self.precision - i32::from(self.scale) + i32::from(divisor.scale);
        Self {
            precision: whole.max(1) + i32::from(scale),
            scale,
        }
    }

    /// Rounds operands whose product would have no room for digits before the point.
    fn fit_product(self, other: Self) -> (Self, Self) {
        if i32::from(self.scale) + i32::from(other.scale) <= MAX_PRODUCT_SCALE {
            return (self, other);
        }
        (self.round_ratio(), other.round_ratio())
    }

    fn round_ratio(self) -> Self {
        if self.scale <= DIVISION_SCALE {
            return self;
        }
        Self {
            // Rounding can add a digit.
            precision: self.precision - i32::from(self.scale - DIVISION_SCALE) + 1,
            scale: DIVISION_SCALE,
        }
    }
}

fn divide(left: &Decimal256Array, right: &Decimal256Array) -> Result<Decimal256Array> {
    let types = numerics(left.data_type(), right.data_type());
    let Some((l, r)) = types else {
        return internal_err!("Expected decimals to divide");
    };
    let DataType::Decimal256(precision, scale) = l.quotient(r).data_type() else {
        return internal_err!("Expected a decimal quotient");
    };
    let limit = POWERS_OF_TEN[usize::from(precision)];
    let values = left.iter().zip(right.iter()).map(|(dividend, divisor)| {
        let (Some(dividend), Some(divisor)) = (dividend, divisor) else {
            return Ok(None);
        };
        if divisor == i256::ZERO {
            return Err(ArrowError::DivideByZero.into());
        }
        let digits = result_scale(dividend, l.scale, divisor, r.scale);
        let digits = digits.min(i32::from(scale));
        let shift = digits - i32::from(l.scale) + i32::from(r.scale);
        let quotient = divide_rounded(dividend, divisor, shift)
            .and_then(|q| q.checked_mul(power_of_ten(i32::from(scale) - digits)))
            .filter(|q| *q < limit && *q > limit.wrapping_neg());
        match quotient {
            Some(quotient) => Ok(Some(quotient)),
            None => exec_err!(
                "The result of a division is too large for a decimal with {} digits before the point",
                precision as i32 - i32::from(scale)
            ),
        }
    });
    let values = values.collect::<Result<Decimal256Array>>()?;
    Ok(values.with_precision_and_scale(precision, scale)?)
}

fn power_of_ten(exponent: i32) -> i256 {
    POWERS_OF_TEN[exponent as usize]
}

/// How many digits after the point Postgres gives a quotient, see `select_div_scale` in its
/// `numeric.c`.
fn result_scale(left: i256, left_scale: i8, right: i256, right_scale: i8) -> i32 {
    let (left_weight, left_group) = first_group(left, left_scale);
    let (right_weight, right_group) = first_group(right, right_scale);
    let mut weight = left_weight - right_weight;
    if left_group <= right_group {
        weight -= 1;
    }
    (MIN_SIGNIFICANT_DIGITS - weight * GROUP_DIGITS)
        .max(left_scale.into())
        .max(right_scale.into())
}

/// The first digit of a number in base 10000, with the power of 10000 it's multiplied by.
fn first_group(value: i256, scale: i8) -> (i32, i256) {
    if value == i256::ZERO {
        return (0, i256::ZERO);
    }
    // No decimal is as small as the only number without an absolute value.
    let value = value.wrapping_abs();
    let digits = POWERS_OF_TEN.partition_point(|power| *power <= value) as i32;
    let weight = (digits - 1 - i32::from(scale)).div_euclid(GROUP_DIGITS);
    let shift = i32::from(scale) + weight * GROUP_DIGITS;
    let group = if shift >= 0 {
        value.wrapping_div(power_of_ten(shift))
    } else {
        value.wrapping_mul(power_of_ten(-shift))
    };
    (weight, group)
}

/// `left * 10^shift / right`, rounded half away from zero. `None` if it doesn't fit.
fn divide_rounded(left: i256, right: i256, shift: i32) -> Option<i256> {
    let power = POWERS_OF_TEN.get(shift.unsigned_abs() as usize).copied();
    let scaled = power.and_then(|power| {
        if shift >= 0 {
            Some((left.checked_mul(power)?, right))
        } else {
            Some((left, right.checked_mul(power)?))
        }
    });
    let Some((left, right)) = scaled else {
        return divide_large(left, right, shift);
    };
    let quotient = left.checked_div(right)?;
    let rest = left.wrapping_rem(right).wrapping_abs();
    if rest < right.wrapping_abs().wrapping_sub(rest) {
        return Some(quotient);
    }
    let is_negative = left.is_negative() != right.is_negative();
    let one = if is_negative {
        i256::MINUS_ONE
    } else {
        i256::ONE
    };
    quotient.checked_add(one)
}

/// The same for operands that don't fit into 256 bits when they're scaled.
fn divide_large(left: i256, right: i256, shift: i32) -> Option<i256> {
    let big = |value: i256| BigInt::from_signed_bytes_le(&value.to_le_bytes());
    let (mut left, mut right) = (big(left), big(right));
    let power = num::pow(BigInt::from(10), shift.unsigned_abs() as usize);
    if shift >= 0 {
        left *= power;
    } else {
        right *= power;
    }
    let is_negative = (left < BigInt::from(0)) != (right < BigInt::from(0));
    let absolute = |value: BigInt| {
        if value < BigInt::from(0) {
            -value
        } else {
            value
        }
    };
    let (left, right) = (absolute(left), absolute(right));
    let quotient: BigInt = (left * 2 + &right) / (right * 2);
    let quotient = if is_negative { -quotient } else { quotient };
    i256::from_string(&quotient.to_string())
}

/// The type of a column that keeps values of the type. Tables have decimals of up to 38 digits: if
/// that's too few, digits after the point go first.
pub fn stored_decimal(precision: u8, scale: i8) -> DataType {
    if precision <= DECIMAL128_MAX_PRECISION {
        return DataType::Decimal128(precision, scale);
    }
    let max = i32::from(DECIMAL128_MAX_PRECISION);
    let whole = i32::from(precision) - i32::from(scale);
    let scale = (max - whole).clamp(scale.min(MIN_STORED_SCALE).into(), max);
    DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale as i8)
}

/// Decimals that are too long for clients' decimal types, as text without zeros at the end.
pub fn decimals_to_text(decimals: &Decimal256Array) -> StringArray {
    let texts = (0..decimals.len()).map(|i| {
        decimals.is_valid(i).then(|| {
            let mut text = decimals.value_as_string(i);
            if text.contains('.') {
                let end = text.trim_end_matches('0').trim_end_matches('.').len();
                text.truncate(end);
            }
            text
        })
    });
    texts.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimals(value: i128, precision: u8, scale: i8) -> Decimal256Array {
        Decimal256Array::from(vec![i256::from_i128(value)])
            .with_precision_and_scale(precision, scale)
            .unwrap()
    }

    /// What Postgres 16 returns for these.
    #[test]
    fn divides_as_postgres() {
        let min_i64 = i128::from(i64::MIN);
        let nines = 10i128.pow(38) - 1;
        for (left, left_scale, right, right_scale, expected) in [
            (100, 2, 300, 2, "0.33333333333333333333"),
            (200, 2, 300, 2, "0.66666666666666666667"),
            (-200, 2, 300, 2, "-0.66666666666666666667"),
            (500, 2, 300, 2, "1.6666666666666667"),
            (1, 0, 8, 0, "0.125"),
            (33000, 2, 4, 0, "82.5"),
            (0, 2, 700, 2, "0"),
            (1, 2, min_i64, 2, "-0.0000000000000000001084202172"),
            (
                100,
                2,
                3 * 10i128.pow(12),
                2,
                "0.0000000000333333333333333333",
            ),
            (10i128.pow(22), 2, 3, 2, "3333333333333333333333.33"),
            (1234567890123456789012, 2, 300, 2, "4115226300411522630.04"),
            (10000, 0, 9999, 0, "1.0001000100010001"),
            (9999, 0, 10000, 0, "0.9999"),
        ] {
            let left = decimals(left, 38, left_scale);
            let right = decimals(right, 38, right_scale);
            let result = decimals_to_text(&divide(&left, &right).unwrap());
            assert_eq!(result.value(0), expected);
        }
        let error = divide(&decimals(nines, 38, 0), &decimals(1, 38, 38)).unwrap_err();
        assert!(error.to_string().contains("too large"), "{}", error);
        let error = divide(&decimals(1, 38, 0), &decimals(0, 38, 38)).unwrap_err();
        assert!(error.to_string().contains("Divide by zero"), "{}", error);
    }

    #[test]
    fn divides_large_numbers() {
        for (left, right, shift, expected) in [
            (7, 2, 0, 4),
            (-7, 2, 0, -4),
            (7, -3, 0, -2),
            (-1, -3, 1, 3),
            (1234, 7, -1, 18),
        ] {
            let (left, right) = (i256::from_i128(left), i256::from_i128(right));
            let expected = Some(i256::from_i128(expected));
            assert_eq!(divide_rounded(left, right, shift), expected);
            assert_eq!(divide_large(left, right, shift), expected);
        }
        // 10^75 / 3 / 10^70, whose operands don't fit into 256 bits when they are scaled.
        let (left, right) = (power_of_ten(75), power_of_ten(70));
        let right = right.wrapping_mul(i256::from_i128(3));
        assert_eq!(
            divide_rounded(left, right, 4),
            i256::from_string("333333333")
        );
        assert_eq!(divide_rounded(left, right, 76), None);
    }

    #[test]
    fn stores_decimals() {
        for ((precision, scale), expected) in [
            ((30, 28), (30, 28)),
            ((53, 28), (38, 13)),
            ((66, 28), (38, 6)),
            ((76, 28), (38, 6)),
            ((60, 2), (38, 2)),
        ] {
            let expected = DataType::Decimal128(expected.0, expected.1);
            assert_eq!(stored_decimal(precision, scale), expected);
        }
    }
}
