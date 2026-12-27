//! DataFusion functions that Cube Store registers with other argument or result types.
//!
//! The router chooses the types and workers run the plan, and during an upgrade they can be on
//! different versions. Types that the previous version can't run fail queries on its workers.

use datafusion::arrow::array::{ArrayRef, ArrowNativeTypeOp, AsArray, Int64Array};
use datafusion::arrow::compute::try_binary;
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::common::types::{
    logical_float32, logical_float64, logical_int32, logical_int64, NativeType,
};
use datafusion::error::DataFusionError;
use datafusion::functions::utils::make_scalar_function;
use datafusion::functions::{crypto, math};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{
    Coercion, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion::physical_plan::ColumnarValue;
use std::sync::Arc;

pub fn compat_scalar_udfs() -> impl Iterator<Item = ScalarUDF> {
    let places = |native, default| {
        Coercion::new_implicit(
            TypeSignatureClass::Native(native),
            vec![TypeSignatureClass::Integer],
            default,
        )
    };
    let round_places = places(logical_int32(), NativeType::Int32);
    let trunc_places = places(logical_int64(), NativeType::Int64);
    [
        (math::round(), Some([round_places.clone(), round_places])),
        (math::trunc(), Some([trunc_places.clone(), trunc_places])),
        (math::log(), Some([float32(), float64()])),
        (math::ceil(), None),
        (math::floor(), None),
        (math::isnan(), None),
        (math::iszero(), None),
    ]
    .into_iter()
    .map(|(inner, second_arg)| ScalarUDF::new_from_impl(FloatFunction::new(inner, second_arg)))
    .chain([
        ScalarUDF::new_from_impl(Power::new()),
        ScalarUDF::new_from_impl(Md5 {
            inner: crypto::md5(),
        }),
    ])
}

fn float32() -> Coercion {
    Coercion::new_exact(TypeSignatureClass::Native(logical_float32()))
}

/// Accepts any number.
fn float64() -> Coercion {
    Coercion::new_implicit(
        TypeSignatureClass::Native(logical_float64()),
        vec![TypeSignatureClass::Numeric],
        NativeType::Float64,
    )
}

/// A math function that takes decimals and integers as floats. The scale of a decimal `round` would
/// change when constant folding makes the decimal places a literal. Casts added before that are
/// wrong, and e.g. `least(round(a, 1), b)` then fails to compare its arguments.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FloatFunction {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl FloatFunction {
    /// `second_arg` is optional in calls, and given for a `Float32` and a `Float64` first argument.
    fn new(inner: Arc<ScalarUDF>, second_arg: Option<[Coercion; 2]>) -> Self {
        let mut signatures = Vec::new();
        if let Some([with_float32, with_float64]) = second_arg {
            signatures.push(vec![float32(), with_float32]);
            signatures.push(vec![float64(), with_float64]);
        }
        signatures.push(vec![float32()]);
        signatures.push(vec![float64()]);
        Self {
            inner,
            signature: Signature::one_of(
                signatures
                    .into_iter()
                    .map(TypeSignature::Coercible)
                    .collect(),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for FloatFunction {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        self.inner.inner().return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef, DataFusionError> {
        self.inner.inner().return_field_from_args(args)
    }

    fn is_strict(&self) -> bool {
        self.inner.inner().is_strict()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue, DataFusionError> {
        self.inner.inner().invoke_with_args(args)
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &SimplifyContext,
    ) -> Result<ExprSimplifyResult, DataFusionError> {
        self.inner.inner().simplify(args, info)
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult, DataFusionError> {
        self.inner.inner().preimage(args, lit_expr, info)
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval, DataFusionError> {
        self.inner.inner().evaluate_bounds(input)
    }

    fn output_ordering(
        &self,
        inputs: &[ExprProperties],
    ) -> Result<SortProperties, DataFusionError> {
        self.inner.inner().output_ordering(inputs)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
}

/// `power` that returns integers for integers. DataFusion 55 returns floats, so expressions that
/// use the result have the wrong types in plans of routers on DataFusion 46.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Power {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl Power {
    fn new() -> Self {
        let integer = Coercion::new_implicit(
            TypeSignatureClass::Native(logical_int64()),
            vec![TypeSignatureClass::Integer],
            NativeType::Int64,
        );
        Self {
            inner: math::power(),
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![integer.clone(), integer]),
                    TypeSignature::Coercible(vec![float64(), float64()]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Power {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        if arg_types.iter().all(|t| *t == DataType::Int64) {
            Ok(DataType::Int64)
        } else {
            Ok(DataType::Float64)
        }
    }

    fn is_strict(&self) -> bool {
        self.inner.inner().is_strict()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue, DataFusionError> {
        if *args.return_type() == DataType::Int64 {
            make_scalar_function(integer_power, vec![])(&args.args)
        } else {
            self.inner.inner().invoke_with_args(args)
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
}

fn integer_power(args: &[ArrayRef]) -> Result<ArrayRef, DataFusionError> {
    let result: Int64Array = try_binary(
        args[0].as_primitive::<Int64Type>(),
        args[1].as_primitive::<Int64Type>(),
        |base: i64, exponent: i64| {
            let exponent = u32::try_from(exponent).map_err(|_| {
                ArrowError::ComputeError(format!(
                    "Can't use exponent {exponent} in integer computation, please use Float"
                ))
            })?;
            base.pow_checked(exponent)
        },
    )?;
    Ok(Arc::new(result))
}

/// `md5` that returns `Utf8`. DataFusion returns `Utf8View`, which routers on DataFusion 46 can't
/// put into results.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Md5 {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for Md5 {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Utf8)
    }

    fn is_strict(&self) -> bool {
        self.inner.inner().is_strict()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue, DataFusionError> {
        self.inner
            .inner()
            .invoke_with_args(args)?
            .cast_to(&DataType::Utf8, None)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queryplanner::QueryPlannerImpl;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::ExprSchemable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Argument types of every function call in the optimized plan of `select {expr}`, and the
    /// type of the result.
    async fn plan(expr: &str) -> (Vec<DataType>, DataType) {
        let context = SessionContext::new_with_state(
            QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new()).build(),
        );
        let query = format!(
            "SELECT {expr} FROM (SELECT column1 i, column2::decimal(18, 5) d, column2::float f, \
             column3 s FROM (VALUES (random()::bigint, random(), 'a'), (2, 2.5, 'b')))"
        );
        let plan = context.sql(&query).await.unwrap();
        let plan = plan.into_optimized_plan().unwrap();
        let mut arg_types = Vec::new();
        plan.apply(|node| {
            let inputs = node.inputs();
            let Some(input) = inputs.first() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            node.apply_expressions(|root| {
                root.apply(|e| {
                    if let Expr::ScalarFunction(f) = e {
                        for arg in f.args.iter().filter(|_| f.name() != "random") {
                            arg_types.push(arg.get_type(input.schema().as_ref())?);
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })
        .unwrap();
        (arg_types, plan.schema().field(0).data_type().clone())
    }

    /// These are the only argument types that workers on DataFusion 46 run the functions on.
    /// It casts the decimal places itself.
    #[tokio::test]
    async fn math_functions_take_floats() {
        use DataType::{Boolean, Float32, Float64, Int32, Int64};
        for arg in ["i", "d", "f"] {
            let float = if arg == "f" { Float32 } else { Float64 };
            for (call, second_arg, result) in [
                (format!("round({arg})"), None, float.clone()),
                (format!("round({arg}, 1)"), Some(Int32), float.clone()),
                (format!("trunc({arg})"), None, float.clone()),
                (format!("trunc({arg}, 1)"), Some(Int64), float.clone()),
                (format!("ceil({arg})"), None, float.clone()),
                (format!("floor({arg})"), None, float.clone()),
                (format!("log({arg})"), None, float.clone()),
                (
                    format!("log({arg}, {arg})"),
                    Some(float.clone()),
                    float.clone(),
                ),
                (format!("iszero({arg})"), None, Boolean),
                (format!("isnan({arg})"), None, Boolean),
            ] {
                let args = std::iter::once(float.clone()).chain(second_arg);
                assert_eq!(plan(&call).await, (args.collect(), result), "{call}");
            }
        }
        let floats = vec![Float64, Float64];
        assert_eq!(plan("log(2, d)").await, (floats, Float64));
    }

    #[tokio::test]
    async fn power_of_integers_is_an_integer() {
        use DataType::{Float64, Int64};
        for function in ["power", "pow"] {
            let types = plan(&format!("{function}(i, 2)")).await;
            assert_eq!(types, (vec![Int64, Int64], Int64));
            for args in ["d, 2", "i, 0.5", "d, d"] {
                let types = plan(&format!("{function}({args})")).await;
                assert_eq!(types, (vec![Float64, Float64], Float64), "{args}");
            }
        }
    }

    #[tokio::test]
    async fn md5_returns_utf8() {
        assert_eq!(plan("md5(s)").await, (vec![DataType::Utf8], DataType::Utf8));
    }
}
