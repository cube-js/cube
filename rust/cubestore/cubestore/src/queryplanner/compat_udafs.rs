//! Aggregate functions that keep the partial state of DataFusion 46. During an upgrade or a
//! rollback, workers on different versions merge each other's states.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, FieldRef, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION,
};
use datafusion::common::ScalarValue;
use datafusion::error::DataFusionError;
use datafusion::functions_aggregate::{approx_median, approx_percentile_cont, average};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator,
    ReversedUDAF, Signature,
};

pub fn compat_aggregate_udfs() -> impl Iterator<Item = AggregateUDF> {
    [
        (average::avg_udaf(), OldState::DecimalSum),
        (approx_median::approx_median_udaf(), OldState::DigestCount),
    ]
    .into_iter()
    .map(|(inner, old_state)| AggregateUDF::new_from_impl(CompatAggregate { inner, old_state }))
    .chain([compat_approx_percentile_cont()])
}

pub fn compat_approx_percentile_cont() -> AggregateUDF {
    AggregateUDF::new_from_impl(CompatAggregate {
        inner: approx_percentile_cont::approx_percentile_cont_udaf(),
        old_state: OldState::DigestCount,
    })
}

/// The state field whose type changed after DataFusion 46.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum OldState {
    /// `avg` of a decimal kept the sum in the type of its argument, now it's wider.
    DecimalSum,
    /// The count of a t-digest was an integer, now it's a float.
    DigestCount,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CompatAggregate {
    inner: Arc<AggregateUDF>,
    old_state: OldState,
}

impl CompatAggregate {
    fn state_types(&self, args: &AccumulatorArgs) -> Result<StateTypes, DataFusionError> {
        let state_args = || StateFieldsArgs {
            name: args.name,
            input_fields: args.expr_fields,
            return_field: args.return_field.clone(),
            ordering_fields: &[],
            is_distinct: args.is_distinct,
        };
        let types = |fields: Vec<FieldRef>| fields.iter().map(|f| f.data_type().clone()).collect();
        Ok(StateTypes {
            old: types(self.state_fields(state_args())?),
            new: types(self.inner.inner().state_fields(state_args())?),
        })
    }
}

impl AggregateUDFImpl for CompatAggregate {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        self.inner.inner().return_type(arg_types)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>, DataFusionError> {
        let is_distinct = args.is_distinct;
        let input_type = args.input_fields[0].data_type().clone();
        let mut fields = self.inner.inner().state_fields(args)?;
        let old_type = match self.old_state {
            OldState::DecimalSum if !is_distinct && input_type.is_decimal() => {
                fields.get_mut(1).map(|f| (f, input_type))
            }
            OldState::DecimalSum => None,
            OldState::DigestCount => fields.get_mut(2).map(|f| (f, DataType::UInt64)),
        };
        if let Some((field, old_type)) = old_type {
            *field = Arc::new(field.as_ref().clone().with_data_type(old_type));
        }
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>, DataFusionError> {
        let types = self.state_types(&args)?;
        let inner = self.inner.inner().accumulator(args)?;
        Ok(if types.old == types.new {
            inner
        } else {
            Box::new(CompatAccumulator { inner, types })
        })
    }

    /// Window functions don't exchange states.
    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>, DataFusionError> {
        self.inner.inner().create_sliding_accumulator(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.inner().groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>, DataFusionError> {
        let types = self.state_types(&args)?;
        let inner = self.inner.inner().create_groups_accumulator(args)?;
        Ok(if types.old == types.new {
            inner
        } else {
            Box::new(CompatGroupsAccumulator { inner, types })
        })
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        self.inner.inner().reverse_expr()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
}

#[derive(Debug)]
struct StateTypes {
    old: Vec<DataType>,
    new: Vec<DataType>,
}

impl StateTypes {
    fn to_old(&self, state: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, DataFusionError> {
        convert(&state, &self.old)
    }

    fn to_new(&self, state: &[ArrayRef]) -> Result<Vec<ArrayRef>, DataFusionError> {
        convert(state, &self.new)
    }
}

fn convert(state: &[ArrayRef], types: &[DataType]) -> Result<Vec<ArrayRef>, DataFusionError> {
    state
        .iter()
        .zip(types)
        .map(|(array, to)| {
            if array.data_type() == to {
                return Ok(array.clone());
            }
            let cast = |to: &DataType| {
                let options = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                cast_with_options(array, to, &options)
            };
            // A sum can have more digits than its type, so only the maximum precision is checked.
            Ok(match to {
                DataType::Decimal128(precision, scale) => Arc::new(
                    cast(&DataType::Decimal128(DECIMAL128_MAX_PRECISION, *scale))?
                        .as_primitive::<Decimal128Type>()
                        .clone()
                        .with_precision_and_scale(*precision, *scale)?,
                ),
                DataType::Decimal256(precision, scale) => Arc::new(
                    cast(&DataType::Decimal256(DECIMAL256_MAX_PRECISION, *scale))?
                        .as_primitive::<Decimal256Type>()
                        .clone()
                        .with_precision_and_scale(*precision, *scale)?,
                ),
                to => cast(to)?,
            })
        })
        .collect()
}

#[derive(Debug)]
struct CompatAccumulator {
    inner: Box<dyn Accumulator>,
    types: StateTypes,
}

impl Accumulator for CompatAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), DataFusionError> {
        self.inner.update_batch(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue, DataFusionError> {
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, DataFusionError> {
        let state = self
            .inner
            .state()?
            .iter()
            .map(|value| value.to_array())
            .collect::<Result<Vec<_>, _>>()?;
        self.types
            .to_old(state)?
            .iter()
            .map(|array| ScalarValue::try_from_array(array, 0))
            .collect()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), DataFusionError> {
        self.inner.merge_batch(&self.types.to_new(states)?)
    }
}

struct CompatGroupsAccumulator {
    inner: Box<dyn GroupsAccumulator>,
    types: StateTypes,
}

impl GroupsAccumulator for CompatGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<(), DataFusionError> {
        self.inner
            .update_batch(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef, DataFusionError> {
        self.inner.evaluate(emit_to)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>, DataFusionError> {
        let state = self.inner.state(emit_to)?;
        self.types.to_old(state)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<(), DataFusionError> {
        self.inner
            .merge_batch(&self.types.to_new(values)?, group_indices, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>, DataFusionError> {
        let state = self.inner.convert_to_state(values, opt_filter)?;
        self.types.to_old(state)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, Float64Array};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::expressions::{col, lit};
    use itertools::Itertools;

    /// Merges the states of two workers, checking that they have the types of DataFusion 46.
    fn merged(name: &str, values: ArrayRef, old_types: &[DataType]) -> ScalarValue {
        let function = compat_aggregate_udfs().find(|f| f.name() == name).unwrap();
        let schema = Schema::new(vec![Field::new("a", values.data_type().clone(), true)]);
        let mut exprs = vec![col("a", &schema).unwrap()];
        if name == "approx_percentile_cont" {
            exprs.push(lit(0.5));
        }
        let expr_fields = exprs
            .iter()
            .map(|e| e.return_field(&schema).unwrap())
            .collect_vec();
        let args = || AccumulatorArgs {
            return_field: function.return_field(&expr_fields).unwrap(),
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name,
            is_distinct: false,
            exprs: &exprs,
            expr_fields: &expr_fields,
        };
        let values = [values];

        let mut worker = function.accumulator(args()).unwrap();
        worker.update_batch(&values).unwrap();
        let state = worker
            .state()
            .unwrap()
            .iter()
            .map(|v| v.to_array_of_size(1).unwrap())
            .collect_vec();
        let types = |state: &[ArrayRef]| state.iter().map(|a| a.data_type().clone()).collect_vec();
        assert_eq!(&types(&state)[..old_types.len()], old_types);

        let mut last = function.accumulator(args()).unwrap();
        last.merge_batch(&state).unwrap();
        last.merge_batch(&state).unwrap();
        let result = last.evaluate().unwrap();

        if function.groups_accumulator_supported(args()) {
            let groups = vec![0; values[0].len()];
            let mut worker = function.create_groups_accumulator(args()).unwrap();
            worker.update_batch(&values, &groups, None, 1).unwrap();
            let grouped_state = worker.state(EmitTo::All).unwrap();
            assert_eq!(types(&grouped_state), old_types);
            let rows = worker.convert_to_state(&values, None).unwrap();
            assert_eq!(types(&rows), old_types);

            let mut last = function.create_groups_accumulator(args()).unwrap();
            last.merge_batch(&grouped_state, &[0], 1).unwrap();
            last.merge_batch(&rows, &groups, 1).unwrap();
            let grouped = last.evaluate(EmitTo::All).unwrap();
            assert_eq!(ScalarValue::try_from_array(&grouped, 0).unwrap(), result);
        }
        result
    }

    #[test]
    fn avg_of_decimals_keeps_the_old_state() {
        for precision in [18, 28, 38] {
            let values = Decimal128Array::from(vec![Some(100_000), None, Some(300_000)])
                .with_precision_and_scale(precision, 5)
                .unwrap();
            let old_types = [DataType::UInt64, DataType::Decimal128(precision, 5)];
            let result = merged("avg", Arc::new(values), &old_types);
            assert_eq!(result.cast_to(&DataType::Float64).unwrap(), 2.0.into());
        }
    }

    #[test]
    fn percentiles_keep_the_old_state() {
        use DataType::{Float64, UInt64};
        for name in ["approx_percentile_cont", "approx_median"] {
            let values = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0]));
            let result = merged(name, values, &[UInt64, Float64, UInt64, Float64, Float64]);
            assert_eq!(result, 2.0.into());
        }
    }
}
