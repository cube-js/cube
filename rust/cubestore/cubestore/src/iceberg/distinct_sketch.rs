//! An aggregate function that returns a sketch of the distinct values of a column, in the form
//! that the Iceberg format defines, so other engines can read it and add to it.

use crate::CubeError;
use cubedatasketches::ThetaDataSketch;
use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType,
    ToByteSlice,
};
use datafusion::common::{not_impl_err, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

/// Values that a sketch keeps before it starts to estimate, and the size of each in memory with
/// the free places of a hash table.
const KEPT_VALUES: usize = 4096;
const KEPT_VALUE_SIZE: usize = 16;

pub fn distinct_sketch() -> AggregateUDF {
    AggregateUDF::new_from_impl(DistinctSketch {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DistinctSketch {
    signature: Signature,
}

impl AggregateUDFImpl for DistinctSketch {
    fn name(&self) -> &str {
        "iceberg_distinct_sketch"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [t] if can_sketch(t) => Ok(DataType::Binary),
            _ => not_impl_err!("Distinct values of {arg_types:?} can't be counted"),
        }
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(DistinctSketchAccumulator {
            sketch: ThetaDataSketch::new().map_err(CubeError::from)?,
            values: 0,
        }))
    }
}

#[derive(Debug)]
struct DistinctSketchAccumulator {
    sketch: ThetaDataSketch,
    /// Added so far, by which the size is told.
    values: usize,
}

impl Accumulator for DistinctSketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for column in values {
            self.values += column.len();
            for_each_value(column, |value| self.sketch.add(value))?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.write())))
    }

    fn size(&self) -> usize {
        // One for the values and one for those of other sketches.
        size_of_val(self) + 2 * self.values.min(KEPT_VALUES) * KEPT_VALUE_SIZE
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for sketch in states.iter().flat_map(|s| s.as_binary::<i32>()).flatten() {
            self.values += KEPT_VALUES;
            self.sketch.merge(sketch).map_err(CubeError::from)?;
        }
        Ok(())
    }
}

/// Whether the column has values of its own, and not lists or records of them.
pub fn can_sketch(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            | DataType::Utf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    )
}

/// Calls `add` with the bytes of each value that is not null, in the "single-value serialization"
/// of the Iceberg format. Sketches of other engines hash the same bytes.
fn for_each_value(column: &ArrayRef, mut add: impl FnMut(&[u8])) -> Result<()> {
    match column.data_type() {
        DataType::Boolean => {
            let values = column.as_boolean().iter().flatten();
            values.for_each(|v| add(&[u8::from(v)]))
        }
        DataType::Int32 => add_numbers::<Int32Type>(column, add),
        DataType::Int64 => add_numbers::<Int64Type>(column, add),
        DataType::Float32 => add_numbers::<Float32Type>(column, add),
        DataType::Float64 => add_numbers::<Float64Type>(column, add),
        DataType::Date32 => add_numbers::<Date32Type>(column, add),
        DataType::Time64(TimeUnit::Microsecond) => {
            add_numbers::<Time64MicrosecondType>(column, add)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            add_numbers::<TimestampMicrosecondType>(column, add)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            add_numbers::<TimestampNanosecondType>(column, add)
        }
        DataType::Decimal128(_, _) => {
            let values = column.as_primitive::<Decimal128Type>().iter().flatten();
            values.for_each(|v| add(shortest(&v.to_be_bytes())))
        }
        DataType::Utf8 => {
            let values = column.as_string::<i32>().iter().flatten();
            values.for_each(|v| add(v.as_bytes()))
        }
        DataType::Binary => column.as_binary::<i32>().iter().flatten().for_each(add),
        DataType::LargeBinary => column.as_binary::<i64>().iter().flatten().for_each(add),
        DataType::FixedSizeBinary(_) => {
            let values = column.as_fixed_size_binary().iter().flatten();
            values.for_each(add)
        }
        t => return not_impl_err!("Distinct values of {t} can't be counted"),
    }
    Ok(())
}

/// The format is little-endian, as are all platforms that Cube Store runs on.
fn add_numbers<T: ArrowPrimitiveType>(column: &ArrayRef, mut add: impl FnMut(&[u8])) {
    let values = column.as_primitive::<T>().iter().flatten();
    values.for_each(|v| add(v.to_byte_slice()))
}

/// Cuts the first bytes of a big-endian number that only repeat its sign.
fn shortest(number: &[u8; 16]) -> &[u8] {
    let sign = if number[0] & 0x80 == 0 { 0 } else { 0xff };
    let repeated = number
        .windows(2)
        .take_while(|pair| pair[0] == sign && (pair[1] ^ sign) & 0x80 == 0);
    &number[repeated.count()..]
}

#[cfg(all(test, not(target_os = "windows")))]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        BooleanArray, Decimal128Array, FixedSizeBinaryArray, Int64Array, LargeBinaryArray,
        StringArray, TimestampMicrosecondArray,
    };
    use iceberg::spec::Datum;
    use std::sync::Arc;

    fn values(column: impl Array + 'static) -> Vec<Vec<u8>> {
        let mut all = Vec::new();
        let column = Arc::new(column) as ArrayRef;
        for_each_value(&column, |value| all.push(value.to_vec())).unwrap();
        all
    }

    fn accumulator() -> DistinctSketchAccumulator {
        DistinctSketchAccumulator {
            sketch: ThetaDataSketch::new().unwrap(),
            values: 0,
        }
    }

    #[test]
    fn values_are_written_as_iceberg_does() {
        let bytes = |values: Vec<Datum>| {
            let bytes = values.iter().map(|v| v.to_bytes().unwrap().to_vec());
            bytes.collect::<Vec<_>>()
        };
        assert_eq!(
            values(BooleanArray::from(vec![Some(true), None, Some(false)])),
            bytes(vec![Datum::bool(true), Datum::bool(false)])
        );
        assert_eq!(
            values(Int64Array::from(vec![-2, 300])),
            bytes(vec![Datum::long(-2), Datum::long(300)])
        );
        assert_eq!(
            values(TimestampMicrosecondArray::from(vec![7]).with_timezone("+00:00")),
            bytes(vec![Datum::timestamptz_micros(7)])
        );
        assert_eq!(
            values(StringArray::from(vec!["Oslo", ""])),
            bytes(vec![Datum::string("Oslo"), Datum::string("")])
        );
        assert_eq!(values(LargeBinaryArray::from(vec![&b"ab"[..]])), [b"ab"]);
        let fixed = FixedSizeBinaryArray::try_from_iter([[1u8, 2, 3]].iter()).unwrap();
        assert_eq!(values(fixed), [[1, 2, 3]]);

        let numbers = [
            0,
            1,
            -1,
            127,
            128,
            -128,
            -129,
            255,
            256,
            12345678901234567890,
        ];
        let decimals = Decimal128Array::from(numbers.to_vec())
            .with_precision_and_scale(38, 2)
            .unwrap();
        // The shortest form in two's complement.
        let mut expected: Vec<Vec<u8>> = vec![
            vec![0],
            vec![1],
            vec![0xff],
            vec![0x7f],
            vec![0, 0x80],
            vec![0x80],
            vec![0xff, 0x7f],
            vec![0, 0xff],
            vec![1, 0],
        ];
        let long = 12345678901234567890u64.to_be_bytes();
        expected.push([&[0], &long[..]].concat());
        assert_eq!(values(decimals), expected);
    }

    #[test]
    fn sketches_of_parts_are_merged() {
        let part = |ids: std::ops::Range<i64>| {
            let mut part = accumulator();
            let ids = Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef;
            part.update_batch(&[ids]).unwrap();
            part.state().unwrap().remove(0).to_array().unwrap()
        };
        let count = |parts: Vec<ArrayRef>| {
            let mut all = accumulator();
            for part in parts {
                all.merge_batch(&[part]).unwrap();
            }
            // Asking doesn't change it.
            assert_eq!(all.evaluate().unwrap(), all.evaluate().unwrap());
            all.sketch.cardinality()
        };
        assert_eq!(count(vec![]), 0);
        assert_eq!(count(vec![part(0..0), part(0..10), part(5..15)]), 15);
        let many = count(vec![part(0..60_000), part(40_000..100_000)]);
        assert!((95_000..105_000).contains(&many), "{}", many);
    }
}
