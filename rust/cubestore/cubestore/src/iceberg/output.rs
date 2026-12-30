use crate::queryplanner::numeric_ops::decimals_to_text;
use crate::CubeError;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, FixedSizeBinaryArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::json::writer::make_encoder;
use datafusion::arrow::json::EncoderOptions;
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;

const FIXED_KEY: &str = "cubestore.iceberg.fixed";

/// Brings query results to the types Cube Store returns to clients. Iceberg has more of them:
/// dates become timestamps, UUIDs and times become strings, nested values become JSON.
pub struct OutputTypes {
    schema: SchemaRef,
}

impl OutputTypes {
    pub fn new(input: &Schema) -> Self {
        let fields = input
            .fields()
            .iter()
            .map(|f| {
                let to = if is_fixed(f) {
                    DataType::Binary
                } else {
                    output_type(f.data_type())
                };
                Field::new(f.name(), to, f.is_nullable())
            })
            .collect::<Vec<_>>();
        Self {
            schema: Arc::new(Schema::new(fields)),
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch, CubeError> {
        let columns = batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .zip(self.schema.fields())
            .map(|((from, column), to)| convert_column(from, column, to.data_type()))
            .collect::<Result<Vec<_>, _>>()?;
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &options,
        )?)
    }
}

/// Marks columns of the type `fixed`, whose values look like UUIDs when they have 16 bytes. The
/// mark is on these because results of functions lose it, and UUIDs are far more common.
pub fn mark_fixed(field: Field) -> Field {
    field.with_metadata([(FIXED_KEY.to_string(), "true".to_string())].into())
}

pub fn is_fixed(field: &Field) -> bool {
    field.metadata().contains_key(FIXED_KEY)
}

fn is_nested(t: &DataType) -> bool {
    matches!(
        t,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
    )
}

fn output_type(t: &DataType) -> DataType {
    match t {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Interval(_)
        | DataType::Duration(_)
        | DataType::LargeUtf8
        | DataType::Utf8View => DataType::Utf8,
        // See `mark_fixed` for the other type of this size.
        DataType::FixedSizeBinary(16) => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            DataType::Binary
        }
        DataType::Int8 | DataType::UInt8 => DataType::Int64,
        DataType::Float16 => DataType::Float64,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Decimal256(_, _) => DataType::Utf8,
        DataType::Dictionary(_, value) => output_type(value),
        t if is_nested(t) => DataType::Utf8,
        t => t.clone(),
    }
}

fn convert_column(from: &Field, column: &ArrayRef, to: &DataType) -> Result<ArrayRef, CubeError> {
    if column.data_type() == to {
        return Ok(column.clone());
    }
    if is_nested(column.data_type()) {
        return to_json(from, column);
    }
    match column.data_type() {
        DataType::FixedSizeBinary(16) if *to == DataType::Utf8 => uuids_to_strings(column),
        // A direct cast to a timestamp without a zone keeps UTC, which is what Iceberg stores.
        DataType::Timestamp(unit, Some(_)) => {
            let utc = cast(column, &DataType::Timestamp(*unit, Some("+00:00".into())))?;
            Ok(cast(&utc, to)?)
        }
        DataType::Decimal256(_, _) => Ok(Arc::new(decimals_to_text(column.as_primitive()))),
        _ => Ok(cast(column, to)?),
    }
}

fn uuids_to_strings(column: &ArrayRef) -> Result<ArrayRef, CubeError> {
    let values = column
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| CubeError::internal("Expected a fixed size binary array".to_string()))?;
    let mut builder = StringBuilder::new();
    for value in values.iter() {
        match value {
            Some(bytes) => builder.append_value(
                uuid::Uuid::from_slice(bytes)
                    .map_err(|e| CubeError::internal(format!("Invalid UUID: {}", e)))?
                    .to_string(),
            ),
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn to_json(field: &Field, column: &ArrayRef) -> Result<ArrayRef, CubeError> {
    let field = Arc::new(field.clone());
    let options = EncoderOptions::default().with_explicit_nulls(true);
    let mut encoder = make_encoder(&field, column.as_ref(), &options)?;
    let mut builder = StringBuilder::new();
    let mut buffer = Vec::new();
    for row in 0..column.len() {
        if column.is_null(row) {
            builder.append_null();
            continue;
        }
        buffer.clear();
        encoder.encode(row, &mut buffer);
        builder.append_value(
            std::str::from_utf8(&buffer)
                .map_err(|e| CubeError::internal(format!("Invalid JSON encoding: {}", e)))?,
        );
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        AsArray, Date32Array, Int32Array, ListArray, StructArray, TimestampMicrosecondArray,
    };
    use datafusion::arrow::datatypes::{Int32Type, TimestampMicrosecondType};

    fn convert_one(array: ArrayRef) -> ArrayRef {
        let schema = Schema::new(vec![Field::new("c", array.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![array]).unwrap();
        OutputTypes::new(&schema)
            .convert(&batch)
            .unwrap()
            .column(0)
            .clone()
    }

    #[test]
    fn dates_and_zoned_timestamps_become_timestamps() {
        let day = 24 * 60 * 60 * 1_000_000;
        let dates = convert_one(Arc::new(Date32Array::from(vec![Some(1), None])));
        let dates = dates.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(dates.iter().collect::<Vec<_>>(), vec![Some(day), None]);

        for zone in ["+00:00", "+05:00"] {
            let zoned = TimestampMicrosecondArray::from(vec![42]).with_timezone(zone);
            let converted = convert_one(Arc::new(zoned));
            assert_eq!(
                converted.data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None)
            );
            assert_eq!(
                converted
                    .as_primitive::<TimestampMicrosecondType>()
                    .value(0),
                42
            );
        }
    }

    #[test]
    fn uuids_become_strings() {
        let id = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let bytes = uuid::Uuid::parse_str(id).unwrap();
        let array = FixedSizeBinaryArray::try_from_iter([bytes.as_bytes()].into_iter()).unwrap();
        let array: ArrayRef = Arc::new(array);
        assert_eq!(convert_one(array.clone()).as_string::<i32>().value(0), id);

        // The same bytes in a column of the type `fixed(16)`.
        let fixed = mark_fixed(Field::new("c", array.data_type().clone(), true));
        let schema = Schema::new(vec![fixed]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![array]).unwrap();
        let converted = OutputTypes::new(&schema).convert(&batch).unwrap();
        assert_eq!(
            converted.column(0).as_binary::<i32>().value(0),
            bytes.as_bytes()
        );
    }

    #[test]
    fn nested_values_become_json() {
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            None,
        ]);
        let json = convert_one(Arc::new(list));
        assert_eq!(json.as_string::<i32>().value(0), "[1,null]");
        assert!(json.is_null(1));

        let record = StructArray::from(vec![(
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![Some(7), None])) as ArrayRef,
        )]);
        let json = convert_one(Arc::new(record));
        let json = json.as_string::<i32>();
        assert_eq!(
            (json.value(0), json.value(1)),
            ("{\"a\":7}", "{\"a\":null}")
        );
    }
}
