use chrono::prelude::*;
use comfy_table::{Cell, Table};
use datafusion::arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
        Float16Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
        IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeStringArray,
        ListArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
        UInt8Array,
    },
    datatypes::{DataType, IntervalDayTime, IntervalMonthDayNano, IntervalUnit, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use rust_decimal::prelude::*;
use serde::{Serialize, Serializer};
use std::fmt::{self, Debug};

use super::{ColumnFlags, ColumnType};
use crate::CubeError;

#[derive(Clone, Debug, Serialize)]
pub struct Column {
    name: String,
    column_type: ColumnType,
    #[serde(skip_serializing)]
    column_flags: ColumnFlags,
}

impl Column {
    pub fn new(name: String, column_type: ColumnType, column_flags: ColumnFlags) -> Column {
        Column {
            name,
            column_type,
            column_flags,
        }
    }

    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    pub fn get_type(&self) -> ColumnType {
        self.column_type.clone()
    }

    pub fn get_flags(&self) -> ColumnFlags {
        self.column_flags
    }
}

#[derive(Debug, Serialize)]
pub struct Row {
    values: Vec<TableValue>,
}

impl Row {
    pub fn new(values: Vec<TableValue>) -> Row {
        Row { values }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn values(&self) -> &Vec<TableValue> {
        &self.values
    }

    pub fn to_values(self) -> Vec<TableValue> {
        self.values
    }

    pub fn push(&mut self, val: TableValue) {
        self.values.push(val);
    }
}

// Type aliases for compatibility - actual implementations are in pg-srv
pub type IntervalValue = pg_srv::IntervalValue;
pub type TimestampValue = pg_srv::TimestampValue;

#[derive(Debug)]
pub enum TableValue {
    Null,
    String(String),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Boolean(bool),
    Float32(f32),
    Float64(f64),
    List(ListValue),
    Decimal128(Decimal128Value),
    Date(NaiveDate),
    Timestamp(TimestampValue),
    Interval(IntervalValue),
}

impl Serialize for TableValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match *self {
            TableValue::Null => serializer.serialize_none(),
            TableValue::Boolean(val) => serializer.serialize_bool(val),
            TableValue::String(ref val) => serializer.serialize_str(val),
            TableValue::Int16(val) => serializer.collect_str(&val),
            TableValue::Int32(val) => serializer.collect_str(&val),
            TableValue::Int64(val) => serializer.collect_str(&val),
            TableValue::Float32(val) => serializer.collect_str(&val),
            TableValue::Float64(val) => serializer.collect_str(&val),
            TableValue::Decimal128(ref val) => serializer.collect_str(val),
            TableValue::Timestamp(ref val) => serializer.collect_str(val),
            TableValue::Interval(ref val) => serializer.collect_str(val),
            TableValue::Date(ref val) => serializer.collect_str(val),
            TableValue::List(ref val) => {
                serializer.serialize_str(&val.try_to_string().map_err(serde::ser::Error::custom)?)
            }
        }
    }
}

impl TableValue {
    pub fn try_to_string(&self) -> Result<String, CubeError> {
        Ok(match self {
            TableValue::Null => "NULL".to_string(),
            TableValue::String(v) => v.clone(),
            TableValue::Int16(v) => v.to_string(),
            TableValue::Int32(v) => v.to_string(),
            TableValue::Int64(v) => v.to_string(),
            TableValue::Boolean(v) => v.to_string(),
            TableValue::Float32(v) => v.to_string(),
            TableValue::Float64(v) => v.to_string(),
            TableValue::Date(v) => v.to_string(),
            TableValue::Timestamp(v) => v.to_string(),
            TableValue::Decimal128(v) => v.to_string(),
            TableValue::Interval(v) => v.to_string(),
            TableValue::List(v) => v.try_to_string()?,
        })
    }
}

#[derive(Debug)]
pub struct DataFrame {
    columns: Vec<Column>,
    data: Vec<Row>,
}

impl DataFrame {
    pub fn new(columns: Vec<Column>, data: Vec<Row>) -> DataFrame {
        DataFrame { columns, data }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn get_columns(&self) -> &Vec<Column> {
        &self.columns
    }

    pub fn get_rows(&self) -> &Vec<Row> {
        &self.data
    }

    pub fn to_rows(self) -> Vec<Row> {
        self.data
    }

    pub fn mut_rows(&mut self) -> &mut Vec<Row> {
        &mut self.data
    }

    pub fn into_rows(self) -> Vec<Row> {
        self.data
    }

    pub fn print(&self) -> Result<String, CubeError> {
        let mut table = Table::new();
        table.load_preset("||--+-++|    ++++++");

        let mut header = vec![];
        for column in self.get_columns() {
            header.push(Cell::new(&column.get_name()));
        }
        table.set_header(header);

        for row in self.get_rows().iter() {
            let mut table_row = vec![];

            for value in row.values().iter() {
                table_row.push(value.try_to_string()?);
            }

            table.add_row(table_row);
        }

        Ok(table.trim_fmt())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Decimal128Value {
    n: i128,
    // number of digits after .
    scale: usize,
}

impl Decimal128Value {
    pub fn new(n: i128, scale: usize) -> Self {
        Self { n, scale }
    }

    /// Arrow allows a negative decimal scale; Postgres NUMERIC (and this type) do not
    pub fn scale_from_arrow(scale: i8) -> Result<usize, CubeError> {
        <usize as std::convert::TryFrom<i8>>::try_from(scale).map_err(|_| {
            CubeError::internal(format!("Unsupported negative decimal scale: {}", scale))
        })
    }

    pub fn as_decimal(&self) -> Result<Decimal, CubeError> {
        Ok(Decimal::try_from_i128_with_scale(
            self.n,
            self.scale as u32,
        )?)
    }
}

impl fmt::Display for Decimal128Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Parts are written one by one: format_args! padding is ~2x slower on this hot path
        const ZEROS: &str = "0000000000000000000000000000000000000000";

        let mut buf = itoa::Buffer::new();
        let digits = buf.format(self.n.unsigned_abs());

        if self.n < 0 {
            f.write_str("-")?;
        }

        if digits.len() > self.scale {
            let (whole, fraction) = digits.split_at(digits.len() - self.scale);
            f.write_str(whole)?;
            if !fraction.is_empty() {
                f.write_str(".")?;
                f.write_str(fraction)?;
            }
            Ok(())
        } else {
            let padding = self.scale - digits.len();
            f.write_str("0.")?;
            for _ in 0..padding / ZEROS.len() {
                f.write_str(ZEROS)?;
            }
            f.write_str(&ZEROS[..padding % ZEROS.len()])?;
            f.write_str(digits)
        }
    }
}

#[repr(transparent)]
#[derive(Debug, Clone)]
pub struct ListValue {
    pub v: ArrayRef,
}

impl ListValue {
    pub fn new(v: ArrayRef) -> Self {
        Self { v }
    }

    /// Fallible on purpose: a panic here takes down the whole process, see #13030
    pub fn try_to_string(&self) -> Result<String, CubeError> {
        let mut values: Vec<String> = Vec::with_capacity(self.v.len());

        macro_rules! write_native_array_as_text {
            ($ARRAY:expr, $ARRAY_TYPE: ident) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..$ARRAY.len() {
                    if arr.is_null(i) {
                        values.push("NULL".to_string());
                    } else {
                        values.push(arr.value(i).to_string());
                    }
                }
            }};
        }

        match self.v.data_type() {
            DataType::Float16 => write_native_array_as_text!(self.v, Float16Array),
            DataType::Float32 => write_native_array_as_text!(self.v, Float32Array),
            DataType::Float64 => write_native_array_as_text!(self.v, Float64Array),
            DataType::Int8 => write_native_array_as_text!(self.v, Int8Array),
            DataType::Int16 => write_native_array_as_text!(self.v, Int16Array),
            DataType::Int32 => write_native_array_as_text!(self.v, Int32Array),
            DataType::Int64 => write_native_array_as_text!(self.v, Int64Array),
            DataType::UInt8 => write_native_array_as_text!(self.v, UInt8Array),
            DataType::UInt16 => write_native_array_as_text!(self.v, UInt16Array),
            DataType::UInt32 => write_native_array_as_text!(self.v, UInt32Array),
            DataType::UInt64 => write_native_array_as_text!(self.v, UInt64Array),
            DataType::Boolean => write_native_array_as_text!(self.v, BooleanArray),
            DataType::Utf8 => write_native_array_as_text!(self.v, StringArray),
            DataType::LargeUtf8 => write_native_array_as_text!(self.v, LargeStringArray),
            DataType::Timestamp(_, _) => {
                for value in timestamp_values(&self.v)? {
                    values.push(match value {
                        Some(value) => value.to_string(),
                        None => "NULL".to_string(),
                    });
                }
            }
            DataType::Interval(_) => {
                for value in interval_values(&self.v)? {
                    values.push(match value {
                        // Quoted like Postgres does for elements with spaces
                        Some(value) => format!("\"{}\"", value),
                        None => "NULL".to_string(),
                    });
                }
            }
            DataType::Date32 | DataType::Date64 => {
                for value in date_values(&self.v)? {
                    values.push(match value {
                        Some(value) => value.to_string(),
                        None => "NULL".to_string(),
                    });
                }
            }
            DataType::Decimal128(_, _) => {
                for value in decimal_values(&self.v)? {
                    values.push(match value {
                        Some(value) => value.to_string(),
                        None => "NULL".to_string(),
                    });
                }
            }
            DataType::Binary => {
                let arr = self.v.as_any().downcast_ref::<BinaryArray>().unwrap();
                for i in 0..arr.len() {
                    values.push(if arr.is_null(i) {
                        "NULL".to_string()
                    } else {
                        bytea_hex(arr.value(i))
                    });
                }
            }
            // Not `is_null`: a null array has no validity buffer to ask
            DataType::Null => values.resize(self.v.len(), "NULL".to_string()),
            dt @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)) => {
                return Err(nested_list_error(dt))
            }
            dt => {
                return Err(CubeError::unsupported(format!(
                    "Unsupported list element type: {}",
                    dt
                )))
            }
        }

        Ok("{".to_string() + &values.join(",") + "}")
    }
}

macro_rules! convert_array_cast_native {
    ($V: expr, (Vec<u8>)) => {{
        $V.to_vec()
    }};
    ($V: expr, $T: ty) => {{
        $V as $T
    }};
}

macro_rules! convert_array {
    ($ARRAY:expr, $NUM_ROWS:expr, $ROWS:expr, $ARRAY_TYPE: ident, $TABLE_TYPE: ident, $NATIVE: tt) => {{
        let a = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();
        for i in 0..$NUM_ROWS {
            $ROWS[i].push(if a.is_null(i) {
                TableValue::Null
            } else {
                TableValue::$TABLE_TYPE(convert_array_cast_native!(a.value(i), $NATIVE))
            });
        }
    }};
}

pub fn arrow_to_column_type(arrow_type: DataType) -> Result<ColumnType, CubeError> {
    match arrow_type {
        DataType::Binary => Ok(ColumnType::Blob),
        DataType::Utf8 | DataType::LargeUtf8 => Ok(ColumnType::String),
        DataType::Date32 => Ok(ColumnType::Date(false)),
        DataType::Date64 => Ok(ColumnType::Date(true)),
        DataType::Timestamp(_, _) => Ok(ColumnType::Timestamp),
        DataType::Interval(unit) => Ok(ColumnType::Interval(unit)),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Ok(ColumnType::Double),
        DataType::Boolean => Ok(ColumnType::Boolean),
        DataType::List(field) => match field.data_type() {
            dt @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)) => {
                Err(nested_list_error(dt))
            }
            _ => Ok(ColumnType::List(field)),
        },
        DataType::Int32 | DataType::UInt32 => Ok(ColumnType::Int32),
        DataType::Decimal128(_, _) => Ok(ColumnType::Int32),
        DataType::Int8
        | DataType::Int16
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt64 => Ok(ColumnType::Int64),
        DataType::Null => Ok(ColumnType::String),
        x => Err(CubeError::unsupported(format!("unsupported type {:?}", x))),
    }
}

pub(crate) fn interval_year_month_value(months: i32) -> IntervalValue {
    IntervalValue::new(months, 0, 0, 0, 0, 0)
}

pub(crate) fn interval_day_time_value(value: IntervalDayTime) -> IntervalValue {
    let days: i32 = value.days;
    let milliseconds_part: i32 = value.milliseconds;

    let secs = milliseconds_part / 1000;
    let milliseconds_remainder = milliseconds_part % 1000;
    let mins = secs / 60;
    let hours = mins / 60;

    let secs = secs - (mins * 60);
    let mins = mins - (hours * 60);

    IntervalValue::new(0, days, hours, mins, secs, milliseconds_remainder * 1000)
}

pub(crate) fn interval_month_day_nano_value(value: IntervalMonthDayNano) -> IntervalValue {
    let months: i32 = value.months;
    let days: i32 = value.days;
    let nanoseconds_part: i64 = value.nanoseconds;

    let secs = nanoseconds_part / 1_000_000_000;
    let secs_nano_fraction = (nanoseconds_part % 1_000_000_000) as i32;

    let mins = secs / 60;
    let hours = mins / 60;

    let secs = secs - (mins * 60);
    let mins = mins - (hours * 60);

    let whole_usecs = secs_nano_fraction / 1000;
    let nanos_remainder = secs_nano_fraction % 1000;

    // Postgres supposedly believes in rounding to even.  Supposedly because they
    // might also mix up fractional seconds with base-2 floating point, affecting
    // microsecond rounding.
    let usecs: i32 = if secs_nano_fraction < 0 {
        whole_usecs - (nanos_remainder - (whole_usecs & 1) < -500) as i32
    } else {
        whole_usecs + (nanos_remainder + (whole_usecs & 1) > 500) as i32
    };

    IntervalValue::new(months, days, hours as i32, mins as i32, secs as i32, usecs)
}

/// Values of a timestamp array of any unit, in the nanoseconds `TimestampValue` holds
pub(crate) fn timestamp_values(array: &ArrayRef) -> Result<Vec<Option<TimestampValue>>, CubeError> {
    macro_rules! collect {
        ($ARRAY_TYPE:ident, $NANOS_PER_UNIT:expr, $TZ:expr) => {{
            let a = array.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();
            Ok((0..a.len())
                .map(|i| {
                    (!a.is_null(i)).then(|| {
                        TimestampValue::new(
                            // Saturating: a wrapped value would be a silently wrong date
                            a.value(i).saturating_mul($NANOS_PER_UNIT),
                            $TZ.as_deref().map(str::to_string),
                        )
                    })
                })
                .collect())
        }};
    }

    match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, tz) => {
            collect!(TimestampSecondArray, 1_000_000_000_i64, tz)
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            collect!(TimestampMillisecondArray, 1_000_000_i64, tz)
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            collect!(TimestampMicrosecondArray, 1000_i64, tz)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            collect!(TimestampNanosecondArray, 1_i64, tz)
        }
        dt => Err(CubeError::internal(format!(
            "Unable to read {} as timestamps",
            dt
        ))),
    }
}

/// Values of a `Date32` or `Date64` array
pub(crate) fn date_values(array: &ArrayRef) -> Result<Vec<Option<NaiveDate>>, CubeError> {
    macro_rules! collect {
        ($ARRAY_TYPE:ident) => {{
            let a = array.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();
            (0..a.len())
                .map(|i| {
                    if a.is_null(i) {
                        return Ok(None);
                    }
                    a.value_as_date(i).map(Some).ok_or_else(|| {
                        CubeError::internal(format!("Date is out of range: {}", a.value(i)))
                    })
                })
                .collect()
        }};
    }

    match array.data_type() {
        DataType::Date32 => collect!(Date32Array),
        DataType::Date64 => collect!(Date64Array),
        dt => Err(CubeError::internal(format!(
            "Unable to read {} as dates",
            dt
        ))),
    }
}

/// Values of a `Decimal128` array
pub(crate) fn decimal_values(array: &ArrayRef) -> Result<Vec<Option<Decimal128Value>>, CubeError> {
    match array.data_type() {
        DataType::Decimal128(_, scale) => {
            let scale = Decimal128Value::scale_from_arrow(*scale)?;
            let a = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Ok((0..a.len())
                .map(|i| (!a.is_null(i)).then(|| Decimal128Value::new(a.value(i), scale)))
                .collect())
        }
        dt => Err(CubeError::internal(format!(
            "Unable to read {} as decimals",
            dt
        ))),
    }
}

/// `\x` followed by the bytes in hex, the Postgres `bytea` output format
pub(crate) fn bytea_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for byte in bytes {
        // Writing to a `String` cannot fail
        let _ = write!(out, "{:02x}", byte);
    }
    out
}

/// There are no plans to support lists of lists; they are rejected everywhere a list is typed
/// or serialized.
pub(crate) fn nested_list_error(element_type: &DataType) -> CubeError {
    CubeError::unsupported(format!(
        "Nested lists are not supported: List of {}",
        element_type
    ))
}

/// Values of an interval array of any unit
pub(crate) fn interval_values(array: &ArrayRef) -> Result<Vec<Option<IntervalValue>>, CubeError> {
    macro_rules! collect {
        ($ARRAY_TYPE:ident, $CONVERT:ident) => {{
            let a = array.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();
            Ok((0..a.len())
                .map(|i| (!a.is_null(i)).then(|| $CONVERT(a.value(i))))
                .collect())
        }};
    }

    match array.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => {
            collect!(IntervalYearMonthArray, interval_year_month_value)
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            collect!(IntervalDayTimeArray, interval_day_time_value)
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            collect!(IntervalMonthDayNanoArray, interval_month_day_nano_value)
        }
        dt => Err(CubeError::internal(format!(
            "Unable to read {} as intervals",
            dt
        ))),
    }
}

pub fn batches_to_dataframe(
    schema: &Schema,
    batches: Vec<RecordBatch>,
) -> Result<DataFrame, CubeError> {
    let mut cols = Vec::with_capacity(schema.fields().len());
    let mut all_rows = vec![];

    for field in schema.fields().iter() {
        cols.push(Column::new(
            field.name().clone(),
            arrow_to_column_type(field.data_type().clone())?,
            ColumnFlags::empty(),
        ));
    }

    for batch in batches.into_iter() {
        if batch.num_rows() == 0 {
            continue;
        }

        let mut rows = Vec::with_capacity(batch.num_rows());

        for _ in 0..batch.num_rows() {
            rows.push(Row::new(Vec::with_capacity(batch.num_columns())));
        }

        for column_index in 0..batch.num_columns() {
            let array = batch.column(column_index);
            let num_rows = batch.num_rows();
            match array.data_type() {
                DataType::UInt16 => convert_array!(array, num_rows, rows, UInt16Array, Int16, i16),
                DataType::Int16 => convert_array!(array, num_rows, rows, Int16Array, Int16, i16),
                DataType::UInt32 => convert_array!(array, num_rows, rows, UInt32Array, Int32, i32),
                DataType::Int32 => convert_array!(array, num_rows, rows, Int32Array, Int32, i32),
                DataType::UInt64 => convert_array!(array, num_rows, rows, UInt64Array, Int64, i64),
                DataType::Int64 => convert_array!(array, num_rows, rows, Int64Array, Int64, i64),
                DataType::Boolean => {
                    convert_array!(array, num_rows, rows, BooleanArray, Boolean, bool)
                }
                DataType::Float32 => {
                    convert_array!(array, num_rows, rows, Float32Array, Float32, f32)
                }
                DataType::Float64 => {
                    convert_array!(array, num_rows, rows, Float64Array, Float64, f64)
                }
                DataType::Utf8 => {
                    let a = array.as_any().downcast_ref::<StringArray>().unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::String(a.value(i).to_string())
                        });
                    }
                }
                DataType::Date32 => {
                    let a = array.as_any().downcast_ref::<Date32Array>().unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Date(a.value_as_date(i).expect(
                                "value_as_date must return Option with NaiveDate for Date32Array",
                            ))
                        });
                    }
                }
                DataType::Date64 => {
                    let a = array.as_any().downcast_ref::<Date64Array>().unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Date(a.value_as_date(i).expect(
                                "value_as_date must return Option with NaiveDate for Date64Array",
                            ))
                        });
                    }
                }
                DataType::Timestamp(TimeUnit::Second, tz) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Timestamp(TimestampValue::new(
                                a.value(i) * 1_000_000_000_i64,
                                tz.as_deref().map(str::to_string),
                            ))
                        });
                    }
                }
                DataType::Timestamp(TimeUnit::Millisecond, tz) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Timestamp(TimestampValue::new(
                                a.value(i) * 1_000_000_i64,
                                tz.as_deref().map(str::to_string),
                            ))
                        });
                    }
                }
                DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Timestamp(TimestampValue::new(
                                a.value(i) * 1000_i64,
                                tz.as_deref().map(str::to_string),
                            ))
                        });
                    }
                }
                DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Timestamp(TimestampValue::new(
                                a.value(i),
                                tz.as_deref().map(str::to_string),
                            ))
                        });
                    }
                }
                DataType::Interval(IntervalUnit::DayTime) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<IntervalDayTimeArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Interval(interval_day_time_value(a.value(i)))
                        });
                    }
                }
                DataType::Interval(IntervalUnit::YearMonth) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<IntervalYearMonthArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Interval(interval_year_month_value(a.value(i)))
                        });
                    }
                }
                DataType::Interval(IntervalUnit::MonthDayNano) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<IntervalMonthDayNanoArray>()
                        .unwrap();
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Interval(interval_month_day_nano_value(a.value(i)))
                        });
                    }
                }
                DataType::Decimal128(_, s) => {
                    let a = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
                    let scale = Decimal128Value::scale_from_arrow(*s)?;
                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::Decimal128(Decimal128Value::new(a.value(i), scale))
                        });
                    }
                }
                DataType::List(_) => {
                    let a = array.as_any().downcast_ref::<ListArray>().unwrap();

                    for i in 0..num_rows {
                        rows[i].push(if a.is_null(i) {
                            TableValue::Null
                        } else {
                            TableValue::List(ListValue::new(a.value(i)))
                        });
                    }
                }
                DataType::Null => {
                    for i in 0..num_rows {
                        rows[i].push(TableValue::Null)
                    }
                }
                x => {
                    return Err(CubeError::unsupported(format!(
                        "Unsupported data type: {:?}",
                        x
                    )))
                }
            }
        }
        all_rows.append(&mut rows);
    }

    Ok(DataFrame::new(cols, all_rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dataframe_print() {
        let frame = DataFrame::new(
            vec![Column::new(
                "test".to_string(),
                ColumnType::String,
                ColumnFlags::empty(),
            )],
            vec![Row::new(vec![TableValue::String("simple_str".to_string())])],
        );

        assert_eq!(
            frame.print().unwrap(),
            "+------------+\n\
            | test       |\n\
            +------------+\n\
            | simple_str |\n\
            +------------+"
        );
    }

    #[test]
    fn test_list_of_timestamps_and_intervals() -> Result<(), CubeError> {
        use datafusion::arrow::datatypes::{
            Field, IntervalMonthDayNanoType, TimestampMicrosecondType, TimestampMillisecondType,
            TimestampNanosecondType, TimestampSecondType,
        };
        use std::sync::Arc;

        let lists: Vec<ArrayRef> = vec![
            Arc::new(ListArray::from_iter_primitive::<TimestampSecondType, _, _>(
                vec![Some(vec![Some(946684800), None])],
            )),
            Arc::new(ListArray::from_iter_primitive::<
                TimestampMillisecondType,
                _,
                _,
            >(vec![Some(vec![Some(946684800123), None])])),
            Arc::new(ListArray::from_iter_primitive::<
                TimestampMicrosecondType,
                _,
                _,
            >(vec![Some(vec![Some(946684800123456), None])])),
            Arc::new(ListArray::from_iter_primitive::<
                TimestampNanosecondType,
                _,
                _,
            >(vec![Some(vec![
                Some(946684800123456789),
                None,
            ])])),
            Arc::new(ListArray::from_iter_primitive::<
                IntervalMonthDayNanoType,
                _,
                _,
            >(vec![Some(vec![
                Some(IntervalMonthDayNanoType::make_value(14, 3, 1_500_000_000)),
                None,
            ])])),
        ];
        let schema = Arc::new(Schema::new(
            lists
                .iter()
                .enumerate()
                .map(|(i, c)| Field::new(format!("c{}", i), c.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), lists)?;
        let frame = batches_to_dataframe(&schema, vec![batch])?;

        assert_eq!(
            serde_json::to_value(frame.get_rows())?,
            serde_json::json!([{ "values": [
                "{2000-01-01T00:00:00.000,NULL}",
                "{2000-01-01T00:00:00.123,NULL}",
                "{2000-01-01T00:00:00.123,NULL}",
                "{2000-01-01T00:00:00.123,NULL}",
                "{\"1 years 2 mons 3 days 0 hours 0 mins 1.500000 secs\",NULL}",
            ]}])
        );

        Ok(())
    }

    /// A list column with one row holding all of `values`
    fn list_of(values: ArrayRef) -> ArrayRef {
        use datafusion::arrow::{buffer::OffsetBuffer, datatypes::Field};
        use std::sync::Arc;

        Arc::new(ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::from_lengths([values.len()]),
            values,
            None,
        ))
    }

    fn frame_of(columns: Vec<ArrayRef>) -> Result<DataFrame, CubeError> {
        use datafusion::arrow::datatypes::Field;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .enumerate()
                .map(|(i, c)| Field::new(format!("c{}", i), c.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        batches_to_dataframe(&schema, vec![batch])
    }

    #[test]
    fn test_list_of_dates_decimals_nulls_and_binary() -> Result<(), CubeError> {
        use datafusion::arrow::array::{Decimal128Builder, NullArray};
        use std::sync::Arc;

        let mut decimal =
            Decimal128Builder::with_capacity(2).with_data_type(DataType::Decimal128(38, 10));
        decimal.append_value(105_000_000_000);
        decimal.append_null();

        // `half` is not a direct dependency
        let f16_value = <datafusion::arrow::datatypes::Float16Type as datafusion::arrow::datatypes::ArrowPrimitiveType>::Native::from_f32(1.5);
        let frame = frame_of(vec![
            list_of(Arc::new(Date32Array::from(vec![Some(20778), None]))),
            list_of(Arc::new(Date64Array::from(vec![Some(1795219200000), None]))),
            list_of(Arc::new(decimal.finish())),
            list_of(Arc::new(NullArray::new(2))),
            list_of(Arc::new(LargeStringArray::from(vec![Some("a"), None]))),
            list_of(Arc::new(Float16Array::from(vec![Some(f16_value), None]))),
            list_of(Arc::new(BinaryArray::from(vec![Some(&b"hi"[..]), None]))),
        ])?;

        assert_eq!(
            serde_json::to_value(frame.get_rows())?,
            serde_json::json!([{ "values": [
                "{2026-11-21,NULL}",
                "{2026-11-21,NULL}",
                "{10.5000000000,NULL}",
                "{NULL,NULL}",
                "{a,NULL}",
                "{1.5,NULL}",
                "{\\x6869,NULL}",
            ]}])
        );

        Ok(())
    }

    #[test]
    fn test_nested_list_is_error() -> Result<(), CubeError> {
        use std::sync::Arc;

        let nested = list_of(list_of(Arc::new(Int64Array::from(vec![1, 2]))));
        let expected = "Nested lists are not supported: List of ";

        // The column type is refused before any row is read
        let err = frame_of(vec![nested.clone()]).unwrap_err();
        assert!(err.message.starts_with(expected), "{}", err.message);

        let list = nested.as_any().downcast_ref::<ListArray>().unwrap();
        let err = ListValue::new(list.value(0)).try_to_string().unwrap_err();
        assert!(err.message.starts_with(expected), "{}", err.message);

        Ok(())
    }

    #[test]
    fn test_list_unsupported_element_type_is_error() -> Result<(), CubeError> {
        use datafusion::arrow::array::Time32SecondArray;
        use std::sync::Arc;

        let frame = frame_of(vec![list_of(Arc::new(Time32SecondArray::from(vec![
            Some(1),
            None,
        ])))])?;

        let expected = "Unsupported list element type: Time32";
        let err = serde_json::to_string(frame.get_rows()).unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);
        let err = frame.print().unwrap_err();
        assert!(err.message.contains(expected), "{}", err.message);

        Ok(())
    }

    #[test]
    fn test_batches_to_dataframe_unsupported_type_is_error() -> Result<(), CubeError> {
        use datafusion::arrow::{array::BinaryArray, datatypes::Field};
        use std::sync::Arc;

        let binary: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&b"a"[..])]));
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Binary, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![binary])?;

        let err = batches_to_dataframe(&schema, vec![batch]).unwrap_err();
        assert_eq!(err.message, "Unsupported data type: Binary");

        Ok(())
    }

    #[test]
    fn test_dataframe_tablevalue_serializer() {
        let frame = DataFrame::new(
            vec![
                Column::new(
                    "null_col".to_string(),
                    ColumnType::Boolean,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "bool_col".to_string(),
                    ColumnType::Boolean,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "string_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "int16_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "int32_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "int64_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "float32_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "float64_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "decimal128_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "timestamp_col".to_string(),
                    ColumnType::Timestamp,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "interval_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
                Column::new(
                    "date_col".to_string(),
                    ColumnType::String,
                    ColumnFlags::empty(),
                ),
            ],
            vec![Row::new(vec![
                TableValue::Null,
                TableValue::Boolean(true),
                TableValue::String("simple_str".to_string()),
                TableValue::Int16(123),
                TableValue::Int32(12345),
                TableValue::Int64(123456789),
                TableValue::Float32(1.23),
                TableValue::Float64(1.23456789),
                TableValue::Decimal128(Decimal128Value::new(123456789, 2)),
                TableValue::Timestamp(TimestampValue::new(737942400 * 1_000_000_000, None)),
                TableValue::Interval(IntervalValue::new(1, 2, 3, 4, 5, 6)),
                TableValue::Date(NaiveDate::from_ymd_opt(1993, 5, 21).unwrap()),
            ])],
        );

        insta::assert_snapshot!(
            "table_value_serializer",
            serde_json::to_string(&frame.data).unwrap()
        );
    }

    #[test]
    fn test_decimal128_value_display() {
        assert_eq!(Decimal128Value::new(0, 0).to_string(), "0");
        assert_eq!(Decimal128Value::new(0, 2).to_string(), "0.00");
        assert_eq!(Decimal128Value::new(5, 0).to_string(), "5");
        assert_eq!(Decimal128Value::new(-5, 0).to_string(), "-5");
        assert_eq!(Decimal128Value::new(1, 5).to_string(), "0.00001");
        assert_eq!(Decimal128Value::new(-1, 5).to_string(), "-0.00001");
        assert_eq!(Decimal128Value::new(123456789, 2).to_string(), "1234567.89");
        assert_eq!(
            Decimal128Value::new(-123456789, 2).to_string(),
            "-1234567.89"
        );
        assert_eq!(Decimal128Value::new(123, 3).to_string(), "0.123");
        assert_eq!(Decimal128Value::new(-123, 3).to_string(), "-0.123");
        assert_eq!(Decimal128Value::new(1000, 3).to_string(), "1.000");
        assert_eq!(Decimal128Value::new(-1000, 3).to_string(), "-1.000");

        assert_eq!(
            Decimal128Value::new(i128::MAX, 0).to_string(),
            "170141183460469231731687303715884105727"
        );
        assert_eq!(
            Decimal128Value::new(i128::MAX, 38).to_string(),
            "1.70141183460469231731687303715884105727"
        );
        assert_eq!(
            Decimal128Value::new(i128::MAX, 39).to_string(),
            "0.170141183460469231731687303715884105727"
        );
        assert_eq!(
            Decimal128Value::new(i128::MAX, 45).to_string(),
            "0.000000170141183460469231731687303715884105727"
        );
        assert_eq!(
            Decimal128Value::new(i128::MIN, 0).to_string(),
            "-170141183460469231731687303715884105728"
        );
        assert_eq!(
            Decimal128Value::new(i128::MIN, 39).to_string(),
            "-0.170141183460469231731687303715884105728"
        );
        assert_eq!(
            Decimal128Value::new(u64::MAX as i128, 0).to_string(),
            "18446744073709551615"
        );
        assert_eq!(
            Decimal128Value::new(u64::MAX as i128 + 1, 20).to_string(),
            "0.18446744073709551616"
        );
        assert_eq!(
            Decimal128Value::new(-(u64::MAX as i128) - 1, 2).to_string(),
            "-184467440737095516.16"
        );
        assert_eq!(
            Decimal128Value::new(1, 41).to_string(),
            format!("0.{}1", "0".repeat(40))
        );
        assert_eq!(
            Decimal128Value::new(-1, 100).to_string(),
            format!("-0.{}1", "0".repeat(99))
        );
    }

    #[test]
    fn test_arrow_to_column_type() {
        let cases = vec![
            (DataType::Binary, ColumnType::Blob),
            (DataType::Utf8, ColumnType::String),
            (DataType::LargeUtf8, ColumnType::String),
            (DataType::Date32, ColumnType::Date(false)),
            (DataType::Date64, ColumnType::Date(true)),
            (
                DataType::Timestamp(TimeUnit::Second, None),
                ColumnType::Timestamp,
            ),
            (
                DataType::Interval(IntervalUnit::YearMonth),
                ColumnType::Interval(IntervalUnit::YearMonth),
            ),
            (DataType::Float16, ColumnType::Double),
            (DataType::Float32, ColumnType::Double),
            (DataType::Float64, ColumnType::Double),
            (DataType::Boolean, ColumnType::Boolean),
            (DataType::Int32, ColumnType::Int32),
            (DataType::UInt32, ColumnType::Int32),
            (DataType::Int8, ColumnType::Int64),
            (DataType::Int16, ColumnType::Int64),
            (DataType::Int64, ColumnType::Int64),
            (DataType::UInt8, ColumnType::Int64),
            (DataType::UInt16, ColumnType::Int64),
            (DataType::UInt64, ColumnType::Int64),
            (DataType::Null, ColumnType::String),
        ];

        for (arrow_type, expected_column_type) in cases {
            let result = arrow_to_column_type(arrow_type.clone()).unwrap();
            assert_eq!(result, expected_column_type, "Failed for {:?}", arrow_type);
        }
    }
}
