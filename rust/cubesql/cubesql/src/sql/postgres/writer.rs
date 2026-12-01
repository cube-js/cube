use crate::{
    sql::{
        dataframe::{
            bytea_hex, date_values, decimal_values, interval_values, nested_list_error,
            timestamp_values, Decimal128Value, ListValue,
        },
        df_type_to_pg_tid,
        postgres::extended::ResultFormat,
    },
    CubeError,
};
use bytes::{BufMut, BytesMut};
use datafusion::arrow::{
    array::{
        Array, BinaryArray, BooleanArray, Float16Array, Float32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, Int8Array, LargeStringArray, StringArray, UInt16Array, UInt32Array,
        UInt64Array, UInt8Array,
    },
    datatypes::DataType,
};
use pg_srv::{
    protocol,
    protocol::{ErrorCode, ErrorResponse, Format, Serialize},
    PgTypeId, ProtocolError, ToProtocolValue,
};
use postgres_types::{ToSql, Type};
use std::{borrow::Cow, convert::TryFrom, fmt::Write};

/// https://github.com/postgres/postgres/blob/REL_14_4/src/backend/utils/adt/numeric.c#L1022
impl ToProtocolValue for Decimal128Value {
    fn to_text(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let len_pos = buf.len();
        buf.put_i32(0);
        write!(buf, "{}", self)
            .map_err(|err| ErrorResponse::error(ErrorCode::InternalError, err.to_string()))?;
        let len = (buf.len() - len_pos - 4) as i32;
        buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());

        Ok(())
    }

    fn to_binary(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let mut tmp = postgres_types::private::BytesMut::new();
        self.as_decimal()
            .map_err(|err| ErrorResponse::error(ErrorCode::InternalError, err.to_string()))?
            .to_sql(&Type::from_oid(PgTypeId::NUMERIC as u32).unwrap(), &mut tmp)
            .map_err(|err| ErrorResponse::error(ErrorCode::InternalError, err.to_string()))?;

        buf.put_i32(tmp.len() as i32);
        buf.extend_from_slice(&tmp[..]);

        Ok(())
    }
}

fn list_error(err: CubeError) -> ProtocolError {
    ErrorResponse::error(ErrorCode::InternalError, err.message).into()
}

/// A text array element the way Postgres' `array_out` writes it: quoted when it is empty,
/// reads as `NULL`, or has a brace, comma, quote, backslash or whitespace; quotes and
/// backslashes are escaped with a backslash.
fn quote_array_element(value: &str) -> Cow<'_, str> {
    let needs_quote = value.is_empty()
        || value.eq_ignore_ascii_case("NULL")
        || value.bytes().any(|b| {
            // 0x0b and 0x0c: `array_isspace` also counts \v and \f
            matches!(
                b,
                b'"' | b'\\' | b'{' | b'}' | b',' | b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c
            )
        });
    if !needs_quote {
        return Cow::Borrowed(value);
    }

    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        if ch == '"' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    Cow::Owned(out)
}

/// Type of a list's elements, including the ones that are not supported as a column of their own
fn list_element_pg_tid(dt: &DataType) -> Result<PgTypeId, ProtocolError> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Ok(PgTypeId::INT2),
        DataType::Float16 => Ok(PgTypeId::FLOAT4),
        DataType::Binary => Ok(PgTypeId::BYTEA),
        dt => df_type_to_pg_tid(dt),
    }
}

impl ToProtocolValue for ListValue {
    fn to_text(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let mut values: Vec<String> = Vec::with_capacity(self.v.len());

        macro_rules! write_native_array_to_buffer {
            ($ARRAY:expr, $BUFF:expr, $ARRAY_TYPE: ident) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..$ARRAY.len() {
                    if self.v.is_null(i) {
                        $BUFF.push("NULL".to_string());
                    } else {
                        $BUFF.push(arr.value(i).to_string());
                    }
                }
            }};
        }

        macro_rules! write_float_array_to_buffer {
            ($ARRAY:expr, $BUFF:expr, $ARRAY_TYPE: ident) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..arr.len() {
                    let value = arr.value(i);
                    $BUFF.push(if arr.is_null(i) {
                        "NULL".to_string()
                    } else if value.is_infinite() {
                        // Spelled out like Postgres does, and like a float column
                        if value.is_sign_positive() {
                            "Infinity".to_string()
                        } else {
                            "-Infinity".to_string()
                        }
                    } else {
                        value.to_string()
                    });
                }
            }};
        }

        macro_rules! write_string_array_to_buffer {
            ($ARRAY:expr, $BUFF:expr, $ARRAY_TYPE: ident) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..arr.len() {
                    $BUFF.push(if arr.is_null(i) {
                        "NULL".to_string()
                    } else {
                        quote_array_element(arr.value(i)).into_owned()
                    });
                }
            }};
        }

        match self.v.data_type() {
            DataType::Float16 => write_float_array_to_buffer!(self.v, values, Float16Array),
            DataType::Float32 => write_float_array_to_buffer!(self.v, values, Float32Array),
            DataType::Float64 => write_float_array_to_buffer!(self.v, values, Float64Array),
            // PG doesnt support i8, casting to i16
            DataType::Int8 => write_native_array_to_buffer!(self.v, values, Int8Array),
            DataType::Int16 => write_native_array_to_buffer!(self.v, values, Int16Array),
            DataType::Int32 => write_native_array_to_buffer!(self.v, values, Int32Array),
            DataType::Int64 => write_native_array_to_buffer!(self.v, values, Int64Array),
            // PG doesnt support i8, casting to i16
            DataType::UInt8 => write_native_array_to_buffer!(self.v, values, UInt8Array),
            DataType::UInt16 => write_native_array_to_buffer!(self.v, values, UInt16Array),
            DataType::UInt32 => write_native_array_to_buffer!(self.v, values, UInt32Array),
            DataType::UInt64 => write_native_array_to_buffer!(self.v, values, UInt64Array),
            DataType::Boolean => {
                let arr = self.v.as_any().downcast_ref::<BooleanArray>().unwrap();
                for i in 0..arr.len() {
                    values.push(if arr.is_null(i) {
                        "NULL".to_string()
                    } else if arr.value(i) {
                        "t".to_string()
                    } else {
                        "f".to_string()
                    });
                }
            }
            DataType::Utf8 => write_string_array_to_buffer!(self.v, values, StringArray),
            DataType::LargeUtf8 => {
                write_string_array_to_buffer!(self.v, values, LargeStringArray)
            }
            DataType::Date32 | DataType::Date64 => {
                for value in date_values(&self.v).map_err(list_error)? {
                    values.push(match value {
                        Some(value) => value.to_string(),
                        None => "NULL".to_string(),
                    });
                }
            }
            DataType::Decimal128(_, _) => {
                for value in decimal_values(&self.v).map_err(list_error)? {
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
                        // Quoted with the backslash escaped, like Postgres prints bytea[]
                        format!("\"\\{}\"", bytea_hex(arr.value(i)))
                    });
                }
            }
            // Not `is_null`: a null array has no validity buffer to ask
            DataType::Null => values.resize(self.v.len(), "NULL".to_string()),
            dt @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)) => {
                return Err(list_error(nested_list_error(dt)))
            }
            DataType::Timestamp(_, _) => {
                let mut element = BytesMut::new();
                for value in timestamp_values(&self.v).map_err(list_error)? {
                    match value {
                        Some(value) => {
                            element.clear();
                            value.to_text(&mut element)?;
                            // Without the length prefix; quoted, as the text has a space
                            values.push(format!("\"{}\"", String::from_utf8_lossy(&element[4..])));
                        }
                        None => values.push("NULL".to_string()),
                    }
                }
            }
            DataType::Interval(_) => {
                for value in interval_values(&self.v).map_err(list_error)? {
                    values.push(match value {
                        Some(value) => format!("\"{}\"", value),
                        None => "NULL".to_string(),
                    });
                }
            }
            dt => {
                return Err(protocol::ErrorResponse::error(
                    protocol::ErrorCode::InternalError,
                    format!("Unsupported type for list serializing: {}", dt),
                )
                .into());
            }
        };

        ("{".to_string() + &values.join(",") + "}").to_text(buf)
    }

    // Example for ARRAY[1,2,3]::int8[]
    // 0000   00 00 00 01 00 00 00 00 00 00 00 14 00 00 00 03   ................
    // 0010   00 00 00 01 00 00 00 08 00 00 00 00 00 00 00 01   ................
    // 0020   00 00 00 08 00 00 00 00 00 00 00 02 00 00 00 08   ................
    // 0030   00 00 00 00 00 00 00 03                           ........
    //
    // Example for ARRAY['test1', 'test2']
    // 0000   00 00 00 01 00 00 00 00 00 00 00 19 00 00 00 02   ................
    // 0010   00 00 00 01 00 00 00 05 74 65 73 74 31 00 00 00   ........test1...
    // 0020   05 74 65 73 74 32                                 .test2
    fn to_binary(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let element_tid = list_element_pg_tid(self.v.data_type())? as u32;

        // Postgres sends an empty array with no dimensions at all
        if self.v.is_empty() {
            buf.put_i32(12);
            buf.put_i32(0);
            buf.put_i32(0);
            buf.put_u32(element_tid);

            return Ok(());
        }

        let mut column_data = BytesMut::with_capacity(3 * 5 + self.v.len() * 2);
        // row1 from the comment
        // dimensions
        column_data.put_i32(1);
        // has_nulls
        let has_nulls = match self.v.data_type() {
            // A null array has no validity buffer, so its `null_count` is 0
            DataType::Null => !self.v.is_empty(),
            _ => self.v.null_count() > 0,
        };
        column_data.put_i32(has_nulls as i32);
        column_data.put_u32(element_tid);
        column_data.put_u32(self.v.len() as u32);

        // row2 from the comment
        column_data.put_u32(1);

        macro_rules! write_native_array_as_binary {
            ($ARRAY:expr, $ARRAY_TYPE: ident, $NATIVE: tt) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..$ARRAY.len() {
                    if $ARRAY.is_null(i) {
                        let n: Option<$NATIVE> = None;
                        n.to_binary(&mut column_data)?
                    } else {
                        (arr.value(i) as $NATIVE).to_binary(&mut column_data)?
                    }
                }
            }};
        }

        macro_rules! write_string_array_as_binary {
            ($ARRAY:expr, $ARRAY_TYPE: ident) => {{
                let arr = $ARRAY.as_any().downcast_ref::<$ARRAY_TYPE>().unwrap();

                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        column_data.put_i32(-1);
                    } else {
                        column_data.put_i32(arr.value(i).len() as i32);
                        column_data.extend_from_slice(arr.value(i).as_bytes());
                    }
                }
            }};
        }

        match self.v.data_type() {
            DataType::Float16 => {
                let arr = self.v.as_any().downcast_ref::<Float16Array>().unwrap();
                for i in 0..arr.len() {
                    (!arr.is_null(i))
                        .then(|| f32::from(arr.value(i)))
                        .to_binary(&mut column_data)?
                }
            }
            DataType::Utf8 => write_string_array_as_binary!(self.v, StringArray),
            DataType::LargeUtf8 => write_string_array_as_binary!(self.v, LargeStringArray),
            DataType::Date32 | DataType::Date64 => {
                for value in date_values(&self.v).map_err(list_error)? {
                    value.to_binary(&mut column_data)?
                }
            }
            DataType::Decimal128(_, _) => {
                for value in decimal_values(&self.v).map_err(list_error)? {
                    value.to_binary(&mut column_data)?
                }
            }
            DataType::Binary => {
                let arr = self.v.as_any().downcast_ref::<BinaryArray>().unwrap();
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        column_data.put_i32(-1);
                    } else {
                        column_data.put_i32(arr.value(i).len() as i32);
                        column_data.extend_from_slice(arr.value(i));
                    }
                }
            }
            DataType::Null => {
                for _ in 0..self.v.len() {
                    column_data.put_i32(-1);
                }
            }
            dt @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)) => {
                return Err(list_error(nested_list_error(dt)))
            }
            DataType::Float32 => write_native_array_as_binary!(self.v, Float32Array, f32),
            DataType::Float64 => write_native_array_as_binary!(self.v, Float64Array, f64),
            // PG doesnt support i8, casting to i16
            DataType::Int8 => write_native_array_as_binary!(self.v, Int8Array, i16),
            DataType::Int16 => write_native_array_as_binary!(self.v, Int16Array, i16),
            DataType::Int32 => write_native_array_as_binary!(self.v, Int32Array, i32),
            DataType::Int64 => write_native_array_as_binary!(self.v, Int64Array, i64),
            // PG doesnt support i8, casting to i16
            DataType::UInt8 => write_native_array_as_binary!(self.v, UInt8Array, i16),
            DataType::UInt16 => write_native_array_as_binary!(self.v, UInt16Array, i16),
            DataType::UInt32 => write_native_array_as_binary!(self.v, UInt32Array, i32),
            DataType::UInt64 => write_native_array_as_binary!(self.v, UInt64Array, i64),
            DataType::Boolean => write_native_array_as_binary!(self.v, BooleanArray, bool),
            DataType::Timestamp(_, _) => {
                for value in timestamp_values(&self.v).map_err(list_error)? {
                    value.to_binary(&mut column_data)?
                }
            }
            DataType::Interval(_) => {
                for value in interval_values(&self.v).map_err(list_error)? {
                    value.to_binary(&mut column_data)?
                }
            }
            dt => {
                return Err(protocol::ErrorResponse::error(
                    protocol::ErrorCode::InternalError,
                    format!("Unsupported type for list serializing: {}", dt),
                )
                .into())
            }
        };

        buf.put_i32(column_data.len() as i32);
        buf.extend_from_slice(&column_data[..]);

        Ok(())
    }
}

#[derive(Debug)]
pub struct BatchWriter {
    format: ResultFormat,
    // Data of whole rows
    data: BytesMut,
    // Current column index within the current row
    current: u32,
    rows: u32,
    row: BytesMut,
}

impl BatchWriter {
    pub fn new(format: ResultFormat) -> Self {
        Self {
            format,
            data: BytesMut::new(),
            row: BytesMut::new(),
            current: 0,
            rows: 0,
        }
    }

    fn current_format(&self) -> Format {
        self.format.format_for(self.current as usize)
    }

    pub fn write_value<T: ToProtocolValue>(&mut self, value: T) -> Result<(), ProtocolError> {
        let format = self.current_format();
        self.current += 1;

        match format {
            Format::Text => value.to_text(&mut self.row)?,
            Format::Binary => value.to_binary(&mut self.row)?,
        };

        Ok(())
    }

    pub fn end_row(&mut self) -> Result<(), ProtocolError> {
        self.data.extend_from_slice(&b'D'.to_be_bytes());
        let buffer = self.row.split();

        self.data.put_i32(buffer.len() as i32 + 4 + 2);

        let fields_count = u16::try_from(self.current).unwrap();
        self.data.extend_from_slice(&fields_count.to_be_bytes());

        self.data.extend(buffer);
        self.current = 0;
        self.rows += 1;

        Ok(())
    }

    pub fn num_rows(&self) -> u32 {
        self.rows
    }

    pub fn has_data(&self) -> bool {
        self.rows > 0
    }
}

impl Serialize for BatchWriter {
    const CODE: u8 = b'D';

    fn serialize(&self) -> Option<Vec<u8>> {
        let mut r = vec![];
        r.extend_from_slice(&self.data[..]);

        Some(r)
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::{
        dataframe::{Decimal128Value, ListValue},
        error::ConnectionError,
        postgres::extended::ResultFormat,
        writer::{BatchWriter, ToProtocolValue},
    };
    use bytes::BytesMut;
    use datafusion::arrow::array::{ArrayRef, Int64Builder};
    use pg_srv::{buffer, protocol::Format, TimestampValue};
    use std::{io::Cursor, sync::Arc};

    fn assert_text_encode<T: ToProtocolValue>(value: T, expected: &[u8]) {
        let mut buf = BytesMut::new();
        value.to_text(&mut buf).unwrap();

        assert_eq!(buf.as_ref(), expected);
    }

    #[test]
    fn test_text_encoders() -> Result<(), ConnectionError> {
        assert_text_encode(
            TimestampValue::new(1650890322, None),
            &[
                0, 0, 0, 26, 49, 57, 55, 48, 45, 48, 49, 45, 48, 49, 32, 48, 48, 58, 48, 48, 58,
                48, 49, 46, 54, 53, 48, 56, 57, 48,
            ],
        );
        assert_text_encode(
            TimestampValue::new(1650890322, Some("UTC".to_string())),
            &[
                0, 0, 0, 29, 49, 57, 55, 48, 45, 48, 49, 45, 48, 49, 32, 48, 48, 58, 48, 48, 58,
                48, 49, 46, 54, 53, 48, 56, 57, 48, 43, 48, 48,
            ],
        );
        assert_text_encode(
            Decimal128Value::new(-123456789, 2),
            &[
                0, 0, 0, 11, b'-', b'1', b'2', b'3', b'4', b'5', b'6', b'7', b'.', b'8', b'9',
            ],
        );
        assert_text_encode(
            Decimal128Value::new(1, 5),
            &[0, 0, 0, 7, b'0', b'.', b'0', b'0', b'0', b'0', b'1'],
        );

        Ok(())
    }

    fn assert_bind_encode<T: ToProtocolValue>(value: T, expected: &[u8]) {
        let mut buf = BytesMut::new();
        value.to_binary(&mut buf).unwrap();

        assert_eq!(buf.as_ref(), expected);
    }

    #[test]
    fn test_binary_encoders() -> Result<(), ConnectionError> {
        assert_bind_encode(
            TimestampValue::new(1650890322, None),
            &[0, 0, 0, 8, 255, 252, 162, 254, 196, 225, 80, 202],
        );
        assert_bind_encode(
            TimestampValue::new(1650890322, Some("UTC".to_string())),
            &[0, 0, 0, 8, 255, 252, 162, 254, 196, 225, 80, 202],
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_writer_text_simple() -> Result<(), ConnectionError> {
        let mut cursor = Cursor::new(vec![]);

        let mut writer = BatchWriter::new(ResultFormat::AllText);
        writer.write_value("test1".to_string())?;
        writer.write_value(true)?;
        writer.end_row()?;

        writer.write_value("test2".to_string())?;
        writer.write_value(true)?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                // row
                68, 0, 0, 0, 20, 0, 2, 0, 0, 0, 5, 116, 101, 115, 116, 49, 0, 0, 0, 1, 116,
                // row
                68, 0, 0, 0, 20, 0, 2, 0, 0, 0, 5, 116, 101, 115, 116, 50, 0, 0, 0, 1, 116
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_writer_binary_simple() -> Result<(), ConnectionError> {
        let mut cursor = Cursor::new(vec![]);

        let mut writer = BatchWriter::new(ResultFormat::AllBinary);
        writer.write_value("test1".to_string())?;
        writer.write_value(true)?;
        writer.end_row()?;

        writer.write_value("test2".to_string())?;
        writer.write_value(true)?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                // row
                68, 0, 0, 0, 20, 0, 2, 0, 0, 0, 5, 116, 101, 115, 116, 49, 0, 0, 0, 1, 1,
                // row
                68, 0, 0, 0, 20, 0, 2, 0, 0, 0, 5, 116, 101, 115, 116, 50, 0, 0, 0, 1, 1
            ]
        );

        Ok(())
    }

    #[test]
    fn test_list_of_timestamps_and_intervals() -> Result<(), ConnectionError> {
        use datafusion::arrow::{
            array::{IntervalYearMonthArray, ListArray, TimestampSecondArray},
            datatypes::{IntervalYearMonthType, TimestampMillisecondType},
        };

        fn element(list: ListArray) -> ListValue {
            ListValue::new(list.value(0))
        }
        fn text(value: &ListValue) -> Result<String, ConnectionError> {
            let mut buf = BytesMut::new();
            value.to_text(&mut buf)?;
            Ok(String::from_utf8_lossy(&buf[4..]).to_string())
        }

        let timestamps = element(ListArray::from_iter_primitive::<
            TimestampMillisecondType,
            _,
            _,
        >(vec![Some(vec![Some(946684800123), None])]));
        assert_eq!(text(&timestamps)?, r#"{"2000-01-01 00:00:00.123000",NULL}"#);

        let mut buf = BytesMut::new();
        timestamps.to_binary(&mut buf)?;
        assert_eq!(
            buf[..],
            [
                0, 0, 0, 36, // length
                0, 0, 0, 1, // dimensions
                0, 0, 0, 1, // has nulls
                0, 0, 4, 90, // timestamp oid (1114)
                0, 0, 0, 2, // elements
                0, 0, 0, 1, // lower bound
                0, 0, 0, 8, 0, 0, 0, 0, 0, 1, 224, 120, // 123000 usecs since 2000-01-01
                255, 255, 255, 255, // null
            ]
        );

        let with_tz = ListValue::new(Arc::new(
            TimestampSecondArray::from(vec![Some(946684800)]).with_timezone("UTC"),
        ) as ArrayRef);
        assert_eq!(text(&with_tz)?, r#"{"2000-01-01 00:00:00.000000+00"}"#);

        let intervals = element(
            ListArray::from_iter_primitive::<IntervalYearMonthType, _, _>(vec![Some(vec![
                Some(14),
                None,
            ])]),
        );
        assert_eq!(
            text(&intervals)?,
            r#"{"1 years 2 mons 0 days 0 hours 0 mins 0.00 secs",NULL}"#
        );

        let mut buf = BytesMut::new();
        ListValue::new(Arc::new(IntervalYearMonthArray::from(vec![Some(14)])) as ArrayRef)
            .to_binary(&mut buf)?;
        assert_eq!(
            buf[..],
            [
                0, 0, 0, 40, // length
                0, 0, 0, 1, // dimensions
                0, 0, 0, 0, // has nulls
                0, 0, 4, 162, // interval oid (1186)
                0, 0, 0, 1, // elements
                0, 0, 0, 1, // lower bound
                0, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 14,
            ]
        );

        Ok(())
    }

    #[test]
    fn test_list_of_dates_decimals_nulls_and_binary() -> Result<(), ConnectionError> {
        use datafusion::arrow::{
            array::{
                BinaryArray, Date32Array, Decimal128Builder, Float16Array, LargeStringArray,
                NullArray,
            },
            datatypes::DataType,
        };

        fn text(values: ArrayRef) -> Result<String, ConnectionError> {
            let mut buf = BytesMut::new();
            ListValue::new(values).to_text(&mut buf)?;
            Ok(String::from_utf8_lossy(&buf[4..]).to_string())
        }
        fn binary(values: ArrayRef) -> Result<Vec<u8>, ConnectionError> {
            let mut buf = BytesMut::new();
            ListValue::new(values).to_binary(&mut buf)?;
            Ok(buf.to_vec())
        }
        // length, dimensions, has nulls, element oid, elements, lower bound
        fn header(len: u8, has_nulls: u8, oid: [u8; 2], elements: u8) -> Vec<u8> {
            vec![
                0, 0, 0, len, 0, 0, 0, 1, 0, 0, 0, has_nulls, 0, 0, oid[0], oid[1], 0, 0, 0,
                elements, 0, 0, 0, 1,
            ]
        }
        const NULL: [u8; 4] = [255, 255, 255, 255];

        let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(10958), None]));
        assert_eq!(text(dates.clone())?, "{2000-01-02,NULL}");
        assert_eq!(
            binary(dates)?,
            // date oid (1082), 1 day since 2000-01-01
            [
                header(32, 1, [4, 58], 2),
                vec![0, 0, 0, 4, 0, 0, 0, 1],
                NULL.to_vec()
            ]
            .concat()
        );

        let mut decimals =
            Decimal128Builder::with_capacity(2).with_data_type(DataType::Decimal128(10, 5));
        decimals.append_value(1);
        decimals.append_null();
        let decimals: ArrayRef = Arc::new(decimals.finish());
        assert_eq!(text(decimals.clone())?, "{0.00001,NULL}");
        assert_eq!(
            binary(decimals)?,
            [
                // numeric oid (1700), the same bytes as test_backend_writer_binary_numeric
                header(38, 1, [6, 164], 2),
                vec![0, 0, 0, 10, 0, 1, 255, 254, 0, 0, 0, 5, 3, 232],
                NULL.to_vec()
            ]
            .concat()
        );

        let nulls: ArrayRef = Arc::new(NullArray::new(2));
        assert_eq!(text(nulls.clone())?, "{NULL,NULL}");
        assert_eq!(
            binary(nulls)?,
            // text oid (25)
            [header(28, 1, [0, 25], 2), NULL.to_vec(), NULL.to_vec()].concat()
        );

        let strings: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("ab"), None]));
        assert_eq!(text(strings.clone())?, "{ab,NULL}");
        assert_eq!(
            binary(strings)?,
            [
                header(30, 1, [0, 25], 2),
                vec![0, 0, 0, 2, 97, 98],
                NULL.to_vec()
            ]
            .concat()
        );

        // `half` is not a direct dependency
        let f16_value = <datafusion::arrow::datatypes::Float16Type as datafusion::arrow::datatypes::ArrowPrimitiveType>::Native::from_f32(1.5);
        let floats: ArrayRef = Arc::new(Float16Array::from(vec![f16_value]));
        assert_eq!(text(floats.clone())?, "{1.5}");
        assert_eq!(
            binary(floats)?,
            // float4 oid (700)
            [header(28, 0, [2, 188], 1), vec![0, 0, 0, 4, 63, 192, 0, 0]].concat()
        );

        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&b"hi"[..]), None]));
        assert_eq!(text(bytes.clone())?, r#"{"\\x6869",NULL}"#);
        assert_eq!(
            binary(bytes)?,
            // bytea oid (17)
            [
                header(30, 1, [0, 17], 2),
                vec![0, 0, 0, 2, 104, 105],
                NULL.to_vec()
            ]
            .concat()
        );

        Ok(())
    }

    /// Every expected value is what PostgreSQL 14 returns for the query in the comment next
    /// to it: the text is `array_out`, the bytes are `array_send`.
    #[test]
    fn test_list_matches_postgres() -> Result<(), ConnectionError> {
        use datafusion::arrow::{
            array::{
                BinaryArray, BooleanArray, Date32Array, Decimal128Builder, Float32Array,
                Float64Array, Int16Array, Int32Array, Int64Array, IntervalYearMonthArray,
                LargeStringArray, NullArray, StringArray, TimestampMillisecondArray,
                TimestampSecondArray,
            },
            datatypes::DataType,
        };

        fn text(values: &ArrayRef) -> Result<String, ConnectionError> {
            let mut buf = BytesMut::new();
            ListValue::new(values.clone()).to_text(&mut buf)?;
            Ok(String::from_utf8_lossy(&buf[4..]).to_string())
        }
        // Without the length prefix of the column value, as hex like `array_send` prints it
        fn binary(values: &ArrayRef) -> Result<String, ConnectionError> {
            let mut buf = BytesMut::new();
            ListValue::new(values.clone()).to_binary(&mut buf)?;
            assert_eq!(buf[..4], ((buf.len() - 4) as i32).to_be_bytes());
            Ok(buf[4..].iter().map(|b| format!("{:02x}", b)).collect())
        }

        // SELECT ARRAY['a,b','{x}','say "hi"','',NULL,'null','NULL','nUlL',' sp','a b','a\b',
        //   'ab','x;y','a''b',E'tab\there',E'nl\nx','ü']::text[]
        let strings = vec![
            Some("a,b"),
            Some("{x}"),
            Some("say \"hi\""),
            Some(""),
            None,
            Some("null"),
            Some("NULL"),
            Some("nUlL"),
            Some(" sp"),
            Some("a b"),
            Some("a\\b"),
            Some("ab"),
            Some("x;y"),
            Some("a'b"),
            Some("tab\there"),
            Some("nl\nx"),
            Some("ü"),
        ];
        let expected =
            "{\"a,b\",\"{x}\",\"say \\\"hi\\\"\",\"\",NULL,\"null\",\"NULL\",\"nUlL\",\" sp\",\
            \"a b\",\"a\\\\b\",ab,x;y,a'b,\"tab\there\",\"nl\nx\",ü}";
        let utf8: ArrayRef = Arc::new(StringArray::from(strings.clone()));
        let large_utf8: ArrayRef = Arc::new(LargeStringArray::from(strings));
        assert_eq!(text(&utf8)?, expected);
        assert_eq!(text(&large_utf8)?, expected);

        // SELECT array_send(ARRAY['ab',NULL]::text[])
        let expected = "0000000100000001000000190000000200000001000000026162ffffffff";
        let utf8: ArrayRef = Arc::new(StringArray::from(vec![Some("ab"), None]));
        let large_utf8: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("ab"), None]));
        assert_eq!(binary(&utf8)?, expected);
        assert_eq!(binary(&large_utf8)?, expected);

        // SELECT ARRAY[]::text[]
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        assert_eq!(text(&empty)?, "{}");
        assert_eq!(binary(&empty)?, "000000000000000000000019");

        // SELECT ARRAY[NULL,NULL]::text[]
        let nulls: ArrayRef = Arc::new(NullArray::new(2));
        assert_eq!(text(&nulls)?, "{NULL,NULL}");
        assert_eq!(
            binary(&nulls)?,
            "0000000100000001000000190000000200000001ffffffffffffffff"
        );

        // SELECT ARRAY[true,false,NULL]
        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None]));
        assert_eq!(text(&bools)?, "{t,f,NULL}");
        // SELECT array_send(ARRAY[true,NULL])
        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), None]));
        assert_eq!(
            binary(&bools)?,
            "00000001000000010000001000000002000000010000000101ffffffff"
        );

        // SELECT ARRAY[1::int2,NULL]
        let int2: ArrayRef = Arc::new(Int16Array::from(vec![Some(1), None]));
        assert_eq!(text(&int2)?, "{1,NULL}");
        assert_eq!(
            binary(&int2)?,
            "0000000100000001000000150000000200000001000000020001ffffffff"
        );

        // SELECT ARRAY[1,NULL,3]::int4[]
        let int4: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        assert_eq!(text(&int4)?, "{1,NULL,3}");

        // SELECT ARRAY[1,2,3]::int8[]
        let int8: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        assert_eq!(text(&int8)?, "{1,2,3}");
        assert_eq!(
            binary(&int8)?,
            "000000010000000000000014000000030000000100000008000000000000000100000008\
            0000000000000002000000080000000000000003"
        );

        // SELECT ARRAY[1.5::float4]
        let float4: ArrayRef = Arc::new(Float32Array::from(vec![1.5]));
        assert_eq!(text(&float4)?, "{1.5}");
        assert_eq!(
            binary(&float4)?,
            "0000000100000000000002bc0000000100000001000000043fc00000"
        );

        // SELECT ARRAY['Infinity'::float8,'-Infinity','NaN',1.0,0.1,NULL]
        let float8: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::NAN),
            Some(1.0),
            Some(0.1),
            None,
        ]));
        assert_eq!(text(&float8)?, "{Infinity,-Infinity,NaN,1,0.1,NULL}");

        // SELECT ARRAY['2000-01-02'::date,NULL]
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(10958), None]));
        assert_eq!(text(&dates)?, "{2000-01-02,NULL}");
        assert_eq!(
            binary(&dates)?,
            "00000001000000010000043a00000002000000010000000400000001ffffffff"
        );

        // SELECT ARRAY[0.00001::numeric(10,5),NULL]
        let mut decimals =
            Decimal128Builder::with_capacity(2).with_data_type(DataType::Decimal128(10, 5));
        decimals.append_value(1);
        decimals.append_null();
        let decimals: ArrayRef = Arc::new(decimals.finish());
        assert_eq!(text(&decimals)?, "{0.00001,NULL}");
        assert_eq!(
            binary(&decimals)?,
            "0000000100000001000006a400000002000000010000000a0001fffe0000000503e8ffffffff"
        );

        // SELECT ARRAY['hi'::bytea,NULL]
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&b"hi"[..]), None]));
        assert_eq!(text(&bytes)?, r#"{"\\x6869",NULL}"#);
        assert_eq!(
            binary(&bytes)?,
            "0000000100000001000000110000000200000001000000026869ffffffff"
        );

        // The binary form of timestamps and intervals is the same as in Postgres. The text is
        // not: like a column of these types here, it keeps all six fraction digits and the
        // verbose interval style, which Postgres reads back to the same value.

        // SELECT array_send(ARRAY['2000-01-01 00:00:00.123'::timestamp,NULL])
        let timestamps: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
            Some(946684800123),
            None,
        ]));
        assert_eq!(
            binary(&timestamps)?,
            "00000001000000010000045a000000020000000100000008000000000001e078ffffffff"
        );

        // SELECT array_send(ARRAY['2000-01-01 00:00:00+00'::timestamptz]), in any zone notation
        for tz in ["UTC", "+00:00", "+03:00", "Europe/Berlin"] {
            let with_tz: ArrayRef =
                Arc::new(TimestampSecondArray::from(vec![Some(946684800)]).with_timezone(tz));
            assert_eq!(
                binary(&with_tz)?,
                "0000000100000000000004a00000000100000001000000080000000000000000"
            );
            assert_eq!(text(&with_tz)?, r#"{"2000-01-01 00:00:00.000000+00"}"#);
        }

        // SELECT array_send(ARRAY['1 year 2 mons'::interval])
        let intervals: ArrayRef = Arc::new(IntervalYearMonthArray::from(vec![Some(14)]));
        assert_eq!(
            binary(&intervals)?,
            "0000000100000000000004a2000000010000000100000010000000000000000000000000\
            0000000e"
        );

        Ok(())
    }

    #[test]
    fn test_list_timestamp_out_of_range_is_error() {
        use datafusion::arrow::array::TimestampSecondArray;

        // 9999-12-31 23:59:59, which i64 nanoseconds cannot hold
        let values: ArrayRef = Arc::new(TimestampSecondArray::from(vec![253402300799]));
        let expected = "Timestamp is out of range: 253402300799";

        let err = ListValue::new(values.clone())
            .to_text(&mut BytesMut::new())
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);
        let err = ListValue::new(values)
            .to_binary(&mut BytesMut::new())
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);
    }

    #[test]
    fn test_nested_list_is_error() {
        use crate::sql::df_type_to_pg_tid;
        use datafusion::arrow::{
            array::ListArray,
            datatypes::{DataType, Field, Int64Type},
        };

        let inner: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1)]),
        ]));
        let expected = "Nested lists are not supported";

        let err = ListValue::new(inner.clone())
            .to_text(&mut BytesMut::new())
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);
        let err = ListValue::new(inner.clone())
            .to_binary(&mut BytesMut::new())
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);

        let column = DataType::List(Arc::new(Field::new(
            "item",
            inner.data_type().clone(),
            true,
        )));
        let err = df_type_to_pg_tid(&column).unwrap_err();
        assert!(err.to_string().contains(expected), "{}", err);
    }

    #[tokio::test]
    async fn test_backend_writer_binary_numeric() -> Result<(), ConnectionError> {
        // DECLARE test BINARY CURSOR FOR SELECT CAST(1 as decimal(10, 5)) UNION ALL SELECT CAST(2 as decimal(25, 15));
        // fetch 2 in test;
        let mut cursor = Cursor::new(vec![]);

        let mut writer = BatchWriter::new(ResultFormat::AllBinary);
        writer.write_value(Decimal128Value::new(1, 5))?;
        writer.end_row()?;

        writer.write_value(Decimal128Value::new(2, 15))?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                // row
                68, 0, 0, 0, 20, 0, 1, 0, 0, 0, 10, 0, 1, 255, 254, 0, 0, 0, 5, 3, 232,
                // row
                68, 0, 0, 0, 20, 0, 1, 0, 0, 0, 10, 0, 1, 255, 252, 0, 0, 0, 15, 0, 20
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_writer_binary_int8_array() -> Result<(), ConnectionError> {
        let mut cursor = Cursor::new(vec![]);
        let mut writer = BatchWriter::new(ResultFormat::AllBinary);

        // Row 1
        let mut col = Int64Builder::with_capacity(3);
        col.append_value(1);
        col.append_value(2);
        col.append_value(3);

        writer.write_value(ListValue::new(Arc::new(col.finish()) as ArrayRef))?;
        writer.end_row()?;

        // Row 2
        let mut col = Int64Builder::with_capacity(3);
        col.append_null();
        col.append_value(2);
        col.append_null();

        writer.write_value(ListValue::new(Arc::new(col.finish()) as ArrayRef))?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                68, 0, 0, 0, 66, 0, 1, 0, 0, 0, 56, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 20, 0, 0, 0,
                3, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0,
                2, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 3, 68, 0, 0, 0, 50, 0, 1, 0, 0, 0, 40, 0, 0, 0,
                1, 0, 0, 0, 1, 0, 0, 0, 20, 0, 0, 0, 3, 0, 0, 0, 1, 255, 255, 255, 255, 0, 0, 0, 8,
                0, 0, 0, 0, 0, 0, 0, 2, 255, 255, 255, 255
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_writer_per_column_format() -> Result<(), ConnectionError> {
        // Simulates Tableau/JDBC: text for col0 (string), binary for col1 (int64), binary for col2 (f64)
        let mut cursor = Cursor::new(vec![]);

        let mut writer = BatchWriter::new(ResultFormat::PerColumn(vec![
            Format::Text,
            Format::Binary,
            Format::Binary,
        ]));
        writer.write_value("hello".to_string())?;
        writer.write_value(42_i64)?;
        writer.write_value(2.5_f64)?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                // row: "hello" as text, 42_i64 as binary, 2.5_f64 as binary
                68, 0, 0, 0, 39, 0, 3, 0, 0, 0, 5, 104, 101, 108, 108, 111, 0, 0, 0, 8, 0, 0, 0, 0,
                0, 0, 0, 42, 0, 0, 0, 8, 64, 4, 0, 0, 0, 0, 0, 0
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_writer_per_column_format_multiple_rows() -> Result<(), ConnectionError> {
        // Ensure per-column format resets correctly across rows
        let mut cursor = Cursor::new(vec![]);

        let mut writer =
            BatchWriter::new(ResultFormat::PerColumn(vec![Format::Text, Format::Binary]));

        writer.write_value("row1".to_string())?;
        writer.write_value(100_i64)?;
        writer.end_row()?;

        writer.write_value("row2".to_string())?;
        writer.write_value(200_i64)?;
        writer.end_row()?;

        buffer::write_direct(&mut BytesMut::new(), &mut cursor, writer).await?;

        assert_eq!(
            cursor.get_ref()[0..],
            vec![
                // row 1: "row1" as text, 100_i64 as binary
                68, 0, 0, 0, 26, 0, 2, 0, 0, 0, 4, 114, 111, 119, 49, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0,
                0, 100, // row 2: "row2" as text, 200_i64 as binary
                68, 0, 0, 0, 26, 0, 2, 0, 0, 0, 4, 114, 111, 119, 50, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0,
                0, 200
            ]
        );

        Ok(())
    }
}
