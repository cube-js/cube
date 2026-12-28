//! Functions with the names and the meaning they have in Trino, for queries that move from there.
//!
//! Aggregates turn into DataFusion's own ones when the plan is optimized, so workers never see them.

use crate::queryplanner::compat_udafs::compat_approx_percentile_cont;
use chrono::{
    DateTime, Datelike, Days, Duration, LocalResult, NaiveDate, NaiveDateTime, TimeZone, Utc,
};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, IntervalMonthDayNanoArray, StringArray,
    TimestampNanosecondArray,
};
use datafusion::arrow::compute::kernels::numeric::add;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Int64Type, IntervalMonthDayNano, TimeUnit, TimestampNanosecondType,
};
use datafusion::common::cast::as_string_array;
use datafusion::common::{exec_datafusion_err, exec_err, not_impl_err, plan_err, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction};
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    lit, when, Accumulator, AggregateUDF, AggregateUDFImpl, Expr, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::physical_plan::ColumnarValue;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;

pub fn trino_scalar_udfs() -> impl Iterator<Item = ScalarUDF> {
    [
        ScalarUDF::new_from_impl(DateDiff {
            signature: Signature::user_defined(Volatility::Immutable),
        }),
        ScalarUDF::new_from_impl(FromIso8601Timestamp {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }),
        ScalarUDF::new_from_impl(ToIso8601 {
            signature: Signature::user_defined(Volatility::Immutable),
        }),
        ScalarUDF::new_from_impl(WithTimezone {
            signature: Signature::exact(
                vec![timestamp_type(), DataType::Utf8],
                Volatility::Immutable,
            ),
        }),
        ScalarUDF::new_from_impl(JsonExtractScalar {
            signature: Signature::exact(vec![DataType::Utf8; 2], Volatility::Immutable),
        }),
        ScalarUDF::new_from_impl(Try {
            signature: Signature::any(1, Volatility::Immutable),
        }),
    ]
    .into_iter()
}

pub fn trino_aggregate_udfs() -> impl Iterator<Item = AggregateUDF> {
    [
        RenamedAggregate::MinBy,
        RenamedAggregate::MaxBy,
        RenamedAggregate::CountIf,
        RenamedAggregate::ApproxPercentile,
    ]
    .into_iter()
    .map(|function| {
        AggregateUDF::new_from_impl(TrinoAggregate {
            signature: function.signature(),
            function,
        })
    })
}

/// Timestamps of Cube Store are in UTC and have no time zone.
fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, None)
}

fn utc_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()))
}

fn map_strings(values: &ArrayRef, f: impl Fn(&str) -> Result<i64>) -> Result<Int64Array> {
    let values = as_string_array(values)?;
    values.iter().map(|v| v.map(&f).transpose()).collect()
}

/// Runs `f` on arrays of the arguments in `range`, which leaves out those read by [constant].
/// Returns a single value if all of these arguments are single values.
fn on_arrays(
    args: &ScalarFunctionArgs,
    range: Range<usize>,
    f: impl FnOnce(&[ArrayRef]) -> Result<ArrayRef>,
) -> Result<ColumnarValue> {
    let values = &args.args[range];
    let is_scalar = |arg: &ColumnarValue| matches!(arg, ColumnarValue::Scalar(_));
    let is_single = values.iter().all(is_scalar);
    let rows = if is_single { 1 } else { args.number_rows };
    let arrays = values.iter().map(|arg| arg.to_array(rows));
    let result = f(&arrays.collect::<Result<Vec<_>>>()?)?;
    Ok(if is_single {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
    } else {
        ColumnarValue::Array(result)
    })
}

/// The argument at `index`, which has to be the same for all rows. `None` is `NULL`.
fn constant<'a>(args: &'a ScalarFunctionArgs, index: usize, what: &str) -> Result<Option<&'a str>> {
    match &args.args[index] {
        ColumnarValue::Scalar(value) => match value.try_as_str() {
            Some(value) => Ok(value),
            None => exec_err!("The {what} must be a string"),
        },
        ColumnarValue::Array(_) => exec_err!("The {what} must be a constant"),
    }
}

/// A unit of `date_diff` and `date_add`.
#[derive(Debug, Clone, Copy)]
enum Unit {
    Months(i32),
    Days(i32),
    Nanos(i64),
}

impl FromStr for Unit {
    type Err = DataFusionError;

    fn from_str(name: &str) -> Result<Self> {
        const SECOND: i64 = 1_000_000_000;
        Ok(match name.to_ascii_lowercase().as_str() {
            "millisecond" => Self::Nanos(SECOND / 1000),
            "second" => Self::Nanos(SECOND),
            "minute" => Self::Nanos(60 * SECOND),
            "hour" => Self::Nanos(3600 * SECOND),
            "day" => Self::Days(1),
            "week" => Self::Days(7),
            "month" => Self::Months(1),
            "quarter" => Self::Months(3),
            "year" => Self::Months(12),
            _ => {
                return exec_err!(
                    "'{name}' is not a unit of time. Use millisecond, second, minute, hour, day, \
                     week, month, quarter or year"
                )
            }
        })
    }
}

impl Unit {
    fn interval(self, count: i64) -> Result<IntervalMonthDayNano> {
        let small = |unit: i32| i32::try_from(count).ok()?.checked_mul(unit);
        let interval = match self {
            Self::Months(unit) => small(unit).map(|m| IntervalMonthDayNano::new(m, 0, 0)),
            Self::Days(unit) => small(unit).map(|d| IntervalMonthDayNano::new(0, d, 0)),
            Self::Nanos(unit) => count
                .checked_mul(unit)
                .map(|n| IntervalMonthDayNano::new(0, 0, n)),
        };
        interval.ok_or_else(|| {
            exec_datafusion_err!("Can't add {count} units: the result is out of range")
        })
    }

    /// Whole units from one time to another. Fractions of a millisecond don't count, as in Trino.
    fn between(self, from: i64, to: i64) -> Result<i64> {
        const MILLI: i64 = 1_000_000;
        let (from, to) = (from.div_euclid(MILLI), to.div_euclid(MILLI));
        Ok(match self {
            Self::Nanos(unit) => (to - from) / (unit / MILLI),
            Self::Days(unit) => (to - from) / (i64::from(unit) * 24 * 3600 * 1000),
            Self::Months(unit) => {
                let months = if from <= to {
                    months_between(from, to)
                } else {
                    months_between(to, from).map(|months| -months)
                };
                let months = months.ok_or_else(|| exec_datafusion_err!("Time is out of range"))?;
                months / i64::from(unit)
            }
        })
    }
}

/// Whole months from one time, in milliseconds, to a later one. The last day of a month completes
/// the month even if the first time is on a later day: it is one month from January 31 to February 28.
fn months_between(from: i64, to: i64) -> Option<i64> {
    let from = DateTime::from_timestamp_millis(from)?.naive_utc();
    let to = DateTime::from_timestamp_millis(to)?.naive_utc();
    let month = |t: &NaiveDateTime| i64::from(t.year()) * 12 + i64::from(t.month());
    let is_last_day = to.checked_add_days(Days::new(1))?.day() == 1;
    let from_day = if is_last_day {
        from.day().min(to.day())
    } else {
        from.day()
    };
    let is_complete = (from_day, from.time()) <= (to.day(), to.time());
    Some(month(&to) - month(&from) - i64::from(!is_complete))
}

/// `date_add(unit, count, time)`. Keeps the type of the time.
pub fn date_add_units(args: &ScalarFunctionArgs) -> Result<ColumnarValue> {
    let Some(name) = constant(args, 0, "unit of date_add")? else {
        return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
            args.return_type(),
        )?));
    };
    let unit = Unit::from_str(name)?;
    let is_date = args.args[2].data_type() == DataType::Date32;
    if is_date && matches!(unit, Unit::Nanos(_)) {
        return exec_err!("Can't add '{name}' to a date. Cast it to a timestamp first");
    }
    on_arrays(args, 1..3, |arrays| {
        let counts = arrays[0].as_primitive::<Int64Type>();
        let intervals = counts
            .iter()
            .map(|count| count.map(|count| unit.interval(count)).transpose())
            .collect::<Result<IntervalMonthDayNanoArray>>()?;
        Ok(add(&arrays[1], &intervals)?)
    })
}

/// `date_diff(unit, from, to)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateDiff {
    signature: Signature,
}

impl ScalarUDFImpl for DateDiff {
    fn name(&self) -> &str {
        "date_diff"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [_, times @ ..] = arg_types else {
            return plan_err!("date_diff takes a unit and two dates or timestamps");
        };
        let is_time = |t: &DataType| {
            use DataType::{Date32, Null, Timestamp, Utf8};
            matches!(t, Date32 | Timestamp(_, _) | Utf8 | Null)
        };
        if times.len() != 2 || !times.iter().all(is_time) {
            return plan_err!(
                "date_diff takes a unit and two dates or timestamps, not {arg_types:?}"
            );
        }
        let time = utc_timestamp_type();
        Ok(vec![DataType::Utf8, time.clone(), time])
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(unit) = constant(&args, 0, "unit of date_diff")? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)));
        };
        let unit = Unit::from_str(unit)?;
        on_arrays(&args, 1..3, |arrays| {
            let from = arrays[0].as_primitive::<TimestampNanosecondType>();
            let to = arrays[1].as_primitive::<TimestampNanosecondType>();
            let differences = from.iter().zip(to).map(|times| match times {
                (Some(from), Some(to)) => unit.between(from, to).map(Some),
                _ => Ok(None),
            });
            Ok(Arc::new(differences.collect::<Result<Int64Array>>()?))
        })
    }
}

/// `from_iso8601_timestamp(string)`. Returns the time in UTC.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FromIso8601Timestamp {
    signature: Signature,
}

impl ScalarUDFImpl for FromIso8601Timestamp {
    fn name(&self) -> &str {
        "from_iso8601_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(timestamp_type())
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        on_arrays(&args, 0..1, |arrays| {
            let times = map_strings(&arrays[0], |text| {
                let time = parse_iso8601(text)
                    .ok_or_else(|| exec_datafusion_err!("'{text}' is not an ISO 8601 timestamp"))?;
                time.and_utc()
                    .timestamp_nanos_opt()
                    .ok_or_else(|| exec_datafusion_err!("'{text}' is out of range"))
            })?;
            let times = times.reinterpret_cast::<TimestampNanosecondType>();
            Ok(Arc::new(times))
        })
    }
}

/// Reads `YYYY[-MM[-DD]][T[HH[:MM[:SS]]][.fraction][Z|±HH[[:]MM]]]`.
fn parse_iso8601(text: &str) -> Option<NaiveDateTime> {
    let (date, time) = match text.split_once(['T', 't']) {
        Some((date, time)) => (date, time),
        None => (text, ""),
    };
    let mut parts = date.split('-');
    let year = parts.next()?;
    if year.len() != 4 {
        return None;
    }
    let year = number(year, 4)?;
    let month = parts.next().map_or(Some(1), |month| number(month, 2))?;
    let day = parts.next().map_or(Some(1), |day| number(day, 2))?;
    if parts.next().is_some() {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month, day)?;

    let zone_start = time.find(['Z', 'z', '+', '-']).unwrap_or(time.len());
    let (time, zone) = time.split_at(zone_start);
    let (whole, fraction) = match time.find(['.', ',']) {
        Some(point) => (&time[..point], Some(&time[point + 1..])),
        None => (time, None),
    };
    // In nanoseconds.
    let mut unit = 24 * 3600 * 1_000_000_000_i64;
    let mut since_midnight = 0;
    if !whole.is_empty() {
        for (index, part) in whole.split(':').enumerate() {
            let limit = [24, 60, 60].get(index)?;
            let part = i64::from(number(part, 2)?);
            if part >= *limit {
                return None;
            }
            unit /= limit;
            since_midnight += part * unit;
        }
    }
    // Belongs to the last part, whichever it is.
    if let Some(fraction) = fraction {
        let is_number = !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit());
        if !is_number || whole.is_empty() {
            return None;
        }
        let digits = &fraction[..fraction.len().min(9)];
        let scale = 10_i128.pow(digits.len() as u32);
        let part = i128::from(unit) * digits.parse::<i128>().ok()? / scale;
        since_midnight += i64::try_from(part).ok()?;
    }

    let time = date.and_hms_opt(0, 0, 0)? + Duration::nanoseconds(since_midnight);
    time.checked_sub_signed(Duration::minutes(zone_minutes(zone)?))
}

/// Digits only, up to `max_len` of them.
fn number(text: &str, max_len: usize) -> Option<u32> {
    let is_number = (1..=max_len).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_digit());
    is_number.then(|| text.parse().ok()).flatten()
}

fn zone_minutes(zone: &str) -> Option<i64> {
    if matches!(zone, "" | "Z" | "z") {
        return Some(0);
    }
    let (sign, digits) = zone.split_at(1);
    let digits = match digits.split_once(':') {
        Some((hours, minutes)) if hours.len() == 2 && minutes.len() == 2 => {
            format!("{hours}{minutes}")
        }
        Some(_) => return None,
        None => digits.to_string(),
    };
    let (hours, minutes) = match digits.len() {
        2 => (number(&digits, 2)?, 0),
        4 => {
            let digits = number(&digits, 4)?;
            (digits / 100, digits % 100)
        }
        _ => return None,
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    let minutes = i64::from(hours * 60 + minutes);
    match sign {
        "+" => Some(minutes),
        "-" => Some(-minutes),
        _ => None,
    }
}

/// `to_iso8601(time)`. Writes three digits of the second, or as many as needed to keep the value.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToIso8601 {
    signature: Signature,
}

impl ScalarUDFImpl for ToIso8601 {
    fn name(&self) -> &str {
        "to_iso8601"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [DataType::Date32] => Ok(vec![DataType::Date32]),
            [DataType::Timestamp(_, zone)] => Ok(vec![DataType::Timestamp(
                TimeUnit::Nanosecond,
                zone.clone(),
            )]),
            [DataType::Null] => Ok(vec![timestamp_type()]),
            _ => plan_err!("to_iso8601 takes a date or a timestamp, not {arg_types:?}"),
        }
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        on_arrays(&args, 0..1, |arrays| {
            let texts: StringArray = match arrays[0].data_type() {
                DataType::Date32 => {
                    let dates = arrays[0].as_primitive::<Date32Type>();
                    (0..dates.len())
                        .map(|row| (!dates.is_null(row)).then(|| dates.value_as_date(row))?)
                        .map(|date| date.map(|date| date.to_string()))
                        .collect()
                }
                _ => write_times(arrays[0].as_primitive::<TimestampNanosecondType>())?,
            };
            Ok(Arc::new(texts))
        })
    }
}

fn write_times(times: &TimestampNanosecondArray) -> Result<StringArray> {
    let zone = times.timezone().map(Tz::from_str).transpose()?;
    let texts = times.iter().map(|time| {
        let time = DateTime::from_timestamp_nanos(time?);
        let nanos = time.timestamp_subsec_nanos();
        let seconds = if nanos % 1_000_000 == 0 {
            "%Y-%m-%dT%H:%M:%S%.3f"
        } else if nanos % 1000 == 0 {
            "%Y-%m-%dT%H:%M:%S%.6f"
        } else {
            "%Y-%m-%dT%H:%M:%S%.9f"
        };
        let Some(zone) = &zone else {
            return Some(time.format(seconds).to_string());
        };
        let time = time.with_timezone(zone);
        let offset = time.format("%:z").to_string();
        let offset = if offset == "+00:00" { "Z" } else { &offset };
        Some(format!("{}{offset}", time.format(seconds)))
    });
    Ok(texts.collect())
}

/// `with_timezone(timestamp, zone)`: the moment at which clocks in the zone show the timestamp.
#[derive(Debug, PartialEq, Eq, Hash)]
struct WithTimezone {
    signature: Signature,
}

impl ScalarUDFImpl for WithTimezone {
    fn name(&self) -> &str {
        "with_timezone"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(utc_timestamp_type())
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(zone) = constant(&args, 1, "time zone")? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                &utc_timestamp_type(),
            )?));
        };
        let zone =
            Tz::from_str(zone).map_err(|_| exec_datafusion_err!("'{zone}' is not a time zone"))?;
        on_arrays(&args, 0..1, |arrays| {
            let times = arrays[0].as_primitive::<TimestampNanosecondType>();
            let times: TimestampNanosecondArray = times.try_unary(|time| {
                let local = DateTime::from_timestamp_nanos(time).naive_utc();
                to_utc(local, &zone)
                    .and_then(|time| time.timestamp_nanos_opt())
                    .ok_or_else(|| exec_datafusion_err!("'{local}' is out of range"))
            })?;
            Ok(Arc::new(times.with_timezone("+00:00")))
        })
    }
}

/// Of two moments with this time, takes the first. A time that clocks skip moves by what they skip.
fn to_utc(local: NaiveDateTime, zone: &Tz) -> Option<DateTime<Utc>> {
    match zone.from_local_datetime(&local) {
        LocalResult::Single(time) | LocalResult::Ambiguous(time, _) => {
            return Some(time.with_timezone(&Utc))
        }
        LocalResult::None => {}
    }
    // No zone has skipped more than a day.
    let steps = (1..=100).map(|quarters| Duration::minutes(15 * quarters));
    let before = steps.map(|step| {
        zone.from_local_datetime(&(local - step))
            .latest()
            .map(|t| (t, step))
    });
    let (time, step) = before.flatten().next()?;
    Some(time.with_timezone(&Utc) + step)
}

/// `json_extract_scalar(json, path)`. Objects, arrays, `null` and malformed JSON give `NULL`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonExtractScalar {
    signature: Signature,
}

impl ScalarUDFImpl for JsonExtractScalar {
    fn name(&self) -> &str {
        "json_extract_scalar"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(path) = constant(&args, 1, "JSON path")? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
        };
        let path = parse_json_path(path)
            .ok_or_else(|| exec_datafusion_err!("Invalid JSON path: '{path}'"))?;
        on_arrays(&args, 0..1, |arrays| {
            let texts = as_string_array(&arrays[0])?.iter();
            let values = texts.map(|text| extract_scalar(text?, &path));
            Ok(Arc::new(values.collect::<StringArray>()))
        })
    }
}

/// Reads `$`, followed by `.key`, `[key]`, `["key"]` and `[0]`.
fn parse_json_path(path: &str) -> Option<Vec<String>> {
    fn plain_key(rest: &str) -> Option<(String, &str)> {
        let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ':';
        let end = rest.find(|c| !is_plain(c)).unwrap_or(rest.len());
        (end > 0).then(|| (rest[..end].to_string(), &rest[end..]))
    }
    fn quoted_key(rest: &str) -> Option<(String, &str)> {
        let mut key = String::new();
        let mut chars = rest.char_indices();
        loop {
            match chars.next()? {
                (end, '"') => return Some((key, &rest[end + 1..])),
                (_, '\\') => match chars.next()?.1 {
                    c @ ('"' | '\\') => key.push(c),
                    _ => return None,
                },
                (_, c) => key.push(c),
            }
        }
    }

    let mut keys = Vec::new();
    let mut rest = path.strip_prefix('$')?;
    while !rest.is_empty() {
        let key;
        if let Some(after) = rest.strip_prefix('.') {
            (key, rest) = plain_key(after)?;
        } else {
            let after = rest.strip_prefix('[')?;
            (key, rest) = match after.strip_prefix('"') {
                Some(after) => quoted_key(after)?,
                None => plain_key(after)?,
            };
            rest = rest.strip_prefix(']')?;
        }
        keys.push(key);
    }
    Some(keys)
}

fn extract_scalar(json: &str, path: &[String]) -> Option<String> {
    let mut found = None;
    let mut json = serde_json::Deserializer::from_str(json);
    // Text after the value may be malformed.
    let _ = Find {
        path,
        found: &mut found,
    }
    .deserialize(&mut json);
    let found = found?;
    match found.as_bytes().first()? {
        b'"' => serde_json::from_str(found).ok(),
        b'{' | b'[' | b'n' => None,
        _ => Some(found.to_string()),
    }
}

/// Walks to the value at `path` without building the others.
struct Find<'a, 'de> {
    path: &'a [String],
    found: &'a mut Option<&'de str>,
}

impl<'de> DeserializeSeed<'de> for Find<'_, 'de> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, value: D) -> Result<(), D::Error> {
        if self.path.is_empty() {
            *self.found = Some(<&RawValue>::deserialize(value)?.get());
            return Ok(());
        }
        value.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Find<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object or an array")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(is_key) = map.next_key_seed(IsKey(&self.path[0]))? {
            if is_key {
                let path = &self.path[1..];
                let found = self.found;
                return map.next_value_seed(Find { path, found });
            }
            map.next_value::<IgnoredAny>()?;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        let Ok(index) = self.path[0].parse::<usize>() else {
            return Ok(());
        };
        for _ in 0..index {
            if items.next_element::<IgnoredAny>()?.is_none() {
                return Ok(());
            }
        }
        let path = &self.path[1..];
        let found = self.found;
        items.next_element_seed(Find { path, found })?;
        Ok(())
    }
}

/// Compares a key without keeping it.
struct IsKey<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for IsKey<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, key: D) -> Result<bool, D::Error> {
        key.deserialize_str(self)
    }
}

impl Visitor<'_> for IsKey<'_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E>(self, key: &str) -> Result<bool, E> {
        Ok(key == self.0)
    }
}

/// `try(expression)`: `NULL` instead of an error. The arguments of a function are evaluated before
/// it, so this turns the expression into one that doesn't fail for any value. An invalid JSON path is
/// a mistake in the query and stays an error.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Try {
    signature: Signature,
}

impl ScalarUDFImpl for Try {
    fn name(&self) -> &str {
        "try"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn simplify(&self, args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let expr = args.into_iter().next();
        let expr = expr.ok_or_else(|| exec_datafusion_err!("try takes one argument"))?;
        Ok(ExprSimplifyResult::Simplified(null_on_failure(expr)?))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        not_impl_err!("try can't be used here")
    }
}

/// Knows only expressions in which a `NULL` in place of a failed part makes the whole `NULL`.
fn null_on_failure(expr: Expr) -> Result<Expr> {
    Ok(match expr {
        Expr::Literal(_, _) | Expr::Column(_) => expr,
        Expr::Cast(cast) => {
            let expr = Box::new(null_on_failure(*cast.expr)?);
            Expr::TryCast(TryCast::new_from_field(expr, cast.field))
        }
        Expr::TryCast(cast) => {
            let expr = Box::new(null_on_failure(*cast.expr)?);
            Expr::TryCast(TryCast::new_from_field(expr, cast.field))
        }
        Expr::ScalarFunction(ScalarFunction { func, args })
            if func.name() == "json_extract_scalar" =>
        {
            let args = args
                .into_iter()
                .map(null_on_failure)
                .collect::<Result<_>>()?;
            Expr::ScalarFunction(ScalarFunction { func, args })
        }
        _ => {
            return plan_err!(
                "try takes a column, CAST or json_extract_scalar, not {expr}. To divide, use \
                 a / NULLIF(b, 0)"
            )
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RenamedAggregate {
    MinBy,
    MaxBy,
    CountIf,
    ApproxPercentile,
}

impl RenamedAggregate {
    fn signature(self) -> Signature {
        match self {
            Self::MinBy | Self::MaxBy => Signature::any(2, Volatility::Immutable),
            Self::CountIf => Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
            Self::ApproxPercentile => {
                Signature::exact(vec![DataType::Float64; 2], Volatility::Immutable)
            }
        }
    }
}

/// An aggregate that DataFusion has in another form.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TrinoAggregate {
    function: RenamedAggregate,
    signature: Signature,
}

impl AggregateUDFImpl for TrinoAggregate {
    fn name(&self) -> &str {
        match self.function {
            RenamedAggregate::MinBy => "min_by",
            RenamedAggregate::MaxBy => "max_by",
            RenamedAggregate::CountIf => "count_if",
            RenamedAggregate::ApproxPercentile => "approx_percentile",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            RenamedAggregate::CountIf => DataType::Int64,
            _ => arg_types[0].clone(),
        })
    }

    fn is_nullable(&self) -> bool {
        self.function != RenamedAggregate::CountIf
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        match self.function {
            RenamedAggregate::CountIf => Ok(ScalarValue::Int64(Some(0))),
            _ => ScalarValue::try_from(data_type),
        }
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        not_impl_err!("{} doesn't support OVER", self.name())
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        let function = self.function;
        Some(Box::new(move |mut aggregate: AggregateFunction, _| {
            rename(function, &mut aggregate)?;
            Ok(Expr::AggregateFunction(aggregate))
        }))
    }
}

fn rename(function: RenamedAggregate, aggregate: &mut AggregateFunction) -> Result<()> {
    let params = &mut aggregate.params;
    match function {
        RenamedAggregate::MinBy | RenamedAggregate::MaxBy => {
            let Some(by) = params.args.pop() else {
                return plan_err!("{} takes two arguments", aggregate.func.name());
            };
            let Some(value) = params.args.pop() else {
                return plan_err!("{} takes two arguments", aggregate.func.name());
            };
            // Rows without `by` come last. They count only if there are no others.
            params.args = vec![when(by.clone().is_not_null(), value).end()?];
            params.order_by = vec![by.sort(function == RenamedAggregate::MinBy, false)];
            params.distinct = false;
            params.null_treatment = None;
            aggregate.func = first_value_udaf();
        }
        RenamedAggregate::CountIf => {
            let Some(condition) = params.args.pop() else {
                return plan_err!("count_if takes a condition");
            };
            params.args = vec![when(condition, lit(1_i64)).end()?];
            aggregate.func = count_udaf();
        }
        RenamedAggregate::ApproxPercentile => {
            // Workers find the function by its name, so it has to be the registered one.
            aggregate.func = Arc::new(compat_approx_percentile_cont());
        }
    }
    Ok(())
}
