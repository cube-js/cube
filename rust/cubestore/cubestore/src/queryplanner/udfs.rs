use crate::queryplanner::compat_udafs::compat_aggregate_udfs;
use crate::queryplanner::compat_udfs::compat_scalar_udfs;
use crate::queryplanner::hll::{Hll, HllUnion};
use crate::queryplanner::info_schema::timestamp_nanos_or_panic;
use crate::queryplanner::numeric_ops::numeric_op_udfs;
use crate::queryplanner::trino_udfs::{date_add_units, trino_aggregate_udfs, trino_scalar_udfs};
use crate::queryplanner::udf_xirr::{XirrUDF, XIRR_UDAF_NAME};
use crate::CubeError;
use chrono::{DateTime, Datelike, Duration, Months, NaiveDateTime};
use cubehll::HllSketch;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, StringArray, TimestampNanosecondArray, UInt64Builder,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion::common::cast::{as_binary_array, as_string_array};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, Expr, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility, TIMEZONE_WILDCARD,
};
use datafusion::physical_plan::{Accumulator, ColumnarValue};
use datafusion::scalar::ScalarValue;
use serde_derive::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;

pub fn registerable_scalar_udfs_iter() -> impl Iterator<Item = ScalarUDF> {
    [
        ScalarUDF::new_from_impl(HllCardinality::new()),
        ScalarUDF::new_from_impl(DateBin::new()),
        ScalarUDF::new_from_impl(DateAddSub::new_add()),
        ScalarUDF::new_from_impl(DateAddSub::new_sub()),
        ScalarUDF::new_from_impl(UnixTimestamp::new()),
        ScalarUDF::new_from_impl(ConvertTz::new()),
        ScalarUDF::new_from_impl(Now::new()),
    ]
    .into_iter()
    .chain(compat_scalar_udfs())
    .chain(trino_scalar_udfs())
    .chain(numeric_op_udfs())
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize)]
pub enum CubeAggregateUDFKind {
    MergeHll, // merge(), accepting the HyperLogLog sketches.
    Xirr,
}

pub fn registerable_aggregate_udfs_iter() -> impl Iterator<Item = AggregateUDF> {
    [
        AggregateUDF::new_from_impl(HllMergeUDF::new()),
        AggregateUDF::new_from_impl(ApproxSetUDF::new()),
        AggregateUDF::new_from_impl(XirrUDF::new()),
    ]
    .into_iter()
    .chain(compat_aggregate_udfs())
    .chain(trino_aggregate_udfs())
}

pub fn aggregate_udf_by_kind(k: CubeAggregateUDFKind) -> AggregateUDF {
    match k {
        CubeAggregateUDFKind::MergeHll => AggregateUDF::new_from_impl(HllMergeUDF::new()),
        CubeAggregateUDFKind::Xirr => AggregateUDF::new_from_impl(XirrUDF::new()),
    }
}

/// Note that only full match counts. Pass lowercase names.
pub fn aggregate_kind_by_name(n: &str) -> Option<CubeAggregateUDFKind> {
    if n == "merge" {
        return Some(CubeAggregateUDFKind::MergeHll);
    }
    if n == XIRR_UDAF_NAME {
        return Some(CubeAggregateUDFKind::Xirr);
    }
    return None;
}

// The rest of the file are implementations of the various functions that we have.
// TODO: add custom type and use it instead of `Binary` for HLL columns.

#[derive(Debug, PartialEq, Eq, Hash)]
struct Now {
    signature: Signature,
}

impl Now {
    fn new() -> Self {
        Now {
            signature: Self::signature(),
        }
    }

    fn signature() -> Signature {
        Signature::exact(Vec::new(), Volatility::Stable)
    }
}

impl ScalarUDFImpl for Now {
    fn name(&self) -> &str {
        "NOW"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Nanosecond, None))
    }

    fn invoke_with_args(
        &self,
        _args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let t = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
            Ok(t) => t,
            Err(e) => {
                return Err(DataFusionError::Internal(format!(
                    "Failed to get current timestamp: {}",
                    e
                )))
            }
        };

        let nanos = match i64::try_from(t.as_nanos()) {
            Ok(t) => t,
            Err(e) => {
                return Err(DataFusionError::Internal(format!(
                    "Failed to convert timestamp to i64: {}",
                    e
                )))
            }
        };

        Ok(ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(
            Some(nanos),
            None,
        )))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct UnixTimestamp {
    signature: Signature,
}

impl UnixTimestamp {
    pub fn new() -> Self {
        UnixTimestamp {
            signature: Self::signature(),
        }
    }
    fn signature() -> Signature {
        Signature::exact(Vec::new(), Volatility::Stable)
    }
}

impl ScalarUDFImpl for UnixTimestamp {
    fn name(&self) -> &str {
        "unix_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        _args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let t = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
            Ok(t) => t,
            Err(e) => {
                return Err(DataFusionError::Internal(format!(
                    "Failed to get current timestamp: {}",
                    e
                )))
            }
        };

        let seconds = match i64::try_from(t.as_secs()) {
            Ok(t) => t,
            Err(e) => {
                return Err(DataFusionError::Internal(format!(
                    "Failed to convert timestamp to i64: {}",
                    e
                )))
            }
        };

        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(seconds))))
    }

    fn simplify(
        &self,
        _args: Vec<Expr>,
        info: &SimplifyContext,
    ) -> datafusion::common::Result<ExprSimplifyResult> {
        let Some(start_time) = info.query_execution_start_time() else {
            return Ok(ExprSimplifyResult::Original(_args));
        };
        let unix_time = start_time.timestamp();
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            ScalarValue::Int64(Some(unix_time)),
            None,
        )))
    }
}

fn interval_dt_duration(interval_days: i32, interval_nanos: i64) -> Duration {
    Duration::days(interval_days as i64) + Duration::nanoseconds(interval_nanos)
}

fn add_months(dt: NaiveDateTime, months: i32) -> Option<NaiveDateTime> {
    if months >= 0 {
        dt.checked_add_months(Months::new(months as u32))
    } else {
        dt.checked_sub_months(Months::new(months.unsigned_abs()))
    }
}

fn calc_intervals(start: NaiveDateTime, end: NaiveDateTime, interval: i32) -> i32 {
    let mut whole_months =
        (end.year() - start.year()) * 12 + end.month() as i32 - start.month() as i32;
    // Compare against the clamped step: from a 31st origin, Nov 30 is a whole month past Oct 31.
    if add_months(start, whole_months).map_or(false, |step| step > end) {
        whole_months -= 1;
    }

    whole_months.div_euclid(interval)
}

/// Calculate date_bin timestamp for source date for year-month interval
fn calc_bin_timestamp_ym(origin: NaiveDateTime, source: &i64, interval: i32) -> NaiveDateTime {
    let timestamp = naive_datetime_from_timestamp_or_panic(
        *source / 1_000_000_000,
        (*source % 1_000_000_000) as u32,
    );
    let num_intervals = calc_intervals(origin, timestamp, interval);
    let nearest_date = if num_intervals >= 0 {
        origin
            .date()
            .checked_add_months(Months::new((num_intervals * interval) as u32))
            .unwrap_or(origin.date())
    } else {
        origin
            .date()
            .checked_sub_months(Months::new((-num_intervals * interval) as u32))
            .unwrap_or(origin.date())
    };

    NaiveDateTime::new(nearest_date, origin.time())
}

// TODO upgrade DF: Pass up error, don't panic (even if the panic should be super rare)
pub fn naive_datetime_from_timestamp_or_panic(secs: i64, nsecs: u32) -> NaiveDateTime {
    DateTime::from_timestamp(secs, nsecs)
        .expect("invalid or out-of-range datetime")
        .naive_utc()
}

/// Calculate date_bin timestamp for source date for date-time interval
fn calc_bin_timestamp_dt(
    origin: NaiveDateTime,
    source: &i64,
    interval_days: i32,
    interval_nanos: i64,
) -> NaiveDateTime {
    let timestamp = naive_datetime_from_timestamp_or_panic(
        *source / 1_000_000_000,
        (*source % 1_000_000_000) as u32,
    );
    let diff = timestamp - origin;
    let interval_duration = interval_dt_duration(interval_days, interval_nanos);
    let num_intervals =
        diff.num_nanoseconds().unwrap_or(0) / interval_duration.num_nanoseconds().unwrap_or(1);
    let mut nearest_timestamp = origin
        .checked_add_signed(interval_duration * num_intervals as i32)
        .unwrap_or(origin);

    if diff.num_nanoseconds().unwrap_or(0) < 0 {
        nearest_timestamp = nearest_timestamp
            .checked_sub_signed(interval_duration)
            .unwrap_or(origin);
    }

    nearest_timestamp
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateBin {
    signature: Signature,
}
impl DateBin {
    fn new() -> DateBin {
        DateBin {
            signature: Signature {
                type_signature: TypeSignature::OneOf(vec![
                    TypeSignature::Exact(vec![
                        DataType::Interval(IntervalUnit::YearMonth),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Interval(IntervalUnit::DayTime),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Interval(IntervalUnit::MonthDayNano),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                    ]),
                ]),
                volatility: Volatility::Immutable,
                parameter_names: None,
            },
        }
    }
}

impl ScalarUDFImpl for DateBin {
    fn name(&self) -> &str {
        "date_bin"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Timestamp(TimeUnit::Nanosecond, None))
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<ColumnarValue, DataFusionError> {
        let inputs = &args.args[..];
        assert_eq!(inputs.len(), 3);
        let interval = match &inputs[0] {
            ColumnarValue::Scalar(i) => i.clone(),
            _ => {
                // We leave this case out for simplicity.
                // CubeStore does not allow intervals inside tables, so this is super rare.
                return Err(DataFusionError::Execution(format!(
                    "Only scalar intervals are supported in DATE_BIN"
                )));
            }
        };

        let origin = match &inputs[2] {
            ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(Some(o), _tz)) => {
                // The DF 42.2.0 upgrade added timezone values.  A comment about this in
                // handle_year_month.
                naive_datetime_from_timestamp_or_panic(
                    *o / 1_000_000_000,
                    (*o % 1_000_000_000) as u32,
                )
            }
            ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, _)) => {
                return Err(DataFusionError::Execution(format!(
                    "Third argument (origin) of DATE_BIN must be a non-null timestamp"
                )));
            }
            _ => {
                // Leaving out other rare cases.
                // The initial need for the date_bin comes from custom granularities support
                // and there will always be a scalar origin point
                return Err(DataFusionError::Execution(format!(
                    "Only scalar origins are supported in DATE_BIN"
                )));
            }
        };

        fn handle_year_month(
            inputs: &[ColumnarValue],
            origin: NaiveDateTime,
            interval: i32,
        ) -> Result<ColumnarValue, DataFusionError> {
            match &inputs[1] {
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, _)) => Ok(
                    ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, None)),
                ),
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(Some(t), _tz)) => {
                    let nearest_timestamp = calc_bin_timestamp_ym(origin, t, interval);

                    // The DF 42.2.0 upgrade added timezone values.  DF's date_bin drops this time zone
                    // information.  For now we just ignore time zone if present and in that case
                    // use UTC time zone for all calculations, and remove the time zone from the
                    // return value.
                    Ok(ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(
                        Some(timestamp_nanos_or_panic(&nearest_timestamp.and_utc())),
                        None,
                    )))
                }
                ColumnarValue::Array(arr) if arr.as_any().is::<TimestampNanosecondArray>() => {
                    let ts_array = arr
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();

                    // Replicating the time zone decision in the scalar case (by not using
                    // `.with_time_zone(ts_array.timezone())`).
                    let mut builder = TimestampNanosecondArray::builder(ts_array.len());

                    for i in 0..ts_array.len() {
                        if ts_array.is_null(i) {
                            builder.append_null();
                        } else {
                            let ts = ts_array.value(i);
                            let nearest_timestamp = calc_bin_timestamp_ym(origin, &ts, interval);
                            builder.append_value(timestamp_nanos_or_panic(
                                &nearest_timestamp.and_utc(),
                            ));
                        }
                    }

                    Ok(ColumnarValue::Array(Arc::new(builder.finish()) as ArrayRef))
                }
                _ => {
                    return Err(DataFusionError::Execution(format!(
                        "Second argument of DATE_BIN must be a non-null timestamp"
                    )));
                }
            }
        }

        fn handle_day_time(
            inputs: &[ColumnarValue],
            origin: NaiveDateTime,
            interval_days: i32,
            interval_nanos: i64,
        ) -> Result<ColumnarValue, DataFusionError> {
            match &inputs[1] {
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, _)) => Ok(
                    ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, None)),
                ),
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(Some(t), _tz)) => {
                    // As with handle_year_month, no use of the time zone.
                    let nearest_timestamp =
                        calc_bin_timestamp_dt(origin, t, interval_days, interval_nanos);

                    Ok(ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(
                        Some(timestamp_nanos_or_panic(&nearest_timestamp.and_utc())),
                        None,
                    )))
                }
                ColumnarValue::Array(arr) if arr.as_any().is::<TimestampNanosecondArray>() => {
                    let ts_array = arr
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();

                    // As with handle_year_month (and the scalar case above), no use of `ts_array.timezone()`.
                    let mut builder = TimestampNanosecondArray::builder(ts_array.len());

                    for i in 0..ts_array.len() {
                        if ts_array.is_null(i) {
                            builder.append_null();
                        } else {
                            let ts = ts_array.value(i);
                            let nearest_timestamp =
                                calc_bin_timestamp_dt(origin, &ts, interval_days, interval_nanos);
                            builder.append_value(timestamp_nanos_or_panic(
                                &nearest_timestamp.and_utc(),
                            ));
                        }
                    }

                    Ok(ColumnarValue::Array(Arc::new(builder.finish()) as ArrayRef))
                }
                _ => {
                    return Err(DataFusionError::Execution(format!(
                        "Second argument of DATE_BIN must be a non-null timestamp"
                    )));
                }
            }
        }

        match interval {
            ScalarValue::IntervalYearMonth(Some(interval)) => {
                handle_year_month(inputs, origin, interval)
            }
            ScalarValue::IntervalDayTime(Some(interval)) => handle_day_time(
                inputs,
                origin,
                interval.days,
                (interval.milliseconds as i64) * 1_000_000,
            ),
            ScalarValue::IntervalMonthDayNano(Some(month_day_nano)) => {
                // We handle months or day/time but not combinations of month with day/time.
                // Potential reasons:  Before the upgrade to DF 42.2.0, there was no
                // IntervalMonthDayNano.  Also, custom granularities support doesn't need it.
                // (Also, how would it behave?)
                if month_day_nano.months != 0 {
                    if month_day_nano.days == 0 && month_day_nano.nanoseconds == 0 {
                        handle_year_month(inputs, origin, month_day_nano.months)
                    } else {
                        Err(DataFusionError::Execution(format!(
                            "Unsupported interval type (mixed month with day/time interval): {:?}",
                            interval
                        )))
                    }
                } else {
                    handle_day_time(
                        inputs,
                        origin,
                        month_day_nano.days,
                        month_day_nano.nanoseconds,
                    )
                }
            }
            _ => Err(DataFusionError::Execution(format!(
                "Unsupported interval type: {:?}",
                interval
            ))),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateAddSub {
    is_add: bool,
    signature: Signature,
}

impl DateAddSub {
    pub fn new(is_add: bool) -> DateAddSub {
        let tz_wildcard: Arc<str> = Arc::from(TIMEZONE_WILDCARD);
        DateAddSub {
            is_add,
            signature: Signature {
                type_signature: TypeSignature::OneOf(vec![
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Interval(IntervalUnit::YearMonth),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Interval(IntervalUnit::DayTime),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, None),
                        DataType::Interval(IntervalUnit::MonthDayNano),
                    ]),
                    // We wanted this for NOW(), which has "+00:00" time zone.  Using
                    // TIMEZONE_WILDCARD to favor DST-related questions over "UTC" == "+00:00"
                    // questions.  MySQL doesn't have a timezone as this function is applied, and we
                    // simply invoke DF's date + interval behavior.
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, Some(tz_wildcard.clone())),
                        DataType::Interval(IntervalUnit::YearMonth),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, Some(tz_wildcard.clone())),
                        DataType::Interval(IntervalUnit::DayTime),
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::Timestamp(TimeUnit::Nanosecond, Some(tz_wildcard)),
                        DataType::Interval(IntervalUnit::MonthDayNano),
                    ]),
                ]),
                volatility: Volatility::Immutable,
                parameter_names: None,
            },
        }
    }
    pub fn new_add() -> DateAddSub {
        let mut function = Self::new(true);
        if let TypeSignature::OneOf(variants) = &mut function.signature.type_signature {
            // `date_add(unit, count, time)`, as in Trino.
            let times = [
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(TIMEZONE_WILDCARD.into())),
            ];
            variants.extend(
                times.map(|time| TypeSignature::Exact(vec![DataType::Utf8, DataType::Int64, time])),
            );
        }
        function
    }
    pub fn new_sub() -> DateAddSub {
        Self::new(false)
    }
}

impl DateAddSub {
    fn name_static(&self) -> &'static str {
        match self.is_add {
            true => "date_add",
            false => "date_sub",
        }
    }
}

impl ScalarUDFImpl for DateAddSub {
    fn name(&self) -> &str {
        self.name_static()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        if let [_, _, time] = arg_types {
            return Ok(time.clone());
        }
        if arg_types.len() != 2 {
            return Err(DataFusionError::Internal(format!(
                "DateAddSub return_type expects 2 arguments, got {:?}",
                arg_types
            )));
        }
        match (&arg_types[0], &arg_types[1]) {
            (ts @ DataType::Timestamp(_, _), DataType::Interval(_)) => Ok(ts.clone()),
            _ => Err(DataFusionError::Internal(format!(
                "DateAddSub return_type expects Timestamp and Interval arguments, got {:?}",
                arg_types
            ))),
        }
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<ColumnarValue, DataFusionError> {
        if args.args.len() == 3 {
            return date_add_units(&args);
        }
        let inputs = &args.args[..];
        use datafusion::arrow::compute::kernels::numeric::add;
        use datafusion::arrow::compute::kernels::numeric::sub;
        assert_eq!(inputs.len(), 2);
        // DF 42.2.0 already has date + interval or date - interval.  Note that `add` and `sub` are
        // public (defined in arrow_arith), while timestamp-specific functions they invoke,
        // Arrow's `arithmetic_op` and then `timestamp_op::<TimestampNanosecondType>`, are not.
        datafusion::physical_expr_common::datum::apply(
            &inputs[0],
            &inputs[1],
            if self.is_add { add } else { sub },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HllCardinality {
    signature: Signature,
}
impl HllCardinality {
    pub fn new() -> HllCardinality {
        let signature = Signature::new(
            TypeSignature::Exact(vec![DataType::Binary]),
            Volatility::Immutable,
        );

        HllCardinality { signature }
    }

    /// Lets us call [`ScalarFunctionExpr::new`] in some cases without elaborately computing return
    /// type or using [`ScalarFunctionExpr::try_new`].
    pub fn static_return_type() -> DataType {
        DataType::UInt64
    }

    pub fn static_name() -> &'static str {
        "cardinality"
    }
}

impl ScalarUDFImpl for HllCardinality {
    fn name(&self) -> &str {
        Self::static_name()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(Self::static_return_type())
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<ColumnarValue, DataFusionError> {
        let args = &args.args[..];
        assert_eq!(args.len(), 1);
        let sketches = args[0].clone().into_array(1)?;
        let sketches = sketches
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("expected binary data");

        let mut r = UInt64Builder::with_capacity(sketches.len());
        for s in sketches {
            match s {
                None => r.append_null(),
                Some(d) => {
                    if d.len() == 0 {
                        r.append_value(0)
                    } else {
                        r.append_value(read_sketch(d)?.cardinality())
                    }
                }
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(r.finish())));
    }
    fn aliases(&self) -> &[String] {
        &[]
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HllMergeUDF {
    signature: Signature,
}
impl HllMergeUDF {
    fn new() -> HllMergeUDF {
        HllMergeUDF {
            signature: Signature::exact(vec![DataType::Binary], Volatility::Stable),
        }
    }
}

impl AggregateUDFImpl for HllMergeUDF {
    fn name(&self) -> &str {
        return "merge";
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Binary)
    }

    fn accumulator(
        &self,
        _acc_args: AccumulatorArgs,
    ) -> datafusion::common::Result<Box<dyn Accumulator>> {
        Ok(Box::new(HllMergeAccumulator { acc: None }))
    }
}

#[derive(Debug)]
struct HllMergeAccumulator {
    // TODO: store sketch for empty set from the start.
    //       this requires storing index_bit_len in the type.
    acc: Option<HllUnion>,
}

impl Accumulator for HllMergeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), DataFusionError> {
        assert_eq!(values.len(), 1);

        if let Some(value_rows) = values[0].as_any().downcast_ref::<BinaryArray>() {
            for opt_datum in value_rows {
                if let Some(data) = opt_datum {
                    if data.len() != 0 {
                        self.merge_sketch(read_sketch(&data)?)?;
                    } else {
                        // empty state is ok, this means an empty sketch.
                    }
                } else {
                    // ignore NULL.
                }
            }
            return Ok(());
        } else {
            return Err(CubeError::internal(
                "invalid array type passed to update_batch, expecting HLL sketches".to_string(),
            )
            .into());
        }
    }

    fn evaluate(&mut self) -> Result<ScalarValue, DataFusionError> {
        self.peek_evaluate()
    }

    // Cube ext:
    fn peek_evaluate(&self) -> Result<ScalarValue, DataFusionError> {
        let v;
        match &self.acc {
            None => v = Vec::new(),
            Some(s) => v = s.write(),
        }
        return Ok(ScalarValue::Binary(Some(v)));
    }

    fn size(&self) -> usize {
        let hllu_allocated_size = if let Some(hllu) = &self.acc {
            hllu.allocated_size()
        } else {
            0
        };
        size_of::<Self>() + hllu_allocated_size
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, DataFusionError> {
        return Ok(vec![self.evaluate()?]);
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), DataFusionError> {
        assert_eq!(states.len(), 1);

        if let Some(value_rows) = states[0].as_any().downcast_ref::<BinaryArray>() {
            for opt_datum in value_rows {
                if let Some(data) = opt_datum {
                    if data.len() != 0 {
                        self.merge_sketch(read_sketch(&data)?)?;
                    } else {
                        // empty state is ok, this means an empty sketch.
                    }
                } else {
                    // ignore NULL.
                }
            }
            return Ok(());
        } else {
            return Err(CubeError::internal("invalid state in MERGE".to_string()).into());
        }
    }

    fn reset(&mut self) -> Result<(), DataFusionError> {
        self.acc = None;
        Ok(())
    }
    fn peek_state(&self) -> Result<Vec<ScalarValue>, DataFusionError> {
        Ok(vec![self.peek_evaluate()?])
    }
    fn supports_cube_ext(&self) -> bool {
        true
    }
}

impl HllMergeAccumulator {
    fn merge_sketch(&mut self, s: Hll) -> Result<(), DataFusionError> {
        if self.acc.is_none() {
            self.acc = Some(HllUnion::new(s)?);
            return Ok(());
        } else if let Some(acc_s) = &mut self.acc {
            if !acc_s.is_compatible(&s) {
                return Err(CubeError::internal(
                    "cannot merge two incompatible HLL sketches".to_string(),
                )
                .into());
            }
            acc_s.merge_with(s)?;
        } else {
            unreachable!("impossible");
        }
        return Ok(());
    }
}

pub fn read_sketch(data: &[u8]) -> Result<Hll, DataFusionError> {
    return Hll::read(&data).map_err(|e| DataFusionError::Execution(e.message));
}

/// approx_set(), creates a HyperLogLog sketch of the values. As in Presto, the sketch is in the
/// format of Airlift and has 4096 buckets.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ApproxSetUDF {
    signature: Signature,
}

impl ApproxSetUDF {
    fn new() -> ApproxSetUDF {
        ApproxSetUDF {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for ApproxSetUDF {
    fn name(&self) -> &str {
        "approx_set"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// Values are hashed as strings, so equal values of different types, e.g. of integers with
    /// different widths, count as one.
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>, DataFusionError> {
        if arg_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "approx_set expects 1 argument, got {}",
                arg_types.len()
            )));
        }
        Ok(vec![DataType::Utf8])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Binary)
    }

    fn accumulator(
        &self,
        _acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>, DataFusionError> {
        Ok(Box::new(ApproxSetAccumulator { sketch: None }))
    }
}

const APPROX_SET_BUCKETS: u32 = 4096;

#[derive(Debug)]
struct ApproxSetAccumulator {
    sketch: Option<HllSketch>,
}

impl ApproxSetAccumulator {
    fn sketch(&mut self) -> Result<&mut HllSketch, DataFusionError> {
        if self.sketch.is_none() {
            let sketch = HllSketch::new(APPROX_SET_BUCKETS).map_err(CubeError::from)?;
            self.sketch = Some(sketch);
        }
        Ok(self.sketch.as_mut().unwrap())
    }
}

impl Accumulator for ApproxSetAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), DataFusionError> {
        let values = as_string_array(&values[0])?;
        if values.null_count() == values.len() {
            return Ok(());
        }
        let sketch = self.sketch()?;
        for value in values.iter().flatten() {
            sketch.insert(value.as_bytes());
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue, DataFusionError> {
        self.peek_evaluate()
    }

    // Cube ext:
    /// The sketch of no values is empty bytes, as in `merge`.
    fn peek_evaluate(&self) -> Result<ScalarValue, DataFusionError> {
        let sketch = self.sketch.as_ref().map_or_else(Vec::new, |s| s.write());
        Ok(ScalarValue::Binary(Some(sketch)))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.sketch.as_ref().map_or(0, |s| s.allocated_size())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, DataFusionError> {
        self.peek_state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), DataFusionError> {
        for state in as_binary_array(&states[0])?.iter().flatten() {
            if !state.is_empty() {
                let state = HllSketch::read(state).map_err(CubeError::from)?;
                self.sketch()?.merge_with(&state);
            }
        }
        Ok(())
    }

    fn reset(&mut self) -> Result<(), DataFusionError> {
        self.sketch = None;
        Ok(())
    }

    fn peek_state(&self) -> Result<Vec<ScalarValue>, DataFusionError> {
        Ok(vec![self.peek_evaluate()?])
    }

    fn supports_cube_ext(&self) -> bool {
        true
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ConvertTz {
    signature: Signature,
}

impl ConvertTz {
    fn new() -> ConvertTz {
        ConvertTz {
            signature: Signature {
                type_signature: TypeSignature::Exact(vec![
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    DataType::Utf8,
                ]),
                volatility: Volatility::Immutable,
                parameter_names: None,
            },
        }
    }
}

impl ScalarUDFImpl for ConvertTz {
    fn name(&self) -> &str {
        "convert_tz"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Timestamp(TimeUnit::Nanosecond, None))
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<ColumnarValue, DataFusionError> {
        let inputs = &args.args[..];
        match (&inputs[0], &inputs[1]) {
            (
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(t, _)),
                ColumnarValue::Scalar(ScalarValue::Utf8(shift)),
            ) => {
                let t: Arc<TimestampNanosecondArray> =
                    Arc::new(std::iter::repeat(t).take(1).collect());
                let shift: Arc<StringArray> = Arc::new(std::iter::repeat(shift).take(1).collect());
                let t: ArrayRef = t;
                let shift: ArrayRef = shift;
                let result = convert_tz(&t, &shift)?;
                let ts_array = result
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("Wrong type returned in convert_tz".to_string())
                    })?;
                let ts_native = ts_array.value(0);
                Ok(ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(
                    Some(ts_native),
                    None,
                )))
            }
            (ColumnarValue::Array(t), ColumnarValue::Scalar(ScalarValue::Utf8(shift))) => {
                let shift =
                    convert_tz_compute_shift_nanos(shift.as_ref().map_or("", |s| s.as_str()))?;

                convert_tz_precomputed_shift(t, shift).map(|arr| ColumnarValue::Array(arr))
            }
            (
                ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(t, _)),
                ColumnarValue::Array(shift),
            ) => {
                let t: Arc<TimestampNanosecondArray> =
                    Arc::new(std::iter::repeat(t).take(shift.len()).collect());
                let t: ArrayRef = t;
                convert_tz(&t, shift).map(|arr| ColumnarValue::Array(arr))
            }
            (ColumnarValue::Array(t), ColumnarValue::Array(shift)) => {
                convert_tz(t, shift).map(|arr| ColumnarValue::Array(arr))
            }
            _ => Err(DataFusionError::Internal(
                "Unsupported input type in convert_tz".to_string(),
            )),
        }
    }
}

fn convert_tz_compute_shift_nanos(shift: &str) -> Result<i64, DataFusionError> {
    let hour_min = shift.split(':').collect::<Vec<_>>();
    if hour_min.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "Can't parse timezone shift '{}'",
            shift
        )));
    }
    let hour = hour_min[0].parse::<i64>().map_err(|e| {
        DataFusionError::Execution(format!(
            "Can't parse hours of timezone shift '{}': {}",
            hour_min[0], e
        ))
    })?;
    let minute = hour_min[1].parse::<i64>().map_err(|e| {
        DataFusionError::Execution(format!(
            "Can't parse minutes of timezone shift '{}': {}",
            hour_min[1], e
        ))
    })?;
    let shift = (hour * 60 + hour.signum() * minute) * 60 * 1_000_000_000;
    Ok(shift)
}

/// convert_tz SQL function
pub fn convert_tz(args_0: &ArrayRef, args_1: &ArrayRef) -> Result<ArrayRef, DataFusionError> {
    let timestamps = args_0
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(
                "Could not cast convert_tz timestamp input to TimestampNanosecondArray".to_string(),
            )
        })?;

    let shift = args_1
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(
                "Could not cast convert_tz shift input to StringArray".to_string(),
            )
        })?;

    let range = 0..timestamps.len();
    let result = range
        .map(|i| {
            if timestamps.is_null(i) {
                Ok(0_i64)
            } else {
                let shift: i64 = convert_tz_compute_shift_nanos(shift.value(i))?;
                Ok(timestamps.value(i) + shift)
            }
        })
        .collect::<Result<Vec<_>, DataFusionError>>()?;

    Ok(Arc::new(TimestampNanosecondArray::new(
        ScalarBuffer::<i64>::from(result),
        timestamps.nulls().map(|null_buffer| null_buffer.clone()),
    )))
}

pub fn convert_tz_precomputed_shift(
    args_0: &ArrayRef,
    shift: i64,
) -> Result<ArrayRef, DataFusionError> {
    let timestamps = args_0
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(
                "Could not cast convert_tz timestamp input to TimestampNanosecondArray".to_string(),
            )
        })?;

    // TODO: This could be faster.
    let range = 0..timestamps.len();
    let result = range
        .map(|i| {
            if timestamps.is_null(i) {
                Ok(0_i64)
            } else {
                Ok(timestamps.value(i) + shift)
            }
        })
        .collect::<Result<Vec<_>, DataFusionError>>()?;

    Ok(Arc::new(TimestampNanosecondArray::new(
        ScalarBuffer::<i64>::from(result),
        timestamps.nulls().map(|null_buffer| null_buffer.clone()),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bin_ym(interval: i32, source: &str, origin: &str) -> String {
        let parse = |s: &str| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M").unwrap();
        let source = parse(source).and_utc().timestamp_nanos_opt().unwrap();
        calc_bin_timestamp_ym(parse(origin), &source, interval)
            .format("%Y-%m-%d %H:%M")
            .to_string()
    }

    #[test]
    fn year_month_bin_starts_at_or_before_its_row() {
        // From a 31st origin, short months clamp their bucket start to the last day.
        let origin = "2019-12-31 00:00";
        assert_eq!(bin_ym(1, "2020-11-30 00:00", origin), "2020-11-30 00:00");
        assert_eq!(bin_ym(1, "2020-02-29 00:00", origin), "2020-02-29 00:00");
        assert_eq!(bin_ym(1, "2020-03-30 00:00", origin), "2020-02-29 00:00");
        assert_eq!(bin_ym(1, "2019-11-30 00:00", origin), "2019-11-30 00:00");
        assert_eq!(bin_ym(1, "2019-11-29 00:00", origin), "2019-10-31 00:00");
        assert_eq!(bin_ym(2, "2020-02-29 00:00", origin), "2020-02-29 00:00");
        assert_eq!(bin_ym(2, "2020-02-28 00:00", origin), "2019-12-31 00:00");
        assert_eq!(bin_ym(2, "2019-12-30 00:00", origin), "2019-10-31 00:00");

        // The time of day decides a row on the origin's day of month.
        let origin = "2000-01-15 12:00";
        assert_eq!(bin_ym(1, "2020-02-15 06:00", origin), "2020-01-15 12:00");
        assert_eq!(bin_ym(1, "2020-02-15 12:00", origin), "2020-02-15 12:00");
        assert_eq!(bin_ym(1, "1999-12-15 06:00", origin), "1999-11-15 12:00");
    }
}
