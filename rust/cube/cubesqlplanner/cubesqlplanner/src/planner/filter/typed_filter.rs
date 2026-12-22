use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::query_tools::QueryTools;
use crate::planner::time_dimension::QueryDateTimeHelper;
use crate::planner::Compiler;
use crate::planner::MemberSymbol;
use chrono::{Duration, NaiveDateTime};
use cubenativeutils::CubeError;
use std::rc::Rc;

use super::base_filter::FilterType;
use super::operators::comparison::{ComparisonKind, ComparisonOp};
use super::operators::date_range::{DateRangeKind, DateRangeOp};
use super::operators::date_single::{DateSingleKind, DateSingleOp};
use super::operators::equality::EqualityOp;
use super::operators::in_list::InListOp;
use super::operators::like::LikeOp;
use super::operators::measure_filter::MeasureFilterOp;
use super::operators::nullability::NullabilityOp;
use super::operators::rolling_window::{RegularRollingWindowOp, RollingWindowOffsetOp};
use super::operators::to_date_rolling_window::ToDateRollingWindowOp;
use super::FilterOperator;
use crate::planner::time_dimension::UNBOUNDED_INTERVAL;
use crate::planner::Granularity;
use crate::planner::GranularityHelper;
use crate::planner::SeriesSpan;
use chrono_tz::Tz;

/// Resolves TimeDimension to its base dimension symbol; returns as-is for other kinds.
pub fn resolve_base_symbol(symbol: &Rc<MemberSymbol>) -> Rc<MemberSymbol> {
    if let Ok(td) = symbol.as_time_dimension() {
        td.base_symbol().clone()
    } else {
        symbol.clone()
    }
}

/// Typed, ready-to-render filter operation. Decoded once at filter
/// construction from a `FilterOperator` plus its value list, each
/// variant carrying exactly the parameters its rendering needs
/// (compared value, date bounds, granularity, etc.).
#[derive(Clone, Debug)]
pub enum FilterOp {
    Comparison(ComparisonOp),
    DateRange(DateRangeOp),
    DateSingle(DateSingleOp),
    Equality(EqualityOp),
    InList(InListOp),
    Like(LikeOp),
    MeasureFilter(MeasureFilterOp),
    Nullability(NullabilityOp),
    RegularRollingWindow(RegularRollingWindowOp),
    RollingWindowOffset(RollingWindowOffsetOp),
    ToDateRollingWindow(ToDateRollingWindowOp),
}

/// The dates a rolling-window filter's base scan reads, as far as they are
/// known while planning.
#[derive(Clone, Debug, PartialEq)]
pub enum RollingScanBand {
    /// The scan reads `[from, to]`.
    Bounded(String, String),
    /// The scan reads a band with no bound to state: an `unbounded` frame, or
    /// a series only known at run time.
    Unbounded,
}

impl FilterOp {
    /// Whether the filter bounds the member by dates, which are resolved in
    /// the query timezone.
    pub fn is_date_bounded(&self) -> bool {
        matches!(
            self,
            FilterOp::DateRange(_)
                | FilterOp::DateSingle(_)
                | FilterOp::RegularRollingWindow(_)
                | FilterOp::RollingWindowOffset(_)
                | FilterOp::ToDateRollingWindow(_)
        )
    }

    /// The band a rolling-window filter's base scan reads, or `None` for any
    /// other filter. `span_end` picks a series' upper bound, which depends on
    /// the shape the dialect renders the series in.
    pub fn rolling_scan_band(
        &self,
        tz: Tz,
        span_end: impl Fn(&SeriesSpan) -> Result<String, CubeError>,
    ) -> Result<Option<RollingScanBand>, CubeError> {
        let span_band = |span: &Option<SeriesSpan>| -> Result<RollingScanBand, CubeError> {
            Ok(match span {
                Some(span) => RollingScanBand::Bounded(span.from.clone(), span_end(span)?),
                None => RollingScanBand::Unbounded,
            })
        };
        let is_unbounded =
            |interval: &Option<String>| interval.as_deref() == Some(UNBOUNDED_INTERVAL);
        let band = match self {
            FilterOp::ToDateRollingWindow(op) => span_band(&op.window_range)?,
            FilterOp::RegularRollingWindow(op) => {
                if is_unbounded(&op.trailing) || is_unbounded(&op.leading) {
                    RollingScanBand::Unbounded
                } else {
                    span_band(&op.scan_range)?
                }
            }
            FilterOp::RollingWindowOffset(op) => match op.band(tz)? {
                Some((from, to)) => RollingScanBand::Bounded(from, to),
                None => RollingScanBand::Unbounded,
            },
            _ => return Ok(None),
        };
        Ok(Some(band))
    }
}

/// Filter bound to a member and decoded into a typed `FilterOp`.
/// Carries both the raw operator + value list (the form that came
/// from the data model) and the decoded form, so renderers can pick
/// whichever view they need.
#[derive(Clone)]
pub struct TypedFilter {
    member_evaluator: Rc<MemberSymbol>,
    filter_type: FilterType,
    operator: FilterOperator,
    values: Vec<FilterValue>,
    use_raw_values: bool,
    op: FilterOp,
    window_unit: Option<Granularity>,
}

impl TypedFilter {
    pub fn builder() -> TypedFilterBuilder {
        TypedFilterBuilder::default()
    }

    pub fn to_builder(&self) -> TypedFilterBuilder {
        TypedFilter::builder()
            .member_evaluator(self.member_evaluator.clone())
            .filter_type(self.filter_type.clone())
            .operator(self.operator.clone())
            .values(Some(self.values.clone()))
            .use_raw_values(self.use_raw_values)
            .window_unit(self.window_unit.clone())
    }

    pub fn member_evaluator(&self) -> &Rc<MemberSymbol> {
        &self.member_evaluator
    }

    pub fn filter_type(&self) -> &FilterType {
        &self.filter_type
    }

    pub fn operator(&self) -> &FilterOperator {
        &self.operator
    }

    pub fn values(&self) -> &Vec<FilterValue> {
        &self.values
    }

    pub fn operation(&self) -> &FilterOp {
        &self.op
    }

    pub fn use_raw_values(&self) -> bool {
        self.use_raw_values
    }

    /// The inclusive range a date filter's bounds align as, local to the query
    /// timezone. A single bound gives an empty range starting where its
    /// comparison flips. `None` for any other filter or a bound with an offset.
    pub fn date_bounds(&self) -> Option<(String, String)> {
        let values = self
            .values
            .iter()
            .map(|value| match value {
                FilterValue::Str(value) if QueryDateTimeHelper::is_local_date_time(value) => {
                    Some(value.as_str())
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        match (&self.operator, values.as_slice()) {
            (FilterOperator::InDateRange | FilterOperator::NotInDateRange, [from, to]) => Some((
                QueryDateTimeHelper::format_from_date(from, 3).ok()?,
                QueryDateTimeHelper::inclusive_to_date(to).ok()?,
            )),
            (FilterOperator::BeforeDate | FilterOperator::AfterOrOnDate, [at]) => {
                boundary_at(&QueryDateTimeHelper::format_from_date(at, 3).ok()?, 0)
            }
            (FilterOperator::BeforeOrOnDate | FilterOperator::AfterDate, [at]) => {
                boundary_at(&QueryDateTimeHelper::inclusive_to_date(at).ok()?, 1)
            }
            _ => None,
        }
    }

    /// Whether the filter bounds the one window a rolling measure reads when
    /// there is no time series to walk.
    pub fn is_single_window(&self) -> bool {
        self.window_unit.is_some() || matches!(self.op, FilterOp::RollingWindowOffset(_))
    }

    /// The unit a single window is measured in: that of its intervals, or its
    /// `to_date` period. `None` for an `unbounded` window, which has no unit.
    pub fn window_unit(&self) -> &Option<Granularity> {
        &self.window_unit
    }

    pub fn with_window_unit(&self, window_unit: Option<Granularity>) -> Self {
        Self {
            window_unit,
            ..self.clone()
        }
    }

    /// The inclusive range a single window reads. As in [`Self::date_bounds`],
    /// a window with one bound gives an empty range at it.
    pub fn window_range(&self, tz: Tz) -> Result<Option<(String, String)>, CubeError> {
        let op = match &self.op {
            FilterOp::RollingWindowOffset(op) => op,
            FilterOp::DateRange(op) => return Ok(Some((op.from.clone(), op.to.clone()))),
            _ => return Ok(None),
        };
        let shift_ms = if op.is_anchored_at_start() { 0 } else { 1 };
        let (lower, upper) = op.bounds(tz)?;
        Ok(match (lower, upper) {
            (Some(lower), Some(upper)) => boundary_at(&lower, shift_ms)
                .zip(boundary_at(&upper, shift_ms))
                .map(|((from, _), (_, to))| (from, to)),
            (Some(at), None) | (None, Some(at)) => boundary_at(&at, shift_ms),
            (None, None) => None,
        })
    }
}

/// Whether `value` is a number as JSON spells one: an optional minus, an
/// integer part without a leading zero, an optional fraction and exponent.
fn is_number_literal(value: &str) -> bool {
    fn digits(bytes: &[u8]) -> usize {
        bytes.iter().take_while(|b| b.is_ascii_digit()).count()
    }

    let mut rest = value.as_bytes();
    rest = rest.strip_prefix(b"-").unwrap_or(rest);

    let integer = digits(rest);
    if integer == 0 || (integer > 1 && rest[0] == b'0') {
        return false;
    }
    rest = &rest[integer..];

    if let Some(fraction) = rest.strip_prefix(b".") {
        let len = digits(fraction);
        if len == 0 {
            return false;
        }
        rest = &fraction[len..];
    }

    if let Some(exponent) = rest.strip_prefix(b"e").or(rest.strip_prefix(b"E")) {
        let exponent = exponent
            .strip_prefix(b"+")
            .or(exponent.strip_prefix(b"-"))
            .unwrap_or(exponent);
        let len = digits(exponent);
        if len == 0 {
            return false;
        }
        rest = &exponent[len..];
    }

    rest.is_empty()
}

fn boundary_at(at: &str, shift_ms: i64) -> Option<(String, String)> {
    let start =
        QueryDateTimeHelper::parse_native_date_time(at).ok()? + Duration::milliseconds(shift_ms);
    let end = start - Duration::milliseconds(1);
    let format = |date: NaiveDateTime| date.format("%Y-%m-%dT%H:%M:%S%.3f").to_string();
    Some((format(start), format(end)))
}

#[derive(Default)]
pub struct TypedFilterBuilder {
    query_tools: Option<Rc<QueryTools>>,
    member_evaluator: Option<Rc<MemberSymbol>>,
    filter_type: Option<FilterType>,
    operator: Option<FilterOperator>,
    values: Option<Vec<FilterValue>>,
    use_raw_values: bool,
    /// Pre-computed operation carried over from an existing filter. When set,
    /// `build` reuses it instead of recomputing from operator/values — which is
    /// what lets a member-only rewrite (`with_member_evaluator`) avoid touching
    /// the Compiler for a to_date rolling-window granularity.
    op: Option<FilterOp>,
    window_unit: Option<Granularity>,
}

impl TypedFilterBuilder {
    pub fn query_tools(mut self, v: Rc<QueryTools>) -> Self {
        self.query_tools = Some(v);
        self
    }

    pub fn member_evaluator(mut self, v: Rc<MemberSymbol>) -> Self {
        self.member_evaluator = Some(v);
        self
    }

    pub fn filter_type(mut self, v: FilterType) -> Self {
        self.filter_type = Some(v);
        self
    }

    pub fn operator(mut self, v: FilterOperator) -> Self {
        self.operator = Some(v);
        self
    }

    pub fn use_raw_values(mut self, v: bool) -> Self {
        self.use_raw_values = v;
        self
    }

    /// Carries an already-computed `FilterOp` so `build` skips recomputation
    /// (and thus the Compiler dependency). Valid only when operator and values
    /// are unchanged — i.e. a pure member swap.
    pub fn carry_op(mut self, op: FilterOp) -> Self {
        self.op = Some(op);
        self
    }

    pub fn window_unit(mut self, v: Option<Granularity>) -> Self {
        self.window_unit = v;
        self
    }

    pub fn values(mut self, v: Option<Vec<FilterValue>>) -> Self {
        self.values = v;
        self
    }

    fn resolve_member_type(member_evaluator: &Rc<MemberSymbol>) -> Option<String> {
        let symbol = resolve_base_symbol(member_evaluator);
        match symbol.as_ref() {
            // A `field_type: string` time member holds its values as text: they
            // aren't parsed, though a dialect's time-list casts still apply.
            MemberSymbol::Dimension(d) if d.is_time() && d.field_type() == Some("string") => {
                Some("time_text".to_string())
            }
            MemberSymbol::Dimension(d) => Some(d.dimension_type().to_string()),
            // The cast type drives how a bound comparison value is wrapped.
            // Aggregations (count, sum, ...) and number measures compare as
            // numbers. String/time measures are non-numeric scalars and must
            // not be coerced to a number; date comparisons take the dedicated
            // date operators instead. min/max carry their operand type, which
            // isn't known here, so they fall through to the numeric default.
            MemberSymbol::Measure(m) => match m.measure_type() {
                "boolean" => Some("boolean".to_string()),
                "string" | "time" => None,
                _ => Some("number".to_string()),
            },
            MemberSymbol::Ref(r) => r.target_member().and_then(Self::resolve_member_type),
            MemberSymbol::TimeDimension(_) | MemberSymbol::MemberExpression(_) => None,
        }
    }

    // What a database accepts as a number in a string differs by engine and
    // version: hex or digit separators parse on some and fail on others, and
    // some coerce text that is no number at all to zero and filter by it.
    fn validate_number_values(
        member_evaluator: &Rc<MemberSymbol>,
        member_type: Option<&str>,
        values: &[FilterValue],
    ) -> Result<(), CubeError> {
        if member_type != Some("number") || Self::is_min_max_measure(member_evaluator) {
            return Ok(());
        }
        for value in values {
            let invalid = match value {
                FilterValue::Str(value) if !is_number_literal(value) => Some(value.clone()),
                // Bound as the text `true`/`false`, a boolean is cast by the
                // database like any other non-number string.
                FilterValue::Bool(value) => Some(value.to_string()),
                FilterValue::Num(value) if !value.is_finite() => Some(value.to_string()),
                _ => None,
            };
            if let Some(invalid) = invalid {
                return Err(CubeError::user(format!(
                    "Invalid value '{}' in a filter on the number member '{}': expected a decimal number such as 42, -1.5 or 1e3",
                    invalid,
                    member_evaluator.full_name()
                )));
            }
        }
        Ok(())
    }

    // min/max return whatever their operand is, a string or a time included,
    // so their values can't be held to a number.
    fn is_min_max_measure(member_evaluator: &Rc<MemberSymbol>) -> bool {
        match member_evaluator.as_ref() {
            MemberSymbol::Measure(m) => matches!(m.measure_type(), "min" | "max"),
            MemberSymbol::Ref(r) => r.target_member().is_some_and(Self::is_min_max_measure),
            _ => false,
        }
    }

    fn first_non_null_value(values: &[FilterValue]) -> Result<FilterValue, CubeError> {
        values
            .iter()
            .find(|v| !v.is_null())
            .cloned()
            .ok_or_else(|| CubeError::user("Expected one parameter but nothing found".to_string()))
    }

    /// First non-null value rendered as its parameter string. Used by the
    /// date/interval operators, which operate on the string form.
    fn first_non_null_string(values: &[FilterValue]) -> Result<String, CubeError> {
        // `first_non_null_value` already rejects an all-null/empty list, and a
        // non-null `FilterValue` always renders to `Some`, so the fallback here
        // is unreachable.
        Ok(Self::first_non_null_value(values)?
            .to_param_string()
            .unwrap_or_default())
    }

    fn time_series_name(values: &[FilterValue], at: usize) -> Result<String, CubeError> {
        values
            .get(at)
            .and_then(|v| v.to_param_string())
            .ok_or_else(|| {
                CubeError::internal("Rolling window filter has no time series".to_string())
            })
    }

    /// Scan span a rolling-window filter carries from `at` onwards, as written
    /// by the planner. Absent where the span was not derivable while planning.
    fn series_span(values: &[FilterValue], at: usize) -> Option<SeriesSpan> {
        let string_at = |index: usize| values.get(index).and_then(|v| v.to_param_string());
        Some(SeriesSpan {
            from: string_at(at)?,
            to_aligned: string_at(at + 1)?,
            to_stepped: string_at(at + 2)?,
            predefined_granularity: matches!(values.get(at + 3), Some(FilterValue::Bool(true))),
        })
    }

    // FIXME: late compilation. `compiler` and the builder's `query_tools` are
    // consumed only to (re)compile a custom rolling-window granularity during
    // planning (the ToDateRollingWindowDateRange branch below); neither is
    // stored on the built filter. Once granularities are resolved in an early
    // compile phase, both inputs should go away.
    pub fn build(self, compiler: Option<&mut Compiler>) -> Result<TypedFilter, CubeError> {
        let query_tools = self.query_tools;
        let member_evaluator = self
            .member_evaluator
            .ok_or_else(|| CubeError::internal("member_evaluator is required".to_string()))?;
        let filter_type = self
            .filter_type
            .ok_or_else(|| CubeError::internal("filter_type is required".to_string()))?;
        let operator = self
            .operator
            .ok_or_else(|| CubeError::internal("operator is required".to_string()))?;
        let values = self.values.unwrap_or_default();
        let values_snapshot = values.clone();

        let op = if let Some(op) = self.op {
            op
        } else {
            let member_type = Self::resolve_member_type(&member_evaluator);
            if !self.use_raw_values
                && matches!(
                    operator,
                    FilterOperator::Equal
                        | FilterOperator::NotEqual
                        | FilterOperator::In
                        | FilterOperator::NotIn
                        | FilterOperator::Gt
                        | FilterOperator::Gte
                        | FilterOperator::Lt
                        | FilterOperator::Lte
                )
            {
                Self::validate_number_values(&member_evaluator, member_type.as_deref(), &values)?;
            }
            match operator {
                FilterOperator::Equal | FilterOperator::NotEqual => {
                    let negated = matches!(operator, FilterOperator::NotEqual);
                    let has_null = values.iter().any(|v| v.is_null());
                    if values.len() > 1 {
                        FilterOp::InList(InListOp::new(negated, values, member_type))
                    } else if has_null {
                        // equals null → IS NULL, notEquals null → IS NOT NULL
                        FilterOp::Nullability(NullabilityOp::new(!negated))
                    } else if let Some(value) = values.into_iter().next() {
                        FilterOp::Equality(EqualityOp::new(negated, value, member_type))
                    } else {
                        return Err(CubeError::user(
                            "Expected at least one value for equals/notEquals filter".to_string(),
                        ));
                    }
                }
                FilterOperator::In => FilterOp::InList(InListOp::new(false, values, member_type)),
                FilterOperator::NotIn => FilterOp::InList(InListOp::new(true, values, member_type)),
                FilterOperator::Gt
                | FilterOperator::Gte
                | FilterOperator::Lt
                | FilterOperator::Lte => {
                    let kind = match operator {
                        FilterOperator::Gt => ComparisonKind::Gt,
                        FilterOperator::Gte => ComparisonKind::Gte,
                        FilterOperator::Lt => ComparisonKind::Lt,
                        FilterOperator::Lte => ComparisonKind::Lte,
                        _ => unreachable!(),
                    };
                    let value = Self::first_non_null_value(&values)?;
                    FilterOp::Comparison(ComparisonOp::new(kind, value, member_type))
                }
                FilterOperator::Set => FilterOp::Nullability(NullabilityOp::new(false)),
                FilterOperator::NotSet => FilterOp::Nullability(NullabilityOp::new(true)),
                FilterOperator::InDateRange | FilterOperator::NotInDateRange => {
                    let from = Self::first_non_null_string(&values)?;
                    let to = values
                        .get(1)
                        .and_then(|v| v.to_param_string())
                        .ok_or_else(|| {
                            CubeError::user("2 arguments expected for date range".to_string())
                        })?;
                    let kind = if matches!(operator, FilterOperator::InDateRange) {
                        DateRangeKind::InRange
                    } else {
                        DateRangeKind::NotInRange
                    };
                    FilterOp::DateRange(DateRangeOp::new(kind, from, to))
                }
                FilterOperator::BeforeDate => {
                    let value = Self::first_non_null_string(&values)?;
                    FilterOp::DateSingle(DateSingleOp::new(DateSingleKind::Before, value))
                }
                FilterOperator::BeforeOrOnDate => {
                    let value = Self::first_non_null_string(&values)?;
                    FilterOp::DateSingle(DateSingleOp::new(DateSingleKind::BeforeOrOn, value))
                }
                FilterOperator::AfterDate => {
                    let value = Self::first_non_null_string(&values)?;
                    FilterOp::DateSingle(DateSingleOp::new(DateSingleKind::After, value))
                }
                FilterOperator::AfterOrOnDate => {
                    let value = Self::first_non_null_string(&values)?;
                    FilterOp::DateSingle(DateSingleOp::new(DateSingleKind::AfterOrOn, value))
                }
                FilterOperator::RegularRollingWindowDateRange => {
                    let trailing = values.get(2).and_then(|v| v.to_param_string());
                    let leading = values.get(3).and_then(|v| v.to_param_string());
                    let time_series = Self::time_series_name(&values, 4)?;
                    let scan_range = Self::series_span(&values, 5);
                    FilterOp::RegularRollingWindow(RegularRollingWindowOp::new(
                        trailing,
                        leading,
                        time_series,
                        scan_range,
                    ))
                }
                FilterOperator::RollingWindowOffsetDateRange => {
                    let from = values.first().and_then(|v| v.to_param_string());
                    let to = values.get(1).and_then(|v| v.to_param_string());
                    let trailing = values.get(2).and_then(|v| v.to_param_string());
                    let leading = values.get(3).and_then(|v| v.to_param_string());
                    let offset = values
                        .get(4)
                        .and_then(|v| v.to_param_string())
                        .unwrap_or_else(|| "end".to_string());
                    FilterOp::RollingWindowOffset(RollingWindowOffsetOp::new(
                        from, to, trailing, leading, offset,
                    ))
                }
                FilterOperator::ToDateRollingWindowDateRange => {
                    let granularity_name = values
                        .get(2)
                        .and_then(|v| v.to_param_string())
                        .ok_or_else(|| {
                            CubeError::user(
                                "Granularity required for to_date rolling window".to_string(),
                            )
                        })?;

                    let resolved = resolve_base_symbol(&member_evaluator);
                    let evaluator_compiler = compiler.ok_or_else(|| {
                        CubeError::internal(
                            "Compiler is required to resolve a to_date rolling-window granularity"
                                .to_string(),
                        )
                    })?;
                    let query_tools = query_tools.as_ref().ok_or_else(|| {
                        CubeError::internal(
                            "query_tools is required to resolve a to_date rolling-window granularity"
                                .to_string(),
                        )
                    })?;

                    let granularity_obj = GranularityHelper::make_granularity_obj(
                        query_tools.cube_evaluator().clone(),
                        evaluator_compiler,
                        &resolved,
                        Some(granularity_name.clone()),
                    )?
                    .ok_or_else(|| {
                        CubeError::internal(format!(
                            "Rolling window granularity '{}' is not found in time dimension '{}'",
                            granularity_name,
                            resolved.name()
                        ))
                    })?;

                    let time_series = Self::time_series_name(&values, 3)?;
                    let window_range = Self::series_span(&values, 4);
                    FilterOp::ToDateRollingWindow(ToDateRollingWindowOp::new(
                        granularity_obj,
                        time_series,
                        window_range,
                    ))
                }
                FilterOperator::Contains
                | FilterOperator::NotContains
                | FilterOperator::StartsWith
                | FilterOperator::NotStartsWith
                | FilterOperator::EndsWith
                | FilterOperator::NotEndsWith => {
                    let has_null = values.iter().any(|v| v.is_null());
                    let non_null_values: Vec<String> =
                        values.iter().filter_map(|v| v.to_param_string()).collect();
                    let (negated, start_wild, end_wild) = match operator {
                        FilterOperator::Contains => (false, true, true),
                        FilterOperator::NotContains => (true, true, true),
                        FilterOperator::StartsWith => (false, false, true),
                        FilterOperator::NotStartsWith => (true, false, true),
                        FilterOperator::EndsWith => (false, true, false),
                        FilterOperator::NotEndsWith => (true, true, false),
                        _ => unreachable!(),
                    };
                    FilterOp::Like(LikeOp::new(
                        negated,
                        start_wild,
                        end_wild,
                        non_null_values,
                        has_null,
                        member_type,
                    ))
                }
                FilterOperator::MeasureFilter => FilterOp::MeasureFilter(MeasureFilterOp::new()),
            }
        };

        Ok(TypedFilter {
            member_evaluator,
            filter_type,
            operator,
            values: values_snapshot,
            use_raw_values: self.use_raw_values,
            op,
            window_unit: self.window_unit,
        })
    }
}
