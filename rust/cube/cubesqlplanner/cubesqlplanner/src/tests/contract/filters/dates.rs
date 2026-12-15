//! Date semantics of filters: the bounds rollup matching aligns a date filter
//! by, the band a rolling window's base scan reads, and the rewrites the
//! rolling-window planner applies to a query's date ranges.

use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::filter::operators::date_range::DateRangeKind;
use crate::planner::filter::{
    BaseFilter, FilterGroupOperator, FilterItem, FilterOp, RollingScanBand,
};
use crate::planner::{QueryProperties, SeriesSpan};
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use crate::tests::contract::table::check_table;
use chrono_tz::Tz;
use indoc::indoc;
use std::rc::Rc;

fn context(tz: Tz) -> TestContext {
    let schema = MockSchema::from_yaml_file("contract/filters/dates.yaml");
    TestContext::new_with_timezone(schema, tz).unwrap()
}

/// A date range on a time dimension of the query.
const DATE_RANGE: &str = indoc! {r#"
    measures:
      - base.count
    time_dimensions:
      - dimension: base.col_time
        granularity: day
        dateRange:
          - "2024-01-01"
          - "2024-01-31"
"#};

const NO_DATE_RANGE: &str = indoc! {r#"
    measures:
      - base.count
    time_dimensions:
      - dimension: base.col_time
        granularity: day
"#};

/// The date range, plus an `inDateRange` request filter on the same member.
const OTHER_FILTER: &str = indoc! {r#"
    measures:
      - base.count
    time_dimensions:
      - dimension: base.col_time
        granularity: day
        dateRange:
          - "2024-01-01"
          - "2024-01-31"
    filters:
      - member: base.col_time
        operator: inDateRange
        values:
          - "2024-01-10"
          - "2024-01-20"
"#};

/// The date range, plus a second time dimension on the same member with a
/// range of its own.
const SECOND_DATE_RANGE: &str = indoc! {r#"
    measures:
      - base.count
    time_dimensions:
      - dimension: base.col_time
        granularity: day
        dateRange:
          - "2024-01-01"
          - "2024-01-31"
      - dimension: base.col_time
        granularity: month
        dateRange:
          - "2024-01-10"
          - "2024-02-10"
"#};

const VIEW_DATE_RANGE: &str = indoc! {r#"
    measures:
      - view.count
    time_dimensions:
      - dimension: view.col_time
        granularity: day
        dateRange:
          - "2024-01-01"
          - "2024-01-31"
"#};

/// A range whose start is a wall-clock time the spring-forward change of
/// `America/Los_Angeles` skips an hour before.
const DST_DATE_RANGE: &str = indoc! {r#"
    measures:
      - base.count
    time_dimensions:
      - dimension: base.col_time
        granularity: hour
        dateRange:
          - "2024-03-10T03:30:00.000"
          - "2024-03-10T12:00:00.000"
"#};

/// A scan span as the rolling-window planner derives it.
#[derive(Clone, Copy)]
struct Span {
    from: &'static str,
    to_aligned: &'static str,
    to_stepped: &'static str,
    predefined_granularity: bool,
}

const DAY_SPAN: Span = Span {
    from: "2023-12-25T00:00:00.000",
    to_aligned: "2024-01-31T23:59:59.999",
    to_stepped: "2024-02-01T23:59:59.999",
    predefined_granularity: true,
};

const CUSTOM_SPAN: Span = Span {
    from: "2023-12-28T00:00:00.000",
    to_aligned: "2024-02-03T23:59:59.999",
    to_stepped: "2024-02-03T23:59:59.999",
    predefined_granularity: false,
};

impl Span {
    fn series_span(&self) -> SeriesSpan {
        SeriesSpan {
            from: self.from.to_string(),
            to_aligned: self.to_aligned.to_string(),
            to_stepped: self.to_stepped.to_string(),
            predefined_granularity: self.predefined_granularity,
        }
    }
}

/// Which `InDateRange` filter `replace_bounds_of_date_filter` is handed.
#[derive(Clone, Copy)]
enum Target {
    /// The first one among the query's time-dimension filters.
    FirstTimeFilter,
    /// The query's request filter, which is not among them.
    RequestFilter,
}

/// One call of a `QueryProperties` date-range rewrite. The member it names is
/// the base of the query's first time dimension.
#[derive(Clone, Copy)]
enum Rewrite {
    WithoutGranularity {
        trailing: Option<&'static str>,
        leading: Option<&'static str>,
        offset: &'static str,
    },
    Regular {
        trailing: Option<&'static str>,
        leading: Option<&'static str>,
        span: Option<Span>,
    },
    ToDate {
        granularity: &'static str,
        span: Option<Span>,
    },
    Range {
        from: &'static str,
        to: &'static str,
    },
    Bounds {
        of: Target,
        from: &'static str,
        to: &'static str,
    },
    RangeToSubquery {
        from: &'static str,
        to: &'static str,
    },
}

fn opt(value: Option<&str>) -> Option<String> {
    value.map(str::to_string)
}

fn rewrite(ctx: &TestContext, query: &str, rewrite: Rewrite) -> QueryProperties {
    let mut props = ctx.create_query_properties(query).unwrap().as_ref().clone();
    let member = props.time_dimensions()[0]
        .as_time_dimension()
        .unwrap()
        .base_symbol()
        .id()
        .clone();
    match rewrite {
        Rewrite::WithoutGranularity {
            trailing,
            leading,
            offset,
        } => props.replace_date_range_for_rolling_window_without_granularity(
            &member,
            &opt(trailing),
            &opt(leading),
            offset,
        ),
        Rewrite::Regular {
            trailing,
            leading,
            span,
        } => props.replace_regular_date_range_filter(
            &member,
            opt(trailing),
            opt(leading),
            span.map(|s| s.series_span()),
        ),
        Rewrite::ToDate { granularity, span } => props.replace_to_date_date_range_filter(
            &member,
            &granularity.to_string(),
            span.map(|s| s.series_span()),
        ),
        Rewrite::Range { from, to } => {
            props.replace_range_in_date_filter(&member, from.to_string(), to.to_string())
        }
        Rewrite::Bounds { of, from, to } => {
            let filters = match of {
                Target::FirstTimeFilter => props.time_dimensions_filters(),
                Target::RequestFilter => props.dimensions_filters(),
            };
            let filter = first_item(filters);
            props.replace_bounds_of_date_filter(&filter, from.to_string(), to.to_string())
        }
        Rewrite::RangeToSubquery { from, to } => props.replace_range_to_subquery_in_date_filter(
            &member,
            from.to_string(),
            to.to_string(),
        ),
    }
    .unwrap();
    props
}

fn first_item(items: &[FilterItem]) -> Rc<BaseFilter> {
    match items.first() {
        Some(FilterItem::Item(filter)) => filter.clone(),
        _ => panic!("expected a filter item first"),
    }
}

/// A filter as `Operator Member [values]`, with ` raw` when its values are
/// rendered unparametrized.
fn describe(items: &[FilterItem]) -> Vec<String> {
    items
        .iter()
        .map(|item| match item {
            FilterItem::Item(filter) => {
                let values = filter
                    .values()
                    .iter()
                    .map(|value| match value {
                        FilterValue::Str(s) => s.clone(),
                        FilterValue::Bool(b) => b.to_string(),
                        FilterValue::Num(n) => n.to_string(),
                        FilterValue::Null => "null".to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let raw = if filter.use_raw_values() { " raw" } else { "" };
                format!(
                    "{:?} {:?} [{values}]{raw}",
                    filter.filter_operator(),
                    filter.raw_member_evaluator_ref()
                )
            }
            FilterItem::Group(group) => {
                let operator = match group.operator {
                    FilterGroupOperator::And => "And",
                    FilterGroupOperator::Or => "Or",
                };
                format!("{operator}({})", describe(&group.items).join("; "))
            }
            FilterItem::Segment(_) => "Segment".to_string(),
        })
        .collect()
}

fn owned(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// Where a filter under test comes from.
#[derive(Clone, Copy)]
enum Input {
    /// A request filter.
    Request {
        member: &'static str,
        operator: &'static str,
        values: &'static [&'static str],
    },
    /// The `dateRange` of a time dimension at `day`.
    DateRange {
        member: &'static str,
        from: &'static str,
        to: &'static str,
    },
    /// The first time-dimension filter after a rewrite of `query`.
    Rewritten {
        query: &'static str,
        rewrite: Rewrite,
    },
}

fn filter(ctx: &TestContext, input: Input) -> Rc<BaseFilter> {
    match input {
        Input::Request {
            member,
            operator,
            values,
        } => {
            let values = values
                .iter()
                .map(|v| format!("\n      - \"{v}\""))
                .collect::<String>();
            let query = format!(
                "measures:\n  - base.count\nfilters:\n  - member: {member}\n    operator: {operator}\n    values:{values}\n"
            );
            let props = ctx.create_query_properties(&query).unwrap();
            let items = props
                .dimensions_filters()
                .iter()
                .chain(props.measures_filters())
                .cloned()
                .collect::<Vec<_>>();
            first_item(&items)
        }
        Input::DateRange { member, from, to } => {
            let query = format!(
                "measures:\n  - base.count\ntime_dimensions:\n  - dimension: {member}\n    granularity: day\n    dateRange:\n      - \"{from}\"\n      - \"{to}\"\n"
            );
            let props = ctx.create_query_properties(&query).unwrap();
            first_item(props.time_dimensions_filters())
        }
        Input::Rewritten { query, rewrite: r } => {
            let props = rewrite(ctx, query, r);
            first_item(props.time_dimensions_filters())
        }
    }
}

fn bounds(from: &str, to: &str) -> Option<(String, String)> {
    Some((from.to_string(), to.to_string()))
}

const fn request(operator: &'static str, values: &'static [&'static str]) -> Input {
    Input::Request {
        member: "base.col_time",
        operator,
        values,
    }
}

/// The inclusive range a date filter aligns as. A single bound gives an empty
/// range that starts where the comparison flips.
struct DateBounds {
    input: Input,
    bounds: Option<(&'static str, &'static str)>,
}

const DATE_BOUNDS: &[(&str, DateBounds)] = &[
    (
        "inDateRange · dates",
        DateBounds {
            input: request("inDateRange", &["2024-01-01", "2024-01-31"]),
            bounds: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
        },
    ),
    (
        "inDateRange · times to the second",
        DateBounds {
            input: request(
                "inDateRange",
                &["2024-01-01T10:00:00", "2024-01-31T10:00:00"],
            ),
            bounds: Some(("2024-01-01T10:00:00", "2024-01-31T10:00:00.999")),
        },
    ),
    (
        "inDateRange · times to the millisecond",
        DateBounds {
            input: request(
                "inDateRange",
                &["2024-01-01T10:00:00.000", "2024-01-31T10:00:00.000"],
            ),
            bounds: Some(("2024-01-01T10:00:00.000", "2024-01-31T10:00:00.999")),
        },
    ),
    (
        "inDateRange · a bound with an offset",
        DateBounds {
            input: request("inDateRange", &["2024-01-01T00:00:00Z", "2024-01-31"]),
            bounds: None,
        },
    ),
    (
        "inDateRange · partition range placeholders",
        DateBounds {
            input: request(
                "inDateRange",
                &["__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE"],
            ),
            bounds: None,
        },
    ),
    (
        "notInDateRange · dates",
        DateBounds {
            input: request("notInDateRange", &["2024-01-01", "2024-01-31"]),
            bounds: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
        },
    ),
    (
        "beforeDate · date",
        DateBounds {
            input: request("beforeDate", &["2024-01-15"]),
            bounds: Some(("2024-01-15T00:00:00.000", "2024-01-14T23:59:59.999")),
        },
    ),
    (
        "afterOrOnDate · date",
        DateBounds {
            input: request("afterOrOnDate", &["2024-01-15"]),
            bounds: Some(("2024-01-15T00:00:00.000", "2024-01-14T23:59:59.999")),
        },
    ),
    (
        "beforeOrOnDate · date",
        DateBounds {
            input: request("beforeOrOnDate", &["2024-01-15"]),
            bounds: Some(("2024-01-16T00:00:00.000", "2024-01-15T23:59:59.999")),
        },
    ),
    (
        "afterDate · date",
        DateBounds {
            input: request("afterDate", &["2024-01-15"]),
            bounds: Some(("2024-01-16T00:00:00.000", "2024-01-15T23:59:59.999")),
        },
    ),
    (
        "beforeDate · time to the second",
        DateBounds {
            input: request("beforeDate", &["2024-01-15T10:30:00"]),
            bounds: Some(("2024-01-15T10:30:00.000", "2024-01-15T10:29:59.999")),
        },
    ),
    (
        "afterDate · time to the second",
        DateBounds {
            input: request("afterDate", &["2024-01-15T10:30:00"]),
            bounds: Some(("2024-01-15T10:30:01.000", "2024-01-15T10:30:00.999")),
        },
    ),
    (
        "equals · date",
        DateBounds {
            input: request("equals", &["2024-01-15"]),
            bounds: None,
        },
    ),
    (
        "inDateRange · view member",
        DateBounds {
            input: Input::Request {
                member: "view.col_time",
                operator: "inDateRange",
                values: &["2024-01-01", "2024-01-31"],
            },
            bounds: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
        },
    ),
    (
        "dateRange · time dimension",
        DateBounds {
            input: Input::DateRange {
                member: "base.col_time",
                from: "2024-01-01",
                to: "2024-01-31",
            },
            bounds: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
        },
    ),
    (
        "dateRange · view time dimension",
        DateBounds {
            input: Input::DateRange {
                member: "view.col_time",
                from: "2024-01-01",
                to: "2024-01-31",
            },
            bounds: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
        },
    ),
    (
        "regular rolling window",
        DateBounds {
            input: Input::Rewritten {
                query: DATE_RANGE,
                rewrite: TRAILING_WEEK,
            },
            bounds: None,
        },
    ),
];

#[test]
fn test_date_bounds() {
    // The bounds are local dates: the query timezone does not move them.
    let utc = context(Tz::UTC);
    let los_angeles = context(Tz::America__Los_Angeles);
    check_table("date bounds", DATE_BOUNDS, |_, expected, cells| {
        let in_utc = filter(&utc, expected.input).typed_filter().date_bounds();
        let in_los_angeles = filter(&los_angeles, expected.input)
            .typed_filter()
            .date_bounds();
        cells.eq(
            "bounds",
            in_utc.clone(),
            expected.bounds.and_then(|(from, to)| bounds(from, to)),
        );
        cells.eq("bounds in America/Los_Angeles", in_los_angeles, in_utc);
    });
}

const TRAILING_WEEK: Rewrite = Rewrite::Regular {
    trailing: Some("7 day"),
    leading: None,
    span: Some(DAY_SPAN),
};

const OFFSET_TRAILING_WEEK: Rewrite = Rewrite::WithoutGranularity {
    trailing: Some("7 day"),
    leading: None,
    offset: "end",
};

const MONTH_TO_DATE: Rewrite = Rewrite::ToDate {
    granularity: "month",
    span: Some(DAY_SPAN),
};

const fn rewritten(rewrite: Rewrite) -> Input {
    Input::Rewritten {
        query: DATE_RANGE,
        rewrite,
    }
}

const IS_DATE_BOUNDED: &[(&str, (Input, bool))] = &[
    (
        "inDateRange",
        (request("inDateRange", &["2024-01-01", "2024-01-31"]), true),
    ),
    (
        "notInDateRange",
        (
            request("notInDateRange", &["2024-01-01", "2024-01-31"]),
            true,
        ),
    ),
    ("beforeDate", (request("beforeDate", &["2024-01-15"]), true)),
    (
        "beforeOrOnDate",
        (request("beforeOrOnDate", &["2024-01-15"]), true),
    ),
    ("afterDate", (request("afterDate", &["2024-01-15"]), true)),
    (
        "afterOrOnDate",
        (request("afterOrOnDate", &["2024-01-15"]), true),
    ),
    (
        "dateRange",
        (
            Input::DateRange {
                member: "base.col_time",
                from: "2024-01-01",
                to: "2024-01-31",
            },
            true,
        ),
    ),
    ("regular rolling window", (rewritten(TRAILING_WEEK), true)),
    (
        "rolling window offset",
        (rewritten(OFFSET_TRAILING_WEEK), true),
    ),
    ("to_date rolling window", (rewritten(MONTH_TO_DATE), true)),
    ("equals", (request("equals", &["2024-01-15"]), false)),
    ("notEquals", (request("notEquals", &["2024-01-15"]), false)),
    ("in", (request("in", &["2024-01-15", "2024-01-16"]), false)),
    ("gt", (request("gt", &["2024-01-15"]), false)),
    ("lte", (request("lte", &["2024-01-15"]), false)),
    ("set", (request("set", &[]), false)),
];

#[test]
fn test_is_date_bounded() {
    let ctx = context(Tz::UTC);
    check_table(
        "is date bounded",
        IS_DATE_BOUNDED,
        |_, (input, expected), cells| {
            let filter = filter(&ctx, *input);
            cells.eq(
                "is_date_bounded",
                filter.operation().is_date_bounded(),
                *expected,
            );
        },
    );
}

/// The answer of `rolling_scan_band`.
#[derive(Clone, Copy)]
enum Band {
    NotRolling,
    Unbounded,
    Bounded(&'static str, &'static str),
}

impl Band {
    fn expected(self) -> Option<RollingScanBand> {
        match self {
            Band::NotRolling => None,
            Band::Unbounded => Some(RollingScanBand::Unbounded),
            Band::Bounded(from, to) => {
                Some(RollingScanBand::Bounded(from.to_string(), to.to_string()))
            }
        }
    }
}

/// The band a rolling window's base scan reads, for a series rendered as rows
/// (`aligned`) and for one generated in SQL (`stepped`).
struct ScanBand {
    input: Input,
    tz: Tz,
    aligned: Band,
    stepped: Band,
}

const DAY_SPAN_BAND: ScanBand = ScanBand {
    input: rewritten(TRAILING_WEEK),
    tz: Tz::UTC,
    aligned: Band::Bounded(DAY_SPAN.from, DAY_SPAN.to_aligned),
    stepped: Band::Bounded(DAY_SPAN.from, DAY_SPAN.to_stepped),
};

const UNBOUNDED: ScanBand = ScanBand {
    input: rewritten(TRAILING_WEEK),
    tz: Tz::UTC,
    aligned: Band::Unbounded,
    stepped: Band::Unbounded,
};

const HOUR_BEFORE_START: Rewrite = Rewrite::WithoutGranularity {
    trailing: Some("1 hour"),
    leading: None,
    offset: "start",
};

const SCAN_BAND: &[(&str, ScanBand)] = &[
    (
        "trailing window",
        ScanBand {
            input: rewritten(TRAILING_WEEK),
            ..DAY_SPAN_BAND
        },
    ),
    (
        "leading window",
        ScanBand {
            input: rewritten(Rewrite::Regular {
                trailing: None,
                leading: Some("7 day"),
                span: Some(DAY_SPAN),
            }),
            ..DAY_SPAN_BAND
        },
    ),
    (
        "trailing and leading window, custom granularity",
        ScanBand {
            input: rewritten(Rewrite::Regular {
                trailing: Some("7 day"),
                leading: Some("1 day"),
                span: Some(CUSTOM_SPAN),
            }),
            tz: Tz::UTC,
            aligned: Band::Bounded(CUSTOM_SPAN.from, CUSTOM_SPAN.to_aligned),
            stepped: Band::Bounded(CUSTOM_SPAN.from, CUSTOM_SPAN.to_stepped),
        },
    ),
    (
        "unbounded trailing window",
        ScanBand {
            input: rewritten(Rewrite::Regular {
                trailing: Some("unbounded"),
                leading: None,
                span: Some(DAY_SPAN),
            }),
            ..UNBOUNDED
        },
    ),
    (
        "unbounded leading window",
        ScanBand {
            input: rewritten(Rewrite::Regular {
                trailing: Some("7 day"),
                leading: Some("unbounded"),
                span: Some(DAY_SPAN),
            }),
            ..UNBOUNDED
        },
    ),
    (
        "trailing window, series not known while planning",
        ScanBand {
            input: rewritten(Rewrite::Regular {
                trailing: Some("7 day"),
                leading: None,
                span: None,
            }),
            ..UNBOUNDED
        },
    ),
    (
        "offset window, trailing from the end",
        ScanBand {
            input: rewritten(OFFSET_TRAILING_WEEK),
            tz: Tz::UTC,
            aligned: Band::Bounded("2024-01-24T23:59:59.999", "2024-01-31T23:59:59.999"),
            stepped: Band::Bounded("2024-01-24T23:59:59.999", "2024-01-31T23:59:59.999"),
        },
    ),
    (
        "offset window, leading from the start",
        ScanBand {
            input: rewritten(Rewrite::WithoutGranularity {
                trailing: None,
                leading: Some("7 day"),
                offset: "start",
            }),
            tz: Tz::UTC,
            aligned: Band::Bounded("2024-01-01T00:00:00.000", "2024-01-08T00:00:00.000"),
            stepped: Band::Bounded("2024-01-01T00:00:00.000", "2024-01-08T00:00:00.000"),
        },
    ),
    (
        "offset window, trailing and leading",
        ScanBand {
            input: rewritten(Rewrite::WithoutGranularity {
                trailing: Some("7 day"),
                leading: Some("1 day"),
                offset: "end",
            }),
            tz: Tz::UTC,
            aligned: Band::Bounded("2024-01-24T23:59:59.999", "2024-02-01T23:59:59.999"),
            stepped: Band::Bounded("2024-01-24T23:59:59.999", "2024-02-01T23:59:59.999"),
        },
    ),
    (
        "offset window, unbounded trailing",
        ScanBand {
            input: rewritten(Rewrite::WithoutGranularity {
                trailing: Some("unbounded"),
                leading: Some("1 day"),
                offset: "end",
            }),
            ..UNBOUNDED
        },
    ),
    (
        "offset window across a DST change · UTC",
        ScanBand {
            input: Input::Rewritten {
                query: DST_DATE_RANGE,
                rewrite: HOUR_BEFORE_START,
            },
            tz: Tz::UTC,
            aligned: Band::Bounded("2024-03-10T02:30:00.000", "2024-03-10T03:30:00.000"),
            stepped: Band::Bounded("2024-03-10T02:30:00.000", "2024-03-10T03:30:00.000"),
        },
    ),
    (
        "offset window across a DST change · America/Los_Angeles",
        ScanBand {
            input: Input::Rewritten {
                query: DST_DATE_RANGE,
                rewrite: HOUR_BEFORE_START,
            },
            tz: Tz::America__Los_Angeles,
            aligned: Band::Bounded("2024-03-10T03:00:00.000", "2024-03-10T03:30:00.000"),
            stepped: Band::Bounded("2024-03-10T03:00:00.000", "2024-03-10T03:30:00.000"),
        },
    ),
    (
        "to_date window",
        ScanBand {
            input: rewritten(MONTH_TO_DATE),
            ..DAY_SPAN_BAND
        },
    ),
    (
        "to_date window, series not known while planning",
        ScanBand {
            input: rewritten(Rewrite::ToDate {
                granularity: "month",
                span: None,
            }),
            ..UNBOUNDED
        },
    ),
    (
        "inDateRange",
        ScanBand {
            input: Input::DateRange {
                member: "base.col_time",
                from: "2024-01-01",
                to: "2024-01-31",
            },
            tz: Tz::UTC,
            aligned: Band::NotRolling,
            stepped: Band::NotRolling,
        },
    ),
];

#[test]
fn test_rolling_scan_band() {
    check_table("rolling scan band", SCAN_BAND, |_, expected, cells| {
        let ctx = context(expected.tz);
        let filter = filter(&ctx, expected.input);
        let band = |generated: bool| {
            filter
                .operation()
                .rolling_scan_band(expected.tz, |span| Ok(span.to(generated).clone()))
                .unwrap()
        };
        cells.eq("aligned", band(false), expected.aligned.expected());
        cells.eq("stepped", band(true), expected.stepped.expected());
    });
}

/// The kind of a date-range filter and its bounds formatted at millisecond and
/// microsecond precision.
struct FormattedRange {
    input: Input,
    kind: Option<&'static str>,
    millis: Option<(&'static str, &'static str)>,
    micros: Option<(&'static str, &'static str)>,
}

const IN_RANGE: FormattedRange = FormattedRange {
    input: request("inDateRange", &["2024-01-01", "2024-01-31"]),
    kind: Some("InRange"),
    millis: None,
    micros: None,
};

const FORMATTED_RANGE: &[(&str, FormattedRange)] = &[
    (
        "inDateRange · dates",
        FormattedRange {
            input: request("inDateRange", &["2024-01-01", "2024-01-31"]),
            millis: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
            micros: Some(("2024-01-01T00:00:00.000000", "2024-01-31T23:59:59.999999")),
            ..IN_RANGE
        },
    ),
    (
        "inDateRange · times to the second",
        FormattedRange {
            input: request(
                "inDateRange",
                &["2024-01-01T10:00:00", "2024-01-31T10:00:00"],
            ),
            millis: Some(("2024-01-01T10:00:00", "2024-01-31T10:00:00")),
            micros: Some(("2024-01-01T10:00:00", "2024-01-31T10:00:00")),
            ..IN_RANGE
        },
    ),
    (
        "inDateRange · times to the millisecond",
        FormattedRange {
            input: request(
                "inDateRange",
                &["2024-01-01T10:00:00.000", "2024-01-31T10:00:00.999"],
            ),
            millis: Some(("2024-01-01T10:00:00.000", "2024-01-31T10:00:00.999")),
            micros: Some(("2024-01-01T10:00:00.000000", "2024-01-31T10:00:00.999999")),
            ..IN_RANGE
        },
    ),
    (
        "inDateRange · a bound with an offset",
        FormattedRange {
            input: request("inDateRange", &["2024-01-01T00:00:00Z", "2024-01-31"]),
            millis: Some(("2024-01-01T00:00:00Z", "2024-01-31T23:59:59.999")),
            micros: Some(("2024-01-01T00:00:00Z", "2024-01-31T23:59:59.999999")),
            ..IN_RANGE
        },
    ),
    (
        "inDateRange · partition range placeholders",
        FormattedRange {
            input: request(
                "inDateRange",
                &["__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE"],
            ),
            millis: Some(("__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE")),
            micros: Some(("__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE")),
            ..IN_RANGE
        },
    ),
    (
        "notInDateRange · dates",
        FormattedRange {
            input: request("notInDateRange", &["2024-01-01", "2024-01-31"]),
            kind: Some("NotInRange"),
            millis: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
            micros: Some(("2024-01-01T00:00:00.000000", "2024-01-31T23:59:59.999999")),
        },
    ),
    (
        "dateRange · time dimension",
        FormattedRange {
            input: Input::DateRange {
                member: "base.col_time",
                from: "2024-01-01",
                to: "2024-01-31",
            },
            millis: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
            micros: Some(("2024-01-01T00:00:00.000000", "2024-01-31T23:59:59.999999")),
            ..IN_RANGE
        },
    ),
    (
        "beforeDate",
        FormattedRange {
            input: request("beforeDate", &["2024-01-15"]),
            kind: None,
            millis: None,
            micros: None,
        },
    ),
];

#[test]
fn test_formatted_date_range() {
    let ctx = context(Tz::UTC);
    check_table(
        "formatted date range",
        FORMATTED_RANGE,
        |_, expected, cells| {
            let filter = filter(&ctx, expected.input);
            let (kind, millis, micros) = match filter.operation() {
                FilterOp::DateRange(op) => (
                    Some(match op.kind {
                        DateRangeKind::InRange => "InRange",
                        DateRangeKind::NotInRange => "NotInRange",
                    }),
                    op.formatted_date_range(3).ok(),
                    op.formatted_date_range(6).ok(),
                ),
                _ => (None, None, None),
            };
            cells.eq("kind", kind, expected.kind);
            cells.eq(
                "millis",
                millis,
                expected.millis.and_then(|(f, t)| bounds(f, t)),
            );
            cells.eq(
                "micros",
                micros,
                expected.micros.and_then(|(f, t)| bounds(f, t)),
            );
        },
    );
}

/// What a rolling-window rewrite writes into the filter's positional values
/// comes back out of the decoded operation.
const ROLLING_VALUES_ROUND_TRIP: &[(&str, Rewrite)] = &[
    ("regular · trailing, predefined granularity", TRAILING_WEEK),
    (
        "regular · trailing and leading, custom granularity",
        Rewrite::Regular {
            trailing: Some("7 day"),
            leading: Some("1 day"),
            span: Some(CUSTOM_SPAN),
        },
    ),
    (
        "regular · leading, series not known while planning",
        Rewrite::Regular {
            trailing: None,
            leading: Some("7 day"),
            span: None,
        },
    ),
    (
        "regular · unbounded trailing",
        Rewrite::Regular {
            trailing: Some("unbounded"),
            leading: None,
            span: Some(DAY_SPAN),
        },
    ),
    ("to_date · predefined granularity", MONTH_TO_DATE),
    (
        "to_date · custom granularity",
        Rewrite::ToDate {
            granularity: "month",
            span: Some(CUSTOM_SPAN),
        },
    ),
    (
        "to_date · series not known while planning",
        Rewrite::ToDate {
            granularity: "month",
            span: None,
        },
    ),
    ("offset · trailing from the end", OFFSET_TRAILING_WEEK),
    (
        "offset · leading from the start",
        Rewrite::WithoutGranularity {
            trailing: None,
            leading: Some("7 day"),
            offset: "start",
        },
    ),
    (
        "offset · unbounded trailing, leading",
        Rewrite::WithoutGranularity {
            trailing: Some("unbounded"),
            leading: Some("1 day"),
            offset: "end",
        },
    ),
];

fn span_debug(span: Option<&SeriesSpan>) -> Option<String> {
    span.map(|span| format!("{span:?}"))
}

#[test]
fn test_rolling_values_round_trip() {
    let ctx = context(Tz::UTC);
    check_table(
        "rolling values round trip",
        ROLLING_VALUES_ROUND_TRIP,
        |_, written, cells| {
            let filter = filter(&ctx, rewritten(*written));
            let written_span =
                |span: Option<Span>| span_debug(span.map(|s| s.series_span()).as_ref());
            match (*written, filter.operation()) {
                (
                    Rewrite::Regular {
                        trailing,
                        leading,
                        span,
                    },
                    FilterOp::RegularRollingWindow(op),
                ) => {
                    cells.eq("trailing", op.trailing.clone(), opt(trailing));
                    cells.eq("leading", op.leading.clone(), opt(leading));
                    cells.eq(
                        "span",
                        span_debug(op.scan_range.as_ref()),
                        written_span(span),
                    );
                }
                (Rewrite::ToDate { span, .. }, FilterOp::ToDateRollingWindow(op)) => {
                    cells.eq(
                        "span",
                        span_debug(op.window_range.as_ref()),
                        written_span(span),
                    );
                }
                (
                    Rewrite::WithoutGranularity {
                        trailing,
                        leading,
                        offset,
                    },
                    FilterOp::RollingWindowOffset(op),
                ) => {
                    cells.eq("from", op.from.as_deref(), Some("2024-01-01"));
                    cells.eq("to", op.to.as_deref(), Some("2024-01-31"));
                    cells.eq("trailing", op.trailing.clone(), opt(trailing));
                    cells.eq("leading", op.leading.clone(), opt(leading));
                    cells.eq("offset", op.offset.as_str(), offset);
                }
                (_, op) => cells.eq(
                    "operation",
                    format!("{op:?}"),
                    "a rolling window".to_string(),
                ),
            }
        },
    );
}

/// The query's time-dimension filters after a rewrite. Its dimension filters
/// never change.
struct Rewritten {
    query: &'static str,
    rewrite: Rewrite,
    time_filters: &'static [&'static str],
}

fn check_rewrites(table: &str, rows: &[(&str, Rewritten)]) {
    let ctx = context(Tz::UTC);
    check_table(table, rows, |_, expected, cells| {
        let before = ctx.create_query_properties(expected.query).unwrap();
        let after = rewrite(&ctx, expected.query, expected.rewrite);
        cells.eq(
            "time filters",
            describe(after.time_dimensions_filters()),
            owned(expected.time_filters),
        );
        cells.eq(
            "dimension filters",
            describe(after.dimensions_filters()),
            describe(before.dimensions_filters()),
        );
    });
}

const NO_FRAME: Rewrite = Rewrite::WithoutGranularity {
    trailing: None,
    leading: None,
    offset: "end",
};

const UNBOUNDED_BOTH: Rewrite = Rewrite::WithoutGranularity {
    trailing: Some("unbounded"),
    leading: Some("unbounded"),
    offset: "end",
};

const NEW_RANGE: Rewrite = Rewrite::Range {
    from: "(SELECT min_date)",
    to: "(SELECT max_date)",
};

const NEW_BOUNDS: Rewrite = Rewrite::Bounds {
    of: Target::FirstTimeFilter,
    from: "2023-12-01",
    to: "2024-01-31",
};

const NEW_RANGE_TO_SUBQUERY: Rewrite = Rewrite::RangeToSubquery {
    from: "(SELECT min_date)",
    to: "(SELECT max_date)",
};

const WITHOUT_GRANULARITY: &[(&str, Rewritten)] = &[
    (
        "date range · trailing from the end",
        Rewritten {
            query: DATE_RANGE,
            rewrite: OFFSET_TRAILING_WEEK,
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, end]"#,
            ],
        },
    ),
    (
        "date range · leading from the start",
        Rewritten {
            query: DATE_RANGE,
            rewrite: Rewrite::WithoutGranularity {
                trailing: None,
                leading: Some("7 day"),
                offset: "start",
            },
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, null, 7 day, start]"#,
            ],
        },
    ),
    (
        "date range · unbounded trailing, leading",
        Rewritten {
            query: DATE_RANGE,
            rewrite: Rewrite::WithoutGranularity {
                trailing: Some("unbounded"),
                leading: Some("1 day"),
                offset: "end",
            },
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, unbounded, 1 day, end]"#,
            ],
        },
    ),
    (
        "date range · no frame",
        Rewritten {
            query: DATE_RANGE,
            rewrite: NO_FRAME,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31]"#,
            ],
        },
    ),
    (
        "date range · unbounded both sides",
        Rewritten {
            query: DATE_RANGE,
            rewrite: UNBOUNDED_BOTH,
            time_filters: &[],
        },
    ),
    (
        "no date range",
        Rewritten {
            query: NO_DATE_RANGE,
            rewrite: OFFSET_TRAILING_WEEK,
            time_filters: &[],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: OFFSET_TRAILING_WEEK,
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, end]"#,
            ],
        },
    ),
    (
        "other filter · unbounded both sides",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: UNBOUNDED_BOTH,
            time_filters: &[],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: OFFSET_TRAILING_WEEK,
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, end]"#,
                r#"RollingWindowOffsetDateRange TimeDimension("base.col_time_month") [2024-01-10, 2024-02-10, 7 day, null, end]"#,
            ],
        },
    ),
    (
        "second date range · unbounded both sides",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: UNBOUNDED_BOTH,
            time_filters: &[],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: OFFSET_TRAILING_WEEK,
            time_filters: &[
                r#"RollingWindowOffsetDateRange TimeDimension("view.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, end]"#,
            ],
        },
    ),
];

#[test]
fn test_replace_date_range_for_rolling_window_without_granularity() {
    check_rewrites("without granularity", WITHOUT_GRANULARITY);
}

const REGULAR: &[(&str, Rewritten)] = &[
    (
        "date range",
        Rewritten {
            query: DATE_RANGE,
            rewrite: TRAILING_WEEK,
            time_filters: &[
                r#"RegularRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "date range · series not known while planning",
        Rewritten {
            query: DATE_RANGE,
            rewrite: Rewrite::Regular {
                trailing: Some("7 day"),
                leading: None,
                span: None,
            },
            time_filters: &[
                r#"RegularRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null]"#,
            ],
        },
    ),
    (
        "no date range",
        Rewritten {
            query: NO_DATE_RANGE,
            rewrite: TRAILING_WEEK,
            time_filters: &[],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: TRAILING_WEEK,
            time_filters: &[
                r#"RegularRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: TRAILING_WEEK,
            time_filters: &[
                r#"RegularRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
                r#"RegularRollingWindowDateRange TimeDimension("base.col_time_month") [2024-01-10, 2024-02-10, 7 day, null, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: TRAILING_WEEK,
            time_filters: &[
                r#"RegularRollingWindowDateRange TimeDimension("view.col_time_day") [2024-01-01, 2024-01-31, 7 day, null, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
];

#[test]
fn test_replace_regular_date_range_filter() {
    check_rewrites("regular", REGULAR);
}

const TO_DATE: &[(&str, Rewritten)] = &[
    (
        "date range",
        Rewritten {
            query: DATE_RANGE,
            rewrite: MONTH_TO_DATE,
            time_filters: &[
                r#"ToDateRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, month, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "date range · series not known while planning",
        Rewritten {
            query: DATE_RANGE,
            rewrite: Rewrite::ToDate {
                granularity: "month",
                span: None,
            },
            time_filters: &[
                r#"ToDateRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, month]"#,
            ],
        },
    ),
    (
        "no date range",
        Rewritten {
            query: NO_DATE_RANGE,
            rewrite: MONTH_TO_DATE,
            time_filters: &[],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: MONTH_TO_DATE,
            time_filters: &[
                r#"ToDateRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, month, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: MONTH_TO_DATE,
            time_filters: &[
                r#"ToDateRollingWindowDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31, month, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
                r#"ToDateRollingWindowDateRange TimeDimension("base.col_time_month") [2024-01-10, 2024-02-10, month, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: MONTH_TO_DATE,
            time_filters: &[
                r#"ToDateRollingWindowDateRange TimeDimension("view.col_time_day") [2024-01-01, 2024-01-31, month, 2023-12-25T00:00:00.000, 2024-01-31T23:59:59.999, 2024-02-01T23:59:59.999, true]"#,
            ],
        },
    ),
];

#[test]
fn test_replace_to_date_date_range_filter() {
    check_rewrites("to_date", TO_DATE);
}

const RANGE: &[(&str, Rewritten)] = &[
    (
        "date range",
        Rewritten {
            query: DATE_RANGE,
            rewrite: NEW_RANGE,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)]"#,
            ],
        },
    ),
    (
        "no date range",
        Rewritten {
            query: NO_DATE_RANGE,
            rewrite: NEW_RANGE,
            time_filters: &[],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: NEW_RANGE,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)]"#,
            ],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: NEW_RANGE,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)]"#,
                r#"InDateRange TimeDimension("base.col_time_month") [(SELECT min_date), (SELECT max_date)]"#,
            ],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: NEW_RANGE,
            time_filters: &[
                r#"InDateRange TimeDimension("view.col_time_day") [(SELECT min_date), (SELECT max_date)]"#,
            ],
        },
    ),
];

#[test]
fn test_replace_range_in_date_filter() {
    check_rewrites("range", RANGE);
}

const BOUNDS: &[(&str, Rewritten)] = &[
    (
        "date range",
        Rewritten {
            query: DATE_RANGE,
            rewrite: NEW_BOUNDS,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [2023-12-01, 2024-01-31]"#,
            ],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: NEW_BOUNDS,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [2023-12-01, 2024-01-31]"#,
            ],
        },
    ),
    (
        "other filter · the request filter handed",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: Rewrite::Bounds {
                of: Target::RequestFilter,
                from: "2023-12-01",
                to: "2024-01-31",
            },
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [2024-01-01, 2024-01-31]"#,
            ],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: NEW_BOUNDS,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [2023-12-01, 2024-01-31]"#,
                r#"InDateRange TimeDimension("base.col_time_month") [2024-01-10, 2024-02-10]"#,
            ],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: NEW_BOUNDS,
            time_filters: &[
                r#"InDateRange TimeDimension("view.col_time_day") [2023-12-01, 2024-01-31]"#,
            ],
        },
    ),
];

#[test]
fn test_replace_bounds_of_date_filter() {
    check_rewrites("bounds", BOUNDS);
}

const RANGE_TO_SUBQUERY: &[(&str, Rewritten)] = &[
    (
        "date range",
        Rewritten {
            query: DATE_RANGE,
            rewrite: NEW_RANGE_TO_SUBQUERY,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)] raw"#,
            ],
        },
    ),
    (
        "no date range",
        Rewritten {
            query: NO_DATE_RANGE,
            rewrite: NEW_RANGE_TO_SUBQUERY,
            time_filters: &[],
        },
    ),
    (
        "other filter",
        Rewritten {
            query: OTHER_FILTER,
            rewrite: NEW_RANGE_TO_SUBQUERY,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)] raw"#,
            ],
        },
    ),
    (
        "second date range",
        Rewritten {
            query: SECOND_DATE_RANGE,
            rewrite: NEW_RANGE_TO_SUBQUERY,
            time_filters: &[
                r#"InDateRange TimeDimension("base.col_time_day") [(SELECT min_date), (SELECT max_date)] raw"#,
                r#"InDateRange TimeDimension("base.col_time_month") [(SELECT min_date), (SELECT max_date)] raw"#,
            ],
        },
    ),
    (
        "view",
        Rewritten {
            query: VIEW_DATE_RANGE,
            rewrite: NEW_RANGE_TO_SUBQUERY,
            time_filters: &[
                r#"InDateRange TimeDimension("view.col_time_day") [(SELECT min_date), (SELECT max_date)] raw"#,
            ],
        },
    ),
];

#[test]
fn test_replace_range_to_subquery_in_date_filter() {
    check_rewrites("range to subquery", RANGE_TO_SUBQUERY);
}
