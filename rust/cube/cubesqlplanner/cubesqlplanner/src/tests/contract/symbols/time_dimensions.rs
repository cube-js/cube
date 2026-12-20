//! A time dimension: a base dimension read at a granularity over a date
//! range, and the time dimensions derived from it at another granularity or
//! range.

use super::{owned, strings, sym, QueryModel};
use crate::planner::TimeDimensionSymbol;
use crate::tests::contract::table::check_table;
use chrono_tz::Tz;
use std::rc::Rc;

/// `cube.dimension.granularity` as the compiler resolves it, or
/// `cube.dimension` as a time dimension with no granularity.
fn time_dimension(model: &QueryModel, path: &str) -> Rc<TimeDimensionSymbol> {
    if path.split('.').count() == 2 {
        model
            .context()
            .create_time_dimension(path, None)
            .unwrap()
            .as_time_dimension()
            .unwrap()
    } else {
        model.member(path).as_time_dimension().unwrap()
    }
}

fn range(range: Option<[&str; 2]>) -> Option<(String, String)> {
    range.map(|[from, to]| (from.to_string(), to.to_string()))
}

/// What a time dimension reads and at which granularity.
struct Granularity {
    base_symbol: &'static str,
    granularity: Option<&'static str>,
    /// `None` when there is no granularity object to ask.
    is_predefined: Option<bool>,
    resolved_granularity: Option<&'static str>,
    has_calendar_sql: bool,
    resolved_base_id: &'static str,
}

const COL_TIME_DAY: Granularity = Granularity {
    base_symbol: r#"Dimension("base.col_time")"#,
    granularity: Some("day"),
    is_predefined: Some(true),
    resolved_granularity: Some("day"),
    has_calendar_sql: false,
    resolved_base_id: "base.col_time",
};

const GRANULARITIES: &[(&str, Granularity)] = &[
    (
        "base.col_time",
        Granularity {
            granularity: None,
            is_predefined: None,
            resolved_granularity: None,
            ..COL_TIME_DAY
        },
    ),
    ("base.col_time.day", COL_TIME_DAY),
    (
        "base.col_time.half_year",
        Granularity {
            granularity: Some("half_year"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            ..COL_TIME_DAY
        },
    ),
    (
        "base.col_time.month_from_tenth",
        Granularity {
            granularity: Some("month_from_tenth"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            ..COL_TIME_DAY
        },
    ),
    (
        "base.col_time.own_sql_month",
        Granularity {
            granularity: Some("own_sql_month"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            has_calendar_sql: true,
            ..COL_TIME_DAY
        },
    ),
    // A granularity with a predefined name but SQL of its own is custom.
    (
        "base.col_time.quarter",
        Granularity {
            granularity: Some("quarter"),
            is_predefined: Some(false),
            resolved_granularity: Some("quarter"),
            has_calendar_sql: true,
            ..COL_TIME_DAY
        },
    ),
    (
        "base.proxy_time.day",
        Granularity {
            base_symbol: r#"Dimension("base.proxy_time")"#,
            ..COL_TIME_DAY
        },
    ),
    (
        "base.proxy_time.own_half_year",
        Granularity {
            base_symbol: r#"Dimension("base.proxy_time")"#,
            granularity: Some("own_half_year"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            ..COL_TIME_DAY
        },
    ),
    (
        "view.col_time",
        Granularity {
            base_symbol: r#"Ref("view.col_time")"#,
            granularity: None,
            is_predefined: None,
            resolved_granularity: None,
            ..COL_TIME_DAY
        },
    ),
    (
        "view.col_time.day",
        Granularity {
            base_symbol: r#"Ref("view.col_time")"#,
            ..COL_TIME_DAY
        },
    ),
    (
        "view.col_time.half_year",
        Granularity {
            base_symbol: r#"Ref("view.col_time")"#,
            granularity: Some("half_year"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            ..COL_TIME_DAY
        },
    ),
    (
        "view.proxy_time.own_half_year",
        Granularity {
            base_symbol: r#"Ref("view.proxy_time")"#,
            granularity: Some("own_half_year"),
            is_predefined: Some(false),
            resolved_granularity: Some("month"),
            ..COL_TIME_DAY
        },
    ),
];

#[test]
fn test_granularities() {
    let model = QueryModel::new("time_dimensions");
    check_table("granularities", GRANULARITIES, |path, expected, cells| {
        let td = time_dimension(&model, path);
        cells.eq(
            "base_symbol",
            sym(td.base_symbol()),
            expected.base_symbol.to_string(),
        );
        cells.eq(
            "granularity",
            td.granularity().clone(),
            owned(expected.granularity),
        );
        cells.eq(
            "has_granularity",
            td.has_granularity(),
            expected.granularity.is_some(),
        );
        cells.eq(
            "has granularity_obj",
            td.granularity_obj().is_some(),
            expected.granularity.is_some(),
        );
        cells.eq(
            "is_predefined",
            td.granularity_obj()
                .as_ref()
                .map(|g| g.is_predefined_granularity()),
            expected.is_predefined,
        );
        cells.eq(
            "resolved_granularity",
            td.resolved_granularity().unwrap(),
            owned(expected.resolved_granularity),
        );
        cells.eq(
            "has_calendar_sql",
            td.granularity_obj()
                .as_ref()
                .is_some_and(|g| g.calendar_sql().is_some()),
            expected.has_calendar_sql,
        );
        cells.eq(
            "resolved_base_id",
            td.resolved_base_id().full_name().clone(),
            expected.resolved_base_id.to_string(),
        );
    });
}

/// One re-derivation a planner applies to a time dimension.
enum Step {
    WithDateRange(Option<[&'static str; 2]>),
    ChangeGranularity(Option<&'static str>),
    ReferenceMember,
}

/// A time dimension after a chain of re-derivations.
struct Derived {
    from: &'static str,
    steps: &'static [Step],
    full_name: &'static str,
    alias: &'static str,
    granularity: Option<&'static str>,
    date_range: Option<[&'static str; 2]>,
    base_symbol: &'static str,
}

const WHOLE_MONTHS: [&str; 2] = ["2024-01-01", "2024-03-31"];

const MONTH: Derived = Derived {
    from: "base.col_time.month",
    steps: &[],
    full_name: "base.col_time_month",
    alias: "base__col_time_month",
    granularity: Some("month"),
    date_range: None,
    base_symbol: r#"Dimension("base.col_time")"#,
};

const VIEW_MONTH: Derived = Derived {
    from: "view.col_time.month",
    full_name: "view.col_time_month",
    alias: "view__col_time_month",
    base_symbol: r#"Ref("view.col_time")"#,
    ..MONTH
};

const DERIVED: &[(&str, Derived)] = &[
    ("as compiled", MONTH),
    (
        "with a date range",
        Derived {
            steps: &[Step::WithDateRange(Some(WHOLE_MONTHS))],
            date_range: Some(WHOLE_MONTHS),
            ..MONTH
        },
    ),
    (
        "with the date range taken off",
        Derived {
            steps: &[
                Step::WithDateRange(Some(WHOLE_MONTHS)),
                Step::WithDateRange(None),
            ],
            ..MONTH
        },
    ),
    (
        "at another granularity",
        Derived {
            steps: &[
                Step::WithDateRange(Some(WHOLE_MONTHS)),
                Step::ChangeGranularity(Some("day")),
            ],
            full_name: "base.col_time_day",
            alias: "base__col_time_day",
            granularity: Some("day"),
            date_range: Some(WHOLE_MONTHS),
            ..MONTH
        },
    ),
    (
        "at no granularity",
        Derived {
            steps: &[Step::ChangeGranularity(None)],
            full_name: "base.col_time_day",
            alias: "base__col_time_day",
            granularity: None,
            ..MONTH
        },
    ),
    ("view member as compiled", VIEW_MONTH),
    (
        "view member, the member it references",
        Derived {
            steps: &[Step::ReferenceMember],
            full_name: "base.col_time_month",
            alias: "base__col_time_month",
            base_symbol: r#"Dimension("base.col_time")"#,
            ..VIEW_MONTH
        },
    ),
    (
        "view member with a date range, the member it references",
        Derived {
            steps: &[
                Step::WithDateRange(Some(WHOLE_MONTHS)),
                Step::ReferenceMember,
            ],
            full_name: "base.col_time_month",
            alias: "view__col_time_month",
            date_range: Some(WHOLE_MONTHS),
            base_symbol: r#"Dimension("base.col_time")"#,
            ..VIEW_MONTH
        },
    ),
];

fn derive(model: &QueryModel, from: &str, steps: &[Step]) -> Rc<TimeDimensionSymbol> {
    let mut td = time_dimension(model, from);
    for step in steps {
        td = match step {
            Step::WithDateRange(date_range) => td.with_date_range(range(*date_range)),
            Step::ChangeGranularity(granularity) => td.with_granularity(
                model
                    .context()
                    .compile_granularity(&td, *granularity)
                    .unwrap(),
            ),
            Step::ReferenceMember => td
                .reference_member()
                .expect("a reference")
                .as_time_dimension()
                .unwrap(),
        };
    }
    td
}

#[test]
fn test_derived() {
    let model = QueryModel::new("time_dimensions");
    check_table("derived", DERIVED, |_, expected, cells| {
        let td = derive(&model, expected.from, expected.steps);
        cells.eq("full_name", td.full_name(), expected.full_name.to_string());
        cells.eq("alias", td.alias(), expected.alias.to_string());
        cells.eq(
            "granularity",
            td.granularity().clone(),
            owned(expected.granularity),
        );
        cells.eq(
            "date_range_vec",
            td.date_range_vec(),
            range(expected.date_range).map(|(from, to)| vec![from, to]),
        );
        cells.eq(
            "base_symbol",
            sym(td.base_symbol()),
            expected.base_symbol.to_string(),
        );
    });
}

/// The granularity a pre-aggregation must have to serve the time dimension
/// over a date range.
struct Rollup {
    member: &'static str,
    date_range: Option<[&'static str; 2]>,
    rollup_granularity: Option<&'static str>,
}

const PART_OF_A_MONTH: [&str; 2] = ["2024-01-05", "2024-01-20"];
const WHOLE_YEAR: [&str; 2] = ["2024-01-01", "2024-12-31"];
const FIRST_HALF: [&str; 2] = ["2024-01-01", "2024-06-30"];
const HALF_FROM_FEBRUARY: [&str; 2] = ["2024-02-01", "2024-07-31"];

const ROLLUPS: &[(&str, Rollup)] = &[
    (
        "predefined, no range",
        Rollup {
            member: "base.col_time.month",
            date_range: None,
            rollup_granularity: Some("month"),
        },
    ),
    (
        "predefined, range of whole units",
        Rollup {
            member: "base.col_time.month",
            date_range: Some(WHOLE_MONTHS),
            rollup_granularity: Some("month"),
        },
    ),
    (
        "predefined, range finer than the unit",
        Rollup {
            member: "base.col_time.month",
            date_range: Some(PART_OF_A_MONTH),
            rollup_granularity: Some("day"),
        },
    ),
    (
        "predefined, range coarser than the unit",
        Rollup {
            member: "base.col_time.day",
            date_range: Some(WHOLE_YEAR),
            rollup_granularity: Some("day"),
        },
    ),
    (
        "no granularity, no range",
        Rollup {
            member: "base.col_time",
            date_range: None,
            rollup_granularity: None,
        },
    ),
    (
        "no granularity, range",
        Rollup {
            member: "base.col_time",
            date_range: Some(WHOLE_MONTHS),
            rollup_granularity: Some("month"),
        },
    ),
    (
        "custom, no range",
        Rollup {
            member: "base.col_time.half_year",
            date_range: None,
            rollup_granularity: Some("half_year"),
        },
    ),
    (
        "custom, range aligned with it",
        Rollup {
            member: "base.col_time.half_year",
            date_range: Some(FIRST_HALF),
            rollup_granularity: Some("half_year"),
        },
    ),
    (
        "custom, range not aligned with it",
        Rollup {
            member: "base.col_time.half_year",
            date_range: Some(HALF_FROM_FEBRUARY),
            rollup_granularity: Some("month"),
        },
    ),
    (
        "custom with an origin off the year start, aligned range",
        Rollup {
            member: "base.col_time.half_year_from_march",
            date_range: Some(["2024-03-01", "2024-08-31"]),
            rollup_granularity: Some("half_year_from_march"),
        },
    ),
    (
        "custom with own SQL, range",
        Rollup {
            member: "base.col_time.own_sql_month",
            date_range: Some(WHOLE_MONTHS),
            rollup_granularity: Some("own_sql_month"),
        },
    ),
];

#[test]
fn test_rollup_granularity() {
    let model = QueryModel::new("time_dimensions");
    let timezone = model.state().query_tools().timezone();
    check_table("rollup granularity", ROLLUPS, |_, expected, cells| {
        let td =
            time_dimension(&model, expected.member).with_date_range(range(expected.date_range));
        cells.eq(
            "rollup_granularity",
            td.rollup_granularity(timezone).unwrap(),
            owned(expected.rollup_granularity),
        );
    });
}

/// The range a time series over the time dimension starts and ends at.
enum Series {
    Range(&'static str, &'static str),
    NoRange,
    Error(&'static str),
}

struct TimeSeries {
    member: &'static str,
    date_range: Option<&'static [&'static str]>,
    series: Series,
}

const TIME_SERIES: &[(&str, TimeSeries)] = &[
    (
        "predefined",
        TimeSeries {
            member: "base.col_time.month",
            date_range: Some(&["2024-02-15", "2024-05-10"]),
            series: Series::Range("2024-02-15", "2024-05-10"),
        },
    ),
    (
        "no granularity",
        TimeSeries {
            member: "base.col_time",
            date_range: Some(&["2024-02-15", "2024-05-10"]),
            series: Series::Range("2024-02-15", "2024-05-10"),
        },
    ),
    (
        "custom: start moves back to the origin's grid",
        TimeSeries {
            member: "base.col_time.half_year",
            date_range: Some(&["2024-02-15", "2024-05-10"]),
            series: Series::Range("2024-01-01T00:00:00.000", "2024-05-10T00:00:00.000"),
        },
    ),
    (
        "custom with an offset",
        TimeSeries {
            member: "base.col_time.month_from_tenth",
            date_range: Some(&["2024-02-15", "2024-05-10"]),
            series: Series::Range("2024-02-10T00:00:00.000", "2024-05-10T00:00:00.000"),
        },
    ),
    (
        "no range",
        TimeSeries {
            member: "base.col_time.half_year",
            date_range: None,
            series: Series::NoRange,
        },
    ),
    (
        "range of one bound",
        TimeSeries {
            member: "base.col_time.month",
            date_range: Some(&["2024-02-15"]),
            series: Series::Error(r#"Invalid date range: ["2024-02-15"]"#),
        },
    ),
    (
        "custom over a partition range",
        TimeSeries {
            member: "base.col_time.half_year",
            date_range: Some(&["__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE"]),
            series: Series::Error(
                "A partitioned pre-aggregation can't be built over a time series with a custom granularity",
            ),
        },
    ),
    (
        "predefined over a partition range",
        TimeSeries {
            member: "base.col_time.month",
            date_range: Some(&["__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE"]),
            series: Series::Range("__FROM_PARTITION_RANGE", "__TO_PARTITION_RANGE"),
        },
    ),
];

#[test]
fn test_range_for_time_series() {
    let model = QueryModel::new("time_dimensions");
    check_table(
        "range for time series",
        TIME_SERIES,
        |_, expected, cells| {
            let td = time_dimension(&model, expected.member);
            let actual =
                match td.get_range_for_time_series(expected.date_range.map(strings), Tz::UTC) {
                    Ok(Some((from, to))) => format!("{from} .. {to}"),
                    Ok(None) => "no range".to_string(),
                    Err(e) => format!("error: {}", e.message),
                };
            let expected = match expected.series {
                Series::Range(from, to) => format!("{from} .. {to}"),
                Series::NoRange => "no range".to_string(),
                Series::Error(message) => format!("error: {message}"),
            };
            cells.eq("get_range_for_time_series", actual, expected);
        },
    );
}
