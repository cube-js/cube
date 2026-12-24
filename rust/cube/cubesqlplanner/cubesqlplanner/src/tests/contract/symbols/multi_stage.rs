//! Multi-stage members and time shifts. Multi-stage planners read the grain a
//! member changes and the filter it re-scopes; time-shift planning reads the
//! shifts a measure declares and the calendar shifts a dimension provides.

use super::{opt_syms, owned, strings, sym, syms, Model};
use crate::planner::symbols::{MeasureTimeShifts, MultiStageFilterMode, MultiStageProperties};
use crate::planner::time_dimension::SqlInterval;
use crate::planner::MemberSymbol;
use crate::tests::contract::table::check_table;

fn multi_stage(symbol: &MemberSymbol) -> Option<MultiStageProperties> {
    match symbol {
        MemberSymbol::Measure(m) => m.multi_stage().cloned(),
        MemberSymbol::Dimension(d) => d.multi_stage().cloned(),
        MemberSymbol::TimeDimension(_)
        | MemberSymbol::MemberExpression(_)
        | MemberSymbol::Ref(_) => None,
    }
}

fn opt_strings(values: Option<&[&str]>) -> Option<Vec<String>> {
    values.map(strings)
}

fn interval(text: &str) -> SqlInterval {
    text.parse().unwrap()
}

/// What a multi-stage member changes in the grain it inherits, and through
/// which keys its model declares that.
struct Grain {
    is_multi_stage: bool,
    exclude: Option<&'static [&'static str]>,
    keep_only: Option<&'static [&'static str]>,
    include: Option<&'static [&'static str]>,
    include_key: Option<&'static str>,
}

const NOT_MULTI_STAGE: Grain = Grain {
    is_multi_stage: false,
    exclude: None,
    keep_only: None,
    include: None,
    include_key: None,
};

const INHERITS_GRAIN: Grain = Grain {
    is_multi_stage: true,
    include_key: Some("grain.include"),
    ..NOT_MULTI_STAGE
};

const COL: &[&str] = &[r#"Dimension("base.col")"#];
const OTHER_COL: &[&str] = &[r#"Dimension("base.other_col")"#];

const GRAINS: &[(&str, Grain)] = &[
    ("base.sum", NOT_MULTI_STAGE),
    ("base.legacy_keys_not_multi_stage", NOT_MULTI_STAGE),
    ("base.multi_stage", INHERITS_GRAIN),
    (
        "base.reduce_by",
        Grain {
            exclude: Some(COL),
            include_key: Some("add_group_by"),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.group_by",
        Grain {
            keep_only: Some(COL),
            include_key: Some("add_group_by"),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.add_group_by",
        Grain {
            include: Some(OTHER_COL),
            include_key: Some("add_group_by"),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.grain_exclude",
        Grain {
            exclude: Some(COL),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.grain_keep_only",
        Grain {
            keep_only: Some(&[r#"Dimension("base.col")"#, r#"Dimension("base.col_time")"#]),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.grain_include",
        Grain {
            include: Some(&[r#"Dimension("base.other_time")"#]),
            ..INHERITS_GRAIN
        },
    ),
    // A `grain` block replaces the legacy keys entirely.
    (
        "base.grain_over_legacy_keys",
        Grain {
            exclude: Some(COL),
            ..INHERITS_GRAIN
        },
    ),
    ("base.proxy_col", NOT_MULTI_STAGE),
    (
        "base.multi_stage_dim",
        Grain {
            include_key: Some("add_group_by"),
            ..INHERITS_GRAIN
        },
    ),
    (
        "base.multi_stage_dim_add_group_by",
        Grain {
            include: Some(COL),
            include_key: Some("add_group_by"),
            ..INHERITS_GRAIN
        },
    ),
    // A view member answers for the member it re-exports; the grain itself
    // is only on that member.
    (
        "view.multi_stage",
        Grain {
            include_key: None,
            ..INHERITS_GRAIN
        },
    ),
    (
        "view.multi_stage_dim",
        Grain {
            include_key: None,
            ..INHERITS_GRAIN
        },
    ),
    ("view.sum", NOT_MULTI_STAGE),
];

#[test]
fn test_grains() {
    let mut model = Model::new("multi_stage");
    check_table("grains", GRAINS, |member, expected, cells| {
        let symbol = model.member(member);
        let properties = multi_stage(&symbol);
        cells.eq(
            "is_multi_stage",
            symbol.is_multi_stage(),
            expected.is_multi_stage,
        );
        cells.eq(
            "exclude",
            properties.as_ref().and_then(|p| opt_syms(&p.grain.exclude)),
            opt_strings(expected.exclude),
        );
        cells.eq(
            "keep_only",
            properties
                .as_ref()
                .and_then(|p| opt_syms(&p.grain.keep_only)),
            opt_strings(expected.keep_only),
        );
        cells.eq(
            "include",
            properties.as_ref().and_then(|p| opt_syms(&p.grain.include)),
            opt_strings(expected.include),
        );
        cells.eq(
            "include_key",
            properties
                .as_ref()
                .map(|p| p.grain_declaration.include_key().to_string()),
            owned(expected.include_key),
        );
    });
}

/// The filter context a multi-stage member re-scopes.
struct Filter {
    mode: &'static str,
    exclude: Option<&'static [&'static str]>,
    keep_only: Option<&'static [&'static str]>,
}

const FILTERS: &[(&str, Option<Filter>)] = &[
    ("base.multi_stage", None),
    (
        "base.filter_relative",
        Some(Filter {
            mode: "relative",
            exclude: Some(COL),
            keep_only: None,
        }),
    ),
    (
        "base.filter_fixed",
        Some(Filter {
            mode: "fixed",
            exclude: None,
            keep_only: Some(COL),
        }),
    ),
    (
        "base.multi_stage_dim_filtered",
        Some(Filter {
            mode: "relative",
            exclude: None,
            keep_only: Some(COL),
        }),
    ),
];

#[test]
fn test_filters() {
    let mut model = Model::new("multi_stage");
    check_table("filters", FILTERS, |member, expected, cells| {
        let symbol = model.member(member);
        let filter = multi_stage(&symbol).and_then(|p| p.filter);
        cells.eq(
            "mode",
            filter.as_ref().map(|f| match f.mode {
                MultiStageFilterMode::Relative => "relative",
                MultiStageFilterMode::Fixed => "fixed",
            }),
            expected.as_ref().map(|f| f.mode),
        );
        cells.eq(
            "exclude",
            filter.as_ref().and_then(|f| opt_syms(&f.exclude)),
            expected.as_ref().and_then(|f| opt_strings(f.exclude)),
        );
        cells.eq(
            "keep_only",
            filter.as_ref().and_then(|f| opt_syms(&f.keep_only)),
            expected.as_ref().and_then(|f| opt_strings(f.keep_only)),
        );
    });
}

/// The query dimensions every partition below is taken from.
const QUERY_DIMENSIONS: &[&str] = &[
    "base.col",
    "base.other_col",
    "base.proxy_col",
    "view.col",
    "base.col_time.month",
    "base.proxy_time.month",
];

/// The query dimensions a member's partition keeps: `exclude` and
/// `keep_only` match a dimension through its references and a time
/// dimension through its base; `include` adds nothing here.
const PARTITIONS: &[(&str, &[&str])] = &[
    (
        "base.multi_stage",
        &[
            r#"Dimension("base.col")"#,
            r#"Dimension("base.other_col")"#,
            r#"Dimension("base.proxy_col")"#,
            r#"Ref("view.col")"#,
            r#"TimeDimension("base.col_time_month")"#,
            r#"TimeDimension("base.proxy_time_month")"#,
        ],
    ),
    (
        "base.reduce_by",
        &[
            r#"Dimension("base.other_col")"#,
            r#"TimeDimension("base.col_time_month")"#,
            r#"TimeDimension("base.proxy_time_month")"#,
        ],
    ),
    (
        "base.reduce_by_time",
        &[
            r#"Dimension("base.col")"#,
            r#"Dimension("base.other_col")"#,
            r#"Dimension("base.proxy_col")"#,
            r#"Ref("view.col")"#,
        ],
    ),
    (
        "base.group_by",
        &[
            r#"Dimension("base.col")"#,
            r#"Dimension("base.proxy_col")"#,
            r#"Ref("view.col")"#,
        ],
    ),
    (
        "base.grain_keep_only",
        &[
            r#"Dimension("base.col")"#,
            r#"Dimension("base.proxy_col")"#,
            r#"Ref("view.col")"#,
            r#"TimeDimension("base.col_time_month")"#,
            r#"TimeDimension("base.proxy_time_month")"#,
        ],
    ),
    (
        "base.grain_include",
        &[
            r#"Dimension("base.col")"#,
            r#"Dimension("base.other_col")"#,
            r#"Dimension("base.proxy_col")"#,
            r#"Ref("view.col")"#,
            r#"TimeDimension("base.col_time_month")"#,
            r#"TimeDimension("base.proxy_time_month")"#,
        ],
    ),
];

#[test]
fn test_partitions() {
    let mut model = Model::new("multi_stage");
    let dimensions = QUERY_DIMENSIONS
        .iter()
        .map(|d| model.member(d))
        .collect::<Vec<_>>();
    check_table("partitions", PARTITIONS, |member, expected, cells| {
        let symbol = model.member(member);
        let grain = multi_stage(&symbol).unwrap().grain;
        cells.eq(
            "partition",
            syms(&grain.partition(&dimensions)),
            strings(expected),
        );
    });
}

/// A measure's time shift: one interval or named slot for every time
/// dimension, or a shift per dimension.
enum Shift {
    NoShift,
    Common(&'static str),
    Named(&'static str),
    /// `(dimension, interval, name)`, in declaration order.
    PerDimension(&'static [(&'static str, Option<&'static str>, Option<&'static str>)]),
}

fn shift_of(shifts: Option<&MeasureTimeShifts>) -> String {
    match shifts {
        None => "no shift".to_string(),
        Some(MeasureTimeShifts::Common(interval)) => format!("common {interval:?}"),
        Some(MeasureTimeShifts::Named(name)) => format!("named {name}"),
        Some(MeasureTimeShifts::Dimensions(shifts)) => {
            let entries = shifts
                .iter()
                .map(|s| format!("{} {:?} {:?}", sym(&s.dimension), s.interval, s.name))
                .collect::<Vec<_>>();
            format!("per dimension [{}]", entries.join(", "))
        }
    }
}

fn expected_shift(shift: &Shift) -> String {
    match shift {
        Shift::NoShift => "no shift".to_string(),
        Shift::Common(text) => format!("common {:?}", interval(text)),
        Shift::Named(name) => format!("named {name}"),
        Shift::PerDimension(entries) => {
            let entries = entries
                .iter()
                .map(|(dimension, text, name)| {
                    format!(
                        "{} {:?} {:?}",
                        dimension,
                        text.map(interval),
                        name.map(str::to_string)
                    )
                })
                .collect::<Vec<_>>();
            format!("per dimension [{}]", entries.join(", "))
        }
    }
}

const TIME_SHIFTS: &[(&str, Shift)] = &[
    ("base.multi_stage", Shift::NoShift),
    ("base.shift_prior", Shift::Common("1 year")),
    ("base.shift_next", Shift::Common("-1 year")),
    ("base.shift_no_type", Shift::Common("1 year")),
    ("base.shift_repeated", Shift::Common("1 year")),
    ("base.shift_named", Shift::Named("prior_year")),
    (
        "base.shift_per_dimension",
        Shift::PerDimension(&[
            (r#"Dimension("base.col_time")"#, Some("1 month"), None),
            (r#"Dimension("base.other_time")"#, Some("-1 week"), None),
        ]),
    ),
    (
        "base.shift_per_dimension_reversed",
        Shift::PerDimension(&[
            (r#"Dimension("base.other_time")"#, Some("-1 week"), None),
            (r#"Dimension("base.col_time")"#, Some("1 month"), None),
        ]),
    ),
    (
        "base.shift_named_per_dimension",
        Shift::PerDimension(&[(r#"Dimension("base.col_time")"#, None, Some("prior_year"))]),
    ),
    // A shift on a proxy is bound to the dimension that reads the column.
    (
        "base.shift_through_proxy",
        Shift::PerDimension(&[(r#"Dimension("base.col_time")"#, Some("1 month"), None)]),
    ),
    // Without `multi_stage` the declared shift is not kept.
    ("base.shift_not_multi_stage", Shift::NoShift),
];

#[test]
fn test_time_shifts() {
    let mut model = Model::new("multi_stage");
    check_table("time shifts", TIME_SHIFTS, |member, expected, cells| {
        let measure = model.member(member).as_measure().unwrap();
        cells.eq(
            "time_shift",
            shift_of(measure.time_shift()),
            expected_shift(expected),
        );
    });
}

/// The time shifts a calendar dimension declares, and the key time-shift
/// planning joins the calendar on.
struct CalendarDimension {
    time_shift_pk: Option<&'static str>,
    /// `(interval, name, has its own SQL)`, in declaration order.
    time_shift: &'static [(Option<&'static str>, Option<&'static str>, bool)],
}

const CALENDAR_DIMENSIONS: &[(&str, CalendarDimension)] = &[
    (
        "base.col_time",
        CalendarDimension {
            time_shift_pk: None,
            time_shift: &[],
        },
    ),
    (
        "calendar.date_val",
        CalendarDimension {
            time_shift_pk: Some("calendar.date_val"),
            time_shift: &[
                (Some("1 year"), None, true),
                (None, Some("prior_year"), true),
            ],
        },
    ),
    (
        "calendar.retail_date",
        CalendarDimension {
            time_shift_pk: Some("calendar.date_val"),
            time_shift: &[
                (Some("1 year"), None, true),
                (Some("-1 year"), None, true),
                (None, Some("prior_year"), true),
                (Some("1 month"), None, false),
            ],
        },
    ),
    (
        "calendar.retail_year",
        CalendarDimension {
            time_shift_pk: Some("calendar.date_val"),
            time_shift: &[],
        },
    ),
    (
        "calendar_no_pk.retail_date",
        CalendarDimension {
            time_shift_pk: None,
            time_shift: &[
                (Some("1 year"), None, true),
                (None, Some("prior_year"), true),
            ],
        },
    ),
];

#[test]
fn test_calendar_dimensions() {
    let mut model = Model::new("multi_stage");
    check_table(
        "calendar dimensions",
        CALENDAR_DIMENSIONS,
        |member, expected, cells| {
            let dimension = model.member(member).as_dimension().unwrap();
            cells.eq(
                "time_shift_pk",
                dimension.time_shift_pk().map(|id| id.full_name().clone()),
                owned(expected.time_shift_pk),
            );
            cells.eq(
                "time_shift",
                dimension
                    .time_shift()
                    .iter()
                    .map(|s| (s.interval.clone(), s.name.clone(), s.sql.is_some()))
                    .collect::<Vec<_>>(),
                expected
                    .time_shift
                    .iter()
                    .map(|(text, name, has_sql)| {
                        (text.map(interval), name.map(str::to_string), *has_sql)
                    })
                    .collect(),
            );
        },
    );
}

/// Which calendar shift a measure's shift finds on a dimension, and the key
/// it comes with.
enum Lookup {
    Interval(&'static str),
    Named(&'static str),
}

struct CalendarLookup {
    dimension: &'static str,
    lookup: Lookup,
    /// `(key, interval, name)` of the shift found.
    found: Option<(&'static str, Option<&'static str>, Option<&'static str>)>,
}

const CALENDAR_LOOKUPS: &[(&str, CalendarLookup)] = &[
    (
        "interval declared",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Interval("1 year"),
            found: Some(("calendar.date_val", Some("1 year"), None)),
        },
    ),
    (
        "interval declared as next",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Interval("-1 year"),
            found: Some(("calendar.date_val", Some("-1 year"), None)),
        },
    ),
    (
        "interval declared without SQL",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Interval("1 month"),
            found: Some(("calendar.date_val", Some("1 month"), None)),
        },
    ),
    (
        "interval not declared",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Interval("2 year"),
            found: None,
        },
    ),
    (
        "name declared",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Named("prior_year"),
            found: Some(("calendar.date_val", None, Some("prior_year"))),
        },
    ),
    (
        "name not declared",
        CalendarLookup {
            dimension: "calendar.retail_date",
            lookup: Lookup::Named("prior_month"),
            found: None,
        },
    ),
    (
        "interval on the key itself",
        CalendarLookup {
            dimension: "calendar.date_val",
            lookup: Lookup::Interval("1 year"),
            found: Some(("calendar.date_val", Some("1 year"), None)),
        },
    ),
    (
        "name on the key itself",
        CalendarLookup {
            dimension: "calendar.date_val",
            lookup: Lookup::Named("prior_year"),
            found: Some(("calendar.date_val", None, Some("prior_year"))),
        },
    ),
    (
        "interval on a calendar with no key",
        CalendarLookup {
            dimension: "calendar_no_pk.retail_date",
            lookup: Lookup::Interval("1 year"),
            found: None,
        },
    ),
    (
        "name on a calendar with no key",
        CalendarLookup {
            dimension: "calendar_no_pk.retail_date",
            lookup: Lookup::Named("prior_year"),
            found: None,
        },
    ),
];

#[test]
fn test_calendar_lookups() {
    let mut model = Model::new("multi_stage");
    check_table(
        "calendar lookups",
        CALENDAR_LOOKUPS,
        |_, expected, cells| {
            let dimension = model.member(expected.dimension).as_dimension().unwrap();
            let found = match &expected.lookup {
                Lookup::Interval(text) => {
                    dimension.calendar_time_shift_for_interval(&interval(text))
                }
                Lookup::Named(name) => {
                    dimension.calendar_time_shift_for_named_interval(&name.to_string())
                }
            };
            cells.eq(
                "found",
                found.map(|(key, shift)| (key.full_name().clone(), shift.interval, shift.name)),
                expected.found.map(|(key, text, name)| {
                    (
                        key.to_string(),
                        text.map(interval),
                        name.map(str::to_string),
                    )
                }),
            );
        },
    );
}
