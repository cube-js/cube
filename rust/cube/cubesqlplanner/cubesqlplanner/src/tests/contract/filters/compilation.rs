//! How request-shaped filters compile: the bucket each lands in, how dates are
//! treated, and what a multi-stage `include` and a mask filter compile to, as
//! the query compiler, `State` and multi-stage symbols read them.

use super::{item, tree, Filters};
use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::filter::base_filter::FilterType;
use crate::planner::filter::compiler::FilterCompiler;
use crate::planner::filter::{FilterItem, IncludeFilters};
use crate::planner::time_dimension::QueryDateTimeHelper;
use crate::planner::{CubeId, IncludeFilter};
use crate::tests::contract::table::check_table;

/// The trees in each bucket of `extract_result`, in order.
#[derive(Debug, PartialEq)]
struct Buckets {
    dimension: Vec<String>,
    time: Vec<String>,
    measure: Vec<String>,
}

/// Expected buckets, as `Buckets` spelled in `&'static` tables.
struct Expected {
    dimension: &'static [&'static str],
    time: &'static [&'static str],
    measure: &'static [&'static str],
}

const NOTHING: Expected = Expected {
    dimension: &[],
    time: &[],
    measure: &[],
};

impl Expected {
    fn buckets(&self) -> Buckets {
        let owned = |trees: &[&str]| trees.iter().map(|t| t.to_string()).collect();
        Buckets {
            dimension: owned(self.dimension),
            time: owned(self.time),
            measure: owned(self.measure),
        }
    }
}

fn trees(items: &[FilterItem]) -> Vec<String> {
    items.iter().map(tree).collect()
}

/// Every leaf's `filter_type`, through groups.
fn leaf_types(items: &[FilterItem]) -> Vec<FilterType> {
    fn walk(item: &FilterItem, out: &mut Vec<FilterType>) {
        match item {
            FilterItem::Item(filter) => out.push(filter.typed_filter().filter_type().clone()),
            FilterItem::Group(group) => group.items.iter().for_each(|i| walk(i, out)),
            FilterItem::Segment(_) => {}
        }
    }
    let mut out = vec![];
    items.iter().for_each(|i| walk(i, &mut out));
    out
}

enum Path {
    Request,
    /// A multi-stage `include`, of a member of the cube.
    Include(CubeId),
}

type Compiled = (Vec<FilterItem>, Vec<FilterItem>, Vec<FilterItem>);

impl Buckets {
    fn of((dimension, time, measure): &Compiled) -> Self {
        Self {
            dimension: trees(dimension),
            time: trees(time),
            measure: trees(measure),
        }
    }
}

/// Compiles `items` the way the query compiler (`Request`) or a multi-stage
/// symbol (`Include`) does.
fn compile(model: &Filters, path: Path, items: &[&str]) -> Result<Buckets, String> {
    compile_items(model, path, items).map(|compiled| Buckets::of(&compiled))
}

fn compile_items(model: &Filters, path: Path, items: &[&str]) -> Result<Compiled, String> {
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let compiled = match path {
        Path::Request => {
            let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
            items
                .iter()
                .try_for_each(|json| filter_compiler.add_item(&item(json)))
                .map(|_| filter_compiler.extract_result())
        }
        Path::Include(owner) => items
            .iter()
            .map(|json| IncludeFilter::from_definition(&owner, &item(json), &mut compiler))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|include| IncludeFilters::compile(&include, &query_tools))
            .map(|include| (include.dimension, include.time_dimension, include.measure)),
    };
    compiled.map_err(|e| e.message)
}

/// The bucket a request filter lands in. A filter on a measure is a measure
/// filter unless its operator is `measureFilter`; a group takes the kind of
/// its members.
const BUCKETS: &[(&str, Expected)] = &[
    (
        r#"{"member": "base.col", "operator": "equals", "values": ["a"]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Equal ["a"]"#],
            ..NOTHING
        },
    ),
    // The `dimension` key names the member as well.
    (
        r#"{"dimension": "base.col", "operator": "equals", "values": ["a"]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Equal ["a"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col_time") InDateRange ["2024-01-01", "2024-01-31"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time.day", "operator": "beforeDate", "values": ["2024-01-01"]}"#,
        Expected {
            dimension: &[r#"TimeDimension("base.col_time_day")[day] BeforeDate ["2024-01-01"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.segment", "operator": "equals", "values": [true]}"#,
        Expected {
            dimension: &[r#"MemberExpression("base.segment") Equal [true]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.count", "operator": "gt", "values": ["1"]}"#,
        Expected {
            measure: &[r#"Measure("base.count") Gt ["1"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.count", "operator": "measureFilter"}"#,
        Expected {
            dimension: &[r#"Measure("base.count") MeasureFilter []"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "view.col", "operator": "equals", "values": ["a"]}"#,
        Expected {
            dimension: &[r#"Ref("view.col") Equal ["a"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "view.count", "operator": "gt", "values": ["1"]}"#,
        Expected {
            measure: &[r#"Ref("view.count") Gt ["1"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"or": [
            {"member": "base.col", "operator": "equals", "values": ["a"]},
            {"member": "base.col_time", "operator": "set"}
        ]}"#,
        Expected {
            dimension: &[
                r#"OR(Dimension("base.col") Equal ["a"]; Dimension("base.col_time") Set [])"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"and": [
            {"member": "base.count", "operator": "gt", "values": ["1"]},
            {"member": "view.count", "operator": "lt", "values": ["9"]}
        ]}"#,
        Expected {
            measure: &[r#"AND(Measure("base.count") Gt ["1"]; Ref("view.count") Lt ["9"])"#],
            ..NOTHING
        },
    ),
    (
        r#"{"and": [
            {"or": [
                {"member": "base.col", "operator": "equals", "values": ["a"]},
                {"member": "base.col", "operator": "equals", "values": ["b"]}
            ]},
            {"member": "base.col_time", "operator": "set"}
        ]}"#,
        Expected {
            dimension: &[
                r#"AND(OR(Dimension("base.col") Equal ["a"]; Dimension("base.col") Equal ["b"]); Dimension("base.col_time") Set [])"#,
            ],
            ..NOTHING
        },
    ),
    // A `measureFilter` leaf counts as a dimension filter in a group too.
    (
        r#"{"or": [
            {"member": "base.count", "operator": "measureFilter"},
            {"member": "base.col", "operator": "equals", "values": ["a"]}
        ]}"#,
        Expected {
            dimension: &[
                r#"OR(Measure("base.count") MeasureFilter []; Dimension("base.col") Equal ["a"])"#,
            ],
            ..NOTHING
        },
    ),
    (r#"{"or": []}"#, NOTHING),
];

#[test]
fn test_buckets() {
    let model = Filters::new("compilation");
    check_table("buckets", BUCKETS, |input, expected, cells| {
        let compiled = compile_items(&model, Path::Request, &[input]);
        cells.eq(
            "buckets",
            compiled.as_ref().map(Buckets::of).map_err(|e| e.clone()),
            Ok(expected.buckets()),
        );
        let Ok((dimension, _, measure)) = compiled else {
            return;
        };
        // A leaf's `filter_type` follows the bucket it lands in.
        cells.eq(
            "dimension bucket filter_type",
            leaf_types(&dimension)
                .iter()
                .all(|t| *t == FilterType::Dimension),
            true,
        );
        cells.eq(
            "measure bucket filter_type",
            leaf_types(&measure)
                .iter()
                .all(|t| *t == FilterType::Measure),
            true,
        );
    });
}

/// Request filters the compiler rejects, with the message the user sees.
const REJECTED: &[(&str, &str)] = &[
    (
        r#"{"or": [
            {"member": "base.col", "operator": "equals", "values": ["a"]},
            {"member": "base.count", "operator": "gt", "values": ["1"]}
        ]}"#,
        "You cannot use dimension and measure in same condition",
    ),
    (
        r#"{"and": [
            {"member": "base.count", "operator": "gt", "values": ["1"]},
            {"or": [{"member": "base.col", "operator": "equals", "values": ["a"]}]}
        ]}"#,
        "You cannot use dimension and measure in same condition",
    ),
    (
        r#"{"member": "base.col", "values": ["a"]}"#,
        "Member and operator attributes is required for filter",
    ),
    (
        r#"{"operator": "equals", "values": ["a"]}"#,
        "Member and operator attributes is required for filter",
    ),
    (
        r#"{"member": "base.col", "operator": "matches", "values": ["a"]}"#,
        "Unknown filter operator matches",
    ),
];

#[test]
fn test_rejected() {
    let model = Filters::new("compilation");
    check_table("rejected", REJECTED, |input, expected, cells| {
        let error = compile(&model, Path::Request, &[input]).err();
        cells.eq("error", error.as_deref(), Some(*expected));
    });
}

/// What `add_time_dimension_item` makes of `base.col_time` in the request: its
/// date range becomes an `InDateRange` filter in the time bucket.
struct TimeDimensionItem {
    granularity: Option<&'static str>,
    date_range: Option<(&'static str, &'static str)>,
    time: &'static [&'static str],
}

const TIME_DIMENSION_ITEMS: &[(&str, TimeDimensionItem)] = &[
    (
        "date range",
        TimeDimensionItem {
            granularity: None,
            date_range: Some(("2024-01-01", "2024-01-31")),
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
        },
    ),
    (
        "date range at a granularity",
        TimeDimensionItem {
            granularity: Some("day"),
            date_range: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
            time: &[
                r#"TimeDimension("base.col_time_day")[day]{2024-01-01T00:00:00.000..2024-01-31T23:59:59.999} InDateRange ["2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999"]"#,
            ],
        },
    ),
    (
        "granularity, no date range",
        TimeDimensionItem {
            granularity: Some("day"),
            date_range: None,
            time: &[],
        },
    ),
];

#[test]
fn test_time_dimension_items() {
    let model = Filters::new("compilation");
    check_table(
        "time dimension items",
        TIME_DIMENSION_ITEMS,
        |_, expected, cells| {
            let symbol =
                model.time_dimension("base.col_time", expected.granularity, expected.date_range);
            let query_tools = model.query_tools();
            let mut compiler = model.compiler();
            let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
            if let Err(e) = filter_compiler.add_time_dimension_item(&symbol) {
                return cells.eq("compiles", Err(e.message), Ok(()));
            }
            let (dimension, time, measure) = filter_compiler.extract_result();
            cells.eq(
                "time",
                trees(&time),
                expected.time.iter().map(|t| t.to_string()).collect(),
            );
            cells.eq("other buckets", (dimension.len(), measure.len()), (0, 0));
        },
    );
}

#[test]
fn test_time_dimension_item_of_a_plain_dimension_is_ignored() {
    let model = Filters::new("compilation");
    let symbol = model.member("base.col_time");
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
    filter_compiler.add_time_dimension_item(&symbol).unwrap();
    assert_eq!(filter_compiler.iter_all_items().count(), 0);
}

/// What happens to the date values of a date filter on each path. Relative
/// dates depend on the current date, so a resolved row checks which bound of
/// the day-aligned range each absolute date is.
#[derive(Clone, Debug, PartialEq)]
enum Dates {
    /// The values reach the filter as given.
    Kept,
    /// The values became these bounds of the resolved range.
    Resolved(Vec<Bound>),
    /// The filter is rejected with this message.
    Rejected(String),
    /// Anything else: the compiled filters as trees.
    Other(Vec<String>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Bound {
    /// The first instant of a day: `T00:00:00.000`.
    Start,
    /// The last instant of a day: `T23:59:59.999`.
    End,
}

fn resolved(bounds: &[Bound]) -> Dates {
    Dates::Resolved(bounds.to_vec())
}

struct DatePaths {
    request: Dates,
    include: Dates,
}

fn rejected(message: &str) -> Dates {
    Dates::Rejected(message.to_string())
}

fn date_outcome(model: &Filters, path: Path, input: &str) -> Dates {
    let given = item(input).values.unwrap_or_default();
    let compiled = match compile_items(model, path, &[input]) {
        Ok(compiled) => compiled,
        Err(message) => return Dates::Rejected(message),
    };
    let all = compiled.0.iter().chain(&compiled.1).chain(&compiled.2);
    let other = || Dates::Other(all.clone().map(tree).collect());
    let [FilterItem::Item(filter)] = all.clone().collect::<Vec<_>>().as_slice() else {
        return other();
    };
    let got = filter.values();
    if *got == given {
        return Dates::Kept;
    }
    let bounds = got.iter().map(bound).collect::<Option<Vec<_>>>();
    bounds.map_or_else(other, Dates::Resolved)
}

fn bound(value: &FilterValue) -> Option<Bound> {
    let FilterValue::Str(s) = value else {
        return None;
    };
    QueryDateTimeHelper::parse_native_date_time(s).ok()?;
    if s.ends_with("T00:00:00.000") {
        Some(Bound::Start)
    } else if s.ends_with("T23:59:59.999") {
        Some(Bound::End)
    } else {
        None
    }
}

fn date_paths() -> Vec<(&'static str, DatePaths)> {
    const RANGE_EXPECTED: &str = "2 arguments expected for date range";
    const NOT_A_DATE: &str = "Can't parse date '{}'. Use an absolute date or one of: this / last / next <unit>, last / next <n> <units>, today, yesterday, tomorrow";
    let not_a_date = |value: &str| rejected(&NOT_A_DATE.replace("{}", value));
    vec![
        (
            r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Kept,
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeDate", "values": ["2024-01-01T10:00:00.000"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Kept,
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["last 7 days"]}"#,
            DatePaths {
                request: rejected(RANGE_EXPECTED),
                include: resolved(&[Bound::Start, Bound::End]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "notInDateRange", "values": ["this month"]}"#,
            DatePaths {
                request: rejected(RANGE_EXPECTED),
                include: resolved(&[Bound::Start, Bound::End]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeDate", "values": ["this month"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: resolved(&[Bound::Start]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "afterOrOnDate", "values": ["today"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: resolved(&[Bound::Start]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeOrOnDate", "values": ["yesterday"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: resolved(&[Bound::End]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "afterDate", "values": ["last month"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: resolved(&[Bound::End]),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["last month", "today"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: not_a_date("last month"),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["not a date", "2024-01-31"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: not_a_date("not a date"),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeDate", "values": ["01/02/2024"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: not_a_date("01/02/2024"),
            },
        ),
        // Only date operators look at the values as dates.
        (
            r#"{"member": "base.col_time", "operator": "equals", "values": ["last month"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Kept,
            },
        ),
    ]
}

#[test]
fn test_dates() {
    let model = Filters::new("compilation");
    let rows = date_paths();
    check_table("dates", &rows, |input, expected, cells| {
        cells.eq(
            "request",
            date_outcome(&model, Path::Request, input),
            expected.request.clone(),
        );
        cells.eq(
            "include",
            date_outcome(&model, Path::Include(CubeId::cube("base")), input),
            expected.include.clone(),
        );
    });
}

/// `iter_all_items` yields the dimension bucket, then the time bucket, then
/// the measure bucket, whatever order the items were added in.
#[test]
fn test_iter_all_items() {
    let model = Filters::new("compilation");
    let time_dimension =
        model.time_dimension("base.col_time", None, Some(("2024-01-01", "2024-01-31")));
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
    for json in [
        r#"{"member": "base.count", "operator": "gt", "values": ["1"]}"#,
        r#"{"member": "base.col", "operator": "equals", "values": ["a"]}"#,
    ] {
        filter_compiler.add_item(&item(json)).unwrap();
    }
    filter_compiler
        .add_time_dimension_item(&time_dimension)
        .unwrap();
    filter_compiler
        .add_item(&item(r#"{"member": "base.col_time", "operator": "set"}"#))
        .unwrap();
    let all = filter_compiler
        .iter_all_items()
        .map(tree)
        .collect::<Vec<_>>();
    assert_eq!(
        all,
        vec![
            r#"Dimension("base.col") Equal ["a"]"#,
            r#"Dimension("base.col_time") Set []"#,
            r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31} InDateRange ["2024-01-01", "2024-01-31"]"#,
            r#"Measure("base.count") Gt ["1"]"#,
        ]
    );
}

/// The tree a mask filter compiles to, as `State` compiles it for each masked
/// member: the dimension bucket of the filter, or nothing.
const MASK_FILTERS: &[(&str, (Option<&str>, Option<&str>))] = &[
    (
        "base.col",
        (
            Some(r#"{"member": "base.col", "operator": "notEquals", "values": ["secret"]}"#),
            Some(r#"Dimension("base.col") NotEqual ["secret"]"#),
        ),
    ),
    (
        "base.col_time",
        (
            Some(
                r#"{"or": [
                    {"member": "base.col", "operator": "equals", "values": ["a"]},
                    {"member": "base.col_time", "operator": "set"}
                ]}"#,
            ),
            Some(r#"OR(Dimension("base.col") Equal ["a"]; Dimension("base.col_time") Set [])"#),
        ),
    ),
    (
        "base.count",
        (
            Some(r#"{"member": "base.count", "operator": "gt", "values": ["1"]}"#),
            None,
        ),
    ),
    ("view.col", (None, None)),
];

#[test]
fn test_mask_filters() {
    let masks = MASK_FILTERS
        .iter()
        .map(|(member, (filter, _))| (*member, *filter))
        .collect::<Vec<_>>();
    let model = Filters::with_masks("compilation", &masks);
    check_table("mask filters", MASK_FILTERS, |member, expected, cells| {
        cells.eq(
            "tree",
            model.mask_filter(member).as_ref().map(tree),
            expected.1.map(str::to_string),
        );
    });
}

/// What a multi-stage `include` compiles to for a member of `base`. A date
/// range on a time dimension moves to the time bucket, on the time dimension
/// without granularity, carrying the range with an inclusive end.
const INCLUDE: &[(&str, Expected)] = &[
    (
        r#"{"member": "base.col", "operator": "equals", "values": ["a"]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Equal ["a"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01T10:00:00", "2024-01-31T12:30:00.500"]}"#,
        Expected {
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01T10:00:00..2024-01-31T12:30:00.500} InDateRange ["2024-01-01T10:00:00", "2024-01-31T12:30:00.500"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.proxy_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            time: &[
                r#"TimeDimension("base.proxy_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "view.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            time: &[
                r#"TimeDimension("view.col_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time.day", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time", "operator": "notInDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        Expected {
            dimension: &[
                r#"Dimension("base.col_time") NotInDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.col_time", "operator": "beforeDate", "values": ["2024-01-01"]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col_time") BeforeDate ["2024-01-01"]"#],
            ..NOTHING
        },
    ),
    // A top-level `and` splits into its entries.
    (
        r#"{"and": [
            {"member": "base.col", "operator": "equals", "values": ["a"]},
            {"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]},
            {"member": "base.count", "operator": "gt", "values": ["1"]}
        ]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Equal ["a"]"#],
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            measure: &[r#"Measure("base.count") Gt ["1"]"#],
        },
    ),
    // Any other group stays whole, its date ranges on the member as given.
    (
        r#"{"or": [
            {"member": "base.col", "operator": "equals", "values": ["a"]},
            {"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}
        ]}"#,
        Expected {
            dimension: &[
                r#"OR(Dimension("base.col") Equal ["a"]; Dimension("base.col_time") InDateRange ["2024-01-01", "2024-01-31"])"#,
            ],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.count", "operator": "gt", "values": ["1"]}"#,
        Expected {
            measure: &[r#"Measure("base.count") Gt ["1"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.count", "operator": "measureFilter"}"#,
        Expected {
            dimension: &[r#"Measure("base.count") MeasureFilter []"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "view.count", "operator": "gt", "values": ["1"]}"#,
        Expected {
            measure: &[r#"Ref("view.count") Gt ["1"]"#],
            ..NOTHING
        },
    ),
    (
        r#"{"member": "base.segment", "operator": "equals", "values": ["true"]}"#,
        Expected {
            dimension: &[r#"MemberExpression("base.segment") Equal ["true"]"#],
            ..NOTHING
        },
    ),
    // `dimension` names the member as well.
    (
        r#"{"dimension": "base.col", "operator": "set"}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Set []"#],
            ..NOTHING
        },
    ),
    (
        r#"{"and": [
            {"and": [{"member": "base.col", "operator": "set"}]},
            {"or": [
                {"member": "base.count", "operator": "gt", "values": ["1"]},
                {"and": [{"member": "base.count", "operator": "lt", "values": ["0"]}]}
            ]}
        ]}"#,
        Expected {
            dimension: &[r#"Dimension("base.col") Set []"#],
            measure: &[
                r#"OR(Measure("base.count") Gt ["1"]; AND(Measure("base.count") Lt ["0"]))"#,
            ],
            ..NOTHING
        },
    ),
    (r#"{"or": []}"#, NOTHING),
    (
        r#"{"or": [{"and": []}, {"member": "base.count", "operator": "set"}]}"#,
        Expected {
            measure: &[r#"OR(AND(); Measure("base.count") Set [])"#],
            ..NOTHING
        },
    ),
];

#[test]
fn test_include() {
    let model = Filters::new("compilation");
    check_table("include", INCLUDE, |input, expected, cells| {
        let buckets = compile(&model, Path::Include(CubeId::cube("base")), &[input]);
        cells.eq("buckets", buckets, Ok(expected.buckets()));
    });
}

/// How an `include` names its members relative to the owner. Inside a joined
/// cube instance, a member named after the data-model cube resolves to that
/// instance.
const INCLUDE_OWNERS: &[(&str, (&str, Result<&str, &str>))] = &[
    (
        "base",
        (
            "alias_target.col",
            Ok(r#"Dimension("alias_target.col") Equal ["a"]"#),
        ),
    ),
    (
        "base.via_alias",
        (
            "alias_target.col",
            Ok(r#"Dimension("base.via_alias.col") Equal ["a"]"#),
        ),
    ),
    (
        "base.via_alias",
        (
            "base.col",
            Err("Cube `base` is not joined to `alias_target`, so it can't be referenced from `base.via_alias`"),
        ),
    ),
];

#[test]
fn test_include_owners() {
    let model = Filters::new("compilation");
    check_table(
        "include owners",
        INCLUDE_OWNERS,
        |owner_path, (member, expected), cells| {
            let owner = owner_cube(&model, owner_path);
            let input =
                format!(r#"{{"member": "{member}", "operator": "equals", "values": ["a"]}}"#);
            let buckets = compile(&model, Path::Include(owner), &[&input]);
            cells.eq(
                &format!("{member} dimension bucket"),
                buckets.map(|b| b.dimension),
                expected
                    .map(|tree| vec![tree.to_string()])
                    .map_err(str::to_string),
            );
        },
    );
}

/// The cube instance named by a dotted join path, taken from its `col`.
fn owner_cube(model: &Filters, path: &str) -> CubeId {
    model.member(&format!("{path}.col")).cube_id()
}
