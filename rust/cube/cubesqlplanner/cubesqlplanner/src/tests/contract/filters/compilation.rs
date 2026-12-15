//! How request-shaped filters become compiled filter trees: which bucket each
//! lands in, how dates are treated, and what a multi-stage `include` and a mask
//! filter compile to. The query compiler, `State` and multi-stage symbols read
//! these buckets.

use super::{item, tree, values, Model};
use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::filter::base_filter::FilterType;
use crate::planner::filter::compiler::FilterCompiler;
use crate::planner::filter::FilterItem;
use crate::planner::time_dimension::QueryDateTimeHelper;
use crate::planner::{CubeId, GranularityHelper, MemberSymbol, TimeDimensionSymbol};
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
    Include,
}

/// Compiles `items` the way the query compiler (`Request`) or a multi-stage
/// `include` (`Include`) does.
fn compile(model: &Model, path: Path, items: &[&str]) -> Result<Buckets, String> {
    let (dimension, time, measure) = compile_items(model, path, items)?;
    Ok(Buckets {
        dimension: trees(&dimension),
        time: trees(&time),
        measure: trees(&measure),
    })
}

type Compiled = (Vec<FilterItem>, Vec<FilterItem>, Vec<FilterItem>);

fn compile_items(model: &Model, path: Path, items: &[&str]) -> Result<Compiled, String> {
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
    for json in items {
        let native = item(json);
        let result = match &path {
            Path::Request => filter_compiler.add_item(&native),
            Path::Include => filter_compiler.add_include_item(&native),
        };
        result.map_err(|e| e.message)?;
    }
    Ok(filter_compiler.extract_result())
}

fn compile_include(model: &Model, owner: CubeId, items: &[&str]) -> Result<Buckets, String> {
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools).for_owner(owner);
    for json in items {
        filter_compiler
            .add_include_item(&item(json))
            .map_err(|e| e.message)?;
    }
    let (dimension, time, measure) = filter_compiler.extract_result();
    Ok(Buckets {
        dimension: trees(&dimension),
        time: trees(&time),
        measure: trees(&measure),
    })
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
    let model = Model::new("compilation");
    check_table("buckets", BUCKETS, |input, expected, cells| {
        let (dimension, time, measure) = compile_items(&model, Path::Request, &[input])
            .unwrap_or_else(|e| panic!("{input} does not compile: {e}"));
        cells.eq(
            "buckets",
            Buckets {
                dimension: trees(&dimension),
                time: trees(&time),
                measure: trees(&measure),
            },
            expected.buckets(),
        );
        // A leaf's `filter_type` follows the bucket it lands in.
        assert!(
            leaf_types(&dimension)
                .iter()
                .all(|t| *t == FilterType::Dimension),
            "{input}: a leaf in the dimension bucket is not a dimension filter"
        );
        assert!(
            leaf_types(&measure)
                .iter()
                .all(|t| *t == FilterType::Measure),
            "{input}: a leaf in the measure bucket is not a measure filter"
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
    let model = Model::new("compilation");
    check_table("rejected", REJECTED, |input, expected, cells| {
        let error = compile(&model, Path::Request, &[input]).err();
        cells.eq("error", error.as_deref(), Some(*expected));
    });
}

/// What `add_time_dimension_item` makes of a time dimension in the request:
/// its date range becomes an `InDateRange` filter in the time bucket.
struct TimeDimensionItem {
    granularity: Option<&'static str>,
    date_range: Option<(&'static str, &'static str)>,
    time: &'static [&'static str],
}

const TIME_DIMENSION_ITEMS: &[(&str, TimeDimensionItem)] = &[
    (
        "base.col_time",
        TimeDimensionItem {
            granularity: None,
            date_range: Some(("2024-01-01", "2024-01-31")),
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
        },
    ),
    (
        "base.col_time",
        TimeDimensionItem {
            granularity: Some("day"),
            date_range: Some(("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999")),
            time: &[
                r#"TimeDimension("base.col_time_day")[day]{2024-01-01T00:00:00.000..2024-01-31T23:59:59.999} InDateRange ["2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999"]"#,
            ],
        },
    ),
    (
        "base.col_time",
        TimeDimensionItem {
            granularity: Some("day"),
            date_range: None,
            time: &[],
        },
    ),
];

fn time_dimension(
    model: &Model,
    path: &str,
    granularity: Option<&str>,
    date_range: Option<(&str, &str)>,
) -> std::rc::Rc<MemberSymbol> {
    let base = model.member(path);
    let granularity = granularity.map(str::to_string);
    let granularity_obj = GranularityHelper::make_granularity_obj(
        model.query_tools().cube_evaluator().clone(),
        &mut model.compiler(),
        &base,
        granularity.clone(),
    )
    .unwrap();
    MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(
        base,
        granularity,
        granularity_obj,
        date_range.map(|(from, to)| (from.to_string(), to.to_string())),
    ))
}

#[test]
fn test_time_dimension_items() {
    let model = Model::new("compilation");
    check_table(
        "time dimension items",
        TIME_DIMENSION_ITEMS,
        |member, expected, cells| {
            let symbol = time_dimension(&model, member, expected.granularity, expected.date_range);
            let query_tools = model.query_tools();
            let mut compiler = model.compiler();
            let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
            filter_compiler.add_time_dimension_item(&symbol).unwrap();
            let (dimension, time, measure) = filter_compiler.extract_result();
            cells.eq(
                "time",
                trees(&time),
                expected.time.iter().map(|t| t.to_string()).collect(),
            );
            assert!(dimension.is_empty() && measure.is_empty());
        },
    );
}

#[test]
fn test_time_dimension_item_of_a_plain_dimension_is_ignored() {
    let model = Model::new("compilation");
    let symbol = model.member("base.col_time");
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
    filter_compiler.add_time_dimension_item(&symbol).unwrap();
    assert_eq!(filter_compiler.iter_all_items().count(), 0);
}

/// What happens to the date values of a date filter on each path. Relative
/// dates depend on the current date, so a resolved row checks how many
/// absolute dates came out.
#[derive(Clone, Debug, PartialEq)]
enum Dates {
    /// The values reach the filter as given.
    Kept,
    /// The values became this many absolute dates.
    Resolved(usize),
    /// The filter is rejected with this message.
    Rejected(String),
}

struct DatePaths {
    request: Dates,
    include: Dates,
}

fn rejected(message: &str) -> Dates {
    Dates::Rejected(message.to_string())
}

fn date_outcome(model: &Model, path: Path, input: &str) -> Dates {
    let given = item(input).values.unwrap_or_default();
    let compiled = match compile_items(model, path, &[input]) {
        Ok(compiled) => compiled,
        Err(message) => return Dates::Rejected(message),
    };
    let (dimension, time, measure) = compiled;
    let leaves = dimension
        .iter()
        .chain(&time)
        .chain(&measure)
        .map(|item| match item {
            FilterItem::Item(filter) => filter.values().clone(),
            _ => panic!("{input}: not a leaf"),
        })
        .collect::<Vec<_>>();
    let [got] = leaves.as_slice() else {
        panic!("{input}: expected one filter, got {}", leaves.len());
    };
    if *got == given {
        return Dates::Kept;
    }
    let absolute = got.iter().all(|value| {
        matches!(value, FilterValue::Str(s) if QueryDateTimeHelper::parse_native_date_time(s).is_ok())
    });
    assert!(absolute, "{input}: resolved to {}", values(got));
    Dates::Resolved(got.len())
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
                include: Dates::Resolved(2),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "notInDateRange", "values": ["this month"]}"#,
            DatePaths {
                request: rejected(RANGE_EXPECTED),
                include: Dates::Resolved(2),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeDate", "values": ["this month"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Resolved(1),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "afterOrOnDate", "values": ["today"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Resolved(1),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "beforeOrOnDate", "values": ["yesterday"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Resolved(1),
            },
        ),
        (
            r#"{"member": "base.col_time", "operator": "afterDate", "values": ["last month"]}"#,
            DatePaths {
                request: Dates::Kept,
                include: Dates::Resolved(1),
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
    let model = Model::new("compilation");
    let rows = date_paths();
    check_table("dates", &rows, |input, expected, cells| {
        cells.eq(
            "request",
            date_outcome(&model, Path::Request, input),
            expected.request.clone(),
        );
        cells.eq(
            "include",
            date_outcome(&model, Path::Include, input),
            expected.include.clone(),
        );
    });
}

/// `iter_all_items` yields the dimension bucket, then the time bucket, then
/// the measure bucket, whatever order the items were added in.
#[test]
fn test_iter_all_items() {
    let model = Model::new("compilation");
    let time_dimension = time_dimension(
        &model,
        "base.col_time",
        None,
        Some(("2024-01-01", "2024-01-31")),
    );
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
    let model = Model::with_masks("compilation", &masks);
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
];

#[test]
fn test_include() {
    let model = Model::new("compilation");
    check_table("include", INCLUDE, |input, expected, cells| {
        let buckets = compile_include(&model, CubeId::cube("base"), &[input])
            .unwrap_or_else(|e| panic!("{input} does not compile: {e}"));
        cells.eq("buckets", buckets, expected.buckets());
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
    let model = Model::new("compilation");
    check_table(
        "include owners",
        INCLUDE_OWNERS,
        |owner_path, (member, expected), cells| {
            let owner = owner_cube(&model, owner_path);
            let input =
                format!(r#"{{"member": "{member}", "operator": "equals", "values": ["a"]}}"#);
            let buckets = compile_include(&model, owner, &[&input]);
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
fn owner_cube(model: &Model, path: &str) -> CubeId {
    model.member(&format!("{path}.col")).cube_id()
}
