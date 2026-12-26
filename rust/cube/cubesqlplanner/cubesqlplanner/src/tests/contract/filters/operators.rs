//! What an operator and its values decode to. Rendering reads the decoded
//! operation; rollup matching, case pruning and the rolling-window planner
//! read the operator, the values and the value restrictions.

use super::{filter_type, item, value, values, Filters};
use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::filter::base_filter::FilterType;
use crate::planner::filter::compiler::FilterCompiler;
use crate::planner::filter::typed_filter::TypedFilter;
use crate::planner::filter::{BaseFilter, FilterItem, FilterOp, FilterOperator};
use crate::planner::SeriesSpan;
use crate::tests::contract::table::{check_table, Cells};
use std::rc::Rc;
use std::str::FromStr;

/// A filter value spelled in a `const` table.
#[derive(Clone, Copy)]
enum V {
    S(&'static str),
    N(f64),
    B(bool),
    Null,
}

fn filter_values(values: &[V]) -> Vec<FilterValue> {
    values
        .iter()
        .map(|v| match v {
            V::S(s) => FilterValue::Str(s.to_string()),
            V::N(n) => FilterValue::Num(*n),
            V::B(b) => FilterValue::Bool(*b),
            V::Null => FilterValue::Null,
        })
        .collect()
}

fn member_type(member_type: &Option<String>) -> &str {
    member_type.as_deref().unwrap_or("none")
}

fn span(span: &Option<SeriesSpan>) -> String {
    match span {
        Some(s) => format!(
            "{{from: {:?}, to_aligned: {:?}, to_stepped: {:?}, predefined: {}}}",
            s.from, s.to_aligned, s.to_stepped, s.predefined_granularity
        ),
        None => "none".to_string(),
    }
}

/// The decoded operation with every field rendering reads.
fn op(op: &FilterOp) -> String {
    match op {
        FilterOp::Equality(o) => format!(
            "Equality negated={} value={} type={}",
            o.negated,
            value(&o.value),
            member_type(&o.member_type)
        ),
        FilterOp::InList(o) => format!(
            "InList negated={} values={} type={}",
            o.negated,
            values(&o.values),
            member_type(&o.member_type)
        ),
        FilterOp::Nullability(o) => format!("Nullability negated={}", o.negated),
        FilterOp::Comparison(o) => format!(
            "Comparison {:?} value={} type={}",
            o.kind,
            value(&o.value),
            member_type(&o.member_type)
        ),
        FilterOp::Like(o) => format!(
            "Like negated={} start_wild={} end_wild={} values={:?} has_null={} type={}",
            o.negated,
            o.start_wild,
            o.end_wild,
            o.values,
            o.has_null,
            member_type(&o.member_type)
        ),
        FilterOp::DateRange(o) => format!("DateRange {:?} from={:?} to={:?}", o.kind, o.from, o.to),
        FilterOp::DateSingle(o) => format!("DateSingle {:?} value={:?}", o.kind, o.value),
        FilterOp::MeasureFilter(_) => "MeasureFilter".to_string(),
        FilterOp::RegularRollingWindow(o) => format!(
            "RegularRollingWindow trailing={:?} leading={:?} time_series={:?} scan_range={}",
            o.trailing,
            o.leading,
            o.time_series,
            span(&o.scan_range)
        ),
        FilterOp::RollingWindowOffset(o) => format!(
            "RollingWindowOffset from={:?} to={:?} trailing={:?} leading={:?} offset={:?}",
            o.from, o.to, o.trailing, o.leading, o.offset
        ),
        FilterOp::ToDateRollingWindow(o) => format!(
            "ToDateRollingWindow granularity={:?} time_series={:?} window_range={}",
            o.granularity.granularity(),
            o.time_series,
            span(&o.window_range)
        ),
        FilterOp::CalendarToDate(o) => format!(
            "CalendarToDate to={:?} period={:?} period_series={:?} day_series={:?}",
            o.to, o.period, o.period_series, o.day_series
        ),
    }
}

/// Builds a filter in code, the way planners and rollup matching do.
fn build(
    model: &Filters,
    member: &str,
    operator: FilterOperator,
    values: Vec<FilterValue>,
    use_raw_values: bool,
) -> Result<TypedFilter, String> {
    let symbol = model.member(member);
    TypedFilter::builder()
        .query_tools(model.query_tools())
        .filter_type(filter_type(&symbol))
        .member_evaluator(symbol)
        .operator(operator)
        .values(Some(values))
        .use_raw_values(use_raw_values)
        .build(Some(&mut model.compiler()))
        .map_err(|e| e.message)
}

/// Compiles one request filter item to its single leaf.
fn compile(model: &Filters, json: &str) -> Result<Rc<BaseFilter>, String> {
    let query_tools = model.query_tools();
    let mut compiler = model.compiler();
    let mut filter_compiler = FilterCompiler::new(&mut compiler, query_tools);
    filter_compiler
        .add_item(&item(json))
        .map_err(|e| e.message)?;
    match filter_compiler
        .iter_all_items()
        .collect::<Vec<_>>()
        .as_slice()
    {
        [FilterItem::Item(filter)] => Ok(filter.clone()),
        other => Err(format!("expected one leaf, got {}", other.len())),
    }
}

/// A request filter on `member`.
struct Request {
    member: &'static str,
    operator: &'static str,
    values: &'static [V],
}

impl Request {
    fn json(&self) -> String {
        serde_json::json!({
            "member": self.member,
            "operator": self.operator,
            "values": filter_values(self.values),
        })
        .to_string()
    }
}

/// Checks a request row both ways callers build filters: compiled from the
/// request and built in code. Both must decode alike, and the filter keeps the
/// operator and values it was given.
fn check_both_ways(
    model: &Filters,
    request: &Request,
    cells: &mut Cells,
) -> Result<String, String> {
    let operator = FilterOperator::from_str(request.operator).map_err(|e| e.message)?;
    let given = filter_values(request.values);
    let built = build(
        model,
        request.member,
        operator.clone(),
        given.clone(),
        false,
    );
    let compiled = compile(model, &request.json());
    cells.eq(
        "built in code",
        built
            .as_ref()
            .map(|f| op(f.operation()))
            .map_err(|e| e.clone()),
        compiled
            .as_ref()
            .map(|f| op(f.operation()))
            .map_err(|e| e.clone()),
    );
    let compiled = compiled?;
    cells.eq("filter_operator", compiled.filter_operator(), &operator);
    cells.eq("values", compiled.values(), &given);
    cells.eq("use_raw_values", compiled.use_raw_values(), false);
    Ok(op(compiled.operation()))
}

fn run(table: &str, rows: &[(&str, (Request, Result<&str, &str>))]) {
    let model = Filters::new("operators");
    check_table(table, rows, |_, (request, expected), cells| {
        let operation = check_both_ways(&model, request, cells);
        cells.eq(
            "operation",
            operation,
            expected.map(str::to_string).map_err(str::to_string),
        );
    });
}

/// The operator a request names, case and underscores ignored, and the name it
/// is written back as.
const OPERATOR_NAMES: &[(&str, Result<(&str, &str), &str>)] = &[
    ("equals", Ok(("Equal", "equals"))),
    ("notEquals", Ok(("NotEqual", "notEquals"))),
    ("NOT_EQUALS", Ok(("NotEqual", "notEquals"))),
    ("in", Ok(("In", "in"))),
    ("notIn", Ok(("NotIn", "notIn"))),
    ("set", Ok(("Set", "set"))),
    ("notSet", Ok(("NotSet", "notSet"))),
    ("gt", Ok(("Gt", "gt"))),
    ("gte", Ok(("Gte", "gte"))),
    ("lt", Ok(("Lt", "lt"))),
    ("lte", Ok(("Lte", "lte"))),
    ("contains", Ok(("Contains", "contains"))),
    ("notContains", Ok(("NotContains", "notContains"))),
    ("startsWith", Ok(("StartsWith", "startsWith"))),
    ("notStartsWith", Ok(("NotStartsWith", "notStartsWith"))),
    ("endsWith", Ok(("EndsWith", "endsWith"))),
    ("notEndsWith", Ok(("NotEndsWith", "notEndsWith"))),
    ("inDateRange", Ok(("InDateRange", "inDateRange"))),
    ("onTheDate", Ok(("InDateRange", "inDateRange"))),
    ("notInDateRange", Ok(("NotInDateRange", "notInDateRange"))),
    ("beforeDate", Ok(("BeforeDate", "beforeDate"))),
    ("beforeOrOnDate", Ok(("BeforeOrOnDate", "beforeOrOnDate"))),
    ("afterDate", Ok(("AfterDate", "afterDate"))),
    ("afterOrOnDate", Ok(("AfterOrOnDate", "afterOrOnDate"))),
    ("measureFilter", Ok(("MeasureFilter", "measureFilter"))),
    ("between", Err("Unknown filter operator between")),
    (
        "regularRollingWindowDateRange",
        Err("Unknown filter operator regularRollingWindowDateRange"),
    ),
];

#[test]
fn test_operator_names() {
    check_table("operator names", OPERATOR_NAMES, |name, expected, cells| {
        let parsed = FilterOperator::from_str(name)
            .map(|op| (format!("{op:?}"), op.to_string()))
            .map_err(|e| e.message);
        cells.eq(
            "operator",
            parsed,
            expected
                .map(|(op, written)| (op.to_string(), written.to_string()))
                .map_err(str::to_string),
        );
    });
}

/// The rolling-window operators come from the planner only. They are written
/// back as the date range they replace.
#[test]
fn test_rolling_operator_names() {
    for operator in [
        FilterOperator::RegularRollingWindowDateRange,
        FilterOperator::RollingWindowOffsetDateRange,
        FilterOperator::ToDateRollingWindowDateRange,
        FilterOperator::CalendarToDateDateRange,
    ] {
        assert_eq!(operator.to_string(), "inDateRange", "{operator:?}");
    }
}

/// `equals` and `notEquals`: one value compares, several become a list, and a
/// lone `null` becomes a nullability check.
const EQUALS: &[(&str, (Request, Result<&str, &str>))] = &[
    (
        "one value",
        (
            Request {
                member: "base.col",
                operator: "equals",
                values: &[V::S("a")],
            },
            Ok(r#"Equality negated=false value="a" type=string"#),
        ),
    ),
    (
        "several values",
        (
            Request {
                member: "base.col",
                operator: "equals",
                values: &[V::S("a"), V::S("b")],
            },
            Ok(r#"InList negated=false values=["a", "b"] type=string"#),
        ),
    ),
    (
        "null",
        (
            Request {
                member: "base.col",
                operator: "equals",
                values: &[V::Null],
            },
            Ok("Nullability negated=true"),
        ),
    ),
    (
        "a value and null",
        (
            Request {
                member: "base.col",
                operator: "equals",
                values: &[V::S("a"), V::Null],
            },
            Ok(r#"InList negated=false values=["a", null] type=string"#),
        ),
    ),
    (
        "no value",
        (
            Request {
                member: "base.col",
                operator: "equals",
                values: &[],
            },
            Err("Expected at least one value for equals/notEquals filter"),
        ),
    ),
    (
        "negated, one value",
        (
            Request {
                member: "base.col",
                operator: "notEquals",
                values: &[V::S("a")],
            },
            Ok(r#"Equality negated=true value="a" type=string"#),
        ),
    ),
    (
        "negated, several values",
        (
            Request {
                member: "base.col",
                operator: "notEquals",
                values: &[V::S("a"), V::S("b")],
            },
            Ok(r#"InList negated=true values=["a", "b"] type=string"#),
        ),
    ),
    (
        "negated, null",
        (
            Request {
                member: "base.col",
                operator: "notEquals",
                values: &[V::Null],
            },
            Ok("Nullability negated=false"),
        ),
    ),
    (
        "a number",
        (
            Request {
                member: "base.col_number",
                operator: "equals",
                values: &[V::N(42.0)],
            },
            Ok("Equality negated=false value=42 type=number"),
        ),
    ),
];

#[test]
fn test_equals() {
    run("equals", EQUALS);
}

/// The other value operators.
const OPERATIONS: &[(&str, (Request, Result<&str, &str>))] = &[
    (
        "in",
        (
            Request {
                member: "base.col",
                operator: "in",
                values: &[V::S("a")],
            },
            Ok(r#"InList negated=false values=["a"] type=string"#),
        ),
    ),
    (
        "in with null",
        (
            Request {
                member: "base.col",
                operator: "in",
                values: &[V::S("a"), V::Null],
            },
            Ok(r#"InList negated=false values=["a", null] type=string"#),
        ),
    ),
    (
        "in, no value",
        (
            Request {
                member: "base.col",
                operator: "in",
                values: &[],
            },
            Ok("InList negated=false values=[] type=string"),
        ),
    ),
    (
        "notIn",
        (
            Request {
                member: "base.col",
                operator: "notIn",
                values: &[V::S("a"), V::S("b")],
            },
            Ok(r#"InList negated=true values=["a", "b"] type=string"#),
        ),
    ),
    (
        "set",
        (
            Request {
                member: "base.col",
                operator: "set",
                values: &[],
            },
            Ok("Nullability negated=false"),
        ),
    ),
    (
        "notSet",
        (
            Request {
                member: "base.col",
                operator: "notSet",
                values: &[],
            },
            Ok("Nullability negated=true"),
        ),
    ),
    (
        "set ignores values",
        (
            Request {
                member: "base.col",
                operator: "set",
                values: &[V::S("a")],
            },
            Ok("Nullability negated=false"),
        ),
    ),
    (
        "gt",
        (
            Request {
                member: "base.col_number",
                operator: "gt",
                values: &[V::S("1")],
            },
            Ok(r#"Comparison Gt value="1" type=number"#),
        ),
    ),
    (
        "gte",
        (
            Request {
                member: "base.col_number",
                operator: "gte",
                values: &[V::S("1")],
            },
            Ok(r#"Comparison Gte value="1" type=number"#),
        ),
    ),
    (
        "lt",
        (
            Request {
                member: "base.col_number",
                operator: "lt",
                values: &[V::S("1")],
            },
            Ok(r#"Comparison Lt value="1" type=number"#),
        ),
    ),
    (
        "lte",
        (
            Request {
                member: "base.col_number",
                operator: "lte",
                values: &[V::S("1")],
            },
            Ok(r#"Comparison Lte value="1" type=number"#),
        ),
    ),
    (
        "comparison takes the first non-null value",
        (
            Request {
                member: "base.col_number",
                operator: "gt",
                values: &[V::Null, V::S("1"), V::S("2")],
            },
            Ok(r#"Comparison Gt value="1" type=number"#),
        ),
    ),
    (
        "comparison, no value",
        (
            Request {
                member: "base.col_number",
                operator: "gt",
                values: &[V::Null],
            },
            Err("Expected one parameter but nothing found"),
        ),
    ),
    (
        "comparison on a string",
        (
            Request {
                member: "base.col",
                operator: "lt",
                values: &[V::S("m")],
            },
            Ok(r#"Comparison Lt value="m" type=string"#),
        ),
    ),
    (
        "contains",
        (
            Request {
                member: "base.col",
                operator: "contains",
                values: &[V::S("a"), V::S("b")],
            },
            Ok(
                r#"Like negated=false start_wild=true end_wild=true values=["a", "b"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "notContains",
        (
            Request {
                member: "base.col",
                operator: "notContains",
                values: &[V::S("a")],
            },
            Ok(
                r#"Like negated=true start_wild=true end_wild=true values=["a"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "startsWith",
        (
            Request {
                member: "base.col",
                operator: "startsWith",
                values: &[V::S("a")],
            },
            Ok(
                r#"Like negated=false start_wild=false end_wild=true values=["a"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "notStartsWith",
        (
            Request {
                member: "base.col",
                operator: "notStartsWith",
                values: &[V::S("a")],
            },
            Ok(
                r#"Like negated=true start_wild=false end_wild=true values=["a"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "endsWith",
        (
            Request {
                member: "base.col",
                operator: "endsWith",
                values: &[V::S("a")],
            },
            Ok(
                r#"Like negated=false start_wild=true end_wild=false values=["a"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "notEndsWith",
        (
            Request {
                member: "base.col",
                operator: "notEndsWith",
                values: &[V::S("a")],
            },
            Ok(
                r#"Like negated=true start_wild=true end_wild=false values=["a"] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "contains with null",
        (
            Request {
                member: "base.col",
                operator: "contains",
                values: &[V::S("a"), V::Null],
            },
            Ok(
                r#"Like negated=false start_wild=true end_wild=true values=["a"] has_null=true type=string"#,
            ),
        ),
    ),
    (
        "contains, no value",
        (
            Request {
                member: "base.col",
                operator: "contains",
                values: &[],
            },
            Ok(
                r#"Like negated=false start_wild=true end_wild=true values=[] has_null=false type=string"#,
            ),
        ),
    ),
    (
        "measureFilter",
        (
            Request {
                member: "base.count",
                operator: "measureFilter",
                values: &[],
            },
            Ok("MeasureFilter"),
        ),
    ),
];

#[test]
fn test_operations() {
    run("operations", OPERATIONS);
}

/// The date operators keep their values as text; the bounds are formatted
/// when the filter renders.
const DATE_OPERATIONS: &[(&str, (Request, Result<&str, &str>))] = &[
    (
        "inDateRange",
        (
            Request {
                member: "base.col_time",
                operator: "inDateRange",
                values: &[V::S("2024-01-01"), V::S("2024-01-31")],
            },
            Ok(r#"DateRange InRange from="2024-01-01" to="2024-01-31""#),
        ),
    ),
    (
        "onTheDate",
        (
            Request {
                member: "base.col_time",
                operator: "onTheDate",
                values: &[
                    V::S("2024-01-01T00:00:00.000"),
                    V::S("2024-01-01T23:59:59.999"),
                ],
            },
            Ok(r#"DateRange InRange from="2024-01-01T00:00:00.000" to="2024-01-01T23:59:59.999""#),
        ),
    ),
    (
        "notInDateRange",
        (
            Request {
                member: "base.col_time",
                operator: "notInDateRange",
                values: &[V::S("2024-01-01"), V::S("2024-01-31")],
            },
            Ok(r#"DateRange NotInRange from="2024-01-01" to="2024-01-31""#),
        ),
    ),
    (
        "date range with one value",
        (
            Request {
                member: "base.col_time",
                operator: "inDateRange",
                values: &[V::S("2024-01-01")],
            },
            Err("2 arguments expected for date range"),
        ),
    ),
    (
        "date range takes the first non-null value as from",
        (
            Request {
                member: "base.col_time",
                operator: "inDateRange",
                values: &[V::Null, V::S("2024-01-31")],
            },
            Ok(r#"DateRange InRange from="2024-01-31" to="2024-01-31""#),
        ),
    ),
    (
        "date range keeps values beyond two",
        (
            Request {
                member: "base.col_time",
                operator: "inDateRange",
                values: &[V::S("2024-01-01"), V::S("2024-01-31"), V::S("2024-12-31")],
            },
            Ok(r#"DateRange InRange from="2024-01-01" to="2024-01-31""#),
        ),
    ),
    (
        "date range does not parse its values",
        (
            Request {
                member: "base.col_time",
                operator: "inDateRange",
                values: &[V::S("not a date"), V::S("2024-01-31")],
            },
            Ok(r#"DateRange InRange from="not a date" to="2024-01-31""#),
        ),
    ),
    (
        "beforeDate",
        (
            Request {
                member: "base.col_time",
                operator: "beforeDate",
                values: &[V::S("2024-01-01")],
            },
            Ok(r#"DateSingle Before value="2024-01-01""#),
        ),
    ),
    (
        "beforeOrOnDate",
        (
            Request {
                member: "base.col_time",
                operator: "beforeOrOnDate",
                values: &[V::S("2024-01-01")],
            },
            Ok(r#"DateSingle BeforeOrOn value="2024-01-01""#),
        ),
    ),
    (
        "afterDate",
        (
            Request {
                member: "base.col_time",
                operator: "afterDate",
                values: &[V::S("2024-01-01")],
            },
            Ok(r#"DateSingle After value="2024-01-01""#),
        ),
    ),
    (
        "afterOrOnDate",
        (
            Request {
                member: "base.col_time",
                operator: "afterOrOnDate",
                values: &[V::S("2024-01-01")],
            },
            Ok(r#"DateSingle AfterOrOn value="2024-01-01""#),
        ),
    ),
    (
        "single date, no value",
        (
            Request {
                member: "base.col_time",
                operator: "afterDate",
                values: &[],
            },
            Err("Expected one parameter but nothing found"),
        ),
    ),
];

#[test]
fn test_date_operations() {
    run("date operations", DATE_OPERATIONS);
}

/// How the rolling-window operators unpack their positional values. The
/// planner writes `[from, to, ..]`, then the operator's inputs, then
/// optionally a series span as `[from, to_aligned, to_stepped, predefined]`.
struct Rolling {
    member: &'static str,
    operator: FilterOperator,
    values: &'static [V],
}

const SPAN: [V; 4] = [
    V::S("2024-01-01T00:00:00.000"),
    V::S("2024-01-31T00:00:00.000"),
    V::S("2024-02-01T00:00:00.000"),
    V::B(true),
];

const ROLLING_OPERATIONS: &[(&str, (Rolling, Result<&str, &str>))] = &[
    (
        "regular, no span",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RegularRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("7 day"),
                    V::Null,
                    V::S("time_series"),
                ],
            },
            Ok(
                r#"RegularRollingWindow trailing=Some("7 day") leading=None time_series="time_series" scan_range=none"#,
            ),
        ),
    ),
    (
        "regular, span",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RegularRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("unbounded"),
                    V::S("1 day"),
                    V::S("time_series"),
                    SPAN[0],
                    SPAN[1],
                    SPAN[2],
                    SPAN[3],
                ],
            },
            Ok(
                r#"RegularRollingWindow trailing=Some("unbounded") leading=Some("1 day") time_series="time_series" scan_range={from: "2024-01-01T00:00:00.000", to_aligned: "2024-01-31T00:00:00.000", to_stepped: "2024-02-01T00:00:00.000", predefined: true}"#,
            ),
        ),
    ),
    (
        "regular, span without the predefined flag",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RegularRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::Null,
                    V::Null,
                    V::S("time_series"),
                    SPAN[0],
                    SPAN[1],
                    SPAN[2],
                ],
            },
            Ok(
                r#"RegularRollingWindow trailing=None leading=None time_series="time_series" scan_range={from: "2024-01-01T00:00:00.000", to_aligned: "2024-01-31T00:00:00.000", to_stepped: "2024-02-01T00:00:00.000", predefined: false}"#,
            ),
        ),
    ),
    (
        "regular, part of a span",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RegularRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("7 day"),
                    V::Null,
                    V::S("time_series"),
                    SPAN[0],
                    SPAN[1],
                ],
            },
            Ok(
                r#"RegularRollingWindow trailing=Some("7 day") leading=None time_series="time_series" scan_range=none"#,
            ),
        ),
    ),
    (
        "regular, no inputs",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RegularRollingWindowDateRange,
                values: &[],
            },
            Err("Rolling window filter has no time series"),
        ),
    ),
    (
        "offset",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RollingWindowOffsetDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("7 day"),
                    V::Null,
                    V::S("start"),
                ],
            },
            Ok(
                r#"RollingWindowOffset from=Some("2024-01-01") to=Some("2024-01-31") trailing=Some("7 day") leading=None offset="start""#,
            ),
        ),
    ),
    (
        "offset defaults to end",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::RollingWindowOffsetDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::Null,
                    V::S("1 day"),
                ],
            },
            Ok(
                r#"RollingWindowOffset from=Some("2024-01-01") to=Some("2024-01-31") trailing=None leading=Some("1 day") offset="end""#,
            ),
        ),
    ),
    (
        "to_date, no span",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::ToDateRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("month"),
                    V::S("time_series"),
                ],
            },
            Ok(
                r#"ToDateRollingWindow granularity="month" time_series="time_series" window_range=none"#,
            ),
        ),
    ),
    (
        "to_date, span",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::ToDateRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("year"),
                    V::S("time_series"),
                    SPAN[0],
                    SPAN[1],
                    SPAN[2],
                    V::B(false),
                ],
            },
            Ok(
                r#"ToDateRollingWindow granularity="year" time_series="time_series" window_range={from: "2024-01-01T00:00:00.000", to_aligned: "2024-01-31T00:00:00.000", to_stepped: "2024-02-01T00:00:00.000", predefined: false}"#,
            ),
        ),
    ),
    (
        "to_date on a time dimension",
        (
            Rolling {
                member: "base.col_time.day",
                operator: FilterOperator::ToDateRollingWindowDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("month"),
                    V::S("time_series"),
                ],
            },
            Ok(
                r#"ToDateRollingWindow granularity="month" time_series="time_series" window_range=none"#,
            ),
        ),
    ),
    (
        "to_date, no granularity",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::ToDateRollingWindowDateRange,
                values: &[V::S("2024-01-01"), V::S("2024-01-31")],
            },
            Err("Granularity required for to_date rolling window"),
        ),
    ),
    (
        "to_date, unknown granularity",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::ToDateRollingWindowDateRange,
                values: &[V::S("2024-01-01"), V::S("2024-01-31"), V::S("fortnight")],
            },
            Err("Granularity 'fortnight' not found"),
        ),
    ),
    (
        "calendar to_date",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::CalendarToDateDateRange,
                values: &[
                    V::S("2024-01-01"),
                    V::S("2024-01-31"),
                    V::S("month"),
                    V::S("months"),
                    V::S("days"),
                ],
            },
            Ok(
                r#"CalendarToDate to="2024-01-31" period="month" period_series="months" day_series="days""#,
            ),
        ),
    ),
    (
        "calendar to_date, no inputs",
        (
            Rolling {
                member: "base.col_time",
                operator: FilterOperator::CalendarToDateDateRange,
                values: &[],
            },
            Err("Calendar to_date filter needs a date range and a period"),
        ),
    ),
];

#[test]
fn test_rolling_operations() {
    let model = Filters::new("operators");
    check_table(
        "rolling operations",
        ROLLING_OPERATIONS,
        |_, (rolling, expected), cells| {
            let built = build(
                &model,
                rolling.member,
                rolling.operator.clone(),
                filter_values(rolling.values),
                false,
            );
            cells.eq(
                "operation",
                built.map(|f| op(f.operation())),
                expected.map(str::to_string).map_err(str::to_string),
            );
        },
    );
}

/// A `to_date` window resolves its granularity while the filter is built, so
/// it needs a compiler; every other operator builds without one.
#[test]
fn test_to_date_needs_a_compiler() {
    let model = Filters::new("operators");
    let build_without_compiler = |operator: FilterOperator, values: &[V]| {
        TypedFilter::builder()
            .query_tools(model.query_tools())
            .member_evaluator(model.member("base.col_time"))
            .filter_type(FilterType::Dimension)
            .operator(operator)
            .values(Some(filter_values(values)))
            .build(None)
            .map(|f| op(f.operation()))
            .map_err(|e| e.message)
    };
    assert_eq!(
        build_without_compiler(
            FilterOperator::ToDateRollingWindowDateRange,
            &[V::S("2024-01-01"), V::S("2024-01-31"), V::S("month")],
        ),
        Err("Compiler is required to resolve a to_date rolling-window granularity".to_string())
    );
    assert_eq!(
        build_without_compiler(
            FilterOperator::RegularRollingWindowDateRange,
            &[
                V::S("2024-01-01"),
                V::S("2024-01-31"),
                V::S("7 day"),
                V::Null,
                V::S("time_series")
            ],
        ),
        Ok(
            r#"RegularRollingWindow trailing=Some("7 day") leading=None time_series="time_series" scan_range=none"#
                .to_string()
        )
    );
}

/// Which values a filter on a number member accepts. `equals`, `notEquals`,
/// `in`, `notIn` and the comparisons hold their values to a decimal number,
/// unless they are raw values or the member is a `min`/`max` measure.
struct NumberValues {
    operator: FilterOperator,
    values: &'static [V],
    use_raw_values: bool,
    accepted: Result<(), &'static str>,
}

const ACCEPTED_NUMBER: NumberValues = NumberValues {
    operator: FilterOperator::Equal,
    values: &[V::S("42")],
    use_raw_values: false,
    accepted: Ok(()),
};

const NUMBER_VALUES: &[(&str, NumberValues)] = &[
    ("base.col_number", ACCEPTED_NUMBER),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::In,
            values: &[V::S("-1.5"), V::S("1e3"), V::S("2.5E-3"), V::S("0"), V::N(7.0)],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            values: &[V::Null],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            values: &[V::S("abc")],
            accepted: Err("Invalid value 'abc' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::NotIn,
            values: &[V::S("1"), V::S("0x10")],
            accepted: Err("Invalid value '0x10' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::Gt,
            values: &[V::S("01")],
            accepted: Err("Invalid value '01' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::Lte,
            values: &[V::S("1_000")],
            accepted: Err("Invalid value '1_000' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::NotEqual,
            values: &[V::S(" 1")],
            accepted: Err("Invalid value ' 1' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            values: &[V::B(true)],
            accepted: Err("Invalid value 'true' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            values: &[V::N(f64::INFINITY)],
            accepted: Err("Invalid value 'inf' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            values: &[V::S("abc")],
            use_raw_values: true,
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::Contains,
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_number",
        NumberValues {
            operator: FilterOperator::InDateRange,
            values: &[V::S("abc"), V::S("def")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "view.col_number",
        NumberValues {
            values: &[V::S("abc")],
            accepted: Err("Invalid value 'abc' in a filter on the number member 'view.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.count",
        NumberValues {
            operator: FilterOperator::Gt,
            values: &[V::S("abc")],
            accepted: Err("Invalid value 'abc' in a filter on the number member 'base.count': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_sum",
        NumberValues {
            values: &[V::S("abc")],
            accepted: Err("Invalid value 'abc' in a filter on the number member 'base.col_sum': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.number_measure",
        NumberValues {
            values: &[V::S("abc")],
            accepted: Err("Invalid value 'abc' in a filter on the number member 'base.number_measure': expected a decimal number such as 42, -1.5 or 1e3"),
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_min",
        NumberValues {
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col_max",
        NumberValues {
            operator: FilterOperator::Lt,
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "view.col_min",
        NumberValues {
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.string_measure",
        NumberValues {
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.bool_measure",
        NumberValues {
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
    (
        "base.col",
        NumberValues {
            values: &[V::S("abc")],
            ..ACCEPTED_NUMBER
        },
    ),
];

#[test]
fn test_number_values() {
    let model = Filters::new("operators");
    check_table("number values", NUMBER_VALUES, |member, expected, cells| {
        let built = build(
            &model,
            member,
            expected.operator.clone(),
            filter_values(expected.values),
            expected.use_raw_values,
        );
        cells.eq(
            &format!(
                "{:?} {}",
                expected.operator,
                values(&filter_values(expected.values))
            ),
            built.map(|_| ()),
            expected.accepted.map_err(str::to_string),
        );
    });
}

/// The type a filter casts its bound values to, from the member it filters.
const CAST_TYPES: &[(&str, Option<&str>)] = &[
    ("base.col", Some("string")),
    ("base.col_number", Some("number")),
    ("base.col_time", Some("time")),
    ("base.col_bool", Some("boolean")),
    ("base.col_time_text", Some("time_text")),
    ("base.col_time.day", Some("time")),
    ("base.count", Some("number")),
    ("base.col_sum", Some("number")),
    ("base.number_measure", Some("number")),
    ("base.bool_measure", Some("boolean")),
    ("base.string_measure", None),
    ("base.time_measure", None),
    ("base.col_min", Some("number")),
    ("base.col_max", Some("number")),
    ("base.segment", None),
    ("view.col", Some("string")),
    ("view.col_number", Some("number")),
    ("view.col_time", Some("time")),
    ("view.col_bool", Some("boolean")),
    ("view.col_time_text", Some("time_text")),
    ("view.col_time.day", Some("time")),
    ("view.count", Some("number")),
    ("view.string_measure", None),
    ("view.col_min", Some("number")),
];

#[test]
fn test_cast_types() {
    let model = Filters::new("operators");
    check_table("cast types", CAST_TYPES, |member, expected, cells| {
        let built = build(
            &model,
            member,
            FilterOperator::In,
            vec![FilterValue::Str("1".to_string())],
            false,
        );
        let member_type = match built.as_ref().map(|f| f.operation()) {
            Ok(FilterOp::InList(in_list)) => Ok(in_list.member_type.as_deref()),
            Ok(other) => Err(op(other)),
            Err(e) => Err(e.clone()),
        };
        cells.eq("member_type", member_type, Ok(*expected));
    });
}

/// What case pruning and rollup matching read off a leaf: whether it pins its
/// member to one value, and the values it restricts the member to.
struct Restrictions {
    is_single_value_equal: bool,
    value_restrictions: Option<&'static [&'static str]>,
}

const UNRESTRICTED: Restrictions = Restrictions {
    is_single_value_equal: false,
    value_restrictions: None,
};

const RESTRICTIONS: &[(&str, Restrictions)] = &[
    (
        r#"{"member": "base.col", "operator": "equals", "values": ["a"]}"#,
        Restrictions {
            is_single_value_equal: true,
            value_restrictions: Some(&["a"]),
        },
    ),
    (
        r#"{"member": "base.col_number", "operator": "equals", "values": [42]}"#,
        Restrictions {
            is_single_value_equal: true,
            value_restrictions: Some(&["42"]),
        },
    ),
    (
        r#"{"member": "base.col", "operator": "equals", "values": [null]}"#,
        Restrictions {
            is_single_value_equal: true,
            value_restrictions: Some(&[]),
        },
    ),
    (
        r#"{"member": "base.col", "operator": "equals", "values": ["a", "b"]}"#,
        Restrictions {
            value_restrictions: Some(&["a", "b"]),
            ..UNRESTRICTED
        },
    ),
    (
        r#"{"member": "base.col", "operator": "equals", "values": ["a", null]}"#,
        Restrictions {
            value_restrictions: Some(&["a"]),
            ..UNRESTRICTED
        },
    ),
    (
        r#"{"member": "base.col", "operator": "in", "values": ["a"]}"#,
        Restrictions {
            value_restrictions: Some(&["a"]),
            ..UNRESTRICTED
        },
    ),
    (
        r#"{"member": "base.col", "operator": "in", "values": []}"#,
        Restrictions {
            value_restrictions: Some(&[]),
            ..UNRESTRICTED
        },
    ),
    (
        r#"{"member": "base.col", "operator": "notEquals", "values": ["a"]}"#,
        UNRESTRICTED,
    ),
    (
        r#"{"member": "base.col", "operator": "notIn", "values": ["a"]}"#,
        UNRESTRICTED,
    ),
    (
        r#"{"member": "base.col", "operator": "contains", "values": ["a"]}"#,
        UNRESTRICTED,
    ),
    (r#"{"member": "base.col", "operator": "set"}"#, UNRESTRICTED),
    (
        r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
        UNRESTRICTED,
    ),
];

#[test]
fn test_restrictions() {
    let model = Filters::new("operators");
    check_table("restrictions", RESTRICTIONS, |input, expected, cells| {
        let filter = compile(&model, input);
        let filter = match filter {
            Ok(filter) => filter,
            Err(e) => return cells.eq("compiles", Err(e), Ok(())),
        };
        cells.eq(
            "is_single_value_equal",
            filter.is_single_value_equal(),
            expected.is_single_value_equal,
        );
        cells.eq(
            "get_value_restrictions",
            filter.get_value_restrictions(),
            expected
                .value_restrictions
                .map(|values| values.iter().map(|v| v.to_string()).collect()),
        );
    });
}

/// `change_operator` rebuilds a filter with a new operator, values and raw
/// flag. The member and filter type stay; the operation is decoded anew.
struct ChangeOperator {
    from: &'static str,
    operator: FilterOperator,
    values: &'static [V],
    use_raw_values: bool,
    result: Result<&'static str, &'static str>,
}

const CHANGE_OPERATOR: &[(&str, ChangeOperator)] = &[
    (
        "equals to in",
        ChangeOperator {
            from: r#"{"member": "base.col", "operator": "equals", "values": ["a"]}"#,
            operator: FilterOperator::In,
            values: &[V::S("a"), V::S("b")],
            use_raw_values: false,
            result: Ok(r#"InList negated=false values=["a", "b"] type=string"#),
        },
    ),
    (
        "date range to a rolling window",
        ChangeOperator {
            from: r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
            operator: FilterOperator::RegularRollingWindowDateRange,
            values: &[
                V::S("2024-01-01"),
                V::S("2024-01-31"),
                V::S("7 day"),
                V::Null,
                V::S("time_series"),
            ],
            use_raw_values: false,
            result: Ok(
                r#"RegularRollingWindow trailing=Some("7 day") leading=None time_series="time_series" scan_range=none"#,
            ),
        },
    ),
    (
        "date range to raw bounds",
        ChangeOperator {
            from: r#"{"member": "base.col_time", "operator": "inDateRange", "values": ["2024-01-01", "2024-01-31"]}"#,
            operator: FilterOperator::InDateRange,
            values: &[V::S("(SELECT min(d) FROM s)"), V::S("(SELECT max(d) FROM s)")],
            use_raw_values: true,
            result: Ok(
                r#"DateRange InRange from="(SELECT min(d) FROM s)" to="(SELECT max(d) FROM s)""#,
            ),
        },
    ),
    (
        "number values are checked again",
        ChangeOperator {
            from: r#"{"member": "base.col_number", "operator": "equals", "values": ["1"]}"#,
            operator: FilterOperator::Equal,
            values: &[V::S("abc")],
            use_raw_values: false,
            result: Err("Invalid value 'abc' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3"),
        },
    ),
    (
        "raw number values are not",
        ChangeOperator {
            from: r#"{"member": "base.col_number", "operator": "equals", "values": ["1"]}"#,
            operator: FilterOperator::Equal,
            values: &[V::S("abc")],
            use_raw_values: true,
            result: Ok(r#"Equality negated=false value="abc" type=number"#),
        },
    ),
    (
        "a measure stays a measure filter",
        ChangeOperator {
            from: r#"{"member": "base.count", "operator": "gt", "values": ["1"]}"#,
            operator: FilterOperator::Lt,
            values: &[V::S("9")],
            use_raw_values: false,
            result: Ok(r#"Comparison Lt value="9" type=number"#),
        },
    ),
];

#[test]
fn test_change_operator() {
    let model = Filters::new("operators");
    check_table("change operator", CHANGE_OPERATOR, |_, change, cells| {
        let original = match compile(&model, change.from) {
            Ok(original) => original,
            Err(e) => return cells.eq("original", Err(e), Ok(())),
        };
        let changed = original.change_operator(
            change.operator.clone(),
            filter_values(change.values),
            change.use_raw_values,
            model.query_tools(),
            Some(&mut model.compiler()),
        );
        if let Ok(changed) = &changed {
            cells.eq(
                "same member",
                Rc::ptr_eq(
                    changed.raw_member_evaluator_ref(),
                    original.raw_member_evaluator_ref(),
                ),
                true,
            );
            cells.eq(
                "filter_type",
                changed.typed_filter().filter_type(),
                original.typed_filter().filter_type(),
            );
            cells.eq(
                "filter_operator",
                changed.filter_operator(),
                &change.operator,
            );
            cells.eq("values", changed.values(), &filter_values(change.values));
            cells.eq(
                "use_raw_values",
                changed.use_raw_values(),
                change.use_raw_values,
            );
        }
        cells.eq(
            "operation",
            changed.map(|f| op(f.operation())).map_err(|e| e.message),
            change.result.map(str::to_string).map_err(str::to_string),
        );
    });
}

/// A member swap carries the decoded operation over (`carry_op`): it is kept as
/// it is, its cast type included, and the values are not checked against the
/// new member.
#[test]
fn test_member_swap_carries_the_operation() {
    let model = Filters::new("operators");
    let original = BaseFilter::try_new(
        model.query_tools(),
        model.member("base.col"),
        FilterType::Dimension,
        FilterOperator::Equal,
        Some(vec![FilterValue::Str("a".to_string())]),
        None,
    )
    .unwrap();
    let swapped = original
        .with_member_evaluator(model.member("base.col_number"))
        .unwrap();
    assert_eq!(
        op(swapped.operation()),
        r#"Equality negated=false value="a" type=string"#
    );
    assert_eq!(*swapped.filter_operator(), FilterOperator::Equal);
    assert_eq!(values(swapped.values()), r#"["a"]"#);
    assert_eq!(
        format!("{:?}", swapped.raw_member_evaluator()),
        r#"Dimension("base.col_number")"#
    );
}
