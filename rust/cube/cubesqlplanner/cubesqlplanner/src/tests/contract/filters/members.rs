//! How a filter is bound to its member. Planners, rollup matching and
//! collectors read the member of a filter, and FILTER_PARAMS and query analysis
//! match segments by name, including through views.

use super::{eq, Filters, Node};
use crate::planner::filter::{resolve_base_symbol, tree_ops, FilterItem, FilterOperator};
use crate::tests::contract::symbols::sym;
use crate::tests::contract::table::check_table;
use std::rc::Rc;

const DATE_RANGE: &[&str] = &["2024-01-01", "2024-12-31"];

/// The member a filter binds to. `member_evaluator` unwraps a time dimension
/// to its base, `raw_member_evaluator` keeps the symbol the filter was built
/// on; `member_id` and `member_name` are those of `member_evaluator`.
struct Binding {
    node: Node,
    member_evaluator: &'static str,
    raw_member_evaluator: &'static str,
    time_dimension_symbol: Option<&'static str>,
    granularity: Option<&'static str>,
}

const NOT_A_TIME_DIMENSION: Binding = Binding {
    node: eq("base.col"),
    member_evaluator: r#"Dimension("base.col")"#,
    raw_member_evaluator: r#"Dimension("base.col")"#,
    time_dimension_symbol: None,
    granularity: None,
};

const BINDING: &[(&str, Binding)] = &[
    ("dimension", NOT_A_TIME_DIMENSION),
    (
        "proxy",
        Binding {
            node: eq("base.proxy"),
            member_evaluator: r#"Dimension("base.proxy")"#,
            raw_member_evaluator: r#"Dimension("base.proxy")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "view member",
        Binding {
            node: eq("view.col"),
            member_evaluator: r#"Ref("view.col")"#,
            raw_member_evaluator: r#"Ref("view.col")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "view member over a proxy",
        Binding {
            node: eq("view.proxy"),
            member_evaluator: r#"Ref("view.proxy")"#,
            raw_member_evaluator: r#"Ref("view.proxy")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "view over a view",
        Binding {
            node: eq("view_of_view.col"),
            member_evaluator: r#"Ref("view_of_view.col")"#,
            raw_member_evaluator: r#"Ref("view_of_view.col")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "measure",
        Binding {
            node: Node::Filter("base.count", FilterOperator::Gt, &["1"]),
            member_evaluator: r#"Measure("base.count")"#,
            raw_member_evaluator: r#"Measure("base.count")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "segment",
        Binding {
            node: Node::Filter("base.segment_cube_ref", FilterOperator::Equal, &["true"]),
            member_evaluator: r#"MemberExpression("base.segment_cube_ref")"#,
            raw_member_evaluator: r#"MemberExpression("base.segment_cube_ref")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "time dimension as a dimension",
        Binding {
            node: Node::Filter("base.col_time", FilterOperator::InDateRange, DATE_RANGE),
            member_evaluator: r#"Dimension("base.col_time")"#,
            raw_member_evaluator: r#"Dimension("base.col_time")"#,
            ..NOT_A_TIME_DIMENSION
        },
    ),
    (
        "time dimension without granularity",
        Binding {
            node: Node::DateRange("base.col_time", None),
            member_evaluator: r#"Dimension("base.col_time")"#,
            raw_member_evaluator: r#"TimeDimension("base.col_time_day")"#,
            time_dimension_symbol: Some(r#"TimeDimension("base.col_time_day")"#),
            granularity: None,
        },
    ),
    (
        "time dimension at a granularity",
        Binding {
            node: Node::DateRange("base.col_time", Some("month")),
            member_evaluator: r#"Dimension("base.col_time")"#,
            raw_member_evaluator: r#"TimeDimension("base.col_time_month")"#,
            time_dimension_symbol: Some(r#"TimeDimension("base.col_time_month")"#),
            granularity: Some("month"),
        },
    ),
    (
        "view time dimension at a granularity",
        Binding {
            node: Node::DateRange("view.col_time", Some("month")),
            member_evaluator: r#"Ref("view.col_time")"#,
            raw_member_evaluator: r#"TimeDimension("view.col_time_month")"#,
            time_dimension_symbol: Some(r#"TimeDimension("view.col_time_month")"#),
            granularity: Some("month"),
        },
    ),
];

#[test]
fn test_binding() {
    let filters = Filters::new("members");
    check_table("binding", BINDING, |_, expected, cells| {
        let FilterItem::Item(filter) = filters.build(&expected.node) else {
            unreachable!()
        };
        let member = filter.member_evaluator();
        let raw = filter.raw_member_evaluator();
        cells.eq(
            "raw_member_evaluator_ref is raw_member_evaluator",
            Rc::ptr_eq(filter.raw_member_evaluator_ref(), &raw),
            true,
        );
        cells.eq(
            "resolve_base_symbol of raw",
            sym(&resolve_base_symbol(&raw)),
            sym(&member),
        );
        cells.eq("member_id", filter.member_id(), member.id().clone());
        cells.eq("member_name", filter.member_name(), member.full_name());
        let time_dimension = filter.time_dimension_symbol();
        cells.eq(
            "member_evaluator",
            sym(&member),
            expected.member_evaluator.to_string(),
        );
        cells.eq(
            "raw_member_evaluator",
            sym(&raw),
            expected.raw_member_evaluator.to_string(),
        );
        cells.eq(
            "time_dimension_symbol",
            time_dimension.as_ref().map(sym),
            expected.time_dimension_symbol.map(str::to_string),
        );
        cells.eq(
            "granularity",
            time_dimension.and_then(|td| td.as_time_dimension().unwrap().granularity().clone()),
            expected.granularity.map(str::to_string),
        );
    });
}

/// What `resolve_base_symbol` returns for a symbol: a time dimension becomes
/// its base, anything else stays.
const RESOLVE_BASE_SYMBOL: &[(&str, &str)] = &[
    ("base.col", r#"Dimension("base.col")"#),
    ("view.col", r#"Ref("view.col")"#),
    ("base.col_time.month", r#"Dimension("base.col_time")"#),
    ("view.col_time.month", r#"Ref("view.col_time")"#),
    ("base.count", r#"Measure("base.count")"#),
    (
        "base.segment_cube_ref",
        r#"MemberExpression("base.segment_cube_ref")"#,
    ),
];

#[test]
fn test_resolve_base_symbol() {
    let filters = Filters::new("members");
    check_table(
        "resolve_base_symbol",
        RESOLVE_BASE_SYMBOL,
        |member, expected, cells| {
            cells.eq(
                "base",
                sym(&resolve_base_symbol(&filters.member(member))),
                expected.to_string(),
            );
        },
    );
}

/// Whether two filters are the same. `FilterItem`'s own `==` does not compare
/// the member of a filter; `eq_with_member` does, by `member_id`.
struct Same {
    left: Node,
    right: Node,
    eq_with_member: bool,
    partial_eq: bool,
}

const SAME: &[(&str, Same)] = &[
    (
        "same filter",
        Same {
            left: eq("base.col"),
            right: eq("base.col"),
            eq_with_member: true,
            partial_eq: true,
        },
    ),
    (
        "another member",
        Same {
            left: eq("base.col"),
            right: eq("base.proxy"),
            eq_with_member: false,
            partial_eq: true,
        },
    ),
    (
        "the member through a view",
        Same {
            left: eq("base.col"),
            right: eq("view.col"),
            eq_with_member: false,
            partial_eq: true,
        },
    ),
    (
        "another value",
        Same {
            left: eq("base.col"),
            right: Node::Filter("base.col", FilterOperator::Equal, &["b"]),
            eq_with_member: false,
            partial_eq: false,
        },
    ),
    (
        "another operator",
        Same {
            left: eq("base.col"),
            right: Node::Filter("base.col", FilterOperator::NotEqual, &["a"]),
            eq_with_member: false,
            partial_eq: false,
        },
    ),
    (
        "time dimension at another granularity",
        Same {
            left: Node::DateRange("base.col_time", Some("day")),
            right: Node::DateRange("base.col_time", Some("month")),
            eq_with_member: true,
            partial_eq: true,
        },
    ),
    (
        "time dimension and its base",
        Same {
            left: Node::DateRange("base.col_time", None),
            right: Node::Filter("base.col_time", FilterOperator::InDateRange, DATE_RANGE),
            eq_with_member: true,
            partial_eq: true,
        },
    ),
    (
        "same group",
        Same {
            left: Node::And(&[eq("base.col"), eq("base.proxy")]),
            right: Node::And(&[eq("base.col"), eq("base.proxy")]),
            eq_with_member: true,
            partial_eq: true,
        },
    ),
    (
        "group in another order",
        Same {
            left: Node::And(&[eq("base.col"), eq("base.proxy")]),
            right: Node::And(&[eq("base.proxy"), eq("base.col")]),
            eq_with_member: false,
            partial_eq: true,
        },
    ),
    (
        "and and or",
        Same {
            left: Node::And(&[eq("base.col"), eq("base.proxy")]),
            right: Node::Or(&[eq("base.col"), eq("base.proxy")]),
            eq_with_member: false,
            partial_eq: false,
        },
    ),
    (
        "same segment",
        Same {
            left: Node::Segment("base.segment_cube_ref"),
            right: Node::Segment("base.segment_cube_ref"),
            eq_with_member: true,
            partial_eq: true,
        },
    ),
    (
        "segment and a filter on it",
        Same {
            left: Node::Segment("base.segment_cube_ref"),
            right: Node::Filter("base.segment_cube_ref", FilterOperator::Equal, &["true"]),
            eq_with_member: false,
            partial_eq: false,
        },
    ),
    (
        "segment and an expression of the same name",
        Same {
            left: Node::Segment("base.segment_cube_ref"),
            right: Node::Expression {
                cube: "base",
                name: "segment_cube_ref",
                sql: "{CUBE}.col IS NOT NULL",
            },
            eq_with_member: false,
            partial_eq: false,
        },
    ),
];

#[test]
fn test_same() {
    let filters = Filters::new("members");
    check_table("same", SAME, |_, expected, cells| {
        let left = filters.build(&expected.left);
        let right = filters.build(&expected.right);
        cells.eq(
            "eq_with_member",
            tree_ops::eq_with_member(&left, &right),
            expected.eq_with_member,
        );
        cells.eq("==", left == right, expected.partial_eq);
    });
}

/// Whether a list holds a filter, as multi-stage planning asks of the
/// filters it narrowed. Only the list's own items count, not their children.
const LIST: &[Node] = &[
    eq("base.col"),
    Node::Or(&[eq("base.col"), eq("base.proxy")]),
];

const CONTAINS_WITH_MEMBER: &[(&str, (Node, bool))] = &[
    ("an item of the list", (eq("base.col"), true)),
    ("the same member through a view", (eq("view.col"), false)),
    ("a child of an item", (eq("base.proxy"), false)),
    (
        "a group of the list",
        (Node::Or(&[eq("base.col"), eq("base.proxy")]), true),
    ),
    (
        "the group in another order",
        (Node::Or(&[eq("base.proxy"), eq("base.col")]), false),
    ),
];

#[test]
fn test_contains_with_member() {
    let filters = Filters::new("members");
    let list = filters.build_all(LIST);
    check_table(
        "contains_with_member",
        CONTAINS_WITH_MEMBER,
        |_, (node, expected), cells| {
            cells.eq(
                "contains_with_member",
                tree_ops::contains_with_member(&list, &filters.build(node)),
                *expected,
            );
        },
    );
}

/// The names a segment answers to in `matches_member_name`, out of
/// `SEGMENT_NAMES`.
const SEGMENT_NAMES: &[&str] = &[
    "base.segment_cube_ref",
    "base.segment_proxy",
    "base.segment_of_segment",
    "base.cube_ref",
    "view.segment_cube_ref",
    "view.segment_proxy",
    "view_of_view.segment_cube_ref",
    "expr:base.segment_cube_ref",
];

struct Segment {
    node: Node,
    is_member_expression: bool,
    matches_member_name: &'static [&'static str],
}

const SEGMENTS: &[(&str, Segment)] = &[
    (
        "segment",
        Segment {
            node: Node::Segment("base.segment_cube_ref"),
            is_member_expression: false,
            matches_member_name: &["base.segment_cube_ref"],
        },
    ),
    (
        "segment over a dimension",
        Segment {
            node: Node::Segment("base.segment_proxy"),
            is_member_expression: false,
            matches_member_name: &["base.segment_proxy"],
        },
    ),
    (
        "segment over a segment",
        Segment {
            node: Node::Segment("base.segment_of_segment"),
            is_member_expression: false,
            matches_member_name: &["base.segment_cube_ref", "base.segment_of_segment"],
        },
    ),
    (
        "view segment",
        Segment {
            node: Node::Segment("view.segment_cube_ref"),
            is_member_expression: false,
            matches_member_name: &["base.segment_cube_ref", "view.segment_cube_ref"],
        },
    ),
    (
        "view segment over a dimension",
        Segment {
            node: Node::Segment("view.segment_proxy"),
            is_member_expression: false,
            matches_member_name: &["base.segment_proxy", "view.segment_proxy"],
        },
    ),
    (
        "segment of a view over a view",
        Segment {
            node: Node::Segment("view_of_view.segment_cube_ref"),
            is_member_expression: false,
            matches_member_name: &[
                "base.segment_cube_ref",
                "view.segment_cube_ref",
                "view_of_view.segment_cube_ref",
            ],
        },
    ),
    (
        "expression",
        Segment {
            node: Node::Expression {
                cube: "base",
                name: "segment_cube_ref",
                sql: "{CUBE}.col IS NOT NULL",
            },
            is_member_expression: true,
            matches_member_name: &[],
        },
    ),
];

#[test]
fn test_segments() {
    let filters = Filters::new("members");
    check_table("segments", SEGMENTS, |_, expected, cells| {
        let FilterItem::Segment(segment) = filters.build(&expected.node) else {
            unreachable!()
        };
        cells.eq(
            "is_member_expression",
            segment.is_member_expression(),
            expected.is_member_expression,
        );
        cells.eq(
            "matches_member_name",
            SEGMENT_NAMES
                .iter()
                .copied()
                .filter(|name| segment.matches_member_name(name))
                .collect::<Vec<_>>(),
            expected.matches_member_name.to_vec(),
        );
    });
}
