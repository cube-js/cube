//! Pruning a filter tree down to some members, and reading what it allows.

use super::{eq, item_shape, shape, Filters, Node};
use crate::planner::filter::{
    allowed_values, standalone_predicates, tree_ops, FilterItem, FilterOperator,
};
use crate::planner::{MemberId, QueryProperties};
use crate::tests::contract::table::check_table;

const SEGMENT_CUBE_REF: Node = Node::Segment("base.segment_cube_ref");
const SEGMENT_OVER_COL: Node = Node::Segment("base.segment_over_col");

fn ids(filters: &Filters, members: &[&str]) -> Vec<MemberId> {
    members
        .iter()
        .map(|member| filters.member(member).id().clone())
        .collect()
}

/// What `exclude_members` and `keep_only_members` leave of the filters. A
/// dropped leaf counts as true, so an AND loses it and an OR holding it goes.
struct Prune {
    filters: &'static [Node],
    listed: &'static [&'static str],
    exclude_members: &'static str,
    keep_only_members: &'static str,
}

const PRUNE: &[(&str, Prune)] = &[
    (
        "listed directly",
        Prune {
            filters: &[eq("base.col"), eq("base.other_col")],
            listed: &["base.col"],
            exclude_members: "[base.other_col]",
            keep_only_members: "[base.col]",
        },
    ),
    (
        "listed through a view",
        Prune {
            filters: &[eq("view.col"), eq("view.other_col")],
            listed: &["base.col"],
            exclude_members: "[view.other_col]",
            keep_only_members: "[view.col]",
        },
    ),
    (
        "view member listed",
        Prune {
            filters: &[eq("base.col")],
            listed: &["view.col"],
            exclude_members: "[base.col]",
            keep_only_members: "[]",
        },
    ),
    (
        "behind a proxy",
        Prune {
            filters: &[eq("base.proxy")],
            listed: &["base.col"],
            exclude_members: "[]",
            keep_only_members: "[base.proxy]",
        },
    ),
    (
        "time dimension at a granularity",
        Prune {
            filters: &[Node::DateRange("base.col_time", Some("day"))],
            listed: &["base.col_time"],
            exclude_members: "[]",
            keep_only_members: "[base.col_time_day]",
        },
    ),
    (
        "measure",
        Prune {
            filters: &[Node::Filter("base.count", FilterOperator::Gt, &["1"])],
            listed: &["base.count"],
            exclude_members: "[]",
            keep_only_members: "[base.count]",
        },
    ),
    (
        "segment over the member",
        Prune {
            filters: &[SEGMENT_OVER_COL],
            listed: &["base.col"],
            exclude_members: "[segment(base.segment_over_col)]",
            keep_only_members: "[]",
        },
    ),
    (
        "segment through a view",
        Prune {
            filters: &[Node::Segment("view.segment_over_col")],
            listed: &["base.segment_over_col"],
            exclude_members: "[]",
            keep_only_members: "[segment(view.segment_over_col)]",
        },
    ),
    (
        "expression over the member",
        Prune {
            filters: &[Node::Expression {
                cube: "base",
                name: "reads_col",
                sql: "{base.col} = 'a'",
            }],
            listed: &["base.col"],
            exclude_members: "[]",
            keep_only_members: "[segment(expr:base.reads_col)]",
        },
    ),
    (
        "expression over the member through a view",
        Prune {
            filters: &[Node::Expression {
                cube: "view",
                name: "reads_col",
                sql: "{view.col} = 'a'",
            }],
            listed: &["base.col"],
            exclude_members: "[]",
            keep_only_members: "[segment(expr:view.reads_col)]",
        },
    ),
    (
        "expression over a listed and an unlisted member",
        Prune {
            filters: &[Node::Expression {
                cube: "base",
                name: "reads_both",
                sql: "{base.col} = {base.other_col}",
            }],
            listed: &["base.col"],
            exclude_members: "[segment(expr:base.reads_both)]",
            keep_only_members: "[]",
        },
    ),
    (
        "expression over a cube column",
        Prune {
            filters: &[Node::Expression {
                cube: "base",
                name: "reads_column",
                sql: "{CUBE}.col = 'a'",
            }],
            listed: &["base.col"],
            exclude_members: "[segment(expr:base.reads_column)]",
            keep_only_members: "[]",
        },
    ),
    (
        "nested groups",
        Prune {
            filters: &[
                Node::And(&[
                    eq("base.other_col"),
                    Node::Or(&[eq("base.col"), SEGMENT_CUBE_REF]),
                ]),
                Node::Or(&[
                    Node::And(&[eq("base.col"), eq("base.other_col")]),
                    SEGMENT_CUBE_REF,
                ]),
            ],
            listed: &["base.col"],
            exclude_members:
                "[and(base.other_col), or(and(base.other_col), segment(base.segment_cube_ref))]",
            keep_only_members: "[]",
        },
    ),
];

#[test]
fn test_prune() {
    let filters = Filters::new("pruning");
    check_table("prune", PRUNE, |_, expected, cells| {
        let items = filters.build_all(expected.filters);
        let listed = ids(&filters, expected.listed);
        cells.eq(
            "exclude_members",
            shape(&tree_ops::exclude_members(&listed, &items)),
            expected.exclude_members.to_string(),
        );
        cells.eq(
            "keep_only_members",
            shape(&tree_ops::keep_only_members(&listed, &items)),
            expected.keep_only_members.to_string(),
        );
    });
}

fn query_with_dimension_filters(filters: &Filters, items: Vec<FilterItem>) -> QueryProperties {
    let mut query = filters.query("measures: [base.count]");
    query.add_dimension_filters(items);
    query
}

/// Dropping the filters of one member, by the two implementations side by
/// side on the same dimension filters: `tree_ops` and `QueryProperties`.
struct DropOne {
    filters: &'static [Node],
    member: &'static str,
    exclude_members: &'static str,
    remove_filter_for_member: &'static str,
    has_filter_for_member: bool,
    has_filters_for_member: bool,
}

const DROP_ONE: &[(&str, DropOne)] = &[
    (
        "listed directly",
        DropOne {
            filters: &[eq("base.col"), eq("base.other_col")],
            member: "base.col",
            exclude_members: "[base.other_col]",
            remove_filter_for_member: "[base.other_col]",
            has_filter_for_member: true,
            has_filters_for_member: true,
        },
    ),
    (
        "the member queried through a view",
        DropOne {
            filters: &[eq("view.col"), eq("view.other_col")],
            member: "base.col",
            exclude_members: "[view.other_col]",
            remove_filter_for_member: "[view.col, view.other_col]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
    (
        "the view member itself",
        DropOne {
            filters: &[eq("view.col"), eq("view.other_col")],
            member: "view.col",
            exclude_members: "[view.other_col]",
            remove_filter_for_member: "[view.other_col]",
            has_filter_for_member: true,
            has_filters_for_member: true,
        },
    ),
    (
        "behind a proxy",
        DropOne {
            filters: &[eq("base.proxy")],
            member: "base.col",
            exclude_members: "[]",
            remove_filter_for_member: "[base.proxy]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
    (
        "time dimension at a granularity",
        DropOne {
            filters: &[Node::DateRange("base.col_time", Some("day"))],
            member: "base.col_time",
            exclude_members: "[]",
            remove_filter_for_member: "[]",
            has_filter_for_member: true,
            has_filters_for_member: true,
        },
    ),
    (
        "in an or",
        DropOne {
            filters: &[Node::Or(&[eq("base.col"), eq("base.other_col")])],
            member: "base.col",
            exclude_members: "[]",
            remove_filter_for_member: "[]",
            has_filter_for_member: true,
            has_filters_for_member: true,
        },
    ),
    (
        "segment inside an and",
        DropOne {
            filters: &[Node::And(&[eq("base.other_col"), SEGMENT_CUBE_REF])],
            member: "base.col",
            exclude_members: "[and(base.other_col, segment(base.segment_cube_ref))]",
            remove_filter_for_member: "[and(base.other_col)]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
    (
        "segment inside an or",
        DropOne {
            filters: &[Node::Or(&[eq("base.other_col"), SEGMENT_CUBE_REF])],
            member: "base.col",
            exclude_members: "[or(base.other_col, segment(base.segment_cube_ref))]",
            remove_filter_for_member: "[]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
    (
        "segment over the member inside an and",
        DropOne {
            filters: &[Node::And(&[eq("base.other_col"), SEGMENT_OVER_COL])],
            member: "base.col",
            exclude_members: "[and(base.other_col, segment(base.segment_over_col))]",
            remove_filter_for_member: "[and(base.other_col)]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
    (
        "the segment itself inside an and",
        DropOne {
            filters: &[Node::And(&[eq("base.other_col"), SEGMENT_OVER_COL])],
            member: "base.segment_over_col",
            exclude_members: "[and(base.other_col)]",
            remove_filter_for_member: "[and(base.other_col)]",
            has_filter_for_member: false,
            has_filters_for_member: false,
        },
    ),
];

#[test]
fn test_drop_one() {
    let filters = Filters::new("pruning");
    check_table("drop one", DROP_ONE, |_, expected, cells| {
        let items = filters.build_all(expected.filters);
        let member = filters.member(expected.member).id().clone();
        let mut query = query_with_dimension_filters(&filters, items.clone());
        cells.eq(
            "exclude_members",
            shape(&tree_ops::exclude_members(
                std::slice::from_ref(&member),
                &items,
            )),
            expected.exclude_members.to_string(),
        );
        cells.eq(
            "has_filter_for_member",
            tree_ops::has_filter_for_member(&member, &items),
            expected.has_filter_for_member,
        );
        cells.eq(
            "has_filters_for_member",
            query.has_filters_for_member(&member),
            expected.has_filters_for_member,
        );
        query.remove_filter_for_member(&member);
        cells.eq(
            "remove_filter_for_member",
            shape(query.dimensions_filters()),
            expected.remove_filter_for_member.to_string(),
        );
    });
}

/// Which filter lists of a query the `QueryProperties` methods prune.
const QUERY: &str = r#"
measures: [base.count]
filters:
  - member: base.col
    operator: equals
    values: [a]
  - member: base.count
    operator: gt
    values: ["1"]
time_dimensions:
  - dimension: base.col_time
    dateRange: ["2024-01-01", "2024-12-31"]
segments: [base.segment_over_col]
"#;

enum Method {
    RemoveFilterForMember,
    RemoveFiltersForMembers,
    KeepOnlyFiltersForMembers,
}

struct Lists {
    method: Method,
    members: &'static [&'static str],
    dimensions_filters: &'static str,
    time_dimensions_filters: &'static str,
    measures_filters: &'static str,
    segments: &'static str,
}

const REMOVE_NOTHING: Lists = Lists {
    method: Method::RemoveFiltersForMembers,
    members: &[],
    dimensions_filters: "[base.col]",
    time_dimensions_filters: "[base.col_time_day]",
    measures_filters: "[base.count]",
    segments: "[segment(base.segment_over_col)]",
};

const KEEP_NOTHING: Lists = Lists {
    method: Method::KeepOnlyFiltersForMembers,
    members: &[],
    dimensions_filters: "[]",
    time_dimensions_filters: "[]",
    measures_filters: "[]",
    segments: "[]",
};

const LISTS: &[(&str, Lists)] = &[
    ("remove nothing", REMOVE_NOTHING),
    ("keep nothing", KEEP_NOTHING),
    (
        "remove_filter_for_member of a dimension",
        Lists {
            method: Method::RemoveFilterForMember,
            members: &["base.col"],
            dimensions_filters: "[]",
            ..REMOVE_NOTHING
        },
    ),
    (
        "remove_filter_for_member of a time dimension",
        Lists {
            method: Method::RemoveFilterForMember,
            members: &["base.col_time"],
            time_dimensions_filters: "[]",
            ..REMOVE_NOTHING
        },
    ),
    (
        "remove_filter_for_member of a measure",
        Lists {
            method: Method::RemoveFilterForMember,
            members: &["base.count"],
            measures_filters: "[]",
            ..REMOVE_NOTHING
        },
    ),
    (
        "remove_filter_for_member of a segment",
        Lists {
            method: Method::RemoveFilterForMember,
            members: &["base.segment_over_col"],
            ..REMOVE_NOTHING
        },
    ),
    (
        "remove_filters_for_members of every kind",
        Lists {
            members: &["base.col", "base.col_time", "base.count"],
            dimensions_filters: "[]",
            time_dimensions_filters: "[]",
            measures_filters: "[]",
            ..REMOVE_NOTHING
        },
    ),
    (
        "remove_filters_for_members of a segment",
        Lists {
            members: &["base.segment_over_col"],
            segments: "[]",
            ..REMOVE_NOTHING
        },
    ),
    (
        "keep_only_filters_for_members of a dimension",
        Lists {
            members: &["base.col"],
            dimensions_filters: "[base.col]",
            ..KEEP_NOTHING
        },
    ),
    (
        "keep_only_filters_for_members of a segment",
        Lists {
            members: &["base.segment_over_col"],
            segments: "[segment(base.segment_over_col)]",
            ..KEEP_NOTHING
        },
    ),
];

#[test]
fn test_lists() {
    let filters = Filters::new("pruning");
    check_table("lists", LISTS, |_, expected, cells| {
        let mut query = filters.query(QUERY);
        let members = ids(&filters, expected.members);
        match expected.method {
            Method::RemoveFilterForMember => query.remove_filter_for_member(&members[0]),
            Method::RemoveFiltersForMembers => query.remove_filters_for_members(&members),
            Method::KeepOnlyFiltersForMembers => query.keep_only_filters_for_members(&members),
        }
        cells.eq(
            "dimensions_filters",
            shape(query.dimensions_filters()),
            expected.dimensions_filters.to_string(),
        );
        cells.eq(
            "time_dimensions_filters",
            shape(query.time_dimensions_filters()),
            expected.time_dimensions_filters.to_string(),
        );
        cells.eq(
            "measures_filters",
            shape(query.measures_filters()),
            expected.measures_filters.to_string(),
        );
        cells.eq(
            "segments",
            shape(query.segments()),
            expected.segments.to_string(),
        );
    });
}

/// The largest part of a filter that reads only the target members, as
/// FILTER_PARAMS and query analysis take it. An AND keeps the children that
/// match; an OR is kept only whole.
struct Subtree {
    filter: Node,
    targets: &'static [&'static str],
    subtree: Option<&'static str>,
}

const SUBTREE: &[(&str, Subtree)] = &[
    (
        "the member",
        Subtree {
            filter: eq("base.col"),
            targets: &["base.col"],
            subtree: Some("base.col"),
        },
    ),
    (
        "absent member",
        Subtree {
            filter: eq("base.other_col"),
            targets: &["base.col"],
            subtree: None,
        },
    ),
    (
        "inside an and",
        Subtree {
            filter: Node::And(&[eq("base.col"), eq("base.other_col")]),
            targets: &["base.col"],
            subtree: Some("base.col"),
        },
    ),
    (
        "two of three inside an and",
        Subtree {
            filter: Node::And(&[
                eq("base.col"),
                eq("base.other_col"),
                Node::DateRange("base.col_time", None),
            ]),
            targets: &["base.col", "base.other_col"],
            subtree: Some("and(base.col, base.other_col)"),
        },
    ),
    (
        "a whole and",
        Subtree {
            filter: Node::And(&[eq("base.col"), eq("base.other_col")]),
            targets: &["base.col", "base.other_col"],
            subtree: Some("and(base.col, base.other_col)"),
        },
    ),
    (
        "inside an or",
        Subtree {
            filter: Node::Or(&[eq("base.col"), eq("base.other_col")]),
            targets: &["base.col"],
            subtree: None,
        },
    ),
    (
        "a whole or",
        Subtree {
            filter: Node::Or(&[eq("base.col"), eq("base.other_col")]),
            targets: &["base.col", "base.other_col"],
            subtree: Some("or(base.col, base.other_col)"),
        },
    ),
    (
        "an or over a partly matching and",
        Subtree {
            filter: Node::Or(&[
                Node::And(&[eq("base.col"), eq("base.other_col")]),
                eq("base.col"),
            ]),
            targets: &["base.col"],
            subtree: None,
        },
    ),
    (
        "beside a segment inside an and",
        Subtree {
            filter: Node::And(&[eq("base.col"), SEGMENT_CUBE_REF]),
            targets: &["base.col"],
            subtree: Some("base.col"),
        },
    ),
    (
        "through a view",
        Subtree {
            filter: eq("view.col"),
            targets: &["base.col"],
            subtree: Some("view.col"),
        },
    ),
    (
        "the view member named",
        Subtree {
            filter: eq("view.col"),
            targets: &["view.col"],
            subtree: None,
        },
    ),
    (
        "behind a proxy",
        Subtree {
            filter: eq("base.proxy"),
            targets: &["base.col"],
            subtree: Some("base.proxy"),
        },
    ),
    (
        "time dimension at a granularity",
        Subtree {
            filter: Node::DateRange("base.col_time", Some("day")),
            targets: &["base.col_time"],
            subtree: Some("base.col_time_day"),
        },
    ),
    (
        "segment",
        Subtree {
            filter: SEGMENT_OVER_COL,
            targets: &["base.segment_over_col"],
            subtree: Some("segment(base.segment_over_col)"),
        },
    ),
    (
        "segment over the member",
        Subtree {
            filter: SEGMENT_OVER_COL,
            targets: &["base.col"],
            subtree: None,
        },
    ),
    (
        "view segment by its cube's name",
        Subtree {
            filter: Node::Segment("view.segment_over_col"),
            targets: &["base.segment_over_col"],
            subtree: Some("segment(view.segment_over_col)"),
        },
    ),
    (
        "expression by its name",
        Subtree {
            filter: Node::Expression {
                cube: "base",
                name: "reads_col",
                sql: "{base.col} = 'a'",
            },
            targets: &["base.col", "expr:base.reads_col", "base.reads_col"],
            subtree: None,
        },
    ),
    (
        "a whole or beside another member",
        Subtree {
            filter: Node::And(&[
                Node::Or(&[eq("base.col"), Node::Segment("view.segment_over_col")]),
                eq("base.other_col"),
            ]),
            targets: &["base.col", "base.segment_over_col"],
            subtree: Some("or(base.col, segment(view.segment_over_col))"),
        },
    ),
    (
        "an or over a wholly matching and",
        Subtree {
            filter: Node::Or(&[
                Node::And(&[eq("base.col"), eq("base.other_col")]),
                eq("base.col"),
            ]),
            targets: &["base.col", "base.other_col"],
            subtree: Some("or(and(base.col, base.other_col), base.col)"),
        },
    ),
    (
        "an or over an empty group",
        Subtree {
            filter: Node::Or(&[eq("base.col"), Node::And(&[])]),
            targets: &["base.col"],
            subtree: None,
        },
    ),
    (
        "an or with an expression",
        Subtree {
            filter: Node::Or(&[
                eq("base.col"),
                Node::Expression {
                    cube: "base",
                    name: "reads_col",
                    sql: "{base.col} = 'a'",
                },
            ]),
            targets: &["base.col", "base.reads_col"],
            subtree: None,
        },
    ),
    (
        "empty group",
        Subtree {
            filter: Node::And(&[]),
            targets: &["base.col"],
            subtree: None,
        },
    ),
];

#[test]
fn test_subtree() {
    let filters = Filters::new("pruning");
    check_table("subtree", SUBTREE, |_, expected, cells| {
        let item = filters.build(&expected.filter);
        let targets = expected
            .targets
            .iter()
            .map(|target| target.to_string())
            .collect::<Vec<_>>();
        let targets = targets.iter().collect::<Vec<_>>();
        cells.eq(
            "subtree",
            item.find_subtree_for_members(&targets)
                .as_ref()
                .map(item_shape),
            expected.subtree.map(str::to_string),
        );
        cells.eq(
            "standalone_predicates cover it",
            standalone_predicates(&[item])
                .iter()
                .any(|predicate| predicate.is_covered_by(&targets)),
            expected.subtree.is_some(),
        );
    });
}

/// The values a single filter allows `base.col`, as case pruning reads them.
/// `get_value_restrictions` answers for the filter's own member,
/// `find_value_restriction` only when the filter's member resolves to `base.col`.
struct Restriction {
    filter: Node,
    get_value_restrictions: Option<&'static [&'static str]>,
    find_value_restriction: Option<&'static [&'static str]>,
}

const UNRESTRICTED: Restriction = Restriction {
    filter: eq("base.col"),
    get_value_restrictions: None,
    find_value_restriction: None,
};

const RESTRICTIONS: &[(&str, Restriction)] = &[
    (
        "equals",
        Restriction {
            get_value_restrictions: Some(&["a"]),
            find_value_restriction: Some(&["a"]),
            ..UNRESTRICTED
        },
    ),
    (
        "equals several",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::Equal, &["a", "b"]),
            get_value_restrictions: Some(&["a", "b"]),
            find_value_restriction: Some(&["a", "b"]),
        },
    ),
    (
        "in",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::In, &["b", "a"]),
            get_value_restrictions: Some(&["b", "a"]),
            find_value_restriction: Some(&["b", "a"]),
        },
    ),
    (
        "equals null",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::Equal, &["NULL"]),
            get_value_restrictions: Some(&[]),
            find_value_restriction: Some(&[]),
        },
    ),
    (
        "in with a null",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::In, &["a", "NULL"]),
            get_value_restrictions: Some(&["a"]),
            find_value_restriction: Some(&["a"]),
        },
    ),
    (
        "not equals",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::NotEqual, &["a"]),
            ..UNRESTRICTED
        },
    ),
    (
        "not in",
        Restriction {
            filter: Node::Filter("base.col", FilterOperator::NotIn, &["a"]),
            ..UNRESTRICTED
        },
    ),
    (
        "another member",
        Restriction {
            filter: eq("base.other_col"),
            get_value_restrictions: Some(&["a"]),
            find_value_restriction: None,
        },
    ),
    (
        "through a view",
        Restriction {
            filter: eq("view.col"),
            get_value_restrictions: Some(&["a"]),
            find_value_restriction: Some(&["a"]),
        },
    ),
    (
        "behind a proxy",
        Restriction {
            filter: eq("base.proxy"),
            get_value_restrictions: Some(&["a"]),
            find_value_restriction: Some(&["a"]),
        },
    ),
];

fn owned(values: Option<&[&str]>) -> Option<Vec<String>> {
    values.map(|values| values.iter().map(|v| v.to_string()).collect())
}

#[test]
fn test_restrictions() {
    let filters = Filters::new("pruning");
    let col = filters.member("base.col");
    check_table("restrictions", RESTRICTIONS, |_, expected, cells| {
        let item = filters.build(&expected.filter);
        let FilterItem::Item(filter) = &item else {
            unreachable!()
        };
        cells.eq(
            "get_value_restrictions",
            filter.get_value_restrictions(),
            owned(expected.get_value_restrictions),
        );
        cells.eq(
            "find_value_restriction",
            item.find_value_restriction(&col),
            owned(expected.find_value_restriction),
        );
        cells.eq(
            "allowed_values",
            allowed_values(&[item]).get(&col).map(<[String]>::to_vec),
            owned(expected.find_value_restriction),
        );
    });
}

/// The values a group allows `base.col`: an AND intersects its children's,
/// an OR unions them.
const GROUP_RESTRICTIONS: &[(&str, (Node, Option<&[&str]>))] = &[
    (
        "and of overlapping lists",
        (
            Node::And(&[
                Node::Filter("base.col", FilterOperator::In, &["a", "b"]),
                Node::Filter("base.col", FilterOperator::In, &["b", "c"]),
            ]),
            Some(&["b"]),
        ),
    ),
    (
        "and of the same values in another order",
        (
            Node::And(&[
                Node::Filter("base.col", FilterOperator::In, &["b", "a"]),
                Node::Filter("base.col", FilterOperator::In, &["a", "b"]),
            ]),
            Some(&["b", "a"]),
        ),
    ),
    (
        "and of disjoint values",
        (
            Node::And(&[
                eq("base.col"),
                Node::Filter("base.col", FilterOperator::Equal, &["b"]),
            ]),
            Some(&[]),
        ),
    ),
    (
        "and with another member",
        (
            Node::And(&[eq("base.col"), eq("base.other_col")]),
            Some(&["a"]),
        ),
    ),
    (
        "and with a segment",
        (Node::And(&[SEGMENT_CUBE_REF, eq("base.col")]), Some(&["a"])),
    ),
    (
        "and without the member",
        (Node::And(&[eq("base.other_col")]), None),
    ),
    (
        "or of values",
        (
            Node::Or(&[
                Node::Filter("base.col", FilterOperator::In, &["c", "a"]),
                Node::Filter("base.col", FilterOperator::Equal, &["b", "a"]),
            ]),
            Some(&["a", "b", "c"]),
        ),
    ),
    (
        "or with an unrestricting branch",
        (
            Node::Or(&[
                eq("base.col"),
                Node::Filter("base.col", FilterOperator::NotEqual, &["b"]),
            ]),
            None,
        ),
    ),
    (
        "or with another member",
        (Node::Or(&[eq("base.col"), eq("base.other_col")]), None),
    ),
    (
        "and of ors",
        (
            Node::And(&[
                Node::Or(&[
                    eq("base.col"),
                    Node::Filter("base.col", FilterOperator::Equal, &["b"]),
                ]),
                Node::Or(&[
                    Node::Filter("base.col", FilterOperator::Equal, &["b"]),
                    Node::Filter("base.col", FilterOperator::Equal, &["c"]),
                ]),
            ]),
            Some(&["b"]),
        ),
    ),
    ("segment", (SEGMENT_CUBE_REF, None)),
    ("empty and", (Node::And(&[]), None)),
    ("empty or", (Node::Or(&[]), None)),
];

#[test]
fn test_group_restrictions() {
    let filters = Filters::new("pruning");
    let col = filters.member("base.col");
    check_table(
        "group restrictions",
        GROUP_RESTRICTIONS,
        |_, (filter, expected), cells| {
            let item = filters.build(filter);
            cells.eq(
                "find_value_restriction",
                item.find_value_restriction(&col),
                owned(*expected),
            );
            cells.eq(
                "allowed_values",
                allowed_values(&[item]).get(&col).map(<[String]>::to_vec),
                owned(*expected),
            );
        },
    );
}
