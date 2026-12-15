//! The filter tree and its traversals. Symbol transforms rewrite a query's
//! filters through `map_symbols`, collectors walk them through
//! `visit_symbols` and `all_member_evaluators`, and FILTER_PARAMS reads the
//! whole query filter as one item.

use super::{eq, item_shape, shape, Filters, Node};
use crate::planner::filter::{map_filter, map_filter_items, Filter, FilterItem, FilterOperator};
use crate::planner::MemberSymbol;
use crate::tests::contract::symbols::sym;
use crate::tests::contract::table::check_table;
use cubenativeutils::CubeError;
use std::cell::RefCell;
use std::rc::Rc;

const SEGMENT: Node = Node::Segment("base.segment");
const EXPRESSION: Node = Node::Expression {
    cube: "base",
    name: "expression",
    sql: "{base.col} = 'a'",
};

fn handed_to_map_symbols(item: &FilterItem) -> Vec<String> {
    let seen = RefCell::new(vec![]);
    item.map_symbols(&|symbol: &Rc<MemberSymbol>| {
        seen.borrow_mut().push(sym(symbol));
        Ok(symbol.clone())
    })
    .unwrap();
    seen.into_inner()
}

fn handed_to_visit_symbols(item: &FilterItem) -> Vec<String> {
    let mut seen = vec![];
    item.visit_symbols(&mut |symbol| {
        seen.push(sym(symbol));
        Ok(())
    })
    .unwrap();
    seen
}

fn syms(symbols: &[Rc<MemberSymbol>]) -> Vec<String> {
    symbols.iter().map(sym).collect()
}

/// Which symbol a traversal hands over for one leaf. `map_symbols` and
/// `visit_symbols` hand over the symbol `map_symbols` replaces;
/// `all_member_evaluators` the member the filter binds to.
struct Leaf {
    node: Node,
    replaced: &'static str,
    all_member_evaluators: &'static str,
}

const LEAVES: &[(&str, Leaf)] = &[
    (
        "dimension",
        Leaf {
            node: eq("base.col"),
            replaced: r#"Dimension("base.col")"#,
            all_member_evaluators: r#"Dimension("base.col")"#,
        },
    ),
    (
        "view member",
        Leaf {
            node: eq("view.col"),
            replaced: r#"Ref("view.col")"#,
            all_member_evaluators: r#"Ref("view.col")"#,
        },
    ),
    (
        "measure",
        Leaf {
            node: Node::Filter("base.count", FilterOperator::Gt, &["1"]),
            replaced: r#"Measure("base.count")"#,
            all_member_evaluators: r#"Measure("base.count")"#,
        },
    ),
    (
        "date range without granularity",
        Leaf {
            node: Node::DateRange("base.col_time", None),
            replaced: r#"TimeDimension("base.col_time_day")"#,
            all_member_evaluators: r#"Dimension("base.col_time")"#,
        },
    ),
    (
        "date range at a granularity",
        Leaf {
            node: Node::DateRange("base.col_time", Some("day")),
            replaced: r#"TimeDimension("base.col_time_day")"#,
            all_member_evaluators: r#"Dimension("base.col_time")"#,
        },
    ),
    (
        "filter on a segment",
        Leaf {
            node: Node::Filter("base.segment", FilterOperator::Equal, &["true"]),
            replaced: r#"MemberExpression("base.segment")"#,
            all_member_evaluators: r#"MemberExpression("base.segment")"#,
        },
    ),
    (
        "segment",
        Leaf {
            node: SEGMENT,
            replaced: r#"MemberExpression("base.segment")"#,
            all_member_evaluators: r#"MemberExpression("base.segment")"#,
        },
    ),
    (
        "expression segment",
        Leaf {
            node: EXPRESSION,
            replaced: r#"MemberExpression("expr:base.expression")"#,
            all_member_evaluators: r#"MemberExpression("expr:base.expression")"#,
        },
    ),
];

#[test]
fn test_leaves() {
    let filters = Filters::new("tree");
    check_table("leaves", LEAVES, |_, expected, cells| {
        let item = filters.build(&expected.node);
        let replaced = handed_to_map_symbols(&item);
        assert_eq!(handed_to_visit_symbols(&item), replaced);
        cells.eq("replaced", replaced, vec![expected.replaced.to_string()]);
        cells.eq(
            "all_member_evaluators",
            syms(&item.all_member_evaluators()),
            vec![expected.all_member_evaluators.to_string()],
        );
    });
}

/// A nested tree with every kind of leaf, in the order its items are written.
const NESTED: &[Node] = &[
    Node::And(&[eq("base.col"), Node::Or(&[eq("view.col"), SEGMENT])]),
    Node::DateRange("base.col_time", Some("day")),
    EXPRESSION,
];

/// The order each traversal walks `NESTED` in.
const ORDER: &[(&str, &[&str])] = &[
    (
        "map_symbols",
        &[
            r#"Dimension("base.col")"#,
            r#"Ref("view.col")"#,
            r#"MemberExpression("base.segment")"#,
            r#"TimeDimension("base.col_time_day")"#,
            r#"MemberExpression("expr:base.expression")"#,
        ],
    ),
    (
        "visit_symbols",
        &[
            r#"Dimension("base.col")"#,
            r#"Ref("view.col")"#,
            r#"MemberExpression("base.segment")"#,
            r#"TimeDimension("base.col_time_day")"#,
            r#"MemberExpression("expr:base.expression")"#,
        ],
    ),
    (
        "all_member_evaluators",
        &[
            r#"Dimension("base.col")"#,
            r#"Ref("view.col")"#,
            r#"MemberExpression("base.segment")"#,
            r#"Dimension("base.col_time")"#,
            r#"MemberExpression("expr:base.expression")"#,
        ],
    ),
    // Appends to what the caller already collected.
    (
        "find_all_member_evaluators",
        &[
            r#"Measure("base.count")"#,
            r#"Dimension("base.col")"#,
            r#"Ref("view.col")"#,
            r#"MemberExpression("base.segment")"#,
            r#"Dimension("base.col_time")"#,
            r#"MemberExpression("expr:base.expression")"#,
        ],
    ),
];

#[test]
fn test_order() {
    let filters = Filters::new("tree");
    let filter = Filter {
        items: filters.build_all(NESTED),
    };
    check_table("order", ORDER, |traversal, expected, cells| {
        let order = match traversal {
            "map_symbols" => filter
                .items
                .iter()
                .flat_map(handed_to_map_symbols)
                .collect(),
            "visit_symbols" => filter
                .items
                .iter()
                .flat_map(handed_to_visit_symbols)
                .collect(),
            "all_member_evaluators" => syms(&filter.all_member_evaluators()),
            "find_all_member_evaluators" => {
                let mut collected = vec![filters.member("base.count")];
                for item in filter.items.iter() {
                    item.find_all_member_evaluators(&mut collected);
                }
                syms(&collected)
            }
            _ => unreachable!(),
        };
        cells.eq(
            "order",
            order,
            expected.iter().map(|s| s.to_string()).collect(),
        );
    });
}

/// What each entry point returns for `NESTED` when `base.col` is replaced by
/// `base.other_col` and every other symbol is kept.
const MAPPED: &[(&str, Option<&str>)] = &[
    (
        "Filter::map_symbols",
        Some("[and(base.other_col, or(view.col, segment(base.segment))), base.col_time_day, segment(expr:base.expression)]"),
    ),
    (
        "FilterItem::map_symbols",
        Some("[and(base.other_col, or(view.col, segment(base.segment))), base.col_time_day, segment(expr:base.expression)]"),
    ),
    (
        "map_filter_items",
        Some("[and(base.other_col, or(view.col, segment(base.segment))), base.col_time_day, segment(expr:base.expression)]"),
    ),
    (
        "map_filter",
        Some("[and(base.other_col, or(view.col, segment(base.segment))), base.col_time_day, segment(expr:base.expression)]"),
    ),
    ("map_filter over no filter", None),
];

#[test]
fn test_mapped() {
    let filters = Filters::new("tree");
    let items = filters.build_all(NESTED);
    let other_col = filters.member("base.other_col");
    let replace = |symbol: &Rc<MemberSymbol>| -> Result<Rc<MemberSymbol>, CubeError> {
        Ok(if symbol.full_name() == "base.col" {
            other_col.clone()
        } else {
            symbol.clone()
        })
    };
    let filter = Filter {
        items: items.clone(),
    };
    check_table("mapped", MAPPED, |entry_point, expected, cells| {
        let mapped = match entry_point {
            "Filter::map_symbols" => Some(filter.map_symbols(&replace).unwrap().items),
            "FilterItem::map_symbols" => Some(
                items
                    .iter()
                    .map(|item| item.map_symbols(&replace).unwrap())
                    .collect(),
            ),
            "map_filter_items" => Some(map_filter_items(&items, &replace).unwrap()),
            "map_filter" => map_filter(Some(filter.clone()), &replace)
                .unwrap()
                .map(|filter| filter.items),
            "map_filter over no filter" => map_filter(None, &replace)
                .unwrap()
                .map(|filter| filter.items),
            _ => unreachable!(),
        };
        cells.eq(
            "shape",
            mapped.as_deref().map(shape),
            expected.map(str::to_string),
        );
    });
}

/// What a replaced leaf keeps: the replacement takes the leaf's slot, and the
/// operator and values stay.
struct Replaced {
    node: Node,
    replacement: &'static str,
    member: &'static str,
    operator: Option<FilterOperator>,
    values: &'static [&'static str],
}

const REPLACED: &[(&str, Replaced)] = &[
    (
        "dimension",
        Replaced {
            node: Node::Filter("base.col", FilterOperator::In, &["a", "b"]),
            replacement: "base.other_col",
            member: r#"Dimension("base.other_col")"#,
            operator: Some(FilterOperator::In),
            values: &["a", "b"],
        },
    ),
    (
        "date range at a granularity",
        Replaced {
            node: Node::DateRange("base.col_time", Some("day")),
            replacement: "base.col_time.month",
            member: r#"TimeDimension("base.col_time_month")"#,
            operator: Some(FilterOperator::InDateRange),
            values: &["2024-01-01", "2024-12-31"],
        },
    ),
    (
        "segment",
        Replaced {
            node: SEGMENT,
            replacement: "base.other_col",
            member: r#"Dimension("base.other_col")"#,
            operator: None,
            values: &[],
        },
    ),
];

#[test]
fn test_replaced() {
    let filters = Filters::new("tree");
    check_table("replaced", REPLACED, |_, expected, cells| {
        let replacement = filters.member(expected.replacement);
        let mapped = filters
            .build(&expected.node)
            .map_symbols(&|_| Ok(replacement.clone()))
            .unwrap();
        let (member, operator, values) = match &mapped {
            FilterItem::Item(filter) => (
                filter.raw_member_evaluator(),
                Some(filter.filter_operator().clone()),
                filter
                    .values()
                    .iter()
                    .filter_map(|value| value.to_param_string())
                    .collect(),
            ),
            FilterItem::Segment(segment) => (segment.member_evaluator(), None, vec![]),
            FilterItem::Group(_) => unreachable!(),
        };
        cells.eq("member", sym(&member), expected.member.to_string());
        cells.eq("operator", operator, expected.operator.clone());
        cells.eq(
            "values",
            values,
            expected.values.iter().map(|s| s.to_string()).collect(),
        );
    });
}

/// The query filter collapsed into one item, as FILTER_PARAMS reads it.
const TO_FILTER_ITEM: &[(&str, (&[Node], Option<&str>))] = &[
    ("no filters", (&[], None)),
    ("one filter", (&[eq("base.col")], Some("base.col"))),
    (
        "one group",
        (
            &[Node::Or(&[eq("base.col"), eq("base.other_col")])],
            Some("or(base.col, base.other_col)"),
        ),
    ),
    (
        "several filters",
        (
            &[eq("base.col"), SEGMENT],
            Some("and(base.col, segment(base.segment))"),
        ),
    ),
];

#[test]
fn test_to_filter_item() {
    let filters = Filters::new("tree");
    check_table(
        "to_filter_item",
        TO_FILTER_ITEM,
        |_, (nodes, expected), cells| {
            let filter = Filter {
                items: filters.build_all(nodes),
            };
            cells.eq(
                "item",
                filter.to_filter_item().as_ref().map(item_shape),
                expected.map(str::to_string),
            );
        },
    );
}
