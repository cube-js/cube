//! What a dimension declares beyond its value: switch values and the cases
//! over them, subquery and masking flags, and the flags of segments compiled
//! into member expressions.

use super::{case_form, owned, strings, sym, syms, Model};
use crate::planner::{Case, MemberExpressionExpression, MemberExpressionSymbol, MemberSymbol};
use crate::tests::contract::table::check_table;
use std::rc::Rc;

/// Values of a switch dimension, and whether it is a calc group: a switch
/// with no column of its own.
struct Switch {
    values: &'static [&'static str],
    is_calc_group: bool,
}

const NOT_A_SWITCH: Switch = Switch {
    values: &[],
    is_calc_group: false,
};

const SWITCHES: &[(&str, Switch)] = &[
    ("base.col", NOT_A_SWITCH),
    ("base.case_plain", NOT_A_SWITCH),
    (
        "base.switch",
        Switch {
            values: &["a", "b", "c"],
            is_calc_group: true,
        },
    ),
    (
        "base.switch_sql",
        Switch {
            values: &["a", "b"],
            is_calc_group: false,
        },
    ),
];

#[test]
fn test_switches() {
    let mut model = Model::new("dimensions");
    check_table("switches", SWITCHES, |member, expected, cells| {
        let dimension = model.member(member).as_dimension().unwrap();
        cells.eq(
            "values",
            dimension.values().to_vec(),
            strings(expected.values),
        );
        cells.eq(
            "is_calc_group",
            dimension.is_calc_group(),
            expected.is_calc_group,
        );
    });
}

/// A member's `case` body. For a switch-style case: the switch member, the
/// branches left after the values the switch cannot take are dropped, and
/// the switch values the `else` branch still covers.
struct CaseAnswers {
    form: Option<&'static str>,
    case_switch_dimension: Option<&'static str>,
    when_values: &'static [&'static str],
    has_else: Option<bool>,
    get_else_values: Option<&'static [&'static str]>,
    is_single_value: bool,
}

const NO_CASE: CaseAnswers = CaseAnswers {
    form: None,
    case_switch_dimension: None,
    when_values: &[],
    has_else: None,
    get_else_values: None,
    is_single_value: false,
};

const OVER_SWITCH: CaseAnswers = CaseAnswers {
    form: Some("case switch"),
    case_switch_dimension: Some(r#"Dimension("base.switch")"#),
    when_values: &["a"],
    has_else: Some(true),
    get_else_values: Some(&["b", "c"]),
    ..NO_CASE
};

const CASES: &[(&str, CaseAnswers)] = &[
    ("base.col", NO_CASE),
    (
        "base.case_plain",
        CaseAnswers {
            form: Some("case"),
            ..NO_CASE
        },
    ),
    ("base.case_switch_partial", OVER_SWITCH),
    (
        "base.case_switch_full",
        CaseAnswers {
            when_values: &["a", "b", "c"],
            has_else: Some(false),
            get_else_values: Some(&[]),
            ..OVER_SWITCH
        },
    ),
    (
        "base.case_switch_unknown_value",
        CaseAnswers {
            when_values: &["a"],
            ..OVER_SWITCH
        },
    ),
    (
        "base.case_switch_one_value",
        CaseAnswers {
            case_switch_dimension: Some(r#"Dimension("base.switch_one_value")"#),
            has_else: Some(false),
            get_else_values: Some(&[]),
            is_single_value: true,
            ..OVER_SWITCH
        },
    ),
    // Over a member that is not a switch, every branch stays.
    (
        "base.case_switch_over_column",
        CaseAnswers {
            case_switch_dimension: Some(r#"Dimension("base.col")"#),
            get_else_values: None,
            ..OVER_SWITCH
        },
    ),
    (
        "base.case_switch_over_expression",
        CaseAnswers {
            case_switch_dimension: None,
            get_else_values: None,
            ..OVER_SWITCH
        },
    ),
    (
        "base.case_switch_over_view_switch",
        CaseAnswers {
            case_switch_dimension: Some(r#"Ref("view.switch")"#),
            ..OVER_SWITCH
        },
    ),
    ("base.case_switch_measure", OVER_SWITCH),
    ("view.case_switch_partial", NO_CASE),
];

#[test]
fn test_cases() {
    let mut model = Model::new("dimensions");
    check_table("cases", CASES, |member, expected, cells| {
        let symbol = model.member(member);
        let case = symbol.case();
        let switch = case.and_then(|c| match c {
            Case::CaseSwitch(s) => Some(s),
            Case::Case(_) | Case::CaseContext(_) => None,
        });
        cells.eq("form", case.map(case_form), expected.form);
        cells.eq(
            "case_switch_dimension",
            case.and_then(|c| c.case_switch_dimension())
                .as_ref()
                .map(sym),
            owned(expected.case_switch_dimension),
        );
        cells.eq(
            "when values",
            switch
                .map(|s| s.items.iter().map(|i| i.value.clone()).collect())
                .unwrap_or_default(),
            strings(expected.when_values),
        );
        cells.eq(
            "has else",
            switch.map(|s| s.else_sql.is_some()),
            expected.has_else,
        );
        cells.eq(
            "get_else_values",
            switch.and_then(|s| s.get_else_values()),
            expected.get_else_values.map(strings),
        );
        cells.eq(
            "is_single_value",
            case.is_some_and(|c| c.is_single_value()),
            expected.is_single_value,
        );
    });
}

/// Whether a dimension is computed by a subquery of its own, and whether
/// the query's filters reach into it.
struct SubQuery {
    is_sub_query: bool,
    propagate_filters_to_sub_query: bool,
}

const SUB_QUERIES: &[(&str, SubQuery)] = &[
    (
        "base.col",
        SubQuery {
            is_sub_query: false,
            propagate_filters_to_sub_query: false,
        },
    ),
    (
        "base.sub_query",
        SubQuery {
            is_sub_query: true,
            propagate_filters_to_sub_query: false,
        },
    ),
    (
        "base.sub_query_propagating",
        SubQuery {
            is_sub_query: true,
            propagate_filters_to_sub_query: true,
        },
    ),
    (
        "base.propagating_without_sub_query",
        SubQuery {
            is_sub_query: false,
            propagate_filters_to_sub_query: true,
        },
    ),
];

#[test]
fn test_sub_queries() {
    let mut model = Model::new("dimensions");
    check_table("sub queries", SUB_QUERIES, |member, expected, cells| {
        let dimension = model.member(member).as_dimension().unwrap();
        cells.eq(
            "is_sub_query",
            dimension.is_sub_query(),
            expected.is_sub_query,
        );
        cells.eq(
            "propagate_filters_to_sub_query",
            dimension.propagate_filters_to_sub_query(),
            expected.propagate_filters_to_sub_query,
        );
    });
}

/// The members a member's mask reads; `None` when the member has no mask.
const MASKS: &[(&str, Option<&[&str]>)] = &[
    ("base.col", None),
    ("base.masked", Some(&[r#"Dimension("base.col_hash")"#])),
    ("base.masked_literal", Some(&[])),
    ("base.masked_measure", Some(&[])),
    // A time dimension is masked by its base's mask.
    (
        "base.masked_time.year",
        Some(&[r#"Dimension("base.col_time_floor")"#]),
    ),
    // A view member carries the mask of the member it re-exports, read in
    // that member's cube.
    ("view.masked", Some(&[r#"Dimension("base.col_hash")"#])),
    ("base.segment", None),
];

#[test]
fn test_masks() {
    let mut model = Model::new("dimensions");
    check_table("masks", MASKS, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq(
            "mask_sql",
            symbol.mask_sql().map(|mask| syms(&mask.get_dependencies())),
            expected.map(strings),
        );
    });
}

/// A member expression as the compiler builds one from a segment, and the
/// forms other layers derive from it.
struct Expression {
    full_name: &'static str,
    is_reference: bool,
    is_segment: bool,
    is_parenthesized: bool,
    definition: Option<&'static str>,
    cube_names_if_dimension_only_expression: Option<&'static [&'static str]>,
}

const SEGMENT: Expression = Expression {
    full_name: "base.segment",
    is_reference: false,
    is_segment: false,
    is_parenthesized: false,
    definition: None,
    cube_names_if_dimension_only_expression: Some(&["base"]),
};

const EXPRESSIONS: &[(&str, Expression)] = &[
    ("base.segment", SEGMENT),
    (
        "base.segment_cube_ref",
        Expression {
            full_name: "base.segment_cube_ref",
            cube_names_if_dimension_only_expression: Some(&[]),
            ..SEGMENT
        },
    ),
    (
        "base.segment_proxy",
        Expression {
            full_name: "base.segment_proxy",
            is_reference: true,
            ..SEGMENT
        },
    ),
    (
        "base.segment_cross_cube",
        Expression {
            full_name: "base.segment_cross_cube",
            cube_names_if_dimension_only_expression: Some(&["base", "other"]),
            ..SEGMENT
        },
    ),
    (
        "base.segment_over_measure",
        Expression {
            full_name: "base.segment_over_measure",
            cube_names_if_dimension_only_expression: None,
            ..SEGMENT
        },
    ),
    (
        "view.segment",
        Expression {
            full_name: "view.segment",
            is_reference: true,
            ..SEGMENT
        },
    ),
    (
        "with_is_segment(base.segment)",
        Expression {
            is_segment: true,
            ..SEGMENT
        },
    ),
    (
        "with_parenthesized(base.segment)",
        Expression {
            is_parenthesized: true,
            ..SEGMENT
        },
    ),
    (
        "patched(base.count)",
        Expression {
            full_name: "expr:base.patched",
            definition: Some(PATCHED_DEFINITION),
            cube_names_if_dimension_only_expression: None,
            ..SEGMENT
        },
    ),
    (
        "with_parenthesized(with_is_segment(patched(base.count)))",
        Expression {
            full_name: "expr:base.patched",
            is_segment: true,
            is_parenthesized: true,
            definition: Some(PATCHED_DEFINITION),
            cube_names_if_dimension_only_expression: None,
            ..SEGMENT
        },
    ),
];

const PATCHED_DEFINITION: &str = "patched definition";

/// A member expression, or a form of one written `form(...)`; forms nest.
fn expression(model: &mut Model, row: &str) -> Rc<MemberExpressionSymbol> {
    let Some((form, inner)) = row.split_once('(') else {
        return model.member(row).as_member_expression().unwrap();
    };
    let inner = inner.strip_suffix(')').unwrap();
    match form {
        "with_is_segment" => expression(model, inner).with_is_segment(),
        "with_parenthesized" => expression(model, inner).with_parenthesized(),
        "patched" => {
            let symbol = model.member(inner);
            MemberExpressionSymbol::try_new(
                symbol.compiled_path().cube().clone(),
                "patched".to_string(),
                MemberExpressionExpression::PatchedSymbol(symbol.clone()),
                Some(PATCHED_DEFINITION.to_string()),
                None,
                symbol.path().clone(),
            )
            .unwrap()
        }
        other => panic!("unknown form {other}"),
    }
}

#[test]
fn test_member_expressions() {
    let mut model = Model::new("dimensions");
    check_table("member expressions", EXPRESSIONS, |row, expected, cells| {
        let expression = expression(&mut model, row);
        let symbol = MemberSymbol::new_member_expression(expression.clone());
        cells.eq(
            "full_name",
            expression.full_name(),
            expected.full_name.to_string(),
        );
        cells.eq(
            "is_reference",
            expression.is_reference(),
            expected.is_reference,
        );
        cells.eq("is_segment", expression.is_segment(), expected.is_segment);
        cells.eq(
            "is_parenthesized",
            expression.is_parenthesized(),
            expected.is_parenthesized,
        );
        cells.eq(
            "definition",
            expression.definition().clone(),
            owned(expected.definition),
        );
        let cube_names = expression
            .clone()
            .cube_names_if_dimension_only_expression()
            .unwrap()
            .map(|ids| ids.iter().map(|id| id.to_string()).collect::<Vec<_>>());
        cells.eq(
            "cube_names_if_dimension_only_expression",
            cube_names.clone(),
            expected
                .cube_names_if_dimension_only_expression
                .map(strings),
        );
        cells.eq(
            "is_dimension_only_expression",
            symbol.is_dimension_only_expression().unwrap(),
            cube_names.is_some(),
        );
    });
}
