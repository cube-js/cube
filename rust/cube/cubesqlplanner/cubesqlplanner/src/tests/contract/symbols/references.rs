//! How a member leads to the member it stands for. Planners, the logical
//! plan, collectors and filters walk these links to reach the member that
//! computes the value. Each table answers one question; its rows go through
//! the cases that change the answer.

use super::{sym, Model};
use crate::planner::MemberSymbol;
use crate::tests::contract::table::check_table;
use std::rc::Rc;

fn opt_sym(symbol: Option<Rc<MemberSymbol>>) -> Option<String> {
    symbol.as_ref().map(sym)
}

fn owned(s: Option<&str>) -> Option<String> {
    s.map(str::to_string)
}

fn td_behind_references(symbol: &MemberSymbol) -> Option<String> {
    symbol
        .time_dimension_behind_references()
        .map(|td| sym(&MemberSymbol::new_time_dimension(td)))
}

/// Which members count as a reference, and to what. A member is one when its
/// SQL is a direct reference to another member and nothing else is declared
/// that computes on its own.
struct IsReference {
    is_reference: bool,
    reference_member: Option<&'static str>,
}

const NOT_A_REFERENCE: IsReference = IsReference {
    is_reference: false,
    reference_member: None,
};

const IS_REFERENCE: &[(&str, IsReference)] = &[
    ("base.col", NOT_A_REFERENCE),
    ("base.calc", NOT_A_REFERENCE),
    (
        "base.proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("base.col")"#),
        },
    ),
    (
        "base.proxy_cross_cube",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("other.col")"#),
        },
    ),
    ("base.proxy_multi_stage", NOT_A_REFERENCE),
    ("base.proxy_case", NOT_A_REFERENCE),
    ("base.proxy_measure_sub_query", NOT_A_REFERENCE),
    // Known: a switch whose SQL is a direct reference counts as a reference
    // to that member, values and all.
    (
        "base.proxy_switch",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("base.col")"#),
        },
    ),
    ("base.col_sum", NOT_A_REFERENCE),
    // An aggregate over a member computes on its own.
    ("base.sum_of_member", NOT_A_REFERENCE),
    ("base.calc_measure", NOT_A_REFERENCE),
    (
        "base.proxy_measure",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Measure("base.col_sum")"#),
        },
    ),
    ("base.proxy_measure_filtered", NOT_A_REFERENCE),
    ("base.proxy_measure_drill_filtered", NOT_A_REFERENCE),
    ("base.proxy_measure_multi_stage", NOT_A_REFERENCE),
    ("base.col_time.day", NOT_A_REFERENCE),
    // A time dimension references the same granularity of its base's target.
    (
        "base.proxy_time.day",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"TimeDimension("base.col_time_day")"#),
        },
    ),
    // Known: a granularity with its own SQL makes the time dimension not a
    // reference, yet `reference_member` still answers through the base.
    (
        "base.proxy_time.own_sql_month",
        IsReference {
            reference_member: Some(r#"TimeDimension("base.col_time_own_sql_month")"#),
            ..NOT_A_REFERENCE
        },
    ),
    ("base.segment_cube_ref", NOT_A_REFERENCE),
    (
        "base.segment_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("base.cube_ref")"#),
        },
    ),
    (
        "view.col",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("base.col")"#),
        },
    ),
    (
        "view.segment_cube_ref",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"MemberExpression("base.segment_cube_ref")"#),
        },
    ),
    ("view.shared", NOT_A_REFERENCE),
    (
        "view.view_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Ref("view.col")"#),
        },
    ),
    (
        "view.view_proxy_measure",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Ref("view.count")"#),
        },
    ),
    ("view.view_calc", NOT_A_REFERENCE),
];

#[test]
fn test_is_reference() {
    let mut model = Model::new("references");
    check_table("is reference", IS_REFERENCE, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq("is_reference", symbol.is_reference(), expected.is_reference);
        cells.eq(
            "reference_member",
            opt_sym(symbol.reference_member()),
            owned(expected.reference_member),
        );
    });
}

/// Where following references ends. `resolve_reference_chain` follows every
/// reference; `peel_refs` follows `Ref` targets only.
struct ChainEnd {
    resolve_reference_chain: &'static str,
    peel_refs: &'static str,
}

const CHAIN_ENDS: &[(&str, ChainEnd)] = &[
    (
        "base.col",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.col")"#,
        },
    ),
    (
        "base.proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.proxy")"#,
        },
    ),
    (
        "base.proxy_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.proxy_proxy")"#,
        },
    ),
    (
        "base.proxy_cross_cube",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("other.col")"#,
            peel_refs: r#"Dimension("base.proxy_cross_cube")"#,
        },
    ),
    (
        "base.segment_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.cube_ref")"#,
            peel_refs: r#"MemberExpression("base.segment_proxy")"#,
        },
    ),
    (
        "view.col",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.col")"#,
        },
    ),
    (
        "view.proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.proxy")"#,
        },
    ),
    (
        "view_of_view.col",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("base.col")"#,
        },
    ),
    // Known: a direct reference a view declares itself is not a `Ref`, so
    // `peel_refs` stops on it, also when it is reached through another view.
    (
        "view.view_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("view.view_proxy")"#,
        },
    ),
    (
        "view_of_view.view_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Dimension("view.view_proxy")"#,
        },
    ),
    // Known: a segment a view includes is a member expression, not a `Ref`.
    (
        "view.segment_cube_ref",
        ChainEnd {
            resolve_reference_chain: r#"MemberExpression("base.segment_cube_ref")"#,
            peel_refs: r#"MemberExpression("view.segment_cube_ref")"#,
        },
    ),
    (
        "base.proxy_time.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"TimeDimension("base.proxy_time_day")"#,
        },
    ),
    // Known: `peel_refs` does not look into a time dimension, so a view time
    // dimension peels to itself.
    (
        "view.col_time.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"TimeDimension("view.col_time_day")"#,
        },
    ),
    (
        "view.proxy_time.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"TimeDimension("view.proxy_time_day")"#,
        },
    ),
    (
        "view_of_view.col_time.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"TimeDimension("view_of_view.col_time_day")"#,
        },
    ),
    // Known: see `IS_REFERENCE`; the chain goes on past a time dimension that
    // is not a reference.
    (
        "base.proxy_time.own_sql_month",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("base.col_time_own_sql_month")"#,
            peel_refs: r#"TimeDimension("base.proxy_time_own_sql_month")"#,
        },
    ),
];

#[test]
fn test_chain_ends() {
    let mut model = Model::new("references");
    check_table("chain ends", CHAIN_ENDS, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq(
            "resolve_reference_chain",
            sym(&symbol.clone().resolve_reference_chain()),
            expected.resolve_reference_chain.to_string(),
        );
        cells.eq(
            "peel_refs",
            sym(&symbol.peel_refs()),
            expected.peel_refs.to_string(),
        );
    });
}

/// What a view member compiles to: a `Ref` to the member it re-exports, or a
/// member of the view's own. Rows go through the ways a view gets a member.
struct ViewMember {
    /// `DimensionSymbol::is_view` / `MeasureSymbol::is_view`; `None` for the
    /// other variants, where no caller asks.
    is_view: Option<bool>,
    /// `RefSymbol::target_member`; `None` when the member is not a `Ref`.
    target_member_of_ref: Option<&'static str>,
    is_terminal_ref: bool,
    /// `RefSymbol::dimension_remap` as (shared dimension, target).
    dimension_remap: &'static [(&'static str, &'static str)],
}

const OTHER_REMAP: &[(&str, &str)] = &[("view.shared", "other.col")];
const VIA_ALIAS_REMAP: &[(&str, &str)] = &[("view.shared", "base.via_alias.col")];

const NOT_A_REF: ViewMember = ViewMember {
    is_view: None,
    target_member_of_ref: None,
    is_terminal_ref: false,
    dimension_remap: &[],
};

/// Rows are (member, (variant, answers)).
const VIEW_MEMBERS: &[(&str, (&str, ViewMember))] = &[
    (
        "view.col",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Dimension("base.col")"#),
                dimension_remap: OTHER_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.count",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Measure("base.count")"#),
                dimension_remap: OTHER_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.proxy",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Dimension("base.proxy")"#),
                dimension_remap: OTHER_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.other_col",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Dimension("other.col")"#),
                dimension_remap: OTHER_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.via_alias_col",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Dimension("base.via_alias.col")"#),
                dimension_remap: VIA_ALIAS_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    ("view.col_time.day", ("TimeDimension", NOT_A_REF)),
    ("view.segment_cube_ref", ("MemberExpression", NOT_A_REF)),
    (
        "view.shared",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.view_proxy",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.view_proxy_measure",
        (
            "Measure",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.view_calc",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view.view_calc_measure",
        (
            "Measure",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view_of_view.col",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Ref("view.col")"#),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "view_of_view.view_proxy",
        (
            "Ref",
            ViewMember {
                target_member_of_ref: Some(r#"Dimension("view.view_proxy")"#),
                ..NOT_A_REF
            },
        ),
    ),
    // Cube members answer as members a view declares, with no view.
    (
        "base.col",
        (
            "Dimension",
            ViewMember {
                is_view: Some(false),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "base.count",
        (
            "Measure",
            ViewMember {
                is_view: Some(false),
                ..NOT_A_REF
            },
        ),
    ),
];

fn variant_of(symbol: &Rc<MemberSymbol>) -> String {
    let debug = sym(symbol);
    debug[..debug.find('(').unwrap_or(debug.len())].to_string()
}

fn is_view(symbol: &MemberSymbol) -> Option<bool> {
    match symbol {
        MemberSymbol::Dimension(d) => Some(d.is_view()),
        MemberSymbol::Measure(m) => Some(m.is_view()),
        MemberSymbol::TimeDimension(_)
        | MemberSymbol::MemberExpression(_)
        | MemberSymbol::Ref(_) => None,
    }
}

#[test]
fn test_view_members() {
    let mut model = Model::new("references");
    check_table(
        "view members",
        VIEW_MEMBERS,
        |member, (variant, expected), cells| {
            let symbol = model.member(member);
            let reference = symbol.as_ref_symbol().ok();
            cells.eq("variant", variant_of(&symbol), variant.to_string());
            cells.eq("is_view", is_view(&symbol), expected.is_view);
            cells.eq(
                "target_member_of_ref",
                reference.as_ref().and_then(|r| r.target_member().map(sym)),
                owned(expected.target_member_of_ref),
            );
            cells.eq(
                "is_terminal_ref",
                symbol.is_terminal_ref(),
                expected.is_terminal_ref,
            );
            cells.eq(
                "dimension_remap",
                reference
                    .map(|r| {
                        r.dimension_remap()
                            .iter()
                            .map(|remap| {
                                (
                                    remap.dimension.full_name().clone(),
                                    remap.target.full_name(),
                                )
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default(),
                expected
                    .dimension_remap
                    .iter()
                    .map(|(dimension, target)| (dimension.to_string(), target.to_string()))
                    .collect(),
            );
        },
    );
}

/// The time dimension a member stands for, looking through terminal refs only.
const TIME_DIMENSIONS_BEHIND: &[(&str, Option<&str>)] = &[
    ("base.col_time", None),
    (
        "base.col_time.day",
        Some(r#"TimeDimension("base.col_time_day")"#),
    ),
    ("view.col_time", None),
    (
        "view.col_time.day",
        Some(r#"TimeDimension("view.col_time_day")"#),
    ),
];

#[test]
fn test_time_dimension_behind_references() {
    let mut model = Model::new("references");
    check_table(
        "time dimension behind references",
        TIME_DIMENSIONS_BEHIND,
        |member, expected, cells| {
            let symbol = model.member(member);
            cells.eq(
                "time_dimension_behind_references",
                td_behind_references(&symbol),
                owned(*expected),
            );
        },
    );
}

/// A terminal `Ref` — a column or literal standing for its origin, as the
/// physical plan builds them — over each kind of origin. Both forms answer
/// the same.
struct TerminalRef {
    reference_member: &'static str,
    resolve_reference_chain: &'static str,
    /// Known: peeling stops at the terminal `Ref` itself.
    peel_refs: &'static str,
    time_dimension_behind_references: Option<&'static str>,
}

const TERMINAL_REFS: &[(&str, TerminalRef)] = &[
    (
        "base.col",
        TerminalRef {
            reference_member: r#"Dimension("base.col")"#,
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Ref("base.col")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "base.proxy",
        TerminalRef {
            reference_member: r#"Dimension("base.proxy")"#,
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Ref("base.proxy")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "view.col",
        TerminalRef {
            reference_member: r#"Ref("view.col")"#,
            resolve_reference_chain: r#"Dimension("base.col")"#,
            peel_refs: r#"Ref("view.col")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "base.col_time.day",
        TerminalRef {
            reference_member: r#"TimeDimension("base.col_time_day")"#,
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"Ref("base.col_time_day")"#,
            time_dimension_behind_references: Some(r#"TimeDimension("base.col_time_day")"#),
        },
    ),
    (
        "view.col_time.day",
        TerminalRef {
            reference_member: r#"TimeDimension("view.col_time_day")"#,
            resolve_reference_chain: r#"TimeDimension("base.col_time_day")"#,
            peel_refs: r#"Ref("view.col_time_day")"#,
            time_dimension_behind_references: Some(r#"TimeDimension("view.col_time_day")"#),
        },
    ),
];

#[test]
fn test_terminal_refs() {
    let mut model = Model::new("references");
    check_table("terminal refs", TERMINAL_REFS, |member, expected, cells| {
        let origin = model.member(member);
        let forms = [
            (
                "column",
                MemberSymbol::new_column_ref(&origin, Some("source".to_string()), "c".to_string()),
            ),
            (
                "literal",
                MemberSymbol::new_literal_ref(&origin, "value".to_string()),
            ),
        ];
        for (form, symbol) in forms {
            let reference = symbol.as_ref_symbol().unwrap();
            let column = |name: &str| format!("{form} {name}");

            cells.eq(&column("full_name"), symbol.full_name(), origin.full_name());
            cells.eq(&column("is_reference"), symbol.is_reference(), true);
            cells.eq(&column("is_terminal"), reference.is_terminal(), true);
            cells.eq(&column("is_terminal_ref"), symbol.is_terminal_ref(), true);
            cells.eq(
                &column("target_member"),
                reference.target_member().map(sym),
                None,
            );
            cells.eq(
                &column("referenced_member"),
                sym(reference.referenced_member()),
                sym(&origin),
            );
            cells.eq(
                &column("reference_member"),
                opt_sym(symbol.reference_member()),
                Some(expected.reference_member.to_string()),
            );
            cells.eq(
                &column("resolve_reference_chain"),
                sym(&symbol.clone().resolve_reference_chain()),
                expected.resolve_reference_chain.to_string(),
            );
            cells.eq(
                &column("peel_refs"),
                sym(&symbol.peel_refs()),
                expected.peel_refs.to_string(),
            );
            cells.eq(
                &column("time_dimension_behind_references"),
                td_behind_references(&symbol),
                owned(expected.time_dimension_behind_references),
            );
        }
    });
}
