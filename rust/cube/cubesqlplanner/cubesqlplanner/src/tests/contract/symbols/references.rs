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
    ("orders.status", NOT_A_REFERENCE),
    ("orders.status_calculated", NOT_A_REFERENCE),
    (
        "orders.status_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("orders.status")"#),
        },
    ),
    (
        "orders.customer_name_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("customers.name")"#),
        },
    ),
    ("orders.status_proxy_multi_stage", NOT_A_REFERENCE),
    ("orders.status_proxy_case", NOT_A_REFERENCE),
    ("orders.count_proxy_sub_query", NOT_A_REFERENCE),
    // Known: a switch whose SQL is a direct reference counts as a reference
    // to that member, values and all.
    (
        "orders.status_proxy_switch",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("orders.status")"#),
        },
    ),
    ("orders.total_amount", NOT_A_REFERENCE),
    // An aggregate over a member computes on its own.
    ("orders.amount_sum_of_dimension", NOT_A_REFERENCE),
    ("orders.amount_per_order", NOT_A_REFERENCE),
    (
        "orders.total_amount_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Measure("orders.total_amount")"#),
        },
    ),
    ("orders.total_amount_proxy_filtered", NOT_A_REFERENCE),
    ("orders.total_amount_proxy_drill_filtered", NOT_A_REFERENCE),
    ("orders.total_amount_proxy_multi_stage", NOT_A_REFERENCE),
    ("orders.created_at.day", NOT_A_REFERENCE),
    // A time dimension references the same granularity of its base's target.
    (
        "orders.created_at_proxy.day",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"TimeDimension("orders.created_at_day")"#),
        },
    ),
    // Known: a granularity with its own SQL makes the time dimension not a
    // reference, yet `reference_member` still answers through the base.
    (
        "orders.created_at_proxy.fiscal_month",
        IsReference {
            reference_member: Some(r#"TimeDimension("orders.created_at_fiscal_month")"#),
            ..NOT_A_REFERENCE
        },
    ),
    ("orders.big_orders", NOT_A_REFERENCE),
    (
        "orders.big_orders_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("orders.is_big")"#),
        },
    ),
    (
        "orders_view.status",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Dimension("orders.status")"#),
        },
    ),
    (
        "orders_view.big_orders",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"MemberExpression("orders.big_orders")"#),
        },
    ),
    ("orders_view.who", NOT_A_REFERENCE),
    (
        "orders_view.status_view_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Ref("orders_view.status")"#),
        },
    ),
    (
        "orders_view.count_view_proxy",
        IsReference {
            is_reference: true,
            reference_member: Some(r#"Ref("orders_view.count")"#),
        },
    ),
    ("orders_view.status_view_calculated", NOT_A_REFERENCE),
];

#[test]
fn test_is_reference() {
    let mut model = Model::base();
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
        "orders.status",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
        },
    ),
    (
        "orders.status_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy")"#,
        },
    ),
    (
        "orders.status_proxy_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy_proxy")"#,
        },
    ),
    (
        "orders.customer_name_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("customers.name")"#,
            peel_refs: r#"Dimension("orders.customer_name_proxy")"#,
        },
    ),
    (
        "orders.big_orders_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.is_big")"#,
            peel_refs: r#"MemberExpression("orders.big_orders_proxy")"#,
        },
    ),
    (
        "orders_view.status",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
        },
    ),
    (
        "orders_view.status_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy")"#,
        },
    ),
    (
        "orders_view_view.status",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
        },
    ),
    // Known: a direct reference a view declares itself is not a `Ref`, so
    // `peel_refs` stops on it, also when it is reached through another view.
    (
        "orders_view.status_view_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders_view.status_view_proxy")"#,
        },
    ),
    (
        "orders_view_view.status_view_proxy",
        ChainEnd {
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders_view.status_view_proxy")"#,
        },
    ),
    // Known: a segment a view includes is a member expression, not a `Ref`.
    (
        "orders_view.big_orders",
        ChainEnd {
            resolve_reference_chain: r#"MemberExpression("orders.big_orders")"#,
            peel_refs: r#"MemberExpression("orders_view.big_orders")"#,
        },
    ),
    (
        "orders.created_at_proxy.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders.created_at_proxy_day")"#,
        },
    ),
    // Known: `peel_refs` does not look into a time dimension, so a view time
    // dimension peels to itself.
    (
        "orders_view.created_at.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view.created_at_day")"#,
        },
    ),
    (
        "orders_view.created_at_proxy.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view.created_at_proxy_day")"#,
        },
    ),
    (
        "orders_view_view.created_at.day",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view_view.created_at_day")"#,
        },
    ),
    // Known: see `IS_REFERENCE`; the chain goes on past a time dimension that
    // is not a reference.
    (
        "orders.created_at_proxy.fiscal_month",
        ChainEnd {
            resolve_reference_chain: r#"TimeDimension("orders.created_at_fiscal_month")"#,
            peel_refs: r#"TimeDimension("orders.created_at_proxy_fiscal_month")"#,
        },
    ),
];

#[test]
fn test_chain_ends() {
    let mut model = Model::base();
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
    ref_target: Option<&'static str>,
    is_terminal_ref: bool,
    /// `RefSymbol::dimension_remap` as (shared dimension, target).
    dimension_remap: &'static [(&'static str, &'static str)],
}

const ORDERS_VIEW_REMAP: &[(&str, &str)] = &[("orders_view.who", "customers.name")];
const ORDERS_VIEW_MANAGER_REMAP: &[(&str, &str)] = &[("orders_view.who", "orders.manager.name")];

const NOT_A_REF: ViewMember = ViewMember {
    is_view: None,
    ref_target: None,
    is_terminal_ref: false,
    dimension_remap: &[],
};

/// Rows are (member, (variant, answers)).
const VIEW_MEMBERS: &[(&str, (&str, ViewMember))] = &[
    (
        "orders_view.status",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Dimension("orders.status")"#),
                dimension_remap: ORDERS_VIEW_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.count",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Measure("orders.count")"#),
                dimension_remap: ORDERS_VIEW_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.status_proxy",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Dimension("orders.status_proxy")"#),
                dimension_remap: ORDERS_VIEW_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.customers_name",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Dimension("customers.name")"#),
                dimension_remap: ORDERS_VIEW_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.manager_name",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Dimension("orders.manager.name")"#),
                dimension_remap: ORDERS_VIEW_MANAGER_REMAP,
                ..NOT_A_REF
            },
        ),
    ),
    ("orders_view.created_at.day", ("TimeDimension", NOT_A_REF)),
    ("orders_view.big_orders", ("MemberExpression", NOT_A_REF)),
    (
        "orders_view.who",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.status_view_proxy",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.count_view_proxy",
        (
            "Measure",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.status_view_calculated",
        (
            "Dimension",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view.amount_per_count_view_calculated",
        (
            "Measure",
            ViewMember {
                is_view: Some(true),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view_view.status",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Ref("orders_view.status")"#),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders_view_view.status_view_proxy",
        (
            "Ref",
            ViewMember {
                ref_target: Some(r#"Dimension("orders_view.status_view_proxy")"#),
                ..NOT_A_REF
            },
        ),
    ),
    // Cube members answer as members a view declares, with no view.
    (
        "orders.status",
        (
            "Dimension",
            ViewMember {
                is_view: Some(false),
                ..NOT_A_REF
            },
        ),
    ),
    (
        "orders.count",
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
    let mut model = Model::base();
    check_table(
        "view members",
        VIEW_MEMBERS,
        |member, (variant, expected), cells| {
            let symbol = model.member(member);
            let reference = symbol.as_ref_symbol().ok();
            cells.eq("variant", variant_of(&symbol), variant.to_string());
            cells.eq("is_view", is_view(&symbol), expected.is_view);
            cells.eq(
                "ref_target",
                reference.as_ref().and_then(|r| r.target_member().map(sym)),
                owned(expected.ref_target),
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
    ("orders.created_at", None),
    (
        "orders.created_at.day",
        Some(r#"TimeDimension("orders.created_at_day")"#),
    ),
    ("orders_view.created_at", None),
    (
        "orders_view.created_at.day",
        Some(r#"TimeDimension("orders_view.created_at_day")"#),
    ),
];

#[test]
fn test_time_dimension_behind_references() {
    let mut model = Model::base();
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
        "orders.status",
        TerminalRef {
            reference_member: r#"Dimension("orders.status")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders.status")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "orders.status_proxy",
        TerminalRef {
            reference_member: r#"Dimension("orders.status_proxy")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders.status_proxy")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "orders_view.status",
        TerminalRef {
            reference_member: r#"Ref("orders_view.status")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders_view.status")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "orders.created_at.day",
        TerminalRef {
            reference_member: r#"TimeDimension("orders.created_at_day")"#,
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"Ref("orders.created_at_day")"#,
            time_dimension_behind_references: Some(r#"TimeDimension("orders.created_at_day")"#),
        },
    ),
    (
        "orders_view.created_at.day",
        TerminalRef {
            reference_member: r#"TimeDimension("orders_view.created_at_day")"#,
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"Ref("orders_view.created_at_day")"#,
            time_dimension_behind_references: Some(
                r#"TimeDimension("orders_view.created_at_day")"#,
            ),
        },
    ),
];

#[test]
fn test_terminal_refs() {
    let mut model = Model::base();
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
