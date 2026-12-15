//! K2: how a member leads to the member it stands for. Planners, the logical
//! plan, collectors and filters walk these links to reach the member that
//! computes the value.
//!
//! Symbols are written as their `Debug` form, `Variant("full_name")`, so a
//! table shows which kind of symbol a link lands on.

use super::{sym, Model};
use crate::planner::MemberSymbol;
use crate::tests::contract::table::check_table;
use std::rc::Rc;

struct Links {
    is_reference: bool,
    /// `DimensionSymbol::is_view` / `MeasureSymbol::is_view`; `None` for the
    /// other variants, where no caller asks.
    is_view: Option<bool>,
    reference_member: Option<&'static str>,
    resolve_reference_chain: &'static str,
    peel_refs: &'static str,
    /// `RefSymbol::target_member`; `None` when the member is not a `Ref`.
    ref_target: Option<&'static str>,
    is_terminal_ref: bool,
    time_dimension_behind_references: Option<&'static str>,
    /// `RefSymbol::dimension_remap` as (shared dimension, target).
    dimension_remap: &'static [(&'static str, &'static str)],
}

const ORDERS_VIEW_REMAP: &[(&str, &str)] = &[("orders_view.who", "customers.name")];
const ORDERS_VIEW_MANAGER_REMAP: &[(&str, &str)] = &[("orders_view.who", "orders.manager.name")];

const LINKS: &[(&str, Links)] = &[
    // --- Cube members ---
    (
        "orders.status",
        Links {
            is_reference: false,
            is_view: Some(false),
            reference_member: None,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.created_at.day",
        Links {
            is_reference: false,
            is_view: None,
            reference_member: None,
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders.created_at_day")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: Some(r#"TimeDimension("orders.created_at_day")"#),
            dimension_remap: &[],
        },
    ),
    (
        "orders.status_label",
        Links {
            is_reference: false,
            is_view: Some(false),
            reference_member: None,
            resolve_reference_chain: r#"Dimension("orders.status_label")"#,
            peel_refs: r#"Dimension("orders.status_label")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.count",
        Links {
            is_reference: false,
            is_view: Some(false),
            reference_member: None,
            resolve_reference_chain: r#"Measure("orders.count")"#,
            peel_refs: r#"Measure("orders.count")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.amount_per_order",
        Links {
            is_reference: false,
            is_view: Some(false),
            reference_member: None,
            resolve_reference_chain: r#"Measure("orders.amount_per_order")"#,
            peel_refs: r#"Measure("orders.amount_per_order")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    // --- In-cube proxies: references, but not `Ref`s, so `peel_refs` stays put ---
    (
        "orders.status_proxy",
        Links {
            is_reference: true,
            is_view: Some(false),
            reference_member: Some(r#"Dimension("orders.status")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.status_proxy_proxy",
        Links {
            is_reference: true,
            is_view: Some(false),
            reference_member: Some(r#"Dimension("orders.status_proxy")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy_proxy")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.customer_name",
        Links {
            is_reference: true,
            is_view: Some(false),
            reference_member: Some(r#"Dimension("customers.name")"#),
            resolve_reference_chain: r#"Dimension("customers.name")"#,
            peel_refs: r#"Dimension("orders.customer_name")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders.total_amount_proxy",
        Links {
            is_reference: true,
            is_view: Some(false),
            reference_member: Some(r#"Measure("orders.total_amount")"#),
            resolve_reference_chain: r#"Measure("orders.total_amount")"#,
            peel_refs: r#"Measure("orders.total_amount_proxy")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    // A time dimension over a proxy references the same granularity of the
    // proxy's target.
    (
        "orders.created_at_proxy.month",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"TimeDimension("orders.created_at_month")"#),
            resolve_reference_chain: r#"TimeDimension("orders.created_at_month")"#,
            peel_refs: r#"TimeDimension("orders.created_at_proxy_month")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: Some(
                r#"TimeDimension("orders.created_at_proxy_month")"#,
            ),
            dimension_remap: &[],
        },
    ),
    // --- View members re-exported from includes: `Ref`s ---
    (
        "orders_view.status",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("orders.status")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
            ref_target: Some(r#"Dimension("orders.status")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    // Peeling stops at the in-cube proxy the view re-exports.
    (
        "orders_view.status_proxy",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("orders.status_proxy")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status_proxy")"#,
            ref_target: Some(r#"Dimension("orders.status_proxy")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    (
        "orders_view.created_at",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("orders.created_at")"#),
            resolve_reference_chain: r#"Dimension("orders.created_at")"#,
            peel_refs: r#"Dimension("orders.created_at")"#,
            ref_target: Some(r#"Dimension("orders.created_at")"#),
            is_terminal_ref: false,
            // Only a terminal `Ref` is looked through.
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    // Known: `peel_refs` does not look into a time dimension, so a view time
    // dimension at a granularity peels to itself while
    // `resolve_reference_chain` reaches the cube's.
    (
        "orders_view.created_at.day",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"TimeDimension("orders.created_at_day")"#),
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view.created_at_day")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: Some(
                r#"TimeDimension("orders_view.created_at_day")"#,
            ),
            dimension_remap: &[],
        },
    ),
    (
        "orders_view.created_at_proxy.day",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"TimeDimension("orders.created_at_proxy_day")"#),
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view.created_at_proxy_day")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: Some(
                r#"TimeDimension("orders_view.created_at_proxy_day")"#,
            ),
            dimension_remap: &[],
        },
    ),
    (
        "orders_view.count",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Measure("orders.count")"#),
            resolve_reference_chain: r#"Measure("orders.count")"#,
            peel_refs: r#"Measure("orders.count")"#,
            ref_target: Some(r#"Measure("orders.count")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    (
        "orders_view.amount_per_order",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Measure("orders.amount_per_order")"#),
            resolve_reference_chain: r#"Measure("orders.amount_per_order")"#,
            peel_refs: r#"Measure("orders.amount_per_order")"#,
            ref_target: Some(r#"Measure("orders.amount_per_order")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    (
        "orders_view.customers_name",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("customers.name")"#),
            resolve_reference_chain: r#"Dimension("customers.name")"#,
            peel_refs: r#"Dimension("customers.name")"#,
            ref_target: Some(r#"Dimension("customers.name")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_REMAP,
        },
    ),
    // Through an aliased join the target is the joined instance.
    (
        "orders_view.manager_name",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("orders.manager.name")"#),
            resolve_reference_chain: r#"Dimension("orders.manager.name")"#,
            peel_refs: r#"Dimension("orders.manager.name")"#,
            ref_target: Some(r#"Dimension("orders.manager.name")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: ORDERS_VIEW_MANAGER_REMAP,
        },
    ),
    // --- Members the view declares itself ---
    (
        "orders_view.who",
        Links {
            is_reference: false,
            is_view: Some(true),
            reference_member: None,
            resolve_reference_chain: r#"Dimension("orders_view.who")"#,
            peel_refs: r#"Dimension("orders_view.who")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    // Known: a direct reference the view declares itself is an in-cube proxy,
    // not a `Ref`, so `peel_refs` stays on the view.
    (
        "orders_view.status_again",
        Links {
            is_reference: true,
            is_view: Some(true),
            reference_member: Some(r#"Ref("orders_view.status")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders_view.status_again")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view.count_again",
        Links {
            is_reference: true,
            is_view: Some(true),
            reference_member: Some(r#"Ref("orders_view.count")"#),
            resolve_reference_chain: r#"Measure("orders.count")"#,
            peel_refs: r#"Measure("orders_view.count_again")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view.status_shout",
        Links {
            is_reference: false,
            is_view: Some(true),
            reference_member: None,
            resolve_reference_chain: r#"Dimension("orders_view.status_shout")"#,
            peel_refs: r#"Dimension("orders_view.status_shout")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view.amount_per_count",
        Links {
            is_reference: false,
            is_view: Some(true),
            reference_member: None,
            resolve_reference_chain: r#"Measure("orders_view.amount_per_count")"#,
            peel_refs: r#"Measure("orders_view.amount_per_count")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    // --- A view over a view: a `Ref` to a `Ref` ---
    (
        "orders_view_view.status",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Ref("orders_view.status")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders.status")"#,
            ref_target: Some(r#"Ref("orders_view.status")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view_view.status_again",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Dimension("orders_view.status_again")"#),
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Dimension("orders_view.status_again")"#,
            ref_target: Some(r#"Dimension("orders_view.status_again")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view_view.created_at.day",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"TimeDimension("orders_view.created_at_day")"#),
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"TimeDimension("orders_view_view.created_at_day")"#,
            ref_target: None,
            is_terminal_ref: false,
            time_dimension_behind_references: Some(
                r#"TimeDimension("orders_view_view.created_at_day")"#,
            ),
            dimension_remap: &[],
        },
    ),
    (
        "orders_view_view.count",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Ref("orders_view.count")"#),
            resolve_reference_chain: r#"Measure("orders.count")"#,
            peel_refs: r#"Measure("orders.count")"#,
            ref_target: Some(r#"Ref("orders_view.count")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
    (
        "orders_view_view.customers_name",
        Links {
            is_reference: true,
            is_view: None,
            reference_member: Some(r#"Ref("orders_view.customers_name")"#),
            resolve_reference_chain: r#"Dimension("customers.name")"#,
            peel_refs: r#"Dimension("customers.name")"#,
            ref_target: Some(r#"Ref("orders_view.customers_name")"#),
            is_terminal_ref: false,
            time_dimension_behind_references: None,
            dimension_remap: &[],
        },
    ),
];

fn is_view(symbol: &MemberSymbol) -> Option<bool> {
    match symbol {
        MemberSymbol::Dimension(d) => Some(d.is_view()),
        MemberSymbol::Measure(m) => Some(m.is_view()),
        MemberSymbol::TimeDimension(_)
        | MemberSymbol::MemberExpression(_)
        | MemberSymbol::Ref(_) => None,
    }
}

fn opt_sym(symbol: Option<Rc<MemberSymbol>>) -> Option<String> {
    symbol.as_ref().map(sym)
}

fn owned(s: Option<&str>) -> Option<String> {
    s.map(str::to_string)
}

#[test]
fn test_reference_links() {
    let mut model = Model::base();
    check_table("reference links", LINKS, |member, expected, cells| {
        let symbol = model.member(member);
        let reference = symbol.as_ref_symbol().ok();

        cells.eq("is_reference", symbol.is_reference(), expected.is_reference);
        cells.eq("is_view", is_view(&symbol), expected.is_view);
        cells.eq(
            "reference_member",
            opt_sym(symbol.reference_member()),
            owned(expected.reference_member),
        );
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
            "time_dimension_behind_references",
            symbol
                .time_dimension_behind_references()
                .map(|td| sym(&MemberSymbol::new_time_dimension(td))),
            owned(expected.time_dimension_behind_references),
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
    });
}

/// A terminal `Ref` (a column or literal standing for its origin), as the
/// physical plan builds them. Both forms answer the same.
struct TerminalLinks {
    reference_member: &'static str,
    resolve_reference_chain: &'static str,
    /// Known: peeling stops at the terminal `Ref` itself.
    peel_refs: &'static str,
    time_dimension_behind_references: Option<&'static str>,
}

const TERMINAL_LINKS: &[(&str, TerminalLinks)] = &[
    (
        "orders.status",
        TerminalLinks {
            reference_member: r#"Dimension("orders.status")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders.status")"#,
            time_dimension_behind_references: None,
        },
    ),
    // The chain goes on from the origin.
    (
        "orders.status_proxy",
        TerminalLinks {
            reference_member: r#"Dimension("orders.status_proxy")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders.status_proxy")"#,
            time_dimension_behind_references: None,
        },
    ),
    (
        "orders_view.status",
        TerminalLinks {
            reference_member: r#"Ref("orders_view.status")"#,
            resolve_reference_chain: r#"Dimension("orders.status")"#,
            peel_refs: r#"Ref("orders_view.status")"#,
            time_dimension_behind_references: None,
        },
    ),
    // The one case `time_dimension_behind_references` exists for.
    (
        "orders.created_at.day",
        TerminalLinks {
            reference_member: r#"TimeDimension("orders.created_at_day")"#,
            resolve_reference_chain: r#"TimeDimension("orders.created_at_day")"#,
            peel_refs: r#"Ref("orders.created_at_day")"#,
            time_dimension_behind_references: Some(r#"TimeDimension("orders.created_at_day")"#),
        },
    ),
    (
        "orders_view.created_at.day",
        TerminalLinks {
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
fn test_terminal_reference_links() {
    let mut model = Model::base();
    check_table(
        "terminal reference links",
        TERMINAL_LINKS,
        |member, expected, cells| {
            let origin = model.member(member);
            let forms = [
                (
                    "column",
                    MemberSymbol::new_column_ref(
                        &origin,
                        Some("source".to_string()),
                        "c".to_string(),
                    ),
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
                    symbol
                        .time_dimension_behind_references()
                        .map(|td| sym(&MemberSymbol::new_time_dimension(td))),
                    owned(expected.time_dimension_behind_references),
                );
            }
        },
    );
}
