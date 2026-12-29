//! Which members a member's SQL reads. Planners and collectors walk
//! `get_dependencies` to plan what a member needs; the cube-reference
//! validator walks `iter_sql_calls`, which covers fewer slots.

use super::{strings, syms, Model};
use crate::planner::MemberSymbol;
use crate::tests::contract::table::check_table;
use std::rc::Rc;

/// The members reached through the SQL calls `iter_sql_calls` yields; `None`
/// for the variants that have no such method.
fn iter_sql_calls_deps(symbol: &MemberSymbol) -> Option<Vec<Rc<MemberSymbol>>> {
    let calls = match symbol {
        MemberSymbol::Dimension(d) => d.iter_sql_calls(),
        MemberSymbol::Measure(m) => m.iter_sql_calls(),
        MemberSymbol::TimeDimension(_)
        | MemberSymbol::MemberExpression(_)
        | MemberSymbol::Ref(_) => return None,
    };
    Some(calls.flat_map(|call| call.get_dependencies()).collect())
}

/// `get_dependencies_as_time_dimensions`; `None` for other variants.
fn as_time_dimensions(symbol: &MemberSymbol) -> Option<Vec<Rc<MemberSymbol>>> {
    symbol
        .as_time_dimension()
        .ok()
        .map(|td| td.get_dependencies_as_time_dimensions())
}

struct Dependencies {
    get_dependencies: &'static [&'static str],
    /// `None` when every slot `get_dependencies` walks is also walked here.
    iter_sql_calls: Option<&'static [&'static str]>,
    as_time_dimensions: Option<&'static [&'static str]>,
}

const NONE: Dependencies = Dependencies {
    get_dependencies: &[],
    iter_sql_calls: None,
    as_time_dimensions: None,
};

const COL: &[&str] = &[r#"Dimension("base.col")"#];

const DEPENDENCIES: &[(&str, Dependencies)] = &[
    ("base.col", NONE),
    ("base.cube_ref", NONE),
    (
        "base.calc",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col")"#, r#"Dimension("base.other_col")"#],
            ..NONE
        },
    ),
    // A member named twice in one SQL is listed once.
    (
        "base.calc_repeated",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    (
        "base.proxy",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    (
        "base.proxy_cross_cube",
        Dependencies {
            get_dependencies: &[r#"Dimension("other.col")"#],
            ..NONE
        },
    ),
    (
        "base.case_labels",
        Dependencies {
            get_dependencies: &[
                r#"Dimension("base.col")"#,
                r#"Dimension("base.other_col")"#,
                r#"Dimension("base.calc")"#,
            ],
            iter_sql_calls: Some(COL),
            ..NONE
        },
    ),
    ("base.switch", NONE),
    (
        "base.switch_sql",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    (
        "base.case_switch",
        Dependencies {
            get_dependencies: &[
                r#"Dimension("base.switch")"#,
                r#"Dimension("base.col")"#,
                r#"Dimension("base.other_col")"#,
            ],
            iter_sql_calls: Some(&[r#"Dimension("base.col")"#, r#"Dimension("base.other_col")"#]),
            ..NONE
        },
    ),
    (
        "base.masked",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.other_col")"#],
            iter_sql_calls: Some(&[]),
            ..NONE
        },
    ),
    (
        "base.multi_stage_dim",
        Dependencies {
            get_dependencies: &[r#"Measure("base.sum")"#],
            ..NONE
        },
    ),
    ("base.count", NONE),
    ("base.sum", NONE),
    (
        "base.sum_of_member",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    (
        "base.calc_measure",
        Dependencies {
            get_dependencies: &[r#"Measure("base.sum")"#, r#"Measure("base.count")"#],
            ..NONE
        },
    ),
    (
        "base.filtered",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col")"#, r#"Dimension("base.other_col")"#],
            iter_sql_calls: Some(&[]),
            ..NONE
        },
    ),
    // A member named in two different SQLs is listed once per SQL.
    (
        "base.filtered_by_its_member",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col")"#, r#"Dimension("base.col")"#],
            iter_sql_calls: Some(COL),
            ..NONE
        },
    ),
    (
        "base.ordered",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col_time")"#],
            iter_sql_calls: Some(&[]),
            ..NONE
        },
    ),
    (
        "base.masked_measure",
        Dependencies {
            get_dependencies: COL,
            iter_sql_calls: Some(&[]),
            ..NONE
        },
    ),
    (
        "base.segment",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    // A time dimension reads what its base reads, not the base itself.
    (
        "base.col_time.day",
        Dependencies {
            as_time_dimensions: Some(&[]),
            ..NONE
        },
    ),
    (
        "base.proxy_time.day",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col_time")"#],
            as_time_dimensions: Some(&[r#"TimeDimension("base.col_time_day")"#]),
            ..NONE
        },
    ),
    (
        "base.mixed_time.day",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col")"#, r#"Dimension("base.col_time")"#],
            as_time_dimensions: Some(&[
                r#"Dimension("base.col")"#,
                r#"TimeDimension("base.col_time_day")"#,
            ]),
            ..NONE
        },
    ),
    // A granularity with SQL of its own adds what that SQL reads.
    (
        "base.col_time.own_sql_month",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.other_time")"#],
            as_time_dimensions: Some(&[r#"TimeDimension("base.other_time_own_sql_month")"#]),
            ..NONE
        },
    ),
    (
        "view.col",
        Dependencies {
            get_dependencies: COL,
            ..NONE
        },
    ),
    (
        "view.sum",
        Dependencies {
            get_dependencies: &[r#"Measure("base.sum")"#],
            ..NONE
        },
    ),
    (
        "view.col_time.day",
        Dependencies {
            get_dependencies: &[r#"Dimension("base.col_time")"#],
            as_time_dimensions: Some(&[r#"TimeDimension("base.col_time_day")"#]),
            ..NONE
        },
    ),
];

#[test]
fn test_dependencies() {
    let mut model = Model::new("dependencies");
    check_table("dependencies", DEPENDENCIES, |member, expected, cells| {
        let symbol = model.member(member);
        let dependencies = syms(&symbol.get_dependencies());
        cells.eq(
            "get_dependencies",
            dependencies.clone(),
            strings(expected.get_dependencies),
        );
        cells.eq(
            "iter_sql_calls",
            iter_sql_calls_deps(&symbol).map(|deps| syms(&deps)),
            match (&symbol.as_ref(), expected.iter_sql_calls) {
                (MemberSymbol::Dimension(_) | MemberSymbol::Measure(_), None) => Some(dependencies),
                (_, expected) => expected.map(strings),
            },
        );
        cells.eq(
            "get_dependencies_as_time_dimensions",
            as_time_dimensions(&symbol).map(|deps| syms(&deps)),
            expected.as_time_dimensions.map(strings),
        );
    });
}
