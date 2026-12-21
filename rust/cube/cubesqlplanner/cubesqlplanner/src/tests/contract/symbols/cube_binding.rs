//! How a member is bound to a cube: the cube instance and join path, the names
//! it is selected under, and whether reading it needs its cube in the join.

use super::{strings, Model, QueryModel};
use crate::cube_bridge::join_hints::JoinHintItem;
use crate::planner::collectors::collect_join_hints;
use crate::planner::planners::JoinTreeBuilder;
use crate::planner::{CubeRef, MemberExpressionExpression, MemberExpressionSymbol, MemberSymbol};
use crate::tests::contract::table::check_table;
use std::rc::Rc;

/// The cube instance a member belongs to.
struct Instance {
    cube_id: &'static str,
    is_joined: bool,
    cube_id_root: &'static str,
    path: &'static [&'static str],
    cube_table_alias: &'static str,
    join_map: Option<&'static [&'static [&'static str]]>,
}

const BASE: Instance = Instance {
    cube_id: "base",
    is_joined: false,
    cube_id_root: "base",
    path: &["base"],
    cube_table_alias: "base",
    join_map: None,
};

const SQL_ALIAS_CUBE: Instance = Instance {
    cube_id: "sql_alias_cube",
    is_joined: false,
    cube_id_root: "sql_alias_cube",
    path: &["sql_alias_cube"],
    cube_table_alias: "custom_alias",
    join_map: None,
};

const VIEW: Instance = Instance {
    cube_id: "view",
    is_joined: false,
    cube_id_root: "view",
    path: &["view"],
    cube_table_alias: "view",
    join_map: Some(&[&["base", "sql_alias_cube"], &["base", "via_alias"]]),
};

const INSTANCES: &[(&str, Instance)] = &[
    ("base.col", BASE),
    ("base.col_time.day", BASE),
    ("base.segment_cube_ref", BASE),
    ("sql_alias_cube.col", SQL_ALIAS_CUBE),
    // Through a plain join the member keeps its cube's identity; only the
    // path records the join.
    (
        "base.sql_alias_cube.col",
        Instance {
            path: &["base", "sql_alias_cube"],
            ..SQL_ALIAS_CUBE
        },
    ),
    // Through an aliased join the member gets an instance of its own, rooted
    // at the cube the join starts from.
    (
        "base.via_alias.col",
        Instance {
            cube_id: "base.via_alias",
            is_joined: true,
            path: &["base", "base.via_alias"],
            cube_table_alias: "base__via_alias",
            ..BASE
        },
    ),
    (
        "base.via_alias.count",
        Instance {
            cube_id: "base.via_alias",
            is_joined: true,
            path: &["base", "base.via_alias"],
            cube_table_alias: "base__via_alias",
            ..BASE
        },
    ),
    (
        "base.via_alias.via_alias_2.col",
        Instance {
            cube_id: "base.via_alias.via_alias_2",
            is_joined: true,
            path: &["base", "base.via_alias", "base.via_alias.via_alias_2"],
            cube_table_alias: "base__via_alias__via_alias_2",
            ..BASE
        },
    ),
    (
        "alias_target.via_alias_2.col",
        Instance {
            cube_id: "alias_target.via_alias_2",
            is_joined: true,
            cube_id_root: "alias_target",
            path: &["alias_target", "alias_target.via_alias_2"],
            cube_table_alias: "alias_target__via_alias_2",
            join_map: None,
        },
    ),
    (
        "base.via_sql_alias.col",
        Instance {
            cube_id: "base.via_sql_alias",
            is_joined: true,
            path: &["base", "base.via_sql_alias"],
            cube_table_alias: "base__via_sql_alias",
            ..BASE
        },
    ),
    (
        "sql_alias_cube.via_alias_from_sql_alias.col",
        Instance {
            cube_id: "sql_alias_cube.via_alias_from_sql_alias",
            is_joined: true,
            path: &["sql_alias_cube", "sql_alias_cube.via_alias_from_sql_alias"],
            cube_table_alias: "custom_alias__via_alias_from_sql_alias",
            ..SQL_ALIAS_CUBE
        },
    ),
    ("view.col", VIEW),
    ("view.via_alias_col", VIEW),
    ("view.view_proxy", VIEW),
    // A view whose only include is one hop long has an empty join map.
    (
        "view_of_view.col",
        Instance {
            cube_id: "view_of_view",
            is_joined: false,
            cube_id_root: "view_of_view",
            path: &["view_of_view"],
            cube_table_alias: "view_of_view",
            join_map: Some(&[]),
        },
    ),
];

#[test]
fn test_cube_instance() {
    let mut model = Model::new("cube_binding");
    check_table("cube instance", INSTANCES, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq(
            "cube_id",
            symbol.cube_id().to_string(),
            expected.cube_id.to_string(),
        );
        cells.eq(
            "is_joined",
            symbol.cube_id().is_joined(),
            expected.is_joined,
        );
        cells.eq(
            "cube_id_root",
            symbol.cube_id().root().to_string(),
            expected.cube_id_root.to_string(),
        );
        cells.eq(
            "path",
            symbol
                .path()
                .iter()
                .map(|cube| cube.to_string())
                .collect::<Vec<_>>(),
            strings(expected.path),
        );
        cells.eq(
            "cube_table_alias",
            symbol.compiled_path().cube().alias(),
            expected.cube_table_alias.to_string(),
        );
        cells.eq(
            "join_map",
            symbol.join_map().clone(),
            expected
                .join_map
                .map(|paths| paths.iter().map(|path| strings(path)).collect()),
        );
    });
}

/// The names a member is selected under. `canonical_alias` names the member's
/// column in a pre-aggregation table, which was built asking for no override,
/// so it equals `alias` unless the query overrides it.
struct Aliases {
    alias: &'static str,
    canonical_alias: &'static str,
}

const ALIASES: &[(&str, Aliases)] = &[
    (
        "base.col",
        Aliases {
            alias: "base__col",
            canonical_alias: "base__col",
        },
    ),
    (
        "sql_alias_cube.col",
        Aliases {
            alias: "custom_alias__col",
            canonical_alias: "custom_alias__col",
        },
    ),
    (
        "sql_alias_cube.Leading_capital",
        Aliases {
            alias: "custom_alias___leading_capital",
            canonical_alias: "custom_alias___leading_capital",
        },
    ),
    (
        "base.sql_alias_cube.col",
        Aliases {
            alias: "custom_alias__col",
            canonical_alias: "custom_alias__col",
        },
    ),
    (
        "base.via_alias.col",
        Aliases {
            alias: "base__via_alias__col",
            canonical_alias: "base__via_alias__col",
        },
    ),
    (
        "base.via_alias.via_alias_2.col",
        Aliases {
            alias: "base__via_alias__via_alias_2__col",
            canonical_alias: "base__via_alias__via_alias_2__col",
        },
    ),
    (
        "base.col_time.day",
        Aliases {
            alias: "base__col_time_day",
            canonical_alias: "base__col_time_day",
        },
    ),
    (
        "base.proxy_time.own_sql_month",
        Aliases {
            alias: "base__proxy_time_own_sql_month",
            canonical_alias: "base__proxy_time_own_sql_month",
        },
    ),
    (
        "base.segment_cube_ref",
        Aliases {
            alias: "base__segment_cube_ref",
            canonical_alias: "base__segment_cube_ref",
        },
    ),
    (
        "sql_alias_cube.seg",
        Aliases {
            alias: "custom_alias__seg",
            canonical_alias: "custom_alias__seg",
        },
    ),
    (
        "base.via_alias.seg",
        Aliases {
            alias: "base__via_alias__seg",
            canonical_alias: "base__via_alias__seg",
        },
    ),
    (
        "base.via_sql_alias.col",
        Aliases {
            alias: "base__via_sql_alias__col",
            canonical_alias: "base__via_sql_alias__col",
        },
    ),
    (
        "base.via_sql_alias.seg",
        Aliases {
            alias: "base__via_sql_alias__seg",
            canonical_alias: "base__via_sql_alias__seg",
        },
    ),
    (
        "sql_alias_cube.via_alias_from_sql_alias.col",
        Aliases {
            alias: "custom_alias__via_alias_from_sql_alias__col",
            canonical_alias: "custom_alias__via_alias_from_sql_alias__col",
        },
    ),
    (
        "sql_alias_cube.via_alias_from_sql_alias.seg",
        Aliases {
            alias: "custom_alias__via_alias_from_sql_alias__seg",
            canonical_alias: "custom_alias__via_alias_from_sql_alias__seg",
        },
    ),
    (
        "expr(base.col)",
        Aliases {
            alias: "expr",
            canonical_alias: "base__expr",
        },
    ),
    (
        "expr(sql_alias_cube.col)",
        Aliases {
            alias: "expr",
            canonical_alias: "custom_alias__expr",
        },
    ),
    (
        "expr(base.via_alias.col)",
        Aliases {
            alias: "expr",
            canonical_alias: "base__via_alias__expr",
        },
    ),
    (
        "expr(base.via_sql_alias.col)",
        Aliases {
            alias: "expr",
            canonical_alias: "base__via_sql_alias__expr",
        },
    ),
    (
        "expr(sql_alias_cube.via_alias_from_sql_alias.col)",
        Aliases {
            alias: "expr",
            canonical_alias: "custom_alias__via_alias_from_sql_alias__expr",
        },
    ),
    (
        "view.col",
        Aliases {
            alias: "view__col",
            canonical_alias: "view__col",
        },
    ),
    (
        "view.sql_alias_cube_Leading_capital",
        Aliases {
            alias: "view__sql_alias_cube__leading_capital",
            canonical_alias: "view__sql_alias_cube__leading_capital",
        },
    ),
    (
        "view.col_time.day",
        Aliases {
            alias: "view__col_time_day",
            canonical_alias: "view__col_time_day",
        },
    ),
];

#[test]
fn test_aliases() {
    let mut model = Model::new("cube_binding");
    check_table("aliases", ALIASES, |row, expected, cells| {
        let symbol = aliased_member(&mut model, row);
        cells.eq("alias", symbol.alias(), expected.alias.to_string());
        cells.eq(
            "canonical_alias",
            symbol.canonical_alias(),
            expected.canonical_alias.to_string(),
        );
    });
}

/// A member, or `expr(member)`: a query member expression on that member's
/// cube instance.
fn aliased_member(model: &mut Model, row: &str) -> Rc<MemberSymbol> {
    let Some(inner) = row.strip_prefix("expr(").and_then(|r| r.strip_suffix(')')) else {
        return model.member(row);
    };
    let symbol = model.member(inner);
    let expression = MemberExpressionSymbol::try_new(
        symbol.compiled_path().cube().clone(),
        "expr".to_string(),
        MemberExpressionExpression::PatchedSymbol(symbol.clone()),
        None,
        None,
        symbol.path().clone(),
    )
    .unwrap();
    MemberSymbol::new_member_expression(expression)
}

/// `member_to_alias` overrides a query asks for.
const ALIAS_OVERRIDES: &[(&str, &str)] = &[
    ("base.col", "override_col"),
    ("base.col_time", "override_time"),
    ("sql_alias_cube.Leading_capital", "Override_capital"),
    ("base.via_alias.col", "override_joined"),
    ("sql_alias_cube.seg", "override_seg"),
    ("view.count", "override_view"),
];

/// An override replaces `alias` only.
const OVERRIDDEN_ALIASES: &[(&str, Aliases)] = &[
    (
        "base.col",
        Aliases {
            alias: "override_col",
            canonical_alias: "base__col",
        },
    ),
    // A time dimension appends its granularity to the override.
    (
        "base.col_time.day",
        Aliases {
            alias: "override_time_day",
            canonical_alias: "base__col_time_day",
        },
    ),
    // Used as given: no snake-casing.
    (
        "sql_alias_cube.Leading_capital",
        Aliases {
            alias: "Override_capital",
            canonical_alias: "custom_alias___leading_capital",
        },
    ),
    (
        "base.via_alias.col",
        Aliases {
            alias: "override_joined",
            canonical_alias: "base__via_alias__col",
        },
    ),
    (
        "sql_alias_cube.seg",
        Aliases {
            alias: "override_seg",
            canonical_alias: "custom_alias__seg",
        },
    ),
    (
        "view.count",
        Aliases {
            alias: "override_view",
            canonical_alias: "view__count",
        },
    ),
    // An override is per member: the member a view re-exports keeps its own.
    (
        "view.col",
        Aliases {
            alias: "view__col",
            canonical_alias: "view__col",
        },
    ),
];

#[test]
fn test_alias_overrides() {
    let mut model = Model::with_aliases("cube_binding", ALIAS_OVERRIDES);
    check_table(
        "alias overrides",
        OVERRIDDEN_ALIASES,
        |member, expected, cells| {
            let symbol = model.member(member);
            cells.eq("alias", symbol.alias(), expected.alias.to_string());
            cells.eq(
                "canonical_alias",
                symbol.canonical_alias(),
                expected.canonical_alias.to_string(),
            );
        },
    );
}

/// Whether reading the member needs its cube in the join, and the cube
/// references its SQL makes.
struct Ownership {
    owned_by_cube: bool,
    /// `get_cube_refs` as `Kind cube_id [path]`.
    cube_refs: &'static [&'static str],
}

const NOT_OWNED: Ownership = Ownership {
    owned_by_cube: false,
    cube_refs: &[],
};

const OWNERSHIP: &[(&str, Ownership)] = &[
    (
        "base.col",
        Ownership {
            owned_by_cube: true,
            ..NOT_OWNED
        },
    ),
    (
        "base.cube_ref",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name base [base]"],
        },
    ),
    ("base.calc", NOT_OWNED),
    ("base.proxy", NOT_OWNED),
    ("base.proxy_multi_stage", NOT_OWNED),
    ("base.proxy_case", NOT_OWNED),
    ("base.proxy_switch", NOT_OWNED),
    ("base.proxy_measure_sub_query", NOT_OWNED),
    (
        "base.count",
        Ownership {
            owned_by_cube: true,
            ..NOT_OWNED
        },
    ),
    (
        "base.col_sum",
        Ownership {
            owned_by_cube: true,
            ..NOT_OWNED
        },
    ),
    ("base.sum_of_member", NOT_OWNED),
    ("base.calc_measure", NOT_OWNED),
    ("base.proxy_measure_filtered", NOT_OWNED),
    (
        "base.count_filtered_by_cube_ref",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name base [base]"],
        },
    ),
    (
        "base.count_drill_filtered_by_cube_ref",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name base [base]"],
        },
    ),
    ("base.proxy_measure_multi_stage", NOT_OWNED),
    (
        "base.col_time.day",
        Ownership {
            owned_by_cube: true,
            ..NOT_OWNED
        },
    ),
    (
        "base.proxy_time.own_sql_month",
        Ownership {
            cube_refs: &["Name base [base]"],
            ..NOT_OWNED
        },
    ),
    (
        "base.segment_cube_ref",
        Ownership {
            cube_refs: &["Name base [base]"],
            ..NOT_OWNED
        },
    ),
    ("base.segment_proxy", NOT_OWNED),
    (
        "base.via_alias.cube_ref",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name base.via_alias [base.via_alias]"],
        },
    ),
    ("view.col", NOT_OWNED),
    ("view.view_calc", NOT_OWNED),
];

fn cube_ref(cube_ref: &CubeRef) -> String {
    let kind = match cube_ref {
        CubeRef::Name(_) => "Name",
        CubeRef::Table(_) => "Table",
    };
    let path = cube_ref
        .path()
        .iter()
        .map(|cube| cube.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    format!("{kind} {} [{path}]", cube_ref.cube_id())
}

#[test]
fn test_ownership() {
    let mut model = Model::new("cube_binding");
    check_table("ownership", OWNERSHIP, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq(
            "owned_by_cube",
            symbol.owned_by_cube(),
            expected.owned_by_cube,
        );
        cells.eq(
            "cube_refs",
            symbol
                .get_cube_refs()
                .iter()
                .map(cube_ref)
                .collect::<Vec<_>>(),
            strings(expected.cube_refs),
        );
    });
}

/// The join a member needs: the hints the join graph resolves, the joined
/// instances the planner attaches on top of it, and the resulting join tree.
struct Join {
    graph_hints: &'static [&'static str],
    joined: &'static [&'static str],
    /// The root cube, then each joined cube in join order.
    tree: &'static [&'static str],
}

const VIA_ALIAS_JOIN: Join = Join {
    graph_hints: &["base"],
    joined: &["base.via_alias"],
    tree: &["base", "base.via_alias"],
};

const TOP_VIA_ALIAS_JOIN: Join = Join {
    graph_hints: &["top -> base"],
    joined: &["base.via_alias"],
    tree: &["top", "base", "base.via_alias"],
};

// `{CUBE}` inside an instance is a cube ref whose path is the instance alone,
// while the member's own hint carries the full path. Both must give the same join.
const JOINS: &[(&str, Join)] = &[
    ("base.via_alias.col", VIA_ALIAS_JOIN),
    // The cube ref adds a second `base` hint: the same tree, but a different
    // join-tree cache key than `base.via_alias.col`.
    (
        "base.via_alias.cube_ref",
        Join {
            graph_hints: &["base", "base"],
            ..VIA_ALIAS_JOIN
        },
    ),
    ("base.via_alias.seg", VIA_ALIAS_JOIN),
    (
        "base.via_alias.via_alias_2.col",
        Join {
            joined: &["base.via_alias", "base.via_alias.via_alias_2"],
            tree: &["base", "base.via_alias", "base.via_alias.via_alias_2"],
            ..VIA_ALIAS_JOIN
        },
    ),
    ("top.base.via_alias.col", TOP_VIA_ALIAS_JOIN),
    // Here the extra `base` hint sits next to the member's path; the tree stays
    // the one the path gives.
    (
        "top.base.via_alias.cube_ref",
        Join {
            graph_hints: &["top -> base", "base"],
            ..TOP_VIA_ALIAS_JOIN
        },
    ),
    // A segment hints only its cube refs, so the plain-join prefix is lost, as
    // it is for a segment of a plain cube; another member has to bring `top`.
    ("top.base.via_alias.seg", VIA_ALIAS_JOIN),
    (
        "top.base.segment_cube_ref",
        Join {
            graph_hints: &["base"],
            joined: &[],
            tree: &["base"],
        },
    ),
];

fn graph_hint(hint: &JoinHintItem) -> String {
    match hint {
        JoinHintItem::Single(cube) => cube.clone(),
        JoinHintItem::Vector(path) => path.join(" -> "),
    }
}

#[test]
fn test_join() {
    let model = QueryModel::new("cube_binding_join");
    check_table("join", JOINS, |member, expected, cells| {
        let hints = collect_join_hints(&model.member(member)).unwrap();
        let (graph_hints, joined) = hints.split_joined();
        cells.eq(
            "graph_hints",
            graph_hints.iter().map(graph_hint).collect::<Vec<_>>(),
            strings(expected.graph_hints),
        );
        cells.eq(
            "joined",
            joined
                .iter()
                .map(|cube| cube.to_string())
                .collect::<Vec<_>>(),
            strings(expected.joined),
        );
        let (_, tree) = JoinTreeBuilder::new(model.state().clone())
            .build_for_hints(&hints)
            .unwrap();
        cells.eq(
            "tree",
            std::iter::once(tree.root().cube_id())
                .chain(tree.joins().iter().map(|join| join.cube().cube_id()))
                .map(|cube| cube.to_string())
                .collect::<Vec<_>>(),
            strings(expected.tree),
        );
    });
}
