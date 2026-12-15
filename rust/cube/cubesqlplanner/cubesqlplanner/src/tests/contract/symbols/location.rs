//! Where a member lives — the cube instance it belongs to, the join path
//! leading to it, the names it is selected under — and whether reading it
//! needs its cube in the join. Each table answers one question; its rows go
//! through the cases that change the answer.

use super::Model;
use crate::planner::CubeRef;
use crate::tests::contract::table::check_table;

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

/// The cube instance a member belongs to. Rows go through the ways a cube is
/// reached.
struct Instance {
    cube_id: &'static str,
    is_joined: bool,
    /// `CubeId::root`: the cube a joined instance hangs off.
    root: &'static str,
    path: &'static [&'static str],
    /// `CompiledMemberPath::cube().alias()`.
    cube_alias: &'static str,
    join_map: Option<&'static [&'static [&'static str]]>,
}

const ORDERS_VIEW_JOIN_MAP: Option<&[&[&str]]> =
    Some(&[&["orders", "customers"], &["orders", "manager"]]);

const INSTANCES: &[(&str, Instance)] = &[
    (
        "orders.status",
        Instance {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            path: &["orders"],
            cube_alias: "orders",
            join_map: None,
        },
    ),
    (
        "orders.created_at.day",
        Instance {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            path: &["orders"],
            cube_alias: "orders",
            join_map: None,
        },
    ),
    (
        "orders.big_orders",
        Instance {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            path: &["orders"],
            cube_alias: "orders",
            join_map: None,
        },
    ),
    (
        "customers.name",
        Instance {
            cube_id: "customers",
            is_joined: false,
            root: "customers",
            path: &["customers"],
            cube_alias: "cust",
            join_map: None,
        },
    ),
    // Through a plain join the member keeps its cube's identity; only the
    // path records the join.
    (
        "orders.customers.name",
        Instance {
            cube_id: "customers",
            is_joined: false,
            root: "customers",
            path: &["orders", "customers"],
            cube_alias: "cust",
            join_map: None,
        },
    ),
    (
        "orders.manager.name",
        Instance {
            cube_id: "orders.manager",
            is_joined: true,
            root: "orders",
            path: &["orders", "orders.manager"],
            cube_alias: "orders__manager",
            join_map: None,
        },
    ),
    (
        "orders.manager.count",
        Instance {
            cube_id: "orders.manager",
            is_joined: true,
            root: "orders",
            path: &["orders", "orders.manager"],
            cube_alias: "orders__manager",
            join_map: None,
        },
    ),
    (
        "orders.manager.home_dept.name",
        Instance {
            cube_id: "orders.manager.home_dept",
            is_joined: true,
            root: "orders",
            path: &["orders", "orders.manager", "orders.manager.home_dept"],
            cube_alias: "orders__manager__home_dept",
            join_map: None,
        },
    ),
    (
        "users.home_dept.name",
        Instance {
            cube_id: "users.home_dept",
            is_joined: true,
            root: "users",
            path: &["users", "users.home_dept"],
            cube_alias: "users__home_dept",
            join_map: None,
        },
    ),
    (
        "orders_view.status",
        Instance {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            path: &["orders_view"],
            cube_alias: "orders_view",
            join_map: ORDERS_VIEW_JOIN_MAP,
        },
    ),
    (
        "orders_view.manager_name",
        Instance {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            path: &["orders_view"],
            cube_alias: "orders_view",
            join_map: ORDERS_VIEW_JOIN_MAP,
        },
    ),
    (
        "orders_view.status_view_proxy",
        Instance {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            path: &["orders_view"],
            cube_alias: "orders_view",
            join_map: ORDERS_VIEW_JOIN_MAP,
        },
    ),
    // A view whose only include is one hop long has an empty join map.
    (
        "orders_view_view.status",
        Instance {
            cube_id: "orders_view_view",
            is_joined: false,
            root: "orders_view_view",
            path: &["orders_view_view"],
            cube_alias: "orders_view_view",
            join_map: Some(&[]),
        },
    ),
];

#[test]
fn test_cube_instance() {
    let mut model = Model::base();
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
            "root",
            symbol.cube_id().root().to_string(),
            expected.root.to_string(),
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
            "cube_alias",
            symbol.compiled_path().cube().alias(),
            expected.cube_alias.to_string(),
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
        "orders.status",
        Aliases {
            alias: "orders__status",
            canonical_alias: "orders__status",
        },
    ),
    (
        "customers.name",
        Aliases {
            alias: "cust__name",
            canonical_alias: "cust__name",
        },
    ),
    // Known: the JS snake-caser turns a leading capital into `_lowercase`.
    (
        "customers.Region",
        Aliases {
            alias: "cust___region",
            canonical_alias: "cust___region",
        },
    ),
    (
        "orders.customers.name",
        Aliases {
            alias: "cust__name",
            canonical_alias: "cust__name",
        },
    ),
    (
        "orders.manager.name",
        Aliases {
            alias: "orders__manager__name",
            canonical_alias: "orders__manager__name",
        },
    ),
    (
        "orders.manager.home_dept.name",
        Aliases {
            alias: "orders__manager__home_dept__name",
            canonical_alias: "orders__manager__home_dept__name",
        },
    ),
    (
        "orders.created_at.day",
        Aliases {
            alias: "orders__created_at_day",
            canonical_alias: "orders__created_at_day",
        },
    ),
    (
        "orders.created_at_proxy.fiscal_month",
        Aliases {
            alias: "orders__created_at_proxy_fiscal_month",
            canonical_alias: "orders__created_at_proxy_fiscal_month",
        },
    ),
    (
        "orders.big_orders",
        Aliases {
            alias: "orders__big_orders",
            canonical_alias: "orders__big_orders",
        },
    ),
    (
        "orders_view.status",
        Aliases {
            alias: "orders_view__status",
            canonical_alias: "orders_view__status",
        },
    ),
    // Known: a capital inside the view name of a prefixed member gives a
    // double underscore, not the leading-capital `_lowercase`.
    (
        "orders_view.customers_Region",
        Aliases {
            alias: "orders_view__customers__region",
            canonical_alias: "orders_view__customers__region",
        },
    ),
    (
        "orders_view.created_at.day",
        Aliases {
            alias: "orders_view__created_at_day",
            canonical_alias: "orders_view__created_at_day",
        },
    ),
];

#[test]
fn test_aliases() {
    let mut model = Model::base();
    check_table("aliases", ALIASES, |member, expected, cells| {
        let symbol = model.member(member);
        cells.eq("alias", symbol.alias(), expected.alias.to_string());
        cells.eq(
            "canonical_alias",
            symbol.canonical_alias(),
            expected.canonical_alias.to_string(),
        );
    });
}

/// `member_to_alias` overrides a query asks for.
const ALIAS_OVERRIDES: &[(&str, &str)] = &[
    ("orders.status", "my_status"),
    ("orders.created_at", "created"),
    ("customers.Region", "Region"),
    ("orders.manager.name", "manager_name"),
    ("orders_view.count", "view_count"),
];

/// An override replaces `alias` only.
const OVERRIDDEN_ALIASES: &[(&str, Aliases)] = &[
    (
        "orders.status",
        Aliases {
            alias: "my_status",
            canonical_alias: "orders__status",
        },
    ),
    // A time dimension appends its granularity to the override.
    (
        "orders.created_at.day",
        Aliases {
            alias: "created_day",
            canonical_alias: "orders__created_at_day",
        },
    ),
    // Used as given: no snake-casing.
    (
        "customers.Region",
        Aliases {
            alias: "Region",
            canonical_alias: "cust___region",
        },
    ),
    (
        "orders.manager.name",
        Aliases {
            alias: "manager_name",
            canonical_alias: "orders__manager__name",
        },
    ),
    (
        "orders_view.count",
        Aliases {
            alias: "view_count",
            canonical_alias: "orders_view__count",
        },
    ),
    // An override is per member: the member a view re-exports keeps its own.
    (
        "orders_view.status",
        Aliases {
            alias: "orders_view__status",
            canonical_alias: "orders_view__status",
        },
    ),
];

#[test]
fn test_alias_overrides() {
    let mut model = Model::base_with_aliases(ALIAS_OVERRIDES);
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
/// references its SQL makes. Rows go through what a member's SQL reads.
struct Ownership {
    owned_by_cube: bool,
    /// `get_cube_refs` as `Kind cube_id [path]`.
    cube_refs: &'static [&'static str],
}

const OWNERSHIP: &[(&str, Ownership)] = &[
    (
        "orders.status",
        Ownership {
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_upper",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.status_calculated",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_proxy",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_proxy_multi_stage",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_proxy_case",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_proxy_switch",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.count_proxy_sub_query",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.count",
        Ownership {
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.total_amount",
        Ownership {
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.amount_sum_of_dimension",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.amount_per_order",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.total_amount_proxy_filtered",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.count_filtered_by_cube",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.count_drill_filtered_by_cube",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.total_amount_proxy_multi_stage",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.created_at.day",
        Ownership {
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // Known: a granularity with its own SQL reads the cube, yet ownership
    // comes from the base dimension alone.
    (
        "orders.created_at_proxy.fiscal_month",
        Ownership {
            owned_by_cube: false,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.big_orders",
        Ownership {
            owned_by_cube: false,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.big_orders_proxy",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    // Known: the cube reference's path is the instance alone, while the
    // member's path starts at the root.
    (
        "orders.manager.name_upper",
        Ownership {
            owned_by_cube: true,
            cube_refs: &["Name orders.manager [orders.manager]"],
        },
    ),
    (
        "orders_view.status",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.status_view_calculated",
        Ownership {
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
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
    let mut model = Model::base();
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
