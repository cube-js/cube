//! Where a member lives — the cube instance it belongs to, the join path
//! leading to it, the names it is selected under — and whether reading it
//! needs its cube in the join.

use super::Model;
use crate::planner::{CubeRef, MemberSymbol};
use crate::tests::contract::table::{check_table, Cells};
use std::rc::Rc;

struct Location {
    cube_id: &'static str,
    is_joined: bool,
    /// `CubeId::root`: the cube a joined instance hangs off.
    root: &'static str,
    /// `CompiledMemberPath::cube().alias()`.
    cube_alias: &'static str,
    path: &'static [&'static str],
    alias: &'static str,
    canonical_alias: &'static str,
    join_map: Option<&'static [&'static [&'static str]]>,
    owned_by_cube: bool,
    /// `get_cube_refs` as `Kind cube_id [path]`.
    cube_refs: &'static [&'static str],
}

const ORDERS_VIEW_JOIN_MAP: Option<&[&[&str]]> =
    Some(&[&["orders", "customers"], &["orders", "manager"]]);

const LOCATIONS: &[(&str, Location)] = &[
    // --- A root cube ---
    (
        "orders.status",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__status",
            canonical_alias: "orders__status",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_upper",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__status_upper",
            canonical_alias: "orders__status_upper",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    // Calculated over other members and proxies read no column of their own.
    (
        "orders.status_label",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__status_label",
            canonical_alias: "orders__status_label",
            join_map: None,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.status_proxy",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__status_proxy",
            canonical_alias: "orders__status_proxy",
            join_map: None,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.customer_name",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__customer_name",
            canonical_alias: "orders__customer_name",
            join_map: None,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    // A measure with no SQL or with SQL naming no member is owned.
    (
        "orders.count",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__count",
            canonical_alias: "orders__count",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.total_amount",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__total_amount",
            canonical_alias: "orders__total_amount",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // A measure filter reading `{CUBE}` counts as a cube reference.
    (
        "orders.large_count",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__large_count",
            canonical_alias: "orders__large_count",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &["Name orders [orders]"],
        },
    ),
    (
        "orders.amount_per_order",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__amount_per_order",
            canonical_alias: "orders__amount_per_order",
            join_map: None,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders.created_at.day",
        Location {
            cube_id: "orders",
            is_joined: false,
            root: "orders",
            cube_alias: "orders",
            path: &["orders"],
            alias: "orders__created_at_day",
            canonical_alias: "orders__created_at_day",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // --- A cube with `sql_alias` ---
    (
        "customers.name",
        Location {
            cube_id: "customers",
            is_joined: false,
            root: "customers",
            cube_alias: "cust",
            path: &["customers"],
            alias: "cust__name",
            canonical_alias: "cust__name",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // Known: the JS snake-caser turns a leading capital into `_lowercase`.
    (
        "customers.Region",
        Location {
            cube_id: "customers",
            is_joined: false,
            root: "customers",
            cube_alias: "cust",
            path: &["customers"],
            alias: "cust___region",
            canonical_alias: "cust___region",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // Through a plain join the member keeps its cube's identity; only the
    // path records the join.
    (
        "orders.customers.name",
        Location {
            cube_id: "customers",
            is_joined: false,
            root: "customers",
            cube_alias: "cust",
            path: &["orders", "customers"],
            alias: "cust__name",
            canonical_alias: "cust__name",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // --- A joined instance: `users` reached through the aliased join `manager` ---
    (
        "users.name",
        Location {
            cube_id: "users",
            is_joined: false,
            root: "users",
            cube_alias: "users",
            path: &["users"],
            alias: "users__name",
            canonical_alias: "users__name",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    (
        "orders.manager.name",
        Location {
            cube_id: "orders.manager",
            is_joined: true,
            root: "orders",
            cube_alias: "orders__manager",
            path: &["orders", "orders.manager"],
            alias: "orders__manager__name",
            canonical_alias: "orders__manager__name",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // Known: the cube reference's path is the instance alone, while the
    // member's path starts at the root.
    (
        "orders.manager.name_upper",
        Location {
            cube_id: "orders.manager",
            is_joined: true,
            root: "orders",
            cube_alias: "orders__manager",
            path: &["orders", "orders.manager"],
            alias: "orders__manager__name_upper",
            canonical_alias: "orders__manager__name_upper",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &["Name orders.manager [orders.manager]"],
        },
    ),
    (
        "orders.manager.count",
        Location {
            cube_id: "orders.manager",
            is_joined: true,
            root: "orders",
            cube_alias: "orders__manager",
            path: &["orders", "orders.manager"],
            alias: "orders__manager__count",
            canonical_alias: "orders__manager__count",
            join_map: None,
            owned_by_cube: true,
            cube_refs: &[],
        },
    ),
    // --- View members: located on the view, owned by no cube ---
    (
        "orders_view.status",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__status",
            canonical_alias: "orders_view__status",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.count",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__count",
            canonical_alias: "orders_view__count",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.created_at.day",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__created_at_day",
            canonical_alias: "orders_view__created_at_day",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.manager_name",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__manager_name",
            canonical_alias: "orders_view__manager_name",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    // Known: a capital inside the view name of a prefixed member gives a
    // double underscore, not the leading-capital `_lowercase`.
    (
        "orders_view.customers_Region",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__customers__region",
            canonical_alias: "orders_view__customers__region",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.who",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__who",
            canonical_alias: "orders_view__who",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    (
        "orders_view.status_shout",
        Location {
            cube_id: "orders_view",
            is_joined: false,
            root: "orders_view",
            cube_alias: "orders_view",
            path: &["orders_view"],
            alias: "orders_view__status_shout",
            canonical_alias: "orders_view__status_shout",
            join_map: ORDERS_VIEW_JOIN_MAP,
            owned_by_cube: false,
            cube_refs: &[],
        },
    ),
    // A view whose only include is one hop long has an empty join map.
    (
        "orders_view_view.status",
        Location {
            cube_id: "orders_view_view",
            is_joined: false,
            root: "orders_view_view",
            cube_alias: "orders_view_view",
            path: &["orders_view_view"],
            alias: "orders_view_view__status",
            canonical_alias: "orders_view_view__status",
            join_map: Some(&[]),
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

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

fn check_location(symbol: &Rc<MemberSymbol>, expected: &Location, cells: &mut Cells) {
    let compiled_path = symbol.compiled_path();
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
        "cube_alias",
        compiled_path.cube().alias(),
        expected.cube_alias.to_string(),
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
    cells.eq("alias", symbol.alias(), expected.alias.to_string());
    cells.eq(
        "canonical_alias",
        symbol.canonical_alias(),
        expected.canonical_alias.to_string(),
    );
    cells.eq(
        "join_map",
        symbol.join_map().clone(),
        expected
            .join_map
            .map(|paths| paths.iter().map(|path| strings(path)).collect()),
    );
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
}

#[test]
fn test_member_location() {
    let mut model = Model::base();
    check_table("member location", LOCATIONS, |member, expected, cells| {
        let symbol = model.member(member);
        check_location(&symbol, expected, cells);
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

/// An override replaces `alias` only; `canonical_alias` names the member's
/// column in a pre-aggregation table, which was built asking for none.
struct Aliases {
    alias: &'static str,
    canonical_alias: &'static str,
}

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
