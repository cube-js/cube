use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

// A fact joins one calendar twice under join aliases, and its `sql` restates a
// filter on each role on that role's own date. FILTER_PARAMS names a role by
// the member's path through its alias.
fn schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: dates_dim
              dimensions:
                  - name: dt_ts
                    type: time
                    sql: dt_ts
                    primary_key: true
                  - name: dt_year
                    type: string
                    sql: dt_year
            - name: subscriptions
              sql: \"SELECT * FROM subscriptions WHERE {FILTER_PARAMS_COLUMN:subscriptions.purchase_calendar.dt_year:purchase_year} AND {FILTER_PARAMS_COLUMN:subscriptions.cancel_calendar.dt_year:cancel_year} AND {FILTER_PARAMS_COLUMN:subscriptions.cancel_calendar.dt_ts:cancel_date}\"
              joins:
                  - name: calendar
                    alias: purchase_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.purchase_date = {purchase_calendar.dt_ts}\"
                  - name: calendar
                    alias: cancel_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.cancel_date = {cancel_calendar.dt_ts}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
        views:
            - name: biz
              dimensions:
                  - name: year
                    shared: true
              cubes:
                  - join_path: subscriptions
                    alias: cancels
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        year: subscriptions.cancel_calendar.dt_year
            - name: ledger
              cubes:
                  - join_path: subscriptions
                    includes:
                        - count
                  - join_path: subscriptions.cancel_calendar
                    prefix: true
                    includes:
                        - dt_year
    "})
    .unwrap()
}

fn fact_scan(query: &str) -> String {
    scan_of(query, "subscriptions")
}

fn scan_of(query: &str, table: &str) -> String {
    let ctx = TestContext::new(schema()).unwrap();
    let (sql, _) = ctx.build_sql_and_params(query).unwrap();
    let start = sql
        .find(&format!("SELECT * FROM {table} WHERE "))
        .unwrap_or_else(|| panic!("no fact scan\nsql: {sql}"));
    let scan = &sql[start..];
    scan[..scan.find(")  AS").unwrap_or(scan.len())].to_string()
}

fn year_filter(measure: &str, member: &str) -> String {
    format!(
        "measures: [{measure}]\nfilters:\n  - member: {member}\n    operator: equals\n    values: [\"2026\"]\n"
    )
}

#[test]
fn filter_on_a_role_pushes_into_that_roles_binding_only() {
    let scan = fact_scan(&year_filter(
        "subscriptions.count",
        "subscriptions.cancel_calendar.dt_year",
    ));
    assert_eq!(
        scan,
        "SELECT * FROM subscriptions WHERE 1 = 1 AND (cancel_year = $1) AND 1 = 1"
    );
}

#[test]
fn filter_on_the_other_role_pushes_into_its_own_binding() {
    let scan = fact_scan(&year_filter(
        "subscriptions.count",
        "subscriptions.purchase_calendar.dt_year",
    ));
    assert_eq!(
        scan,
        "SELECT * FROM subscriptions WHERE (purchase_year = $1) AND 1 = 1 AND 1 = 1"
    );
}

#[test]
fn date_range_on_a_roles_time_dimension_pushes_into_its_binding() {
    let scan = fact_scan(indoc! {"
        measures: [subscriptions.count]
        time_dimensions:
          - dimension: subscriptions.cancel_calendar.dt_ts
            dateRange: [\"2026-01-01\", \"2026-01-31\"]
    "});
    assert!(
        scan.ends_with("1 = 1 AND 1 = 1 AND (cancel_date >= $1::timestamptz AND cancel_date <= $2::timestamptz)"),
        "scan: {scan}"
    );
}

#[test]
fn filter_on_a_view_member_of_a_role_pushes_into_its_binding() {
    let scan = fact_scan(&year_filter(
        "ledger.count",
        "ledger.cancel_calendar_dt_year",
    ));
    assert!(scan.contains("AND (cancel_year = $1) AND"), "scan: {scan}");
}

#[test]
fn filter_on_a_shared_dimension_remapped_to_a_role_pushes_into_its_binding() {
    let scan = fact_scan(&year_filter("biz.cancels_count", "biz.year"));
    assert!(scan.contains("AND (cancel_year = $1) AND"), "scan: {scan}");
}

// A calendar reached through an alias binds a member of its own aliased join,
// and a member of `orders`, which it joins back. `orders` binds members of its
// plain joins at the root.
fn nested_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: periods
              sql_table: periods
              dimensions:
                  - name: year
                    type: string
                    sql: year
                    primary_key: true
            - name: calendar
              sql: \"SELECT * FROM dates WHERE {FILTER_PARAMS_COLUMN:calendar.fy.year:fy_year} AND {FILTER_PARAMS_COLUMN:orders.status:order_status}\"
              joins:
                  - name: periods
                    alias: fy
                    relationship: many_to_one
                    sql: \"{CUBE}.period_year = {fy.year}\"
                  - name: orders
                    relationship: one_to_many
                    sql: \"{CUBE}.dt_ts = {orders.ordered_at}\"
              dimensions:
                  - name: dt_ts
                    type: time
                    sql: dt_ts
                    primary_key: true
            - name: products
              sql_table: products
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: name
                    type: string
                    sql: name
            - name: people
              sql_table: people
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: name
                    type: string
                    sql: name
            - name: users
              sql_table: users
              joins:
                  - name: people
                    alias: manager
                    relationship: many_to_one
                    sql: \"{CUBE}.manager_id = {manager.id}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
            - name: orders
              sql: \"SELECT * FROM orders WHERE {FILTER_PARAMS_COLUMN:orders.products.name:product_name} AND {FILTER_PARAMS_COLUMN:orders.users.manager.name:manager_name}\"
              joins:
                  - name: products
                    relationship: many_to_one
                    sql: \"{CUBE}.product_id = {products.id}\"
                  - name: users
                    relationship: many_to_one
                    sql: \"{CUBE}.user_id = {users.id}\"
                  - name: calendar
                    alias: order_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.ordered_at = {order_calendar.dt_ts}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
                  - name: ordered_at
                    type: time
                    sql: ordered_at
              measures:
                  - name: count
                    type: count
    "})
    .unwrap()
}

fn nested_scan(query: &str, table: &str) -> String {
    let ctx = TestContext::new(nested_schema()).unwrap();
    let (sql, _) = ctx.build_sql_and_params(query).unwrap();
    let start = sql
        .find(&format!("SELECT * FROM {table} WHERE "))
        .unwrap_or_else(|| panic!("no {table} scan\nsql: {sql}"));
    let scan = &sql[start..];
    scan[..scan.find(")  AS").unwrap_or(scan.len())].to_string()
}

#[test]
fn instance_binds_a_path_from_its_own_cube_name() {
    let scan = nested_scan(
        &year_filter("orders.count", "orders.order_calendar.fy.year"),
        "dates",
    );
    assert_eq!(scan, "SELECT * FROM dates WHERE (fy_year = $1) AND 1 = 1");
}

// A two-part path names the query member, wherever the sql sits.
#[test]
fn instance_binds_a_two_part_path_to_the_query_member() {
    let scan = nested_scan(
        indoc! {"
            measures: [orders.count]
            dimensions: [orders.order_calendar.dt_ts]
            filters:
              - member: orders.status
                operator: equals
                values: [\"paid\"]
        "},
        "dates",
    );
    assert!(
        scan.starts_with("SELECT * FROM dates WHERE 1 = 1 AND (order_status = $"),
        "scan: {scan}"
    );
}

// At the root a plain join keeps naming its cube, as member references do.
#[test]
fn root_binds_a_plain_join_by_its_cube() {
    let scan = nested_scan(&year_filter("orders.count", "products.name"), "orders");
    assert_eq!(
        scan,
        "SELECT * FROM orders WHERE (product_name = $1) AND 1 = 1"
    );
}

#[test]
fn root_binds_an_alias_behind_a_plain_join() {
    let scan = nested_scan(&year_filter("orders.count", "users.manager.name"), "orders");
    assert_eq!(
        scan,
        "SELECT * FROM orders WHERE 1 = 1 AND (manager_name = $1)"
    );
}

#[test]
fn path_through_a_missing_join_is_an_error() {
    let ctx = TestContext::new(MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: dates
              dimensions:
                  - name: dt_year
                    type: string
                    sql: dt_year
                    primary_key: true
            - name: subscriptions
              sql: \"SELECT * FROM subscriptions WHERE {FILTER_PARAMS_COLUMN:subscriptions.cancel_calender.dt_year:cancel_year}\"
              joins:
                  - name: calendar
                    alias: cancel_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.cancel_year = {cancel_calendar.dt_year}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
    "}).unwrap())
    .unwrap();

    let err = ctx
        .build_sql_and_params("measures: [subscriptions.count]\n")
        .unwrap_err();
    assert!(
        err.message
            .contains("`cancel_calender` is not a join of cube `subscriptions`"),
        "error: {}",
        err.message
    );
}

// A two-part path naming no cube matches no filter, as before paths through
// aliases; only a path with steps is checked.
#[test]
fn two_part_path_naming_no_cube_stays_open() {
    let ctx = TestContext::new(
        MockSchema::from_yaml(indoc! {"
        cubes:
            - name: orders
              sql: \"SELECT * FROM orders WHERE {FILTER_PARAMS_COLUMN:ghost.status:status}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
    "})
        .unwrap(),
    )
    .unwrap();

    let (sql, _) = ctx
        .build_sql_and_params("measures: [orders.count]\n")
        .unwrap();
    assert!(
        sql.contains("SELECT * FROM orders WHERE 1 = 1"),
        "sql: {sql}"
    );
}

// A path with steps starts at a cube: a join alias is reached from its cube.
#[test]
fn path_with_steps_from_a_join_alias_is_an_error() {
    let ctx = TestContext::new(MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: dates
              dimensions:
                  - name: dt_year
                    type: string
                    sql: dt_year
                    primary_key: true
            - name: subscriptions
              sql: \"SELECT * FROM subscriptions WHERE {FILTER_PARAMS_COLUMN:cancel_calendar.calendar.dt_year:cancel_year}\"
              joins:
                  - name: calendar
                    alias: cancel_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.cancel_year = {cancel_calendar.dt_year}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
    "}).unwrap())
    .unwrap();

    let err = ctx
        .build_sql_and_params("measures: [subscriptions.count]\n")
        .unwrap_err();
    assert!(
        err.message.contains("`cancel_calendar` is not a cube"),
        "error: {}",
        err.message
    );
}

// The roles' bindings in one FILTER_GROUP, as a cube's `sql` has to state
// several bindings: a filter tree over both roles is restated as a whole.
fn grouped_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: dates_dim
              dimensions:
                  - name: dt_ts
                    type: time
                    sql: dt_ts
                    primary_key: true
            - name: subscriptions
              sql: \"SELECT * FROM subscriptions WHERE {FILTER_GROUP|FILTER_PARAMS_COLUMN:subscriptions.purchase_calendar.dt_ts:purchase_date|FILTER_PARAMS_COLUMN:subscriptions.cancel_calendar.dt_ts:cancel_date}\"
              joins:
                  - name: calendar
                    alias: purchase_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.purchase_date = {purchase_calendar.dt_ts}\"
                  - name: calendar
                    alias: cancel_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.cancel_date = {cancel_calendar.dt_ts}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
        views:
            - name: activity
              dimensions:
                  - name: day
                    shared: true
              cubes:
                  - join_path: subscriptions
                    alias: purchased
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: subscriptions.purchase_calendar.dt_ts
                  - join_path: subscriptions
                    alias: cancelled
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: subscriptions.cancel_calendar.dt_ts
    "})
    .unwrap()
}

fn grouped_scans(query: &str) -> Vec<String> {
    let ctx = TestContext::new(grouped_schema()).unwrap();
    let (sql, _) = ctx.build_sql_and_params(query).unwrap();
    sql.match_indices("SELECT * FROM subscriptions WHERE ")
        .map(|(start, _)| {
            let scan = &sql[start + "SELECT * FROM subscriptions WHERE ".len()..];
            scan[..scan.find(")  AS").unwrap_or(scan.len())].to_string()
        })
        .collect()
}

fn range(column: &str, from: usize) -> String {
    format!(
        "({column} >= ${from}::timestamptz AND {column} <= ${}::timestamptz)",
        from + 1
    )
}

fn january_on(member: &str) -> String {
    format!(
        "  - member: {member}\n    operator: inDateRange\n    values: [\"2026-01-01\", \"2026-01-31\"]\n"
    )
}

#[test]
fn group_restates_a_filter_on_one_role_only() {
    let scans = grouped_scans(&format!(
        "measures: [subscriptions.count]\nfilters:\n{}",
        january_on("subscriptions.cancel_calendar.dt_ts")
    ));
    assert_eq!(scans, vec![range("cancel_date", 1)]);
}

#[test]
fn group_restates_an_or_over_both_roles() {
    let scans = grouped_scans(&format!(
        "measures: [subscriptions.count]\nfilters:\n  - or:\n  {}  {}",
        january_on("subscriptions.purchase_calendar.dt_ts").replace("\n  ", "\n    "),
        january_on("subscriptions.cancel_calendar.dt_ts").replace("\n  ", "\n    ")
    ));
    assert_eq!(
        scans,
        vec![format!(
            "({} OR {})",
            range("purchase_date", 1),
            range("cancel_date", 3)
        )]
    );
}

#[test]
fn group_restates_filters_on_both_roles() {
    let scans = grouped_scans(&format!(
        "measures: [subscriptions.count]\nfilters:\n{}{}",
        january_on("subscriptions.purchase_calendar.dt_ts"),
        january_on("subscriptions.cancel_calendar.dt_ts")
    ));
    assert_eq!(
        scans,
        vec![format!(
            "({} AND {})",
            range("purchase_date", 1),
            range("cancel_date", 3)
        )]
    );
}

#[test]
fn group_restates_a_shared_dimension_remapped_per_branch_onto_its_role() {
    let mut scans = grouped_scans(&format!(
        "measures: [activity.purchased_count, activity.cancelled_count]\nfilters:\n{}",
        january_on("activity.day")
    ));
    scans.sort();
    assert_eq!(scans.len(), 2, "scans: {scans:?}");
    assert!(scans[0].starts_with("(cancel_date >="), "scans: {scans:?}");
    assert!(
        scans[1].starts_with("(purchase_date >="),
        "scans: {scans:?}"
    );
    assert!(
        scans
            .iter()
            .all(|s| !(s.contains("cancel_date") && s.contains("purchase_date"))),
        "a branch restated the other role\nscans: {scans:?}"
    );
}
