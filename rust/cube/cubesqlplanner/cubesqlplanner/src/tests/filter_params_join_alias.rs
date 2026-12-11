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
            - name: refunds
              sql: \"SELECT * FROM refunds WHERE {FILTER_PARAMS_COLUMN:refund_calendar.dt_year:refund_year} AND {FILTER_PARAMS_COLUMN:calendar.dt_year:any_year}\"
              joins:
                  - name: calendar
                    alias: refund_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.refunded_at = {refund_calendar.dt_ts}\"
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

// Inside a cube's `sql` a path may start at the cube's own join alias. The
// calendar cube itself is not that role, so its binding stays open.
#[test]
fn path_from_the_cubes_own_join_alias_pushes_into_its_binding() {
    let scan = scan_of(
        &year_filter("refunds.count", "refunds.refund_calendar.dt_year"),
        "refunds",
    );
    assert_eq!(
        scan,
        "SELECT * FROM refunds WHERE (refund_year = $1) AND 1 = 1"
    );
}

// A calendar reached through an alias binds the members of its own joins: one
// aliased, one plain. `orders` binds members of its plain joins at the root.
fn nested_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: fiscal
              sql_table: fiscal_years
              dimensions:
                  - name: year
                    type: string
                    sql: year
                    primary_key: true
            - name: periods
              sql_table: periods
              dimensions:
                  - name: year
                    type: string
                    sql: year
                    primary_key: true
            - name: calendar
              sql: \"SELECT * FROM dates WHERE {FILTER_PARAMS_COLUMN:calendar.fy.year:fy_year} AND {FILTER_PARAMS_COLUMN:fiscal.year:fiscal_year}\"
              joins:
                  - name: periods
                    alias: fy
                    relationship: many_to_one
                    sql: \"{CUBE}.period_year = {fy.year}\"
                  - name: fiscal
                    relationship: many_to_one
                    sql: \"{CUBE}.fiscal_year = {fiscal.year}\"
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

#[test]
fn instance_binds_a_plain_join_of_its_cube() {
    let scan = nested_scan(
        &year_filter("orders.count", "orders.order_calendar.fiscal.year"),
        "dates",
    );
    assert_eq!(
        scan,
        "SELECT * FROM dates WHERE 1 = 1 AND (fiscal_year = $1)"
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

#[test]
fn path_from_another_cubes_join_alias_is_an_error() {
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
              sql_table: subscriptions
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
            - name: orders
              sql: \"SELECT * FROM orders WHERE {FILTER_PARAMS_COLUMN:cancel_calendar.dt_year:cancel_year}\"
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
        .build_sql_and_params("measures: [orders.count]\n")
        .unwrap_err();
    assert!(
        err.message
            .contains("`cancel_calendar` is neither a cube nor a join of cube `orders`"),
        "error: {}",
        err.message
    );
}
