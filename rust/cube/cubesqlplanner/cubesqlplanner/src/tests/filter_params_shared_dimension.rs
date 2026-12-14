use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

// One fact with two date roles, each pushed down into the fact's `sql` by its
// own FILTER_PARAMS binding. The view's shared `day` is remapped per role.
fn own_dates_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: tickets
              sql: \"SELECT * FROM tickets WHERE {FILTER_PARAMS_COLUMN:tickets.opened_at:opened_at} AND {FILTER_PARAMS_COLUMN:tickets.resolved_at:resolved_at}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: opened_at
                    type: time
                    sql: opened_at
                  - name: resolved_at
                    type: time
                    sql: resolved_at
              measures:
                  - name: count
                    type: count
        views:
            - name: support
              dimensions:
                  - name: day
                    shared: true
              cubes:
                  - join_path: tickets
                    alias: opened
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.opened_at
                  - join_path: tickets
                    alias: resolved
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.resolved_at
    "})
    .unwrap()
}

// A fact whose `sql` pushes a calendar filter down onto its own date column,
// with the view's shared `day` remapped to that calendar.
fn calendar_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: calendar
              dimensions:
                  - name: date
                    type: time
                    sql: date
                    primary_key: true
            - name: tickets
              sql: \"SELECT * FROM tickets WHERE {FILTER_PARAMS_COLUMN:calendar.date:opened_at}\"
              joins:
                  - name: calendar
                    sql: \"{CUBE}.opened_at = {calendar.date}\"
                    relationship: many_to_one
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
        views:
            - name: support
              dimensions:
                  - name: day
                    shared: true
              cubes:
                  - join_path: tickets
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.calendar.date
    "})
    .unwrap()
}

const DATE_RANGE: &str = "dateRange: [\"2026-01-01\", \"2026-01-31\"]";

fn time_dimension_query(measures: &[&str]) -> String {
    let measures = measures
        .iter()
        .map(|m| format!("  - {m}\n"))
        .collect::<String>();
    format!(
        "measures:\n{measures}time_dimensions:\n  - dimension: support.day\n    granularity: day\n    {DATE_RANGE}\n"
    )
}

fn fact_scans(sql: &str) -> Vec<&str> {
    sql.match_indices("SELECT * FROM tickets WHERE ")
        .map(|(start, _)| {
            let scan = &sql[start..];
            &scan[..scan.find(")  AS").unwrap_or(scan.len())]
        })
        .collect()
}

#[test]
fn each_role_pushes_the_shared_dimension_filter_into_its_own_binding() {
    let ctx = TestContext::new(own_dates_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&[
            "support.opened_count",
            "support.resolved_count",
        ]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 2, "one fact scan per role\nsql: {sql}");
    let opened = scans.iter().find(|s| s.contains("(opened_at >=")).unwrap();
    let resolved = scans
        .iter()
        .find(|s| s.contains("(resolved_at >="))
        .unwrap();
    assert!(
        opened.ends_with("AND 1 = 1"),
        "the opened leg must leave the resolved binding open\nscan: {opened}"
    );
    assert!(
        resolved.contains("WHERE 1 = 1 AND"),
        "the resolved leg must leave the opened binding open\nscan: {resolved}"
    );
}

#[test]
fn one_role_pushes_the_shared_dimension_filter_into_its_binding_only() {
    let ctx = TestContext::new(own_dates_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&["support.resolved_count"]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(
        scans[0].contains("WHERE 1 = 1 AND (resolved_at >="),
        "scan: {}",
        scans[0]
    );
}

#[test]
fn shared_dimension_remapped_to_a_calendar_pushes_its_filter_into_the_fact() {
    let ctx = TestContext::new(calendar_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&["support.count"]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(
        scans[0].contains("WHERE (opened_at >="),
        "the calendar filter must render inside the fact's sql\nscan: {}",
        scans[0]
    );
}

// A view whose shared `day` is remapped per branch onto a calendar reached by
// a different join map: two aliases of one fact, an alias of another fact and
// a plain join of a third. Each fact binds its own path in its `sql`.
fn join_maps_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: calendar
              dimensions:
                  - name: date
                    type: time
                    sql: date
                    primary_key: true
            - name: subscriptions
              sql: \"SELECT * FROM subscriptions WHERE {FILTER_PARAMS_COLUMN:subscriptions.purchase_calendar.date:purchase_date} AND {FILTER_PARAMS_COLUMN:subscriptions.cancel_calendar.date:cancel_date}\"
              joins:
                  - name: calendar
                    alias: purchase_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.purchase_date = {purchase_calendar.date}\"
                  - name: calendar
                    alias: cancel_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.cancel_date = {cancel_calendar.date}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
            - name: payments
              sql: \"SELECT * FROM payments WHERE {FILTER_PARAMS_COLUMN:payments.paid_calendar.date:paid_at}\"
              joins:
                  - name: calendar
                    alias: paid_calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.paid_at = {paid_calendar.date}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
            - name: refunds
              sql: \"SELECT * FROM refunds WHERE {FILTER_PARAMS_COLUMN:calendar.date:refunded_at}\"
              joins:
                  - name: calendar
                    relationship: many_to_one
                    sql: \"{CUBE}.refunded_at = {calendar.date}\"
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
                        day: subscriptions.purchase_calendar.date
                  - join_path: subscriptions
                    alias: cancelled
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: subscriptions.cancel_calendar.date
                  - join_path: payments
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: payments.paid_calendar.date
                  - join_path: refunds
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: refunds.calendar.date
    "})
    .unwrap()
}

const ALL_BRANCHES: [&str; 4] = [
    "activity.purchased_count",
    "activity.cancelled_count",
    "activity.payments_count",
    "activity.refunds_count",
];

fn join_maps_sql(query: &str) -> String {
    let ctx = TestContext::new(join_maps_schema()).unwrap();
    ctx.build_sql_and_params(query).unwrap().0
}

fn day_query(measures: &[&str], day: &str) -> String {
    let measures = measures
        .iter()
        .map(|m| format!("  - {m}\n"))
        .collect::<String>();
    format!("measures:\n{measures}{day}")
}

const DAY_TIME_DIMENSION: &str = "time_dimensions:\n  - dimension: activity.day\n    granularity: day\n    dateRange: [\"2026-01-01\", \"2026-01-31\"]\n";
const DAY_FILTER: &str = "filters:\n  - member: activity.day\n    operator: inDateRange\n    values: [\"2026-01-01\", \"2026-01-31\"]\n";

fn scans_of<'a>(sql: &'a str, table: &str) -> Vec<&'a str> {
    sql.match_indices(&format!("SELECT * FROM {table} WHERE "))
        .map(|(start, _)| {
            let scan = &sql[start..];
            &scan[..scan.find(")  AS").unwrap_or(scan.len())]
        })
        .collect()
}

fn pushed(column: &str) -> String {
    format!("({column} >= $")
}

fn assert_subscription_branches(sql: &str) {
    let scans = scans_of(sql, "subscriptions");
    assert_eq!(
        scans.len(),
        2,
        "one scan per subscriptions branch\nsql: {sql}"
    );
    let purchased = scans
        .iter()
        .find(|s| s.contains(&pushed("purchase_date")))
        .unwrap_or_else(|| panic!("no scan binds purchase_date\nsql: {sql}"));
    let cancelled = scans
        .iter()
        .find(|s| s.contains(&pushed("cancel_date")))
        .unwrap_or_else(|| panic!("no scan binds cancel_date\nsql: {sql}"));
    assert!(purchased.ends_with("AND 1 = 1"), "scan: {purchased}");
    assert!(cancelled.contains("WHERE 1 = 1 AND"), "scan: {cancelled}");
}

fn assert_single_scan_binds(sql: &str, table: &str, column: &str) {
    let scans = scans_of(sql, table);
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(scans[0].contains(&pushed(column)), "scan: {}", scans[0]);
}

#[test]
fn every_branch_pushes_the_shared_day_into_its_own_join_map_binding() {
    let sql = join_maps_sql(&day_query(&ALL_BRANCHES, DAY_TIME_DIMENSION));

    assert_subscription_branches(&sql);
    assert_single_scan_binds(&sql, "payments", "paid_at");
    assert_single_scan_binds(&sql, "refunds", "refunded_at");
}

#[test]
fn a_filter_on_the_shared_day_pushes_into_every_branch_binding() {
    let sql = join_maps_sql(&day_query(&ALL_BRANCHES, DAY_FILTER));

    assert_subscription_branches(&sql);
    assert_single_scan_binds(&sql, "payments", "paid_at");
    assert_single_scan_binds(&sql, "refunds", "refunded_at");
}

#[test]
fn one_alias_branch_pushes_into_its_alias_binding_only() {
    let sql = join_maps_sql(&day_query(&["activity.cancelled_count"], DAY_FILTER));

    let scans = scans_of(&sql, "subscriptions");
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(
        scans[0].contains(&format!("WHERE 1 = 1 AND {}", pushed("cancel_date"))),
        "scan: {}",
        scans[0]
    );
}

#[test]
fn alias_branches_of_different_facts_push_into_their_own_bindings() {
    let sql = join_maps_sql(&day_query(
        &["activity.purchased_count", "activity.payments_count"],
        DAY_TIME_DIMENSION,
    ));

    let subscriptions = scans_of(&sql, "subscriptions");
    assert_eq!(subscriptions.len(), 1, "sql: {sql}");
    assert!(
        subscriptions[0].contains(&format!("WHERE {}", pushed("purchase_date")))
            && subscriptions[0].ends_with("AND 1 = 1"),
        "scan: {}",
        subscriptions[0]
    );
    assert_single_scan_binds(&sql, "payments", "paid_at");
}
