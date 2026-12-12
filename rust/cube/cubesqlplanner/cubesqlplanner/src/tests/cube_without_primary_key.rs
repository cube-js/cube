//! A cube without a primary key compiles as long as it has no measure the
//! join graph treats as multiplied. Joining its rows back by key is then
//! impossible, so a query that needs it must fail rather than join on nothing.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const SCHEMA: &str = indoc! {r#"
    cubes:
      - name: orders
        sql: "SELECT * FROM orders"
        joins:
          - name: customers
            relationship: many_to_one
            sql: "{CUBE}.customer_id = {customers.id}"
          - name: people
            alias: buyer
            relationship: many_to_one
            sql: "{CUBE}.buyer_id = {buyer}.id"
        dimensions:
          - name: id
            type: number
            sql: id
            primary_key: true
          - name: status
            type: string
            sql: status
        measures:
          - name: count
            type: count

      - name: customers
        sql: "SELECT * FROM customers"
        joins:
          - name: visits
            relationship: one_to_many
            sql: "{CUBE}.id = {visits.customer_id}"
          - name: regions
            relationship: many_to_one
            sql: "{CUBE}.region_id = {regions.id}"
        dimensions:
          - name: id
            type: number
            sql: id
          - name: age
            type: number
            sql: age
          - name: visit_count
            type: number
            sql: "{visits.count}"
            sub_query: true
        measures:
          - name: max_age
            type: max
            sql: age
          - name: min_age
            type: min
            sql: age
          - name: names
            type: string
            sql: "string_agg(name, ',')"
          - name: unique_ages
            type: count_distinct
            sql: age
          - name: max_region_rank
            type: max
            sql: "{regions.rank}"
          - name: max_age_stage
            type: max
            sql: "{max_age}"
            multi_stage: true

      - name: visits
        sql: "SELECT * FROM visits"
        dimensions:
          - name: id
            type: number
            sql: id
            primary_key: true
          - name: customer_id
            type: number
            sql: customer_id
        measures:
          - name: count
            type: count

      - name: regions
        sql: "SELECT * FROM regions"
        dimensions:
          - name: id
            type: number
            sql: id
            primary_key: true
          - name: rank
            type: number
            sql: rank

      - name: people
        sql: "SELECT * FROM people"
        dimensions:
          - name: id
            type: number
            sql: id
        measures:
          - name: max_age
            type: max
            sql: age

    views:
      - name: orders_view
        cubes:
          - join_path: orders
            includes:
              - status
          - join_path: orders.customers
            includes:
              - max_age
              - visit_count
"#};

fn context() -> TestContext {
    TestContext::new(MockSchema::from_yaml(SCHEMA).unwrap()).unwrap()
}

#[test]
fn test_join_back_without_primary_key_fails() {
    let ctx = context();
    for query in [
        // `max`, `min` and `string` measures on the multiplied side of a join
        "measures: [customers.max_age]\ndimensions: [orders.status]",
        "measures: [customers.min_age]\ndimensions: [orders.status]",
        "measures: [customers.names]\ndimensions: [orders.status]",
        // A measure that reads another cube, and a multi-stage measure
        "measures: [customers.max_region_rank]\ndimensions: [orders.status]",
        "measures: [customers.max_age_stage]\ndimensions: [orders.status]",
        // The same through a view
        "measures: [orders_view.max_age]\ndimensions: [orders_view.status]",
        // A rollup build
        "measures: [customers.max_age]\ndimensions: [orders.status]\npre_aggregation_query: true",
        // A subquery dimension, alone, with a measure, in a filter, in a view
        "dimensions: [customers.visit_count]",
        "measures: [orders.count]\ndimensions: [customers.visit_count]",
        "measures: [orders.count]\nfilters: [{member: customers.visit_count, operator: gt, values: ['1']}]",
        "dimensions: [orders_view.visit_count]",
    ] {
        assert_eq!(
            ctx.build_sql(query).unwrap_err().message,
            "One or more Primary key is required for 'customers' cube",
            "{query}"
        );
    }
}

#[test]
fn test_aliased_join_names_the_target_cube() {
    let message = context()
        .build_sql("measures: [orders.buyer.max_age]\ndimensions: [orders.status]")
        .unwrap_err()
        .message;
    assert_eq!(
        message,
        "One or more Primary key is required for 'people' cube"
    );
}

#[test]
fn test_rows_that_are_not_multiplied_need_no_primary_key() {
    let ctx = context();
    for query in [
        // The cube queried alone
        "measures: [customers.max_age]\ndimensions: [customers.age]",
        // A distinct count stays in the main query under multiplication
        "measures: [customers.unique_ages]\ndimensions: [orders.status]",
        // Its dimensions with a measure of a keyed cube
        "measures: [orders.count]\ndimensions: [customers.age]",
    ] {
        let sql = ctx.build_sql(query).unwrap();
        // No join-back: neither a keys subquery nor an always-true join
        assert!(
            !sql.contains("AS \"keys\"") && !sql.contains("1 = 1"),
            "{query}\n{sql}"
        );
    }
}

// A rollup join reads each cube's own rollup and joins them on the join's
// members, never by primary key, so it serves the query without one.
const ROLLUP_JOIN_SCHEMA: &str = r#"
cubes:
  - name: orders
    sql: "SELECT * FROM orders"
    joins:
      - name: customers
        relationship: many_to_one
        sql: "{CUBE.customer_id} = {customers.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: status
        type: string
        sql: status
      - name: customer_id
        type: number
        sql: customer_id
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: orders_rollup
        type: rollup
        measures:
          - count
        dimensions:
          - status
          - customer_id
      - name: joined
        type: rollupJoin
        measures:
          - customers.max_age
        dimensions:
          - status
        rollups:
          - orders.orders_rollup
          - customers.customers_rollup
  - name: customers
    sql: "SELECT * FROM customers"
    dimensions:
      - name: id
        type: number
        sql: id
      - name: age
        type: number
        sql: age
    measures:
      - name: max_age
        type: max
        sql: age
    pre_aggregations:
      - name: customers_rollup
        type: rollup
        measures:
          - max_age
        dimensions:
          - id
"#;

#[test]
fn test_rollup_join_serves_cube_without_primary_key() {
    let ctx = TestContext::new(MockSchema::from_yaml(ROLLUP_JOIN_SCHEMA).unwrap()).unwrap();
    let (sql, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(
            "measures: [customers.max_age]\ndimensions: [orders.status]",
        )
        .unwrap();
    assert_eq!(pre_aggregations.len(), 1, "{sql}");
    assert!(sql.contains("customers__customers_rollup"), "{sql}");
    assert!(!sql.contains("1 = 1"), "{sql}");
}

#[test]
fn test_rollup_join_that_does_not_match_still_fails() {
    let ctx = TestContext::new(MockSchema::from_yaml(ROLLUP_JOIN_SCHEMA).unwrap()).unwrap();
    // `customers.age` is in neither rollup
    let message = ctx
        .build_sql("measures: [customers.max_age]\ndimensions: [orders.status, customers.age]")
        .unwrap_err()
        .message;
    assert_eq!(
        message,
        "One or more Primary key is required for 'customers' cube"
    );
}
