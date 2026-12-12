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

const PK_REQUIRED: &str = "One or more Primary key is required for 'customers' cube";

fn context() -> TestContext {
    TestContext::new(MockSchema::from_yaml(SCHEMA).unwrap()).unwrap()
}

fn error(query: &str) -> String {
    match context().build_sql(query) {
        Ok(sql) => panic!("expected an error, got SQL:\n{sql}"),
        Err(e) => e.message,
    }
}

#[test]
fn test_multiplied_max_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - customers.max_age
        dimensions:
          - orders.status
    "});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_multiplied_min_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - customers.min_age
        dimensions:
          - orders.status
    "});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_multiplied_string_measure_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - customers.names
        dimensions:
          - orders.status
    "});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_subquery_dimension_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - orders.count
        dimensions:
          - customers.visit_count
    "});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_subquery_dimension_alone_without_primary_key_fails() {
    let message = error(indoc! {"
        dimensions:
          - customers.visit_count
    "});
    assert_eq!(message, PK_REQUIRED);
}

// Rows that are not multiplied need no key: these queries keep working.

#[test]
fn test_max_without_primary_key_on_own_cube() {
    let sql = context()
        .build_sql(indoc! {"
            measures:
              - customers.max_age
            dimensions:
              - customers.age
        "})
        .unwrap();
    assert!(!sql.contains("1 = 1"), "{sql}");
}

#[test]
fn test_count_distinct_without_primary_key_under_multiplication() {
    let sql = context()
        .build_sql(indoc! {"
            measures:
              - customers.unique_ages
            dimensions:
              - orders.status
        "})
        .unwrap();
    assert!(!sql.contains("1 = 1"), "{sql}");
}

#[test]
fn test_measure_of_keyed_cube_by_dimension_of_cube_without_primary_key() {
    let sql = context()
        .build_sql(indoc! {"
            measures:
              - orders.count
            dimensions:
              - customers.age
        "})
        .unwrap();
    assert!(!sql.contains("1 = 1"), "{sql}");
}

#[test]
fn test_view_member_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - orders_view.max_age
        dimensions:
          - orders_view.status
    "});
    assert_eq!(message, PK_REQUIRED);

    let message = error(indoc! {"
        dimensions:
          - orders_view.visit_count
    "});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_aliased_join_names_the_target_cube() {
    let message = error(indoc! {"
        measures:
          - orders.buyer.max_age
        dimensions:
          - orders.status
    "});
    assert_eq!(
        message,
        "One or more Primary key is required for 'people' cube"
    );
}

#[test]
fn test_subquery_dimension_in_filter_without_primary_key_fails() {
    let message = error(indoc! {r#"
        measures:
          - orders.count
        filters:
          - member: customers.visit_count
            operator: gt
            values:
              - "1"
    "#});
    assert_eq!(message, PK_REQUIRED);
}

#[test]
fn test_pre_aggregation_build_without_primary_key_fails() {
    let message = error(indoc! {"
        measures:
          - customers.max_age
        dimensions:
          - orders.status
        pre_aggregation_query: true
    "});
    assert_eq!(message, PK_REQUIRED);
}
