use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/join_path_instances.yaml",
    ))
    .unwrap()
}

fn sql_with_instances(query: &str) -> String {
    context()
        .build_sql(&format!("{query}join_path_instances: true\n"))
        .unwrap()
}

const TWO_PATHS: &str = indoc! {r#"
    measures:
      - orders.count
    dimensions:
      - orders.products.brands.name
      - orders.stores.brands.name
"#};

#[test]
fn test_two_paths_share_one_join_without_the_flag() {
    let sql = context().build_sql(TWO_PATHS).unwrap();

    assert!(!sql.contains("orders__products__brands"), "{sql}");
    assert!(!sql.contains("orders__stores__brands"), "{sql}");
}

#[test]
fn test_two_paths_to_one_cube() {
    let sql = sql_with_instances(TWO_PATHS);

    assert!(
        sql.contains(r#"AS "orders__products__brands" ON "orders__products".brand_id = "orders__products__brands".id"#),
        "{sql}"
    );
    assert!(
        sql.contains(r#"AS "orders__stores__brands" ON "orders__stores".brand_id = "orders__stores__brands".id"#),
        "{sql}"
    );
    assert!(
        sql.contains(r#""orders__products__brands".name "orders__products__brands__name""#),
        "{sql}"
    );
    assert!(
        sql.contains(r#""orders__stores__brands".name "orders__stores__brands__name""#),
        "{sql}"
    );
}

#[test]
fn test_single_cube_reference_keeps_the_cube() {
    let sql = sql_with_instances(indoc! {r#"
        measures:
          - orders.count
        dimensions:
          - brands.name
    "#});

    // Products and stores both lead to brands; either path may be taken.
    assert!(sql.contains(r#"AS "brands" ON"#), "{sql}");
    assert!(!sql.contains(r#"AS "orders__"#), "{sql}");
}

#[test]
fn test_view_join_path_through_each_path() {
    let sql = sql_with_instances(indoc! {r#"
        measures:
          - orders_view.count
        dimensions:
          - orders_view.name
          - orders_view.id
    "#});

    assert!(
        sql.contains(r#""orders__products__brands".name "orders_view__name""#),
        "{sql}"
    );
    assert!(
        sql.contains(r#""orders__stores__brands".id "orders_view__id""#),
        "{sql}"
    );
}

#[test]
fn test_member_sql_path_from_its_cube() {
    let sql = sql_with_instances(indoc! {r#"
        measures:
          - orders.count
        dimensions:
          - orders.product_brand_name
          - orders.stores.brands.name
    "#});

    assert!(
        sql.contains(r#""orders__products__brands".name "orders__product_brand_name""#),
        "{sql}"
    );
    assert!(sql.contains(r#"AS "orders__stores__brands""#), "{sql}");
}

#[test]
fn test_path_below_an_alias() {
    let sql = sql_with_instances(indoc! {r#"
        measures:
          - orders.count
        dimensions:
          - orders.customer.regions.name
          - orders.products.brands.name
    "#});

    assert!(
        sql.contains(r#"AS "orders__customer__regions" ON "orders__customer".region_id = "orders__customer__regions".id"#),
        "{sql}"
    );
    assert!(sql.contains(r#"AS "orders__products__brands""#), "{sql}");
}

#[test]
fn test_measure_of_a_path_instance() {
    let sql = sql_with_instances(indoc! {r#"
        measures:
          - orders.products.brands.count
        dimensions:
          - orders.stores.brands.name
    "#});

    // Brands repeat across orders, so the count runs over distinct brands.
    assert!(
        sql.contains(
            r#"COUNT(DISTINCT "orders__products__brands".id) "orders__products__brands__count""#
        ),
        "{sql}"
    );
    assert!(sql.contains(r#"AS "orders__stores__brands""#), "{sql}");
}

#[test]
fn test_rollup_naming_the_path_serves_it() {
    let ctx = context();
    let (_, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - orders_view.count
            dimensions:
              - orders_view.name
            join_path_instances: true
        "#})
        .unwrap();
    assert_eq!(pre_aggregations.len(), 1);
    assert_eq!(pre_aggregations[0].name(), "by_product_brand");

    let (_, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - orders.count
            dimensions:
              - orders.stores.brands.name
            join_path_instances: true
        "#})
        .unwrap();
    assert!(pre_aggregations.is_empty());
}

#[test]
fn test_rollup_of_the_cube_serves_only_the_cube() {
    let ctx = context();
    let (_, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - brands.count
            dimensions:
              - brands.name
            join_path_instances: true
        "#})
        .unwrap();
    assert_eq!(pre_aggregations.len(), 1);
}

#[test]
fn test_rollup_of_plain_members_serves_the_same_path() {
    let ctx = context();
    let (sql, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - orders_products_view.count
            dimensions:
              - orders_products_view.name
            time_dimensions:
              - dimension: orders_products_view.released_at
                granularity: month
            join_path_instances: true
        "#})
        .unwrap();
    assert_eq!(pre_aggregations.len(), 1, "{sql}");
    assert_eq!(pre_aggregations[0].name(), "by_product");
    assert!(sql.contains(r#""products__name""#), "{sql}");
    assert!(sql.contains(r#""products__released_at_month""#), "{sql}");
}

#[test]
fn test_rollup_of_plain_members_does_not_serve_a_query_reading_both() {
    let ctx = context();
    let (sql, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - orders.count
            dimensions:
              - products.name
              - orders_products_view.name
            join_path_instances: true
        "#})
        .unwrap();
    assert!(pre_aggregations.is_empty(), "{sql}");
}

#[test]
fn test_rollup_of_plain_members_serves_the_plain_cube() {
    let ctx = context();
    let (sql, pre_aggregations) = ctx
        .build_sql_with_used_pre_aggregations(indoc! {r#"
            measures:
              - orders.count
            dimensions:
              - products.name
            join_path_instances: true
        "#})
        .unwrap();
    assert_eq!(pre_aggregations.len(), 1, "{sql}");
    assert_eq!(pre_aggregations[0].name(), "by_product");
}

fn filter_params_scan(join_path_instances: bool) -> String {
    let schema = MockSchema::from_yaml(indoc! {"
        cubes:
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
            - name: orders
              sql: \"SELECT * FROM orders WHERE {FILTER_PARAMS_COLUMN:orders.products.name:product_name}\"
              joins:
                  - name: products
                    relationship: many_to_one
                    sql: \"{CUBE}.product_id = {products.id}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
        views:
            - name: orders_products
              cubes:
                  - join_path: orders
                    includes:
                        - count
                  - join_path: orders.products
                    prefix: true
                    includes:
                        - name
    "})
    .unwrap();
    let sql = TestContext::new(schema)
        .unwrap()
        .build_sql(&format!(
            "measures: [orders_products.count]\nfilters:\n  - member: orders_products.products_name\n    operator: equals\n    values: [\"Acme\"]\njoin_path_instances: {join_path_instances}\n"
        ))
        .unwrap();
    let start = sql.find("SELECT * FROM orders WHERE ").expect(&sql);
    let scan = &sql[start..];
    scan[..scan.find(")  AS").unwrap_or(scan.len())].to_string()
}

#[test]
fn test_filter_params_path_binds_a_view_filter_through_the_path() {
    for join_path_instances in [false, true] {
        let scan = filter_params_scan(join_path_instances);
        assert!(scan.contains("(product_name = "), "{scan}");
    }
}
