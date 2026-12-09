use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::{formatdoc, indoc};

const SEED: &str = "access_policies_tables.sql";

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_access_policies.yaml");
    TestContext::new(schema).unwrap()
}

fn for_groups(query: &str, groups: &[&str]) -> String {
    let groups = groups
        .iter()
        .map(|group| format!("\n  - {}", group))
        .collect::<String>();
    formatdoc! {"
        {query}
        user_groups:{groups}
    "}
}

const COUNT_BY_STATUS: &str = indoc! {"
    measures:
      - orders.count
    dimensions:
      - orders.status
    order:
      - id: orders.status
"};

#[tokio::test(flavor = "multi_thread")]
async fn test_query_without_user_groups_reads_every_row() {
    let ctx = create_context();

    let sql = ctx.build_sql(COUNT_BY_STATUS).unwrap();
    assert!(!sql.contains("region"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(COUNT_BY_STATUS, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_of_the_user_group() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["eu"]);

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("region"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_allow_all_policy_reads_every_row() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["eu", "admin"]);

    let sql = ctx.build_sql(&query).unwrap();
    assert!(!sql.contains("region"), "got: {sql}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_no_applicable_policy_reads_no_rows() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["sales"]);

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("1 = 0"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_member_level_policy_grants_its_members() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["analyst"]);

    let sql = ctx.build_sql(&query).unwrap();
    assert!(!sql.contains("1 = 0"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_member_no_policy_grants_reads_no_rows() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.count
            dimensions:
              - orders.region
        "},
        &["analyst"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("1 = 0"), "got: {sql}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_view_lifts_member_level_of_its_cubes() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_view.count
            dimensions:
              - orders_view.status
            order:
              - id: orders_view.status
        "},
        &["eu"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("region"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joined_cube_is_filtered_by_its_own_policies() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.count
            dimensions:
              - customers.name
            order:
              - id: customers.name
        "},
        &["admin"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("tier"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// `customers.count` is multiplied by the join to orders, so it is aggregated
// over the customer keys read under the customers' row filter.
#[tokio::test(flavor = "multi_thread")]
async fn test_multiplied_measure_reads_keys_under_the_row_filter() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - customers.count
            dimensions:
              - orders.status
            order:
              - id: orders.status
        "},
        &["admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// `reduce_by` widens the rows the stage reads past the query's grain, never
// past the rows the policies grant.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_reduce_by_keeps_the_row_filter() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.count_reduce_status
            dimensions:
              - orders.status
            order:
              - id: orders.status
        "},
        &["eu"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_rollup_serves_a_query_only_with_the_row_filter_members() {
    let ctx = create_context();

    let (_, usages) = ctx
        .build_sql_with_used_pre_aggregations(&for_groups(COUNT_BY_STATUS, &["admin"]))
        .unwrap();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].name(), "by_status");

    let (sql, usages) = ctx
        .build_sql_with_used_pre_aggregations(&for_groups(COUNT_BY_STATUS, &["eu"]))
        .unwrap();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].name(), "by_status_and_region");
    assert!(sql.contains("region"), "got: {sql}");
}

#[test]
fn test_denied_query_over_a_rollup_reads_no_rows() {
    let ctx = create_context();

    let (sql, _) = ctx
        .build_sql_with_used_pre_aggregations(&for_groups(COUNT_BY_STATUS, &["sales"]))
        .unwrap();
    assert!(sql.contains("1 = 0"), "got: {sql}");
}

// The shifted stage reads the month before, and only the rows of it the
// policies grant: none, since they grant February alone.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_shift_does_not_move_the_row_filter() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.count
              - orders.count_prev_month
            time_dimensions:
              - dimension: orders.created_at
                granularity: month
                dateRange:
                  - \"2025-01-01\"
                  - \"2025-03-31\"
            order:
              - id: orders.created_at
        "},
        &["feb"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
