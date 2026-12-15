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

// Only `eu` grants `orders.total_amount`, so its row filter holds the
// measure even where the keys of the fanned-out query are granted by `public`.
#[tokio::test(flavor = "multi_thread")]
async fn test_multiplied_measure_is_held_to_the_policies_that_grant_it() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.total_amount
            dimensions:
              - line_items.qty
            order:
              - id: line_items.qty
        "},
        &["public", "eu"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("region"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The keys of a multiplied measure read the primary key of its cube, which
// `analyst` doesn't grant: the query names only granted members.
#[tokio::test(flavor = "multi_thread")]
async fn test_multiplied_measure_reads_a_primary_key_the_policy_does_not_grant() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders.total_amount
            dimensions:
              - line_items.qty
            order:
              - id: line_items.qty
        "},
        &["analyst"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(!sql.contains("1 = 0"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Not every dialect has a row-value `IN`, so a composite key is matched by `EXISTS`.
#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_on_another_cube_keeps_rows_by_a_composite_key() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - order_lines.total_qty
        "},
        &["eu"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("EXISTS"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// `order_lines.order_region` reads `orders.region`, which no `orders` policy of
// the analyst grants; the `orders` rows stay those the analyst's policies keep.
#[tokio::test(flavor = "multi_thread")]
async fn test_member_another_member_references_is_not_held_to_member_level() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - order_lines.total_qty
            dimensions:
              - order_lines.order_region
            order:
              - id: order_lines.order_region
        "},
        &["analyst"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(!sql.contains("1 = 0"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A sub-query dimension is computed by a subquery of its own, which the row
// filter reads like another cube.
#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_on_a_sub_query_dimension() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["many_items"]);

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

#[tokio::test(flavor = "multi_thread")]
async fn test_relative_date_of_a_row_filter_is_resolved() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["until_next_years"]);

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The cube's own SQL narrows its scan to the rows the policies grant.
#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_reaches_filter_params_of_the_cube_sql() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - regional_orders.count
            dimensions:
              - regional_orders.status
            order:
              - id: regional_orders.status
        "},
        &["eu"],
    );

    let (sql, _) = ctx.build_sql_and_params(&query).unwrap();
    assert!(!sql.contains("1 = 1"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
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

#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_on_another_cube_keeps_rows_by_primary_key() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["gold_buyers"]);

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains(" IN (SELECT"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_of_the_view_on_a_cube_the_query_does_not_name() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_customers_view.count
            dimensions:
              - orders_customers_view.status
            order:
              - id: orders_customers_view.status
        "},
        &["view_ann", "admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_of_the_view_on_a_cube_the_root_fans_out_to() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_items_view.count
            dimensions:
              - orders_items_view.status
            order:
              - id: orders_items_view.status
        "},
        &["view_big", "admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_row_filter_of_the_view_keeps_the_rows_of_each_cube_read() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_items_view.count
            dimensions:
              - orders_items_view.line_items_qty
            order:
              - id: orders_items_view.line_items_qty
        "},
        &["view_big", "admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_view_without_an_applicable_policy_reads_no_rows() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_items_view.count
        "},
        &["admin"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("1 = 0"), "got: {sql}");
}

const COUNT_BY_ITEM_COUNT: &str = indoc! {"
    measures:
      - orders.count
    dimensions:
      - orders.item_count
    order:
      - id: orders.item_count
"};

#[test]
fn test_rollup_serves_a_sub_query_dimension_read_without_a_row_filter() {
    let ctx = create_context();

    let (_, usages) = ctx
        .build_sql_with_used_pre_aggregations(&for_groups(COUNT_BY_ITEM_COUNT, &["admin"]))
        .unwrap();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].name(), "by_item_count");
}

// The rollup holds `item_count` over every line item, the user may read only
// the big ones.
#[tokio::test(flavor = "multi_thread")]
async fn test_sub_query_dimension_read_under_a_row_filter_is_not_served_by_a_rollup() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_ITEM_COUNT, &["big"]);

    let (_, usages) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
    assert!(usages.is_empty());

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

const CUSTOMERS_BY_ITEM_COUNT: &str = indoc! {"
    measures:
      - customers.count
    dimensions:
      - orders.item_count
    order:
      - id: orders.item_count
"};

#[test]
fn test_rollup_serves_a_multiplied_measure_by_a_sub_query_dimension_read_without_a_row_filter() {
    let ctx = create_context();

    let (_, usages) = ctx
        .build_sql_with_used_pre_aggregations(&for_groups(CUSTOMERS_BY_ITEM_COUNT, &["admin"]))
        .unwrap();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].name(), "customers_by_item_count");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multiplied_measure_by_a_sub_query_dimension_read_under_a_row_filter_is_not_served_by_a_rollup(
) {
    let ctx = create_context();
    let query = for_groups(CUSTOMERS_BY_ITEM_COUNT, &["big"]);

    let (_, usages) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
    assert!(usages.is_empty());

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_semi_join_is_not_served_by_a_rollup() {
    let ctx = create_context();
    let query = for_groups(COUNT_BY_STATUS, &["gold_buyers"]);

    let (_, pre_aggregations) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
    assert!(pre_aggregations.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_each_join_alias_instance_is_filtered_by_its_cube_policies() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - transfers.total
            dimensions:
              - transfers.sender.name
              - transfers.receiver.name
        "},
        &["admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_join_alias_instance_the_query_does_not_read_is_not_filtered() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - transfers.total
            dimensions:
              - transfers.sender.name
        "},
        &["admin"],
    );

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cube_read_directly_next_to_a_view_is_held_to_member_level() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_view.count
            dimensions:
              - orders_view.status
              - orders.region
            order:
              - id: orders_view.status
              - id: orders.region
        "},
        &["analyst", "eu"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("region"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_member_read_directly_next_to_a_view_no_policy_grants_reads_no_rows() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - orders_view.count
            dimensions:
              - orders.region
        "},
        &["analyst"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(sql.contains("1 = 0"), "got: {sql}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_outer_view_grants_the_members_of_the_view_it_reads() {
    let ctx = create_context();
    let query = for_groups(
        indoc! {"
            measures:
              - outer_orders_view.count
            dimensions:
              - outer_orders_view.status
            order:
              - id: outer_orders_view.status
        "},
        &["nested", "admin"],
    );

    let sql = ctx.build_sql(&query).unwrap();
    assert!(!sql.contains("1 = 0"), "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
