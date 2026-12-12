//! A `case` without `else` gives NULL to the rows no `when` item matches.
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_case_without_else.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_basic_tables.sql";

/// Plans the query and, with Postgres, checks its rows against `oracle`.
async fn assert_matches_oracle(query: &str, oracle: &str) {
    let ctx = create_context();
    ctx.build_sql(query).unwrap();
    let Some(result) = ctx.try_execute_pg(query, SEED).await else {
        return;
    };
    let oracle = ctx.try_execute_raw_pg(oracle, SEED).await.unwrap();
    assert_eq!(result, oracle);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_dimension_without_else() {
    let query = indoc! {"
        measures:
          - orders.count
        dimensions:
          - orders.status
          - orders.status_label
        order:
          - id: orders.status
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT status AS orders__status,
                   CASE status WHEN 'completed' THEN 'Done' WHEN 'pending' THEN 'Open' END
                       AS orders__status_label,
                   count(*) AS orders__count
            FROM orders GROUP BY 1, 2 ORDER BY 1
        "},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_switch_dimension_without_else() {
    let query = indoc! {"
        measures:
          - orders.count
        dimensions:
          - orders.status
          - orders.status_code
        order:
          - id: orders.status
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT status AS orders__status,
                   CASE status WHEN 'completed' THEN 1 WHEN 'pending' THEN 2 END
                       AS orders__status_code,
                   count(*) AS orders__count
            FROM orders GROUP BY 1, 2 ORDER BY 1
        "},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_switch_measure_without_else() {
    let query = indoc! {"
        measures:
          - orders.count_by_mode
        dimensions:
          - orders.mode
        order:
          - id: orders.mode
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT 'A' AS orders__mode, count(*) + 1 AS orders__count_by_mode FROM orders
            UNION ALL
            SELECT 'B', count(*) + 2 FROM orders
            UNION ALL
            SELECT 'C', NULL
            ORDER BY 1
        "},
    )
    .await;
}

// With one `when` item and no `else`, the other values still get NULL rather
// than that item's value.
#[tokio::test(flavor = "multi_thread")]
async fn test_switch_measure_single_branch_without_else() {
    let query = indoc! {"
        measures:
          - orders.count_for_a
        dimensions:
          - orders.mode
        order:
          - id: orders.mode
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT 'A' AS orders__mode, count(*) + 1 AS orders__count_for_a FROM orders
            UNION ALL
            SELECT 'B', NULL
            UNION ALL
            SELECT 'C', NULL
            ORDER BY 1
        "},
    )
    .await;
}

// A filter on a value no `when` item covers leaves no branch: the measure is NULL.
#[tokio::test(flavor = "multi_thread")]
async fn test_switch_measure_without_else_filtered_to_unmatched_value() {
    let query = indoc! {"
        measures:
          - orders.count_by_mode
        dimensions:
          - orders.status
        filters:
          - member: orders.mode
            operator: equals
            values:
              - C
        order:
          - id: orders.status
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT status AS orders__status, NULL AS orders__count_by_mode
            FROM orders GROUP BY 1 ORDER BY 1
        "},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_switch_measure_without_else() {
    let query = indoc! {"
        measures:
          - orders.count_by_mode_multi_stage
        dimensions:
          - orders.mode
        order:
          - id: orders.mode
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT 'A' AS orders__mode,
                   count(*) + 1 AS orders__count_by_mode_multi_stage FROM orders
            UNION ALL
            SELECT 'B', count(*) + 2 FROM orders
            UNION ALL
            SELECT 'C', NULL
            ORDER BY 1
        "},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_switch_measure_without_else_filtered_to_unmatched_value() {
    let query = indoc! {"
        measures:
          - orders.count_by_mode_multi_stage
        dimensions:
          - orders.status
        filters:
          - member: orders.mode
            operator: equals
            values:
              - C
        order:
          - id: orders.status
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT status AS orders__status, NULL AS orders__count_by_mode_multi_stage
            FROM orders GROUP BY 1 ORDER BY 1
        "},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_switch_measure_without_else_partly_matched_filter() {
    let query = indoc! {"
        measures:
          - orders.count_by_mode_multi_stage
        dimensions:
          - orders.mode
        filters:
          - member: orders.mode
            operator: equals
            values:
              - A
              - C
        order:
          - id: orders.mode
    "};

    assert_matches_oracle(
        query,
        indoc! {"
            SELECT 'A' AS orders__mode,
                   count(*) + 1 AS orders__count_by_mode_multi_stage FROM orders
            UNION ALL
            SELECT 'C', NULL
            ORDER BY 1
        "},
    )
    .await;
}
