//! Cumulative measures of several view includes in one query: each include
//! walks its own time series, under a name no other include takes.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{assert_no_duplicate_cte_names, TestContext};
use indoc::indoc;

fn schema() -> MockSchema {
    MockSchema::from_yaml_file("common/view_dimension_remap_cumulatives.yaml")
}

fn create_context() -> TestContext {
    TestContext::new(schema()).unwrap()
}

const SEED: &str = "view_dimension_remap_cumulatives_tables.sql";

// Two roles of one cube. Jan 1-7: paid NULL, 1, 2, 2, 3, 3, 3; fulfilled NULL,
// NULL, NULL, 1, 1, 2, 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_of_one_cube() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - rc_flow.paid_cum
          - rc_flow.fulfilled_cum
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: day
            dateRange:
              - "2026-01-01"
              - "2026-01-07"
        order:
          - id: rc_flow.dt
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert_no_duplicate_cte_names(&sql);

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Two cubes. Jan 1-7: paid NULL, 1, 2, 2, 3, 3, 3; returned NULL, NULL, 1, 1,
// 1, 2, 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_cubes() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - rc_flow.paid_cum
          - rc_flow.returned_cum
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: day
            dateRange:
              - "2026-01-01"
              - "2026-01-07"
        order:
          - id: rc_flow.dt
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert_no_duplicate_cte_names(&sql);

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Each role's series spans only its own data range, so a running total is NULL
// past its role's last date; only check that every leg's series is accepted.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_without_date_range() {
    let ctx = TestContext::new_with_generated_time_series(schema()).unwrap();
    let query = indoc! {r#"
        measures:
          - rc_flow.paid_cum
          - rc_flow.fulfilled_cum
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: day
        order:
          - id: rc_flow.dt
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert_no_duplicate_cte_names(&sql);

    ctx.try_execute_pg(query, SEED).await;
}

// One role alone. Jan 1-7: NULL, NULL, NULL, 1, 1, 2, 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_one_role() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - rc_flow.fulfilled_cum
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: day
            dateRange:
              - "2026-01-01"
              - "2026-01-07"
        order:
          - id: rc_flow.dt
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
