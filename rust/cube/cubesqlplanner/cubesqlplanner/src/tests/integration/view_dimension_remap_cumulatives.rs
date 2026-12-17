//! Cumulative measures of several view includes in one query: each include
//! walks its own time series, under a name no other include takes.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn schema() -> MockSchema {
    MockSchema::from_yaml_file("common/view_dimension_remap_cumulatives.yaml")
}

fn create_context() -> TestContext {
    TestContext::new(schema()).unwrap()
}

const SEED: &str = "view_dimension_remap_cumulatives_tables.sql";

fn assert_unique_cte_names(sql: &str) {
    let names = sql
        .split(" AS (")
        .map(|part| {
            part.rsplit(|c: char| c.is_whitespace() || c == ',')
                .next()
                .unwrap_or("")
        })
        .filter(|name| name.starts_with("time_series"))
        .collect::<Vec<_>>();
    let mut unique = names.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(names.len(), unique.len(), "{sql}");
}

// Two roles of one cube. Jan 1-7: paid 0, 1, 2, 2, 3, 3, 3; fulfilled 0, 0, 0,
// 1, 1, 2, 2.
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
    assert_unique_cte_names(&sql);

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Two cubes. Jan 1-7: paid 0, 1, 2, 2, 3, 3, 3; returned 0, 0, 1, 1, 1, 2, 2.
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
    assert_unique_cte_names(&sql);

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Each role's series spans its own dates: paid Jan 2-5 (1, 2, 2, 3), fulfilled
// Jan 4-6 (1, 1, 2).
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
    assert_unique_cte_names(&sql);

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// One role alone. Jan 1-7: 0, 0, 0, 1, 1, 2, 2.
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
