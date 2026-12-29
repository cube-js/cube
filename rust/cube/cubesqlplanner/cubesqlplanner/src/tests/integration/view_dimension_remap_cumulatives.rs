//! Cumulative measures of several view includes in one query: each include
//! walks its own time series, under a name no other include takes.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{assert_no_duplicate_cte_names, table_rows, TestContext};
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

// A calendar-month window reads its month starts off its own leg's series, not
// off another leg's, so it returns what it returns alone: Jan 4: 1, Jan 6: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_calendar_period_window_next_to_another_role() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - rc_flow.paid_cum
          - rc_flow.fulfilled_month_to_date
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: day
            dateRange:
              - "2026-01-01"
              - "2026-01-07"
        order:
          - id: rc_flow.dt
    "#};
    let alone = indoc! {r#"
        measures:
          - rc_flow.fulfilled_month_to_date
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

    let (Some(result), Some(expected)) = (
        ctx.try_execute_pg(query, SEED).await,
        ctx.try_execute_pg(alone, SEED).await,
    ) else {
        return;
    };
    let month_to_date = table_rows(&result)
        .into_iter()
        .map(|row| vec![row[0].clone(), row[2].clone()])
        .filter(|row| row[1] != "NULL")
        .collect::<Vec<_>>();
    assert_eq!(
        month_to_date,
        table_rows(&expected),
        "\n{result}\n{expected}"
    );
}

// A window over calendar periods reads its bounds off a series with a
// sub-select; each leg's base scan reads its own leg's series.
#[tokio::test(flavor = "multi_thread")]
async fn test_calendar_series_bounds_of_each_role() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - rc_flow.paid_cum
          - rc_flow.fulfilled_cum
        time_dimensions:
          - dimension: rc_flow.dt
            granularity: period
            dateRange:
              - "2026-01-01"
              - "2026-01-07"
        order:
          - id: rc_flow.dt
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert_no_duplicate_cte_names(&sql);
    for series in ["time_series", "time_series_1"] {
        let bound = format!("FROM {series})");
        assert_eq!(sql.matches(&bound).count(), 1, "{bound}:\n{sql}");
    }

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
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
