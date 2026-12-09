//! Rolling windows over a long date range. CubeStore receives the time series as one
//! `UNION ALL` branch per point, thousands of them, and has to run it without exhausting its
//! stack and without planning the union branch by branch.

use super::switch_rolling::normalize;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::formatdoc;

const YAML: &str = "common/integration_wide_time_series.yaml";
const SEED: &str = "integration_wide_time_series_tables.sql";

fn ctx(pre_aggs: &[&str]) -> TestContext {
    let schema = MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs);
    if pre_aggs.is_empty() {
        TestContext::new(schema).unwrap()
    } else {
        TestContext::new_with_external_cubestore(schema).unwrap()
    }
}

fn query(measure: &str, granularity: &str, from: &str, to: &str) -> String {
    formatdoc! {r#"
        measures:
          - orders.{measure}
        time_dimensions:
          - dimension: orders.created_at
            granularity: {granularity}
            dateRange:
              - "{from}"
              - "{to}"
        order:
          - id: orders.created_at
    "#}
}

/// Runs `query` over `rollup` in CubeStore, asserts it returns `points` rows equal to the
/// Postgres result over the source table, and that CubeStore serves the series with its rolling
/// window node rather than a join against the union.
async fn assert_wide_series_matches_source(rollup: &str, query: &str, points: usize) {
    let rollup_ctx = ctx(&[rollup]);
    let (_sql, used) = rollup_ctx
        .build_sql_with_used_pre_aggregations(query)
        .unwrap();
    assert!(
        !used.is_empty() && used.iter().all(|u| u.name() == rollup),
        "expected the query to be served by {rollup}"
    );

    let Some(from_rollup) = rollup_ctx.try_execute_cubestore(query, SEED).await else {
        return;
    };
    let from_source = ctx(&[])
        .try_execute_pg(query, SEED)
        .await
        .expect("Postgres runs wherever CubeStore does");
    let (from_rollup, from_source) = (normalize(&from_rollup), normalize(&from_source));
    // The header and one line per point.
    assert_eq!(from_rollup.lines().count(), points + 1);
    assert_eq!(from_rollup, from_source, "CubeStore and Postgres disagree");

    let plan = rollup_ctx
        .try_explain_cubestore(query, SEED)
        .await
        .expect("CubeStore is up");
    assert!(
        plan.contains("RollingWindowAggreagate") && !plan.contains("Union"),
        "expected a rolling window node instead of the series union:\n{plan}"
    );
}

/// The shape that took CubeStore down: a day series over ten years.
#[tokio::test(flavor = "multi_thread")]
async fn test_trailing_window_over_ten_years_of_days() {
    let q = query(
        "trailing_7d_amount",
        "day",
        "2017-01-01",
        "2026-12-09T23:59:59.999",
    );
    assert_wide_series_matches_source("daily_external", &q, 3630).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cumulative_window_over_ten_years_of_days() {
    let q = query(
        "cumulative_count",
        "day",
        "2017-01-01",
        "2026-12-09T23:59:59.999",
    );
    assert_wide_series_matches_source("daily_external", &q, 3630).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_trailing_window_over_a_year_of_hours() {
    let q = query(
        "trailing_7d_amount",
        "hour",
        "2025-01-01",
        "2025-12-31T23:59:59.999",
    );
    assert_wide_series_matches_source("hourly_external", &q, 8760).await;
}
