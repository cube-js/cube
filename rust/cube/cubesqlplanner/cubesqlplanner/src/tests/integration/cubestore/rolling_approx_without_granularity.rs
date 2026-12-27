//! A rolling `count_distinct_approx` read from a CubeStore rollup with a date
//! range but no granularity collapses to one window, so nothing merges on top
//! of the rollup read: it must return the cardinality, not the stored sketch.

use super::switch_rolling::normalize;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{table_rows, TestContext};
use indoc::indoc;

const YAML: &str = "common/integration_cubestore_rolling_approx.yaml";
const SEED: &str = "rolling_count_distinct_pre_agg_tables.sql";

const QUERY: &str = indoc! {"
    measures:
      - rcd_sessions.amount_per_user
      - rcd_sessions.weekly_users_approx
    time_dimensions:
      - dimension: rcd_sessions.created_at
        dateRange:
          - '2024-01-01'
          - '2024-01-03'
"};

fn ctx(pre_aggs: &[&str]) -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs)).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_approx_without_granularity_from_cubestore_rollup() {
    let (_sql, used) = ctx(&["hourly"])
        .build_sql_with_used_pre_aggregations(QUERY)
        .unwrap();
    assert!(
        !used.is_empty() && used.iter().all(|u| u.name() == "hourly"),
        "expected the hourly rollup, got {:?}",
        used.iter().map(|u| u.name()).collect::<Vec<_>>()
    );

    let Some(from_cubestore) = ctx(&["hourly"]).try_execute(QUERY, SEED).await else {
        return;
    };
    let from_source = ctx(&[]).try_execute_pg(QUERY, SEED).await.unwrap();
    assert_eq!(
        normalize(&from_cubestore),
        normalize(&from_source),
        "rollup and source disagree\n--- rollup ---\n{from_cubestore}\n--- source ---\n{from_source}"
    );

    // The window ending 2024-01-03 holds users 1 to 5 and an amount of 280. It
    // divides evenly: CubeStore truncates this decimal by count division.
    let values = table_rows(&from_cubestore)
        .into_iter()
        .map(|row| {
            row.iter()
                .map(|cell| cell.parse::<f64>().unwrap_or(f64::NAN))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, vec![vec![56.0, 5.0]], "{from_cubestore}");
}
