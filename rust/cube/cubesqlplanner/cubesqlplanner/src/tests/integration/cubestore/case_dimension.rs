//! A `case` dimension over an external rollup that stores only the members it
//! reads, executed in CubeStore and compared with the source in Postgres.

use super::switch_rolling::normalize;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const YAML: &str = "common/case_dimension_pre_agg.yaml";
const SEED: &str = "case_dimension_tables.sql";
const ROLLUP: &str = "by_day_external";

async fn assert_rollup_matches_source(query: &str) {
    let rollup = TestContext::new_with_external_cubestore(
        MockSchema::from_yaml_file(YAML).only_pre_aggregations(&[ROLLUP]),
    )
    .unwrap();
    let (sql, usages) = rollup.build_sql_with_used_pre_aggregations(query).unwrap();
    assert_eq!(
        usages.iter().map(|u| u.name().clone()).collect::<Vec<_>>(),
        vec![ROLLUP.to_string()],
        "expected `{ROLLUP}` to serve the query. Generated SQL:\n{sql}"
    );
    assert!(sql.contains("CASE"), "{sql}");

    let raw =
        TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(&[])).unwrap();
    let from_rollup = rollup.try_execute_cubestore(query, SEED).await;
    let from_source = raw.try_execute_pg(query, SEED).await;
    if let (Some(from_rollup), Some(from_source)) = (&from_rollup, &from_source) {
        assert_eq!(
            normalize(from_rollup),
            normalize(from_source),
            "rollup and source results disagree\n--- rollup ---\n{from_rollup}\n--- source ---\n{from_source}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_dimension_filtered_over_cubestore_rollup() {
    assert_rollup_matches_source(indoc! {"
        measures:
          - ledger.revenue
        dimensions:
          - ledger.usage_or_adjustment
        time_dimensions:
          - dimension: ledger.date
            granularity: month
        filters:
          - member: ledger.usage_or_adjustment
            operator: notEquals
            values:
              - Promo
        order:
          - id: ledger.date
          - id: ledger.usage_or_adjustment
    "})
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_view_case_dimension_over_cubestore_rollup() {
    assert_rollup_matches_source(indoc! {"
        measures:
          - ledger_view.revenue
        dimensions:
          - ledger_view.usage_or_adjustment
        time_dimensions:
          - dimension: ledger_view.date
            granularity: month
        order:
          - id: ledger_view.date
          - id: ledger_view.usage_or_adjustment
    "})
    .await;
}
