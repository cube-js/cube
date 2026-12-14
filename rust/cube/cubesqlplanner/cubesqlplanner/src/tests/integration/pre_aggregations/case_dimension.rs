//! `case` and geo dimensions over a rollup that stores only the members they
//! read: the dimension is rendered over the rollup's columns for its inputs,
//! while a rollup storing the dimension itself serves its column.

use crate::logical_plan::PreAggregationUsage;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;

const SEED: &str = "case_dimension_tables.sql";

fn context(pre_aggregations: &[&str]) -> Result<TestContext, CubeError> {
    TestContext::new(
        MockSchema::from_yaml_file("common/case_dimension_pre_agg.yaml")
            .only_pre_aggregations(pre_aggregations),
    )
}

fn build(
    pre_aggregation: &str,
    query_yaml: &str,
) -> Result<(String, Vec<PreAggregationUsage>), CubeError> {
    context(&[pre_aggregation])?.build_sql_with_used_pre_aggregations(query_yaml)
}

fn assert_served_by(pre_aggregation: &str, sql: &str, usages: &[PreAggregationUsage]) {
    assert_eq!(
        usages.iter().map(|u| u.name().clone()).collect::<Vec<_>>(),
        vec![pre_aggregation.to_string()],
        "expected `{pre_aggregation}` to serve the query. Generated SQL:\n{sql}"
    );
    assert!(
        !sql.contains("FROM ledger"),
        "the rollup must be read instead of the source table:\n{sql}"
    );
}

/// The rollup-served result must equal the source-served one. No-op without a
/// database.
async fn assert_same_result_as_source(
    pre_aggregation: &str,
    query_yaml: &str,
) -> Result<(), CubeError> {
    let from_source = context(&[])?.try_execute_pg(query_yaml, SEED).await;
    let from_rollup = context(&[pre_aggregation])?
        .try_execute_pg(query_yaml, SEED)
        .await;
    assert_eq!(from_rollup, from_source);
    Ok(())
}

const CASE_BY_MONTH: &str = indoc! {"
    measures:
      - ledger.revenue
    dimensions:
      - ledger.usage_or_adjustment
    time_dimensions:
      - dimension: ledger.date
        granularity: month
    order:
      - id: ledger.date
      - id: ledger.usage_or_adjustment
"};

#[tokio::test(flavor = "multi_thread")]
async fn test_case_dimension_over_rollup_storing_its_inputs() -> Result<(), CubeError> {
    let (sql, usages) = build("by_day", CASE_BY_MONTH)?;

    assert_served_by("by_day", &sql, &usages);
    assert!(sql.contains("CASE"), "{sql}");
    assert!(sql.contains(r#""ledger__operation" IN ('usage')"#), "{sql}");
    assert_same_result_as_source("by_day", CASE_BY_MONTH).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_dimension_filter_over_rollup_storing_its_inputs() -> Result<(), CubeError> {
    let query = indoc! {"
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
    "};
    let (sql, usages) = build("by_day", query)?;

    assert_served_by("by_day", &sql, &usages);
    assert!(sql.contains(r#""ledger__operation" IN ('promo')"#), "{sql}");
    assert_same_result_as_source("by_day", query).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_view_case_dimension_over_rollup_storing_its_inputs() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - ledger_view.revenue
        dimensions:
          - ledger_view.usage_or_adjustment
        time_dimensions:
          - dimension: ledger_view.date
            granularity: month
        filters:
          - member: ledger_view.usage_or_adjustment
            operator: notEquals
            values:
              - Promo
        order:
          - id: ledger_view.date
          - id: ledger_view.usage_or_adjustment
    "};
    let (sql, usages) = build("by_day", query)?;

    assert_served_by("by_day", &sql, &usages);
    assert!(sql.contains(r#""ledger__operation" IN ('usage')"#), "{sql}");
    assert_same_result_as_source("by_day", query).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stored_case_dimension_reads_its_column() -> Result<(), CubeError> {
    let (sql, usages) = build("by_day_with_case", CASE_BY_MONTH)?;

    assert_served_by("by_day_with_case", &sql, &usages);
    assert!(!sql.contains("CASE"), "{sql}");
    assert!(sql.contains(r#""ledger__usage_or_adjustment""#), "{sql}");
    assert_same_result_as_source("by_day_with_case", CASE_BY_MONTH).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_geo_dimension_over_rollup_storing_its_inputs() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - ledger.credit
        dimensions:
          - ledger.location
        order:
          - id: ledger.location
    "};
    let (sql, usages) = build("by_day", query)?;

    assert_served_by("by_day", &sql, &usages);
    assert!(sql.contains(r#""ledger__lat""#), "{sql}");
    assert!(sql.contains(r#""ledger__lng""#), "{sql}");
    assert_same_result_as_source("by_day", query).await
}
