//! A segment stored in a rollup lives under the same column name as the
//! cube's other members, built from its `sql_alias`, on the cube itself and on
//! an aliased join to it. The rollup's indexes name their columns that way.

use crate::logical_plan::PreAggregationUsage;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;

const SEED: &str = "sql_alias_segments_tables.sql";

fn context(pre_aggregations: &[&str]) -> Result<TestContext, CubeError> {
    TestContext::new(
        MockSchema::from_yaml_file("common/sql_alias_segments_pre_agg.yaml")
            .only_pre_aggregations(pre_aggregations),
    )
}

fn assert_served_by(pre_aggregation: &str, sql: &str, usages: &[PreAggregationUsage]) {
    assert_eq!(
        usages.iter().map(|u| u.name().clone()).collect::<Vec<_>>(),
        vec![pre_aggregation.to_string()],
        "expected `{pre_aggregation}` to serve the query. Generated SQL:\n{sql}"
    );
}

/// The rollup-served result must equal the source-served one. No-op without a
/// database.
async fn assert_served_like_source(
    pre_aggregation: &str,
    query: &str,
    segment_column: &str,
) -> Result<(), CubeError> {
    let (sql, usages) = context(&[pre_aggregation])?.build_sql_with_used_pre_aggregations(query)?;
    assert_served_by(pre_aggregation, &sql, &usages);
    assert!(sql.contains(&format!("\"{segment_column}\"")), "{sql}");
    let from_source = context(&[])?.try_execute_pg(query, SEED).await;
    let from_rollup = context(&[pre_aggregation])?
        .try_execute_pg(query, SEED)
        .await;
    assert_eq!(from_rollup, from_source);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_segment_of_cube_with_sql_alias() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - orders.count
        segments:
          - orders.completed
    "};
    assert_served_like_source("by_completed", query, "ord__completed").await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_segment_through_aliased_join_to_cube_with_sql_alias() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - orders.count
        segments:
          - orders.buyer.in_berlin
    "};
    assert_served_like_source("by_buyer_in_berlin", query, "ord__buyer__in_berlin").await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_segment_selected_as_dimension() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - orders.count
        dimensions:
          - orders.completed
        order:
          - id: orders.completed
    "};
    let sql = context(&[])?.build_sql(query)?;
    assert!(sql.contains(r#""ord__completed""#), "{sql}");
    if let Some(result) = context(&[])?.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}
