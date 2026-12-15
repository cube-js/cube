//! A rolling window over each measure kind: the window merges the partial
//! values of its base scan in a way that depends on the kind.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_measure_kinds.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_measure_kinds_tables.sql";

fn rolling_query(measure: &str) -> String {
    let cube = measure.split('.').next().unwrap();
    format!(
        "measures:\n  - {measure}\ntime_dimensions:\n  - dimension: {cube}.created_at\n    granularity: day\n    dateRange:\n      - \"2024-01-10\"\n      - \"2024-01-20\"\norder:\n  - id: {cube}.created_at\n"
    )
}

/// The expression the window stage selects for `measure`, with the merged
/// input column written as `$`.
fn window_merge(sql: &str, measure: &str) -> String {
    let cube = measure.split('.').next().unwrap();
    let alias = measure.replace('.', "__");
    let input = format!("\"rolling_source\".\"{alias}\"");
    let line = sql
        .lines()
        .find(|line| line.contains(&input))
        .unwrap_or_else(|| panic!("no window stage reads {input}:\n{sql}"));
    let start = line
        .find(&format!("\"{cube}__created_at_day\", "))
        .map(|i| i + cube.len() + "\"__created_at_day\", ".len())
        .unwrap();
    let end = line.rfind(&format!(" \"{alias}\"")).unwrap();
    line[start..end].replace(&input, "$")
}

fn plan_rolling(measure: &str, merge: &str) -> String {
    let query = rolling_query(measure);
    let sql = create_context().build_sql(&query).unwrap();
    assert_eq!(window_merge(&sql, measure), merge, "{measure}, SQL:\n{sql}");
    query
}

async fn check_rolling(measure: &str, merge: &str) {
    let query = plan_rolling(measure, merge);
    let ctx = create_context();

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        insta::assert_snapshot!(measure.replace('.', "__"), result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_count_without_primary_key() {
    check_rolling("no_pk.rolling_count", "sum($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_count_with_one_primary_key() {
    check_rolling("single_pk.rolling_count", "sum($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_count_with_composite_primary_key() {
    check_rolling("composite_pk.rolling_count", "sum($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_sum() {
    check_rolling("single_pk.rolling_sum", "sum($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_avg() {
    check_rolling("single_pk.rolling_avg", "avg($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_min() {
    check_rolling("single_pk.rolling_min", "min($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_max() {
    check_rolling("single_pk.rolling_max", "max($)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_count_distinct() {
    check_rolling("single_pk.rolling_count_distinct", "COUNT(DISTINCT $)").await;
}

// Planned only: the test templates merge HLL states with CubeStore's
// `merge`, which Postgres lacks.
#[test]
fn test_rolling_count_distinct_approx() {
    plan_rolling(
        "single_pk.rolling_count_distinct_approx",
        "cardinality(merge($))",
    );
}

// Planned only: the base scan selects the number_agg aggregate at row grain
// with no GROUP BY, which Postgres rejects.
#[test]
fn test_rolling_number_agg() {
    plan_rolling("single_pk.rolling_number_agg", "$");
}

// Planned only: the window selects the calculated value unaggregated under
// GROUP BY, which Postgres rejects.
#[test]
fn test_rolling_calculated() {
    plan_rolling("single_pk.rolling_calculated", "$");
}
