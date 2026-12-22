//! Windows that reach forward by months, over a range whose last month is
//! shorter than the last month they read. The table holds one row a day, so a
//! count is the number of days read.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{table_rows, TestContext};
use indoc::formatdoc;

const YAML: &str = "common/integration_rolling_window_month_end.yaml";
const SEED: &str = "integration_rolling_window_month_end_tables.sql";

fn ctx(pre_aggs: &[&str]) -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs)).unwrap()
}

fn query(measure: &str, granularity: &str, from: &str, to: &str) -> String {
    formatdoc! {r#"
        measures:
          - events.{measure}
        time_dimensions:
          - dimension: events.created_at
            granularity: {granularity}
            dateRange:
              - "{from}"
              - "{to}"
        order:
          - id: events.created_at
    "#}
}

fn last_column(result: &str) -> Vec<String> {
    table_rows(result)
        .into_iter()
        .map(|row| row.last().cloned().unwrap_or_default())
        .collect()
}

async fn counts(ctx: &TestContext, query: &str) -> Option<Vec<String>> {
    let result = ctx.try_execute_pg(query, SEED).await?;
    Some(last_column(&result))
}

fn bounds(ctx: &TestContext, query: &str) -> Vec<String> {
    let (_sql, params) = ctx.build_sql_and_params(query).unwrap();
    params
        .iter()
        .filter_map(|param| param.to_param_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_last_period_reads_its_whole_leading_window() {
    for (measure, granularity, from, to, expected) in [
        // The last window ends on December 31, July 31, May 31 and February 29.
        (
            "around_3m_count",
            "quarter",
            "2024-01-01",
            "2024-09-30",
            vec!["182", "183", "184"],
        ),
        (
            "around_3m_count",
            "fiscal_quarter",
            "2023-11-01",
            "2024-04-30",
            vec!["182", "182"],
        ),
        (
            "leading_1m_count",
            "month",
            "2024-03-01",
            "2024-04-30",
            vec!["30", "31"],
        ),
        (
            "leading_1y_count",
            "month",
            "2023-01-01",
            "2023-02-28",
            vec!["365", "366"],
        ),
    ] {
        let query = query(measure, granularity, from, to);
        if let Some(counts) = counts(&ctx(&[]), &query).await {
            assert_eq!(counts, expected, "{measure} by {granularity}");
        }
    }
}

/// The day after January 30 is as far from February 29 as January 30 itself,
/// so stepping from the exclusive end alone would stop a day short here.
#[tokio::test(flavor = "multi_thread")]
async fn test_last_day_before_a_month_end_reads_its_whole_leading_window() {
    let query = query("leading_1m_count", "day", "2024-01-29", "2024-01-30");
    if let Some(counts) = counts(&ctx(&[]), &query).await {
        assert_eq!(counts, vec!["31", "30"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rollup_partitions_cover_the_whole_leading_window() {
    let ctx = ctx(&["daily"]);
    let query = query("around_3m_count", "quarter", "2024-01-01", "2024-09-30");

    let (_sql, used) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
    let ranges = used
        .iter()
        .map(|usage| usage.date_range.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        ranges,
        vec![Some((
            "2023-10-01T00:00:00.000".to_string(),
            "2024-12-31T23:59:59.999".to_string()
        ))]
    );

    if let Some(counts) = counts(&ctx, &query).await {
        assert_eq!(counts, vec!["182", "183", "184"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cubestore_rollup_reads_the_whole_leading_window() {
    let schema = MockSchema::from_yaml_file(YAML).only_pre_aggregations(&["daily_external"]);
    let ctx = TestContext::new_with_external_cubestore(schema).unwrap();
    let query = query("around_3m_count", "quarter", "2024-01-01", "2024-09-30");

    if let Some(result) = ctx.try_execute_cubestore(&query, SEED).await {
        assert_eq!(last_column(&result), vec!["182", "183", "184"]);
    }
}

#[test]
fn test_quarter_interval_reads_the_same_span_as_three_months() {
    let ctx = ctx(&[]);
    let expected = vec!["2023-10-01T00:00:00.000", "2024-12-31T23:59:59.999"];
    for measure in ["around_1q_count", "around_3m_count"] {
        let query = query(measure, "quarter", "2024-01-01", "2024-09-30");
        assert_eq!(bounds(&ctx, &query), expected, "{measure}");
    }
}

/// A series generated in SQL ends a period past the range end, which is
/// September 30 when the range ends at the midnight that opens the quarter.
#[test]
fn test_generated_series_reads_the_whole_leading_window() {
    let schema = MockSchema::from_yaml_file(YAML).only_pre_aggregations(&[]);
    let ctx = TestContext::new_with_generated_time_series(schema).unwrap();
    let query = query(
        "around_3m_count",
        "quarter",
        "2024-01-01T00:00:00.000",
        "2024-07-01T00:00:00.000",
    );
    assert_eq!(
        bounds(&ctx, &query),
        vec!["2023-10-01T00:00:00.000", "2024-12-31T23:59:59.999"]
    );
}
