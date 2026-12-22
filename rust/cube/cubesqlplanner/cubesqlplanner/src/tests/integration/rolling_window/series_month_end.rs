//! A window that leads by months, over a series whose bounds the base scan reads
//! in SQL. Months differ in length: February 28 plus 1 month is March 28, and
//! the scan still has to read March 31.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{table_rows, TestContext};
use indoc::{formatdoc, indoc};

// The cubes below generate their own rows, one per day, so a value is a number
// of days. The harness still needs a seed.
const SEED: &str = "rolling_window_partition_range_tables.sql";

fn query(measure: &str, granularity: &str, from: &str, to: &str) -> String {
    formatdoc! {r#"
        measures:
          - days.{measure}
        time_dimensions:
          - dimension: days.created_at
            granularity: {granularity}
            dateRange:
              - "{from}"
              - "{to}"
        order:
          - id: days.created_at
    "#}
}

fn sql_granularities_context() -> TestContext {
    let yaml = indoc! {r#"
        cubes:
          - name: days
            sql: >
              SELECT d AS created_at
              FROM generate_series('2022-01-01'::timestamp, '2025-12-31'::timestamp, '1 day') d
            dimensions:
              - name: created_at
                type: time
                sql: created_at
                primary_key: true
                granularities:
                  - name: quarter
                    sql: "date_trunc('quarter', {CUBE}.created_at)"
                  - name: month
                    sql: "date_trunc('month', {CUBE}.created_at)"
            measures:
              - name: by_month
                type: count
                rolling_window:
                  trailing: 1 month
                  leading: 1 month
              - name: by_quarter
                type: count
                rolling_window:
                  trailing: 3 month
                  leading: 3 month
              - name: by_year
                type: count
                rolling_window:
                  trailing: 1 year
                  leading: 1 year
              - name: lagging
                type: count
                rolling_window:
                  trailing: 2 month
                  leading: -1 month
              - name: count
                type: count
              - name: scan_total
                type: sum
                multi_stage: true
                sql: "{count}"
                group_by: []
              - name: scanned_days
                type: max
                multi_stage: true
                sql: "{scan_total}"
                rolling_window:
                  trailing: 1 month
                  leading: 1 month
              - name: by_week
                type: count
                rolling_window:
                  trailing: 1 week
                  leading: 1 week
    "#};
    TestContext::new(MockSchema::from_yaml(yaml).unwrap()).unwrap()
}

/// A period's value can't depend on whether the date range continues after it.
#[tokio::test(flavor = "multi_thread")]
async fn test_last_period_by_sql_granularity_matches_a_longer_date_range() {
    let ctx = sql_granularities_context();
    for (measure, granularity, from, to, longer_to) in [
        (
            "by_quarter",
            "quarter",
            "2024-01-01",
            "2024-09-30",
            "2024-12-31",
        ),
        (
            "by_month",
            "month",
            "2023-01-01",
            "2023-02-28",
            "2023-03-31",
        ),
        ("by_year", "month", "2023-01-01", "2023-02-28", "2023-03-31"),
        ("lagging", "month", "2024-01-01", "2024-02-29", "2024-03-31"),
    ] {
        let short = query(measure, granularity, from, to);
        let long = query(measure, granularity, from, longer_to);
        ctx.build_sql(&short).unwrap();

        let (Some(short), Some(long)) = (
            ctx.try_execute_pg(&short, SEED).await,
            ctx.try_execute_pg(&long, SEED).await,
        ) else {
            return;
        };
        let (short, long) = (table_rows(&short), table_rows(&long));

        assert!(short.len() > 1, "{measure}: {short:?}");
        assert_eq!(long.len(), short.len() + 1, "{measure}: {long:?}");
        assert_eq!(short, long[..short.len()], "{measure} by {granularity}");
    }
}

/// A total over everything the scan reads shows how far it reads: exactly the
/// months the windows cover.
#[tokio::test(flavor = "multi_thread")]
async fn test_scan_reads_no_days_past_the_window() {
    let ctx = sql_granularities_context();
    for (to, days) in [
        // December to February, a leap year.
        ("2024-01-31", "91"),
        // December to March.
        ("2024-02-29", "122"),
    ] {
        let query = query("scanned_days", "month", "2024-01-01", to);
        ctx.build_sql(&query).unwrap();

        if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
            let rows = table_rows(&result);
            assert!(!rows.is_empty(), "{result}");
            assert!(rows.iter().all(|row| row[1] == days), "{to}\n{result}");
        }
    }
}

/// Moved by 1 month from its exclusive end, January 31, the series would leave
/// out February 29.
#[tokio::test(flavor = "multi_thread")]
async fn test_scan_keeps_the_end_of_a_shorter_month() {
    let ctx = partition_context();
    let january_30 = ("2024-01-30T00:00:00.000", "2024-01-30T23:59:59.999");
    let query = partition_query("day");
    ctx.build_sql(&query).unwrap();

    if let Some(result) = ctx.try_execute_pg_partition(&query, SEED, january_30).await {
        // December 31 to February 29, for each tag.
        assert_eq!(last_column(&result), ["61", "61"], "{result}");
    }
}

/// Weeks and days have one length, so one bound is enough.
#[test]
fn test_scan_has_one_end_unless_the_window_leads_by_months() {
    let ctx = sql_granularities_context();
    let scan_ends = |measure: &str| {
        let query = query(measure, "month", "2024-01-01", "2024-02-29");
        let sql = ctx.build_sql(&query).unwrap();
        sql.matches("max(\"date_to\")").count()
    };

    assert_eq!(scan_ends("by_week"), 1);
    assert_eq!(scan_ends("by_month"), 2);
}

/// `tags` multiplies `days`, so a rollup stores the window's final value.
fn partition_context() -> TestContext {
    TestContext::new_with_generated_time_series(
        MockSchema::from_yaml(indoc! {r#"
            cubes:
              - name: days
                sql: >
                  SELECT d AS created_at, 1 AS one
                  FROM generate_series('2022-01-01'::timestamp, '2025-12-31'::timestamp, '1 day') d
                joins:
                  - name: tags
                    relationship: one_to_many
                    sql: "{days}.one = {tags}.one"
                dimensions:
                  - name: created_at
                    type: time
                    sql: created_at
                    primary_key: true
                measures:
                  - name: total
                    type: sum
                    sql: one
                    rolling_window:
                      trailing: 1 month
                      leading: 1 month
              - name: tags
                sql: "SELECT 1 AS id, 1 AS one UNION ALL SELECT 2, 1"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
        "#})
        .unwrap(),
    )
    .unwrap()
}

/// A partition's dates are unknown while planning.
fn partition_query(granularity: &str) -> String {
    formatdoc! {r#"
        measures:
          - days.total
        dimensions:
          - tags.id
        time_dimensions:
          - dimension: days.created_at
            granularity: {granularity}
            dateRange:
              - "__FROM_PARTITION_RANGE"
              - "__TO_PARTITION_RANGE"
        order:
          - id: tags.id
        pre_aggregation_query: true
    "#}
}

fn last_column(result: &str) -> Vec<String> {
    table_rows(result)
        .into_iter()
        .filter_map(|row| row.last().cloned())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_partition_build_reads_the_last_day_of_the_window() {
    let ctx = partition_context();
    let query = partition_query("month");
    ctx.build_sql(&query).unwrap();

    let february = ("2024-02-01T00:00:00.000", "2024-02-29T23:59:59.999");
    if let Some(result) = ctx.try_execute_pg_partition(&query, SEED, february).await {
        // 29 days of February and 31 of March, for each tag.
        assert_eq!(last_column(&result), ["60", "60"], "{result}");
    }
}
