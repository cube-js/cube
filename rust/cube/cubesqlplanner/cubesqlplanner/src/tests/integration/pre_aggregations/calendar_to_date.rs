//! `to_date` windows over a period the calendar cube defines with `sql`, served
//! by a rollup.
//!
//! The rollup holds the measure, but the period starts are read from the calendar
//! cube itself, which only the source database has.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const SEED: &str = "integration_calendar_to_date_rollup_tables.sql";
const YAML: &str = "common/integration_calendar_to_date_rollup.yaml";

const MONTH_TO_DATE_BY_DAY: &str = indoc! {r#"
    measures:
      - ctd_orders.total_month_to_date
    time_dimensions:
      - dimension: ctd_calendar.date_val
        granularity: day
        dateRange:
          - "2024-04-20"
          - "2024-04-24"
    order:
      - id: ctd_calendar.date_val
"#};

const MONTH_TO_DATE_BY_DAY_WITHOUT_RANGE: &str = indoc! {r#"
    measures:
      - ctd_orders.total_month_to_date
    time_dimensions:
      - dimension: ctd_calendar.date_val
        granularity: day
    order:
      - id: ctd_calendar.date_val
"#};

/// `total` alone is a match for the external rollup.
const TOTAL_AND_MONTH_TO_DATE_BY_DAY: &str = indoc! {r#"
    measures:
      - ctd_orders.total
      - ctd_orders.total_month_to_date
    time_dimensions:
      - dimension: ctd_calendar.date_val
        granularity: day
        dateRange:
          - "2024-04-20"
          - "2024-04-24"
    order:
      - id: ctd_calendar.date_val
"#};

const QUERIES: [&str; 3] = [
    MONTH_TO_DATE_BY_DAY,
    MONTH_TO_DATE_BY_DAY_WITHOUT_RANGE,
    TOTAL_AND_MONTH_TO_DATE_BY_DAY,
];

fn ctx_with(pre_aggs: &[&str]) -> TestContext {
    TestContext::new_with_external_cubestore(
        MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs),
    )
    .unwrap()
}

/// The rollups that serve the query, and its SQL.
fn plan(ctx: &TestContext, query: &str) -> (Vec<String>, String) {
    let (sql, usages) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let mut names: Vec<_> = usages.iter().map(|usage| usage.name().clone()).collect();
    names.dedup();
    (names, sql)
}

#[tokio::test(flavor = "multi_thread")]
async fn external_rollup_does_not_serve_a_calendar_to_date_window() {
    for query in QUERIES {
        let ctx = ctx_with(&["by_day_external"]);
        let (used, sql) = plan(&ctx, query);
        assert!(used.is_empty(), "served by {used:?}:\n{query}\n{sql}");
        assert!(!sql.contains("by_day_external"), "{sql}");

        let source = ctx_with(&[]).try_execute_pg(query, SEED).await;
        assert_eq!(ctx.try_execute_pg(query, SEED).await, source, "{query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn source_rollup_serves_a_calendar_to_date_window() {
    // The external rollup is declared first, so it is matched first.
    for pre_aggs in [
        &["by_day_source"][..],
        &["by_day_external", "by_day_source"][..],
    ] {
        for query in QUERIES {
            let ctx = ctx_with(pre_aggs);
            let (used, sql) = plan(&ctx, query);
            assert_eq!(used, ["by_day_source"], "{pre_aggs:?}:\n{query}\n{sql}");

            let source = ctx_with(&[]).try_execute_pg(query, SEED).await;
            assert_eq!(ctx.try_execute_pg(query, SEED).await, source, "{query}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn calendar_to_date_window_counts_from_the_retail_month() {
    if let Some(result) = ctx_with(&["by_day_external"])
        .try_execute_pg(MONTH_TO_DATE_BY_DAY, SEED)
        .await
    {
        insta::assert_snapshot!(result);
    }
}

/// The refresh worker plans the rollup's own members without a date range to find
/// what to build. The build doesn't read the time series, so the match holds.
#[test]
fn external_rollup_is_matched_to_be_built() {
    let ctx = ctx_with(&["by_day_external"]);
    let match_only =
        format!("{MONTH_TO_DATE_BY_DAY_WITHOUT_RANGE}pre_aggregations_match_only: true\n");
    let (used, _) = plan(
        &ctx,
        &format!("{match_only}pre_aggregation_id: ctd_orders.by_day_external\n"),
    );
    assert_eq!(used, ["by_day_external"]);

    // The SQL API asks the same way whether Cube Store can run a query.
    let (used, _) = plan(&ctx, &match_only);
    assert!(used.is_empty(), "matched {used:?}");
}

/// A rollup in the source database keeps the query there, so the calendar's
/// `originalSql` in Cube Store can't stand in for its tables.
#[test]
fn source_rollup_is_not_read_next_to_a_calendar_stored_externally() {
    for query in QUERIES {
        let (used, sql) = plan(&ctx_with(&["calendar_external", "by_day_source"]), query);
        assert_eq!(used, ["by_day_source"], "{query}\n{sql}");
        assert!(sql.contains("ctd_days"), "{sql}");
        assert!(!sql.contains("ctd_calendar__calendar_external"), "{sql}");
    }
}

/// The calendar leaves `year` to the default calendar, so nothing is read from it.
#[tokio::test(flavor = "multi_thread")]
async fn external_rollup_serves_a_to_date_window_over_a_default_period() {
    let query = indoc! {r#"
        measures:
          - ctd_orders.total_year_to_date
        time_dimensions:
          - dimension: ctd_calendar.date_val
            granularity: day
            dateRange:
              - "2024-04-20"
              - "2024-04-24"
        order:
          - id: ctd_calendar.date_val
    "#};
    let ctx = ctx_with(&["by_day_external"]);
    let (used, sql) = plan(&ctx, query);
    assert_eq!(used, ["by_day_external"], "{sql}");
    assert!(!sql.contains("ctd_days"), "{sql}");

    if let Some(result) = ctx.try_execute_cubestore(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
