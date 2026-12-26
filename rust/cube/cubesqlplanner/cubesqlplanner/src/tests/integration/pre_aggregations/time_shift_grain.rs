//! A shifted read offsets the rollup's time column, which holds period starts,
//! so only a shift by whole periods can be served from it.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::{formatdoc, indoc};
use itertools::Itertools;

const SEED: &str = "integration_time_shift_grain_tables.sql";
const YAML: &str = "common/integration_time_shift_grain.yaml";

fn ctx_with(rollups: &[&str]) -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(rollups)).unwrap()
}

fn query(measure: &str, dimension: &str, granularity: &str) -> String {
    formatdoc! {r#"
        measures:
          - {measure}
        time_dimensions:
          - dimension: {dimension}
            granularity: {granularity}
        order:
          - id: {dimension}
    "#}
}

fn used_rollups(query: &str, rollups: &[&str]) -> Vec<String> {
    let (_, usages) = ctx_with(rollups)
        .build_sql_with_used_pre_aggregations(query)
        .unwrap();
    usages.iter().map(|u| u.name().clone()).unique().collect()
}

/// Asserts which of `rollups` serves the query, and that a rollup returns the
/// values of the source tables.
async fn assert_served_by(query: &str, rollups: &[&str], expected: Option<&str>) {
    let used = used_rollups(query, rollups);
    assert_eq!(used, expected.into_iter().collect_vec(), "{query}");
    if used.is_empty() {
        return;
    }
    let served = ctx_with(rollups).try_execute_pg(query, SEED).await;
    let source = ctx_with(&[]).try_execute_pg(query, SEED).await;
    assert_eq!(served, source, "{query}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_serves_shifts_by_whole_periods_only() {
    let cases = [
        ("by_day", "day", "amount_12_hours_ago", false),
        ("by_day", "day", "amount_1_day_ago", true),
        ("by_day", "month", "amount_1_month_ago", true),
        ("by_week", "week", "amount_1_day_ago", false),
        ("by_week", "week", "amount_2_weeks_ago", true),
        ("by_week", "week", "amount_1_month_ago", false),
        ("by_week", "week", "amount_1_year_ago", false),
        ("by_month", "month", "amount_2_weeks_ago", false),
        ("by_month", "month", "amount_1_month_ago", true),
        ("by_quarter", "quarter", "amount_1_month_ago", false),
        ("by_quarter", "year", "amount_1_month_ago", false),
        ("by_quarter", "quarter", "amount_3_months_ago", true),
        ("by_quarter", "year", "amount_1_year_ago", true),
        (
            "by_fiscal_quarter",
            "fiscal_quarter",
            "amount_1_month_ago",
            false,
        ),
        (
            "by_fiscal_quarter",
            "fiscal_quarter",
            "amount_3_months_ago",
            true,
        ),
        // January 30 and 31 both move to February 28, but keep their time.
        (
            "by_day_from_six",
            "day_from_six",
            "amount_1_month_ago",
            false,
        ),
        ("by_day_from_six", "day_from_six", "amount_1_day_ago", true),
        (
            "by_month_from_15th",
            "month_from_15th",
            "amount_1_month_ago",
            true,
        ),
        // Such months start on the 19th to the 22nd.
        (
            "by_month_from_10_days_early",
            "month_from_10_days_early",
            "amount_1_month_ago",
            false,
        ),
        (
            "by_year_from_10_days_early",
            "year_from_10_days_early",
            "amount_1_year_ago",
            true,
        ),
    ];
    for (rollup, granularity, measure, served) in cases {
        for cube in ["events", "events_view"] {
            let query = query(
                &format!("{cube}.{measure}"),
                &format!("{cube}.created_at"),
                granularity,
            );
            assert_served_by(&query, &[rollup], served.then_some(rollup)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finer_rollup_serves_a_shift_the_coarser_one_cannot() {
    let by_quarter = query("events.amount_1_month_ago", "events.created_at", "quarter");
    assert_served_by(&by_quarter, &["by_quarter", "by_month"], Some("by_month")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_with_a_finer_grain_column_reads_that_column() {
    let by_quarter = query("events.amount_1_month_ago", "events.created_at", "quarter");
    let rollup = "by_quarter_and_month";
    assert_served_by(&by_quarter, &[rollup], Some(rollup)).await;
}

// The range falls on both weeks and months, and only months carry the shift.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_the_shift_does_not_fit_is_passed_over() {
    let query = indoc! {r#"
        measures:
          - events.amount_1_month_ago
        time_dimensions:
          - dimension: events.created_at
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
    "#};
    let rollup = "by_week_and_month";
    assert_served_by(query, &[rollup], Some(rollup)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raw_column_carries_any_shift() {
    let rollup = "by_quarter_and_raw";
    let by_date = indoc! {r#"
        measures:
          - events.amount_1_month_ago
        dimensions:
          - events.created_at
        order:
          - id: events.created_at
    "#};
    assert_served_by(by_date, &[rollup], Some(rollup)).await;

    let filtered = |from: &str, to: &str| {
        formatdoc! {r#"
            measures:
              - events.amount_1_month_ago
            filters:
              - dimension: events.created_at
                operator: inDateRange
                values:
                  - "{from}"
                  - "{to}"
        "#}
    };
    let off_the_quarter = filtered("2024-01-10", "2024-02-20");
    assert_served_by(&off_the_quarter, &[rollup], Some(rollup)).await;
    // Such a range reads the quarter column.
    let whole_quarter = filtered("2024-01-01", "2024-03-31");
    assert_served_by(&whole_quarter, &[rollup], None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_date_range_is_shifted_by_whole_periods_too() {
    let in_2024 = |measure: &str| {
        formatdoc! {r#"
            measures:
              - events.{measure}
            time_dimensions:
              - dimension: events.created_at
                dateRange:
                  - "2024-01-01"
                  - "2024-12-31"
        "#}
    };
    assert_served_by(&in_2024("amount_1_month_ago"), &["by_quarter"], None).await;
    let served = in_2024("amount_3_months_ago");
    assert_served_by(&served, &["by_quarter"], Some("by_quarter")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shift_on_a_member_computed_from_the_stored_one() {
    let computed = "events.created_at_or_epoch";
    let refused = query("events.amount_1_month_ago", computed, "quarter");
    assert_served_by(&refused, &["by_quarter"], None).await;
    let served = query("events.amount_3_months_ago", computed, "quarter");
    assert_served_by(&served, &["by_quarter"], Some("by_quarter")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shifted_rolling_window_needs_whole_periods() {
    let query = indoc! {r#"
        measures:
          - events.amount_trailing_year_1_month_ago
        time_dimensions:
          - dimension: events.created_at
            granularity: quarter
            dateRange:
              - "2024-01-01"
              - "2024-12-31"
        order:
          - id: events.created_at
    "#};
    assert_served_by(query, &["by_quarter"], None).await;
    assert_served_by(query, &["by_month"], Some("by_month")).await;
}

// Nothing reads the time column, so the shift has nothing to move.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_without_the_time_dimension_keeps_the_rollup() {
    let query = "measures:\n  - events.amount_1_month_ago\n";
    assert_served_by(query, &["by_quarter"], Some("by_quarter")).await;
}

// The legs store the key truncated to a month, and the rollupJoin lists it only
// as a plain dimension.
#[test]
fn a_join_key_stored_truncated_carries_no_shift() {
    let leg = |members: &str| {
        formatdoc! {r#"
            type: rollup
                    {members}
                    time_dimension: day
                    granularity: month"#}
    };
    let yaml = formatdoc! {r#"
        cubes:
          - name: facts
            sql: "SELECT * FROM rjk_facts"
            dimensions:
              - {{ name: id, type: number, sql: id, primary_key: true }}
              - {{ name: day, type: time, sql: day }}
            measures:
              - {{ name: amount, type: sum, sql: amount }}
              - name: amount_1_day_ago
                type: number
                multi_stage: true
                sql: "{{amount}}"
                time_shift:
                  - {{ interval: 1 day, type: prior }}
            pre_aggregations:
              - name: facts_rollup
                {facts_leg}
          - name: dates
            sql: "SELECT * FROM rjk_dates"
            joins:
              - name: facts
                relationship: one_to_many
                sql: "{{CUBE.day}} = {{facts.day}}"
            dimensions:
              - {{ name: day, type: time, sql: day, primary_key: true }}
              - {{ name: label, type: string, sql: quarter_label }}
            pre_aggregations:
              - name: dates_rollup
                {dates_leg}
              - name: joined
                type: rollupJoin
                measures: [facts.amount]
                dimensions: [label, facts.day]
                rollups: [dates.dates_rollup, facts.facts_rollup]
    "#, facts_leg = leg("measures: [amount]"), dates_leg = leg("dimensions: [label]")};
    let used = |measure: &str| {
        let schema = MockSchema::from_yaml(&yaml).unwrap();
        let ctx = TestContext::new(schema).unwrap();
        let query = formatdoc! {r#"
            measures:
              - facts.{measure}
            dimensions:
              - dates.label
              - facts.day
        "#};
        let (_, usages) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
        usages.iter().map(|u| u.name().clone()).collect_vec()
    };
    assert_eq!(used("amount"), ["joined"]);
    assert_eq!(used("amount_1_day_ago"), Vec::<String>::new());
}
