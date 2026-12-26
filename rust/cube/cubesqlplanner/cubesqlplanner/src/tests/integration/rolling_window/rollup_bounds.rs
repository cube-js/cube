//! A rolling window queried with a date range but no granularity reads one
//! range, which starts and ends where the window does. A rollup has to fit that
//! range, not the date range of the query.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use chrono_tz::Tz;

const SEED: &str = "integration_rolling_window_rollup_bounds_tables.sql";

const FEBRUARY: (&str, &str) = ("2024-02-01", "2024-02-29");

fn ctx(pre_aggs: &[&str], timezone: Tz) -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_rolling_window_rollup_bounds.yaml")
        .only_pre_aggregations(pre_aggs);
    TestContext::new_with_timezone(schema, timezone).unwrap()
}

fn query(measure: &str, (from, to): (&str, &str)) -> String {
    format!(
        "measures:\n  - events.{measure}\ntime_dimensions:\n  - dimension: events.created_at\n    dateRange:\n      - '{from}'\n      - '{to}'\n"
    )
}

/// The granularities whose rollup matches, out of all the stored ones.
fn matched(measure: &str, range: (&str, &str), mode: &str, timezone: Tz) -> Vec<&'static str> {
    ["day", "week", "month", "quarter", "fiscal_year"]
        .into_iter()
        .filter(|grain| {
            let (_, used) = ctx(&[&format!("{grain}_{mode}")], timezone)
                .build_sql_with_used_pre_aggregations(&query(measure, range))
                .unwrap();
            !used.is_empty()
        })
        .collect()
}

/// Asserts which strict rollups match, and that each returns the source's total.
async fn assert_strict(measure: &str, range: (&str, &str), grains: &[&str], total: &str) {
    assert_strict_in(Tz::UTC, measure, range, grains, total).await
}

async fn assert_strict_in(
    timezone: Tz,
    measure: &str,
    range: (&str, &str),
    grains: &[&str],
    total: &str,
) {
    assert_eq!(
        matched(measure, range, "strict", timezone),
        grains,
        "{measure} {range:?}"
    );
    let query = query(measure, range);
    let Some(source) = ctx(&[], timezone).try_execute_pg(&query, SEED).await else {
        return;
    };
    assert_eq!(source.lines().last().unwrap().trim(), total, "{source}");
    for grain in grains {
        let from_rollup = ctx(&[&format!("{grain}_strict")], timezone)
            .try_execute_pg(&query, SEED)
            .await
            .unwrap();
        assert_eq!(from_rollup, source, "{measure} {range:?} from {grain}");
    }
}

// A month before the end of February 29 is the end of January 29, inside a month.
#[tokio::test(flavor = "multi_thread")]
async fn trailing_window_starting_inside_a_period_skips_the_rollup() {
    assert_strict("last_month", FEBRUARY, &["day"], "4").await;
}

// The week of February 1 starts on January 29.
#[tokio::test(flavor = "multi_thread")]
async fn to_date_window_starting_inside_a_period_skips_the_rollup() {
    assert_strict("week_to_date", FEBRUARY, &["day"], "4").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn window_on_period_boundaries_uses_the_rollup() {
    assert_strict(
        "last_month",
        ("2024-01-01", "2024-01-31"),
        &["day", "month"],
        "3",
    )
    .await;
    assert_strict("month_before", FEBRUARY, &["day", "month"], "3").await;
    assert_strict(
        "last_week",
        ("2024-02-05", "2024-02-11"),
        &["day", "week"],
        "1",
    )
    .await;
}

// Only the end of the window is a bound, wherever the date range starts.
#[tokio::test(flavor = "multi_thread")]
async fn unbounded_window_is_matched_by_its_only_bound() {
    assert_strict(
        "running",
        ("2024-02-05", "2024-02-29"),
        &["day", "month"],
        "5",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn window_bounds_are_checked_in_the_query_timezone() {
    let timezone = Tz::America__Los_Angeles;
    let january = ("2024-01-01", "2024-01-31");
    assert_strict_in(timezone, "last_month", january, &["day", "month"], "3").await;
    assert_strict_in(timezone, "last_month", FEBRUARY, &["day"], "4").await;
}

// The unit of the window is finer than the rollup, but the window fits it.
#[tokio::test(flavor = "multi_thread")]
async fn window_of_several_finer_units_uses_the_rollup_it_fits() {
    let week = ("2024-02-05", "2024-02-11");
    assert_strict("last_7_days", week, &["day", "week"], "1").await;
    assert_eq!(
        matched("last_7_days", week, "loose", Tz::UTC),
        ["day", "week"]
    );

    let quarter = ("2024-01-01", "2024-03-31");
    let grains = ["day", "week", "month", "quarter"];
    assert_strict("last_quarter", quarter, &grains, "5").await;
    assert_eq!(matched("last_quarter", quarter, "loose", Tz::UTC), grains);
}

// A non-strict rollup may miss the bounds, but its periods divide the window's
// unit, as they do for a query with a granularity.
#[test]
fn non_strict_rollup_divides_the_unit_of_the_window() {
    let loose = |measure| matched(measure, FEBRUARY, "loose", Tz::UTC);
    assert_eq!(loose("last_month"), ["day", "month"]);
    assert_eq!(loose("month_before"), ["day", "month"]);
    assert_eq!(loose("last_week"), ["day", "week"]);
    assert_eq!(loose("last_7_days"), ["day"]);
    assert_eq!(loose("week_to_date"), ["day", "week"]);
    assert_eq!(loose("fiscal_ytd"), ["day", "month", "fiscal_year"]);
    assert_eq!(
        loose("running"),
        ["day", "week", "month", "quarter", "fiscal_year"]
    );
}

// The interval of a window is plain date arithmetic, so a redefined period of
// the same name doesn't keep finer rollups away.
#[test]
fn non_strict_rollup_serves_a_window_over_a_redefined_period() {
    let query = query("last_month", FEBRUARY).replace("events.", "retail_events.");
    for rollup in ["day_loose", "month_loose"] {
        let schema =
            MockSchema::from_yaml_file("common/integration_rolling_window_rollup_bounds.yaml")
                .only_pre_aggregations(&[rollup]);
        let (_, used) = TestContext::new(schema)
            .unwrap()
            .build_sql_with_used_pre_aggregations(&query)
            .unwrap();
        assert_eq!(used.len(), 1, "{rollup}");
    }
}

// Both windows read January 1 to 20, but only a month fits a `month` rollup.
#[test]
fn windows_over_the_same_dates_are_matched_by_their_own_unit() {
    let uses_rollup = |measures: &str| {
        let query = query(measures, ("2024-01-01", "2024-01-20"));
        let (_, used) = ctx(&["month_loose"], Tz::UTC)
            .build_sql_with_used_pre_aggregations(&query)
            .unwrap();
        !used.is_empty()
    };
    assert!(uses_rollup("staged_month_to_date"));
    assert!(!uses_rollup("staged_week_to_date"));
    assert!(!uses_rollup(
        "staged_week_to_date\n  - events.staged_month_to_date"
    ));
    assert!(!uses_rollup(
        "staged_month_to_date\n  - events.staged_week_to_date"
    ));
}
