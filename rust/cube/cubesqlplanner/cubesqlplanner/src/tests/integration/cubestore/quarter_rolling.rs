//! Quarter rolling windows over quarter rollups, used only for quarter-aligned buckets.
//! `quarterly` and `monthly` execute in Postgres, their `_external` twins in CubeStore.

use super::switch_rolling::normalize;
use super::week_rolling::{data_rows, query, used_pre_aggregations};
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{table_rows, TestContext};
use indoc::formatdoc;

const YAML: &str = "common/integration_quarter_rolling_window.yaml";
const SEED: &str = "integration_quarter_rolling_window_tables.sql";

const FROM: &str = "2023-01-01";
const TO: &str = "2024-12-31T23:59:59.999";

const ALL_MEASURES: &[&str] = &[
    "trailing_1q_count",
    "trailing_2q_count",
    "trailing_2q_amount",
    "cumulative_count",
    "trailing_2q_pct",
    "around_1q_count",
    "leading_1q_start_count",
];

fn ctx(pre_aggs: &[&str]) -> TestContext {
    let schema = MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs);
    if pre_aggs.iter().any(|name| name.ends_with("_external")) {
        TestContext::new_with_external_cubestore(schema).unwrap()
    } else {
        TestContext::new(schema).unwrap()
    }
}

/// A single total over the date range, with no time buckets.
fn total_query(from: &str, to: &str) -> String {
    formatdoc! {r#"
        measures:
          - events.trailing_2q_count
          - events.trailing_2q_amount
          - events.cumulative_count
        time_dimensions:
          - dimension: events.created_at
            dateRange:
              - "{from}"
              - "{to}"
    "#}
}

/// Executes `query` over `rollup` and over the source tables, asserts both
/// agree, and returns the source result.
async fn assert_rollup_matches_source(rollup: &str, query: &str) -> Option<String> {
    let rollup_ctx = ctx(&[rollup]);
    let used = used_pre_aggregations(&rollup_ctx, query);
    assert!(
        !used.is_empty() && used.iter().all(|name| name == rollup),
        "expected the query to be served by {rollup}, got {used:?}"
    );
    let from_rollup = if rollup.ends_with("_external") {
        rollup_ctx.try_execute_cubestore(query, SEED).await
    } else {
        rollup_ctx.try_execute_pg(query, SEED).await
    };
    let from_source = ctx(&[]).try_execute_pg(query, SEED).await;
    if let (Some(from_rollup), Some(from_source)) = (&from_rollup, &from_source) {
        assert_eq!(
            normalize(from_rollup),
            normalize(from_source),
            "rollup and source disagree\n--- rollup ---\n{from_rollup}\n--- source ---\n{from_source}"
        );
    }
    from_source
}

#[test]
fn test_quarter_window_at_quarter_and_year_matches_quarter_rollup() {
    for rollup in ["quarterly", "quarterly_external"] {
        let ctx = ctx(&[rollup]);
        for measure in ALL_MEASURES {
            for granularity in ["quarter", "year"] {
                let q = query(&[measure], granularity, FROM, TO);
                assert_eq!(
                    used_pre_aggregations(&ctx, &q),
                    vec![rollup.to_string()],
                    "{measure} by {granularity}"
                );
            }
        }
    }
}

/// A finer query grain or a range that cuts a quarter needs finer buckets than
/// a quarter rollup has.
#[test]
fn test_quarter_window_at_other_granularities_skips_quarter_rollup() {
    for rollup in ["quarterly", "quarterly_external"] {
        let ctx = ctx(&[rollup]);
        for (granularity, from, to) in [
            ("day", FROM, TO),
            ("week", "2023-01-02", "2024-12-29T23:59:59.999"),
            ("month", FROM, TO),
            ("quarter", "2023-08-01", "2024-11-30T23:59:59.999"),
        ] {
            let q = query(&["trailing_2q_count"], granularity, from, to);
            assert!(
                used_pre_aggregations(&ctx, &q).is_empty(),
                "{granularity} query must not read the quarter rollup {rollup}"
            );
        }
        let unaligned_total = total_query("2023-08-01", "2024-11-30T23:59:59.999");
        assert!(used_pre_aggregations(&ctx, &unaligned_total).is_empty());
    }
}

/// Month buckets still serve a quarter window at every grain they divide.
#[tokio::test(flavor = "multi_thread")]
async fn test_quarter_window_month_rollup_values() {
    for granularity in ["month", "quarter", "year"] {
        let q = query(ALL_MEASURES, granularity, FROM, TO);
        for rollup in ["monthly", "monthly_external"] {
            assert_rollup_matches_source(rollup, &q).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quarter_window_quarter_rollup_values() {
    let by_quarter = query(ALL_MEASURES, "quarter", FROM, TO);
    let by_year = query(ALL_MEASURES, "year", FROM, TO);
    let total = total_query(FROM, TO);
    for rollup in ["quarterly", "quarterly_external"] {
        for q in [&by_quarter, &by_year, &total] {
            assert_rollup_matches_source(rollup, q).await;
        }
    }

    let oracle_query = query(
        &[
            "trailing_1q_count",
            "trailing_2q_count",
            "trailing_2q_amount",
            "cumulative_count",
        ],
        "quarter",
        FROM,
        TO,
    );
    let Some(from_source) = assert_rollup_matches_source("quarterly", &oracle_query).await else {
        return;
    };
    assert_eq!(data_rows(&from_source).len(), 8);
    assert_eq!(
        data_rows(&from_source),
        data_rows(&oracle().await),
        "source result disagrees with the SQL oracle"
    );
}

/// Rows shifted by a part of a quarter don't come from whole stored quarters.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_shifted_quarter_window() {
    let by_month_shift = query(&["trailing_2q_count_1m_ago"], "quarter", FROM, TO);
    let by_year_shift = query(&["trailing_2q_count_1y_ago"], "quarter", FROM, TO);
    for rollup in ["quarterly", "quarterly_external"] {
        assert!(used_pre_aggregations(&ctx(&[rollup]), &by_month_shift).is_empty());
        assert_rollup_matches_source(rollup, &by_year_shift).await;
    }
    for rollup in ["monthly", "monthly_external"] {
        assert_rollup_matches_source(rollup, &by_month_shift).await;
    }
}

/// Quarter windows must equal the same windows written in months, which keep
/// a month-grain base, for aligned and unaligned ranges alike.
#[tokio::test(flavor = "multi_thread")]
async fn test_quarter_windows_equal_their_month_twins() {
    let twins = [
        ("trailing_2q_count", "trailing_6m_count"),
        ("around_1q_count", "around_3m_count"),
        ("leading_1q_start_count", "leading_3m_start_count"),
        // The highest monthly amount: the base decides the inner grain.
        ("max_amount_2q", "max_amount_6m"),
    ];
    let measures = twins
        .iter()
        .flat_map(|(quarter, month)| [*quarter, *month])
        .collect::<Vec<_>>();
    for (granularity, from, to, buckets) in [
        ("quarter", FROM, TO, 8),
        ("quarter", "2023-08-15", "2024-11-10T23:59:59.999", 6),
        ("year", FROM, TO, 2),
        ("year", "2023-08-15", "2024-11-10T23:59:59.999", 2),
    ] {
        let q = query(&measures, granularity, from, to);
        let Some(result) = ctx(&[]).try_execute_pg(&q, SEED).await else {
            return;
        };
        let rows = table_rows(&result);
        assert_eq!(rows.len(), buckets, "{result}");
        for (i, (quarter, month)) in twins.iter().enumerate() {
            let column = |offset: usize| {
                rows.iter()
                    .map(|r| r[1 + 2 * i + offset].clone())
                    .collect::<Vec<_>>()
            };
            let quarter_values = column(0);
            assert_eq!(quarter_values, column(1), "{quarter} vs {month}\n{result}");
            assert!(
                granularity == "year" || quarter_values.iter().any(|v| v != &quarter_values[0]),
                "{quarter} is constant, so it cannot catch a shifted window\n{result}"
            );
        }
    }
}

/// Calendar quarters straddle the buckets of an `sql`-defined quarter or year,
/// so a quarter window over such a dimension keeps a month base.
#[tokio::test(flavor = "multi_thread")]
async fn test_quarter_window_over_sql_defined_granularities() {
    // `count_ytd` makes the series step by the model's own years.
    for (cube, extra_measure) in [
        ("fiscal_events", ""),
        ("fiscal_year_events", "\n  - fiscal_year_events.count_ytd"),
    ] {
        let q = formatdoc! {r#"
            measures:
              - {cube}.trailing_2q_count
              - {cube}.trailing_6m_count{extra_measure}
            time_dimensions:
              - dimension: {cube}.created_at
                granularity: year
                dateRange:
                  - "{FROM}"
                  - "{TO}"
            order:
              - id: {cube}.created_at
        "#};
        let Some(result) = ctx(&[]).try_execute_pg(&q, SEED).await else {
            return;
        };
        let rows = table_rows(&result);
        assert!(rows.len() >= 2, "{result}");
        for row in &rows {
            assert_eq!(row[1], row[2], "{result}");
        }
    }
}

#[cfg(feature = "integration-postgres")]
async fn oracle() -> String {
    use crate::test_fixtures::test_utils::{integration_context, pg_service};
    let client = pg_service::connect_and_seed(SEED).await;
    let sql = indoc::indoc! {"
        SELECT q.quarter AS created_at,
               NULLIF(COUNT(e.id) FILTER (WHERE e.created_at >= q.quarter), 0) AS trailing_1q_count,
               COUNT(e.id) FILTER (WHERE e.created_at >= q.quarter - interval '3 month') AS trailing_2q_count,
               SUM(e.value) FILTER (WHERE e.created_at >= q.quarter - interval '3 month') AS trailing_2q_amount,
               COUNT(e.id) AS cumulative_count
        FROM generate_series(timestamp '2023-01-01', timestamp '2024-10-01', interval '3 month') AS q(quarter)
        LEFT JOIN quarter_rolling_events e ON e.created_at < q.quarter + interval '3 month'
        GROUP BY q.quarter
        ORDER BY q.quarter
    "};
    let messages = client.simple_query(sql).await.unwrap();
    integration_context::format_simple_query_results(&messages)
}

#[cfg(not(feature = "integration-postgres"))]
async fn oracle() -> String {
    unreachable!("the source result is only produced under integration-postgres")
}
