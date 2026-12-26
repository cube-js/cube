//! Week rolling windows over week rollups, used only for week-aligned buckets.
//! `weekly` executes in Postgres, `weekly_external` in CubeStore.

use super::rolling_fixture::{data_rows, query, used_pre_aggregations, RollingFixture};
use crate::test_fixtures::test_utils::table_rows;
use indoc::formatdoc;

const SEED: &str = "integration_week_rolling_window_tables.sql";
const FIXTURE: RollingFixture = RollingFixture {
    yaml: "common/integration_week_rolling_window.yaml",
    seed: SEED,
};

const ALL_MEASURES: &[&str] = &[
    "trailing_3w_count",
    "trailing_3w_amount",
    "cumulative_count",
    "trailing_3w_pct",
    "around_1w_count",
];

/// A single total over the date range, with no time buckets.
fn total_query(from: &str, to: &str) -> String {
    formatdoc! {r#"
        measures:
          - events.trailing_3w_count
          - events.trailing_3w_amount
          - events.cumulative_count
        time_dimensions:
          - dimension: events.created_at
            dateRange:
              - "{from}"
              - "{to}"
    "#}
}

#[test]
fn test_week_window_at_week_granularity_matches_week_rollup() {
    for rollup in ["weekly", "weekly_external"] {
        let ctx = FIXTURE.ctx(&[rollup]);
        for measure in ALL_MEASURES {
            let q = query(&[measure], "week", "2023-06-05", "2023-07-30T23:59:59.999");
            assert_eq!(used_pre_aggregations(&ctx, &q), vec![rollup.to_string()]);
        }
    }
}

/// A finer or week-incompatible query grain, or an `offset: start` window,
/// needs day buckets, which a week rollup cannot provide.
#[test]
fn test_week_window_at_other_granularities_skips_week_rollup() {
    for rollup in ["weekly", "weekly_external"] {
        let ctx = FIXTURE.ctx(&[rollup]);
        for (granularity, from, to) in [
            ("day", "2023-06-05", "2023-07-30T23:59:59.999"),
            ("month", "2023-06-01", "2023-07-31T23:59:59.999"),
            ("quarter", "2023-04-01", "2023-09-30T23:59:59.999"),
            ("week", "2023-06-07", "2023-07-26T23:59:59.999"),
        ] {
            let q = query(&["trailing_3w_count"], granularity, from, to);
            assert!(
                used_pre_aggregations(&ctx, &q).is_empty(),
                "{granularity} query must not read the week rollup {rollup}"
            );
        }
        let offset_start = query(
            &["leading_1w_start_count"],
            "week",
            "2023-06-05",
            "2023-07-30T23:59:59.999",
        );
        assert!(
            used_pre_aggregations(&ctx, &offset_start).is_empty(),
            "an `offset: start` week window keeps a day base"
        );
        let unaligned_total = total_query("2023-06-07", "2023-07-26T23:59:59.999");
        assert!(used_pre_aggregations(&ctx, &unaligned_total).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_week_window_week_rollup_values() {
    let q = query(
        ALL_MEASURES,
        "week",
        "2023-06-05",
        "2023-07-30T23:59:59.999",
    );
    let total = total_query("2023-06-05", "2023-07-30T23:59:59.999");
    for rollup in ["weekly", "weekly_external"] {
        FIXTURE.assert_rollup_matches_source(rollup, &q).await;
        FIXTURE.assert_rollup_matches_source(rollup, &total).await;
    }

    let oracle_query = query(
        &[
            "trailing_3w_count",
            "trailing_3w_amount",
            "cumulative_count",
        ],
        "week",
        "2023-06-05",
        "2023-07-30T23:59:59.999",
    );
    let Some(from_source) = FIXTURE
        .assert_rollup_matches_source("weekly", &oracle_query)
        .await
    else {
        return;
    };
    assert_eq!(data_rows(&from_source).len(), 8);
    assert_eq!(
        data_rows(&from_source),
        data_rows(&oracle().await),
        "source result disagrees with the SQL oracle"
    );
}

/// Week windows grouped by week must equal the same windows written in days,
/// which keep a day-grain base, for aligned and unaligned ranges alike.
#[tokio::test(flavor = "multi_thread")]
async fn test_week_windows_equal_their_day_twins() {
    let twins = [
        ("trailing_3w_count", "trailing_21d_count"),
        ("around_1w_count", "around_7d_count"),
        ("leading_1w_start_count", "leading_7d_start_count"),
    ];
    let measures = twins
        .iter()
        .flat_map(|(week, day)| [*week, *day])
        .collect::<Vec<_>>();
    for (from, to) in [
        ("2023-06-05", "2023-07-30T23:59:59.999"),
        ("2023-06-07", "2023-07-26T23:59:59.999"),
    ] {
        let q = query(&measures, "week", from, to);
        let Some(result) = FIXTURE.ctx(&[]).try_execute_pg(&q, SEED).await else {
            return;
        };
        let rows = table_rows(&result);
        assert_eq!(rows.len(), 8, "{result}");
        for (i, (week, day)) in twins.iter().enumerate() {
            let column = |offset: usize| rows.iter().map(move |r| r[1 + 2 * i + offset].clone());
            let week_values = column(0).collect::<Vec<_>>();
            assert_eq!(
                week_values,
                column(1).collect::<Vec<_>>(),
                "{week} vs {day}\n{result}"
            );
            assert!(
                week_values.iter().any(|v| v != &week_values[0]),
                "{week} is constant over weeks, so it cannot catch a shifted window\n{result}"
            );
        }
    }
}

#[cfg(feature = "integration-postgres")]
async fn oracle() -> String {
    use crate::test_fixtures::test_utils::{integration_context, pg_service};
    let client = pg_service::connect_and_seed(SEED).await;
    let sql = indoc::indoc! {"
        SELECT w.week AS created_at,
               COUNT(e.id) FILTER (WHERE e.created_at >= w.week - interval '2 week') AS trailing_3w_count,
               SUM(e.value) FILTER (WHERE e.created_at >= w.week - interval '2 week') AS trailing_3w_amount,
               COUNT(e.id) AS cumulative_count
        FROM generate_series(timestamp '2023-06-05', timestamp '2023-07-24', interval '1 week') AS w(week)
        LEFT JOIN week_rolling_events e ON e.created_at < w.week + interval '1 week'
        GROUP BY w.week
        ORDER BY w.week
    "};
    let messages = client.simple_query(sql).await.unwrap();
    integration_context::format_simple_query_results(&messages)
}

#[cfg(not(feature = "integration-postgres"))]
async fn oracle() -> String {
    unreachable!("the source result is only produced under integration-postgres")
}
