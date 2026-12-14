use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::{formatdoc, indoc};

const SEED: &str = "integration_local_time_tables.sql";

const YAML: &str = "common/integration_local_time.yaml";

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file(YAML).only_pre_aggregations(&[]);
    TestContext::new(schema).unwrap()
}

// A query timezone west of UTC: converting the stored dates shifts every one of
// them back a day.
fn in_los_angeles(members_yaml: &str) -> String {
    formatdoc! {"
        {members_yaml}timezone: \"America/Los_Angeles\"
        convert_tz_for_raw_time_dimension: true
    "}
}

fn tz_conversions_count(sql: &str) -> usize {
    sql.matches("AT TIME ZONE").count()
}

fn rows(result: &str) -> Vec<Vec<String>> {
    result
        .lines()
        .skip(2)
        .map(|line| {
            line.split('|')
                .map(|cell| cell.trim().to_string())
                .collect()
        })
        .collect()
}

fn by_day_query(member: &str) -> String {
    in_los_angeles(&formatdoc! {"
        measures:
          - {cube}.total
        time_dimensions:
          - dimension: {member}
            granularity: day
        order:
          - id: {member}
    ", cube = member.split('.').next().unwrap()})
}

fn single_day_query(member: &str) -> String {
    in_los_angeles(&formatdoc! {"
        measures:
          - {cube}.total
        time_dimensions:
          - dimension: {member}
            granularity: day
            dateRange:
              - \"2025-01-02\"
              - \"2025-01-02\"
    ", cube = member.split('.').next().unwrap()})
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_by_day_keeps_stored_dates() {
    let ctx = create_context();
    let query = by_day_query("sales.sale_date");

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![
                vec!["2025-01-01 00:00:00+00", "10"],
                vec!["2025-01-02 00:00:00+00", "20"],
                vec!["2025-01-03 00:00:00+00", "30"],
            ],
            "got: {result}"
        );
    }
}

// The same column without `local_time` is still read as UTC and converted.
#[tokio::test(flavor = "multi_thread")]
async fn test_converted_by_day_shifts_stored_dates() {
    let ctx = create_context();
    let query = by_day_query("sales.sale_date_converted");

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 1, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![
                vec!["2024-12-31 00:00:00", "10"],
                vec!["2025-01-01 00:00:00", "20"],
                vec!["2025-01-02 00:00:00", "30"],
            ],
            "got: {result}"
        );
    }
}

// The bounds are the dates asked for, not those dates moved to UTC.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_date_range_takes_bounds_literally() {
    let ctx = create_context();
    let query = single_day_query("sales.sale_date");

    ctx.build_sql(&query).unwrap();

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![vec!["2025-01-02 00:00:00+00", "20"]],
            "got: {result}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_dimension_filter_takes_bounds_literally() {
    let ctx = create_context();
    let query = in_los_angeles(indoc! {"
        measures:
          - sales.total
        dimensions:
          - sales.sale_date
        filters:
          - dimension: sales.sale_date
            operator: inDateRange
            values:
              - \"2025-01-02\"
              - \"2025-01-02\"
    "});

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![vec!["2025-01-02", "20"]],
            "got: {result}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_single_date_filter_takes_bound_literally() {
    let ctx = create_context();
    let query = in_los_angeles(indoc! {"
        measures:
          - sales.total
        filters:
          - dimension: sales.sale_date
            operator: afterOrOnDate
            values:
              - \"2025-01-02\"
    "});

    ctx.build_sql(&query).unwrap();

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(rows(&result), vec![vec!["50"]], "got: {result}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_through_view() {
    let ctx = create_context();

    let query = by_day_query("sales_view.sale_date");
    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");
    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![
                vec!["2025-01-01 00:00:00+00", "10"],
                vec!["2025-01-02 00:00:00+00", "20"],
                vec!["2025-01-03 00:00:00+00", "30"],
            ],
            "got: {result}"
        );
    }

    let query = single_day_query("sales_view.sale_date");
    ctx.build_sql(&query).unwrap();
    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![vec!["2025-01-02 00:00:00+00", "20"]],
            "got: {result}"
        );
    }
}

// A dimension whose SQL already applies a per-row offset is not shifted again.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_per_row_offset_applied_once() {
    let ctx = create_context();
    let query = in_los_angeles(indoc! {"
        measures:
          - sales.total
        time_dimensions:
          - dimension: sales.local_sold_at
            granularity: hour
        order:
          - id: sales.local_sold_at
    "});

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(
            rows(&result),
            vec![
                vec!["2024-12-31 19:00:00", "10"],
                vec!["2025-01-01 19:00:00", "20"],
                vec!["2025-01-03 04:00:00", "30"],
            ],
            "got: {result}"
        );
    }
}

// A rolling window compares the stored dates with bounds in local time too.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_rolling_windows() {
    let ctx = create_context();
    let query = in_los_angeles(indoc! {"
        measures:
          - sales.running_total
          - sales.month_to_date
        time_dimensions:
          - dimension: sales.sale_date
            granularity: day
            dateRange:
              - \"2025-01-01\"
              - \"2025-01-03\"
        order:
          - id: sales.sale_date
    "});

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        let values: Vec<Vec<String>> = rows(&result)
            .into_iter()
            .map(|row| row[1..].to_vec())
            .collect();
        assert_eq!(
            values,
            vec![vec!["10", "10"], vec!["30", "30"], vec!["60", "60"]],
            "got: {result}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_rolling_windows_without_granularity() {
    let ctx = create_context();
    let query = in_los_angeles(indoc! {"
        measures:
          - sales.running_total
          - sales.month_to_date
        time_dimensions:
          - dimension: sales.local_sold_at
            dateRange:
              - \"2025-01-01\"
              - \"2025-01-01\"
    "});

    let sql = ctx.build_sql(&query).unwrap();
    assert_eq!(tz_conversions_count(&sql), 0, "got: {sql}");

    if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
        assert_eq!(rows(&result), vec![vec!["30", "20"]], "got: {result}");
    }
}

// The orchestrator binds a partition's bounds converted to UTC, whatever the
// column holds; a local-time column compares them back in the query's timezone.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_partition_build_takes_its_local_day() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - sales.total
        time_dimensions:
          - dimension: sales.sale_date
            granularity: day
            dateRange:
              - "__FROM_PARTITION_RANGE"
              - "__TO_PARTITION_RANGE"
        timezone: "America/Los_Angeles"
        pre_aggregation_query: true
    "#};

    let partition = ctx
        .try_execute_pg_partition(
            query,
            SEED,
            ("2025-01-02T08:00:00.000Z", "2025-01-03T07:59:59.999Z"),
        )
        .await;

    if let Some(result) = partition {
        assert_eq!(
            rows(&result),
            vec![vec!["2025-01-02 00:00:00+00", "20"]],
            "got: {result}"
        );
    }
}

// A `FILTER_PARAMS` binding inside the cube's SQL takes the same local day.
// Both the column form and the compiled form of the binding.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_partition_build_through_filter_params() {
    let ctx = create_context();
    for (member, day) in [
        ("sales_pushed_down.sale_date", "2025-01-02 00:00:00+00"),
        ("sales_callback.sold_at", "2025-01-02 00:00:00"),
    ] {
        let cube = member.split('.').next().unwrap();
        let query = formatdoc! {r#"
            measures:
              - {cube}.total
            time_dimensions:
              - dimension: {member}
                granularity: day
                dateRange:
                  - "__FROM_PARTITION_RANGE"
                  - "__TO_PARTITION_RANGE"
            timezone: "America/Los_Angeles"
            pre_aggregation_query: true
        "#};

        let partition = ctx
            .try_execute_pg_partition(
                &query,
                SEED,
                ("2025-01-02T08:00:00.000Z", "2025-01-03T07:59:59.999Z"),
            )
            .await;

        if let Some(result) = partition {
            assert_eq!(rows(&result), vec![vec![day, "20"]], "{member}: {result}");
        }
    }
}

// The rollup stores the dates as they are, so reading it agrees with the source.
#[tokio::test(flavor = "multi_thread")]
async fn test_local_time_rollup_matches_source() {
    let with_rollup =
        TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(&["by_sale_date"]))
            .unwrap();

    for query in [
        by_day_query("sales.sale_date"),
        single_day_query("sales.sale_date"),
    ] {
        let (sql, usages) = with_rollup
            .build_sql_with_used_pre_aggregations(&query)
            .unwrap();
        assert!(
            usages.iter().any(|u| u.name() == "by_sale_date"),
            "expected the rollup to serve the query; SQL:\n{sql}"
        );
        if let Some(rollup) = with_rollup.try_execute_pg(&query, SEED).await {
            let source = create_context().try_execute_pg(&query, SEED).await.unwrap();
            assert_eq!(
                rows(&rollup),
                rows(&source),
                "rollup: {rollup}\nsource: {source}"
            );
        }
    }
}
