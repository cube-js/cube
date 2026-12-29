//! A view's default filter on a shared dimension: each measure is filtered on
//! its own include's remap, as by the same filter in the query.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn roles_context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap.yaml",
    ))
    .unwrap()
}

fn joined_facts_context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap_joined_facts.yaml",
    ))
    .unwrap()
}

const ROLES_SEED: &str = "view_dimension_remap_tables.sql";
const JOINED_FACTS_SEED: &str = "view_dimension_remap_joined_facts_tables.sql";

// Purchased in 2026: 2 (3, 4); cancelled in 2026: 2 (1, 3); carts of 2026: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_filter_on_each_measure_role() {
    let ctx = roles_context();
    let query = indoc! {r#"
        measures:
          - biz_2026.purchases_count
          - biz_2026.cancellations_cancellations
          - biz_2026.carts_count
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains(r#"purchase_cal".dt_year = $"#), "{sql}");
    assert!(sql.contains(r#"cancel_cal".dt_year = $"#), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, ROLES_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 2026-01: 1 purchase. 2026-02: 1 purchase, 2 cancellations, 2 carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_filter_grouped_by_shared_dimension() {
    let ctx = roles_context();
    let query = indoc! {r#"
        measures:
          - biz_2026.purchases_count
          - biz_2026.cancellations_cancellations
          - biz_2026.carts_count
        dimensions:
          - biz_2026.dt_year_month
        order:
          - id: biz_2026.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, ROLES_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Without measures, the default filter reads the remap of the query's
// dimensions: 2026-01 pro (3), 2026-02 basic (4).
#[tokio::test(flavor = "multi_thread")]
async fn test_default_filter_without_measures() {
    let ctx = roles_context();
    let query = indoc! {r#"
        dimensions:
          - biz_2026.subs_plan
          - biz_2026.dt_year_month
        order:
          - id: biz_2026.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, ROLES_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A filter on the shared dimension releases the default one through `unless`:
// purchased in 2025: 2 (1, 2); cancelled in 2025: 1 (2); carts of 2025: 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_filter_released_by_unless() {
    let ctx = roles_context();
    let query = indoc! {r#"
        measures:
          - biz_2026.purchases_count
          - biz_2026.cancellations_cancellations
          - biz_2026.carts_count
        filters:
          - member: biz_2026.dt_year
            operator: equals
            values: ["2025"]
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("'2026'"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, ROLES_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 3 / 3. Counted through carts, by the carts' year, checkouts would be 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_filter_on_facts_joining_each_other() {
    let ctx = joined_facts_context();
    let query = indoc! {r#"
        measures:
          - shop_2026.carts_count
          - shop_2026.checkouts_count
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("COUNT(DISTINCT"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, JOINED_FACTS_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The rows of a result, without its header, which names the view.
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

// A default filter on a shared time dimension reads like the same filter in
// the query: runs `default_query` on the view with the default filter and
// `explicit_query` on `biz`, which has none, and compares their rows.
async fn assert_same_as_explicit_filter(name: &str, default_query: &str, explicit_query: &str) {
    let ctx = roles_context();
    ctx.build_sql(default_query).unwrap();
    ctx.build_sql(explicit_query).unwrap();

    if let (Some(with_default), Some(with_explicit)) = (
        ctx.try_execute_pg(default_query, ROLES_SEED).await,
        ctx.try_execute_pg(explicit_query, ROLES_SEED).await,
    ) {
        assert_eq!(rows(&with_default), rows(&with_explicit));
        insta::assert_snapshot!(name, with_default);
    }
}

// From 2026 on: 2 purchases (3, 4), 2 cancellations (1, 3), 2 carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_date_filter_on_each_measure_role() {
    assert_same_as_explicit_filter(
        "default_date_filter_on_each_measure_role",
        indoc! {r#"
            measures:
              - biz_from_2026.purchases_count
              - biz_from_2026.cancellations_cancellations
              - biz_from_2026.carts_count
        "#},
        indoc! {r#"
            measures:
              - biz.purchases_count
              - biz.cancellations_cancellations
              - biz.carts_count
            filters:
              - member: biz.dt_ts
                operator: afterOrOnDate
                values: ["2026-01-01"]
        "#},
    )
    .await;
}

// 2026-01: 1 purchase. 2026-02: 1 purchase, 2 cancellations, 2 carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_date_filter_by_granularity() {
    assert_same_as_explicit_filter(
        "default_date_filter_by_granularity",
        indoc! {r#"
            measures:
              - biz_from_2026.purchases_count
              - biz_from_2026.cancellations_cancellations
              - biz_from_2026.carts_count
            time_dimensions:
              - dimension: biz_from_2026.dt_ts
                granularity: month
            order:
              - id: biz_from_2026.dt_ts
        "#},
        indoc! {r#"
            measures:
              - biz.purchases_count
              - biz.cancellations_cancellations
              - biz.carts_count
            time_dimensions:
              - dimension: biz.dt_ts
                granularity: month
            filters:
              - member: biz.dt_ts
                operator: afterOrOnDate
                values: ["2026-01-01"]
            order:
              - id: biz.dt_ts
        "#},
    )
    .await;
}

// A rolling measure of one role next to a measure of another.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_date_filter_with_rolling_measure() {
    assert_same_as_explicit_filter(
        "default_date_filter_with_rolling_measure",
        indoc! {r#"
            measures:
              - biz_from_2026.purchases_count
              - biz_from_2026.cancellations_cancellations_cumulative
            time_dimensions:
              - dimension: biz_from_2026.dt_ts
                granularity: month
                dateRange:
                  - "2026-01-01"
                  - "2026-03-31"
            order:
              - id: biz_from_2026.dt_ts
        "#},
        indoc! {r#"
            measures:
              - biz.purchases_count
              - biz.cancellations_cancellations_cumulative
            time_dimensions:
              - dimension: biz.dt_ts
                granularity: month
                dateRange:
                  - "2026-01-01"
                  - "2026-03-31"
            filters:
              - member: biz.dt_ts
                operator: afterOrOnDate
                values: ["2026-01-01"]
            order:
              - id: biz.dt_ts
        "#},
    )
    .await;
}

// A time-shifted measure of one role next to a measure of another.
#[tokio::test(flavor = "multi_thread")]
async fn test_default_date_filter_with_time_shift() {
    assert_same_as_explicit_filter(
        "default_date_filter_with_time_shift",
        indoc! {r#"
            measures:
              - biz_from_2026.carts_count
              - biz_from_2026.cancellations_cancellations_prev_year
            time_dimensions:
              - dimension: biz_from_2026.dt_ts
                granularity: year
                dateRange:
                  - "2026-01-01"
                  - "2026-12-31"
        "#},
        indoc! {r#"
            measures:
              - biz.carts_count
              - biz.cancellations_cancellations_prev_year
            time_dimensions:
              - dimension: biz.dt_ts
                granularity: year
                dateRange:
                  - "2026-01-01"
                  - "2026-12-31"
            filters:
              - member: biz.dt_ts
                operator: afterOrOnDate
                values: ["2026-01-01"]
        "#},
    )
    .await;
}

// The default filter puts the shared dimension in every query, so a view
// measure without a remap fails even when the query doesn't name it.
#[test]
fn test_default_filter_rejects_view_measure_without_remap() {
    let ctx = roles_context();
    let query = indoc! {r#"
        measures:
          - biz_from_2026.carts_count_direct
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "Measure biz_from_2026.carts_count_direct has no remap of shared dimension biz_from_2026.dt_ts"
        ),
        "{}",
        error.message
    );
}
