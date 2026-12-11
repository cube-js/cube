//! An include that excludes the view's shared calendar dimensions: a snapshot
//! of each site's current status next to carts dated by the calendar.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap_excluded.yaml",
    ))
    .unwrap()
}

const SEED: &str = "view_dimension_remap_excluded_tables.sql";

// Lead nurturing today: 3, though only s2 was first ready in 2026.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_ignores_filter() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("vdx_calendar"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 3 lead-nurturing sites, 4 carts created in 2026.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_next_to_dated_measure() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Every site: s1, s2, s4 = 1, s3 = 0. The year filter selects no rows of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_by_site_keeps_every_site() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
        dimensions:
          - biz.msid
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.msid
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("vdx_calendar"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// s1 1 / 2, s2 1 / 1, s3 0 / -, s4 1 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_and_dated_measures_by_site() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        dimensions:
          - biz.msid
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.msid
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The carts' months, each with all 3 lead-nurturing sites:
// 2026-01: 2, 2026-03: 1, 2026-04: 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_repeats_across_groups() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        dimensions:
          - biz.dt_year_month
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Groups of either dated leg: 2026-01: 2 / 2, 2026-02: - / 1, 2026-03: 1 / -,
// 2026-04: 1 / 1, each with 3 lead-nurturing sites.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_repeats_across_merged_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
          - biz.carts_paid_count
        dimensions:
          - biz.dt_year_month
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Repeated per site, across the months of its carts only:
// 2026-01 s1 2 / 1, 2026-03 s2 1 / 1, 2026-04 s4 1 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_by_month_and_site() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.carts_count
          - biz.site_status_lead_nurturing
        dimensions:
          - biz.dt_year_month
          - biz.msid
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.dt_year_month
          - id: biz.msid
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 2026-01-01: 2, 2026-03-01: 1, 2026-04-01: 1, each with 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_measure_by_time_dimension_granularity() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-12-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The US filter still applies to the snapshot: 2 sites, 3 carts in 2026.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_filter_dropped_from_and_group() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        filters:
          - and:
              - member: biz.dt_year
                operator: equals
                values: ["2026"]
              - member: biz.country
                operator: equals
                values: ["US"]
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A view dimension built on an excluded one is excluded with it: 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_view_dimension_built_on_shared_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
        filters:
          - member: biz.dt_label
            operator: equals
            values: ["Y2026"]
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("vdx_calendar"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_excluded_measure_alone_by_excluded_dimension_fails() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
        dimensions:
          - biz.dt_year_month
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error
            .message
            .contains("can't be grouped by shared dimension biz.dt_year_month"),
        "{}",
        error.message
    );
}

#[test]
fn test_excluded_filter_in_or_group_fails() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.site_status_lead_nurturing
          - biz.carts_count
        filters:
          - or:
              - member: biz.dt_year
                operator: equals
                values: ["2026"]
              - member: biz.country
                operator: equals
                values: ["US"]
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error
            .message
            .contains("can't be ignored inside an OR group"),
        "{}",
        error.message
    );
}

// Without measures the year filter places no condition either: all four sites.
#[tokio::test(flavor = "multi_thread")]
async fn test_dimension_only_query_ignores_excluded_filter() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.msid
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.msid
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("vdx_calendar"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_dimension_only_query_by_excluded_dimension_fails() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.msid
          - biz.dt_year_month
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "can't be grouped by shared dimension biz.dt_year_month: the includes of its dimensions exclude it"
        ),
        "{}",
        error.message
    );
}
