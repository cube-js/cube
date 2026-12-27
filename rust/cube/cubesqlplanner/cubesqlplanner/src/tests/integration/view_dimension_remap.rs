use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap.yaml",
    ))
    .unwrap()
}

const SEED: &str = "view_dimension_remap_tables.sql";

// Cancelled in 2026: subscriptions 1 and 3, not the one purchased in 2026.
#[tokio::test(flavor = "multi_thread")]
async fn test_filter_on_mapped_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains("subscriptions__cancel_cal"), "{sql}");
    assert!(!sql.contains("subscriptions__purchase_cal"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 2026-02: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_group_by_mapped_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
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

// Purchased in 2026: 2026-01: 1 (subscription 3), 2026-02: 1 (subscription 4).
#[tokio::test(flavor = "multi_thread")]
async fn test_other_role_of_the_same_fact() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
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

// 2026-02-01: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_mapped_time_dimension_granularity() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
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

// Both measures of the cancellations include share its mappings: 2 and 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_measures_sharing_mappings() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_count
          - biz.cancellations_cancellations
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

// A dimension of the fact itself is not mapped: pro: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_mapped_next_to_plain_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
        dimensions:
          - biz.subs_plan
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.subs_plan
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Without a calendar dimension there is nothing to map: all 3 cancellations.
#[tokio::test(flavor = "multi_thread")]
async fn test_no_mapped_dimension_in_query() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("vdo_calendar"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A measure without mappings keeps its own join: 2025-09: 1, 2026-02: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_measure_without_mappings() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.carts_count
        dimensions:
          - biz.dt_year_month
        order:
          - id: biz.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Each fact on its own date, one filter: 2026-02: 2 cancellations, 2 carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_mapped_and_plain_measures_by_one_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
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

// 2026-01: 1 purchase. 2026-02: 1 purchase, 2 cancellations, 2 carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_of_one_fact_and_another_fact() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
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

// Purchased in 2026: 2 (3, 4); cancelled in 2026: 2 (1, 3). One filter must
// not narrow both roles to the subscription that has both dates in 2026.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_of_one_fact_by_filter_only() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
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

// The same cube measure under two roles: 2026-01: 1 / -, 2026-02: 1 / 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_one_cube_measure_under_two_roles() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_count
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

// 2026-01-01: 1 purchase. 2026-02-01: 1 purchase, 2 cancellations.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_by_time_dimension_granularity() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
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

// The measure filter applies over the merged legs: only 2026-02 has more than
// one cancellation, and it keeps its purchase and carts.
#[tokio::test(flavor = "multi_thread")]
async fn test_measure_filter_over_merged_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
          - biz.carts_count
        dimensions:
          - biz.dt_year_month
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
          - member: biz.cancellations_cancellations
            operator: gt
            values: ["1"]
        order:
          - id: biz.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Order and limit apply over the merged legs: the last month, 2026-02.
#[tokio::test(flavor = "multi_thread")]
async fn test_order_and_limit_over_merged_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
        dimensions:
          - biz.dt_year_month
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.dt_year_month
            desc: true
        limit: 1
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_ungrouped_query_with_different_mappings_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
        dimensions:
          - biz.dt_year_month
        ungrouped: true
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error
            .message
            .contains("An ungrouped query can't have measures that need different dimensions"),
        "{}",
        error.message
    );
}

// A rolling measure without mappings next to a mapped one. Purchases:
// 2026-01: 1, 2026-02: 1. Carts so far: 2026-01: 1, 2026-02: 3, 2026-03: 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_measure_next_to_mapped_measure() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.carts_count_cumulative
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-03-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A view dimension built on a mapped one is mapped with it, alone:
// Y2025: 1 cancellation (2), Y2026: 2 (1, 3); subscription 4, never
// cancelled, has no cancel year: NULL, 0.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_dimension_built_on_mapped_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
        dimensions:
          - biz.dt_label
        order:
          - id: biz.dt_label
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The same view dimension under two roles. Y2025: 2 purchases (1, 2),
// 1 cancellation (2); Y2026: 2 purchases (3, 4), 2 cancellations (1, 3);
// no cancel year: 0 cancellations (4).
#[tokio::test(flavor = "multi_thread")]
async fn test_view_dimension_built_on_mapped_dimension_two_roles() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
        dimensions:
          - biz.dt_label
        order:
          - id: biz.dt_label
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A fact dimension next to mapped ones, two roles. Purchased in 2026:
// basic 1 (4), pro 1 (3). Cancelled in 2026: pro 2 (1, 3).
#[tokio::test(flavor = "multi_thread")]
async fn test_plain_dimension_next_to_two_roles() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
        dimensions:
          - biz.subs_plan
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
        order:
          - id: biz.subs_plan
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_view_measure_without_remap_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.carts_count_direct
        dimensions:
          - biz.dt_year
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "Measure biz.carts_count_direct has no remap of shared dimension biz.dt_year"
        ),
        "{}",
        error.message
    );
}

// Without measures, the remap of the include of the other dimension: plans by
// purchase year: basic 2025: 1, pro 2025: 1, basic 2026: 1, pro 2026: 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_shared_dimension_without_measures() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.dt_year
          - biz.subs_plan
        order:
          - id: biz.dt_year
          - id: biz.subs_plan
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains("subscriptions__purchase_cal"), "{sql}");
    assert!(!sql.contains("subscriptions__cancel_cal"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_shared_dimension_without_measures_reads_its_include_cube() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.dt_year
          - biz.dt_quarter
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains("vdo_calendar"), "{sql}");
    assert!(!sql.contains("vdo_subscriptions"), "{sql}");
}

#[test]
fn test_shared_dimension_alone_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.dt_year
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "Shared dimension biz.dt_year needs a measure or a dimension of an include of the view in the query"
        ),
        "{}",
        error.message
    );
}

#[test]
fn test_shared_dimension_of_two_includes_without_measures_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - biz.dt_year
          - biz.subs_plan
          - biz.carts_id
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "Shared dimension biz.dt_year stands for different dimensions in the includes of the query's dimensions"
        ),
        "{}",
        error.message
    );
}

// Mappings don't make another fact's dimension reachable.
#[test]
fn test_dimension_of_another_fact_has_no_join_path() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations
        dimensions:
          - biz.carts_id
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains("Can't find join path"),
        "{}",
        error.message
    );
}

#[test]
fn test_multi_stage_measure_built_on_mapped_measures_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_per_purchase
        filters:
          - member: biz.dt_year
            operator: equals
            values: ["2026"]
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error
            .message
            .starts_with("Measure biz.cancellations_per_purchase is built on biz.")
            && error.message.contains("whose remaps apply to this query"),
        "{}",
        error.message
    );
}

// A view's own measure over measures of two roles, computed over the merged
// legs: cancelled per purchased by month, 2026-01: none cancelled (NULL),
// 2026-02: 2 of 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_composite_over_two_roles() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_per_purchase_single_stage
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

// The composite next to its own leaves, by year: 2025: 1 of 2, 2026: 2 of 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_composite_next_to_its_leaves() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_per_purchase_single_stage
          - biz.purchases_count
          - biz.cancellations_cancellations
        dimensions:
          - biz.dt_year
        order:
          - id: biz.dt_year
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Without a mapped dimension in the query nothing is mapped: 3
// cancellations of 4 purchases.
#[tokio::test(flavor = "multi_thread")]
async fn test_measure_built_on_mapped_measures_without_their_dimensions() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_per_purchase_single_stage
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A cube's rolling measure under the cancel role: cancelled so far, by cancel
// date: 2026-01: 1, 2026-02: 3, 2026-03: 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_measure_on_its_own_date() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations_cumulative
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-03-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Cancelled since the start of the year: 2026-01: none, 2026-02: 2, 2026-03: 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_to_date_measure_on_its_own_date() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations_year_to_date
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-03-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Cancelled a year before, by cancel date: 2026: 1 (subscription 2, in 2025).
#[tokio::test(flavor = "multi_thread")]
async fn test_time_shift_on_its_own_date() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations_prev_year
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: year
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

// A time shift naming the role's own time dimension lines up with the
// mapped view dimension: 2026: 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_shift_by_the_role_time_dimension() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cancellations_cancellations_prev_year_by_cancel_date
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: year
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

// Purchases per purchase year next to each purchase month: 1 a month, 2 a year.
#[tokio::test(flavor = "multi_thread")]
async fn test_grain_on_its_own_date() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.purchases_count_per_year
        dimensions:
          - biz.dt_year
          - biz.dt_year_month
        order:
          - id: biz.dt_year_month
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Multi-stage measures in both legs. Purchases per purchase year: 2025: 2,
// 2026: 2. Cancelled a year before, by cancel year: 2025: none, 2026: 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_measures_in_two_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count_per_year
          - biz.cancellations_cancellations_prev_year
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: year
            dateRange:
              - "2025-01-01"
              - "2026-12-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Purchases per purchase month next to cancellations so far by cancel month:
// 2026-01: 1 / 1, 2026-02: 1 / 3, 2026-03: - / 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_measure_next_to_another_role() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations_cumulative
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-03-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Carts by created year next to cancellations a year before: 2026: 2 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_shift_next_to_another_fact() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.carts_count
          - biz.cancellations_cancellations_prev_year
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: year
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

// Under the mapping the year filter is on the cart's own column, not on the
// calendar year the cube measure excludes: 2 carts in 2026. Without the
// mapping the exclusion drops the filter: all 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_directive_on_a_dimension_the_mapping_replaced() {
    let ctx = create_context();
    for measure in ["biz.carts_count_all_years", "biz.carts_own_count_all_years"] {
        let query = format!(
            "measures:\n  - {measure}\nfilters:\n  - member: biz.dt_year\n    operator: equals\n    values: [\"2026\"]\n"
        );
        ctx.build_sql(&query).unwrap();

        if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
            insta::assert_snapshot!(measure.replace('.', "__"), result);
        }
    }
}

// A fact dimension next to a dimension one leg maps and the other keeps:
// carts 3 (2025), 1 and 2 (2026), each 1 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_fact_dimension_next_to_legs_of_the_same_fact() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.carts_count
          - biz.carts_own_count
        dimensions:
          - biz.dt_year
          - biz.carts_id
        order:
          - id: biz.carts_id
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A time dimension without a date range, two roles: purchases by purchase
// month, cancellations by cancel month; subscription 4 has no cancel month.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_roles_by_time_dimension_without_date_range() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.purchases_count
          - biz.cancellations_cancellations
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A view's own measure over multi-stage cube measures of two legs: cancelled
// so far by cancel month (1, 3, 3) per purchased by purchase month (1, 1, -):
// 2026-01: 1.0, 2026-02: 3.0, 2026-03: NULL.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_composite_over_rolling_and_plain_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.cumulative_cancellations_per_purchase
          - biz.cancellations_cancellations_cumulative
          - biz.purchases_count
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: month
            dateRange:
              - "2026-01-01"
              - "2026-03-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Two multi-stage leaves: cancelled a year before by cancel year (2025: -,
// 2026: 1) per purchased in the purchase year (2 each): 2025: NULL, 2026: 0.5.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_composite_over_two_multi_stage_legs() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - biz.prev_year_cancellations_per_yearly_purchase
        time_dimensions:
          - dimension: biz.dt_ts
            granularity: year
            dateRange:
              - "2025-01-01"
              - "2026-12-31"
        order:
          - id: biz.dt_ts
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
