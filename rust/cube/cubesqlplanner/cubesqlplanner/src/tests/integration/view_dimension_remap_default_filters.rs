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
