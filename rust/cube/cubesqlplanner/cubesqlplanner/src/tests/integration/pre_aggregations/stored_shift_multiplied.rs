//! A rollup storing a time-shift measure by a dimension on the many side of a
//! one_to_many join counts a sale once per line item, so it serves only a
//! query that keeps that dimension.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const SEED: &str = "integration_stored_shift_multiplied_tables.sql";
const YAML: &str = "common/integration_stored_shift_multiplied.yaml";
const SOURCE_TABLES: [&str; 3] = ["ssm_sales", "ssm_dates", "ssm_line_items"];

fn ctx_with(pre_aggs: &[&str]) -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(YAML).only_pre_aggregations(pre_aggs)).unwrap()
}

/// The query must be answered by `pre_agg` alone and agree with the source.
async fn assert_served(query: &str, pre_agg: &str) {
    let with_rollup = ctx_with(&[pre_agg]);
    let (sql, usages) = with_rollup
        .build_sql_with_used_pre_aggregations(query)
        .unwrap();
    assert!(
        !usages.is_empty() && usages.iter().all(|usage| usage.name() == pre_agg),
        "expected the query to be served by {}; SQL:\n{}",
        pre_agg,
        sql
    );
    for table in SOURCE_TABLES {
        assert!(
            !sql.contains(table),
            "expected no source table in the SQL, found {}:\n{}",
            table,
            sql
        );
    }
    assert_matches_source(&with_rollup, query).await;
}

/// The query must go to the source as a whole and agree with it.
async fn assert_falls_back(query: &str, pre_agg: &str) {
    let with_rollup = ctx_with(&[pre_agg]);
    let (sql, usages) = with_rollup
        .build_sql_with_used_pre_aggregations(query)
        .unwrap();
    assert!(
        usages.is_empty(),
        "expected the query to fall back to the source; SQL:\n{}",
        sql
    );
    assert_matches_source(&with_rollup, query).await;
}

async fn assert_matches_source(with_rollup: &TestContext, query: &str) {
    let Some(result) = with_rollup.try_execute_pg(query, SEED).await else {
        return;
    };
    let source = ctx_with(&[]).try_execute_pg(query, SEED).await.unwrap();
    assert!(result.lines().count() > 2, "expected rows:\n{}", result);
    assert_eq!(result, source);
}

#[tokio::test(flavor = "multi_thread")]
async fn fact_shift_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_prev_year
        time_dimensions:
          - dimension: sales.sale_date
            granularity: month
        order:
          - id: sales.sale_date
    "#};
    assert_falls_back(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn base_measure_stored_with_a_fact_shift_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount
          - sales.amount_prev_year
        time_dimensions:
          - dimension: sales.sale_date
            granularity: month
        order:
          - id: sales.sale_date
    "#};
    assert_falls_back(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn calendar_shift_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount
          - sales.amount_ly
        dimensions:
          - sales.store
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
          - id: sales.store
    "#};
    assert_falls_back(query, "calendar_shift_by_store_and_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn calendar_shift_alone_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_ly
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
    "#};
    assert_falls_back(query, "calendar_shift_only_by_store_and_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fact_shift_is_served_by_its_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_prev_year
        dimensions:
          - line_items.sku
        time_dimensions:
          - dimension: sales.sale_date
            granularity: month
        order:
          - id: sales.sale_date
          - id: line_items.sku
    "#};
    assert_served(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn calendar_shift_is_served_by_its_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_ly
        dimensions:
          - sales.store
          - line_items.sku
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
          - id: sales.store
          - id: line_items.sku
    "#};
    assert_served(query, "calendar_shift_only_by_store_and_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fact_shift_through_a_view_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales_view.amount
          - sales_view.amount_prev_year
        time_dimensions:
          - dimension: sales_view.sale_date
            granularity: month
        order:
          - id: sales_view.sale_date
    "#};
    assert_falls_back(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fact_shift_through_a_view_is_served_by_its_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales_view.amount
          - sales_view.amount_prev_year
        dimensions:
          - sales_view.sku
        time_dimensions:
          - dimension: sales_view.sale_date
            granularity: month
        order:
          - id: sales_view.sale_date
          - id: sales_view.sku
    "#};
    assert_served(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_measure_is_still_served_beside_a_stored_shift() {
    // The rollup multiplies `amount` too, so only an exact match is served.
    let query = indoc! {r#"
        measures:
          - sales.amount
        dimensions:
          - line_items.sku
        time_dimensions:
          - dimension: sales.sale_date
            granularity: month
        order:
          - id: sales.sale_date
          - id: line_items.sku
    "#};
    assert_served(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fact_shift_is_served_with_its_one_to_many_dimension_filtered_to_one_value() {
    let query = indoc! {r#"
        measures:
          - sales.amount_prev_year
        time_dimensions:
          - dimension: sales.sale_date
            granularity: month
        filters:
          - member: line_items.sku
            operator: equals
            values:
              - sku_1
        order:
          - id: sales.sale_date
    "#};
    assert_served(query, "fact_shift_by_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn calculation_over_a_calendar_shift_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_ly_doubled
        dimensions:
          - sales.store
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
          - id: sales.store
    "#};
    assert_falls_back(query, "calendar_shift_only_by_store_and_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn calculation_over_a_calendar_shift_is_served_by_its_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_ly_doubled
        dimensions:
          - sales.store
          - line_items.sku
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
          - id: sales.store
          - id: line_items.sku
    "#};
    assert_served(query, "calendar_shift_only_by_store_and_sku").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shift_of_a_shift_is_not_rolled_up_over_a_one_to_many_dimension() {
    let query = indoc! {r#"
        measures:
          - sales.amount_2ly
        dimensions:
          - sales.store
        time_dimensions:
          - dimension: retail_calendar.retail_date
            granularity: week
        order:
          - id: retail_calendar.retail_date
          - id: sales.store
    "#};
    assert_falls_back(query, "shift_of_a_shift_by_store_and_sku").await;
}
