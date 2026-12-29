//! Facts that each join the shared dimension's cube directly, without a join
//! alias: each measure reads the year along its own fact's join, whether or
//! not the facts join each other.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap_joined_facts.yaml",
    ))
    .unwrap()
}

const SEED: &str = "view_dimension_remap_joined_facts_tables.sql";

// 3 / 3. Counted through carts, by the carts' year, checkouts would be 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_joined_facts_by_one_year() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - shop.carts_count
          - shop.checkouts_count
        filters:
          - member: shop.dt_year
            operator: equals
            values: ["2026"]
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("COUNT(DISTINCT"), "{sql}");

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 2025: - / 1, 2026: 3 / 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_joined_facts_by_year() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - shop.carts_count
          - shop.checkouts_count
        dimensions:
          - shop.dt_year
        order:
          - id: shop.dt_year
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// 3 / 2.
#[tokio::test(flavor = "multi_thread")]
async fn test_facts_without_a_join_by_one_year() {
    let ctx = create_context();
    let query = indoc! {r#"
        measures:
          - carts_and_returns.carts_count
          - carts_and_returns.returns_count
        filters:
          - member: carts_and_returns.dt_year
            operator: equals
            values: ["2026"]
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_shared_dimension_of_two_joins_without_measures_is_rejected() {
    let ctx = create_context();
    let query = indoc! {r#"
        dimensions:
          - shop.dt_year
          - shop.carts_id
          - shop.checkouts_id
    "#};

    let error = ctx.build_sql(query).unwrap_err();
    assert!(
        error.message.contains(
            "Shared dimension shop.dt_year stands for different dimensions in the includes of the query's dimensions: "
        ) && error.message.contains("carts.calendar.dt_year")
            && error.message.contains("checkouts.calendar.dt_year"),
        "{}",
        error.message
    );
}
