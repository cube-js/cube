//! Rollups serving a view's own measures over two facts joined through a
//! common cube, with no shared dimensions: each fact's leg matches on its own.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;
use itertools::Itertools;

const SEED: &str = "integration_multi_fact_tables.sql";

fn context() -> Result<TestContext, CubeError> {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_composite_measures_pre_aggregations.yaml",
    ))
}

fn used_names(ctx: &TestContext, query: &str) -> Result<Vec<String>, CubeError> {
    let (_, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query)?;
    Ok(pre_aggrs
        .iter()
        .map(|pa| format!("{}.{}", pa.cube_name(), pa.name()))
        .sorted()
        .dedup()
        .collect())
}

// Refunded / ordered: Boston 130 / 550, New York 100 / 825, Chicago has no orders.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_view_measure_reads_a_rollup_per_fact() -> Result<(), CubeError> {
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - sales.refund_rate
        dimensions:
          - sales.city
        order:
          - id: sales.city
    "#};

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "orders.orders_by_customer_city",
            "returns.returns_by_customer_city"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}

// 330 / 1375. Legs join from customers, so the rollups by city serve them.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_view_measure_totals_read_a_rollup_per_fact() -> Result<(), CubeError> {
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - sales.refund_rate
    "#};

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "orders.orders_by_customer_city",
            "returns.returns_by_customer_city"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}

// Boston 550 - 130, Chicago 0 - 100, New York 825 - 100.
#[tokio::test(flavor = "multi_thread")]
async fn test_view_measure_reads_a_rollup_per_fact() -> Result<(), CubeError> {
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - sales.net
        dimensions:
          - sales.city
        order:
          - id: sales.city
    "#};

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "orders.orders_by_customer_city",
            "returns.returns_by_customer_city"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}

// A filter on the rollups' dimension keeps both legs on them: Boston only.
#[tokio::test(flavor = "multi_thread")]
async fn test_filtered_multi_stage_view_measure_reads_a_rollup_per_fact() -> Result<(), CubeError> {
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - sales.refund_rate
          - sales.ordered
        filters:
          - member: sales.city
            operator: equals
            values:
              - Boston
    "#};

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "orders.orders_by_customer_city",
            "returns.returns_by_customer_city"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}

// No rollup has the customer name, so neither leg reads one: no partial match.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_view_measure_without_a_rollup_reads_raw_tables() -> Result<(), CubeError>
{
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - sales.refund_rate
        dimensions:
          - sales.name
        order:
          - id: sales.name
    "#};

    assert!(used_names(&ctx, query)?.is_empty());

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}
