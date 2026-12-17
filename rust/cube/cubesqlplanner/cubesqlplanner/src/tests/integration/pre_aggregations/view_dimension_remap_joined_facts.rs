//! Rollups serving facts that each join the shared dimension's cube directly:
//! each measure reads a rollup of its own fact, never one of the other fact
//! that reaches it through a join.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;
use itertools::Itertools;

const SEED: &str = "view_dimension_remap_joined_facts_tables.sql";

fn context() -> Result<TestContext, CubeError> {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap_joined_facts_pre_aggregations.yaml",
    ))
}

fn used_names(ctx: &TestContext, query: &str) -> Result<Vec<String>, CubeError> {
    let (_, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query)?;
    Ok(pre_aggrs
        .iter()
        .map(|pa| format!("{}.{}", pa.cube_name(), pa.name()))
        .sorted()
        .collect())
}

// 3 / 3.
#[tokio::test(flavor = "multi_thread")]
async fn test_each_fact_reads_its_own_rollup() -> Result<(), CubeError> {
    let ctx = context()?;
    let query = indoc! {r#"
        measures:
          - shop.carts_count
          - shop.checkouts_count
        filters:
          - member: shop.dt_year
            operator: equals
            values: ["2026"]
    "#};

    assert_eq!(
        used_names(&ctx, query)?,
        vec!["carts.counts_by_year", "checkouts.counts_by_year"]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}
