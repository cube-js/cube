//! Rollups serving a leg whose include excludes the view's shared dimensions:
//! it isn't grouped or filtered by them, so a rollup without them serves it.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;
use itertools::Itertools;

const SEED: &str = "view_dimension_remap_excluded_tables.sql";

fn context() -> Result<TestContext, CubeError> {
    TestContext::new(MockSchema::from_yaml_file(
        "common/view_dimension_remap_excluded_pre_aggregations.yaml",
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

// 2026-01: 3 / 2, 2026-03: 3 / 1, 2026-04: 3 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_leg_reads_rollup_without_shared_dimensions() -> Result<(), CubeError> {
    let ctx = context()?;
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

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "carts.counts_by_created_month",
            "site_status.lead_nurturing_by_site"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}

// s1 1 / 2, s2 1 / 1, s3 0 / -, s4 1 / 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_excluded_leg_by_site_reads_its_rollup() -> Result<(), CubeError> {
    let ctx = context()?;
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

    assert_eq!(
        used_names(&ctx, query)?,
        vec![
            "carts.counts_by_created_month",
            "site_status.lead_nurturing_by_site"
        ]
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}
