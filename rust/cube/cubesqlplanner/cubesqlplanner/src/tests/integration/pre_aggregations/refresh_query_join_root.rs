//! The refresh worker asks for a rollup by id, listing its members sorted by
//! name. Where cubes join each other both ways the order picks the join root,
//! and a rollup has to match its own refresh query whichever root that gives,
//! as long as the SQL that builds it joins cubes the way its queries expect.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;

// `accounts` goes first, so on its own the query is rooted there.
const SORTED_MEMBERS: &str = indoc! {"
    measures:
      - payments.amount
    dimensions:
      - accounts.name
      - payments.created_at
      - payments.service
    time_dimensions:
      - dimension: payments.created_at
        granularity: day
"};

fn used_names(query: &str) -> Result<Vec<String>, CubeError> {
    used_names_in("common/bidirectional_join_rollup.yaml", query)
}

fn used_names_in(schema: &str, query: &str) -> Result<Vec<String>, CubeError> {
    let ctx = TestContext::new(MockSchema::from_yaml_file(schema))?;
    let (_, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query)?;
    Ok(pre_aggrs
        .iter()
        .map(|pa| format!("{}.{}", pa.cube_name(), pa.name()))
        .collect())
}

#[test]
fn test_rollup_matches_its_own_refresh_query() -> Result<(), CubeError> {
    let query = format!("{SORTED_MEMBERS}pre_aggregation_id: payments.by_day\n");

    assert_eq!(used_names(&query)?, vec!["payments.by_day"]);

    Ok(())
}

// Not asked for by id, the same members are a query of their own: it keeps the
// accounts without payments, which the rollup doesn't store.
#[test]
fn test_query_over_other_join_root_does_not_match() -> Result<(), CubeError> {
    assert!(used_names(SORTED_MEMBERS)?.is_empty());

    Ok(())
}

// Built from `accounts`, it would hold a row for an account without payments,
// while queries match it as if it was built from `payments`.
#[test]
fn test_rollup_built_from_another_root_is_not_refreshed() -> Result<(), CubeError> {
    let query = indoc! {"
        dimensions:
          - accounts.name
          - payments.service
        pre_aggregation_id: payments.names_by_service
    "};

    assert!(used_names(query)?.is_empty());

    Ok(())
}

// The build SQL joins members with an explicit path first, whatever their names.
#[test]
fn test_explicit_path_decides_the_build_root() -> Result<(), CubeError> {
    let query = indoc! {"
        dimensions:
          - accounts.id
          - payments.service
          - payments.stores.city
        pre_aggregation_id: payments.names_by_explicit_path
    "};

    assert_eq!(used_names(query)?, vec!["payments.names_by_explicit_path"]);

    Ok(())
}

// Same root, but built with `regions` joined through `buyers`, while queries
// match it as if it was joined through `stores`.
#[test]
fn test_rollup_built_over_another_path_is_not_refreshed() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - sales.amount
        dimensions:
          - sales.buyers.regions.code
          - sales.stores.regions.name
        pre_aggregation_id: sales.by_region
    "};

    assert!(used_names_in("common/diamond_join_rollup.yaml", query)?.is_empty());

    Ok(())
}
