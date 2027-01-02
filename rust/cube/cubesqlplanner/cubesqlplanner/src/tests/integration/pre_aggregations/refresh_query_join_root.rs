//! The refresh worker asks for a rollup by id, listing its members sorted by
//! name. Where cubes join each other both ways the order picks the join root,
//! and a rollup has to match its own refresh query whichever root that gives.
//! The SQL that builds it lists the members by name too, and has to join cubes
//! the way the rollup is matched: by its members in the order of declaration.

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

fn build_sql(schema: &str, query: &str) -> Result<String, CubeError> {
    TestContext::new(MockSchema::from_yaml_file(schema))?.build_sql(query)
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

#[test]
fn test_dimensions_only_rollup_matches_its_own_refresh_query() -> Result<(), CubeError> {
    let query = indoc! {"
        dimensions:
          - accounts.name
          - payments.service
        pre_aggregation_id: payments.names_by_service
    "};

    assert_eq!(used_names(query)?, vec!["payments.names_by_service"]);

    Ok(())
}

#[test]
fn test_rollup_with_explicit_path_matches_its_own_refresh_query() -> Result<(), CubeError> {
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

#[test]
fn test_rollup_over_two_paths_matches_its_own_refresh_query() -> Result<(), CubeError> {
    let query = indoc! {"
        measures:
          - sales.amount
        dimensions:
          - sales.buyers.regions.code
          - sales.stores.regions.name
        pre_aggregation_id: sales.by_region
    "};

    assert_eq!(
        used_names_in("common/diamond_join_rollup.yaml", query)?,
        vec!["sales.by_region"]
    );

    Ok(())
}

// Rooted at `accounts`, the rollup would lose payments without an account.
#[test]
fn test_rollup_is_built_from_the_cube_it_is_declared_from() -> Result<(), CubeError> {
    let sql = build_sql(
        "common/bidirectional_join_rollup.yaml",
        indoc! {"
            dimensions:
              - accounts.name
              - accounts.payments.service
            pre_aggregation_query: true
            declared_rollup:
              dimensions:
                - accounts.name
                - payments.service
              pre_aggregation_query: true
              rollup_join_members:
                - payments.service
                - accounts.name
        "},
    )?;

    assert!(
        sql.contains(r#""payments".account_id = "accounts".id"#),
        "{sql}"
    );
    assert!(
        !sql.contains(r#""accounts".id = "payments".account_id"#),
        "{sql}"
    );

    Ok(())
}

#[test]
fn test_rollup_is_built_over_the_path_it_declares_first() -> Result<(), CubeError> {
    let sql = build_sql(
        "common/diamond_join_rollup.yaml",
        indoc! {"
            measures:
              - sales.amount
            dimensions:
              - sales.buyers.regions.code
              - sales.stores.regions.name
            pre_aggregation_query: true
            declared_rollup:
              measures:
                - sales.amount
              dimensions:
                - sales.buyers.regions.code
                - sales.stores.regions.name
              pre_aggregation_query: true
              rollup_join_members:
                - sales.stores.regions.name
                - sales.buyers.regions.code
        "},
    )?;

    assert!(
        sql.contains(r#""stores".regions_id = "regions".id"#),
        "{sql}"
    );
    assert!(
        !sql.contains(r#""buyers".regions_id = "regions".id"#),
        "{sql}"
    );

    Ok(())
}

// New SQL would rebuild the rollup's tables, so the declared order must not
// reorder joins that are the same either way.
#[test]
fn test_declared_order_does_not_reorder_the_same_joins() -> Result<(), CubeError> {
    let listed = indoc! {"
        measures:
          - sales.amount
        dimensions:
          - sales.buyers.id
          - sales.stores.id
        pre_aggregation_query: true
    "};
    let declared = indoc! {"
        declared_rollup:
          measures:
            - sales.amount
          dimensions:
            - buyers.id
            - stores.id
          pre_aggregation_query: true
          rollup_join_members:
            - stores.id
            - buyers.id
    "};
    let schema = "common/diamond_join_rollup.yaml";

    assert_eq!(
        build_sql(schema, &format!("{listed}{declared}"))?,
        build_sql(schema, listed)?
    );

    Ok(())
}
