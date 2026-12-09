//! Calculated measures of a cube reached through a many-to-many association,
//! next to a measure that reaches another cube and so forces a per-key measure
//! subquery, which computes their components in their place.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_calculated_many_to_many.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_calculated_many_to_many_tables.sql";

/// The components alone, to pin down the counts the rates are built from:
/// team A has calls c1-c4, team B has c1, c2 and c5.
#[tokio::test(flavor = "multi_thread")]
async fn test_components_by_many_to_many_dimension() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.total_count
          - phone_calls.connected_count
          - phone_calls.interested_count
        dimensions:
          - teams.name
        order:
          - id: teams.name
    "};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

/// Both rates by team: `connected_rate` stays on its own cube, but shares the
/// measure subquery `interested_rate` needs to reach `dispositions`.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measures_by_many_to_many_dimension() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.total_count
          - phone_calls.connected_rate
          - phone_calls.interested_rate
        dimensions:
          - teams.name
        order:
          - id: teams.name
    "};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

/// A calculated measure over calculated measures decomposes down to the
/// components that carry an aggregate.
#[tokio::test(flavor = "multi_thread")]
async fn test_nested_calculated_measure_by_many_to_many_dimension() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.interested_per_connected
        dimensions:
          - teams.name
        order:
          - id: teams.name
    "};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
