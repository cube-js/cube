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

/// The same query through a view, whose members reference the cube's measures.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measures_through_view() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - team_phone_calls.total_count
          - team_phone_calls.connected_rate
          - team_phone_calls.interested_rate
        dimensions:
          - team_phone_calls.name
        order:
          - id: team_phone_calls.name
    "};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

/// The issue's own model, with the aggregates written into `number` measures. A
/// rate that stays on its cube is answered over the keys; one whose inline
/// aggregate reads another cube has nothing to compute per call and is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_inline_aggregate_components() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.total_count
          - phone_calls.connected_rate_inline
        dimensions:
          - teams.name
        order:
          - id: teams.name
    "};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }

    let query = indoc! {"
        measures:
          - phone_calls.connected_rate_inline
          - phone_calls.interested_rate_inline
        dimensions:
          - teams.name
    "};

    let err = ctx.build_sql(query).unwrap_err().to_string();
    assert!(err.contains("has no aggregate of its own"), "got: {err}");
}

/// A `FILTER_PARAMS` binding in a calculated measure reads its cube's columns, so
/// the measure cannot be evaluated over the measure subquery and is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measure_with_filter_params_is_refused() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.interested_rate_bound
        dimensions:
          - teams.name
        filters:
          - member: phone_calls.user_id
            operator: equals
            values:
              - \"1\"
    "};

    let err = ctx.build_sql(query).unwrap_err().to_string();
    assert!(
        err.contains("phone_calls.interested_rate_bound has no aggregate of its own"),
        "got: {err}"
    );
}

/// A bare column next to the components has nowhere to be read from over the
/// measure subquery, so the measure is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measure_reading_a_bare_column_is_refused() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.interested_per_answered
        dimensions:
          - teams.name
    "};

    let err = ctx.build_sql(query).unwrap_err().to_string();
    assert!(
        err.contains("phone_calls.interested_per_answered has no aggregate of its own"),
        "got: {err}"
    );
}

/// An aggregate over no dependency would count the keys of the measure subquery
/// instead of the cube's rows, so the measure is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measure_with_its_own_aggregate_is_refused() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.interested_per_row
        dimensions:
          - teams.name
    "};

    let err = ctx.build_sql(query).unwrap_err().to_string();
    assert!(
        err.contains("phone_calls.interested_per_row has no aggregate of its own"),
        "got: {err}"
    );
}

/// A mask that reads a column of the cube cannot be rendered over the measure
/// subquery, so the masked measure is refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_measure_with_a_column_mask_is_refused() {
    let ctx = create_context();

    let query = indoc! {"
        measures:
          - phone_calls.interested_rate_masked
        dimensions:
          - teams.name
        maskedMembers:
          - member: phone_calls.interested_rate_masked
    "};

    let err = ctx.build_sql(query).unwrap_err().to_string();
    assert!(
        err.contains("phone_calls.interested_rate_masked has no aggregate of its own"),
        "got: {err}"
    );
}
