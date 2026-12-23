use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::{formatdoc, indoc};

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_multi_stage.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_multi_stage_tables.sql";

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_measure() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.status_weighted_amount
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_with_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.status_weighted_amount
        dimensions:
          - orders.status
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: orders.status
          - id: orders.created_at
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_dimension_only() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.status_weighted_amount
        dimensions:
          - orders.status
        order:
          - id: orders.status
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_with_filter() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.status_weighted_amount
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        filters:
          - dimension: orders.status
            operator: equals
            values:
              - completed
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_on_calc_group_proxy_with_filter() {
    let ctx = create_context();

    for filtered in ["orders.group_mode", "orders.group_mode_ref"] {
        for (value, expected) in [("by_status", "2250.00"), ("by_category", "15")] {
            let query = formatdoc! {r#"
                measures:
                  - orders.amount_or_count_by_group_mode
                filters:
                  - dimension: {filtered}
                    operator: equals
                    values:
                      - {value}
            "#};

            ctx.build_sql(&query).unwrap();

            if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
                assert_eq!(
                    result.lines().last().map(str::trim),
                    Some(expected),
                    "{filtered} = {value}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_case_switch_on_calc_group_proxy_with_unreachable_constant_else() {
    let ctx = create_context();

    for dimension in ["orders.group_mode", "orders.group_mode_ref"] {
        let query = formatdoc! {r#"
            measures:
              - orders.amount_or_count_constant_else
            dimensions:
              - {dimension}
            order:
              - id: {dimension}
        "#};

        ctx.build_sql(&query).unwrap();

        if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
            let rows = result
                .lines()
                .skip(2)
                .map(|row| row.split('|').map(str::trim).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            assert_eq!(
                rows,
                [["by_category", "15"], ["by_status", "2250.00"]],
                "{dimension}"
            );
        }
    }
}
