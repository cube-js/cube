use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::{table_rows, TestContext};
use indoc::indoc;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_multi_stage.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_multi_stage_tables.sql";

// The values of two columns of a rendered result, which must match row for row.
fn assert_same_column(result: &str, left: &str, right: &str) {
    let header: Vec<&str> = result
        .lines()
        .next()
        .unwrap()
        .split('|')
        .map(str::trim)
        .collect();
    let column = |name: &str| {
        header
            .iter()
            .position(|h| *h == name)
            .unwrap_or_else(|| panic!("no column {name} in:\n{result}"))
    };
    let (l, r) = (column(left), column(right));
    let rows = table_rows(result);
    assert!(!rows.is_empty());
    for row in rows {
        assert_eq!(row[l], row[r], "{left} and {right} differ in:\n{result}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mom_growth() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.mom_growth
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
async fn test_category_share() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.category_share
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_with_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.mom_growth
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
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_null_handling() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.mom_growth
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-01-31"
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_calculated_with_filter() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.mom_growth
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
async fn test_calculated_chain() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_mom_diff
          - orders.mom_growth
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

// `grain` narrows the inner stage of a `number` measure as it does for a
// `sum`: each pair of columns below must match row for row.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_keep_only() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_grain_keep_only_status
          - orders.amount_grain_keep_only_status_number
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        assert_same_column(
            &result,
            "orders__amount_grain_keep_only_status",
            "orders__amount_grain_keep_only_status_number",
        );
        insta::assert_snapshot!(result);
    }
}

// The kept dimension isn't in the query, so the value is the grand total.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_keep_only_absent_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_grain_keep_only_status
          - orders.amount_grain_keep_only_status_number
        dimensions:
          - orders.category
        order:
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        assert_same_column(
            &result,
            "orders__amount_grain_keep_only_status",
            "orders__amount_grain_keep_only_status_number",
        );
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_exclude() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_reduce_status
          - orders.amount_grain_exclude_status_number
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        assert_same_column(
            &result,
            "orders__amount_reduce_status",
            "orders__amount_grain_exclude_status_number",
        );
        insta::assert_snapshot!(result);
    }
}

// `group_by` and `reduce_by` compile to `keep_only` and `exclude`.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_group_by_and_reduce_by() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.amount_group_by_status
          - orders.amount_group_by_status_number
          - orders.amount_reduce_status
          - orders.amount_reduce_status_number
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        assert_same_column(
            &result,
            "orders__amount_group_by_status",
            "orders__amount_group_by_status_number",
        );
        assert_same_column(
            &result,
            "orders__amount_reduce_status",
            "orders__amount_reduce_status_number",
        );
        insta::assert_snapshot!(result);
    }
}

// A share of a coarser total whose total is a `number` measure.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_keep_only_share() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_grain_keep_only_status_number
          - orders.status_share_of_keep_only_number
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_keep_only_ungrouped() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.amount_grain_keep_only_status_number
        dimensions:
          - orders.status
          - orders.category
        ungrouped: true
        order:
          - id: orders.status
          - id: orders.category
    "#};
    let grouped_query = query.replace("ungrouped: true\n", "");

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        let grouped = ctx.try_execute_pg(&grouped_query, SEED).await.unwrap();
        assert_eq!(result, grouped);
        insta::assert_snapshot!(result);
    }
}

// Both inputs are computed per status: the value is the status's average
// order amount on every category row.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_keep_only_two_inputs() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.amount_grain_keep_only_status
          - orders.avg_order_amount_keep_only_status_number
        dimensions:
          - orders.status
          - orders.category
        order:
          - id: orders.status
          - id: orders.category
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_number_reduce_by_time_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_reduce_time
          - orders.amount_reduce_time_number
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
        assert_same_column(
            &result,
            "orders__amount_reduce_time",
            "orders__amount_reduce_time_number",
        );
        insta::assert_snapshot!(result);
    }
}

// The grain drops no query dimension, so the stage has no keys side.
#[tokio::test(flavor = "multi_thread")]
async fn test_number_grain_exclude_ungrouped_without_dropped_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - orders.amount_grain_exclude_status_number
        dimensions:
          - orders.category
        ungrouped: true
        order:
          - id: orders.category
    "#};
    let grouped_query = query.replace("ungrouped: true\n", "");

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        let grouped = ctx.try_execute_pg(&grouped_query, SEED).await.unwrap();
        assert_eq!(result, grouped);
        insta::assert_snapshot!(result);
    }
}
