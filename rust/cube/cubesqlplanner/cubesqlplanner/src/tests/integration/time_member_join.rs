use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const SEED: &str = "integration_time_member_join_tables.sql";

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_time_member_join.yaml");
    TestContext::new(schema).unwrap()
}

// A join condition relates stored rows, so a time member in it is read as
// stored even when raw time dimensions are converted to the query timezone.
// Converting it would match each cart to the next day's calendar row in a
// negative-offset timezone and take `dt_year` from that row.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_member_in_join_condition_not_tz_converted() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - carts.count
        dimensions:
          - dates.dt_year
          - dates.dt_ts
        order:
          - id: dates.dt_ts
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(r#"ON "carts".created_date = CAST("dates".dt_ts AS DATE)"#),
        "join condition must read the stored column, got: {sql}"
    );
    assert_eq!(
        sql.matches("AT TIME ZONE").count(),
        1,
        "only the projected raw time dimension is converted, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
