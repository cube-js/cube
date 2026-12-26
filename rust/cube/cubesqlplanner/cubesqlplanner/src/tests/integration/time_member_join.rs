use crate::cube_bridge::member_expression::MemberExpressionExpressionDef;
use crate::cube_bridge::member_sql::MemberSql;
use crate::test_fixtures::cube_bridge::{
    members_from_strings, MockBaseQueryOptions, MockMemberExpressionDefinition, MockMemberSql,
    MockSchema, MockSubqueryJoin,
};
use crate::test_fixtures::test_utils::TestContext;
use cubenativeutils::CubeError;
use indoc::indoc;
use std::rc::Rc;

const SEED: &str = "integration_time_member_join_tables.sql";
const CONVERTED_CALENDAR_KEY: &str =
    r#"= CAST(("dates".dt_ts::timestamptz AT TIME ZONE 'America/Chicago') AS DATE)"#;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_time_member_join.yaml");
    TestContext::new(schema).unwrap()
}

// Converting the join key would match each cart to the next day's calendar row
// in a negative-offset timezone and take `dt_year` from that row.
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

// The sub-query of a `sub_query` time dimension may convert it, so a cube join
// condition reading one keeps converting its other side as well.
#[tokio::test(flavor = "multi_thread")]
async fn test_sub_query_time_dimension_over_time_dimension_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - visit_carts_via_dimension.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(CONVERTED_CALENDAR_KEY),
        "join condition must convert the calendar side, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The same, with a `sub_query` dimension of another type holding a value
// derived from a time dimension.
#[tokio::test(flavor = "multi_thread")]
async fn test_non_time_sub_query_dimension_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - visit_carts_day_key.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(CONVERTED_CALENDAR_KEY),
        "join condition must convert the calendar side, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The same, with the join condition reaching the `sub_query` dimension through
// another dimension.
#[tokio::test(flavor = "multi_thread")]
async fn test_sub_query_time_dimension_reached_through_dimension_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - visit_carts_indirect.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(CONVERTED_CALENDAR_KEY),
        "join condition must convert the calendar side, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The same, on a cube with a time primary key, which the sub-query is joined
// back on.
#[tokio::test(flavor = "multi_thread")]
async fn test_sub_query_time_dimension_with_time_primary_key_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - timed_carts.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(CONVERTED_CALENDAR_KEY),
        "join condition must convert the calendar side, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The same, with the `sub_query` dimension read at a granularity.
#[tokio::test(flavor = "multi_thread")]
async fn test_granular_sub_query_time_dimension_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - visit_carts_granular.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(CONVERTED_CALENDAR_KEY),
        "join condition must convert the calendar side, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A granular reference is always converted, so a join condition holding one
// converts its plain time members too, or the two sides would disagree.
#[tokio::test(flavor = "multi_thread")]
async fn test_granular_and_plain_time_members_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - day_carts.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(r#"DATE_TRUNC('day', ("day_carts".created_at::timestamptz AT TIME ZONE 'America/Chicago'))"#),
        "plain side must be converted like the granular one, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A granularity with its own SQL renders that SQL unconverted, so it does not
// make the join condition convert its other members.
#[tokio::test(flavor = "multi_thread")]
async fn test_calendar_granularity_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - month_carts.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(r#"DATE_TRUNC('month', "month_carts".created_at) = "dates".month_begin"#),
        "join condition must read the stored columns, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A granularity with its own SQL reads only that SQL, so a `sub_query` base it
// never renders does not make the condition convert.
#[tokio::test(flavor = "multi_thread")]
async fn test_calendar_granularity_of_sub_query_dimension_in_join_condition() {
    let ctx = create_context();
    let query = indoc! {"
        measures:
          - visit_carts_calendar.count
        dimensions:
          - dates.dt_year
        order:
          - id: dates.dt_year
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sql.contains(r#"= DATE_TRUNC('month', "dates".dt_ts)"#),
        "join condition must read the stored columns, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Outside cube join conditions a dimension sub-query still yields its time
// value in the query timezone.
#[tokio::test(flavor = "multi_thread")]
async fn test_sub_query_time_dimension_projected_in_query_timezone() {
    let ctx = create_context();
    let query = indoc! {"
        dimensions:
          - visit_carts_via_dimension.id
          - visit_carts_via_dimension.first_visit_at
        order:
          - id: visit_carts_via_dimension.id
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "};

    let sql = ctx.build_sql(query).unwrap();
    assert_eq!(
        sql.matches("AT TIME ZONE").count(),
        1,
        "the sub-query converts its time value, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

// A SQL API sub-query is a Cube query in the same timezone, so it projects a
// raw time dimension converted. The outer side of its join condition has to be
// converted too, or no row matches.
#[tokio::test(flavor = "multi_thread")]
async fn test_sql_api_subquery_join_on_time_member() -> Result<(), CubeError> {
    let ctx = create_context();
    let inner_sql = ctx.build_sql(indoc! {"
        dimensions:
          - carts.id
          - carts.created_at
        timezone: \"America/Chicago\"
        convert_tz_for_raw_time_dimension: true
    "})?;
    let on_sql: Rc<dyn MemberSql> = Rc::new(MockMemberSql::new(
        "{carts.created_at} = \"carts_local\".\"carts__created_at\"",
    )?);
    let subquery_join = Rc::new(
        MockSubqueryJoin::builder()
            .sql(inner_sql)
            .join_type(Some("INNER".to_string()))
            .alias("\"carts_local\"".to_string())
            .on(Rc::new(
                MockMemberExpressionDefinition::builder()
                    .cube_name(Some("carts".to_string()))
                    .expression(MemberExpressionExpressionDef::Sql(on_sql))
                    .build(),
            ))
            .build(),
    );
    let options = Rc::new(
        MockBaseQueryOptions::builder()
            .cube_evaluator(ctx.query_tools().cube_evaluator().clone())
            .base_tools(ctx.query_tools().base_tools().clone())
            .join_graph(ctx.query_tools().join_graph().clone())
            .security_context(ctx.security_context().clone())
            .measures(Some(members_from_strings(vec!["carts.count"])))
            .timezone(Some("America/Chicago".to_string()))
            .convert_tz_for_raw_time_dimension(Some(true))
            .subquery_joins(Some(vec![subquery_join]))
            .build(),
    );

    let sql = ctx.build_sql_from_options(options.clone())?;
    assert!(
        sql.contains(
            r#"ON ("carts".created_at::timestamptz AT TIME ZONE 'America/Chicago') = "carts_local"."carts__created_at""#
        ),
        "outer side must be converted like the sub-query's column, got: {sql}"
    );

    if let Some(result) = ctx.try_execute_pg_from_options(options, SEED).await {
        insta::assert_snapshot!(result);
    }
    Ok(())
}
