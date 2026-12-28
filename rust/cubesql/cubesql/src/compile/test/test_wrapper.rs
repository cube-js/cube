use cubeclient::models::{
    V1CubeMetaType, V1LoadRequestQuery, V1LoadRequestQueryFilterItem,
    V1LoadRequestQueryTimeDimension,
};
use datafusion::{
    logical_plan::{plan::Extension, JoinType, LogicalPlan, PlanVisitor},
    physical_plan::displayable,
    scalar::ScalarValue,
};
use pretty_assertions::assert_eq;
use regex::Regex;
use serde_json::json;
use std::sync::Arc;

use crate::{
    compile::{
        engine::df::{
            scan::{CubeScanNode, MemberField},
            wrapper::SqlQuery,
        },
        parser::parse_sql_to_statement,
        rewrite::rewriter::Rewriter,
        router::{convert_statement_to_cube_query, describe_statement_to_cube_query},
        test::{
            convert_select_to_query_plan, convert_select_to_query_plan_customized,
            convert_select_to_query_plan_with_config, convert_select_to_query_plan_with_meta,
            convert_sql_to_cube_query, get_test_meta, get_test_session,
            get_test_session_with_config, get_test_tenant_ctx,
            get_test_tenant_ctx_with_cube_data_sources,
            get_test_tenant_ctx_with_cube_store_rollups,
            get_test_tenant_ctx_with_cube_store_templates, get_test_tenant_ctx_with_meta,
            get_test_tenant_ctx_with_multi_data_source_view,
            get_test_tenant_ctx_with_multi_data_source_view_and_templates, init_testing_logger,
            member_expression_sql, LogicalPlanTestUtils, TestContext,
        },
        DatabaseProtocol,
    },
    config::ConfigObjImpl,
    sql::statement::StatementPlaceholderReplacer,
    transport::{CubeMeta, CubeMetaDimension, CubeMetaMeasure, TransportLoadRequestQuery},
    CubeError,
};

const MSSQL_FLOAT_LITERAL_TEMPLATE: &str =
    "{% if is_int32 %}CAST({{ value }} AS DECIMAL(10, 0)){% else %}{{ value }}{% endif %}";

#[test]
fn test_mssql_integral_float_literal_rendering() {
    use crate::compile::{
        engine::df::wrapper::{SqlQuery, WrappedSelectNode},
        test::sql_generator,
    };
    use datafusion::logical_plan::Expr;
    use std::collections::HashMap;

    for (literal, original, mssql) in [
        (
            ScalarValue::Float32(Some(100.0)),
            "100",
            "CAST(100 AS DECIMAL(10, 0))",
        ),
        (ScalarValue::Float32(Some(0.1)), "0.1", "0.1"),
        (
            ScalarValue::Float64(Some(100.0)),
            "100",
            "CAST(100 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(-100.0)),
            "-100",
            "CAST(-100 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(0.0)),
            "0",
            "CAST(0 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(-0.0)),
            "-0",
            "CAST(-0 AS DECIMAL(10, 0))",
        ),
        (ScalarValue::Float64(Some(100.1)), "100.1", "100.1"),
        (
            ScalarValue::Float64(Some(2_147_483_647.0)),
            "2147483647",
            "CAST(2147483647 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(-2_147_483_648.0)),
            "-2147483648",
            "CAST(-2147483648 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(2_147_483_648.0)),
            "2147483648",
            "2147483648",
        ),
        (
            ScalarValue::Float32(Some(2_147_483_648.0)),
            "2147483600",
            "CAST(2147483600 AS DECIMAL(10, 0))",
        ),
        (
            ScalarValue::Float64(Some(1e37)),
            "10000000000000000000000000000000000000",
            "10000000000000000000000000000000000000",
        ),
        (
            ScalarValue::Float32(None),
            "CAST(NULL AS FLOAT)",
            "CAST(NULL AS FLOAT)",
        ),
        (
            ScalarValue::Float64(None),
            "CAST(NULL AS DOUBLE)",
            "CAST(NULL AS DOUBLE)",
        ),
        (ScalarValue::Int64(Some(100)), "100", "100"),
    ] {
        for (templates, expected) in [
            (vec![], original),
            (
                vec![(
                    "expressions/float_literal".into(),
                    MSSQL_FLOAT_LITERAL_TEMPLATE.into(),
                )],
                mssql,
            ),
        ] {
            let (sql, _) = WrappedSelectNode::generate_sql_for_expr(
                SqlQuery::new(String::new(), vec![]),
                sql_generator(templates),
                Expr::Literal(literal.clone()),
                None,
                &HashMap::new(),
            )
            .unwrap();
            assert_eq!(sql, expected, "{literal:?}");
        }
    }
}

#[tokio::test]
async fn test_mssql_integral_float_literal_pushdown() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    let context = TestContext::with_custom_templates(
        DatabaseProtocol::PostgreSQL,
        vec![(
            "expressions/float_literal".into(),
            MSSQL_FLOAT_LITERAL_TEMPLATE.into(),
        )],
    )
    .await;
    for literal in [
        "100.0",
        "CAST(100 AS DOUBLE)",
        "CAST(100 AS REAL)",
        "CAST(50 + 50 AS DOUBLE)",
    ] {
        let query = format!(
            "SELECT {literal} * COUNT(*) / NULLIF(3 * COUNT(*), 0) AS percentage \
             FROM KibanaSampleDataEcommerce WHERE LOWER(customer_gender) <> 'invalid'"
        );
        let plan = context.convert_sql_to_cube_query(&query).await.unwrap();
        let sql = plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql;
        assert!(
            sql.contains("CAST(100 AS DECIMAL(10, 0))"),
            "{}: {}",
            literal,
            sql
        );
        plan.as_physical_plan().await.unwrap();
    }
}

#[tokio::test]
async fn test_simple_wrapper() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT COALESCE(customer_gender, 'N/A', 'NN'), AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("COALESCE"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, ROLLUP(2)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Rollup"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_with_aliases() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender as \"customer_gender1\", notes as \"notes\", AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY ROLLUP(1, 2)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Rollup"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_nested() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, avg(mp) from (SELECT customer_gender, notes, avg(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, 2) b GROUP BY ROLLUP(1, 2)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("ROLLUP(1, 2)"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_nested_from_asterisk() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, avg(avgPrice) from (SELECT * FROM KibanaSampleDataEcommerce) b GROUP BY ROLLUP(1, 2) ORDER BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Rollup"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_nested_with_aliases() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender as \"gender\", notes as \"notes\", avg(mp) from (SELECT customer_gender, notes, avg(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, 2) b GROUP BY ROLLUP(1, 2)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("ROLLUP(1, 2)"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_nested_complex() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, order_date, last_mod, avg(mp) from \
            (SELECT customer_gender, notes, order_date, last_mod, avg(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, 2, 3, 4) b \
            GROUP BY ROLLUP(1), ROLLUP(2), 3, CUBE(4)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("ROLLUP(1), ROLLUP(2), 3, CUBE(4)"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_placeholders() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY ROLLUP(1, 2)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Rollup"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_cube() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY CUBE(customer_gender, notes)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Cube"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_wrapper_group_by_rollup_complex() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, notes, has_subscription, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY ROLLUP(customer_gender, notes), has_subscription"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("Rollup"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_projection_empty_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (SELECT 'male' where 1  group by 'male' having 1 order by 'male' limit 1) as gender, avgPrice FROM KibanaSampleDataEcommerce a"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("(SELECT"));
    assert!(sql.contains("utf8__male__"));
    // The subquery SQL is embedded in member expression JSON, so its quotes are escaped
    assert!(
        sql.contains(r#"AS \\\"subquery\\\""#),
        "fallback subquery alias: {}",
        sql
    );
    assert!(
        !sql.contains(r#"AS \\\"\\\""#),
        "empty subquery alias: {}",
        sql
    );

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
    //println!("phys plan {:?}", physical_plan);
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_empty_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT avgPrice FROM KibanaSampleDataEcommerce a where customer_gender = (SELECT 'male' )"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("(SELECT"));
    assert!(sql.contains("utf8__male__"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
    //println!("phys plan {:?}", physical_plan);
}

#[tokio::test]
async fn test_wrapper_filter_subquery_current_timestamp() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        SELECT customer_gender, AVG(avgPrice) mp
        FROM KibanaSampleDataEcommerce a
        WHERE order_date >= (SELECT DATE_TRUNC('year', DATE_TRUNC('day', CURRENT_TIMESTAMP)))
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("NOW() AT TIME ZONE 'UTC'"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_projection_aggregate_empty_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (SELECT 'male'), avg(avgPrice) FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("(SELECT"));
    assert!(sql.contains("utf8__male__"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_in_empty_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, avgPrice FROM KibanaSampleDataEcommerce a where customer_gender in (select 'male')"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("IN (SELECT"));
    assert!(sql.contains("utf8__male__"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_and_projection_empty_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (select 'male'), avgPrice FROM KibanaSampleDataEcommerce a where customer_gender in (select 'female')"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("IN (SELECT"));
    assert!(sql.contains("(SELECT"));
    assert!(sql.contains("utf8__male__"));
    assert!(sql.contains("utf8__female__"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_projection() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (SELECT customer_gender FROM KibanaSampleDataEcommerce LIMIT 1) as gender, avgPrice FROM KibanaSampleDataEcommerce a"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("(SELECT"));
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\\\\\\\"limit\\\\\\\": 1"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_projection_aggregate() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (SELECT customer_gender FROM KibanaSampleDataEcommerce WHERE customer_gender = 'male' LIMIT 1), avg(avgPrice) FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("(SELECT"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_equal() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, avgPrice FROM KibanaSampleDataEcommerce a where customer_gender = (select customer_gender from KibanaSampleDataEcommerce limit 1)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("(SELECT"));
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\\\\\\\"limit\\\\\\\": 1"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_in() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT customer_gender, avgPrice FROM KibanaSampleDataEcommerce a where customer_gender in (select customer_gender from KibanaSampleDataEcommerce)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("IN (SELECT"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

#[tokio::test]
async fn test_simple_subquery_wrapper_filter_and_projection() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT (select customer_gender from KibanaSampleDataEcommerce limit 1), avgPrice FROM KibanaSampleDataEcommerce a where customer_gender in (select customer_gender from KibanaSampleDataEcommerce)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();

    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("IN (SELECT"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

// TODO add more time zones
// TODO add more TS syntax variants
// TODO add TIMESTAMPTZ variant
/// Using TIMESTAMP WITH TIME ZONE with actual timezone in wrapper should render proper timestamptz in SQL
#[tokio::test]
async fn test_wrapper_timestamptz() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender
FROM KibanaSampleDataEcommerce
WHERE
    (order_date >= TIMESTAMP WITH TIME ZONE '2024-02-03T04:05:06Z' OR order_date IS NULL)
    AND
--   This filter should trigger pushdown
    LOWER(customer_gender) = 'male'
GROUP BY
    1
;
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains(
            "${KibanaSampleDataEcommerce.order_date} >= timestamptz '2024-02-03T04:05:06.000Z'"
        ));
}

// TODO add more time zones
// TODO add more TS syntax variants
// TODO add TIMESTAMPTZ variant
/// Using TIMESTAMP WITH TIME ZONE with actual timezone in ungrouped wrapper should render proper timestamptz in SQL
#[tokio::test]
async fn test_wrapper_timestamptz_ungrouped() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender
FROM KibanaSampleDataEcommerce
WHERE
    (order_date >= TIMESTAMP WITH TIME ZONE '2024-02-03T04:05:06Z' OR order_date IS NULL)
    AND
--   This filter should trigger pushdown
    LOWER(customer_gender) = 'male'
;
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains(
            "${KibanaSampleDataEcommerce.order_date} >= timestamptz '2024-02-03T04:05:06.000Z'"
        ));
}

/// Using NOW() in wrapper should render NOW() in SQL
#[tokio::test]
async fn test_wrapper_now() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender
FROM KibanaSampleDataEcommerce
WHERE
    (order_date >= NOW() OR order_date IS NULL)
    AND
--   This filter should trigger pushdown
    LOWER(customer_gender) = 'male'
GROUP BY
    1
;
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("${KibanaSampleDataEcommerce.order_date} >= NOW()"));
}

/// Using NOW() in ungrouped wrapper should render NOW() in SQL
#[tokio::test]
async fn test_wrapper_now_ungrouped() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender
FROM KibanaSampleDataEcommerce
WHERE
    (order_date >= NOW() OR order_date IS NULL)
    AND
--   This filter should trigger pushdown
    LOWER(customer_gender) = 'male'
;
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("${KibanaSampleDataEcommerce.order_date} >= NOW()"));
}

#[tokio::test]
async fn test_case_wrapper() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN COALESCE(customer_gender, 'N/A', 'NN') = 'female' THEN 'f' ELSE 'm' END, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_distinct() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, COUNT(DISTINCT countDistinct) mp
            FROM KibanaSampleDataEcommerce a
            WHERE
              (
                (
                  ( a.order_date ) >= '2024-01-01'
                  AND ( a.order_date ) < '2024-02-01'
                )
              )
            GROUP BY 1"#
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_alias_with_order() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END AS \"f822c516-3515-11c2-8464-5d4845a02f73\", AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END ORDER BY CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END NULLS FIRST LIMIT 500"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("ORDER BY \"a\".\"case_when_a_cust\""));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_ungrouped() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_non_strict_match() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let mut config = ConfigObjImpl::default();

    config.disable_strict_agg_type_match = true;

    let query_plan = convert_select_to_query_plan_with_config(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, SUM(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
        Arc::new(config)
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_ungrouped_sorted() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1 ORDER BY 1 DESC"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("ORDER BY"));
}

#[tokio::test]
async fn test_case_wrapper_ungrouped_sorted_aliased() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT x FROM (SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END x, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1 ORDER BY 1 DESC) b"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        // TODO test without depend on column name
        .contains("ORDER BY \"a\".\"case_when"));
}

#[tokio::test]
async fn test_case_wrapper_with_internal_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1 LIMIT 1123"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    assert!(
        logical_plan
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql
            .contains("1123"),
        "SQL contains 1123: {}",
        logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_with_system_fields() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, __user, __cubeJoinField, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, 2, 3 LIMIT 1123"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();

    assert!(
        logical_plan
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql
            .contains(
                "\\\"cubeName\\\":\\\"KibanaSampleDataEcommerce\\\",\\\"alias\\\":\\\"__user\\\""
            ),
        r#"SQL contains `\"cubeName\":\"KibanaSampleDataEcommerce\",\"alias\":\"__user\"` {}"#,
        logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_with_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT * FROM (SELECT CASE WHEN customer_gender = 'female' THEN 'f' ELSE 'm' END, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1) q LIMIT 1123"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    assert!(
        logical_plan
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql
            .contains("1123"),
        "SQL contains 1123: {}",
        logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_with_null() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN taxful_total_price IS NULL THEN NULL WHEN taxful_total_price < taxful_total_price * 2 THEN COALESCE(taxful_total_price, 0, 0) END, AVG(avgPrice) FROM KibanaSampleDataEcommerce GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("CASE WHEN"));

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_ungrouped_on_dimension() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT CASE WHEN SUM(taxful_total_price) > 0 THEN SUM(taxful_total_price) ELSE 0 END FROM KibanaSampleDataEcommerce a"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
        .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

#[tokio::test]
async fn test_case_wrapper_escaping() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        "SELECT CASE WHEN customer_gender = '\\`' THEN COALESCE(customer_gender, 'N/A', 'NN') ELSE 'N/A' END as \"\\`\", AVG(avgPrice) FROM KibanaSampleDataEcommerce a GROUP BY 1".to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![
            ("expressions/binary".to_string(), "{{ left }} \\`{{ op }} {{ right }}".to_string())
        ],
    ).await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        // Expect 6 backslashes as output is JSON and it's escaped one more time
        .contains("\\\\\\\\\\\\`"));
}

/// A NULL is pushed down as a cast that gives it a type. Where the dialect's types hold no
/// NULL of their own, that cast has to name the nullable form instead, or the data source
/// rejects the query it is handed.
#[tokio::test]
async fn wrapper_typed_null_casts_to_the_nullable_type_of_the_dialect() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"
        SELECT
            dim_str0,
            AVG(avgPrice),
            CASE
                WHEN SUM((NULLIF(0.0, 0.0))) IS NOT NULL THEN SUM((NULLIF(0.0, 0.0)))
                ELSE 0
                END
        FROM MultiTypeCube
        GROUP BY 1
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![(
            "types/nullable".to_string(),
            "Nullable({{ data_type }})".to_string(),
        )],
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;

    assert!(
        sql.contains("SUM(CAST(NULL AS Nullable(DOUBLE)))"),
        "the NULL names the nullable form of its type: {}",
        sql
    );
}

#[tokio::test]
async fn test_wrapper_ilike_lowered_pushdown() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        "SELECT customer_gender ILIKE 'fem' AS g, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![(
            "expressions/ilike".to_string(),
            "LOWER({{ expr }}) {% if negated %}NOT {% endif %}LIKE LOWER({{ pattern }})".to_string(),
        )],
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains(") LIKE LOWER("),
        "expected lowered ILIKE pushdown (LOWER(..) LIKE LOWER(..)), got: {}",
        sql
    );

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

/// The TO_CHAR format string is passed to the dialect template as a bound parameter,
/// not as an inline literal, so dialects that need to translate PostgreSQL format tokens
/// (e.g. Databricks translating `YYYY-MM-DD` to Spark's `yyyy-MM-dd`) must do so in SQL,
/// wrapping the parameter itself. The template below is a copy of the Databricks one
/// (see `DatabricksQuery.sqlTemplates` in `@cubejs-backend/databricks-jdbc-driver`);
/// the REPLACE chain is order-sensitive, so the translations it produces are verified
/// here by simulating the sequential replace-all semantics of SQL REPLACE
#[tokio::test]
async fn test_wrapper_to_char_format_as_param() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    const TO_CHAR_TEMPLATE: &str = "TO_CHAR({{ args[0] }}, REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE({{ args[1] }}, 'HH12', 'hh'), 'HH24', '@H24@'), 'HH', 'hh'), '@H24@', 'HH'), 'MI', 'mm'), 'SS', 'ss'), 'MS', 'SSS'), 'US', 'SSSSSS'), 'YYYY', 'yyyy'), 'YY', 'yy'), 'Month', 'MMMM'), 'Mon', 'MMM'), 'DDD', '@DOY@'), 'Day', 'EEEE'), 'Dy', 'EEE'), 'DD', 'dd'), '@DOY@', 'DDD'), 'AM', 'a'), 'PM', 'a'))";

    let query_plan = convert_select_to_query_plan_customized(
        "SELECT TO_CHAR(DATE_TRUNC('week', order_date), 'YYYY-MM-DD') d1, TO_CHAR(DATE_TRUNC('day', order_date), 'HH24:MI:SS') d2, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce a GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![(
            "functions/TO_CHAR".to_string(),
            TO_CHAR_TEMPLATE.to_string(),
        )],
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let wrapped_sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql;
    assert!(
        wrapped_sql.sql.contains("TO_CHAR(")
            && wrapped_sql.sql.contains("'HH12', 'hh')")
            && wrapped_sql.sql.contains("'PM', 'a'))"),
        "expected TO_CHAR template with the REPLACE translation chain applied, got: {}",
        wrapped_sql.sql
    );
    for format in ["YYYY-MM-DD", "HH24:MI:SS"] {
        assert!(
            wrapped_sql.values.contains(&Some(format.to_string())),
            "expected format string '{}' to be passed as a bound parameter, got: {:?}",
            format,
            wrapped_sql.values
        );
    }

    // Extract the ordered (from, to) REPLACE pairs from the template and verify that
    // applying them sequentially translates PostgreSQL formats to correct Spark
    // datetime patterns; expected values were validated against Databricks itself
    let pair_regex = Regex::new(r"'([^']+)', '([^']+)'\)").unwrap();
    let replacements = pair_regex
        .captures_iter(TO_CHAR_TEMPLATE)
        .map(|c| (c[1].to_string(), c[2].to_string()))
        .collect::<Vec<_>>();
    assert_eq!(replacements.len(), 19);

    let translate = |format: &str| {
        replacements
            .iter()
            .fold(format.to_string(), |acc, (from, to)| acc.replace(from, to))
    };

    for (postgres_format, spark_pattern) in [
        ("YYYY-MM-DD", "yyyy-MM-dd"),
        ("YYYY-MM-DD HH24:MI:SS", "yyyy-MM-dd HH:mm:ss"),
        ("YYYY-MM-DD HH24:MI:SS.MS", "yyyy-MM-dd HH:mm:ss.SSS"),
        ("YYYY-MM-DD HH24:MI:SS.US", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
        // Bare HH is a 12-hour clock in PostgreSQL while Spark's HH is 24-hour
        ("HH:MI:SS AM", "hh:mm:ss a"),
        ("HH12:MI PM", "hh:mm a"),
        ("HH24:MI:SS", "HH:mm:ss"),
        // DDD (day-of-year) must not be clobbered by the DD (day-of-month) rule
        ("DDD", "DDD"),
        ("YYYY-DDD", "yyyy-DDD"),
        ("Day", "EEEE"),
        ("Dy", "EEE"),
        ("Month", "MMMM"),
        ("Mon", "MMM"),
        ("YYYY-Mon", "yyyy-MMM"),
        ("MMDD", "MMdd"),
        ("YY-MM", "yy-MM"),
    ] {
        let translated = translate(postgres_format);
        assert_eq!(
            translated, spark_pattern,
            "expected '{}' to translate to '{}'",
            postgres_format, spark_pattern
        );
        assert!(
            !translated.contains('@'),
            "expected no stash placeholders left in '{}'",
            translated
        );
    }

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

/// Test aliases for grouped CubeScan in wrapper
/// qualifiers from join should get remapped to single from alias
/// long generated aliases from Datafusion should get shortened
#[tokio::test]
async fn test_join_wrapper_cubescan_aliasing() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
WITH
-- This subquery should be represented as CubeScan(ungrouped=false) inside CubeScanWrapper
cube_scan_subq AS (
    SELECT
        logs_alias.content logs_content,
        DATE_TRUNC('month', kibana_alias.last_mod) last_mod_month,
        kibana_alias.__user AS cube_user,
        1 AS literal,
        -- Columns without aliases should also work
        DATE_TRUNC('month', kibana_alias.order_date),
        kibana_alias.__cubeJoinField,
        2,
        CASE
            WHEN sum(kibana_alias."sumPrice") IS NOT NULL
                THEN sum(kibana_alias."sumPrice")
            ELSE 0
            END sum_price
    FROM KibanaSampleDataEcommerce kibana_alias
    JOIN Logs logs_alias
    ON kibana_alias.__cubeJoinField = logs_alias.__cubeJoinField
    GROUP BY 1,2,3,4,5,6,7
),
filter_subq AS (
    SELECT
        Logs.content logs_content_filter
    FROM Logs
    GROUP BY
        logs_content_filter
)
SELECT
    -- Should use SELECT * here to reference columns without aliases.
    -- But it's broken ATM in DF, initial plan contains `Projection: ... #__subquery-0.logs_content_filter` on top, but it should not be there
    -- TODO fix it
    logs_content,
    cube_user,
    literal
FROM cube_scan_subq
WHERE
    -- This subquery filter should trigger wrapping of whole query
    logs_content IN (
        SELECT
            logs_content_filter
        FROM filter_subq
    )
;
"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;

    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec!["KibanaSampleDataEcommerce.sumPrice".to_string(),]),
            dimensions: Some(vec!["Logs.content".to_string(),]),
            time_dimensions: Some(vec![
                V1LoadRequestQueryTimeDimension {
                    dimension: "KibanaSampleDataEcommerce.last_mod".to_string(),
                    granularity: Some("month".to_string()),
                    date_range: None,
                },
                V1LoadRequestQueryTimeDimension {
                    dimension: "KibanaSampleDataEcommerce.order_date".to_string(),
                    granularity: Some("month".to_string()),
                    date_range: None,
                },
            ]),
            segments: Some(vec![]),
            order: Some(vec![]),
            join_hints: Some(vec![vec![
                "KibanaSampleDataEcommerce".to_string(),
                "Logs".to_string(),
            ],]),
            ..Default::default()
        }
    );

    assert_eq!(
        logical_plan.find_cube_scan().member_fields,
        vec![
            MemberField::regular("Logs.content".to_string()),
            MemberField::time_dimension(
                "KibanaSampleDataEcommerce.last_mod".to_string(),
                "month".to_string()
            ),
            MemberField::Literal(ScalarValue::Utf8(None)),
            MemberField::Literal(ScalarValue::Int64(Some(1))),
            MemberField::time_dimension(
                "KibanaSampleDataEcommerce.order_date".to_string(),
                "month".to_string()
            ),
            MemberField::Literal(ScalarValue::Utf8(None)),
            MemberField::Literal(ScalarValue::Int64(Some(2))),
            MemberField::regular("KibanaSampleDataEcommerce.sumPrice".to_string()),
        ],
    );

    // Check that all aliases from different tables have same qualifier, and that names are simple and short
    // logs_content => logs_alias.content
    // last_mod_month => DATE_TRUNC('month', kibana_alias.last_mod),
    // sum_price => CASE WHEN sum(kibana_alias."sumPrice") ... END
    let content_re = Regex::new(r#""logs_alias"."[a-zA-Z0-9_]{1,16}" "logs_content""#).unwrap();
    assert!(content_re.is_match(&sql));
    let last_mod_month_re =
        Regex::new(r#""logs_alias"."[a-zA-Z0-9_]{1,16}" "last_mod_month""#).unwrap();
    assert!(last_mod_month_re.is_match(&sql));
    let sum_price_re = Regex::new(r#"CASE WHEN \("logs_alias"."[a-zA-Z0-9_]{1,16}" IS NOT NULL\) THEN "logs_alias"."[a-zA-Z0-9_]{1,16}" ELSE 0 END "sum_price""#)
        .unwrap();
    assert!(sum_price_re.is_match(&sql));
    let cube_user_re = Regex::new(r#""logs_alias"."[a-zA-Z0-9_]{1,16}" "cube_user""#).unwrap();
    assert!(cube_user_re.is_match(&sql));
    let literal_re = Regex::new(r#""logs_alias"."[a-zA-Z0-9_]{1,16}" "literal""#).unwrap();
    assert!(literal_re.is_match(&sql));
}

/// Regression test for grouped-grouped joins with non-Inner/Left join types under SQL
/// push down. Both sides are grouped subqueries joined with FULL OUTER JOIN (the shape
/// produced by period-over-period queries). Before `join_types/full` was wired up, this
/// failed with `Unsupported join type for join subquery: Full`.
#[tokio::test]
async fn test_grouped_join_wrapper_full_outer() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH first_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS first_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        last_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS last_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        )
        SELECT
            COALESCE(f.customer_gender, l.customer_gender) AS customer_gender,
            COALESCE(f.first_price, 0) AS first_price,
            COALESCE(l.last_price, 0) AS last_price
        FROM first_period f
        FULL OUTER JOIN last_period l ON f.customer_gender = l.customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    // Whole query must be pushed down to a single wrapped SQL with a FULL JOIN
    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("FULL JOIN"),
        "wrapped SQL is missing FULL JOIN:\n{}",
        sql
    );
}

/// Same as [`test_grouped_join_wrapper_full_outer`], but for RIGHT JOIN.
#[tokio::test]
async fn test_grouped_join_wrapper_right() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH first_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS first_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        last_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS last_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        )
        SELECT
            COALESCE(f.customer_gender, l.customer_gender) AS customer_gender,
            COALESCE(f.first_price, 0) AS first_price,
            COALESCE(l.last_price, 0) AS last_price
        FROM first_period f
        RIGHT JOIN last_period l ON f.customer_gender = l.customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    // Whole query must be pushed down to a single wrapped SQL with a RIGHT JOIN
    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("RIGHT JOIN"),
        "wrapped SQL is missing RIGHT JOIN:\n{}",
        sql
    );
}

/// When the data source has no `join_types/full` template, a grouped-grouped FULL JOIN
/// must not be pushed down: the join stays in the DataFusion plan and the query is still
/// plannable instead of failing with `Unsupported join type for join subquery`.
#[tokio::test]
async fn test_grouped_join_wrapper_full_outer_without_template() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"
        WITH first_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS first_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        last_period AS (
            SELECT
                customer_gender,
                sum(sumPrice) AS last_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        )
        SELECT
            COALESCE(f.customer_gender, l.customer_gender) AS customer_gender,
            COALESCE(f.first_price, 0) AS first_price,
            COALESCE(l.last_price, 0) AS last_price
        FROM first_period f
        FULL OUTER JOIN last_period l ON f.customer_gender = l.customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        // Emulate a data source without FULL JOIN support: empty value removes the template
        vec![("join_types/full".to_string(), "".to_string())],
    )
    .await;

    // Query must still be plannable, with the join executed by DataFusion
    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    struct FindJoinVisitor(Option<JoinType>);

    impl PlanVisitor for FindJoinVisitor {
        type Error = CubeError;

        fn pre_visit(&mut self, plan: &LogicalPlan) -> Result<bool, Self::Error> {
            if let LogicalPlan::Join(join) = plan {
                self.0 = Some(join.join_type);
            }
            Ok(true)
        }
    }

    let logical_plan = query_plan.as_logical_plan();
    let mut visitor = FindJoinVisitor(None);
    logical_plan.accept(&mut visitor).unwrap();
    assert_eq!(
        visitor.0,
        Some(JoinType::Full),
        "expected FULL JOIN to stay in the DataFusion plan, got:\n{}",
        logical_plan.display_indent(),
    );
}

/// FULL OUTER JOIN between grouped CTEs from two *different* cubes (no join relationship
/// defined between them). Both sides are standalone grouped subqueries joined in SQL
/// (non-push-to-Cube path), so FULL should be supported and pushed down.
#[tokio::test]
async fn test_grouped_join_wrapper_full_outer_cross_cube() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH m1 AS (
            SELECT
                id,
                sum(sumPrice) AS first_price
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        m2 AS (
            SELECT
                dim0,
                MEASURE(WideCube.count) AS cnt
            FROM WideCube
            GROUP BY 1
        )
        SELECT
            COALESCE(m1.id, m2.dim0) AS id,
            m1.first_price,
            m2.cnt
        FROM m1
        FULL OUTER JOIN m2 ON m1.id = m2.dim0
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    // Whole query must be pushed down to a single wrapped SQL with a FULL JOIN
    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("FULL JOIN"),
        "wrapped SQL is missing FULL JOIN:\n{}",
        sql
    );
}

/// LEFT JOIN between grouped CTEs from two *different* cubes (no join relationship
/// defined between them), joined on multiple dimensions sharing the same output names.
#[tokio::test]
async fn test_grouped_join_wrapper_left_cross_cube_multi_condition() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH m1 AS (
            SELECT
                customer_gender,
                notes,
                sum(sumPrice) AS sum_price
            FROM KibanaSampleDataEcommerce
            WHERE
                has_subscription = true
                AND customer_gender IS NOT NULL
                AND order_date BETWEEN '2024-01-01T00:00:00.000' AND '2024-01-31T23:59:59.999'
            GROUP BY 1, 2
        ),
        m2 AS (
            SELECT
                dim0 AS customer_gender,
                dim1 AS notes,
                MEASURE(WideCube.count) AS cnt
            FROM WideCube
            WHERE
                dim2 IN ('female')
                AND dim3 IS NOT NULL
            GROUP BY 1, 2
        )
        SELECT
            COALESCE(m1.customer_gender, m2.customer_gender) AS customer_gender,
            COALESCE(m1.notes, m2.notes) AS notes,
            m1.sum_price,
            m2.cnt
        FROM m1
        LEFT JOIN m2 ON m1.customer_gender = m2.customer_gender AND m1.notes = m2.notes
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    // Whole query must be pushed down to a single wrapped SQL with a LEFT JOIN
    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("LEFT JOIN"),
        "wrapped SQL is missing LEFT JOIN:\n{}",
        sql
    );
    // Same-named columns from both join sides must keep distinct aliases in the outer
    // projection: COALESCE over both sides must not reference the same (right-side) column
    // twice, or LEFT JOIN rows without a match would coalesce to NULL.
    assert!(
        sql.contains(r#"COALESCE("m1"."customer_gender", "m1"."customer_gender_1")"#),
        "left side of COALESCE was remapped to the right-side column:\n{}",
        sql
    );
    assert!(
        sql.contains(r#"COALESCE("m1"."notes", "m1"."notes_1")"#),
        "left side of COALESCE was remapped to the right-side column:\n{}",
        sql
    );
}

/// `SELECT *` over a join of grouped subqueries with same-named columns must read each
/// side's columns from its own alias, not the left side's
#[tokio::test]
async fn test_grouped_join_wrapper_select_star_colliding_names() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH
            m1 AS (SELECT customer_gender AS g, MAX(taxful_total_price) AS v FROM KibanaSampleDataEcommerce GROUP BY 1),
            m2 AS (SELECT customer_gender AS g, MAX(minPrice) AS v FROM KibanaSampleDataEcommerce GROUP BY 1)
        SELECT * FROM m1 LEFT JOIN m2 ON m1.g = m2.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let wrapped = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
    assert_eq!(
        wrapped.member_fields,
        ["g", "v", "g_1", "v_1"]
            .iter()
            .map(|name| MemberField::regular(name.to_string()))
            .collect::<Vec<_>>(),
        "wrapped SQL:\n{}",
        wrapped.wrapped_sql.sql
    );
}

/// Regression test for smoke test "select __user and literal grouped under wrapper".
/// Inner CTE has unaliased DATE_TRUNC expressions; outer query references those columns
/// through the SubqueryAlias qualifier (`cube_scan_subq`). The CTE-level Remapper must
/// publish a mapping under the SubqueryAlias qualifier — otherwise the outer projection
/// cannot remap `cube_scan_subq.datetrunc(Utf8("day"),...)` to the short alias, and the
/// DataFusion-internal expression name leaks into the generated SQL.
#[tokio::test]
async fn test_single_cube_grouped_wrapper_with_join_field() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
WITH
cube_scan_subq AS (
    SELECT
        customer_gender AS my_gender,
        DATE_TRUNC('month', order_date) AS my_order_month,
        __user AS my_user,
        1 AS my_literal,
        id,
        DATE_TRUNC('day', order_date),
        __cubeJoinField,
        2
    FROM KibanaSampleDataEcommerce
    GROUP BY 1,2,3,4,5,6,7,8
),
filter_subq AS (
    SELECT
        customer_gender gender_filter
    FROM KibanaSampleDataEcommerce
    GROUP BY
        gender_filter
)
SELECT
    my_order_month,
    my_gender,
    my_user,
    my_literal
FROM cube_scan_subq
WHERE
    my_gender IN (
        SELECT
            gender_filter
        FROM filter_subq
    )
GROUP BY 1,2,3,4
ORDER BY 1,2,3,4
;
"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        !sql.contains("datetrunc(Utf8"),
        "wrapped SQL leaked DataFusion-rendered expr name (e.g. datetrunc(Utf8(\"day\"),...)):\n{}",
        sql
    );
}

/// Regression test for grouped-grouped join SQL push down (Tableau-style query).
/// Join condition columns must be remapped to generated aliases of the joined
/// subqueries — otherwise the generated ON clause references the original column
/// name (e.g. `"t0"."My Notes"`) which does not exist in the aliased subqueries.
#[tokio::test]
async fn test_wrapper_grouped_join_grouped_condition_remapping() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT "t0"."Customer Gender" AS "Customer Gender",
    SUM("t2"."__measure__1") AS "sum:measure:ok"
FROM (
    SELECT
        customer_gender AS "Customer Gender",
        notes AS "My Notes"
    FROM KibanaSampleDataEcommerce
    GROUP BY 1, 2
) "t0"
INNER JOIN (
    SELECT
        notes AS "My Notes",
        AVG(avgPrice) AS "__measure__1"
    FROM KibanaSampleDataEcommerce
    GROUP BY 1
) "t2" ON ("t0"."My Notes" = "t2"."My Notes")
GROUP BY 1
;
"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("INNER JOIN ("));
    assert!(
        !sql.contains(r#""My Notes""#),
        "join condition leaked original column name instead of remapped alias:\n{}",
        sql
    );
}

/// Regression test for window expression on top of a grouped join subquery
/// (Sigma-style query). Window expr rebase in converter must keep field names
/// consistent with column references in plans above.
#[tokio::test]
async fn test_wrapper_window_over_grouped_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH
        "qt_0" AS (
            SELECT
                "ta_1".content "ca_1",
                DATE_TRUNC('month', "ta_2".order_date) "ca_2",
                CASE
                    WHEN sum("ta_2"."sumPrice") IS NOT NULL THEN sum("ta_2"."sumPrice")
                    ELSE 0
                END "ca_3"
            FROM KibanaSampleDataEcommerce "ta_2"
            JOIN Logs "ta_1"
                ON "ta_2".__cubeJoinField = "ta_1".__cubeJoinField
            GROUP BY
                "ca_1",
                "ca_2"
        ),
        "qt_1" AS (
            SELECT
                RANK() OVER (
                    PARTITION BY DATE_TRUNC('month', "ta_3"."ca_2")
                    ORDER BY
                        DATE_TRUNC('month', "ta_3"."ca_2"),
                        CASE
                            WHEN sum("ta_3"."ca_3") IS NOT NULL THEN sum("ta_3"."ca_3")
                            ELSE 0
                        END DESC,
                        "ta_3"."ca_1"
                ) "ca_4",
                DATE_TRUNC('month', "ta_3"."ca_2") "ca_5",
                "ta_3"."ca_1" "ca_6",
                CASE
                    WHEN sum("ta_3"."ca_3") IS NOT NULL THEN sum("ta_3"."ca_3")
                    ELSE 0
                END "ca_7"
            FROM "qt_0" "ta_3"
            GROUP BY
                "ca_5",
                "ca_6"
        )
        SELECT
            "ta_4"."ca_5" "ca_8",
            "ta_4"."ca_6" "ca_9",
            "ta_4"."ca_7" "ca_10"
        FROM "qt_1" "ta_4"
        WHERE "ta_4"."ca_4" <= 1
        ORDER BY
            "ca_8" ASC,
            "ca_10" DESC,
            "ca_9" ASC
        ;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

/// Test that WrappedSelect(... limit=Some(0) ...) will render it correctly
#[tokio::test]
async fn test_wrapper_limit_zero() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
            SELECT
                MIN(t.a)
            FROM (
                SELECT
                    MAX(order_date) AS a
                FROM
                    KibanaSampleDataEcommerce
                LIMIT 10
            ) t LIMIT 0
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("LIMIT 0"));

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

/// Tests that Aggregation(Filter(CubeScan(ungrouped=true))) with expresions in filter
/// can be executed as a single ungrouped=false load query
#[tokio::test]
async fn test_wrapper_filter_flatten() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
            SELECT
                customer_gender,
                SUM(sumPrice)
            FROM
                KibanaSampleDataEcommerce
            WHERE
                LOWER(customer_gender) = 'male'
            GROUP BY
                1
            "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert_eq!(
        query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .request,
        TransportLoadRequestQuery {
            measures: Some(vec![json!({
                "cubeName": "KibanaSampleDataEcommerce",
                "alias": "sum_kibanasample",
                "expr": {
                    "type": "SqlFunction",
                    "cubeParams": ["KibanaSampleDataEcommerce"],
                    // This is grouped query, KibanaSampleDataEcommerce.sumPrice is correct in this context
                    // SUM(sumPrice) will be incrrect here, it would lead to SUM(SUM(sql)) in generated query
                    "sql": "${KibanaSampleDataEcommerce.sumPrice}",
                },
                "groupingSet": null,
            })
            .to_string(),]),
            dimensions: Some(vec![json!({
                "cubeName": "KibanaSampleDataEcommerce",
                "alias": "customer_gender",
                "expr": {
                    "type": "SqlFunction",
                    "cubeParams": ["KibanaSampleDataEcommerce"],
                    "sql": "${KibanaSampleDataEcommerce.customer_gender}",
                },
                "groupingSet": null,
            })
            .to_string(),]),
            segments: Some(vec![json!({
                "cubeName": "KibanaSampleDataEcommerce",
                "alias": "lower_kibanasamp",
                "expr": {
                    "type": "SqlFunction",
                    "cubeParams": ["KibanaSampleDataEcommerce"],
                    "sql": "(LOWER(${KibanaSampleDataEcommerce.customer_gender}) = $0$)",
                },
                "groupingSet": null,
            })
            .to_string(),]),
            time_dimensions: None,
            order: Some(vec![]),
            limit: Some(50000),
            ..Default::default()
        }
    );
}

/// Regular aggregation over CubeScan(limit=n, ungrouped=true) is NOT pushed to CubeScan
/// and inner ungrouped CubeScan should have both proper members and limit
#[tokio::test]
async fn wrapper_agg_over_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender
        FROM (
            SELECT
                customer_gender
            FROM
                KibanaSampleDataEcommerce
            LIMIT 5
        ) scan
        GROUP BY
            1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec![]),
            dimensions: Some(vec![
                "KibanaSampleDataEcommerce.customer_gender".to_string(),
            ]),
            segments: Some(vec![]),
            order: Some(vec![]),
            limit: Some(5),
            ungrouped: Some(true),
            ..Default::default()
        }
    );

    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\"limit\": 5"));
    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\"ungrouped\": true"));
}

/// Aggregation(dimension) over CubeScan(limit=n, ungrouped=true) is NOT pushed to CubeScan
/// and inner ungrouped CubeScan should have both proper members and limit
#[tokio::test]
async fn wrapper_agg_dimension_over_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            MAX(customer_gender)
        FROM (
            SELECT
                customer_gender
            FROM
                KibanaSampleDataEcommerce
            LIMIT 5
        ) scan
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec![]),
            dimensions: Some(vec![
                "KibanaSampleDataEcommerce.customer_gender".to_string(),
            ]),
            segments: Some(vec![]),
            order: Some(vec![]),
            limit: Some(5),
            ungrouped: Some(true),
            ..Default::default()
        }
    );

    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\"limit\": 5"));
    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("\"ungrouped\": true"));
}

// TODO allow number measures and add test for those
/// Projection(Filter(CubeScan(ungrouped))) should have projection expressions pushed down to Cube
#[tokio::test]
async fn wrapper_projection_flatten_simple_measure() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
  maxPrice
FROM
  MultiTypeCube
WHERE
  LOWER(CAST(dim_num0 AS TEXT)) = 'all'
;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures.unwrap().len(), 1);
    assert_eq!(request.dimensions.unwrap().len(), 0);
}

#[tokio::test]
async fn wrapper_duplicated_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        format!(
            r#"
SELECT
    "foo",
    "bar",
    CASE
        WHEN "bar" IS NOT NULL
        THEN 1
        ELSE 0
        END
    AS "bar_expr"
FROM (
    SELECT
        "rows"."foo" AS "foo",
        "rows"."bar" AS "bar"
    FROM (
        SELECT
            "dim_str0" AS "foo",
            "dim_str0" AS "bar"
        FROM MultiTypeCube
    ) "rows"
    GROUP BY
        "foo",
        "bar"
) "_"
ORDER BY
    "bar_expr"
LIMIT 1
;
        "#
        )
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    // Generated SQL should contain realiasing of one member to two columns
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains(r#""foo" "foo""#));
    assert!(logical_plan
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains(r#""foo" "bar""#));
}

/// Simple wrapper with cast should have explicit members, not zero
#[tokio::test]
async fn wrapper_cast_limit_explicit_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            CAST(dim_date0 AS DATE) AS "dim_date0"
        FROM
            MultiTypeCube
        LIMIT 10
        ;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    // Query should mention just a single member
    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures.unwrap().len(), 0);
    assert_eq!(request.dimensions.unwrap().len(), 1);
}

#[tokio::test]
async fn wrapper_typed_null() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            dim_str0,
            AVG(avgPrice),
            CASE
                WHEN SUM((NULLIF(0.0, 0.0))) IS NOT NULL THEN SUM((NULLIF(0.0, 0.0)))
                ELSE 0
                END
        FROM MultiTypeCube
        GROUP BY 1
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("SUM(CAST(NULL AS DOUBLE))"));
}

/// Tests that exactly same expression in projection and filter have correct alias after rewriting
#[tokio::test]
async fn test_same_expression_in_projection_and_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    DATE_TRUNC('day', CAST(dim_date0 AS TIMESTAMP)),
    EXTRACT(YEAR FROM dim_date0)
FROM MultiTypeCube
WHERE
    DATE_TRUNC('day', CAST(dim_date0 AS TIMESTAMP)) >=
     '2025-01-01'
    AND LOWER(dim_str0) = 'some value'
GROUP BY
    1, 2
;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    // The EXTRACT key keeps the DATE_TRUNC key a member expression
    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = request.dimensions.unwrap();
    assert_eq!(dimensions.len(), 2);
    assert!(dimensions[0].contains(".day"));
    let segments = request.segments.unwrap();
    assert_eq!(segments.len(), 2);
    let segment = &segments[0];
    assert!(segment.contains(".day"));
}

/// Aggregation with falsy filter should NOT get pushed to CubeScan with limit=0
/// This test currently produces WrappedSelect with WHERE FALSE, which is OK for our purposes
#[tokio::test]
async fn select_agg_where_false() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT SUM(sumPrice) FROM KibanaSampleDataEcommerce WHERE 1 = 0".to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec![]),
            segments: Some(vec![]),
            dimensions: Some(vec![]),
            order: Some(vec![]),
            limit: None,
            ungrouped: Some(true),
            ..Default::default()
        }
    );

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;

    // Final query uses grouped query to Cube with WHERE FALSE, but without LIMIT 0
    assert!(!sql.contains("\"ungrouped\":"));
    assert!(sql.contains(r#"\"sql\":\"FALSE\""#));
    assert!(sql.contains(r#""limit": 50000"#));
}

/// Aggregation(dimension) with falsy filter should NOT get pushed to CubeScan with limit=0
/// This test currently produces WrappedSelect with WHERE FALSE, which is OK for our purposes
#[tokio::test]
async fn wrapper_dimension_agg_where_false() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            MAX(customer_gender)
        FROM
            KibanaSampleDataEcommerce
        WHERE 1 = 0
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let logical_plan = query_plan.as_logical_plan();
    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec![]),
            dimensions: Some(vec![]),
            segments: Some(vec![]),
            order: Some(vec![]),
            limit: None,
            ungrouped: Some(true),
            ..Default::default()
        }
    );

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;

    // Final query uses grouped query to Cube with WHERE FALSE, but without LIMIT 0
    assert!(!sql.contains("\"ungrouped\":"));
    assert!(sql.contains(r#"\"sql\":\"FALSE\""#));
    assert!(!sql.contains(r#""limit""#));
    assert!(sql.contains("LIMIT 50000"));
}

/// Aggregation(measure) with falsy filter should push the filter to Cube, not send a
/// member-less ungrouped query with limit=0
#[tokio::test]
async fn wrapper_measure_agg_where_false() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender,
            MIN("count")
        FROM
            KibanaSampleDataEcommerce
        WHERE 1 = 0
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert!(sql.contains(r#"\"sql\":\"FALSE\""#), "{}", sql);
    assert!(
        sql.contains("KibanaSampleDataEcommerce.customer_gender"),
        "{}",
        sql
    );
    assert!(!sql.contains(r#""limit": 0"#), "{}", sql);
}

/// MIN(avg_measure) should get pushed to Cube with replaced measure
#[tokio::test]
async fn wrapper_min_from_avg_measure() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            MIN(avgPrice)
        FROM
            MultiTypeCube
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert_eq!(
        query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .request,
        TransportLoadRequestQuery {
            measures: Some(vec![json!({
                "cubeName": "MultiTypeCube",
                "alias": "min_multitypecub",
                "expr": {
                    "type": "PatchMeasure",
                    "sourceMeasure": "MultiTypeCube.avgPrice",
                    "replaceAggregationType": "min",
                    "addFilters": [],
                },
                "groupingSet": null,
            })
            .to_string(),]),
            dimensions: Some(vec![]),
            segments: Some(vec![]),
            order: Some(vec![]),
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn test_ad_hoc_measure_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"SELECT
    dim_str0,
    AVG(
        CASE (
            (
                CAST(TRUNC(EXTRACT(YEAR FROM dim_date0)) AS INTEGER) = 2024
            )
            AND
            (
                CAST(TRUNC(EXTRACT(MONTH FROM dim_date0)) AS INTEGER) <= 11
            )
        )
        WHEN TRUE
        THEN avgPrice
        ELSE NULL
        END
    ),
    SUM(
        CASE (dim_str1 = 'foo')
        WHEN TRUE
        THEN maxPrice
        ELSE NULL
        END
    )
FROM MultiTypeCube
GROUP BY
    1
;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert_eq!(
        query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .request,
        TransportLoadRequestQuery {
            measures: Some(vec![
                json!({
                    "cubeName": "MultiTypeCube",
                    "alias": "avg_case_cast_tr",
                    "expr": {
                        "type": "PatchMeasure",
                        "sourceMeasure": "MultiTypeCube.avgPrice",
                        "replaceAggregationType": null,
                        "addFilters": [{
                            "cubeParams": ["MultiTypeCube"],
                            "sql": "(((CAST(TRUNC(EXTRACT(year FROM ${MultiTypeCube.dim_date0})) AS INTEGER) = 2024) AND (CAST(TRUNC(EXTRACT(month FROM ${MultiTypeCube.dim_date0})) AS INTEGER) <= 11)) = TRUE)"
                        }],
                    },
                    "groupingSet": null,
                }).to_string(),
                json!({
                    "cubeName": "MultiTypeCube",
                    "alias": "sum_case_multity",
                    "expr": {
                        "type": "PatchMeasure",
                        "sourceMeasure": "MultiTypeCube.maxPrice",
                        "replaceAggregationType": "sum",
                        "addFilters": [{
                            "cubeParams": ["MultiTypeCube"],
                            "sql": "((${MultiTypeCube.dim_str1} = $0$) = TRUE)"
                        }],
                    },
                    "groupingSet": null,
                }).to_string(),
            ]),
            dimensions: Some(vec![json!({
                "cubeName": "MultiTypeCube",
                "alias": "dim_str0",
                "expr": {
                    "type": "SqlFunction",
                    "cubeParams": ["MultiTypeCube"],
                    "sql": "${MultiTypeCube.dim_str0}",
                },
                "groupingSet": null,
            }).to_string(),]),
            segments: Some(vec![]),
            order: Some(vec![]),
            ..Default::default()
        }
    );
}

/// Backslashes in patch measure filter SQL must be escaped for JS template literal
/// evaluation on the Cube side, same as SqlFunction member expressions
#[tokio::test]
async fn test_ad_hoc_measure_filter_like_escape() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"SELECT
    SUM(
        CASE (dim_str0 ILIKE '%foo%')
        WHEN TRUE
        THEN maxPrice
        ELSE NULL
        END
    )
FROM MultiTypeCube
;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![(
            "expressions/ilike".to_string(),
            "{{ expr }} {% if negated %}NOT {% endif %}ILIKE {{ pattern }}\
             {% if default_escape %} ESCAPE '\\\\'{% endif %}"
                .to_string(),
        )],
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let measures = request.measures.unwrap();
    assert_eq!(measures.len(), 1);
    let measure: serde_json::Value = serde_json::from_str(&measures[0]).unwrap();
    let filter_sql = measure["expr"]["addFilters"][0]["sql"].as_str().unwrap();
    // Member expression SQL is evaluated as a JS template literal on the Cube side,
    // which collapses `\\` back to `\`, so the ESCAPE clause must carry doubled backslashes
    assert!(
        filter_sql.contains(r#"ILIKE $0$ ESCAPE '\\\\'"#),
        "expected escaped ESCAPE clause in patch measure filter, got: {}",
        filter_sql
    );
}

#[tokio::test]
async fn test_wrapper_between() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender
        FROM KibanaSampleDataEcommerce
        WHERE
            KibanaSampleDataEcommerce.customer_gender = customer_gender
            AND (order_date BETWEEN '2024-01-01' AND '2024-12-31' OR order_date IS NULL)
        GROUP BY 1
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    assert!(query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql
        .contains("BETWEEN $1 AND $2"));
}

#[tokio::test]
async fn test_wrapper_between_timestamp_date_bounds() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // `order_date` is a TIMESTAMP time dimension; the BETWEEN bounds are DATE-typed
    // (`CURRENT_DATE` / `CURRENT_DATE - INTERVAL '52 weeks'`). PlanNormalize coerces the bounds
    // to the tested TIMESTAMP so all three operands share one type; here they fold to TIMESTAMP
    // literals. Without this, strict engines (e.g. BigQuery) reject the mixed-type BETWEEN.
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender
        FROM KibanaSampleDataEcommerce
        WHERE
            KibanaSampleDataEcommerce.customer_gender = customer_gender
            AND (order_date BETWEEN CURRENT_DATE - INTERVAL '52 weeks' AND CURRENT_DATE
                OR order_date IS NULL)
        GROUP BY 1
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    println!("Generated SQL: {sql}");

    // Both bounds must end up as the same TIMESTAMP type as `order_date`: `CURRENT_DATE` and
    // `CURRENT_DATE - INTERVAL '52 weeks'` are coerced and fold to TIMESTAMP literals. Assert the
    // structural shape (rather than concrete dates) to stay independent of the wall clock.
    let between_re = Regex::new(
        r"\$\{KibanaSampleDataEcommerce\.order_date\} BETWEEN timestamptz '[^']+' AND timestamptz '[^']+'",
    )
    .unwrap();
    assert!(
        between_re.is_match(&sql),
        "expected both BETWEEN bounds coerced to TIMESTAMP literals, got: {}",
        sql
    );
    // No DATE / INTERVAL operands should leak through to the generated SQL.
    let upper = sql.to_uppercase();
    assert!(
        !upper.contains("CURRENT_DATE") && !upper.contains("INTERVAL"),
        "DATE/INTERVAL bound should have been coerced away, got: {}",
        sql
    );
}

#[tokio::test]
async fn test_wrapper_subqueries_filter_params_not_mixed() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender
FROM KibanaSampleDataEcommerce
WHERE
    customer_gender IN (
        SELECT
            customer_gender
        FROM KibanaSampleDataEcommerce
        WHERE LOWER(notes) = 'sub_notes'
        GROUP BY 1
    )
    AND notes IN (
        SELECT
            notes
        FROM KibanaSampleDataEcommerce
        WHERE LOWER(notes) IN ('male_notes', 'female_notes', 'other_notes')
        GROUP BY 1
    )
GROUP BY 1
;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let wrapped_sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql_deep()
        .wrapped_sql;

    // Each subquery is generated with its own params; on merge, placeholders must be
    // remapped to the combined values so params don't mix between subqueries
    let placeholder_re = Regex::new(r"\$(\d+)\b").unwrap();
    let params_in_sql_order = placeholder_re
        .captures_iter(&wrapped_sql.sql)
        .map(|c| {
            let index = c[1].parse::<usize>().unwrap() - 1;
            wrapped_sql.values[index].clone().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        params_in_sql_order,
        vec!["sub_notes", "male_notes", "female_notes", "other_notes"]
    );
}

/// Date-only string literals (e.g. `'2026-06-24'`) compared to a timestamp column
/// inside an aggregated CASE expression must be normalized to timestamps
/// so the whole query can be pushed down to the wrapper.
#[tokio::test]
async fn test_case_wrapper_sum_case_date_only_string() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        SELECT
            customer_gender,
            SUM(CASE WHEN order_date >= '2026-06-24' AND order_date < '2026-06-25' THEN sumPrice END) AS today_amount,
            MEASURE(sumPrice) AS mtd_amount
        FROM KibanaSampleDataEcommerce
        WHERE customer_gender = 'female'
            AND order_date >= '2026-06-01'
            AND order_date <= '2026-06-24'
        GROUP BY 1
        HAVING MEASURE(sumPrice) != 0
        ORDER BY 3 DESC
        LIMIT 100
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("2026-06-24T00:00:00.000Z"),
        "expected date-only string normalized to timestamp, got: {}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

/// Query can reference no members at all, only synthetic fields.
/// Data source is resolved from cubes of the scan node in that case.
#[tokio::test]
async fn test_wrapper_only_system_fields() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        SELECT COUNT(DISTINCT "F0"."__user") AS "user_count",
               COUNT(1) AS "row_count",
               MIN("F0"."__user") AS "user_min",
               MAX("F0"."__user") AS "user_max",
               COUNT(DISTINCT "F0"."__cubeJoinField") AS "join_field_count",
               MIN("F0"."__cubeJoinField") AS "join_field_min",
               MAX("F0"."__cubeJoinField") AS "join_field_max"
        FROM (
            SELECT "T1"."__user" AS "__user", "T1"."__cubeJoinField" AS "__cubeJoinField"
            FROM KibanaSampleDataEcommerce AS "T1"
        ) AS "F0"
        LIMIT 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains(r#"\"cubeName\":\"KibanaSampleDataEcommerce\""#),
        "SQL contains member expressions for the scanned cube: {}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

/// A per-group aggregate in a CTE, date-filtered and counted on the outside, must be
/// pushed down whole: `DATEADD` in the outer filter is rewritten to `DATE_ADD`, so the
/// filter and the aggregate above it only push down when the data source has a
/// `functions/DATE_ADD` template.
#[tokio::test]
async fn test_wrapper_cte_aggregate_then_date_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH first_orders AS (
            SELECT customer_gender, MIN(order_date) AS first_order_at
            FROM KibanaSampleDataEcommerce
            WHERE has_subscription = true
            GROUP BY 1
        )
        SELECT COUNT(DISTINCT customer_gender) AS customers
        FROM first_orders
        WHERE first_order_at >= DATEADD('month', -12, CURRENT_DATE())
          AND first_order_at < CURRENT_DATE()
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("COUNT(DISTINCT"),
        "outer aggregate is pushed down: {}",
        sql
    );
    assert!(
        sql.contains("DATE_ADD"),
        "outer date filter is pushed down: {}",
        sql
    );

    let _physical_plan = query_plan.as_physical_plan().await.unwrap();
}

/// `DATEADD` is rewritten to `date_add`, and the dialect template renders it from the
/// `date_part` and `interval` variables rather than from the arguments. The rewrite maps
/// every unit onto one of three parts - sub-day units become `MILLISECOND`, `day` and
/// `week` become `DAY`, and `month`, `quarter` and `year` become `MONTH` - so each dialect
/// has to render all three. These are the real templates from the query classes; the ones
/// used elsewhere in these tests take `args_concat` and would not catch a wrong unit.
#[tokio::test]
async fn test_wrapper_date_add_dialect_templates() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let dialects = [
        (
            // PostgresQuery, RedshiftQuery inherits it, DuckDBQuery repeats it
            "({{ args[0] }} + '{{ interval }} {{ date_part }}'::interval)",
            [
                "(CURRENT_DATE() + '7200000 MILLISECOND'::interval)",
                "(CURRENT_DATE() + '14 DAY'::interval)",
                "(CURRENT_DATE() + '24 MONTH'::interval)",
            ],
        ),
        (
            // SnowflakeQuery, MssqlQuery, RedshiftQuery
            "DATEADD({{ date_part }}, {{ interval }}, {{ args[0] }})",
            [
                "DATEADD(MILLISECOND, 7200000, CURRENT_DATE())",
                "DATEADD(DAY, 14, CURRENT_DATE())",
                "DATEADD(MONTH, 24, CURRENT_DATE())",
            ],
        ),
        (
            // MysqlQuery: MySQL has no MILLISECOND unit, so those become microseconds
            "DATE_ADD({{ args[0] }}, INTERVAL {% if date_part == \"MILLISECOND\" %}\
             {{ interval }}000 MICROSECOND{% else %}{{ interval }} {{ date_part }}{% endif %})",
            [
                "DATE_ADD(CURRENT_DATE(), INTERVAL 7200000000 MICROSECOND)",
                "DATE_ADD(CURRENT_DATE(), INTERVAL 14 DAY)",
                "DATE_ADD(CURRENT_DATE(), INTERVAL 24 MONTH)",
            ],
        ),
        (
            // ClickHouseQuery, DatabricksQuery
            "({{ args[0] }} + INTERVAL {{ interval }} {{ date_part }})",
            [
                "(CURRENT_DATE() + INTERVAL 7200000 MILLISECOND)",
                "(CURRENT_DATE() + INTERVAL 14 DAY)",
                "(CURRENT_DATE() + INTERVAL 24 MONTH)",
            ],
        ),
        (
            // PrestodbQuery, TrinoQuery and AthenaQuery inherit it
            "DATE_ADD('{{ date_part }}', {{ interval }}, {{ args[0] }})",
            [
                "DATE_ADD('MILLISECOND', 7200000, CURRENT_DATE())",
                "DATE_ADD('DAY', 14, CURRENT_DATE())",
                "DATE_ADD('MONTH', 24, CURRENT_DATE())",
            ],
        ),
    ];

    for (template, expected) in dialects {
        for (unit, expected) in ["hour", "week", "year"].iter().zip(expected) {
            // A filter over a per-group aggregate cannot become a Cube filter, so the
            // whole expression has to be rendered by the template
            let sql = convert_select_to_query_plan_customized(
                format!(
                    r#"
                    WITH first_orders AS (
                        SELECT customer_gender, MIN(order_date) AS first_order_at
                        FROM KibanaSampleDataEcommerce
                        GROUP BY 1
                    )
                    SELECT COUNT(DISTINCT customer_gender) AS customers
                    FROM first_orders
                    WHERE first_order_at > DATEADD('{unit}', 2, CURRENT_DATE())
                    "#
                ),
                DatabaseProtocol::PostgreSQL,
                vec![("functions/DATE_ADD".to_string(), template.to_string())],
            )
            .await
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql;

            assert!(
                sql.contains(expected),
                "`{}` renders as `{}` with template `{}`, got: {}",
                unit,
                expected,
                template,
                sql
            );
        }
    }
}

/// Sub-day units are reported as a millisecond count inside an `IntervalDayTime`, which
/// keeps days and milliseconds in separate halves of an i64 and reads them back
/// separately. A negative offset used to decode as a mixed interval and fail the query,
/// and a count past the 31 bit half used to wrap silently to a different amount of time,
/// so both signs and the range boundary are covered here. Whole days are carried into the
/// other half, which is what keeps ordinary spans past that boundary expressible. The
/// encoding is the same for every dialect, so one template stands in for all of them.
#[tokio::test]
async fn test_wrapper_date_add_negative_and_out_of_range_intervals() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = TestContext::with_custom_templates(
        DatabaseProtocol::PostgreSQL,
        vec![(
            "functions/DATE_ADD".to_string(),
            "DATEADD({{ date_part }}, {{ interval }}, {{ args[0] }})".to_string(),
        )],
    )
    .await;

    let cases = [
        ("hour", "-2", Some("DATEADD(MILLISECOND, -7200000, ")),
        ("minute", "-30", Some("DATEADD(MILLISECOND, -1800000, ")),
        ("second", "-90", Some("DATEADD(MILLISECOND, -90000, ")),
        ("day", "-2", Some("DATEADD(DAY, -2, ")),
        ("week", "-2", Some("DATEADD(DAY, -14, ")),
        ("month", "-12", Some("DATEADD(MONTH, -12, ")),
        ("year", "-1", Some("DATEADD(MONTH, -12, ")),
        // The last span the millisecond half can hold on its own, and the first one past
        // it, which is day aligned and so is carried into the other half
        ("hour", "596", Some("DATEADD(MILLISECOND, 2145600000, ")),
        ("hour", "720", Some("DATEADD(DAY, 30, ")),
        ("hour", "-720", Some("DATEADD(DAY, -30, ")),
        ("minute", "43200", Some("DATEADD(DAY, 30, ")),
        // Neither day aligned nor small enough to count in milliseconds. The rewrite is
        // skipped, which leaves the `dateadd` stub to report `NotImplemented` at
        // execution rather than answering with a different date
        ("hour", "597", None),
        ("hour", "1000000", None),
    ];

    for (unit, amount, expected) in cases {
        let logical_plan = context
            .convert_sql_to_cube_query(&format!(
                r#"
                WITH first_orders AS (
                    SELECT customer_gender, MIN(order_date) AS first_order_at
                    FROM KibanaSampleDataEcommerce
                    GROUP BY 1
                )
                SELECT COUNT(DISTINCT customer_gender) AS customers
                FROM first_orders
                WHERE first_order_at > DATEADD('{unit}', {amount}, CURRENT_DATE())
                "#
            ))
            .await
            .unwrap_or_else(|error| panic!("`{}` by {} should compile: {}", unit, amount, error))
            .as_logical_plan();

        let Some(expected) = expected else {
            assert!(
                logical_plan.find_filter().is_some(),
                "`{}` by {} is not rewritten: {:?}",
                unit,
                amount,
                logical_plan
            );
            continue;
        };

        let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
        assert!(
            sql.contains(expected),
            "`{}` by {} renders as `{}`, got: {}",
            unit,
            amount,
            expected,
            sql
        );
    }
}

/// A Cube query is capped at the maximum row limit when the user does not limit it, so
/// sorting, filtering or joining its result in DataFusion would read an arbitrary slice
/// of the population. Such a query has to be pushed down in full.
const LIMITLESS_POST_PROCESSING_QUERY: &str = r#"
    WITH first_orders AS (
        SELECT customer_gender, MIN(order_date) AS first_order_at
        FROM KibanaSampleDataEcommerce
        GROUP BY 1
    )
    SELECT COUNT(DISTINCT customer_gender) AS customers
    FROM first_orders
    WHERE first_order_at >= '2024-01-01'::timestamp
"#;

/// The same shape, with a filter the data source has no template for (`ROUND`), so the
/// filter cannot leave DataFusion and the truncated read is unavoidable.
const UNPUSHABLE_LIMITLESS_POST_PROCESSING_QUERY: &str = r#"
    WITH first_orders AS (
        SELECT customer_gender, MIN(taxful_total_price) AS cheapest
        FROM KibanaSampleDataEcommerce
        GROUP BY 1
    )
    SELECT COUNT(DISTINCT customer_gender) AS customers
    FROM first_orders
    WHERE ROUND(cheapest) > 10
"#;

#[tokio::test]
async fn test_wrapper_limitless_post_processing_pushed_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        LIMITLESS_POST_PROCESSING_QUERY.to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(
        logical_plan.find_filter().is_none(),
        "no filter is left to post processing: {:?}",
        logical_plan
    );

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("COUNT(DISTINCT"),
        "outer aggregate is pushed down: {}",
        sql
    );
    assert!(
        sql.contains(r#"WHERE ("first_orders"."first_order_at" >= "#),
        "outer filter is pushed down against the aggregate of the inner query: {}",
        sql
    );
}

#[tokio::test]
async fn test_wrapper_limitless_post_processing_allowed_by_default() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Without the flag the query still runs, and still reads a truncated result
    let query_plan = convert_select_to_query_plan(
        UNPUSHABLE_LIMITLESS_POST_PROCESSING_QUERY.to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(
        logical_plan.find_filter().is_some(),
        "filter is left to post processing: {:?}",
        logical_plan
    );
}

#[tokio::test]
async fn test_wrapper_limitless_post_processing_fails_when_enabled() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let mut config = ConfigObjImpl::default();
    config.fail_on_limitless_post_processing = true;
    let context = TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;

    // A query that can be pushed down in full is unaffected
    context
        .convert_sql_to_cube_query(LIMITLESS_POST_PROCESSING_QUERY)
        .await
        .expect("fully pushed down query should compile");

    let error = context
        .convert_sql_to_cube_query(UNPUSHABLE_LIMITLESS_POST_PROCESSING_QUERY)
        .await
        .expect_err("query with unavoidable post processing should fail");
    assert!(
        error
            .to_string()
            .contains("CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING"),
        "unexpected error: {}",
        error
    );
}

#[tokio::test]
async fn test_wrapper_limitless_post_processing_ignored_in_stream_mode() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Streaming reads every row rather than capping the query, so post processing over it
    // is correct and there is nothing to prefer pushing down or to fail on
    let mut config = ConfigObjImpl::default();
    config.stream_mode = true;
    config.fail_on_limitless_post_processing = true;
    let context = TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;

    let logical_plan = context
        .convert_sql_to_cube_query(UNPUSHABLE_LIMITLESS_POST_PROCESSING_QUERY)
        .await
        .expect("stream mode should not fail on post processing")
        .as_logical_plan();
    assert!(
        logical_plan.find_filter().is_some(),
        "filter is left to post processing: {:?}",
        logical_plan
    );

    // And a query that the penalty would have reshaped keeps the plan it has without it
    let logical_plan = context
        .convert_sql_to_cube_query(
            "SELECT -taxful_total_price AS neg FROM KibanaSampleDataEcommerce GROUP BY 1 ORDER BY 1 DESC",
        )
        .await
        .expect("stream mode should not fail on post processing")
        .as_logical_plan();
    assert_eq!(
        logical_plan.find_cube_scan().request,
        V1LoadRequestQuery {
            measures: Some(vec![]),
            dimensions: Some(vec![
                "KibanaSampleDataEcommerce.taxful_total_price".to_string()
            ]),
            segments: Some(vec![]),
            order: Some(vec![]),
            ..Default::default()
        }
    );
}

/// A limit bounds the rows of the query it sits on, not of a query beside it. Summing
/// limits and limitless scans over the whole plan would let the limited query here stand in
/// for the unlimited one, and the union would read a truncated half without saying so.
///
/// The two queries read different data sources, so the union cannot be pushed down and is
/// left to post processing, which is what makes the pairing observable at all.
#[tokio::test]
async fn test_wrapper_limitless_post_processing_sibling_without_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let mut config = ConfigObjImpl::default();
    config.fail_on_limitless_post_processing = true;
    let meta = get_test_tenant_ctx_with_cube_data_sources(vec![("Logs", "other")]);
    let session =
        get_test_session_with_config(DatabaseProtocol::PostgreSQL, Arc::new(config), meta.clone())
            .await;

    let error = convert_sql_to_cube_query(
        &"(SELECT customer_gender AS g FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10) \
          UNION ALL \
          (SELECT content AS g FROM Logs GROUP BY 1)"
            .to_string(),
        meta,
        session,
    )
    .await
    .expect_err("union with an unlimited query should fail");
    assert!(
        error
            .to_string()
            .contains("CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING"),
        "unexpected error: {}",
        error
    );
}

/// A limit only bounds the query while it is at or below the row cap. Anything above is
/// clamped back down to the cap before the request is sent, so it truncates exactly like
/// no limit at all - and a large defensive limit is a shape BI tools emit routinely.
#[tokio::test]
async fn test_wrapper_limitless_post_processing_limit_above_row_cap() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Matches `non_streaming_query_max_row_limit` for the default config under test
    let max_row_limit = ConfigObjImpl::default().non_streaming_query_max_row_limit as i64;

    for (limit, bounded) in [
        (10, true),
        (max_row_limit, true),
        (max_row_limit + 1, false),
        (max_row_limit * 20, false),
    ] {
        let mut config = ConfigObjImpl::default();
        config.fail_on_limitless_post_processing = true;
        let context =
            TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;

        // `ROUND` has no template here, so the filter cannot leave post processing
        let result = context
            .convert_sql_to_cube_query(&format!(
                "SELECT COUNT(*) \
                 FROM ( \
                     SELECT customer_gender AS gender, MIN(taxful_total_price) AS cheapest \
                     FROM KibanaSampleDataEcommerce \
                     GROUP BY 1 \
                     LIMIT {limit} \
                 ) first_orders \
                 WHERE ROUND(cheapest) > 10"
            ))
            .await;

        if bounded {
            result.unwrap_or_else(|error| {
                panic!(
                    "LIMIT {} is within the row cap and should compile: {}",
                    limit, error
                )
            });
        } else {
            let error = result.err().unwrap_or_else(|| {
                panic!("LIMIT {} is clamped to the row cap and should fail", limit)
            });
            assert!(
                error
                    .to_string()
                    .contains("CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING"),
                "unexpected error for LIMIT {}: {}",
                limit,
                error
            );
        }
    }
}

/// An `Aggregate` over an ungrouped scan is priced by `ungrouped_aggregates` rather than
/// by `limitless_post_processing`, so extraction already accounts for it. The rows it
/// reads are still raw and capped, though, so the operator who turned the check on to be
/// told about truncated results has to hear about this one too.
#[tokio::test]
async fn test_wrapper_limitless_post_processing_ungrouped_aggregate() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // The day of quarter grouping cannot be pushed down, so the aggregate stays in post
    // processing over an ungrouped scan, and nothing above it drops or reorders rows
    let query = r#"
        SELECT
            CAST("inner_query"."order_date" AS date)
                - CAST("inner_query"."quarter_start" AS date)
                + 1 AS "day_of_quarter",
            MEASURE("inner_query"."sumPrice") AS "revenue"
        FROM (
            SELECT
                "ta_1"."order_date" AS "order_date",
                CAST(
                    EXTRACT(YEAR FROM "ta_1"."order_date") || '-'
                    || EXTRACT(MONTH FROM "ta_1"."order_date") || '-01'
                AS DATE)
                + (((MOD(CAST((EXTRACT(MONTH FROM "ta_1"."order_date") - 1)
                      AS numeric), 3) + 1) - 1) * -1)
                  * INTERVAL '1 month'
                AS "quarter_start",
                CASE WHEN "ta_1"."customer_gender" = 'female'
                     THEN "ta_1"."sumPrice" END AS "sumPrice"
            FROM "db"."public"."KibanaSampleDataEcommerce" AS "ta_1"
        ) "inner_query"
        GROUP BY 1
    "#;

    // Without the check the query still runs, reading a capped slice of raw rows
    let logical_plan =
        convert_select_to_query_plan(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .as_logical_plan();
    let request = logical_plan.find_cube_scan().request;
    assert_eq!(request.ungrouped, Some(true));
    assert_eq!(request.limit, None);

    let mut config = ConfigObjImpl::default();
    config.fail_on_limitless_post_processing = true;
    let context = TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;
    let error = context
        .convert_sql_to_cube_query(query)
        .await
        .expect_err("aggregate over an unlimited ungrouped scan should fail");
    assert!(
        error
            .to_string()
            .contains("CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING"),
        "unexpected error: {}",
        error
    );
}

/// A `UNION` of two `SELECT DISTINCT`s over different cubes, the shape a BI user writes to
/// list the values of a dimension across two views.
///
/// It used to be planned as a `DISTINCT` over a `UNION` of two ungrouped scans, both of them
/// truncated to the row cap before the deduplication ever saw them, so values missing from
/// the answer went missing silently. Both queries reach the same data source, so the whole
/// set operation is pushed down to it instead.
#[tokio::test]
async fn test_wrapper_limitless_post_processing_union_of_distinct_selects() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query = "SELECT DISTINCT 'Medical Claims (MX)' AS table_type, customer_gender AS market \
                 FROM KibanaSampleDataEcommerce \
                 UNION \
                 SELECT DISTINCT 'Pharmacy Claims (RX)' AS table_type, content AS market \
                 FROM Logs";

    let mut config = ConfigObjImpl::default();
    config.fail_on_limitless_post_processing = true;
    let context = TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;

    let logical_plan = context
        .convert_sql_to_cube_query(query)
        .await
        .expect("union of two queries to the same data source should compile")
        .as_logical_plan();

    // Nothing is left above the pushed down query
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("UNION"), "union is pushed down: {}", sql);
    assert!(
        logical_plan
            .find_cube_scans()
            .iter()
            .all(|scan| { scan.request.ungrouped == Some(true) && scan.request.limit.is_none() }),
        "the queries themselves stay unlimited, inside the pushed down SQL: {:?}",
        logical_plan
    );
}

/// The queries of a `UNION` reach the same data source, so the data source can evaluate the
/// whole set operation and nothing is left for DataFusion to do on top of two truncated
/// halves.
#[tokio::test]
async fn test_wrapper_union_all_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT 'MX' AS table_type, customer_gender AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("UNION ALL"), "union is pushed down: {}", sql);
    assert!(
        sql.contains("KibanaSampleDataEcommerce.customer_gender") && sql.contains("Logs.content"),
        "both queries are in the pushed down SQL: {}",
        sql
    );
    // The row cap lands on the result of the whole set operation, not on either query
    assert!(
        sql.trim_end().ends_with(&format!(
            "LIMIT {}",
            ConfigObjImpl::default().non_streaming_query_max_row_limit
        )),
        "the row cap bounds the union: {}",
        sql
    );
}

/// A plain `UNION` drops duplicates, which the data source does as part of the same set
/// operation: it is `UNION ALL` with `ALL` left off, not a separate deduplication.
#[tokio::test]
async fn test_wrapper_union_distinct_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT DISTINCT 'MX' AS table_type, customer_gender AS market \
         FROM KibanaSampleDataEcommerce \
         UNION \
         SELECT DISTINCT 'RX' AS table_type, content AS market FROM Logs"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("UNION") && !sql.contains("UNION ALL"),
        "distinct union is pushed down as UNION: {}",
        sql
    );
}

/// The queries of a `UNION` are a list, not a pair
#[tokio::test]
async fn test_wrapper_union_three_queries_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT 'MX' AS table_type, customer_gender AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'DX' AS table_type, notes AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert_eq!(
        sql.matches("UNION ALL").count(),
        2,
        "all three queries are pushed down: {}",
        sql
    );
}

/// A pushed down union is a query like any other, so a projection and a filter above it are
/// pushed into a select that reads from it.
#[tokio::test]
async fn test_wrapper_union_filter_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT market FROM ( \
           SELECT 'MX' AS table_type, customer_gender AS market \
           FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
           UNION ALL \
           SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2 \
         ) markets WHERE market = 'female'"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(
        logical_plan.find_filter().is_none(),
        "no filter is left to post processing: {:?}",
        logical_plan
    );
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("UNION ALL"), "union is pushed down: {}", sql);
    assert!(
        sql.contains("WHERE"),
        "the filter reads from the pushed down union: {}",
        sql
    );
}

/// A set operation is evaluated by one data source, so queries that reach two of them cannot
/// be pushed down and the union stays in DataFusion.
#[tokio::test]
async fn test_wrapper_union_different_data_sources_not_pushed_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_cube_data_sources(vec![("Logs", "other")]);
    let session = get_test_session_with_config(
        DatabaseProtocol::PostgreSQL,
        Arc::new(ConfigObjImpl::default()),
        meta.clone(),
    )
    .await;

    let logical_plan = convert_sql_to_cube_query(
        &"SELECT 'MX' AS table_type, customer_gender AS market \
          FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
          UNION ALL \
          SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2"
            .to_string(),
        meta,
        session,
    )
    .await
    .expect("union of two data sources should compile")
    .as_logical_plan();

    assert_eq!(
        logical_plan.find_cube_scans().len(),
        2,
        "every query keeps its own scan: {:?}",
        logical_plan
    );
    assert!(
        matches!(logical_plan, LogicalPlan::Union(_)),
        "the union is left to post processing: {:?}",
        logical_plan
    );
}

/// `EXPLAIN` names the data source each pushed-down query runs in, on the line that
/// introduces its SQL
#[tokio::test]
async fn test_wrapper_explain_names_data_source_of_each_scan() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_cube_data_sources(vec![("Logs", "other")]);
    let session = get_test_session_with_config(
        DatabaseProtocol::PostgreSQL,
        Arc::new(ConfigObjImpl::default()),
        meta.clone(),
    )
    .await;

    let query_plan = convert_sql_to_cube_query(
        // `ROW_NUMBER` makes each query push down, to its own data source
        &"SELECT customer_gender AS market, ROW_NUMBER() OVER (ORDER BY customer_gender) AS rn \
          FROM (SELECT customer_gender FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10) a \
          UNION ALL \
          SELECT content AS market, ROW_NUMBER() OVER (ORDER BY content) AS rn \
          FROM (SELECT content FROM Logs GROUP BY 1 LIMIT 10) b"
            .to_string(),
        meta,
        session,
    )
    .await
    .expect("union of two data sources should compile");

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    let lines = plan.lines().collect::<Vec<_>>();
    for (data_source, cube) in [("default", "KibanaSampleDataEcommerce"), ("other", "Logs")] {
        let prefix = format!(
            r#"CubeScanExecutionPlan, SQL: {{"dataSource":"{data_source}","external":false,"preAggregations":[]}}"#
        );
        let scans = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| line.trim_start() == prefix)
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        assert_eq!(
            scans.len(),
            1,
            "one scan runs in {}:\n{}",
            data_source,
            plan
        );
        // The scan's SQL runs until the next scan
        let sql = lines[scans[0] + 1..]
            .iter()
            .take_while(|line| !line.contains("CubeScanExecutionPlan"))
            .copied()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            sql.contains(&format!("\"{cube}.")),
            "the SQL under the {} line reads {}:\n{}",
            data_source,
            cube,
            plan
        );
    }
}

/// A data source with no union template cannot render a set operation. The rule has to
/// know that before the plan is chosen, because SQL generation has no way back to post
/// processing.
#[tokio::test]
async fn test_wrapper_union_without_template_not_pushed_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let logical_plan = convert_select_to_query_plan_customized(
        "SELECT 'MX' AS table_type, customer_gender AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
        // An empty template removes it from this data source
        vec![("statements/union".to_string(), "".to_string())],
    )
    .await
    .as_logical_plan();

    assert!(
        matches!(logical_plan, LogicalPlan::Union(_)),
        "the union is left to post processing: {:?}",
        logical_plan
    );
}

/// A union left to post processing keeps every one of its queries. `UnionInputs` is a flat
/// list, so the converter reads it back with `match_list_node_ids!` rather than by walking
/// cons cells — this pins that round trip at more than two queries, where the two shapes
/// differ.
#[tokio::test]
async fn test_wrapper_union_three_queries_not_pushed_down_keeps_every_query() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let logical_plan = convert_select_to_query_plan_customized(
        "SELECT 'MX' AS table_type, customer_gender AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2 \
         UNION ALL \
         SELECT 'DX' AS table_type, notes AS market \
         FROM KibanaSampleDataEcommerce GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
        // An empty template removes it from this data source
        vec![("statements/union".to_string(), "".to_string())],
    )
    .await
    .as_logical_plan();

    let LogicalPlan::Union(union) = &logical_plan else {
        panic!("the union is left to post processing: {:?}", logical_plan);
    };
    assert_eq!(
        union.inputs.len(),
        3,
        "one input per query: {:?}",
        logical_plan
    );
    // The list is written and read back positionally, so identity and order are what the
    // flat conversion put at risk: a reader that reversed it, or yielded one query twice,
    // would still leave three of everything. Order is not cosmetic for a union — the output
    // column names come from the first query, and `WrappedUnionNode` renders it specially.
    assert_eq!(
        logical_plan
            .find_cube_scans()
            .iter()
            .map(|scan| member_expression_sql(&scan.request.dimensions))
            .collect::<Vec<_>>(),
        vec![
            vec!["KibanaSampleDataEcommerce.customer_gender".to_string()],
            vec!["Logs.content".to_string()],
            vec!["KibanaSampleDataEcommerce.notes".to_string()],
        ],
        "every query survives the round trip, in order: {:?}",
        logical_plan
    );
}

/// A `Sort` directly above a union is not pushed down yet: the select it would be pushed
/// into projects nothing, and a query without a projection is not SQL. The union itself is
/// still pushed down, and the sort of its truncated result is still post processing that
/// `CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING` reports.
#[tokio::test]
async fn test_wrapper_union_sort_left_to_post_processing() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query = "SELECT 'MX' AS table_type, customer_gender AS market \
                 FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
                 UNION ALL \
                 SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2 \
                 ORDER BY 1, 2";

    let logical_plan =
        convert_select_to_query_plan(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .as_logical_plan();
    assert!(
        matches!(logical_plan, LogicalPlan::Sort(_)),
        "the sort is left to post processing: {:?}",
        logical_plan
    );
    let sql = logical_plan
        .find_cube_scan_wrapped_sql_deep()
        .wrapped_sql
        .sql;
    assert!(sql.contains("UNION ALL"), "union is pushed down: {}", sql);

    let mut config = ConfigObjImpl::default();
    config.fail_on_limitless_post_processing = true;
    let context = TestContext::with_config(DatabaseProtocol::PostgreSQL, Arc::new(config)).await;
    let error = context
        .convert_sql_to_cube_query(query)
        .await
        .expect_err("sorting a truncated union should fail");
    assert!(
        error
            .to_string()
            .contains("CUBESQL_FAIL_ON_LIMITLESS_POST_PROCESSING"),
        "unexpected error: {}",
        error
    );
}

/// A limit on one query of a union bounds that query, and the row cap bounds the result of
/// the whole set operation. Both end up in the pushed down SQL, so neither query is read
/// through the other's limit.
#[tokio::test]
async fn test_wrapper_union_limited_query_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let logical_plan = convert_select_to_query_plan(
        "(SELECT customer_gender AS g FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10) \
         UNION ALL \
         (SELECT content AS g FROM Logs GROUP BY 1)"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .as_logical_plan();

    let limits = logical_plan
        .find_cube_scans()
        .into_iter()
        .map(|scan| scan.request.limit)
        .collect::<Vec<_>>();
    assert_eq!(
        limits,
        vec![Some(10), None],
        "the limit stays with the query it was written on"
    );

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("UNION ALL"), "union is pushed down: {}", sql);
    assert!(
        sql.trim_end().ends_with(&format!(
            "LIMIT {}",
            ConfigObjImpl::default().non_streaming_query_max_row_limit
        )),
        "the row cap bounds the union: {}",
        sql
    );
}

/// A pushed down union is a query the rest of the wrapper can build on: joining against one
/// reads it as a subquery of the Cube query, rather than leaving the union to DataFusion.
#[tokio::test]
async fn test_wrapper_union_in_join_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let sql = convert_select_to_query_plan(
        "SELECT k.customer_gender, u.market \
         FROM KibanaSampleDataEcommerce k \
         JOIN ( \
           SELECT 'MX' AS table_type, customer_gender AS market \
           FROM KibanaSampleDataEcommerce GROUP BY 1, 2 \
           UNION ALL \
           SELECT 'RX' AS table_type, content AS market FROM Logs GROUP BY 1, 2 \
         ) u ON k.customer_gender = u.market \
         GROUP BY 1, 2"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .as_logical_plan()
    .find_cube_scan_wrapped_sql()
    .wrapped_sql
    .sql;

    // The union has to be in the SQL as the join's subquery, not merely somewhere in it:
    // a union that lost its join, or a join that lost its union, would both be wrong
    assert!(
        sql.contains("UNION ALL"),
        "the union is pushed down: {}",
        sql
    );
    assert!(
        sql.contains("subqueryJoins"),
        "the union is read as the join's subquery: {}",
        sql
    );
    assert!(
        sql.contains("KibanaSampleDataEcommerce.customer_gender") && sql.contains("Logs.content"),
        "both queries of the union are in the pushed down SQL: {}",
        sql
    );
}

/// A window function is looked up as `functions/<NAME>` like any other function, so a
/// built-in without a template is never pushed down - and because the window sits under
/// everything else in the query, that leaves the whole plan above it to post processing.
/// `LAG` and `LEAD` were once the only built-ins with a template, which left a query as
/// ordinary as `ROW_NUMBER() OVER (...)` reading a row-capped scan.
#[tokio::test]
async fn test_wrapper_built_in_window_functions() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (call, expected) in [
        ("ROW_NUMBER()", "ROW_NUMBER()"),
        ("RANK()", "RANK()"),
        ("DENSE_RANK()", "DENSE_RANK()"),
        ("PERCENT_RANK()", "PERCENT_RANK()"),
        ("CUME_DIST()", "CUME_DIST()"),
        // NTILE is left out - see test_wrapper_ntile_does_not_plan, which pins why and
        // goes red when it can be added back here as ("NTILE(4)", "NTILE(4)")
        ("FIRST_VALUE(notes)", "FIRST_VALUE("),
        ("LAST_VALUE(notes)", "LAST_VALUE("),
        ("NTH_VALUE(notes, 2)", "NTH_VALUE("),
        ("LAG(notes)", "LAG("),
        ("LEAD(notes)", "LEAD("),
    ] {
        let query_plan = convert_select_to_query_plan(
            format!(
                r#"
                SELECT
                    customer_gender,
                    {call} OVER (
                        PARTITION BY customer_gender
                        ORDER BY notes
                    ) AS w
                FROM (
                    SELECT customer_gender, notes
                    FROM KibanaSampleDataEcommerce
                    GROUP BY 1, 2
                ) t
                "#
            ),
            DatabaseProtocol::PostgreSQL,
        )
        .await;

        let logical_plan = query_plan.as_logical_plan();
        let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
        assert!(
            sql.contains(expected),
            "{} is not pushed down, generated SQL: {}",
            call,
            sql
        );
    }
}

/// The reported shape: a CTE that sequences rows with `LAG` and `ROW_NUMBER`, a second CTE
/// deriving values from them, and an aggregation over the result. Without a `ROW_NUMBER`
/// template the window blocked the push down of everything above it, and the final
/// aggregate ran in DataFusion over the capped rows of a raw scan.
#[tokio::test]
async fn test_wrapper_window_sequenced_cte_aggregation() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH sequenced AS (
            SELECT
                customer_gender,
                notes,
                CAST(order_date AS DATE) AS order_date,
                CAST(taxful_total_price AS DECIMAL(18,2)) AS price,
                LAG(CAST(order_date AS DATE)) OVER (
                    PARTITION BY customer_gender
                    ORDER BY CAST(order_date AS DATE), notes
                ) AS prev_order_date,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_gender
                    ORDER BY CAST(order_date AS DATE), notes
                ) AS order_seq
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender = 'female'
        ),
        gaps AS (
            SELECT
                *,
                DATEDIFF('day', prev_order_date, order_date) AS days_since,
                CASE
                    WHEN prev_order_date IS NULL THEN '1. first'
                    WHEN DATEDIFF('day', prev_order_date, order_date) > 180 THEN '3. gap'
                    ELSE '2. continuous'
                END AS category
            FROM sequenced
        )
        SELECT
            customer_gender,
            category,
            COUNT(DISTINCT notes) AS notes_count,
            ROUND(AVG(days_since), 2) AS avg_gap,
            SUM(price) AS total_price
        FROM gaps
        GROUP BY customer_gender, category
        ORDER BY customer_gender, notes_count DESC
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    // The whole query reaches the data source: nothing is left above the wrapper
    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan
        .find_cube_scan_wrapped_sql_deep()
        .wrapped_sql
        .sql;
    for expected in [
        "ROW_NUMBER() OVER",
        "LAG(",
        "DATEDIFF(",
        "COUNT(DISTINCT",
        "GROUP BY",
        "ORDER BY",
    ] {
        assert!(
            sql.contains(expected),
            "no {} in generated SQL: {}",
            expected,
            sql
        );
    }

    // Only the projection renaming the pushed down columns is left on top of the wrapper:
    // nothing that would read the row-capped result of an unlimited query
    let plan = format!("{:?}", logical_plan);
    for unexpected in ["WindowAggr:", "Aggregate:", "Sort:", "Filter:"] {
        assert!(
            !plan.contains(unexpected),
            "{} left in plan: {}",
            unexpected,
            plan
        );
    }
}

/// A window column is referred to by the name DataFusion derived for the window expression,
/// so the wrapped select has to keep that name when it takes the window over. Flattening a
/// qualified column inside the expression renames it - `LAG(ta_3.ca_1) OVER (...)` becomes
/// `LAG(ca_1) OVER (...)` - and a filter above is then left pointing at a field that is not
/// in the schema, which fails the whole plan rather than falling back to post processing.
#[tokio::test]
async fn test_wrapper_filter_on_window_over_grouped_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH
        "qt_0" AS (
            SELECT
                "ta_1".content "ca_1",
                DATE_TRUNC('month', "ta_2".order_date) "ca_2",
                CASE WHEN sum("ta_2"."sumPrice") IS NOT NULL THEN sum("ta_2"."sumPrice") ELSE 0 END "ca_3"
            FROM KibanaSampleDataEcommerce "ta_2"
            JOIN Logs "ta_1" ON "ta_2".__cubeJoinField = "ta_1".__cubeJoinField
            GROUP BY "ca_1", "ca_2"
        ),
        "qt_1" AS (
            SELECT
                LAG("ta_3"."ca_1") OVER (
                    PARTITION BY DATE_TRUNC('month', "ta_3"."ca_2")
                    ORDER BY DATE_TRUNC('month', "ta_3"."ca_2"), "ta_3"."ca_1"
                ) "ca_4",
                DATE_TRUNC('month', "ta_3"."ca_2") "ca_5",
                "ta_3"."ca_1" "ca_6"
            FROM "qt_0" "ta_3"
            GROUP BY "ca_5", "ca_6"
        )
        SELECT "ta_4"."ca_5" "ca_7", "ta_4"."ca_6" "ca_8"
        FROM "qt_1" "ta_4"
        WHERE "ta_4"."ca_4" <= 'x'
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert!(sql.contains("LAG("), "generated SQL: {}", sql);
}

/// A window over a grouped query must not be sent to Cube as a member expression: Cube would
/// inline the GROUP BY dimension SQL into `OVER`, and BigQuery rejects the bare column there as
/// neither grouped nor aggregated. It is computed over the aliases of the grouped query instead.
#[tokio::test]
async fn test_wrapper_window_over_grouped_measure() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            DATE_TRUNC('quarter', order_date) AS q,
            MEASURE(count),
            SUM(MEASURE(count)) OVER (
                ORDER BY DATE_TRUNC('quarter', order_date)
                ROWS UNBOUNDED PRECEDING
            ) AS running_total
        FROM KibanaSampleDataEcommerce
        GROUP BY 1
        ORDER BY 1
        LIMIT 5000
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let wrapped_sql = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
    assert_eq!(
        wrapped_sql.request.measures,
        Some(vec!["KibanaSampleDataEcommerce.count".to_string()])
    );
    let sql = wrapped_sql.wrapped_sql.sql;
    assert!(
        sql.contains(r#"OVER (ORDER BY "KibanaSampleDataEcommerce"."datetrunc_utf8__" ASC"#),
        "generated SQL: {}",
        sql
    );
}

/// An aggregate can take more than one argument. `APPROX_PERCENTILE_CONT(expr, 0.5)` is the
/// only way to get a median out of a dialect without an exact percentile aggregate - Presto,
/// Trino and Athena among them - and it is also what DataFusion rewrites `APPROX_MEDIAN(expr)`
/// into, so leaving multi-argument aggregates unpushable left those dialects with no median
/// at all.
#[tokio::test]
async fn test_wrapper_multi_arg_aggregate_function() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Not a base template: only dialects with an approximate percentile define it
    let approx_percentile = vec![(
        "functions/APPROXPERCENTILECONT".to_string(),
        "APPROX_PERCENTILE({{ args_concat }})".to_string(),
    )];

    for call in [
        "APPROX_PERCENTILE_CONT(taxful_total_price, 0.5)",
        "APPROX_MEDIAN(taxful_total_price)",
    ] {
        let query_plan = convert_select_to_query_plan_customized(
            format!("SELECT customer_gender, {call} FROM KibanaSampleDataEcommerce GROUP BY 1"),
            DatabaseProtocol::PostgreSQL,
            approx_percentile.clone(),
        )
        .await;

        assert_eq!(
            member_expression_sql(
                &query_plan
                    .as_logical_plan()
                    .find_cube_scan_wrapped_sql()
                    .request
                    .measures
            ),
            vec!["APPROX_PERCENTILE(${KibanaSampleDataEcommerce.taxful_total_price}, 0.5)"],
            "{} is not pushed down",
            call
        );
    }
}

/// DataFusion names the variance and standard deviation aggregates `VARIANCE`, `VARIANCEPOP`,
/// `STDDEV` and `STDDEVPOP`, while dialects define them as `VAR_SAMP`, `VAR_POP`,
/// `STDDEV_SAMP` and `STDDEV_POP`.
#[tokio::test]
async fn test_wrapper_variance_and_stddev_aggregate_functions() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let templates = ["VAR_SAMP", "VAR_POP", "STDDEV_SAMP", "STDDEV_POP"]
        .iter()
        .map(|name| {
            (
                format!("functions/{name}"),
                format!("{name}({{{{ args_concat }}}})"),
            )
        })
        .collect::<Vec<_>>();

    for (call, expected) in [
        ("VAR_SAMP(taxful_total_price)", "VAR_SAMP"),
        ("VAR_POP(taxful_total_price)", "VAR_POP"),
        ("STDDEV(taxful_total_price)", "STDDEV_SAMP"),
        ("STDDEV_POP(taxful_total_price)", "STDDEV_POP"),
    ] {
        let query_plan = convert_select_to_query_plan_customized(
            format!("SELECT customer_gender, {call} FROM KibanaSampleDataEcommerce GROUP BY 1"),
            DatabaseProtocol::PostgreSQL,
            templates.clone(),
        )
        .await;

        assert_eq!(
            member_expression_sql(
                &query_plan
                    .as_logical_plan()
                    .find_cube_scan_wrapped_sql()
                    .request
                    .measures
            ),
            vec![format!(
                "{expected}(${{KibanaSampleDataEcommerce.taxful_total_price}})"
            )],
            "{} is not pushed down",
            call
        );
    }
}

/// NTILE is the one built-in window function that cannot be pushed down. DataFusion types
/// its argument `Exact([UInt64])` and will not coerce the `Int64` an integer literal plans
/// as, so `NTILE(4)` fails the whole query before rewriting ever sees it. Its SQL template
/// is correct, so the fix belongs in the fork's signature rather than in a cast bolted onto
/// the statement - CORE-831.
///
/// When this test starts failing, that fix has landed: delete it and add
/// `("NTILE(4)", "NTILE(4)")` to the case list in `test_wrapper_built_in_window_functions`.
///
/// One other thing can turn it red. `Exact([UInt64])` is the `Debug` rendering of a
/// `TypeSignature`, not a stable string, so a DataFusion bump that reformats the coercion
/// error fails this assertion while NTILE still does not plan. The error text says which
/// happened: if it no longer mentions a coercion at all, the signature was relaxed and the
/// case can move back; if it still refuses the argument in different words, only the
/// assertion needs updating.
#[tokio::test]
async fn test_wrapper_ntile_does_not_plan() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let error = convert_sql_to_cube_query(
        &r#"
        SELECT customer_gender, NTILE(4) OVER (ORDER BY notes) AS w
        FROM (
            SELECT customer_gender, notes
            FROM KibanaSampleDataEcommerce
            GROUP BY 1, 2
        ) t
        "#
        .to_string(),
        get_test_tenant_ctx(),
        get_test_session(DatabaseProtocol::PostgreSQL, get_test_tenant_ctx()).await,
    )
    .await
    .expect_err("NTILE should not plan until CORE-831 lands");

    assert!(
        error.to_string().contains("Exact([UInt64])"),
        "unexpected error: {}",
        error
    );
}

/// The two functions disagree about a third argument - DataFusion's weighted variant is
/// `approx_percentile_cont_with_weight(x, w, percentile)` while Presto reads
/// `approx_percentile(x, w, percentage)` - so a template rendering every argument would
/// mis-map one against the other. It cannot: `APPROXPERCENTILECONT` is two arguments here
/// and a third is rejected before rewriting, and the weighted variant is a different
/// function with a template name of its own, which no dialect defines.
#[tokio::test]
async fn test_wrapper_approx_percentile_cont_is_binary() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let error = convert_sql_to_cube_query(
        &"SELECT customer_gender, APPROX_PERCENTILE_CONT(taxful_total_price, 0.5, 100) FROM KibanaSampleDataEcommerce GROUP BY 1".to_string(),
        get_test_tenant_ctx(),
        get_test_session(DatabaseProtocol::PostgreSQL, get_test_tenant_ctx()).await,
    )
    .await
    .expect_err("a third argument should not plan");

    assert!(
        error
            .to_string()
            .contains("does not accept 3 function arguments"),
        "unexpected error: {}",
        error
    );
}

/// A dialect without the template does not get the aggregate. It does not fall back either:
/// nothing rewrites the expression, and an approximate percentile over a dimension is not a
/// Cube measure, so the query ends up with no plan at all. That hard failure - rather than
/// post processing - is what a user on such a dialect hits, so pin the error it fails with
/// instead of accepting any failure at all.
#[tokio::test]
async fn test_wrapper_multi_arg_aggregate_function_without_template() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let error = convert_sql_to_cube_query(
        &"SELECT customer_gender, APPROX_PERCENTILE_CONT(taxful_total_price, 0.5) FROM KibanaSampleDataEcommerce GROUP BY 1".to_string(),
        get_test_tenant_ctx(),
        get_test_session(DatabaseProtocol::PostgreSQL, get_test_tenant_ctx()).await,
    )
    .await
    .expect_err("aggregate without a template should not be pushed down");

    assert!(
        error.to_string().contains("Can't detect Cube query"),
        "unexpected error: {}",
        error
    );
}

/// A pivot with subtotals on both axes: a four-way union of
/// aggregations, one per grouping set, each filtered before and after aggregating and
/// projected with literals, under a grouping, sort and limit that read the union. Every
/// query has several pushed down forms, and a union that spelled out every combination of
/// them would blow past the node limit of the rewrite before rules on top of the union even
/// start multiplying it.
#[tokio::test]
async fn test_wrapper_union_of_many_form_queries_stays_within_node_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query = |gender: bool, note: bool| {
        let group_by = match (gender, note) {
            (true, true) => "GROUP BY 1, 2",
            (true, false) | (false, true) => "GROUP BY 1",
            (false, false) => "",
        };
        format!(
            "SELECT {gender_expr} AS market, {note_expr} AS note, \
             {gender_total} AS is_market_total, {note_total} AS is_note_total, s AS total \
             FROM (\
               SELECT {gender_col}{note_col}SUM(sumPrice) AS s FROM KibanaSampleDataEcommerce \
               WHERE order_date >= '2024-01-01' {group_by}\
             ) q WHERE s IS NOT NULL",
            gender_expr = if gender {
                "customer_gender"
            } else {
                "CAST(NULL AS TEXT)"
            },
            note_expr = if note { "notes" } else { "CAST(NULL AS TEXT)" },
            gender_total = if gender { "FALSE" } else { "TRUE" },
            note_total = if note { "FALSE" } else { "TRUE" },
            gender_col = if gender { "customer_gender, " } else { "" },
            note_col = if note { "notes, " } else { "" },
        )
    };
    let sql = format!(
        "SELECT note, is_note_total FROM ({} UNION ALL {} UNION ALL {} UNION ALL {}) core \
         GROUP BY 1, 2 ORDER BY 2, 1 LIMIT 102",
        query(true, true),
        query(true, false),
        query(false, true),
        query(false, false),
    );

    let sql = convert_select_to_query_plan(sql, DatabaseProtocol::PostgreSQL)
        .await
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;

    assert_eq!(
        sql.matches("UNION ALL").count(),
        3,
        "all four queries are pushed down in one union: {}",
        sql
    );
    // Each query keeps its own grouping: the subtotal queries stand in a NULL for the
    // column they roll up, two for each column and none twice over
    assert_eq!(
        sql.matches("CAST(NULL AS STRING) \"market\"").count(),
        2,
        "two queries roll up the market: {}",
        sql
    );
    assert_eq!(
        sql.matches("CAST(NULL AS STRING) \"note\"").count(),
        2,
        "two queries roll up the note: {}",
        sql
    );
    // Each query keeps both of its filters: the one before aggregating and the one after
    assert_eq!(
        sql.matches("afterOrOnDate").count(),
        4,
        "every query filters by date before aggregating: {}",
        sql
    );
    assert_eq!(
        sql.matches("\"operator\": \"set\"").count(),
        4,
        "every query drops empty totals after aggregating: {}",
        sql
    );
    assert!(
        sql.contains("GROUP BY 1, 2") && sql.contains("LIMIT 102"),
        "the grouping and limit above the union are pushed down with it: {}",
        sql
    );
}

/// A view can include cubes from different data sources. Until a rewrite narrows a scan over
/// it to the members a query references, the scan names every member of the view and their
/// data sources conflict. That used to deny SQL pushdown to every query over such a view,
/// even one that reads a single data source. A filtered measure, the shape a DAX `CALCULATE`
/// with a column filter produces, has no plan without pushdown, so it has to keep it.
#[tokio::test]
async fn test_wrapper_filtered_measure_over_multi_data_source_view() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let query_plan = convert_sql_to_cube_query(
        &"SELECT SUM(CASE WHEN customer_gender = 'female' THEN sumPrice END) AS filtered \
          FROM MultiSourceView"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a query over one data source of the view should compile");

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let measures = request
        .measures
        .expect("the filtered measure is pushed to Cube");
    assert_eq!(measures.len(), 1, "unexpected measures: {:?}", measures);
    let measure: serde_json::Value = serde_json::from_str(&measures[0]).unwrap();
    assert_eq!(measure["expr"]["type"], "PatchMeasure", "{}", measures[0]);
    assert_eq!(
        measure["expr"]["sourceMeasure"], "MultiSourceView.sumPrice",
        "{}",
        measures[0]
    );
    assert_eq!(
        measure["expr"]["addFilters"].as_array().map(Vec::len),
        Some(1),
        "{}",
        measures[0]
    );
}

/// The view's data sources are visited in a stable order, and every other test here reads the
/// first one. A query over the second one alone pins that it gets its own context too, and
/// that the filtered measure resolves to its own member.
#[tokio::test]
async fn test_wrapper_filtered_measure_over_multi_data_source_view_second_source() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let query_plan = convert_sql_to_cube_query(
        &"SELECT COUNT(DISTINCT CASE WHEN content = 'error' THEN agentCount END) AS filtered \
          FROM MultiSourceView"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a query over the view's second data source should compile");

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let measures = request
        .measures
        .expect("the filtered measure is pushed to Cube");
    assert_eq!(measures.len(), 1, "unexpected measures: {:?}", measures);
    let measure: serde_json::Value = serde_json::from_str(&measures[0]).unwrap();
    assert_eq!(measure["expr"]["type"], "PatchMeasure", "{}", measures[0]);
    assert_eq!(
        measure["expr"]["sourceMeasure"], "MultiSourceView.agentCount",
        "{}",
        measures[0]
    );
    assert_eq!(
        measure["expr"]["addFilters"].as_array().map(Vec::len),
        Some(1),
        "{}",
        measures[0]
    );
}

/// The same view read across both of its data sources has no single data source to run on.
/// Each data source has its own wrapper context and only takes members of its own, so no
/// pushed down form of the query completes, and it is refused like any other query without
/// a plan.
#[tokio::test]
async fn test_wrapper_multi_data_source_view_across_data_sources_fails() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let error = convert_sql_to_cube_query(
        &"SELECT SUM(CASE WHEN content = 'error' THEN sumPrice END) AS filtered \
          FROM MultiSourceView"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect_err("a query across two data sources should not compile");

    assert!(
        error.to_string().contains("Can't detect Cube query"),
        "unexpected error: {}",
        error
    );
}

/// Plain members over a view spanning data sources need no pushdown, and keep going to Cube
/// as a regular scan.
#[tokio::test]
async fn test_wrapper_multi_data_source_view_plain_query_not_wrapped() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let logical_plan = convert_sql_to_cube_query(
        &"SELECT customer_gender, SUM(sumPrice) AS total FROM MultiSourceView GROUP BY 1"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a plain query over the view should compile")
    .as_logical_plan();

    let root_is_plain_scan = match &logical_plan {
        LogicalPlan::Extension(Extension { node }) => {
            node.as_any().downcast_ref::<CubeScanNode>().is_some()
        }
        _ => false,
    };
    assert!(
        root_is_plain_scan,
        "plain members should not need SQL pushdown: {:?}",
        logical_plan
    );
}

/// A wrapper context over a view spanning data sources is bound to the data source of the
/// members the query references, and a template it cannot render keeps the expression in
/// post processing. A window function is a shape the cost model always prefers to push down.
#[tokio::test]
async fn test_wrapper_multi_data_source_view_missing_template_stays_post_processed() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let no_window_function = vec![("expressions/window_function".to_string(), "".to_string())];
    let meta = get_test_tenant_ctx_with_multi_data_source_view_and_templates(vec![
        ("default", no_window_function.clone()),
        ("other", no_window_function),
    ]);
    let logical_plan = convert_sql_to_cube_query(
        &"SELECT g, ROW_NUMBER() OVER (ORDER BY g) AS rn \
          FROM (SELECT customer_gender AS g, SUM(sumPrice) AS s FROM MultiSourceView GROUP BY 1) q"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a window function without a template should compile through post processing")
    .as_logical_plan();

    assert!(
        matches!(logical_plan, LogicalPlan::Projection(_)),
        "the window function is left to post processing: {:?}",
        logical_plan
    );
}

/// The wrapper context of a query over a view spanning data sources is bound to the data
/// source of the members it references, so a template check is exact: the window function
/// here lands on `default`, which can render it, and only `other` cannot.
#[tokio::test]
async fn test_wrapper_multi_data_source_view_template_missing_in_other_source_pushes_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view_and_templates(vec![(
        "other",
        vec![("expressions/window_function".to_string(), "".to_string())],
    )]);
    let logical_plan = convert_sql_to_cube_query(
        &"SELECT f, ROW_NUMBER() OVER (ORDER BY f) AS rn \
          FROM (SELECT SUM(CASE WHEN customer_gender = 'female' THEN sumPrice END) AS f \
                FROM MultiSourceView) q"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a window function over a filtered measure should compile")
    .as_logical_plan();

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("OVER"),
        "the window function is pushed down to the data source that renders it: {}",
        sql
    );
}

/// Queries over a view spanning data sources are each bound to the data source of the members
/// they reference. Two of them on the same data source push down as one set operation.
#[tokio::test]
async fn test_wrapper_union_over_multi_data_source_view_same_source_pushed_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let logical_plan = convert_sql_to_cube_query(
        &"SELECT SUM(CASE WHEN customer_gender = 'female' THEN sumPrice END) AS f \
          FROM MultiSourceView \
          UNION ALL \
          SELECT SUM(CASE WHEN customer_gender = 'male' THEN sumPrice END) AS f \
          FROM MultiSourceView"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a union over the view should compile")
    .as_logical_plan();

    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("UNION ALL"),
        "the union is pushed down: {}",
        sql
    );
}

/// Two queries over the same view bound to different data sources cannot be rendered by one
/// of them, so the union stays in post processing.
#[tokio::test]
async fn test_wrapper_union_over_multi_data_source_view_across_sources_not_pushed_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let meta = get_test_tenant_ctx_with_multi_data_source_view();
    let logical_plan = convert_sql_to_cube_query(
        &"SELECT SUM(CASE WHEN customer_gender = 'female' THEN sumPrice END) AS f \
          FROM MultiSourceView \
          UNION ALL \
          SELECT COUNT(DISTINCT CASE WHEN content = 'error' THEN agentCount END) AS f \
          FROM MultiSourceView"
            .to_string(),
        meta.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
    )
    .await
    .expect("a union across the view's data sources should compile")
    .as_logical_plan();

    assert!(
        matches!(logical_plan, LogicalPlan::Union(_)),
        "the union is left to post processing: {:?}",
        logical_plan
    );
    assert_eq!(
        logical_plan.find_cube_scans().len(),
        2,
        "every query keeps its own scan: {:?}",
        logical_plan
    );
}

/// A query grouping members from both data sources of the view has no pushed down form, but
/// Cube can still serve it as a plain scan (a rollup join pre-aggregation, for one). Shapes
/// the cost model likes to push down, a window function or a limit with an ordering
/// expression, must keep that plain scan under post processing rather than pick a pushed
/// down form that SQL generation cannot render.
#[tokio::test]
async fn test_wrapper_multi_data_source_view_cross_source_query_stays_plain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for sql in [
        "SELECT g, c, ROW_NUMBER() OVER (ORDER BY g) AS rn \
         FROM (SELECT customer_gender AS g, content AS c, SUM(sumPrice) AS s \
               FROM MultiSourceView GROUP BY 1, 2) q",
        "SELECT customer_gender, content, SUM(sumPrice) AS s FROM MultiSourceView \
         GROUP BY 1, 2 ORDER BY LOWER(content) LIMIT 5",
    ] {
        let meta = get_test_tenant_ctx_with_multi_data_source_view();
        let logical_plan = convert_sql_to_cube_query(
            &sql.to_string(),
            meta.clone(),
            get_test_session(DatabaseProtocol::PostgreSQL, meta).await,
        )
        .await
        .expect("a query across the view's data sources should compile as a plain scan")
        .as_logical_plan();

        let cube_scan = logical_plan.find_cube_scan();
        assert_eq!(
            cube_scan.request.dimensions.as_deref().map(<[String]>::len),
            Some(2),
            "both dimensions go to Cube in one plain scan: {:?}",
            logical_plan
        );
    }
}

/// A pushed to Cube select keeps the named segments and member filters its scan consumed,
/// and a `CURRENT_DATE - INTERVAL` bound there folds to a member filter.
#[tokio::test]
async fn test_wrapper_push_to_cube_keeps_scan_segments_and_filters() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // MAX over a dimension needs an ad-hoc measure, so the select is pushed to Cube
    let logical_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            AVG(avgPrice) AS avg_price,
            MAX(order_date) AS last_order
        FROM KibanaSampleDataEcommerce
        WHERE is_female AND order_date >= CURRENT_DATE - INTERVAL '28 days'
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .as_logical_plan();

    let request = logical_plan.find_cube_scan_wrapped_sql().request;
    assert_eq!(
        member_expression_sql(&request.measures),
        [
            "${KibanaSampleDataEcommerce.avgPrice}",
            "MAX(${KibanaSampleDataEcommerce.order_date})",
        ]
    );
    assert_eq!(
        request.segments,
        Some(vec!["KibanaSampleDataEcommerce.is_female".to_string()])
    );
    let filters = request.filters.unwrap();
    assert_eq!(filters.len(), 1, "filters: {:?}", filters);
    assert_eq!(
        filters[0].member.as_deref(),
        Some("KibanaSampleDataEcommerce.order_date")
    );
    assert_eq!(filters[0].operator.as_deref(), Some("afterOrOnDate"));
}

#[tokio::test]
async fn test_wrapper_binary_expr_timestamp_computed_date_bound() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // The window function forces the SQL push down. In a WHERE the `DATE - INTERVAL` bound would
    // fold into a CubeScan filter, so it is tested in a grouped CASE that stays SQL.
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender AS step,
            CASE WHEN KibanaSampleDataEcommerce.order_date >= CURRENT_DATE - INTERVAL '28 days' THEN 1 ELSE 0 END AS recent,
            MEASURE(count) AS total_conversions,
            ROW_NUMBER() OVER (ORDER BY customer_gender) AS step_order
        FROM KibanaSampleDataEcommerce
        GROUP BY 1, 2
        ORDER BY customer_gender
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    println!("Generated SQL: {sql}");

    assert!(
        sql.contains(
            "${KibanaSampleDataEcommerce.order_date} >= CAST((CURRENT_DATE() - INTERVAL '28 DAY') AS TIMESTAMP)"
        ),
        "expected the DATE arithmetic explicitly casted to TIMESTAMP, got: {}",
        sql
    );
}

#[tokio::test]
async fn test_wrapper_binary_expr_date_side_computed_date_bound() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // A DATE tested side is casted up to the TIMESTAMP the bound is typed as.
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender AS step,
            CASE WHEN CAST(KibanaSampleDataEcommerce.order_date AS DATE) >= CURRENT_DATE - INTERVAL '28 days' THEN 1 ELSE 0 END AS recent,
            MEASURE(count) AS total_conversions,
            ROW_NUMBER() OVER (ORDER BY customer_gender) AS step_order
        FROM KibanaSampleDataEcommerce
        GROUP BY 1, 2
        ORDER BY customer_gender
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    println!("Generated SQL: {sql}");

    assert!(
        sql.contains(
            "CAST(CAST(${KibanaSampleDataEcommerce.order_date} AS DATE) AS TIMESTAMP) >= CAST((CURRENT_DATE() - INTERVAL '28 DAY') AS TIMESTAMP)"
        ),
        "expected both sides explicitly casted to TIMESTAMP, got: {}",
        sql
    );
}

#[tokio::test]
async fn test_wrapper_binary_expr_computed_date_bound_bigquery_templates() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // BigQuery-shaped templates: `CURRENT_DATE - INTERVAL 28 DAY` is a DATETIME there, and
    // `CAST(... AS TIMESTAMP)` is a valid DATETIME to TIMESTAMP conversion.
    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender AS step,
            CASE WHEN KibanaSampleDataEcommerce.order_date >= CURRENT_DATE - INTERVAL '28 days' THEN 1 ELSE 0 END AS recent,
            MEASURE(count) AS total_conversions,
            ROW_NUMBER() OVER (ORDER BY customer_gender) AS step_order
        FROM KibanaSampleDataEcommerce
        GROUP BY 1, 2
        ORDER BY customer_gender
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![
            (
                "functions/CURRENTDATE".to_string(),
                "CURRENT_DATE".to_string(),
            ),
            (
                "expressions/binary".to_string(),
                "{% if op == '%' %}MOD({{ left }}, {{ right }}){% else %}({{ left }} {{ op }} {{ right }}){% endif %}".to_string(),
            ),
            (
                "expressions/interval".to_string(),
                "INTERVAL {{ interval }}".to_string(),
            ),
            (
                "expressions/timestamp_literal".to_string(),
                "TIMESTAMP('{{ value }}')".to_string(),
            ),
        ],
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    println!("Generated SQL: {sql}");

    assert!(
        sql.contains(
            "${KibanaSampleDataEcommerce.order_date} >= CAST((CURRENT_DATE - INTERVAL 28 DAY) AS TIMESTAMP)"
        ),
        "expected BigQuery DATE arithmetic explicitly casted to TIMESTAMP, got: {}",
        sql
    );
}

#[tokio::test]
async fn test_binary_expr_computed_date_bound_cube_scan_filter() {
    init_testing_logger();

    // Without a shape that needs the SQL push down, the explicit cast over the constant
    // `DATE - INTERVAL` bound still folds to a literal and becomes a CubeScan date filter.
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender,
            MEASURE(count)
        FROM KibanaSampleDataEcommerce
        WHERE KibanaSampleDataEcommerce.order_date >= CURRENT_DATE - INTERVAL '28 days'
        GROUP BY customer_gender
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(
        logical_plan.try_expect_root_cube_scan().is_some(),
        "expected a plain CubeScan, got: {:?}",
        logical_plan
    );
    let filters = logical_plan.find_cube_scan().request.filters.unwrap();
    assert_eq!(filters.len(), 1, "filters: {:?}", filters);
    assert_eq!(
        filters[0].member.as_deref(),
        Some("KibanaSampleDataEcommerce.order_date")
    );
    assert_eq!(filters[0].operator.as_deref(), Some("afterOrOnDate"));
    // Midnight 28 days before the plan-time (UTC) date. The test may straddle midnight, so
    // the previous day is accepted too.
    let values = filters[0].values.clone().unwrap();
    let today = chrono::Utc::now().date_naive();
    let expected = [today, today - chrono::Duration::days(1)]
        .iter()
        .map(|day| {
            (*day - chrono::Duration::days(28))
                .format("%Y-%m-%dT00:00:00.000Z")
                .to_string()
        })
        .collect::<Vec<_>>();
    assert!(
        values.len() == 1 && expected.contains(&values[0]),
        "expected one of {:?}, got: {:?}",
        expected,
        values
    );
}

#[tokio::test]
async fn test_wrapper_cast_without_template_folds_to_cube_scan_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Without a cast template the explicit cast cannot be pushed down; the bound folds to a
    // CubeScan date filter instead.
    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"
        SELECT
            customer_gender AS step,
            MEASURE(count) AS total_conversions,
            ROW_NUMBER() OVER (ORDER BY customer_gender) AS step_order
        FROM KibanaSampleDataEcommerce
        WHERE KibanaSampleDataEcommerce.order_date >= CURRENT_DATE - INTERVAL '28 days'
        GROUP BY customer_gender
        ORDER BY customer_gender
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![("expressions/cast".to_string(), "".to_string())],
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    println!("Generated SQL: {sql}");
    assert!(
        !sql.contains("CAST("),
        "no cast may reach the pushed down SQL without its template: {}",
        sql
    );
    let filters = logical_plan.find_cube_scan().request.filters.unwrap();
    assert_eq!(filters.len(), 1, "filters: {:?}", filters);
    assert_eq!(
        filters[0].member.as_deref(),
        Some("KibanaSampleDataEcommerce.order_date")
    );
    assert_eq!(filters[0].operator.as_deref(), Some("afterOrOnDate"));
}

#[tokio::test]
async fn boolean_context_wrapper_plans() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    use crate::compile::{
        test::{LogicalPlanTestUtils, TestContext},
        DatabaseProtocol,
    };
    let context = TestContext::with_custom_templates(
        DatabaseProtocol::PostgreSQL,
        crate::compile::test::mssql_boolean_templates(),
    )
    .await;
    for (query, fragment) in [
        ("SELECT COUNT(DISTINCT customer_gender) = 2 AS flag FROM KibanaSampleDataEcommerce", "CAST(CASE WHEN"),
        ("SELECT has_subscription IS NULL AS missing, MEASURE(count) FROM KibanaSampleDataEcommerce GROUP BY 1", "CAST(CASE WHEN"),
        ("SELECT customer_gender, SUM(CASE WHEN has_subscription = TRUE THEN 1 ELSE 0 END) FROM KibanaSampleDataEcommerce GROUP BY 1", "= CAST(1 AS BIT)"),
        ("SELECT customer_gender, SUM(CASE WHEN customer_gender IS NULL THEN 1 ELSE 0 END) FROM KibanaSampleDataEcommerce WHERE NOT (COALESCE(has_subscription, FALSE) = TRUE) GROUP BY 1", "= CAST(1 AS BIT)"),
        ("SELECT customer_gender, SUM(CASE WHEN customer_gender IS NULL THEN 1 ELSE 0 END) FROM KibanaSampleDataEcommerce WHERE COALESCE(has_subscription, TRUE) = CAST(0 AS BOOLEAN) GROUP BY 1", "CAST(0 AS BIT)"),
    ] {
        let plan = context.convert_sql_to_cube_query(query).await.unwrap().as_logical_plan();
        let sql = plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
        assert!(sql.contains(fragment), "{}: {}", query, sql);
        assert!(!sql.contains("TRUE") && !sql.contains("FALSE"), "{}", sql);
    }
}

#[tokio::test]
async fn boolean_context_segment_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    let context = TestContext::with_custom_templates(
        DatabaseProtocol::PostgreSQL,
        crate::compile::test::mssql_boolean_templates(),
    )
    .await;
    let fixture = crate::compile::test::mssql_boolean_fixture();
    for case in fixture["segmentCases"]
        .as_array()
        .unwrap()
        .iter()
        .chain(fixture["dimensionCases"].as_array().unwrap())
    {
        let plan = context
            .convert_sql_to_cube_query(case["query"].as_str().unwrap())
            .await
            .unwrap()
            .as_logical_plan();
        // The test transport embeds the schema-compiler request in its SQL response.
        let sql = plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
        let request: serde_json::Value =
            serde_json::from_str(&sql[sql.find('{').unwrap()..=sql.rfind('}').unwrap()]).unwrap();
        // A predicate Cube can serve as named segments or member filters goes there, not to SQL
        if !case["cubeSegments"].is_null() || !case["cubeFilters"].is_null() {
            let empty = serde_json::json!([]);
            let or_empty = |value: &serde_json::Value| {
                if value.is_null() {
                    empty.clone()
                } else {
                    value.clone()
                }
            };
            assert_eq!(
                (
                    or_empty(&request["query"]["segments"]),
                    or_empty(&request["query"]["filters"])
                ),
                (
                    or_empty(&case["cubeSegments"]),
                    or_empty(&case["cubeFilters"])
                ),
                "{}",
                case["query"]
            );
            continue;
        }
        let members = if case["predicate"].as_bool().unwrap() {
            "segments"
        } else {
            "measures"
        };
        let expressions = request["query"][members]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| {
                let member: serde_json::Value =
                    serde_json::from_str(member.as_str().unwrap()).unwrap();
                member["expr"]["sql"].clone()
            })
            .collect::<Vec<_>>();
        assert_eq!(expressions, vec![case["sql"].clone()], "{}", case["query"]);
    }
}

/// Filter, Sort or Aggregate above a limited CubeScan must stay above it: merging them into
/// the same Cube request would apply them before the limit and offset, not after.
fn assert_limited_scan_request(
    logical_plan: &LogicalPlan,
    order: Vec<Vec<&str>>,
    limit: Option<i32>,
    offset: Option<i32>,
) {
    let request = logical_plan.find_cube_scan().request;
    assert_eq!(
        request.order,
        Some(
            order
                .into_iter()
                .map(|o| o.into_iter().map(|s| s.to_string()).collect())
                .collect()
        )
    );
    assert_eq!(request.limit, limit);
    assert_eq!(request.offset, offset);
    assert_eq!(request.filters, None);
    assert_eq!(request.segments, Some(vec![]));
}

/// Returns the position of the outer WHERE when the filter ends up in the wrapped SQL.
fn assert_filter_above_limited_scan(
    logical_plan: &LogicalPlan,
    filter: &str,
    wrapped_filter: &str,
) -> Option<usize> {
    let plan = logical_plan.display_indent().to_string();
    if plan.contains(&format!("Filter: {filter}")) {
        assert_eq!(logical_plan.find_cube_scan().request.filters, None);
        return None;
    }
    let sql = logical_plan
        .find_cube_scan_wrapped_sql_deep()
        .wrapped_sql
        .sql;
    let where_pos = sql.find(&format!("WHERE ({wrapped_filter}"));
    assert!(
        where_pos.is_some(),
        "filter must stay above the limited scan, plan:\n{}\nsql:\n{}",
        plan,
        sql
    );
    where_pos
}

#[tokio::test]
async fn test_filter_over_limited_offset_scan() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, amount
        FROM (
            SELECT customer_gender, taxful_total_price AS amount
            FROM KibanaSampleDataEcommerce
            ORDER BY amount DESC
            LIMIT 10
            OFFSET 5
        ) t
        WHERE customer_gender = 'female'
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    println!("{}", logical_plan.display_indent());
    assert_limited_scan_request(
        &logical_plan,
        vec![vec!["KibanaSampleDataEcommerce.taxful_total_price", "desc"]],
        Some(10),
        Some(5),
    );
    assert_filter_above_limited_scan(
        &logical_plan,
        "#t.customer_gender = Utf8(\"female\")",
        "\"t\".\"customer_gender\" = $",
    );
}

#[tokio::test]
async fn test_filter_over_limited_grouped_scan() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, cnt
        FROM (
            SELECT customer_gender, COUNT(*) AS cnt
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
            ORDER BY cnt DESC
            LIMIT 10
        ) t
        WHERE customer_gender = 'female'
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    println!("{}", logical_plan.display_indent());
    assert_limited_scan_request(
        &logical_plan,
        vec![vec!["KibanaSampleDataEcommerce.count", "desc"]],
        Some(10),
        None,
    );
    assert_filter_above_limited_scan(
        &logical_plan,
        "#t.customer_gender = Utf8(\"female\")",
        "\"t\".\"customer_gender\" = $",
    );
}

#[tokio::test]
async fn test_filter_over_offset_scan() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, amount
        FROM (
            SELECT customer_gender, taxful_total_price AS amount
            FROM KibanaSampleDataEcommerce
            ORDER BY amount DESC
            OFFSET 5
        ) t
        WHERE customer_gender = 'female'
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    println!("{}", logical_plan.display_indent());
    assert_limited_scan_request(
        &logical_plan,
        vec![vec!["KibanaSampleDataEcommerce.taxful_total_price", "desc"]],
        None,
        Some(5),
    );
    assert_filter_above_limited_scan(
        &logical_plan,
        "#t.customer_gender = Utf8(\"female\")",
        "\"t\".\"customer_gender\" = $",
    );
}

#[tokio::test]
async fn test_filter_over_limited_wrapped_scan() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, amount
        FROM (
            SELECT customer_gender, taxful_total_price AS amount
            FROM KibanaSampleDataEcommerce
            WHERE LOWER(customer_gender) = 'x'
            ORDER BY amount DESC
            LIMIT 10
            OFFSET 5
        ) t
        WHERE customer_gender = 'female'
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let wrapped_sql = logical_plan.find_cube_scan_wrapped_sql_deep().wrapped_sql;
    println!("{}", wrapped_sql.sql);
    let where_pos = assert_filter_above_limited_scan(
        &logical_plan,
        "#t.customer_gender = Utf8(\"female\")",
        "\"t\".\"customer_gender\" = $2",
    )
    .expect("outer WHERE must stay above the limited request");
    let sql = &wrapped_sql.sql;
    let offset_pos = sql
        .find("\"offset\": 5")
        .expect("inner request must keep offset");
    assert!(sql.contains("\"limit\": 10"), "sql:\n{}", sql);
    assert!(offset_pos < where_pos, "sql:\n{}", sql);
    assert_eq!(
        wrapped_sql.values,
        vec![Some("x".to_string()), Some("female".to_string())]
    );
}

#[tokio::test]
async fn test_sort_over_limited_scan() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, amount
        FROM (
            SELECT customer_gender, taxful_total_price AS amount
            FROM KibanaSampleDataEcommerce
            ORDER BY amount DESC
            LIMIT 10
            OFFSET 5
        ) t
        ORDER BY customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    println!("{}", logical_plan.display_indent());
    assert_limited_scan_request(
        &logical_plan,
        vec![vec!["KibanaSampleDataEcommerce.taxful_total_price", "desc"]],
        Some(10),
        Some(5),
    );
    let plan = logical_plan.display_indent().to_string();
    assert!(
        plan.contains("Sort: #t.customer_gender ASC NULLS LAST"),
        "outer sort must stay above the limited scan, plan:\n{}",
        plan
    );
}

#[tokio::test]
async fn test_aggregate_over_limited_ungrouped_scan() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, SUM(amount)
        FROM (
            SELECT customer_gender, taxful_total_price AS amount
            FROM KibanaSampleDataEcommerce
            ORDER BY amount DESC
            LIMIT 10
            OFFSET 5
        ) t
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    println!("{}", logical_plan.display_indent());
    assert_limited_scan_request(
        &logical_plan,
        vec![vec!["KibanaSampleDataEcommerce.taxful_total_price", "desc"]],
        Some(10),
        Some(5),
    );
    let request = logical_plan.find_cube_scan().request;
    assert_eq!(request.measures, Some(vec![]));
    assert_eq!(
        request.dimensions,
        Some(vec![
            "KibanaSampleDataEcommerce.customer_gender".to_string(),
            "KibanaSampleDataEcommerce.taxful_total_price".to_string(),
        ])
    );
}

/// Pivot SQL from a query builder: several conditional aggregations over one
/// fan-out join must push down as a single grouped Cube query, not as an
/// ungrouped scan aggregated in memory.
#[tokio::test]
async fn test_wrapper_conditional_aggregation_over_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        SELECT k.customer_gender AS "gender",
               MAX(CASE WHEN l.content = 'PropA' THEN l.read END) AS "PropA",
               MAX(CASE WHEN l.content = 'PropB' THEN l.read END) AS "PropB"
        FROM KibanaSampleDataEcommerce k
        LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
        WHERE k.customer_gender = 'female'
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let request = logical_plan.find_cube_scan_wrapped_sql().request;
    assert_eq!(
        request.ungrouped, None,
        "query is grouped in Cube: {:?}",
        request
    );
    let measures = request.measures.unwrap_or_default();
    assert_eq!(
        measures.len(),
        2,
        "both conditional aggregations are pushed down as measures: {:?}",
        measures
    );
    assert!(
        measures
            .iter()
            .all(|measure| measure.contains("MAX(CASE WHEN")),
        "measures keep the conditional aggregation: {:?}",
        measures
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

/// The same pivot spread over CTEs joined together: the whole query, including the
/// join between the CTEs, must be pushed down into a single Cube query.
#[tokio::test]
async fn test_wrapper_conditional_aggregation_multi_cte() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH t_root AS (
            SELECT k.customer_gender AS "gender",
                   MAX(CASE WHEN l.content = 'PropA' THEN l.read END) AS "PropA"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            WHERE k.customer_gender = 'female'
            GROUP BY 1
        ),
        t_prop_b AS (
            SELECT k.customer_gender AS "__j_gender",
                   MAX(l.content) AS "PropB"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            WHERE l.content = 'PropB' AND k.customer_gender = 'female'
            GROUP BY 1
        )
        SELECT t_root."gender", t_root."PropA", t_prop_b."PropB"
        FROM t_root
        LEFT JOIN t_prop_b ON t_prop_b."__j_gender" = t_root."gender"
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains("MAX(CASE WHEN"),
        "conditional aggregation is pushed down:\n{}",
        sql
    );
    // The row-preserving CTE stays in `from`. Positions come from the CTE aliases, not the
    // first `LEFT JOIN`, which could be a join Cube renders inside either of them.
    let from_position = sql.find(r#") AS "t_root""#).expect(&sql);
    let join_position = sql
        .find(r#") AS "t_prop_b" ON ("t_root"."gender" = "t_prop_b"."j_gender")"#)
        .expect(&sql);
    assert!(
        from_position < join_position,
        "left CTE stays the from of the LEFT JOIN, right CTE is joined as a subquery on the \
         original condition:\n{}",
        sql
    );
    assert!(
        sql[from_position..join_position].contains("LEFT JOIN (SELECT"),
        "the second CTE is attached to the first one with a LEFT JOIN:\n{}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "the join between the CTEs is executed by the data source, not in memory:\n{}",
        plan
    );
}

/// A pivot query builder emits one CTE per property, all joined to the root CTE.
/// Every join in that chain must be pushed down, not just the first one.
#[tokio::test]
async fn test_wrapper_conditional_aggregation_multi_cte_chain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH t_root AS (
            SELECT k.customer_gender AS "gender",
                   MAX(CASE WHEN l.content = 'PropA' THEN l.read END) AS "PropA"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        ),
        t_prop_b AS (
            SELECT k.customer_gender AS "__j_b", MAX(l.content) AS "PropB"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            WHERE l.content = 'PropB'
            GROUP BY 1
        ),
        t_prop_c AS (
            SELECT k.customer_gender AS "__j_c", MAX(l.content) AS "PropC"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            WHERE l.content = 'PropC'
            GROUP BY 1
        )
        SELECT t_root."gender", t_root."PropA", t_prop_b."PropB", t_prop_c."PropC"
        FROM t_root
        LEFT JOIN t_prop_b ON t_prop_b."__j_b" = t_root."gender"
        LEFT JOIN t_prop_c ON t_prop_c."__j_c" = t_root."gender"
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    for joined in [
        r#"AS "t_prop_b" ON ("t_root"."gender" = "t_prop_b"."j_b")"#,
        r#"AS "t_prop_c" ON ("t_root"."gender" = "t_prop_c"."j_c")"#,
    ] {
        assert!(
            sql.contains(joined),
            "both CTE joins are pushed down, missing {}:\n{}",
            joined,
            sql
        );
    }

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "a chain of CTE joins becomes a single Cube query:\n{}",
        plan
    );
}

/// A join condition can reference a CTE joined earlier in the query, so pushed-down joins
/// must keep the order they had: a subquery can only be referenced after it is joined.
#[tokio::test]
async fn test_wrapper_grouped_join_chain_keeps_join_order() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH t_root AS (
            SELECT k.customer_gender AS "gender", MAX(l.content) AS "a"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        ),
        t_b AS (
            SELECT k.customer_gender AS "jb", MAX(l.content) AS "b"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        ),
        t_c AS (
            SELECT k.customer_gender AS "jc", MIN(l.content) AS "c"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        )
        SELECT t_root."gender", t_b."b", t_c."c"
        FROM t_root
        LEFT JOIN t_b ON t_b."jb" = t_root."gender"
        LEFT JOIN t_c ON t_c."jc" = t_b."b"
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    let joined_b = sql
        .find(r#") AS "t_b" ON ("t_root"."gender" = "t_b"."jb")"#)
        .expect(&sql);
    let joined_c = sql
        .find(r#") AS "t_c" ON ("t_b"."b" = "t_c"."jc")"#)
        .expect(&sql);
    assert!(
        joined_b < joined_c,
        "t_b is joined before the condition that references it:\n{}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "the whole chain is one Cube query:\n{}",
        plan
    );
}

/// A join of grouped subqueries is not unique on its join keys, so it must not become a Cube
/// subquery join: the query is either refused or joined outside Cube, never with numbers that
/// depend on how a measure is classified. Each query is pinned to the outcome it gets.
#[tokio::test]
async fn test_wrapper_grouped_join_is_not_used_as_cube_subquery_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (query, refused) in [
        // Ungrouped Cube query on the left: refused
        (
            r#"
        WITH m1 AS (
            SELECT customer_gender AS g, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        joined AS (
            SELECT m2.v AS k, m1.g AS g FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g
        )
        SELECT k.customer_gender, MEASURE(k.avgPrice) AS p
        FROM KibanaSampleDataEcommerce k
        LEFT JOIN joined ON joined.k = k.customer_gender
        GROUP BY 1
        "#,
            true,
        ),
        // Grouped Cube query on the left: joined as plain SQL
        (
            r#"
        WITH a AS (
            SELECT customer_gender AS g, MEASURE(sumPrice) AS p
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m1 AS (
            SELECT customer_gender AS g1, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        joined AS (
            SELECT m2.v AS k, m1.g1 AS g FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g1
        )
        SELECT a.g, a.p, joined.g FROM a LEFT JOIN joined ON joined.k = a.g
        "#,
            false,
        ),
    ] {
        let meta = crate::compile::test::get_test_tenant_ctx();
        let session =
            crate::compile::test::get_test_session(DatabaseProtocol::PostgreSQL, meta.clone())
                .await;
        let query_plan =
            crate::compile::test::convert_sql_to_cube_query(&query.to_string(), meta, session)
                .await;

        match (query_plan, refused) {
            (Err(error), true) => {
                assert!(
                    error.to_string().contains("Can't detect Cube query"),
                    "refused for an unrelated reason: {}",
                    error
                );
            }
            (Ok(query_plan), false) => {
                let physical_plan = query_plan.as_physical_plan().await.unwrap();
                let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
                assert!(
                    !plan.contains("subqueryJoins"),
                    "the join of subqueries was sent to Cube as a subquery join:\n{}",
                    plan
                );
            }
            (Err(error), false) => panic!("expected the query to plan, it was refused: {}", error),
            (Ok(_), true) => panic!("expected the query to be refused, it planned"),
        }
    }
}

/// Cube measures can not be computed over a pushed-down join: MEASURE() has to stay in a
/// DataFusion aggregate over the join, whose execution raises the explicit MEASURE error, rather
/// than be folded into a Cube query that would give it aggregation semantics it does not have.
#[tokio::test]
async fn test_wrapper_no_measure_over_grouped_join_chain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH t_root AS (
            SELECT k.customer_gender AS "g", MAX(l.content) AS "a"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        ),
        t_b AS (
            SELECT k.customer_gender AS "jb", MIN(l.content) AS "b"
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            GROUP BY 1
        )
        SELECT t_root."g", MEASURE(t_b."b") AS m
        FROM t_root
        LEFT JOIN t_b ON t_b."jb" = t_root."g"
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    assert!(
        logical_plan.try_expect_root_cube_scan().is_none(),
        "MEASURE() over a pushed-down join is not wrapped:\n{}",
        logical_plan.display_indent()
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    let aggregate = plan.find("aggr=[measure(t_b.b)]").expect(&plan);
    let scan = plan.find("CubeScanExecutionPlan").expect(&plan);
    assert!(
        aggregate < scan && plan.matches("CubeScanExecutionPlan").count() == 1,
        "MEASURE() is aggregated in DataFusion over the one pushed-down join:\n{}",
        plan
    );
}

/// A LIMIT between two joins belongs to the join below it. The second join must go on top of
/// the limited select, never into it, or it would join before the rows are picked.
#[tokio::test]
async fn test_wrapper_grouped_join_chain_keeps_limit_between_joins() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m3 AS (
            SELECT customer_gender AS g3, count(count) AS w
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        limited AS (
            SELECT m1.g AS g, m2.v AS v FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g LIMIT 5
        )
        SELECT limited.g, limited.v, m3.w
        FROM limited
        LEFT JOIN m3 ON m3.g3 = limited.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    let limit = sql.find("LIMIT 5").expect(&sql);
    let second_join = sql
        .find(r#"AS "m3" ON ("limited"."g" = "m3"."g3")"#)
        .expect(&sql);
    assert!(
        limit < second_join,
        "the second join is applied to the limited rows, not inside the limit:\n{}",
        sql
    );
}

/// Same column names on both sides of a pushed-down join must keep distinct aliases,
/// or the outer projection would read the same column twice.
#[tokio::test]
async fn test_wrapper_grouped_join_wrapped_left_duplicate_names() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, MAX(taxful_total_price) AS v
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g, MAX(minPrice) AS v
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        )
        SELECT COALESCE(m1.g, m2.g) AS g, m1.v AS v1, m2.v AS v2
        FROM m1
        LEFT JOIN m2 ON m1.g = m2.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains(r#") AS "m2" ON ("m1"."g" = "m2"."g")"#),
        "the two CTEs are joined, rather than merged into one query:\n{}",
        sql
    );
    // The select that joins them is itself aliased `m1`, so the level above reads both sides
    // off it - which only works because the right side's columns were given other names
    assert!(
        sql.contains(r#"COALESCE("m1"."g", "m1"."g_1")"#),
        "join sides keep distinct aliases:\n{}",
        sql
    );
    assert!(
        sql.contains(r#""m1"."v" "v1", "m1"."v_1" "v2""#),
        "same-named measures from both sides stay distinct:\n{}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

/// Projecting the joined side's columns before the from side's same-named ones must not
/// map the from side's columns to the joined side's aliases.
#[tokio::test]
async fn test_wrapper_grouped_join_joined_side_projected_first() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, MAX(taxful_total_price) AS v
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g, MAX(minPrice) AS v
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        )
        SELECT m2.g, m2.v, m1.g, m1.v
        FROM m1
        LEFT JOIN m2 ON m1.g = m2.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let wrapped = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
    let sql = &wrapped.wrapped_sql.sql;
    assert!(
        sql.contains(r#""m1"."g_1" "g_1", "m1"."v_1" "v_1", "m1"."g" "g", "m1"."v" "v""#),
        "each output column reads its own side under its own alias:\n{}",
        sql
    );
    assert_eq!(
        wrapped.member_fields,
        ["g_1", "v_1", "g", "v"]
            .iter()
            .map(|name| MemberField::regular(name.to_string()))
            .collect::<Vec<_>>(),
        "wrapped SQL:\n{}",
        sql
    );
}

/// A join select that is changed by anything - a projection, a window, the alias
/// of a CTE, an aggregation over a Cube subquery join - gets a select of its own on top, so the next join
/// nests over that one instead of being added to the join list. Both have to stay pushed down.
#[tokio::test]
async fn test_wrapper_grouped_join_over_changed_join_select() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for query in [
        // Grouped Cube query with a subquery join of its own
        r#"
        WITH a AS (
            SELECT k.customer_gender AS g, MEASURE(k.avgPrice) AS p
            FROM KibanaSampleDataEcommerce k
            LEFT JOIN (
                SELECT customer_gender AS g2, sum(sumPrice) AS s
                FROM KibanaSampleDataEcommerce GROUP BY 1
            ) sub ON sub.g2 = k.customer_gender
            GROUP BY 1
        ),
        b AS (
            SELECT customer_gender AS g3, count(count) AS c
            FROM KibanaSampleDataEcommerce GROUP BY 1
        )
        SELECT a.g, a.p, b.c FROM a LEFT JOIN b ON b.g3 = a.g
        "#,
        // Join CTE with a projection, joined to another grouped subquery
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m3 AS (
            SELECT customer_gender AS g3, count(count) AS w
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        j AS (SELECT m1.g AS g, m2.v AS v FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g)
        SELECT j.g, j.v, m3.w FROM j LEFT JOIN m3 ON m3.g3 = j.g
        "#,
        // Join CTE with a window function over the join
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m3 AS (
            SELECT customer_gender AS g3, count(count) AS w
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        j AS (
            SELECT m1.g AS g, m2.v AS v, ROW_NUMBER() OVER (ORDER BY m2.v) AS n
            FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g
        )
        SELECT j.g, j.n, m3.w FROM j LEFT JOIN m3 ON m3.g3 = j.g
        "#,
    ] {
        let query_plan =
            convert_select_to_query_plan(query.to_string(), DatabaseProtocol::PostgreSQL).await;
        let physical_plan = query_plan.as_physical_plan().await.unwrap();
        let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
        assert_eq!(
            plan.matches("CubeScanExecutionPlan").count(),
            1,
            "the join over a changed join select is pushed down, not run in memory:\n{}",
            plan
        );
    }
}

/// Every join type of a chain is kept, in order, in the one select the chain builds.
#[tokio::test]
async fn test_wrapper_grouped_join_chain_join_types() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (first, second) in [("INNER", "INNER"), ("LEFT", "RIGHT"), ("FULL", "FULL")] {
        let query_plan = convert_select_to_query_plan(
            format!(
                r#"
                WITH r AS (
                    SELECT customer_gender AS g, sum(sumPrice) AS s
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                ),
                b AS (
                    SELECT customer_gender AS gb, avg(avgPrice) AS v
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                ),
                c AS (
                    SELECT customer_gender AS gc, count(count) AS w
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                )
                SELECT r.g, b.v, c.w
                FROM r
                {first} JOIN b ON b.gb = r.g
                {second} JOIN c ON c.gc = r.g
                "#
            ),
            DatabaseProtocol::PostgreSQL,
        )
        .await;

        let sql = query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql;
        let joined_b = sql.find(&format!(r#"{first} JOIN (SELECT"#)).expect(&sql);
        let joined_b_on = sql.find(r#") AS "b" ON ("r"."g" = "b"."gb")"#).expect(&sql);
        let joined_c_on = sql.find(r#") AS "c" ON ("r"."g" = "c"."gc")"#).expect(&sql);
        assert!(
            joined_b < joined_b_on && joined_b_on < joined_c_on,
            "{first} JOIN b comes before {second} JOIN c:\n{}",
            sql
        );
        assert!(
            sql[joined_b_on..joined_c_on].contains(&format!("{second} JOIN (SELECT")),
            "c is joined with {second} JOIN:\n{}",
            sql
        );

        let physical_plan = query_plan.as_physical_plan().await.unwrap();
        let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
        assert_eq!(
            plan.matches("CubeScanExecutionPlan").count(),
            1,
            "{first}/{second} chain is one Cube query:\n{}",
            plan
        );
    }
}

/// A long chain of joins stays one flat select: the rewrite nests a select per join, and every
/// pass over the plan after it has to stay linear in that depth, or the chain runs out of stack
/// or time well before query builders stop adding properties.
#[tokio::test]
async fn test_wrapper_grouped_join_long_chain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let joined = 16;
    let mut ctes = vec![r#"t_root AS (
        SELECT customer_gender AS g, sum(sumPrice) AS s
        FROM KibanaSampleDataEcommerce GROUP BY 1
    )"#
    .to_string()];
    let mut projection = vec!["t_root.g".to_string()];
    let mut joins = vec![];
    for i in 0..joined {
        ctes.push(format!(
            r#"t_{i} AS (
                SELECT customer_gender AS j{i}, avg(avgPrice) AS p{i}
                FROM KibanaSampleDataEcommerce GROUP BY 1
            )"#
        ));
        projection.push(format!("t_{i}.p{i}"));
        joins.push(format!("LEFT JOIN t_{i} ON t_{i}.j{i} = t_root.g"));
    }
    let query_plan = convert_select_to_query_plan(
        format!(
            "WITH {} SELECT {} FROM t_root {}",
            ctes.join(", "),
            projection.join(", "),
            joins.join(" ")
        ),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    // Flat: a select per joined subquery plus a few around them, not one more per join
    assert!(
        sql.matches("SELECT").count() <= joined + 4,
        "the chain renders as one select joining every subquery:\n{}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "the whole chain is one Cube query:\n{}",
        plan
    );
}

/// A joined side that is itself a join of subqueries reaches SQL generation as a nested
/// wrapper holding a select with joins of its own. It is joined as plain SQL, never as a Cube
/// subquery join, which would assume it is unique on the join keys.
#[tokio::test]
async fn test_wrapper_grouped_join_of_two_joins() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g1, sum(sumPrice) AS s
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g2, avg(avgPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m3 AS (
            SELECT customer_gender AS g3, count(count) AS c
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m4 AS (
            SELECT customer_gender AS g4, max(maxPrice) AS x
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        l AS (SELECT m1.g1 AS g, m2.v AS v FROM m1 LEFT JOIN m2 ON m2.g2 = m1.g1),
        r AS (SELECT m3.g3 AS g, m4.x AS x FROM m3 LEFT JOIN m4 ON m4.g4 = m3.g3)
        SELECT l.g, l.v, r.x FROM l LEFT JOIN r ON r.g = l.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert_eq!(
        sql.matches(" JOIN ").count(),
        3,
        "both inner joins and the join between them are in the SQL:\n{}",
        sql
    );

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "the whole query is one Cube query:\n{}",
        plan
    );
    assert!(
        !plan.contains("subqueryJoins"),
        "the joined side is joined as plain SQL, not as a Cube subquery join:\n{}",
        plan
    );
}

/// A chain flattened into one select joins several subqueries with the same column names, so
/// every level needs an output name of its own, not just the first two.
#[tokio::test]
async fn test_wrapper_grouped_join_chain_duplicate_names() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (
            SELECT customer_gender AS g, MAX(taxful_total_price) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m2 AS (
            SELECT customer_gender AS g, MAX(minPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        ),
        m3 AS (
            SELECT customer_gender AS g, MAX(maxPrice) AS v
            FROM KibanaSampleDataEcommerce GROUP BY 1
        )
        SELECT m1.v AS v1, m2.v AS v2, m3.v AS v3
        FROM m1
        LEFT JOIN m2 ON m1.g = m2.g
        LEFT JOIN m3 ON m1.g = m3.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    for column in [
        r#""m1"."v" "v""#,
        r#""m2"."v" "v_1""#,
        r#""m3"."v" "v_2""#,
        r#"."v" "v1""#,
        r#"."v_1" "v2""#,
        r#"."v_2" "v3""#,
    ] {
        assert!(
            sql.contains(column),
            "each joined subquery keeps its own output name, missing {}:\n{}",
            column,
            sql
        );
    }

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert_eq!(
        plan.matches("CubeScanExecutionPlan").count(),
        1,
        "the whole chain is one Cube query:\n{}",
        plan
    );
}

/// A joined side that is a bare nested join, with no alias of its own, renders as one subquery
/// named after its first side; a condition on the second side reads through that name.
#[tokio::test]
async fn test_wrapper_grouped_join_with_nested_join_side() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (condition, rendered) in [
        ("m3.g3 = m1.g1", r#"AS "m2" ON ("m1"."g1" = "m2"."g3")"#),
        ("m2.g2 = m1.g1", r#"AS "m2" ON ("m1"."g1" = "m2"."g2")"#),
    ] {
        let query_plan = convert_select_to_query_plan(
            format!(
                r#"
                WITH m1 AS (
                    SELECT customer_gender AS g1, sum(sumPrice) AS s
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                ),
                m2 AS (
                    SELECT customer_gender AS g2, avg(avgPrice) AS v
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                ),
                m3 AS (
                    SELECT customer_gender AS g3, count(count) AS c
                    FROM KibanaSampleDataEcommerce GROUP BY 1
                )
                SELECT m1.g1, m2.v, m3.c
                FROM m1
                LEFT JOIN (m2 LEFT JOIN m3 ON m3.g3 = m2.g2) ON {condition}
                "#
            ),
            DatabaseProtocol::PostgreSQL,
        )
        .await;

        let sql = query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .wrapped_sql
            .sql;
        assert!(
            sql.contains(rendered),
            "the nested join side is joined under one name, missing {}:\n{}",
            rendered,
            sql
        );

        let physical_plan = query_plan.as_physical_plan().await.unwrap();
        let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
        assert_eq!(
            plan.matches("CubeScanExecutionPlan").count(),
            1,
            "the whole query is one Cube query:\n{}",
            plan
        );
        assert!(
            !plan.contains("subqueryJoins"),
            "the nested join side is joined as plain SQL:\n{}",
            plan
        );
    }
}

/// A filter that can't be turned into Cube filters keeps the ungrouped scan in its own
/// select, and `DISTINCT` wraps it into another one. The inner select must project only the
/// columns the outer one reads, not every member of the cube
#[tokio::test]
async fn test_wrapper_distinct_over_filter_prunes_inner_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT
            KibanaSampleDataEcommerce.customer_gender,
            KibanaSampleDataEcommerce.notes
        FROM KibanaSampleDataEcommerce
        WHERE (
            KibanaSampleDataEcommerce.customer_gender ILIKE '%fe%ma%'
            OR KibanaSampleDataEcommerce.notes ILIKE '%foo%'
        )
        AND KibanaSampleDataEcommerce.customer_gender IS NOT NULL
        ORDER BY 1
        LIMIT 100
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let sql = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
    assert!(sql.wrapped_sql.sql.contains("SELECT DISTINCT"));

    let request = sql.request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["expr", "sql"]);
    assert_eq!(
        dimensions,
        vec![
            json!("${KibanaSampleDataEcommerce.customer_gender}"),
            json!("${KibanaSampleDataEcommerce.notes}"),
        ]
    );
}

/// Columns the inner select sorts by must stay in its projection even when the outer
/// select does not read them: a push-to-Cube select finds its sort keys there
#[tokio::test]
async fn test_wrapper_distinct_over_filter_keeps_inner_sort_key() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT t.customer_gender
        FROM (
            SELECT customer_gender, notes
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender ILIKE '%fe%ma%'
            ORDER BY notes
            LIMIT 7
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["alias"]);
    assert_eq!(dimensions, vec![json!("customer_gender"), json!("notes")]);
    assert_eq!(
        request.order,
        Some(vec![vec!["notes".to_string(), "asc".to_string()]])
    );
    assert_eq!(request.limit, Some(7));
}

/// Pruning stops at a `DISTINCT` select: dropping its columns would change which rows it
/// considers duplicates. The select below it still gets pruned to what `DISTINCT` reads
#[tokio::test]
async fn test_wrapper_count_over_distinct_keeps_distinct_columns() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT customer_gender
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender ILIKE '%fe%ma%'
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let sql = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
    assert!(sql.wrapped_sql.sql.contains(
        r#"SELECT DISTINCT 
      "KibanaSampleDataEcommerce"."customer_gender" "customer_gender""#
    ));

    let request = sql.request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["alias"]);
    assert_eq!(dimensions, vec![json!("customer_gender")]);
}

/// When the outer select reads no columns at all, the inner select still has to project
/// something. It keeps a single dimension: a measure could pull in joins of its own
#[tokio::test]
async fn test_wrapper_constant_over_filter_keeps_single_dimension() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT 1 AS one
        FROM (
            SELECT *
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender ILIKE '%fe%ma%'
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["alias"]);
    assert_eq!(dimensions, vec![json!("id")]);
    assert_eq!(request.segments.map(|s| s.len()), Some(1));
    assert_eq!(request.limit, Some(10));
}

/// One field of every member in a load request, like `["alias"]` or `["expr", "sql"]`
fn member_fields(members: Option<Vec<String>>, path: &[&str]) -> Vec<serde_json::Value> {
    members
        .unwrap()
        .iter()
        .map(|member| {
            let mut value = serde_json::from_str::<serde_json::Value>(member).unwrap();
            for key in path {
                value = value[*key].take();
            }
            value
        })
        .collect()
}

/// Member names of a load request, sorted, whether they are plain names or member
/// expressions. `__user` and `__cubeJoinField` are not members, so they are left out
fn sorted_member_names(members: Option<Vec<String>>) -> Vec<String> {
    let mut names = members
        .unwrap_or_default()
        .iter()
        .map(|m| {
            serde_json::from_str::<serde_json::Value>(m)
                .map(|m| m["expr"]["sql"].as_str().unwrap().to_string())
                .unwrap_or_else(|_| m.clone())
                .trim_start_matches("${")
                .trim_end_matches('}')
                .to_string()
        })
        .filter(|name| !name.starts_with("CAST(NULL"))
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// Test meta with a view over two cubes: `KibanaSampleDataEcommerce` and `Logs`
fn orders_logs_view_meta() -> Vec<CubeMeta> {
    let dimension = |name: &str, alias_member: &str| CubeMetaDimension {
        name: format!("OrdersLogsView.{name}"),
        r#type: "string".to_string(),
        alias_member: Some(alias_member.to_string()),
        ..CubeMetaDimension::default()
    };
    let measure = |name: &str, alias_member: &str, agg_type: &str| CubeMetaMeasure {
        name: format!("OrdersLogsView.{name}"),
        r#type: "number".to_string(),
        agg_type: Some(agg_type.to_string()),
        alias_member: Some(alias_member.to_string()),
        ..CubeMetaMeasure::default()
    };
    let mut meta = get_test_meta();
    meta.push(CubeMeta {
        name: "OrdersLogsView".to_string(),
        description: None,
        title: None,
        r#type: V1CubeMetaType::View,
        dimensions: vec![
            dimension(
                "customer_gender",
                "KibanaSampleDataEcommerce.customer_gender",
            ),
            dimension("notes", "KibanaSampleDataEcommerce.notes"),
            dimension("content", "Logs.content"),
        ],
        measures: vec![
            measure("sumPrice", "KibanaSampleDataEcommerce.sumPrice", "sum"),
            measure("agentCount", "Logs.agentCount", "countDistinct"),
        ],
        segments: vec![],
        joins: None,
        folders: None,
        nested_folders: None,
        hierarchies: None,
        meta: None,
    });
    meta
}

/// Members of a view that the query does not read are dropped from the inner select even
/// when they come from another cube, so that cube is not joined into the inner query
#[tokio::test]
async fn test_wrapper_distinct_over_filter_drops_unused_view_cube() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT customer_gender
        FROM OrdersLogsView
        WHERE customer_gender ILIKE '%fe%ma%'
        ORDER BY 1
        LIMIT 100
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["expr", "sql"]);
    assert_eq!(dimensions, vec![json!("${OrdersLogsView.customer_gender}")]);
    // No hints either: `Logs` would be joined by a hint naming it even without members
    assert_eq!(request.join_hints, None);
}

/// An inner `LIMIT` slices the rows of the members the query reads, whether the filter
/// under it is pushed into the Cube query or kept in a wrapped select
#[tokio::test]
async fn test_wrapper_limit_over_filter_reads_same_members_as_without_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Without a filter the subquery is a plain CubeScan over the members it reads
    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT customer_gender
        FROM (SELECT * FROM OrdersLogsView LIMIT 10) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;
    let request = query_plan.as_logical_plan().find_cube_scan().request;
    assert_eq!(
        sorted_member_names(request.dimensions.clone()),
        vec!["OrdersLogsView.customer_gender"]
    );
    assert_eq!(request.measures, Some(vec![]));
    assert_eq!(request.limit, Some(10));

    // A filter Cube can't take keeps the scan in a wrapped select, which must not bring
    // back the members above
    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT customer_gender
        FROM (
            SELECT *
            FROM OrdersLogsView
            WHERE customer_gender ILIKE '%fe%ma%'
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(
        sorted_member_names(request.dimensions.clone()),
        vec!["OrdersLogsView.customer_gender"]
    );
    assert_eq!(request.measures, Some(vec![]));
    assert_eq!(request.limit, Some(10));
}

/// A sort key the inner select orders by through an alias is still found by name and kept
#[tokio::test]
async fn test_wrapper_distinct_over_filter_keeps_aliased_sort_key() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT t.g
        FROM (
            SELECT customer_gender AS g, notes AS n
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender ILIKE '%fe%ma%'
            ORDER BY n
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(request.measures, Some(vec![]));
    let dimensions = member_fields(request.dimensions, &["alias"]);
    assert_eq!(dimensions, vec![json!("customer_gender"), json!("notes")]);
    assert_eq!(
        request.order,
        Some(vec![vec!["notes".to_string(), "asc".to_string()]])
    );
    assert_eq!(request.limit, Some(10));
}

/// Pruning drops members, not join hints: a join the query writes still decides which rows
/// an inner `LIMIT` slices, whether the filter under it is pushed into the Cube query or not
#[tokio::test]
async fn test_wrapper_limit_over_filter_keeps_join_hints() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let hints = Some(vec![vec![
        "KibanaSampleDataEcommerce".to_string(),
        "Logs".to_string(),
    ]]);

    // Without a filter the subquery is a plain CubeScan over the members it reads
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT customer_gender
        FROM (
            SELECT k.customer_gender, l.content
            FROM KibanaSampleDataEcommerce k
            JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;
    let request = query_plan.as_logical_plan().find_cube_scan().request;
    assert_eq!(
        request.dimensions,
        Some(vec!["KibanaSampleDataEcommerce.customer_gender".to_string()])
    );
    assert_eq!(request.join_hints, hints);

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT DISTINCT customer_gender
        FROM (
            SELECT k.customer_gender, l.content
            FROM KibanaSampleDataEcommerce k
            JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
            WHERE k.customer_gender ILIKE '%fe%ma%'
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = member_fields(request.dimensions, &["expr", "sql"]);
    assert_eq!(
        dimensions,
        vec![json!("${KibanaSampleDataEcommerce.customer_gender}")]
    );
    assert_eq!(request.measures, Some(vec![]));
    assert_eq!(request.join_hints, hints);
    assert_eq!(request.limit, Some(10));
}

/// COUNT(*) counts the rows of every member, so the inner select keeps all of them, the
/// same members it has when the filter is pushed into the Cube query
#[tokio::test]
async fn test_wrapper_count_over_filter_reads_same_members_as_without_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT COUNT(*)
        FROM (SELECT * FROM OrdersLogsView LIMIT 10) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;
    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = sorted_member_names(request.dimensions);
    let measures = sorted_member_names(request.measures);
    assert_eq!(
        dimensions,
        vec![
            "OrdersLogsView.content",
            "OrdersLogsView.customer_gender",
            "OrdersLogsView.notes"
        ]
    );
    assert_eq!(
        measures,
        vec!["OrdersLogsView.agentCount", "OrdersLogsView.sumPrice"]
    );

    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT COUNT(*)
        FROM (
            SELECT *
            FROM OrdersLogsView
            WHERE customer_gender ILIKE '%fe%ma%'
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(sorted_member_names(request.dimensions), dimensions);
    assert_eq!(sorted_member_names(request.measures), measures);
    assert_eq!(request.limit, Some(10));
}

/// A windowed COUNT(*) counts rows too, so it keeps every inner member like the
/// aggregate does, the same members it has when the filter is pushed into the Cube query
#[tokio::test]
async fn test_wrapper_window_count_over_filter_reads_same_members_as_without_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, COUNT(*) OVER ()
        FROM (SELECT * FROM OrdersLogsView LIMIT 10) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;
    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = sorted_member_names(request.dimensions);
    let measures = sorted_member_names(request.measures);
    assert!(dimensions.contains(&"OrdersLogsView.content".to_string()));

    let query_plan = convert_select_to_query_plan_with_meta(
        // language=PostgreSQL
        r#"
        SELECT customer_gender, COUNT(*) OVER ()
        FROM (
            SELECT *
            FROM OrdersLogsView
            WHERE customer_gender ILIKE '%fe%ma%'
            LIMIT 10
        ) t
        ;"#
        .to_string(),
        orders_logs_view_meta(),
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(sorted_member_names(request.dimensions), dimensions);
    assert_eq!(sorted_member_names(request.measures), measures);
    assert_eq!(request.limit, Some(10));
}

/// A window the inner select computes runs over the rows of every member it projects, so
/// none of them is dropped, even when the outer select reads only the window
#[tokio::test]
async fn test_wrapper_distinct_over_inner_window_keeps_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for window in [
        "COUNT(*) OVER ()",
        "COUNT(customer_gender) OVER ()",
        "ROW_NUMBER() OVER (ORDER BY customer_gender)",
    ] {
        let query = format!(
            "SELECT DISTINCT w FROM ( \
                SELECT content, customer_gender, {window} w \
                FROM OrdersLogsView \
                WHERE customer_gender ILIKE '%fe%ma%' \
            ) t"
        );
        let query_plan =
            convert_select_to_query_plan_with_meta(query.clone(), orders_logs_view_meta()).await;
        query_plan.as_physical_plan().await.unwrap();

        let request = query_plan
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .request;
        let dimensions = member_fields(request.dimensions, &["expr", "sql"]);
        assert!(
            dimensions.contains(&json!("${OrdersLogsView.content}")),
            "{}: {:?}",
            query,
            dimensions
        );
    }
}

/// An inner `DISTINCT` keeps every column it projects, even the ones the outer select does
/// not read: dropping one would merge rows that differ only in it
#[tokio::test]
async fn test_wrapper_select_over_inner_distinct_keeps_columns() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT customer_gender
        FROM (
            SELECT DISTINCT customer_gender, notes
            FROM KibanaSampleDataEcommerce
            WHERE customer_gender ILIKE '%fe%ma%'
        ) t
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = member_fields(request.dimensions, &["expr", "sql"]);
    assert_eq!(
        dimensions,
        vec![
            json!("${KibanaSampleDataEcommerce.customer_gender}"),
            json!("${KibanaSampleDataEcommerce.notes}"),
        ]
    );
}

/// A grand total row over joined cubes starts with literals, which get no qualifier when
/// the scan spans several cubes; the subquery alias falls back to the cube, not empty
#[tokio::test]
async fn test_wrapper_literal_first_over_joined_cubes_has_subquery_alias() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT
            k.customer_gender,
            FALSE AS is_total,
            MEASURE(k."sumPrice") AS sum_price
        FROM KibanaSampleDataEcommerce k
        LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
        GROUP BY 1
        HAVING MEASURE(k."sumPrice") IS NOT NULL
        UNION ALL
        SELECT
            CAST(NULL AS TEXT) AS customer_gender,
            TRUE AS is_total,
            MEASURE(k."sumPrice") AS sum_price
        FROM KibanaSampleDataEcommerce k
        LEFT JOIN Logs l ON k.__cubeJoinField = l.__cubeJoinField
        HAVING MEASURE(k."sumPrice") IS NOT NULL
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    println!("SQL: {}", sql);
    assert!(!sql.contains(r#"AS """#), "empty subquery alias: {}", sql);
    assert!(
        sql.contains(r#"AS "KibanaSampleDataEcommerce""#),
        "subquery alias: {}",
        sql
    );
}

/// A window function pushed down over a grouped Cube query: the limit keeps the aggregation
/// in Cube, so the wrapper renders SQL on top of the SQL Cube generates for it
const PRE_AGGREGATION_QUERY: &str =
    "SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10) a";

/// A test context that may plan pushed down SQL over Cube Store pre-aggregations, with
/// `ROW_NUMBER` rendered differently by Cube Store so the dialect in use is visible
async fn pre_aggregation_test_context(
    sql_push_down_pre_aggregations: bool,
    cube_store_templates: Vec<(String, String)>,
) -> TestContext {
    let mut config = ConfigObjImpl::default();
    config.sql_push_down_pre_aggregations = sql_push_down_pre_aggregations;
    TestContext::with_config_and_meta(
        DatabaseProtocol::PostgreSQL,
        Arc::new(config),
        get_test_tenant_ctx_with_cube_store_templates(vec![], cube_store_templates),
    )
    .await
}

fn cube_store_row_number_template() -> (String, String) {
    (
        "functions/ROW_NUMBER".to_string(),
        "CUBESTORE_ROW_NUMBER({{ args_concat }})".to_string(),
    )
}

/// The Cube query `PRE_AGGREGATION_QUERY` is built on, as it is sent to `sql()`. Planned
/// in a context of its own: the rollup verdicts a planning gets are remembered by the
/// context's compiler cache, and the tests mock their own
async fn pre_aggregation_cube_query(_context: &TestContext) -> TransportLoadRequestQuery {
    pre_aggregation_test_context(false, vec![])
        .await
        .convert_sql_to_cube_query(PRE_AGGREGATION_QUERY)
        .await
        .unwrap()
        .as_logical_plan()
        .find_cube_scan_wrapped_sql_deep()
        .request
}

fn pre_aggregation_description() -> serde_json::Value {
    json!({
        "tableName": "dev_pre_aggregations.kibana_sample_data_ecommerce_main",
        "external": true,
    })
}

async fn wrapped_sql(context: &TestContext, query: &str) -> SqlQuery {
    context
        .convert_sql_to_cube_query(query)
        .await
        .unwrap()
        .as_logical_plan()
        .find_cube_scan_wrapped_sql_deep()
        .wrapped_sql
}

#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![cube_store_row_number_template()]).await;
    let cube_query = pre_aggregation_cube_query(&context).await;
    context
        .add_cube_store_pre_aggregation_mock(cube_query.clone(), pre_aggregation_description())
        .await;

    let wrapped_sql = wrapped_sql(&context, PRE_AGGREGATION_QUERY).await;

    // The query is rendered in the Cube Store dialect over the rollup, and the load
    // carries what the orchestrator needs to run it there
    assert!(wrapped_sql.sql.contains("CUBESTORE_ROW_NUMBER"));
    assert!(wrapped_sql
        .sql
        .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"));
    assert!(wrapped_sql.external);
    assert_eq!(
        wrapped_sql.pre_aggregations,
        vec![pre_aggregation_description()]
    );

    // The plan over the pre-aggregation is tried first, and with the match it is the one
    // that runs: no SQL is asked for the fallback plan
    let sql_calls = context.sql_calls().await;
    let last = sql_calls.last().unwrap();
    assert!(last.meta.external_pre_aggregations());
    assert_eq!(last.query, cube_query);
    // The planning asked about the scan once and kept its plan
    let match_calls = context.pre_aggregation_match_calls().await;
    assert_eq!(match_calls, vec![vec![cube_query.clone()]]);

    // Planned again, the verdict is remembered and Cube is not asked
    let wrapped_sql = self::wrapped_sql(&context, PRE_AGGREGATION_QUERY).await;
    assert!(wrapped_sql.external);
    assert_eq!(context.pre_aggregation_match_calls().await.len(), 1);
}

/// A query over a Cube Store pre-aggregation is named as one in `EXPLAIN`, with the
/// pre-aggregations it reads
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_explain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![cube_store_row_number_template()]).await;
    let cube_query = pre_aggregation_cube_query(&context).await;
    let mut description = pre_aggregation_description();
    description["preAggregationId"] = json!("KibanaSampleDataEcommerce.main");
    context
        .add_cube_store_pre_aggregation_mock(cube_query, description)
        .await;

    let physical_plan = context
        .convert_sql_to_cube_query(PRE_AGGREGATION_QUERY)
        .await
        .unwrap()
        .as_physical_plan()
        .await
        .unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert!(
        plan.contains(
            r#"CubeScanExecutionPlan, SQL: {"dataSource":null,"external":true,"preAggregations":["KibanaSampleDataEcommerce.main"]}"#
        ),
        "the scan runs in Cube Store over the rollup:\n{}",
        plan
    );
}

#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_no_match() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // No Cube query matches a pre-aggregation
    let context = pre_aggregation_test_context(true, vec![cube_store_row_number_template()]).await;

    let wrapped_sql = wrapped_sql(&context, PRE_AGGREGATION_QUERY).await;

    // The plan over the pre-aggregation is extracted first, Cube is asked about its scan
    // and matches nothing, so the plan over the data source is extracted and runs: no SQL
    // is ever asked over a pre-aggregation
    assert!(wrapped_sql.sql.contains("ROW_NUMBER("));
    assert!(!wrapped_sql.sql.contains("CUBESTORE_ROW_NUMBER"));
    assert!(!wrapped_sql.external);
    assert!(wrapped_sql.pre_aggregations.is_empty());

    // Every plan over a pre-aggregation was asked about and refused, until one over the
    // data source was left
    let match_calls = context.pre_aggregation_match_calls().await;
    assert!(!match_calls.is_empty());
    assert!(match_calls.iter().all(|call| !call.is_empty()));
    let sql_calls = context.sql_calls().await;
    assert_eq!(sql_calls.len(), 1);
    assert!(!sql_calls[0].meta.external_pre_aggregations());

    // Planned again, the refusals are remembered and Cube is not asked
    let asked = match_calls.len();
    let wrapped_sql = self::wrapped_sql(&context, PRE_AGGREGATION_QUERY).await;
    assert!(!wrapped_sql.external);
    assert_eq!(context.pre_aggregation_match_calls().await.len(), asked);
}

#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_mixed_union() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![cube_store_row_number_template()]).await;
    // Only the first query of the union reads a pre-aggregation
    let cube_query = pre_aggregation_cube_query(&context).await;
    context
        .add_cube_store_pre_aggregation_mock(cube_query.clone(), pre_aggregation_description())
        .await;

    let plan = context
        .convert_sql_to_cube_query(&format!(
            "{PRE_AGGREGATION_QUERY} UNION ALL SELECT notes, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10) a"
        ))
        .await
        .unwrap()
        .as_logical_plan();

    // A union pushed down as one query reads both of its queries from one data source,
    // which Cube can't serve. With the second scan refused, the plan keeps the first
    // query over the pre-aggregation and unions the two in DataFusion
    let wrapped_sqls = plan
        .find_cube_scan_wrapped_sqls_deep()
        .into_iter()
        .map(|node| node.wrapped_sql)
        .collect::<Vec<_>>();
    assert_eq!(wrapped_sqls.len(), 2);
    let over_pre_aggregation = wrapped_sqls
        .iter()
        .filter(|wrapped_sql| wrapped_sql.external)
        .count();
    assert_eq!(over_pre_aggregation, 1);
    for wrapped_sql in &wrapped_sqls {
        assert_eq!(
            wrapped_sql
                .sql
                .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"),
            wrapped_sql.external
        );
        assert_eq!(
            wrapped_sql.sql.contains("CUBESTORE_ROW_NUMBER"),
            wrapped_sql.external
        );
    }

    // Both scans of the pushed down union were asked about in one round, and the plan
    // over the pre-aggregation kept the matched one
    let match_calls = context.pre_aggregation_match_calls().await;
    assert!(match_calls
        .iter()
        .any(|call| call.len() == 2 && call.contains(&cube_query)));
    let sql_calls = context.sql_calls().await;
    let external_calls = sql_calls
        .iter()
        .filter(|call| call.meta.external_pre_aggregations())
        .collect::<Vec<_>>();
    assert_eq!(external_calls.len(), 1);
    assert_eq!(external_calls[0].query, cube_query);
}

/// A BI tool's filter value list: a dimension cast to text, ordered, with no limit. The
/// cast is pushed to Cube as a member expression over the rollup, and the sort wraps it
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_filter_value_list() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![]).await;
    context
        .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
        .await;

    let wrapped_sql = wrapped_sql(
        &context,
        "SELECT CAST(customer_gender AS TEXT) AS s FROM KibanaSampleDataEcommerce GROUP BY 1 ORDER BY 1 ASC NULLS FIRST",
    )
    .await;

    assert!(wrapped_sql.external);
    assert!(wrapped_sql
        .sql
        .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"));
    assert!(wrapped_sql.sql.contains("ORDER BY"));
    assert_eq!(
        wrapped_sql.pre_aggregations,
        vec![pre_aggregation_description()]
    );
    let sql_calls = context.sql_calls().await;
    let last = sql_calls.last().unwrap();
    assert!(last.meta.external_pre_aggregations());
    assert!(last
        .query
        .dimensions
        .iter()
        .flatten()
        .any(|dimension| dimension.contains("CAST(")));

    // Without the pre-aggregation the same query is pushed to Cube over the data source
    let context = pre_aggregation_test_context(true, vec![]).await;
    let source_sql = self::wrapped_sql(
        &context,
        "SELECT CAST(customer_gender AS TEXT) AS s FROM KibanaSampleDataEcommerce GROUP BY 1 ORDER BY 1 ASC NULLS FIRST",
    )
    .await;
    assert!(!source_sql.external);
    assert!(source_sql.sql.contains("SqlFunction"));
}

/// Tableau's distinct count of a dimension is counted over a query grouped by the
/// dimension, so it reads the rollup in Cube Store
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_count_distinct_dimension() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for query in [
        r#"SELECT COUNT(DISTINCT CAST("t"."customer_gender" AS TEXT)) AS "ctd:customer_gender:ok" FROM "public"."KibanaSampleDataEcommerce" "t" HAVING (COUNT(1) > 0)"#,
        r#"SELECT COUNT(DISTINCT "t"."customer_gender") AS c FROM "public"."KibanaSampleDataEcommerce" "t""#,
        r#"SELECT "t"."order_date", COUNT(DISTINCT "t"."customer_gender") AS c FROM "public"."KibanaSampleDataEcommerce" "t" GROUP BY 1"#,
        r#"SELECT COUNT(DISTINCT "t"."customer_gender") AS c, SUM("t"."sumPrice") AS s FROM "public"."KibanaSampleDataEcommerce" "t""#,
    ] {
        let context =
            pre_aggregation_test_context(true, vec![cube_store_row_number_template()]).await;
        context
            .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
            .await;
        let wrapped_sql = wrapped_sql(&context, query).await;
        assert!(wrapped_sql.external, "{}", query);
        assert!(wrapped_sql
            .sql
            .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"));
        assert!(wrapped_sql.sql.contains("COUNT(DISTINCT"));
        assert_eq!(
            wrapped_sql.pre_aggregations,
            vec![pre_aggregation_description()]
        );
        // The rollup is read by the grouped scan of plain members, not pushed to Cube
        let sql_calls = context.sql_calls().await;
        let last = sql_calls.last().unwrap();
        assert!(last.meta.external_pre_aggregations());
        assert!(last
            .query
            .measures
            .iter()
            .chain(last.query.dimensions.iter())
            .flatten()
            .all(|member| !member.starts_with('{')));

        // Without a matched rollup, or without the flag, the grouped query would be capped at
        // the row limit before the count, so the count is pushed to Cube as a member expression
        for flag in [true, false] {
            let context =
                pre_aggregation_test_context(flag, vec![cube_store_row_number_template()]).await;
            let source_sql = self::wrapped_sql(&context, query).await;
            assert!(!source_sql.external, "{}", query);
            assert!(source_sql.pre_aggregations.is_empty());
            assert!(source_sql.sql.contains("SqlFunction"));
            assert!(source_sql.sql.contains("COUNT(DISTINCT"));
        }
    }
}

/// A test context with one external rollup holding only `members` of
/// `KibanaSampleDataEcommerce`, which Cube matches for any query it can serve
async fn pre_aggregation_test_context_with_rollup(members: &[&str]) -> TestContext {
    pre_aggregation_test_context_with_rollup_and_config(ConfigObjImpl::default(), members).await
}

async fn pre_aggregation_test_context_with_rollup_and_config(
    mut config: ConfigObjImpl,
    members: &[&str],
) -> TestContext {
    config.sql_push_down_pre_aggregations = true;
    let context = TestContext::with_config_and_meta(
        DatabaseProtocol::PostgreSQL,
        Arc::new(config),
        get_test_tenant_ctx_with_cube_store_rollups(
            vec![],
            vec![],
            vec![members
                .iter()
                .map(|member| format!("KibanaSampleDataEcommerce.{member}"))
                .collect()],
        ),
    )
    .await;
    context
        .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
        .await;
    context
}

/// Filters that are no Cube filters push the query to Cube as member expressions: Tableau's
/// exclude filter, or a `LIKE` with wildcards inside the pattern. Cube is asked to match the
/// query it is pushed as, and it reads a rollup holding just the members it uses
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_push_to_cube() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for query in [
        r#"SELECT CAST(customer_gender AS TEXT) AS g, SUM(sumPrice) AS s FROM KibanaSampleDataEcommerce WHERE CASE WHEN (customer_gender IN ('female') OR customer_gender IS NULL) THEN FALSE ELSE TRUE END GROUP BY 1"#,
        "SELECT customer_gender, SUM(sumPrice) FROM KibanaSampleDataEcommerce WHERE customer_gender ILIKE '%fe%ale%' GROUP BY customer_gender ORDER BY 2 DESC LIMIT 5000",
    ] {
        let context =
            pre_aggregation_test_context_with_rollup(&["customer_gender", "sumPrice"]).await;
        let wrapped_sql = wrapped_sql(&context, query).await;

        assert!(wrapped_sql.external, "{}", query);
        assert!(wrapped_sql
            .sql
            .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"));
        assert_eq!(
            wrapped_sql.pre_aggregations,
            vec![pre_aggregation_description()]
        );
        let sql_calls = context.sql_calls().await;
        let last = sql_calls.last().unwrap();
        assert!(last.meta.external_pre_aggregations());
        assert!(last.query.segments.iter().flatten().count() > 0);
        assert!(context
            .pre_aggregation_match_calls()
            .await
            .iter()
            .flatten()
            .any(|asked| asked == &last.query));

        // A rollup without a member the query uses is not asked about
        let context =
            pre_aggregation_test_context_with_rollup(&["customer_gender", "avgPrice"]).await;
        let source_sql = self::wrapped_sql(&context, query).await;
        assert!(!source_sql.external, "{}", query);
        assert!(source_sql.sql.contains("SqlFunction"));
        assert!(context.pre_aggregation_match_calls().await.is_empty());
    }
}

/// Cube Store can't stream, so in stream mode a query that is streamed reads the data source,
/// and one under the non-streaming row limit still reads the rollup
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_stream_mode() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Pushed to Cube with the limit, and SQL over a grouped scan the limit stays outside of
    let queries = [
        "SELECT customer_gender, SUM(sumPrice) FROM KibanaSampleDataEcommerce WHERE customer_gender ILIKE '%fe%ale%' GROUP BY customer_gender ORDER BY 2 DESC",
        "SELECT customer_gender, s, ROW_NUMBER() OVER (ORDER BY s) rn FROM (SELECT customer_gender, SUM(sumPrice) s FROM KibanaSampleDataEcommerce GROUP BY 1) a ORDER BY rn",
    ];
    let limits = [("", false), (" LIMIT 50001", false), (" LIMIT 5000", true)];
    for (query, (limit, external)) in queries
        .iter()
        .flat_map(|query| limits.iter().map(move |limit| (query, limit)))
    {
        let mut config = ConfigObjImpl::default();
        config.stream_mode = true;
        let context = pre_aggregation_test_context_with_rollup_and_config(
            config,
            &["customer_gender", "sumPrice"],
        )
        .await;
        let query = format!("{query}{limit}");
        let wrapped_sql = wrapped_sql(&context, &query).await;

        assert_eq!(wrapped_sql.external, *external, "{}", query);
        assert_eq!(
            wrapped_sql
                .sql
                .contains("dev_pre_aggregations.kibana_sample_data_ecommerce_main"),
            *external,
            "{}",
            query
        );
        assert_eq!(
            !context.pre_aggregation_match_calls().await.is_empty(),
            *external,
            "{}",
            query
        );
    }
}

/// A `LIMIT` below a join doesn't bound the rows the join returns, so in stream mode such a
/// push down reads the data source unless a `LIMIT` is above the join
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_stream_mode_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // One side limited, and both
    let queries = [
        "WITH o AS (SELECT gender, total, ROW_NUMBER() OVER (ORDER BY total) rn FROM (SELECT customer_gender AS gender, SUM(sumPrice) AS total FROM KibanaSampleDataEcommerce GROUP BY 1) x ORDER BY rn LIMIT 10), l AS (SELECT content AS gender, MEASURE(agentCount) AS agents FROM Logs GROUP BY 1) SELECT o.gender, o.total, l.agents FROM o INNER JOIN l ON o.gender = l.gender",
        "WITH a AS (SELECT customer_gender AS gender, SUM(sumPrice) AS total FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 5000), b AS (SELECT content AS gender, MEASURE(agentCount) AS agents FROM Logs GROUP BY 1 LIMIT 5000) SELECT a.gender, a.total, b.agents FROM a INNER JOIN b ON a.gender = b.gender",
    ];
    let limits = [("", false), (" LIMIT 5000", true)];
    for (query, (limit, external)) in queries
        .iter()
        .flat_map(|query| limits.iter().map(move |limit| (query, limit)))
    {
        assert_stream_mode_push_down(&format!("{query}{limit}"), *external).await;
    }
}

/// Plans `query` in stream mode against a rollup matching any query, and checks that it is
/// pushed down, and to Cube Store only when `external`, without asking Cube otherwise
async fn assert_stream_mode_push_down(query: &str, external: bool) {
    let mut config = ConfigObjImpl::default();
    config.sql_push_down_pre_aggregations = true;
    config.stream_mode = true;
    let context = TestContext::with_config_and_meta(
        DatabaseProtocol::PostgreSQL,
        Arc::new(config),
        get_test_tenant_ctx_with_cube_store_templates(vec![], vec![]),
    )
    .await;
    context
        .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
        .await;
    let wrapped_sqls = context
        .convert_sql_to_cube_query(query)
        .await
        .unwrap()
        .as_logical_plan()
        .find_cube_scan_wrapped_sqls_deep();

    assert!(!wrapped_sqls.is_empty(), "{}", query);
    assert_eq!(
        wrapped_sqls.iter().any(|node| node.wrapped_sql.external),
        external,
        "{}",
        query
    );
    if !external {
        assert!(
            context.pre_aggregation_match_calls().await.is_empty(),
            "{}",
            query
        );
    }
}

/// A push down's rows are bounded by a `LIMIT` on its chain of `FROM`s, unless a join or
/// grouping sets above it multiply them, and the queries of a union add up. A plan sharing a
/// node between a bounded and an unbounded push down reads the data source
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_stream_mode_bound() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let grouped =
        "(SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1)";
    let core = "(SELECT customer_gender, notes FROM KibanaSampleDataEcommerce GROUP BY 1, 2)";
    let queries = [
        // Unions of bounded queries, over the limit together and under it, and one bounded by
        // an outer limit
        ("SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 100) a UNION ALL SELECT notes, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 100) a".to_string(), true),
        ("SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 50000) a UNION ALL SELECT notes, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 50000) a".to_string(), false),
        (format!("SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM {grouped} a UNION ALL SELECT notes, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1) a LIMIT 10"), true),
        // A join over a union of bounded queries
        ("WITH u AS (SELECT * FROM (SELECT customer_gender AS g, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 5000) a UNION ALL SELECT notes AS g, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (SELECT notes, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 5000) a) uu), l AS (SELECT content AS lg, MEASURE(agentCount) AS agents FROM Logs GROUP BY 1 LIMIT 5000) SELECT u.g, u.mp, l.agents FROM u INNER JOIN l ON u.g = l.lg".to_string(), false),
        // Grouping sets over a bounded query
        ("SELECT customer_gender, notes, SUM(s) FROM (SELECT customer_gender, notes, SUM(sumPrice) s FROM KibanaSampleDataEcommerce GROUP BY 1, 2 LIMIT 50000) t GROUP BY ROLLUP(customer_gender, notes)".to_string(), false),
        // A query used under a limit and without one
        (format!("WITH base AS {grouped} SELECT base.customer_gender, base.mp, tp.rn FROM base LEFT JOIN (SELECT customer_gender, ROW_NUMBER() OVER (ORDER BY mp) rn FROM base ORDER BY rn LIMIT 10) tp ON base.customer_gender = tp.customer_gender"), false),
        // A matrix of Power BI: top rows joined to the numbered top columns over the core
        (format!("SELECT l.customer_gender, r.ci FROM (SELECT customer_gender FROM {core} c0 GROUP BY 1 ORDER BY 1 LIMIT 101) l LEFT JOIN (SELECT c.customer_gender, s.ci FROM {core} c INNER JOIN (SELECT notes, ROW_NUMBER() OVER (ORDER BY notes) - 1 AS ci FROM (SELECT notes FROM {core} c2 GROUP BY 1 ORDER BY 1 LIMIT 102) s0) s ON c.notes = s.notes) r ON l.customer_gender = r.customer_gender ORDER BY 1, 2"), false),
        // A limit at the non-streaming row limit, and with an offset
        (format!("SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM {grouped} a ORDER BY rn LIMIT 50000"), true),
        (format!("SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM {grouped} a ORDER BY rn LIMIT 50000 OFFSET 100"), true),
    ];
    for (query, external) in queries {
        assert_stream_mode_push_down(&query, external).await;
    }
}

/// Push-to-Cube selects over one scan are matched one by one: a select no rollup can serve
/// does not keep its sibling from reading the rollup
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_push_to_cube_refused_sibling() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context_with_rollup(&[
        "customer_gender",
        "sumPrice",
        "has_subscription",
    ])
    .await;
    let plan = context
        .convert_sql_to_cube_query(
            "SELECT customer_gender, SUM(sumPrice) AS s FROM KibanaSampleDataEcommerce WHERE customer_gender ILIKE '%fe%ale%' GROUP BY 1 UNION ALL SELECT customer_gender, SUM(CASE WHEN has_subscription THEN sumPrice END) AS s FROM KibanaSampleDataEcommerce WHERE customer_gender ILIKE '%fe%ale%' GROUP BY 1",
        )
        .await
        .unwrap()
        .as_logical_plan();

    let external = plan
        .find_cube_scan_wrapped_sqls_deep()
        .into_iter()
        .map(|node| node.wrapped_sql.external)
        .collect::<Vec<_>>();
    assert_eq!(external.len(), 2);
    assert_eq!(external.iter().filter(|external| **external).count(), 1);
}

/// A join of two grouped queries is planned over the two rollups in Cube Store
#[tokio::test]
async fn test_wrapper_cube_store_pre_aggregation_grouped_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![]).await;
    context
        .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
        .await;

    let wrapped_sql = wrapped_sql(
        &context,
        "WITH o AS (SELECT customer_gender AS gender, SUM(sumPrice) AS total FROM KibanaSampleDataEcommerce GROUP BY 1), l AS (SELECT content AS gender, MEASURE(agentCount) AS agents FROM Logs GROUP BY 1) SELECT o.gender, o.total, l.agents FROM o INNER JOIN l ON o.gender = l.gender",
    )
    .await;

    assert!(wrapped_sql.external);
    assert_eq!(
        wrapped_sql
            .sql
            .matches("dev_pre_aggregations.kibana_sample_data_ecommerce_main")
            .count(),
        2
    );
    assert!(wrapped_sql.sql.contains("INNER JOIN"));
    // The same rollup is reported once
    assert_eq!(
        wrapped_sql.pre_aggregations,
        vec![pre_aggregation_description()]
    );
}

/// Power BI Top N filters the outer query by `IN (top N subquery)` next to the slicer
/// filters. Those must stay member filters on the outer request, so FILTER_PARAMS see them;
/// only the `IN` goes to Cube as an SQL segment.
#[tokio::test]
async fn test_wrapper_in_subquery_keeps_member_filters() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender,
    notes,
    MEASURE(sumPrice)
FROM KibanaSampleDataEcommerce
WHERE
    customer_gender = 'female'
    AND order_date >= '2025-01-01'
    AND order_date < '2025-02-01'
    AND notes IN (
        SELECT
            notes
        FROM KibanaSampleDataEcommerce
        WHERE customer_gender = 'female'
        GROUP BY 1
        ORDER BY MEASURE(sumPrice) DESC
        LIMIT 10
    )
GROUP BY 1, 2
;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(
        request.filters,
        Some(vec![V1LoadRequestQueryFilterItem {
            member: Some("KibanaSampleDataEcommerce.customer_gender".to_string()),
            operator: Some("equals".to_string()),
            values: Some(vec!["female".to_string()]),
            or: None,
            and: None,
        }])
    );
    assert_eq!(
        request.time_dimensions,
        Some(vec![V1LoadRequestQueryTimeDimension {
            dimension: "KibanaSampleDataEcommerce.order_date".to_string(),
            granularity: None,
            date_range: Some(json!(vec![
                "2025-01-01T00:00:00.000Z",
                "2025-01-31T23:59:59.999Z"
            ])),
        }])
    );
    let segments = request.segments.unwrap();
    assert_eq!(segments.len(), 1);
    assert!(
        segments[0].contains(r#""sql":"${KibanaSampleDataEcommerce.notes} IN (SELECT"#),
        "only the IN subquery is an SQL segment: {}",
        segments[0]
    );
}

/// A conjunct over a scalar subquery column can't go below `Subquery`. It must stay in the
/// same Filter as the `IN`, so the wrapper still pushes both down as SQL segments.
#[tokio::test]
async fn test_wrapper_in_and_scalar_subquery_keeps_member_filters() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
SELECT
    customer_gender,
    notes,
    MEASURE(sumPrice)
FROM KibanaSampleDataEcommerce
WHERE
    customer_gender = 'female'
    AND notes IN (
        SELECT
            notes
        FROM KibanaSampleDataEcommerce
        WHERE customer_gender = 'female'
        GROUP BY 1
        ORDER BY MEASURE(sumPrice) DESC
        LIMIT 10
    )
    AND (
        SELECT
            MEASURE(sumPrice)
        FROM KibanaSampleDataEcommerce
    ) > 0
GROUP BY 1, 2
;
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    assert_eq!(
        request.filters,
        Some(vec![V1LoadRequestQueryFilterItem {
            member: Some("KibanaSampleDataEcommerce.customer_gender".to_string()),
            operator: Some("equals".to_string()),
            values: Some(vec!["female".to_string()]),
            or: None,
            and: None,
        }])
    );
    let segments = request.segments.unwrap();
    assert_eq!(segments.len(), 2);
    assert!(
        segments[0].contains("${KibanaSampleDataEcommerce.notes} IN (SELECT")
            && segments[1].contains(") > 0"),
        "IN and scalar subquery are SQL segments: {:?}",
        segments
    );
}

/// A Power BI Top N filter with a slicer on a paged matrix, read three times: its subquery
/// has many pushed down forms, and an outer query built once per form would blow past the
/// node limit of the rewrite
#[tokio::test]
async fn test_wrapper_in_subquery_of_many_forms_stays_within_node_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    // Each read gets its own date, or equal literals would share a param and merge the reads
    let core = |day: u32| {
        let slicer = format!(
            "has_subscription = TRUE AND customer_gender <> 'none' \
             AND order_date >= '2024-01-0{day}'"
        );
        format!(
            "SELECT customer_gender, notes, SUM(sumPrice) AS m \
             FROM KibanaSampleDataEcommerce \
             WHERE notes IN (\
               SELECT notes FROM KibanaSampleDataEcommerce WHERE {slicer} \
               GROUP BY 1 ORDER BY SUM(sumPrice) DESC LIMIT 5\
             ) AND {slicer} \
             GROUP BY 1, 2"
        )
    };
    let sql = format!(
        "SELECT p.customer_gender, b.m, b.idx \
         FROM (\
           SELECT customer_gender FROM ({}) c GROUP BY 1 ORDER BY 1 DESC LIMIT 102\
         ) p \
         LEFT JOIN (\
           SELECT c.customer_gender, c.m, s.idx FROM ({}) c \
           JOIN (\
             SELECT notes, ROW_NUMBER() OVER (ORDER BY notes) - 1 AS idx \
             FROM (SELECT notes FROM ({}) c GROUP BY 1 ORDER BY 1 LIMIT 102) n\
           ) s ON c.notes = s.notes\
         ) b ON p.customer_gender = b.customer_gender \
         ORDER BY 1 DESC, 3",
        core(1),
        core(2),
        core(3),
    );

    let sql = convert_select_to_query_plan(sql, DatabaseProtocol::PostgreSQL)
        .await
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    // The subquery is rendered once per read of the aggregation, with its limit and the
    // slicer, and the aggregation keeps the slicer of its own
    assert_eq!(
        sql.matches(r#"\\\"limit\\\": 5"#).count(),
        3,
        "every read of the aggregation keeps the top N subquery: {}",
        sql
    );
    assert_eq!(
        sql.matches(r#"\\\"member\\\": \\\"KibanaSampleDataEcommerce.has_subscription"#)
            .count(),
        3,
        "every top N subquery keeps the slicer: {}",
        sql
    );
    assert_eq!(
        sql.matches(r#""member": "KibanaSampleDataEcommerce.has_subscription""#)
            .count(),
        3,
        "every read of the aggregation keeps the slicer: {}",
        sql
    );
    assert!(
        sql.contains("LEFT JOIN") && sql.contains("ROW_NUMBER"),
        "the paging above the aggregation is pushed down with it: {}",
        sql
    );
}

/// Top N filters on several columns: with an outer query built once per form of every
/// subquery, the rewrite grows with the product of their forms
#[tokio::test]
async fn test_wrapper_several_top_n_in_subqueries_stay_within_node_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let top_n = |column: &str, limit: usize| {
        format!(
            "{column} IN (\
               SELECT {column} FROM KibanaSampleDataEcommerce \
               GROUP BY 1 ORDER BY SUM(sumPrice) DESC LIMIT {limit}\
             )"
        )
    };
    let sql = format!(
        "SELECT customer_gender, notes, SUM(sumPrice) FROM KibanaSampleDataEcommerce \
         WHERE {} AND {} AND {} \
         GROUP BY 1, 2",
        top_n("notes", 5),
        top_n("customer_gender", 2),
        top_n("taxful_total_price", 3),
    );

    let sql = convert_select_to_query_plan(sql, DatabaseProtocol::PostgreSQL)
        .await
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    for limit in [5, 2, 3] {
        assert_eq!(
            sql.matches(&format!(r#"\\\"limit\\\": {limit}"#)).count(),
            1,
            "every top N subquery is pushed down with its limit: {}",
            sql
        );
    }
}

/// The requests Cube is asked for SQL of while `query` is planned, its subqueries' included
async fn subquery_sql_requests(context: &TestContext, query: &str) -> Vec<V1LoadRequestQuery> {
    context
        .convert_sql_to_cube_query(query)
        .await
        .unwrap()
        .as_logical_plan();
    context
        .sql_calls()
        .await
        .into_iter()
        .map(|call| call.query)
        .collect()
}

/// A Top N subquery that a pre-aggregation could serve, in a query that has to read the data
/// source: the subquery reads the data source along with it, rather than the query not
/// being pushed down at all
#[tokio::test]
async fn test_wrapper_in_subquery_over_data_source_with_pre_aggregations() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for matches_rollup in [true, false] {
        let context = pre_aggregation_test_context(true, vec![]).await;
        if matches_rollup {
            context
                .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
                .await;
        }
        let wrapped_sql = wrapped_sql(
            &context,
            "SELECT customer_gender, notes, SUM(sumPrice) FROM KibanaSampleDataEcommerce \
             WHERE notes IN (\
               SELECT notes FROM KibanaSampleDataEcommerce \
               GROUP BY 1 ORDER BY SUM(sumPrice) DESC LIMIT 5\
             ) \
             GROUP BY 1, 2",
        )
        .await;
        assert!(!wrapped_sql.external, "{}", wrapped_sql.sql);
        assert!(
            wrapped_sql.sql.contains("IN (SELECT"),
            "the subquery is pushed down with the query: {}",
            wrapped_sql.sql
        );
    }
}

/// A query over a pre-aggregation next to one with a subquery that only the data source
/// can serve with it: each is pushed down on its own, the first over the pre-aggregation
#[tokio::test]
async fn test_wrapper_in_subquery_next_to_pre_aggregation_query() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(true, vec![]).await;
    context
        .add_cube_store_pre_aggregation_mock_for_any_query(pre_aggregation_description())
        .await;
    let plan = context
        .convert_sql_to_cube_query(
            "SELECT customer_gender, mp, rn FROM (\
               SELECT customer_gender, mp, ROW_NUMBER() OVER (ORDER BY mp) rn FROM (\
                 SELECT customer_gender, AVG(avgPrice) mp FROM KibanaSampleDataEcommerce \
                 GROUP BY 1 LIMIT 10\
               ) a\
             ) x \
             UNION ALL \
             SELECT customer_gender, mp, rn FROM (\
               SELECT customer_gender, SUM(sumPrice) mp, ROW_NUMBER() OVER (ORDER BY customer_gender) rn \
               FROM KibanaSampleDataEcommerce \
               WHERE notes IN (\
                 SELECT notes FROM KibanaSampleDataEcommerce \
                 GROUP BY 1 ORDER BY SUM(sumPrice) DESC LIMIT 5\
               ) \
               GROUP BY 1\
             ) y",
        )
        .await
        .unwrap()
        .as_logical_plan();

    let wrapped_sqls = plan
        .find_cube_scan_wrapped_sqls_deep()
        .into_iter()
        .map(|node| node.wrapped_sql)
        .collect::<Vec<_>>();
    assert_eq!(wrapped_sqls.len(), 2);
    assert_eq!(
        wrapped_sqls.iter().filter(|sql| sql.external).count(),
        1,
        "one query reads the pre-aggregation: {:?}",
        wrapped_sqls
    );
    assert!(wrapped_sqls
        .iter()
        .any(|sql| !sql.external && sql.sql.contains("IN (SELECT")));
}

/// `EXISTS (SELECT 1 ...)` selects no member, so the subquery is pushed down as a select of
/// its own: a Cube query of no members is not a valid one
#[tokio::test]
async fn test_wrapper_exists_subquery_of_literal_asks_for_members() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = TestContext::new(DatabaseProtocol::PostgreSQL).await;
    let requests = subquery_sql_requests(
        &context,
        "SELECT customer_gender, AVG(avgPrice) FROM KibanaSampleDataEcommerce \
         WHERE EXISTS (\
           SELECT 1 FROM KibanaSampleDataEcommerce WHERE customer_gender = 'female'\
         ) \
         GROUP BY 1",
    )
    .await;
    assert!(!requests.is_empty(), "the query is pushed down");
    for request in requests {
        let is_empty = |members: &Option<Vec<String>>| members.as_ref().is_none_or(Vec::is_empty);
        assert!(
            !is_empty(&request.measures)
                || !is_empty(&request.dimensions)
                || request
                    .time_dimensions
                    .as_ref()
                    .is_some_and(|time_dimensions| {
                        time_dimensions.iter().any(|td| td.granularity.is_some())
                    }),
            "every request asks for a member: {:?}",
            request
        );
    }
}

/// A subquery limited by an order on members it does not select still asks Cube for them:
/// Cube orders only by the members a query selects
#[tokio::test]
async fn test_wrapper_in_subquery_asks_for_members_it_orders_by() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (query, ordered_by) in [
        (
            "SELECT customer_gender, SUM(sumPrice) FROM KibanaSampleDataEcommerce \
             WHERE notes IN (\
               SELECT notes FROM KibanaSampleDataEcommerce \
               GROUP BY 1 ORDER BY SUM(sumPrice) DESC LIMIT 5\
             ) \
             GROUP BY 1",
            "KibanaSampleDataEcommerce.sumPrice",
        ),
        (
            "SELECT customer_gender, SUM(sumPrice) FROM KibanaSampleDataEcommerce \
             WHERE notes IN (\
               SELECT notes FROM KibanaSampleDataEcommerce \
               GROUP BY notes, customer_gender ORDER BY customer_gender LIMIT 5\
             ) \
             GROUP BY 1",
            "KibanaSampleDataEcommerce.customer_gender",
        ),
    ] {
        let context = TestContext::new(DatabaseProtocol::PostgreSQL).await;
        let requests = subquery_sql_requests(&context, query).await;
        let subquery_request = requests
            .iter()
            .find(|request| request.limit == Some(5))
            .unwrap_or_else(|| panic!("no request of the subquery: {:?}", requests));
        let selected = subquery_request
            .measures
            .iter()
            .chain(subquery_request.dimensions.iter())
            .flatten()
            .any(|member| member.contains(ordered_by));
        assert!(
            selected,
            "the subquery selects {} it orders by: {:?}",
            ordered_by, subquery_request
        );
    }
}

/// Top N over a filtered aggregate (Power BI shape): `ORDER BY` must render alongside `LIMIT`,
/// as databases like Trino may drop an `ORDER BY` in a subquery without its own `LIMIT`
#[tokio::test]
async fn test_wrapper_top_n_over_filtered_aggregate_keeps_order_with_limit() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let order_with_limit = Regex::new(r"ORDER BY [^\n]+\n\s*LIMIT 2\b").unwrap();
    // The second projection leaves the sort column out, putting a Projection between Limit and Sort
    for projection in [r#""customer_gender", "a0""#, r#""customer_gender""#] {
        let query_plan = convert_select_to_query_plan(
            // language=PostgreSQL
            format!(
                r#"
                select {projection} from (
                  select "_"."customer_gender", "_"."a0" from (
                    select "rows"."customer_gender" as "customer_gender", sum("rows"."taxful_total_price") as "a0"
                    from (select "_"."customer_gender", "_"."taxful_total_price" from "public"."KibanaSampleDataEcommerce" "_") "rows"
                    group by "customer_gender"
                  ) "_" where not "_"."a0" is null
                ) "t" order by "a0" desc limit 2
                ;"#
            ),
            DatabaseProtocol::PostgreSQL,
        )
        .await;

        let physical_plan = query_plan.as_physical_plan().await.unwrap();
        println!(
            "Physical plan: {}",
            displayable(physical_plan.as_ref()).indent()
        );

        let wrapped = query_plan.as_logical_plan().find_cube_scan_wrapped_sql();
        let sql = wrapped.wrapped_sql.sql;
        println!("Wrapped SQL: {sql}");
        println!("Request: {:?}", wrapped.request);

        assert!(
            order_with_limit.is_match(&sql),
            "ORDER BY is not rendered at the level of LIMIT (request order: {:?}): {}",
            wrapped.request.order,
            sql
        );
    }

    // With a filter Cube can take, the whole Top N still goes to the Cube query
    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        select "customer_gender", "a0" from (
          select "_"."customer_gender", "_"."a0" from (
            select "customer_gender", measure("sumPrice") as "a0"
            from "public"."KibanaSampleDataEcommerce"
            group by 1
          ) "_" where not "_"."a0" is null
        ) "t" order by "a0" desc limit 2
        ;"#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let request = query_plan.as_logical_plan().find_cube_scan().request;
    assert_eq!(
        request.order,
        Some(vec![vec![
            "KibanaSampleDataEcommerce.sumPrice".to_string(),
            "desc".to_string()
        ]])
    );
    assert_eq!(request.limit, Some(2));
    assert_eq!(
        request.filters,
        Some(vec![V1LoadRequestQueryFilterItem {
            member: Some("KibanaSampleDataEcommerce.sumPrice".to_string()),
            operator: Some("set".to_string()),
            values: None,
            or: None,
            and: None,
        }])
    );
}

/// A filter select over a join of grouped subqueries differs from the join select only by the
/// filter. It must not be taken for a no-op, or the filter is left to post processing over a
/// limited join and returns too few rows.
#[tokio::test]
async fn test_wrapper_filter_over_grouped_join() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        WITH inner_query AS (
            SELECT content AS k
            FROM Logs
            GROUP BY 1
        ), outer_query AS (
            SELECT customer_gender AS k, notes AS n
            FROM KibanaSampleDataEcommerce
            GROUP BY 1, 2
        )
        SELECT DISTINCT outer_query.*
        FROM outer_query
        LEFT JOIN inner_query ON outer_query.k = inner_query.k
        WHERE inner_query.k IS NULL
        ORDER BY outer_query.k
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("LEFT JOIN"), "generated SQL: {}", sql);
    assert!(sql.contains(r#""k_1" IS NULL"#), "generated SQL: {}", sql);
}

/// A joined side whose inner alias is the outer relation's name must not take over the outer
/// relation's columns, or the join condition compares the joined side with itself.
#[tokio::test]
async fn test_wrapper_grouped_join_side_alias_equals_from_relation() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT KibanaSampleDataEcommerce.customer_gender, m2.customer_gender, m2.v
        FROM KibanaSampleDataEcommerce
        LEFT JOIN (
            SELECT customer_gender, MAX(minPrice) AS v
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ) m2 ON KibanaSampleDataEcommerce.customer_gender = m2.customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let request = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .request;
    let dimensions = request.dimensions.unwrap();
    assert!(
        dimensions[0].contains("${KibanaSampleDataEcommerce.customer_gender}"),
        "from side dimension stays on the cube: {}",
        dimensions[0]
    );
    let join = &request.subquery_joins.unwrap()[0];
    assert!(
        join.on.contains(
            r#"(${KibanaSampleDataEcommerce.customer_gender} = \"m2\".\"customer_gender\")"#
        ),
        "join condition references both sides: {}",
        join.on
    );
}

/// Same as above for a join of grouped subqueries rendered as SQL, where the joined side reuses
/// the from side's alias inside (as Metabase does with `source`)
#[tokio::test]
async fn test_wrapper_grouped_join_side_inner_alias_equals_from_alias() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        // language=PostgreSQL
        r#"
        SELECT source.customer_gender, q2.v
        FROM (
            SELECT customer_gender
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
        ) AS source
        LEFT JOIN (
            SELECT source.customer_gender, MAX(source.minPrice) AS v
            FROM KibanaSampleDataEcommerce AS source
            GROUP BY 1
        ) AS q2 ON source.customer_gender = q2.customer_gender
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(
        sql.contains(r#"ON ("source"."customer_gender" = "q2"."customer_gender")"#),
        "join condition references both sides:\n{}",
        sql
    );
}

/// Dropping a projection over a join must keep each column on its side of the join, even
/// when both sides have a column with the same name.
#[tokio::test]
async fn test_wrapper_projection_over_join_keeps_column_side() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH m1 AS (SELECT customer_gender AS g, MAX(taxful_total_price) AS v FROM KibanaSampleDataEcommerce GROUP BY 1),
             m2 AS (SELECT customer_gender AS g, MAX(minPrice) AS v FROM KibanaSampleDataEcommerce GROUP BY 1),
             m3 AS (SELECT customer_gender AS g, MAX(maxPrice) AS v FROM KibanaSampleDataEcommerce GROUP BY 1)
        SELECT x.g, x.v1, x.v2, m3.v
        FROM (SELECT m1.g AS g, m1.v AS v1, m2.v AS v2 FROM m1 LEFT JOIN m2 ON m1.g = m2.g) x
        LEFT JOIN m3 ON x.g = m3.g
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert!(sql.contains(r#""m1"."v_1" "v2""#), "{}", sql);

    let query_plan = convert_select_to_query_plan(
        r#"
        WITH inner_query AS (SELECT content AS k FROM Logs GROUP BY 1),
             outer_query AS (SELECT customer_gender AS k, notes AS n FROM KibanaSampleDataEcommerce GROUP BY 1, 2)
        SELECT * FROM (
            SELECT outer_query.*, inner_query.k AS ik
            FROM outer_query LEFT JOIN inner_query ON outer_query.k = inner_query.k
        ) t WHERE t.ik IS NULL
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;

    let sql = query_plan
        .as_logical_plan()
        .find_cube_scan_wrapped_sql()
        .wrapped_sql
        .sql;
    assert!(sql.contains(r#""outer_query"."k_1" "ik""#), "{}", sql);
    assert!(sql.contains(r#"("outer_query"."k_1" IS NULL)"#), "{}", sql);
}

/// Parse describes a statement before its placeholders are bound, so Cube is asked neither for
/// SQL nor about pre-aggregations with a placeholder in place of a value it would parse
#[tokio::test]
async fn test_wrapper_describe_only_asks_cube_nothing() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query = "SELECT DATE_TRUNC('month', order_date), customer_gender, SUM(sumPrice) * 0.0315 FROM KibanaSampleDataEcommerce WHERE order_date >= $1 GROUP BY 1, 2 ORDER BY 1, 2";
    let parse =
        |query: &str| parse_sql_to_statement(query, DatabaseProtocol::PostgreSQL, &mut None);
    let context =
        pre_aggregation_test_context_with_rollup(&["order_date", "customer_gender", "sumPrice"])
            .await;

    let stmt = StatementPlaceholderReplacer::new()
        .replace(parse(query).unwrap())
        .unwrap();
    let described = describe_statement_to_cube_query(
        stmt,
        context.meta.clone(),
        context.session.clone(),
        &mut None,
        None,
    )
    .await
    .unwrap();
    assert!(context.sql_calls().await.is_empty());
    assert!(context.pre_aggregation_match_calls().await.is_empty());

    let planned = convert_statement_to_cube_query(
        parse(&query.replace("$1", "'2024-01-01'")).unwrap(),
        context.meta.clone(),
        context.session.clone(),
        &mut None,
        None,
    )
    .await
    .unwrap();
    assert!(!context.sql_calls().await.is_empty());
    assert!(!context.pre_aggregation_match_calls().await.is_empty());
    assert_eq!(
        described.as_logical_plan().schema(),
        planned.as_logical_plan().schema()
    );
}

#[tokio::test]
async fn test_wrapper_trim_split_part_push_down() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let query_plan = convert_select_to_query_plan_customized(
        // language=PostgreSQL
        r#"
        SELECT
            TRIM(SPLIT_PART(customer_gender, ' - ', 1)) AS prefix,
            AVG(avgPrice)
        FROM KibanaSampleDataEcommerce
        GROUP BY 1
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
        vec![
            (
                "functions/TRIM".to_string(),
                "TRIM({{ args_concat }})".to_string(),
            ),
            (
                "functions/SPLITPART".to_string(),
                "SPLIT_PART({{ args_concat }})".to_string(),
            ),
        ],
    )
    .await;

    let logical_plan = query_plan.as_logical_plan();
    let sql = logical_plan.find_cube_scan_wrapped_sql().wrapped_sql.sql;
    assert!(sql.contains("TRIM(SPLIT_PART("), "{}", sql);

    let physical_plan = query_plan.as_physical_plan().await.unwrap();
    println!(
        "Physical plan: {}",
        displayable(physical_plan.as_ref()).indent()
    );
}

/// A rollup holding the members, with Cube matching no query to it
async fn pre_aggregation_test_context_without_match(members: &[&str]) -> TestContext {
    let mut config = ConfigObjImpl::default();
    config.sql_push_down_pre_aggregations = true;
    TestContext::with_config_and_meta(
        DatabaseProtocol::PostgreSQL,
        Arc::new(config),
        get_test_tenant_ctx_with_cube_store_rollups(
            vec![],
            vec![],
            vec![members
                .iter()
                .map(|member| format!("KibanaSampleDataEcommerce.{member}"))
                .collect()],
        ),
    )
    .await
}

/// A literal or a column used twice in one projected expression is one column of the inner
/// query pushed to Cube
#[tokio::test]
async fn test_wrapper_pre_aggregation_duplicate_operand() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for query in [
        "SELECT taxful_total_price + taxful_total_price AS p FROM KibanaSampleDataEcommerce ORDER BY 1",
        "SELECT (CASE WHEN taxful_total_price >= 38 THEN true ELSE false END) = true AS b FROM KibanaSampleDataEcommerce ORDER BY 1",
        "SELECT taxful_total_price + 1 + 1 AS p FROM KibanaSampleDataEcommerce ORDER BY 1",
    ] {
        let context = pre_aggregation_test_context_without_match(&["taxful_total_price"]).await;
        let wrapped_sql = wrapped_sql(&context, query).await;
        assert!(!wrapped_sql.external, "{}", query);
    }

    // Only the query pushed to Cube reads the rollup here
    let context = pre_aggregation_test_context_with_rollup(&["taxful_total_price"]).await;
    let wrapped_sql = wrapped_sql(
        &context,
        "SELECT DISTINCT taxful_total_price + taxful_total_price AS p FROM KibanaSampleDataEcommerce",
    )
    .await;
    assert!(wrapped_sql.external);
}

/// A pre-aggregation candidate that fails to convert leaves the query over the data source
/// The candidate fails because the column named `"Int64(1)"` clashes with the literal `1` in
/// its schema; once that converts, this test needs another candidate that fails
#[tokio::test]
async fn test_wrapper_pre_aggregation_unconvertible_candidate() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context_without_match(&["taxful_total_price"]).await;
    let wrapped_sql = wrapped_sql(
        &context,
        r#"SELECT p + 1 + "Int64(1)" AS q FROM (SELECT taxful_total_price AS p, 5 AS "Int64(1)" FROM KibanaSampleDataEcommerce) s ORDER BY 1"#,
    )
    .await;
    assert!(!wrapped_sql.external);
}

/// A cube query joined with a grouped subquery over another cube, both over pre-aggregations
/// in the data source: the pushed down query carries the pre-aggregations of both
#[tokio::test]
async fn test_wrapper_join_subquery_source_pre_aggregations() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(false, vec![]).await;
    let kibana = json!({ "tableName": "dev_pre_aggregations.kibana_sample_data_ecommerce_main" });
    let logs = json!({ "tableName": "dev_pre_aggregations.logs_main" });
    context
        .add_source_pre_aggregation_mock("KibanaSampleDataEcommerce", kibana.clone())
        .await;
    context
        .add_source_pre_aggregation_mock("Logs", logs.clone())
        .await;

    let wrapped_sql = wrapped_sql(
        &context,
        "SELECT k.customer_gender, l.content \
         FROM KibanaSampleDataEcommerce k \
         JOIN (SELECT content FROM Logs GROUP BY 1) l ON k.customer_gender = l.content \
         GROUP BY 1, 2",
    )
    .await;
    assert!(
        wrapped_sql.sql.contains("subqueryJoins"),
        "{}",
        wrapped_sql.sql
    );
    assert_eq!(wrapped_sql.pre_aggregations, vec![logs, kibana]);
}

/// `EXPLAIN` lists the pre-aggregations in the data source that a pushed-down query
/// reads, including those of a joined subquery
#[tokio::test]
async fn test_wrapper_source_pre_aggregations_explain() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = pre_aggregation_test_context(false, vec![]).await;
    context
        .add_source_pre_aggregation_mock(
            "KibanaSampleDataEcommerce",
            json!({
                "tableName": "dev_pre_aggregations.kibana_sample_data_ecommerce_main",
                "preAggregationId": "KibanaSampleDataEcommerce.main",
            }),
        )
        .await;
    context
        .add_source_pre_aggregation_mock(
            "Logs",
            json!({
                "tableName": "dev_pre_aggregations.logs_main",
                "preAggregationId": "Logs.main",
            }),
        )
        .await;

    let physical_plan = context
        .convert_sql_to_cube_query(
            "SELECT k.customer_gender, l.content \
             FROM KibanaSampleDataEcommerce k \
             JOIN (SELECT content FROM Logs GROUP BY 1) l ON k.customer_gender = l.content \
             GROUP BY 1, 2",
        )
        .await
        .unwrap()
        .as_physical_plan()
        .await
        .unwrap();
    let plan = format!("{}", displayable(physical_plan.as_ref()).indent());
    assert!(
        plan.contains(
            r#"CubeScanExecutionPlan, SQL: {"dataSource":"default","external":false,"preAggregations":["Logs.main","KibanaSampleDataEcommerce.main"]}"#
        ),
        "the scan runs in the data source over both rollups:\n{}",
        plan
    );
}

/// Grouping again by the same columns makes a plan an input of its own class, which must
/// not make the rewrite nest wrapped selects without end
#[tokio::test]
async fn test_wrapper_regroup_by_same_columns() {
    init_testing_logger();

    let query_plan = convert_select_to_query_plan(
        "SELECT dim_str0 FROM (SELECT dim_str0 FROM MultiTypeCube GROUP BY 1) t GROUP BY dim_str0"
            .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await;
    let logical_plan = query_plan.as_logical_plan();
    assert_eq!(
        logical_plan.expect_root_cube_scan().request.dimensions,
        Some(vec!["MultiTypeCube.dim_str0".to_string()])
    );
}

#[tokio::test]
async fn test_wrapper_rejects_watermark_param_literal() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let context = TestContext::new(DatabaseProtocol::PostgreSQL).await;

    // Cube would replace the literal's param with a refresh group's watermark
    let error = context
        .convert_sql_to_cube_query(
            r#"
            SELECT CONCAT(customer_gender, '__cube_watermark__:KibanaSampleDataEcommerce.etl') AS w
            FROM KibanaSampleDataEcommerce
            GROUP BY 1
            "#,
        )
        .await
        .expect_err("a literal that looks like a watermark param should fail");
    assert!(
        error
            .to_string()
            .contains("A query value can't start with '__cube_watermark__:'"),
        "unexpected error: {}",
        error
    );
}

/// A select pushed to Cube sends `DATE_TRUNC` keys and top-level date bounds as time dimensions
/// and date filters, and dimension equalities as filters, like the CubeScan path: rolling
/// windows and time shifts read the time dimensions of the query only.
#[tokio::test]
async fn test_wrapper_push_to_cube_time_dimension() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let order_date = "KibanaSampleDataEcommerce.order_date";
    let gender = "KibanaSampleDataEcommerce.customer_gender";
    let month = "DATE_TRUNC('month', order_date) AS k";
    let key_alias =
        Regex::new(r#""KibanaSampleDataEcommerce"\."(\w+)"(?: AS DATE\))? "k""#).unwrap();
    for (keys, filter, time_dimensions, filters, segment_reads_date) in [
        (
            month,
            "order_date >= '2024-04-01' AND order_date < '2024-07-01' \
            AND CASE WHEN (customer_gender IN ('x') OR customer_gender IS NULL) THEN FALSE ELSE TRUE END",
            json!([{
                "dimension": order_date,
                "granularity": "month",
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!(null),
            false,
        ),
        (
            "DATE_TRUNC('quarter', order_date) AS k",
            "order_date > TIMESTAMP '2024-04-01 10:00:00' AND '2024-06-30T12:30:00' >= order_date \
            AND customer_gender IN ('female', 'male')",
            json!([{
                "dimension": order_date,
                "granularity": "quarter",
                "dateRange": ["2024-04-01T10:00:00.001Z", "2024-06-30T12:30:00.000Z"],
            }]),
            json!([{ "member": gender, "operator": "equals", "values": ["female", "male"] }]),
            false,
        ),
        (
            month,
            "CAST(order_date AS DATE) >= DATE '2024-04-01' AND CAST(order_date AS DATE) <= DATE '2024-06-30'",
            json!([{
                "dimension": order_date,
                "granularity": "month",
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!(null),
            false,
        ),
        // The bounds of BETWEEN go as they are written, as on the CubeScan path
        (
            "customer_gender AS k",
            "order_date BETWEEN '2024-04-01' AND '2024-06-30' AND customer_gender = 'female'",
            json!([{ "dimension": order_date, "dateRange": ["2024-04-01", "2024-06-30"] }]),
            json!([{ "member": gender, "operator": "equals", "values": ["female"] }]),
            false,
        ),
        (
            month,
            "order_date >= '2024-04-01'",
            json!([{ "dimension": order_date, "granularity": "month" }]),
            json!([{
                "member": order_date,
                "operator": "afterOrOnDate",
                "values": ["2024-04-01T00:00:00.000Z"],
            }]),
            false,
        ),
        // Bounds apart from each other still make one range
        (
            month,
            "order_date >= '2024-04-01' AND LOWER(notes) <> 'x' AND order_date < '2024-07-01'",
            json!([{
                "dimension": order_date,
                "granularity": "month",
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!(null),
            false,
        ),
        // Two bounds of a side make two ranges, which both hold
        (
            month,
            "order_date >= '2024-04-01' AND order_date > '2024-04-01' \
            AND order_date < '2024-07-01' AND order_date <= '2024-07-01'",
            json!([
                {
                    "dimension": order_date,
                    "granularity": "month",
                    "dateRange": ["2024-04-01T00:00:00.001Z", "2024-07-01T00:00:00.000Z"],
                },
                {
                    "dimension": order_date,
                    "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
                },
            ]),
            json!(null),
            false,
        ),
        // A date filter is in milliseconds
        (
            month,
            "order_date <= '2024-06-30 23:59:59.999999'",
            json!([{ "dimension": order_date, "granularity": "month" }]),
            json!([{
                "member": order_date,
                "operator": "beforeOrOnDate",
                "values": ["2024-06-30T23:59:59.999Z"],
            }]),
            false,
        ),
        (
            month,
            "CAST(order_date AS DATE) <= DATE '2024-06-30'",
            json!([{ "dimension": order_date, "granularity": "month" }]),
            json!([{
                "member": order_date,
                "operator": "beforeDate",
                "values": ["2024-07-01T00:00:00.000Z"],
            }]),
            false,
        ),
        (
            month,
            "(order_date < '2024-05-01' OR order_date >= '2024-06-01')",
            json!([{ "dimension": order_date, "granularity": "month" }]),
            json!(null),
            true,
        ),
        (
            "CAST(DATE_TRUNC('month', order_date) AS DATE) AS k",
            "order_date >= '2024-04-01' AND order_date < '2024-07-01' AND customer_gender = 'female'",
            json!([{
                "dimension": order_date,
                "granularity": "month",
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!([{ "member": gender, "operator": "equals", "values": ["female"] }]),
            false,
        ),
        // A filter reading a subquery is split as well
        (
            month,
            "order_date BETWEEN '2024-04-01' AND '2024-06-30' \
            AND customer_gender IN (SELECT customer_gender FROM KibanaSampleDataEcommerce)",
            json!([{
                "dimension": order_date,
                "granularity": "month",
                "dateRange": ["2024-04-01", "2024-06-30"],
            }]),
            json!(null),
            false,
        ),
        // Keys Cube can't take as a time dimension leave the date range as it is
        (
            "EXTRACT(MONTH FROM order_date) AS k",
            "order_date >= '2024-04-01' AND order_date < '2024-07-01'",
            json!([{
                "dimension": order_date,
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!(null),
            false,
        ),
        (
            "DATE_TRUNC('year', order_date) AS k, DATE_TRUNC('month', order_date) AS m",
            "order_date >= '2024-04-01' AND order_date < '2024-07-01'",
            json!([{
                "dimension": order_date,
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            json!(null),
            false,
        ),
    ] {
        let groups = (1..=keys.split(", DATE_TRUNC").count()).map(|i| i.to_string());
        let query = format!(
            "SELECT {keys}, MEASURE(sumPrice) FROM KibanaSampleDataEcommerce \
            WHERE {filter} AND LOWER(customer_gender) <> 'x' \
            GROUP BY {} ORDER BY 1 DESC LIMIT 5",
            groups.collect::<Vec<_>>().join(", ")
        );
        let wrapped = convert_select_to_query_plan(query.clone(), DatabaseProtocol::PostgreSQL)
            .await
            .as_logical_plan()
            .find_cube_scan_wrapped_sql();
        let request = wrapped.request;
        assert_eq!(json!(request.time_dimensions), time_dimensions, "{query}");
        assert_eq!(json!(request.filters), filters, "{query}");
        // The scan sends a segment per conjunct left in SQL
        let segments = member_expression_sql(&request.segments);
        assert!(segments.iter().any(|sql| sql.contains("LOWER(")), "{}", query);
        let reads_date = segments.iter().any(|sql| sql.contains("order_date"));
        assert_eq!(reads_date, segment_reads_date, "{query}");

        // Cube outputs the time dimension under the alias the select reads the key by
        if let Some(granularity) = time_dimensions[0].get("granularity") {
            let granularity = granularity.as_str().unwrap();
            let sql = wrapped.wrapped_sql.sql;
            let alias = key_alias
                .captures(&sql)
                .unwrap_or_else(|| panic!("{}", sql))[1]
                .to_string();
            assert!(
                sql.contains(&format!(r#""{order_date}.{granularity}": "{alias}""#)),
                "{}",
                sql
            );
        }
    }
}

/// Every shape of conjunct kept in SQL lets the split finish, so the date range still goes to Cube
#[tokio::test]
async fn test_wrapper_push_to_cube_time_dimension_kept_conjuncts() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    for (kept, kept_sql) in [
        ("NOT (notes = 'x')", "NOT ("),
        ("notes IS NULL", "notes} IS NULL"),
        ("notes IS NOT NULL", "notes} IS NOT NULL"),
        ("notes LIKE '%a%'", "notes} LIKE"),
        ("notes ILIKE '%a%'", "notes} ILIKE"),
        ("has_subscription", "has_subscription}"),
        ("CAST(has_subscription AS BOOLEAN)", "CAST("),
        ("COALESCE(has_subscription, FALSE)", "COALESCE("),
        ("TRUE", "TRUE"),
        ("taxful_total_price NOT BETWEEN 1 AND 2", "NOT BETWEEN"),
        ("customer_gender NOT IN ('x', 'y')", "NOT IN"),
    ] {
        let query = format!(
            "SELECT DATE_TRUNC('month', order_date) AS k, MEASURE(sumPrice) \
            FROM KibanaSampleDataEcommerce \
            WHERE order_date >= '2024-04-01' AND order_date < '2024-07-01' AND {kept} \
            AND LOWER(customer_gender) <> 'x' GROUP BY 1"
        );
        let request = convert_select_to_query_plan(query.clone(), DatabaseProtocol::PostgreSQL)
            .await
            .as_logical_plan()
            .find_cube_scan_wrapped_sql()
            .request;
        assert_eq!(
            json!(request.time_dimensions),
            json!([{
                "dimension": "KibanaSampleDataEcommerce.order_date",
                "granularity": "month",
                "dateRange": ["2024-04-01T00:00:00.000Z", "2024-06-30T23:59:59.999Z"],
            }]),
            "{query}"
        );
        let segments = member_expression_sql(&request.segments);
        assert_eq!(segments.len(), 2, "{query}: {segments:?}");
        assert!(segments[0].contains(kept_sql), "{}: {:?}", query, segments);
    }
}

/// Cube orders a time dimension by its name, other members by their aliases
#[tokio::test]
async fn test_wrapper_push_to_cube_time_dimension_order() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let request = convert_select_to_query_plan(
        "SELECT DISTINCT t.k FROM (\
            SELECT DATE_TRUNC('month', order_date) AS k, customer_gender AS g, \
            MEASURE(sumPrice) AS s FROM KibanaSampleDataEcommerce \
            WHERE LOWER(customer_gender) <> 'x' GROUP BY 1, 2 ORDER BY 1 DESC, 2 LIMIT 5\
        ) t"
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .as_logical_plan()
    .find_cube_scan_wrapped_sql()
    .request;
    assert_eq!(
        request.order,
        Some(vec![
            vec![
                "KibanaSampleDataEcommerce.order_date".to_string(),
                "desc".to_string()
            ],
            vec!["customer_gender".to_string(), "asc".to_string()],
        ])
    );
    assert_eq!(request.limit, Some(5));
}

/// Cube outputs a CAST AS DATE key as a timestamp, so SQL above the select reads it as a date
#[tokio::test]
async fn test_wrapper_push_to_cube_date_key_read_above() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let inner = "SELECT CAST(order_date AS DATE) AS k, MEASURE(sumPrice) AS s \
        FROM KibanaSampleDataEcommerce WHERE LOWER(customer_gender) <> 'x' GROUP BY 1";
    let key = r#""KibanaSampleDataEcommerce"."cast_kibanasampl""#;
    for query in [
        format!("SELECT k, CAST(k AS TEXT) AS t, s FROM ({inner}) t WHERE k = DATE '2024-04-01'"),
        format!("SELECT k, SUM(s) FROM ({inner}) t GROUP BY 1 ORDER BY 1 DESC"),
        format!("SELECT t.k, u.s FROM ({inner}) t JOIN ({inner}) u ON t.k = u.k"),
    ] {
        let wrapped = convert_select_to_query_plan(query.clone(), DatabaseProtocol::PostgreSQL)
            .await
            .as_logical_plan()
            .find_cube_scan_wrapped_sql();
        assert_eq!(
            json!(wrapped.request.time_dimensions),
            json!([{ "dimension": "KibanaSampleDataEcommerce.order_date", "granularity": "day" }]),
            "{query}"
        );
        let sql = wrapped.wrapped_sql.sql;
        let casts = sql.matches(&format!("CAST({key} AS DATE)")).count();
        assert!(casts > 0 && casts == sql.matches(key).count(), "{}", sql);
    }
}

/// A rolling window is computed over the time dimension and date range of the query, so a
/// select pushed to Cube reading a rolling window measure errors when its time dimension is
/// bounded by a date filter, a second date range or a condition left in the segment
#[tokio::test]
async fn test_wrapper_push_to_cube_rolling_window_time_dimension_filter() {
    if !Rewriter::sql_push_down_enabled() {
        return;
    }
    init_testing_logger();

    let mut meta = get_test_meta();
    for measure in meta.iter_mut().flat_map(|cube| cube.measures.iter_mut()) {
        if measure.name == "KibanaSampleDataEcommerce.sumPrice" {
            measure.cumulative = Some(true);
        }
    }
    let meta = get_test_tenant_ctx_with_meta(meta);
    let month = "DATE_TRUNC('month', order_date)";
    let range = "order_date >= '2024-04-01' AND order_date < '2024-07-01'";
    let after = "order_date >= '2024-04-01'";
    let extract = "EXTRACT(MONTH FROM order_date)";
    for (key, measure, filter, error) in [
        (month, "MEASURE(sumPrice)", range, false),
        (month, "MEASURE(sumPrice)", after, true),
        (month, "COUNT(*)", after, false),
        (
            month,
            "MEASURE(sumPrice)",
            "(order_date < '2024-05-01' OR order_date >= '2024-06-01')",
            true,
        ),
        (
            "CAST(order_date AS DATE)",
            "MEASURE(sumPrice)",
            range,
            false,
        ),
        (
            extract,
            "MEASURE(sumPrice)",
            "customer_gender = 'female'",
            false,
        ),
        (extract, "MEASURE(sumPrice)", range, true),
        (extract, "COUNT(*)", range, false),
        (
            month,
            "MEASURE(sumPrice)",
            "customer_gender = 'female' GROUP BY ROLLUP(1)",
            true,
        ),
        // Two bounds of a side make a second date range, which the window does not take
        (
            month,
            "MEASURE(sumPrice)",
            "order_date >= '2024-04-01' AND order_date > '2024-04-01' \
            AND order_date < '2024-07-01' AND order_date <= '2024-07-01'",
            true,
        ),
    ] {
        // A one-sided bound is a date filter in every session, as on the CubeScan path
        for timezone in [None, Some("America/Los_Angeles")] {
            let (filter, group_by) = filter.split_once(" GROUP BY ").unwrap_or((filter, "1"));
            let query = format!(
                "SELECT {key} AS m, {measure} FROM KibanaSampleDataEcommerce \
                WHERE {filter} AND LOWER(customer_gender) <> 'x' GROUP BY {group_by}"
            );
            let session = get_test_session(DatabaseProtocol::PostgreSQL, meta.clone()).await;
            *session.state.query_timezone.write().unwrap() = timezone.map(str::to_string);
            let message = format!("{query} in {timezone:?}");
            match convert_sql_to_cube_query(&query, meta.clone(), session).await {
                Err(e) => {
                    assert!(error, "{}: {}", message, e);
                    assert!(
                        e.to_string().contains("Rolling window measures"),
                        "{}",
                        message
                    );
                }
                Ok(plan) => {
                    assert!(!error, "{}", message);
                    let request = plan.as_logical_plan().find_cube_scan_wrapped_sql().request;
                    let date_range = request
                        .time_dimensions
                        .iter()
                        .flatten()
                        .any(|td| td.date_range.is_some());
                    assert_eq!(date_range, filter == range, "{message}");
                    let date_filter = json!(request.filters).to_string().contains("afterOrOnDate");
                    assert_eq!(date_filter, filter == after, "{message}");
                }
            }
        }
    }
}
