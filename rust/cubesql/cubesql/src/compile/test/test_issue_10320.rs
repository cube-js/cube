//! https://github.com/cube-js/cube/issues/10320
//! A CTE whose body is a UNION must be addressable by its name as a column qualifier
//! (e.g. `all_tables.relation_schema`), like in PostgreSQL. Felt's catalog query does this.

use crate::compile::{
    test::{execute_query, init_testing_logger},
    DatabaseProtocol,
};

#[tokio::test]
async fn test_cte_union_qualified_column() {
    init_testing_logger();

    let result = execute_query(
        // language=PostgreSQL
        r#"
            WITH a AS (SELECT 'x' AS s UNION ALL SELECT 'y')
            SELECT a.s FROM a ORDER BY a.s
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .expect("qualifying a UNION CTE column with the CTE name should plan");

    assert!(result.contains('x') && result.contains('y'), "{result}");
}

#[tokio::test]
async fn test_felt_catalog_query() {
    init_testing_logger();

    execute_query(
        // language=PostgreSQL
        r#"
            WITH
                tables AS (
                    SELECT table_name AS relation_name, table_schema AS relation_schema, 'table' AS relation_type
                    FROM information_schema.tables
                    WHERE table_type = 'BASE TABLE' AND table_schema = 'public'
                ),
                views AS (
                    SELECT table_name AS relation_name, table_schema AS relation_schema, 'view' AS relation_type
                    FROM information_schema.views
                    WHERE table_schema = 'public'
                ),
                materialized_views AS (
                    SELECT matviewname AS relation_name, schemaname AS relation_schema, 'materialized_view' AS relation_type
                    FROM pg_matviews
                    WHERE schemaname = 'public'
                ),
                all_tables AS (
                    SELECT * FROM tables
                    UNION ALL
                    SELECT * FROM views
                    UNION ALL
                    SELECT * FROM materialized_views
                )
            SELECT all_tables.*
            FROM all_tables
            JOIN pg_namespace AS n ON n.nspname = all_tables.relation_schema
            JOIN pg_class AS c ON c.relname = all_tables.relation_name
                AND c.relnamespace = n.oid
                AND c.relkind IN ('r', 'v', 'm')
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .expect("Felt catalog query should plan");
}
