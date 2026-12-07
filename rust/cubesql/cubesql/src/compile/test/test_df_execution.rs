//! Tests that validate that complex but self-contained queries can be executed correctly by DF

use crate::compile::{
    test::{execute_query, init_testing_logger},
    DatabaseProtocol,
};

#[tokio::test]
async fn test_join_with_coercion() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                WITH
                    t1 AS (
                        SELECT 1::int2 AS i1
                    ),
                    t2 AS (
                        SELECT 1::int4 AS i2
                    )
                    SELECT
                        *
                    FROM
                        t1 LEFT JOIN t2 ON (t1.i1 = t2.i2)
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn test_triple_join_with_coercion() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                WITH
                    t1 AS (
                        SELECT 1::int2 AS i1
                    ),
                    t2 AS (
                        SELECT 1::int4 AS i2
                    ),
                    t3 AS (
                        SELECT 1::int8 AS i3
                    )
                    SELECT
                        *
                    FROM
                        t1
                            LEFT JOIN t2 ON (t1.i1 = t2.i2)
                            LEFT JOIN t3 ON (t3.i3 = t2.i2)
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn union_all_alias_mismatch() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    foo,
    bar
FROM (
    SELECT
        'foo' as foo,
        'bar' as bar
    UNION ALL
    SELECT
        'foo' as foo,
        'bar' as qux
) t
GROUP BY
    foo, bar
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL,)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn union_all_ctes_with_type_coercion() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
WITH a AS (
    SELECT 1::bigint AS t LIMIT 1
), b AS (
    SELECT 2::bigint AS t LIMIT 1
), c AS (
    SELECT 3.5::float8 AS t LIMIT 1
)
SELECT 'A' AS l, t FROM a
UNION ALL
SELECT 'B' AS l, t FROM b
UNION ALL
SELECT 'C' AS l, t FROM c
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// See https://www.postgresql.org/docs/current/functions-math.html
#[tokio::test]
async fn test_round() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    round(42.4), -- 42
    round(42.4382, 2), -- 42.44
    round(1234.56, -1) -- 1230
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// With too few values, sample variance and standard deviation are NULL and population ones
/// are 0. See https://www.postgresql.org/docs/current/functions-aggregate.html
#[tokio::test]
async fn test_variance_too_few_values() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    n,
    VAR_SAMP(v) AS var_samp,
    VAR_POP(v) AS var_pop,
    STDDEV_SAMP(v) AS stddev_samp,
    STDDEV_POP(v) AS stddev_pop
FROM (
    SELECT 0 AS n, NULL::float8 AS v
    UNION ALL SELECT 1, 5.0::float8
    UNION ALL SELECT 2, 1.0::float8
    UNION ALL SELECT 2, 3.0::float8
) t
GROUP BY n
ORDER BY n
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// With too few values, `COVAR_SAMP` and `CORR` are NULL and `COVAR_POP` is 0 for one row.
/// See https://www.postgresql.org/docs/current/functions-aggregate.html
#[tokio::test]
async fn test_covariance_too_few_values() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    n,
    COVAR_POP(x, y) AS covar_pop,
    COVAR_SAMP(x, y) AS covar_samp,
    CORR(x, y) AS corr
FROM (
    SELECT 0 AS n, NULL::float8 AS x, NULL::float8 AS y
    UNION ALL SELECT 1, 1.0::float8, 2.0::float8
    UNION ALL SELECT 2, 1.0::float8, 2.0::float8
    UNION ALL SELECT 2, 3.0::float8, 5.0::float8
    UNION ALL SELECT 3, 1.0::float8, 2.0::float8
    UNION ALL SELECT 3, 3.0::float8, 2.0::float8
    UNION ALL SELECT 3, 5.0::float8, 2.0::float8
) t
GROUP BY n
ORDER BY n
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// A row with NULL in either argument is skipped as a whole.
#[tokio::test]
async fn test_covariance_skips_one_sided_nulls() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    COVAR_POP(x, y) AS covar_pop,
    COVAR_SAMP(x, y) AS covar_samp,
    CORR(x, y) AS corr
FROM (
    SELECT 1.0::float8 AS x, 2.0::float8 AS y
    UNION ALL SELECT NULL::float8, 100.0::float8
    UNION ALL SELECT 3.0::float8, 5.0::float8
    UNION ALL SELECT 50.0::float8, NULL::float8
    UNION ALL SELECT 4.0::float8, 5.0::float8
) t
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// `PERCENTILE_CONT` interpolates between the nearest values, ignores NULLs and is NULL for
/// an empty group. `DESC` reads the percentile from the other end.
#[tokio::test]
async fn test_percentile_cont() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    n,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) AS p50,
    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v) AS p25,
    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v DESC) AS p25_desc,
    PERCENTILE_CONT(0.0) WITHIN GROUP (ORDER BY v) AS p0,
    PERCENTILE_CONT(1) WITHIN GROUP (ORDER BY v) AS p100
FROM (
    SELECT 0 AS n, NULL::float8 AS v
    UNION ALL SELECT 1, 5.0::float8
    UNION ALL SELECT 2, 4.0::float8
    UNION ALL SELECT 2, NULL::float8
    UNION ALL SELECT 2, 1.0::float8
    UNION ALL SELECT 2, 2.0::float8
    UNION ALL SELECT 2, 10.0::float8
) t
GROUP BY n
ORDER BY n
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

/// Integer and numeric input is read as float8, as in Postgres.
#[tokio::test]
async fn test_percentile_cont_numeric_input() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
SELECT
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i) AS p50_int,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY d) AS p50_numeric
FROM (
    SELECT 1 AS i, 1.5::numeric AS d
    UNION ALL SELECT 2, 2.5::numeric
    UNION ALL SELECT 5, 4.0::numeric
    UNION ALL SELECT 7, 10.0::numeric
) t
;
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_date_part_interval() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
        SELECT
            DATE_PART('day', INTERVAL '1 year 2 month 3 day 4 hour 5 minute 6 second') AS d
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_numeric_math_scalar() {
    init_testing_logger();

    // language=PostgreSQL
    let query = r#"
        SELECT
            a % 2::numeric AS m
        FROM (
            SELECT
                5::numeric AS a
            UNION ALL
            SELECT
                3.5::numeric AS a
        ) AS t
        "#;

    insta::assert_snapshot!(
        execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_case_with_heterogeneous_then_types() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                SELECT
                    i,
                    CASE WHEN i > 1 THEN 0 WHEN i > 0 THEN i END AS c
                FROM (
                    SELECT 0::int4 AS i
                    UNION ALL
                    SELECT 1::int4 AS i
                    UNION ALL
                    SELECT 2::int4 AS i
                ) AS t
                ORDER BY i
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

/// The common type has to be picked across all branches, not from the first one: an int4
/// THEN followed by an int8 THEN must widen to int8, or the int8 value gets truncated.
#[tokio::test]
async fn test_case_with_heterogeneous_then_types_widening() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                SELECT
                    i,
                    CASE WHEN i > 1 THEN i WHEN i > 0 THEN 3000000000::int8 END AS c
                FROM (
                    SELECT 0::int4 AS i
                    UNION ALL
                    SELECT 1::int4 AS i
                    UNION ALL
                    SELECT 2::int4 AS i
                ) AS t
                ORDER BY i
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn test_case_with_heterogeneous_then_types_over_pg_catalog() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                SELECT
                    t.typname,
                    CASE WHEN t.typtype = 'd' THEN 0
                         WHEN t.typtype = 'b' THEN t.typbasetype
                         ELSE 0 END AS base
                FROM pg_catalog.pg_type t
                WHERE t.typname IN ('int4', 'text')
                ORDER BY t.typname
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn test_case_with_null_then_before_typed_then() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                SELECT
                    i,
                    CASE WHEN i > 1 THEN NULL WHEN i > 0 THEN i END AS c
                FROM (
                    SELECT 0::int4 AS i
                    UNION ALL
                    SELECT 1::int4 AS i
                    UNION ALL
                    SELECT 2::int4 AS i
                ) AS t
                ORDER BY i
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}

/// Branches that have no common type have to fail to plan, rather than reach execution
/// and panic there.
#[tokio::test]
async fn test_case_with_uncoercible_then_types() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
                SELECT
                    CASE WHEN i > 1 THEN true ELSE DATE '2022-01-01' END AS c
                FROM (SELECT 1::int4 AS i) AS t
                "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap_err()
    .to_string());
}

/// Filters over subqueries of literal SELECTs become column-free after being rewritten
/// over the literal projection, and must not be lost during filter push down.
#[tokio::test]
async fn test_filter_over_literal_subquery() {
    init_testing_logger();

    let queries = [
        "SELECT x FROM (SELECT 1 x) t WHERE x = 2",
        "SELECT x FROM (SELECT 1 x) t WHERE x = 1",
        "SELECT x FROM (SELECT 1 x) t WHERE x + 0 = 2",
        "SELECT g FROM (SELECT 'a' g UNION ALL SELECT 'b') t WHERE g = 'b'",
        "SELECT x FROM (SELECT 1 x UNION SELECT 2) t WHERE x = 2",
        "SELECT 1 x WHERE 1 = 2",
        "SELECT x FROM (SELECT 1 x) t WHERE x = NULL",
        "SELECT x FROM (SELECT 1 x) t WHERE x + NULL = 1",
    ];

    let mut results = vec![];
    for query in queries {
        let result = execute_query(query.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap();
        results.push(format!("{query}\n{result}"));
    }
    insta::assert_snapshot!(results.join("\n"));
}

/// Same as above, but the literal projection sits on top of a system table scan,
/// and column-free predicates are mixed with ones referencing a column.
#[tokio::test]
async fn test_filter_over_literal_column_of_table_scan() {
    init_testing_logger();

    let subquery = "SELECT 'a' AS c, oid FROM pg_catalog.pg_namespace";
    let predicates = [
        "c = 'b'",
        "c = 'b' AND oid > 0",
        "c = 'a' AND oid > 0",
        "c = 'a' AND oid < 0",
        "c = 'b' OR oid < 0",
        "c = 'b' OR oid > 0",
    ];

    let mut results = vec![];
    for predicate in predicates {
        let query = format!("SELECT c, oid FROM ({subquery}) AS t WHERE {predicate} ORDER BY oid");
        let result = execute_query(query.clone(), DatabaseProtocol::PostgreSQL)
            .await
            .unwrap();
        results.push(format!("{query}\n{result}"));
    }
    insta::assert_snapshot!(results.join("\n"));
}

/// An interval cast to text is formatted like PostgreSQL's default `postgres` interval style
#[tokio::test]
async fn test_interval_cast_to_text() {
    init_testing_logger();

    insta::assert_snapshot!(execute_query(
        // language=PostgreSQL
        r#"
            SELECT
                CAST(INTERVAL '1 day 2 hours' AS TEXT) AS day_time,
                CAST(INTERVAL '1 year 2 months' AS TEXT) AS year_month,
                CAST(INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.789 seconds' AS TEXT) AS month_day_nano,
                CAST(INTERVAL '-1 day -2 hours' AS TEXT) AS negative,
                CAST(INTERVAL '-1 day 2 hours' AS TEXT) AS mixed_signs,
                CAST(INTERVAL '0 seconds' AS TEXT) AS zero
        "#
        .to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await
    .unwrap());
}
