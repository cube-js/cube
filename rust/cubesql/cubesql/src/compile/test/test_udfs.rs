use pretty_assertions::assert_eq;

use crate::{
    compile::{
        test::{execute_query, init_testing_logger},
        DatabaseProtocol,
    },
    CubeError,
};

#[tokio::test]
async fn test_instr() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                    instr('rust is killing me', 'r') as r1,
                    instr('rust is killing me', 'e') as r2,
                    instr('Rust is killing me', 'unknown') as r3;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+----+----+----+\n\
            | r1 | r2 | r3 |\n\
            +----+----+----+\n\
            | 1  | 18 | 0  |\n\
            +----+----+----+"
    );

    Ok(())
}

#[tokio::test]
async fn test_ends_with() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "ends_with",
        execute_query(
            "select \
                    ends_with('rust is killing me', 'me') as r1,
                    ends_with('rust is killing me', 'no') as r2
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_date() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                    DATE('2019-01-15 10:30:35.5') as r1,
                    DATE('2019-01-15') as r2,
                    DATE(CAST('2019-01-15 10:30:35' AS TIMESTAMP)) as r3;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+------------+------------+------------+\n\
            | r1         | r2         | r3         |\n\
            +------------+------------+------------+\n\
            | 2019-01-15 | 2019-01-15 | 2019-01-15 |\n\
            +------------+------------+------------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_to_date() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                    TO_DATE('2020-02-20', 'YYYY-MM-DD') as r1,
                    TO_DATE('2020-02-20', 'yyyy-MM-dd') as r2;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+------------+------------+\n\
            | r1         | r2         |\n\
            +------------+------------+\n\
            | 2020-02-20 | 2020-02-20 |\n\
            +------------+------------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_locate() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                    locate('r', 'rust is killing me') as r1,
                    locate('e', 'rust is killing me') as r2,
                    locate('unknown', 'Rust is killing me') as r3
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+----+----+----+\n\
            | r1 | r2 | r3 |\n\
            +----+----+----+\n\
            | 1  | 18 | 0  |\n\
            +----+----+----+"
    );

    Ok(())
}

#[tokio::test]
async fn test_if() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            r#"select
                if(null, true, false) as r1,
                if(true, false, true) as r2,
                if(true, 'true', 'false') as r3,
                if(true, CAST(1 as int), CAST(2 as bigint)) as c1,
                if(false, CAST(1 as int), CAST(2 as bigint)) as c2,
                if(true, CAST(1 as bigint), CAST(2 as int)) as c3
            "#
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-------+-------+------+----+----+----+\n\
            | r1    | r2    | r3   | c1 | c2 | c3 |\n\
            +-------+-------+------+----+----+----+\n\
            | false | false | true | 1  | 2  | 1  |\n\
            +-------+-------+------+----+----+----+"
    );

    Ok(())
}

#[tokio::test]
async fn test_least_single_row() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                least(100) as r0, \
                least(1, 2) as r1, \
                least(2, 1) as r2, \
                least(1.5, 2) as r3, \
                least(2, 1.5) as r4, \
                least(2.5, 2) as r5, \
                least(2, 2.5) as r6, \
                least(null, 1.5) as r7, \
                least(-1.23, 3.44, 50) as r8, \
                least(-1.23, 3.44, 4, 10, null, -5) as r9, \
                least(null, null, null) as r10
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-----+----+----+-----+-----+----+----+-----+-------+----+------+\n\
            | r0  | r1 | r2 | r3  | r4  | r5 | r6 | r7  | r8    | r9 | r10  |\n\
            +-----+----+----+-----+-----+----+----+-----+-------+----+------+\n\
            | 100 | 1  | 1  | 1.5 | 1.5 | 2  | 2  | 1.5 | -1.23 | -5 | NULL |\n\
            +-----+----+----+-----+-----+----+----+-----+-------+----+------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_least_table() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                least(t.a, t.b, t.c) as r1 FROM ( \
                    SELECT 1 as a, 2 as b, 3 as c \
                        UNION ALL \
                    SELECT 2, 1.5, null \
                        UNION ALL \
                    SELECT 0.72, -3.14, 25.5 \
                        UNION ALL \
                    SELECT 3.14159, -5.72, -25 \
                        UNION ALL \
                    SELECT null as a, null as b, null as c \
                ) as t
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-------+\n\
            | r1    |\n\
            +-------+\n\
            | 1     |\n\
            | 1.5   |\n\
            | -3.14 |\n\
            | -25   |\n\
            | NULL  |\n\
            +-------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_greatest_single_row() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                greatest(100) as r0, \
                greatest(1, 2) as r1, \
                greatest(2, 3) as r2, \
                greatest(1, 2.5) as r3, \
                greatest(3.2, 1) as r4, \
                greatest(2.5, 4) as r5, \
                greatest(5, 2.5) as r6, \
                greatest(null, 1.5) as r7, \
                greatest(-1.23, -3.44) as r8, \
                greatest(1, 2.0, null, 25) as r9, \
                greatest(null, 1.5, null, 2.7, null, 3.1, null, -5, null, 10) as r10, \
                greatest(null, null, null) as r11
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-----+----+----+-----+-----+----+----+-----+-------+----+-----+------+\n\
            | r0  | r1 | r2 | r3  | r4  | r5 | r6 | r7  | r8    | r9 | r10 | r11  |\n\
            +-----+----+----+-----+-----+----+----+-----+-------+----+-----+------+\n\
            | 100 | 2  | 3  | 2.5 | 3.2 | 4  | 5  | 1.5 | -1.23 | 25 | 10  | NULL |\n\
            +-----+----+----+-----+-----+----+----+-----+-------+----+-----+------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_greatest_table() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                greatest(t.a, t.b, t.c) as r1 FROM ( \
                    SELECT 1 as a, 2 as b, 3 as c \
                        UNION ALL \
                    SELECT 1, 2.0, null \
                        UNION ALL \
                    SELECT -3.14, .72, 25.5 \
                        UNION ALL \
                    SELECT -3.14, -5.72, -25 \
                        UNION ALL \
                    SELECT null as a, null as b, null as c \
                ) as t
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-------+\n\
            | r1    |\n\
            +-------+\n\
            | 3     |\n\
            | 2     |\n\
            | 25.5  |\n\
            | -3.14 |\n\
            | NULL  |\n\
            +-------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_ucase() -> Result<(), CubeError> {
    assert_eq!(
        execute_query(
            "select \
                ucase('super stroka') as r1
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+--------------+\n\
            | r1           |\n\
            +--------------+\n\
            | SUPER STROKA |\n\
            +--------------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_backend_pid() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_backend_pid",
        execute_query(
            "select pg_backend_pid();".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_to_char_udf() -> Result<(), CubeError> {
    insta::assert_snapshot!(
            "to_char_1",
            execute_query(
                "SELECT to_char(x, 'YYYY-MM-DD HH24:MI:SS.MS TZ') FROM (SELECT Str_to_date('2021-08-31 11:05:10.400000', '%Y-%m-%d %H:%i:%s.%f') x) e".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
        "to_char_2",
        execute_query(
            "
                SELECT to_char(x, 'YYYY-MM-DD HH24:MI:SS.MS TZ')
                FROM  (
                        SELECT Str_to_date('2021-08-31 11:05:10.400000', '%Y-%m-%d %H:%i:%s.%f') x
                    UNION ALL
                        SELECT str_to_date('2021-08-31 11:05', '%Y-%m-%d %H:%i') x
                ) e
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "to_char_3",
        execute_query(
            "
                SELECT TO_CHAR(CAST(NULL AS TIMESTAMP), 'FMDay')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-01 00:00:00' AS TIMESTAMP), 'FMDay')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-02 00:00:00' AS TIMESTAMP), 'FMDay')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-07 00:00:00' AS TIMESTAMP), 'FMDay')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-01 00:00:00' AS TIMESTAMP), 'Day')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-02 00:00:00' AS TIMESTAMP), 'Day')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-07 00:00:00' AS TIMESTAMP), 'Day')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-01 00:00:00' AS TIMESTAMP), 'FMMonth')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-03-01 00:00:00' AS TIMESTAMP), 'FMMonth')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-12-01 00:00:00' AS TIMESTAMP), 'FMMonth')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-01-01 00:00:00' AS TIMESTAMP), 'Month')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-03-01 00:00:00' AS TIMESTAMP), 'Month')
                UNION ALL
                SELECT TO_CHAR(CAST('2024-12-01 00:00:00' AS TIMESTAMP), 'Month')
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "to_char_4",
        execute_query(
            "
                SELECT TO_CHAR(CAST('2021-08-31 11:05:00' AS TIMESTAMP), 'YYYY-MM-DD HH24:MI:SS.US')
                UNION ALL
                SELECT TO_CHAR(CAST('2021-08-31 11:05:00.123' AS TIMESTAMP), 'YYYY-MM-DD HH24:MI:SS.US')
                UNION ALL
                SELECT TO_CHAR(CAST('2021-08-31 11:05:00.123456' AS TIMESTAMP), 'YYYY-MM-DD HH24:MI:SS.US')
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_regexp_substr_udf() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "regexp_substr",
        execute_query(
            "SELECT
                    regexp_substr('test@test.com', '@[^.]*') as match_dot,
                    regexp_substr('12345', '[0-9]+') as match_number,
                    regexp_substr('12345', '[0-9]+', 2) as match_number_pos_2,
                    regexp_substr(null, '@[^.]*') as source_null,
                    regexp_substr('test@test.com', null) as pattern_null,
                    regexp_substr('test@test.com', '@[^.]*', 1) as position_default,
                    regexp_substr('test@test.com', '@[^.]*', 5) as position_no_skip,
                    regexp_substr('test@test.com', '@[^.]*', 6) as position_skip,
                    regexp_substr('test@test.com', '@[^.]*', 0) as position_zero,
                    regexp_substr('test@test.com', '@[^.]*', -1) as position_negative,
                    regexp_substr('test@test.com', '@[^.]*', 100) as position_more_then_input
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "regexp_substr_column",
        execute_query(
            "SELECT r.a as input, regexp_substr(r.a, '@[^.]*') as result FROM (
                    SELECT 'test@test.com' as a
                    UNION ALL
                    SELECT 'test'
                ) as r
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_metabase_to_char_query() -> Result<(), CubeError> {
    execute_query(
        "select to_char(current_timestamp, 'YYYY-MM-DD HH24:MI:SS.MS TZ')".to_string(),
        DatabaseProtocol::PostgreSQL,
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_quote_ident() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "quote_ident",
        execute_query(
            "SELECT quote_ident('pg_catalog') i1, quote_ident('Foo bar') i2".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_current_setting() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "current_setting",
        execute_query(
            "SELECT current_setting('max_index_keys'), current_setting('search_path')".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_bool_and_or() -> Result<(), CubeError> {
    insta::assert_snapshot!(
            "test_bool_and_or",
            execute_query(
                "
                SELECT
                    bool_and(ttt) and_ttt, bool_or(ttt) or_ttt,
                    bool_and(ttf) and_ttf, bool_or(ttf) or_ttf,
                    bool_and(fff) and_fff, bool_or(fff) or_fff,
                    bool_and(ttn) and_ttn, bool_or(ttn) or_ttn,
                    bool_and(tfn) and_tfn, bool_or(tfn) or_tfn,
                    bool_and(ffn) and_ffn, bool_or(ffn) or_ffn,
                    bool_and(nnn) and_nnn, bool_or(nnn) or_nnn
                FROM (
                    SELECT true ttt, true  ttf, false fff, true ttn, true  tfn, false ffn, null::bool nnn
                    UNION ALL
                    SELECT true ttt, true  ttf, false fff, true ttn, false tfn, false ffn, null       nnn
                    UNION ALL
                    SELECT true ttt, false ttf, false fff, null ttn, null  tfn, null  ffn, null       nnn
                ) tbl
                "
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    Ok(())
}

#[tokio::test]
async fn test_pi() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pi",
        execute_query(
            "SELECT PI() AS PI".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_current_schemas_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "current_schemas_postgres",
        execute_query(
            "SELECT current_schemas(false)".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "current_schemas_including_implicit_postgres",
        execute_query(
            "SELECT current_schemas(true)".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_format_type_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "format_type",
        execute_query(
            "
                SELECT
                    t.oid,
                    t.typname,
                    format_type(t.oid, 20) ft20,
                    format_type(t.oid, 5) ft5,
                    format_type(t.oid, 4) ft4,
                    format_type(t.oid, 0) ft0,
                    format_type(t.oid, -1) ftneg,
                    format_type(t.oid, NULL::bigint) ftnull,
                    format_type(cast(t.oid as text), '5') ftstr
                FROM pg_catalog.pg_type t
                ORDER BY t.oid ASC
                ;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_datetime_precision_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_datetime_precision_simple",
        execute_query(
            "SELECT information_schema._pg_datetime_precision(1184, 3) p".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "pg_datetime_precision_types",
        execute_query(
            "
                SELECT t.oid, information_schema._pg_datetime_precision(t.oid, 3) p
                FROM pg_catalog.pg_type t
                ORDER BY t.oid ASC;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_numeric_precision_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_numeric_precision_simple",
        execute_query(
            "SELECT information_schema._pg_numeric_precision(1700, 3);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "pg_numeric_precision_types",
        execute_query(
            "
                SELECT t.oid, information_schema._pg_numeric_precision(t.oid, 3) p
                FROM pg_catalog.pg_type t
                ORDER BY t.oid ASC;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_numeric_scale_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_numeric_scale_simple",
        execute_query(
            "SELECT information_schema._pg_numeric_scale(1700, 50);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "pg_numeric_scale_types",
        execute_query(
            "
                SELECT t.oid, information_schema._pg_numeric_scale(t.oid, 10) s
                FROM pg_catalog.pg_type t
                ORDER BY t.oid ASC;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
#[cfg(debug_assertions)]
async fn test_pg_get_userbyid_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_get_userbyid",
        execute_query(
            "
                SELECT pg_get_userbyid(t.id)
                FROM information_schema.testing_dataset t
                WHERE t.id < 15;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_unnest_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
            "unnest_i64_from_table",
            execute_query(
                "SELECT unnest(r.a) FROM (SELECT ARRAY[1,2,3,4] as a UNION ALL SELECT ARRAY[5,6,7,8] as a) as r;".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "unnest_str_from_table",
            execute_query(
                "SELECT unnest(r.a) FROM (SELECT ARRAY['1', '2'] as a UNION ALL SELECT ARRAY['3', '4'] as a) as r;".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
        "unnest_i64_scalar",
        execute_query(
            "SELECT unnest(ARRAY[1,2,3,4,5]);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_generate_series_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "generate_series_i64_1",
        execute_query(
            "SELECT generate_series(-5, 5);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_f64_2",
        execute_query(
            "SELECT generate_series(-5, 5, 3);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_f64_1",
        execute_query(
            "SELECT generate_series(-5, 5, 0.5);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_empty_1",
        execute_query(
            "SELECT generate_series(-5, -10, 3);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_empty_2",
        execute_query(
            "SELECT generate_series(1, 5, 0);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    for (sql, expected) in [
        (
            "SELECT generate_series('NaN'::double precision, 5.0);",
            "start value cannot be NaN",
        ),
        (
            "SELECT generate_series(1.0, 'Infinity'::double precision);",
            "stop value cannot be infinity",
        ),
        (
            "SELECT generate_series(1.0, 5.0, '-Infinity'::double precision);",
            "step size cannot be infinity",
        ),
        (
            "SELECT generate_series(10000000000000000.0, 10000000000000004.0, 1.0);",
            "step size is below the float precision",
        ),
        (
            "SELECT generate_series(1.0, 2.0, 1e-300);",
            "step size is below the float precision",
        ),
        (
            "SELECT generate_series('2024-01-01'::date, '2024-01-02'::date, '1 hour'::interval);",
            "step size does not advance the series",
        ),
        (
            "SELECT generate_series('1969-12-01'::date, '1969-12-31'::date, '1 hour'::interval);",
            "step size does not advance the series",
        ),
        (
            "SELECT generate_series('2024-01-31'::date, '2024-03-01'::date, '1 month -29 days'::interval);",
            "step size does not advance the series",
        ),
        (
            "SELECT generate_series('2024-01-31'::timestamp, '2024-03-01'::timestamp, '1 month -29 days'::interval);",
            "step size does not advance the series",
        ),
    ] {
        let err = execute_query(sql.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .expect_err("an invalid argument must fail");
        assert!(
            err.to_string().contains(expected),
            "{} failed with an unexpected error: {}",
            sql,
            err
        );
    }

    for (name, sql) in [
        (
            "generate_series_i64_overflow",
            "SELECT generate_series(9223372036854775806, 9223372036854775807);",
        ),
        (
            "generate_series_i64_overflow_step",
            "SELECT generate_series(0, 9223372036854775807, 5000000000000000000);",
        ),
        (
            "generate_series_f64_no_drift",
            "SELECT generate_series(0, 1, 0.1);",
        ),
        (
            "generate_series_i64_negative_start_large_step",
            "SELECT generate_series(-9000000000000000000, 9000000000000000000, 5000000000000000000);",
        ),
        (
            "generate_series_timestamp_before_1970_fraction",
            "SELECT generate_series('1969-12-31 23:59:58.5'::timestamp, '1970-01-01 00:00:00.5'::timestamp, '1 second'::interval);",
        ),
        (
            "generate_series_interval_negative_as_30_day_months",
            "SELECT generate_series('2024-01-01'::date, '2024-02-01'::date, '1 month -40 days'::interval);",
        ),
        (
            "generate_series_interval_positive_as_30_day_months",
            "SELECT generate_series('2024-01-01'::timestamp, '2024-02-01'::timestamp, '-1 month 40 days'::interval);",
        ),
        (
            "generate_series_null_start",
            "SELECT generate_series(NULL::bigint, 5);",
        ),
        (
            "generate_series_null_step",
            "SELECT generate_series(1.0, 5.0, NULL::double precision);",
        ),
        (
            "generate_series_null_date",
            "SELECT generate_series('2024-07-23'::date, NULL::date);",
        ),
        // The `_rows` cases keep the input row with a NULL series value, while Postgres drops
        // it: TableFunExec pads an empty series to one row whenever another column is selected.
        (
            "generate_series_null_rows",
            "SELECT x, generate_series(x, 3) FROM (VALUES (1), (NULL), (2)) t(x);",
        ),
        (
            "generate_series_null_date_rows",
            "SELECT x, generate_series(x, '2024-07-25'::date) FROM ( \
                SELECT '2024-07-23'::date AS x UNION ALL \
                SELECT NULL::date AS x UNION ALL \
                SELECT '2024-07-24'::date AS x \
            ) t;",
        ),
    ] {
        insta::assert_snapshot!(
            name,
            execute_query(sql.to_string(), DatabaseProtocol::PostgreSQL).await?
        );
    }

    insta::assert_snapshot!(
        "generate_series_date32_2_args",
        execute_query(
            "SELECT generate_series('2024-07-23'::date, '2024-07-28'::date);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_date32_3_args_2days_interval",
        execute_query(
            "SELECT generate_series('2024-07-23'::date, '2024-07-28'::date, '2 days'::interval);"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_date32_3_args_3years_interval",
        execute_query(
            "SELECT generate_series('2016-07-23'::date, '2024-07-28'::date, '3 years'::interval);"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
            "generate_series_timestamp_2_args",
            execute_query(
                "SELECT generate_series('2024-07-23 00:00:00'::timestamp, '2024-07-28 00:00:00'::timestamp);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_2years_interval",
            execute_query(
                "SELECT generate_series('2014-07-23 00:00:00'::timestamp, '2024-10-28 00:00:00'::timestamp, '2 years'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_2months_interval",
            execute_query(
                "SELECT generate_series('2024-07-23 00:00:00'::timestamp, '2024-10-28 00:00:00'::timestamp, '2 months'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_2days_interval",
            execute_query(
                "SELECT generate_series('2024-07-23 00:00:00'::timestamp, '2024-07-28 00:00:00'::timestamp, '2 days'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_1h_30m_interval",
            execute_query(
                "SELECT generate_series('2024-07-25 00:00:00'::timestamp, '2024-07-25 12:00:00'::timestamp, '1 hours 30 minutes'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_20s_interval",
            execute_query(
                "SELECT generate_series('2024-07-25 00:00:00'::timestamp, '2024-07-25 00:01:30'::timestamp, '20 seconds'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "generate_series_timestamp_3_args_6y_5m_4d_3h_2min_1s_interval",
            execute_query(
                "SELECT generate_series('2010-01-01 00:00:00'::timestamp, '2024-07-25 00:01:30'::timestamp, '6 years 5 months 4 days 3 hours 2 minutes 1 seconds'::interval);".to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
        "pg_catalog_generate_series_i64",
        execute_query(
            "SELECT pg_catalog.generate_series(1, 5);".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "generate_series_from_table",
        execute_query(
            "select generate_series(1, oid) from pg_catalog.pg_type where oid in (16,17);"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_generate_subscripts_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
            "pg_generate_subscripts_1",
            execute_query(
                "SELECT generate_subscripts(r.a, 1) FROM (SELECT ARRAY[1,2,3] as a UNION ALL SELECT ARRAY[3,4,5]) as r;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "pg_generate_subscripts_2_forward",
            execute_query(
                "SELECT generate_subscripts(r.a, 1, false) FROM (SELECT ARRAY[1,2,3] as a UNION ALL SELECT ARRAY[3,4,5]) as r;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "pg_generate_subscripts_2_reverse",
            execute_query(
                "SELECT generate_subscripts(r.a, 1, true) FROM (SELECT ARRAY[1,2,3] as a UNION ALL SELECT ARRAY[3,4,5]) as r;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "pg_generate_subscripts_3",
            execute_query(
                "SELECT generate_subscripts(r.a, 2) FROM (SELECT ARRAY[1,2,3] as a UNION ALL SELECT ARRAY[3,4,5]) as r;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    Ok(())
}

#[tokio::test]
async fn test_pg_expandarray_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
            "pg_expandarray_value",
            execute_query(
                "SELECT (information_schema._pg_expandarray(t.a)).x FROM pg_catalog.pg_class c, (SELECT ARRAY[5, 10, 15] a) t;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    insta::assert_snapshot!(
            "pg_expandarray_index",
            execute_query(
                "SELECT (information_schema._pg_expandarray(t.a)).n FROM pg_catalog.pg_class c, (SELECT ARRAY[5, 10, 15] a) t;"
                    .to_string(),
                DatabaseProtocol::PostgreSQL
            )
            .await?
        );

    Ok(())
}

#[tokio::test]
async fn test_pg_type_is_visible_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_type_is_visible",
        execute_query(
            "
                SELECT t.oid, t.typname, n.nspname, pg_catalog.pg_type_is_visible(t.oid) is_visible
                FROM pg_catalog.pg_type t, pg_catalog.pg_namespace n
                WHERE t.typnamespace = n.oid
                ORDER BY t.oid ASC;
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_get_constraintdef_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_get_constraintdef_1",
        execute_query(
            "select pg_catalog.pg_get_constraintdef(r.oid, true) from pg_catalog.pg_constraint r;"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "pg_get_constraintdef_2",
        execute_query(
            "select pg_catalog.pg_get_constraintdef(r.oid) from pg_catalog.pg_constraint r;"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_to_regtype_pid() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_to_regtype",
        execute_query(
            "select
                    to_regtype('bool') b,
                    to_regtype('name') n,
                    to_regtype('_int4') ai,
                    to_regtype('unknown') u
                ;"
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_date_part_quarter() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "date_part_quarter",
        execute_query(
            "
                SELECT
                    t.d,
                    date_part('quarter', t.d) q
                FROM (
                    SELECT TIMESTAMP '2000-01-05 00:00:00+00:00' d UNION ALL
                    SELECT TIMESTAMP '2005-05-20 00:00:00+00:00' d UNION ALL
                    SELECT TIMESTAMP '2010-08-02 00:00:00+00:00' d UNION ALL
                    SELECT TIMESTAMP '2020-10-01 00:00:00+00:00' d
                ) t
                ORDER BY t.d ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_array_lower() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "array_lower_scalar",
        execute_query(
            "
                SELECT
                    array_lower(ARRAY[1,2,3,4,5]) v1,
                    array_lower(ARRAY[5,4,3,2,1]) v2,
                    array_lower(ARRAY[5,4,3,2,1], 1) v3
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "array_lower_column",
        execute_query(
            "
                SELECT
                    array_lower(t.v) q
                FROM (
                    SELECT ARRAY[1,2,3,4,5] as v UNION ALL
                    SELECT ARRAY[5,4,3,2,1] as v
                ) t
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "array_lower_string",
        execute_query(
            "SELECT array_lower(ARRAY['a', 'b']) v1".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_array_upper() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "array_upper_scalar",
        execute_query(
            "
                SELECT
                    array_upper(ARRAY[1,2,3,4,5]) v1,
                    array_upper(ARRAY[5,4,3]) v2,
                    array_upper(ARRAY[5,4], 1) v3
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "array_upper_column",
        execute_query(
            "
                SELECT
                    array_upper(t.v) q
                FROM (
                    SELECT ARRAY[1,2,3,4,5] as v
                    UNION ALL
                    SELECT ARRAY[5,4,3,2] as v
                    UNION ALL
                    SELECT ARRAY[5,4,3] as v
                ) t
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "array_upper_string",
        execute_query(
            "SELECT array_upper(ARRAY['a', 'b']) v1".to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_has_schema_privilege_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "has_schema_privilege",
        execute_query(
            "SELECT
                    nspname,
                    has_schema_privilege('ovr', nspname, 'CREATE') create_top,
                    has_schema_privilege('ovr', nspname, 'create') create_lower,
                    has_schema_privilege('ovr', nspname, 'USAGE') usage_top,
                    has_schema_privilege('ovr', nspname, 'usage') usage_lower
                FROM pg_namespace
                ORDER BY nspname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "has_schema_privilege_default_user",
        execute_query(
            "SELECT
                    nspname,
                    has_schema_privilege(nspname, 'CREATE') create_top,
                    has_schema_privilege(nspname, 'create') create_lower,
                    has_schema_privilege(nspname, 'USAGE') usage_top,
                    has_schema_privilege(nspname, 'usage') usage_lower
                FROM pg_namespace
                ORDER BY nspname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "has_schema_privilege_multiple",
        execute_query(
            "SELECT
                    nspname,
                    has_schema_privilege(nspname, 'create,usage') create_usage,
                    has_schema_privilege(nspname, 'usage,create') usage_create
                FROM pg_namespace
                ORDER BY nspname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_has_table_privilege_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "has_table_privilege",
        execute_query(
            "SELECT
                    relname,
                    has_table_privilege('ovr', relname, 'SELECT') \"select\",
                    has_table_privilege('ovr', relname, 'INSERT') \"insert\"
                FROM pg_class
                ORDER BY relname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "has_table_privilege_default_user",
        // + testing priveleges in lowercase
        execute_query(
            "SELECT
                    relname,
                    has_table_privilege(relname, 'select') \"select\",
                    has_table_privilege(relname, 'insert') \"insert\",
                    has_table_privilege(relname, 'delete') \"delete\"
                FROM pg_class
                ORDER BY relname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_has_any_column_privilege_postgres() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "has_any_column_privilege",
        execute_query(
            "SELECT
                    relname,
                    has_any_column_privilege('ovr', relname, 'SELECT') \"select\",
                    has_any_column_privilege('ovr', relname, 'INSERT') \"insert\",
                    has_any_column_privilege('ovr', relname, 'DELETE') \"delete\",
                    has_any_column_privilege('ovr', relname, 'UPDATE') \"update\"
                FROM pg_class
                ORDER BY relname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    insta::assert_snapshot!(
        "has_any_column_privilege_default_user",
        // + testing priveleges in lowercase
        execute_query(
            "SELECT
                    relname,
                    has_any_column_privilege(relname, 'select') \"select\",
                    has_any_column_privilege(relname, 'insert') \"insert\",
                    has_any_column_privilege(relname, 'delete') \"delete\",
                    has_any_column_privilege(relname, 'update') \"update\"
                FROM pg_class
                ORDER BY relname ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_total_relation_size() -> Result<(), CubeError> {
    insta::assert_snapshot!(
        "pg_total_relation_size",
        execute_query(
            "SELECT
                    oid,
                    relname,
                    pg_total_relation_size(oid) relsize
                FROM pg_class
                ORDER BY oid ASC
                "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_redshift_charindex() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "redshift_charindex",
        execute_query(
            r#"
                SELECT
                    charindex('d', 'abcdefg') d,
                    charindex('h', 'abcdefg') none
                ;"#
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_redshift_datediff() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "redshift_datediff",
        execute_query(
            r#"
                SELECT
                    datediff('second', CAST('2026-01-01 10:00:00.9' AS TIMESTAMP), CAST('2026-01-01 10:00:01' AS TIMESTAMP)) s,
                    datediff('minute', CAST('2026-01-01 10:00:59' AS TIMESTAMP), CAST('2026-01-01 10:01:00' AS TIMESTAMP)) mi,
                    datediff('hour', CAST('2026-01-01 10:59:59' AS TIMESTAMP), CAST('2026-01-01 11:00:00' AS TIMESTAMP)) h,
                    datediff('day', CAST('1969-12-31 23:59:00' AS TIMESTAMP), CAST('1970-01-01 00:01:00' AS TIMESTAMP)) d,
                    datediff('month', CAST('2025-12-31' AS DATE), CAST('2026-01-01' AS DATE)) mo,
                    datediff('quarter', CAST('1969-12-31' AS DATE), CAST('1970-01-01' AS DATE)) q,
                    datediff('year', CAST('2027-01-01' AS DATE), CAST('2025-12-31' AS DATE)) y
                ;"#
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_extension_udf_xirr() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "extension_udf_xirr",
        // XIRR result may differ between runs, so we truncate the result
        execute_query(
            r#"
            SELECT LEFT(XIRR(payment, date)::text, 10) AS xirr
            FROM (
                SELECT '2014-01-01'::date AS date, -10000.0 AS payment
                UNION ALL
                SELECT '2014-03-01'::date AS date, 2750.0 AS payment
                UNION ALL
                SELECT '2014-10-30'::date AS date, 4250.0 AS payment
                UNION ALL
                SELECT '2015-02-15'::date AS date, 3250.0 AS payment
                UNION ALL
                SELECT '2015-04-01'::date AS date, 2750.0 AS payment
            ) AS "t"
            "#
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_age() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "age",
        execute_query(
            r#"SELECT AGE('2025-06-09T10:09:45'::timestamp, DATE '2023-08-10') AS age;"#
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_age_xid() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "age_xid",
        execute_query(
            r#"SELECT AGE(0::xid) AS age;"#.to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_txid_current() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "txid_current",
        execute_query(
            r#"SELECT txid_current();"#.to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_is_in_recovery() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "pg_is_in_recovery",
        execute_query(
            r#"SELECT pg_is_in_recovery();"#.to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_pg_tablespace_location() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "pg_tablespace_location",
        execute_query(
            r#"SELECT pg_tablespace_location(18000::xid) AS pg_tablespace_location;"#.to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_string_agg() -> Result<(), CubeError> {
    init_testing_logger();

    assert_eq!(
        execute_query(
            "SELECT
                STRING_AGG(x, ', ') AS r1,
                STRING_AGG(DISTINCT x, ', ') AS r2,
                STRING_AGG(nothing, ', ') AS r3
            FROM (
                SELECT x, NULLIF(x, x) AS nothing
                FROM (SELECT UNNEST(ARRAY['b', 'a', 'b', 'c']) AS x) t
            ) t"
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+------------+---------+------+\n\
            | r1         | r2      | r3   |\n\
            +------------+---------+------+\n\
            | b, a, b, c | a, b, c | NULL |\n\
            +------------+---------+------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_string_agg_group_by() -> Result<(), CubeError> {
    init_testing_logger();

    // GROUP BY goes through the partial/final aggregate path, exercising
    // per-group state merges
    assert_eq!(
        execute_query(
            "SELECT k, STRING_AGG(DISTINCT x, ', ') AS r
            FROM (
                SELECT UNNEST(ARRAY[1, 1, 1, 2, 2]) AS k,
                       UNNEST(ARRAY['b', 'a', 'b', 'c', 'a']) AS x
            ) t
            GROUP BY k
            ORDER BY k"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+---+------+\n\
            | k | r    |\n\
            +---+------+\n\
            | 1 | a, b |\n\
            | 2 | a, c |\n\
            +---+------+"
    );

    Ok(())
}

/// `date_to_timestamp` has a `DATE` and a string overload. A date outside
/// 1677-09-21..2262-04-11 has no nanosecond timestamp, and both must report that as an error
/// naming the date instead of panicking or wrapping into a garbage instant.
#[tokio::test]
async fn test_date_to_timestamp_out_of_range() -> Result<(), CubeError> {
    init_testing_logger();

    assert_eq!(
        execute_query(
            "SELECT date_to_timestamp(DATE '2262-04-11') AS d, \
                date_to_timestamp('2262-04-11') AS s"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-------------------------+-------------------------+\n\
        | d                       | s                       |\n\
        +-------------------------+-------------------------+\n\
        | 2262-04-11T00:00:00.000 | 2262-04-11T00:00:00.000 |\n\
        +-------------------------+-------------------------+"
    );

    for date in ["9999-12-31", "1600-01-01"] {
        for arg in [format!("DATE '{}'", date), format!("'{}'", date)] {
            let err = execute_query(
                format!("SELECT date_to_timestamp({}) AS t", arg),
                DatabaseProtocol::PostgreSQL,
            )
            .await
            .expect_err("an out-of-range date must fail");
            assert!(
                err.to_string()
                    .contains(&format!("Date {} is out of range for a timestamp", date)),
                "date_to_timestamp({}) failed with an unexpected error: {}",
                arg,
                err
            );
        }
    }

    Ok(())
}

/// Date arithmetic and parsing whose result has no nanosecond timestamp report an error, and a
/// timestamp series stops at the end of the range instead of stepping past it.
#[tokio::test]
async fn test_timestamp_udfs_beyond_nanosecond_range() -> Result<(), CubeError> {
    init_testing_logger();

    for (sql, expected) in [
        (
            "SELECT DATE_ADD(CAST('2262-04-01 00:00:00' AS TIMESTAMP), INTERVAL '1 month') AS d",
            "Date 2262-05-01 00:00:00 is out of range for a timestamp",
        ),
        (
            "SELECT str_to_date('9999-12-31', '%Y-%m-%d') AS d",
            "Date 9999-12-31 00:00:00 is out of range for a timestamp",
        ),
    ] {
        let err = execute_query(sql.to_string(), DatabaseProtocol::PostgreSQL)
            .await
            .expect_err("an out-of-range result must fail");
        assert!(
            err.to_string().contains(expected),
            "{} failed with an unexpected error: {}",
            sql,
            err
        );
    }

    assert_eq!(
        execute_query(
            "SELECT generate_series('2262-04-09 00:00:00'::timestamp, \
                '2262-04-11 23:00:00'::timestamp, '1 day'::interval) AS t"
                .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?,
        "+-------------------------+\n\
        | t                       |\n\
        +-------------------------+\n\
        | 2262-04-09T00:00:00.000 |\n\
        | 2262-04-10T00:00:00.000 |\n\
        | 2262-04-11T00:00:00.000 |\n\
        +-------------------------+"
    );

    Ok(())
}

#[tokio::test]
async fn test_math_and_position_udfs() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "math_and_position_udfs",
        execute_query(
            "SELECT
                DEGREES(PI()) AS degrees,
                RADIANS(180) AS radians,
                SIGN(-2.5) AS sign_neg,
                SIGN(0) AS sign_zero,
                SIGN(7) AS sign_pos,
                ATAN2(1, 1) AS atan2,
                COT(1) AS cot,
                WIDTH_BUCKET(5.35, 0.024, 10.06, 5) AS bucket,
                WIDTH_BUCKET(0.5e308, -1.7e308, 1.7e308, 10) AS bucket_wide,
                ATAN2(1, NULL) AS atan2_null,
                POSITION('om' IN 'Thomas') AS position
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

/// Runs the functions over rows of a subquery, not over literals the planner can fold
#[tokio::test]
async fn test_math_and_position_udfs_over_rows() -> Result<(), CubeError> {
    init_testing_logger();

    insta::assert_snapshot!(
        "math_and_position_udfs_over_rows",
        execute_query(
            "SELECT
                x,
                DEGREES(x) AS degrees,
                RADIANS(x) AS radians,
                SIGN(x) AS sign,
                ATAN2(x, 2) AS atan2,
                COT(x) AS cot,
                WIDTH_BUCKET(x, 0, 10, 5) AS bucket,
                WIDTH_BUCKET(x, 10, 0, 5) AS bucket_reversed,
                POSITION(s IN 'äbc') AS position
            FROM (
                SELECT -1.0 AS x, 'b' AS s
                UNION ALL SELECT 0.0, ''
                UNION ALL SELECT 2.0, 'c'
                UNION ALL SELECT 10.0, 'z'
                UNION ALL SELECT NULL, NULL
            ) AS t
            ORDER BY x NULLS LAST
            "
            .to_string(),
            DatabaseProtocol::PostgreSQL
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn test_math_udf_errors() -> Result<(), CubeError> {
    init_testing_logger();

    for (query, error) in [
        (
            "SELECT WIDTH_BUCKET(x, 0, 10, 0) FROM (SELECT 1.0 AS x) t",
            "count must be greater than zero",
        ),
        (
            "SELECT WIDTH_BUCKET(x, 5, 5, 3) FROM (SELECT 1.0 AS x) t",
            "lower bound cannot equal upper bound",
        ),
        (
            "SELECT WIDTH_BUCKET(x, 0, 10, 3) FROM (SELECT CAST('NaN' AS DOUBLE PRECISION) AS x) t",
            "operand, lower bound, and upper bound cannot be NaN",
        ),
        (
            "SELECT WIDTH_BUCKET(x, 0, 1, 2147483647) FROM (SELECT 2.0 AS x) t",
            "integer out of range",
        ),
        (
            "SELECT WIDTH_BUCKET(x, 0, 10, 3000000000) FROM (SELECT 1.0 AS x) t",
            "integer out of range",
        ),
        (
            "SELECT DEGREES(x) FROM (SELECT 1e308 AS x) t",
            "value out of range: overflow",
        ),
        (
            "SELECT RADIANS(x) FROM (SELECT 1e-322 AS x) t",
            "value out of range: underflow",
        ),
        (
            "SELECT COT(x) FROM (SELECT CAST('Infinity' AS DOUBLE PRECISION) AS x) t",
            "input is out of range",
        ),
    ] {
        let result = execute_query(query.to_string(), DatabaseProtocol::PostgreSQL).await;
        let message = result.expect_err(query).to_string();
        assert!(
            message.contains(error),
            "{}: expected '{}', got '{}'",
            query,
            error,
            message
        );
    }

    Ok(())
}
