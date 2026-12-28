//! Functions with Trino's names. Unless a comment says otherwise, the results are those of Trino 444.

use super::lake::Lake;
use super::tests::{
    is_cluster, long, longs, plan, query, query_error, scanned, string, TestResult,
};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::table::TableValue;
use datafusion::arrow::array::{ArrayRef, Date32Array, StringArray, TimestampMicrosecondArray};
use iceberg::spec::{PrimitiveType, Transform, Type};
use pretty_assertions::assert_eq;
use std::sync::Arc;

pub async fn trino_functions(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let time = |text: &str| format!("TIMESTAMP '{text}'");
    let diff = |unit: &str, from: &str, to: &str| {
        format!("date_diff('{unit}', {}, {})", time(from), time(to))
    };
    let add =
        |unit: &str, count: i64, to: &str| format!("to_iso8601(date_add('{unit}', {count}, {to}))");
    let read = |text: &str| format!("to_iso8601(from_iso8601_timestamp('{text}'))");
    let in_zone =
        |text: &str, zone: &str| format!("to_iso8601(with_timezone({}, '{zone}'))", time(text));
    let json = |json: &str, path: &str| format!("json_extract_scalar('{json}', '{path}')");
    let nested = r#"{"a":{"b":[1,"x",null,true,1.10,1e3,{"c":"é"}]},"a b":2,"0":3}"#;

    let results = [
        // The last day of a month completes the month.
        (
            diff("month", "2024-01-31 00:00:00", "2024-02-29 00:00:00"),
            Some("1"),
        ),
        (
            diff("month", "2024-01-31 12:00:00", "2024-02-29 11:00:00"),
            Some("0"),
        ),
        (
            diff("month", "2024-02-29 00:00:00", "2024-01-31 00:00:00"),
            Some("-1"),
        ),
        (
            diff("month", "2024-01-15 00:00:00", "2024-02-14 00:00:00"),
            Some("0"),
        ),
        (
            diff("quarter", "2023-11-30 00:00:00", "2024-02-29 00:00:00"),
            Some("1"),
        ),
        (
            diff("year", "2024-02-29 00:00:00", "2025-02-28 00:00:00"),
            Some("1"),
        ),
        (
            diff("year", "2023-03-01 00:00:00", "2024-02-29 00:00:00"),
            Some("0"),
        ),
        (
            diff("week", "2024-01-08 00:00:00", "2024-01-01 00:00:01"),
            Some("0"),
        ),
        (
            diff("DAY", "2024-01-08 00:00:00", "2024-01-01 00:00:01"),
            Some("-6"),
        ),
        (
            diff(
                "second",
                "1969-12-31 23:59:59.9995",
                "1970-01-01 00:00:00.9994",
            ),
            Some("1"),
        ),
        (
            diff(
                "millisecond",
                "2024-01-01 00:00:00.0009",
                "2024-01-01 00:00:00.0011",
            ),
            Some("1"),
        ),
        (
            "date_diff('day', DATE '2024-01-01', TIMESTAMP '2024-01-03 05:00:00')".to_string(),
            Some("2"),
        ),
        ("date_diff('day', NULL, NOW())".to_string(), None),
        (
            add("month", 1, "TIMESTAMP '2024-01-31 10:00:00.5'"),
            Some("2024-02-29T10:00:00.500"),
        ),
        (add("month", -1, "DATE '2024-03-31'"), Some("2024-02-29")),
        (add("year", 1, "DATE '2024-02-29'"), Some("2025-02-28")),
        (add("quarter", 1, "DATE '2024-01-31'"), Some("2024-04-30")),
        (add("day", -1, "DATE '9999-12-31'"), Some("9999-12-30")),
        (
            add("day", 1, "'2024-01-31 10:00:00'"),
            Some("2024-02-01T10:00:00.000"),
        ),
        (add("week", 2, "DATE '2024-01-31'"), Some("2024-02-14")),
        (
            add("hour", -168, "TIMESTAMP '2024-01-31 10:00:00'"),
            Some("2024-01-24T10:00:00.000"),
        ),
        // It also takes an interval, unlike in Trino.
        (
            "to_iso8601(date_add(TIMESTAMP '2024-01-31 10:00:00', INTERVAL '15 minute'))"
                .to_string(),
            Some("2024-01-31T10:15:00.000"),
        ),
        (read("2024"), Some("2024-01-01T00:00:00.000")),
        (read("2024-5-6"), Some("2024-05-06T00:00:00.000")),
        (read("2024-05-06T"), Some("2024-05-06T00:00:00.000")),
        (read("2024-05-06T07"), Some("2024-05-06T07:00:00.000")),
        (read("2024-05-06T07.5"), Some("2024-05-06T07:30:00.000")),
        (
            read("2024-05-06t07:08:09,5z"),
            Some("2024-05-06T07:08:09.500"),
        ),
        // Trino returns the time with its zone and without microseconds.
        (
            read("2024-05-06T07:08:09.123456+02:00"),
            Some("2024-05-06T05:08:09.123456"),
        ),
        (
            read("2024-05-06T07:08:09-0230"),
            Some("2024-05-06T09:38:09.000"),
        ),
        (
            read("2024-05-06T07:08:09+02"),
            Some("2024-05-06T05:08:09.000"),
        ),
        ("to_iso8601(from_iso8601_timestamp(NULL))".to_string(), None),
        (
            "to_iso8601(TIMESTAMP '2024-01-31 10:00:00.123456')".to_string(),
            Some("2024-01-31T10:00:00.123456"),
        ),
        (
            in_zone("2024-01-31 10:00:00.123", "UTC"),
            Some("2024-01-31T10:00:00.123Z"),
        ),
        // The same moments as in Trino, which writes them with the offset of the zone.
        (
            in_zone("2024-01-31 10:00:00", "+02:00"),
            Some("2024-01-31T08:00:00.000Z"),
        ),
        (
            in_zone("2024-03-10 02:30:00", "America/New_York"),
            Some("2024-03-10T07:30:00.000Z"),
        ),
        (
            in_zone("2024-11-03 01:30:00", "America/New_York"),
            Some("2024-11-03T05:30:00.000Z"),
        ),
        (json(nested, "$.a.b[0]"), Some("1")),
        (json(nested, "$.a.b[1]"), Some("x")),
        (json(nested, "$.a.b[2]"), None),
        (json(nested, "$.a.b[3]"), Some("true")),
        (json(nested, "$.a.b[4]"), Some("1.10")),
        (json(nested, "$.a.b.5"), Some("1e3")),
        (json(nested, r#"$["a"].b[6].c"#), Some("é")),
        (json(nested, "$.a.b[7]"), None),
        (json(nested, "$.a.b.c"), None),
        (json(nested, "$.a"), None),
        (json(nested, r#"$["a b"]"#), Some("2")),
        (json(nested, "$[0]"), Some("3")),
        (json(r#"{"é":{"年":1}}"#, "$.é[年]"), Some("1")),
        (json("5", "$"), Some("5")),
        (json("", "$"), None),
        (json("{bad", "$.a"), None),
        // What comes after the value isn't read.
        (json(r#"{"a":1,"a":2, bad"#, "$.a"), Some("1")),
        ("try(CAST('x' AS INT))".to_string(), None),
        ("try(CAST('12' AS INT))".to_string(), Some("12")),
        ("try(json_extract_scalar('{bad', '$.a'))".to_string(), None),
    ];
    for (expression, expected) in results {
        let sql = format!("SELECT CAST({expression} AS TEXT)");
        assert_eq!(query(service, &sql).await, rows(&[expected]), "{}", sql);
    }

    let errors = [
        (
            "date_diff('microsecond', NOW(), NOW())",
            "'microsecond' is not a unit of time",
        ),
        (
            "date_diff('day', 1, 2)",
            "date_diff takes a unit and two dates or timestamps",
        ),
        (
            "date_add('hour', 1, DATE '2024-01-31')",
            "Can't add 'hour' to a date",
        ),
        (
            "date_diff('hour', TIME '10:00:00', TIME '12:00:00')",
            "date_diff takes a unit and two dates or timestamps",
        ),
        ("date_add('day', 9999999999, NOW())", "out of range"),
        ("date_add('day', 2000000000, DATE '2024-01-01')", "overflow"),
        ("date_add('month', 2000000000, NOW())", "out of range"),
        (
            "date_add('month', 2000000000, DATE '2024-01-01')",
            "overflow",
        ),
        (
            "to_iso8601(CAST(DATE '9999-12-31' AS TIMESTAMP))",
            "exceeds",
        ),
        (
            "date_diff('day', DATE '2024-01-01', DATE '9999-12-31')",
            "exceeds",
        ),
        (
            "from_iso8601_timestamp('2024-05-06 07:08:09')",
            "is not an ISO 8601 timestamp",
        ),
        (
            "from_iso8601_timestamp('2024-05-06T24:00:00')",
            "is not an ISO 8601 timestamp",
        ),
        (
            "from_iso8601_timestamp('2024-05-06Z')",
            "is not an ISO 8601 timestamp",
        ),
        (
            "from_iso8601_timestamp('2024-02-30')",
            "is not an ISO 8601 timestamp",
        ),
        ("from_iso8601_timestamp('1500-01-01')", "is out of range"),
        (
            "with_timezone(NOW(), 'Mars/X')",
            "'Mars/X' is not a time zone",
        ),
        ("json_extract_scalar('{}', '$.*')", "Invalid JSON path"),
        ("json_extract_scalar('{}', 'a')", "Invalid JSON path"),
        // In Trino, `try` returns `NULL` here too.
        ("try(json_extract_scalar('{}', '$.*'))", "Invalid JSON path"),
        ("json_extract_scalar('{}', '$.a.')", "Invalid JSON path"),
        ("json_extract_scalar('{}', '$.a[-1]')", "Invalid JSON path"),
        (
            "try(1 / 0)",
            "try takes a column, CAST or json_extract_scalar",
        ),
    ];
    for (expression, expected) in errors {
        let sql = format!("SELECT CAST({expression} AS TEXT)");
        let error = query_error(service, &sql).await;
        assert!(error.contains(expected), "{}\n{}", sql, error);
    }

    // On rows of a table of Cube Store itself.
    service.exec_query("CREATE SCHEMA trino").await?;
    let create = "CREATE TABLE trino.events (id int, city text, at timestamp, name text, ok boolean, ms double)";
    service.exec_query(create).await?;
    let insert = r#"INSERT INTO trino.events (id, city, at, name, ok, ms) VALUES
        (1, 'Oslo', '2024-01-02T00:00:00Z', '{"n":"b"}', true, 1),
        (2, 'Oslo', '2024-01-01T00:00:00Z', '{"n":"a"}', false, 2),
        (3, 'Oslo', NULL, '{"n":"c"}', true, 3),
        (4, 'Rome', '2024-01-05T12:00:00Z', NULL, NULL, 4),
        (5, 'Rome', '2024-01-04T00:00:00Z', '2024-01-04', true, 4),
        (6, 'Bern', NULL, 'x', false, 5)"#;
    service.exec_query(insert).await?;
    let sql =
        "SELECT city, min_by(id, at), max_by(name, at), count_if(ok), approx_percentile(ms, 0.5), \
               date_diff('hour', min(at), max(at)), max(json_extract_scalar(name, '$.n')) \
               FROM trino.events GROUP BY 1 ORDER BY 1";
    let expected = [
        // Rows without a time count for neither `min_by` nor `max_by`.
        ("Bern", None, None, 0, 5.0, None, None),
        (
            "Oslo",
            Some(2),
            Some(r#"{"n":"b"}"#),
            2,
            2.0,
            Some(24),
            Some("c"),
        ),
        ("Rome", Some(5), None, 1, 4.0, Some(36), None),
    ];
    assert_eq!(query(service, sql).await, rows(&expected));
    let sql =
        "SELECT to_iso8601(date_add('day', id, at)), to_iso8601(with_timezone(at, 'Asia/Tokyo')) \
               FROM trino.events WHERE at >= from_iso8601_timestamp('2024-01-02') ORDER BY id";
    let expected = [
        ("2024-01-03T00:00:00.000", "2024-01-01T15:00:00.000Z"),
        ("2024-01-09T12:00:00.000", "2024-01-05T03:00:00.000Z"),
        ("2024-01-09T00:00:00.000", "2024-01-03T15:00:00.000Z"),
    ];
    assert_eq!(query(service, sql).await, rows(&expected));
    let sql = "SELECT city, count_if(ok) FROM trino.events GROUP BY 1 ORDER BY 2 DESC LIMIT 1";
    assert_eq!(query(service, sql).await, rows(&[("Oslo", 2)]));
    let sql = "SELECT try(CAST(name AS TIMESTAMP)) IS NULL FROM trino.events ORDER BY id";
    let is_null = [true, true, true, true, false, true];
    assert_eq!(query(service, sql).await, rows(&is_null));

    let error = query_error(
        service,
        "SELECT from_iso8601_timestamp(city) FROM trino.events",
    )
    .await;
    assert!(error.contains("is not an ISO 8601 timestamp"), "{}", error);
    let error = query_error(service, "SELECT date_diff(city, at, at) FROM trino.events").await;
    assert!(error.contains("must be a constant"), "{}", error);
    let error = query_error(service, "SELECT min_by(id, at) OVER () FROM trino.events").await;
    assert!(error.contains("min_by doesn't support OVER"), "{}", error);
    Ok(())
}

/// The shape of queries that find requests in a log of events.
pub async fn iceberg_trino_functions(service: Box<dyn SqlClient>) -> TestResult {
    const FILES: i64 = 6;
    const ROWS: i64 = 2000;
    const REQUESTS: i64 = 700;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let columns = vec![
        ("request", long()),
        ("at", Type::Primitive(PrimitiveType::Timestamp)),
        ("event", string()),
        ("context", string()),
        ("hour", string()),
        ("day", Type::Primitive(PrimitiveType::Date)),
    ];
    let by_hour = Some(("hour", Transform::Identity));
    lake.create_table("events", columns, by_hour).await;
    // 2026-12-22T10:00:00Z
    let start = 1_797_933_600_000_000;
    for file in 0..FILES {
        let ids = file * ROWS..(file + 1) * ROWS;
        // Events of a request are in all files, and a later one has an earlier time in some.
        let at = ids
            .clone()
            .map(|id| start + id * 7919 % (FILES * ROWS) * 1000);
        let is_start = |id: i64| id % 3 == 0;
        let events = ids
            .clone()
            .map(|id| Some(if is_start(id) { "start" } else { "other" }));
        let contexts = ids
            .clone()
            .map(|id| (id % 5 > 0).then(|| format!(r#"{{"id":{id}}}"#)));
        let hour = format!("2026-12-22T{}", 10 + file % 2);
        let columns: Vec<ArrayRef> = vec![
            longs(ids.clone().map(|id| id % REQUESTS)),
            Arc::new(TimestampMicrosecondArray::from_iter_values(at)),
            Arc::new(StringArray::from_iter(events)),
            Arc::new(StringArray::from_iter(contexts)),
            Arc::new(StringArray::from_iter_values(ids.clone().map(|_| &hour))),
            // 2026-12-22 or the day after it.
            Arc::new(Date32Array::from_iter_values(
                ids.map(|_| 20_809 + (file % 2) as i32),
            )),
        ];
        lake.append("events", columns).await;
    }

    let results = |aggregates: &str| {
        format!("SELECT request, {aggregates} FROM lake.db.events GROUP BY 1 ORDER BY 1")
    };
    let sql = results(
        "min_by(context, at) FILTER (WHERE event = 'start'), max_by(context, at), count_if(event = 'start'), \
         date_diff('millisecond', min(at), max(at)), min_by(DISTINCT context, at)",
    );
    let expected = results(
        "first_value(context ORDER BY at) FILTER (WHERE event = 'start'), last_value(context ORDER BY at), \
         count(*) FILTER (WHERE event = 'start'), \
         CAST(round((date_part('epoch', max(at)) - date_part('epoch', min(at))) * 1000) AS BIGINT), \
         first_value(context ORDER BY at)",
    );
    let result = query(service, &sql).await;
    assert_eq!(result.len(), REQUESTS as usize);
    assert!(result.iter().any(|row| row[1] == TableValue::Null));
    assert_eq!(result, query(service, &expected).await);
    if is_cluster(service) {
        let plan = plan(service, &sql).await;
        assert!(plan.contains("DistributedExec"), "{}", plan);
    }

    let sql = "SELECT count_if(request < 0), max_by(event, at), approx_percentile(request, 0.5) \
               FROM lake.db.events WHERE request < 0";
    assert_eq!(query(service, sql).await, rows(&[(0, NULL, NULL)]));
    let sql = "SELECT approx_percentile(request, 0.5), approx_percentile(request, 0.9) \
               FROM lake.db.events WHERE request < 100";
    match query(service, sql).await[0][..] {
        [TableValue::Float(median), TableValue::Float(high)] => {
            assert!((47.0..52.0).contains(&median.0), "{}", median);
            assert!((87.0..92.0).contains(&high.0), "{}", high);
        }
        ref row => panic!("Expected two numbers, got {:?}", row),
    }

    let sql = "SELECT count(*), max(try(json_extract_scalar(context, '$.id'))) FROM lake.db.events \
               WHERE from_iso8601_timestamp(concat(hour, ':00:00')) >= date_trunc('hour', date_add('hour', 1, from_iso8601_timestamp('2026-12-22T10:20:00.000Z'))) \
               AND with_timezone(at, 'UTC') >= from_iso8601_timestamp('2026-12-22T10:00:00.000Z')";
    assert_eq!(
        query(service, sql).await,
        rows(&[(FILES / 2 * ROWS, "7999")])
    );

    let sql = "SELECT max(to_iso8601(date_add('day', 1, at))) FROM lake.db.events";
    let last = "2026-12-23T10:00:11.999";
    assert_eq!(query(service, sql).await, rows(&[last]));

    // Files are skipped only by a filter of the column itself with a constant of its type.
    for (filter, files) in [
        ("from_iso8601_timestamp(concat(hour, ':00:00')) >= from_iso8601_timestamp('2026-12-22T11')", FILES),
        ("hour >= '2026-12-22T11'", FILES / 2),
        ("day >= from_iso8601_timestamp('2026-12-23')", FILES),
        ("day >= CAST(from_iso8601_timestamp('2026-12-23') AS DATE)", FILES / 2),
    ] {
        let sql = format!("SELECT count(*) FROM lake.db.events WHERE {filter}");
        // Before the query, whose results workers can use again.
        let plan = plan(service, &sql).await;
        assert_eq!(scanned(&plan, "files"), files as usize, "{}: {}", filter, plan);
        assert_eq!(query(service, &sql).await, rows(&[FILES / 2 * ROWS]), "{}", filter);
    }
    Ok(())
}
