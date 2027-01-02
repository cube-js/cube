//! `CREATE TABLE ... AS SELECT` of Cube Store's own tables, which can read tables of all kinds.

use super::lake::Lake;
use super::tests::{
    create_orders, is_cluster, long, longs, query, query_error, string, strings, TestResult,
};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::table::{Row, TableValue};
use futures::future::try_join_all;
use pretty_assertions::assert_eq;
use std::time::Duration;

async fn run(service: &dyn SqlClient, statements: &[&str]) {
    for sql in statements {
        query(service, sql).await;
    }
}

/// Names and types of the columns.
async fn columns(service: &dyn SqlClient, table: &str) -> Vec<Vec<TableValue>> {
    let sql = format!(
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{}'",
        table
    );
    query(service, &sql).await
}

pub async fn create_table_as_select(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    run(
        service,
        &[
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.types (id int, name text, at timestamp, amount decimal(10, 2), ratio float, is_new boolean, code bytes)",
            "INSERT INTO pre.types (id, name, at, amount, ratio, is_new, code) VALUES (1, '', '2026-01-02T03:04:05.678Z', 10.25, 0.5, true, X'00ff'), (2, NULL, NULL, NULL, NULL, NULL, NULL)",
        ],
    )
    .await;

    // Of Cube Store's tables alone. Empty text stays what it is.
    let created = query(
        service,
        "CREATE TABLE pre.types_copy AS SELECT * FROM pre.types",
    )
    .await;
    assert_eq!(created.len(), 1);
    let own = query(service, "SELECT * FROM pre.types ORDER BY id").await;
    let sql = "SELECT * FROM pre.types_copy ORDER BY id";
    assert_eq!(query(service, sql).await, own);
    assert_eq!(
        columns(service, "types_copy").await,
        columns(service, "types").await
    );

    // Of the state of Cube Store.
    run(
        service,
        &["CREATE TABLE pre.state AS SELECT t.id, t.table_name, t.created_at, i.table_schema, p.active FROM system.tables t JOIN information_schema.tables i ON i.table_name = t.table_name JOIN system.indexes x ON x.table_id = t.id JOIN system.partitions p ON p.index_id = x.id WHERE t.table_name = 'types'"],
    )
    .await;
    let sql = "SELECT table_name, table_schema, active FROM pre.state";
    assert_eq!(query(service, sql).await, rows(&[("types", "pre", true)]));

    // Digits after the decimal point are rounded, those before it have to fit.
    run(
        service,
        &["CREATE TABLE pre.rounded AS SELECT CAST('0.123456789012' AS decimal(38, 12)) a, CAST('12345678901234567.8' AS decimal(27, 8)) b, CAST('12345678901234567890.25' AS decimal(27, 2)) c"],
    )
    .await;
    let sql = "SELECT CAST(a AS text), CAST(b AS text), CAST(c AS text) FROM pre.rounded";
    let expected = rows(&[(
        "0.1234567890",
        "12345678901234567.8000000000",
        "12345678901234567890.25",
    )]);
    assert_eq!(query(service, sql).await, expected);

    // Two cleanups can drop an old table at the same time.
    let sql = "DROP TABLE IF EXISTS pre.state";
    try_join_all((0..4).map(|_| service.exec_query(sql))).await?;
    assert!(columns(service, "state").await.is_empty());

    // Of both kinds, with everything that a pre-aggregation has.
    run(
        service,
        &[
            "CREATE TABLE pre.cities (city text, country text)",
            "INSERT INTO pre.cities (city, country) VALUES ('Paris', 'FR'), ('Rome', 'IT'), ('Oslo', 'NO')",
            "CREATE TABLE `pre`.`rollup_1` WITH (build_range_end = '2026-02-01T00:00:00.000') AS (SELECT c.country `orders__country`, o.city `orders__city`, sum(o.amount) `orders__amount`, count(*) `orders__count`, approx_set(o.id) `orders__ids` FROM lake.db.orders o LEFT JOIN pre.cities c ON c.city = o.city GROUP BY 1, 2 ORDER BY 3) AGGREGATIONS (sum(`orders__amount`), sum(`orders__count`), merge(`orders__ids`)) INDEX by_city (`orders__city`) AGGREGATE INDEX by_country (`orders__country`)",
        ],
    )
    .await;
    let sql = "SELECT orders__country, orders__city, orders__amount, orders__count FROM pre.rollup_1 ORDER BY 1";
    let expected = [
        ("FR", "Paris", 30, 2),
        ("IT", "Rome", 40, 1),
        ("NO", "Oslo", 30, 1),
    ];
    assert_eq!(query(service, sql).await, rows(&expected));
    let sql = "SELECT sum(orders__amount) FROM pre.rollup_1 WHERE orders__city = 'Oslo'";
    assert_eq!(query(service, sql).await, rows(&[30]));
    let sql = "SELECT orders__country, sum(orders__count), cardinality(merge(orders__ids)) FROM pre.rollup_1 GROUP BY 1 ORDER BY 1";
    let expected = [("FR", 2, 2), ("IT", 1, 1), ("NO", 1, 1)];
    assert_eq!(query(service, sql).await, rows(&expected));
    let sql = "SELECT i.name FROM system.indexes i JOIN system.tables t ON i.table_id = t.id WHERE t.table_name = 'rollup_1' ORDER BY 1";
    assert_eq!(
        query(service, sql).await,
        rows(&["by_city", "by_country", "default"])
    );
    let sql = "SELECT build_range_end IS NOT NULL FROM information_schema.tables WHERE table_name = 'rollup_1'";
    assert_eq!(query(service, sql).await, rows(&[true]));
    // The new table is as good as any other for the next one.
    run(
        service,
        &["CREATE TABLE pre.rollup_2 AS SELECT orders__country, merge(orders__ids) ids FROM pre.rollup_1 GROUP BY 1"],
    )
    .await;
    let sql = "SELECT cardinality(merge(ids)) FROM pre.rollup_2";
    assert_eq!(query(service, sql).await, rows(&[4]));

    // Columns have the types of all branches of a union, not of the first one.
    for table in ["pre.union_types", "lake.db.union_types"] {
        let create = format!("CREATE TABLE {table} AS (SELECT city, NULL AS orders, CAST(1 AS decimal(10, 1)) AS amount FROM pre.cities WHERE city = 'Oslo' UNION ALL SELECT city, count(*), CAST(1.25 AS decimal(10, 2)) FROM pre.cities WHERE city = 'Rome' GROUP BY 1)");
        run(service, &[&create]).await;
        let sql = format!("SELECT sum(orders), CAST(sum(amount) AS text) FROM {table}");
        let sums = vec![vec![
            TableValue::Int(1),
            TableValue::String("2.25".to_string()),
        ]];
        assert_eq!(query(service, &sql).await, sums);
    }

    // No rows, a limited number of rows, and one row that needs no table.
    for (select, expected) in [
        ("SELECT city, amount FROM lake.db.orders WHERE id > 10", 0),
        ("SELECT city FROM pre.cities WHERE city = 'Bergen'", 0),
        ("SELECT id FROM lake.db.orders ORDER BY id DESC LIMIT 2", 2),
        ("SELECT 1 AS one, NULL AS nothing", 1),
    ] {
        run(
            service,
            &[&format!("CREATE TABLE pre.small AS ({})", select)],
        )
        .await;
        let sql = "SELECT count(*) FROM pre.small";
        assert_eq!(query(service, sql).await, rows(&[expected]), "{}", select);
        run(service, &["DROP TABLE pre.small"]).await;
    }
    run(
        service,
        &["CREATE TABLE pre.last AS SELECT id FROM lake.db.orders ORDER BY id DESC LIMIT 1"],
    )
    .await;
    assert_eq!(query(service, "SELECT id FROM pre.last").await, rows(&[4]));

    // Here the order decides which row of a city stays.
    let sql = "CREATE TABLE pre.latest AS (SELECT DISTINCT ON (city) city, id FROM lake.db.orders ORDER BY city, id DESC)";
    query(service, sql).await;
    let sql = "SELECT id FROM pre.latest ORDER BY 1";
    assert_eq!(query(service, sql).await, rows(&[2, 3, 4]));

    let sql = "CREATE TABLE IF NOT EXISTS pre.last AS SELECT id FROM lake.db.orders";
    query(service, sql).await;
    assert_eq!(
        query(service, "SELECT count(*) FROM pre.last").await,
        rows(&[1])
    );
    let sql = "CREATE TABLE IF NOT EXISTS pre.first AS SELECT id FROM lake.db.orders WHERE id = 1";
    query(service, sql).await;
    assert_eq!(query(service, "SELECT id FROM pre.first").await, rows(&[1]));
    Ok(())
}

pub async fn create_table_as_select_errors(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    run(
        service,
        &[
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.n (n int, text text)",
            "INSERT INTO pre.n (n, text) VALUES (0, '1'), (1, 'x'), (2, NULL)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "CREATE TABLE pre.t AS SELECT a.n, b.n FROM pre.n a JOIN pre.n b ON a.n = b.n",
            "'n'",
        ),
        (
            "CREATE TABLE pre.t (n int) AS SELECT n FROM pre.n",
            "a list of columns",
        ),
        (
            "CREATE TABLE pre.t AS (SELECT n FROM pre.n) UNIQUE KEY (n)",
            "UNIQUE KEY",
        ),
        (
            "CREATE TABLE pre.t AS (SELECT n FROM pre.n) LOCATION 'a.csv'",
            "LOCATION",
        ),
        (
            "CREATE TABLE pre.t WITH (seal_at = '2026-01-01T00:00:00.000') AS SELECT n FROM pre.n",
            "seal_at",
        ),
        ("CREATE TABLE pre.t AS SELECT gone FROM pre.n", "gone"),
        (
            "CREATE TABLE pre.t AS SELECT * FROM pre.gone",
            "'pre.gone' is not found",
        ),
        (
            "CREATE TABLE pre.t AS (SELECT n FROM pre.n) INDEX i (gone)",
            "gone",
        ),
        ("CREATE TABLE gone.t AS SELECT n FROM pre.n", "gone"),
        (
            "CREATE TABLE pre.n AS SELECT n FROM pre.n",
            "already exists",
        ),
        // Fails while it writes.
        (
            "CREATE TABLE pre.t AS SELECT CAST(text AS int) i FROM pre.n",
            "'x'",
        ),
        (
            "CREATE TABLE pre.t AS SELECT sum(CAST(1e30 AS decimal(38, 0))) total FROM pre.n",
            "'total'",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(expected), "{}\n{}", sql, message);
        // Nothing stays, or the name could not be used again.
        let sql = "SELECT table_name FROM system.tables";
        assert_eq!(query(service, sql).await, rows(&["n"]), "{}", message);
    }
    run(
        service,
        &["CREATE TABLE pre.t AS SELECT text, NULL nothing FROM pre.n WHERE n = 2"],
    )
    .await;
    let sql = "SELECT * FROM pre.t";
    assert_eq!(query(service, sql).await, rows(&[(NULL, NULL)]));
    Ok(())
}

/// Runs a statement, and tells how many jobs it had at once.
async fn count_jobs(service: &dyn SqlClient, statement: &str) -> usize {
    let mut most = 0;
    let watch = async {
        loop {
            let jobs = service
                .exec_query("SELECT * FROM system.jobs")
                .await
                .unwrap();
            let is_write = |row: &&Row| format!("{:?}", row).contains("IcebergWrite");
            most = most.max(jobs.get_rows().iter().filter(is_write).count());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        _ = watch => {}
        _ = query(service, statement) => {}
    }
    most
}

/// Each worker stores the rows that it has.
pub async fn create_table_as_select_on_workers(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 100_000;
    const FILES: i64 = 6;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("sales", vec![("id", long()), ("client", string())], None)
        .await;
    for file in 0..FILES {
        let ids = (0..ROWS).map(|n| n * FILES + file).collect::<Vec<_>>();
        let clients = ids.iter().map(|n| format!("client {:03}", n % 100));
        let clients = clients.collect::<Vec<_>>();
        let clients = clients.iter().map(String::as_str).collect::<Vec<_>>();
        lake.append("sales", vec![longs(ids), strings(&clients)])
            .await;
    }
    run(service, &["CREATE SCHEMA pre"]).await;
    // Neither the order nor the parentheses bring the rows to one node.
    let sql = "CREATE TABLE pre.clients AS ((SELECT client, count(*) sales, sum(id) ids FROM lake.db.sales GROUP BY 1 ORDER BY 1)) INDEX by_sales (sales, client)";
    // One for each worker.
    let jobs = if is_cluster(service) { 2 } else { 0 };
    assert_eq!(count_jobs(service, sql).await, jobs);
    // One small file is enough for that.
    let sql = "CREATE TABLE lake.db.few AS SELECT * FROM lake.db.sales WHERE id < 10";
    assert_eq!(count_jobs(service, sql).await, jobs);
    let sql = "SELECT count(*) FROM lake.db.few";
    assert_eq!(query(service, sql).await, rows(&[10]));

    // Chunks are of the size of a part of the rows, until they are merged.
    let sql = "SELECT count(*) > 1 FROM system.chunks c JOIN system.partitions p ON c.partition_id = p.id JOIN system.indexes i ON p.index_id = i.id JOIN system.tables t ON i.table_id = t.id WHERE t.table_name = 'clients' AND i.name = 'default' AND p.parent_partition_id IS NULL";
    assert_eq!(query(service, sql).await, rows(&[is_cluster(service)]));

    let total = ROWS * FILES;
    let sql = "SELECT count(*), count(DISTINCT client), sum(sales), sum(ids) FROM pre.clients";
    let expected = rows(&[(100, 100, total, total * (total - 1) / 2)]);
    assert_eq!(query(service, sql).await, expected);
    let sql = "SELECT count(*) FROM pre.clients WHERE sales = 6000";
    assert_eq!(query(service, sql).await, rows(&[100]));
    Ok(())
}
