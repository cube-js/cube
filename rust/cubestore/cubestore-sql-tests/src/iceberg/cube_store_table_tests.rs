//! Statements that use Cube Store's own tables together with Iceberg tables.

use super::lake::Lake;
use super::tests::{
    create_orders, is_cluster, keep_reusable_stages, long, longs, plan, query, query_error,
    scanned, string, strings, TestResult,
};
use crate::rows::{rows, NULL};
use crate::tests::to_rows;
use crate::SqlClient;
use cubestore::metastore::{Column, ColumnType};
use cubestore::sql::{InlineTable, SqlQueryContext};
use cubestore::store::DataFrame;
use cubestore::table::{Row, TableValue};
use pretty_assertions::assert_eq;
use std::sync::Arc;
use std::time::Duration;

async fn run(service: &dyn SqlClient, statements: &[&str]) {
    for sql in statements {
        query(service, sql).await;
    }
}

pub async fn iceberg_cube_store_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    run(
        service,
        &[
            "CREATE SCHEMA Pre",
            "CREATE TABLE Pre.Cities (city text, country text, people int) INDEX by_country (country)",
            "INSERT INTO Pre.Cities (city, country, people) VALUES ('Paris', 'FR', 2100), ('Rome', 'IT', 2800)",
            "INSERT INTO Pre.Cities (city, country, people) VALUES ('Milan', 'IT', 1400), ('Bergen', NULL, NULL)",
            "CREATE TABLE Pre.empty (city text)",
        ],
    )
    .await;

    let sql = "SELECT o.id, c.country FROM lake.db.orders o LEFT JOIN Pre.Cities c ON o.city = c.city ORDER BY o.id";
    let expected = rows(&[(1, Some("FR")), (2, Some("FR")), (3, None), (4, Some("IT"))]);
    assert_eq!(query(service, sql).await, expected);
    // Names are compared as in other queries on Cube Store tables.
    let sql = sql.replace("Pre.Cities", "`pre`.`cities`");
    assert_eq!(query(service, &sql).await, expected);

    let sql = "SELECT c.country, count(o.id), sum(o.amount) FROM pre.cities c LEFT JOIN lake.db.orders o ON o.city = c.city GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 2";
    let expected = rows(&[("FR", 2, 30), ("IT", 1, 40)]);
    assert_eq!(query(service, sql).await, expected);
    let explained = plan(service, sql).await;
    let scan = "CubeStoreScanExec: table=Pre.Cities";
    assert!(explained.contains(scan), "{}", explained);
    let shown = query(service, &format!("EXPLAIN {}", sql)).await;
    assert!(format!("{:?}", shown).contains("cities"), "{:?}", shown);

    // Writes to a branch read them too.
    run(
        service,
        &[
            "CREATE BRANCH audit IN TABLE lake.db.orders",
            "INSERT INTO lake.db.orders @ audit (id, city) SELECT people, city FROM pre.cities WHERE country = 'IT'",
            "DELETE FROM lake.db.orders @ audit WHERE city IN (SELECT city FROM pre.cities WHERE country = 'FR')",
        ],
    )
    .await;
    let sql = "SELECT id FROM lake.db.orders FOR VERSION AS OF 'audit' ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[3, 4, 1400, 2800]));

    for (sql, expected) in [
        (
            "SELECT city FROM lake.db.orders UNION SELECT city FROM pre.cities ORDER BY 1",
            rows(&["Bergen", "Milan", "Oslo", "Paris", "Rome"]),
        ),
        (
            "SELECT city, count(*) FROM (SELECT city, amount FROM lake.db.orders UNION ALL SELECT city, people FROM pre.cities) t GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 2",
            rows(&[("Paris", 3), ("Rome", 2)]),
        ),
        (
            "SELECT id FROM lake.db.orders WHERE city IN (SELECT city FROM pre.cities WHERE country = 'IT')",
            rows(&[4]),
        ),
        (
            "SELECT city FROM pre.cities c WHERE people > 1000 AND NOT EXISTS (SELECT 1 FROM lake.db.orders o WHERE o.city = c.city)",
            rows(&["Milan"]),
        ),
        (
            "WITH big AS (SELECT * FROM pre.cities WHERE people >= 2000 AND length(city) > 4) SELECT b.city, o.id FROM big b JOIN lake.db.orders o USING (city) ORDER BY 2",
            rows(&[("Paris", 1), ("Paris", 2)]),
        ),
        (
            "SELECT (SELECT count(*) FROM pre.cities) a, (SELECT count(*) FROM pre.empty) b, (SELECT count(*) FROM pre.cities WHERE country IS NULL) c, count(*) FROM lake.db.orders",
            rows(&[(4, 0, 1, 4)]),
        ),
        (
            "SELECT count(*) FROM lake.db.orders CROSS JOIN (SELECT city FROM pre.cities LIMIT 3) c",
            rows(&[12]),
        ),
        (
            "SELECT count(*) FROM lake.db.orders o JOIN pre.empty e ON e.city = o.city",
            rows(&[0]),
        ),
        (
            "SELECT a.city FROM pre.cities a JOIN pre.cities b ON a.people < b.people JOIN lake.db.orders o ON o.city = b.city WHERE o.id = 4 ORDER BY a.people",
            rows(&["Milan", "Paris"]),
        ),
    ] {
        assert_eq!(query(service, sql).await, expected, "{}", sql);
    }

    // Each step of a recursive query reads the table again.
    let sql = "WITH RECURSIVE s AS (SELECT min(id) AS id FROM lake.db.orders UNION ALL SELECT s.id + 1 AS id FROM s JOIN (SELECT count(*) AS n FROM pre.cities) c ON s.id < c.n) SELECT count(*) = max(id) FROM s";
    assert_eq!(query(service, sql).await, rows(&[true]));
    let sql = sql.replace("count(*) = max(id)", "max(id) > 2");
    assert_eq!(query(service, &sql).await, rows(&[true]));

    // Only the last row of each key counts, and these chunks are only in the memory of one node.
    run(
        service,
        &[
            "CREATE TABLE Pre.prices (city text, price int) UNIQUE KEY (city)",
            "INSERT INTO Pre.prices (city, price, __seq) VALUES ('Paris', 5, 1), ('Rome', 6, 2)",
            "INSERT INTO Pre.prices (city, price, __seq) VALUES ('Rome', 7, 3), ('Oslo', 9, 4)",
        ],
    )
    .await;
    let sql = "SELECT o.id, p.price FROM lake.db.orders o JOIN pre.prices p ON o.city = p.city ORDER BY 1";
    assert_eq!(
        query(service, sql).await,
        rows(&[(1, 5), (2, 5), (3, 9), (4, 7)])
    );
    // The row that a newer one replaced doesn't come back.
    let sql = "SELECT count(*), count(p.city) FROM lake.db.orders o LEFT JOIN (SELECT * FROM pre.prices WHERE price = 6) p ON o.city = p.city";
    assert_eq!(query(service, sql).await, rows(&[(4, 0)]));

    // Inline tables, and a schema with the name of what they are in.
    run(
        service,
        &[
            "CREATE SCHEMA inline",
            "CREATE TABLE inline.names (id int)",
            "INSERT INTO inline.names (id) VALUES (1), (3)",
        ],
    )
    .await;
    let column = Column::new("id".to_string(), ColumnType::Int, 0);
    let values = [3, 4].map(|id| Row::new(vec![TableValue::Int(id)]));
    let table = InlineTable::new(
        1,
        "names".to_string(),
        Arc::new(DataFrame::new(vec![column], values.to_vec())),
    );
    let context = SqlQueryContext::default().with_inline_tables(&vec![table]);
    let sql = "SELECT city FROM lake.db.orders o JOIN names n ON o.id = n.id JOIN inline.names m ON n.id = m.id";
    let result = service.exec_query_with_context(context, sql).await?;
    assert_eq!(to_rows(&result), rows(&["Oslo"]));

    let sql = "SELECT count(*) FROM lake.db.orders o JOIN information_schema.tables t ON t.table_name = 'Cities'";
    assert_eq!(query(service, sql).await, rows(&[4]));

    for (sql, expected) in [
        (
            "SELECT * FROM lake.db.orders JOIN pre.gone ON true",
            "Table 'pre.gone' is not found",
        ),
        (
            "SELECT * FROM lake.db.orders JOIN gone.cities ON true",
            "Table 'gone.cities' is not found",
        ),
        (
            "SELECT * FROM lake.db.orders JOIN system.gone ON true",
            "Table 'system.gone' is not found",
        ),
        (
            "SELECT c.gone FROM lake.db.orders o JOIN pre.cities c ON o.city = c.city",
            "gone",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(expected), "{}\n{}", sql, message);
        assert!(!message.contains("(inline)"), "{}", message);
    }
    Ok(())
}

pub async fn iceberg_writes_from_cube_store_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    run(
        service,
        &[
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.types (id int, name text, at timestamp, amount decimal(10, 2), ratio float, is_new boolean, large int96, code bytes)",
            "INSERT INTO pre.types (id, name, at, amount, ratio, is_new, large, code) VALUES (1, 'a', '2026-01-02T03:04:05.678Z', 10.25, 0.5, true, 100000000000000000001, X'00ff'), (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        ],
    )
    .await;
    let own = query(service, "SELECT * FROM pre.types ORDER BY id").await;

    let create = "CREATE TABLE lake.db.types AS SELECT * FROM pre.types";
    assert_eq!(query(service, create).await, rows(&[2]));
    let sql = "SELECT * FROM lake.db.types ORDER BY id";
    assert_eq!(query(service, sql).await, own);
    let sql = "SELECT * FROM lake.db.types UNION ALL SELECT * FROM pre.types ORDER BY id";
    let both = query(service, sql).await;
    let twice = own.iter().flat_map(|row| [row.clone(), row.clone()]);
    assert_eq!(both, twice.collect::<Vec<_>>());
    let sql = "SELECT count(*) FROM lake.db.types a JOIN pre.types b ON a.id = b.id AND a.at = b.at AND a.amount = b.amount AND a.large = b.large AND a.code = b.code";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "INSERT INTO lake.db.types SELECT * FROM pre.types WHERE at >= '2026-01-01T00:00:00Z' AND amount = 10.25";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "INSERT INTO lake.db.types (name, id) SELECT t.name, o.id FROM lake.db.orders o LEFT JOIN pre.types t ON t.id = o.id";
    assert_eq!(query(service, sql).await, rows(&[4]));
    let sql = "SELECT count(*), count(name), count(at) FROM lake.db.types";
    assert_eq!(query(service, sql).await, rows(&[(7, 3, 2)]));

    // Sketches of distinct values, as pre-aggregations have them.
    run(
        service,
        &[
            "CREATE TABLE pre.visitors (id int, visitors HLL_POSTGRES)",
            "INSERT INTO pre.visitors (id, visitors) VALUES (1, X'118b7f'), (2, X'128b7fee22c470691a8134')",
            "CREATE TABLE lake.db.visitors AS SELECT * FROM pre.visitors",
        ],
    )
    .await;
    let sql = "SELECT cardinality(merge(v.visitors)) FROM pre.visitors v JOIN lake.db.visitors c ON v.id = c.id";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = sql.replace("v.visitors", "c.visitors");
    assert_eq!(query(service, &sql).await, rows(&[1]));

    // Other changes of Iceberg tables.
    run(
        service,
        &[
            "CREATE TABLE pre.changes (id int, city text, amount int)",
            "INSERT INTO pre.changes (id, city, amount) VALUES (1, 'Lyon', 11), (4, NULL, 0), (9, 'Rome', 90)",
        ],
    )
    .await;
    let sql = "MERGE INTO lake.db.orders o USING pre.changes c ON o.id = c.id WHEN MATCHED AND c.city IS NULL THEN DELETE WHEN MATCHED THEN UPDATE SET city = c.city, amount = c.amount WHEN NOT MATCHED THEN INSERT VALUES (c.id, c.city, c.amount)";
    assert_eq!(query(service, sql).await, rows(&[3]));
    let sql = "SELECT * FROM lake.db.orders ORDER BY id";
    let merged = [
        (1, "Lyon", 11),
        (2, "Paris", 20),
        (3, "Oslo", 30),
        (9, "Rome", 90),
    ];
    assert_eq!(query(service, sql).await, rows(&merged));
    let update = "UPDATE lake.db.orders SET amount = 0 WHERE id IN (SELECT id FROM pre.changes)";
    assert_eq!(query(service, update).await, rows(&[2]));
    let delete = "DELETE FROM lake.db.orders WHERE id NOT IN (SELECT id FROM pre.changes)";
    assert_eq!(query(service, delete).await, rows(&[2]));
    let left = rows(&[(1, "Lyon", 0), (9, "Rome", 0)]);
    assert_eq!(query(service, sql).await, left);

    // External tables share the schemas of Cube Store tables.
    let create = "CREATE EXTERNAL TABLE pre.kept AS SELECT id, city FROM pre.changes";
    assert_eq!(query(service, create).await, rows(&[3]));
    let sql = "SELECT k.id, c.amount, k.city FROM pre.kept k JOIN pre.changes c ON k.id = c.id ORDER BY 1";
    let joined = rows(&[(1, 11, Some("Lyon")), (4, 0, None), (9, 90, Some("Rome"))]);
    assert_eq!(query(service, sql).await, joined);
    run(service, &["DROP TABLE pre.kept"]).await;
    Ok(())
}

/// Each node reads the partitions that belong to it.
pub async fn iceberg_partitions_of_cube_store_tables(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 400;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("visits", vec![("id", long()), ("page", string())], None)
        .await;
    for file in 0..4 {
        let ids = (0..ROWS).filter(|id| id % 4 == file).collect::<Vec<_>>();
        let pages = vec!["home"; ids.len()];
        lake.append("visits", vec![longs(ids), strings(&pages)])
            .await;
    }
    run(
        service,
        &[
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.users (id int, name text)",
        ],
    )
    .await;
    for start in (0..ROWS).step_by(100) {
        let values = (start..start + 100).map(|id| format!("({}, 'user {}')", id, id));
        let values = values.collect::<Vec<_>>().join(", ");
        let sql = format!("INSERT INTO pre.users (id, name) VALUES {}", values);
        query(service, &sql).await;
    }
    let count = "SELECT count(*) FROM system.partitions p JOIN system.indexes i ON p.index_id = i.id JOIN system.tables t ON i.table_id = t.id WHERE t.table_name = 'users' AND p.active = true AND p.main_table_row_count > 0";
    let mut partitions = 0;
    for _ in 0..100 {
        partitions = match query(service, count).await[0][0] {
            TableValue::Int(count) => count,
            ref x => panic!("Unexpected count {:?}", x),
        };
        if partitions >= 8 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(partitions >= 8, "{} partitions", partitions);

    let sum = ROWS * (ROWS - 1) / 2;
    let sql = "SELECT count(*), sum(u.id), count(DISTINCT u.name) FROM lake.db.visits v JOIN pre.users u ON v.id = u.id";
    let explained = plan(service, sql).await;
    assert_eq!(explained.contains("DistributedExec"), is_cluster(service));
    let expected = rows(&[(ROWS, sum, ROWS)]);
    assert_eq!(query(service, sql).await, expected);
    run(
        service,
        &["INSERT INTO pre.users (id, name) VALUES (0, 'other')"],
    )
    .await;
    let expected = rows(&[(ROWS + 1, sum, ROWS + 1)]);
    assert_eq!(query(service, sql).await, expected);

    // Kept results of steps don't hide new rows, also not where they only set a filter of a scan.
    run(
        service,
        &[
            "CREATE TABLE pre.few (id int)",
            "INSERT INTO pre.few (id) VALUES (1), (2)",
        ],
    )
    .await;
    let sql = "SELECT count(*), sum(c) FROM (SELECT v.id, count(*) c FROM pre.few f JOIN lake.db.visits v ON v.id = f.id GROUP BY v.id) t";
    keep_reusable_stages(service, sql).await;
    assert_eq!(query(service, sql).await, rows(&[(2, 2)]));
    run(service, &["INSERT INTO pre.few (id) VALUES (2), (300)"]).await;
    assert_eq!(query(service, sql).await, rows(&[(3, 4)]));

    // Partitions that can't have the rows are left out.
    let sql =
        "SELECT u.name FROM pre.users u JOIN lake.db.visits v ON v.id = u.id WHERE u.id = 250";
    assert_eq!(query(service, sql).await, rows(&["user 250"]));
    let mut read = 0;
    for _ in 0..100 {
        let explained = plan(service, sql).await;
        let scans = explained
            .lines()
            .filter(|l| l.contains("CubeStoreScanExec"));
        read = scans.map(|scan| scanned(scan, "partitions")).sum();
        // More of them are left while Cube Store still moves rows to where they belong.
        if read <= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!((1..=2).contains(&read), "{} partitions", read);

    let sql = "CREATE TABLE lake.db.users AS SELECT * FROM pre.users";
    assert_eq!(query(service, sql).await, rows(&[ROWS + 1]));
    let sql = "SELECT count(*), sum(id) FROM (SELECT * FROM lake.db.users EXCEPT SELECT * FROM pre.users) t";
    assert_eq!(query(service, sql).await, rows(&[(0, NULL)]));
    let sql = "SELECT count(*), max(id) FROM lake.db.users";
    assert_eq!(query(service, sql).await, rows(&[(ROWS + 1, ROWS - 1)]));
    Ok(())
}
