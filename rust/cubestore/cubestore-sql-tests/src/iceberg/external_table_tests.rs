//! `CREATE EXTERNAL TABLE`: Iceberg tables in the storage that Cube Store uses for its own files.

use super::cleanup_tests::{execute, optimized};
use super::tests::{is_cluster, plan, query, query_error, TestResult};
use crate::rows::rows;
use crate::tests::to_rows;
use crate::SqlClient;
use cubestore::sql::{QueryParameter, SqlDialect, SqlQueryContext};
use cubestore::table::TableValue;
use pretty_assertions::assert_eq;
use std::path::Path;

fn files(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let paths = entries.map(|entry| entry.unwrap().path());
    paths
        .map(|path| if path.is_dir() { files(&path) } else { 1 })
        .sum()
}

pub async fn iceberg_external_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    query(service, "CREATE SCHEMA sales").await;
    query(service, "CREATE EXTERNAL TABLE sales.orders (id bigint, city text, amount decimal(10, 2), at timestamp) PARTITION BY (city)").await;
    query(
        service,
        "CREATE EXTERNAL TABLE IF NOT EXISTS sales.orders (id bigint)",
    )
    .await;
    let sql = "INSERT INTO sales.orders VALUES (1, 'Oslo', 10.5, '2026-01-01T00:00:00Z'), (2, 'Rome', 20, NULL)";
    assert_eq!(query(service, sql).await, rows(&[2]));
    let sql = "INSERT INTO sales.orders (id, city) VALUES (3, 'Rome')";
    assert_eq!(query(service, sql).await, rows(&[1]));

    // All names of the same table.
    for name in [
        "sales.orders",
        "`sales`.`orders`",
        "\"sales\" . \"orders\"",
        "cubestore.sales.orders",
    ] {
        let sql = format!("SELECT count(*), sum(id) FROM {}", name);
        assert_eq!(query(service, &sql).await, rows(&[(3, 6)]));
    }
    for id in ["id", "orders.id", "sales.orders.id"] {
        let sql = format!("SELECT {} FROM sales.orders ORDER BY {} DESC", id, id);
        assert_eq!(query(service, &sql).await, rows(&[3, 2, 1]), "{}", id);
    }
    let sql = "SELECT count(*) FROM sales.\"orders$snapshots\"";
    assert_eq!(query(service, sql).await, rows(&[2]));

    // Aggregates with filters, versions and joins are for Iceberg tables only.
    let sql = "WITH big AS (SELECT * FROM sales.orders WHERE id > 1) SELECT o.city, count(*) FILTER (WHERE b.id = 3), count(b.id) FROM sales.orders o LEFT JOIN big b ON o.id = b.id GROUP BY 1 ORDER BY 1";
    assert_eq!(
        query(service, sql).await,
        rows(&[("Oslo", 0, 0), ("Rome", 1, 2)])
    );
    let sql = "SELECT snapshot_id FROM sales.\"orders$snapshots\" ORDER BY committed_at LIMIT 1";
    let first = match query(service, sql).await[0][0] {
        TableValue::Int(id) => id,
        ref x => panic!("Unexpected snapshot {:?}", x),
    };
    for version in ["VERSION", "FOR VERSION"] {
        let sql = format!(
            "SELECT count(*) FROM sales.orders {} AS OF {}",
            version, first
        );
        assert_eq!(query(service, &sql).await, rows(&[2]));
    }

    let sql = "UPDATE sales.orders SET amount = 5 WHERE amount IS NULL";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "MERGE INTO sales.orders o USING (VALUES (1), (4)) s (id) ON o.id = s.id WHEN MATCHED THEN UPDATE SET city = 'Bergen' WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)";
    assert_eq!(query(service, sql).await, rows(&[2]));
    let sql = "DELETE FROM sales.orders WHERE id = 2";
    assert_eq!(query(service, sql).await, rows(&[1]));
    query(
        service,
        "CREATE EXTERNAL TABLE sales.cities AS SELECT coalesce(city, 'none') city, count(*) n FROM sales.orders GROUP BY 1",
    )
    .await;
    assert_eq!(
        query(service, "SELECT * FROM sales.cities ORDER BY 1").await,
        rows(&[("Bergen", 1), ("Rome", 1), ("none", 1)])
    );
    assert_eq!(
        query(service, "ANALYZE sales.cities").await,
        rows(&[("city", 3), ("n", 1)])
    );
    let sql = "SELECT sales.cities.* FROM sales.cities WHERE sales.cities.city = 'Rome'";
    assert_eq!(query(service, sql).await, rows(&[("Rome", 1)]));
    let explained = query(service, "EXPLAIN SELECT * FROM sales.cities").await;
    assert!(format!("{:?}", explained).contains("cubestore.sales.cities"));

    let sql = "SELECT table_name FROM cubestore.information_schema.tables WHERE table_schema = 'sales' AND table_name = 'cities'";
    assert_eq!(query(service, sql).await, rows(&["cities"]));

    for sql in [
        "ALTER TABLE sales.cities ADD COLUMN country text",
        "ALTER TABLE cubestore.sales.cities SET PARTITION BY (city)",
        "ALTER TABLE sales.cities SET PROPERTIES \"format-version\" = 3",
        "INSERT INTO sales.cities VALUES ('Lima', 1, 'Peru')",
    ] {
        query(service, sql).await;
    }
    let sql = "SELECT city, country FROM sales.cities ORDER BY 1 LIMIT 2";
    assert_eq!(
        query(service, sql).await,
        rows(&[("Bergen", None), ("Lima", Some("Peru"))])
    );
    let sql = "ALTER TABLE sales.cities SET PROPERTIES \"write.data.path\" = 'file:///tmp'";
    let error = query_error(service, sql).await;
    assert!(error.contains("Cube Store chooses"), "{}", error);

    // Tables of both kinds in one schema. They share their names.
    query(service, "CREATE TABLE sales.local (id int)").await;
    query(service, "INSERT INTO sales.local (id) VALUES (7)").await;
    let sql = "SELECT id FROM sales.local";
    assert_eq!(query(service, sql).await, rows(&[7]));
    let sql = "SELECT count(o.id), max(l.id) FROM sales.orders o JOIN sales.local l ON o.id < l.id";
    assert_eq!(query(service, sql).await, rows(&[(3, 7)]));
    for (sql, expected) in [
        (
            "CREATE EXTERNAL TABLE sales.local (id int)",
            "already has a table 'sales.local'",
        ),
        ("CREATE TABLE sales.orders (id int)", "already exists"),
        (
            "ALTER TABLE sales.local ADD COLUMN a int",
            "Only iceberg tables can be changed",
        ),
        (
            "ALTER TABLE sales.cities RENAME TO local",
            "already has a table 'sales.local'",
        ),
        (
            "ALTER TABLE sales.cities RENAME TO other.cities",
            "Schema 'other' does not exist",
        ),
        (
            "ALTER TABLE sales.local RENAME TO other",
            "Only iceberg tables can be changed",
        ),
        (
            "TRUNCATE TABLE sales.local",
            "Only iceberg tables can be changed",
        ),
        (
            "ALTER TABLE sales.missing ADD COLUMN a int",
            "Table 'sales.missing' does not exist",
        ),
        (
            "CREATE EXTERNAL TABLE sales.orders (id int)",
            "already exists",
        ),
        (
            "CREATE EXTERNAL TABLE orders (id int)",
            "CREATE EXTERNAL TABLE schema.orders",
        ),
        (
            "CREATE EXTERNAL TABLE other.orders (id int)",
            "Schema 'other' does not exist",
        ),
        (
            "CREATE EXTERNAL TABLE sales.t (id int) LOCATION 's3://bucket/t'",
            "don't support LOCATION",
        ),
        (
            "CREATE EXTERNAL TABLE sales.t (id int) WITH (location = 's3://bucket/t')",
            "location is not supported",
        ),
        (
            "CREATE EXTERNAL TABLE sales.t (id int) WITH (\"write.metadata.path\" = 'file:///t/metadata')",
            "write.metadata.path is not supported",
        ),
        (
            "CREATE EXTERNAL TABLE sales.t WITH (metadata_location = 'file:///t/metadata/1.metadata.json')",
            "metadata_location is not supported",
        ),
        (
            "CREATE SOURCE OR UPDATE cubestore AS 'iceberg' VALUES (type = 'cubestore', warehouse = 's3://bucket/t')",
            "always exists",
        ),
        (
            "CREATE SOURCE OR UPDATE lake AS 'iceberg' VALUES (type = 'cubestore', warehouse = 's3://bucket/t', \"cubestore.own-storage\" = 'true')",
            "Invalid iceberg source option",
        ),
        ("DROP SCHEMA sales", "contains external tables"),
        ("CREATE SCHEMA cubestore.other", "Use 'other' instead"),
        ("DROP SCHEMA cubestore.sales", "Use 'sales' instead"),
        (
            "DROP TABLE IF EXISTS sales.orders, sales.local",
            "Drop it in a statement of its own",
        ),
        ("DROP TABLE sales.orders, sales.gone", "does not exist"),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(expected), "{}\n{}", sql, message);
    }

    // Workers open the files with their own settings.
    query(service, "CREATE EXTERNAL TABLE sales.numbers (n bigint)").await;
    for part in 0..6 {
        let sql = format!(
            "INSERT INTO sales.numbers SELECT n * 6 + {} FROM generate_series(0, 99999) AS t(n)",
            part
        );
        query(service, &sql).await;
    }
    let sql =
        "SELECT n % 1000 k, count(*), max(n) FROM sales.numbers GROUP BY 1 ORDER BY 1 LIMIT 1";
    let distributed = plan(service, sql).await;
    assert_eq!(
        distributed.contains("NetworkShuffleExec"),
        is_cluster(service),
        "{}",
        distributed
    );
    assert_eq!(query(service, sql).await, rows(&[(0, 600, 599_000)]));

    // The files go with the table, whatever its metadata lists. The metadata can be gone already.
    let directory = async |table: &str| {
        let sql = format!(
            "SELECT file FROM sales.\"{}$metadata_log_entries\" LIMIT 1",
            table
        );
        let file = match &query(service, &sql).await[0][0] {
            TableValue::String(file) => file.trim_start_matches("file://").to_string(),
            x => panic!("Unexpected file {:?}", x),
        };
        let metadata = Path::new(&file).parent().unwrap();
        metadata.parent().unwrap().to_path_buf()
    };
    let orders = directory("orders").await;
    let cities = directory("cities").await;
    assert!(orders
        .components()
        .any(|part| part.as_os_str() == "iceberg-tables"));
    assert!(files(&orders) > 0);
    let schema = orders.parent().unwrap();
    let before = files(schema);
    let sql = "CREATE EXTERNAL TABLE sales.failed AS SELECT 1 / (id - id) a FROM sales.orders";
    query_error(service, sql).await;
    assert_eq!(files(schema), before);

    // Another source can read the files, to get back rows that the metastore doesn't know.
    let sql = "SELECT file FROM sales.\"orders$metadata_log_entries\" ORDER BY \"timestamp\" DESC, file DESC LIMIT 1";
    let TableValue::String(file) = &query(service, sql).await[0][0] else {
        panic!("Expected a file");
    };
    let sql = format!(
        "CREATE SOURCE OR UPDATE rescue AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
        schema.parent().unwrap().display()
    );
    query(service, &sql).await;
    query(service, "CREATE SCHEMA rescue.sales").await;
    let sql = format!(
        "CREATE TABLE rescue.sales.orders WITH (metadata_location = '{}')",
        file
    );
    query(service, &sql).await;
    let sql = "CREATE EXTERNAL TABLE sales.recovered AS SELECT * FROM rescue.sales.orders";
    query(service, sql).await;
    assert_eq!(
        query(service, "SELECT id, city FROM sales.recovered ORDER BY id").await,
        query(service, "SELECT id, city FROM sales.orders ORDER BY id").await
    );
    query(service, "DROP TABLE rescue.sales.orders").await;
    query(service, "DROP TABLE sales.recovered").await;

    query(service, "CREATE EXTERNAL TABLE sales.small (id int)").await;
    for id in [1, 2] {
        query(service, &format!("INSERT INTO sales.small VALUES ({})", id)).await;
    }
    assert_eq!(
        execute(service, "sales.small", "optimize").await,
        optimized(2, 1, 0)
    );
    let sql = "SELECT id FROM sales.small ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 2]));
    // A renamed table keeps its directory, which still goes with it.
    query(service, "CREATE SCHEMA archive").await;
    let small = directory("small").await;
    let sql = "ALTER TABLE sales.small RENAME TO archive.few";
    query(service, sql).await;
    let sql = "SELECT id FROM archive.few ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 2]));
    query(service, "TRUNCATE TABLE archive.few").await;
    assert_eq!(query(service, sql).await.len(), 0);
    query(service, "INSERT INTO archive.few VALUES (3)").await;
    assert_eq!(query(service, sql).await, rows(&[3]));
    query(service, "CREATE EXTERNAL TABLE sales.small (id int)").await;
    query(service, "DROP TABLE sales.small").await;
    assert!(files(&small) > 0);
    query(service, "DROP TABLE archive.few").await;
    assert_eq!(files(&small), 0);
    query(service, "DROP SCHEMA archive").await;

    // Old snapshots and files that no snapshot has.
    let numbers = directory("numbers").await;
    let unused = numbers.join("data/unused.parquet");
    std::fs::write(&unused, "unused")?;
    let left_after = async |procedure: &str| {
        // Files and snapshots of the same millisecond are not older than a retention of 0.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let sql = format!(
            "ALTER TABLE sales.numbers EXECUTE {}(retention_threshold => '0s')",
            procedure
        );
        query(service, &sql).await;
        let sql = "SELECT count(*) FROM sales.\"numbers$snapshots\"";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = "SELECT count(*) FROM sales.numbers";
        assert_eq!(query(service, sql).await, rows(&[600_000]));
        unused.exists()
    };
    assert!(left_after("expire_snapshots").await);
    assert!(!left_after("remove_orphan_files").await);

    std::fs::remove_dir_all(&cities)?;
    query(
        service,
        "DROP TABLE sales.orders, `sales`.orders, sales.cities, sales.numbers",
    )
    .await;
    assert_eq!(files(&orders), 0);
    for sql in [
        "DROP TABLE IF EXISTS sales.orders",
        "DROP TABLE IF EXISTS gone.orders",
        "CREATE EXTERNAL TABLE sales.orders (id int)",
        "DROP TABLE IF EXISTS sales.gone, sales.orders",
        "DROP TABLE IF EXISTS sales.orders",
    ] {
        query(service, sql).await;
    }
    query_error(service, "DROP TABLE sales.orders").await;
    query_error(service, "SELECT * FROM sales.orders").await;
    // The name is free now.
    query(service, "CREATE TABLE sales.orders (id int)").await;
    query_error(service, "DROP TABLE sales.orders, sales.gone").await;
    query(service, "SELECT * FROM sales.orders").await;
    let sql = "DROP TABLE IF EXISTS sales.gone, sales.orders, sales.orders, sales.local";
    query(service, sql).await;
    query_error(service, "SELECT * FROM sales.orders").await;
    query_error(service, "SELECT * FROM sales.local").await;
    // The Postgres dialect folds names that aren't quoted.
    let postgres = SqlQueryContext::default().with_dialect(SqlDialect::Postgres);
    for sql in [
        "CREATE EXTERNAL TABLE Sales.Visits (Id int)",
        "INSERT INTO SALES.visits VALUES (3)",
    ] {
        service
            .exec_query_with_context(postgres.clone(), sql)
            .await?;
    }
    let parameters = Some(vec![QueryParameter::Int64Value(3)]);
    let visits = service
        .exec_query_with_context(
            postgres.with_parameters(&parameters),
            r#"SELECT ID FROM "sales".Visits WHERE id = $1"#,
        )
        .await?;
    assert_eq!(to_rows(&visits), rows(&[3]));
    service
        .exec_query_with_context(postgres, r#"DROP TABLE "sales"."visits""#)
        .await?;
    query(service, "CREATE SCHEMA `sales.eu`").await;
    query(service, "CREATE EXTERNAL TABLE `sales.eu`.orders (id int)").await;
    query(service, "DROP SCHEMA sales").await;
    let sql = "CREATE EXTERNAL TABLE sales.orders (id int)";
    let message = query_error(service, sql).await;
    assert!(message.contains("does not exist"), "{}", message);
    Ok(())
}

/// Quotients have more digits than columns of tables can keep.
pub async fn iceberg_postgres_decimal_division(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let postgres = SqlQueryContext::default().with_dialect(SqlDialect::Postgres);
    let exec = async |sql: &str| {
        let context = postgres.clone();
        let result = service.exec_query_with_context(context, sql).await;
        to_rows(&result.unwrap_or_else(|e| panic!("{}: {}", sql, e)))
    };
    query(service, "CREATE SCHEMA ratios").await;
    query(
        service,
        "CREATE EXTERNAL TABLE ratios.sales (id int, amount decimal(15, 2), cost decimal(15, 2))",
    )
    .await;
    let sql =
        "INSERT INTO ratios.sales VALUES (1, 1, 3), (2, 0.01, 90000000), (3, -200, 300), (4, 5, 0)";
    query(service, sql).await;

    let ratios = "SELECT id, amount / nullif(cost, 0) AS ratio FROM ratios.sales";
    assert_eq!(
        exec(&format!("{} ORDER BY ratio", ratios)).await,
        rows(&[
            (3, Some("-0.66666666666666666667")),
            (2, Some("0.0000000001111111111111111111")),
            (1, Some("0.33333333333333333333")),
            (4, None),
        ])
    );
    // The condition of TPC-H 11: ratios that differ from the sixth digit after the point on.
    let sql = "SELECT id, sum(amount) / (SELECT sum(cost) FROM ratios.sales) FROM ratios.sales GROUP BY id HAVING sum(amount) / (SELECT sum(cost) FROM ratios.sales) > 0.0000000111 ORDER BY id";
    assert_eq!(
        exec(sql).await,
        rows(&[
            (1, "0.000000011111073703829642"),
            (4, "0.000000055555368519148208"),
        ])
    );
    let sql = "SELECT a.id FROM ratios.sales a JOIN ratios.sales b ON a.amount / 3 = b.amount / b.cost WHERE b.cost > 0 ORDER BY 1";
    assert_eq!(exec(sql).await, rows(&[1]));

    for table in ["EXTERNAL TABLE ratios.lake", "TABLE ratios.own"] {
        exec(&format!("CREATE {} AS {}", table, ratios)).await;
    }
    let read = |table: &str| {
        format!(
            "SELECT CAST(ratio AS text), arrow_typeof(ratio) FROM ratios.{} WHERE id = 3",
            table
        )
    };
    assert_eq!(
        exec(&read("lake")).await,
        rows(&[("-0.66666666666666666667000", "Decimal128(38, 23)")])
    );
    assert_eq!(
        exec(&read("own")).await,
        rows(&[("-0.6666666667", "Decimal128(27, 10)")])
    );
    let sql = "INSERT INTO ratios.sales SELECT id, amount / 3, cost FROM ratios.sales";
    assert_eq!(exec(sql).await, rows(&[4]));
    let sql = "SELECT CAST(max(amount) AS text), CAST(min(amount) AS text) FROM ratios.sales WHERE id = 1";
    assert_eq!(exec(sql).await, rows(&[("1.00", "0.33")]));
    Ok(())
}
