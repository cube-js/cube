//! `ALTER TABLE` of Iceberg tables.

use super::lake::Lake;
use super::tests::{
    create_orders, is_cluster, long, plan, query, query_error, scanned, TestResult,
};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::sql::{SqlDialect, SqlQueryContext};
use iceberg::spec::{FormatVersion, PrimitiveType, Type};
use pretty_assertions::assert_eq;

pub async fn iceberg_alter_columns(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;
        let alter = |sql: &str| format!("ALTER TABLE lake.db.orders {}", sql);

        let sql = alter("ADD COLUMN note varchar COMMENT 'From the customer' AFTER id");
        assert_eq!(query(service, &sql).await.len(), 0);
        let sql = "INSERT INTO lake.db.orders VALUES (5, 'fast', 'Rome', 50)";
        assert_eq!(query(service, sql).await, rows(&[1]));
        assert_eq!(
            query(
                service,
                "SELECT * FROM lake.db.orders WHERE id > 3 ORDER BY id"
            )
            .await,
            rows(&[(4, None, "Rome", 40), (5, Some("fast"), "Rome", 50)])
        );

        // Files are still partitioned by the column with the old name.
        query(service, &alter("RENAME COLUMN city TO town")).await;
        query_error(service, "SELECT city FROM lake.db.orders").await;
        let sql = "SELECT id, town FROM lake.db.orders WHERE town = 'Rome' ORDER BY id";
        assert_eq!(query(service, sql).await, rows(&[(4, "Rome"), (5, "Rome")]));
        if !is_cluster(service) {
            assert_eq!(scanned(&plan(service, sql).await, "files"), 2);
        }

        // A new column doesn't show values of an old one with its name, also in kept results.
        let sum = "SELECT sum(amount) FROM lake.db.orders";
        assert_eq!(query(service, sum).await, rows(&[150]));
        query(service, &alter("DROP COLUMN amount")).await;
        query_error(service, sum).await;
        query(service, &alter("ADD COLUMN amount bigint")).await;
        assert_eq!(query(service, sum).await, rows(&[NULL]));

        let sql = "UPDATE lake.db.orders SET amount = id, note = town WHERE town = 'Paris'";
        assert_eq!(query(service, sql).await, rows(&[2]));
        let sql = "DELETE FROM lake.db.orders WHERE note = 'fast' OR id = 1";
        assert_eq!(query(service, sql).await, rows(&[2]));
        assert_eq!(
            query(
                service,
                "SELECT id, note, town, amount FROM lake.db.orders ORDER BY id"
            )
            .await,
            rows(&[
                (2, Some("Paris"), "Paris", Some(2)),
                (3, None, "Oslo", None),
                (4, None, "Rome", None)
            ])
        );

        for (sql, expected) in [
            ("ADD COLUMN note text", "'note' already exists"),
            ("ADD COLUMN x int NOT NULL", "can't be added with NOT NULL"),
            ("DROP COLUMN town", "is partitioned by it"),
            ("DROP COLUMN x", "'x' does not exist"),
            ("RENAME COLUMN id TO note", "'note' already exists"),
            ("ALTER COLUMN id SET DATA TYPE int", "from long to int"),
        ] {
            let error = query_error(service, &alter(sql)).await;
            assert!(error.contains(expected), "{}: {}", sql, error);
        }
        let before = lake.table("orders").await;
        for sql in [
            "ADD COLUMN IF NOT EXISTS note text",
            "DROP COLUMN IF EXISTS x",
            "RENAME COLUMN IF EXISTS x TO y",
            "ALTER COLUMN id SET DATA TYPE bigint",
        ] {
            query(service, &alter(sql)).await;
        }
        let after = lake.table("orders").await;
        assert_eq!(before.metadata_location(), after.metadata_location());
    }

    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    let error = query_error(service, "ALTER TABLE lake.db.other DROP COLUMN a").await;
    assert!(error.contains("'db.other' does not exist"), "{}", error);
    query(service, "ALTER TABLE IF EXISTS lake.db.other DROP COLUMN a").await;
    let sql = "ALTER TABLE lake.db.\"orders$files\" DROP COLUMN a";
    let error = query_error(service, sql).await;
    assert!(error.contains("can't be changed"), "{}", error);

    let context = SqlQueryContext::default().with_dialect(SqlDialect::Postgres);
    let sql = "ALTER TABLE \"lake\".\"db\".\"orders\" RENAME COLUMN \"city\" TO \"the city\"";
    service.exec_query_with_context(context, sql).await?;
    let sql = "SELECT count(\"the city\") FROM lake.db.orders";
    assert_eq!(query(service, sql).await, rows(&[4]));
    Ok(())
}

pub async fn iceberg_alter_column_types(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let int = Type::Primitive(PrimitiveType::Int);
    lake.create_table("other", vec![("id", int), ("big", long())], None)
        .await;
    for version in [2, 3] {
        let table = format!("lake.db.types{}", version);
        let run = |sql: &str| {
            let sql = sql.replace("types", &table);
            async move { query(service, &sql).await }
        };
        run(&format!("CREATE TABLE types (part int, id int NOT NULL, price decimal(5, 2), ratio real) WITH (\"format-version\" = {}) PARTITION BY (part, bucket(4, id))", version)).await;
        run("INSERT INTO types VALUES (1, 1, 1.5, 0.5), (1, 2, 2.5, 0.25), (2, 3, 3.5, 2)").await;
        run("DELETE FROM types WHERE id = 2").await;
        for sql in [
            "ALTER TABLE types ALTER COLUMN part SET DATA TYPE bigint",
            "ALTER TABLE types ALTER COLUMN id SET DATA TYPE bigint",
            "ALTER TABLE types ALTER COLUMN price SET DATA TYPE decimal(30, 2)",
            "ALTER TABLE types ALTER COLUMN ratio SET DATA TYPE double",
            "ALTER TABLE types ALTER COLUMN id DROP NOT NULL",
        ] {
            run(sql).await;
        }
        run("INSERT INTO types VALUES (1, 4, 1000000, 4), (5000000000, 5000000001, 5, 8), (2, NULL, 6, 16)").await;
        assert_eq!(
            run("SELECT part, id, ratio FROM types WHERE id IS NOT NULL ORDER BY id").await,
            rows(&[
                (1, 1, 0.5),
                (2, 3, 2.0),
                (1, 4, 4.0),
                (5_000_000_000, 5_000_000_001, 8.0)
            ])
        );
        assert_eq!(
            run("SELECT CAST(sum(price) AS double) FROM types").await,
            rows(&[1_000_016.0])
        );
        for (filter, count) in [
            ("part = 1", 2),
            ("part = 5000000000", 1),
            ("part < 5000000000", 4),
            ("id = 3", 1),
            ("id IN (1, 5000000001)", 2),
            ("price = 1.5", 1),
            ("price > 100000", 1),
            ("ratio = 0.5", 1),
        ] {
            let sql = format!("SELECT count(*) FROM types WHERE {}", filter);
            assert_eq!(run(&sql).await, rows(&[count]), "{}", sql);
        }

        // Rows in files with the old types move to files with the new ones.
        let changed = run("UPDATE types SET id = id + 5000000000 WHERE part = 1").await;
        assert_eq!(changed, rows(&[2]));
        assert_eq!(run("DELETE FROM types WHERE part = 2").await, rows(&[2]));
        if version == 2 {
            run("ALTER TABLE types EXECUTE optimize(file_size_threshold => '1GB')").await;
        }
        assert_eq!(
            run("SELECT part, id FROM types ORDER BY id, part").await,
            rows(&[
                (1, 5_000_000_001),
                (5_000_000_000, 5_000_000_001),
                (1, 5_000_000_004)
            ])
        );
        let sql =
            "INSERT INTO lake.db.other SELECT CAST(part AS int), id FROM types WHERE part = 1";
        assert_eq!(run(sql).await, rows(&[2]));
    }
    Ok(())
}

pub async fn iceberg_alter_partitioning(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [2, 3] {
        let lake = Lake::connect(service).await;
        query(service, &format!("CREATE TABLE lake.db.visits (id bigint, city text, at timestamp) WITH (\"format-version\" = {})", version)).await;
        let insert = |first: i64| {
            format!("INSERT INTO lake.db.visits VALUES ({}, 'Oslo', '2026-01-01T00:00:00Z'), ({}, 'Rome', '2026-02-01T00:00:00Z')", first, first + 1)
        };
        query(service, &insert(1)).await;
        for (first, partitioning) in [
            (3, "(city)"),
            (5, "(month(at), bucket(4, id))"),
            (7, "(city)"),
            (9, "(truncate(10, id))"),
            (11, "()"),
        ] {
            let sql = format!(
                "ALTER TABLE lake.db.visits SET PARTITION BY {}",
                partitioning
            );
            assert_eq!(query(service, &sql).await.len(), 0);
            query(service, &insert(first)).await;
            let sql = "SELECT count(*), sum(id) FROM lake.db.visits";
            let all = (1..first + 2).sum::<i64>();
            assert_eq!(query(service, sql).await, rows(&[(first + 1, all)]));
        }
        let table = lake.table("visits").await;
        assert_eq!(table.metadata().partition_specs_iter().len(), 4);
        let specs = lake.files("visits").await;
        let mut specs = specs
            .iter()
            .map(|f| f.partition_spec_id())
            .collect::<Vec<_>>();
        specs.sort();
        // The first and last rows have no partitions, and those of a city come twice.
        assert_eq!(specs, [0, 0, 1, 1, 1, 1, 2, 2, 3, 3]);

        let sql = "SELECT id FROM lake.db.visits WHERE city = 'Rome' AND at >= '2026-01-15T00:00:00Z' ORDER BY id";
        assert_eq!(query(service, sql).await, rows(&[2, 4, 6, 8, 10, 12]));
        // One of each insert, by its partition or the bounds of its columns.
        if !is_cluster(service) {
            assert_eq!(scanned(&plan(service, sql).await, "files"), 6);
        }

        let sql = "UPDATE lake.db.visits SET city = 'Bern' WHERE id IN (1, 4, 5, 8, 10)";
        assert_eq!(query(service, sql).await, rows(&[5]));
        let sql = "DELETE FROM lake.db.visits WHERE city = 'Oslo'";
        assert_eq!(query(service, sql).await, rows(&[4]));
        let sql = "ALTER TABLE lake.db.visits SET PARTITION BY (city)";
        query(service, sql).await;
        if version == 2 {
            let sql = "ALTER TABLE lake.db.visits EXECUTE optimize(file_size_threshold => '1GB')";
            query(service, sql).await;
        }
        let sql = "SELECT city, count(*), sum(id) FROM lake.db.visits GROUP BY 1 ORDER BY 1";
        assert_eq!(
            query(service, sql).await,
            rows(&[("Bern", 5, 28), ("Rome", 3, 20)])
        );
        let sql = "ALTER TABLE lake.db.visits DROP COLUMN at";
        let error = query_error(service, sql).await;
        assert!(error.contains("was partitioned by it before"), "{}", error);
    }
    Ok(())
}

pub async fn iceberg_alter_properties(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table_of_version_1("old", vec![("id", long())])
        .await;
    query(service, "INSERT INTO lake.db.old VALUES (1), (2)").await;
    query_error(service, "DELETE FROM lake.db.old WHERE id = 1").await;
    let sql = "ALTER TABLE lake.db.old SET PARTITION BY (id)";
    let error = query_error(service, sql).await;
    assert!(error.contains("Upgrade the table first"), "{}", error);
    for (version, id) in [(2, 1), (3, 2)] {
        let sql = format!(
            "ALTER TABLE lake.db.old SET PROPERTIES \"format-version\" = {}, a = 'v{}'",
            version, version
        );
        query(service, &sql).await;
        let sql = "INSERT INTO lake.db.old VALUES (3)";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = format!("DELETE FROM lake.db.old WHERE id = {}", id);
        assert_eq!(query(service, &sql).await, rows(&[1]));
        let table = lake.table("old").await;
        assert_eq!(table.metadata().format_version() as u8, version);
        assert_eq!(table.metadata().properties()["a"], format!("v{}", version));
    }
    let sql = "SELECT id FROM lake.db.old";
    assert_eq!(query(service, sql).await, rows(&[3, 3]));
    let sql = "ALTER TABLE lake.db.old SET PROPERTIES a = DEFAULT, \"write.parquet.compression-codec\" = 'gzip'";
    query(service, sql).await;
    let table = lake.table("old").await;
    let properties = table.metadata().properties();
    assert_eq!(properties.get("a"), None);
    assert_eq!(properties["write.parquet.compression-codec"], "gzip");
    let sql = "ALTER TABLE lake.db.old SET PROPERTIES location = 's3://b/t'";
    let error = query_error(service, sql).await;
    assert!(error.contains("can't be changed"), "{}", error);
    Ok(())
}

pub async fn iceberg_rename_table(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    lake.create_namespace(&["archive"]).await;
    let rename = |from: &str, to: &str| format!("ALTER TABLE lake.{} RENAME TO {}", from, to);
    let count = |name: &str| format!("SELECT count(*) FROM lake.{}", name);

    // A name says as much as differs from the old one.
    let mut old = "db.orders";
    for (to, new) in [
        ("sales", "db.sales"),
        ("archive.sales", "archive.sales"),
        ("lake.db.old_sales", "db.old_sales"),
    ] {
        assert_eq!(query(service, &rename(old, to)).await.len(), 0);
        assert_eq!(query(service, &count(new)).await, rows(&[4]), "{}", new);
        query_error(service, &count(old)).await;
        old = new;
    }
    query(service, &rename(old, "orders")).await;
    query(service, "INSERT INTO lake.db.orders VALUES (5, 'Rome', 50)").await;

    // The name is free, and its new table has nothing of the old one.
    query(service, "CREATE TABLE lake.db.sales (id bigint)").await;
    assert_eq!(query(service, &count("db.sales")).await, rows(&[0]));
    for (from, to, expected) in [
        ("db.sales", "orders", "'db.orders' already exists"),
        ("db.sales", "sales", "'db.sales' already exists"),
        ("db.sales", "gone.sales", "schema 'gone' does not exist"),
        ("db.sales", "other.db.sales", "can't move to another source"),
        ("db.sales", "a.b.c.d", "Invalid table name"),
        ("db.sales", "\"sales$files\"", "is reserved"),
        ("db.sales", "information_schema.sales", "is reserved"),
        ("db.\"sales$files\"", "other", "can't be changed"),
        ("db.gone", "other", "'db.gone' does not exist"),
    ] {
        let message = query_error(service, &rename(from, to)).await;
        assert!(message.contains(expected), "{}: {}", to, message);
    }
    let sql = "ALTER TABLE IF EXISTS lake.db.gone RENAME TO other";
    assert_eq!(query(service, sql).await.len(), 0);

    // It works even if the catalog's answer doesn't say so.
    lake.server.lose_rename();
    query(service, &rename("db.sales", "found")).await;
    assert_eq!(query(service, &count("db.found")).await, rows(&[0]));
    lake.server.refuse("/v1/tables/rename", 403);
    let message = query_error(service, &rename("db.found", "sales")).await;
    assert!(message.contains("Unable to rename"), "{}", message);
    lake.server.accept_all();
    assert_eq!(query(service, &count("db.found")).await, rows(&[0]));
    assert_eq!(query(service, &count("db.orders")).await, rows(&[5]));
    Ok(())
}

pub async fn iceberg_truncate(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let sum = "SELECT count(*), sum(amount) FROM lake.db.orders";
    let insert = "INSERT INTO lake.db.orders VALUES (5, 'Rome', 50), (6, 'Rome', 60)";
    for version in [FormatVersion::V2, FormatVersion::V3] {
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;
        let sql = "DELETE FROM lake.db.orders WHERE id = 1";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let before = lake.snapshot("orders").await.unwrap();
        assert_eq!(query(service, sum).await, rows(&[(3, 90)]));

        let sql = "TRUNCATE TABLE lake.db.orders";
        assert_eq!(query(service, sql).await.len(), 0);
        assert_eq!(query(service, sum).await, rows(&[(0, NULL)]));
        assert_eq!(lake.files("orders").await.len(), 0);
        let table = lake.table("orders").await;
        let summary = table.metadata().current_snapshot().unwrap().summary();
        let of_summary = |name: &str| summary.additional_properties[name].clone();
        for total in ["total-data-files", "total-delete-files", "total-records"] {
            assert_eq!(of_summary(total), "0", "{}", total);
        }
        assert_eq!(of_summary("deleted-records"), "4");
        assert_eq!(of_summary("removed-delete-files"), "1");

        // An empty table has nothing to remove, and earlier versions keep their rows.
        let emptied = lake.snapshot("orders").await;
        query(service, "TRUNCATE lake.db.orders").await;
        assert_eq!(lake.snapshot("orders").await, emptied);
        let sql = format!(
            "SELECT count(*), sum(amount) FROM lake.db.orders FOR VERSION AS OF {}",
            before
        );
        assert_eq!(query(service, &sql).await, rows(&[(3, 90)]));

        assert_eq!(query(service, insert).await, rows(&[2]));
        assert_eq!(query(service, sum).await, rows(&[(2, 110)]));
        // Runs again after others that commit at the same time.
        lake.server.fail_commits(2);
        query(service, "TRUNCATE TABLE lake.db.orders").await;
        assert_eq!(query(service, sum).await, rows(&[(0, NULL)]));
        query(service, "DROP TABLE lake.db.orders").await;
    }

    query(service, "TRUNCATE TABLE IF EXISTS lake.db.gone").await;
    for (sql, expected) in [
        ("TRUNCATE TABLE lake.db.gone", "'db.gone' does not exist"),
        (
            "TRUNCATE TABLE lake.db.a, lake.db.b",
            "takes one table and no options",
        ),
        (
            "TRUNCATE TABLE lake.db.a PARTITION (city = 'Rome')",
            "takes one table and no options",
        ),
        ("TRUNCATE TABLE lake.db.\"a$files\"", "can't be changed"),
        ("TRUNCATE TABLE gone.t", "Table 'gone.t' does not exist"),
        ("TRUNCATE TABLE t", "not the name of an iceberg table"),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(expected), "{}: {}", sql, message);
    }
    Ok(())
}
