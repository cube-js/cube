//! `DELETE`, `UPDATE` and `MERGE` of Iceberg tables.

use super::lake::Lake;
use super::tests::{
    create_orders, is_cluster, long, longs, plan, query, query_error, scanned, string, strings,
    TestResult,
};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::table::TableValue;
use cubestore::CubeErrorCauseType;
use iceberg::spec::{DataContentType, DataFile, DataFileFormat, FormatVersion, Transform};
use pretty_assertions::assert_eq;
use std::collections::HashSet;
use std::time::Duration;

const ORDERS: &str = "SELECT id, city, amount FROM lake.db.orders ORDER BY id";

pub async fn iceberg_delete_rows(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        // Deletes of version 2 stay in use after the change to version 3.
        let sql = "DELETE FROM lake.db.orders WHERE id = 1";
        assert_eq!(query(service, sql).await, rows(&[1]));
        lake.upgrade("orders", version).await;
        assert_eq!(
            query(service, ORDERS).await,
            rows(&[(2, "Paris", 20), (3, "Oslo", 30), (4, "Rome", 40)])
        );
        let sql = "INSERT INTO lake.db.orders VALUES (5, 'Rome', 50), (6, 'Rome', 60), (7, 'Rome', 70), (8, NULL, NULL)";
        assert_eq!(query(service, sql).await, rows(&[4]));

        // No rows, no snapshot.
        let before = lake.snapshot("orders").await;
        let sql = "DELETE FROM lake.db.orders WHERE id = 1 OR id > 100";
        assert_eq!(query(service, sql).await, rows(&[0]));
        assert_eq!(lake.snapshot("orders").await, before);

        // Rows of several files, by a subquery that reads the same table.
        let sql = "DELETE FROM lake.db.orders o WHERE o.amount > (SELECT avg(amount) FROM lake.db.orders) AND lake.db.orders.id <> 7";
        // The name of the table isn't there next to its alias.
        assert!(!query_error(service, sql).await.is_empty());
        let sql = "DELETE FROM lake.db.orders o WHERE o.amount > (SELECT avg(amount) FROM lake.db.orders) AND o.id <> 7";
        assert_eq!(query(service, sql).await, rows(&[2]));
        // One more of a file that has deletes.
        let sql = "DELETE FROM lake.db.orders WHERE lake.db.orders.id = 7 OR orders.city IS NULL";
        assert_eq!(query(service, sql).await, rows(&[2]));
        assert_eq!(
            query(service, ORDERS).await,
            rows(&[(2, "Paris", 20), (3, "Oslo", 30), (4, "Rome", 40)])
        );

        for file in lake.files("orders").await {
            let is_deletes = file.content_type() == DataContentType::PositionDeletes;
            assert_eq!(is_deletes, file.referenced_data_file().is_some());
            if version == FormatVersion::V3 && is_deletes {
                // The file with the rows 1 and 2 has not changed since.
                let is_vector = file.file_format() == DataFileFormat::Puffin;
                let of = file.referenced_data_file().unwrap();
                assert_eq!(is_vector, !of.contains("Paris"), "{}", of);
            }
        }

        // Files without rows go away, with their deletes.
        let sql = "DELETE FROM lake.db.orders WHERE city = 'Paris'";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let files = lake.files("orders").await;
        let of_paris = files.iter().filter(|f| f.file_path().contains("Paris"));
        assert_eq!(of_paris.count(), 0);
        let sql = "DELETE FROM lake.db.orders";
        assert_eq!(query(service, sql).await, rows(&[2]));
        assert_eq!(query(service, ORDERS).await.len(), 0);
        assert_eq!(query(service, sql).await, rows(&[0]));
        let sql = "INSERT INTO lake.db.orders VALUES (9, 'Rome', 90)";
        assert_eq!(query(service, sql).await, rows(&[1]));
        assert_eq!(query(service, ORDERS).await, rows(&[(9, "Rome", 90)]));

        // Delete files of other engines, which don't name the data file that they are for.
        lake.create_table("shared", vec![("id", long())], None)
            .await;
        lake.append("shared", vec![longs(10..20)]).await;
        let appended = lake.append("shared", vec![longs(0..10)]).await;
        lake.delete_positions("shared", &appended[0], vec![1, 2])
            .await;
        lake.delete_positions("shared", &appended[0], vec![2, 3])
            .await;
        lake.delete_equal("shared", 1, longs([4, 14])).await;
        let foreign = |files: Vec<DataFile>| {
            let files = files.into_iter().filter(|f| {
                f.content_type() == DataContentType::PositionDeletes
                    && f.referenced_data_file().is_none()
            });
            files.count()
        };
        assert_eq!(foreign(lake.files("shared").await), 2);
        lake.upgrade("shared", version).await;
        let sql = "DELETE FROM lake.db.shared WHERE id IN (1, 5, 15)";
        assert_eq!(query(service, sql).await, rows(&[2]));
        let sql = "UPDATE lake.db.shared SET id = 100 WHERE id = 6";
        assert_eq!(query(service, sql).await, rows(&[1]));
        assert_eq!(foreign(lake.files("shared").await), 2);
        let sql = "SELECT id FROM lake.db.shared ORDER BY id";
        assert_eq!(
            query(service, sql).await,
            rows(&[0, 7, 8, 9, 10, 11, 12, 13, 16, 17, 18, 19, 100])
        );
    }
    Ok(())
}

pub async fn iceberg_update(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;

        // All values on the right are the old ones.
        let sql = "UPDATE lake.db.orders SET amount = id, id = amount WHERE id IN (1, 3)";
        assert_eq!(query(service, sql).await, rows(&[2]));
        assert_eq!(
            query(service, ORDERS).await,
            rows(&[
                (2, "Paris", 20),
                (4, "Rome", 40),
                (10, "Paris", 1),
                (30, "Oslo", 3)
            ])
        );
        // To another partition, with values of other types.
        let sql = "UPDATE lake.db.orders AS o SET city = 'Bern', amount = '7' WHERE o.city = (SELECT max(city) FROM lake.db.orders)";
        assert_eq!(query(service, sql).await, rows(&[1]));
        // Again the same rows, and without a condition.
        let sql = "UPDATE lake.db.orders SET amount = amount + 1";
        assert_eq!(query(service, sql).await, rows(&[4]));
        let sql = "UPDATE lake.db.orders SET city = NULL WHERE id = 10";
        assert_eq!(query(service, sql).await, rows(&[1]));
        assert_eq!(
            query(service, "SELECT city, count(*), sum(amount) FROM lake.db.orders WHERE id > 0 GROUP BY city ORDER BY city").await[..3],
            rows(&[("Bern", 1, 8), ("Oslo", 1, 4), ("Paris", 1, 21)])
        );
        assert_eq!(
            query(
                service,
                "SELECT id, city, amount FROM lake.db.orders WHERE city IS NULL"
            )
            .await,
            rows(&[(10, NULL, 2)])
        );
        let bern = "SELECT * FROM lake.db.orders WHERE city = 'Bern'";
        assert!(plan(service, bern).await.contains("files=1,"));
    }

    let lake = Lake::connect(service).await;
    service
        .exec_query("CREATE TABLE lake.db.items (id bigint NOT NULL, name text, price decimal(10, 2), day date) PARTITION BY (month(day), bucket(4, id))")
        .await?;
    let sql = "INSERT INTO lake.db.items VALUES (1, 'a', 1.5, '2026-01-05'), (2, 'b', 2, '2026-02-05'), (3, 'c', 3.25, '2026-02-07')";
    query(service, sql).await;
    let sql = "UPDATE lake.db.items SET price = price * 2, day = '2026-03-01' WHERE price > 1.75";
    assert_eq!(query(service, sql).await, rows(&[2]));
    let items = "SELECT id, name, CAST(price AS VARCHAR), CAST(day AS VARCHAR) FROM lake.db.items ORDER BY id";
    let expected = rows(&[
        (1, "a", "1.50", "2026-01-05"),
        (2, "b", "4.00", "2026-03-01"),
        (3, "c", "6.50", "2026-03-01"),
    ]);
    assert_eq!(query(service, items).await, expected);

    let files = lake.files("items").await.len();
    for (sql, error) in [
        (
            "UPDATE lake.db.items SET id = NULL",
            "Column 'id' of the iceberg table can't be null",
        ),
        (
            "UPDATE lake.db.items SET nope = 1",
            "doesn't have a column 'nope'",
        ),
        ("UPDATE lake.db.items SET name = 'a', name = 'b'", "name"),
        ("UPDATE lake.db.items SET name = nope", "nope"),
        (
            "UPDATE lake.db.items SET name = 'x' WHERE id = 1 RETURNING id",
            "RETURNING",
        ),
        ("UPDATE lake.db.missing SET name = 'x'", "not found"),
        ("UPDATE lake.db.items SET price = 'x'", "x"),
        ("DELETE FROM lake.db.missing", "not found"),
        ("DELETE FROM lake.db.items LIMIT 1", "LIMIT"),
        ("DELETE FROM missing.db.items", "missing"),
        ("WITH x AS (SELECT 1) DELETE FROM lake.db.items", ""),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(error), "{}: {}", sql, message);
    }
    let sql = "UPDATE lake.db.items SET id = NULL";
    let error = service.exec_query(sql).await.unwrap_err();
    assert_eq!(error.cause, CubeErrorCauseType::User);
    assert_eq!(query(service, items).await, expected);
    assert_eq!(lake.files("items").await.len(), files);

    lake.create_table("reserved", vec![("_pos", long())], None)
        .await;
    lake.append("reserved", vec![longs([1])]).await;
    let message = query_error(service, "DELETE FROM lake.db.reserved").await;
    assert!(message.contains("reserved name '_pos'"), "{}", message);
    Ok(())
}

/// Files written before the partitioning changed keep their partitions.
pub async fn iceberg_changes_after_repartitioning(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        let columns = vec![("id", long()), ("city", string())];
        lake.create_table("orders", columns, Some(("city", Transform::Identity)))
            .await;
        lake.upgrade("orders", version).await;
        let cities = strings(&["Paris", "Paris", "Rome", "Rome"]);
        lake.append("orders", vec![longs(1..=4), cities]).await;
        lake.change_partitions("orders", 1, "ids", Transform::Truncate(100))
            .await;
        let cities = strings(&["Paris", "Oslo", "Rome", "Oslo"]);
        lake.append("orders", vec![longs(5..=8), cities]).await;

        let update = "UPDATE lake.db.orders SET city = 'Bern' WHERE id IN (1, 5)";
        assert_eq!(query(service, update).await, rows(&[2]));
        let delete = "DELETE FROM lake.db.orders WHERE id IN (3, 6)";
        assert_eq!(query(service, delete).await, rows(&[2]));
        let merge = "MERGE INTO lake.db.orders o USING (VALUES (4), (8), (200)) s (id) ON o.id = s.id WHEN MATCHED THEN UPDATE SET city = 'Lima' WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'Lima')";
        assert_eq!(query(service, merge).await, rows(&[3]));
        let sql = "SELECT id, city FROM lake.db.orders ORDER BY id";
        let expected = [
            (1, "Bern"),
            (2, "Paris"),
            (4, "Lima"),
            (5, "Bern"),
            (7, "Rome"),
            (8, "Lima"),
            (200, "Lima"),
        ];
        assert_eq!(query(service, sql).await, rows(&expected));

        // Rome's file has no rows left. New rows have the current partitions.
        let files = lake.files("orders").await;
        let of_spec = |content: DataContentType, spec: i32| {
            let files = files.iter().filter(|f| f.content_type() == content);
            files.filter(|f| f.partition_spec_id() == spec).count()
        };
        assert_eq!(of_spec(DataContentType::Data, 0), 1);
        assert!(of_spec(DataContentType::Data, 1) > 1);
        for spec in [0, 1] {
            assert_eq!(of_spec(DataContentType::PositionDeletes, spec), 1);
        }

        // The column that the old files are partitioned by can be gone.
        lake.change_columns("orders", vec![(1, "id", long())]).await;
        lake.append("orders", vec![longs(9..=10)]).await;
        let update = "UPDATE lake.db.orders SET id = id + 1000 WHERE id IN (7, 9)";
        assert_eq!(query(service, update).await, rows(&[2]));
        let delete = "DELETE FROM lake.db.orders WHERE id = 2";
        assert_eq!(query(service, delete).await, rows(&[1]));
        let sql = "SELECT id FROM lake.db.orders ORDER BY id";
        assert_eq!(
            query(service, sql).await,
            rows(&[1, 4, 5, 8, 10, 200, 1007, 1009])
        );
    }
    Ok(())
}

pub async fn iceberg_merge(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;
        service
            .exec_query(
                "CREATE TABLE lake.db.news (id bigint, city text, amount bigint, gone boolean)",
            )
            .await?;
        let sql = "INSERT INTO lake.db.news VALUES (2, 'Bern', 200, false), (3, 'x', 0, true), (4, NULL, NULL, false), (5, 'Oslo', 500, false), (6, 'Oslo', 600, true)";
        query(service, sql).await;

        let merge = "MERGE INTO lake.db.orders o USING lake.db.news n ON o.id = n.id
            WHEN MATCHED AND n.gone THEN DELETE
            WHEN MATCHED AND n.amount IS NOT NULL THEN UPDATE SET amount = n.amount + o.amount, city = n.city
            WHEN NOT MATCHED AND NOT n.gone THEN INSERT (id, amount) VALUES (n.id, n.amount)";
        assert_eq!(query(service, merge).await, rows(&[3]));
        let result = query(service, ORDERS).await;
        assert_eq!(
            result[..3],
            rows(&[(1, "Paris", 10), (2, "Bern", 220), (4, "Rome", 40)])
        );
        assert_eq!(result[3..], rows(&[(5, NULL, 500)]));

        // Rows that the source lacks, and a source that is a query.
        let sql = "MERGE INTO lake.db.orders USING (SELECT id AS key, city FROM lake.db.news WHERE id < 5) AS s ON orders.id = s.key
            WHEN NOT MATCHED BY SOURCE AND orders.city IS NULL THEN DELETE
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET amount = 0
            WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.city, 1)";
        assert_eq!(query(service, sql).await, rows(&[3]));
        assert_eq!(
            query(service, ORDERS).await,
            rows(&[
                (1, "Paris", 0),
                (2, "Bern", 220),
                (3, "x", 1),
                (4, "Rome", 40)
            ])
        );

        // An earlier version can be the source, but not what is changed.
        let snapshot = lake.snapshot("orders").await.unwrap();
        let sql = "DELETE FROM lake.db.orders WHERE id = 3";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = format!("MERGE INTO lake.db.orders o USING lake.db.orders FOR VERSION AS OF {} was ON o.id = was.id WHEN NOT MATCHED THEN INSERT (id, city, amount) VALUES (was.id, was.city, was.amount)", snapshot);
        assert_eq!(query(service, &sql).await, rows(&[1]));
        let sql = "SELECT city, amount FROM lake.db.orders WHERE id = 3";
        assert_eq!(query(service, sql).await, rows(&[("x", 1)]));
        let table = format!("lake.db.orders FOR VERSION AS OF {}", snapshot);
        for sql in [
            format!("DELETE FROM {} WHERE id = 3", table),
            format!("UPDATE {} SET amount = 0", table),
            format!(
                "MERGE INTO {} o USING (VALUES (3)) s (id) ON o.id = s.id WHEN MATCHED THEN DELETE",
                table
            ),
        ] {
            let message = query_error(service, &sql).await;
            assert!(
                message.contains("this form of the changed table"),
                "{}: {}",
                sql,
                message
            );
        }

        // Only new rows.
        let sql = "MERGE INTO lake.db.orders o USING (VALUES (4, 'a'), (7, 'b'), (7, 'c')) AS s (id, city) ON o.id = s.id WHEN NOT MATCHED THEN INSERT (id, city) VALUES (s.id, s.city)";
        assert_eq!(query(service, sql).await, rows(&[2]));
        let sql = "SELECT city FROM lake.db.orders WHERE id = 7 ORDER BY city";
        assert_eq!(query(service, sql).await, rows(&["b", "c"]));

        // Which of two source rows a row gets isn't defined. It is, if only one has an action.
        let expected = query(service, "SELECT count(*), sum(amount) FROM lake.db.orders").await;
        for action in ["DELETE", "UPDATE SET amount = s.n"] {
            let sql = format!("MERGE INTO lake.db.orders o USING (VALUES (1, 5), (1, 6)) AS s (id, n) ON o.id = s.id WHEN MATCHED THEN {}", action);
            let message = query_error(service, &sql).await;
            assert!(message.contains("more than one source row"), "{}", message);
        }
        assert_eq!(
            query(service, "SELECT count(*), sum(amount) FROM lake.db.orders").await,
            expected
        );
        let sql = "MERGE INTO lake.db.orders o USING (VALUES (1, 5), (1, 6)) AS s (id, n) ON o.id = s.id WHEN MATCHED AND s.n = 6 THEN UPDATE SET amount = s.n";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = "SELECT amount FROM lake.db.orders WHERE id = 1";
        assert_eq!(query(service, sql).await, rows(&[6]));

        for (sql, error) in [
            ("MERGE INTO lake.db.orders o USING lake.db.news n ON o.id = n.id WHEN MATCHED AND random() < 0.5 THEN DELETE", "random"),
            ("MERGE INTO lake.db.orders o USING lake.db.news n ON o.id = n.id WHEN NOT MATCHED THEN INSERT (id) VALUES (n.id, 1)", ""),
            ("MERGE INTO lake.db.orders o USING lake.db.nope n ON o.id = n.id WHEN MATCHED THEN DELETE", "nope"),
        ] {
            let message = query_error(service, sql).await;
            assert!(message.contains(error), "{}: {}", sql, message);
        }
    }

    // The two copies of a row can be found in different partitions, where each is written.
    let lake = Lake::connect(service).await;
    let create = "CREATE TABLE lake.db.moved (id bigint, part bigint) PARTITION BY (part)";
    service.exec_query(create).await?;
    query(service, "INSERT INTO lake.db.moved VALUES (1, 0)").await;
    let stored = lake.stored_files("moved");
    for part in 2..8 {
        let sql = format!("MERGE INTO lake.db.moved t USING (VALUES (1, 1), (1, {})) s (id, part) ON t.id = s.id WHEN MATCHED THEN UPDATE SET part = s.part", part);
        let message = query_error(service, &sql).await;
        assert!(message.contains("more than one source row"), "{}", message);
    }
    assert_eq!(lake.stored_files("moved"), stored);
    let sql = "SELECT id, part FROM lake.db.moved";
    assert_eq!(query(service, sql).await, rows(&[(1, 0)]));
    Ok(())
}

/// Engines that track the changes of a table of version 3 know a row by its id.
pub async fn iceberg_row_ids(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    // From before there were ids.
    let sql = "UPDATE lake.db.orders SET amount = 0 WHERE id = 1";
    assert_eq!(query(service, sql).await, rows(&[1]));
    lake.upgrade("orders", FormatVersion::V3).await;
    let without = lake.row_lineage("orders").await;
    assert!(without.iter().all(|(_, id, _)| id.is_none()));

    // The first commit gives an id to each row, also to those that it moves to another file.
    let sql = "UPDATE lake.db.orders SET amount = 1 WHERE id = 1";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "INSERT INTO lake.db.orders VALUES (5, 'Rome', 50), (6, 'Rome', 60), (7, NULL, 70)";
    assert_eq!(query(service, sql).await, rows(&[3]));
    let before = lake.row_lineage("orders").await;
    let ids = before.iter().map(|(_, id, _)| id.unwrap());
    let ids = ids.collect::<HashSet<_>>();
    assert_eq!((before.len(), ids.len()), (7, 7));

    let merge = "MERGE INTO lake.db.orders o USING (VALUES (2, 'Rome'), (6, 'Oslo'), (8, 'Rome'), (9, 'Bern')) AS s (id, city) ON o.id = s.id
        WHEN MATCHED THEN UPDATE SET city = s.city
        WHEN NOT MATCHED THEN INSERT (id, city) VALUES (s.id, s.city)";
    let mut last = before;
    for (sql, changed) in [
        (
            "UPDATE lake.db.orders SET amount = amount + 1 WHERE id IN (3, 5)",
            vec![3, 5],
        ),
        // To another partition, and once more.
        (
            "UPDATE lake.db.orders SET city = 'Bern' WHERE id IN (1, 5, 7)",
            vec![1, 5, 7],
        ),
        (merge, vec![2, 6, 8, 9]),
        ("DELETE FROM lake.db.orders WHERE id = 6", vec![6]),
        (
            "UPDATE lake.db.orders SET amount = 0",
            vec![1, 2, 3, 4, 5, 7, 8, 9],
        ),
    ] {
        let count = changed.len() as i64;
        assert_eq!(query(service, sql).await, rows(&[count]), "{}", sql);
        let now = lake.row_lineage("orders").await;
        let newest = last.iter().filter_map(|(_, _, changed)| *changed).max();
        let known = last.iter().map(|(_, id, _)| id.unwrap());
        let known = known.collect::<HashSet<_>>();
        for (id, row_id, changed_by) in &now {
            let row_id = row_id.unwrap();
            match last.iter().find(|(old, _, _)| old == id) {
                Some((_, old, _)) => assert_eq!(Some(row_id), *old, "row {} after {}", id, sql),
                None => assert!(!known.contains(&row_id), "row {} after {}", id, sql),
            }
            assert_eq!(
                *changed_by > newest,
                changed.contains(id),
                "row {} after {}",
                id,
                sql
            );
        }
        let ids = now.iter().map(|(_, id, _)| *id).collect::<HashSet<_>>();
        assert_eq!(ids.len(), now.len(), "{}", sql);
        last = now;
    }
    let sql = "SELECT * FROM lake.db.orders WHERE id < 3 ORDER BY id";
    assert_eq!(
        query(service, sql).await,
        rows(&[(1, "Bern", 0), (2, "Rome", 0)])
    );

    // Tables of version 2 can have a column with this name, which would be mixed up with the ids.
    let columns = vec![("id", long()), ("_row_id", long())];
    lake.create_table("own", columns, None).await;
    lake.append("own", vec![longs([1, 2]), longs([10, 20])])
        .await;
    for sql in [
        "SELECT _row_id FROM lake.db.own",
        "UPDATE lake.db.own SET id = 3 WHERE id = 2",
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("name is reserved"), "{}", message);
    }
    let sql = "MERGE INTO lake.db.own o USING (VALUES (3)) AS s (id) ON o.id = s.id WHEN NOT MATCHED THEN INSERT (id, _row_id) VALUES (s.id, 30)";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "DELETE FROM lake.db.own WHERE id = 1";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "SELECT id FROM lake.db.own ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[2, 3]));
    lake.upgrade("own", FormatVersion::V3).await;
    let update = "UPDATE lake.db.own SET id = 4 WHERE id = 3";
    let message = query_error(service, update).await;
    assert!(message.contains("reserved name '_row_id'"), "{}", message);
    let delete = "DELETE FROM lake.db.own WHERE id = 2";
    assert_eq!(query(service, delete).await, rows(&[1]));
    assert_eq!(query(service, sql).await, rows(&[3]));
    for sql in [
        "CREATE TABLE lake.db.refused (id bigint, _row_id bigint)",
        "CREATE TABLE lake.db.refused AS SELECT 1 AS _pos",
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("name is reserved"), "{}", message);
    }

    let sql = "CREATE TABLE lake.db.new WITH (\"format-version\" = 3) PARTITION BY (city) AS SELECT * FROM lake.db.orders";
    service.exec_query(sql).await?;
    let before = lake.row_lineage("new").await;
    assert!(!before.is_empty() && before.iter().all(|(_, id, _)| id.is_some()));
    let sql = "UPDATE lake.db.new SET amount = 1 WHERE id = 3";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let now = lake.row_lineage("new").await;
    let ids = |rows: &[(i64, Option<i64>, Option<i64>)]| {
        rows.iter()
            .map(|(id, row, _)| (*id, *row))
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&now), ids(&before));
    // The catalog of the test would choose version 3.
    service
        .exec_query("CREATE TABLE lake.db.plain (id bigint)")
        .await?;
    let version = lake.table("plain").await.metadata().format_version();
    assert_eq!(version, FormatVersion::V2);
    Ok(())
}

/// Statements that change the same table at the same time have the result of some order of them.
pub async fn iceberg_concurrent_changes(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;

        // Commits wait for each other, so all start from the same snapshot.
        lake.server.delay_commits(Duration::from_millis(300));
        let (a, b, c) = tokio::join!(
            query(
                service,
                "UPDATE lake.db.orders SET amount = amount + 1 WHERE city = 'Paris'"
            ),
            query(
                service,
                "UPDATE lake.db.orders SET amount = amount + 100 WHERE id = 1"
            ),
            query(
                service,
                "INSERT INTO lake.db.orders VALUES (5, 'Paris', 50)"
            ),
        );
        let changed = a.clone();
        assert!(changed == rows(&[2]) || changed == rows(&[3]), "{:?}", a);
        assert_eq!((b, c), (rows(&[1]), rows(&[1])));
        let new = 50 + (changed == rows(&[3])) as i64;
        assert_eq!(
            query(service, ORDERS).await,
            rows(&[
                (1, "Paris", 111),
                (2, "Paris", 21),
                (3, "Oslo", 30),
                (4, "Rome", 40),
                (5, "Paris", new)
            ])
        );

        // A deleted row doesn't come back with an update.
        let (_, deleted) = tokio::join!(
            query(
                service,
                "UPDATE lake.db.orders SET amount = 0 WHERE city = 'Paris'"
            ),
            query(service, "DELETE FROM lake.db.orders WHERE id = 1"),
        );
        assert_eq!(deleted, rows(&[1]));
        assert_eq!(
            query(
                service,
                "SELECT id, amount FROM lake.db.orders WHERE id <> 3 ORDER BY id"
            )
            .await,
            rows(&[(2, 0), (4, 40), (5, 0)])
        );
        lake.server.delay_commits(Duration::ZERO);
        // A change of the metadata by others is no conflict.
        lake.server.fail_commits(2);
        let sql = "DELETE FROM lake.db.orders WHERE id = 4";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = "SELECT count(*) FROM lake.db.orders";
        assert_eq!(query(service, sql).await, rows(&[3]));

        // Files of a statement that gives up are not left behind.
        let (stored, snapshot) = (lake.stored_files("orders"), lake.snapshot("orders").await);
        lake.server.fail_commits(1000);
        let message = query_error(service, "UPDATE lake.db.orders SET amount = 1").await;
        assert!(message.contains("repeat the statement"), "{}", message);
        lake.server.fail_commits(0);
        assert_eq!(lake.stored_files("orders"), stored);
        assert_eq!(lake.snapshot("orders").await, snapshot);
    }

    // Each of these would leave one row if it ran after the other one, so they can't remove both.
    let lake = Lake::connect(service).await;
    service
        .exec_query("CREATE TABLE lake.db.pair (id bigint) PARTITION BY (id)")
        .await?;
    lake.server.delay_commits(Duration::from_millis(500));
    let view = "CREATE VIEW lake.db.counted AS SELECT count(*) AS n FROM lake.db.pair";
    query(service, view).await;
    let view = "CREATE VIEW lake.db.counted_again AS SELECT n FROM lake.db.counted";
    query(service, view).await;
    for count in [
        "SELECT count(*) FROM lake.db.pair",
        "SELECT n FROM lake.db.counted_again",
    ] {
        query(service, "DELETE FROM lake.db.pair").await;
        query(service, "INSERT INTO lake.db.pair VALUES (1), (2)").await;
        let delete = |id| format!("DELETE FROM lake.db.pair WHERE id = {id} AND ({count}) > 1");
        let (first, second) = (delete(1), delete(2));
        tokio::join!(query(service, &first), query(service, &second));
        let sql = "SELECT count(*) FROM lake.db.pair";
        assert_eq!(query(service, sql).await, rows(&[1]), "{}", count);
    }

    // A table can leave alone what others add in the meantime.
    let lake = Lake::connect(service).await;
    for (isolation, left) in [("snapshot", 1), ("serializable", 0)] {
        let sql = format!(
            "CREATE TABLE lake.db.{0} (id bigint) WITH (\"write.delete.isolation-level\" = '{0}')",
            isolation
        );
        service.exec_query(&sql).await?;
        let insert = format!("INSERT INTO lake.db.{} VALUES (1), (2)", isolation);
        query(service, &insert).await;
        let sql = format!("DELETE FROM lake.db.{} WHERE id = 1", isolation);
        let deleted = query_overtaken_by(service, &lake, &sql, &insert).await;
        assert_eq!(deleted, rows(&[2 - left]));
        let sql = format!("SELECT count(*) FROM lake.db.{} WHERE id = 1", isolation);
        assert_eq!(query(service, &sql).await, rows(&[left]));

        let sql = format!(
            "CREATE TABLE lake.db.merged_{0} (id bigint) WITH (\"write.merge.isolation-level\" = '{0}')",
            isolation
        );
        service.exec_query(&sql).await?;
        let insert = format!("INSERT INTO lake.db.merged_{} VALUES (1)", isolation);
        let sql = format!("MERGE INTO lake.db.merged_{} t USING (VALUES (1)) s (id) ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id)", isolation);
        let merged = query_overtaken_by(service, &lake, &sql, &insert).await;
        assert_eq!(merged, rows(&[left]));
        let sql = format!("SELECT count(*) FROM lake.db.merged_{}", isolation);
        assert_eq!(query(service, &sql).await, rows(&[1 + left]));

        // Rows that others change always matter. The file has more rows, so it stays.
        let sql = format!(
            "CREATE TABLE lake.db.updated_{0} (id bigint, n bigint) WITH (\"write.update.isolation-level\" = '{0}')",
            isolation
        );
        service.exec_query(&sql).await?;
        let table = format!("lake.db.updated_{}", isolation);
        let insert = format!("INSERT INTO {} VALUES (1, 0), (2, 0), (3, 0)", table);
        query(service, &insert).await;
        let sql = format!("UPDATE {} SET n = 1 WHERE id < 3", table);
        let delete = format!("DELETE FROM {} WHERE id = 1", table);
        let updated = query_overtaken_by(service, &lake, &sql, &delete).await;
        assert_eq!(updated, rows(&[1]));
        let sql = format!("SELECT id, n FROM {} ORDER BY id", table);
        assert_eq!(query(service, &sql).await, rows(&[(2, 1), (3, 0)]));
        // Only an update that others can add rows to depends on the setting.
        let insert = format!("INSERT INTO {} VALUES (3, 0)", table);
        let sql = format!("UPDATE {} SET n = 2 WHERE id = 3", table);
        let updated = query_overtaken_by(service, &lake, &sql, &insert).await;
        assert_eq!(updated, rows(&[2 - left]));
    }
    Ok(())
}

/// Runs `sql`, and `other` after `sql` read the table and before it commits.
async fn query_overtaken_by(
    service: &dyn SqlClient,
    lake: &Lake,
    sql: &str,
    other: &str,
) -> Vec<Vec<TableValue>> {
    lake.server.delay_commits(Duration::from_secs(1));
    let commits = lake.server.delayed_commits();
    let later = async {
        while lake.server.delayed_commits() == commits {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        lake.server.delay_commits(Duration::ZERO);
        query(service, other).await
    };
    tokio::join!(query(service, sql), later).0
}

/// On a cluster, workers read, join and write the rows.
pub async fn iceberg_distributed_changes(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 100_000;
    const FILES: i64 = 6;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("sales", vec![("id", long()), ("client", long())], None)
        .await;
    for file in 0..FILES {
        let ids = (0..ROWS).map(|n| n * FILES + file);
        let clients = ids.clone().map(|n| n % 1000);
        lake.append("sales", vec![longs(ids), longs(clients)]).await;
    }
    let total = ROWS * FILES;
    let all = "SELECT count(*), count(DISTINCT id), sum(id), sum(client) FROM lake.db.sales";
    let id_sum = total * (total - 1) / 2;
    let clients = total / 1000 * (999 * 1000 / 2);

    let sql = "UPDATE lake.db.sales SET client = client + 1000 WHERE client < 500";
    assert_eq!(query(service, sql).await, rows(&[total / 2]));
    let added = total / 2 * 1000;
    assert_eq!(
        query(service, all).await,
        rows(&[(total, total, id_sum, clients + added)])
    );
    // Every node writes files of its own, one for each of its four threads.
    let sales = plan(service, "SELECT sum(id) FROM lake.db.sales").await;
    let new_files = scanned(&sales, "files") - FILES as usize;
    assert_eq!(new_files > 4, is_cluster(service), "{} files", new_files);

    let sql = "DELETE FROM lake.db.sales WHERE client BETWEEN 1000 AND 1249";
    assert_eq!(query(service, sql).await, rows(&[total / 4]));
    let sql = "SELECT count(*), min(client) FROM lake.db.sales";
    assert_eq!(query(service, sql).await, rows(&[(total / 4 * 3, 500)]));

    // Brings back what was deleted, and changes what is there.
    let sql = format!(
        "MERGE INTO lake.db.sales t USING (SELECT unnest(generate_series(0, {})) id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET client = 0 WHEN NOT MATCHED THEN INSERT VALUES (s.id, 1)",
        total - 1
    );
    assert_eq!(query(service, &sql).await, rows(&[total]));
    assert_eq!(
        query(service, all).await,
        rows(&[(total, total, id_sum, total / 4)])
    );
    Ok(())
}
