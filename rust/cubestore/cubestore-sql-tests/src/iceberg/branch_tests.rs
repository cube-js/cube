//! Statements for branches and tags of Iceberg tables, and changes of rows on a branch.

use super::lake::Lake;
use super::tests::{create_orders, long, longs, query, query_error, string, strings, TestResult};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::table::TableValue;
use iceberg::spec::FormatVersion;
use pretty_assertions::assert_eq;

const REFS: &str = "SELECT name, type, max_reference_age_in_ms, min_snapshots_to_keep, max_snapshot_age_in_ms FROM lake.db.\"orders$refs\" ORDER BY name";

async fn ids(service: &dyn SqlClient, version: &str) -> Vec<Vec<TableValue>> {
    let sql = format!("SELECT id FROM lake.db.orders {} ORDER BY id", version);
    query(service, &sql).await
}

pub async fn iceberg_branches(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    let first = lake.snapshot("orders").await.unwrap();
    query(service, "CREATE BRANCH audit IN TABLE lake.db.orders").await;
    let sql = "CREATE TAG \"end of year\" WITH (max_reference_age = '30d') IN TABLE lake.db.orders";
    query(service, sql).await;
    lake.append("orders", vec![longs([5]), strings(&["Oslo"]), longs([50])])
        .await;
    let sql = "CREATE BRANCH dev WITH (min_snapshots_to_keep = 3, max_snapshot_age = '1.5h') IN TABLE lake.db.orders FROM main";
    query(service, sql).await;
    let sql = format!("CREATE TAG v1 IN TABLE lake.db.orders FROM {}", first);
    query(service, &sql).await;
    let sql = "CREATE BRANCH IF NOT EXISTS audit IN TABLE lake.db.orders FROM dev";
    query(service, sql).await;
    assert_eq!(
        query(service, REFS).await,
        [
            rows(&[("audit", "BRANCH", NULL, NULL, NULL)]),
            rows(&[("dev", "BRANCH", NULL, 3, 5_400_000)]),
            rows(&[("end of year", "TAG", 2_592_000_000i64, NULL, NULL)]),
            rows(&[("main", "BRANCH", NULL, NULL, NULL)]),
            rows(&[("v1", "TAG", NULL, NULL, NULL)]),
        ]
        .concat()
    );
    for (name, expected) in [
        ("audit", rows(&[1, 2, 3, 4])),
        ("dev", rows(&[1, 2, 3, 4, 5])),
        ("end of year", rows(&[1, 2, 3, 4])),
        ("v1", rows(&[1, 2, 3, 4])),
    ] {
        let version = format!("FOR VERSION AS OF '{}'", name);
        assert_eq!(ids(service, &version).await, expected, "{}", name);
    }

    // Settings that aren't given stay.
    let sql = "CREATE OR REPLACE BRANCH dev WITH (min_snapshots_to_keep = 2) IN TABLE lake.db.orders FROM audit";
    query(service, sql).await;
    let sql = "CREATE OR REPLACE TAG v1 IN TABLE lake.db.orders";
    query(service, sql).await;
    query(service, "DROP TAG \"end of year\" IN TABLE lake.db.orders").await;
    query(service, "DROP TAG IF EXISTS lost IN TABLE lake.db.orders").await;
    assert_eq!(
        query(service, REFS).await,
        [
            rows(&[("audit", "BRANCH", NULL, NULL, NULL)]),
            rows(&[("dev", "BRANCH", NULL, 2, 5_400_000)]),
            rows(&[("main", "BRANCH", NULL, NULL, NULL)]),
            rows(&[("v1", "TAG", NULL, NULL, NULL)]),
        ]
        .concat()
    );
    let version = "FOR VERSION AS OF 'dev'";
    assert_eq!(ids(service, version).await, rows(&[1, 2, 3, 4]));
    let version = "FOR VERSION AS OF 'v1'";
    assert_eq!(ids(service, version).await, rows(&[1, 2, 3, 4, 5]));

    let sql = "ALTER BRANCH audit IN TABLE lake.db.orders FAST FORWARD TO v1";
    query(service, sql).await;
    query(service, sql).await;
    let version = "FOR VERSION AS OF 'audit'";
    assert_eq!(ids(service, version).await, rows(&[1, 2, 3, 4, 5]));
    let sql = "SELECT count(*) FROM lake.db.orders FOR VERSION AS OF 'dev' WHERE id NOT IN (SELECT id FROM lake.db.orders FOR VERSION AS OF 'audit')";
    assert_eq!(query(service, sql).await, rows(&[0]));
    // Takes the table back to an earlier snapshot.
    let sql = "CREATE OR REPLACE BRANCH main IN TABLE lake.db.orders FROM dev";
    query(service, sql).await;
    assert_eq!(ids(service, "").await, rows(&[1, 2, 3, 4]));

    lake.create_table_of_version_1("old", vec![("id", long())])
        .await;
    let before = query(service, REFS).await;
    for (sql, error) in [
        (
            "CREATE BRANCH audit IN TABLE lake.db.orders",
            "already has the branch 'audit'",
        ),
        (
            "CREATE BRANCH main IN TABLE lake.db.orders",
            "already has the branch 'main'",
        ),
        (
            "CREATE BRANCH IF NOT EXISTS v1 IN TABLE lake.db.orders",
            "'v1' is a tag",
        ),
        (
            "CREATE OR REPLACE TAG audit IN TABLE lake.db.orders",
            "'audit' is a branch",
        ),
        (
            "CREATE TAG x IN TABLE lake.db.orders FROM lost",
            "no branch or tag 'lost'",
        ),
        (
            "CREATE TAG x IN TABLE lake.db.orders FROM 1",
            "no snapshot 1",
        ),
        (
            "CREATE TAG x WITH (min_snapshots_to_keep = 1) IN TABLE lake.db.orders",
            "A tag has no property",
        ),
        (
            "CREATE BRANCH x WITH (max_snapshot_age = 7) IN TABLE lake.db.orders",
            "has to be a duration",
        ),
        (
            "CREATE BRANCH x WITH (min_snapshots_to_keep = 0) IN TABLE lake.db.orders",
            "a number from 1",
        ),
        (
            "CREATE OR REPLACE BRANCH main WITH (max_reference_age = '1d') IN TABLE lake.db.orders",
            "never expires",
        ),
        (
            "DROP BRANCH main IN TABLE lake.db.orders",
            "can't be dropped",
        ),
        ("DROP BRANCH v1 IN TABLE lake.db.orders", "'v1' is a tag"),
        ("DROP TAG lost IN TABLE lake.db.orders", "has no tag 'lost'"),
        (
            "ALTER BRANCH audit IN TABLE lake.db.orders FAST FORWARD TO dev",
            "can't be fast-forwarded",
        ),
        (
            "ALTER BRANCH lost IN TABLE lake.db.orders FAST FORWARD TO dev",
            "has no branch 'lost'",
        ),
        (
            "ALTER BRANCH v1 IN TABLE lake.db.orders FAST FORWARD TO dev",
            "'v1' is a tag",
        ),
        ("CREATE BRANCH x IN TABLE lake.db.old", "format version 1"),
        ("CREATE BRANCH x IN TABLE lake.db.lost", "lost"),
        ("CREATE BRANCH x IN TABLE db.orders", "Only iceberg tables"),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(error), "{}: {}", sql, message);
    }
    assert_eq!(query(service, REFS).await, before);
    Ok(())
}

pub async fn iceberg_branch_writes(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let lake = Lake::connect(service).await;
        create_orders(&lake).await;
        lake.upgrade("orders", version).await;
        let main = lake.snapshot("orders").await;
        query(service, "CREATE BRANCH audit IN TABLE lake.db.orders").await;
        query(service, "CREATE TAG before IN TABLE lake.db.orders").await;

        let sql = "INSERT INTO lake.db.orders @ audit VALUES (5, 'Oslo', 50), (6, 'Bergen', 60)";
        assert_eq!(query(service, sql).await, rows(&[2]));
        // The rest of a statement reads the main branch.
        let sql = "INSERT INTO lake.db.orders @audit (id, city) SELECT id + 100, city FROM lake.db.orders WHERE id > 2";
        assert_eq!(query(service, sql).await, rows(&[2]));
        let sql = "UPDATE lake.db.orders@audit SET amount = (SELECT count(*) FROM lake.db.orders) WHERE orders.amount IS NULL";
        assert_eq!(query(service, sql).await, rows(&[2]));
        let sql = "DELETE FROM lake.db.orders @ audit o WHERE o.city = 'Paris' OR o.id = 5";
        assert_eq!(query(service, sql).await, rows(&[3]));
        let sql = "MERGE INTO lake.db.orders @ audit o USING lake.db.orders s ON o.id = s.id WHEN MATCHED THEN UPDATE SET amount = o.amount + s.amount WHEN NOT MATCHED THEN INSERT (id, city, amount) VALUES (s.id, 'Rome', 0)";
        assert_eq!(query(service, sql).await, rows(&[4]));
        let sql = "INSERT INTO lake.db.orders @ audit SELECT * FROM lake.db.orders WHERE id > 100";
        assert_eq!(query(service, sql).await, rows(&[0]));

        let of_audit =
            "SELECT id, city, amount FROM lake.db.orders FOR VERSION AS OF 'audit' ORDER BY id";
        let expected = rows(&[
            (1, "Rome", 0),
            (2, "Rome", 0),
            (3, "Oslo", 60),
            (4, "Rome", 80),
            (6, "Bergen", 60),
            (103, "Oslo", 4),
            (104, "Rome", 4),
        ]);
        assert_eq!(query(service, of_audit).await, expected);
        assert_eq!(lake.snapshot("orders").await, main);
        assert_eq!(ids(service, "").await, rows(&[1, 2, 3, 4]));

        for (sql, error) in [
            (
                "INSERT INTO lake.db.orders @ before VALUES (7, 'Oslo', 70)",
                "'before' is a tag",
            ),
            ("DELETE FROM lake.db.orders @ before", "'before' is a tag"),
            (
                "UPDATE lake.db.orders @ lost SET id = 1",
                "has no branch 'lost'",
            ),
            (
                "INSERT INTO lake.db.\"orders$refs\" @ audit VALUES (1)",
                "can't be changed",
            ),
        ] {
            let message = query_error(service, sql).await;
            assert!(message.contains(error), "{}: {}", sql, message);
        }

        // Publishes the branch.
        let sql = "ALTER BRANCH main IN TABLE lake.db.orders FAST FORWARD TO audit";
        query(service, sql).await;
        let sql = "SELECT id, city, amount FROM lake.db.orders ORDER BY id";
        assert_eq!(query(service, sql).await, expected);
        assert_eq!(
            ids(service, "FOR VERSION AS OF 'before'").await,
            rows(&[1, 2, 3, 4])
        );
        if version == FormatVersion::V3 {
            // Every row has an id of its own.
            let lineage = lake.row_lineage("orders").await;
            let ids = lineage.iter().map(|(_, id, _)| id.unwrap());
            let ids = ids.collect::<std::collections::HashSet<_>>();
            assert_eq!(ids.len(), 7);
        }

        // Writes use the columns that the table has now, also on an older branch.
        lake.change_columns(
            "orders",
            vec![
                (1, "id", long()),
                (2, "town", string()),
                (3, "amount", long()),
                (4, "note", string()),
            ],
        )
        .await;
        let sql =
            "UPDATE lake.db.orders @ audit SET note = 'big' WHERE town = 'Rome' AND amount > 10";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = "INSERT INTO lake.db.orders @ audit VALUES (8, 'Rome', 80, 'new')";
        assert_eq!(query(service, sql).await, rows(&[1]));
        let sql = "SELECT id, note FROM lake.db.orders FOR VERSION AS OF 'audit' WHERE note IS NOT NULL ORDER BY id";
        assert_eq!(query(service, sql).await, rows(&[(4, "big"), (8, "new")]));
    }
    Ok(())
}

/// Tables of the built-in catalog, and external tables, whose source the names leave out.
pub async fn iceberg_branches_of_external_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    query(service, "CREATE SCHEMA sales").await;
    query(service, "CREATE EXTERNAL TABLE sales.orders (id bigint)").await;
    // Tags need a snapshot, and a branch gets one.
    let error = query_error(service, "CREATE TAG v1 IN TABLE sales.orders").await;
    assert!(error.contains("no snapshot for a tag"), "{}", error);
    let sql =
        "CREATE OR REPLACE BRANCH main WITH (min_snapshots_to_keep = 5) IN TABLE sales.orders";
    let error = query_error(service, sql).await;
    assert!(error.contains("has no snapshot yet"), "{}", error);
    query(
        service,
        "CREATE BRANCH audit WITH (max_reference_age = '7d') IN TABLE sales.orders",
    )
    .await;
    let of_audit = "SELECT id FROM sales.orders FOR VERSION AS OF 'audit' ORDER BY id";
    assert_eq!(query(service, of_audit).await.len(), 0);
    let sql = "INSERT INTO sales.orders @ audit VALUES (1), (2), (3)";
    assert_eq!(query(service, sql).await, rows(&[3]));
    let sql = "ALTER BRANCH audit IN TABLE sales.orders FAST FORWARD TO main";
    let error = query_error(service, sql).await;
    assert!(error.contains("can't be fast-forwarded"), "{}", error);
    let sql = "DELETE FROM sales.orders @ audit WHERE id = 2";
    assert_eq!(query(service, sql).await, rows(&[1]));
    assert_eq!(query(service, of_audit).await, rows(&[1, 3]));
    let sql = "SELECT count(*) FROM sales.orders";
    assert_eq!(query(service, sql).await, rows(&[0]));
    let sql = "SELECT name, max_reference_age_in_ms FROM sales.\"orders$refs\"";
    assert_eq!(query(service, sql).await, rows(&[("audit", 604_800_000)]));

    let sql = "ALTER BRANCH main IN TABLE sales.orders FAST FORWARD TO audit";
    query(service, sql).await;
    query(service, "DROP BRANCH audit IN TABLE sales.orders").await;
    let sql = "SELECT id FROM sales.orders ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 3]));
    let sql = "SELECT name FROM sales.\"orders$refs\"";
    assert_eq!(query(service, sql).await, rows(&["main"]));

    // Inserts into different branches at the same time don't disturb each other.
    query(service, "CREATE BRANCH audit IN TABLE sales.orders").await;
    for _ in 0..3 {
        let (main, audit) = tokio::join!(
            query(service, "INSERT INTO sales.orders VALUES (4)"),
            query(service, "INSERT INTO sales.orders @ audit VALUES (5)"),
        );
        assert_eq!((main, audit), (rows(&[1]), rows(&[1])));
    }
    let sql = "SELECT id FROM sales.orders ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 3, 4, 4, 4]));
    assert_eq!(query(service, of_audit).await, rows(&[1, 3, 5, 5, 5]));

    query(service, "CREATE TABLE sales.plain (id bigint)").await;
    let sql = "INSERT INTO sales.plain @ audit (id) VALUES (1)";
    let error = query_error(service, sql).await;
    assert!(
        error.contains("Only Iceberg tables have branches"),
        "{}",
        error
    );
    Ok(())
}
