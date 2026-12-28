//! Views of Iceberg catalogs.

use super::cleanup_tests::files;
use super::hive_server::HiveServer;
use super::lake::Lake;
use super::tests::{
    create_orders, is_cluster, longs, metadata_files, query, query_error, strings, TestResult,
};
use crate::rows::rows;
use crate::SqlClient;
use iceberg::spec::ViewRepresentation;
use pretty_assertions::assert_eq;

/// What all catalogs with views have in common. `s` is a schema with nothing in it.
async fn views_work(service: &dyn SqlClient, s: &str) {
    let run = async |sql: &str| query(service, &sql.replace("$s.", &format!("{}.", s))).await;
    let error = async |sql: &str, expected: &str| {
        let message = query_error(service, &sql.replace("$s.", &format!("{}.", s))).await;
        assert!(message.contains(expected), "{}: {}", sql, message);
    };
    let external = match s.contains('.') {
        true => "",
        false => "EXTERNAL",
    };
    run(&format!("CREATE {external} TABLE $s.orders AS SELECT * FROM (VALUES (1, 'Oslo', CAST(10.5 AS decimal(10, 2))), (2, 'Rome', 20), (3, 'Rome', NULL)) AS v (id, city, amount)")).await;

    run("CREATE VIEW $s.cities (city COMMENT 'Where to', n, total) COMMENT 'Orders by city' AS SELECT city, count(*), sum(amount) FROM $s.orders GROUP BY city").await;
    let cities = "SELECT city, n, CAST(total AS text) FROM $s.cities ORDER BY city";
    let expected = rows(&[("Oslo", 1, "10.50"), ("Rome", 2, "20.00")]);
    assert_eq!(run(cities).await, expected);
    if let Some((source, schema)) = s.split_once('.') {
        let sql = format!("SELECT table_name, table_type FROM {source}.information_schema.tables WHERE table_schema = '{schema}' AND table_name IN ('orders', 'cities') ORDER BY 1");
        let expected = rows(&[("cities", "VIEW"), ("orders", "BASE TABLE")]);
        assert_eq!(run(&sql).await, expected);
    }
    // Later rows are there, and the plan reads only what the query needs.
    run("INSERT INTO $s.orders VALUES (4, 'Bern', 1)").await;
    let sql = "SELECT v.n, o.id FROM $s.cities AS v JOIN $s.orders o ON v.city = o.city WHERE v.city = 'Bern'";
    assert_eq!(run(sql).await, rows(&[(1, 4)]));
    let sql = "WITH v AS (SELECT * FROM $s.cities) SELECT sum(n) FROM v UNION ALL SELECT count(*) FROM $s.cities ORDER BY 1";
    assert_eq!(run(sql).await, rows(&[3, 4]));
    let sql = "SELECT count(*) FROM (SELECT * FROM $s.cities LIMIT 2) v";
    assert_eq!(run(sql).await, rows(&[2]));

    error("CREATE VIEW $s.cities AS SELECT 1 AS x", "already exists").await;
    error(
        "CREATE VIEW $s.orders AS SELECT 1 AS x",
        "is already a table",
    )
    .await;
    error(
        "CREATE OR REPLACE VIEW $s.orders AS SELECT 1 AS x",
        "is already a table",
    )
    .await;
    run("CREATE VIEW IF NOT EXISTS $s.cities AS SELECT 1 AS x").await;
    run("CREATE VIEW IF NOT EXISTS $s.orders AS SELECT 1 AS x").await;
    error(
        &format!("CREATE {external} TABLE $s.cities (id int)"),
        "already exists",
    )
    .await;

    run("CREATE OR REPLACE VIEW $s.cities AS SELECT DISTINCT city FROM $s.orders WHERE id < 4")
        .await;
    let sql = "SELECT * FROM $s.cities ORDER BY 1";
    assert_eq!(run(sql).await, rows(&["Oslo", "Rome"]));
    // The same text again, another one, and the first one again.
    let replace =
        "CREATE OR REPLACE VIEW $s.cities AS SELECT DISTINCT city FROM $s.orders WHERE id <";
    for (id, expected) in [
        (4, rows(&["Oslo", "Rome"])),
        (2, rows(&["Oslo"])),
        (4, rows(&["Oslo", "Rome"])),
    ] {
        run(&format!("{replace} {id}")).await;
        assert_eq!(run(sql).await, expected);
    }
    run("CREATE OR REPLACE VIEW $s.new AS SELECT * FROM $s.cities WHERE city <> 'it''s'").await;
    assert_eq!(
        run("SELECT city FROM $s.new ORDER BY 1").await,
        rows(&["Oslo", "Rome"])
    );
    error(
        "CREATE OR REPLACE VIEW $s.cities AS SELECT * FROM $s.new",
        "read each other",
    )
    .await;
    error(
        "CREATE VIEW $s.itself AS SELECT * FROM $s.itself",
        "itself'",
    )
    .await;

    // Only tables can be changed.
    for sql in [
        "INSERT INTO $s.cities VALUES ('Bergen')",
        "DELETE FROM $s.cities",
        "UPDATE $s.cities SET city = 'Bergen'",
        "MERGE INTO $s.cities c USING $s.orders o ON o.city = c.city WHEN MATCHED THEN DELETE",
        "ALTER TABLE $s.cities EXECUTE optimize",
        "ALTER TABLE $s.cities ADD COLUMN x int",
        "ALTER TABLE IF EXISTS $s.cities DROP COLUMN city",
        "CREATE BRANCH audit IN TABLE $s.cities",
        "DELETE FROM $s.cities @ audit",
        "INSERT INTO $s.cities @ audit SELECT * FROM $s.orders",
    ] {
        error(sql, "is a view").await;
    }
    // Also one that is planned already, because another view reads it.
    let sql = "INSERT INTO $s.cities SELECT * FROM $s.new";
    error(sql, "is a view").await;
    error("ANALYZE $s.cities", "not a view").await;
    error("DROP TABLE $s.cities", "DROP VIEW").await;
    error("DROP TABLE IF EXISTS $s.cities", "DROP VIEW").await;
    run("DROP TABLE IF EXISTS $s.missing").await;
    error("DROP VIEW $s.orders", "DROP TABLE").await;
    error("DROP VIEW $s.missing", "does not exist").await;
    error("DROP VIEW $s.cities, $s.missing", "does not exist").await;
    error(
        "SELECT * FROM $s.cities FOR VERSION AS OF 1",
        "as of a version",
    )
    .await;

    error("CREATE VIEW $s.w AS SELECT * FROM $s.missing", "missing'").await;
    error(
        "CREATE VIEW $s.w AS SELECT nothing FROM $s.orders",
        "nothing",
    )
    .await;
    error(
        "CREATE VIEW $s.w AS SELECT id, city AS id FROM $s.orders",
        "id",
    )
    .await;
    error(
        "CREATE VIEW $s.w (a) AS SELECT id, city FROM $s.orders",
        "1 columns in its list",
    )
    .await;
    error(
        "CREATE VIEW $s.w AS SELECT * FROM other.local",
        "no Iceberg table or view",
    )
    .await;
    error(
        "CREATE MATERIALIZED VIEW $s.w AS SELECT 1 AS x",
        "MATERIALIZED",
    )
    .await;

    // Rows of the metadata are read by one node only.
    run("CREATE VIEW $s.history AS SELECT count(*) AS n FROM $s.\"orders$snapshots\"").await;
    assert_eq!(run("SELECT n FROM $s.history").await, rows(&[2]));

    // Statements that write to a branch read views too. These read the main branch.
    run("CREATE BRANCH audit IN TABLE $s.orders").await;
    run("INSERT INTO $s.orders @ audit (id) SELECT count(*) FROM $s.cities").await;
    run("DELETE FROM $s.orders @ audit WHERE city IN (SELECT city FROM $s.cities)").await;
    let sql = "SELECT count(*) FROM $s.orders FOR VERSION AS OF 'audit' WHERE city IS NULL";
    assert_eq!(run(sql).await, rows(&[1]));
    run("DROP BRANCH audit IN TABLE $s.orders").await;

    // A view stays as it is when its table gets other columns.
    run("CREATE VIEW $s.everything AS SELECT * FROM $s.orders").await;
    run("DROP TABLE $s.orders").await;
    error("SELECT * FROM $s.everything", "everything").await;
    run(&format!("CREATE {external} TABLE $s.orders AS SELECT 'new' AS extra, 'Bern' AS city, 7 AS id, CAST(1 AS decimal(10, 2)) AS amount")).await;
    let sql = "SELECT id, city FROM $s.everything";
    assert_eq!(run(sql).await, rows(&[(7, "Bern")]));
    run("DROP TABLE $s.orders").await;
    run(&format!("CREATE {external} TABLE $s.orders AS SELECT 'x' AS id, 'Bern' AS city, CAST(1 AS decimal(10, 2)) AS amount")).await;
    error("SELECT * FROM $s.everything", "CREATE OR REPLACE VIEW").await;

    run("DROP VIEW $s.cities").await;
    run("DROP VIEW IF EXISTS $s.cities, $s.new, $s.everything, $s.history").await;
    error("SELECT * FROM $s.cities", "cities").await;
    run("DROP TABLE $s.orders").await;
}

pub async fn iceberg_views(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    // Next to the tables of Cube Store
    query(service, "CREATE SCHEMA other").await;
    query(service, "CREATE TABLE other.local (id int)").await;
    query(service, "CREATE SCHEMA sales").await;
    Box::pin(views_work(service, "sales")).await;
    let error = query_error(service, "CREATE VIEW other.local AS SELECT 1 AS x").await;
    assert!(error.contains("not an iceberg table"), "{}", error);
    let error = query_error(service, "CREATE VIEW nowhere.v AS SELECT 1 AS x").await;
    assert!(error.contains("CREATE SCHEMA"), "{}", error);
    let error = query_error(service, "CREATE VIEW v AS SELECT 1 AS x").await;
    assert!(error.contains("CREATE VIEW v"), "{}", error);
    // The parser changes how a time series this long is grouped.
    let days =
        (0..100).map(|i| format!("SELECT to_timestamp('2024-01-01 00:00:{:02}') AS t", i % 60));
    let days = days.collect::<Vec<_>>().join(" UNION ALL ");
    query(service, &format!("CREATE VIEW other.series AS {}", days)).await;
    let sql = "SELECT count(t) FROM other.series";
    assert_eq!(query(service, sql).await, rows(&[100]));
    query(service, "DROP VIEW other.series").await;
    let sql = "CREATE VIEW other.months AS SELECT date_trunc('month', DATE '2024-02-03') AS month";
    query(service, sql).await;
    let sql = "SELECT CAST(month AS varchar) FROM other.months WHERE month > DATE '2024-01-31'";
    let month = query(service, sql).await;
    assert!(format!("{:?}", month).contains("2024-02-01"), "{:?}", month);
    query(service, "DROP VIEW other.months").await;
    query(service, "CREATE VIEW other.v AS SELECT 1 AS x").await;
    assert_eq!(query(service, "SELECT v.x FROM other.v").await, rows(&[1]));
    query(service, "INSERT INTO other.local (id) VALUES (1), (2)").await;
    let sql = "SELECT l.id, v.x FROM other.local l LEFT JOIN other.v ON v.x = l.id ORDER BY 1";
    assert_eq!(query(service, sql).await, rows(&[(1, Some(1)), (2, None)]));
    let sql = "CREATE VIEW other.w AS SELECT id FROM other.local";
    let error = query_error(service, sql).await;
    assert!(error.contains("views can read only"), "{}", error);
    let error = query_error(service, "DROP SCHEMA other").await;
    assert!(error.contains("other"), "{}", error);
    query(service, "DROP TABLE other.local").await;
    let error = query_error(service, "DROP SCHEMA other").await;
    assert!(error.contains("views"), "{}", error);
    query(service, "DROP VIEW cubestore.other.v").await;
    query(service, "DROP SCHEMA other").await;

    let warehouse = tempfile::tempdir()?;
    let source = format!(
        "CREATE SOURCE OR UPDATE own AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
        warehouse.path().display()
    );
    query(service, &source).await;
    query(service, "CREATE SCHEMA own.sales").await;
    Box::pin(views_work(service, "own.sales")).await;
    // A drop can fail when the files are gone already, and has to work the next time.
    query(service, "CREATE VIEW own.sales.half_gone AS SELECT 1 AS x").await;
    for entry in std::fs::read_dir(warehouse.path())? {
        std::fs::remove_dir_all(entry?.path())?;
    }
    query(service, "DROP VIEW own.sales.half_gone").await;
    query(service, "DROP SCHEMA own.sales").await;
    Ok(())
}

pub async fn iceberg_views_in_rest_catalog(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    Box::pin(views_work(service, "lake.db")).await;

    create_orders(&lake).await;
    let create = "CREATE VIEW lake.db.v (id COMMENT 'Number') COMMENT 'Orders' WITH (owner = 'me') AS SELECT id FROM lake.db.orders";
    query(service, create).await;
    let sql_of = || {
        let view = lake.server.view("db", "v").unwrap();
        let representations = view.current_version().representations().iter();
        let sql = representations
            .map(|ViewRepresentation::Sql(sql)| (sql.dialect.clone(), sql.sql.clone()));
        (view.properties().clone(), sql.collect::<Vec<_>>())
    };
    let (properties, sql) = sql_of();
    assert_eq!(properties["comment"], "Orders");
    assert_eq!(properties["owner"], "me");
    // Another name of the source works too.
    let expected = (
        "cubestore".to_string(),
        "SELECT id FROM db.orders".to_string(),
    );
    assert_eq!(sql, [expected]);
    lake.create_source(service, "sea").await;
    let sum = "SELECT sum(id) FROM sea.db.v";
    assert_eq!(query(service, sum).await, rows(&[10]));

    let create = "CREATE VIEW lake.db.doubled AS SELECT *, amount * 2 FROM lake.db.orders";
    for select in [
        create,
        "CREATE VIEW lake.db.doubled AS SELECT * FROM (SELECT id, amount * 2 FROM lake.db.orders) t",
        "CREATE VIEW lake.db.doubled AS WITH t AS (SELECT amount * 2 FROM lake.db.orders UNION ALL SELECT 1) SELECT * FROM t",
    ] {
        let error = query_error(service, select).await;
        assert!(error.contains("a name with AS"), "{}", error);
    }
    let create = create.replace("* 2", "* 2 AS twice");
    query(service, &create).await;
    let doubled = "SELECT sum(twice) FROM sea.db.doubled";
    assert_eq!(query(service, doubled).await, rows(&[200]));
    query(service, "DROP VIEW lake.db.doubled").await;
    query(
        service,
        "CREATE TABLE lake.db.dots AS SELECT 1 AS \"datalake.id\"",
    )
    .await;
    query(
        service,
        "CREATE VIEW lake.db.dotted AS SELECT *, 2 AS \"lake.x\" FROM lake.db.dots",
    )
    .await;
    let dotted = "SELECT \"datalake.id\", \"lake.x\" FROM sea.db.dotted";
    assert_eq!(query(service, dotted).await, rows(&[(1, 2)]));
    query(service, "DROP VIEW lake.db.dotted").await;
    query(service, "DROP TABLE lake.db.dots").await;
    let snapshot = lake.snapshot("orders").await.unwrap();
    query(service, "INSERT INTO lake.db.orders VALUES (5, 'Bern', 50)").await;
    let sql = format!("CREATE VIEW lake.db.added AS SELECT now.id FROM lake.db.orders AS now LEFT JOIN lake.db.orders FOR VERSION AS OF {snapshot} AS before ON now.id = before.id WHERE before.id IS NULL");
    query(service, &sql).await;
    let sql = "SELECT id FROM sea.db.added";
    assert_eq!(query(service, sql).await, rows(&[5]));
    query(service, "DROP VIEW lake.db.added").await;
    query(service, "DELETE FROM lake.db.orders WHERE id = 5").await;
    // Tables with the same name in two sources
    let other = Lake::start().await;
    create_orders(&other).await;
    let other_order = vec![longs([9]), strings(&["Bern"]), longs([1])];
    other.append("orders", other_order).await;
    other.create_source(service, "other_lake").await;
    let join = "SELECT count(*) AS n, sum(lake.db.orders.id) AS ids FROM other_lake.db.orders JOIN lake.db.orders ON other_lake.db.orders.id = lake.db.orders.id";
    query(service, &format!("CREATE VIEW lake.db.joined AS {join}")).await;
    for sql in [join, "SELECT n, ids FROM sea.db.joined"] {
        assert_eq!(query(service, sql).await, rows(&[(4, 10)]), "{}", sql);
    }
    query(service, "DROP VIEW lake.db.joined").await;

    // A field of a struct, after the full name of its column
    let create =
        "CREATE TABLE lake.db.nested AS SELECT named_struct('a', id) AS s FROM lake.db.orders";
    query(service, create).await;
    let fields = "SELECT sum(lake.db.nested.s.a) AS total FROM lake.db.nested";
    query(service, &format!("CREATE VIEW lake.db.fields AS {fields}")).await;
    for sql in [fields, "SELECT total FROM sea.db.fields"] {
        assert_eq!(query(service, sql).await, rows(&[10]), "{}", sql);
    }
    query(service, "DROP VIEW lake.db.fields").await;
    query(service, "DROP TABLE lake.db.nested").await;

    // Others can replace the view at the same time.
    lake.server.fail_commits(2);
    let replace = "CREATE OR REPLACE VIEW lake.db.v AS SELECT id + 1 AS id FROM lake.db.orders";
    query(service, replace).await;
    assert_eq!(query(service, sum).await, rows(&[14]));
    assert!(!sql_of().0.contains_key("comment"));
    assert_eq!(lake.server.view("db", "v").unwrap().versions().len(), 2);

    query(service, "CREATE VIEW lake.db.w AS SELECT 1 AS x").await;
    let schema = "WHERE table_schema = 'db' ORDER BY table_name";
    let sql = format!("SELECT table_name, table_type FROM lake.information_schema.tables {schema}");
    for views_as_tables in [true, false] {
        lake.server.list_views_as_tables(views_as_tables);
        assert_eq!(
            query(service, &sql).await,
            rows(&[("orders", "BASE TABLE"), ("v", "VIEW"), ("w", "VIEW")])
        );
    }
    let sql =
        format!("SELECT table_name, view_definition FROM lake.information_schema.views {schema}");
    assert_eq!(
        query(service, &sql).await,
        rows(&[
            ("v", "SELECT id + 1 AS id FROM db.orders"),
            ("w", "SELECT 1 AS x")
        ])
    );
    // A refused page doesn't pass for a catalog without views.
    let page = "/v1/namespaces/db/views?pageToken=1";
    lake.server.refuse(page, 400);
    let sql = "SELECT table_name FROM lake.information_schema.views";
    let error = query_error(service, sql).await;
    assert!(error.contains("400"), "{}", error);
    lake.server.accept_all();
    query(service, "DROP VIEW lake.db.w").await;
    let sql =
        "SELECT column_name, data_type FROM lake.information_schema.columns WHERE table_name = 'v'";
    assert_eq!(query(service, sql).await, rows(&[("id", "bigint")]));

    // One that can't be read doesn't hide the tables.
    lake.server.refuse("/v1/namespaces/db/views/v", 403);
    let sql = "SELECT DISTINCT table_name FROM lake.information_schema.columns";
    assert_eq!(query(service, sql).await, rows(&["orders"]));
    let sql = "SELECT table_name FROM lake.information_schema.views";
    let error = query_error(service, sql).await;
    assert!(error.contains("Unable to list"), "{}", error);
    lake.server.accept_all();

    // A wrong name of a table is still reported as such.
    lake.server.refuse("/v1/namespaces/db/views/typo", 403);
    for sql in ["SELECT * FROM lake.db.typo", "DELETE FROM lake.db.typo"] {
        let error = query_error(service, sql).await;
        assert!(error.contains("'db.typo' is not found"), "{}", error);
        assert!(error.contains("403"), "{}", error);
    }
    lake.server.accept_all();

    // A view that can't be read can still be dropped.
    query(service, "CREATE VIEW lake.db.newer AS SELECT 1 AS x").await;
    lake.server.set_unknown_view("db", "newer");
    query_error(service, "SELECT * FROM lake.db.newer").await;
    let error = query_error(service, "DROP TABLE lake.db.newer").await;
    assert!(error.contains("DROP VIEW"), "{}", error);
    query(service, "DROP VIEW lake.db.newer").await;
    assert!(lake.server.view("db", "newer").is_none());
    query(service, "CREATE VIEW lake.db.huge AS SELECT 1 AS x").await;
    let property = ("note", &*"x".repeat(33 << 20));
    lake.server.set_view_property("db", "huge", property);
    let error = query_error(service, "SELECT * FROM lake.db.huge").await;
    assert!(error.contains("has more than"), "{}", error);
    let error = query_error(service, "DROP TABLE lake.db.huge").await;
    assert!(error.contains("DROP VIEW"), "{}", error);
    query(service, "DROP VIEW lake.db.huge").await;
    assert!(lake.server.view("db", "huge").is_none());

    // Catalogs don't have to support views.
    for status in [400, 403, 404, 405, 501] {
        lake.server.refuse("/v1/namespaces/db/views", status);
        let sql = "SELECT table_name FROM lake.information_schema.tables";
        assert_eq!(query(service, sql).await, rows(&["orders"]), "{}", status);
    }
    lake.server.refuse("/v1/namespaces/db/views", 501);
    let error = query_error(service, "CREATE VIEW lake.db.w AS SELECT 1 AS x").await;
    assert!(error.contains("may not support views"), "{}", error);
    Ok(())
}

pub async fn iceberg_views_in_hive(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [3, 4] {
        let warehouse = tempfile::tempdir()?;
        let (server, uri) = HiveServer::start(version).await;
        let source = format!(
            "CREATE SOURCE OR UPDATE hive AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 'file://{}')",
            uri,
            warehouse.path().display()
        );
        query(service, &source).await;
        query(service, "CREATE SCHEMA hive.sales").await;
        Box::pin(views_work(service, "hive.sales")).await;
        assert_eq!(server.held_locks(), 0);

        let create = "CREATE VIEW hive.sales.v AS SELECT 1 AS id, 'a' AS name";
        query(service, create).await;
        let parameter = |name: &str| server.table_parameter("sales", "v", name);
        assert_eq!(parameter("table_type").unwrap(), "ICEBERG-VIEW");
        let first = parameter("metadata_location").unwrap();
        let columns = [("id", "bigint"), ("name", "string")];
        let columns = columns.map(|(name, kind)| (name.to_string(), kind.to_string()));
        assert_eq!(server.columns("sales", "v"), columns);
        let replace = "CREATE OR REPLACE VIEW hive.sales.v AS SELECT 2 AS id";
        query(service, replace).await;
        assert_ne!(parameter("metadata_location").unwrap(), first);
        assert_eq!(
            query(service, "SELECT * FROM hive.sales.v").await,
            rows(&[2])
        );
        let sql = "SELECT table_name FROM hive.information_schema.views";
        assert_eq!(query(service, sql).await, rows(&["v"]));

        // Changes are looked up if the answer to them got lost, and their files stay if they can
        // still come.
        let alter = match version >= 4 {
            true => "alter_table_req",
            false => "alter_table",
        };
        let select = "SELECT * FROM hive.sales.v";
        server.lose_next(alter, true);
        query(service, &replace.replace('2', "3")).await;
        assert_eq!(query(service, select).await, rows(&[3]));
        let count = metadata_files(warehouse.path());
        server.lose_next(alter, false);
        query_error(service, &replace.replace('2', "4")).await;
        assert_eq!(query(service, select).await, rows(&[3]));
        assert_eq!(metadata_files(warehouse.path()), count + 1);
        server.expire_locks();
        server.follow_next(|current| {
            let path = current.trim_start_matches("file://");
            let (directory, _) = path.rsplit_once('/').unwrap();
            let next = format!("{directory}/00099-followed.metadata.json");
            std::fs::copy(path, &next).unwrap();
            format!("file://{next}")
        });
        server.lose_next(alter, true);
        query(service, &replace.replace('2', "5")).await;
        assert_eq!(query(service, select).await, rows(&[5]));
        assert!(parameter("metadata_location").unwrap().contains("00099"));
        server.lose_next("create_table", true);
        query(service, "CREATE VIEW hive.sales.found AS SELECT 1 AS id").await;
        assert_eq!(server.held_locks(), 0);
        query(service, "DROP VIEW hive.sales.found").await;

        // Nothing is left of a table that can't be created.
        let count = files(warehouse.path()).len();
        let create = "CREATE TABLE hive.sales.v (id int)";
        let error = query_error(service, create).await;
        assert!(error.contains("already exists"), "{}", error);
        assert_eq!(files(warehouse.path()).len(), count);

        // The entry could name the file of another view.
        query(service, "DROP VIEW hive.sales.v").await;
        query_error(service, "SELECT * FROM hive.sales.v").await;
        assert_eq!(files(warehouse.path()).len(), count);

        // Views of Hive itself aren't Iceberg views.
        server.add_other_table("sales", "other");
        query_error(service, "SELECT * FROM hive.sales.other").await;
        query_error(service, "DROP VIEW hive.sales.other").await;
    }
    Ok(())
}

pub async fn iceberg_views_of_other_engines(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    query(service, "CREATE TABLE lake.db.sales AS SELECT * FROM (VALUES (1, CAST(1.5 AS decimal(10, 2)), DATE '2024-01-31', CAST(1.5 AS double)), (2, CAST(2.5 AS decimal(10, 2)), DATE '2024-02-01', CAST(2.5 AS double))) v (id, price, day, weight)").await;
    let add = |name: &str, dialect: &str, sql: &str, columns: &[(&str, &str)]| {
        let server = &lake.server;
        server.add_view("db", name, &[(dialect, sql)], columns, &["db"]);
    };

    add(
        "trino",
        "trino",
        "SELECT City, COUNT(*) N, sum(\"amount\") FROM Orders WHERE id > 1 GROUP BY 1 HAVING count(*) > 0 ORDER BY 2",
        &[("city", "string"), ("n", "long"), ("_col2", "long")],
    );
    assert_eq!(
        query(
            service,
            "SELECT city, n, _col2 FROM lake.db.trino ORDER BY city"
        )
        .await,
        rows(&[("Oslo", 1, 30), ("Paris", 1, 20), ("Rome", 1, 40)])
    );
    add(
        "months",
        "trino",
        "SELECT date_trunc('month', day) AS month, sum(price * 2) total FROM db.sales WHERE price >= 1.5 AND day < DATE '2024-03-01' GROUP BY date_trunc('month', day)",
        &[("month", "date"), ("total", "decimal(38, 2)")],
    );
    let sql = "SELECT CAST(month AS text), CAST(total AS text) FROM lake.db.months ORDER BY 1";
    assert_eq!(
        query(service, sql).await,
        rows(&[("2024-01-01", "3.00"), ("2024-02-01", "5.00")])
    );
    add(
        "spark",
        "spark",
        "WITH big AS (SELECT * FROM `db`.`orders` WHERE amount > 10) SELECT o.id, b.city FROM orders o LEFT JOIN big b ON o.id = b.id",
        &[("id", "long"), ("city", "string")],
    );
    let sql = "SELECT count(*), count(city) FROM lake.db.spark";
    assert_eq!(query(service, sql).await, rows(&[(4, 3)]));
    // `UNION` goes by the places of the columns.
    let (id, city, amount) = (("id", "long"), ("city", "string"), ("amount", "long"));
    let union = "SELECT * FROM orders UNION ALL SELECT * FROM orders";
    add("twice", "spark", union, &[id, city, amount]);
    let sql = "SELECT count(*), sum(id) FROM lake.db.twice";
    assert_eq!(query(service, sql).await, rows(&[(8, 20)]));
    add("moved", "spark", union, &[amount, city, id]);
    let error = query_error(service, "SELECT * FROM lake.db.moved").await;
    assert!(error.contains("another order"), "{}", error);
    // A new column would change which rows are the same.
    query(service, "CREATE TABLE lake.db.grows AS SELECT 1 AS a").await;
    let views = [
        ("SELECT DISTINCT * FROM grows", "returns 2"),
        ("SELECT * FROM grows UNION SELECT * FROM grows", "returns 2"),
        (
            "SELECT * FROM (SELECT DISTINCT * FROM grows) g",
            "returns 2",
        ),
        ("SELECT * FROM grows", ""),
        // Its own columns stay, and Trino reads it too.
        (
            "SELECT count(*) AS a FROM (SELECT DISTINCT * FROM grows) g",
            "count",
        ),
    ];
    for (i, (sql, _)) in views.iter().enumerate() {
        add(&format!("grown{i}"), "trino", sql, &[("a", "long")]);
        let sql = format!("SELECT a FROM lake.db.grown{i}");
        assert_eq!(query(service, &sql).await, rows(&[1]));
    }
    query(service, "ALTER TABLE lake.db.grows ADD COLUMN b int").await;
    query(service, "INSERT INTO lake.db.grows VALUES (1, 2)").await;
    for (i, (_, reason)) in views.iter().enumerate() {
        let sql = format!("SELECT a FROM lake.db.grown{i}");
        match *reason {
            "" => assert_eq!(query(service, &sql).await, rows(&[1, 1])),
            "count" => assert_eq!(query(service, &sql).await, rows(&[2])),
            reason => {
                let error = query_error(service, &sql).await;
                assert!(error.contains(reason), "{}", error);
            }
        }
    }
    // Long queries take neither the stack nor the time of all.
    let repeat = |part: &str, between: &str| vec![part; 100].join(between);
    let nested = |start: &str, end: &str| format!("{}a{}", start.repeat(20), end.repeat(20));
    for (i, (sql, count)) in [
        (format!("SELECT {} AS a FROM grows", repeat("a", " + ")), 2),
        // As long as they can be
        (vec!["SELECT a FROM grows"; 250].join(" UNION ALL "), 500),
        (
            format!(
                "SELECT a FROM grows WHERE {}",
                vec!["a = 1"; 500].join(" OR ")
            ),
            2,
        ),
        (
            format!("SELECT a FROM grows WHERE {}", repeat("a = 1", " AND ")),
            2,
        ),
        (
            format!("SELECT {} AS a FROM grows", nested("nullif(", ", 2)")),
            2,
        ),
        (format!("SELECT {} AS a FROM grows", nested("-(", ")")), 2),
    ]
    .into_iter()
    .enumerate()
    {
        add(&format!("long{i}"), "trino", &sql, &[("a", "long")]);
        let count_rows = format!("SELECT count(a) FROM lake.db.long{i}");
        assert_eq!(query(service, &count_rows).await, rows(&[count]), "{}", sql);
    }
    // Anyone who can write to a catalog can put these there.
    for dialect in ["trino", "spark", "cubestore"] {
        for (name, sql) in [
            (
                "unions",
                vec!["SELECT a FROM grows"; 50_000].join(" UNION ALL "),
            ),
            (
                "sums",
                format!("SELECT {} AS a FROM grows", vec!["a"; 100_000].join(" + ")),
            ),
            (
                "joins",
                format!(
                    "SELECT 1 AS a FROM {}",
                    vec!["grows"; 100_000].join(" JOIN ")
                ),
            ),
            (
                "intervals",
                format!("SELECT {} '1' DAY AS a", "INTERVAL ".repeat(100_000)),
            ),
            (
                "tables",
                format!("SELECT 1 AS a FROM {}", vec!["grows"; 100_000].join(", ")),
            ),
        ] {
            add(name, dialect, &sql, &[("a", "long")]);
            let message = query_error(service, &format!("SELECT a FROM lake.db.{name}")).await;
            assert!(message.contains("can have up to"), "{}: {}", name, message);
        }
    }
    // The parser recurses over these too, and refuses them.
    for (name, sql) in [
        (
            "joins",
            format!("SELECT 1 AS a FROM {}", vec!["grows"; 250].join(" JOIN ")),
        ),
        (
            "intervals",
            format!("SELECT {} '1' DAY AS a", "INTERVAL ".repeat(40)),
        ),
    ] {
        add(name, "trino", &sql, &[("a", "long")]);
        query_error(service, &format!("SELECT a FROM lake.db.{name}")).await;
    }
    add("wide0", "trino", "SELECT a FROM grows", &[("a", "long")]);
    for i in 1..10 {
        let factors = (0..10).map(|n| format!("wide{} t{n}", i - 1));
        let sql = format!(
            "SELECT t0.a FROM {}",
            factors.collect::<Vec<_>>().join(" CROSS JOIN ")
        );
        add(&format!("wide{i}"), "trino", &sql, &[("a", "long")]);
    }
    let message = query_error(service, "SELECT count(a) FROM lake.db.wide9").await;
    assert!(message.contains("too long, together"), "{}", message);
    // The optimizer can make one expression of those in views over each other.
    add("sum0", "trino", "SELECT a FROM grows", &[("a", "long")]);
    for i in 1..8 {
        let sql = format!("SELECT a{} AS a FROM sum{}", " + 1".repeat(400), i - 1);
        add(&format!("sum{i}"), "trino", &sql, &[("a", "long")]);
    }
    assert_eq!(
        query(service, "SELECT max(a) FROM lake.db.sum1").await,
        rows(&[401])
    );
    let message = query_error(service, "SELECT max(a) FROM lake.db.sum7").await;
    assert!(message.contains("too long, together"), "{}", message);
    // Spark can give the columns of `*` other names, also those of each other.
    let swapped = [("amount", "long"), ("place", "string"), ("id", "long")];
    add("swapped", "spark", "SELECT * FROM orders", &swapped);
    let names = ("spark.query-column-names", "id,city,amount");
    lake.server.set_view_property("db", "swapped", names);
    let sql = "SELECT amount, place, id FROM lake.db.swapped WHERE place = 'Rome'";
    assert_eq!(query(service, sql).await, rows(&[(4, "Rome", 40)]));
    let names = ("spark.query-column-names", "id,city");
    lake.server.set_view_property("db", "swapped", names);
    let message = query_error(service, sql).await;
    assert!(message.contains("names 2 columns"), "{}", message);
    let columns = [
        ("id", "long"),
        ("city", "string"),
        ("amount", "long"),
        ("Total", "long"),
    ];
    let sql = "SELECT *, amount * 2 AS Total FROM orders WHERE id = 4";
    add("mixed_case", "spark", sql, &columns);
    let sql = "SELECT id, \"Total\" FROM lake.db.mixed_case";
    assert_eq!(query(service, sql).await, rows(&[(4, 80)]));
    let sql = "SELECT orders.*, db.orders.id AS again FROM orders";
    let columns = [id, city, amount, ("again", "long")];
    add("of_table", "trino", sql, &columns);
    let sql = "SELECT city, again FROM lake.db.of_table WHERE id = 4";
    assert_eq!(query(service, sql).await, rows(&[("Rome", 4)]));

    // The engine can have saved the catalog of the tables.
    let other = Lake::start().await;
    create_orders(&other).await;
    let other_order = vec![longs([9]), strings(&["Bern"]), longs([1])];
    other.append("orders", other_order).await;
    other.create_source(service, "elsewhere_lake").await;
    add(
        "saved",
        "trino",
        "SELECT count(*) AS n FROM orders",
        &[("n", "long")],
    );
    let sql = "SELECT n FROM lake.db.saved";
    assert_eq!(query(service, sql).await, rows(&[4]));
    lake.server
        .set_default_catalog("db", "saved", "elsewhere_lake");
    assert_eq!(query(service, sql).await, rows(&[5]));
    lake.server.set_default_catalog("db", "saved", "nowhere");
    let message = query_error(service, sql).await;
    assert!(message.contains("'nowhere' is not found"), "{}", message);

    query(service, "CREATE TABLE lake.db.prices AS SELECT CAST(1.5 AS decimal(15, 2)) AS exact, CAST(1.5 AS decimal(16, 2)) AS longer").await;
    let sql = "SELECT CAST(exact AS double) AS x FROM prices";
    add("exact", "trino", sql, &[("x", "double")]);
    let sql = "SELECT x FROM lake.db.exact";
    assert_eq!(query(service, sql).await, rows(&[1.5]));

    // The best of several dialects is read, and views read each other.
    let both = [
        ("hive", "SELECT nonsense"),
        ("Trino", "SELECT id FROM spark WHERE city = 'Rome'"),
    ];
    lake.server
        .add_view("db", "both", &both, &[("id", "int")], &["db"]);
    let sql = "SELECT id FROM lake.db.both";
    assert_eq!(query(service, sql).await, rows(&[4]));

    for (sql, columns, reason) in [
        (
            "SELECT id / 2 AS x FROM orders",
            ("x", "long"),
            "operator /",
        ),
        ("SELECT id FROM orders LIMIT 1", ("id", "long"), "LIMIT"),
        (
            "SELECT id FROM orders WHERE city = 1",
            ("id", "long"),
            "types",
        ),
        (
            "SELECT id FROM sales WHERE weight > 1",
            ("id", "long"),
            "weight",
        ),
        (
            "SELECT max(weight) m FROM sales",
            ("m", "double"),
            "floating",
        ),
        (
            "SELECT weight FROM sales GROUP BY 1",
            ("weight", "double"),
            "floating",
        ),
        (
            "SELECT DISTINCT weight FROM sales",
            ("weight", "double"),
            "floating",
        ),
        (
            "SELECT CAST(x AS varchar) y FROM (SELECT id AS x FROM sales UNION ALL SELECT weight FROM sales) q",
            ("y", "string"),
            "CAST",
        ),
        (
            "SELECT DISTINCT x FROM (SELECT NULL AS x UNION ALL SELECT weight FROM sales) q",
            ("x", "double"),
            "floating",
        ),
        (
            "SELECT id FROM (SELECT id, CASE WHEN id = 1 THEN id ELSE weight END AS x FROM sales) q WHERE x > 1",
            ("id", "long"),
            "floating",
        ),
        (
            "SELECT a.id FROM sales a JOIN sales b ON a.weight = b.weight",
            ("id", "long"),
            "floating",
        ),
        (
            "SELECT price * price * price * price AS x FROM sales",
            ("x", "decimal(38, 8)"),
            "the digits of",
        ),
        (
            "SELECT CAST(longer AS double) AS x FROM prices",
            ("x", "double"),
            "CAST",
        ),
        (
            "SELECT id FROM orders UNION ALL SELECT city FROM orders",
            ("id", "long"),
            "types",
        ),
        (
            "SELECT id FROM sales WHERE day > TIMESTAMP '2024-01-01 00:00:00'",
            ("id", "long"),
            "types",
        ),
        (
            "SELECT avg(price) a FROM sales",
            ("a", "decimal(10, 2)"),
            "Decimal",
        ),
        (
            "SELECT CAST(price AS bigint) a FROM sales",
            ("a", "long"),
            "CAST",
        ),
        ("SELECT city FROM orders", ("city", "long"), "have changed"),
        ("SELECT id FROM gone", ("id", "long"), "gone"),
        (
            "SELECT id FROM elsewhere.db.orders",
            ("id", "long"),
            "'elsewhere' is not found",
        ),
    ] {
        add("w", "trino", sql, &[columns]);
        let message = query_error(service, "SELECT * FROM lake.db.w").await;
        assert!(message.contains(reason), "{}: {}", sql, message);
        assert!(message.contains("lake.db.w"), "{}: {}", sql, message);
    }
    add("w", "flink", "SELECT 1", &[("x", "int")]);
    let message = query_error(service, "SELECT * FROM lake.db.w").await;
    assert!(message.contains("'flink'"), "{}", message);

    let replace = "CREATE OR REPLACE VIEW lake.db.trino AS SELECT 1 AS x";
    let message = query_error(service, replace).await;
    assert!(message.contains("'trino'"), "{}", message);
    query(service, "DROP VIEW lake.db.trino").await;
    query(service, replace).await;
    Ok(())
}

pub async fn iceberg_nested_views(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    query(service, "CREATE SCHEMA local").await;
    // Over two catalogs, of which the query names one.
    query(service, "CREATE VIEW local.v0 AS SELECT city, sum(amount) AS total FROM lake.db.orders GROUP BY ROLLUP (city)").await;
    let sql = "SELECT city, total FROM local.v0 ORDER BY total";
    let totals = rows(&[("Paris", 30), ("Oslo", 30), ("Rome", 40)]);
    let found = query(
        service,
        &sql.replace("ORDER", "WHERE city IS NOT NULL ORDER"),
    )
    .await;
    assert_eq!(found.len(), totals.len());
    assert_eq!(query(service, sql).await.len(), 4);
    if is_cluster(service) {
        let plan = super::tests::plan(service, sql).await;
        assert!(plan.contains("Distributed"), "{}", plan);
    }
    // Into a table of Cube Store.
    query(service, "CREATE SCHEMA pre").await;
    let sql = "CREATE TABLE pre.totals AS SELECT city, total FROM local.v0 ORDER BY total";
    query(service, sql).await;
    let sql = "SELECT max(total) FROM pre.totals";
    assert_eq!(query(service, sql).await, rows(&[100]));
    for table in ["pre.totals", "system.tables", "information_schema.tables"] {
        let sql = format!("CREATE VIEW local.own AS SELECT * FROM {}", table);
        let error = query_error(service, &sql).await;
        assert!(error.contains("views can read only those"), "{}", error);
    }
    // All references in a query see the same rows.
    let sql = "SELECT count(*) FROM local.v0 a JOIN local.v0 b ON a.city = b.city";
    assert_eq!(query(service, sql).await, rows(&[3]));
    let loads = lake.server.loads("db", "orders");
    query(service, sql).await;
    assert!(lake.server.loads("db", "orders") <= loads + 1);

    for i in 1..16 {
        let sql = format!("CREATE VIEW local.v{} AS SELECT * FROM local.v{}", i, i - 1);
        query(service, &sql).await;
    }
    let sql = "SELECT max(total) FROM local.v15";
    assert_eq!(query(service, sql).await, rows(&[100]));
    let error = query_error(service, "CREATE VIEW local.v16 AS SELECT * FROM local.v15").await;
    assert!(error.contains("16 levels"), "{}", error);
    // Also if a part of the way is planned already.
    for tables in ["local.v0 b JOIN local.v15 a", "local.v15 a JOIN local.v0 b"] {
        let sql =
            format!("CREATE VIEW local.v16 AS SELECT a.city FROM {tables} ON a.city = b.city");
        let error = query_error(service, &sql).await;
        assert!(error.contains("16 levels"), "{}", error);
    }

    // An error names the view that it's in, and not the ones above.
    query(
        service,
        "CREATE OR REPLACE VIEW local.v1 AS SELECT 1 AS other",
    )
    .await;
    let error = query_error(service, "SELECT * FROM local.v3").await;
    assert!(error.contains("View 'cubestore.local.v2'"), "{}", error);

    let sql = "INSERT INTO lake.db.orders SELECT 9, city, total FROM local.v0 WHERE city = 'Rome'";
    assert_eq!(query(service, sql).await, rows(&[1]));
    query(
        service,
        "CREATE TABLE lake.db.copied AS SELECT * FROM local.v0",
    )
    .await;
    let sql = "DELETE FROM lake.db.copied WHERE total IN (SELECT total FROM local.v0)";
    assert_eq!(query(service, sql).await, rows(&[4]));
    Ok(())
}

pub async fn iceberg_deep_queries(service: Box<dyn SqlClient>) -> TestResult {
    let service = &*service;
    query(service, "CREATE SCHEMA deep").await;
    query(service, "CREATE EXTERNAL TABLE deep.t (a bigint, b text)").await;
    query(service, "INSERT INTO deep.t VALUES (1, 'x')").await;
    let filters = |n: usize| vec!["b LIKE '%y%'"; n].join(" OR ");
    // Far more than enough to overflow the stack, if anything walked them.
    let n = 100_000;
    let unions = vec!["SELECT a FROM cubestore.deep.t"; n].join(" UNION ALL ");
    // `zone` can also be the name of a column, as in `a AT TIME ZONE union`.
    let aliases = vec!["SELECT 1, a AS zone FROM cubestore.deep.t"; n].join(" UNION ALL ");
    let deep = filters(n);
    query(service, "CREATE TABLE deep.plain (a int, b text)").await;
    for sql in [
        &unions,
        &aliases,
        &unions.replace("cubestore.deep.t", "deep.plain"),
        &format!("SELECT a FROM deep.plain WHERE {deep}"),
        &format!("SELECT a FROM deep.t WHERE {deep}"),
        &format!("SELECT a FROM cubestore.deep.t WHERE {deep}"),
        &format!("EXPLAIN SELECT a FROM deep.t WHERE {deep}"),
        &format!("DELETE FROM deep.t WHERE {deep}"),
        &format!("CREATE VIEW deep.v AS SELECT 1 AS a WHERE {deep}"),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("operators in a row"), "{}", message);
    }
    let sql = format!("SELECT a FROM deep.t WHERE {} OR a = 1", filters(200));
    assert_eq!(query(service, &sql).await, rows(&[1]));
    // Each of these is short enough. Alone, a statement could be deeper than a debug build can plan.
    let sum = vec!["a"; 700].join(" + ");
    let stacked = (0..9).fold("deep.t".to_string(), |from, i| {
        format!("(SELECT {sum} AS a FROM {from}) t{i}")
    });
    let message = query_error(service, &format!("SELECT a FROM {stacked}")).await;
    assert!(message.contains("on top of each other"), "{}", message);
    // The parser makes flat trees of the partitions of a pre-aggregation and of a time series,
    // however long they are.
    for table in ["deep.plain", "deep.t"] {
        let partitions = vec![format!("SELECT * FROM {table}"); 2100].join(" UNION ALL ");
        let sql = format!("EXPLAIN SELECT count(*) FROM ({partitions}) p WHERE a = 1");
        query(service, &sql).await;
    }
    let point = |i: usize| {
        let time = format!(
            "2026-01-01T{:02}:{:02}:{:02}.000",
            i / 3600,
            i / 60 % 60,
            i % 60
        );
        format!("SELECT to_timestamp('{time}') date_from, to_timestamp('{time}') date_to")
    };
    let series = (0..2500).map(point).collect::<Vec<_>>().join(" UNION ALL ");
    let sql = format!("WITH ts AS ({series}) SELECT count(*), sum(t.a) FROM ts LEFT JOIN deep.t t ON ts.date_from >= CAST('2026-01-01T00:00:01.000' AS timestamp)");
    assert_eq!(query(service, &sql).await, rows(&[(2500, 2499)]));
    Ok(())
}
