//! Tests of tables in a Hive Metastore that are Parquet files written by others.

use super::hive_server::HiveServer;
use super::lake::encode;
use super::s3_server::S3Server;
use super::tests::{
    is_cluster, plan, query, query_error, scanned, stage_tasks, strings, TestResult,
};
use crate::rows::rows;
use crate::SqlClient;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, TimestampMillisecondArray};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use iceberg::spec::DataFileFormat;
use pretty_assertions::assert_eq;
use std::sync::Arc;

pub const PARQUET: &str = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
const TEXT: &str = "org.apache.hadoop.mapred.TextInputFormat";

fn numbers(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn file(columns: Vec<(&str, ArrayRef)>) -> Vec<u8> {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    encode(&batch, DataFileFormat::Parquet)
}

/// A file with ids from 0, and `group` of them in each row group.
fn in_row_groups(count: i64, group: usize) -> Vec<u8> {
    let ids = numbers(&(0..count).collect::<Vec<_>>());
    let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .set_dictionary_enabled(false)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
}

/// The rows `ids`, each with the text `sql`.
fn events(ids: &[i64], sql: &str) -> Vec<u8> {
    // Names in files can have another case, and types can be wider.
    file(vec![
        ("ID", numbers(ids)),
        ("Sql", strings(&vec![sql; ids.len()])),
    ])
}

pub async fn iceberg_hive_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let storage = S3Server::start();
    let (server, uri) = HiveServer::start(3).await;
    let source = |name: &str, options: &str| {
        format!(
            "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 's3a://bucket/lake', {}{})",
            name, uri, storage.options(), options
        )
    };
    service.exec_query(&source("hive", "")).await?;
    service.exec_query("CREATE SCHEMA hive.apm").await?;
    server.add_file_table(
        "apm.events",
        &[
            ("id", "int"),
            ("sql", "string"),
            ("at", "timestamp"),
            ("odd", "uniontype<int>"),
        ],
        &[("bucket", "string"), ("date", "date"), ("hour", "string")],
        PARQUET,
        "s3a://bucket/raw/events",
    );
    let partition = |bucket: &str, hour: &str| {
        let day = &hour[..10];
        let name = format!(
            "bucket={}/date={}/hour={}",
            bucket,
            day,
            hour.replace(':', "%3A")
        );
        server.add_partition("apm.events", &name, &[bucket, day, hour]);
        format!("bucket/raw/events/{}", name)
    };
    let first = partition("a", "2026-01-01T10:00");
    let second = partition("a", "2026-01-02T10:00");
    let third = partition("b", "2026-01-02T10:00");
    let empty = partition("__HIVE_DEFAULT_PARTITION__", "2026-01-03T00:00");
    storage.put(&format!("{first}/1.parquet"), events(&[1, 2], "SELECT 1"));
    storage.put(&format!("{second}/1.parquet"), events(&[3], "SELECT 2"));
    let at = TimestampMillisecondArray::from(vec![1500]).with_timezone("UTC");
    let with_time = file(vec![("at", Arc::new(at)), ("id", numbers(&[4]))]);
    storage.put(&format!("{third}/1.parquet"), with_time);
    storage.put(&format!("{empty}/1.parquet"), events(&[5], "SELECT 3"));
    // Not rows of the table.
    storage.put(&format!("{first}/_SUCCESS"), Vec::new());
    storage.put(&format!("{first}/_committed_1"), b"text".to_vec());
    storage.put(&format!("{first}/.staging/1.parquet"), b"text".to_vec());
    storage.put(&format!("{first}/empty.parquet"), Vec::new());
    storage.put(&format!("{first}/more/1.parquet"), events(&[6], "SELECT 4"));
    storage.put(
        "bucket/raw/events/bucket=c/1.parquet",
        events(&[7], "SELECT 5"),
    );

    let all = "SELECT id, sql, CAST(at AS text), bucket, date = '2026-01-02', hour FROM hive.apm.events ORDER BY id";
    let (one, two) = ("2026-01-01T10:00", "2026-01-02T10:00");
    assert_eq!(
        query(service, all).await,
        rows(&[
            (1, Some("SELECT 1"), None, Some("a"), false, one),
            (2, Some("SELECT 1"), None, Some("a"), false, one),
            (3, Some("SELECT 2"), None, Some("a"), true, two),
            (
                4,
                None,
                Some("1970-01-01T00:00:01.500"),
                Some("b"),
                true,
                two
            ),
            (5, Some("SELECT 3"), None, None, false, "2026-01-03T00:00"),
        ])
    );
    let count = "SELECT count(*) FROM hive.apm.events";
    assert_eq!(query(service, count).await, rows(&[5]));

    // Subdirectories count if the source says so, as in Trino.
    let recursive = ", \"hive.recursive-directories\" = 'true'";
    service.exec_query(&source("deep", recursive)).await?;
    let sql = "SELECT count(*), max(id) FROM deep.apm.events";
    assert_eq!(query(service, sql).await, rows(&[(6, 6)]));

    // Only the files of partitions that can match are read, whatever the filter computes.
    for (filter, files, expected) in [
        ("date >= '2026-01-02' AND bucket = 'a'", 1, 1),
        (
            "to_timestamp(concat(hour, ':00')) < timestamp '2026-01-02 00:00:00'",
            1,
            2,
        ),
        ("bucket IS NULL", 1, 1),
        ("bucket = 'b' OR date = '2026-01-01'", 2, 3),
        ("bucket = 'b' OR id = 1", 4, 2),
        ("bucket = 'x'", 0, 0),
    ] {
        let sql = format!("{count} WHERE {filter}");
        assert_eq!(query(service, &sql).await, rows(&[expected]), "{}", filter);
        let plan = plan(
            service,
            &format!("SELECT max(id) FROM hive.apm.events WHERE {filter}"),
        )
        .await;
        assert_eq!(scanned(&plan, "files"), files, "{}\n{}", filter, plan);
        assert!(plan.contains("format=hive") || files == 0, "{}", plan);
    }

    // Joins skip the partitions that the other side has no rows for, if that one is smaller.
    let join = "SELECT count(*), max(l.id) FROM hive.apm.events l JOIN hive.apm.events r ON l.hour = r.hour AND l.id >= r.id WHERE r.id = 3 AND r.date = '2026-01-02'";
    assert_eq!(query(service, join).await, rows(&[(2, 4)]));
    if !is_cluster(service) {
        let plan = plan(service, join).await;
        assert_eq!(scanned(&plan, "skipped_splits"), 2, "{}", plan);
    }

    // With a table of Cube Store itself.
    for sql in [
        "CREATE SCHEMA pre",
        "CREATE TABLE pre.buckets (bucket text, title text)",
        "INSERT INTO pre.buckets (bucket, title) VALUES ('b', 'Second'), ('x', 'None')",
    ] {
        service.exec_query(sql).await?;
    }
    let join = "SELECT title, id FROM hive.apm.events e JOIN pre.buckets b ON e.bucket = b.bucket";
    assert_eq!(query(service, join).await, rows(&[("Second", 4)]));
    let grouped = "SELECT title, n FROM (SELECT bucket, count(*) n FROM hive.apm.events GROUP BY 1) e JOIN pre.buckets b ON e.bucket = b.bucket";
    assert_eq!(query(service, grouped).await, rows(&[("Second", 1)]));

    files_can_change(service, &storage, &second).await;
    other_tables_are_refused(service, &server, &storage).await?;
    Ok(())
}

/// Others add, replace and delete files while queries run.
async fn files_can_change(service: &dyn SqlClient, storage: &S3Server, partition: &str) {
    let sql = "SELECT sql, sum(id) FROM hive.apm.events WHERE date = '2026-01-02' AND bucket = 'a' GROUP BY sql ORDER BY sql";
    assert_eq!(query(service, sql).await, rows(&[("SELECT 2", 3)]));
    if is_cluster(service) {
        let (tasks, reused) = stage_tasks(service, sql).await;
        assert!(
            tasks == 0 || reused > 0,
            "{} tasks, {} reused",
            tasks,
            reused
        );
    }
    let path = |name: &str| format!("{partition}/{name}.parquet");
    // One of the same size with the same name.
    storage.put(&path("1"), events(&[8], "SELECT 9"));
    assert_eq!(query(service, sql).await, rows(&[("SELECT 9", 8)]));
    storage.put(&path("2"), events(&[10], "SELECT 9"));
    assert_eq!(query(service, sql).await, rows(&[("SELECT 9", 18)]));
    storage.delete(&path("1"));
    assert_eq!(query(service, sql).await, rows(&[("SELECT 9", 10)]));

    // Files that go after the query has listed them.
    storage.put(&path("3"), events(&[11], "SELECT 3"));
    storage.replace_on_read(&path("3"), &path("4"), events(&[12], "SELECT 4"));
    let expected = [("SELECT 4", 12), ("SELECT 9", 10)];
    assert_eq!(query(service, sql).await, rows(&expected));
    // By one of the same size with the same name.
    storage.put(&path("4"), events(&[13], "SELECT 5"));
    storage.replace_on_read(&path("4"), &path("4"), events(&[14], "SELECT 6"));
    let expected = [("SELECT 6", 14), ("SELECT 9", 10)];
    assert_eq!(query(service, sql).await, rows(&expected));
    // Below a view.
    let view = "CREATE VIEW hive.apm.sums AS SELECT sql, sum(id) ids FROM hive.apm.events WHERE date = '2026-01-02' AND bucket = 'a' GROUP BY sql";
    query(service, view).await;
    storage.put(&path("4"), events(&[17], "SELECT 9"));
    storage.replace_on_read(&path("4"), &path("4"), events(&[18], "SELECT 9"));
    let sql_of_view = "SELECT sql, ids FROM hive.apm.sums";
    assert_eq!(query(service, sql_of_view).await, rows(&[("SELECT 9", 28)]));
    query(service, "DROP VIEW hive.apm.sums").await;
    // While they are stored in a new table of Cube Store itself.
    storage.put(&path("4"), events(&[15], "SELECT 7"));
    storage.replace_on_read(&path("4"), &path("4"), events(&[16], "SELECT 8"));
    let build = "CREATE TABLE pre.sums AS SELECT sql, sum(id) ids FROM hive.apm.events WHERE date = '2026-01-02' AND bucket = 'a' GROUP BY 1";
    query(service, build).await;
    let stored = "SELECT sql, ids FROM pre.sums ORDER BY 1";
    let expected = [("SELECT 8", 16), ("SELECT 9", 10)];
    assert_eq!(query(service, stored).await, rows(&expected));
    // After the footer was read. The columns of the other file are in another order, so its rows
    // would be wrong with this footer.
    let ids = numbers(&(0..20_000).collect::<Vec<_>>());
    let others = numbers(&(20_000..40_000).collect::<Vec<_>>());
    let old = file(vec![("id", ids.clone()), ("no", others.clone())]);
    let new = file(vec![("no", others), ("id", ids)]);
    assert_eq!(old.len(), new.len());
    storage.put(&path("4"), old);
    storage.replace_after_reads(&path("4"), 1, new);
    let expected = [(Some("SELECT 9"), 10), (None, 199_990_000)];
    assert_eq!(query(service, sql).await, rows(&expected));
    // After a part of its rows was returned.
    storage.put(&path("4"), in_row_groups(600_000, 200_000));
    storage.replace_after_reads(&path("4"), 2, events(&[19], "SELECT 9"));
    let ids =
        "SELECT id FROM hive.apm.events WHERE date = '2026-01-02' AND bucket = 'a' AND id > 10";
    assert_eq!(query(service, ids).await, rows(&[19]));
    storage.put(&path("4"), b"This is not a Parquet file".to_vec());
    let message = query_error(service, sql).await;
    assert!(message.contains("4.parquet"), "{}", message);
    storage.delete(&path("4"));
}

async fn other_tables_are_refused(
    service: &dyn SqlClient,
    server: &HiveServer,
    storage: &S3Server,
) -> TestResult {
    let columns = [("id", "bigint")];
    server.add_file_table("apm.logs", &columns, &[], TEXT, "s3a://bucket/raw/logs");
    let message = query_error(service, "SELECT * FROM hive.apm.logs").await;
    assert!(
        message.contains("only tables of Parquet files"),
        "{}",
        message
    );

    // Without partitions.
    server.add_file_table(
        "apm.plain",
        &columns,
        &[],
        PARQUET,
        "s3a://bucket/raw/plain/",
    );
    let plain = "SELECT id FROM hive.apm.plain";
    assert_eq!(query(service, plain).await, rows(&[(); 0]));
    storage.put("bucket/raw/plain/data", file(vec![("id", numbers(&[1]))]));
    storage.put("bucket/raw/plain2/data", file(vec![("id", numbers(&[2]))]));
    assert_eq!(query(service, plain).await, rows(&[1]));

    for sql in [
        "INSERT INTO hive.apm.plain VALUES (1)",
        "DELETE FROM hive.apm.plain WHERE id = 1",
        "UPDATE hive.apm.plain SET id = 2",
        "INSERT INTO hive.apm.plain @ audit VALUES (1)",
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("can only be read"), "{}", message);
    }
    let message = query_error(service, "SELECT * FROM hive.apm.\"plain$snapshots\"").await;
    assert!(message.contains("only Iceberg tables have"), "{}", message);
    for sql in [
        "DROP TABLE hive.apm.plain",
        "ALTER TABLE hive.apm.plain ADD COLUMN a INT",
        "ALTER TABLE hive.apm.plain RENAME TO other",
        "TRUNCATE TABLE hive.apm.plain",
        "CREATE BRANCH audit IN TABLE hive.apm.plain",
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("not an Iceberg table"), "{}", message);
    }
    let version = "SELECT * FROM hive.apm.plain FOR VERSION AS OF 1";
    let message = query_error(service, version).await;
    assert!(message.contains("can't be read as of"), "{}", message);

    query(
        service,
        "CREATE TABLE hive.apm.copy AS SELECT * FROM hive.apm.plain",
    )
    .await;
    assert_eq!(
        query(service, "SELECT * FROM hive.apm.copy").await,
        rows(&[1])
    );

    let tables = "SELECT table_name FROM hive.information_schema.tables WHERE table_schema = 'apm' ORDER BY 1";
    assert_eq!(
        query(service, tables).await,
        rows(&["copy", "events", "plain"])
    );
    let columns = "SELECT column_name, data_type FROM hive.information_schema.columns WHERE table_name = 'events'";
    assert_eq!(
        query(service, columns).await,
        rows(&[
            ("id", "int"),
            ("sql", "text"),
            ("at", "timestamp"),
            ("bucket", "text"),
            ("date", "date"),
            ("hour", "text"),
        ])
    );
    Ok(())
}
