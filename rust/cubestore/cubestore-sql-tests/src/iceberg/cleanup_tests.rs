//! Tests of procedures that delete files of tables.

use super::lake::Lake;
use super::tests::{create_orders, long, longs, query, query_error, string, strings, TestResult};
use crate::rows::rows;
use crate::SqlClient;
use cubestore::table::TableValue;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, PrimitiveType,
    Transform, Type,
};
use pretty_assertions::assert_eq;
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// What a procedure returns.
pub async fn execute(service: &dyn SqlClient, table: &str, call: &str) -> Vec<(String, i64)> {
    // Files and snapshots of the same millisecond are not older than a retention of 0.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let metrics = query(service, &format!("ALTER TABLE {} EXECUTE {}", table, call)).await;
    metrics
        .iter()
        .map(|row| match row.as_slice() {
            [TableValue::String(name), TableValue::Int(value)] => (name.clone(), *value),
            row => panic!("Unexpected metric: {:?}", row),
        })
        .collect()
}

fn metrics(expected: &[(&str, i64)]) -> Vec<(String, i64)> {
    let expected = expected.iter();
    expected.map(|(name, n)| (name.to_string(), *n)).collect()
}

fn expired(snapshots: i64, data: i64, manifests: i64, lists: i64) -> Vec<(String, i64)> {
    metrics(&[
        ("expired_snapshots_count", snapshots),
        ("deleted_data_files_count", data),
        ("deleted_manifests_count", manifests),
        ("deleted_manifest_lists_count", lists),
        ("deleted_statistics_files_count", 0),
        ("skipped_files_count", 0),
    ])
}

fn orphans(scanned: i64, orphans: i64, others: i64, deleted: i64) -> Vec<(String, i64)> {
    metrics(&[
        ("scanned_files_count", scanned),
        ("orphan_files_count", orphans),
        ("other_metadata_files_count", others),
        ("deleted_files_count", deleted),
    ])
}

pub fn files(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    entries
        .flat_map(|path| match path.is_dir() {
            true => files(&path),
            false => vec![path],
        })
        .collect()
}

async fn create_source(service: &dyn SqlClient, name: &str, warehouse: &Path) {
    let sql = format!(
        "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
        name,
        warehouse.display()
    );
    query(service, &sql).await;
    query(service, &format!("CREATE SCHEMA {}.db", name)).await;
}

pub async fn iceberg_expire_snapshots(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("numbers", vec![("n", long())], None)
        .await;
    let table = "lake.db.numbers";
    assert_eq!(
        execute(
            service,
            table,
            "expire_snapshots(retention_threshold => '0s')"
        )
        .await,
        expired(0, 0, 0, 0)
    );
    for n in 1..=3 {
        lake.append("numbers", vec![longs([n])]).await;
    }
    lake.roll_back("numbers").await;
    lake.append("numbers", vec![longs([4])]).await;
    let sql = "SELECT n FROM lake.db.numbers ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[1, 4]));

    // All were replaced just now.
    for call in [
        "expire_snapshots",
        "expire_snapshots(retention_threshold => '1h')",
    ] {
        assert_eq!(execute(service, table, call).await, expired(0, 0, 0, 0));
    }

    // Snapshots 2 and 3 are not in the history of the current one, which only needs the file of
    // the first.
    lake.server.fail_commits(1);
    let directory = PathBuf::from(
        lake.table("numbers")
            .await
            .metadata()
            .location()
            .trim_start_matches("file://"),
    );
    let before = files(&directory).len();
    assert_eq!(
        execute(
            service,
            table,
            "expire_snapshots(retention_threshold => '0s', retain_last => 2)"
        )
        .await,
        expired(2, 2, 2, 2)
    );
    // The new version of the metadata is a file too.
    assert_eq!(files(&directory).len(), before + 1 - 6);
    assert_eq!(query(service, sql).await, rows(&[1, 4]));
    // As if another catalog had expired the first snapshot.
    let now = lake.table("numbers").await;
    let first = now.metadata().snapshots().min_by_key(|s| s.timestamp_ms());
    let list = first.unwrap().manifest_list().trim_start_matches("file://");
    std::fs::remove_file(list).unwrap();
    let call = "expire_snapshots(retention_threshold => '0s')";
    assert_eq!(execute(service, table, call).await, expired(1, 0, 0, 1));
    assert_eq!(execute(service, table, call).await, expired(0, 0, 0, 0));
    assert_eq!(query(service, sql).await, rows(&[1, 4]));

    lake.create_table("counted", vec![("n", long())], None)
        .await;
    for n in 1..=2 {
        lake.append("counted", vec![longs([n])]).await;
        lake.set_distinct_count("counted", 1, 1).await;
        lake.set_partition_statistics("counted").await;
    }
    let now = lake.table("counted").await;
    let location = now.metadata().location().trim_start_matches("file://");
    let snapshots = now.metadata().history().iter().map(|s| s.snapshot_id);
    let statistics = snapshots.map(|id| {
        let path = |file_type| format!("{}/metadata/{}.{}", location, id, file_type);
        [path("stats"), path("parquet")]
    });
    let [old, current] = statistics.collect::<Vec<_>>().try_into().unwrap();
    let exist = |paths: &[String; 2]| [0, 1].map(|i| Path::new(&paths[i]).exists());
    assert_eq!((exist(&old), exist(&current)), ([true; 2], [true; 2]));
    let result = execute(service, "lake.db.counted", call).await;
    assert_eq!(result[4], ("deleted_statistics_files_count".to_string(), 2));
    assert_eq!((exist(&old), exist(&current)), ([false; 2], [true; 2]));
    let call = "remove_orphan_files(retention_threshold => '0s')";
    execute(service, "lake.db.counted", call).await;
    assert_eq!(exist(&current), [true; 2]);

    for (sql, error) in [
        (
            "ALTER TABLE lake.db.numbers EXECUTE vacuum",
            "Unknown procedure",
        ),
        (
            "ALTER TABLE lake.db.missing EXECUTE expire_snapshots",
            "does not exist",
        ),
        (
            "ALTER TABLE db.numbers EXECUTE expire_snapshots",
            "Only iceberg tables",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(error), "{}: {}", sql, message);
    }
    Ok(())
}

pub async fn iceberg_remove_orphan_files(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "tidy", warehouse.path()).await;
    let outer = warehouse.path().join("outer");
    query(
        service,
        &format!(
            "CREATE TABLE tidy.db.outer (n bigint) WITH (location = 'file://{}', \"write.metadata.previous-versions-max\" = 1)",
            outer.display()
        ),
    )
    .await;
    // Has its files inside the location of the other table.
    query(
        service,
        &format!(
            "CREATE TABLE tidy.db.inner WITH (location = 'file://{}/inner') AS SELECT 10 AS n",
            outer.display()
        ),
    )
    .await;
    for n in 1..=3 {
        query(
            service,
            &format!("INSERT INTO tidy.db.outer VALUES ({})", n),
        )
        .await;
    }
    let check = async || {
        let sql = "SELECT n FROM tidy.db.outer UNION ALL SELECT n FROM tidy.db.inner ORDER BY n";
        assert_eq!(query(service, sql).await, rows(&[1, 2, 3, 10]));
    };
    check().await;

    for stray in [
        "data/x.parquet",
        "metadata/x.avro",
        "data/x.csv",
        "data/_tmp/x.parquet",
        "day=1/export.parquet",
    ] {
        let path = outer.join(stray);
        std::fs::create_dir_all(path.parent().unwrap())?;
        std::fs::write(path, "x")?;
    }
    let all = files(&outer);
    let count = all.len() as i64;
    let table = "tidy.db.outer";
    // Both versions of the metadata of the other table count.
    for call in [
        "remove_orphan_files",
        "remove_orphan_files(retention_threshold => '1h')",
    ] {
        assert_eq!(execute(service, table, call).await, orphans(count, 0, 2, 0));
    }
    // The first two versions of the metadata aren't needed anymore either.
    assert_eq!(
        execute(
            service,
            table,
            "remove_orphan_files(retention_threshold => '0s', dry_run => true)"
        )
        .await,
        orphans(count, 4, 2, 0)
    );
    assert_eq!(files(&outer).len(), all.len());
    let call = "remove_orphan_files(retention_threshold => '0s')";
    assert_eq!(execute(service, table, call).await, orphans(count, 4, 2, 4));
    let left = files(&outer);
    assert_eq!(left.len(), all.len() - 4);
    let has = |name: &str| left.contains(&outer.join(name));
    assert!(!has("data/x.parquet") && !has("metadata/x.avro"));
    assert!(has("data/x.csv") && has("data/_tmp/x.parquet") && has("day=1/export.parquet"));
    assert_eq!(
        execute(service, table, call).await,
        orphans(count - 4, 0, 2, 0)
    );
    check().await;

    query(
        service,
        "CREATE TABLE tidy.db.kept (n bigint) WITH (\"gc.enabled\" = false)",
    )
    .await;
    for call in ["expire_snapshots", "remove_orphan_files"] {
        let sql = format!("ALTER TABLE tidy.db.kept EXECUTE {}", call);
        let message = query_error(service, &sql).await;
        assert!(message.contains("gc.enabled"), "{}", message);
    }
    Ok(())
}

/// Files that stay after `expire_snapshots` or another writer stopped halfway.
pub async fn iceberg_remove_leftovers(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("numbers", vec![("n", long())], None)
        .await;
    lake.set_property("numbers", "write.metadata.previous-versions-max", "1")
        .await;
    for n in 1..=3 {
        lake.append("numbers", vec![longs([n])]).await;
    }
    lake.forget_snapshots("numbers").await;
    let location = lake
        .table("numbers")
        .await
        .metadata()
        .location()
        .to_string();
    let directory = PathBuf::from(location.trim_start_matches("file://"));
    let before = files(&directory);

    // It could be the only trace of another table.
    let broken = directory.join("metadata/broken.metadata.json");
    std::fs::write(&broken, "{")?;
    let table = "lake.db.numbers";
    for name in ["expire_snapshots", "remove_orphan_files"] {
        lake.append("numbers", vec![longs([4])]).await;
        let count = files(&directory).len();
        let sql = format!(
            "ALTER TABLE {} EXECUTE {}(retention_threshold => '0s')",
            table, name
        );
        let message = query_error(service, &sql).await;
        assert!(message.contains("broken.metadata.json"), "{}", message);
        assert_eq!(files(&directory).len(), count);
    }
    std::fs::remove_file(&broken)?;
    lake.forget_snapshots("numbers").await;

    // Two manifest lists of the first commits, one more of the later ones, and all metadata files
    // but the last two.
    let is_metadata = |path: &&PathBuf| path.to_str().unwrap().ends_with(".metadata.json");
    let now = files(&directory);
    assert!(now.len() > before.len());
    let old_versions = now.iter().filter(is_metadata).count() as i64 - 2;
    let orphan_files = old_versions + 4;
    let call = "remove_orphan_files(retention_threshold => '0s')";
    assert_eq!(
        execute(service, table, call).await,
        orphans(now.len() as i64, orphan_files, 0, orphan_files)
    );
    let sql = "SELECT n FROM lake.db.numbers ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[1, 2, 3, 4, 4]));
    Ok(())
}

/// Two catalogs that have the same table write to it, and neither knows about the other.
pub async fn iceberg_shared_files(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "ours", warehouse.path()).await;
    create_source(service, "theirs", warehouse.path()).await;
    let directory = warehouse.path().join("shared");
    query(
        service,
        &format!(
            "CREATE TABLE ours.db.t WITH (location = 'file://{}') AS SELECT 1 AS n",
            directory.display()
        ),
    )
    .await;
    query(
        service,
        &format!(
            "CREATE TABLE theirs.db.t WITH (metadata_location = 'file://{}')",
            latest_metadata(&directory).display()
        ),
    )
    .await;
    for (source, n) in [("ours", 2), ("theirs", 3), ("ours", 4), ("theirs", 5)] {
        let sql = format!("INSERT INTO {}.db.t VALUES ({})", source, n);
        query(service, &sql).await;
    }

    let check = async || {
        for (source, expected) in [("ours", [1, 2, 4]), ("theirs", [1, 3, 5])] {
            let sql = format!("SELECT n FROM {}.db.t ORDER BY n", source);
            assert_eq!(query(service, &sql).await, rows(&expected), "{}", source);
        }
    };
    check().await;
    let count = files(&directory).len() as i64;
    let call = "remove_orphan_files(retention_threshold => '0s')";
    assert_eq!(
        execute(service, "ours.db.t", call).await,
        orphans(count, 0, 2, 0)
    );
    // The first snapshot stays in storage, because the other catalog has it too.
    let call = "expire_snapshots(retention_threshold => '0s')";
    assert_eq!(
        execute(service, "ours.db.t", call).await,
        expired(2, 0, 0, 1)
    );
    check().await;
    Ok(())
}

pub async fn iceberg_shared_files_without_new_rows(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "ours", warehouse.path()).await;
    create_source(service, "theirs", warehouse.path()).await;
    let directory = warehouse.path().join("shared");
    let sql = format!(
        "CREATE TABLE ours.db.t WITH (location = 'file://{}') AS SELECT 1 AS n",
        directory.display()
    );
    query(service, &sql).await;
    query(service, "INSERT INTO ours.db.t VALUES (2)").await;
    let sql = format!(
        "CREATE TABLE theirs.db.t WITH (metadata_location = 'file://{}')",
        latest_metadata(&directory).display()
    );
    query(service, &sql).await;

    // Each catalog has a new metadata file then, with the same current snapshot.
    let expire = "expire_snapshots(retention_threshold => '0s')";
    for table in ["ours.db.t", "theirs.db.t"] {
        let result = execute(service, table, expire).await;
        assert_eq!(result[0], ("expired_snapshots_count".to_string(), 1));
    }
    let sql = "SELECT n FROM theirs.db.t ORDER BY n";
    let clean = "remove_orphan_files(retention_threshold => '0s')";
    let result = execute(service, "ours.db.t", clean).await;
    assert_eq!(result[2], ("other_metadata_files_count".to_string(), 1));
    assert_eq!(query(service, sql).await, rows(&[1, 2]));

    // The first catalog doesn't need that snapshot anymore, but the other one does.
    query(service, "INSERT INTO ours.db.t VALUES (3)").await;
    execute(service, "ours.db.t", expire).await;
    execute(service, "ours.db.t", clean).await;
    assert_eq!(query(service, sql).await, rows(&[1, 2]));
    let sql = "SELECT n FROM ours.db.t ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[1, 2, 3]));
    Ok(())
}

pub async fn iceberg_location_with_files(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "lake", warehouse.path()).await;
    // Its location can only be checked after the table was created.
    let lake = Lake::start().await;
    lake.create_source(service, "rest").await;
    let directory = warehouse.path().join("raw");
    let nested = directory.join("2024");
    std::fs::create_dir_all(&nested)?;
    let file = nested.join("export.parquet");
    std::fs::write(&file, "rows of others")?;
    let hour = Duration::from_secs(3600);
    let old = std::fs::File::options().write(true).open(&file)?;
    old.set_modified(SystemTime::now() - hour)?;
    for source in ["lake", "rest"] {
        check_location_with_files(service, source, &directory, &file).await;
    }
    Ok(())
}

async fn check_location_with_files(
    service: &dyn SqlClient,
    source: &str,
    directory: &Path,
    file: &Path,
) {
    let nested = file.parent().unwrap();
    let table = format!("{}.db.t", source);
    for (location, definition) in [
        (directory, "(n bigint)"),
        (nested, "(n bigint)"),
        (directory, "AS SELECT 1 AS n"),
    ] {
        let with = format!("WITH (location = 'file://{}')", location.display());
        let sql = match definition.strip_prefix("AS") {
            Some(_) => format!("CREATE TABLE {} {} {}", table, with, definition),
            None => format!("CREATE TABLE {} {} {}", table, definition, with),
        };
        let message = query_error(service, &sql).await;
        assert!(message.contains("has files already"), "{}", message);
        assert!(message.contains("export.parquet"), "{}", message);
        // Its metadata file could be used to add the table again, and to delete the export then.
        assert_eq!(files(directory), [file]);
        let message = query_error(service, &format!("SELECT * FROM {}", table)).await;
        assert!(message.contains("not found"), "{}", message);
    }

    let sql = format!(
        "CREATE TABLE {} WITH (location = 'file://{}/{}') AS SELECT 1 AS n",
        table,
        directory.display(),
        source
    );
    query(service, &sql).await;
    let message = query_error(service, &sql).await;
    assert!(message.contains("already exists"), "{}", message);
    let clean = "remove_orphan_files(retention_threshold => '0s')";
    execute(service, &table, clean).await;
    assert!(file.exists());
    let sql = format!("SELECT n FROM {}", table);
    assert_eq!(query(service, &sql).await, rows(&[1]));
    query(service, &format!("DROP TABLE {} PURGE", table)).await;
}

fn latest_metadata(directory: &Path) -> PathBuf {
    let files = files(directory).into_iter();
    files
        .filter(|path| path.to_str().unwrap().ends_with(".metadata.json"))
        .max()
        .unwrap()
}

pub async fn iceberg_table_without_catalog(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "before", warehouse.path()).await;
    create_source(service, "after", warehouse.path()).await;
    let directory = warehouse.path().join("t");
    let sql = format!(
        "CREATE TABLE before.db.t WITH (location = 'file://{}') AS SELECT 1 AS n",
        directory.display()
    );
    query(service, &sql).await;
    query(service, "INSERT INTO before.db.t VALUES (2)").await;
    query(service, "DROP TABLE before.db.t").await;
    // The name that writers without a catalog use.
    let metadata = latest_metadata(&directory);
    let renamed = metadata.with_file_name("v3.metadata.json");
    std::fs::rename(metadata, &renamed)?;
    let sql = format!(
        "CREATE TABLE after.db.t WITH (metadata_location = 'file://{}')",
        renamed.display()
    );
    query(service, &sql).await;
    query(service, "INSERT INTO after.db.t VALUES (3)").await;

    // The snapshots of that file belong to the table, and not to another catalog.
    let call = "expire_snapshots(retention_threshold => '0s')";
    assert_eq!(
        execute(service, "after.db.t", call).await,
        expired(2, 0, 0, 2)
    );
    let call = "remove_orphan_files(retention_threshold => '0s')";
    let result = execute(service, "after.db.t", call).await;
    assert_eq!(result[2], ("other_metadata_files_count".to_string(), 0));
    let sql = "SELECT n FROM after.db.t ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[1, 2, 3]));
    Ok(())
}

pub async fn iceberg_metadata_in_another_place(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "lake", warehouse.path()).await;
    let lake = Lake::start().await;
    lake.create_source(service, "rest").await;
    let (theirs, ours) = (
        warehouse.path().join("theirs"),
        warehouse.path().join("ours"),
    );
    for (table, rows, directory) in [("theirs", "1", &theirs), ("ours", "2", &ours)] {
        let sql = format!(
            "CREATE TABLE lake.db.{} WITH (location = 'file://{}') AS SELECT {} AS n",
            table,
            directory.display(),
            rows
        );
        query(service, &sql).await;
    }
    let before = files(&theirs);

    // Claims the directory with the data of the other table, but is not in there.
    let metadata = latest_metadata(&ours);
    let own = std::fs::read_to_string(&metadata)?;
    let claimed = own.replace(
        &format!("\"location\":\"file://{}\"", ours.display()),
        &format!("\"location\":\"file://{}/data\"", theirs.display()),
    );
    assert_ne!(claimed, own);
    std::fs::write(&metadata, &claimed)?;
    let sql = format!(
        "CREATE TABLE lake.db.more WITH (metadata_location = 'file://{}')",
        metadata.display()
    );
    for sql in [sql.clone(), sql.replace("lake.db", "rest.db")] {
        let message = query_error(service, &sql).await;
        assert!(message.contains("where its table has its"), "{}", message);
        let name = sql.split(' ').nth(2).unwrap();
        let message = query_error(service, &format!("SELECT * FROM {}", name)).await;
        assert!(message.contains("not found"), "{}", message);
    }

    // The file of a table that is in the catalog already can change too.
    let clean = "ALTER TABLE lake.db.ours EXECUTE remove_orphan_files(retention_threshold => '0s')";
    let message = query_error(service, clean).await;
    assert!(message.contains("may belong to others"), "{}", message);
    let message = query_error(service, "INSERT INTO lake.db.ours VALUES (3)").await;
    assert!(message.contains("where its table has its"), "{}", message);
    let left = files(&theirs);
    assert!(before.iter().all(|file| left.contains(file)));
    let sql = "SELECT n FROM lake.db.theirs";
    assert_eq!(query(service, sql).await, rows(&[1]));
    Ok(())
}

pub async fn iceberg_purge(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    create_source(service, "lake", warehouse.path()).await;
    let theirs = warehouse.path().join("theirs");
    std::fs::create_dir(&theirs)?;
    let theirs = theirs.join("1.metadata.json");
    std::fs::write(&theirs, "")?;

    // A metadata file can name files of others.
    let ours = warehouse.path().join("ours");
    let create = |name: &str, properties: &str| {
        let location = warehouse.path().join(name);
        format!(
            "CREATE TABLE lake.db.{} WITH (location = 'file://{}'{}) AS SELECT 1 AS n",
            name,
            location.display(),
            properties
        )
    };
    let properties = r#", "write.metadata.delete-after-commit.enabled" = 'true', "write.metadata.previous-versions-max" = '1'"#;
    query(service, &create("ours", properties)).await;
    let metadata = latest_metadata(&ours);
    let original = std::fs::read(&metadata)?;
    let mut changed: serde_json::Value = serde_json::from_slice(&original)?;
    let log = changed["metadata-log"].as_array_mut().unwrap();
    let other = serde_json::json!({ "timestamp-ms": 1, "metadata-file": format!("file://{}", theirs.display()) });
    log.insert(0, other);
    std::fs::write(&metadata, changed.to_string())?;
    query(service, "INSERT INTO lake.db.ours VALUES (2)").await;
    assert!(theirs.exists());
    assert_eq!(
        files(&ours)
            .iter()
            .filter(|f| f.to_string_lossy().ends_with(".metadata.json"))
            .count(),
        2
    );

    let metadata = latest_metadata(&ours);
    let mut changed: serde_json::Value = serde_json::from_slice(&std::fs::read(&metadata)?)?;
    let log = changed["metadata-log"].as_array_mut().unwrap();
    log[0]["metadata-file"] = format!("file://{}", theirs.display()).into();
    let current = changed.clone();
    // Its location can be that of others too.
    changed["location"] = format!("file://{}/theirs", warehouse.path().display()).into();
    std::fs::write(&metadata, changed.to_string())?;
    let purge = "DROP TABLE lake.db.ours PURGE";
    let message = query_error(service, purge).await;
    assert!(message.contains("Drop it without PURGE"), "{}", message);
    std::fs::write(&metadata, current.to_string())?;
    query(service, "SELECT * FROM lake.db.ours").await;
    query(service, purge).await;
    assert!(theirs.exists());
    let left = files(&ours);
    assert_eq!(left.len(), 1, "{:?}", left);

    // With a location of others, only the place of the metadata file tells what is its own.
    query(service, &create("moved", properties)).await;
    let metadata = latest_metadata(&warehouse.path().join("moved"));
    let mut changed: serde_json::Value = serde_json::from_slice(&std::fs::read(&metadata)?)?;
    changed["location"] = format!("file://{}", theirs.parent().unwrap().display()).into();
    let directory = format!("file://{}", metadata.parent().unwrap().display());
    changed["properties"]["write.metadata.path"] = directory.into();
    let other = serde_json::json!({ "timestamp-ms": 1, "metadata-file": format!("file://{}", theirs.display()) });
    let log = changed["metadata-log"].as_array_mut().unwrap();
    log.insert(0, other);
    std::fs::write(&metadata, changed.to_string())?;
    query(service, "INSERT INTO lake.db.moved VALUES (2)").await;
    assert!(theirs.exists());

    // The table stays if its files can't be found, but not because some are gone already.
    query(service, &create("damaged", "")).await;
    query(service, "INSERT INTO lake.db.damaged VALUES (2)").await;
    let damaged = warehouse.path().join("damaged");
    let before = files(&damaged);
    let manifest = before.iter().find(|f| {
        let name = f.file_name().unwrap().to_string_lossy();
        name.ends_with(".avro") && !name.starts_with("snap-")
    });
    let manifest = manifest.unwrap();
    let original = std::fs::read(manifest)?;
    std::fs::write(manifest, "garbage")?;
    let purge = "DROP TABLE lake.db.damaged PURGE";
    let message = query_error(service, purge).await;
    assert!(message.contains("Drop it without PURGE"), "{}", message);
    std::fs::write(manifest, original)?;
    assert_eq!(files(&damaged), before);
    let sum = "SELECT sum(n) FROM lake.db.damaged";
    assert_eq!(query(service, sum).await, rows(&[3]));
    std::fs::remove_file(manifest)?;
    query(service, purge).await;
    let left = files(&damaged);
    assert_eq!(left.len(), 1, "{:?}", left);
    assert!(left[0].to_string_lossy().ends_with(".parquet"));

    query(service, &create("kept", r#", "gc.enabled" = 'false'"#)).await;
    let message = query_error(service, "DROP TABLE lake.db.kept PURGE").await;
    assert!(message.contains("gc.enabled"), "{}", message);
    let count = "SELECT count(*) FROM lake.db.kept";
    assert_eq!(query(service, count).await, rows(&[1]));
    query(service, "DROP TABLE lake.db.kept").await;
    Ok(())
}

pub fn optimized(rewritten: i64, added: i64, deletes: i64) -> Vec<(String, i64)> {
    metrics(&[
        ("rewritten_data_files_count", rewritten),
        ("added_data_files_count", added),
        ("removed_delete_files_count", deletes),
    ])
}

/// How many data files and delete files the table has.
pub async fn count_files(lake: &Lake, table: &str) -> (usize, usize) {
    let files = lake.files(table).await;
    let is_data = |f: &&DataFile| f.content_type() == DataContentType::Data;
    let data = files.iter().filter(is_data).count();
    (data, files.len() - data)
}

fn merged_manifests(rewritten: i64, added: i64) -> Vec<(String, i64)> {
    vec![
        ("rewritten_manifests_count".to_string(), rewritten),
        ("added_manifests_count".to_string(), added),
    ]
}

/// Entries of each current manifest, by kind. All of them are of files that the table has.
async fn manifest_sizes(lake: &Lake, table: &str) -> (Vec<usize>, Vec<usize>) {
    let table = lake.table(table).await;
    let snapshot = table.metadata().current_snapshot().unwrap();
    let list = table.manifest_list_reader(snapshot).load().await.unwrap();
    let (mut data, mut deletes) = (Vec::new(), Vec::new());
    for file in list.entries() {
        let manifest = table.manifest_reader().read(file).await.unwrap();
        assert!(manifest.entries().iter().all(|e| e.is_alive()));
        match file.content {
            ManifestContentType::Data => data.push(manifest.entries().len()),
            ManifestContentType::Deletes => deletes.push(manifest.entries().len()),
        }
    }
    data.sort();
    deletes.sort();
    (data, deletes)
}

pub async fn iceberg_optimize_manifests(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let table = "lake.db.numbers";
    let call = "optimize_manifests";
    let columns = || vec![("n", long())];

    lake.create_table("empty", columns(), None).await;
    let nothing = merged_manifests(0, 0);
    assert_eq!(execute(service, "lake.db.empty", call).await, nothing);

    lake.create_table("numbers", columns(), None).await;
    for n in [2, 1, 2, 1] {
        lake.append("numbers", vec![longs([n])]).await;
    }
    // Deletes apply to older files only, so files have to keep their places in time.
    lake.delete_equal("numbers", 1, longs([1])).await;
    lake.delete_equal("numbers", 1, longs([1])).await;
    lake.append("numbers", vec![longs([1])]).await;
    let sql = "SELECT n, count(*) FROM lake.db.numbers GROUP BY 1 ORDER BY 1";
    let expected = rows(&[(1, 1), (2, 2)]);
    assert_eq!(query(service, sql).await, expected);

    lake.server.fail_commits(1);
    assert_eq!(execute(service, table, call).await, merged_manifests(7, 2));
    assert_eq!(manifest_sizes(&lake, "numbers").await, (vec![5], vec![2]));
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(execute(service, table, call).await, nothing);

    // Merged manifests can be changed and merged like others.
    lake.append("numbers", vec![longs([3])]).await;
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(6, 1, 2)
    );
    // The ones that only have removed files go, and one stays.
    assert_eq!(execute(service, table, call).await, merged_manifests(3, 0));
    assert_eq!(manifest_sizes(&lake, "numbers").await, (vec![1], vec![]));
    assert_eq!(execute(service, table, call).await, nothing);
    lake.append("numbers", vec![longs([3])]).await;
    let expected = rows(&[(1, 1), (2, 2), (3, 2)]);
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(execute(service, table, call).await, merged_manifests(2, 1));
    assert_eq!(manifest_sizes(&lake, "numbers").await, (vec![2], vec![]));
    assert_eq!(query(service, sql).await, expected);

    // Each new manifest has files of other partitions.
    lake.create_table("small", columns(), Some(("n", Transform::Identity)))
        .await;
    for n in [1, 2, 1, 2, 1, 2] {
        lake.append("small", vec![longs([n])]).await;
    }
    let small = lake.table("small").await;
    let snapshot = small.metadata().current_snapshot().unwrap();
    let list = small.manifest_list_reader(snapshot).load().await.unwrap();
    let size: i64 = list.entries().iter().map(|m| m.manifest_length).sum();
    let key = "commit.manifest.target-size-bytes";
    lake.set_property("small", key, &(size / 2 + 1).to_string())
        .await;
    assert_eq!(
        execute(service, "lake.db.small", call).await,
        merged_manifests(6, 2)
    );
    let small = lake.table("small").await;
    let snapshot = small.metadata().current_snapshot().unwrap();
    let list = small.manifest_list_reader(snapshot).load().await.unwrap();
    for file in list.entries() {
        let partition = &file.partitions.as_ref().unwrap()[0];
        assert!(partition.lower_bound.is_some());
        assert_eq!(partition.lower_bound, partition.upper_bound);
    }

    // Others add a file, then remove one whose manifest was merged already.
    lake.create_table("busy", columns(), None).await;
    let busy = "lake.db.busy";
    for n in [1, 2, 3] {
        lake.append("busy", vec![longs([n])]).await;
    }
    let sql = "SELECT n FROM lake.db.busy ORDER BY n";
    let merged = execute_while(service, &lake, busy, call, async {
        lake.append("busy", vec![longs([4])]).await;
    })
    .await;
    assert_eq!(merged, merged_manifests(3, 1));
    assert_eq!(manifest_sizes(&lake, "busy").await, (vec![1, 3], vec![]));
    assert_eq!(query(service, sql).await, rows(&[1, 2, 3, 4]));
    let merged = execute_while(service, &lake, busy, call, async {
        assert_eq!(
            query(service, "DELETE FROM lake.db.busy WHERE n = 2").await,
            rows(&[1])
        );
    })
    .await;
    assert_eq!(merged, merged_manifests(2, 1));
    assert_eq!(manifest_sizes(&lake, "busy").await, (vec![3], vec![]));
    assert_eq!(query(service, sql).await, rows(&[1, 3, 4]));

    // Manifests keep their schema, so these two can't be merged.
    lake.create_table("grown", columns(), None).await;
    lake.append("grown", vec![longs([1])]).await;
    lake.change_columns("grown", vec![(1, "n", long()), (2, "m", long())])
        .await;
    lake.append("grown", vec![longs([2]), longs([3])]).await;
    let before = lake.snapshot("grown").await;
    assert_eq!(execute(service, "lake.db.grown", call).await, nothing);
    assert_eq!(lake.snapshot("grown").await, before);

    let sql = format!("ALTER TABLE {} EXECUTE optimize_manifests(a => 1)", table);
    let message = query_error(service, &sql).await;
    assert!(message.contains("no argument 'a'"), "{}", message);
    Ok(())
}

pub async fn iceberg_optimize(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let table = "lake.db.orders";

    lake.create_table("empty", vec![("n", long())], None).await;
    assert_eq!(
        execute(service, "lake.db.empty", "optimize").await,
        optimized(0, 0, 0)
    );

    // One new file for each partition that has several.
    create_orders(&lake).await;
    for id in [5, 6] {
        lake.append(
            "orders",
            vec![
                longs([id, id * 10]),
                strings(&["Oslo", "Paris"]),
                longs([1, 2]),
            ],
        )
        .await;
    }
    let sql = "SELECT * FROM lake.db.orders ORDER BY id";
    let before = query(service, sql).await;
    assert_eq!(before.len(), 8);
    let call = "optimize(file_size_threshold => '10B')";
    assert_eq!(execute(service, table, call).await, optimized(0, 0, 0));
    lake.server.fail_commits(1);
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(6, 2, 0)
    );
    assert_eq!(query(service, sql).await, before);
    assert_eq!(count_files(&lake, "orders").await, (3, 0));
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(0, 0, 0)
    );
    let sql = "SELECT id FROM lake.db.orders WHERE city = 'Oslo' ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[3, 5, 6]));

    // The old files are deleted with the snapshots.
    let call = "expire_snapshots(retention_threshold => '0s')";
    let expired = execute(service, table, call).await;
    assert_eq!(expired[1], ("deleted_data_files_count".to_string(), 6));
    assert_eq!(query(service, sql).await, rows(&[3, 5, 6]));

    for (call, error) in [
        ("optimize(retain_last => 1)", "no argument 'retain_last'"),
        ("optimize(file_size_threshold => 'big')", "has to be a size"),
    ] {
        let sql = format!("ALTER TABLE {} EXECUTE {}", table, call);
        let message = query_error(service, &sql).await;
        assert!(message.contains(error), "{}", message);
    }

    // Files of all formats become one Parquet file.
    lake.create_table("formats", vec![("n", long()), ("name", string())], None)
        .await;
    let formats = [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ];
    for (n, format) in formats.into_iter().enumerate() {
        let columns = vec![longs([n as i64]), strings(&[&format.to_string()])];
        lake.append_as("formats", format, columns).await;
    }
    lake.delete_equal("formats", 1, longs([1])).await;
    let sql = "SELECT * FROM lake.db.formats ORDER BY n";
    let expected = rows(&[(0, "orc"), (2, "parquet")]);
    assert_eq!(query(service, sql).await, expected);
    let table = "lake.db.formats";
    // Cube Store can't write what this asks for.
    lake.set_property("formats", "write.format.default", "orc")
        .await;
    let sql_call = format!("ALTER TABLE {} EXECUTE optimize", table);
    let message = query_error(service, &sql_call).await;
    assert!(message.contains("orc"), "{}", message);
    lake.set_property("formats", "write.format.default", "parquet")
        .await;
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(3, 1, 1)
    );
    assert_eq!(query(service, sql).await, expected);
    let files = lake.files("formats").await;
    let formats = files.iter().map(|f| f.file_format()).collect::<Vec<_>>();
    assert_eq!(formats, [DataFileFormat::Parquet]);
    Ok(())
}

/// Lets others change the table while the first commit of the statement is on its way.
async fn execute_while(
    service: &dyn SqlClient,
    lake: &Lake,
    table: &str,
    call: &str,
    others: impl Future<Output = ()>,
) -> Vec<(String, i64)> {
    let commits = lake.server.delayed_commits();
    lake.server.delay_commits(Duration::from_secs(3));
    let others = async {
        while lake.server.delayed_commits() == commits {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        lake.server.delay_commits(Duration::ZERO);
        others.await;
    };
    tokio::join!(execute(service, table, call), others).0
}

pub async fn iceberg_optimize_deleted_rows(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let table = "lake.db.numbers";
    lake.create_table("numbers", vec![("n", long())], None)
        .await;
    let first = lake.append("numbers", vec![longs(1..=100)]).await;
    lake.delete_positions("numbers", &first[0], vec![0, 1])
        .await;
    lake.delete_equal("numbers", 1, longs([3, 200])).await;
    // Came after the delete, so it stays.
    lake.append("numbers", vec![longs([3, 200])]).await;
    let sql = "SELECT count(*), min(n), max(n), sum(n) FROM lake.db.numbers";
    let sum = 5050 - 6 + 203;
    let expected = rows(&[(99, 3, 200, sum)]);
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(2, 1, 2)
    );
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(count_files(&lake, "numbers").await, (1, 0));
    let read = format!("EXPLAIN {}", sql);
    let plan = format!("{:?}", query(service, &read).await);
    assert!(!plan.contains("splits_with_deletes"), "{}", plan);

    // A single file is written again only for its deleted rows. If all are gone, nothing is.
    let count = "SELECT count(*) FROM lake.db.numbers";
    lake.delete_equal("numbers", 1, longs(3..=200)).await;
    assert_eq!(query(service, count).await, rows(&[0]));
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(1, 0, 1)
    );
    assert_eq!(query(service, count).await, rows(&[0]));
    assert_eq!(count_files(&lake, "numbers").await, (0, 0));
    // This one has nothing to delete.
    lake.delete_equal("numbers", 1, longs([1])).await;
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(0, 0, 1)
    );

    // More work than fits into one step, with a delete that all steps need.
    for by_position in [false, true] {
        let steps = if by_position {
            "steps_by_position"
        } else {
            "steps"
        };
        let table = format!("lake.db.{}", steps);
        lake.create_table(steps, vec![("n", long())], None).await;
        for n in 0..60 {
            lake.append(steps, vec![longs([n % 30, 100])]).await;
        }
        let sizes = lake.files(steps).await;
        let size = sizes.iter().map(|f| f.file_size_in_bytes()).max().unwrap();
        // Two files fit into a new one.
        let target = (size * 5 / 2).to_string();
        lake.set_property(steps, "write.target-file-size-bytes", &target)
            .await;
        if by_position {
            lake.delete_position_of_all(steps, 1).await;
        } else {
            lake.delete_equal(steps, 1, longs([100])).await;
        }
        let sql = &format!("SELECT count(*), sum(n) FROM {}", table);
        let expected = rows(&[(60, 870)]);
        assert_eq!(query(service, sql).await, expected);
        let snapshots = &format!(r#"SELECT count(*) FROM lake.db."{}$snapshots""#, steps);
        assert_eq!(query(service, snapshots).await, rows(&[61]));
        assert_eq!(
            execute(service, &table, "optimize").await,
            optimized(60, 30, 1)
        );
        assert_eq!(query(service, sql).await, expected);
        assert_eq!(count_files(&lake, steps).await, (30, 0));
        let count = lake.table(steps).await.metadata().snapshots().count() - 61;
        assert!(count > 1, "{}", count);
    }

    // The column that tells which rows are deleted can be dropped later.
    for format in [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ] {
        let name = format!("dropped_{}", format);
        let columns = vec![("id", long()), ("city", string())];
        lake.create_table(&name, columns, None).await;
        let columns = vec![longs([1, 2, 3]), strings(&["Oslo", "Rome", "Oslo"])];
        lake.append_as(&name, format, columns).await;
        lake.delete_equal(&name, 2, strings(&["Oslo"])).await;
        lake.change_columns(&name, vec![(1, "id", long())]).await;
        let table = format!("lake.db.{}", name);
        let sql = format!("SELECT * FROM {}", table);
        assert_eq!(query(service, &sql).await, rows(&[2]));
        assert_eq!(
            execute(service, &table, "optimize").await,
            optimized(1, 1, 1)
        );
        assert_eq!(query(service, &sql).await, rows(&[2]));
        assert_eq!(count_files(&lake, &name).await, (1, 0));
    }

    // A scan would return positions instead of the values.
    lake.create_table("reserved", vec![("_pos", long())], None)
        .await;
    for n in [10, 20] {
        lake.append("reserved", vec![longs([n])]).await;
    }
    let sql = "ALTER TABLE lake.db.reserved EXECUTE optimize";
    let message = query_error(service, sql).await;
    assert!(message.contains("its name is reserved"), "{}", message);

    // Tables of version 1 have no sequence numbers that tell which files came later.
    lake.create_table_of_version_1("old", vec![("n", long())])
        .await;
    for n in [1, 2] {
        lake.append("old", vec![longs([n])]).await;
    }
    let merged = execute_while(service, &lake, "lake.db.old", "optimize", async {
        for n in [3, 4] {
            lake.append("old", vec![longs([n])]).await;
        }
    })
    .await;
    assert_eq!(merged, optimized(2, 1, 0));
    let sql = "SELECT n FROM lake.db.old ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[1, 2, 3, 4]));
    assert_eq!(count_files(&lake, "old").await, (3, 0));

    // Someone deletes a row while the files are merged.
    let table = "lake.db.numbers";
    let file = lake.append("numbers", vec![longs([1, 2])]).await;
    lake.append("numbers", vec![longs([3])]).await;
    let merged = execute_while(service, &lake, table, "optimize", async {
        lake.delete_positions("numbers", &file[0], vec![0]).await;
        lake.append("numbers", vec![longs([4])]).await;
    })
    .await;
    // The next one takes the rows that were added after it started.
    assert_eq!(merged, optimized(2, 1, 1));
    let sql = "SELECT n FROM lake.db.numbers ORDER BY n";
    assert_eq!(query(service, sql).await, rows(&[2, 3, 4]));
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(2, 1, 0)
    );
    assert_eq!(query(service, sql).await, rows(&[2, 3, 4]));
    Ok(())
}

/// Merged files keep which row is which, and when it was changed last.
pub async fn iceberg_optimize_row_ids(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for (name, partition) in [
        ("whole", None),
        ("divided", Some(("part", Transform::Identity))),
    ] {
        let table = &format!("lake.db.{}", name);
        let columns = vec![("id", long()), ("part", long()), ("n", long())];
        lake.create_table(name, columns, partition).await;
        for id in [0, 10] {
            let ids = longs(id..id + 4);
            lake.append(name, vec![ids, longs([1, 2, 1, 2]), longs([0; 4])])
                .await;
        }
        let update = |ids: &str| format!("UPDATE {} SET n = n + 1 WHERE id IN ({})", table, ids);
        query(service, &update("0")).await;
        lake.upgrade(name, FormatVersion::V3).await;
        let sql = &format!("SELECT * FROM {} ORDER BY id", table);

        // The rows have no ids yet. Others give them some while the first files are merged.
        let expected = query(service, sql).await;
        let insert = format!("INSERT INTO {} VALUES (20, 1, 0)", table);
        let mut with_ids = Vec::new();
        execute_while(service, &lake, table, "optimize", async {
            query(service, &insert).await;
            with_ids = lake.row_lineage(name).await;
        })
        .await;
        assert_eq!(with_ids.len(), 9);
        assert_eq!(lake.row_lineage(name).await, with_ids);
        let now = query(service, sql).await;
        assert_eq!(now[..8], expected[..]);

        // Files with ids in them, with ids from the place of the row, and with deletion vectors.
        for sql in [
            update("1, 20"),
            format!("INSERT INTO {} VALUES (30, 1, 0), (31, 2, 0)", table),
            format!("DELETE FROM {} WHERE id IN (2, 30)", table),
            update("1, 3, 31"),
        ] {
            query(service, &sql).await;
        }
        for _ in 0..2 {
            let (rows, lineage) = (query(service, sql).await, lake.row_lineage(name).await);
            assert_eq!(rows.len(), 9);
            let merged = execute(service, table, "optimize").await;
            assert_eq!(merged[1].1, if partition.is_some() { 2 } else { 1 });
            assert_eq!(query(service, sql).await, rows);
            assert_eq!(lake.row_lineage(name).await, lineage);
            let files = if partition.is_some() { (2, 0) } else { (1, 0) };
            assert_eq!(count_files(&lake, name).await, files);

            execute(service, table, "optimize_manifests").await;
            assert_eq!(lake.row_lineage(name).await, lineage);
            query(service, &update("0, 1, 13")).await;
        }

        // Manifests alone.
        for id in [40, 41, 42] {
            query(
                service,
                &format!("INSERT INTO {} VALUES ({}, 1, 0)", table, id),
            )
            .await;
        }
        let lineage = lake.row_lineage(name).await;
        let merged = execute(service, table, "optimize_manifests").await;
        assert!(merged[0].1 > 2, "{:?}", merged);
        assert_eq!(lake.row_lineage(name).await, lineage);

        // Someone changes a row while the files are merged.
        let mut lineage = Vec::new();
        execute_while(service, &lake, table, "optimize", async {
            query(service, &update("0, 40")).await;
            lineage = lake.row_lineage(name).await;
        })
        .await;
        assert_eq!(lake.row_lineage(name).await, lineage);
        // New rows get ids that no other had.
        query(service, &format!("INSERT INTO {} VALUES (50, 1, 0)", table)).await;
        let ids = lake.row_lineage(name).await;
        let ids = ids.iter().map(|(_, id, _)| id.unwrap());
        assert_eq!(ids.collect::<HashSet<_>>().len(), lineage.len() + 1);
    }

    // The same for manifests alone.
    lake.create_table("manifests", vec![("n", long())], None)
        .await;
    for n in 0..4 {
        lake.append("manifests", vec![longs([n])]).await;
    }
    lake.upgrade("manifests", FormatVersion::V3).await;
    let table = "lake.db.manifests";
    let mut with_ids = Vec::new();
    let merged = execute_while(service, &lake, table, "optimize_manifests", async {
        query(service, "INSERT INTO lake.db.manifests VALUES (4)").await;
        with_ids = lake.row_lineage("manifests").await;
    })
    .await;
    assert!(merged[0].1 > 2, "{:?}", merged);
    assert_eq!(with_ids.len(), 5);
    assert_eq!(lake.row_lineage("manifests").await, with_ids);

    // Rows without ids, in all formats.
    lake.create_table("formats", vec![("n", long())], None)
        .await;
    let formats = [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ];
    for (n, format) in formats.into_iter().enumerate() {
        let n = n as i64;
        let file = lake
            .append_as("formats", format, vec![longs([n, n + 10, n + 30])])
            .await;
        // Such deletes can't be turned into deletion vectors.
        lake.delete_positions_as("formats", format, &file, vec![2])
            .await;
    }
    lake.upgrade("formats", FormatVersion::V3).await;
    let table = "lake.db.formats";
    query(service, "INSERT INTO lake.db.formats VALUES (20)").await;
    let delete = "DELETE FROM lake.db.formats WHERE n = 1";
    let message = query_error(service, delete).await;
    assert!(message.contains("files can't be changed"), "{}", message);
    execute(service, table, "optimize").await;
    query(service, delete).await;
    let lineage = lake.row_lineage("formats").await;
    let ids = lineage.iter().map(|(_, id, _)| id.unwrap());
    assert_eq!(ids.collect::<HashSet<_>>().len(), 6);
    let changed = lineage.iter().map(|(n, _, changed)| (*n, changed.unwrap()));
    assert_eq!(
        changed.collect::<Vec<_>>(),
        [(0, 1), (2, 5), (10, 1), (11, 3), (12, 5), (20, 7)]
    );
    Ok(())
}

/// Others delete rows at each of the first commits of `optimize`, of one file or of all.
pub async fn iceberg_optimize_busy_table(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for (name, of_all, commits, expected, files_left, rows_left) in [
        // The second commit leaves out the file that others change, and succeeds.
        ("one_busy", false, 3, optimized(8, 2, 3), (2, 0), 77),
        // Then steps get smaller: two files, four and the other two. The last delete file could be for
        // files that others added, so it stays.
        ("all_busy", true, 2, optimized(8, 3, 1), (3, 1), 64),
    ] {
        let table = format!("lake.db.{}", name);
        lake.create_table(name, vec![("n", long())], None).await;
        let mut files = Vec::new();
        for n in 0..8 {
            files.extend(lake.append(name, vec![longs(n * 10..n * 10 + 10)]).await);
        }
        let others = async {
            for position in 0..commits {
                let before = lake.server.delayed_commits();
                lake.server.delay_commits(Duration::from_secs(2));
                while lake.server.delayed_commits() == before {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                lake.server.delay_commits(Duration::ZERO);
                if of_all {
                    lake.delete_position_of_all(name, position).await;
                } else {
                    lake.delete_positions(name, &files[0], vec![position]).await;
                }
            }
        };
        let (merged, _) = tokio::join!(execute(service, &table, "optimize"), others);
        assert_eq!(merged, expected, "{}", name);
        let sql = format!("SELECT count(*) FROM {}", table);
        assert_eq!(query(service, &sql).await, rows(&[rows_left]), "{}", name);
        assert_eq!(count_files(&lake, name).await, files_left, "{}", name);
    }
    Ok(())
}

pub async fn iceberg_optimize_changed_table(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    // More rows than one batch, with deleted ones. The writers keep only one file open each.
    let partition = Some(("part", Transform::Identity));
    let columns = vec![("part", long()), ("n", long())];
    lake.create_table("large", columns, partition).await;
    lake.set_property("large", "write.datafusion.fanout.enabled", "false")
        .await;
    for start in [0, 10_000] {
        let parts = longs((0..10_000).map(|n| n % 2));
        let files = lake.append("large", vec![parts, longs(start..start + 10_000)]);
        for file in files.await {
            lake.delete_positions("large", &file, vec![0]).await;
        }
    }
    let sql = "SELECT part, count(*), sum(n) FROM lake.db.large GROUP BY part ORDER BY part";
    let expected = rows(&[(0, 9_998, 99_980_000), (1, 9_998, 99_989_998)]);
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(
        execute(service, "lake.db.large", "optimize").await,
        optimized(4, 2, 4)
    );
    assert_eq!(query(service, sql).await, expected);
    assert_eq!(count_files(&lake, "large").await, (2, 0));

    // Files of a partition from before and after its column got a wider type.
    let int = Type::Primitive(PrimitiveType::Int);
    let partition = Some(("n", Transform::Identity));
    lake.create_table("wider", vec![("n", int)], partition)
        .await;
    lake.set_property("wider", "write.datafusion.fanout.enabled", "false")
        .await;
    for wider in [false, true] {
        if wider {
            lake.change_columns("wider", vec![(1, "n", long())]).await;
        }
        for n in [1, 2, 1, 2] {
            let sql = format!("INSERT INTO lake.db.wider VALUES ({})", n);
            query(service, &sql).await;
        }
    }
    assert_eq!(
        execute(service, "lake.db.wider", "optimize").await,
        optimized(8, 2, 0)
    );
    let sql = "SELECT n, count(*) FROM lake.db.wider GROUP BY 1 ORDER BY 1";
    assert_eq!(query(service, sql).await, rows(&[(1, 4), (2, 4)]));

    for fanout in ["true", "false"] {
        let name = format!("visits_{}", fanout);
        let table = format!("lake.db.{}", name);
        lake.create_table(&name, vec![("id", long()), ("city", string())], None)
            .await;
        lake.set_property(&name, "write.datafusion.fanout.enabled", fanout)
            .await;
        for id in 0..3 {
            let cities = strings(&["Paris", "Oslo", "Paris", "Oslo"]);
            let ids = longs([id * 4, id * 4 + 1, id * 4 + 2, id * 4 + 3]);
            lake.append(&name, vec![ids, cities]).await;
        }
        lake.change_partitions(&name, 2, "town", Transform::Identity)
            .await;
        lake.change_columns(
            &name,
            vec![
                (1, "id", long()),
                (3, "note", string()),
                (2, "town", string()),
            ],
        )
        .await;
        lake.append(
            &name,
            vec![
                longs([12, 13]),
                strings(&["a", "b"]),
                strings(&["Oslo", "Paris"]),
            ],
        )
        .await;
        let sql = format!("SELECT * FROM {} ORDER BY id", table);
        let before = query(service, &sql).await;
        assert_eq!(before.len(), 14);

        // Files get the partitions that the table has now, and are merged with the others then.
        assert_eq!(
            execute(service, &table, "optimize").await,
            optimized(3, 2, 0)
        );
        assert_eq!(query(service, &sql).await, before);
        assert_eq!(
            execute(service, &table, "optimize").await,
            optimized(4, 2, 0)
        );
        assert_eq!(query(service, &sql).await, before);
        assert_eq!(count_files(&lake, &name).await, (2, 0));
    }
    Ok(())
}
