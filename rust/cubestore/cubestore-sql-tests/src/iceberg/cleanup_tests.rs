//! Tests of procedures that delete files of tables.

use super::lake::Lake;
use super::tests::{long, longs, query, query_error, TestResult};
use crate::rows::rows;
use crate::SqlClient;
use cubestore::table::TableValue;
use pretty_assertions::assert_eq;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// What a procedure returns.
async fn execute(service: &dyn SqlClient, table: &str, call: &str) -> Vec<(String, i64)> {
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

fn files(dir: &Path) -> Vec<PathBuf> {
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
