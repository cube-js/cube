//! Deletes files of Iceberg tables for good, so a file goes only if it can't be needed: by a
//! snapshot that stays, by a query or a write that may still run, or by another table or catalog
//! whose metadata is in the same place.

mod expire;
mod files;
pub mod listing;
mod manifests;
mod optimize;
mod options;
mod orphans;
mod purge;

pub use options::{parse_duration, Procedure};
pub use purge::{delete_removed_metadata, is_earlier_metadata, purge};

use crate::iceberg::maintenance::files::{
    is_metadata_file, read_metadata, unsafe_to_delete, FileSet,
};
use crate::iceberg::maintenance::listing::{list_files, modified_at};
use crate::iceberg::maintenance::orphans::{check_location, check_not_replaced};
use crate::iceberg::maintenance_error;
use crate::iceberg::storage::{is_exact, IcebergStorageFactory};
use crate::iceberg::vended::in_one_storage;
use crate::CubeError;
use chrono::Utc;
use futures::TryStreamExt;
use iceberg::io::{FileIO, FileIOBuilder, StorageConfig};
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, Result, Runtime, TableIdent};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Files to read or delete at the same time, or in one request.
const CONCURRENCY: usize = 8;
const DELETE_BATCH: usize = 1000;

/// How far the clock of a catalog can be behind.
const MAX_CLOCK_SKEW_MS: i64 = 60 * 1000;

/// A table to maintain.
pub struct Maintenance {
    pub catalog: Arc<dyn Catalog>,
    pub ident: TableIdent,
    pub storage: Arc<IcebergStorageFactory>,
    pub runtime: Runtime,
}

/// What a procedure did, as names and counts.
pub type Metrics = Vec<(&'static str, usize)>;

impl Maintenance {
    pub async fn run(&self, procedure: Procedure) -> std::result::Result<Metrics, CubeError> {
        let result = match procedure {
            Procedure::Optimize(_) => {
                let message = "Files are merged by a query".to_string();
                return Err(CubeError::internal(message));
            }
            Procedure::OptimizeManifests => {
                let result = self.optimize_manifests().await;
                return result.map_err(|e| CubeError::user(e.to_string()));
            }
            Procedure::ExpireSnapshots(options) => self.expire_snapshots(options).await,
            Procedure::RemoveOrphanFiles(options) => self.remove_orphan_files(options).await,
        };
        result.map_err(maintenance_error)
    }

    /// Loads the table, unless its owner says that others need its files.
    async fn load_table(&self) -> Result<Table> {
        let table = self.catalog.load_table(&self.ident).await?;
        let location = table.metadata().location();
        if is_managed(location) {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Amazon S3 Tables deletes the unused files of table {} itself, and doesn't let others do it",
                    self.ident
                ),
            ));
        }
        let directory = format!("{}/", location.trim_end_matches('/'));
        let config = in_one_storage(table.file_io().config(), &directory)?;
        let mut first = table.clone();
        if config != *table.file_io().config() {
            let file_io = FileIOBuilder::new(self.storage.clone());
            let file_io = file_io.with_props(config.props().clone()).build();
            first = Table::builder()
                .file_io(file_io)
                .metadata_location(table.metadata_location_result()?)
                .metadata(table.metadata_ref())
                .identifier(self.ident.clone())
                .runtime(self.runtime.clone())
                .build()?;
        }
        self.stored(&table, &first).await
    }

    /// Loads the table again. Fails if it's another one now.
    async fn reload(&self, before: &Table) -> Result<Table> {
        let table = self.catalog.load_table(&self.ident).await?;
        let table = self.stored(&table, before).await?;
        check_not_replaced(before.metadata(), table.metadata(), &self.ident)?;
        check_location(&table)?;
        Ok(table)
    }

    /// The table as its metadata file has it, with the storage of `first`. REST catalogs send the
    /// content and the settings of the storage each time, and could send any, to have files deleted
    /// in one storage that are unused in another.
    async fn stored(&self, table: &Table, first: &Table) -> Result<Table> {
        let path = table.metadata_location_result()?;
        let Some(metadata) = read_metadata(first, path).await? else {
            return Err(unsafe_to_delete(format!(
                "The metadata file {} of table {} doesn't exist",
                path, self.ident
            )));
        };
        let table = self.with_metadata(first, path, metadata)?;
        if !table.metadata().table_properties().gc_enabled()? {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!(
                    "Files of table {} can't be deleted, because its property gc.enabled is false",
                    self.ident
                ),
            ));
        }
        Ok(table)
    }
}

/// Refuses a new table on top of files of others, as its maintenance would take them for its own.
/// `metadata_file` is that of the table if it exists already. Files that are newer than it can be
/// those of the first inserts, so they are no reason to refuse the table.
pub async fn check_new_location(
    storage: &IcebergStorageFactory,
    config: &StorageConfig,
    location: &str,
    metadata_file: Option<&str>,
) -> Result<()> {
    let mut own = FileSet::default();
    let mut created_at = None;
    if let Some(path) = metadata_file {
        own.insert(path);
        created_at = modified_at(storage, config, path).await?;
    }
    let mut files = list_files(storage, config, location).await?;
    while let Some(file) = files.try_next().await? {
        let is_new = created_at.is_some_and(|time| file.modified_at >= Some(time));
        if !is_new && !own.contains(&file.path) {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!(
                    "The location {} has files already, such as {}. Choose an empty one for the new table",
                    location, file.path
                ),
            ));
        }
    }
    Ok(())
}

/// Deletes a metadata file of `created`, a table that a statement made since `started_at`. Fails if
/// the content of the file says otherwise, because a catalog could name one of another table.
pub async fn delete_new_metadata(created: &Table, path: &str, started_at: i64) -> Result<()> {
    let Some(metadata) = read_metadata(created, path).await? else {
        return Ok(());
    };
    let first = metadata.metadata_log().first();
    let created_at = first.map_or(metadata.last_updated_ms(), |version| version.timestamp_ms);
    let is_new = created_at >= started_at.saturating_sub(MAX_CLOCK_SKEW_MS);
    let is_own = metadata.uuid() == created.metadata().uuid()
        && metadata.location() == created.metadata().location();
    if !is_new || !is_own || !is_metadata_file(path) {
        return Err(unsafe_to_delete(format!(
            "The metadata file {} may be one of another table",
            path
        )));
    }
    created.file_io().delete(path).await
}

/// Refuses a table whose metadata file isn't where the table says it has these files. Its location
/// can then name files of others, and the next commit would put the metadata there too.
pub fn check_metadata_directory(metadata: &TableMetadata, path: &str) -> Result<()> {
    check_directory(path, &metadata.metadata_location()?, "table")
}

/// The same for the metadata file and directory of a table or view, which `kind` says.
pub fn check_directory(path: &str, directory: &str, kind: &str) -> Result<()> {
    if is_in_directory(path, directory) {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::PreconditionFailed,
        format!(
            "The metadata file {} is not in {}, where its {} has its metadata",
            path, directory, kind
        ),
    ))
}

/// Whether the location is in a table bucket of Amazon S3, where nobody can list or delete files.
/// Other buckets can't have a name that ends like this.
fn is_managed(location: &str) -> bool {
    let (storage, path) = place(location);
    let bucket = path.split('/').next().unwrap_or_default();
    storage == "s3" && bucket.ends_with("--table-s3")
}

/// The type of the storage and the path with its bucket. Writers spell both in several ways.
fn place(path: &str) -> (&str, String) {
    let local = path.strip_prefix("file:");
    // A directory of a local path can end with a colon too.
    let (scheme, rest) = match local.or(path.starts_with('/').then_some(path)) {
        Some(rest) => ("file", rest),
        None => path.split_once("://").unwrap_or(("file", path)),
    };
    let rest = rest.trim_end_matches('/');
    match scheme {
        "s3a" | "s3n" => ("s3", rest.to_string()),
        "gcs" => ("gs", rest.to_string()),
        "abfs" | "abfss" | "wasb" | "wasbs" => {
            // Blob storage is another service for the same files.
            let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
            let host = host.replacen(".blob.", ".dfs.", 1);
            ("abfss", format!("{}/{}", host, path))
        }
        "hdfs" => {
            let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
            let host = host.strip_suffix(":8020").unwrap_or(host);
            ("hdfs", format!("{}/{}", host, path))
        }
        // The library's client takes any number of slashes at the start for one.
        "file" => match rest.trim_start_matches('/') {
            "" => ("file", String::new()),
            rest => ("file", format!("/{}", rest)),
        },
        scheme => (scheme, rest.to_string()),
    }
}

/// Whether the file is directly in the directory.
fn is_in_directory(path: &str, directory: &str) -> bool {
    let parent = path.rsplit_once('/').map(|(parent, _)| parent);
    is_exact(path) && parent.is_some_and(|parent| place(parent) == place(directory))
}

/// Whether the file is in the directory or in one below it.
pub fn is_below(path: &str, directory: &str) -> bool {
    if !is_exact(path) {
        return false;
    }
    let ((storage, path), (expected, directory)) = (place(path), place(directory));
    let inside = path.strip_prefix(&directory);
    storage == expected
        && inside.is_some_and(|inside| inside.starts_with('/'))
        && !path.split('/').any(|part| part == "..")
        && (storage != "file" || !leaves_through_link(&path, &directory))
}

/// Whether a symbolic link leads from the directory to the place of the file. A path that doesn't
/// exist has nothing to delete.
fn leaves_through_link(path: &str, directory: &str) -> bool {
    let parent = path.rsplit_once('/').map_or("/", |(parent, _)| parent);
    match (
        std::fs::canonicalize(parent),
        std::fs::canonicalize(directory),
    ) {
        (Ok(parent), Ok(directory)) => !parent.starts_with(directory),
        (Err(e), _) | (_, Err(e)) => e.kind() != std::io::ErrorKind::NotFound,
    }
}

/// Where a location on local disk is without symbolic links.
fn real_directory(location: &str) -> Option<PathBuf> {
    match place(location) {
        ("file", path) => std::fs::canonicalize(path).ok(),
        _ => None,
    }
}

/// The time before which files and snapshots are older than `retention`.
fn cutoff(retention: Duration) -> i64 {
    let retention = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
    Utc::now().timestamp_millis().saturating_sub(retention)
}

/// Deletes files that nothing refers to anymore. If some can't be deleted, those of other
/// batches and those with other credentials still are.
async fn delete_files(file_io: &FileIO, paths: Vec<String>) -> Result<()> {
    try_delete(file_io, paths).await.map_err(files_are_left)
}

async fn try_delete(file_io: &FileIO, paths: Vec<String>) -> Result<()> {
    let mut failed = None;
    for batch in paths.chunks(DELETE_BATCH) {
        let deleted = file_io
            .delete_stream(futures::stream::iter(batch.to_vec()))
            .await;
        if let Err(e) = deleted {
            log::warn!("Unable to delete files of an Iceberg table: {}", e);
            failed.get_or_insert(e);
        }
    }
    failed.map_or(Ok(()), Err)
}

/// Explains an error that happened after the table stopped to need the files.
fn files_are_left(error: Error) -> Error {
    Error::new(
        error.kind(),
        "Some files that the table doesn't need anymore could not be deleted. The table is not affected. Run remove_orphan_files later to delete them",
    )
    .with_source(error)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema, Type,
    };
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::{CatalogBuilder, NamespaceIdent, TableCreation};
    use std::collections::HashMap;
    use std::path::Path;

    /// The table with other metadata.
    pub fn with_metadata(table: &Table, metadata: String) -> Table {
        let changed = Table::builder()
            .metadata(serde_json::from_str::<TableMetadata>(&metadata).unwrap())
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .runtime(Runtime::current());
        let changed = match table.metadata_location() {
            Some(path) => changed.metadata_location(path),
            None => changed,
        };
        changed.build().unwrap()
    }

    pub fn maintenance(catalog: Arc<dyn Catalog>, table: &Table) -> Maintenance {
        Maintenance {
            catalog,
            ident: table.identifier().clone(),
            storage: Arc::new(IcebergStorageFactory::new(true, Vec::new(), false)),
            runtime: Runtime::current(),
        }
    }

    /// An empty table in a catalog that has its files in `directory`.
    pub async fn new_table(directory: &Path) -> (Arc<dyn Catalog>, Table) {
        let warehouse = format!("file://{}", directory.display());
        let warehouse = HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]);
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load("lake", warehouse)
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("db".to_string());
        let created = catalog.create_namespace(&namespace, HashMap::new()).await;
        created.unwrap();
        let long = Type::Primitive(PrimitiveType::Long);
        let schema = Schema::builder()
            .with_fields([Arc::new(NestedField::optional(1, "a", long))])
            .build();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .schema(schema.unwrap())
            .build();
        let table = catalog.create_table(&namespace, creation).await.unwrap();
        (Arc::new(catalog), table)
    }

    /// Commits a data file, which doesn't exist.
    pub async fn append(catalog: &dyn Catalog, ident: &TableIdent, name: &str) {
        let table = catalog.load_table(ident).await.unwrap();
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!(
                "{}/data/{}.parquet",
                table.metadata().location(),
                name
            ))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(1)
            .record_count(1)
            .build()
            .unwrap();
        let transaction = Transaction::new(&table);
        let action = transaction.fast_append().add_data_files([file]);
        let transaction = action.apply(transaction).unwrap();
        transaction.commit(catalog).await.unwrap();
    }

    use serde_json::json;

    /// A table with snapshots that were committed at the given times, which are their ids too.
    /// `history` has when each one became the current one.
    pub fn table(snapshots: &[i64], history: &[(i64, i64)]) -> Table {
        let current = history.last().unwrap();
        let metadata = json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/t",
            "last-sequence-number": snapshots.len(),
            "last-updated-ms": current.0,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [{ "id": 1, "name": "a", "required": false, "type": "long" }]
            }],
            "default-spec-id": 0,
            "partition-specs": [{ "spec-id": 0, "fields": [] }],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{ "order-id": 0, "fields": [] }],
            "current-snapshot-id": current.1,
            "snapshots": snapshots.iter().enumerate().map(|(i, time)| json!({
                "snapshot-id": time,
                "sequence-number": i + 1,
                "timestamp-ms": time,
                "manifest-list": format!("s3://bucket/t/metadata/{}.avro", time),
                "summary": { "operation": "append" },
                "schema-id": 0
            })).collect::<Vec<_>>(),
            "snapshot-log": history.iter().map(|(time, id)| json!({
                "timestamp-ms": time,
                "snapshot-id": id
            })).collect::<Vec<_>>(),
        });
        let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();
        Table::builder()
            .metadata(metadata)
            .metadata_location("s3://bucket/t/metadata/1.metadata.json")
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .file_io(FileIO::new_with_fs())
            .runtime(Runtime::current())
            .build()
            .unwrap()
    }

    #[test]
    fn table_buckets_are_managed() {
        for (location, expected) in [
            (
                "s3://63a8e430-6e0b-46f5-k833abtwr6s8tmtsycedn8s4yc3xhuse1b--table-s3",
                true,
            ),
            ("s3a://a--table-s3/x", true),
            ("s3://bucket/a--table-s3", false),
            ("s3://bucket--table-s3-x/t", false),
            ("gs://a--table-s3/t", false),
        ] {
            assert_eq!(is_managed(location), expected, "{}", location);
        }
    }

    #[test]
    fn directories_of_metadata_files() {
        for (path, directory, expected) in [
            ("s3://b/t/metadata/1.json", "s3://b/t/metadata", true),
            ("s3a://b/t/metadata/1.json", "s3://b/t/metadata/", true),
            (
                "abfss://fs@a.dfs.core.windows.net/t/metadata/1.json",
                "wasbs://fs@a.blob.core.windows.net/t/metadata",
                true,
            ),
            (
                "abfss://fs@a.dfs.core.windows.net/t.dfs.x/1.json",
                "abfss://fs@a.dfs.core.windows.net/t.blob.x",
                false,
            ),
            (
                "abfss://other@a.dfs.core.windows.net/t/metadata/1.json",
                "abfss://fs@a.dfs.core.windows.net/t/metadata",
                false,
            ),
            (
                "hdfs://nn:8020/t/metadata/1.json",
                "hdfs://nn/t/metadata",
                true,
            ),
            (
                "hdfs://nn:9000/t/metadata/1.json",
                "hdfs://nn/t/metadata",
                false,
            ),
            ("file:/t/metadata/1.json", "file:///t/metadata", true),
            ("/t/metadata/1.json", "file:///t/metadata", true),
            ("file://t/metadata/1.json", "file:///t/metadata", true),
            ("s3://b/t/metadata/a/1.json", "s3://b/t/metadata", false),
            ("s3://b/t/1.json", "s3://b/t/metadata", false),
            ("s3://other/t/metadata/1.json", "s3://b/t/metadata", false),
            ("gs://b/t/metadata/1.json", "s3://b/t/metadata", false),
            ("1.json", "s3://b/t/metadata", false),
            (
                "abfss://fs@a.dfs.core.windows.net/t/metadata/a?1.json",
                "abfss://fs@a.dfs.core.windows.net/t/metadata",
                false,
            ),
        ] {
            let found = is_in_directory(path, directory);
            assert_eq!(found, expected, "{} in {}", path, directory);
        }
    }

    #[test]
    fn files_of_a_location() {
        for (path, expected) in [
            ("s3://b/t/data/1.parquet", true),
            ("s3a://b/t/1.parquet", true),
            ("s3://b/t2/1.parquet", false),
            ("s3://b/t", false),
            ("s3://other/t/1.parquet", false),
            ("gs://b/t/1.parquet", false),
            ("s3://b/t/../other/1.parquet", false),
        ] {
            for location in ["s3://b/t", "s3://b/t/"] {
                assert_eq!(is_below(path, location), expected, "{}", path);
            }
        }
        let location = "abfss://fs@a.dfs.core.windows.net/t";
        for (path, expected) in [
            ("/data/1.parquet", true),
            ("/data/%2e%2e/%2e%2e/other/1.parquet", false),
            ("/data/a?/other/1.parquet", false),
        ] {
            let path = format!("{}{}", location, path);
            assert_eq!(is_below(&path, location), expected, "{}", path);
        }
    }

    #[cfg(unix)]
    #[test]
    fn links_out_of_a_location() {
        let root = tempfile::tempdir().unwrap();
        // Not the end of a scheme.
        let (location, other) = (root.path().join("t:/d"), root.path().join("other"));
        for directory in [&location.join("data"), &other] {
            std::fs::create_dir_all(directory).unwrap();
        }
        std::os::unix::fs::symlink(&other, location.join("data/link")).unwrap();
        // The location itself can be behind one.
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&location, &alias).unwrap();
        let (location, alias) = (location.display().to_string(), alias.display());
        let colon = location.replace("t:/d", "t://d");
        for location in [
            format!("file://{}", location),
            format!("file://{}", alias),
            format!("file:{}", colon),
            colon,
        ] {
            for (path, expected) in [
                ("data/1.parquet", true),
                ("missing/1.parquet", true),
                ("data/link/1.parquet", false),
            ] {
                let path = format!("{}/{}", location, path);
                assert_eq!(is_below(&path, &location), expected, "{}", path);
            }
        }
    }

    #[test]
    fn long_retention_keeps_everything() {
        for days in [36_500, 1_000_000_000_000, u64::MAX / (24 * 60 * 60)] {
            let cutoff = cutoff(Duration::from_secs(days * 24 * 60 * 60));
            assert!(cutoff < 0, "{} days: {}", days, cutoff);
        }
    }

    #[tokio::test]
    async fn files_that_cannot_be_deleted() {
        let directory = tempfile::tempdir().unwrap();
        let (_, table) = new_table(directory.path()).await;
        // Directories aren't deleted like files.
        let nested = directory.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        let last = directory.path().join("last.parquet");
        std::fs::write(&last, "").unwrap();
        let missing = directory.path().join("missing.parquet");
        let mut paths = vec![nested];
        paths.resize(DELETE_BATCH, missing);
        paths.push(last.clone());
        let paths = paths.iter().map(|path| path.display().to_string());
        let error = delete_files(table.file_io(), paths.collect()).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("Run remove_orphan_files"), "{}", error);
        assert!(!last.exists());
    }
}
