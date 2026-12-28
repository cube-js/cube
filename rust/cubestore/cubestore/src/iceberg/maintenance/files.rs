//! Finds the files that snapshots and metadata files refer to.

use crate::iceberg::maintenance::listing::list_files;
use crate::iceberg::maintenance::orphans::metadata_directory;
use crate::iceberg::maintenance::{Maintenance, CONCURRENCY};
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::FutureExt;
use iceberg::io::FileIO;
use iceberg::spec::{Manifest, ManifestFile, MetadataLog, SnapshotRef, TableMetadata};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

/// Files that have to stay. Tables can have millions of files, so it keeps a hash of each. If two
/// had the same one, a file would stay that could go, and never the other way round.
#[derive(Default)]
pub struct FileSet(HashSet<u128>);

impl FileSet {
    pub fn insert(&mut self, path: &str) -> bool {
        self.0.insert(Self::key(path))
    }

    pub fn contains(&self, path: &str) -> bool {
        self.0.contains(&Self::key(path))
    }

    fn key(path: &str) -> u128 {
        let mut hasher = Sha256::new();
        for part in path_in_storage(path).split('/').filter(|p| !p.is_empty()) {
            hasher.update(part);
            hasher.update("/");
        }
        let hash: [u8; 32] = hasher.finalize().into();
        u128::from_le_bytes(std::array::from_fn(|i| hash[i]))
    }
}

/// The path without the scheme and the bucket, which writers spell in several ways. A file in
/// another bucket with the same path counts as the same one, so it stays too.
fn path_in_storage(path: &str) -> &str {
    match path.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("", |i| &rest[i..]),
        None => path.strip_prefix("file:").unwrap_or(path),
    }
}

/// Whether the name is that of a metadata file, which has everything about one version of a table.
pub fn is_metadata_file(path: &str) -> bool {
    let name = path.strip_suffix(".gz").unwrap_or(path);
    let name = name.strip_suffix(".metadata.json");
    name.is_some() || path.ends_with(".gz.metadata.json")
}

/// Reads snapshots and collects the files they need.
pub struct Snapshots<'a> {
    table: &'a Table,
    /// Whether files of the snapshots may be gone, as after other catalogs deleted them.
    may_lack_files: bool,
}

impl<'a> Snapshots<'a> {
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            may_lack_files: false,
        }
    }

    /// Reads what is left of the snapshots if some of their files are gone.
    pub fn that_may_lack_files(table: &'a Table) -> Self {
        Self {
            table,
            may_lack_files: true,
        }
    }

    /// The result, or nothing if the file is gone and may be.
    async fn unless_missing<T>(&self, path: &str, read: Result<T>) -> Result<Option<T>> {
        match read {
            Ok(read) => Ok(Some(read)),
            Err(_) if self.may_lack_files && is_missing(self.table.file_io(), path).await => {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// The manifests of `snapshots` that `seen` doesn't have. Adds them there, and the lists too.
    pub async fn manifests(
        &self,
        snapshots: Vec<SnapshotRef>,
        seen: &mut FileSet,
    ) -> Result<Vec<ManifestFile>> {
        let lists: Vec<_> = snapshots
            .into_iter()
            .filter(|snapshot| seen.insert(snapshot.manifest_list()))
            .collect();
        let mut lists = stream::iter(lists)
            .map(|snapshot| {
                async move {
                    let list = self.table.manifest_list_reader(&snapshot).load().await;
                    self.unless_missing(snapshot.manifest_list(), list).await
                }
                .boxed()
            })
            .buffer_unordered(CONCURRENCY);
        let mut manifests = Vec::new();
        while let Some(list) = lists.try_next().await? {
            let entries = list.iter().flat_map(|list| list.entries());
            manifests.extend(
                entries
                    .filter(|manifest| seen.insert(&manifest.manifest_path))
                    .cloned(),
            );
        }
        Ok(manifests)
    }

    /// Gives the content of each manifest to `take`.
    pub async fn read_manifests(
        &self,
        manifests: &[ManifestFile],
        mut take: impl FnMut(Manifest) + Send,
    ) -> Result<()> {
        let mut read = stream::iter(manifests.to_vec())
            .map(|manifest| {
                async move {
                    let read = self.table.manifest_reader().read(&manifest).await;
                    self.unless_missing(&manifest.manifest_path, read).await
                }
                .boxed()
            })
            .buffer_unordered(CONCURRENCY);
        while let Some(manifest) = read.try_next().await? {
            manifest.into_iter().for_each(&mut take);
        }
        Ok(())
    }

    /// Adds all files to `files` that `snapshots` need.
    pub async fn add_files(&self, snapshots: Vec<SnapshotRef>, files: &mut FileSet) -> Result<()> {
        let manifests = self.manifests(snapshots, files).await?;
        self.read_manifests(&manifests, |manifest| {
            // The others were deleted by the snapshot that has the manifest.
            for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                files.insert(entry.file_path());
            }
        })
        .await
    }
}

/// Files that a version of the table names outside of its snapshots.
pub fn metadata_files(metadata: &TableMetadata) -> impl Iterator<Item = &str> {
    let log = metadata.metadata_log().iter();
    let statistics = metadata.statistics_iter();
    let partition_statistics = metadata.partition_statistics_iter();
    log.map(|log| log.metadata_file.as_str())
        .chain(statistics.map(|s| s.statistics_path.as_str()))
        .chain(partition_statistics.map(|s| s.statistics_path.as_str()))
}

/// The files with statistics of some snapshots.
pub fn statistics_of<'a>(
    metadata: &'a TableMetadata,
    snapshots: &'a HashSet<i64>,
) -> impl Iterator<Item = &'a str> {
    let statistics = metadata.statistics_iter();
    let statistics = statistics.map(|s| (s.snapshot_id, &s.statistics_path));
    let of_partitions = metadata.partition_statistics_iter();
    let of_partitions = of_partitions.map(|s| (s.snapshot_id, &s.statistics_path));
    statistics
        .chain(of_partitions)
        .filter(|(id, _)| snapshots.contains(id))
        .map(|(_, path)| path.as_str())
}

/// The latest snapshots of all branches and tags.
pub fn heads(metadata: &TableMetadata) -> Result<HashSet<i64>> {
    let refs = serde_json::to_value(metadata)?["refs"].take();
    let refs = refs.as_object().into_iter().flatten();
    Ok(refs
        .filter_map(|(_, head)| head["snapshot-id"].as_i64())
        .chain(metadata.current_snapshot_id())
        .collect())
}

/// The versions that led to the current one, as far as they are known. A version lists only some of
/// those before it, so this goes on with the oldest one that it lists.
pub async fn earlier_versions(table: &Table) -> Vec<MetadataLog> {
    let mut found = Vec::new();
    let mut seen = FileSet::default();
    let mut listed = table.metadata().metadata_log().to_vec();
    loop {
        listed.retain(|version| seen.insert(&version.metadata_file));
        listed.sort_by_key(|version| version.timestamp_ms);
        let mut next = None;
        for version in &listed {
            // Catalogs delete old versions. Those before one that can't be read stay unknown, and
            // count as versions of others.
            if let Ok(Some(metadata)) = read_metadata(table, &version.metadata_file).await {
                next = Some(metadata);
                break;
            }
        }
        found.append(&mut listed);
        match next {
            Some(metadata) => listed = metadata.metadata_log().to_vec(),
            None => return found,
        }
    }
}

impl Maintenance {
    /// Adds what the metadata files of others among `candidates` need, and returns their number.
    /// Those in `earlier` don't count, or files that an expiry left when it stopped halfway would
    /// stay for good.
    pub async fn add_files_of_others(
        &self,
        table: &Table,
        earlier: &[MetadataLog],
        candidates: Vec<String>,
        files: &mut FileSet,
    ) -> Result<usize> {
        let mut own = FileSet::default();
        own.insert(table.metadata_location_result()?);
        for version in earlier {
            own.insert(&version.metadata_file);
        }
        let candidates = candidates.into_iter().filter(|path| !own.contains(path));
        let mut candidates = stream::iter(candidates)
            .map(|path| {
                async move {
                    let metadata = read_metadata(table, &path).await;
                    (path, metadata)
                }
                .boxed()
            })
            .buffer_unordered(CONCURRENCY);
        let mut missing = Vec::new();
        let mut count = 0;
        while let Some((path, metadata)) = candidates.next().await {
            let Some(metadata) = metadata? else {
                missing.push(path);
                continue;
            };
            // A version of the table that was committed elsewhere, maybe without a new snapshot. A
            // failed commit deletes the files of its snapshot, and nobody can read such a version.
            let is_failed = metadata.uuid() == table.metadata().uuid()
                && lacks_its_snapshot(table, &metadata).await?;
            if !is_failed {
                self.add_other(table, &path, metadata, files).await?;
                count += 1;
            }
        }
        // Catalogs delete old versions. A newer one that isn't among the candidates took its place.
        match missing.iter().find(|path| !files.contains(path)) {
            Some(path) => Err(vanished(path)),
            None => Ok(count),
        }
    }

    /// Adds the files of snapshots that were the latest of a branch or tag at `cutoff`, also if they
    /// were expired since then: queries that started later may still read them. Those that got a
    /// branch or tag after `cutoff` and lost it again are not found.
    pub async fn add_files_at(
        &self,
        table: &Table,
        earlier: &[MetadataLog],
        cutoff: i64,
        files: &mut FileSet,
    ) -> Result<()> {
        if table.metadata().last_updated_ms() <= cutoff {
            return Ok(());
        }
        let mut earlier = earlier.to_vec();
        earlier.sort_by_key(|version| version.timestamp_ms);
        let current = earlier.partition_point(|version| version.timestamp_ms <= cutoff);
        // The next one if the catalog deleted it.
        for version in &earlier[current.saturating_sub(1)..] {
            let path = &version.metadata_file;
            let Some(metadata) = read_metadata(table, path).await? else {
                continue;
            };
            let heads = heads(&metadata)?;
            statistics_of(&metadata, &heads).for_each(|path| {
                files.insert(path);
            });
            let snapshots = heads.iter().filter_map(|id| metadata.snapshot_by_id(*id));
            let snapshots = snapshots.cloned().collect();
            let version = self.with_metadata(table, path, metadata)?;
            return Snapshots::that_may_lack_files(&version)
                .add_files(snapshots, files)
                .await;
        }
        Ok(())
    }

    pub fn with_metadata(
        &self,
        table: &Table,
        path: &str,
        metadata: TableMetadata,
    ) -> Result<Table> {
        Table::builder()
            .file_io(table.file_io().clone())
            .metadata_location(path)
            .metadata(metadata)
            .identifier(self.ident.clone())
            .runtime(self.runtime.clone())
            .build()
    }

    async fn add_other(
        &self,
        table: &Table,
        path: &str,
        metadata: TableMetadata,
        files: &mut FileSet,
    ) -> Result<()> {
        files.insert(path);
        metadata_files(&metadata).for_each(|path| {
            files.insert(path);
        });
        let other = self.with_metadata(table, path, metadata)?;
        Snapshots::that_may_lack_files(&other)
            .add_files(other.metadata().snapshots().cloned().collect(), files)
            .await
    }

    /// The metadata files in the directory that `check_location` asks for. The table can name
    /// another one that its catalog doesn't use.
    pub async fn list_metadata_files(&self, table: &Table) -> Result<Vec<String>> {
        let location = metadata_directory(table.metadata());
        let files = list_files(&self.storage, table.file_io().config(), &location).await?;
        files
            .map_ok(|file| file.path)
            .try_filter(|path| futures::future::ready(is_metadata_file(path)))
            .try_collect()
            .await
    }
}

/// Whether the manifest list of the current snapshot of `version` is gone, or that of its newest
/// one, which a commit to another branch than the main one added.
async fn lacks_its_snapshot(table: &Table, version: &TableMetadata) -> Result<bool> {
    let newest = version
        .snapshots()
        .max_by_key(|snapshot| (snapshot.sequence_number(), snapshot.timestamp_ms()))
        .filter(|newest| {
            let id = newest.snapshot_id();
            table.metadata().snapshot_by_id(id).is_none()
        });
    for snapshot in version.current_snapshot().into_iter().chain(newest) {
        if !table.file_io().exists(snapshot.manifest_list()).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Reads a metadata file in the storage of `table`, if it still exists: catalogs delete old ones.
pub async fn read_metadata(table: &Table, path: &str) -> Result<Option<TableMetadata>> {
    let file_io = table.file_io();
    let error = match TableMetadata::read_from(file_io, path).await {
        Ok(metadata) => return Ok(Some(metadata)),
        Err(e) => e,
    };
    if is_missing(file_io, path).await {
        return Ok(None);
    }
    let message = format!("Unable to read {}, which may need files of the table", path);
    Err(Error::new(error.kind(), message).with_source(error))
}

/// Whether the storage says that the file is gone. If it can't tell, the error of the read counts.
async fn is_missing(file_io: &FileIO, path: &str) -> bool {
    matches!(file_io.exists(path).await, Ok(false))
}

fn vanished(path: &str) -> Error {
    unsafe_to_delete(format!(
        "{} was deleted while the statement ran, so files that another table needs may not be known. Run the statement again",
        path
    ))
}

/// An error for a table whose files can't be told apart from others.
pub fn unsafe_to_delete(message: String) -> Error {
    Error::new(ErrorKind::PreconditionFailed, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::tests::{
        append, maintenance, new_table, table, with_metadata,
    };
    use crate::iceberg::storage::IcebergStorageFactory;
    use iceberg::io::FileIOBuilder;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::{CatalogBuilder, Runtime, TableIdent};
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn names_of_one_file() {
        let mut files = FileSet::default();
        assert!(files.insert("s3://bucket/t//data/a.parquet"));
        for same in [
            "s3a://bucket/t/data/a.parquet",
            "/t/data/a.parquet",
            "file:/t/data/a.parquet",
            "file:///t/data/a.parquet",
            "abfss://fs@account.dfs.core.windows.net/t/data/a.parquet",
        ] {
            assert!(files.contains(same), "{}", same);
            assert!(!files.insert(same), "{}", same);
        }
        for other in [
            "s3://bucket/t/data/b.parquet",
            "s3://bucket/t/dat/aa.parquet",
            "s3://bucket/data/a.parquet",
            "s3://bucket",
        ] {
            assert!(!files.contains(other), "{}", other);
        }
    }

    #[tokio::test]
    async fn metadata_files_that_vanish() {
        let warehouse = (MEMORY_CATALOG_WAREHOUSE.to_string(), "memory:/".to_string());
        let catalog = MemoryCatalogBuilder::default().load("lake", HashMap::from([warehouse]));
        let table = table(&[1], &[(1, 1)]);
        let maintenance = maintenance(Arc::new(catalog.await.unwrap()), &table);
        let find = async |path: &str, known: &str| {
            let mut files = FileSet::default();
            files.insert(known);
            let candidates = vec![path.to_string()];
            let earlier = earlier_versions(&table).await;
            let found = maintenance.add_files_of_others(&table, &earlier, candidates, &mut files);
            found.await.map_err(|e| e.to_string())
        };
        let (other, own) = (
            "file:///t/metadata/2.metadata.json",
            "file:///t/metadata/1.metadata.json",
        );
        let error = find(other, own).await.unwrap_err();
        assert!(error.contains("2.metadata.json was deleted"), "{}", error);
        // Old versions of the table itself are not needed.
        assert_eq!(find(own, "").await, Ok(0));
        assert_eq!(find(other, other).await, Ok(0));
    }

    #[tokio::test]
    async fn versions_of_failed_commits_to_a_branch() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, created) = new_table(directory.path()).await;
        append(catalog.as_ref(), created.identifier(), "1").await;
        let table = catalog.load_table(created.identifier()).await.unwrap();
        let maintenance = maintenance(catalog, &table);
        let current = table.metadata().current_snapshot().unwrap();
        let metadata = serde_json::to_value(table.metadata()).unwrap();
        let find = async |manifest_list: &str| {
            let mut version = metadata.clone();
            let mut snapshot = version["snapshots"][0].clone();
            snapshot["snapshot-id"] = json!(99);
            snapshot["sequence-number"] = json!(current.sequence_number() + 1);
            snapshot["manifest-list"] = json!(manifest_list);
            version["last-sequence-number"] = snapshot["sequence-number"].clone();
            version["snapshots"].as_array_mut().unwrap().push(snapshot);
            version["refs"]["audit"] = json!({ "snapshot-id": 99, "type": "branch" });
            let path = directory.path().join("other.metadata.json");
            std::fs::write(&path, version.to_string()).unwrap();
            let candidates = vec![format!("file://{}", path.display())];
            let mut files = FileSet::default();
            let found = maintenance.add_files_of_others(&table, &[], candidates, &mut files);
            (
                found.await.unwrap(),
                files.contains(current.manifest_list()),
            )
        };
        let gone = format!("file://{}/gone.avro", directory.path().display());
        assert_eq!(find(&gone).await, (0, false));
        // Another catalog made this commit.
        assert_eq!(find(current.manifest_list()).await, (1, true));
    }

    #[tokio::test]
    async fn storage_that_cannot_tell_if_a_file_exists() {
        // Refuses local files, also when asked if one exists.
        let storage = Arc::new(IcebergStorageFactory::new(false, Vec::new(), false));
        let table = Table::builder()
            .file_io(FileIOBuilder::new(storage).build())
            .metadata(table(&[1], &[(1, 1)]).metadata().clone())
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .runtime(Runtime::current())
            .build()
            .unwrap();
        let path = "file:///t/metadata/1.metadata.json";
        assert!(table.file_io().exists(path).await.is_err());
        let error = read_metadata(&table, path).await.unwrap_err().to_string();
        assert!(error.contains("which may need files"), "{}", error);
    }

    #[tokio::test]
    async fn versions_that_led_to_the_current_one() {
        let directory = tempfile::tempdir().unwrap();
        let path = |name: &str| {
            format!(
                "file://{}/{}.metadata.json",
                directory.path().display(),
                name
            )
        };
        let version = |time: i64, previous: &[(i64, &str)]| {
            let table = table(&[1], &[(1, 1)]);
            let mut metadata = serde_json::to_value(table.metadata()).unwrap();
            metadata["last-updated-ms"] = json!(time);
            let log = previous
                .iter()
                .map(|(time, name)| json!({ "timestamp-ms": time, "metadata-file": path(name) }));
            metadata["metadata-log"] = log.collect();
            serde_json::from_value::<TableMetadata>(metadata).unwrap()
        };
        let current = version(6, &[(4, "4"), (5, "5")]);
        for (name, metadata) in [
            ("1", version(1, &[])),
            ("2", version(2, &[(1, "1")])),
            ("3", version(3, &[(2, "2")])),
            // Another catalog went on from the second version.
            ("3b", version(3, &[(1, "1"), (2, "2")])),
            // The fourth one is gone.
            ("5", version(5, &[(3, "3"), (4, "4")])),
        ] {
            let file = path(name).replace("file://", "");
            std::fs::write(file, serde_json::to_string(&metadata).unwrap()).unwrap();
        }
        let current = serde_json::to_string(&current).unwrap();
        let table = with_metadata(&table(&[1], &[(1, 1)]), current);
        let versions = earlier_versions(&table).await.into_iter();
        let mut found: Vec<_> = versions.map(|version| version.metadata_file).collect();
        found.sort();
        assert_eq!(found, ["1", "2", "3", "4", "5"].map(path));
    }

    #[test]
    fn names_of_metadata_files() {
        for name in [
            "00001-a.metadata.json",
            "v3.metadata.json",
            "00001-a.gz.metadata.json",
            "00001-a.metadata.json.gz",
        ] {
            assert!(is_metadata_file(name), "{}", name);
        }
        for name in ["snap-1.avro", "a.json", "a.gz", "metadata.json"] {
            assert!(!is_metadata_file(name), "{}", name);
        }
    }
}
