//! Finds the files that snapshots and metadata files refer to.

use crate::iceberg::maintenance::listing::list_files;
use crate::iceberg::maintenance::{Maintenance, CONCURRENCY};
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::FutureExt;
use iceberg::spec::{Manifest, ManifestFile, SnapshotRef, TableMetadata};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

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
            Err(e) if self.may_lack_files => match self.table.file_io().exists(path).await? {
                true => Err(e),
                false => Ok(None),
            },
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

/// A metadata file with the id of the table to maintain.
struct Version {
    path: String,
    /// The files of the versions before it, as far as it lists them.
    previous: Vec<u128>,
    /// Whether its current snapshot is not one of the table.
    is_unknown: bool,
}

impl Version {
    fn new(path: String, metadata: &TableMetadata, table: &TableMetadata) -> Self {
        let log = metadata.metadata_log().iter();
        let current = metadata.current_snapshot_id();
        Self {
            path,
            previous: log.map(|log| FileSet::key(&log.metadata_file)).collect(),
            is_unknown: current.is_some_and(|id| table.snapshot_by_id(id).is_none()),
        }
    }
}

/// Adds all versions to `own` that led to one which it has. A version lists only some of those
/// before it.
fn add_previous(versions: &[Version], own: &mut FileSet) {
    let by_file: HashMap<_, _> = versions
        .iter()
        .map(|version| (FileSet::key(&version.path), &version.previous))
        .collect();
    let mut found: Vec<_> = own.0.iter().copied().collect();
    while let Some(file) = found.pop() {
        let previous = by_file.get(&file).into_iter().copied().flatten();
        found.extend(previous.filter(|file| own.0.insert(**file)));
    }
}

impl Maintenance {
    /// Adds what the metadata files of others among `candidates` need, and returns their number.
    /// They can be of a table in the same place, of another catalog that has this one too, or of a
    /// commit whose answer was lost.
    pub async fn add_files_of_others(
        &self,
        table: &Table,
        candidates: Vec<String>,
        files: &mut FileSet,
    ) -> Result<usize> {
        let mut own = FileSet::default();
        own.insert(table.metadata_location_result()?);
        metadata_files(table.metadata()).for_each(|path| {
            own.insert(path);
        });
        let mut candidates = stream::iter(candidates)
            .map(|path| {
                async move {
                    let metadata = read_metadata(table, &path).await;
                    (path, metadata)
                }
                .boxed()
            })
            .buffer_unordered(CONCURRENCY);
        let mut versions = Vec::new();
        let mut count = 0;
        while let Some((path, metadata)) = candidates.next().await {
            let metadata = match metadata {
                Err(_) if own.contains(&path) => continue,
                metadata => metadata?,
            };
            let Some(metadata) = metadata else {
                continue;
            };
            if metadata.uuid() == table.metadata().uuid() {
                versions.push(Version::new(path, &metadata, table.metadata()));
            } else {
                self.add_other(table, &path, metadata, files).await?;
                count += 1;
            }
        }

        // Snapshots of earlier versions were expired, but this may have stopped before their files
        // were deleted. The others have commits that this catalog doesn't know.
        add_previous(&versions, &mut own);
        for version in versions {
            if !version.is_unknown || own.contains(&version.path) {
                continue;
            }
            let Some(metadata) = read_metadata(table, &version.path).await? else {
                continue;
            };
            let Some(current) = metadata.current_snapshot() else {
                continue;
            };
            if table.file_io().exists(current.manifest_list()).await? {
                self.add_other(table, &version.path, metadata, files)
                    .await?;
                count += 1;
            }
        }
        Ok(count)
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
        let other = Table::builder()
            .file_io(table.file_io().clone())
            .metadata_location(path)
            .metadata(metadata)
            .identifier(self.ident.clone())
            .runtime(self.runtime.clone())
            .build()?;
        Snapshots::that_may_lack_files(&other)
            .add_files(other.metadata().snapshots().cloned().collect(), files)
            .await
    }

    /// The metadata files in the directory where the table has its own.
    pub async fn list_metadata_files(&self, table: &Table) -> Result<Vec<String>> {
        let location = table.metadata().metadata_location()?;
        let files = list_files(&self.storage, table.file_io().config(), &location).await?;
        files
            .map_ok(|file| file.path)
            .try_filter(|path| futures::future::ready(is_metadata_file(path)))
            .try_collect()
            .await
    }
}

/// Reads a metadata file in the storage of `table`, if it still exists: catalogs delete old ones.
async fn read_metadata(table: &Table, path: &str) -> Result<Option<TableMetadata>> {
    let file_io = table.file_io();
    let error = match TableMetadata::read_from(file_io, path).await {
        Ok(metadata) => return Ok(Some(metadata)),
        Err(e) => e,
    };
    if !file_io.exists(path).await? {
        return Ok(None);
    }
    let message = format!("Unable to read {}, which may need files of the table", path);
    Err(Error::new(error.kind(), message).with_source(error))
}

/// An error for a table whose files can't be told apart from others.
pub fn unsafe_to_delete(message: String) -> Error {
    Error::new(ErrorKind::PreconditionFailed, message)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn earlier_versions() {
        let version = |path: &str, previous: &[&str]| Version {
            path: path.to_string(),
            previous: previous.iter().map(|path| FileSet::key(path)).collect(),
            is_unknown: true,
        };
        let versions = [
            version("/t/1", &[]),
            version("/t/2", &["/t/1"]),
            version("/t/3", &["/t/2"]),
            version("/t/4", &["/t/3"]),
            // Another catalog went on from the second version.
            version("/t/3b", &["/t/2", "/t/1"]),
        ];
        let mut own = FileSet::default();
        own.insert("/t/4");
        add_previous(&versions, &mut own);
        let own = versions.iter().filter(|v| own.contains(&v.path));
        let own: Vec<_> = own.map(|v| v.path.as_str()).collect();
        assert_eq!(own, ["/t/1", "/t/2", "/t/3", "/t/4"]);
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
