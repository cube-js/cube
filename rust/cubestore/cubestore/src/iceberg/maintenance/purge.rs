use crate::iceberg::maintenance::files::{
    is_metadata_file, metadata_files, unsafe_to_delete, FileSet, Snapshots,
};
use crate::iceberg::maintenance::orphans::check_location;
use crate::iceberg::maintenance::{is_below, is_in_directory, try_delete};
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, Result, TableIdent};
use std::future::Future;
use tracing::Instrument;

/// How often the files of a table that others change are read.
const MAX_ATTEMPTS: usize = 5;

/// Drops a table with its files. Those outside of its location stay: a metadata file can name any
/// file, and whoever wrote it may not have the access that this node has.
pub async fn purge(catalog: &dyn Catalog, ident: &TableIdent) -> Result<()> {
    let (table, files) = files_to_delete(|| catalog.load_table(ident)).await?;
    catalog.drop_table(ident).await?;
    // A task of its own goes on if the statement runs out of time. Nothing else knows the files now.
    let file_io = table.file_io().clone();
    let delete = async move { try_delete(&file_io, files).await };
    let deleted = tokio::spawn(delete.in_current_span()).await;
    let deleted = deleted.unwrap_or_else(|e| {
        Err(Error::new(ErrorKind::Unexpected, "The deletion stopped").with_source(e))
    });
    deleted.map_err(|e| {
        Error::new(
            e.kind(),
            format!(
                "Table {} was dropped, but some of its files in {} could not be deleted",
                ident,
                table.metadata().location()
            ),
        )
        .with_source(e)
    })
}

/// The current table and all files that are its own. They are read before the table is gone, because
/// nobody could find them again if that fails.
async fn files_to_delete<F>(load: impl Fn() -> F) -> Result<(Table, Vec<String>)>
where
    F: Future<Output = Result<Table>> + Send,
{
    let mut table = load().await?;
    for _ in 0..MAX_ATTEMPTS {
        check_purge(&table).map_err(drop_without_purge)?;
        let files = own_files(&table).await.map_err(drop_without_purge)?;
        // Reading them can take long. Others may have replaced or changed the table meanwhile.
        let now = load().await?;
        if now.metadata_location() == table.metadata_location()
            && now.metadata().uuid() == table.metadata().uuid()
        {
            return Ok((table, files));
        }
        table = now;
    }
    Err(Error::new(
        ErrorKind::PreconditionFailed,
        format!(
            "Table {} was not dropped, because others changed it. Run the statement again",
            table.identifier()
        ),
    ))
}

fn check_purge(table: &Table) -> Result<()> {
    check_location(table)?;
    if table.metadata().table_properties().gc_enabled()? {
        return Ok(());
    }
    let message = "Its property gc.enabled is false, so others may need the files";
    Err(unsafe_to_delete(message.to_string()))
}

fn drop_without_purge(error: Error) -> Error {
    let message = format!(
        "Can't delete the files of the table. Drop it without PURGE to keep them. {}",
        error.message()
    );
    Error::new(error.kind(), message).with_source(error)
}

async fn own_files(table: &Table) -> Result<Vec<String>> {
    let metadata = table.metadata();
    let location = metadata.location();
    // The sets ignore the bucket, so a file elsewhere could hide one of the table in a common set.
    let (mut own, mut others) = (FileSet::default(), FileSet::default());
    let mut found = Vec::new();
    let mut skipped = 0;
    let mut take = |path: &str| {
        if !is_below(path, location) {
            skipped += others.insert(path) as usize;
        } else if own.insert(path) {
            found.push(path.to_string());
        }
    };
    // Other engines may have deleted some of the files already.
    let snapshots = Snapshots::that_may_lack_files(table);
    let all = metadata.snapshots().cloned().collect();
    let manifests = snapshots.manifests(all, &mut FileSet::default()).await?;
    snapshots
        .read_manifests(&manifests, |manifest| {
            for entry in manifest.entries() {
                take(entry.file_path());
            }
        })
        .await?;
    manifests.iter().for_each(|m| take(&m.manifest_path));
    metadata.snapshots().for_each(|s| take(s.manifest_list()));
    metadata_files(metadata).for_each(&mut take);
    take(table.metadata_location_result()?);
    if skipped > 0 {
        log::warn!(
            "{} files of the dropped Iceberg table {} are outside of its location and stay",
            skipped,
            table.identifier()
        );
    }
    Ok(found)
}

/// Whether `path` is an earlier metadata file of the table whose current one is `current`. The table
/// can name any location and any files, but only who can write to a directory can have put the
/// current file there.
pub fn is_earlier_metadata(path: &str, current: &str) -> bool {
    let directory = current.rsplit_once('/').map(|(parent, _)| parent);
    is_metadata_file(path) && directory.is_some_and(|directory| is_in_directory(path, directory))
}

/// Deletes the metadata files that `new` doesn't list anymore, if the table asks for it. Like the
/// function of the library, but only next to `base_location`, the metadata file of `base`.
pub async fn delete_removed_metadata(
    file_io: &FileIO,
    base: &TableMetadata,
    base_location: &str,
    new: &TableMetadata,
) {
    if !matches!(
        new.table_properties()
            .metadata_delete_after_commit_enabled(),
        Ok(true)
    ) {
        return;
    }
    let mut retained = FileSet::default();
    for version in new.metadata_log() {
        retained.insert(&version.metadata_file);
    }
    let removed = base.metadata_log().iter().map(|v| &v.metadata_file);
    let removed = removed
        .filter(|path| !retained.contains(path) && is_earlier_metadata(path, base_location))
        .cloned()
        .collect();
    // The commit is made already.
    if let Err(e) = try_delete(file_io, removed).await {
        log::warn!("Unable to delete old metadata of an Iceberg table: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::tests::{new_table, table};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The table after some commits. Its log has a file in another bucket with the path of its own one.
    fn version(commits: usize) -> Table {
        let table = table(&[1], &[(1, 1)]);
        let mut metadata = serde_json::to_value(table.metadata()).unwrap();
        metadata["snapshots"] = serde_json::json!([]);
        metadata["snapshot-log"] = serde_json::json!([]);
        metadata["refs"] = serde_json::json!({});
        metadata
            .as_object_mut()
            .unwrap()
            .remove("current-snapshot-id");
        let old = [
            "s3://other/t/metadata/0.metadata.json",
            "s3://bucket/t/metadata/0.metadata.json",
        ];
        metadata["metadata-log"] = old
            .iter()
            .map(|path| serde_json::json!({ "timestamp-ms": 1, "metadata-file": path }))
            .collect();
        Table::builder()
            .metadata(serde_json::from_value::<TableMetadata>(metadata).unwrap())
            .metadata_location(format!("s3://bucket/t/metadata/{}.metadata.json", commits))
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .runtime(iceberg::Runtime::current())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn files_go_after_a_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, table) = new_table(directory.path()).await;
        let ident = table.identifier();
        let metadata = table.metadata_location_result().unwrap().to_string();
        let exists = || table.file_io().exists(&metadata);
        assert!(exists().await.unwrap());
        let is_dropped = async {
            while catalog.table_exists(ident).await.unwrap() {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            biased;
            _ = purge(catalog.as_ref(), ident) => panic!("The statement deleted the files itself"),
            _ = is_dropped => {}
        }
        assert!(exists().await.unwrap());
        while exists().await.unwrap() {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn purge_of_a_table_that_others_change() {
        for (commits, expected) in [(1, true), (3, true), (100, false)] {
            let loads = AtomicUsize::new(0);
            let load = || {
                let load = loads.fetch_add(1, Ordering::Relaxed) + 1;
                async move { Ok(version(load.min(commits))) }
            };
            match files_to_delete(load).await {
                Ok((_, mut files)) => {
                    assert!(expected);
                    files.sort();
                    let paths =
                        [0, commits].map(|n| format!("s3://bucket/t/metadata/{}.metadata.json", n));
                    assert_eq!(files, paths);
                }
                Err(e) => {
                    assert!(
                        !expected && e.to_string().contains("others changed it"),
                        "{}",
                        e
                    );
                }
            }
        }
    }
}
