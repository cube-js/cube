use crate::iceberg::maintenance::files::{metadata_files, unsafe_to_delete, FileSet, Snapshots};
use crate::iceberg::maintenance::orphans::check_location;
use crate::iceberg::maintenance::{is_below, try_delete};
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Catalog, Error, Result, TableIdent};

/// Drops a table with its files. Those outside of its location stay: a metadata file can name any
/// file, and whoever wrote it may not have the access that this node has.
pub async fn purge(catalog: &dyn Catalog, ident: &TableIdent) -> Result<()> {
    let table = catalog.load_table(ident).await?;
    check_location(&table).map_err(drop_without_purge)?;
    if !table.metadata().table_properties().gc_enabled()? {
        let message = "Its property gc.enabled is false, so others may need the files";
        return Err(drop_without_purge(unsafe_to_delete(message.to_string())));
    }
    // Before the table is gone, because nobody could find the files again if this fails.
    let files = own_files(&table).await.map_err(drop_without_purge)?;
    catalog.drop_table(ident).await?;
    try_delete(table.file_io(), files).await.map_err(|e| {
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
    let mut seen = FileSet::default();
    let mut found = Vec::new();
    let mut skipped = 0;
    let mut take = |path: &str| match (is_below(path, location), seen.insert(path)) {
        (true, true) => found.push(path.to_string()),
        (false, true) => skipped += 1,
        _ => {}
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

/// Deletes the metadata files that `new` doesn't list anymore, if the table asks for it. Like the
/// function of the library, but only in the location of the table.
pub async fn delete_removed_metadata(file_io: &FileIO, base: &TableMetadata, new: &TableMetadata) {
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
        .filter(|path| !retained.contains(path) && is_below(path, new.location()))
        .cloned()
        .collect();
    // The commit is made already.
    if let Err(e) = try_delete(file_io, removed).await {
        log::warn!("Unable to delete old metadata of an Iceberg table: {}", e);
    }
}
