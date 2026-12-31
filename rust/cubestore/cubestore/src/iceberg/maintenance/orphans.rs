use crate::iceberg::maintenance::files::{
    earlier_versions, is_metadata_file, metadata_files, unsafe_to_delete, FileSet, Snapshots,
};
use crate::iceberg::maintenance::listing::list_files;
use crate::iceberg::maintenance::options::OrphanOptions;
use crate::iceberg::maintenance::{cutoff, delete_files, is_in_directory, Maintenance, Metrics};
use crate::iceberg::storage::is_exact;
use futures::TryStreamExt;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Result, TableIdent};

/// Where Iceberg writers put files unless the table names another place. Others can put theirs next
/// to these, also after the table was created there.
const DIRECTORIES: &[&str] = &["/data/", "/metadata/"];

/// What names of files that Iceberg writers create end with. Others are not theirs.
const FILE_TYPES: &[&str] = &[".parquet", ".avro", ".orc", ".puffin", ".stats"];

impl Maintenance {
    /// Deletes files in the location of the table that nothing refers to, such as those of writes
    /// that failed.
    pub async fn remove_orphan_files(&self, options: OrphanOptions) -> Result<Metrics> {
        let before = self.load_table().await?;
        check_location(&before)?;
        let cutoff = cutoff(options.retention);
        let mut needed = FileSet::default();
        add_files(&before, &mut needed).await?;

        let location = before.metadata().location();
        let mut listing = list_files(&self.storage, before.file_io().config(), location).await?;
        let mut scanned = 0;
        let mut found = FileSet::default();
        let mut metadata = Vec::new();
        let mut unknown = Vec::new();
        while let Some(file) = listing.try_next().await? {
            scanned += 1;
            if is_metadata_file(&file.path) {
                metadata.push(file.path.clone());
            }
            if needed.contains(&file.path) {
                found.insert(&file.path);
            } else if file.modified_at.is_some_and(|time| time < cutoff)
                && is_iceberg_file(location, &file.path)
            {
                unknown.push(file.path);
            }
        }

        // Has what was committed until the files were listed. What is committed later has newer
        // files only.
        let after = self.reload(&before).await?;
        check_listing(&before, &after, &found, unknown.is_empty())?;
        add_files(&after, &mut needed).await?;
        let earlier = earlier_versions(&after).await;
        self.add_files_at(&after, &earlier, cutoff, &mut needed)
            .await?;
        let others = self
            .add_files_of_others(&after, &earlier, metadata, &mut needed)
            .await?;

        unknown.retain(|path| !needed.contains(path));
        let metrics = vec![
            ("scanned_files_count", scanned),
            ("orphan_files_count", unknown.len()),
            ("other_metadata_files_count", others),
            (
                "deleted_files_count",
                if options.dry_run { 0 } else { unknown.len() },
            ),
        ];
        if !options.dry_run {
            delete_files(after.file_io(), unknown).await?;
        }
        Ok(metrics)
    }
}

/// Adds everything that the table needs. Skips snapshots that `files` has already.
async fn add_files(table: &Table, files: &mut FileSet) -> Result<()> {
    files.insert(table.metadata_location_result()?);
    metadata_files(table.metadata()).for_each(|path| {
        files.insert(path);
    });
    Snapshots::new(table)
        .add_files(table.metadata().snapshots().cloned().collect(), files)
        .await
}

/// A metadata file can name any location, also one with files of others. Only who can write there
/// can have put it in the metadata directory of that location.
pub fn check_location(table: &Table) -> Result<()> {
    let path = table.metadata_location_result()?;
    let directory = metadata_directory(table.metadata());
    if is_in_directory(path, &directory) {
        return Ok(());
    }
    Err(unsafe_to_delete(format!(
        "The metadata file {} is not in {}, so the files in this location may belong to others",
        path, directory
    )))
}

/// Where tables have their metadata unless they name another place.
pub fn metadata_directory(metadata: &TableMetadata) -> String {
    format!("{}/metadata", metadata.location().trim_end_matches('/'))
}

pub fn check_not_replaced(
    before: &TableMetadata,
    after: &TableMetadata,
    ident: &TableIdent,
) -> Result<()> {
    if before.uuid() == after.uuid() && before.location() == after.location() {
        return Ok(());
    }
    Err(unsafe_to_delete(format!(
        "Table {} was replaced while its files were listed. Run the statement again",
        ident
    )))
}

/// Makes sure that the names of listed files are those that the table uses. Otherwise, all files
/// would look like orphans.
fn check_listing(before: &Table, after: &Table, found: &FileSet, is_clean: bool) -> Result<()> {
    let sample = match before.metadata().current_snapshot() {
        Some(snapshot) => {
            let is_kept = after
                .metadata()
                .snapshot_by_id(snapshot.snapshot_id())
                .is_some();
            // Others may have expired it in the meantime.
            is_kept.then_some(snapshot.manifest_list())
        }
        None => before.metadata_location(),
    };
    let location = before.metadata().location();
    // Tables can have their metadata elsewhere.
    let sample = sample.filter(|path| path_inside(location, path).is_some());
    match sample {
        Some(path) if !is_clean && !found.contains(path) => Err(unsafe_to_delete(format!(
            "{} is not among the files listed in {}, so files of the table can't be told from others",
            path, location
        ))),
        _ => Ok(()),
    }
}

/// The path of a file or directory from `location` on, if it's in there.
fn path_inside<'a>(location: &str, path: &'a str) -> Option<&'a str> {
    let inside = path.strip_prefix(location.trim_end_matches('/'))?;
    inside.starts_with('/').then_some(inside)
}

/// Whether the file is where Iceberg writers put theirs and has a name that they give.
fn is_iceberg_file(location: &str, path: &str) -> bool {
    // The storage could list any.
    let Some(inside) = path_inside(location, path) else {
        return false;
    };
    let is_in_place = DIRECTORIES.iter().any(|dir| inside.starts_with(dir));
    // Storage clients take two slashes for one, for example, and would delete another file.
    let is_ambiguous = inside.trim_start_matches('/').contains("//") || !is_exact(path);
    // By convention, other names than those of partitions start like this if they are hidden.
    let is_hidden = inside
        .split('/')
        .any(|part| part.starts_with(['.', '_']) && !part.contains('='));
    let is_known = is_metadata_file(path) || FILE_TYPES.iter().any(|t| path.ends_with(t));
    is_in_place && is_known && !is_ambiguous && !is_hidden
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::options::ExpireOptions;
    use crate::iceberg::maintenance::tests::{append, maintenance, new_table, table};
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn queries_can_finish_that_read_an_expired_tag() {
        read_tag_that_is_removed(false).await;
    }

    #[tokio::test]
    async fn queries_can_finish_that_read_a_tag_that_others_removed() {
        read_tag_that_is_removed(true).await;
    }

    async fn read_tag_that_is_removed(by_others: bool) {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, table) = new_table(directory.path()).await;
        for name in ["1", "2"] {
            append(catalog.as_ref(), table.identifier(), name).await;
        }
        let maintenance = maintenance(catalog.clone(), &table);
        let set_refs = |table: &Table, refs: serde_json::Value| {
            let mut metadata = serde_json::to_value(table.metadata()).unwrap();
            metadata["refs"] = refs;
            let path = table.metadata_location().unwrap().replace("file://", "");
            std::fs::write(path, metadata.to_string()).unwrap();
        };
        // Puts an old tag on the first snapshot, and returns the manifest list of that.
        let add_tag = async || {
            let table = maintenance.load_table().await.unwrap();
            let first = table.metadata().history()[0].snapshot_id;
            let mut refs = serde_json::to_value(table.metadata()).unwrap()["refs"].take();
            refs["old"] = json!({ "snapshot-id": first, "type": "tag", "max-ref-age-ms": 1 });
            set_refs(&table, refs);
            let snapshot = table.metadata().snapshot_by_id(first).unwrap();
            snapshot.manifest_list().replace("file://", "")
        };
        let expire = async |retention| {
            let options = ExpireOptions {
                retention,
                retain_last: None,
            };
            let metrics = maintenance.expire_snapshots(options).await.unwrap();
            let table = maintenance.load_table().await.unwrap();
            assert!(table.metadata().snapshot_for_ref("old").is_none());
            metrics[0].1
        };
        let clean = async |retention| {
            let options = OrphanOptions {
                retention,
                dry_run: false,
            };
            maintenance.remove_orphan_files(options).await.unwrap();
        };

        add_tag().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        // The tag goes also if all snapshots stay.
        assert_eq!(expire(Duration::from_secs(3600)).await, 0);

        let retention = Duration::from_secs(3);
        let manifest_list = add_tag().await;
        tokio::time::sleep(retention + Duration::from_millis(100)).await;
        if by_others {
            append(catalog.as_ref(), table.identifier(), "3").await;
            let table = maintenance.load_table().await.unwrap();
            let mut refs = serde_json::to_value(table.metadata()).unwrap()["refs"].take();
            refs.as_object_mut().unwrap().remove("old").unwrap();
            set_refs(&table, refs);
        }
        assert_eq!(expire(retention).await, 1);
        assert!(std::fs::exists(&manifest_list).unwrap());
        clean(retention).await;
        assert!(std::fs::exists(&manifest_list).unwrap());
        // Queries that started before the tag was gone had this time.
        tokio::time::sleep(Duration::from_millis(5)).await;
        clean(Duration::ZERO).await;
        assert!(!std::fs::exists(&manifest_list).unwrap());
    }

    #[tokio::test]
    async fn the_listing_has_to_have_the_table() {
        let now = table(&[1, 2], &[(1, 1), (2, 2)]);
        let mut found = FileSet::default();
        found.insert("s3://bucket/t/metadata/1.avro");
        let error = check_listing(&now, &now, &found, false).unwrap_err();
        assert!(error.to_string().contains("metadata/2.avro"), "{}", error);
        // Nothing would be deleted.
        check_listing(&now, &now, &found, true).unwrap();
        // Another statement expired it during the listing.
        let later = table(&[3], &[(3, 3)]);
        check_listing(&now, &later, &found, false).unwrap();
        found.insert("s3://bucket/t/metadata/2.avro");
        check_listing(&now, &now, &found, false).unwrap();
    }

    #[tokio::test]
    async fn the_table_was_replaced() {
        let before = table(&[1], &[(1, 1)]);
        let (ident, before) = (before.identifier(), before.metadata());
        let later = table(&[1, 2], &[(1, 1), (2, 2)]);
        check_not_replaced(before, later.metadata(), ident).unwrap();
        let changed = |from: &str, to: &str| {
            let metadata = serde_json::to_string(before).unwrap();
            assert!(metadata.contains(from));
            serde_json::from_str::<TableMetadata>(&metadata.replace(from, to)).unwrap()
        };
        for after in [
            changed("9c12d441-03fe", "00000000-03fe"),
            changed("s3://bucket/t", "s3://bucket/t2"),
        ] {
            let error = check_not_replaced(before, &after, ident).unwrap_err();
            assert!(error.to_string().contains("was replaced"), "{}", error);
        }
    }

    #[tokio::test]
    async fn metadata_in_another_place() {
        let inside = table(&[1], &[(1, 1)]);
        check_location(&inside).unwrap();
        for path in [
            "s3://other/t/metadata/1.metadata.json",
            "s3://bucket/t/1.metadata.json",
            "s3://bucket/t/data/metadata/1.metadata.json",
        ] {
            let table = Table::builder()
                .metadata(inside.metadata_ref())
                .metadata_location(path)
                .identifier(inside.identifier().clone())
                .file_io(inside.file_io().clone())
                .runtime(iceberg::Runtime::current())
                .build()
                .unwrap();
            let error = check_location(&table).unwrap_err();
            assert!(error.to_string().contains("belong to others"), "{}", error);
        }
    }

    #[test]
    fn directories_with_similar_names() {
        for location in ["s3://b/t", "s3://b/t/"] {
            for (path, expected) in [
                ("s3://b/t/metadata", Some("/metadata")),
                ("s3://b/t/metadata/1.avro", Some("/metadata/1.avro")),
                ("s3://b/t-metadata/1.avro", None),
                ("s3://b/t2", None),
                ("s3://b/other/t/1.avro", None),
            ] {
                assert_eq!(path_inside(location, path), expected, "{}", path);
            }
        }
    }

    #[test]
    fn only_iceberg_files() {
        for (path, expected) in [
            ("s3://b/_t/data/1.parquet", true),
            ("s3://b/_t/data/_city=x/1.parquet", true),
            ("s3://b/_t/metadata/1.avro", true),
            ("s3://b/_t/metadata/1.metadata.json", true),
            ("s3://b/_t/metadata/1.puffin", true),
            ("s3://b/_t/data//1.parquet", false),
            ("s3://b/_t/data/_temporary/1.parquet", false),
            ("s3://b/_t/1.parquet", false),
            ("s3://b/_t/day=1/1.parquet", false),
            ("s3://b/_t/database/1.parquet", false),
            ("s3://b/_t/data/.1.parquet", false),
            ("s3://b/_t/metadata/version-hint.text", false),
            ("s3://b/_t/report.csv", false),
            ("s3://b/_t2/data/1.parquet", false),
            ("s3://b/other/data/1.parquet", false),
        ] {
            for location in ["s3://b/_t", "s3://b/_t/"] {
                assert_eq!(is_iceberg_file(location, path), expected, "{}", path);
            }
        }
        // The client for Azure opens another file for some paths.
        let location = "abfss://fs@a.dfs.core.windows.net/t";
        for (file, expected) in [
            ("city=x/1.parquet", true),
            ("city=New York/1.parquet", false),
            ("a?1.parquet", false),
            ("%2e%2e/data/1.parquet", false),
        ] {
            let path = format!("{}/data/{}", location, file);
            assert_eq!(is_iceberg_file(location, &path), expected, "{}", path);
        }
    }
}
