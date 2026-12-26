use crate::iceberg::maintenance::files::{
    is_metadata_file, metadata_files, unsafe_to_delete, FileSet, Snapshots,
};
use crate::iceberg::maintenance::listing::list_files;
use crate::iceberg::maintenance::options::OrphanOptions;
use crate::iceberg::maintenance::{cutoff, delete_files, is_in_directory, Maintenance, Metrics};
use futures::TryStreamExt;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Result, TableIdent};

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
        let after = self.load_table().await?;
        check_not_replaced(before.metadata(), after.metadata(), &self.ident)?;
        check_location(&after)?;
        check_listing(&before, &after, &found, unknown.is_empty())?;
        add_files(&after, &mut needed).await?;
        let others = self
            .add_files_of_others(&after, metadata, &mut needed)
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
    let location = table.metadata().location().trim_end_matches('/');
    if is_in_directory(path, &format!("{}/metadata", location)) {
        return Ok(());
    }
    Err(unsafe_to_delete(format!(
        "The metadata file {} is not in {}/metadata, so the files in this location may belong to others",
        path, location
    )))
}

fn check_not_replaced(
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

fn is_iceberg_file(location: &str, path: &str) -> bool {
    let inside = path_inside(location, path).unwrap_or(path);
    // Storage clients take two slashes for one, and would delete another file.
    let is_ambiguous = inside.trim_start_matches('/').contains("//");
    // By convention, other names than those of partitions start like this if they are hidden.
    let is_hidden = inside
        .split('/')
        .any(|part| part.starts_with(['.', '_']) && !part.contains('='));
    let is_known = is_metadata_file(path) || FILE_TYPES.iter().any(|t| path.ends_with(t));
    is_known && !is_ambiguous && !is_hidden
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::tests::table;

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
            ("s3://b/_t/_temporary/1.parquet", false),
            ("s3://b/_t/data/.1.parquet", false),
            ("s3://b/_t/metadata/version-hint.text", false),
            ("s3://b/_t/report.csv", false),
        ] {
            for location in ["s3://b/_t", "s3://b/_t/"] {
                assert_eq!(is_iceberg_file(location, path), expected, "{}", path);
            }
        }
    }
}
