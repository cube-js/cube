use crate::iceberg::maintenance::files::{
    is_metadata_file, metadata_files, unsafe_to_delete, FileSet, Snapshots,
};
use crate::iceberg::maintenance::listing::list_files;
use crate::iceberg::maintenance::options::OrphanOptions;
use crate::iceberg::maintenance::{delete_files, Maintenance, Metrics};
use chrono::Utc;
use futures::TryStreamExt;
use iceberg::table::Table;
use iceberg::Result;

/// What names of files that Iceberg writers create end with. Others are not theirs.
const FILE_TYPES: &[&str] = &[".parquet", ".avro", ".orc", ".puffin", ".stats"];

impl Maintenance {
    /// Deletes files in the location of the table that nothing refers to, such as those of writes
    /// that failed.
    pub async fn remove_orphan_files(&self, options: OrphanOptions) -> Result<Metrics> {
        let before = self.load_table().await?;
        let cutoff = Utc::now()
            .timestamp_millis()
            .saturating_sub(options.retention.as_millis() as i64);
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
        if after.metadata().uuid() != before.metadata().uuid()
            || after.metadata().location() != location
        {
            return Err(unsafe_to_delete(format!(
                "Table {} was replaced while its files were listed. Run the statement again",
                self.ident
            )));
        }
        if !after.metadata().metadata_location()?.starts_with(location) {
            metadata.extend(self.list_metadata_files(&after).await?);
        }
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
    let sample = sample.filter(|path| path.starts_with(location));
    match sample {
        Some(path) if !is_clean && !found.contains(path) => Err(unsafe_to_delete(format!(
            "{} is not among the files listed in {}, so files of the table can't be told from others",
            path, location
        ))),
        _ => Ok(()),
    }
}

fn is_iceberg_file(location: &str, path: &str) -> bool {
    let inside = path
        .strip_prefix(location.trim_end_matches('/'))
        .unwrap_or(path);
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
