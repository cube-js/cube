use crate::iceberg::maintenance::{check_metadata_directory, delete_removed_metadata};
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, TableMetadataBuilder, TableMetadataRef};
use iceberg::table::Table;
use iceberg::{MetadataLocation, Result, Runtime, TableCommit, TableCreation};
use std::str::FromStr;
use uuid::Uuid;

/// A change of a table whose new metadata file is written and which the catalog doesn't know yet.
pub struct StagedCommit {
    /// The metadata file that the change is based on, as the catalog knows it.
    base_location: String,
    base_metadata: TableMetadataRef,
    /// A copy of the base under a name that the library can count on from.
    renamed: Option<String>,
    table: Table,
}

impl StagedCommit {
    /// `current` is the table as the catalog has it now.
    pub async fn write(commit: TableCommit, mut current: Table, runtime: Runtime) -> Result<Self> {
        let base_location = current.metadata_location_result()?.to_string();
        // The catalog could name any file, and one that was checked before can have changed.
        check_metadata_directory(current.metadata(), &base_location)?;
        let mut renamed = None;
        if MetadataLocation::from_str(&base_location).is_err() {
            let (metadata, location) = rename_metadata(&current, &base_location).await?;
            current = Table::builder()
                .file_io(current.file_io().clone())
                .metadata_location(location.clone())
                .metadata(metadata)
                .identifier(current.identifier().clone())
                .runtime(runtime)
                .build()?;
            renamed = Some(location);
        }
        let base_metadata = current.metadata_ref();
        let file_io = current.file_io().clone();
        let table = match write_change(commit, current).await {
            Ok(table) => table,
            Err(e) => {
                if let Some(renamed) = &renamed {
                    discard_metadata(&file_io, renamed).await;
                }
                return Err(e);
            }
        };
        Ok(Self {
            base_location,
            base_metadata,
            renamed,
            table,
        })
    }

    pub fn base_location(&self) -> &str {
        &self.base_location
    }

    pub fn location(&self) -> Result<&str> {
        self.table.metadata_location_result()
    }

    pub fn metadata(&self) -> &TableMetadata {
        self.table.metadata()
    }

    /// For a change that the catalog did not take.
    pub async fn discard(self) {
        let location = self.table.metadata_location().map(str::to_string);
        for location in location.iter().chain(&self.renamed) {
            discard_metadata(self.table.file_io(), location).await;
        }
    }

    /// For a change that the catalog took.
    pub async fn finish(self) -> Table {
        let table = self.table;
        delete_removed_metadata(
            table.file_io(),
            &self.base_metadata,
            &self.base_location,
            table.metadata(),
        )
        .await;
        table
    }
}

async fn write_change(commit: TableCommit, current: Table) -> Result<Table> {
    let table = commit.apply(current)?;
    let location = MetadataLocation::from_str(table.metadata_location_result()?)?;
    let metadata = table.metadata();
    metadata.write_to(table.file_io(), &location).await?;
    Ok(table)
}

/// Writes the first metadata file of a table that the catalog doesn't know yet.
pub async fn write_new_metadata(
    file_io: &FileIO,
    creation: TableCreation,
) -> Result<(TableMetadata, String)> {
    let metadata = TableMetadataBuilder::from_table_creation(creation)?
        .build()?
        .metadata;
    let location = MetadataLocation::try_new_with_metadata(&metadata)?;
    metadata.write_to(file_io, &location).await?;
    Ok((metadata, location.to_string()))
}

/// Copies the metadata of a table that was written without a catalog, as `v3.metadata.json`.
/// The library takes the name of the next file from this one, which needs a number and an id.
async fn rename_metadata(table: &Table, location: &str) -> Result<(TableMetadata, String)> {
    let name = location.rsplit('/').next().unwrap_or_default();
    let version = name.trim_start_matches('v');
    let version = version.split(|c: char| !c.is_ascii_digit()).next();
    let version = version.and_then(|v| v.parse::<i32>().ok()).unwrap_or(0);
    let new = MetadataLocation::try_new_with_metadata(table.metadata())?.to_string();
    let new = new.replacen("/00000-", &format!("/{:0>5}-", version), 1);
    let file = MetadataLocation::from_str(&new)?;
    // Lists the original as the version before it, or it would look like one of another catalog.
    let metadata = table.metadata().clone();
    let metadata = metadata.into_builder(Some(location.to_string()));
    let metadata = metadata.build()?.metadata;
    metadata.write_to(table.file_io(), &file).await?;
    Ok((metadata, new))
}

/// Removes a metadata file that no table refers to.
pub async fn discard_metadata(file_io: &FileIO, location: &str) {
    if let Err(e) = file_io.delete(location).await {
        log::warn!("Can't delete unused Iceberg metadata {}: {}", location, e);
    }
}

/// A directory that no table had before: files of a dropped or renamed table with the same name
/// may still be there.
pub fn new_table_location(namespace_location: &str, table: &str) -> String {
    format!(
        "{}/{}-{}",
        namespace_location.trim_end_matches('/'),
        path_part(table),
        Uuid::new_v4().to_simple()
    )
}

/// Names may have characters that object stores and URLs treat in their own ways.
pub fn path_part(name: &str) -> String {
    name.replace(
        |c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_',
        "_",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::Schema;
    use iceberg::{TableIdent, TableRequirement};

    #[tokio::test]
    async fn failed_change_leaves_no_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let file_io = FileIO::new_with_fs();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location(format!("file://{}", dir.path().display()))
            .schema(Schema::builder().build().unwrap())
            .build();
        let (metadata, location) = write_new_metadata(&file_io, creation).await.unwrap();
        // The name that writers without a catalog use.
        let files = dir.path().join("metadata");
        let name = location.rsplit('/').next().unwrap();
        std::fs::rename(files.join(name), files.join("v1.metadata.json")).unwrap();

        let ident = TableIdent::from_strs(["db", "t"]).unwrap();
        let runtime = Runtime::try_current().unwrap();
        let table = Table::builder()
            .file_io(file_io)
            .metadata_location(location.replace(name, "v1.metadata.json"))
            .metadata(metadata)
            .identifier(ident.clone())
            .runtime(runtime.clone())
            .build()
            .unwrap();
        let commit = TableCommit::builder()
            .ident(ident)
            .requirements(vec![TableRequirement::NotExist])
            .updates(vec![])
            .build();
        assert!(StagedCommit::write(commit, table, runtime).await.is_err());

        let left = std::fs::read_dir(files).unwrap();
        let left = left.map(|file| file.unwrap().file_name());
        assert_eq!(left.collect::<Vec<_>>(), ["v1.metadata.json"]);
    }
}
