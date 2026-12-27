use crate::iceberg::maintenance::{check_metadata_directory, is_earlier_metadata, purge};
use crate::iceberg::staged_commit::new_table_location;
use async_trait::async_trait;
use iceberg::spec::{TableMetadata, TableProperties};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};
use iceberg_catalog_glue::GlueCatalog;
use std::collections::HashMap;
use std::sync::Arc;

/// The library's client of AWS Glue, except that it writes and deletes files only where those of
/// the table belong.
#[derive(Debug, Clone)]
pub struct CubeGlueCatalog {
    pub catalog: Arc<GlueCatalog>,
    pub warehouse: String,
}

fn glue_location(database: Option<&str>, warehouse: &str, table: &TableIdent) -> String {
    let database = match database {
        Some(location) => location.to_string(),
        None => format!(
            "{}/{}.db",
            warehouse.trim_end_matches('/'),
            table.namespace().to_url_string()
        ),
    };
    new_table_location(&database, table.name())
}

/// The library writes the next metadata file next to the current one. After the commit it deletes
/// the old ones that the table lists, wherever they are.
fn check_commit(metadata: &TableMetadata, current: &str) -> Result<()> {
    check_metadata_directory(metadata, current)?;
    let properties = metadata.table_properties();
    // With an invalid value, the library deletes nothing.
    if !matches!(properties.metadata_delete_after_commit_enabled(), Ok(true)) {
        return Ok(());
    }
    // The current file joins the log, and the oldest ones leave it.
    let kept = metadata
        .properties()
        .get(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX)
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT)
        .max(1);
    let log = metadata.metadata_log();
    let removed = (log.len() + 1).saturating_sub(kept);
    let mut old = log.iter().take(removed).map(|v| &v.metadata_file);
    match old.find(|path| !is_earlier_metadata(path, current)) {
        Some(path) => Err(Error::new(
            ErrorKind::PreconditionFailed,
            format!(
                "The table property write.metadata.delete-after-commit.enabled would delete {}, \
                 which is not a metadata file next to {}. Set the property to false with another \
                 engine",
                path, current
            ),
        )),
        None => Ok(()),
    }
}

#[async_trait]
impl Catalog for CubeGlueCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.catalog.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.catalog.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.catalog.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.catalog.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.catalog.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.catalog.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.catalog.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        // The library takes a directory that has just the name of the table, where others can have
        // files already.
        if creation.location.is_none() {
            let parent = self.get_namespace(namespace).await?;
            let database = parent.properties().get("location").map(String::as_str);
            let ident = TableIdent::new(namespace.clone(), creation.name.clone());
            creation.location = Some(glue_location(database, &self.warehouse, &ident));
        }
        self.catalog.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.catalog.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.catalog.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        purge(Arc::new(self.clone()), table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.catalog.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.catalog.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.catalog.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let current = self.load_table(commit.identifier()).await?;
        check_commit(current.metadata(), current.metadata_location_result()?)?;
        self.catalog.update_table(commit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::tests::table;

    #[test]
    fn glue_tables_get_their_own_directory() {
        let table = TableIdent::from_strs(["sales", "orders"]).unwrap();
        for (database, directory) in [
            (None, "s3://b/warehouse/sales.db/orders-"),
            (Some("s3://b/other/"), "s3://b/other/orders-"),
        ] {
            let location = || glue_location(database, "s3://b/warehouse/", &table);
            assert!(location().starts_with(directory), "{}", location());
            assert_ne!(location(), location());
        }
    }

    #[tokio::test]
    async fn commits_stay_in_the_location_of_the_table() {
        let own = "s3://bucket/t/metadata/1.metadata.json";
        let other = "s3://other/t/metadata/1.metadata.json";
        let data = "s3://bucket/t/metadata/1-m0.avro";
        let table = table(&[1], &[(1, 1)]);
        let metadata = |old: &str, properties: &[(&str, &str)]| {
            let properties = properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()));
            let metadata = table.metadata().clone();
            let metadata = metadata.into_builder(Some(old.to_string()));
            let metadata = metadata.set_properties(properties.collect()).unwrap();
            metadata.build().unwrap().metadata
        };
        let delete = ("write.metadata.delete-after-commit.enabled", "true");
        let invalid = ("write.metadata.delete-after-commit.enabled", "maybe");
        let keep_one = ("write.metadata.previous-versions-max", "1");
        let elsewhere = ("write.metadata.path", "s3://other/t/metadata");
        for (old, properties, current, expected) in [
            (own, &[delete, keep_one][..], own, true),
            (own, &[delete, keep_one], other, false),
            (other, &[delete, keep_one], own, false),
            (data, &[delete, keep_one], own, false),
            // The old file stays.
            (other, &[keep_one], own, true),
            (other, &[invalid, keep_one], own, true),
            (other, &[delete], own, true),
            (other, &[delete, keep_one, elsewhere], other, true),
            (own, &[delete, keep_one, elsewhere], other, false),
        ] {
            let result = check_commit(&metadata(old, properties), current);
            assert_eq!(
                result.is_ok(),
                expected,
                "{} {:?} {}",
                old,
                properties,
                current
            );
        }
    }
}
