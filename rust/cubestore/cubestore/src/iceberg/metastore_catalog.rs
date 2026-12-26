use crate::iceberg::maintenance::check_metadata_directory;
use crate::metastore::iceberg::{IcebergCatalogError, IcebergCatalogResult};
use crate::metastore::MetaStore;
use crate::CubeError;
use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    delete_removed_metadata_files, drop_table_data, Catalog, Error, ErrorKind, MetadataLocation,
    Namespace, NamespaceIdent, Result, Runtime, TableCommit, TableCreation, TableIdent,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use tokio::runtime::Handle;
use uuid::Uuid;

/// Namespace property with the directory of its tables, which other catalogs use too.
const LOCATION_PROPERTY: &str = "location";

/// The built-in catalog. The metastore knows which metadata file of a table is the current one,
/// and everything else about the table is in files.
pub struct MetastoreCatalog {
    name: String,
    warehouse: String,
    meta_store: Arc<dyn MetaStore>,
    file_io: FileIO,
    runtime: Runtime,
    /// Threads that opened the catalog, which are not those of queries.
    service_runtime: Handle,
}

impl fmt::Debug for MetastoreCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetastoreCatalog")
            .field("name", &self.name)
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

impl MetastoreCatalog {
    pub fn new(
        name: String,
        warehouse: &str,
        meta_store: Arc<dyn MetaStore>,
        file_io: FileIO,
        runtime: Runtime,
    ) -> Self {
        Self {
            name,
            warehouse: warehouse.trim_end_matches('/').to_string(),
            meta_store,
            file_io,
            runtime,
            service_runtime: Handle::current(),
        }
    }

    fn table(
        &self,
        ident: TableIdent,
        metadata_location: String,
        metadata: TableMetadata,
    ) -> Result<Table> {
        Table::builder()
            .file_io(self.file_io.clone())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .identifier(ident)
            .runtime(self.runtime.clone())
            .build()
    }

    /// A directory that no table had before: files of a dropped or renamed table with the same
    /// name may still be there.
    fn new_table_location(&self, namespace: &Namespace, table: &str) -> String {
        let base = match namespace.properties().get(LOCATION_PROPERTY) {
            Some(location) => location.trim_end_matches('/').to_string(),
            None => {
                let levels = namespace.name().iter().map(|level| path_part(level));
                std::iter::once(self.warehouse.clone())
                    .chain(levels)
                    .collect::<Vec<_>>()
                    .join("/")
            }
        };
        format!(
            "{}/{}-{}",
            base,
            path_part(table),
            Uuid::new_v4().to_simple()
        )
    }

    /// Copies the metadata of a table that was written without a catalog, as `v3.metadata.json`.
    /// The library takes the name of the next file from this one, which needs a number and an id.
    async fn rename_metadata(&self, table: Table, location: &str) -> Result<Table> {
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
        metadata.write_to(&self.file_io, &file).await?;
        self.table(table.identifier().clone(), new, metadata)
    }

    /// Removes a metadata file that no table refers to.
    async fn discard(&self, metadata_location: &str) {
        if let Err(e) = self.file_io.delete(metadata_location).await {
            log::warn!(
                "Can't delete unused Iceberg metadata {}: {}",
                metadata_location,
                e
            );
        }
    }
}

/// Names may have characters that object stores and URLs treat in their own ways.
fn path_part(name: &str) -> String {
    name.replace(
        |c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_',
        "_",
    )
}

fn metastore_error(error: CubeError) -> Error {
    Error::new(ErrorKind::Unexpected, error.message)
}

fn checked<T>(
    result: std::result::Result<IcebergCatalogResult<T>, CubeError>,
    name: impl fmt::Display,
) -> Result<T> {
    result.map_err(metastore_error)?.map_err(|e| {
        let kind = match e {
            IcebergCatalogError::NamespaceNotFound => ErrorKind::NamespaceNotFound,
            IcebergCatalogError::NamespaceExists => ErrorKind::NamespaceAlreadyExists,
            IcebergCatalogError::NamespaceNotEmpty => ErrorKind::PreconditionFailed,
            IcebergCatalogError::TableNotFound => ErrorKind::TableNotFound,
            IcebergCatalogError::TableExists => ErrorKind::TableAlreadyExists,
            IcebergCatalogError::CommitConflict => ErrorKind::CatalogCommitConflicts,
        };
        Error::new(kind, format!("{}: {}", e, name))
            .with_retryable(e == IcebergCatalogError::CommitConflict)
    })
}

fn sorted(properties: HashMap<String, String>) -> BTreeMap<String, String> {
    properties.into_iter().collect()
}

#[async_trait]
impl Catalog for MetastoreCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        let levels = parent.map_or(&[][..], |parent| parent.as_ref().as_slice());
        let namespaces = self.meta_store.iceberg_namespaces(self.name.clone()).await;
        // A namespace can exist without the ones above it, which are listed all the same.
        let children = namespaces
            .map_err(metastore_error)?
            .iter()
            .map(|row| row.get_row().levels())
            .filter(|other| other.len() > levels.len() && other.starts_with(levels))
            .map(|other| other[..=levels.len()].to_vec())
            .collect::<BTreeSet<_>>();
        if let Some(parent) = parent.filter(|_| children.is_empty()) {
            self.get_namespace(parent).await?;
        }
        children.into_iter().map(NamespaceIdent::from_vec).collect()
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let created = self
            .meta_store
            .create_iceberg_namespace(
                self.name.clone(),
                namespace.as_ref().clone(),
                sorted(properties.clone()),
            )
            .await;
        checked(created, namespace)?;
        Ok(Namespace::with_properties(namespace.clone(), properties))
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let row = self
            .meta_store
            .iceberg_namespace(self.name.clone(), namespace.as_ref().clone())
            .await;
        let properties = checked(row, namespace)?.into_row().properties().clone();
        Ok(Namespace::with_properties(
            namespace.clone(),
            properties.into_iter().collect(),
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        match self.get_namespace(namespace).await {
            Err(e) if e.kind() == ErrorKind::NamespaceNotFound => Ok(false),
            found => found.map(|_| true),
        }
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let updated = self
            .meta_store
            .update_iceberg_namespace(
                self.name.clone(),
                namespace.as_ref().clone(),
                sorted(properties),
            )
            .await;
        checked(updated, namespace).map(|_| ())
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        let dropped = self
            .meta_store
            .drop_iceberg_namespace(self.name.clone(), namespace.as_ref().clone())
            .await;
        checked(dropped, namespace).map(|_| ())
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let tables = self
            .meta_store
            .iceberg_tables(self.name.clone(), namespace.as_ref().clone())
            .await;
        Ok(checked(tables, namespace)?
            .into_iter()
            .map(|row| TableIdent::new(namespace.clone(), row.into_row().name().clone()))
            .collect())
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        let parent = self.get_namespace(namespace).await?;
        // Known before the file is written in most cases. The metastore checks it again.
        if self.table_exists(&ident).await? {
            return checked(Ok(Err(IcebergCatalogError::TableExists)), &ident);
        }
        if creation.location.is_none() {
            creation.location = Some(self.new_table_location(&parent, &creation.name));
        }
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?;
        metadata.write_to(&self.file_io, &metadata_location).await?;

        let metadata_location = metadata_location.to_string();
        let created = self
            .meta_store
            .create_iceberg_table(
                self.name.clone(),
                namespace.as_ref().clone(),
                ident.name().to_string(),
                metadata_location.clone(),
            )
            .await;
        if let Ok(Err(_)) = &created {
            self.discard(&metadata_location).await;
        }
        checked(created, &ident)?;
        self.table(ident, metadata_location, metadata)
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let row = self
            .meta_store
            .iceberg_table(
                self.name.clone(),
                table.namespace().as_ref().clone(),
                table.name().to_string(),
            )
            .await;
        let location = checked(row, table)?.into_row().metadata_location().clone();
        let metadata = TableMetadata::read_from(&self.file_io, &location).await?;
        self.table(table.clone(), location, metadata)
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        let dropped = self
            .meta_store
            .drop_iceberg_table(
                self.name.clone(),
                table.namespace().as_ref().clone(),
                table.name().to_string(),
            )
            .await;
        checked(dropped, table).map(|_| ())
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        let loaded = self.load_table(table).await?;
        self.drop_table(table).await?;
        drop_table_data(&loaded).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        let row = self
            .meta_store
            .iceberg_table(
                self.name.clone(),
                table.namespace().as_ref().clone(),
                table.name().to_string(),
            )
            .await;
        match checked(row, table) {
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
                ) =>
            {
                Ok(false)
            }
            found => found.map(|_| true),
        }
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        let renamed = self
            .meta_store
            .rename_iceberg_table(
                self.name.clone(),
                src.namespace().as_ref().clone(),
                src.name().to_string(),
                dest.namespace().as_ref().clone(),
                dest.name().to_string(),
            )
            .await;
        checked(renamed, format!("{} to {}", src, dest)).map(|_| ())
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        // The metastore takes the same location for a repeated request, not for a table that exists.
        if self.table_exists(table).await? {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Table {} already exists", table),
            ));
        }
        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;
        check_metadata_directory(&metadata, &metadata_location)?;
        let created = self
            .meta_store
            .create_iceberg_table(
                self.name.clone(),
                table.namespace().as_ref().clone(),
                table.name().to_string(),
                metadata_location.clone(),
            )
            .await;
        checked(created, table)?;
        self.table(table.clone(), metadata_location, metadata)
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let mut current = self.load_table(&ident).await?;
        let base_location = current.metadata_location_result()?.to_string();
        // A registered file can have changed since then.
        check_metadata_directory(current.metadata(), &base_location)?;
        let mut renamed = None;
        if MetadataLocation::from_str(&base_location).is_err() {
            current = self.rename_metadata(current, &base_location).await?;
            renamed = Some(current.metadata_location_result()?.to_string());
        }
        let base_metadata = current.metadata_ref();

        let staged = commit.apply(current)?;
        let location = staged.metadata_location_result()?.to_string();
        staged
            .metadata()
            .write_to(staged.file_io(), &MetadataLocation::from_str(&location)?)
            .await?;

        // The last step of a query. On its threads, others could stop the upload of the change
        // halfway, and it holds the lock that all uploads of the metastore need.
        let meta_store = self.meta_store.clone();
        let (catalog, table, new_location) = (self.name.clone(), ident.clone(), location.clone());
        let commit = async move {
            let TableIdent { namespace, name } = table;
            let namespace = namespace.inner();
            meta_store
                .commit_iceberg_table(catalog, namespace, name, base_location, new_location)
                .await
        };
        let committed = match self.service_runtime.spawn(commit).await {
            Ok(committed) => committed,
            Err(e) => Err(e.into()),
        };
        // After any other error the commit may have been made.
        if let Ok(Err(_)) = &committed {
            self.discard(&location).await;
            if let Some(renamed) = renamed {
                self.discard(&renamed).await;
            }
        }
        checked(committed, &ident)?;
        delete_removed_metadata_files(staged.file_io(), &base_metadata, staged.metadata()).await;
        Ok(staged)
    }
}
