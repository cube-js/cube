use crate::iceberg::maintenance::check_metadata_directory;
use crate::iceberg::own_storage::OWN_STORAGE;
use crate::iceberg::staged_commit::{
    discard_metadata, new_table_location, path_part, write_new_metadata, StagedCommit,
};
use crate::metastore::iceberg::{IcebergCatalogError, IcebergCatalogResult};
use crate::metastore::MetaStore;
use crate::CubeError;
use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{
    drop_table_data, Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime,
    TableCommit, TableCreation, TableIdent,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use tokio::runtime::Handle;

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

    /// Deletes the files before the metastore row: only the row knows the directory, so a failed
    /// drop can be repeated. Doesn't read the metadata, which can be gone already.
    async fn purge_own_table(&self, table: &TableIdent) -> Result<()> {
        let directory = self.own_directory(table).await?;
        self.file_io.delete_prefix(&directory).await?;
        // Another statement can have replaced the table meanwhile.
        match self.own_directory(table).await {
            Ok(current) if current == directory => self.drop_table(table).await?,
            Err(e) if e.kind() != ErrorKind::TableNotFound => return Err(e),
            _ => return Ok(()),
        }
        // Files of statements that wrote to the table until it was dropped.
        if let Err(e) = self.file_io.delete_prefix(&directory).await {
            log::warn!(
                "Files written while iceberg table '{}' was dropped can be left in '{}': {}",
                table,
                directory,
                e
            );
        }
        Ok(())
    }

    async fn own_directory(&self, table: &TableIdent) -> Result<String> {
        let namespace = table.namespace().as_ref().clone();
        let row = self
            .meta_store
            .iceberg_table(self.name.clone(), namespace, table.name().to_string())
            .await;
        let row = checked(row, table)?.into_row();
        let directory = row.metadata_location().rsplit_once("/metadata/");
        // All files there get deleted, so it has to be one that `new_table_location` made.
        let is_of_table = |directory: &str| {
            let name = directory.rsplit('/').next().unwrap_or_default();
            name.starts_with(&format!("{}-", path_part(table.name())))
        };
        match directory {
            Some((directory, _)) if is_of_table(directory) => Ok(directory.to_string()),
            _ => Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Unexpected metadata location of table {}", table),
            )),
        }
    }

    fn new_table_location(&self, namespace: &Namespace, table: &str) -> String {
        let base = match namespace.properties().get(LOCATION_PROPERTY) {
            Some(location) => location.clone(),
            None => {
                let levels = namespace.name().iter().map(|level| path_part(level));
                std::iter::once(self.warehouse.clone())
                    .chain(levels)
                    .collect::<Vec<_>>()
                    .join("/")
            }
        };
        new_table_location(&base, table)
    }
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
        let (metadata, metadata_location) = write_new_metadata(&self.file_io, creation).await?;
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
            discard_metadata(&self.file_io, &metadata_location).await;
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
        if self.file_io.config().props().contains_key(OWN_STORAGE) {
            return self.purge_own_table(table).await;
        }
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
        let current = self.load_table(&ident).await?;
        let staged = StagedCommit::write(commit, current, self.runtime.clone()).await?;
        let base_location = staged.base_location().to_string();
        let location = staged.location()?.to_string();

        // The last step of a query. On its threads, others could stop the upload of the change
        // halfway, and it holds the lock that all uploads of the metastore need.
        let meta_store = self.meta_store.clone();
        let (catalog, table, new_location) = (self.name.clone(), ident.clone(), location);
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
        let is_refused = matches!(&committed, Ok(Err(_)));
        if let Err(e) = checked(committed, &ident) {
            if is_refused {
                staged.discard().await;
            }
            return Err(e);
        }
        Ok(staged.finish().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::own_storage::OwnStorage;
    use crate::iceberg::storage::IcebergStorageFactory;
    use crate::metastore::RocksMetaStore;
    use crate::remotefs::IcebergLocation;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn failed_purge_can_be_repeated() {
        let (_, meta_store) = RocksMetaStore::prepare_test_metastore("iceberg_failed_purge");
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let is_down = Arc::new(AtomicBool::new(false));
        let (warehouse, down) = (url.clone(), is_down.clone());
        let own = OwnStorage::with_location(Box::new(move || {
            if down.load(Ordering::SeqCst) {
                return Err(CubeError::internal("storage is down".to_string()));
            }
            Ok(IcebergLocation {
                url: url.clone(),
                properties: HashMap::new(),
            })
        }));
        let factory = IcebergStorageFactory::new(false, vec![], false).with_own_storage(own);
        let file_io = FileIOBuilder::new(Arc::new(factory))
            .with_prop(OWN_STORAGE, "true")
            .build();
        let catalog = MetastoreCatalog::new(
            "cubestore".to_string(),
            &warehouse,
            meta_store,
            file_io,
            Runtime::current(),
        );
        let namespace = NamespaceIdent::new("sales".to_string());
        let created = catalog.create_namespace(&namespace, HashMap::new()).await;
        created.unwrap();
        let id = NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long));
        let schema = Schema::builder().with_fields([id.into()]).build().unwrap();
        let creation = TableCreation::builder()
            .name("orders".to_string())
            .schema(schema)
            .build();
        let table = catalog.create_table(&namespace, creation).await.unwrap();
        let ident = table.identifier();
        let directory = table.metadata().location().trim_start_matches("file://");
        let directory = std::path::Path::new(directory);
        assert!(directory.exists());

        is_down.store(true, Ordering::SeqCst);
        let error = catalog.purge_table(ident).await.unwrap_err();
        assert!(error.to_string().contains("storage is down"), "{}", error);
        assert!(catalog.table_exists(ident).await.unwrap());

        is_down.store(false, Ordering::SeqCst);
        catalog.purge_table(ident).await.unwrap();
        assert!(!catalog.table_exists(ident).await.unwrap());
        assert!(!directory.exists());
        RocksMetaStore::cleanup_test_metastore("iceberg_failed_purge");
    }
}
