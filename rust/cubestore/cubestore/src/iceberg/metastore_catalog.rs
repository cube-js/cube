use crate::iceberg::maintenance::{check_metadata_directory, purge};
use crate::iceberg::own_storage::OWN_STORAGE;
use crate::iceberg::schema::is_missing;
use crate::iceberg::staged_commit::{
    discard_metadata, new_table_location, path_part, write_new_metadata, StagedCommit,
};
use crate::iceberg::views::{no_view, read_metadata, write_metadata, NewView, ViewCatalog};
use crate::metastore::iceberg::{IcebergCatalogError, IcebergCatalogResult, IcebergTable};
use crate::metastore::{IdRow, MetaStore};
use crate::CubeError;
use async_trait::async_trait;
use futures::future::{BoxFuture, FutureExt};
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, ViewMetadata};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime, TableCommit,
    TableCreation, TableIdent,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use tokio::runtime::Handle;

/// Namespace property with the directory of its tables, which other catalogs use too.
const LOCATION_PROPERTY: &str = "location";

/// The built-in catalog. The metastore knows which metadata file of a table is the current one,
/// and everything else about the table is in files.
#[derive(Clone)]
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
    /// The names in a namespace, with whether each is a view.
    async fn list(&self, namespace: &NamespaceIdent) -> Result<Vec<(TableIdent, bool)>> {
        let rows = self
            .meta_store
            .iceberg_tables(self.name.clone(), namespace.as_ref().clone())
            .await;
        let rows = checked(rows, namespace)?.into_iter().map(|row| {
            let row = row.into_row();
            let ident = TableIdent::new(namespace.clone(), row.name().clone());
            (ident, row.is_view())
        });
        Ok(rows.collect())
    }

    async fn list_only(&self, namespace: &NamespaceIdent, views: bool) -> Result<Vec<TableIdent>> {
        let listed = self.list(namespace).await?.into_iter();
        let wanted = listed.filter(|(_, is_view)| *is_view == views);
        Ok(wanted.map(|(ident, _)| ident).collect())
    }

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

    /// The row of a table, or that of a view if `is_view`.
    async fn row(&self, ident: &TableIdent, is_view: bool) -> Result<IcebergTable> {
        let (namespace, name) = (ident.namespace().as_ref().clone(), ident.name().to_string());
        let row = self
            .meta_store
            .iceberg_table(self.name.clone(), namespace, name)
            .await;
        let row = checked(row, ident)?.into_row();
        if row.is_view() != is_view {
            return Err(match is_view {
                true => no_view(ident),
                false => Error::new(ErrorKind::TableNotFound, format!("{} is a view", ident)),
            });
        }
        Ok(row)
    }

    async fn drop_row(&self, ident: &TableIdent) -> Result<()> {
        let (namespace, name) = (ident.namespace().as_ref().clone(), ident.name().to_string());
        let dropped = self
            .meta_store
            .drop_iceberg_table(self.name.clone(), namespace, name)
            .await;
        checked(dropped, ident).map(|_| ())
    }

    /// Makes `new` the metadata file of a table or view, if `base` still is.
    async fn commit(&self, ident: &TableIdent, base: String, new: String) -> Committed {
        // The last step of a query. On its threads, others could stop the upload of the change
        // halfway, and it holds the lock that all uploads of the metastore need.
        let meta_store = self.meta_store.clone();
        let (catalog, ident) = (self.name.clone(), ident.clone());
        let commit = async move {
            let TableIdent { namespace, name } = ident;
            let namespace = namespace.inner();
            meta_store
                .commit_iceberg_table(catalog, namespace, name, base, new)
                .await
        };
        match self.service_runtime.spawn(commit).await {
            Ok(committed) => committed,
            Err(e) => Err(e.into()),
        }
    }

    /// Deletes the files before the metastore row: only the row knows the directory, so a failed
    /// drop can be repeated. Doesn't read the metadata, which can be gone already.
    async fn purge_directory(&self, table: &TableIdent, is_view: bool) -> Result<()> {
        let directory = self.own_directory(table, is_view).await?;
        self.file_io.delete_prefix(&directory).await?;
        if !self.drop_table_in(&directory, table, is_view).await? {
            return Ok(());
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

    /// Drops the table that has its files in `directory`. It was `table`, but another statement can
    /// have renamed, dropped or replaced that one meanwhile. Returns if there was one.
    async fn drop_table_in(
        &self,
        directory: &str,
        table: &TableIdent,
        is_view: bool,
    ) -> Result<bool> {
        let mut table = table.clone();
        loop {
            match self.own_directory(&table, is_view).await {
                Ok(current) if current == directory => match self.drop_row(&table).await {
                    Err(e) if e.kind() == ErrorKind::TableNotFound => {}
                    dropped => return dropped.map(|_| true),
                },
                Err(e) if !is_missing(e.kind()) => return Err(e),
                _ => {}
            }
            match self.renamed_table(directory).await? {
                Some(renamed) => table = renamed,
                None => return Ok(false),
            }
        }
    }

    async fn renamed_table(&self, directory: &str) -> Result<Option<TableIdent>> {
        let prefix = format!("{}/metadata/", directory);
        let namespaces = self.meta_store.iceberg_namespaces(self.name.clone()).await;
        for namespace in namespaces.map_err(metastore_error)? {
            let levels = namespace.get_row().levels().clone();
            let namespace = NamespaceIdent::from_vec(levels.clone())?;
            let tables = self
                .meta_store
                .iceberg_tables(self.name.clone(), levels)
                .await;
            let tables = match checked(tables, &namespace) {
                Err(e) if is_missing(e.kind()) => continue,
                tables => tables?,
            };
            let mut tables = tables.into_iter().map(|table| table.into_row());
            if let Some(table) = tables.find(|t| t.metadata_location().starts_with(&prefix)) {
                return Ok(Some(TableIdent::new(namespace, table.name().clone())));
            }
        }
        Ok(None)
    }

    async fn own_directory(&self, table: &TableIdent, is_view: bool) -> Result<String> {
        let row = self.row(table, is_view).await?;
        let directory = row.metadata_location().rsplit_once("/metadata/");
        // All files there get deleted, so it has to be one that `new_table_location` made.
        let is_own = |directory: &str| {
            let name = directory.rsplit('/').next().unwrap_or_default();
            // Not compared with the name of the table, which can have changed since.
            let id = name.rsplit_once('-').map_or("", |(_, id)| id);
            id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
        };
        match directory {
            Some((directory, _)) if is_own(directory) => Ok(directory.to_string()),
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

/// The metastore has no lost answers. It shows a change also if it couldn't save it for the next main
/// node, so whether the change is there says nothing after this error.
#[derive(Debug)]
struct MetastoreError(String);

impl fmt::Display for MetastoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MetastoreError {}

/// Whether it's misleading to look for the change that failed.
pub fn is_metastore_error(error: &Error) -> bool {
    std::error::Error::source(error).is_some_and(|source| source.is::<MetastoreError>())
}

type Committed = std::result::Result<IcebergCatalogResult<IdRow<IcebergTable>>, CubeError>;

fn metastore_error(error: CubeError) -> Error {
    let message = "The metastore of Cube Store failed";
    Error::new(ErrorKind::Unexpected, message).with_source(MetastoreError(error.message))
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
        self.list_only(namespace, false).await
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
        let location = self.row(table, false).await?.metadata_location().clone();
        let metadata = TableMetadata::read_from(&self.file_io, &location).await?;
        self.table(table.clone(), location, metadata)
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.row(table, false).await?;
        self.drop_row(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        if self.file_io.config().props().contains_key(OWN_STORAGE) {
            return self.purge_directory(table, false).await;
        }
        purge(Arc::new(self.clone()), table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        match self.row(table, false).await {
            Err(e) if is_missing(e.kind()) => Ok(false),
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

        let committed = self.commit(&ident, base_location, location).await;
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

#[async_trait]
impl ViewCatalog for MetastoreCatalog {
    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.list_only(namespace, true).await
    }

    fn list_with_tables<'a>(
        &'a self,
        namespace: &'a NamespaceIdent,
    ) -> Option<BoxFuture<'a, Result<Vec<(TableIdent, bool)>>>> {
        Some(self.list(namespace).boxed())
    }

    async fn load_view(&self, view: &TableIdent) -> Result<Option<ViewMetadata>> {
        match self.row(view, true).await {
            Err(e) if is_missing(e.kind()) => Ok(None),
            row => read_metadata(&self.file_io, row?.metadata_location())
                .await
                .map(Some),
        }
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        match self.row(view, true).await {
            Err(e) if is_missing(e.kind()) => Ok(false),
            row => row.map(|_| true),
        }
    }

    async fn create_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        let parent = self.get_namespace(view.namespace()).await?;
        let metadata = new.create(view, self.new_table_location(&parent, view.name()))?;
        let location = write_metadata(&self.file_io, &metadata, None).await?;
        let created = self
            .meta_store
            .create_iceberg_view(
                self.name.clone(),
                view.namespace().as_ref().clone(),
                view.name().to_string(),
                location.clone(),
            )
            .await;
        if let Ok(Err(_)) = &created {
            discard_metadata(&self.file_io, &location).await;
        }
        checked(created, view).map(|_| ())
    }

    async fn replace_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        let base = self.row(view, true).await?.metadata_location().clone();
        let current = read_metadata(&self.file_io, &base).await?;
        let metadata = new.replace(view, current)?.0;
        // The earlier file stays, because a query can be about to read it.
        let location = write_metadata(&self.file_io, &metadata, Some(&base)).await?;
        let committed = self.commit(view, base, location.clone()).await;
        if let Ok(Err(_)) = &committed {
            discard_metadata(&self.file_io, &location).await;
        }
        checked(committed, view).map(|_| ())
    }

    /// Nothing else is in the directory of a view, also if it isn't in Cube Store's own storage.
    async fn drop_view(&self, view: &TableIdent) -> Result<()> {
        self.purge_directory(view, true).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::own_storage::OwnStorage;
    use crate::iceberg::storage::IcebergStorageFactory;
    use crate::metastore::RocksMetaStore;
    use crate::remotefs::{IcebergAccess, IcebergLocation};
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A replaced main node shows such a change as made, but the next one may not know it.
    #[tokio::test]
    async fn changes_that_may_be_lost_are_not_looked_up() {
        let name = "iceberg_change_may_be_lost";
        let config = crate::config::Config::test(name);
        let root = tempfile::tempdir().unwrap();
        let start = |node| RocksMetaStore::start_test_node(root.path(), node, &config);
        let catalog = MetastoreCatalog::new(
            "lake".to_string(),
            &format!("file://{}", root.path().join("tables").display()),
            start("old").await.unwrap(),
            FileIOBuilder::new(Arc::new(IcebergStorageFactory::new(true, vec![], false))).build(),
            Runtime::current(),
        );
        let namespace = NamespaceIdent::new("sales".to_string());
        let created = catalog.create_namespace(&namespace, HashMap::new()).await;
        created.unwrap();
        let id = NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long));
        let creation = TableCreation::builder()
            .name("orders".to_string())
            .schema(Schema::builder().with_fields([id.into()]).build().unwrap())
            .build();
        let table = catalog.create_table(&namespace, creation).await.unwrap();

        start("new").await.unwrap();
        let file = iceberg::spec::DataFileBuilder::default()
            .content(iceberg::spec::DataContentType::Data)
            .file_path(format!("{}/data/a.parquet", table.metadata().location()))
            .file_format(iceberg::spec::DataFileFormat::Parquet)
            .partition(iceberg::spec::Struct::empty())
            .partition_spec_id(0)
            .record_count(1)
            .file_size_in_bytes(1)
            .build()
            .unwrap();
        let append = iceberg::spec::Operation::Append;
        let change =
            crate::iceberg::commit::TableChange::new(table.clone(), append).add_data_files([file]);
        let error = change.commit(&catalog).await.unwrap_err();
        assert!(!error.leaves_table_unchanged());
        assert!(error.to_string().contains("has taken over"), "{}", error);

        let set = |key: &str| iceberg::TableUpdate::SetProperties {
            updates: HashMap::from([(key.to_string(), "1".to_string())]),
        };
        let changed =
            crate::iceberg::commit::metadata::commit_metadata(&catalog, table.clone(), |_| {
                Ok(Some(crate::iceberg::commit::metadata::MetadataChange {
                    updates: vec![set("a")],
                    requirements: vec![],
                }))
            });
        let error = changed.await.unwrap_err();
        assert!(error.message.contains("has taken over"), "{}", error);

        let branch = crate::sql::branches::ReferenceStatement::Create {
            kind: crate::sql::branches::ReferenceKind::Branch,
            name: "audit".into(),
            or_replace: false,
            if_not_exists: false,
            retention: Vec::new(),
            from: None,
        };
        let ident = table.identifier();
        let created = crate::iceberg::branches::change_reference(&catalog, ident, &branch).await;
        let error = created.unwrap_err();
        assert!(error.to_string().contains("has taken over"), "{}", error);

        let new_ident = TableIdent::new(namespace, "renamed".to_string());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let renamed = crate::iceberg::alter::rename_table(&catalog, &table, &new_ident, deadline);
        let error = renamed.await.unwrap_err();
        assert!(error.message.contains("has taken over"), "{}", error);
        assert!(catalog.table_exists(&new_ident).await.unwrap());
    }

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
                access: IcebergAccess::Properties(HashMap::new()),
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

        // A table that is renamed while its files are deleted is dropped under its new name.
        let creation = TableCreation::builder()
            .name(ident.name().to_string())
            .schema(Schema::builder().build().unwrap())
            .build();
        catalog
            .create_table(ident.namespace(), creation)
            .await
            .unwrap();
        let directory = catalog.own_directory(ident, false).await.unwrap();
        let archive = NamespaceIdent::new("archive".to_string());
        let created = catalog.create_namespace(&archive, HashMap::new()).await;
        created.unwrap();
        let renamed = TableIdent::new(archive, "u".to_string());
        catalog.rename_table(ident, &renamed).await.unwrap();
        assert!(catalog
            .drop_table_in(&directory, ident, false)
            .await
            .unwrap());
        assert!(!catalog.table_exists(&renamed).await.unwrap());
        assert!(!catalog
            .drop_table_in(&directory, ident, false)
            .await
            .unwrap());
        RocksMetaStore::cleanup_test_metastore("iceberg_failed_purge");
    }
}
