use crate::iceberg::catalog::OpenedCatalog;
use crate::iceberg::hive_catalog::AnyTable;
use crate::iceberg::hive_tables::HiveTable;
use crate::iceberg::information_schema::{InformationSchema, INFORMATION_SCHEMA};
use crate::iceberg::metadata_tables::{MetadataTable, MetadataTableKind};
use crate::iceberg::storage::IcebergStorageFactory;
use crate::iceberg::table::IcebergTable;
use crate::CubeError;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::plan_err;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result};
use iceberg::inspect::MetadataTableType;
use iceberg::spec::ViewMetadata;
use iceberg::table::Table;
use iceberg::{ErrorKind, NamespaceIdent, TableIdent};
use iceberg_datafusion::metadata::IcebergMetadataTableProvider;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex as SyncMutex};
use tokio::sync::Mutex;

/// Separates the levels of a namespace: `lake."sales.eu".orders`.
pub const NAMESPACE_SEPARATOR: char = '.';

/// Shows an Iceberg catalog to the planner of one query.
#[derive(Clone)]
pub struct QueryCatalog {
    source: String,
    source_key: Arc<[u8]>,
    catalog: OpenedCatalog,
    storage: Arc<IcebergStorageFactory>,
    /// Tables this query has loaded. Keeps all references to a table on one snapshot.
    tables: Arc<Mutex<HashMap<TableIdent, QueryTable>>>,
    /// Views this query reads. The planner finds them here only.
    planned_views: Arc<SyncMutex<HashMap<TableIdent, PlannedView>>>,
}

#[derive(Clone)]
pub struct PlannedView {
    pub table: Arc<dyn TableProvider>,
    /// Whether the query of the view, or of a view it reads, needs metadata tables.
    pub reads_metadata: bool,
    /// How many views are on the longest way from this one to a table, with this one.
    pub height: usize,
}

#[derive(Clone)]
enum QueryTable {
    Iceberg(Table),
    Hive(HiveTable),
}

impl QueryCatalog {
    /// `source_key` changes with the settings of the source.
    pub fn new(
        source: String,
        source_key: Arc<[u8]>,
        catalog: OpenedCatalog,
        storage: Arc<IcebergStorageFactory>,
    ) -> Self {
        Self {
            source,
            source_key,
            catalog,
            storage,
            tables: Default::default(),
            planned_views: Default::default(),
        }
    }

    pub fn planned_view(&self, view: &TableIdent) -> Option<PlannedView> {
        self.planned_views.lock().unwrap().get(view).cloned()
    }

    pub fn add_planned_view(&self, view: TableIdent, planned: PlannedView) {
        self.planned_views.lock().unwrap().insert(view, planned);
    }

    /// Finds a view. A table with the name comes first, as catalogs can list one as both.
    pub async fn find_view(&self, view: &TableIdent) -> Result<Option<ViewMetadata>> {
        let Some(views) = &self.catalog.views else {
            return Ok(None);
        };
        if self.load_table(view).await?.is_some() {
            return Ok(None);
        }
        views.load_view(view).await.map_err(|e| {
            DataFusionError::Plan(format!(
                "Iceberg table '{}' is not found in source '{}', and looking for a view of that name failed: {}",
                view, self.source, e
            ))
        })
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Option<QueryTable>> {
        let mut tables = self.tables.lock().await;
        if let Some(table) = tables.get(ident) {
            return Ok(Some(table.clone()));
        }
        match self.load_new_table(ident).await {
            Ok(table) => {
                tables.insert(ident.clone(), table.clone());
                Ok(Some(table))
            }
            Err(e) if is_missing(e.kind()) => Ok(None),
            Err(e) => Err(DataFusionError::Plan(format!(
                "Unable to load iceberg table '{}' from source '{}': {}",
                ident, self.source, e
            ))),
        }
    }

    async fn load_new_table(&self, ident: &TableIdent) -> iceberg::Result<QueryTable> {
        let Some(hive) = &self.catalog.hive else {
            let table = self.catalog.catalog.load_table(ident).await?;
            return Ok(QueryTable::Iceberg(table));
        };
        Ok(match hive.load_any_table(ident).await? {
            AnyTable::Iceberg(table) => QueryTable::Iceberg(table),
            AnyTable::Other(table) => QueryTable::Hive(HiveTable::try_new(
                hive.clone(),
                self.storage.clone(),
                &table,
                self.source_key.clone(),
            )?),
        })
    }
}

impl Debug for QueryCatalog {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryCatalog").finish_non_exhaustive()
    }
}

impl CatalogProvider for QueryCatalog {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if name == INFORMATION_SCHEMA {
            return Some(Arc::new(InformationSchema::new(
                self.source.clone(),
                self.catalog.clone(),
            )));
        }
        Some(Arc::new(QueryNamespace {
            namespace: parse_namespace(name).ok()?,
            catalog: self.clone(),
        }))
    }
}

pub fn parse_namespace(name: &str) -> std::result::Result<NamespaceIdent, CubeError> {
    let levels = name.split(NAMESPACE_SEPARATOR).collect::<Vec<_>>();
    if levels.iter().any(|l| l.is_empty()) {
        return Err(CubeError::user(format!(
            "Invalid iceberg namespace '{}'",
            name
        )));
    }
    NamespaceIdent::from_strs(levels).map_err(|e| CubeError::user(e.to_string()))
}

struct QueryNamespace {
    namespace: NamespaceIdent,
    catalog: QueryCatalog,
}

pub fn is_missing(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
    )
}

impl Debug for QueryNamespace {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryNamespace")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

/// Refuses to create anything in a namespace that queries can't read.
pub fn check_not_reserved(namespace: &NamespaceIdent) -> std::result::Result<(), CubeError> {
    if matches!(namespace.as_ref().as_slice(), [name] if name == INFORMATION_SCHEMA) {
        return Err(CubeError::user(format!(
            "The namespace '{}' is reserved for the list of tables",
            INFORMATION_SCHEMA
        )));
    }
    Ok(())
}

pub fn is_metadata_table(name: &str) -> bool {
    parse_metadata_table(name).is_some()
}

/// Splits `orders$snapshots` into the table and the metadata table asked for.
fn parse_metadata_table(name: &str) -> Option<(&str, AnyMetadataTable)> {
    let (table, metadata) = name.rsplit_once('$')?;
    let metadata = match metadata {
        "snapshots" => AnyMetadataTable::Library(MetadataTableType::Snapshots),
        "history" => AnyMetadataTable::Library(MetadataTableType::History),
        name => AnyMetadataTable::Own(MetadataTableKind::parse(name)?),
    };
    Some((table, metadata))
}

/// `orders` for both `orders` and `orders$snapshots`.
pub fn without_metadata_table(name: &str) -> &str {
    parse_metadata_table(name).map_or(name, |(table, _)| table)
}

enum AnyMetadataTable {
    /// The Iceberg library reads it.
    Library(MetadataTableType),
    Own(MetadataTableKind),
}

#[async_trait]
impl SchemaProvider for QueryNamespace {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(
        &self,
        name: &str,
    ) -> std::result::Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let ident = |name: &str| TableIdent::new(self.namespace.clone(), name.to_string());
        if let Some((name, metadata)) = parse_metadata_table(name) {
            let table = match self.catalog.load_table(&ident(name)).await? {
                Some(QueryTable::Iceberg(table)) => table,
                Some(QueryTable::Hive(_)) => {
                    return plan_err!(
                        "'{}.{}' is a Hive table, and only Iceberg tables have metadata tables",
                        self.namespace.join("."),
                        name
                    )
                }
                None => return Ok(None),
            };
            return Ok(Some(match metadata {
                AnyMetadataTable::Library(metadata) => {
                    Arc::new(IcebergMetadataTableProvider::try_new(table, metadata)?)
                }
                AnyMetadataTable::Own(kind) => Arc::new(MetadataTable::try_new(kind, table)?),
            }));
        }
        let ident = ident(name);
        if let Some(view) = self.catalog.planned_view(&ident) {
            return Ok(Some(view.table));
        }
        Ok(match self.catalog.load_table(&ident).await? {
            Some(QueryTable::Hive(table)) => Some(Arc::new(table)),
            Some(QueryTable::Iceberg(table)) => {
                let table = IcebergTable::try_new(self.catalog.catalog.catalog.clone(), table)?;
                Some(Arc::new(table.with_source(self.catalog.source_key.clone())))
            }
            None => None,
        })
    }

    fn table_exist(&self, _name: &str) -> bool {
        // Answering needs the catalog. `table` is the call that reports a missing table.
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(parse_namespace("a.b").unwrap().as_ref(), &["a", "b"]);
        assert!(parse_namespace("a..b").is_err());
        assert!(parse_namespace("").is_err());

        assert_eq!(parse_metadata_table("t$history").map(|(t, _)| t), Some("t"));
        assert!(parse_metadata_table("t$other").is_none());
        assert!(parse_metadata_table("history").is_none());
    }
}
