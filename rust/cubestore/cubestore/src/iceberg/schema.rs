use crate::iceberg::information_schema::{InformationSchema, INFORMATION_SCHEMA};
use crate::iceberg::metadata_tables::{MetadataTable, MetadataTableKind};
use crate::iceberg::table::IcebergTable;
use crate::CubeError;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result};
use iceberg::inspect::MetadataTableType;
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableIdent};
use iceberg_datafusion::metadata::IcebergMetadataTableProvider;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Separates the levels of a namespace: `lake."sales.eu".orders`.
pub const NAMESPACE_SEPARATOR: char = '.';

/// Shows an Iceberg catalog to the planner of one query.
pub struct QueryCatalog {
    source: String,
    source_key: Arc<[u8]>,
    catalog: Arc<dyn Catalog>,
    /// Tables this query has loaded. Keeps all references to a table on one snapshot.
    tables: Arc<Mutex<HashMap<TableIdent, Table>>>,
}

impl QueryCatalog {
    /// `source_key` changes with the settings of the source.
    pub fn new(source: String, source_key: Arc<[u8]>, catalog: Arc<dyn Catalog>) -> Self {
        Self {
            source,
            source_key,
            catalog,
            tables: Arc::new(Mutex::new(HashMap::new())),
        }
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
            source: self.source.clone(),
            source_key: self.source_key.clone(),
            namespace: parse_namespace(name).ok()?,
            catalog: self.catalog.clone(),
            tables: self.tables.clone(),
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
    source: String,
    source_key: Arc<[u8]>,
    namespace: NamespaceIdent,
    catalog: Arc<dyn Catalog>,
    tables: Arc<Mutex<HashMap<TableIdent, Table>>>,
}

impl QueryNamespace {
    async fn load(&self, name: &str) -> Result<Option<Table>> {
        let ident = TableIdent::new(self.namespace.clone(), name.to_string());
        let mut tables = self.tables.lock().await;
        if let Some(table) = tables.get(&ident) {
            return Ok(Some(table.clone()));
        }
        match self.catalog.load_table(&ident).await {
            Ok(table) => {
                tables.insert(ident, table.clone());
                Ok(Some(table))
            }
            Err(e) if is_missing(e.kind()) => Ok(None),
            Err(e) => Err(DataFusionError::Plan(format!(
                "Unable to load iceberg table '{}' from source '{}': {}",
                ident, self.source, e
            ))),
        }
    }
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
        if let Some((name, metadata)) = parse_metadata_table(name) {
            let Some(table) = self.load(name).await? else {
                return Ok(None);
            };
            return Ok(Some(match metadata {
                AnyMetadataTable::Library(metadata) => {
                    Arc::new(IcebergMetadataTableProvider::try_new(table, metadata)?)
                }
                AnyMetadataTable::Own(kind) => Arc::new(MetadataTable::try_new(kind, table)?),
            }));
        }
        Ok(match self.load(name).await? {
            Some(table) => {
                let table = IcebergTable::try_new(self.catalog.clone(), table)?;
                Some(Arc::new(table.with_source(self.source_key.clone())))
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
