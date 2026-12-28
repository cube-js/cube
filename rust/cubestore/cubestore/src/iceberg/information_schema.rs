//! `source.information_schema`: the namespaces, tables, views and columns of an Iceberg catalog.
//!
//! It is apart from the `information_schema` of Cube Store, which Cube reads all the time to find
//! its pre-aggregations: that one must neither wait for a catalog nor fail with it.

use crate::iceberg::catalog::OpenedCatalog;
use crate::iceberg::hive_catalog::AnyTable;
use crate::iceberg::hive_tables::Definition;
use crate::iceberg::schema::{is_missing, parse_namespace, NAMESPACE_SEPARATOR};
use crate::iceberg::views::definition_of;
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{SchemaProvider, Session};
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use futures::{stream, FutureExt, StreamExt, TryStreamExt};
use iceberg::spec::{NestedFieldRef, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::{ErrorKind, NamespaceIdent, TableIdent};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::Arc;

pub const INFORMATION_SCHEMA: &str = "information_schema";

/// Requests that one listing sends to the catalog at a time.
const CONCURRENT_REQUESTS: usize = 16;

pub struct InformationSchema {
    source: String,
    catalog: OpenedCatalog,
}

impl InformationSchema {
    pub fn new(source: String, catalog: OpenedCatalog) -> Self {
        Self { source, catalog }
    }
}

impl Debug for InformationSchema {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InformationSchema").finish_non_exhaustive()
    }
}

#[async_trait]
impl SchemaProvider for InformationSchema {
    fn table_names(&self) -> Vec<String> {
        Listing::ALL.iter().map(|l| l.name().to_string()).collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let listing = Listing::ALL.into_iter().find(|l| l.name() == name);
        Ok(listing.map(|listing| {
            Arc::new(ListingTable {
                source: self.source.clone(),
                catalog: self.catalog.clone(),
                listing,
                schema: listing.schema(),
            }) as Arc<dyn TableProvider>
        }))
    }

    fn table_exist(&self, name: &str) -> bool {
        Listing::ALL.iter().any(|l| l.name() == name)
    }
}

#[derive(Clone, Copy, Debug)]
enum Listing {
    Schemata,
    /// With the views, as in the SQL standard.
    Tables,
    Views,
    Columns,
}

impl Listing {
    const ALL: [Self; 4] = [Self::Schemata, Self::Tables, Self::Views, Self::Columns];

    fn name(self) -> &'static str {
        match self {
            Self::Schemata => "schemata",
            Self::Tables => "tables",
            Self::Views => "views",
            Self::Columns => "columns",
        }
    }

    /// Columns have the names they have in the `information_schema` of Cube Store.
    fn schema(self) -> SchemaRef {
        let names: &[&str] = match self {
            Self::Schemata => &["schema_name"],
            Self::Tables => &["table_schema", "table_name", "table_type"],
            Self::Views => &["table_schema", "table_name", "view_definition"],
            Self::Columns => &["table_schema", "table_name", "column_name", "data_type"],
        };
        let field = |name: &&str| Field::new(*name, DataType::Utf8, false);
        Arc::new(Schema::new(names.iter().map(field).collect::<Vec<_>>()))
    }
}

struct ListingTable {
    source: String,
    catalog: OpenedCatalog,
    listing: Listing,
    schema: SchemaRef,
}

impl Debug for ListingTable {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListingTable")
            .field("listing", &self.listing)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for ListingTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = self.rows(filters).await?;
        let columns = (0..self.schema.fields().len())
            .map(|i| {
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r[i]))) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        MemTable::try_new(self.schema.clone(), vec![vec![batch]])?
            .scan(state, projection, &[], limit)
            .await
    }
}

impl ListingTable {
    async fn rows(&self, filters: &[Expr]) -> Result<Vec<Vec<String>>> {
        if let Listing::Schemata = self.listing {
            // Not only what `filters` ask for: catalogs can list a namespace that was never
            // created and exists only as the parent of others.
            let namespaces = self.namespaces().await?;
            return Ok(namespaces.iter().map(|n| vec![name_of(n)]).collect());
        }

        let namespaces = match asked_for(filters, "table_schema") {
            Some(names) => self.existing(names).await?,
            None => self.namespaces().await?,
        };
        let table_names = asked_for(filters, "table_name");
        let is_asked_for =
            |t: &TableIdent| table_names.as_ref().is_none_or(|n| n.contains(t.name()));
        let (mut tables, mut views) = match self.listing {
            Listing::Views => (Vec::new(), self.views(&namespaces).await?),
            _ => self.tables_and_views(&namespaces).await?,
        };
        tables.retain(is_asked_for);
        views.retain(is_asked_for);
        if let Listing::Tables = self.listing {
            // Some catalogs list views as tables too, so the views replace those.
            let mut types = BTreeMap::new();
            types.extend(tables.iter().map(|t| (names_of(t), "BASE TABLE")));
            types.extend(views.iter().map(|v| (names_of(v), "VIEW")));
            let row = |([schema, name], table_type): ([String; 2], &str)| {
                vec![schema, name, table_type.to_string()]
            };
            return Ok(types.into_iter().map(row).collect());
        }

        // Catalogs also list what isn't readable, such as tables of other formats in Glue.
        let tables = tables
            .iter()
            .map(|t| (t.to_string(), self.columns(t).boxed()));
        let views = views
            .iter()
            .map(|v| (v.to_string(), self.view_rows(v).boxed()));
        let requests = tables.chain(views).collect();
        self.gather(requests, |e| !is_outage(e)).await
    }

    async fn tables_and_views(
        &self,
        namespaces: &[NamespaceIdent],
    ) -> Result<(Vec<TableIdent>, Vec<TableIdent>)> {
        let together = self.catalog.views.as_ref().and_then(|views| {
            let requests = namespaces.iter();
            requests
                .map(|n| Some((name_of(n), views.list_with_tables(n)?)))
                .collect::<Option<Vec<_>>>()
        });
        if let Some(requests) = together {
            let listed = self.gather(requests, is_inaccessible).await?;
            let (views, tables): (Vec<_>, Vec<_>) =
                listed.into_iter().partition(|(_, is_view)| *is_view);
            let idents = |listed: Vec<(TableIdent, bool)>| listed.into_iter().map(|l| l.0);
            return Ok((idents(tables).collect(), idents(views).collect()));
        }
        let requests = namespaces
            .iter()
            .map(|n| (name_of(n), self.catalog.catalog.list_tables(n)))
            .collect();
        let tables = self.gather(requests, is_inaccessible).await?;
        Ok((tables, self.views(namespaces).await?))
    }

    /// Views of the namespaces. Catalogs that have none can refuse the request.
    async fn views(&self, namespaces: &[NamespaceIdent]) -> Result<Vec<TableIdent>> {
        let Some(views) = &self.catalog.views else {
            return Ok(Vec::new());
        };
        let list = async |namespace| match views.list_views(namespace).await {
            Err(e) if is_inaccessible(&e) => Ok(Vec::new()),
            listed => listed,
        };
        let requests = namespaces.iter().map(|n| (name_of(n), list(n))).collect();
        self.gather(requests, is_inaccessible).await
    }

    /// Results of requests for namespaces or tables, which come with their names. A failure that
    /// is `skippable` must not hide the results of the others, but if all of them failed, the
    /// source must not pass for an empty one.
    async fn gather<T>(
        &self,
        requests: Vec<(String, impl Future<Output = iceberg::Result<Vec<T>>>)>,
        skippable: fn(&iceberg::Error) -> bool,
    ) -> Result<Vec<T>> {
        let mut results = stream::iter(requests)
            .map(|(name, request)| async { (name, request.await) })
            .buffered(CONCURRENT_REQUESTS);
        let mut gathered = Vec::new();
        let mut any_succeeded = false;
        let mut failure = None;
        while let Some((name, result)) = results.next().await {
            match result {
                Ok(items) => {
                    any_succeeded = true;
                    gathered.extend(items);
                }
                // Dropped since it was listed.
                Err(e) if is_missing(e.kind()) => {}
                Err(e) if !skippable(&e) => return Err(self.error(e)),
                Err(e) => {
                    log::warn!(
                        "Skipping '{}' of Iceberg source '{}' in information_schema: {}",
                        name,
                        self.source,
                        describe(&e)
                    );
                    if !is_unreadable(e.kind()) {
                        failure = Some(e);
                    }
                }
            }
        }
        match failure {
            Some(e) if !any_succeeded => Err(self.error(e)),
            _ => Ok(gathered),
        }
    }

    /// Namespaces that are among `names`, without a look at others.
    async fn existing(&self, names: BTreeSet<String>) -> Result<Vec<NamespaceIdent>> {
        let requests: Vec<_> = names
            .iter()
            .filter(|name| *name != INFORMATION_SCHEMA)
            .filter_map(|name| parse_namespace(name).ok())
            .map(|namespace| async {
                let exists = match self.catalog.catalog.namespace_exists(&namespace).await {
                    // The tables of one that doesn't exist are an empty list.
                    Err(e) if is_unsupported(&e) || is_forbidden(&e) => true,
                    exists => exists.map_err(|e| self.error(e))?,
                };
                Ok::<_, DataFusionError>(exists.then_some(namespace))
            })
            .collect();
        let existing = stream::iter(requests)
            .buffered(CONCURRENT_REQUESTS)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(existing.into_iter().flatten().collect())
    }

    /// Namespaces of all levels, without those that queries can't read because of their names.
    async fn namespaces(&self) -> Result<Vec<NamespaceIdent>> {
        let mut found = Vec::new();
        let top = self.catalog.catalog.list_namespaces(None).await;
        let mut level = top.map_err(|e| self.error(e))?;
        while !level.is_empty() {
            level.retain(is_readable);
            let requests: Vec<_> = level.iter().map(|parent| self.children(parent)).collect();
            let children = stream::iter(requests)
                .buffered(CONCURRENT_REQUESTS)
                .try_collect::<Vec<_>>()
                .await?;
            found.append(&mut level);
            level = children.into_iter().flatten().collect();
        }
        Ok(found)
    }

    /// Catalogs with a single level refuse to list the next one, or ignore the parent.
    async fn children(&self, parent: &NamespaceIdent) -> Result<Vec<NamespaceIdent>> {
        match self.catalog.catalog.list_namespaces(Some(parent)).await {
            Ok(mut children) => {
                children.retain(|child| {
                    child.len() > parent.len() && child.as_ref().starts_with(parent.as_ref())
                });
                Ok(children)
            }
            Err(e) if is_missing(e.kind()) => Ok(Vec::new()),
            Err(e) if is_unsupported(&e) || is_forbidden(&e) => {
                log::debug!(
                    "Iceberg source '{}' doesn't list namespaces in '{}': {}",
                    self.source,
                    name_of(parent),
                    describe(&e)
                );
                Ok(Vec::new())
            }
            Err(e) => Err(self.error(e)),
        }
    }

    async fn columns(&self, ident: &TableIdent) -> iceberg::Result<Vec<Vec<String>>> {
        let table = match &self.catalog.hive {
            Some(hive) => match hive.load_any_table(ident).await? {
                AnyTable::Iceberg(table) => table,
                AnyTable::Other(table) => {
                    return Ok(columns_of(ident, &Definition::try_new(&table)?.schema))
                }
            },
            None => self.catalog.catalog.load_table(ident).await?,
        };
        Ok(columns_of(ident, table.metadata().current_schema()))
    }

    async fn view_rows(&self, ident: &TableIdent) -> iceberg::Result<Vec<Vec<String>>> {
        let view = match &self.catalog.views {
            Some(views) => views.load_view(ident).await?,
            None => None,
        };
        Ok(match (view, self.listing) {
            (None, _) => Vec::new(),
            (Some(view), Listing::Views) => {
                let [namespace, name] = names_of(ident);
                vec![vec![namespace, name, definition_of(&view).to_string()]]
            }
            (Some(view), _) => columns_of(ident, view.current_schema()),
        })
    }

    fn error(&self, error: iceberg::Error) -> DataFusionError {
        DataFusionError::Plan(format!(
            "Unable to list iceberg source '{}': {}",
            self.source,
            describe(&error)
        ))
    }
}

fn names_of(ident: &TableIdent) -> [String; 2] {
    [name_of(ident.namespace()), ident.name().to_string()]
}

fn columns_of(ident: &TableIdent, schema: &IcebergSchema) -> Vec<Vec<String>> {
    let [namespace, name] = names_of(ident);
    let fields = schema.as_struct().fields().iter();
    let row = |field: &NestedFieldRef| {
        let data_type = data_type(&field.field_type);
        vec![
            namespace.clone(),
            name.clone(),
            field.name.clone(),
            data_type,
        ]
    };
    fields.map(row).collect()
}

/// Whether a query that names the namespace as it is listed gets to it.
fn is_readable(namespace: &NamespaceIdent) -> bool {
    let name = name_of(namespace);
    name != INFORMATION_SCHEMA && parse_namespace(&name).is_ok_and(|n| n == *namespace)
}

/// The text of an error, without the response that the REST client adds if it can't parse it: the
/// one for a table can have credentials for its files.
fn describe(error: &iceberg::Error) -> String {
    if !error.message().starts_with("Failed to parse response") {
        return error.to_string();
    }
    match error.source() {
        Some(source) => format!("{}: {}", error.message(), source),
        None => error.message().to_string(),
    }
}

/// Whether the credentials of the source don't give access to what was asked for.
fn is_forbidden(error: &iceberg::Error) -> bool {
    let text = error.to_string();
    // Of REST catalogs, and of Glue
    text.contains("status: 403 ") || text.contains("AccessDeniedException")
}

/// Whether a namespace has tables that queries can't get to: without access, or with a name that
/// the client of the catalog refuses.
fn is_inaccessible(error: &iceberg::Error) -> bool {
    is_forbidden(error) || error.kind() == ErrorKind::FeatureUnsupported
}

/// Whether a table was found, but isn't one that can be read here.
fn is_unreadable(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::DataInvalid | ErrorKind::FeatureUnsupported)
}

/// Whether a request for a table failed for a reason that has nothing to do with the table.
/// Clients don't have error kinds for these, so they are told by the text of the error.
fn is_outage(error: &iceberg::Error) -> bool {
    let text = error.to_string();
    [
        // Statuses of REST catalogs
        "status: 401 ",
        "status: 408 ",
        "status: 419 ",
        "status: 429 ",
        "status: 502 ",
        "status: 503 ",
        "status: 504 ",
        // No response
        "Failed to execute http request",
        "Request to the Iceberg REST catalog failed",
        "Hive Metastore: transport error",
        "Hive Metastore: operation timed out",
        // No sign-in
        "credentials for the iceberg catalog",
        // AWS SDK, for Glue
        "DispatchFailure",
        "TimeoutError",
        "Throttling",
        "ExpiredToken",
        // Object storage
        "RateLimited (",
        "(temporary) at ",
        // Every error after the retries is persistent, also a file that isn't there.
        "Unexpected (persistent) at ",
    ]
    .iter()
    .any(|reason| text.contains(reason))
}

/// Whether a catalog refused a request that it doesn't implement, as opposed to one that failed.
/// The REST client keeps the status of an unexpected response only in the text of the error.
fn is_unsupported(error: &iceberg::Error) -> bool {
    let text = error.to_string();
    let has_status = |status: &str| text.contains(&format!("status: {} ", status));
    error.kind() == ErrorKind::FeatureUnsupported
        || ["400", "405", "406", "422", "501"]
            .into_iter()
            .any(has_status)
}

fn name_of(namespace: &NamespaceIdent) -> String {
    namespace.join(&NAMESPACE_SEPARATOR.to_string())
}

/// The type that a query returns the column with. Types without a counterpart come as text.
fn data_type(field_type: &Type) -> String {
    let Type::Primitive(primitive) = field_type else {
        return "text".to_string();
    };
    let name = match primitive {
        PrimitiveType::Boolean => "boolean",
        PrimitiveType::Int => "int",
        PrimitiveType::Long => "bigint",
        PrimitiveType::Float => "float",
        PrimitiveType::Double => "double",
        PrimitiveType::Decimal { precision, scale } => {
            return format!("decimal({}, {})", precision, scale)
        }
        PrimitiveType::Date => "date",
        PrimitiveType::Timestamp
        | PrimitiveType::Timestamptz
        | PrimitiveType::TimestampNs
        | PrimitiveType::TimestamptzNs => "timestamp",
        PrimitiveType::Fixed(_)
        | PrimitiveType::Binary
        | PrimitiveType::Geometry(_)
        | PrimitiveType::Geography(_) => "bytes",
        PrimitiveType::String
        | PrimitiveType::Uuid
        | PrimitiveType::Time
        | PrimitiveType::Unknown => "text",
    };
    name.to_string()
}

/// Values of `column` outside which no row passes all `filters`. `None` if there may be any.
fn asked_for(filters: &[Expr], column: &str) -> Option<BTreeSet<String>> {
    let sets = filters.iter().filter_map(|filter| values(filter, column));
    sets.reduce(|a, b| &a & &b)
}

fn values(filter: &Expr, column: &str) -> Option<BTreeSet<String>> {
    let is_column = |e: &Expr| matches!(e, Expr::Column(c) if c.name == column);
    let text = |e: &Expr| match e {
        Expr::Literal(value, _) => value.try_as_str().flatten().map(|v| v.to_string()),
        _ => None,
    };
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::Eq if is_column(left) => Some(BTreeSet::from([text(right)?])),
            Operator::Eq if is_column(right) => Some(BTreeSet::from([text(left)?])),
            Operator::And => match (values(left, column), values(right, column)) {
                (Some(a), Some(b)) => Some(&a & &b),
                (a, b) => a.or(b),
            },
            Operator::Or => Some(&values(left, column)? | &values(right, column)?),
            _ => None,
        },
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) if is_column(expr) => list.iter().map(text).collect(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    fn set(values: &[&str]) -> Option<BTreeSet<String>> {
        Some(values.iter().map(|v| v.to_string()).collect())
    }

    #[test]
    fn storage_outages() {
        use opendal::ErrorKind as Kind;
        let is_outage = |source: opendal::Error| {
            let message = "Failure in doing io operation";
            let error = iceberg::Error::new(ErrorKind::Unexpected, message);
            super::is_outage(&error.with_source(source))
        };
        for (kind, expected) in [
            (Kind::Unexpected, true),
            (Kind::RateLimited, true),
            (Kind::NotFound, false),
            (Kind::PermissionDenied, false),
        ] {
            // As the retries leave it
            let error = opendal::Error::new(kind, "failed").with_operation("read");
            assert_eq!(is_outage(error.set_persistent()), expected, "{:?}", kind);
        }
        let error = opendal::Error::new(Kind::Unexpected, "failed").with_operation("read");
        assert!(is_outage(error.set_temporary()));
    }

    #[test]
    fn values_from_filters() {
        let schema = |name: &str| col("table_schema").eq(lit(name));
        let table = |name: &str| col("table_name").eq(lit(name));
        let asked = |filter: Expr| asked_for(&[filter], "table_schema");

        assert_eq!(asked(schema("a")), set(&["a"]));
        assert_eq!(asked(lit("a").eq(col("table_schema"))), set(&["a"]));
        assert_eq!(asked(schema("a").and(table("t"))), set(&["a"]));
        assert_eq!(asked(schema("a").and(schema("b"))), set(&[]));
        let either = schema("a").and(table("t")).or(schema("b").and(table("u")));
        assert_eq!(asked(either), set(&["a", "b"]));
        let list = vec![lit("a"), lit("b")];
        assert_eq!(
            asked(col("table_schema").in_list(list.clone(), false)),
            set(&["a", "b"])
        );

        assert_eq!(asked(schema("a").or(table("t"))), None);
        assert_eq!(asked(col("table_schema").in_list(list, true)), None);
        assert_eq!(asked(col("table_schema").not_eq(lit("a"))), None);
        assert_eq!(asked_for(&[], "table_schema"), None);
        assert_eq!(
            asked_for(&[schema("a"), table("t")], "table_schema"),
            set(&["a"])
        );
    }

    #[test]
    fn credentials_of_a_table_are_not_described() {
        let failure = |message: &str| {
            iceberg::Error::new(ErrorKind::Unexpected, message.to_string())
                .with_context("json", "s3.secret-access-key: hidden")
                .with_source(std::fmt::Error)
        };
        let text = describe(&failure(
            "Failed to parse response from rest catalog server",
        ));
        assert!(text.starts_with("Failed to parse response from rest catalog server: "));
        assert!(!text.contains("hidden"), "{}", text);
        assert!(describe(&failure("Other")).contains("json"));
    }

    #[test]
    fn types() {
        let decimal = PrimitiveType::Decimal {
            precision: 18,
            scale: 4,
        };
        assert_eq!(data_type(&Type::Primitive(decimal)), "decimal(18, 4)");
        // Not a point in time
        assert_eq!(data_type(&Type::Primitive(PrimitiveType::Time)), "text");
    }
}
