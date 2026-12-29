//! Plans the views that a query reads before the query itself, so that the planner finds them like
//! tables. Views can be in catalogs that the query doesn't name, and those have to be opened.

use crate::iceberg::grouping_sets::{order_grouping_sets, rewrite_grouping_sets};
use crate::iceberg::schema::{is_metadata_table, parse_namespace, PlannedView, QueryCatalog};
use crate::iceberg::views::limits::check_plan;
use crate::iceberg::views::stored::StoredView;
use crate::iceberg::{
    identifier, query_error, reads_metadata_tables, source_names, IcebergServiceImpl,
    DEFAULT_CATALOG, INFORMATION_SCHEMA,
};
use crate::CubeError;
use datafusion::catalog::{CatalogProviderList, MemoryCatalogProviderList};
use datafusion::datasource::ViewTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::parser::Statement as DFStatement;
use iceberg::spec::ViewMetadata;
use iceberg::TableIdent;
use itertools::Itertools;
use sqlparser::ast::{
    visit_relations, Ident, Insert, ObjectName, ObjectNamePart, Statement, TableObject,
};
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

/// How many views can be between a query and a table.
const MAX_DEPTH: usize = 16;

pub fn is_not_a_table(name: &ObjectName) -> CubeError {
    CubeError::user(format!(
        "'{}' is a view. Only the tables that it reads can be changed.",
        name
    ))
}

pub async fn check_not_view(
    catalog: Option<&QueryCatalog>,
    name: &ObjectName,
    ident: &TableIdent,
) -> Result<(), CubeError> {
    let Some(catalog) = catalog else {
        return Ok(());
    };
    match catalog.find_view(ident).await.map_err(query_error)? {
        Some(_) => Err(is_not_a_table(name)),
        None => Ok(()),
    }
}

/// A query on the way from the statement to the tables.
struct Reading {
    /// `None` for the statement itself.
    view: Option<ReadView>,
    /// The table that the statement inserts into.
    target: Option<ObjectName>,
    /// Names that are still to be looked up.
    relations: Vec<ObjectName>,
    reads_metadata: bool,
    /// The largest height of the views that it reads.
    height: usize,
}

enum Found {
    Other,
    Planned(PlannedView),
    View(QueryCatalog, TableIdent, ViewMetadata),
}

struct ReadView {
    name: ObjectName,
    ident: TableIdent,
    catalog: QueryCatalog,
    stored: StoredView,
    statement: Statement,
}

impl Reading {
    fn of_statement(statement: &Statement) -> Self {
        Self {
            view: None,
            target: target(statement).map(plain),
            relations: relations(statement),
            reads_metadata: reads_metadata_tables(statement),
            height: 0,
        }
    }

    fn of_view(view: ReadView) -> Self {
        let reading = Self::of_statement(&view.statement);
        Self {
            view: Some(view),
            ..reading
        }
    }
}

impl IcebergServiceImpl {
    /// Plans the views in a statement, and the views that those read. Returns whether any of them
    /// needs metadata tables.
    pub(in crate::iceberg) async fn plan_views(
        &self,
        statement: &Statement,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<bool, CubeError> {
        let reading = Reading::of_statement(statement);
        self.plan_all(reading, catalogs, &[]).await
    }

    /// Plans the query of a view that is about to be created with the name.
    pub(super) async fn plan_new_view(
        &self,
        name: &ObjectName,
        stored: StoredView,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<LogicalPlan, CubeError> {
        let mut statement = Statement::Query(stored.query.clone());
        self.open_sources(source_names(&statement)?, catalogs)
            .await?;
        let reading = Reading::of_statement(&statement);
        self.plan_all(reading, catalogs, &[plain(name)]).await?;
        rewrite_grouping_sets(&mut statement)?;
        self.plan_stored(stored, statement, catalogs).await
    }

    /// Goes from the statement to the tables with a list, because every view on the way would take
    /// a part of the stack. `path` are views above the statement.
    async fn plan_all(
        &self,
        statement: Reading,
        catalogs: &Arc<dyn CatalogProviderList>,
        path: &[ObjectName],
    ) -> Result<bool, CubeError> {
        let mut readings = vec![statement];
        loop {
            let depth = readings.len();
            let Some(reading) = readings.last_mut() else {
                return Err(CubeError::internal("No statement to plan".to_string()));
            };
            let next = match reading.relations.pop() {
                Some(name) => {
                    let found = self.find_view(reading, &name, catalogs).await;
                    let found = found.map_err(|e| in_view(reading.view.as_ref(), e))?;
                    match found {
                        Found::Other => None,
                        Found::Planned(planned) => {
                            reading.reads_metadata |= planned.reads_metadata;
                            reading.height = reading.height.max(planned.height);
                            check_height(path.len() + depth - 1 + planned.height, &name)?;
                            None
                        }
                        Found::View(catalog, ident, metadata) => {
                            Some((name, catalog, ident, metadata))
                        }
                    }
                }
                None if depth == 1 => return Ok(reading.reads_metadata),
                None => {
                    let Some(Reading {
                        view: Some(view),
                        reads_metadata,
                        height,
                        ..
                    }) = readings.pop()
                    else {
                        return Err(CubeError::internal("No view to plan".to_string()));
                    };
                    let sql = view.stored.sql.clone();
                    let plan = self
                        .plan_stored(view.stored, view.statement, catalogs)
                        .await;
                    let plan = plan.map_err(|e| in_view_named(&view.name, e))?;
                    let planned = PlannedView {
                        table: Arc::new(ViewTable::new(plan, Some(sql))),
                        reads_metadata,
                        height: height + 1,
                    };
                    view.catalog.add_planned_view(view.ident, planned);
                    if let Some(parent) = readings.last_mut() {
                        parent.reads_metadata |= reads_metadata;
                        parent.height = parent.height.max(height + 1);
                    }
                    None
                }
            };
            let Some((name, catalog, ident, metadata)) = next else {
                continue;
            };
            let above = readings.iter().filter_map(|r| r.view.as_ref());
            let above = above.map(|view| plain(&view.name));
            let above = path.iter().cloned().chain(above).collect_vec();
            check_path(&above, &name)?;
            let reading = self.read_view(&name, catalog, ident, metadata, catalogs);
            let reading = reading.await.map_err(|e| in_view_named(&name, e))?;
            readings.push(reading);
        }
    }

    async fn find_view(
        &self,
        reading: &Reading,
        name: &ObjectName,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<Found, CubeError> {
        let Some((catalog, ident)) = locate(catalogs, name)? else {
            return Ok(Found::Other);
        };
        let catalog = catalog
            .downcast_ref::<QueryCatalog>()
            .ok_or_else(|| CubeError::internal(format!("Unexpected catalog of '{}'", name)))?;
        if let Some(planned) = catalog.planned_view(&ident) {
            if reading.target == Some(plain(name)) {
                return Err(is_not_a_table(name));
            }
            return Ok(Found::Planned(planned));
        }
        // On the threads of queries, because metadata can take long to parse.
        let look = {
            let (catalog, ident) = (catalog.clone(), ident.clone());
            async move { catalog.find_view(&ident).await }
        };
        let look = self.engine().await?.runtime.spawn(look)?;
        let found = look.await?.map_err(query_error)?;
        if found.is_some() && reading.target == Some(plain(name)) {
            return Err(is_not_a_table(name));
        }
        Ok(match found {
            Some(metadata) => Found::View(catalog.clone(), ident, metadata),
            None => Found::Other,
        })
    }

    async fn read_view(
        &self,
        name: &ObjectName,
        catalog: QueryCatalog,
        ident: TableIdent,
        metadata: ViewMetadata,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<Reading, CubeError> {
        let source = identifier(&name.0[0])?;
        let namespace = ident.namespace().clone();
        let name = name.clone();
        // On the threads that have the stack for long queries.
        let read = async move {
            let stored = StoredView::read(&metadata, &source, &namespace)?;
            let mut statement = Statement::Query(stored.query.clone());
            let sources = source_names(&statement)?;
            rewrite_grouping_sets(&mut statement)?;
            let view = ReadView {
                name,
                ident,
                catalog,
                stored,
                statement,
            };
            Ok::<_, CubeError>((Reading::of_view(view), sources))
        };
        let (reading, sources) = self.engine().await?.runtime.spawn(read)?.await??;
        self.open_sources(sources, catalogs).await?;
        Ok(reading)
    }

    /// Views can read tables of sources that the statement doesn't name.
    async fn open_sources(
        &self,
        sources: BTreeSet<String>,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<(), CubeError> {
        for source in sources {
            if catalogs.catalog(&source).is_none() {
                let catalog = self.open_query_catalog(&source).await?;
                catalogs.register_catalog(source, Arc::new(catalog));
            }
        }
        Ok(())
    }

    /// The views that `statement` reads have to be planned already.
    async fn plan_stored(
        &self,
        view: StoredView,
        statement: Statement,
        catalogs: &Arc<dyn CatalogProviderList>,
    ) -> Result<LogicalPlan, CubeError> {
        // Views don't see the inline tables of the query.
        let visible = MemoryCatalogProviderList::new();
        for name in catalogs.catalog_names() {
            if let Some(catalog) = catalogs.catalog(&name).filter(|_| name != DEFAULT_CATALOG) {
                visible.register_catalog(name, catalog);
            }
        }
        let engine = self.engine().await?;
        let state = engine.session(Arc::new(visible), None)?;
        let task = engine.runtime.spawn(async move {
            let statement = DFStatement::Statement(Box::new(statement));
            let plan = state.statement_to_plan(statement).await;
            let plan = plan.map_err(query_error)?;
            check_plan(&plan)?;
            let plan = order_grouping_sets(plan).map_err(query_error)?;
            view.finish(plan, state.config_options())
        })?;
        task.await?
    }
}

/// Checks a view that the last of the views in `above` reads.
fn check_path(above: &[ObjectName], name: &ObjectName) -> Result<(), CubeError> {
    let name = plain(name);
    if above.contains(&name) {
        let path = above.iter().chain([&name]).join("' reads '");
        return Err(CubeError::user(format!(
            "Views read each other: '{}'",
            path
        )));
    }
    check_height(above.len() + 1, &name)
}

fn check_height(height: usize, name: &ObjectName) -> Result<(), CubeError> {
    if height > MAX_DEPTH {
        return Err(CubeError::user(format!(
            "Views can read each other over {} levels, '{}' is on a further one",
            MAX_DEPTH,
            plain(name)
        )));
    }
    Ok(())
}

fn in_view(view: Option<&ReadView>, error: CubeError) -> CubeError {
    match view {
        Some(view) => in_view_named(&view.name, error),
        None => error,
    }
}

fn in_view_named(name: &ObjectName, mut error: CubeError) -> CubeError {
    error.message = format!("View '{}' can't be read. {}", plain(name), error.message);
    error
}

/// Names in the statement that can be those of views.
fn relations(statement: &Statement) -> Vec<ObjectName> {
    let mut names = Vec::new();
    let _ = visit_relations(statement, |name| {
        if name.0.len() == 3 {
            names.push(name.clone());
        }
        ControlFlow::<()>::Continue(())
    });
    names
}

fn target(statement: &Statement) -> Option<&ObjectName> {
    match statement {
        Statement::Insert(Insert {
            table: TableObject::TableName(target),
            ..
        }) => Some(target),
        _ => None,
    }
}

/// The name without the quotes, in which the same name can differ.
pub(super) fn plain(name: &ObjectName) -> ObjectName {
    let parts = name.0.iter().map(|part| match part.as_ident() {
        Some(ident) => ObjectNamePart::Identifier(Ident::new(&ident.value)),
        None => part.clone(),
    });
    ObjectName(parts.collect())
}

type Located = (Arc<dyn datafusion::catalog::CatalogProvider>, TableIdent);

/// `None` for names that no view can have.
fn locate(
    catalogs: &Arc<dyn CatalogProviderList>,
    name: &ObjectName,
) -> Result<Option<Located>, CubeError> {
    let [source, namespace, table] = name.0.as_slice() else {
        return Ok(None);
    };
    let (namespace, table) = (identifier(namespace)?, identifier(table)?);
    if namespace == INFORMATION_SCHEMA || is_metadata_table(&table) {
        return Ok(None);
    }
    let Some(catalog) = catalogs.catalog(&identifier(source)?) else {
        return Ok(None);
    };
    // The planner reports a name that is wrong.
    let Ok(namespace) = parse_namespace(&namespace) else {
        return Ok(None);
    };
    Ok(Some((catalog, TableIdent::new(namespace, table))))
}
