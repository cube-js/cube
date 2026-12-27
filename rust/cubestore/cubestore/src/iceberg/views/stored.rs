//! Reads the SQL of a view from its metadata.

use crate::iceberg::views::columns::{with_stored_columns, QueryNames};
use crate::iceberg::views::foreign::{read_foreign, Names};
use crate::iceberg::views::types::check_types;
use crate::iceberg::views::{dialect_of, DIALECT};
use crate::sql::parser::parse_view_query;
use crate::CubeError;
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::AnalyzerRule;
use iceberg::spec::{Schema, SchemaRef, ViewMetadata};
use iceberg::NamespaceIdent;
use itertools::Itertools;
use sqlparser::ast::{Query, SelectItem, SetExpr, TableFactor, Visit, Visitor};
use std::ops::ControlFlow;

const SPARK_QUERY_COLUMN_NAMES: &str = "spark.query-column-names";

/// The dialects that are understood, from the best to the worst.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ViewDialect {
    CubeStore,
    Trino,
    Spark,
}

impl ViewDialect {
    const ALL: [Self; 3] = [Self::CubeStore, Self::Trino, Self::Spark];

    pub fn name(self) -> &'static str {
        match self {
            Self::CubeStore => DIALECT,
            Self::Trino => "trino",
            Self::Spark => "spark",
        }
    }
}

/// A view whose tables have full names.
pub struct StoredView {
    pub sql: String,
    pub query: Box<Query>,
    dialect: ViewDialect,
    /// `None` if the view is new and takes the columns of the query.
    columns: Option<SchemaRef>,
    /// What the query calls the columns, if they come from `*`.
    names: Option<QueryNames>,
}

impl StoredView {
    /// `source` and `namespace` are those of the view.
    pub fn read(
        metadata: &ViewMetadata,
        source: &str,
        namespace: &NamespaceIdent,
    ) -> Result<Self, CubeError> {
        let version = metadata.current_version();
        let Some((dialect, sql)) = readable(metadata) else {
            let representations = version.representations().iter();
            let dialects = representations.map(|r| dialect_of(r).0);
            return Err(CubeError::user(format!(
                "Its SQL is in the dialect '{}', and Cube Store reads those of Cube Store, Trino and Spark. Create the view again from Cube Store.",
                dialects.unique().join("', '")
            )));
        };
        let query = match dialect {
            ViewDialect::CubeStore => parse_view_query(sql, source)?,
            dialect => {
                let default_namespace = Some(version.default_namespace());
                let default_namespace = default_namespace.filter(|n| !n.is_empty());
                let names = Names {
                    source: version.default_catalog().map_or(source, |name| name),
                    namespace: default_namespace.unwrap_or(namespace),
                };
                read_foreign(dialect, sql, &names)?
            }
        };
        let columns = metadata.current_schema().clone();
        Ok(Self {
            sql: sql.to_string(),
            names: has_wildcard(&query)
                .then(|| names_in_query(metadata, dialect, &columns, &query)),
            query,
            dialect,
            columns: Some(columns),
        })
    }

    /// A view of Cube Store that is about to be created.
    pub fn new(sql: String, source: &str) -> Result<Self, CubeError> {
        Ok(Self {
            query: parse_view_query(&sql, source)?,
            sql,
            dialect: ViewDialect::CubeStore,
            columns: None,
            names: None,
        })
    }

    /// Turns the plan of `query` into that of the view.
    pub fn finish(
        &self,
        mut plan: LogicalPlan,
        options: &ConfigOptions,
    ) -> Result<LogicalPlan, CubeError> {
        if self.dialect != ViewDialect::CubeStore {
            plan = check_types(plan, self.dialect)?;
        }
        // Before that, the types of the results are not final.
        let plan = TypeCoercion::new().analyze(plan, options)?;
        match &self.columns {
            Some(columns) => with_stored_columns(plan, columns, self.names.as_ref()),
            None => Ok(plan),
        }
    }
}

/// Spark takes a list of columns for `*` too, and keeps the names from before it in a property.
fn names_in_query(
    metadata: &ViewMetadata,
    dialect: ViewDialect,
    columns: &Schema,
    query: &Query,
) -> QueryNames {
    let names = metadata.properties().get(SPARK_QUERY_COLUMN_NAMES);
    let names = match names.filter(|_| dialect == ViewDialect::Spark) {
        Some(names) => names.split(',').map(str::to_string).collect(),
        None => {
            let fields = columns.as_struct().fields().iter();
            fields.map(|field| field.name.clone()).collect()
        }
    };
    QueryNames {
        names,
        ignores_case: dialect != ViewDialect::CubeStore,
        in_order: is_set_operation(&query.body),
    }
}

fn readable(metadata: &ViewMetadata) -> Option<(ViewDialect, &str)> {
    ViewDialect::ALL.into_iter().find_map(|dialect| {
        let representations = metadata.current_version().representations().iter();
        representations
            .map(dialect_of)
            .find(|(name, _)| name.eq_ignore_ascii_case(dialect.name()))
            .map(|(_, sql)| (dialect, sql))
    })
}

/// The SQL of a view that a listing shows.
pub fn definition_of(metadata: &ViewMetadata) -> &str {
    let mut representations = metadata.current_version().representations().iter();
    match readable(metadata) {
        Some((_, sql)) => sql,
        None => representations.next().map_or("", |r| dialect_of(r).1),
    }
}

/// Whether the columns of the results come from `*`.
pub fn has_wildcard(query: &Query) -> bool {
    returns_wildcard(&query.body)
}

fn returns_wildcard(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
            )
        }),
        SetExpr::Query(query) => returns_wildcard(&query.body),
        SetExpr::SetOperation { left, right, .. } => {
            returns_wildcard(left) || returns_wildcard(right)
        }
        _ => false,
    }
}

fn is_set_operation(body: &SetExpr) -> bool {
    match body {
        SetExpr::Query(query) => is_set_operation(&query.body),
        body => matches!(body, SetExpr::SetOperation { .. }),
    }
}

/// Whether a `UNION` or the like takes the columns of `*` anywhere in the query. It pairs columns by
/// their places, and those can change.
pub fn combines_wildcard(query: &Query) -> bool {
    struct Find;

    impl Visitor for Find {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            match is_set_operation(&query.body) && returns_wildcard(&query.body) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }

    query.visit(&mut Find).is_break()
}

/// Whether a list of names, as in `t (a, b)`, is for columns that a table can have in other places
/// later.
pub fn renames_by_place(query: &Query) -> bool {
    struct Find;

    impl Visitor for Find {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            let ctes = query.with.iter().flat_map(|with| &with.cte_tables);
            let mut renamed = ctes.filter(|cte| !cte.alias.columns.is_empty());
            match renamed.any(|cte| has_wildcard(&cte.query)) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            let (alias, can_change) = match factor {
                TableFactor::Table { alias, .. } => (alias, true),
                TableFactor::Derived {
                    alias, subquery, ..
                } => (alias, has_wildcard(subquery)),
                _ => return ControlFlow::Continue(()),
            };
            let renames = alias.as_ref().is_some_and(|a| !a.columns.is_empty());
            match renames && can_change {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }

    query.visit(&mut Find).is_break()
}
