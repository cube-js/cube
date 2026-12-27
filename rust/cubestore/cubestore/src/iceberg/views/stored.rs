//! Reads the SQL of a view from its metadata.

use crate::iceberg::views::columns::with_stored_columns;
use crate::iceberg::views::foreign::{read_foreign, Names};
use crate::iceberg::views::types::check_types;
use crate::iceberg::views::{dialect_of, DIALECT};
use crate::sql::parser::parse_view_query;
use crate::CubeError;
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::AnalyzerRule;
use iceberg::spec::{SchemaRef, ViewMetadata};
use iceberg::NamespaceIdent;
use itertools::Itertools;
use sqlparser::ast::{Query, SelectItem, SetExpr};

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
        Ok(Self {
            sql: sql.to_string(),
            query,
            dialect,
            columns: Some(metadata.current_schema().clone()),
        })
    }

    /// A view of Cube Store that is about to be created.
    pub fn new(sql: String, source: &str) -> Result<Self, CubeError> {
        Ok(Self {
            query: parse_view_query(&sql, source)?,
            sql,
            dialect: ViewDialect::CubeStore,
            columns: None,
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
            Some(columns) => with_stored_columns(plan, columns, has_wildcard(&self.query)),
            None => Ok(plan),
        }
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
    fn is_in(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(select) => select.projection.iter().any(|item| {
                matches!(
                    item,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
                )
            }),
            SetExpr::Query(query) => is_in(&query.body),
            SetExpr::SetOperation { left, right, .. } => is_in(left) || is_in(right),
            _ => false,
        }
    }
    is_in(&query.body)
}
