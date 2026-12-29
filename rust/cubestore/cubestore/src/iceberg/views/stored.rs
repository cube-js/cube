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
use sqlparser::ast::{
    Expr, GroupByExpr, Join, JoinConstraint, JoinOperator, OrderByKind, Query, SelectItem, SetExpr,
    TableFactor, Value, ValueWithSpan, Visit, Visitor,
};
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
            plan = check_types(plan, self.dialect, options)?;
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
        is_exact: depends_on_columns(query).is_some(),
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

/// What in the query depends on which columns a table has, or on their places. Those can change, and
/// the results would without an error.
pub fn depends_on_columns(query: &Query) -> Option<&'static str> {
    struct Find;

    impl Visitor for Find {
        type Break = &'static str;

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<&'static str> {
            let ctes = query.with.iter().flat_map(|with| &with.cte_tables);
            let mut renamed = ctes.filter(|cte| !cte.alias.columns.is_empty());
            if renamed.any(|cte| has_wildcard(&cte.query)) {
                return ControlFlow::Break(RENAMED);
            }
            if has_wildcard(query) {
                if is_set_operation(&query.body) {
                    return ControlFlow::Break(
                        "* in a query of UNION, INTERSECT or EXCEPT. Name the columns there",
                    );
                }
                let order = query.order_by.as_ref().map(|order| &order.kind);
                let is_by_place = match order {
                    Some(OrderByKind::Expressions(keys)) => {
                        keys.iter().any(|key| is_number(&key.expr))
                    }
                    Some(OrderByKind::All(_)) => true,
                    None => false,
                };
                if is_by_place {
                    return ControlFlow::Break(
                        "ORDER BY with the number of a column of *. Use its name",
                    );
                }
            }
            check_selects(&query.body)
        }

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<&'static str> {
            let (alias, can_change) = match factor {
                TableFactor::Table { alias, .. } => (alias, true),
                TableFactor::Derived {
                    alias, subquery, ..
                } => (alias, has_wildcard(subquery)),
                // `(a JOIN b)` has its joins here, and not in the query.
                TableFactor::NestedJoin {
                    table_with_joins,
                    alias,
                } => {
                    if table_with_joins.joins.iter().any(is_natural) {
                        return ControlFlow::Break(NATURAL);
                    }
                    (alias, true)
                }
                _ => return ControlFlow::Continue(()),
            };
            let renames = alias.as_ref().is_some_and(|a| !a.columns.is_empty());
            match renames && can_change {
                true => ControlFlow::Break(RENAMED),
                false => ControlFlow::Continue(()),
            }
        }
    }

    match query.visit(&mut Find) {
        ControlFlow::Break(what) => Some(what),
        ControlFlow::Continue(()) => None,
    }
}

const NATURAL: &str = "NATURAL JOIN. Use ON or USING";
const RENAMED: &str = "a list of names for the columns of a table or of *, as in t (a, b). Name the columns in the query with AS";

/// Queries in parentheses are visited on their own.
fn check_selects(body: &SetExpr) -> ControlFlow<&'static str> {
    let select = match body {
        SetExpr::Select(select) => select,
        SetExpr::SetOperation { left, right, .. } => {
            check_selects(left)?;
            return check_selects(right);
        }
        _ => return ControlFlow::Continue(()),
    };
    let mut joins = select.from.iter().flat_map(|table| &table.joins);
    if joins.any(is_natural) {
        return ControlFlow::Break(NATURAL);
    }
    if !returns_wildcard(body) {
        return ControlFlow::Continue(());
    }
    if select.distinct.is_some() {
        return ControlFlow::Break("DISTINCT with *. Name the columns");
    }
    let is_by_place = match &select.group_by {
        GroupByExpr::Expressions(keys, _) => keys.iter().any(is_number),
        GroupByExpr::All(_) => true,
    };
    match is_by_place {
        true => ControlFlow::Break("GROUP BY with the number of a column of *. Use its name"),
        false => ControlFlow::Continue(()),
    }
}

fn is_number(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Value(ValueWithSpan {
            value: Value::Number(..),
            ..
        })
    )
}

fn is_natural(join: &Join) -> bool {
    use JoinOperator::*;
    matches!(
        &join.join_operator,
        Join(JoinConstraint::Natural)
            | Inner(JoinConstraint::Natural)
            | Left(JoinConstraint::Natural)
            | LeftOuter(JoinConstraint::Natural)
            | Right(JoinConstraint::Natural)
            | RightOuter(JoinConstraint::Natural)
            | FullOuter(JoinConstraint::Natural)
    )
}
