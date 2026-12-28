//! `CREATE VIEW` and `DROP VIEW`.

use crate::iceberg::ddl::{
    options_of_statement, schema_of_query, LOCATION_OPTION, METADATA_LOCATION_OPTION,
};
use crate::iceberg::schema::{check_not_reserved, is_metadata_table};
use crate::iceberg::views::expand::plain;
use crate::iceberg::views::stored::{depends_on_columns, has_wildcard, StoredView};
use crate::iceberg::views::{NewView, ViewCatalog, COMMENT};
use crate::iceberg::{
    catalog_error, identifier, is_in_own_source, jittered, IcebergServiceImpl, RETRY_INTERVAL,
};
use crate::sql::parser::add_source_to_columns;
use crate::store::DataFrame;
use crate::CubeError;
use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
use datafusion::catalog::{CatalogProviderList, MemoryCatalogProviderList};
use iceberg::spec::{NestedField, Schema};
use iceberg::{Error, ErrorKind, TableIdent};
use itertools::Itertools;
use sqlparser::ast::{
    visit_expressions, ColumnOption, ColumnOptions, CreateTableOptions, CreateView, Expr, Ident,
    ObjectName, ObjectNamePart, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, TableFactor, TableVersion, Value, ValueWithSpan, ViewColumnDef, Visit, VisitMut,
    Visitor, VisitorMut,
};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

/// How often to replace a view that others replace at the same time.
const MAX_ATTEMPTS: u32 = 5;

/// Whether a statement can replace a view after this error. Others can have changed the view in the
/// meantime, or still have it locked.
fn can_try_again(error: &Error) -> bool {
    let is_outdated = matches!(
        error.kind(),
        ErrorKind::CatalogCommitConflicts
            | ErrorKind::TableAlreadyExists
            | ErrorKind::TableNotFound
    );
    is_outdated || error.retryable()
}

impl IcebergServiceImpl {
    pub(in crate::iceberg) async fn create_view(
        &self,
        statement: CreateView,
    ) -> Result<DataFrame, CubeError> {
        let properties = properties(&statement)?;
        let (source, views, opened, ident) = self.open_view_name(&statement.name).await?;
        let name = &statement.name;
        if is_metadata_table(ident.name()) {
            return Err(CubeError::user(format!(
                "The name '{}' is reserved for the metadata of a table",
                ident.name()
            )));
        }
        check_not_reserved(ident.namespace())?;
        let has_table = opened.table_exists(&ident).await.map_err(catalog_error)?;
        let mut exists = !has_table && find(views.as_ref(), &ident).await?;
        if statement.if_not_exists && (has_table || exists) {
            return Ok(DataFrame::empty());
        }
        if has_table {
            return Err(CubeError::user(format!("'{}' is already a table", name)));
        }
        if exists && !statement.or_replace {
            return Err(CubeError::user(format!(
                "The view '{}' already exists. Use CREATE OR REPLACE VIEW to replace it.",
                name
            )));
        }
        if is_in_own_source(name) {
            self.prepare_own_schema(opened.as_ref(), &ident).await?;
        }

        let sql = text_of(&statement.query, &source)?;
        let view = StoredView::new(sql.clone(), &source)?;
        let catalogs: Arc<dyn CatalogProviderList> = Arc::new(MemoryCatalogProviderList::new());
        let plan = self.plan_new_view(name, view, &catalogs).await?;
        check_names(&statement, &source, plan.schema().as_arrow())?;
        let new = NewView {
            sql,
            schema: schema(&statement, plan.schema().as_arrow())?,
            properties,
        };
        for attempt in 1.. {
            let created = match exists {
                true => views.replace_view(&ident, &new).await,
                false => views.create_view(&ident, &new).await,
            };
            let error = match created {
                Ok(()) => break,
                Err(e) => e,
            };
            if statement.if_not_exists && error.kind() == ErrorKind::TableAlreadyExists {
                break;
            }
            if !statement.or_replace || !can_try_again(&error) || attempt == MAX_ATTEMPTS {
                return Err(catalog_error(error));
            }
            let existed = std::mem::replace(&mut exists, find(views.as_ref(), &ident).await?);
            // The name belongs to something that isn't a view.
            if !existed && !exists {
                return Err(catalog_error(error));
            }
            tokio::time::sleep(jittered(RETRY_INTERVAL * attempt)).await;
        }
        Ok(DataFrame::empty())
    }

    pub(in crate::iceberg) async fn drop_views(
        &self,
        names: Vec<ObjectName>,
        if_exists: bool,
    ) -> Result<DataFrame, CubeError> {
        // A name that is wrong is found before any view is gone.
        let mut found = Vec::with_capacity(names.len());
        for name in names.iter().unique_by(|name| plain(name)) {
            let (_, views, opened, ident) = self.open_view_name(name).await?;
            if find(views.as_ref(), &ident).await? {
                found.push((views, ident));
                continue;
            }
            if opened.table_exists(&ident).await.map_err(catalog_error)? {
                return Err(CubeError::user(format!(
                    "'{}' is a table. Drop it with DROP TABLE.",
                    name
                )));
            }
            if !if_exists {
                return Err(CubeError::user(format!("View '{}' does not exist", name)));
            }
        }
        for (views, ident) in found {
            match views.drop_view(&ident).await {
                Err(e) if if_exists && e.kind() == ErrorKind::TableNotFound => {}
                dropped => dropped.map_err(catalog_error)?,
            }
        }
        Ok(DataFrame::empty())
    }

    async fn open_view_name(
        &self,
        name: &ObjectName,
    ) -> Result<
        (
            String,
            Arc<dyn ViewCatalog>,
            Arc<dyn iceberg::Catalog>,
            TableIdent,
        ),
        CubeError,
    > {
        if name.0.len() < 2 {
            return Err(CubeError::user(format!(
                "Name the schema of the view '{}' too, as in 'schema.{}'",
                name, name
            )));
        }
        let (opened, ident) = self.open_name(name).await?;
        let source = identifier(&name.0[0])?;
        let views = opened.views.ok_or_else(|| {
            CubeError::user(format!(
                "The catalog of the source '{}' can't keep Iceberg views. The built-in catalog, REST catalogs and Hive Metastore can.",
                source
            ))
        })?;
        Ok((source, views, opened.catalog, ident))
    }
}

async fn find(views: &dyn ViewCatalog, ident: &TableIdent) -> Result<bool, CubeError> {
    views.view_exists(ident).await.map_err(catalog_error)
}

/// Refuses clauses that aren't supported.
fn properties(statement: &CreateView) -> Result<HashMap<String, String>, CubeError> {
    let refuse = |what: &str| {
        Err(CubeError::user(format!(
            "CREATE VIEW of an Iceberg view doesn't support {}",
            what
        )))
    };
    let CreateView {
        or_alter,
        or_replace,
        materialized,
        secure,
        name: _,
        name_before_not_exists: _,
        columns,
        query,
        options,
        cluster_by,
        comment,
        with_no_schema_binding,
        if_not_exists,
        temporary,
        copy_grants,
        to,
        params,
    } = statement;
    let unsupported = [
        (*or_alter, "OR ALTER"),
        (*materialized, "MATERIALIZED"),
        (*secure, "SECURE"),
        (*temporary, "TEMPORARY"),
        (!cluster_by.is_empty(), "CLUSTER BY"),
        (*with_no_schema_binding, "NO SCHEMA BINDING"),
        (*copy_grants, "COPY GRANTS"),
        (to.is_some(), "TO"),
        (params.is_some(), "ALGORITHM, DEFINER and SQL SECURITY"),
        (
            *or_replace && *if_not_exists,
            "OR REPLACE together with IF NOT EXISTS",
        ),
        (
            !columns.is_empty() && has_wildcard(query),
            "a list of columns for a query with *. Name the columns in the query",
        ),
    ];
    if let Some((_, what)) = unsupported.iter().find(|(is_there, _)| *is_there) {
        return refuse(what);
    }
    if let Some(what) = depends_on_columns(query) {
        return refuse(what);
    }
    let options = match options {
        CreateTableOptions::None => &[],
        CreateTableOptions::With(options) => options.as_slice(),
        _ => return refuse("these options"),
    };
    let mut properties = options_of_statement(options)?;
    for option in [LOCATION_OPTION, METADATA_LOCATION_OPTION] {
        if properties.contains_key(option) {
            return refuse(option);
        }
    }
    if let Some(comment) = comment {
        if properties
            .insert(COMMENT.to_string(), comment.clone())
            .is_some()
        {
            return refuse("two comments");
        }
    }
    Ok(properties)
}

/// The query as it is stored. Tables in the source of the view are without the source, because its
/// name can be another one elsewhere.
fn text_of(query: &Query, source: &str) -> Result<String, CubeError> {
    let parameter = visit_expressions(query, |expr| match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Placeholder(_),
            ..
        }) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if parameter.is_break() {
        return Err(CubeError::user(
            "The query of a view can't have parameters".to_string(),
        ));
    }
    let visited = |is_stored| {
        let mut query = query.clone();
        match VisitMut::visit(&mut query, &mut Rewrite { source, is_stored }) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(query),
        }
    };
    let sql = visited(true)?.to_string();
    // Not everything that can be read can be written so that it's read as the same again.
    let read = StoredView::new(sql.clone(), source)?;
    let mut expected = visited(false)?;
    add_source_to_columns(&mut expected, source);
    if *read.query != expected {
        return Err(CubeError::user(format!(
            "The query can't be kept as text without a change. Write strings and names with quotes or backslashes in another way. The text would be: {}",
            sql
        )));
    }
    Ok(sql)
}

struct Rewrite<'a> {
    source: &'a str,
    /// Whether this is the query to write, and not the one that has to come out of it.
    is_stored: bool,
}

impl Rewrite<'_> {
    fn name(&self, name: &mut ObjectName) {
        let is_here = name.0.len() == 3
            && name.0[0]
                .as_ident()
                .is_some_and(|source| source.value == self.source);
        if !is_here {
            return;
        }
        name.0.remove(0);
        if !self.is_stored {
            let source = ObjectNamePart::Identifier(Ident::new(self.source));
            name.0.insert(0, source);
        }
    }
}

impl VisitorMut for Rewrite<'_> {
    type Break = CubeError;

    fn post_visit_relation(&mut self, name: &mut ObjectName) -> ControlFlow<CubeError> {
        if name.0.len() == 2 {
            return ControlFlow::Break(CubeError::user(format!(
                "There is no Iceberg table or view '{}', and views can read only those",
                name
            )));
        }
        self.name(name);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<CubeError> {
        for item in &mut select.projection {
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) = item
            {
                self.name(name);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, table: &mut TableFactor) -> ControlFlow<CubeError> {
        let TableFactor::Table { name, version, .. } = table else {
            return ControlFlow::Continue(());
        };
        if !self.is_stored {
            return ControlFlow::Continue(());
        }
        if let Some(mut version) = version.take() {
            // The parser reads versions as this, but not if they are written like it.
            if let TableVersion::ForSystemTimeAsOf(expr) = version {
                version = TableVersion::VersionAsOf(expr);
            }
            // As a part of the name, because the library writes versions after the alias, where the
            // parser refuses them.
            if let Some(ObjectNamePart::Identifier(last)) = name.0.last_mut() {
                *last = Ident::new(format!("{} {}", last, version));
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<CubeError> {
        if let Expr::CompoundIdentifier(names) = expr {
            // Longer ones name a field of a struct.
            if names.len() >= 4 && names[0].value == self.source {
                names.remove(0);
                if !self.is_stored {
                    names.insert(0, Ident::new(self.source));
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// If the query has `*`, the columns are found by their names when the view is read. The names of expressions
/// have the full names of the tables in them, and the source can have another name then.
fn check_names(statement: &CreateView, source: &str, found: &ArrowSchema) -> Result<(), CubeError> {
    // A column can have such a name of its own, but then `AS` can't help.
    if !has_wildcard(&statement.query) || !has_unnamed_expression(&statement.query) {
        return Ok(());
    }
    let sources = [format!("{}.", source), format!("\"{}\".", source)];
    let mut names = found.fields().iter().map(|field| field.name());
    match names.find(|name| sources.iter().any(|source| name.contains(source))) {
        Some(name) => Err(CubeError::user(format!(
            "Give each expression a name with AS, also in subqueries, because '{}' has the name of the source in it",
            name
        ))),
        None => Ok(()),
    }
}

/// `*` can take columns from the queries of `FROM` and `WITH`, so those count too.
fn has_unnamed_expression(query: &Query) -> bool {
    fn in_body(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(select) => select.projection.iter().any(|item| match item {
                SelectItem::UnnamedExpr(expr) => {
                    !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                }
                _ => false,
            }),
            SetExpr::SetOperation { left, right, .. } => in_body(left) || in_body(right),
            // The visitor comes to queries in parentheses by itself.
            _ => false,
        }
    }

    struct Find;

    impl Visitor for Find {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            match in_body(&query.body) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }

    query.visit(&mut Find).is_break()
}

/// The columns of the view, with the names and comments from the statement.
fn schema(statement: &CreateView, found: &ArrowSchema) -> Result<Schema, CubeError> {
    let columns = &statement.columns;
    if !columns.is_empty() && columns.len() != found.fields().len() {
        return Err(CubeError::user(format!(
            "The view has {} columns in its list, and its query returns {}",
            columns.len(),
            found.fields().len()
        )));
    }
    let names = match columns.is_empty() {
        true => found
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect_vec(),
        false => columns.iter().map(|c| c.name.value.clone()).collect_vec(),
    };
    if let Some(name) = names.iter().duplicates().next() {
        return Err(CubeError::user(format!(
            "The view would have several columns '{}'. Give them different names.",
            name
        )));
    }
    let fields = found.fields().iter().zip(names);
    let fields = fields.map(|(field, name)| field.as_ref().clone().with_name(name));
    let schema = schema_of_query(&ArrowSchema::new(fields.collect::<Vec<Field>>()))?;
    let mut fields = schema.as_struct().fields().to_vec();
    for (field, column) in fields.iter_mut().zip(columns) {
        if let Some(comment) = comment_of(column)? {
            *field = NestedField::clone(field).with_doc(comment).into();
        }
    }
    let schema = Schema::builder().with_fields(fields).build();
    schema.map_err(|e| CubeError::user(format!("Invalid Iceberg view: {}", e)))
}

fn comment_of(column: &ViewColumnDef) -> Result<Option<&str>, CubeError> {
    let options = match &column.options {
        None => return Ok(None),
        Some(ColumnOptions::SpaceSeparated(options) | ColumnOptions::CommaSeparated(options)) => {
            options.as_slice()
        }
    };
    match options {
        [ColumnOption::Comment(comment)] => Ok(Some(comment)),
        _ => Err(CubeError::user(format!(
            "Unsupported options of the view column '{}'",
            column.name
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::{CubeStoreParser, Statement as ParsedStatement, StatementTokens};
    use crate::sql::SqlDialect;
    use sqlparser::ast::Statement;

    fn parse(sql: &str, dialect: SqlDialect) -> CreateView {
        let tokens = StatementTokens::new(sql, None, dialect).unwrap();
        // As if there was a table `db.t` in the source that is always there.
        let mut names = tokens.two_part_names();
        names.retain(|(_, table)| table == "t");
        let mut parser = CubeStoreParser::with_own_tables(tokens, names);
        match parser.parse_statement().unwrap() {
            ParsedStatement::Statement(Statement::CreateView(view)) => view,
            other => panic!("{:?}", other),
        }
    }

    fn text(query: &str, dialect: SqlDialect, source: &str) -> Result<String, String> {
        let view = parse(
            &format!("CREATE VIEW {}.db.v AS {}", source, query),
            dialect,
        );
        text_of(&view.query, source).map_err(|e| e.message)
    }

    #[test]
    fn stored_text() {
        let legacy = |sql: &str| text(sql, SqlDialect::Legacy, "lake").unwrap();
        assert_eq!(
            legacy(
                "SELECT u.*, lake.db.u.a, `lake`.db.u.* FROM `lake`.db.u JOIN other.db.u o ON true"
            ),
            "SELECT u.*, db.u.a, db.u.* FROM db.u JOIN other.db.u o ON true"
        );
        assert_eq!(
            legacy("SELECT sum(a) FILTER (WHERE b > 1) FROM lake.db.u GROUP BY ROLLUP (c)"),
            "SELECT sum(a) FILTER (WHERE b > 1) FROM db.u GROUP BY ROLLUP (c)"
        );
        assert_eq!(
            legacy("SELECT * FROM lake.db.u FOR VERSION AS OF 5"),
            "SELECT * FROM db.u VERSION AS OF 5"
        );
        assert_eq!(
            legacy("SELECT o.a FROM lake.db.u FOR VERSION AS OF 5 AS o JOIN lake.db.`u` TIMESTAMP AS OF now() - 1 n ON o.a = n.a"),
            "SELECT o.a FROM db.u VERSION AS OF 5 AS o JOIN db.`u` TIMESTAMP AS OF now() - 1 n ON o.a = n.a"
        );
        assert_eq!(
            text("SELECT * FROM db.t", SqlDialect::Legacy, "cubestore").unwrap(),
            "SELECT * FROM db.t"
        );
        let postgres = |sql: &str| text(sql, SqlDialect::Postgres, "lake").unwrap();
        assert_eq!(
            postgres(r#"SELECT "a B"::bigint, 'x\y' FROM "lake"."db"."u" WHERE c = 'it''s'"#),
            r#"SELECT "a B"::BIGINT, 'x\y' FROM "db"."u" WHERE c = 'it''s'"#
        );
    }

    #[test]
    fn columns_of_tables_with_the_same_name() {
        let own = "FROM other.db.u JOIN lake.db.u ON other.db.u.a = lake.db.u.a";
        let sql = text(&format!("SELECT 1 {own}"), SqlDialect::Legacy, "lake").unwrap();
        assert_eq!(
            sql,
            "SELECT 1 FROM other.db.u JOIN db.u ON other.db.u.a = db.u.a"
        );
        let read = StoredView::new(sql, "sea").unwrap().query.to_string();
        assert!(read.ends_with("ON other.db.u.a = sea.db.u.a"), "{}", read);
        // A field of a struct
        let sql = "SELECT db.v.a FROM db.u AS db";
        let read = StoredView::new(sql.to_string(), "sea").unwrap();
        assert!(read.query.to_string().starts_with("SELECT db.v.a FROM"));
    }

    #[test]
    fn what_views_cant_read() {
        let error = |sql: &str| text(sql, SqlDialect::Legacy, "lake").unwrap_err();
        assert!(error("SELECT * FROM lake.db.u, db.other")
            .contains("no Iceberg table or view 'db.other'"));
        assert!(error("SELECT a FROM lake.db.u WHERE a = ?").contains("parameters"));
    }

    #[test]
    fn unsupported_clauses() {
        let error = |sql: &str| {
            properties(&parse(sql, SqlDialect::Legacy))
                .unwrap_err()
                .message
        };
        let columns = error("CREATE VIEW db.v (a) AS SELECT * FROM lake.db.u");
        assert!(columns.contains("query with *"), "{}", columns);
        for query in [
            "SELECT id FROM lake.db.u UNION ALL SELECT * FROM lake.db.w",
            "SELECT id FROM (SELECT u.* FROM lake.db.u UNION SELECT 1) t",
            "WITH t AS (SELECT * FROM lake.db.u EXCEPT SELECT 1) SELECT id FROM t",
        ] {
            let union = error(&format!("CREATE VIEW db.v AS {}", query));
            assert!(union.contains("UNION"), "{}", union);
        }
        for query in [
            "WITH t (a, b) AS (SELECT * FROM lake.db.u) SELECT a, b FROM t",
            "SELECT a FROM (SELECT * FROM lake.db.u) AS t (a, b)",
            "SELECT a FROM (SELECT x.a FROM lake.db.u AS x (a, b)) t",
        ] {
            let renamed = error(&format!("CREATE VIEW db.v AS {}", query));
            assert!(renamed.contains("t (a, b)"), "{}", renamed);
        }
        for (query, what) in [
            (
                "SELECT * FROM lake.db.u ORDER BY 3 DESC LIMIT 10",
                "ORDER BY",
            ),
            (
                "SELECT id FROM (SELECT * FROM lake.db.u ORDER BY 3 LIMIT 1) t",
                "ORDER BY",
            ),
            (
                "SELECT *, count(*) AS n FROM lake.db.u GROUP BY 1",
                "GROUP BY",
            ),
            (
                "SELECT count(*) AS n FROM (SELECT DISTINCT * FROM lake.db.u) t",
                "DISTINCT",
            ),
            (
                "SELECT id FROM lake.db.u NATURAL JOIN lake.db.w",
                "NATURAL JOIN",
            ),
            (
                "SELECT id FROM (lake.db.v JOIN (lake.db.u NATURAL JOIN lake.db.w) ON true)",
                "NATURAL JOIN",
            ),
            (
                "SELECT a FROM (lake.db.u CROSS JOIN lake.db.w) AS t (a, b)",
                "a list of names",
            ),
        ] {
            let error = error(&format!("CREATE VIEW db.v AS {}", query));
            assert!(error.contains(what), "{}", error);
        }
        let by_name = "CREATE VIEW db.v AS SELECT * FROM (SELECT DISTINCT id FROM lake.db.u ORDER BY 1) t ORDER BY id";
        assert!(properties(&parse(by_name, SqlDialect::Legacy)).is_ok());
        let named = "CREATE VIEW db.v AS WITH t (a) AS (SELECT id FROM lake.db.u) SELECT a, b FROM t, (VALUES (1)) AS w (b)";
        assert!(properties(&parse(named, SqlDialect::Legacy)).is_ok());
        let of_subquery =
            "CREATE VIEW db.v AS SELECT id FROM (SELECT * FROM lake.db.u) t UNION SELECT 1";
        assert!(properties(&parse(of_subquery, SqlDialect::Legacy)).is_ok());
        let both = error("CREATE OR REPLACE VIEW IF NOT EXISTS db.v AS SELECT 1");
        assert!(both.contains("IF NOT EXISTS"), "{}", both);
        for option in ["location", "LOCATION", "Metadata_Location"] {
            let sql = format!("CREATE VIEW db.v WITH ({option} = 's3://b/v') AS SELECT 1");
            let error = error(&sql);
            assert!(error.contains(&option.to_lowercase()), "{}", error);
        }
        let twice = "CREATE VIEW db.v WITH (location = 'a', LOCATION = 'b') AS SELECT 1";
        assert!(error(twice).contains("set twice"));

        let view = "CREATE VIEW db.v (a COMMENT 'One', b) COMMENT 'Two' WITH (owner = 'me') AS SELECT 1, 2";
        let view = parse(view, SqlDialect::Legacy);
        assert_eq!(view.name.to_string(), "cubestore.db.v");
        let properties = properties(&view).unwrap();
        assert_eq!(properties[COMMENT], "Two");
        assert_eq!(properties["owner"], "me");
        assert_eq!(comment_of(&view.columns[0]).unwrap(), Some("One"));
        assert_eq!(comment_of(&view.columns[1]).unwrap(), None);
    }

    #[test]
    fn views_are_replaced_again_after_conflicts_and_locks() {
        let error = |kind| Error::new(kind, "");
        assert!(can_try_again(&error(ErrorKind::CatalogCommitConflicts)));
        // What the Hive catalog gives if the lock of another change stays.
        let locked = error(ErrorKind::Unexpected).with_retryable(true);
        assert!(can_try_again(&locked));
        assert!(!can_try_again(&error(ErrorKind::Unexpected)));
    }
}
