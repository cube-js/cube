//! Turns statements that change rows into queries that return these rows with their new values.

use crate::CubeError;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, RESERVED_COL_NAME_ROW_ID,
};
use sqlparser::ast::{
    visit_expressions, visit_expressions_mut, AssignmentTarget, BinaryOperator, CaseWhen, Delete,
    Expr, FromTable, Ident, Join, JoinConstraint, JoinOperator, Merge, MergeAction,
    MergeClauseKind, MergeInsertKind, ObjectName, Query, Select, SelectItem, SetExpr, Statement,
    TableAlias, TableFactor, TableWithJoins, UnaryOperator, Update, Visit, Visitor,
};
use std::ops::ControlFlow;

/// The changed table with columns that tell where each row is. Not a name that anyone would give
/// to an inline table.
pub const TARGET: &str = "(target)";
/// Tells rows of the source of a `MERGE` from those that an outer join adds.
const SOURCE_MARK: &str = "(source)";

/// The column of the query with the id of a row, if rows keep it.
pub const ROW_ID_COLUMN: usize = 3;

type Result<T> = std::result::Result<T, CubeError>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ChangeKind {
    Delete,
    Update,
    Merge,
}

/// What happens to a row.
#[derive(Debug, PartialEq)]
pub enum Action {
    Delete,
    /// Writes a row. Has the index of the value for each column of the table, `None` for null.
    Write(Vec<Option<usize>>),
}

pub struct RowChanges {
    pub kind: ChangeKind,
    /// Its first columns are the number of the action from 1, the file of the row and its position
    /// there. The id of the row follows, if rows keep it, and then the values.
    pub query: Box<Query>,
    pub keeps_row_ids: bool,
    pub actions: Vec<Action>,
}

impl RowChanges {
    pub fn first_value(&self) -> usize {
        ROW_ID_COLUMN + self.keeps_row_ids as usize
    }
}

/// The table that a statement changes, if it's one that changes rows.
pub fn changed_table(statement: &Statement) -> Option<&ObjectName> {
    let table = match statement {
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => {
                &from.first()?.relation
            }
        },
        Statement::Update(update) => &update.table.relation,
        Statement::Merge(merge) => &merge.table,
        _ => return None,
    };
    match table {
        TableFactor::Table { name, .. } => Some(name),
        _ => None,
    }
}

/// `columns` are those of the changed table. `has_row_ids` tells whether it also has the metadata
/// column `_row_id`, which isn't in `columns`. `is_volatile` tells functions that can return
/// something else each time.
pub fn rewrite(
    mut statement: Statement,
    columns: &[&str],
    has_row_ids: bool,
    is_volatile: impl Fn(&str) -> bool,
) -> Result<RowChanges> {
    let name = changed_table(&statement).cloned();
    let name = name.ok_or_else(|| CubeError::internal("No table to change".to_string()))?;
    let mut target = match &mut statement {
        Statement::Delete(delete) => {
            let from = match &mut delete.from {
                FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => from,
            };
            match from.as_mut_slice() {
                [from] => Target::take(name, from)?,
                _ => return unsupported("several tables in DELETE"),
            }
        }
        Statement::Update(update) => Target::take(name, &mut update.table)?,
        Statement::Merge(merge) => Target::replace(name, &mut merge.table)?,
        _ => return Err(CubeError::internal("Not a change of rows".to_string())),
    };
    target.has_row_ids = has_row_ids;
    if !target.is_renamed {
        qualify(&mut statement, &target.name, &target.alias)?;
    }
    if let Some((name, alias)) = wrapped_source(&statement) {
        qualify(&mut statement, &name, &alias)?;
    }
    match statement {
        Statement::Delete(delete) => rewrite_delete(delete, &target),
        Statement::Update(update) => rewrite_update(update, &target, columns),
        Statement::Merge(merge) => rewrite_merge(merge, &target, columns, is_volatile),
        _ => Err(CubeError::internal("Not a change of rows".to_string())),
    }
}

fn unsupported<T>(what: &str) -> Result<T> {
    Err(CubeError::user(format!(
        "Iceberg tables don't support {}",
        what
    )))
}

struct Target {
    name: ObjectName,
    alias: Ident,
    /// The statement gives the table another name, so its own one doesn't stand for it.
    is_renamed: bool,
    has_row_ids: bool,
}

impl Target {
    fn take(name: ObjectName, table: &mut TableWithJoins) -> Result<Self> {
        if !table.joins.is_empty() {
            return unsupported("joins in the changed table, use MERGE");
        }
        Self::replace(name, &mut table.relation)
    }

    /// Makes the statement read the table that also tells where its rows are.
    fn replace(name: ObjectName, relation: &mut TableFactor) -> Result<Self> {
        let last = name.0.last().and_then(|part| part.as_ident()).cloned();
        let given = match relation {
            TableFactor::Table {
                alias,
                args: None,
                version: None,
                sample: None,
                with_hints,
                partitions,
                ..
            } if with_hints.is_empty() && partitions.is_empty() => alias.take(),
            _ => return unsupported("this form of the changed table"),
        };
        let is_renamed = given.is_some();
        let alias = match given {
            Some(alias) if alias.columns.is_empty() => alias.name,
            Some(_) => return unsupported("column names in the alias of the changed table"),
            None => last.ok_or_else(|| CubeError::user(format!("Invalid name '{}'", name)))?,
        };
        *relation = table_factor(quoted(TARGET).into(), Some(alias.clone()))?;
        Ok(Self {
            name,
            alias,
            is_renamed,
            has_row_ids: false,
        })
    }

    fn column(&self, name: &str) -> Expr {
        Expr::CompoundIdentifier(vec![self.alias.clone(), quoted(name)])
    }

    /// Finds the column that a statement assigns to.
    fn assigned(&self, name: &ObjectName, columns: &[&str]) -> Result<usize> {
        let parts = name.0.iter().map(|part| part.as_ident());
        let parts = parts.collect::<Option<Vec<_>>>().unwrap_or_default();
        let column = match parts.as_slice() {
            [column] => column,
            [table, column] if table.value == self.alias.value => column,
            [table @ .., column] if is_end_of(table, &self.name) => column,
            [_, ..] => {
                return unsupported(&format!("changing a part of a column, as in '{}'", name))
            }
            [] => return Err(CubeError::user(format!("Invalid column name '{}'", name))),
        };
        let found = columns.iter().position(|c| *c == column.value);
        found.ok_or_else(|| {
            CubeError::user(format!(
                "Table '{}' doesn't have a column '{}'",
                self.name, column.value
            ))
        })
    }
}

/// Whether `parts` are the last ones of a longer name.
fn is_end_of(parts: &[&Ident], name: &ObjectName) -> bool {
    parts.len() >= 2
        && parts.len() <= name.0.len()
        && (parts.iter().rev().zip(name.0.iter().rev()))
            .all(|(part, of)| of.as_ident().is_some_and(|of| of.value == part.value))
}

/// The source of a `MERGE`, if it doesn't have an alias and gets lost in a subquery.
fn wrapped_source(statement: &Statement) -> Option<(ObjectName, Ident)> {
    let Statement::Merge(merge) = statement else {
        return None;
    };
    let mut kinds = merge.clauses.iter().map(|clause| &clause.clause_kind);
    if !kinds.any(|kind| *kind == MergeClauseKind::NotMatchedBySource) {
        return None;
    }
    match &merge.source {
        TableFactor::Table {
            name, alias: None, ..
        } => {
            let last = name.0.last()?.as_ident()?;
            Some((name.clone(), last.clone()))
        }
        _ => None,
    }
}

/// Stops at a table that `alias` stands for and that isn't the one with this `name`, or is the same
/// one once more with an alias.
struct OtherTable<'a> {
    name: &'a ObjectName,
    alias: &'a Ident,
}

impl Visitor for OtherTable<'_> {
    type Break = ();

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
        let short_name = match table {
            TableFactor::Table {
                name, alias: None, ..
            } if name != self.name => name.0.last().and_then(|part| part.as_ident()),
            // The changed table got its short name as the alias.
            TableFactor::Table { name, .. } if *name == quoted(TARGET).into() => None,
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::UNNEST { alias, .. }
            | TableFactor::JsonTable { alias, .. }
            | TableFactor::OpenJsonTable { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::Pivot { alias, .. }
            | TableFactor::Unpivot { alias, .. }
            | TableFactor::MatchRecognize { alias, .. }
            | TableFactor::XmlTable { alias, .. }
            | TableFactor::SemanticView { alias, .. } => alias.as_ref().map(|alias| &alias.name),
        };
        // Names without quotes can differ in case.
        if short_name.is_some_and(|name| name.value.eq_ignore_ascii_case(&self.alias.value)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// Columns can be named with the whole name of a table, which isn't there anymore.
fn qualify(statement: &mut Statement, name: &ObjectName, alias: &Ident) -> Result<()> {
    let mut found = false;
    let _ = visit_expressions_mut(statement, |expr| {
        if let Expr::CompoundIdentifier(parts) = expr {
            let lengths = (2..=name.0.len()).rev();
            for length in lengths.filter(|n| *n < parts.len()) {
                let table = parts[..length].iter().collect::<Vec<_>>();
                if is_end_of(&table, name) {
                    parts.splice(..length, [alias.clone()]);
                    found = true;
                    break;
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    // The short name could stand for a table of the same name in another place.
    if found && statement.visit(&mut OtherTable { name, alias }).is_break() {
        return Err(CubeError::user(format!(
            "The statement has another table with the name {}. Give '{}' an alias",
            alias, name
        )));
    }
    Ok(())
}

fn quoted(name: &str) -> Ident {
    Ident::with_quote('"', name)
}

fn parse(sql: &str) -> Result<Select> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    match statements.into_iter().next() {
        Some(Statement::Query(query)) => match *query.body {
            SetExpr::Select(select) => Ok(*select),
            _ => Err(CubeError::internal(format!("Not a SELECT: {}", sql))),
        },
        _ => Err(CubeError::internal(format!("Not a SELECT: {}", sql))),
    }
}

fn table_factor(name: ObjectName, alias: Option<Ident>) -> Result<TableFactor> {
    let select = parse("SELECT 1 FROM t")?;
    let from = select.from.into_iter().next().map(|from| from.relation);
    match from {
        Some(mut table) => {
            if let TableFactor::Table {
                name: to_set,
                alias: alias_to_set,
                ..
            } = &mut table
            {
                *to_set = name;
                *alias_to_set = alias.map(table_alias);
            }
            Ok(table)
        }
        None => Err(CubeError::internal("No table in a query".to_string())),
    }
}

fn table_alias(name: Ident) -> TableAlias {
    TableAlias {
        explicit: true,
        name,
        columns: Vec::new(),
        at: None,
    }
}

fn query(select: Select) -> Result<Box<Query>> {
    let statements = Parser::parse_sql(&GenericDialect {}, "SELECT 1")?;
    match statements.into_iter().next() {
        Some(Statement::Query(mut query)) => {
            *query.body = SetExpr::Select(Box::new(select));
            Ok(query)
        }
        _ => Err(CubeError::internal("Not a query".to_string())),
    }
}

fn number(value: usize) -> Expr {
    Expr::value(sqlparser::ast::Value::Number(value.to_string(), false))
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(Expr::Nested(Box::new(left))),
        op,
        right: Box::new(Expr::Nested(Box::new(right))),
    }
}

fn is_number(value: &Expr) -> bool {
    match value {
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        }
        | Expr::Nested(expr) => is_number(expr),
        Expr::Value(value) => matches!(value.value, sqlparser::ast::Value::Number(_, _)),
        _ => false,
    }
}

fn case(conditions: Vec<CaseWhen>, otherwise: Option<Expr>) -> Result<Expr> {
    let mut select = parse("SELECT CASE WHEN true THEN 1 END")?;
    match select.projection.pop() {
        Some(SelectItem::UnnamedExpr(Expr::Case {
            case_token,
            end_token,
            ..
        })) => Ok(Expr::Case {
            case_token,
            end_token,
            operand: None,
            conditions,
            else_result: otherwise.map(Box::new),
        }),
        _ => Err(CubeError::internal("Not a CASE".to_string())),
    }
}

/// Values that the query returns after the leading columns.
#[derive(Default)]
struct Values {
    exprs: Vec<Expr>,
    /// Indexes of the old values of columns of the table.
    old: Vec<Option<usize>>,
}

impl Values {
    fn add(&mut self, expr: Expr) -> usize {
        self.exprs.push(expr);
        self.exprs.len() - 1
    }

    fn add_old(&mut self, target: &Target, columns: &[&str], column: usize) -> usize {
        self.old.resize(columns.len(), None);
        match self.old[column] {
            Some(index) => index,
            None => {
                let index = self.add(target.column(columns[column]));
                self.old[column] = Some(index);
                index
            }
        }
    }
}

fn changed_rows(
    kind: ChangeKind,
    target: &Target,
    from: TableWithJoins,
    selection: Option<Expr>,
    action: Expr,
    values: Values,
    actions: Vec<Action>,
) -> Result<RowChanges> {
    let mut leading = vec![
        action,
        target.column(RESERVED_COL_NAME_FILE),
        target.column(RESERVED_COL_NAME_POS),
    ];
    let writes_rows = actions.iter().any(|a| matches!(a, Action::Write(_)));
    let keeps_row_ids = target.has_row_ids && writes_rows;
    if keeps_row_ids {
        leading.push(target.column(RESERVED_COL_NAME_ROW_ID));
    }
    let columns = leading.into_iter().chain(values.exprs).enumerate();
    let mut select = parse("SELECT 1 FROM t")?;
    select.projection = columns
        .map(|(i, expr)| SelectItem::ExprWithAlias {
            expr,
            alias: quoted(&format!("v{}", i)),
        })
        .collect();
    select.from = vec![from];
    select.selection = selection;
    Ok(RowChanges {
        kind,
        query: query(select)?,
        keeps_row_ids,
        actions,
    })
}

fn rewrite_delete(delete: Delete, target: &Target) -> Result<RowChanges> {
    let Delete {
        tables,
        from,
        using,
        selection,
        returning,
        output,
        order_by,
        limit,
        ..
    } = delete;
    if using.is_some() || !tables.is_empty() {
        return unsupported("DELETE with other tables, use MERGE or a subquery");
    }
    if returning.is_some() || output.is_some() {
        return unsupported("RETURNING");
    }
    if !order_by.is_empty() || limit.is_some() {
        return unsupported("ORDER BY and LIMIT in DELETE");
    }
    let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = from;
    let Some(from) = from.into_iter().next() else {
        return Err(CubeError::internal("DELETE without a table".to_string()));
    };
    changed_rows(
        ChangeKind::Delete,
        target,
        from,
        selection,
        number(1),
        Values::default(),
        vec![Action::Delete],
    )
}

fn rewrite_update(update: Update, target: &Target, columns: &[&str]) -> Result<RowChanges> {
    let Update {
        table,
        assignments,
        from,
        selection,
        returning,
        output,
        or,
        order_by,
        limit,
        ..
    } = update;
    if from.is_some() {
        return unsupported("UPDATE ... FROM, use MERGE");
    }
    if returning.is_some() || output.is_some() {
        return unsupported("RETURNING");
    }
    if or.is_some() || !order_by.is_empty() || limit.is_some() {
        return unsupported("OR, ORDER BY and LIMIT in UPDATE");
    }
    let mut values = Values::default();
    let written = updated_row(assignments, target, columns, &mut values, |e| Ok(e))?;
    changed_rows(
        ChangeKind::Update,
        target,
        table,
        selection,
        number(1),
        values,
        vec![written],
    )
}

fn updated_row(
    assignments: Vec<sqlparser::ast::Assignment>,
    target: &Target,
    columns: &[&str],
    values: &mut Values,
    guard: impl Fn(Expr) -> Result<Expr>,
) -> Result<Action> {
    let mut row = vec![None; columns.len()];
    for assignment in assignments {
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            return unsupported("assigning to several columns at once");
        };
        let column = target.assigned(name, columns)?;
        if row[column].is_some() {
            return Err(assigned_twice(columns[column]));
        }
        row[column] = Some(values.add(guard(assignment.value)?));
    }
    for (column, value) in row.iter_mut().enumerate() {
        if value.is_none() {
            *value = Some(values.add_old(target, columns, column));
        }
    }
    Ok(Action::Write(row))
}

fn assigned_twice(column: &str) -> CubeError {
    CubeError::user(format!("Column '{}' is assigned more than once", column))
}

fn rewrite_merge(
    merge: Merge,
    target: &Target,
    columns: &[&str],
    is_volatile: impl Fn(&str) -> bool,
) -> Result<RowChanges> {
    let Merge {
        table,
        mut source,
        on,
        clauses,
        output,
        ..
    } = merge;
    if output.is_some() {
        return unsupported("RETURNING");
    }
    let has = |kinds: &[MergeClauseKind]| clauses.iter().any(|c| kinds.contains(&c.clause_kind));
    let keeps_source = has(&[
        MergeClauseKind::NotMatched,
        MergeClauseKind::NotMatchedByTarget,
    ]);
    let keeps_target = has(&[MergeClauseKind::NotMatchedBySource]);
    let source_alias = if keeps_target {
        Some(mark_source(&mut source)?)
    } else {
        None
    };

    let is_there = |column: Expr| Expr::IsNotNull(Box::new(column));
    let is_missing = |column: Expr| Expr::IsNull(Box::new(column));
    let position = || target.column(RESERVED_COL_NAME_POS);
    let mark = |alias: &Ident| Expr::CompoundIdentifier(vec![alias.clone(), quoted(SOURCE_MARK)]);
    let mut conditions = Vec::with_capacity(clauses.len());
    for (i, clause) in clauses.iter().enumerate() {
        let mut condition = match clause.clause_kind {
            MergeClauseKind::Matched => match &source_alias {
                Some(alias) => binary(
                    is_there(position()),
                    BinaryOperator::And,
                    is_there(mark(alias)),
                ),
                None => is_there(position()),
            },
            MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => {
                is_missing(position())
            }
            MergeClauseKind::NotMatchedBySource => match &source_alias {
                Some(alias) => is_missing(mark(alias)),
                None => return Err(CubeError::internal("Unmarked source".to_string())),
            },
        };
        if let Some(predicate) = &clause.predicate {
            check_not_volatile(predicate, &is_volatile)?;
            condition = binary(condition, BinaryOperator::And, predicate.clone());
        }
        conditions.push(CaseWhen {
            condition,
            result: number(i + 1),
        });
    }
    let action = case(conditions, Some(number(0)))?;

    let mut values = Values::default();
    let mut actions = Vec::with_capacity(clauses.len());
    for (i, clause) in clauses.into_iter().enumerate() {
        // Others may fail for the row, such as a division by zero. Numbers can't, and only keep all
        // digits for a DECIMAL column as they are.
        let guard = |value: Expr| {
            if is_number(&value) {
                return Ok(value);
            }
            let condition = binary(action.clone(), BinaryOperator::Eq, number(i + 1));
            case(
                vec![CaseWhen {
                    condition,
                    result: value,
                }],
                None,
            )
        };
        actions.push(match clause.action {
            MergeAction::Delete { .. } => Action::Delete,
            MergeAction::Update(update) => {
                if update.update_predicate.is_some() || update.delete_predicate.is_some() {
                    return unsupported("WHERE in UPDATE of MERGE, use WHEN ... AND");
                }
                updated_row(update.assignments, target, columns, &mut values, guard)?
            }
            MergeAction::Insert(insert) => {
                if insert.insert_predicate.is_some() {
                    return unsupported("WHERE in INSERT of MERGE, use WHEN ... AND");
                }
                let MergeInsertKind::Values(rows) = insert.kind else {
                    return unsupported("INSERT ROW, use INSERT ... VALUES");
                };
                let mut rows = rows.rows.into_iter();
                let (Some(row), None) = (rows.next(), rows.next()) else {
                    return unsupported("INSERT of several rows in MERGE");
                };
                let into = if insert.columns.is_empty() {
                    (0..columns.len()).collect()
                } else {
                    let into = insert.columns.iter();
                    into.map(|name| target.assigned(name, columns))
                        .collect::<Result<Vec<_>>>()?
                };
                let row = row.content;
                if into.len() != row.len() {
                    return Err(CubeError::user(format!(
                        "INSERT of MERGE has {} columns and {} values",
                        into.len(),
                        row.len()
                    )));
                }
                let mut written = vec![None; columns.len()];
                for (column, value) in into.into_iter().zip(row) {
                    if written[column].is_some() {
                        return Err(assigned_twice(columns[column]));
                    }
                    written[column] = Some(values.add(guard(value)?));
                }
                Action::Write(written)
            }
        });
    }

    let on = JoinConstraint::On(*on);
    let join = match (keeps_source, keeps_target) {
        (false, false) => JoinOperator::Inner(on),
        (true, false) => JoinOperator::RightOuter(on),
        (false, true) => JoinOperator::LeftOuter(on),
        (true, true) => JoinOperator::FullOuter(on),
    };
    let from = TableWithJoins {
        relation: table,
        joins: vec![Join {
            relation: source,
            global: false,
            join_operator: join,
        }],
    };
    let has_action = binary(action.clone(), BinaryOperator::Gt, number(0));
    changed_rows(
        ChangeKind::Merge,
        target,
        from,
        Some(has_action),
        action,
        values,
        actions,
    )
}

/// The conditions are in the query many times, and have to be the same each time.
fn check_not_volatile(predicate: &Expr, is_volatile: &impl Fn(&str) -> bool) -> Result<()> {
    let found = visit_expressions(predicate, |expr| {
        if let Expr::Function(function) = expr {
            // Without the quotes that it may have.
            let name = function.name.0.last().and_then(|part| part.as_ident());
            if name.is_some_and(|name| is_volatile(&name.value)) {
                return ControlFlow::Break(function.name.to_string());
            }
        }
        ControlFlow::Continue(())
    });
    match found {
        ControlFlow::Break(name) => unsupported(&format!("{}() in WHEN of MERGE", name)),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// Adds a column to the source that is null only in the rows that an outer join adds.
fn mark_source(source: &mut TableFactor) -> Result<Ident> {
    let alias = match source {
        TableFactor::Table { name, alias, .. } => {
            let last = name.0.last().and_then(|part| part.as_ident()).cloned();
            alias.as_ref().map(|alias| alias.name.clone()).or(last)
        }
        TableFactor::Derived { alias, .. } => alias.as_ref().map(|alias| alias.name.clone()),
        _ => None,
    };
    let Some(alias) = alias else {
        return unsupported("a source of MERGE without a name");
    };
    let mut select = parse("SELECT *, true AS m FROM t")?;
    if let Some(SelectItem::ExprWithAlias { alias, .. }) = select.projection.last_mut() {
        *alias = quoted(SOURCE_MARK);
    }
    let marked = TableFactor::Derived {
        lateral: false,
        subquery: query(select)?,
        alias: Some(table_alias(alias.clone())),
        sample: None,
    };
    let original = std::mem::replace(source, marked);
    if let TableFactor::Derived { subquery, .. } = source {
        if let SetExpr::Select(select) = subquery.body.as_mut() {
            select.from = vec![TableWithJoins {
                relation: original,
                joins: Vec::new(),
            }];
        }
    }
    Ok(alias)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    fn try_rewrite(sql: &str) -> Result<RowChanges> {
        rewrite_for(sql, false)
    }

    fn rewrite_for(sql: &str, has_row_ids: bool) -> Result<RowChanges> {
        let statement = Parser::parse_sql(&GenericDialect {}, sql)?.remove(0);
        assert_eq!(
            changed_table(&statement).unwrap().to_string(),
            "lake.db.orders"
        );
        rewrite(statement, &["id", "city"], has_row_ids, |name| {
            name == "random"
        })
    }

    #[test]
    fn deletes() {
        let changes = try_rewrite("DELETE FROM lake.db.orders WHERE lake.db.orders.id > 1 AND db.orders.city = 'a' AND orders.id < 5").unwrap();
        assert_eq!(
            changes.query.to_string(),
            r#"SELECT 1 AS "v0", orders."_file" AS "v1", orders."_pos" AS "v2" FROM "(target)" AS orders WHERE orders.id > 1 AND orders.city = 'a' AND orders.id < 5"#
        );
        assert_eq!(changes.actions, vec![Action::Delete]);
    }

    #[test]
    fn names_stand_for_the_right_table() {
        // The subquery has a table of its own with this name.
        let sql = "DELETE FROM lake.db.orders o WHERE id IN (SELECT lake.db.orders.id FROM lake.db.orders)";
        let query = try_rewrite(sql).unwrap().query.to_string();
        let kept = "id IN (SELECT lake.db.orders.id FROM lake.db.orders)";
        assert!(query.ends_with(kept), "{}", query);

        let other = "FROM lake.db.orders WHERE id IN (SELECT id FROM old.db.orders WHERE";
        assert!(try_rewrite(&format!("DELETE {} id > 1)", other)).is_ok());
        let error = try_rewrite(&format!("DELETE {} id > lake.db.orders.id)", other));
        let message = error.err().unwrap().message;
        assert!(message.contains("an alias"), "{}", message);

        // The short name would stand for the table in the subquery.
        for table in [
            "lake.db.cancelled AS orders",
            "lake.db.cancelled AS ORDERS",
            "lake.db.orders AS orders",
            "(SELECT id FROM lake.db.cancelled) AS orders",
            "(lake.db.cancelled c CROSS JOIN (SELECT 1 AS id) AS orders)",
        ] {
            let sql = format!(
                "DELETE FROM lake.db.orders WHERE EXISTS (SELECT 1 FROM {} WHERE orders.id = lake.db.orders.id)",
                table
            );
            let message = try_rewrite(&sql).err().unwrap().message;
            assert!(message.contains("an alias"), "{}: {}", sql, message);
        }
        // With an alias it's clear.
        let sql = "DELETE FROM lake.db.orders o WHERE EXISTS (SELECT 1 FROM c AS orders WHERE orders.id = o.id)";
        assert!(try_rewrite(sql).is_ok());
    }

    #[test]
    fn updates() {
        let changes =
            try_rewrite("UPDATE lake.db.orders AS o SET o.id = o.id + 1 WHERE city = 'a'").unwrap();
        assert_eq!(
            changes.query.to_string(),
            r#"SELECT 1 AS "v0", o."_file" AS "v1", o."_pos" AS "v2", o.id + 1 AS "v3", o."city" AS "v4" FROM "(target)" AS o WHERE city = 'a'"#
        );
        assert_eq!(changes.actions, vec![Action::Write(vec![Some(0), Some(1)])]);
    }

    #[test]
    fn row_ids_are_kept_by_written_rows() {
        let changes = rewrite_for("UPDATE lake.db.orders AS o SET id = 1", true).unwrap();
        assert_eq!(
            changes.query.to_string(),
            r#"SELECT 1 AS "v0", o."_file" AS "v1", o."_pos" AS "v2", o."_row_id" AS "v3", 1 AS "v4", o."city" AS "v5" FROM "(target)" AS o"#
        );
        assert_eq!(changes.first_value(), 4);

        let changes = rewrite_for("DELETE FROM lake.db.orders", true).unwrap();
        assert!(!changes.keeps_row_ids);
        assert_eq!(changes.first_value(), 3);
    }

    #[test]
    fn merges() {
        let changes = try_rewrite(
            "MERGE INTO lake.db.orders t USING s ON t.id = s.id
             WHEN MATCHED AND s.gone THEN DELETE
             WHEN MATCHED THEN UPDATE SET city = s.city
             WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
        )
        .unwrap();
        let query = changes.query.to_string();
        assert!(
            query.contains(r#"FROM "(target)" AS t RIGHT OUTER JOIN s ON t.id = s.id"#),
            "{}",
            query
        );
        let expected = vec![
            Action::Delete,
            Action::Write(vec![Some(1), Some(0)]),
            Action::Write(vec![Some(2), None]),
        ];
        assert_eq!(changes.actions, expected);

        let by_source = try_rewrite(
            "MERGE INTO lake.db.orders t USING lake.db.s ON t.id = s.id
             WHEN NOT MATCHED BY SOURCE THEN DELETE",
        );
        let query = by_source.unwrap().query.to_string();
        let expected = r#"LEFT OUTER JOIN (SELECT *, true AS "(source)" FROM lake.db.s) AS s"#;
        assert!(query.contains(expected), "{}", query);

        let named = try_rewrite(
            "MERGE INTO lake.db.orders t USING lake.db.s ON t.id = lake.db.s.id
             WHEN NOT MATCHED BY SOURCE THEN DELETE",
        );
        let query = named.unwrap().query.to_string();
        assert!(query.contains("AS s ON t.id = s.id"), "{}", query);
    }

    #[test]
    fn unsupported_forms_are_refused() {
        for (sql, message) in [
            ("DELETE FROM lake.db.orders USING x WHERE x.id = orders.id", "use MERGE"),
            ("DELETE FROM lake.db.orders RETURNING id", "RETURNING"),
            ("UPDATE lake.db.orders SET id = x.id FROM x", "use MERGE"),
            ("UPDATE lake.db.orders SET x = 1", "doesn't have a column 'x'"),
            ("UPDATE lake.db.orders SET id = 1, id = 2", "more than once"),
            ("UPDATE lake.db.orders SET city.a = 1", "a part of a column"),
            (
                "MERGE INTO lake.db.orders t USING s ON t.id = s.id WHEN MATCHED AND random() < 0.5 THEN DELETE",
                "random() in WHEN",
            ),
            (
                "MERGE INTO lake.db.orders t USING s ON t.id = s.id WHEN MATCHED AND \"random\"() < 0.5 THEN DELETE",
                "() in WHEN",
            ),
            (
                "MERGE INTO lake.db.orders t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (1, 2)",
                "1 columns and 2 values",
            ),
        ] {
            match try_rewrite(sql) {
                Ok(_) => panic!("Expected an error from {}", sql),
                Err(e) => assert!(e.message.contains(message), "{}: {}", sql, e),
            }
        }
    }
}
