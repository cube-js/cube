//! Reads the SQL of views that Trino or Spark created. It accepts only what is known to give the same
//! results, and fails with the name of the first thing that isn't. `types` does the same for
//! operations that depend on the types of columns.

use crate::iceberg::schema::NAMESPACE_SEPARATOR;
use crate::iceberg::views::limits::{check_operators, check_size, check_tables};
use crate::iceberg::views::stored::ViewDialect;
use crate::CubeError;
use chrono::{NaiveDate, NaiveDateTime};
use iceberg::NamespaceIdent;
use itertools::Itertools;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, Cte, DataType, Distinct, DuplicateTreatment,
    ExactNumberInfo, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, Join, JoinConstraint, JoinOperator, ObjectName,
    ObjectNamePart, Query, Select, SelectFlavor, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, SetOperator, SetQuantifier, Statement, TableAlias, TableFactor, TableWithJoins,
    TimezoneInfo, TypedString, UnaryOperator, Value, ValueWithSpan, WildcardAdditionalOptions,
    With,
};
use sqlparser::dialect::{DatabricksDialect, Dialect, GenericDialect};
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Tokenizer;

/// Units that `date_trunc` takes in all engines, with weeks that start on Monday.
const UNITS: [&str; 8] = [
    "second", "minute", "hour", "day", "week", "month", "quarter", "year",
];
/// Digits of the numbers that Trino and Spark can keep.
const MAX_PRECISION: usize = 38;

/// What table names of a view leave out.
pub struct Names<'a> {
    pub source: &'a str,
    pub namespace: &'a NamespaceIdent,
}

/// Returns the query with full names of its tables, in SQL that means here what it means there.
pub fn read_foreign(
    dialect: ViewDialect,
    sql: &str,
    names: &Names,
) -> Result<Box<Query>, CubeError> {
    let parser: &dyn Dialect = match dialect {
        ViewDialect::Spark => &DatabricksDialect {},
        _ => &GenericDialect {},
    };
    let reader = Reader {
        dialect,
        names,
        ctes: Vec::new(),
    };
    // A setting of Spark changes what these two mean.
    if dialect == ViewDialect::Spark && sql.contains(['\\', '"']) {
        return Err(reader.refuse("a backslash or a double quote"));
    }
    let parse = || {
        check_size(sql)?;
        let tokens = Tokenizer::new(parser, sql).tokenize_with_location()?;
        check_operators(tokens.iter().map(|token| &token.token))?;
        let mut parser = Parser::new(parser).with_tokens_with_locations(tokens);
        parser.parse_statements()
    };
    let statements = parse().map_err(|e: ParserError| {
        CubeError::user(format!(
            "Its SQL, in the dialect '{}', can't be parsed: {}",
            dialect.name(),
            e
        ))
    })?;
    match statements.into_iter().exactly_one() {
        Ok(Statement::Query(mut query)) => {
            check_tables(&query)?;
            let mut reader = reader;
            reader.query(&mut query)?;
            Ok(query)
        }
        _ => Err(reader.refuse("a statement that isn't a query")),
    }
}

/// The table that a name of one part means, if it has a longer name in `FROM`.
fn table_without_alias<'a>(
    from: &'a [TableWithJoins],
    name: &ObjectName,
) -> Option<&'a ObjectName> {
    let [name] = name.0.as_slice() else {
        return None;
    };
    let name = &name.as_ident()?.value;
    let factors = from.iter().flat_map(|table| {
        let joined = table.joins.iter().map(|join| &join.relation);
        std::iter::once(&table.relation).chain(joined)
    });
    let mut tables = factors.filter_map(|factor| match factor {
        TableFactor::Table {
            name, alias: None, ..
        } if name.0.len() > 1 => Some(name),
        _ => None,
    });
    tables.find(|table| {
        let last = table.0.last().and_then(ObjectNamePart::as_ident);
        last.is_some_and(|last| last.value == *name)
    })
}

struct Reader<'a> {
    dialect: ViewDialect,
    names: &'a Names<'a>,
    /// Names from `WITH` that can be used at this place.
    ctes: Vec<String>,
}

type Checked = Result<(), CubeError>;

impl Reader<'_> {
    fn refuse(&self, what: impl std::fmt::Display) -> CubeError {
        CubeError::user(format!(
            "Its SQL is in the dialect '{}', and Cube Store doesn't support {} there. Create the view again from Cube Store.",
            self.dialect.name(),
            what
        ))
    }

    /// Refuses the query if any of the parts is there.
    fn refuse_any<const N: usize>(&self, parts: [(bool, &str); N]) -> Checked {
        match parts.into_iter().find(|(is_there, _)| *is_there) {
            Some((_, name)) => Err(self.refuse(name)),
            None => Ok(()),
        }
    }

    fn query(&mut self, query: &mut Query) -> Checked {
        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;
        self.refuse_any([
            // Which rows these take can depend on the engine.
            (limit_clause.is_some() || fetch.is_some(), "LIMIT"),
            (!locks.is_empty() || for_clause.is_some(), "FOR"),
            (settings.is_some(), "SETTINGS"),
            (format_clause.is_some(), "FORMAT"),
            (!pipe_operators.is_empty(), "|>"),
        ])?;
        // Without a limit, a view has no order.
        *order_by = None;
        let outside = self.ctes.len();
        if let Some(With {
            with_token: _,
            recursive,
            cte_tables,
        }) = with
        {
            self.refuse_any([(*recursive, "WITH RECURSIVE")])?;
            for cte in cte_tables {
                let Cte {
                    alias,
                    query,
                    from,
                    materialized: _,
                    closing_paren_token: _,
                } = cte;
                self.refuse_any([(from.is_some(), "FROM in WITH")])?;
                self.query(query)?;
                self.alias(alias)?;
                self.ctes.push(alias.name.value.clone());
            }
        }
        self.body(body)?;
        self.ctes.truncate(outside);
        Ok(())
    }

    fn body(&mut self, body: &mut SetExpr) -> Checked {
        match body {
            SetExpr::Select(select) => self.select(select),
            SetExpr::Query(query) => self.query(query),
            SetExpr::SetOperation {
                op: SetOperator::Union,
                set_quantifier: SetQuantifier::All | SetQuantifier::Distinct | SetQuantifier::None,
                left,
                right,
            } => {
                self.body(left)?;
                self.body(right)
            }
            SetExpr::SetOperation {
                op, set_quantifier, ..
            } => Err(self.refuse(format!("{} {}", op, set_quantifier).trim_end())),
            SetExpr::Values(_) => Err(self.refuse("VALUES")),
            other => Err(self.refuse(format!("'{}'", other))),
        }
    }

    fn select(&mut self, select: &mut Select) -> Checked {
        let Select {
            select_token: _,
            // Comments, which don't change results.
            optimizer_hints: _,
            distinct,
            select_modifiers,
            top,
            top_before_distinct: _,
            projection,
            exclude,
            into,
            from,
            lateral_views,
            prewhere,
            selection,
            connect_by,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having,
            named_window,
            qualify,
            window_before_qualify: _,
            value_table_mode,
            flavor,
        } = select;
        let spreads = !cluster_by.is_empty() || !distribute_by.is_empty() || !sort_by.is_empty();
        self.refuse_any([
            (matches!(distinct, Some(Distinct::On(_))), "DISTINCT ON"),
            (select_modifiers.is_some(), "modifiers of SELECT"),
            (projection.is_empty(), "SELECT without columns"),
            (top.is_some(), "TOP"),
            (exclude.is_some(), "EXCLUDE"),
            (into.is_some(), "INTO"),
            (!lateral_views.is_empty(), "LATERAL VIEW"),
            (prewhere.is_some(), "PREWHERE"),
            (!connect_by.is_empty(), "CONNECT BY"),
            (spreads, "CLUSTER BY, DISTRIBUTE BY and SORT BY"),
            (!named_window.is_empty(), "WINDOW"),
            (qualify.is_some(), "QUALIFY"),
            (value_table_mode.is_some(), "SELECT AS"),
            (*flavor != SelectFlavor::Standard, "FROM before SELECT"),
        ])?;
        for TableWithJoins { relation, joins } in from.iter_mut() {
            self.table(relation)?;
            for join in joins {
                self.join(join)?;
            }
        }
        for item in projection.iter_mut() {
            self.select_item(item)?;
            // `orders.*` has to name the table as `FROM` does by now.
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) = item
            {
                if let Some(table) = table_without_alias(from, name) {
                    *name = table.clone();
                }
            }
        }
        if let Some(condition) = selection {
            self.expr(condition)?;
        }
        let GroupByExpr::Expressions(groups, modifiers) = group_by else {
            return Err(self.refuse("GROUP BY ALL"));
        };
        self.refuse_any([(!modifiers.is_empty(), "WITH ROLLUP and similar")])?;
        for group in groups {
            self.expr(group)?;
        }
        if let Some(condition) = having {
            self.expr(condition)?;
            self.having(condition, projection)?;
        }
        Ok(())
    }

    /// A name in `HAVING` is that of a result here, and that of a column first there.
    fn having(&self, condition: &Expr, projection: &[SelectItem]) -> Checked {
        let is_result = |name: &Ident| {
            projection.iter().any(|item| match item {
                SelectItem::ExprWithAlias { expr, alias } => {
                    alias.value == name.value
                        && !matches!(expr, Expr::Identifier(column) if column.value == name.value)
                }
                _ => false,
            })
        };
        let found = sqlparser::ast::visit_expressions(condition, |expr| match expr {
            Expr::Identifier(name) if is_result(name) => {
                std::ops::ControlFlow::Break(name.value.clone())
            }
            _ => std::ops::ControlFlow::Continue(()),
        });
        match found.break_value() {
            Some(name) => Err(self.refuse(format!(
                "HAVING with '{}', which is the name of a result",
                name
            ))),
            None => Ok(()),
        }
    }

    fn select_item(&mut self, item: &mut SelectItem) -> Checked {
        match item {
            SelectItem::UnnamedExpr(expr) => self.expr(expr),
            SelectItem::ExprWithAlias { expr, alias } => {
                self.expr(expr)?;
                self.name(alias)
            }
            SelectItem::Wildcard(options) => self.wildcard(options),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => {
                self.wildcard(options)?;
                match name.0.as_mut_slice() {
                    [ObjectNamePart::Identifier(alias)] => self.name(alias),
                    _ => self.table_name(name),
                }
            }
            other => Err(self.refuse(format!("'{}'", other))),
        }
    }

    fn wildcard(&self, options: &WildcardAdditionalOptions) -> Checked {
        let WildcardAdditionalOptions {
            wildcard_token: _,
            opt_ilike,
            opt_exclude,
            opt_except,
            opt_replace,
            opt_rename,
            opt_alias,
        } = options;
        let has_options = opt_ilike.is_some()
            || opt_exclude.is_some()
            || opt_except.is_some()
            || opt_replace.is_some()
            || opt_rename.is_some()
            || opt_alias.is_some();
        self.refuse_any([(has_options, "options of *")])
    }

    fn join(&mut self, join: &mut Join) -> Checked {
        let Join {
            relation,
            global,
            join_operator,
        } = join;
        self.refuse_any([(*global, "GLOBAL JOIN")])?;
        self.table(relation)?;
        match join_operator {
            JoinOperator::Join(JoinConstraint::On(condition))
            | JoinOperator::Inner(JoinConstraint::On(condition))
            | JoinOperator::Left(JoinConstraint::On(condition))
            | JoinOperator::LeftOuter(JoinConstraint::On(condition))
            | JoinOperator::Right(JoinConstraint::On(condition))
            | JoinOperator::RightOuter(JoinConstraint::On(condition))
            | JoinOperator::FullOuter(JoinConstraint::On(condition)) => self.expr(condition),
            JoinOperator::CrossJoin(JoinConstraint::None) => Ok(()),
            JoinOperator::Join(constraint)
            | JoinOperator::Inner(constraint)
            | JoinOperator::Left(constraint)
            | JoinOperator::LeftOuter(constraint)
            | JoinOperator::Right(constraint)
            | JoinOperator::RightOuter(constraint)
            | JoinOperator::FullOuter(constraint) => Err(self.refuse(match constraint {
                JoinConstraint::Using(_) => "JOIN ... USING",
                JoinConstraint::Natural => "NATURAL JOIN",
                _ => "JOIN without ON",
            })),
            _ => Err(self.refuse("joins other than INNER, LEFT, RIGHT, FULL and CROSS")),
        }
    }

    fn table(&mut self, table: &mut TableFactor) -> Checked {
        match table {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                let hints = !with_hints.is_empty() || !index_hints.is_empty();
                self.refuse_any([
                    (args.is_some(), "table functions"),
                    (hints, "hints"),
                    (version.is_some(), "versions of tables"),
                    (*with_ordinality, "WITH ORDINALITY"),
                    (!partitions.is_empty(), "PARTITION"),
                    (json_path.is_some(), "paths in JSON"),
                    (sample.is_some(), "TABLESAMPLE"),
                ])?;
                self.relation(name)?;
                match alias {
                    Some(alias) => self.alias(alias),
                    None => Ok(()),
                }
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                self.refuse_any([(*lateral, "LATERAL"), (sample.is_some(), "TABLESAMPLE")])?;
                self.query(subquery)?;
                match alias {
                    Some(alias) => self.alias(alias),
                    None => Ok(()),
                }
            }
            other => Err(self.refuse(format!("'{}'", other))),
        }
    }

    fn relation(&self, name: &mut ObjectName) -> Checked {
        if let [ObjectNamePart::Identifier(part)] = name.0.as_mut_slice() {
            let mut cte = part.clone();
            self.name(&mut cte)?;
            if self.ctes.contains(&cte.value) {
                *part = cte;
                return Ok(());
            }
        }
        self.table_name(name)
    }

    /// Writes the full name of a table.
    fn table_name(&self, name: &mut ObjectName) -> Checked {
        let mut parts = Vec::with_capacity(name.0.len());
        for part in &name.0 {
            let ObjectNamePart::Identifier(part) = part else {
                return Err(self.refuse(format!("the name '{}'", name)));
            };
            let mut part = part.clone();
            self.name(&mut part)?;
            parts.push(part.value);
        }
        let namespace = self.names.namespace.join(&NAMESPACE_SEPARATOR.to_string());
        let (source, namespace, table) = match parts.as_slice() {
            [table] => (self.names.source, namespace.as_str(), table),
            [namespace, table] => (self.names.source, namespace.as_str(), table),
            [source, namespace, table] => (source.as_str(), namespace.as_str(), table),
            _ => return Err(self.refuse(format!("the name '{}'", name))),
        };
        if table.contains('$') {
            return Err(self.refuse(format!("the name '{}'", name)));
        }
        let parts = [source, namespace, table].map(|part| Ident::with_quote('`', part));
        *name = ObjectName(parts.map(ObjectNamePart::Identifier).into());
        Ok(())
    }

    /// These engines don't tell apart upper and lower case, and the catalogs have names in lower
    /// case.
    fn name(&self, name: &mut Ident) -> Checked {
        let quotes: &[Option<char>] = match self.dialect {
            ViewDialect::Spark => &[None, Some('`')],
            _ => &[None, Some('"')],
        };
        if !quotes.contains(&name.quote_style) {
            return Err(self.refuse(format!("the name {}", name)));
        }
        name.value = name.value.to_lowercase();
        Ok(())
    }

    fn alias(&self, alias: &mut TableAlias) -> Checked {
        let TableAlias {
            explicit: _,
            name,
            columns,
            at,
        } = alias;
        self.refuse_any([
            (at.is_some(), "AT in an alias"),
            (
                columns.iter().any(|c| c.data_type.is_some()),
                "types in an alias",
            ),
        ])?;
        self.name(name)?;
        columns
            .iter_mut()
            .try_for_each(|column| self.name(&mut column.name))
    }

    fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e mut Expr>) -> Checked {
        exprs.into_iter().try_for_each(|expr| self.expr(expr))
    }

    fn expr(&mut self, expr: &mut Expr) -> Checked {
        use BinaryOperator::*;
        match expr {
            Expr::Identifier(name) => self.column(name),
            Expr::CompoundIdentifier(names) => {
                names.iter_mut().try_for_each(|name| self.column(name))?;
                match names.len() {
                    2 => Ok(()),
                    // With the name of the table as `FROM` has it by now.
                    3 | 4 => {
                        let column = names.pop();
                        let parts = names.drain(..).map(ObjectNamePart::Identifier);
                        let mut table = ObjectName(parts.collect());
                        self.table_name(&mut table)?;
                        let parts = table.0.iter().filter_map(|part| part.as_ident().cloned());
                        names.extend(parts.chain(column));
                        Ok(())
                    }
                    _ => Err(self.refuse("fields of nested columns")),
                }
            }
            Expr::Nested(inner) | Expr::IsNull(inner) | Expr::IsNotNull(inner) => self.expr(inner),
            Expr::UnaryOp {
                op: UnaryOperator::Minus | UnaryOperator::Not,
                expr,
            } => self.expr(expr),
            Expr::BinaryOp {
                op:
                    Plus | Minus | Multiply | StringConcat | Gt | Lt | GtEq | LtEq | Eq | NotEq | And
                    | Or,
                left,
                right,
            }
            | Expr::IsDistinctFrom(left, right)
            | Expr::IsNotDistinctFrom(left, right) => {
                self.expr(left)?;
                self.expr(right)
            }
            Expr::BinaryOp { op, .. } => Err(self.refuse(format!("the operator {}", op))),
            Expr::InList { expr, list, .. } => {
                self.expr(expr)?;
                self.exprs(list)
            }
            Expr::Between {
                expr, low, high, ..
            } => self.exprs([expr.as_mut(), low.as_mut(), high.as_mut()]),
            Expr::Like {
                negated: _,
                any: false,
                expr,
                pattern,
                escape_char: None,
            } => {
                // Here, a backslash escapes what follows it.
                let is_plain = matches!(
                    pattern.as_ref(),
                    Expr::Value(ValueWithSpan {
                        value: Value::SingleQuotedString(pattern),
                        ..
                    }) if !pattern.contains('\\')
                );
                self.refuse_any([(!is_plain, "LIKE with such a pattern")])?;
                self.exprs([expr.as_mut(), pattern.as_mut()])
            }
            Expr::Like { .. } => Err(self.refuse("LIKE with ANY or ESCAPE")),
            Expr::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => {
                for CaseWhen { condition, result } in conditions {
                    self.expr(condition)?;
                    self.expr(result)?;
                }
                let others = operand.iter_mut().chain(else_result);
                self.exprs(others.map(|expr| expr.as_mut()))
            }
            Expr::Cast {
                kind: CastKind::Cast,
                expr,
                data_type,
                array: false,
                format: None,
            } => {
                self.expr(expr)?;
                self.cast(expr, data_type)
            }
            Expr::Value(value) => {
                if let Some(literal) = self.literal(&value.value)? {
                    *expr = literal;
                }
                Ok(())
            }
            Expr::TypedString(literal) => {
                *expr = self.typed_literal(literal)?;
                Ok(())
            }
            Expr::Function(function) => self.function(function),
            Expr::Subquery(_)
            | Expr::InSubquery { .. }
            | Expr::Exists { .. }
            | Expr::AnyOp { .. }
            | Expr::AllOp { .. } => Err(self.refuse("queries in expressions")),
            other => Err(self.refuse(format!("'{}'", other))),
        }
    }

    fn column(&self, name: &mut Ident) -> Checked {
        // Functions without parentheses look the same.
        let functions = ["current_date", "current_timestamp", "localtimestamp"];
        let is_function = functions.iter().any(|f| name.value.eq_ignore_ascii_case(f));
        if is_function && name.quote_style.is_none() {
            return Err(self.refuse(&name.value));
        }
        self.name(name)
    }

    /// The conversions themselves depend on the types, which are checked later.
    fn cast(&self, from: &Expr, to: &mut DataType) -> Checked {
        let mut inner = from;
        while let Expr::Nested(nested) = inner {
            inner = nested;
        }
        let is_literal = matches!(inner, Expr::Value(_) | Expr::Cast { .. });
        *to = match to {
            DataType::Varchar(None) | DataType::String(None) => DataType::Varchar(None),
            // A string here can have a form that another engine refuses, or the reverse.
            _ if is_literal => return Err(self.refuse("CAST of a literal or of another CAST")),
            DataType::Int(None) | DataType::Integer(None) => DataType::Integer(None),
            DataType::BigInt(None) => DataType::BigInt(None),
            DataType::Double(ExactNumberInfo::None) => DataType::Double(ExactNumberInfo::None),
            DataType::Date => DataType::Date,
            other => return Err(self.refuse(format!("CAST to {}", other))),
        };
        Ok(())
    }

    /// What to write instead, if a literal means something else here.
    fn literal(&self, value: &Value) -> Result<Option<Expr>, CubeError> {
        match value {
            // Spark reads 'it''s' as two strings next to each other, which make "its".
            Value::SingleQuotedString(text)
                if self.dialect == ViewDialect::Spark && text.contains('\'') =>
            {
                Err(self.refuse("two quotes in a string"))
            }
            Value::SingleQuotedString(_) | Value::Boolean(_) | Value::Null => Ok(None),
            Value::Number(number, false) => {
                let Some((whole, fraction)) = number.split_once('.') else {
                    let is_integer = number.parse::<i64>().is_ok();
                    self.refuse_any([(!is_integer, "a number of this size or form")])?;
                    return Ok(None);
                };
                // Decimals, and not floats as here.
                let digits = whole.trim_start_matches('0').len() + fraction.len();
                let is_decimal = (whole.chars().chain(fraction.chars()))
                    .all(|digit| digit.is_ascii_digit())
                    && digits <= MAX_PRECISION;
                self.refuse_any([(!is_decimal, "a number of this size or form")])?;
                let info =
                    ExactNumberInfo::PrecisionAndScale(digits.max(1) as u64, fraction.len() as i64);
                Ok(Some(cast_of_text(number.clone(), DataType::Decimal(info))))
            }
            other => Err(self.refuse(format!("the literal {}", other))),
        }
    }

    fn typed_literal(&self, literal: &TypedString) -> Result<Expr, CubeError> {
        let refuse = || self.refuse(format!("the literal {}", literal));
        let Value::SingleQuotedString(text) = &literal.value.value else {
            return Err(refuse());
        };
        let is_ok = match &literal.data_type {
            DataType::Date => {
                let date = NaiveDate::parse_from_str(text, "%Y-%m-%d");
                date.is_ok_and(|date| date.format("%Y-%m-%d").to_string() == *text)
            }
            // In Spark, these depend on the time zone of the session.
            DataType::Timestamp(None, TimezoneInfo::None) if self.dialect == ViewDialect::Trino => {
                let time = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f");
                let format = "%Y-%m-%d %H:%M:%S";
                time.is_ok_and(|time| text.starts_with(&time.format(format).to_string()))
                    && text.len() <= "2020-01-01 00:00:00.000000".len()
            }
            _ => false,
        };
        if !is_ok {
            return Err(refuse());
        }
        let data_type = match &literal.data_type {
            DataType::Date => DataType::Date,
            // As precise as the columns of tables.
            _ => DataType::Timestamp(Some(6), TimezoneInfo::None),
        };
        Ok(cast_of_text(text.clone(), data_type))
    }

    fn function(&mut self, function: &mut Function) -> Checked {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            filter,
            null_treatment,
            over,
            within_group,
        } = function;
        self.refuse_any([
            (over.is_some(), "window functions"),
            (*uses_odbc_syntax, "{fn ...}"),
            (
                *parameters != FunctionArguments::None,
                "parameters of functions",
            ),
            (filter.is_some(), "FILTER"),
            (null_treatment.is_some(), "IGNORE NULLS and RESPECT NULLS"),
            (!within_group.is_empty(), "WITHIN GROUP"),
        ])?;
        let FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment,
            args,
            clauses,
        }) = args
        else {
            return Err(self.refuse(format!("the function {}", name)));
        };
        self.refuse_any([(!clauses.is_empty(), "clauses in arguments of functions")])?;
        let lower = name.to_string().to_lowercase();
        let is_distinct = matches!(duplicate_treatment, Some(DuplicateTreatment::Distinct));
        if let ("count", [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)], false) =
            (lower.as_str(), args.as_slice(), is_distinct)
        {
            *name = ObjectName::from(vec![Ident::new(lower)]);
            return Ok(());
        }
        let mut arguments = Vec::with_capacity(args.len());
        for argument in args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) = argument else {
                return Err(self.refuse(format!("such arguments of the function {}", name)));
            };
            arguments.push(argument);
        }
        let is_known = match (lower.as_str(), arguments.as_mut_slice()) {
            ("count" | "sum" | "min" | "max" | "avg", [_]) => true,
            ("coalesce", [_, ..]) | ("nullif", [_, _]) => !is_distinct,
            // Spark returns a timestamp with a time zone.
            ("date_trunc", [unit, _]) if self.dialect == ViewDialect::Trino => {
                if let Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(unit),
                    ..
                }) = unit
                {
                    *unit = unit.to_lowercase();
                    UNITS.contains(&unit.as_str()) && !is_distinct
                } else {
                    false
                }
            }
            _ => false,
        };
        if !is_known {
            return Err(self.refuse(format!("the function {}", name)));
        }
        *name = ObjectName::from(vec![Ident::new(lower)]);
        self.exprs(arguments)
    }
}

fn cast_of_text(text: String, data_type: DataType) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(Value::SingleQuotedString(text).into())),
        data_type,
        array: false,
        format: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(dialect: ViewDialect, sql: &str) -> Result<String, String> {
        let namespace = NamespaceIdent::from_strs(["sales", "eu"]).unwrap();
        let names = Names {
            source: "lake",
            namespace: &namespace,
        };
        let query = read_foreign(dialect, sql, &names).map_err(|e| e.message)?;
        Ok(query.to_string())
    }

    #[test]
    fn what_is_read() {
        let trino = |sql: &str| read(ViewDialect::Trino, sql).unwrap();
        assert_eq!(
            trino("SELECT O.ID, \"Price\" * 1.10 AS P FROM Orders AS O WHERE o.id > 5 ORDER BY 1"),
            "SELECT o.id, \"price\" * CAST('1.10' AS DECIMAL(3,2)) AS p FROM `lake`.`sales.eu`.`orders` AS o WHERE o.id > 5"
        );
        assert_eq!(
            trino("SELECT a.t.x, b.a.t.y, a.t.* FROM a.t JOIN b.a.t u ON a.t.x = u.x"),
            "SELECT `lake`.`a`.`t`.x, `b`.`a`.`t`.y, `lake`.`a`.`t`.* FROM `lake`.`a`.`t` JOIN `b`.`a`.`t` u ON `lake`.`a`.`t`.x = u.x"
        );
        // The first `t` is a table, the others are not.
        assert_eq!(
            trino("WITH T AS (SELECT x FROM t), u AS (SELECT x FROM t) SELECT * FROM t, u"),
            "WITH t AS (SELECT x FROM `lake`.`sales.eu`.`t`), u AS (SELECT x FROM t) SELECT * FROM t, u"
        );
        assert_eq!(
            trino("SELECT Date_Trunc('MONTH', d), COUNT(*), count(DISTINCT x) FROM t WHERE d >= DATE '2024-01-31' AND at < TIMESTAMP '2024-01-31 10:00:00.5' GROUP BY 1"),
            "SELECT date_trunc('month', d), count(*), count(DISTINCT x) FROM `lake`.`sales.eu`.`t` WHERE d >= CAST('2024-01-31' AS DATE) AND at < CAST('2024-01-31 10:00:00.5' AS TIMESTAMP(6)) GROUP BY 1"
        );
        assert_eq!(
            read(ViewDialect::Spark, "SELECT `A b` FROM t WHERE c = ''").unwrap(),
            "SELECT `a b` FROM `lake`.`sales.eu`.`t` WHERE c = ''"
        );
        assert!(trino("SELECT 'it''s'").contains("'it''s'"));
    }

    #[test]
    fn what_is_refused() {
        for (sql, reason) in [
            ("SELECT a / b FROM t", "the operator /"),
            ("SELECT a % b FROM t", "the operator %"),
            ("SELECT x FROM t LIMIT 5", "LIMIT"),
            ("SELECT x FROM t FETCH FIRST 5 ROWS ONLY", "LIMIT"),
            (
                "SELECT row_number() OVER (ORDER BY x) FROM t",
                "window functions",
            ),
            ("SELECT substr(x, 0) FROM t", "'SUBSTR(x, 0)'"),
            (
                "SELECT date_trunc('decade', x) FROM t",
                "the function date_trunc",
            ),
            ("SELECT current_date FROM t", "current_date"),
            ("SELECT x FROM t JOIN u USING (x)", "USING"),
            ("SELECT x FROM t NATURAL JOIN u", "NATURAL JOIN"),
            (
                "SELECT x FROM t WHERE x IN (SELECT y FROM u)",
                "queries in expressions",
            ),
            (
                "SELECT (SELECT max(y) FROM u) FROM t",
                "queries in expressions",
            ),
            ("SELECT x FROM t WHERE y LIKE 'a!%' ESCAPE '!'", "ESCAPE"),
            (
                "SELECT x FROM t WHERE y LIKE 'a\\_'",
                "LIKE with such a pattern",
            ),
            ("SELECT CAST('2024-1-1' AS date)", "CAST of a literal"),
            ("SELECT CAST((('abc')) AS integer)", "CAST of a literal"),
            ("SELECT CAST(x AS real) FROM t", "CAST to REAL"),
            ("SELECT TRY_CAST(x AS bigint) FROM t", "TRY_CAST"),
            ("SELECT DATE '2024-1-1'", "the literal DATE"),
            (
                "SELECT TIMESTAMP '2024-01-01 00:00:00 UTC'",
                "the literal TIMESTAMP",
            ),
            ("SELECT 1E3", "a number"),
            ("SELECT sum(x) AS y FROM t HAVING y > 1", "HAVING with 'y'"),
            ("SELECT x FROM t EXCEPT SELECT x FROM u", "EXCEPT"),
            ("SELECT x FROM t TABLESAMPLE BERNOULLI (10)", "TABLESAMPLE"),
            ("SELECT x FROM unnest(ARRAY[1])", "UNNEST"),
            ("SELECT x FROM \"t$snapshots\"", "the name"),
            ("SELECT x FROM a.b.c.d", "the name"),
            ("SELECT x FROM t GROUP BY ROLLUP (x)", "ROLLUP"),
            (
                "WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r",
                "RECURSIVE",
            ),
            ("VALUES (1)", "VALUES"),
            ("DROP TABLE t", "isn't a query"),
            ("SELECT FROM t", "SELECT without columns"),
            ("SELECT (x FROM t", "can't be parsed"),
        ] {
            let error = read(ViewDialect::Trino, sql).unwrap_err();
            assert!(error.contains(reason), "{}: {}", sql, error);
            assert!(error.contains("'trino'"), "{}: {}", sql, error);
        }
        for (sql, reason) in [
            ("SELECT \"a\" FROM t", "a double quote"),
            ("SELECT 'a\\n' FROM t", "a backslash"),
            ("SELECT x FROM t WHERE y = 'it''s'", "two quotes"),
            ("SELECT x FROM t WHERE y LIKE 'it''s%'", "two quotes"),
            ("SELECT 'it' 's'", "the name 's'"),
            (
                "SELECT x FROM t WHERE y > TIMESTAMP '2024-01-01 00:00:00'",
                "the literal",
            ),
            ("SELECT date_trunc('month', x) FROM t", "date_trunc"),
            (
                "SELECT x FROM t LEFT ANTI JOIN u ON t.x = u.x",
                "joins other than",
            ),
            (
                "SELECT x FROM t LATERAL VIEW explode(y) AS z",
                "LATERAL VIEW",
            ),
        ] {
            let error = read(ViewDialect::Spark, sql).unwrap_err();
            assert!(error.contains(reason), "{}: {}", sql, error);
        }
    }
}
