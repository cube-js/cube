use crate::cachestore::{
    CacheRemoveKey, QueueItemStatus, QueueKey, QUEUE_ITEM_EXTERNAL_ID_MAX_LEN,
};
use crate::config::env_parse_positive_lenient;
use crate::iceberg::{names_iceberg, OWN_SOURCE};
use crate::sql::{QueryParameter, QueryParameters};
use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{
    visit_expressions, visit_relations, ColumnDef, CreateIndex, CreateTable, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, ObjectNamePart, ObjectType,
    Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator,
    SetQuantifier, SqlOption, Statement as SQLStatement, Value, ValueWithSpan, Values, VisitMut,
    VisitorMut,
};
use sqlparser::ast::{CreateTableLike, CreateTableLikeKind, CreateTableOptions, IndexColumn};
use sqlparser::dialect::keywords::Keyword;
use sqlparser::dialect::Dialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Span, Token, TokenWithSpan, Tokenizer, Whitespace};
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::OnceLock;

/// Statements that don't use the options are parsed without them, because each one takes some
/// aliases without `AS` for something else.
#[derive(Debug)]
pub struct MySqlDialectWithBackTicks {
    /// Whether aggregates take `FILTER (WHERE ...)`. Not for the alias `filter`.
    aggregate_filters: bool,
    /// Whether `GROUP BY` takes `ROLLUP`, `CUBE` and `GROUPING SETS`. Not for columns with the names
    /// `cube` and `rollup`.
    grouping_sets: bool,
    /// Whether tables take versions. Not for aliases such as `at` and `before`.
    table_versions: bool,
}

impl MySqlDialectWithBackTicks {
    const fn new(options: usize) -> Self {
        Self {
            aggregate_filters: options & 1 != 0,
            grouping_sets: options & 2 != 0,
            table_versions: options & 4 != 0,
        }
    }

    fn with(aggregate_filters: bool, grouping_sets: bool, table_versions: bool) -> &'static Self {
        static DIALECTS: [MySqlDialectWithBackTicks; 8] = [
            MySqlDialectWithBackTicks::new(0),
            MySqlDialectWithBackTicks::new(1),
            MySqlDialectWithBackTicks::new(2),
            MySqlDialectWithBackTicks::new(3),
            MySqlDialectWithBackTicks::new(4),
            MySqlDialectWithBackTicks::new(5),
            MySqlDialectWithBackTicks::new(6),
            MySqlDialectWithBackTicks::new(7),
        ];
        let options = usize::from(aggregate_filters)
            | usize::from(grouping_sets) << 1
            | usize::from(table_versions) << 2;
        &DIALECTS[options]
    }
}

impl Dialect for MySqlDialectWithBackTicks {
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' || ch == '`'
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        (ch >= 'a' && ch <= 'z')
            || (ch >= 'A' && ch <= 'Z')
            || ch == '_'
            || ch == '$'
            || (ch >= '\u{0080}' && ch <= '\u{ffff}')
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.is_identifier_start(ch) || (ch >= '0' && ch <= '9')
    }

    // Behavior we previously had hard-coded into sqlparser
    fn supports_string_literal_backslash_escape(&self) -> bool {
        true
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        self.aggregate_filters
    }

    fn supports_group_by_expr(&self) -> bool {
        self.grouping_sets
    }

    fn supports_table_versioning(&self) -> bool {
        self.table_versions
    }
}

/// Whether the statement may use `FILTER (WHERE ...)`.
fn may_have_aggregate_filters(tokens: &[Token]) -> bool {
    let mut is_after_filter = false;
    for token in tokens {
        match token {
            Token::Whitespace(_) => {}
            Token::LParen if is_after_filter => return true,
            Token::Word(word) => is_after_filter = word.keyword == Keyword::FILTER,
            _ => is_after_filter = false,
        }
    }
    false
}

/// Not all optimizations of queries of Cube Store tables keep the filters of aggregates.
fn check_aggregate_filters(statement: &impl sqlparser::ast::Visit) -> Result<(), ParserError> {
    check_iceberg_only(
        statement,
        "FILTER (WHERE ...) after an aggregate",
        |expr| matches!(expr, Expr::Function(function) if function.filter.is_some()),
    )
}

/// The planner of Cube Store tables doesn't know grouping sets, only that of Iceberg tables does.
fn check_grouping_sets(statement: &impl sqlparser::ast::Visit) -> Result<(), ParserError> {
    check_iceberg_only(
        statement,
        "GROUP BY with ROLLUP, CUBE or GROUPING SETS",
        |expr| {
            matches!(
                expr,
                Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
            )
        },
    )
}

/// Refuses expressions of the feature in statements without Iceberg tables.
fn check_iceberg_only(
    statement: &impl sqlparser::ast::Visit,
    feature: &str,
    is_feature: impl Fn(&Expr) -> bool,
) -> Result<(), ParserError> {
    let is_used = visit_expressions(statement, |expr| match is_feature(expr) {
        true => ControlFlow::Break(()),
        false => ControlFlow::Continue(()),
    })
    .is_break();
    if is_used && !names_iceberg(statement) {
        return Err(ParserError::ParserError(format!(
            "{} is supported for Iceberg tables only",
            feature
        )));
    }
    Ok(())
}

/// Whether the statement may use `ROLLUP (`, `CUBE (` or `GROUPING SETS`. Where no `(` follows, the
/// first two become plain names, because the parser takes them for keywords in any `GROUP BY` if
/// the statement has grouping sets.
fn find_grouping_sets(tokens: &mut [Token]) -> bool {
    let mut found = false;
    let mut before_paren = false;
    let mut before_sets = false;
    // From the end, to know what follows.
    for token in tokens.iter_mut().rev() {
        let mut keyword = Keyword::NoKeyword;
        match token {
            Token::Whitespace(_) => continue,
            Token::Word(word) => {
                keyword = word.keyword;
                match keyword {
                    Keyword::ROLLUP | Keyword::CUBE if before_paren => found = true,
                    Keyword::ROLLUP | Keyword::CUBE => word.keyword = Keyword::NoKeyword,
                    Keyword::GROUPING if before_sets => found = true,
                    _ => {}
                }
            }
            _ => {}
        }
        before_paren = matches!(token, Token::LParen);
        before_sets = keyword == Keyword::SETS;
    }
    found
}

/// Without `FOR`, the parser would take the first word for an alias and skip the rest, so the query
/// would read the latest version. `FOR SYSTEM_TIME AS OF` stands for versions, because no other
/// form takes any expression. Returns whether there were any.
fn rewrite_table_versions(tokens: &mut Vec<Token>, own_tables: &TwoPartNames) -> bool {
    fn is_keyword(token: Option<&Token>, keyword: Keyword) -> bool {
        matches!(token, Some(Token::Word(word)) if word.keyword == keyword)
    }
    fn is_space(token: &Token) -> bool {
        matches!(token, Token::Whitespace(_))
    }

    let mut has_versions = false;
    // From the end, because tokens are added.
    for at in (0..tokens.len()).rev() {
        let is_version = is_keyword(tokens.get(at), Keyword::VERSION);
        let is_time = is_keyword(tokens.get(at), Keyword::TIMESTAMP)
            || is_keyword(tokens.get(at), Keyword::SYSTEM_TIME);
        if !is_version && !is_time {
            continue;
        }
        let mut after = tokens[at + 1..].iter().filter(|token| !is_space(token));
        if !is_keyword(after.next(), Keyword::AS) || !is_keyword(after.next(), Keyword::OF) {
            continue;
        }
        let before = tokens[..at].iter().enumerate().rev();
        let mut before = before.filter(|(_, token)| !is_space(token)).peekable();
        let written_for = before
            .next_if(|(_, token)| is_keyword(Some(token), Keyword::FOR))
            .map(|(place, _)| place);
        // From the last part to the first.
        let mut name = Vec::new();
        while let Some((_, Token::Word(part))) = before.next() {
            name.push(&part.value);
            if before
                .next_if(|(_, token)| **token == Token::Period)
                .is_none()
            {
                break;
            }
        }
        let is_iceberg_table = match name.as_slice() {
            [table, schema] => own_tables.contains(&(schema.to_string(), table.to_string())),
            name => name.len() >= 3,
        };
        if !is_iceberg_table {
            continue;
        }
        if let Some(place) = written_for {
            tokens[place] = Token::Whitespace(Whitespace::Space);
        }
        if is_version {
            let words = ["FOR", "SYSTEM_TIME"].map(Token::make_keyword);
            tokens.splice(at..=at, words);
        } else {
            tokens[at] = Token::make_keyword("TIMESTAMP");
        }
        has_versions = true;
    }
    has_versions
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionedIndexRef {
    pub name: ObjectName,
    pub columns: Vec<Ident>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Statement(SQLStatement),
    CreateTable {
        create_table: SQLStatement,
        partitioned_index: Option<PartitionedIndexRef>,
        indexes: Vec<SQLStatement>,
        locations: Option<Vec<String>>,
        unique_key: Option<Vec<Ident>>,
        aggregates: Option<Vec<(Ident, Ident)>>,
    },
    CreateSchema {
        schema_name: ObjectName,
        if_not_exists: bool,
    },
    CreateSource {
        name: Ident,
        source_type: String,
        credentials: Vec<SqlOption>,
        or_update: bool,
    },
    /// `ALTER TABLE table EXECUTE procedure(argument => value, ...)`
    ExecuteProcedure {
        table: ObjectName,
        procedure: Ident,
        arguments: Vec<(Ident, Value)>,
    },
    Cache(CacheCommand),
    Queue(QueueCommand),
    System(SystemCommand),
    Dump(Box<Query>),
    ExplainAnalyzeDetailed(Box<Query>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RocksStoreName {
    Meta,
    Cache,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CacheCommand {
    Set {
        key: Ident,
        value: String,
        ttl: Option<u32>,
        nx: bool,
    },
    Get {
        key: Ident,
    },
    Keys {
        prefix: Ident,
    },
    Remove {
        identifier: CacheRemoveKey,
    },
    Clear {},
    Incr {
        path: Ident,
    },
}

impl CacheCommand {
    pub fn as_tag_command(&self) -> &'static str {
        match self {
            CacheCommand::Set { .. } => "set",
            CacheCommand::Get { .. } => "get",
            CacheCommand::Keys { .. } => "keys",
            CacheCommand::Remove { .. } => "remove",
            CacheCommand::Clear { .. } => "clear",
            CacheCommand::Incr { .. } => "incr",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueueCommand {
    Add {
        exclusive: bool,
        priority: i64,
        orphaned: Option<u32>,
        key: Ident,
        value: String,
        external_id: Option<String>,
    },
    /// `QUEUE ADD` which also claims the item (moves it to the active status) in the
    /// same atomic operation, when the `concurrency` budget of the prefix allows it.
    AddAndRetrieve {
        exclusive: bool,
        priority: i64,
        orphaned: Option<u32>,
        key: Ident,
        value: String,
        external_id: Option<String>,
        concurrency: u32,
    },
    Get {
        key: QueueKey,
    },
    ToCancel {
        prefix: Ident,
        heartbeat_timeout: Option<u32>,
        orphaned_timeout: Option<u32>,
    },
    List {
        prefix: Ident,
        with_payload: bool,
        status_filter: Option<QueueItemStatus>,
        sort_by_priority: bool,
    },
    Cancel {
        key: QueueKey,
    },
    Heartbeat {
        key: QueueKey,
    },
    Ack {
        key: QueueKey,
        result: Option<String>,
    },
    MergeExtra {
        key: QueueKey,
        payload: String,
    },
    Retrieve {
        key: Ident,
        concurrency: u32,
        extended: bool,
    },
    Result {
        key: QueueKey,
        external_id: Option<String>,
    },
    ResultBlocking {
        key: QueueKey,
        timeout: u64,
    },
    Clear {},
}

impl QueueCommand {
    pub fn as_tag_command(&self) -> &'static str {
        match self {
            QueueCommand::Add { .. } => "add",
            QueueCommand::AddAndRetrieve { .. } => "add_and_retrieve",
            QueueCommand::Get { .. } => "get",
            QueueCommand::ToCancel { .. } => "to_cancel",
            QueueCommand::List { status_filter, .. } => match status_filter {
                Some(QueueItemStatus::Active) => "active",
                Some(QueueItemStatus::Pending) => "pending",
                _ => "list",
            },
            QueueCommand::Cancel { .. } => "cancel",
            QueueCommand::Heartbeat { .. } => "heartbeat",
            QueueCommand::Ack { .. } => "ack",
            QueueCommand::MergeExtra { .. } => "merge_extra",
            QueueCommand::Retrieve { .. } => "retrieve",
            QueueCommand::Result { .. } => "result",
            QueueCommand::ResultBlocking { .. } => "result_blocking",
            QueueCommand::Clear { .. } => "clear",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SystemCommand {
    KillAllJobs,
    Repartition { partition_id: u64 },
    Drop(DropCommand),
    PanicWorker,
    MetaStore(MetaStoreCommand),
    CacheStore(CacheStoreCommand),
}

#[derive(Debug, Clone, PartialEq)]
pub enum DropCommand {
    DropQueryCache,
    DropAllCache,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetaStoreCommand {
    SetCurrent { id: u128 },
    Compaction,
    Healthcheck,
    Truncate,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CacheStoreCommand {
    Compaction,
    Healthcheck,
    Eviction,
    Info,
    Persist,
    Wipe,
    Truncate,
}

type QueryParameterHolder = Option<QueryParameter>;

/// The schema and the table of each name.
pub type TwoPartNames = HashSet<(String, String)>;

/// A statement before it's known which of its tables are Iceberg tables.
pub struct StatementTokens(Vec<Token>);

impl StatementTokens {
    pub fn new(sql: &str) -> Result<Self, ParserError> {
        let dialect = MySqlDialectWithBackTicks::with(false, false, false);
        Ok(Self(Tokenizer::new(dialect, sql).tokenize()?))
    }

    /// Everything that can be the name of a table in a schema. Columns such as `orders.id` look the
    /// same.
    pub fn two_part_names(&self) -> TwoPartNames {
        let mut names = HashSet::new();
        let mut parts: Vec<&str> = Vec::new();
        let mut is_after_period = false;
        let tokens = self.0.iter();
        for token in tokens.filter(|token| !matches!(token, Token::Whitespace(_))) {
            match token {
                Token::Period => is_after_period = true,
                Token::Word(word) => {
                    if !is_after_period {
                        add_two_part_name(&parts, &mut names);
                        parts.clear();
                    }
                    parts.push(&word.value);
                    is_after_period = false;
                }
                _ => {
                    add_two_part_name(&parts, &mut names);
                    parts.clear();
                    is_after_period = false;
                }
            }
        }
        add_two_part_name(&parts, &mut names);
        names
    }
}

fn add_two_part_name(parts: &[&str], names: &mut TwoPartNames) {
    if let [schema, table] = parts {
        names.insert((schema.to_string(), table.to_string()));
    }
}

/// Makes `sales.orders` the name of a table in the source that is always there.
fn add_own_source(name: &mut ObjectName) {
    let source = ObjectNamePart::Identifier(Ident::new(OWN_SOURCE));
    name.0.insert(0, source);
}

pub struct CubeStoreParser<'a> {
    parser: Parser<'a>,
    parameters: Option<Vec<QueryParameterHolder>>,
    placeholder_index: usize,
    /// Whether to check that filters of aggregates are used for Iceberg tables only.
    aggregate_filters: bool,
    /// Whether to check that grouping sets are used for Iceberg tables only.
    grouping_sets: bool,
    /// Tables created with `CREATE EXTERNAL TABLE` that the statement can name.
    own_tables: TwoPartNames,
}

macro_rules! parse_sql_options {
    ($self:expr, { $($name:literal => $body:expr),* $(,)? }) => {{
        const _OPTION_COUNT: usize = { let mut n = 0usize; $( { let _ = $name; n += 1; } )* n };
        const _: () = assert!(_OPTION_COUNT <= 32, "parse_sql_options! supports at most 32 options");

        let mut __seen = [false; _OPTION_COUNT];
        let mut __idx: usize;

        loop {
            __idx = 0;
            $(
                if $self.parse_custom_token($name) {
                    if __seen[__idx] {
                        return Err(ParserError::ParserError(format!(
                            "Duplicate option: {}", $name.to_uppercase()
                        )));
                    }
                    __seen[__idx] = true;
                    $body;
                    continue;
                }
                __idx += 1;
            )*
            break;
        }
    }};
}

/// Nesting the parser accepts inside a single statement. Parsing recurses per level with no
/// stack growth, so this is a budget on the stack it runs on (`CUBESTORE_MAIN_STACK_SIZE`).
const DEFAULT_SQL_PARSER_RECURSION_LIMIT: usize = 128;

pub(crate) fn sql_parser_recursion_limit() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        env_parse_positive_lenient(
            "CUBESTORE_SQL_PARSER_RECURSION_LIMIT",
            DEFAULT_SQL_PARSER_RECURSION_LIMIT,
        )
    })
}

// Shorter time series keep the shape the parser gave them.
const BALANCED_TIME_SERIES_MIN_POINTS: usize = 64;

// Rebuilds the left-deep `UNION ALL` chain of a generated time series into a tree of logarithmic
// depth: every walk of the chain after parsing recurses once per branch and overflows the stack.
struct BalanceTimeSeries;

impl VisitorMut for BalanceTimeSeries {
    type Break = ();

    // The walk visits a query's body only after this returns, so it never descends the chain.
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if is_time_series(&query.body) {
            balance_union_all(&mut query.body);
        }
        ControlFlow::Continue(())
    }
}

fn parse_procedure_table(parser: &mut Parser) -> Result<ObjectName, ParserError> {
    parser.expect_keywords(&[Keyword::ALTER, Keyword::TABLE])?;
    let table = parser.parse_object_name(false)?;
    parser.expect_keyword(Keyword::EXECUTE)?;
    Ok(table)
}

fn is_union_all(op: &SetOperator, quantifier: &SetQuantifier) -> bool {
    *op == SetOperator::Union && *quantifier == SetQuantifier::All
}

// Whether `body` is a long `UNION ALL` of `SELECT to_timestamp('...'), ...` points. Every column
// of such a union is a timestamp, so regrouping it cannot change how the branches are coerced.
fn is_time_series(mut body: &SetExpr) -> bool {
    let mut points = Vec::new();
    while let SetExpr::SetOperation {
        op,
        set_quantifier,
        left,
        right,
    } = body
    {
        if !is_union_all(op, set_quantifier) {
            return false;
        }
        points.push(right.as_ref());
        body = left;
    }
    points.push(body);
    if points.len() < BALANCED_TIME_SERIES_MIN_POINTS {
        return false;
    }
    let width = time_series_point_width(body);
    width.is_some()
        && points
            .iter()
            .all(|point| time_series_point_width(point) == width)
}

fn time_series_point_width(point: &SetExpr) -> Option<usize> {
    let SetExpr::Select(select) = point else {
        return None;
    };
    if !select.from.is_empty() || select.projection.is_empty() {
        return None;
    }
    select
        .projection
        .iter()
        .all(|item| match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                is_timestamp_literal(expr)
            }
            _ => false,
        })
        .then_some(select.projection.len())
}

fn is_timestamp_literal(expr: &Expr) -> bool {
    let Expr::Function(Function {
        name,
        args: FunctionArguments::List(list),
        parameters: FunctionArguments::None,
        filter: None,
        null_treatment: None,
        over: None,
        within_group,
        ..
    }) = expr
    else {
        return false;
    };
    let is_to_timestamp = matches!(name.0.as_slice(), [ObjectNamePart::Identifier(ident)] if ident.value.eq_ignore_ascii_case("to_timestamp"));
    is_to_timestamp
        && within_group.is_empty()
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty()
        && matches!(
            list.args.as_slice(),
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                ValueWithSpan {
                    value: Value::SingleQuotedString(_),
                    ..
                }
            )))]
        )
}

fn balance_union_all(body: &mut SetExpr) {
    let mut branches = Vec::new();
    let mut spine = std::mem::replace(
        body,
        SetExpr::Values(Values {
            explicit_row: false,
            value_keyword: false,
            rows: Vec::new(),
        }),
    );
    loop {
        match spine {
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } if is_union_all(&op, &set_quantifier) => {
                branches.push(*right);
                spine = *left;
            }
            first => {
                branches.push(first);
                break;
            }
        }
    }
    branches.reverse();
    *body = union_all_of(branches);
}

// Keeps the branches in order, so the first one still names the columns.
fn union_all_of(mut branches: Vec<SetExpr>) -> SetExpr {
    if branches.len() == 1 {
        return branches.pop().unwrap();
    }
    let right = branches.split_off(branches.len() / 2);
    SetExpr::SetOperation {
        op: SetOperator::Union,
        set_quantifier: SetQuantifier::All,
        left: Box::new(union_all_of(branches)),
        right: Box::new(union_all_of(right)),
    }
}

impl<'a> CubeStoreParser<'a> {
    pub fn new(sql: &str, parameters: Option<QueryParameters>) -> Result<Self, ParserError> {
        let tokens = StatementTokens::new(sql)?;
        Ok(Self::with_own_tables(tokens, parameters, HashSet::new()))
    }

    /// `own_tables` are those of the `two_part_names` that are Iceberg tables.
    pub fn with_own_tables(
        tokens: StatementTokens,
        parameters: Option<QueryParameters>,
        own_tables: TwoPartNames,
    ) -> Self {
        let mut tokens = tokens.0;
        let aggregate_filters = may_have_aggregate_filters(&tokens);
        let grouping_sets = find_grouping_sets(&mut tokens);
        let table_versions = rewrite_table_versions(&mut tokens, &own_tables);
        let dialect =
            MySqlDialectWithBackTicks::with(aggregate_filters, grouping_sets, table_versions);

        CubeStoreParser {
            parser: Parser::new(dialect)
                .with_recursion_limit(sql_parser_recursion_limit())
                .with_tokens(tokens),
            parameters: parameters
                .map(|parameters| parameters.into_iter().map(|p| Some(p)).collect()),
            placeholder_index: 0,
            aggregate_filters,
            grouping_sets,
            own_tables,
        }
    }

    fn resolve_own_table(&self, name: &mut ObjectName) {
        let [ObjectNamePart::Identifier(schema), ObjectNamePart::Identifier(table)] =
            name.0.as_slice()
        else {
            return;
        };
        let key = (schema.value.clone(), table.value.clone());
        if self.own_tables.contains(&key) {
            add_own_source(name);
        }
    }

    fn resolve_own_tables(&self, statement: &mut impl VisitMut) {
        /// `sales.orders.*` has to name the table as `FROM` does.
        struct ResolveNames<'a, 'b>(&'a CubeStoreParser<'b>);

        impl VisitorMut for ResolveNames<'_, '_> {
            type Break = ();

            fn post_visit_relation(&mut self, name: &mut ObjectName) -> ControlFlow<()> {
                self.0.resolve_own_table(name);
                ControlFlow::Continue(())
            }

            fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
                for item in &mut select.projection {
                    if let SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(name),
                        _,
                    ) = item
                    {
                        self.0.resolve_own_table(name);
                    }
                }
                ControlFlow::Continue(())
            }
        }

        let _ = statement.visit(&mut ResolveNames(self));
    }

    pub fn parse_statement(&mut self) -> Result<Statement, ParserError> {
        let statement = self.parse_any_statement();
        let rest = self.parser.peek_token();
        // A reader could count on a version that is skipped. In a query, the parser stops at it
        // with an error about locks.
        let version = [Keyword::VERSION, Keyword::TIMESTAMP, Keyword::SYSTEM_TIME];
        self.parser.parse_keyword(Keyword::FOR);
        self.parser.parse_one_of_keywords(&version);
        if self.parser.parse_keywords(&[Keyword::AS, Keyword::OF]) {
            return Err(ParserError::ParserError(
                "A version has to follow the name of an Iceberg table and come before the alias, as in 'source.namespace.table FOR VERSION AS OF 1 AS alias'".to_string(),
            ));
        }
        let mut statement = statement?;
        if !self.own_tables.is_empty() {
            match &mut statement {
                // Its names are not visited.
                Statement::Statement(SQLStatement::Drop {
                    object_type: ObjectType::Table,
                    names,
                    ..
                }) => names
                    .iter_mut()
                    .for_each(|name| self.resolve_own_table(name)),
                Statement::Statement(statement)
                | Statement::CreateTable {
                    create_table: statement,
                    ..
                } => self.resolve_own_tables(statement),
                Statement::Dump(query) | Statement::ExplainAnalyzeDetailed(query) => {
                    self.resolve_own_tables(query)
                }
                Statement::ExecuteProcedure { table, .. } => self.resolve_own_table(table),
                _ => {}
            }
        }
        match &statement {
            Statement::Statement(statement)
            | Statement::CreateTable {
                create_table: statement,
                ..
            } => self.check_statement(statement, rest)?,
            Statement::Dump(query) | Statement::ExplainAnalyzeDetailed(query) => {
                self.check_statement(query, rest)?
            }
            _ => {}
        }
        Ok(statement)
    }

    /// `rest` is the first token after the statement.
    fn check_statement(
        &mut self,
        statement: &impl sqlparser::ast::Visit,
        mut rest: TokenWithSpan,
    ) -> Result<(), ParserError> {
        if self.aggregate_filters {
            check_aggregate_filters(statement)?;
        }
        if self.grouping_sets {
            check_grouping_sets(statement)?;
        }
        let is_ended = rest.token == Token::SemiColon;
        if is_ended {
            while self.parser.consume_token(&Token::SemiColon) {}
            rest = self.parser.peek_token();
        }
        if rest.token == Token::EOF {
            return Ok(());
        }
        // Text after other statements was always skipped, and clients may depend on it.
        if names_iceberg(statement) || !is_ended && self.skips_tables(statement) {
            return self.parser.expected("end of statement", rest);
        }
        Ok(())
    }

    /// Whether the statement names no tables because the parser stopped before `FROM`. The query
    /// would return a row that has nothing to do with the tables.
    fn skips_tables(&mut self, statement: &impl sqlparser::ast::Visit) -> bool {
        if visit_relations(statement, |_| ControlFlow::Break(())).is_break() {
            return false;
        }
        loop {
            match self.parser.next_token().token {
                Token::EOF => return false,
                Token::Word(word) if word.keyword == Keyword::FROM => return true,
                _ => {}
            }
        }
    }

    fn parse_any_statement(&mut self) -> Result<Statement, ParserError> {
        match self.parser.peek_token().token {
            Token::Word(w) => match w.keyword {
                _ if w.value.eq_ignore_ascii_case("sys") => {
                    self.parser.next_token();
                    self.parse_system()
                }
                _ if w.value.eq_ignore_ascii_case("queue") => {
                    self.parser.next_token();
                    self.parse_queue()
                }
                Keyword::CACHE => {
                    self.parser.next_token();
                    self.parse_cache()
                }
                Keyword::CREATE => {
                    self.parser.next_token();
                    self.parse_create()
                }
                _ if w.value.eq_ignore_ascii_case("dump") => {
                    self.parser.next_token();
                    let s = self.parse_sql_statement()?;
                    let q = match s {
                        SQLStatement::Query(q) => q,
                        _ => {
                            return Err(ParserError::ParserError(
                                "Expected select query after 'dump'".to_string(),
                            ))
                        }
                    };
                    Ok(Statement::Dump(q))
                }
                _ if self.is_explain_analyze_detailed() => {
                    self.parser.next_token(); // EXPLAIN
                    self.parser.next_token(); // ANALYZE
                    self.parser.next_token(); // DETAILED
                    Ok(Statement::ExplainAnalyzeDetailed(self.parse_sql_query()?))
                }
                Keyword::ALTER => match self.parser.maybe_parse(parse_procedure_table)? {
                    Some(table) => self.parse_procedure(table),
                    None => Ok(Statement::Statement(self.parse_sql_statement()?)),
                },
                _ => Ok(Statement::Statement(self.parse_sql_statement()?)),
            },
            _ => Ok(Statement::Statement(self.parse_sql_statement()?)),
        }
    }

    /// Parses what follows `ALTER TABLE table EXECUTE`.
    fn parse_procedure(&mut self, table: ObjectName) -> Result<Statement, ParserError> {
        let procedure = self.parser.parse_identifier()?;
        let mut arguments = Vec::new();
        if self.parser.consume_token(&Token::LParen) && !self.parser.consume_token(&Token::RParen) {
            arguments = self.parser.parse_comma_separated(|parser| {
                let name = parser.parse_identifier()?;
                parser.expect_token(&Token::RArrow)?;
                Ok((name, parser.parse_value()?.value))
            })?;
            self.parser.expect_token(&Token::RParen)?;
        }
        let next = self.parser.peek_token();
        if !matches!(next.token, Token::EOF | Token::SemiColon) {
            return self
                .parser
                .expected("the end of ALTER TABLE ... EXECUTE", next);
        }
        Ok(Statement::ExecuteProcedure {
            table,
            procedure,
            arguments,
        })
    }

    fn parse_sql_statement(&mut self) -> Result<SQLStatement, ParserError> {
        let mut statement = self.parser.parse_statement()?;
        // A bulk `INSERT ... VALUES` holds no series, and walking it costs a pass over every row.
        let inserts_values = matches!(&statement, SQLStatement::Insert(insert)
            if insert.source.as_ref().is_some_and(|query| matches!(*query.body, SetExpr::Values(_))));
        if !inserts_values {
            let _ = statement.visit(&mut BalanceTimeSeries);
        }
        Ok(statement)
    }

    fn parse_sql_query(&mut self) -> Result<Box<Query>, ParserError> {
        let mut query = self.parser.parse_query()?;
        let _ = query.visit(&mut BalanceTimeSeries);
        Ok(query)
    }

    fn is_explain_analyze_detailed(&self) -> bool {
        fn is_word(token: Token, value: &str) -> bool {
            matches!(token, Token::Word(w) if w.value.eq_ignore_ascii_case(value))
        }
        is_word(self.parser.peek_token().token, "explain")
            && is_word(self.parser.peek_nth_token(1).token, "analyze")
            && is_word(self.parser.peek_nth_token(2).token, "detailed")
    }

    fn parse_queue_key(&mut self) -> Result<QueueKey, ParserError> {
        match self.parser.peek_token().token {
            Token::Placeholder(placeholder) => {
                self.parser.next_token();

                match self.unwrap_placeholder(&placeholder)? {
                    QueryParameter::StringValue(v) => Ok(QueueKey::ByPath(v)),
                    QueryParameter::Int64Value(v) => {
                        let id = QueryParameter::Int64Value(v)
                            .try_as_u64()
                            .map_err(ParserError::ParserError)?;
                        Ok(QueueKey::ById(id))
                    }
                    other => Err(ParserError::ParserError(format!(
                        "Wrong parameters type, actual: {}, expected: string or integer parameter",
                        other.get_type()
                    ))),
                }
            }
            Token::Word(w) => {
                self.parser.next_token();

                Ok(QueueKey::ByPath(w.into_ident(Span::empty()).value))
            }
            Token::SingleQuotedString(v) => {
                self.parser.next_token();

                Ok(QueueKey::ByPath(v))
            }
            _ => Ok(QueueKey::ById(self.parse_integer("id", false)?)),
        }
    }

    pub fn parse_create(&mut self) -> Result<Statement, ParserError> {
        if self.parser.parse_keyword(Keyword::SCHEMA) {
            self.parse_create_schema()
        } else if self.parser.parse_keyword(Keyword::TABLE) {
            self.parse_create_table(false)
        } else if self
            .parser
            .parse_keywords(&[Keyword::EXTERNAL, Keyword::TABLE])
        {
            self.parse_create_table(true)
        } else if self.parser.consume_token(&Token::make_keyword("SOURCE"))
            || self.parser.consume_token(&Token::make_keyword("source"))
        {
            self.parse_create_source()
        } else {
            Ok(Statement::Statement(self.parser.parse_create()?))
        }
    }

    pub fn parse_streaming_source_table(&mut self) -> Result<Vec<ColumnDef>, ParserError> {
        if self.parser.parse_keyword(Keyword::CREATE) && self.parser.parse_keyword(Keyword::TABLE) {
            let CreateTable { columns, .. } =
                self.parser.parse_create_table(false, false, None, false)?;
            Ok(columns)
        } else {
            Err(ParserError::ParserError(
                "source_table param should be CREATE TABLE statement".to_string(),
            ))
        }
    }

    fn unwrap_placeholder(&mut self, placeholder: &str) -> Result<QueryParameter, ParserError> {
        let parameters = if let Some(parameters) = self.parameters.as_mut() {
            parameters
        } else {
            return Err(ParserError::ParserError(
                "Empty parameters, please send parameters within query".to_string(),
            ));
        };

        let placeholder_index = if placeholder.len() > 1 && placeholder[0..1] == *"$" {
            return Err(ParserError::ParserError(
                "Named placeholder are not supported, please use ?".to_string(),
            ));
        } else {
            let n = self.placeholder_index;

            self.placeholder_index += 1;

            n
        };

        if parameters.len() <= placeholder_index {
            return Err(ParserError::ParserError(format!(
                "Placeholder index is out of bound, actual: {}, parameters length: {}",
                placeholder_index,
                parameters.len()
            )));
        }

        if let Some(v) = parameters[placeholder_index].take() {
            Ok(v)
        } else {
            return Err(ParserError::ParserError(
                "Empty parameters, please send parameters within query".to_string(),
            ));
        }
    }

    fn parse_literal_string(&mut self) -> Result<String, ParserError> {
        if let Token::Placeholder(placeholder) = self.parser.peek_token().token {
            self.parser.next_token();

            match self.unwrap_placeholder(&placeholder)? {
                QueryParameter::StringValue(s) => Ok(s),
                other => Err(ParserError::ParserError(format!(
                    "Wrong parameters type, actual: {}, expected: string parameter",
                    other.get_type()
                ))),
            }
        } else {
            self.parser.parse_literal_string()
        }
    }

    fn parse_external_id(&mut self) -> Result<String, ParserError> {
        let external_id = self.parse_literal_string()?;
        if external_id.len() > QUEUE_ITEM_EXTERNAL_ID_MAX_LEN {
            return Err(ParserError::ParserError(format!(
                "external_id exceeds maximum allowed length of {} characters",
                QUEUE_ITEM_EXTERNAL_ID_MAX_LEN
            )));
        }

        Ok(external_id)
    }

    fn parse_identifier(&mut self) -> Result<Ident, ParserError> {
        if let Token::Placeholder(placeholder) = self.parser.peek_token().token {
            self.parser.next_token();

            match self.unwrap_placeholder(&placeholder)? {
                QueryParameter::StringValue(value) => Ok(Ident {
                    value,
                    quote_style: None,
                    span: Span::empty(),
                }),
                other => Err(ParserError::ParserError(format!(
                    "Wrong parameters type, actual: {}, expected: string parameter",
                    other.get_type()
                ))),
            }
        } else {
            self.parser.parse_identifier()
        }
    }

    fn parse_cache(&mut self) -> Result<Statement, ParserError> {
        let method = match self.parser.next_token().token {
            Token::Word(w) => w.value.to_ascii_lowercase(),
            other => {
                return Err(ParserError::ParserError(format!(
                    "Invalid token: {}, expected Word (command)",
                    other
                )))
            }
        };

        let command = match method.as_str() {
            "set" => {
                let nx = self.parse_custom_token(&"nx");
                let ttl = if self.parse_custom_token(&"ttl") {
                    Some(self.parse_integer("ttl", false)?)
                } else {
                    None
                };

                CacheCommand::Set {
                    key: self.parse_identifier()?,
                    value: self.parse_literal_string()?,
                    ttl,
                    nx,
                }
            }
            "get" => CacheCommand::Get {
                key: self.parse_identifier()?,
            },
            "keys" => CacheCommand::Keys {
                prefix: self.parse_identifier()?,
            },
            "incr" => CacheCommand::Incr {
                path: self.parse_identifier()?,
            },
            "remove" => CacheCommand::Remove {
                identifier: CacheRemoveKey::parse(self.parse_identifier()?.value)
                    .map_err(|e| ParserError::ParserError(e.message))?,
            },
            "clear" => CacheCommand::Clear {},
            other => {
                return Err(ParserError::ParserError(format!(
                    "Unknown cache command: {}, available: SET|GET|KEYS|INCR|REMOVE|CLEAR",
                    other
                )))
            }
        };

        Ok(Statement::Cache(command))
    }

    fn parse_integer<R: num::Integer + std::str::FromStr>(
        &mut self,
        var_name: &str,
        allow_negative: bool,
    ) -> Result<R, ParserError>
    where
        <R as std::str::FromStr>::Err: std::fmt::Display,
    {
        if let Token::Placeholder(placeholder) = self.parser.peek_token().token {
            self.parser.next_token();

            return match self.unwrap_placeholder(&placeholder)? {
                QueryParameter::Int64Value(value) => {
                    value.to_string().parse::<R>().map_err(|err| {
                        ParserError::ParserError(format!(
                            "{} must be a valid integer, error: {}",
                            var_name, err
                        ))
                    })
                }
                other => Err(ParserError::ParserError(format!(
                    "Wrong parameters type, actual: {}, expected: int64 parameter",
                    other.get_type()
                ))),
            };
        }

        let is_negative = match self.parser.peek_token().token {
            Token::Minus => {
                self.parser.next_token();
                true
            }
            _ => false,
        };

        match self.parser.parse_number_value()?.value {
            Value::Number(var, false) => {
                let value = if is_negative {
                    "-".to_string() + &var
                } else {
                    var
                };

                if is_negative && !allow_negative {
                    return Err(ParserError::ParserError(format!(
                        "{} must be a positive integer, actual: {}",
                        var_name, value
                    )));
                }

                value.parse::<R>().map_err(|err| {
                    ParserError::ParserError(format!(
                        "{} must be a valid integer, error: {}",
                        var_name, err
                    ))
                })
            }
            x => {
                return Err(ParserError::ParserError(format!(
                    "{} must be a valid integer, actual: {:?}",
                    var_name, x
                )))
            }
        }
    }

    pub fn parse_drop(&mut self) -> Result<Statement, ParserError> {
        if self.parse_custom_token("query") && self.parse_custom_token("cache") {
            Ok(Statement::System(SystemCommand::Drop(
                DropCommand::DropQueryCache,
            )))
        } else if self.parse_custom_token("cache") {
            Ok(Statement::System(SystemCommand::Drop(
                DropCommand::DropAllCache,
            )))
        } else {
            Err(ParserError::ParserError("Unknown drop command".to_string()))
        }
    }

    pub fn parse_cachestore(&mut self) -> Result<Statement, ParserError> {
        let command = if self.parse_custom_token("compaction") {
            CacheStoreCommand::Compaction
        } else if self.parse_custom_token("persist") {
            CacheStoreCommand::Persist
        } else if self.parse_custom_token("eviction") {
            CacheStoreCommand::Eviction
        } else if self.parse_custom_token("info") {
            CacheStoreCommand::Info
        } else if self.parse_custom_token("healthcheck") {
            CacheStoreCommand::Healthcheck
        } else if self.parse_custom_token("wipe") {
            CacheStoreCommand::Wipe
        } else if self.parse_custom_token("truncate") {
            CacheStoreCommand::Truncate
        } else {
            return Err(ParserError::ParserError(
                "Unknown cachestore command".to_string(),
            ));
        };

        Ok(Statement::System(SystemCommand::CacheStore(command)))
    }

    pub fn parse_metastore(&mut self) -> Result<Statement, ParserError> {
        let command = if self.parse_custom_token("set_current") {
            MetaStoreCommand::SetCurrent {
                id: self.parse_integer("metastore snapshot id", false)?,
            }
        } else if self.parse_custom_token("compaction") {
            MetaStoreCommand::Compaction
        } else if self.parse_custom_token("healthcheck") {
            MetaStoreCommand::Healthcheck
        } else if self.parse_custom_token("truncate") {
            MetaStoreCommand::Truncate
        } else {
            return Err(ParserError::ParserError(
                "Unknown metastore command".to_string(),
            ));
        };

        Ok(Statement::System(SystemCommand::MetaStore(command)))
    }

    fn parse_queue(&mut self) -> Result<Statement, ParserError> {
        let method = match self.parser.next_token().token {
            Token::Word(w) => w.value.to_ascii_lowercase(),
            other => {
                return Err(ParserError::ParserError(format!(
                    "Invalid token: {}, expected Word (command)",
                    other
                )))
            }
        };

        let command = match method.as_str() {
            "add" => {
                let mut exclusive = false;
                let mut priority = 0i64;
                let mut orphaned: Option<u32> = None;
                let mut external_id: Option<String> = None;

                parse_sql_options!(self, {
                    "exclusive" => { exclusive = true },
                    "priority" => { priority = self.parse_integer("priority", true)? },
                    "orphaned" => { orphaned = Some(self.parse_integer("orphaned", false)?) },
                    "external_id" => { external_id = Some(self.parse_external_id()?) },
                });

                QueueCommand::Add {
                    exclusive,
                    priority,
                    orphaned,
                    key: self.parse_identifier()?,
                    value: self.parse_literal_string()?,
                    external_id,
                }
            }
            "add_and_retrieve" => {
                let mut exclusive = false;
                let mut priority = 0i64;
                let mut orphaned: Option<u32> = None;
                let mut external_id: Option<String> = None;

                parse_sql_options!(self, {
                    "exclusive" => { exclusive = true },
                    "priority" => { priority = self.parse_integer("priority", true)? },
                    "orphaned" => { orphaned = Some(self.parse_integer("orphaned", false)?) },
                    "external_id" => { external_id = Some(self.parse_external_id()?) },
                });

                QueueCommand::AddAndRetrieve {
                    exclusive,
                    priority,
                    orphaned,
                    key: self.parse_identifier()?,
                    value: self.parse_literal_string()?,
                    external_id,
                    concurrency: self.parse_integer("concurrency", false)?,
                }
            }
            "cancel" => QueueCommand::Cancel {
                key: self.parse_queue_key()?,
            },
            "heartbeat" => QueueCommand::Heartbeat {
                key: self.parse_queue_key()?,
            },
            "ack" => {
                let key = self.parse_queue_key()?;
                let result = if self.parser.parse_keyword(Keyword::NULL) {
                    None
                } else {
                    Some(self.parse_literal_string()?)
                };

                QueueCommand::Ack { key, result }
            }
            "merge_extra" => QueueCommand::MergeExtra {
                key: self.parse_queue_key()?,
                payload: self.parser.parse_literal_string()?,
            },
            "get" => QueueCommand::Get {
                key: self.parse_queue_key()?,
            },
            "stalled" => {
                let heartbeat_timeout = Some(self.parse_integer("heartbeat timeout", false)?);

                QueueCommand::ToCancel {
                    prefix: self.parser.parse_identifier()?,
                    orphaned_timeout: None,
                    heartbeat_timeout,
                }
            }
            "orphaned" => {
                let orphaned_timeout = Some(self.parse_integer("orphaned timeout", false)?);

                QueueCommand::ToCancel {
                    prefix: self.parser.parse_identifier()?,
                    heartbeat_timeout: None,
                    orphaned_timeout,
                }
            }
            "to_cancel" => {
                let heartbeat_timeout = Some(self.parse_integer("heartbeat timeout", false)?);
                let orphaned_timeout = Some(self.parse_integer("orphaned timeout", false)?);

                QueueCommand::ToCancel {
                    prefix: self.parser.parse_identifier()?,
                    heartbeat_timeout,
                    orphaned_timeout,
                }
            }
            "pending" => {
                let with_payload = self.parse_custom_token(&"with_payload");

                QueueCommand::List {
                    prefix: self.parser.parse_identifier()?,
                    with_payload,
                    status_filter: Some(QueueItemStatus::Pending),
                    sort_by_priority: true,
                }
            }
            "active" => {
                let with_payload = self.parse_custom_token(&"with_payload");

                QueueCommand::List {
                    prefix: self.parser.parse_identifier()?,
                    with_payload,
                    status_filter: Some(QueueItemStatus::Active),
                    sort_by_priority: false,
                }
            }
            "list" => {
                let with_payload = self.parse_custom_token(&"with_payload");

                QueueCommand::List {
                    prefix: self.parser.parse_identifier()?,
                    with_payload,
                    status_filter: None,
                    sort_by_priority: true,
                }
            }
            "retrieve" => {
                // for backward compatibility
                let extended = self.parse_custom_token("extended");
                let concurrency = if self.parse_custom_token(&"concurrency") {
                    self.parse_integer("concurrency", false)?
                } else {
                    1
                };

                QueueCommand::Retrieve {
                    key: self.parser.parse_identifier()?,
                    extended,
                    concurrency,
                }
            }
            "result" => {
                let external_id = if self.parse_custom_token("external_id") {
                    Some(self.parse_external_id()?)
                } else {
                    None
                };

                QueueCommand::Result {
                    key: self.parse_queue_key()?,
                    external_id,
                }
            }
            "result_blocking" => {
                let timeout = self.parse_integer(&"timeout", false)?;

                QueueCommand::ResultBlocking {
                    timeout,
                    key: self.parse_queue_key()?,
                }
            }
            "clear" => QueueCommand::Clear {},
            other => {
                return Err(ParserError::ParserError(format!(
                    "Unknown queue command: {}",
                    other
                )))
            }
        };

        Ok(Statement::Queue(command))
    }

    fn parse_system(&mut self) -> Result<Statement, ParserError> {
        if self.parse_custom_token("kill")
            && self.parser.parse_keywords(&[Keyword::ALL])
            && self.parse_custom_token("jobs")
        {
            Ok(Statement::System(SystemCommand::KillAllJobs))
        } else if self.parse_custom_token("repartition") {
            Ok(Statement::System(SystemCommand::Repartition {
                partition_id: self.parse_integer("partition id", false)?,
            }))
        } else if self.parse_custom_token("drop") {
            self.parse_drop()
        } else if self.parse_custom_token("metastore") {
            self.parse_metastore()
        } else if self.parse_custom_token("cachestore") {
            self.parse_cachestore()
        } else if self.parse_custom_token("panic") && self.parse_custom_token("worker") {
            Ok(Statement::System(SystemCommand::PanicWorker))
        } else {
            Err(ParserError::ParserError(
                "Unknown system command".to_string(),
            ))
        }
    }

    fn parse_custom_token(&mut self, token: &str) -> bool {
        if let Token::Word(w) = self.parser.peek_token().token {
            if w.value.eq_ignore_ascii_case(token) {
                self.parser.next_token();
                true
            } else {
                false
            }
        } else {
            false
        }
    }

    /// `is_external` tables are Iceberg tables. Without a source they go to the storage of Cube
    /// Store.
    pub fn parse_create_table(&mut self, is_external: bool) -> Result<Statement, ParserError> {
        let allow_unquoted_hyphen = false;
        let if_not_exists =
            self.parser
                .parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let mut name = self.parser.parse_object_name(allow_unquoted_hyphen)?;
        match name.0.len() {
            1 if is_external => {
                return Err(ParserError::ParserError(format!(
                    "Name the schema of the external table '{name}' too, as in 'CREATE EXTERNAL TABLE schema.{name}'"
                )))
            }
            2 if is_external => add_own_source(&mut name),
            _ => self.resolve_own_table(&mut name),
        }

        let like = if self.parser.parse_keyword(Keyword::LIKE)
            || self.parser.parse_keyword(Keyword::ILIKE)
        {
            self.parser.parse_object_name(allow_unquoted_hyphen).ok()
        } else {
            None
        };

        // parse optional column list (schema)
        let (columns, constraints) = self.parser.parse_columns()?;

        // SQLite supports `WITHOUT ROWID` at the end of `CREATE TABLE`
        let without_rowid = self
            .parser
            .parse_keywords(&[Keyword::WITHOUT, Keyword::ROWID]);

        // PostgreSQL supports `WITH ( options )`, before `AS`
        let with_options = self.parser.parse_options(Keyword::WITH)?;
        let table_properties = self.parser.parse_options(Keyword::TBLPROPERTIES)?;
        // Cube Store tables have no table properties and ignore them.
        if name.0.len() >= 3 && !with_options.is_empty() && !table_properties.is_empty() {
            return Err(ParserError::ParserError(
                "Set the properties of an iceberg table in WITH or in TBLPROPERTIES, not in both"
                    .to_string(),
            ));
        }

        let partition_by = if self
            .parser
            .parse_keywords(&[Keyword::PARTITION, Keyword::BY])
        {
            Some(Box::new(self.parser.parse_expr()?))
        } else {
            None
        };

        // Parse optional `AS ( query )`
        let query = if self.parser.parse_keyword(Keyword::AS) {
            Some(self.parse_sql_query()?)
        } else {
            None
        };

        let unique_key = if self.parser.parse_keywords(&[Keyword::UNIQUE, Keyword::KEY]) {
            self.parser.expect_token(&Token::LParen)?;
            let res = Some(
                self.parser
                    .parse_comma_separated(|p| p.parse_identifier())?,
            );
            self.parser.expect_token(&Token::RParen)?;
            res
        } else {
            None
        };

        let aggregates = if self.parse_custom_token("aggregations") {
            self.parser.expect_token(&Token::LParen)?;
            let res = self.parser.parse_comma_separated(|p| {
                let func = p.parse_identifier()?;
                p.expect_token(&Token::LParen)?;
                let column = p.parse_identifier()?;
                p.expect_token(&Token::RParen)?;
                Ok((func, column))
            })?;
            self.parser.expect_token(&Token::RParen)?;
            Some(res)
        } else {
            None
        };

        let mut indexes = Vec::new();

        loop {
            if self.parse_custom_token("aggregate") {
                self.parser.expect_keyword(Keyword::INDEX)?;
                indexes.push(self.parse_with_index(name.clone(), true)?);
            } else if self.parser.parse_keyword(Keyword::INDEX) {
                indexes.push(self.parse_with_index(name.clone(), false)?);
            } else {
                break;
            }
        }

        let partitioned_index = if self.parser.parse_keywords(&[
            Keyword::ADD,
            Keyword::TO,
            Keyword::PARTITIONED,
            Keyword::INDEX,
        ]) {
            let name = self.parser.parse_object_name(true)?;
            self.parser.expect_token(&Token::LParen)?;
            let columns = self
                .parser
                .parse_comma_separated(|t| Parser::parse_identifier(t))?;
            self.parser.expect_token(&Token::RParen)?;
            Some(PartitionedIndexRef { name, columns })
        } else {
            None
        };

        let locations = if self.parser.parse_keyword(Keyword::LOCATION) {
            Some(
                self.parser
                    .parse_comma_separated(|p| p.parse_literal_string())?,
            )
        } else {
            None
        };

        // Cube Store tables have always ignored what comes after.
        if name.0.len() >= 3 {
            let next = self.parser.peek_token();
            if next.token != Token::EOF && next.token != Token::SemiColon {
                return self
                    .parser
                    .expected("the end of CREATE TABLE of an iceberg table", next);
            }
        }

        Ok(Statement::CreateTable {
            create_table: SQLStatement::CreateTable(
                CreateTableBuilder::new(name)
                    .columns(columns)
                    .constraints(constraints)
                    .table_options(if !with_options.is_empty() {
                        CreateTableOptions::With(with_options)
                    } else if !table_properties.is_empty() {
                        CreateTableOptions::TableProperties(table_properties)
                    } else {
                        CreateTableOptions::None
                    })
                    .partition_by(partition_by)
                    .if_not_exists(if_not_exists)
                    .external(locations.is_some())
                    .query(query)
                    .without_rowid(without_rowid)
                    .like(like.map(|name| {
                        CreateTableLikeKind::Plain(CreateTableLike {
                            name,
                            defaults: None,
                        })
                    }))
                    .build(),
            ),
            indexes,
            aggregates,
            partitioned_index,
            locations,
            unique_key,
        })
    }

    pub fn parse_with_index(
        &mut self,
        table_name: ObjectName,
        is_aggregate: bool,
    ) -> Result<SQLStatement, ParserError> {
        let index_name = self.parser.parse_object_name(true)?;
        self.parser.expect_token(&Token::LParen)?;
        let columns = self
            .parser
            .parse_comma_separated(Parser::parse_order_by_expr)?;
        self.parser.expect_token(&Token::RParen)?;
        //TODO I use unique flag for aggregate index for reusing CreateIndex struct. When adding another type of index, we will need to parse it into a custom structure
        Ok(SQLStatement::CreateIndex(CreateIndex {
            name: Some(index_name),
            table_name,
            using: None,
            columns: columns
                .into_iter()
                .map(|column| IndexColumn {
                    column,
                    operator_class: None,
                })
                .collect(),
            unique: is_aggregate,
            concurrently: false,
            if_not_exists: false,
            include: vec![],
            nulls_distinct: None,
            with: vec![],
            predicate: None,
            index_options: vec![],
            alter_options: vec![],
        }))
    }

    fn parse_create_schema(&mut self) -> Result<Statement, ParserError> {
        let if_not_exists =
            self.parser
                .parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let schema_name = self.parser.parse_object_name(false)?;
        Ok(Statement::CreateSchema {
            schema_name,
            if_not_exists,
        })
    }

    fn parse_create_source(&mut self) -> Result<Statement, ParserError> {
        let or_update = self.parser.parse_keywords(&[Keyword::OR, Keyword::UPDATE]);
        let name = self.parser.parse_identifier()?;
        self.parser.expect_keyword(Keyword::AS)?;
        let source_type = self.parser.parse_literal_string()?;
        let credentials = self.parser.parse_options(Keyword::VALUES)?;
        Ok(Statement::CreateSource {
            name,
            or_update,
            credentials,
            source_type,
        })
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::CubeError;
    use sqlparser::ast::Statement as SQLStatement;

    fn parse_stmt(query: &str) -> Result<Statement, CubeError> {
        let mut parser = CubeStoreParser::new(query, None)?;
        Ok(parser.parse_statement()?)
    }

    #[test]
    fn grouping_sets_are_for_iceberg_tables() {
        for grouping in ["ROLLUP(a, b)", "cube (a)", "GROUPING SETS ((a), ())"] {
            let sql = |table: &str| format!("SELECT a FROM {table} GROUP BY {grouping}");
            for statement in [
                "",
                "INSERT INTO lake.db.u ",
                "CREATE TABLE lake.db.u AS ",
                "EXPLAIN ",
                "EXPLAIN ANALYZE DETAILED ",
            ] {
                parse_stmt(&(statement.to_string() + &sql("lake.db.t"))).unwrap();
            }
            for statement in [
                "",
                "CREATE TABLE s.u AS ",
                "DUMP ",
                "EXPLAIN ANALYZE DETAILED ",
            ] {
                let statement = statement.to_string() + &sql("s.t");
                let error = parse_stmt(&statement).unwrap_err();
                assert!(error.message.contains("Iceberg tables only"), "{}", error);
            }
        }
        // Names of columns, tables and functions.
        for sql in [
            "SELECT cube, rollup FROM s.t GROUP BY cube, rollup",
            "SELECT `cube` FROM s.cube AS cube (cube) GROUP BY `cube`",
            "SELECT rollup(a) FROM s.t GROUP BY 1",
            "SELECT cube FROM s.t AS cube (cube) GROUP BY cube",
            "WITH rollup (rollup) AS (SELECT a FROM s.t) SELECT rollup FROM rollup GROUP BY rollup",
            "SELECT cube, rollup, a FROM lake.db.t GROUP BY cube, ROLLUP (rollup, a)",
        ] {
            parse_stmt(sql).unwrap();
        }
    }

    #[test]
    fn filters_of_aggregates() {
        let filtered = "SELECT count(*) FILTER (WHERE a > 1) FROM";
        for (table, parsed) in [
            ("lake.db.t", "lake.db.t"),
            (
                "lake.db.t FOR VERSION AS OF 1",
                "lake.db.t FOR SYSTEM_TIME AS OF 1",
            ),
        ] {
            let sql = format!("{} {}", filtered, table);
            let Statement::Statement(statement) = parse_stmt(&sql).unwrap() else {
                panic!("Expected a query")
            };
            assert_eq!(statement.to_string(), format!("{} {}", filtered, parsed));
        }
        for sql in [
            format!("{} s.t", filtered),
            format!("EXPLAIN {} s.t", filtered),
            format!("EXPLAIN ANALYZE DETAILED {} s.t", filtered),
            format!("SELECT 1 FROM s.t WHERE a IN ({} s.t)", filtered),
        ] {
            let error = parse_stmt(&sql).unwrap_err().to_string();
            assert!(error.contains("for Iceberg tables only"), "{}", error);
        }
        for sql in [
            "SELECT count(*) filter FROM s.t",
            "SELECT count(*) AS filter FROM (SELECT 1) t",
            "SELECT filter, count(*) FROM s.t WHERE filter IN (1) GROUP BY filter",
        ] {
            let Statement::Statement(statement) = parse_stmt(sql).unwrap() else {
                panic!("Expected a query")
            };
            let statement = statement.to_string();
            assert_eq!(
                statement.matches("filter").count(),
                sql.matches("filter").count()
            );
        }
    }

    #[test]
    fn text_after_iceberg_statements_is_refused() {
        for sql in [
            "SELECT count(*) QUALIFIED (a) FROM lake.db.t",
            "SELECT count(*) QUALIFIED (a) FROM s.t",
            "SELECT a FROM lake.db.t LIMIT 1 SELECT 2",
            "EXPLAIN SELECT a FROM lake.db.t; SELECT 2",
            "INSERT INTO lake.db.t SELECT a FROM s.t more text",
        ] {
            let error = parse_stmt(sql).map(|_| sql).unwrap_err().to_string();
            assert!(error.contains("end of statement"), "{}: {}", sql, error);
        }
        for sql in [
            "SELECT a FROM lake.db.t;",
            "SELECT a FROM s.t more text",
            "SELECT 1; SELECT a FROM s.t",
        ] {
            parse_stmt(sql).unwrap();
        }
    }

    #[test]
    fn parse_truncate_and_clear_commands() -> Result<(), CubeError> {
        // New low-level whole-store wipes.
        match parse_stmt("SYS CACHESTORE TRUNCATE")? {
            Statement::System(SystemCommand::CacheStore(CacheStoreCommand::Truncate)) => {}
            s => panic!("Expected SYS CACHESTORE TRUNCATE, got {:?}", s),
        }
        match parse_stmt("SYS METASTORE TRUNCATE")? {
            Statement::System(SystemCommand::MetaStore(MetaStoreCommand::Truncate)) => {}
            s => panic!("Expected SYS METASTORE TRUNCATE, got {:?}", s),
        }

        // Renamed logical per-table empties (were CACHE/QUEUE TRUNCATE).
        match parse_stmt("CACHE CLEAR")? {
            Statement::Cache(CacheCommand::Clear {}) => {}
            s => panic!("Expected CACHE CLEAR, got {:?}", s),
        }
        match parse_stmt("QUEUE CLEAR")? {
            Statement::Queue(QueueCommand::Clear {}) => {}
            s => panic!("Expected QUEUE CLEAR, got {:?}", s),
        }

        // The old keywords must no longer parse.
        assert!(parse_stmt("CACHE TRUNCATE").is_err());
        assert!(parse_stmt("QUEUE TRUNCATE").is_err());

        Ok(())
    }

    #[test]
    fn parse_cache_remove() -> Result<(), CubeError> {
        let parse = |key: &str| match parse_stmt(&format!("CACHE REMOVE '{}'", key)) {
            Ok(Statement::Cache(CacheCommand::Remove { identifier })) => identifier,
            s => panic!("Expected CACHE REMOVE, got {:?}", s),
        };

        assert_eq!(parse("a:b:*"), CacheRemoveKey::ByPrefix("a:b".to_string()));

        for key in ["a:b", "a:", "a"] {
            assert_eq!(parse(key), CacheRemoveKey::Key(key.to_string()));
        }

        for key in ["a*", ":*"] {
            assert!(parse_stmt(&format!("CACHE REMOVE '{}'", key)).is_err());
        }

        Ok(())
    }

    #[test]
    fn parse_explain_variants() -> Result<(), CubeError> {
        match parse_stmt("EXPLAIN ANALYZE DETAILED SELECT 1")? {
            Statement::ExplainAnalyzeDetailed(_) => {}
            s => panic!("Expected ExplainAnalyzeDetailed, got {:?}", s),
        }
        // The DETAILED interception must not affect plain EXPLAIN / EXPLAIN ANALYZE.
        match parse_stmt("EXPLAIN ANALYZE SELECT 1")? {
            Statement::Statement(SQLStatement::Explain { analyze: true, .. }) => {}
            s => panic!("Expected Explain with analyze, got {:?}", s),
        }
        match parse_stmt("EXPLAIN SELECT 1")? {
            Statement::Statement(SQLStatement::Explain { analyze: false, .. }) => {}
            s => panic!("Expected Explain without analyze, got {:?}", s),
        }
        Ok(())
    }

    #[test]
    fn parse_aggregate_index() -> Result<(), CubeError> {
        let query = "CREATE TABLE foo.Orders (
            id int,
            platform varchar(255),
            age int,
            gender varchar(2),
            count int,
            max_id int
            )
            UNIQUE KEY (id, platform, age, gender)
            AGGREGATIONS(sum(count), max(max_id))
            INDEX index1 (platform, age)
            AGGREGATE INDEX aggr_index (platform, age)
            INDEX index2 (age, platform )
            ;";
        let res = parse_stmt(query)?;
        match res {
            Statement::CreateTable {
                indexes,
                aggregates,
                ..
            } => {
                let aggregates = aggregates.as_ref().expect("aggregates should be present");
                assert_eq!(aggregates[0].0.value, "sum".to_string());
                assert_eq!(aggregates[0].1.value, "count".to_string());
                assert_eq!(aggregates[1].0.value, "max".to_string());
                assert_eq!(aggregates[1].1.value, "max_id".to_string());

                assert_eq!(indexes.len(), 3);

                let ind = &indexes[0];
                if let SQLStatement::CreateIndex(CreateIndex {
                    columns, unique, ..
                }) = ind
                {
                    assert_eq!(columns.len(), 2);
                    assert_eq!(unique, &false);
                } else {
                    panic!("Expected CreateIndex");
                }

                let ind = &indexes[1];
                if let SQLStatement::CreateIndex(CreateIndex {
                    columns, unique, ..
                }) = ind
                {
                    assert_eq!(columns.len(), 2);
                    assert_eq!(unique, &true);
                } else {
                    panic!("Expected CreateIndex");
                }
            }
            _ => panic!("Expected CreateTable"),
        }

        Ok(())
    }

    #[test]
    fn external_tables() {
        let tokens = |sql: &str| StatementTokens::new(sql).unwrap();
        let name = |schema: &str, table: &str| (schema.to_string(), table.to_string());
        let names = tokens(
            "SELECT o.id, a.b.c, 1.5, x FROM lake.db.t, \"a.b\" . `T` o WHERE f(s.t) = 'q.r'",
        )
        .two_part_names();
        let expected = [name("o", "id"), name("a.b", "T"), name("s", "t")];
        assert_eq!(names, HashSet::from(expected));

        let parse = |sql: &str| {
            let known = HashSet::from([name("db", "t"), name("db", "t$files")]);
            CubeStoreParser::with_own_tables(tokens(sql), None, known).parse_statement()
        };
        let to_sql = |sql: &str| match parse(sql).unwrap() {
            Statement::Statement(statement)
            | Statement::CreateTable {
                create_table: statement,
                ..
            } => statement.to_string(),
            Statement::Dump(query) | Statement::ExplainAnalyzeDetailed(query) => query.to_string(),
            x => panic!("Unexpected statement {:?}", x),
        };
        for sql in [
            "SELECT db.t.a FROM db.t WHERE a IN (SELECT a FROM db.t$files)",
            "WITH t AS (SELECT * FROM db.t) SELECT * FROM t",
            "INSERT INTO db.t VALUES (1)",
            "DELETE FROM db.t WHERE a = 1",
            "UPDATE db.t SET a = 1",
            "MERGE INTO db.t USING db.t AS s ON true WHEN MATCHED THEN DELETE",
            "DROP TABLE db.t",
            "ANALYZE db.t",
            "EXPLAIN SELECT * FROM db.t",
            "CREATE TABLE db.t (a INT)",
        ] {
            let in_source = |keyword: &str, sql: String| {
                sql.replace(
                    &format!("{} db.t", keyword),
                    &format!("{} cubestore.db.t", keyword),
                )
            };
            let expected = ["FROM", "INTO", "USING", "UPDATE", "TABLE", "ANALYZE"]
                .iter()
                .fold(sql.to_string(), |sql, keyword| in_source(keyword, sql));
            assert_eq!(to_sql(sql), expected);
        }
        for sql in [
            "DUMP SELECT * FROM db.t",
            "EXPLAIN ANALYZE DETAILED SELECT * FROM db.t",
        ] {
            assert_eq!(to_sql(sql), "SELECT * FROM cubestore.db.t");
        }
        assert_eq!(
            to_sql("SELECT db.t.*, db.u.* FROM db.t"),
            "SELECT cubestore.db.t.*, db.u.* FROM cubestore.db.t"
        );
        // Other tables keep their names.
        let sql = "SELECT * FROM db.u JOIN lake.db.t ON true";
        assert_eq!(to_sql(sql), sql);
        // Versions and text at the end are checked for the known table only.
        let sql = "SELECT * FROM db.t VERSION AS OF 1";
        assert!(to_sql(sql).contains("FROM cubestore.db.t FOR SYSTEM_TIME AS OF 1"));
        assert!(parse("SELECT * FROM db.u VERSION AS OF 1").is_err());
        // So are grouping sets.
        assert!(parse("SELECT a FROM db.t GROUP BY ROLLUP(a)").is_ok());
        assert!(parse("SELECT a FROM db.u GROUP BY ROLLUP(a)").is_err());
        assert!(parse("SELECT * FROM db.t; x").is_err());
        assert!(parse("SELECT * FROM db.u; x").is_ok());

        let create = |table: &str| to_sql(&format!("CREATE EXTERNAL TABLE {} (a INT)", table));
        assert_eq!(create("db.new"), "CREATE TABLE cubestore.db.new (a INT)");
        for (table, expected) in [("db.t", "cubestore.db.t"), ("db.u", "db.u")] {
            match parse(&format!("ALTER TABLE {} EXECUTE expire_snapshots", table)).unwrap() {
                Statement::ExecuteProcedure { table, .. } => {
                    assert_eq!(table.to_string(), expected)
                }
                x => panic!("Unexpected statement {:?}", x),
            }
        }
        assert_eq!(create("lake.db.t"), "CREATE TABLE lake.db.t (a INT)");
        assert!(parse("CREATE EXTERNAL TABLE t (a INT)").is_err());
        assert!(parse("CREATE EXTERNAL TABLE db.new (a INT) STORED AS PARQUET").is_err());
    }

    #[test]
    fn parse_queue_add_options_any_order() -> Result<(), CubeError> {
        // Original order: EXCLUSIVE PRIORITY ORPHANED
        let res = parse_stmt("QUEUE ADD EXCLUSIVE PRIORITY 1 ORPHANED 60 'key' 'value'")?;
        match res {
            Statement::Queue(QueueCommand::Add {
                exclusive,
                priority,
                orphaned,
                ..
            }) => {
                assert!(exclusive);
                assert_eq!(priority, 1);
                assert_eq!(orphaned, Some(60));
            }
            _ => panic!("Expected QueueCommand::Add"),
        }

        let res = parse_stmt("QUEUE ADD PRIORITY 5 EXCLUSIVE 'key' 'value'")?;
        match res {
            Statement::Queue(QueueCommand::Add {
                exclusive,
                priority,
                orphaned,
                ..
            }) => {
                assert!(exclusive);
                assert_eq!(priority, 5);
                assert_eq!(orphaned, None);
            }
            _ => panic!("Expected QueueCommand::Add"),
        }

        let res = parse_stmt("QUEUE ADD ORPHANED 120 PRIORITY -3 'key' 'value'")?;
        match res {
            Statement::Queue(QueueCommand::Add {
                exclusive,
                priority,
                orphaned,
                ..
            }) => {
                assert!(!exclusive);
                assert_eq!(priority, -3);
                assert_eq!(orphaned, Some(120));
            }
            _ => panic!("Expected QueueCommand::Add"),
        }

        // No options at all
        let res = parse_stmt("QUEUE ADD 'key' 'value'")?;
        match res {
            Statement::Queue(QueueCommand::Add {
                exclusive,
                priority,
                orphaned,
                ..
            }) => {
                assert!(!exclusive);
                assert_eq!(priority, 0);
                assert_eq!(orphaned, None);
            }
            _ => panic!("Expected QueueCommand::Add"),
        }

        Ok(())
    }

    #[test]
    fn parse_queue_add_and_retrieve() -> Result<(), CubeError> {
        let res = parse_stmt("QUEUE ADD_AND_RETRIEVE 'key' 'value' 4")?;
        match res {
            Statement::Queue(QueueCommand::AddAndRetrieve {
                exclusive,
                priority,
                orphaned,
                key,
                value,
                external_id,
                concurrency,
            }) => {
                assert!(!exclusive);
                assert_eq!(priority, 0);
                assert_eq!(orphaned, None);
                assert_eq!(key.value, "key");
                assert_eq!(value, "value");
                assert_eq!(external_id, None);
                assert_eq!(concurrency, 4);
            }
            _ => panic!("Expected QueueCommand::AddAndRetrieve"),
        }

        let res = parse_stmt(
            "QUEUE ADD_AND_RETRIEVE ORPHANED 60 EXCLUSIVE PRIORITY -3 EXTERNAL_ID 'ext' 'key' 'value' 1",
        )?;
        match res {
            Statement::Queue(QueueCommand::AddAndRetrieve {
                exclusive,
                priority,
                orphaned,
                external_id,
                concurrency,
                ..
            }) => {
                assert!(exclusive);
                assert_eq!(priority, -3);
                assert_eq!(orphaned, Some(60));
                assert_eq!(external_id, Some("ext".to_string()));
                assert_eq!(concurrency, 1);
            }
            _ => panic!("Expected QueueCommand::AddAndRetrieve"),
        }

        let res = parse_stmt("QUEUE ADD_AND_RETRIEVE 'key' 'value'");
        assert!(res.is_err(), "expected parse error, got: {:?}", res);

        Ok(())
    }

    #[test]
    fn versions_belong_to_iceberg_tables() -> Result<(), CubeError> {
        let parse = |sql: &str| CubeStoreParser::new(sql, None)?.parse_statement();
        // The library writes the alias before the version.
        for (sql, parsed) in [
            (
                "SELECT * FROM a.\"b.c\".d for version /* 1 */ as of 5 AS x JOIN a.b.d ON true",
                "SELECT * FROM a.\"b.c\".d AS x FOR SYSTEM_TIME AS OF 5 JOIN a.b.d ON true",
            ),
            (
                "SELECT * FROM a.b.c FOR TIMESTAMP AS OF now() - 1 x",
                "SELECT * FROM a.b.c x TIMESTAMP AS OF now() - 1",
            ),
            (
                "SELECT * FROM a.b.c VERSION AS OF 'x' JOIN a.b.c TIMESTAMP AS OF now()",
                "SELECT * FROM a.b.c FOR SYSTEM_TIME AS OF 'x' JOIN a.b.c TIMESTAMP AS OF now()",
            ),
            (
                "SELECT * FROM a.b.c FOR SYSTEM_TIME AS OF now()",
                "SELECT * FROM a.b.c TIMESTAMP AS OF now()",
            ),
            // These are aliases, whatever else they mean to the parser library.
            (
                "SELECT at.x, 'a.b.c FOR VERSION AS OF 1' AS version FROM a.b at JOIN a.b.c version ON true",
                "SELECT at.x, 'a.b.c FOR VERSION AS OF 1' AS version FROM a.b at JOIN a.b.c version ON true",
            ),
        ] {
            let statement = match parse(sql)? {
                Statement::Statement(statement) => statement.to_string(),
                x => panic!("Unexpected {:?}", x),
            };
            assert_eq!(statement, parsed);
        }
        for sql in [
            "SELECT * FROM a.b FOR VERSION AS OF 5",
            "SELECT * FROM b FOR TIMESTAMP AS OF now()",
            "SELECT * FROM a.b FOR SYSTEM_TIME AS OF now()",
            "SELECT * FROM a.b.c x FOR VERSION AS OF 5",
            "SELECT * FROM a.b.c x VERSION AS OF 5",
            "SELECT * FROM a.b.c AS x TIMESTAMP AS OF now() WHERE true",
            "SELECT * FROM a.b VERSION AS OF 5",
            "CREATE TABLE a.b.d AS SELECT * FROM a.b.c x VERSION AS OF 5",
            "EXPLAIN SELECT * FROM a.b.c x SYSTEM_TIME AS OF now()",
            "SELECT * FROM a.b.c FOR",
            "DROP TABLE a.b.c FOR VERSION AS OF 5",
            "DROP TABLE a.b.c VERSION AS OF 5",
            "DROP TABLE a.b.c FOR TIMESTAMP AS OF now()",
            "DROP TABLE a.b FOR VERSION AS OF 5",
            "DROP TABLE a.b FOR TIMESTAMP AS OF now()",
        ] {
            assert!(parse(sql).is_err(), "{}", sql);
        }
        for sql in [
            "SELECT * FROM a.b.c x FOR VERSION AS OF 5",
            "SELECT * FROM a.b.c AS x FOR TIMESTAMP AS OF now()",
            "SELECT * FROM a.b FOR VERSION AS OF 5",
        ] {
            let error = parse(sql).unwrap_err().to_string();
            assert!(error.contains("A version has to follow"), "{}", error);
        }
        Ok(())
    }

    #[test]
    fn parse_queue_add_and_retrieve_placeholders() -> Result<(), CubeError> {
        let mut parser = CubeStoreParser::new(
            "QUEUE ADD_AND_RETRIEVE ? ? ?",
            Some(vec![
                QueryParameter::StringValue("key".to_string()),
                QueryParameter::StringValue("value".to_string()),
                QueryParameter::Int64Value(8),
            ]),
        )?;

        match parser.parse_statement()? {
            Statement::Queue(QueueCommand::AddAndRetrieve {
                key,
                value,
                concurrency,
                ..
            }) => {
                assert_eq!(key.value, "key");
                assert_eq!(value, "value");
                assert_eq!(concurrency, 8);
            }
            other => panic!("Expected QueueCommand::AddAndRetrieve, actual: {:?}", other),
        }

        Ok(())
    }

    #[test]
    fn parse_queue_external_id_max_len() -> Result<(), CubeError> {
        let max_id = "x".repeat(QUEUE_ITEM_EXTERNAL_ID_MAX_LEN);
        let too_long_id = "x".repeat(QUEUE_ITEM_EXTERNAL_ID_MAX_LEN + 1);

        // The limit is inclusive
        match parse_stmt(&format!("QUEUE ADD EXTERNAL_ID '{}' 'key' 'value'", max_id))? {
            Statement::Queue(QueueCommand::Add { external_id, .. }) => {
                assert_eq!(external_id, Some(max_id.clone()));
            }
            other => panic!("Expected QueueCommand::Add, actual: {:?}", other),
        }

        match parse_stmt(&format!(
            "QUEUE ADD_AND_RETRIEVE EXTERNAL_ID '{}' 'key' 'value' 1",
            max_id
        ))? {
            Statement::Queue(QueueCommand::AddAndRetrieve { external_id, .. }) => {
                assert_eq!(external_id, Some(max_id.clone()));
            }
            other => panic!("Expected QueueCommand::AddAndRetrieve, actual: {:?}", other),
        }

        match parse_stmt(&format!("QUEUE RESULT EXTERNAL_ID '{}' 'key'", max_id))? {
            Statement::Queue(QueueCommand::Result { external_id, .. }) => {
                assert_eq!(external_id, Some(max_id.clone()));
            }
            other => panic!("Expected QueueCommand::Result, actual: {:?}", other),
        }

        for query in [
            format!("QUEUE ADD EXTERNAL_ID '{}' 'key' 'value'", too_long_id),
            format!(
                "QUEUE ADD_AND_RETRIEVE EXTERNAL_ID '{}' 'key' 'value' 1",
                too_long_id
            ),
            format!("QUEUE RESULT EXTERNAL_ID '{}' 'key'", too_long_id),
        ] {
            let res = parse_stmt(&query);
            assert!(res.is_err(), "expected parse error for: {}", query);

            let msg = res.unwrap_err().to_string();
            assert!(
                msg.contains("external_id exceeds maximum allowed length"),
                "unexpected error for {}: {}",
                query,
                msg
            );
        }

        // Values coming from parameters are validated too
        {
            let mut parser = CubeStoreParser::new(
                "QUEUE ADD EXTERNAL_ID ? 'key' 'value'",
                Some(vec![QueryParameter::StringValue(too_long_id)]),
            )?;

            let res = parser.parse_statement();
            assert!(res.is_err(), "expected parse error, got: {:?}", res);

            let msg = res.unwrap_err().to_string();
            assert!(
                msg.contains("external_id exceeds maximum allowed length"),
                "unexpected error: {}",
                msg
            );
        }

        Ok(())
    }

    #[test]
    fn parse_queue_add_duplicate_option_error() -> Result<(), CubeError> {
        let res = parse_stmt("QUEUE ADD PRIORITY 1 PRIORITY 2 'key' 'value'");
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Duplicate option: PRIORITY"));

        let res = parse_stmt("QUEUE ADD EXCLUSIVE EXCLUSIVE 'key' 'value'");
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Duplicate option: EXCLUSIVE"));

        let res = parse_stmt("QUEUE ADD_AND_RETRIEVE ORPHANED 1 ORPHANED 2 'key' 'value' 1");
        assert!(res.is_err());
        assert!(res
            .unwrap_err()
            .to_string()
            .contains("Duplicate option: ORPHANED"));

        Ok(())
    }

    #[test]
    fn parse_placeholder_index_out_of_bounds() -> Result<(), CubeError> {
        // Two placeholders but only one parameter supplied — second placeholder
        // must return a ParserError, not panic with index-out-of-bounds.
        {
            let mut parser = CubeStoreParser::new(
                "QUEUE ACK ? ?",
                Some(vec![QueryParameter::StringValue("a".to_string())]),
            )?;

            let res = parser.parse_statement();
            assert!(res.is_err(), "expected parse error, got: {:?}", res);

            let msg = res.unwrap_err().to_string();
            assert!(
                msg.contains("Placeholder index is out of bound"),
                "unexpected error: {}",
                msg
            );
        }

        // Zero placeholders consumed but a placeholder is present in SQL with
        // empty parameters list — must error, not panic.
        {
            let mut parser = CubeStoreParser::new("QUEUE ACK ?", Some(vec![]))?;

            let res = parser.parse_statement();
            assert!(res.is_err(), "expected parse error, got: {:?}", res);

            let msg = res.unwrap_err().to_string();
            assert!(
                msg.contains("Placeholder index is out of bound"),
                "unexpected error: {}",
                msg
            );
        }

        Ok(())
    }

    #[test]
    fn parse_metastore_set_current() -> Result<(), CubeError> {
        let res = parse_stmt("sys MeTasTore SEt_Current 1671235558783")?;
        match res {
            Statement::System(SystemCommand::MetaStore(MetaStoreCommand::SetCurrent { id })) => {
                assert_eq!(id, 1671235558783);
            }
            _ => panic!("Expected MetaStore SetCurrent"),
        }

        Ok(())
    }

    /// Nesting a generated query easily reaches, and well past `sqlparser`'s own default of 50.
    fn nested_expression_query(levels: usize) -> String {
        let mut expr = String::from("sum(amount)");
        for _ in 0..levels {
            expr = format!("({} + 1)", expr);
        }
        format!("SELECT category, {} FROM s.t GROUP BY 1", expr)
    }

    /// Recursive descent means the budget is only usable on a stack that fits it, so parse on
    /// the size `cubestore-main` gives its threads rather than whatever the harness provides.
    fn parse_on_a_main_sized_stack(query: String) -> Result<(), CubeError> {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || parse_stmt(&query).map(|_| ()))
            .unwrap()
            .join()
            .expect("parsing must not exhaust the stack")
    }

    /// A nesting depth `sqlparser`'s own default of 50 rejects outright.
    #[test]
    fn parse_deeply_nested_expression() {
        parse_on_a_main_sized_stack(nested_expression_query(100)).unwrap();
    }

    /// Past the budget the message has to say so: depth is the one thing the caller can act on.
    #[test]
    fn parse_over_recursion_limit_names_nesting() {
        let err = parse_on_a_main_sized_stack(nested_expression_query(200))
            .expect_err("200 levels is past any budget this node accepts");

        let message = err.to_string();
        assert!(
            message.contains("nested too deeply"),
            "message must name nesting as the cause, got: {}",
            message
        );
        assert!(
            message.contains("CUBESTORE_SQL_PARSER_RECURSION_LIMIT"),
            "message must name the knob that raises the budget, got: {}",
            message
        );
        assert_eq!(
            err.cause,
            crate::CubeErrorCauseType::User,
            "a query the user has to flatten is not an internal error"
        );
    }

    fn time_series_point(i: usize) -> String {
        format!(
            "SELECT to_timestamp('2017-01-01T00:{:02}:{:02}.000') date_from, \
             to_timestamp('2017-01-01T00:{:02}:{:02}.999') date_to",
            i / 60,
            i % 60,
            i / 60,
            i % 60
        )
    }

    fn time_series(points: usize) -> Vec<String> {
        (0..points).map(time_series_point).collect()
    }

    fn query_body(statement: Statement) -> SetExpr {
        match statement {
            Statement::Statement(SQLStatement::Query(query)) => *query.body,
            other => panic!("expected a query, got {:?}", other),
        }
    }

    fn set_operation_depth(body: &SetExpr) -> usize {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                1 + set_operation_depth(left).max(set_operation_depth(right))
            }
            _ => 0,
        }
    }

    fn depth_of(query: &str) -> usize {
        set_operation_depth(&query_body(parse_stmt(query).unwrap()))
    }

    fn branches_in_order(body: &SetExpr, out: &mut Vec<String>) {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                branches_in_order(left, out);
                branches_in_order(right, out);
            }
            branch => out.push(branch.to_string()),
        }
    }

    // Cloning or printing a 4,000-branch chain as the parser builds it overflows a 4 MiB stack.
    #[test]
    fn parse_wide_time_series_into_a_shallow_tree() {
        std::thread::Builder::new()
            .stack_size(4 * 1024 * 1024)
            .spawn(|| {
                let points = time_series(4000);
                let body = query_body(parse_stmt(&points.join(" UNION ALL ")).unwrap());
                assert!(set_operation_depth(&body) <= 12);

                let mut in_order = Vec::new();
                branches_in_order(&body, &mut in_order);
                let expected = points
                    .iter()
                    .map(|p| query_body(parse_stmt(p).unwrap()).to_string())
                    .collect::<Vec<_>>();
                assert_eq!(in_order, expected);

                let _ = body.clone().to_string();
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn parse_insert_of_a_wide_time_series_into_a_shallow_tree() {
        let query = format!(
            "INSERT INTO s.series (date_from, date_to) {}",
            time_series(100).join(" UNION ALL ")
        );
        match parse_stmt(&query).unwrap() {
            Statement::Statement(SQLStatement::Insert(insert)) => {
                assert!(set_operation_depth(&insert.source.unwrap().body) <= 7)
            }
            other => panic!("expected an insert, got {:?}", other),
        }
    }

    #[test]
    fn parse_short_time_series_keeps_its_shape() {
        assert_eq!(depth_of(&time_series(63).join(" UNION ALL ")), 62);
    }

    // Regrouping is safe only where every column is a timestamp: branches of different types are
    // coerced pairwise, so their grouping decides the result type of each value.
    #[test]
    fn parse_wide_union_all_of_other_values_keeps_its_shape() {
        let numbers = (0..100)
            .map(|i| format!("SELECT {} AS n", i))
            .collect::<Vec<_>>();
        assert_eq!(depth_of(&numbers.join(" UNION ALL ")), 99);

        let mut with_a_number = time_series(99);
        with_a_number.push(
            "SELECT to_timestamp('2017-01-02T00:00:00.000') date_from, 1 date_to".to_string(),
        );
        assert_eq!(depth_of(&with_a_number.join(" UNION ALL ")), 99);

        let mut with_a_table = time_series(99);
        with_a_table.push("SELECT date_from, date_to FROM s.series".to_string());
        assert_eq!(depth_of(&with_a_table.join(" UNION ALL ")), 99);

        let distinct = format!(
            "{} UNION {}",
            time_series(99).join(" UNION ALL "),
            time_series_point(99)
        );
        assert_eq!(depth_of(&distinct), 99);
    }
}
