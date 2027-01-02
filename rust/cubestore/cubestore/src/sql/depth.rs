//! How deep a statement gets. Most of what works on a query recurses over it, so a long chain such as
//! `a + b + c` can overflow the stack, which ends the process.

use crate::sql::parser::{BALANCED_TABLES_MIN_COUNT, BALANCED_TIME_SERIES_MIN_POINTS};
use sqlparser::keywords::Keyword;
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;

/// In release builds, the first chains that overflow the stack of 8 MiB have 5600 operators, 2600
/// times `UNION` or as many queries of `WITH`. What the views of a query add is limited on its own.
const MAX_DEPTH: usize = 4000;
const DEPTH_OF_JOIN: usize = 2;
/// `INTERVAL INTERVAL '1' DAY` is no valid query, but the parser recurses without its own limit. In
/// some dialects, each `INTERVAL` also doubles its time.
const DEPTH_OF_INTERVAL: usize = 100;
/// The parser drops a union without balancing it if there is an error after it. In release builds,
/// that overflows the stack from between 250 thousand and 600 thousand on.
const MAX_BALANCED_BRANCHES: usize = 100_000;

/// Refuses statements that could overflow the stack.
pub fn check_depth(tokens: &[Token]) -> Result<(), ParserError> {
    match depth_of(without_balanced_unions(tokens), DEPTH_OF_JOIN) > MAX_DEPTH {
        true => check_depth_without_balancing(tokens),
        false => Ok(()),
    }
}

/// For what isn't parsed by `CubeStoreParser`.
pub fn check_depth_without_balancing(tokens: &[Token]) -> Result<(), ParserError> {
    if depth_of(tokens, DEPTH_OF_JOIN) <= MAX_DEPTH {
        return Ok(());
    }
    Err(ParserError::ParserError(format!(
        "A statement can have up to about {} operators in a row, where UNION, JOIN and a query of WITH count as {}. Use IN with a list of values instead of a chain of OR, or divide the query",
        MAX_DEPTH, DEPTH_OF_JOIN
    )))
}

/// Whether the last token ended an operand. Many keywords can be names of columns too, as in `a + by`.
#[derive(Clone, Copy, Default, PartialEq)]
enum Operand {
    #[default]
    No,
    /// After a keyword that comes before an operand, or is one itself
    Maybe,
    Yes,
}

const MAX_CLAUSES: usize = 8;

/// What is between two parentheses, or `CASE` and `END`.
#[derive(Default)]
struct Level {
    is_case: bool,
    operand: Operand,
    /// After `OPERATOR`, up to the end of its parentheses.
    is_naming_operator: bool,
    /// After `IS` that follows an operand, up to the `DISTINCT` of `IS NOT DISTINCT FROM`.
    is_comparing: bool,
    has_select: bool,
    /// How many clauses the last `SELECT` has, such as `WHERE`. A chain that has them as names of
    /// columns has more.
    clauses: usize,
    unions: usize,
    /// The queries of `WITH`, because each can read the one before.
    queries: usize,
    /// Since the last `UNION`.
    joins: usize,
    is_in_from: bool,
    /// Since the last comma, with keywords that may be an operator.
    ors: usize,
    ands: usize,
    /// Those that bind more than `AND`, since the last `AND` or `OR`.
    operators: usize,
    nested: usize,
    /// Those of `BETWEEN` that come without their `AND`.
    betweens: usize,
    /// Of the terms of `AND` and `OR` before this one.
    deepest_term: usize,
    deepest_and: usize,
    /// Of what is before the last comma.
    deepest: usize,
    deepest_joins: usize,
    /// Open `<` of types, such as `ARRAY<INT>`.
    types: usize,
}

impl Level {
    fn end_term(&mut self) {
        self.deepest_term = self.deepest_term.max(self.operators + self.nested);
        self.operators = 0;
        self.nested = 0;
        self.betweens = 0;
    }

    fn end_and(&mut self) {
        self.end_term();
        self.deepest_and = self.deepest_and.max(self.ands + self.deepest_term);
        self.ands = 0;
        self.deepest_term = 0;
    }

    fn end_expression(&mut self) {
        self.end_and();
        self.deepest = self.deepest.max(self.ors + self.deepest_and);
        self.ors = 0;
        self.deepest_and = 0;
        self.types = 0;
    }

    fn end_select(&mut self) {
        self.end_expression();
        self.deepest_joins = self.deepest_joins.max(self.joins);
        self.joins = 0;
        self.is_in_from = false;
        self.has_select = false;
        self.clauses = 0;
    }

    fn levels(mut self, depth_of_join: usize) -> usize {
        self.end_select();
        self.deepest + (self.queries + self.unions + self.deepest_joins) * depth_of_join + 1
    }

    fn add_word(&mut self, word: Keyword, before: Keyword) {
        let operand = self.operand;
        let is_first_when = (before, word) == (Keyword::CASE, Keyword::WHEN);
        let is_comparing = std::mem::take(&mut self.is_comparing);
        match (before, word) {
            (_, Keyword::IS) => self.is_comparing = operand == Operand::Yes,
            (Keyword::IS, Keyword::NOT) | (Keyword::IS | Keyword::NOT, Keyword::DISTINCT) => {
                self.is_comparing = is_comparing
            }
            // `a IS DISTINCT FROM b`, where `IS` was counted. It doesn't start a clause.
            (Keyword::DISTINCT, Keyword::FROM) if is_comparing => {
                self.operand = Operand::No;
                return;
            }
            _ => {}
        }
        if follows_operand(word) && operand != Operand::Yes && !is_first_when {
            if operand == Operand::Maybe {
                self.add_clause_or_column(word);
            }
            self.operand = Operand::Maybe;
            return;
        }
        self.operand = match word {
            Keyword::SELECT if !self.has_select => Operand::No,
            Keyword::DISTINCT | Keyword::ALL
                if before == Keyword::SELECT && operand == Operand::No =>
            {
                Operand::No
            }
            word if follows_operand(word) || is_operator(word) && word != Keyword::NOTNULL => {
                Operand::No
            }
            word if comes_before_operand(word) => Operand::Maybe,
            _ => Operand::Yes,
        };
        if matches!(
            word,
            Keyword::FROM | Keyword::WHERE | Keyword::HAVING | Keyword::BY
        ) {
            self.clauses += 1;
            if self.clauses > MAX_CLAUSES {
                self.ors += 1;
                return;
            }
        }
        match word {
            Keyword::SELECT => self.has_select = true,
            Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT | Keyword::MINUS => {
                self.end_select();
                self.unions += 1;
            }
            Keyword::JOIN => {
                self.end_expression();
                self.joins += 1;
            }
            Keyword::FROM => {
                self.end_expression();
                self.is_in_from = true;
            }
            Keyword::WHERE | Keyword::HAVING | Keyword::BY => {
                self.end_expression();
                self.is_in_from = false;
            }
            Keyword::WHEN | Keyword::THEN | Keyword::ELSE if self.is_case => self.end_expression(),
            Keyword::OR => {
                self.end_and();
                self.ors += 1;
            }
            Keyword::AND if self.betweens > 0 => self.betweens -= 1,
            Keyword::AND => {
                self.end_term();
                self.ands += 1;
            }
            Keyword::BETWEEN => {
                self.operators += 1;
                self.betweens += 1;
            }
            Keyword::INTERVAL if before == Keyword::INTERVAL => self.operators += DEPTH_OF_INTERVAL,
            word => {
                self.is_naming_operator |= word == Keyword::OPERATOR;
                self.operators += usize::from(is_operator(word));
            }
        }
    }

    /// After `SELECT a zone`, `UNION` is one. After `SELECT a AT TIME ZONE`, it's a column. So this
    /// counts it as both, and doesn't start again with what was counted before.
    fn add_clause_or_column(&mut self, word: Keyword) {
        self.ors += 1;
        match word {
            Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT | Keyword::MINUS => {
                self.unions += 1;
                self.has_select = false;
                self.clauses = 0;
            }
            Keyword::JOIN => self.joins += 1,
            Keyword::FROM => self.is_in_from = true,
            _ => {}
        }
    }

    fn add_symbol(&mut self, token: &Token) {
        self.operand = match token {
            // Can be the end of a type.
            Token::Gt | Token::ShiftRight if self.types > 0 => Operand::Maybe,
            // The columns, or the rows in `count(*)`
            Token::Mul if self.operand == Operand::No => Operand::Yes,
            // Comes after its operand in Postgres.
            Token::ExclamationMark => Operand::Maybe,
            token if is_symbol_of_operator(token) => Operand::No,
            _ => Operand::Yes,
        };
        let closed = match token {
            Token::Gt => 1,
            Token::ShiftRight => 2,
            _ => 0,
        };
        self.types = self.types.saturating_sub(closed);
        self.operators += usize::from(is_symbol_of_operator(token));
    }
}

/// The parser itself limits parentheses, but builds a level for each operator of `a + b + c`.
pub fn depth_of<'a>(tokens: impl IntoIterator<Item = &'a Token>, depth_of_join: usize) -> usize {
    let mut outer: Vec<Level> = Vec::new();
    let mut level = Level::default();
    let mut before = Keyword::NoKeyword;
    let close = |level: &mut Level, outer: &mut Vec<Level>| {
        // The parser refuses what doesn't match.
        if let Some(parent) = outer.pop() {
            let nested = std::mem::replace(level, parent).levels(depth_of_join);
            level.nested = level.nested.max(nested);
            level.operand = match level.is_naming_operator {
                true => Operand::No,
                false => Operand::Yes,
            };
            level.is_naming_operator = false;
        }
    };
    let mut is_after_period = false;
    let mut is_alias = false;
    let tokens = tokens.into_iter();
    for token in tokens.filter(|token| !matches!(token, Token::Whitespace(_))) {
        let word = match token {
            // `t.by` is a column.
            Token::Word(word) if !is_after_period => word.keyword,
            _ => Keyword::NoKeyword,
        };
        let is_part = std::mem::replace(&mut is_after_period, *token == Token::Period);
        // Without an operand before it, `AS` can be the name of a column.
        let was_alias = std::mem::replace(
            &mut is_alias,
            word == Keyword::AS && level.operand == Operand::Yes,
        );
        match token {
            // `t.*`, or a name such as the one in `a AS union`
            Token::Mul if is_part => level.operand = Operand::Yes,
            Token::Word(_) if was_alias && !matches!(word, Keyword::SELECT | Keyword::WITH) => {
                level.operand = Operand::Yes
            }
            Token::LParen | Token::LBracket | Token::LBrace => {
                level.queries += usize::from(is_query_of_with(before));
                // Subscripts follow each other without an operator.
                level.operators += usize::from(*token == Token::LBracket);
                outer.push(std::mem::take(&mut level));
            }
            Token::RParen | Token::RBracket | Token::RBrace => {
                while level.is_case {
                    close(&mut level, &mut outer);
                }
                close(&mut level, &mut outer);
            }
            Token::Word(_) if word == Keyword::CASE => {
                let case = Level {
                    is_case: true,
                    ..Level::default()
                };
                outer.push(std::mem::replace(&mut level, case));
            }
            Token::Word(_)
                if word == Keyword::END && level.is_case && level.operand != Operand::No =>
            {
                close(&mut level, &mut outer)
            }
            // The comma of `x::STRUCT<a INT, b INT> + y` doesn't end the expression.
            Token::Comma if level.types == 0 => {
                level.end_expression();
                level.joins += usize::from(level.is_in_from);
                level.operand = Operand::No;
            }
            Token::Word(_) => {
                // Then `case` was the name of a column.
                while word == Keyword::FROM && level.is_case && before != Keyword::DISTINCT {
                    close(&mut level, &mut outer);
                }
                level.add_word(word, before);
            }
            Token::Period => {}
            token => {
                level.types += usize::from(*token == Token::Lt && takes_types(before));
                level.add_symbol(token);
            }
        }
        before = word;
    }
    let levels = level.levels(depth_of_join);
    outer.into_iter().rev().fold(levels, |levels, outer| {
        outer.levels(depth_of_join).saturating_add(levels)
    })
}

/// In `WITH a AS (SELECT 1), b AS MATERIALIZED (SELECT 2)`
fn is_query_of_with(before: Keyword) -> bool {
    matches!(before, Keyword::AS | Keyword::MATERIALIZED)
}

/// Keywords that come after an expression, or between two of them.
fn follows_operand(word: Keyword) -> bool {
    matches!(
        word,
        Keyword::UNION
            | Keyword::INTERSECT
            | Keyword::EXCEPT
            | Keyword::MINUS
            | Keyword::JOIN
            | Keyword::FROM
            | Keyword::WHERE
            | Keyword::HAVING
            | Keyword::BY
            | Keyword::WHEN
            | Keyword::THEN
            | Keyword::ELSE
            | Keyword::OR
            | Keyword::AND
            | Keyword::BETWEEN
    )
}

fn comes_before_operand(word: Keyword) -> bool {
    matches!(
        word,
        Keyword::SELECT
            | Keyword::DISTINCT
            | Keyword::ALL
            | Keyword::ANY
            | Keyword::SOME
            | Keyword::ON
            | Keyword::SET
            | Keyword::VALUES
            | Keyword::RETURNING
            | Keyword::LIMIT
            | Keyword::OFFSET
            | Keyword::INTERVAL
            | Keyword::ZONE
            | Keyword::ESCAPE
            | Keyword::TO
            | Keyword::BINARY
            | Keyword::PRIOR
    )
}

fn takes_types(keyword: Keyword) -> bool {
    matches!(keyword, Keyword::STRUCT | Keyword::ARRAY | Keyword::MAP)
}

/// Everything that can follow an expression and take it as a part of a longer one.
fn is_operator(word: Keyword) -> bool {
    matches!(
        word,
        Keyword::NOT
            | Keyword::XOR
            | Keyword::IS
            | Keyword::NOTNULL
            | Keyword::IN
            | Keyword::OVERLAPS
            | Keyword::LIKE
            | Keyword::ILIKE
            | Keyword::RLIKE
            | Keyword::REGEXP
            | Keyword::MATCH
            | Keyword::SIMILAR
            | Keyword::MEMBER
            | Keyword::OPERATOR
            | Keyword::DIV
            | Keyword::AT
            | Keyword::COLLATE
            | Keyword::PIVOT
            | Keyword::UNPIVOT
            | Keyword::MATCH_RECOGNIZE
    )
}

/// In doubt, a token counts.
fn is_symbol_of_operator(token: &Token) -> bool {
    !matches!(
        token,
        Token::Whitespace(_)
            | Token::Comma
            | Token::Period
            | Token::SemiColon
            | Token::EOF
            | Token::Number(_, _)
            | Token::Placeholder(_)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
    )
}

/// Leaves out generated time series and the partitions of pre-aggregations, because the parser makes
/// flat trees of them.
fn without_balanced_unions(tokens: &[Token]) -> Vec<&Token> {
    let is_space = |token: &&Token| matches!(token, Token::Whitespace(_));
    let tokens: Vec<_> = tokens.iter().filter(|token| !is_space(token)).collect();
    let is_word =
        |token: &Token, keyword| matches!(token, Token::Word(word) if word.keyword == keyword);
    let has = |tokens: &[&Token], keyword| tokens.iter().any(|token| is_word(token, keyword));
    let is_balanced = match tokens.first() {
        // The parser leaves out the walk that balances them.
        Some(first) if is_word(first, Keyword::INSERT) || is_word(first, Keyword::REPLACE) => {
            !has(&tokens, Keyword::VALUES) && !has(&tokens, Keyword::VALUE)
        }
        // Not a view that is named `table`
        Some(first) if is_word(first, Keyword::CREATE) => {
            let before_kind = [Keyword::OR, Keyword::REPLACE, Keyword::EXTERNAL];
            let mut words = tokens[1..].iter();
            words
                .find(|token| !before_kind.iter().any(|word| is_word(token, *word)))
                .is_some_and(|token| is_word(token, Keyword::TABLE))
        }
        Some(first) => !is_word(first, Keyword::ALTER),
        None => true,
    };
    if !is_balanced {
        return tokens;
    }
    let mut left: Vec<&Token> = Vec::with_capacity(tokens.len());
    let mut rest = tokens.as_slice();
    while let [token, after @ ..] = rest {
        // Any other `SELECT` is the start of a query, also in `INSERT INTO s.t SELECT ...`.
        let continues_query = match left.as_slice() {
            // A part of a name, such as `s.name`
            [.., Token::Period, _] => false,
            [.., last] => is_set_operator(last),
            [] => false,
        };
        let union = (!continues_query).then(|| skip_balanced_union(rest));
        rest = union.flatten().unwrap_or_else(|| {
            left.push(*token);
            after
        });
    }
    left
}

/// Whether this can be the last word of an operator such as `UNION ALL` or `EXCEPT`
fn is_set_operator(token: &Token) -> bool {
    matches!(token, Token::Word(word) if matches!(
        word.keyword,
        Keyword::UNION
            | Keyword::EXCEPT
            | Keyword::INTERSECT
            | Keyword::MINUS
            | Keyword::ALL
            | Keyword::DISTINCT
            | Keyword::NAME
    ))
}

#[derive(Clone, Copy, PartialEq)]
enum Branch {
    /// Of a time series, with this number of columns
    Point(usize),
    WholeTable,
}

/// Skips `SELECT to_timestamp('...') a, to_timestamp('...') b UNION ALL ...`, or `SELECT * FROM s.t
/// UNION ALL ...`, up to the end of the query. Has to accept nothing that `BalanceUnions` of the
/// parser leaves as it is.
fn skip_balanced_union<'a, 'b>(mut tokens: &'a [&'b Token]) -> Option<&'a [&'b Token]> {
    let mut branches = 0;
    let mut first = None;
    loop {
        let (branch, after) = skip_whole_table(tokens).or_else(|| skip_point(tokens))?;
        branches += 1;
        if *first.get_or_insert(branch) != branch || branches > MAX_BALANCED_BRANCHES {
            return None;
        }
        let min_count = match branch {
            Branch::Point(_) => BALANCED_TIME_SERIES_MIN_POINTS,
            Branch::WholeTable => BALANCED_TABLES_MIN_COUNT,
        };
        match after {
            [Token::Word(union), Token::Word(all), after @ ..]
                if (union.keyword, all.keyword) == (Keyword::UNION, Keyword::ALL) =>
            {
                tokens = after
            }
            [] | [Token::RParen | Token::SemiColon | Token::EOF, ..] if branches >= min_count => {
                return Some(after)
            }
            _ => return None,
        }
    }
}

fn skip_whole_table<'a, 'b>(tokens: &'a [&'b Token]) -> Option<(Branch, &'a [&'b Token])> {
    let mut tokens = match tokens {
        [Token::Word(select), Token::Mul, Token::Word(from), Token::Word(_), after @ ..]
            if (select.keyword, from.keyword) == (Keyword::SELECT, Keyword::FROM) =>
        {
            after
        }
        _ => return None,
    };
    while let [Token::Period, Token::Word(_), after @ ..] = tokens {
        tokens = after;
    }
    Some((Branch::WholeTable, tokens))
}

fn skip_point<'a, 'b>(tokens: &'a [&'b Token]) -> Option<(Branch, &'a [&'b Token])> {
    let mut tokens = match tokens {
        [Token::Word(select), after @ ..] if select.keyword == Keyword::SELECT => after,
        _ => return None,
    };
    let mut width = 0;
    loop {
        tokens = match tokens {
            [Token::Word(name), Token::LParen, Token::SingleQuotedString(_), Token::RParen, after @ ..]
                if name.value.eq_ignore_ascii_case("to_timestamp") =>
            {
                after
            }
            _ => return None,
        };
        width += 1;
        if let [Token::Word(word), after @ ..] = tokens {
            if word.keyword == Keyword::AS {
                tokens = after;
            }
        }
        if let [Token::Word(alias), after @ ..] = tokens {
            if alias.keyword != Keyword::UNION && alias.keyword != Keyword::NOTNULL {
                tokens = after;
            }
        }
        match tokens {
            [Token::Comma, after @ ..] => tokens = after,
            _ => return Some((Branch::Point(width), tokens)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::tokenizer::Tokenizer;

    fn depth(sql: &str) -> usize {
        let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().unwrap();
        depth_of(&tokens, 4)
    }

    fn is_accepted(sql: &str) -> bool {
        depth(sql) <= 1000
    }

    #[test]
    fn chains_of_operators() {
        let chain = |part: &str, between: &str, n: usize| vec![part; n].join(between);
        for (part, between, limit) in [
            ("a", " + ", 1000),
            ("a = 1", " OR ", 995),
            ("a BETWEEN 1 AND 2", " AND ", 995),
            ("f(a, b)", " || ", 990),
            ("a::STRUCT<x INT, y INT>", " + ", 240),
            ("(a + 1)", " * ", 990),
            ("SELECT a, b FROM t", " UNION ALL ", 249),
            ("(SELECT a, b + 1 FROM t)", " EXCEPT ", 240),
            ("(", "", 998),
            ("INTERVAL", " ", 10),
            ("a - INTERVAL '1' DAY", " + ", 499),
            ("t", " JOIN ", 249),
        ] {
            assert!(is_accepted(&chain(part, between, limit)), "{}", part);
            let longer = chain(part, between, limit * 11 / 10);
            assert!(!is_accepted(&longer), "{}", part);
        }
        for postfix in ["[1]", "::int", " IS NULL", " AT TIME ZONE 'UTC'"] {
            assert!(!is_accepted(&format!("a{}", postfix.repeat(1100))));
        }
        // Operators that are not on top of each other
        let columns = chain("CASE WHEN a < 1 AND b > 2 THEN 1 END AS b", ", ", 5000);
        let sql = format!(
            "SELECT {columns} FROM t WHERE a IN ({})",
            chain("1", ",", 5000)
        );
        assert!(is_accepted(&sql));
        let columns = chain("b + 1", ", ", 5000);
        for column in ["a::ARRAY<INT>", "a::MAP<INT, STRUCT<x INT, y ARRAY<INT>>>"] {
            assert!(is_accepted(&format!("SELECT {column}, {columns} FROM t")));
        }
        let chain_of_cases = chain("CASE WHEN a = 1 THEN b + 1 ELSE 2 END", " + ", 990);
        assert!(is_accepted(&chain_of_cases));
        let cases = chain("WHEN a = 1 AND b = 2 THEN b + 1", " ", 5000);
        assert!(is_accepted(&format!("CASE {cases} END + 1")));
        // Operators with a keyword that ends an expression elsewhere
        for operator in [" IS DISTINCT FROM ", " IS NOT DISTINCT FROM "] {
            assert!(!is_accepted(&chain("a", operator, 1100)));
        }
        for operator in ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"] {
            let columns = chain("b", ", ", 5000);
            let sql = format!("SELECT a {operator} b AS c, {columns} FROM t");
            assert!(is_accepted(&sql), "{}", operator);
            let tables = chain("t", ", ", 275);
            let sql = format!("SELECT a {operator} b AS c FROM {tables}");
            assert!(!is_accepted(&sql), "{}", operator);
        }
        // `is` as the name of a column, and `distinct` as its alias
        let tables = chain("t", ", ", 275);
        assert!(!is_accepted(&format!("SELECT is distinct FROM {tables}")));
        // Columns with the name of a keyword
        for column in [
            "t.by", "t.from", "t.when", "t.and", "by", "from", "then", "else", "or",
        ] {
            for operator in [
                " + ",
                " IS DISTINCT FROM ",
                " AT TIME ZONE ",
                " LIKE ",
                " OPERATOR(+) ",
            ] {
                let sql = chain(column, operator, 1100);
                assert!(!is_accepted(&format!("SELECT {sql} FROM t")), "{}", column);
                assert!(
                    !is_accepted(&format!("CASE WHEN {sql} THEN 1 END")),
                    "{}",
                    column
                );
            }
        }
        for part in [
            "* to",
            "and prior",
            "or select",
            "or distinct",
            "* then !",
            "- by !",
        ] {
            let sql = chain(part, " ", 1100);
            assert!(
                !is_accepted(&format!("CASE WHEN a {sql} a THEN 1 END")),
                "{}",
                part
            );
        }
        // Names of columns before `UNION` and `JOIN`
        for name in ["AS zone", "zone", "AS union", "AS from", "AS case", "limit"] {
            let sql = chain(&format!("SELECT 1, 2 {name}"), " UNION ALL ", 275);
            assert!(!is_accepted(&sql), "{}", name);
            let sql = chain(&format!("t {name}"), " CROSS JOIN ", 275);
            assert!(!is_accepted(&format!("SELECT 1 FROM {sql}")), "{}", name);
        }
        for column in ["t.*", "a::ARRAY<INT>"] {
            let sql = chain(&format!("SELECT 1, {column}"), " UNION ALL ", 275);
            assert!(!is_accepted(&sql), "{}", column);
        }
        // `AS` as the name of a column
        assert!(!is_accepted(&chain("as", " or ", 1100)));
        assert!(!is_accepted(&format!(
            "WITH {} SELECT 1",
            chain("a AS (SELECT * FROM b)", ", ", 275)
        )));
        // Clauses of real queries
        let filters = chain("a = 1", " AND ", 900);
        assert!(is_accepted(&format!(
            "SELECT DISTINCT * FROM t WHERE {filters} GROUP BY a HAVING {filters} ORDER BY {}",
            chain("a", " + ", 900)
        )));
        assert!(!is_accepted(&chain(
            "listagg(a) WITHIN GROUP (ORDER BY b)",
            " || ",
            1100
        )));
        // Parentheses in the middle of a chain
        let half = chain("a", " + ", 600);
        assert!(is_accepted(&format!("f({half}), ({half})")));
        assert!(!is_accepted(&format!("{half} + ({half})")));
        assert!(!is_accepted(&format!("({half}) + {half}")));
    }

    #[test]
    fn deep_statements() {
        let sql = |n: usize| {
            let filters = vec!["b LIKE '%a%'"; n].join(" OR ");
            Tokenizer::new(
                &GenericDialect {},
                &format!("SELECT a FROM s.t WHERE {filters}"),
            )
            .tokenize()
            .unwrap()
        };
        assert!(check_depth(&sql(3990)).is_ok());
        assert!(check_depth(&sql(4100)).is_err());
        let query = |points: &str| {
            let sql = format!("WITH ts AS ({points}) SELECT 1 FROM ts JOIN s.t ON a = b");
            let tokens = Tokenizer::new(&GenericDialect {}, &sql).tokenize().unwrap();
            check_depth(&tokens).is_ok()
        };
        let point = "SELECT to_timestamp('2026-01-01') a, to_timestamp('2026-01-02') AS b";
        let series = |last: &str| format!("{}{}", format!("{point} UNION ALL ").repeat(5000), last);
        assert!(query(&series(point)));
        let is_allowed = |sql: &str| {
            let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().unwrap();
            check_depth(&tokens).is_ok()
        };
        for start in ["", "INSERT INTO s.t (a, b) ", "WITH x AS (SELECT 1) "] {
            assert!(is_allowed(&format!("{start}{}", series(point))));
            assert!(!is_allowed(&format!("{start}{} ORDER BY a", series(point))));
        }
        // The parser balances none of these.
        for last in [
            "SELECT to_timestamp('2026-01-01') a",
            "SELECT to_timestamp('2026-01-01') a, now() b",
            "SELECT to_timestamp('2026-01-01') a, to_timestamp('2026-01-02') NOTNULL",
            "SELECT 1 UNION ALL SELECT 2",
        ] {
            assert!(!query(&series(last)), "{}", last);
        }
        assert!(!is_allowed(&format!(
            "INSERT INTO s.t VALUES (({}))",
            series(point)
        )));
        let partitions = "SELECT * FROM s.t UNION ALL ".repeat(5000);
        assert!(!is_allowed(&partitions.repeat(21)));
        let table = "SELECT * FROM s.t";
        for start in [
            "ALTER TABLE lake.s.t SET PARTITION BY",
            "CREATE VIEW lake.s.v AS",
            "INSERT INTO s.t (a) VALUES (1),",
            "INSERT INTO s.t (a) VALUE (1),",
            "REPLACE INTO s.t (a) VALUES (1),",
            "CREATE VIEW table AS",
            "CREATE OR REPLACE VIEW table AS",
            "CREATE SOURCE a AS 'iceberg' VALUES (b = 1) c",
        ] {
            let sql = format!("{start} ({partitions}{table})");
            assert!(!is_allowed(&sql), "{}", start);
        }
        for start in [
            "CREATE TABLE s.u AS",
            "CREATE EXTERNAL TABLE s.u AS",
            "CREATE OR REPLACE TABLE s.u AS",
            "EXPLAIN",
            "EXPLAIN ANALYZE",
            "EXPLAIN ANALYZE DETAILED",
            "DUMP",
            "INSERT INTO lake.s.u",
            "INSERT INTO s.name",
        ] {
            assert!(is_allowed(&format!("{start} {partitions}{table}")));
            let sql = format!("{start} ({partitions}{table})");
            assert!(is_allowed(&sql), "{}", start);
        }
        let sum = |last: &str| format!("SELECT sum(a) FROM ({partitions}{last}) x");
        assert!(is_allowed(&sum("SELECT * FROM lake.s.t")));
        for last in [
            point,
            "SELECT a FROM s.t",
            "SELECT * FROM s.t t",
            "SELECT * FROM s.t LIMIT 1",
        ] {
            assert!(!is_allowed(&sum(last)), "{}", last);
        }
        // The start of a union with other queries isn't balanced, and neither is the rest of it.
        for operator in ["UNION ALL", "UNION", "EXCEPT", "UNION ALL BY NAME"] {
            let sql = format!("SELECT a FROM s.t {operator} {partitions}{table}");
            assert!(!is_allowed(&sql), "{}", operator);
        }
        let union = series(point).replacen("UNION ALL", "UNION", 1);
        assert!(!query(&union));
    }
}
