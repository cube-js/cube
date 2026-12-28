//! How deep a statement gets. Most of what works on a query recurses over it, so a long chain such as
//! `a + b + c` can overflow the stack, which ends the process.

use crate::sql::parser::BALANCED_TIME_SERIES_MIN_POINTS;
use sqlparser::keywords::Keyword;
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;

/// In release builds, the first chains that overflow the stack of 8 MiB have 5600 operators or 2600
/// times `UNION`. What the views of a query add is limited on its own.
const MAX_DEPTH: usize = 4000;
const DEPTH_OF_JOIN: usize = 2;
/// `INTERVAL INTERVAL '1' DAY` is no valid query, but the parser recurses without its own limit. In
/// some dialects, each `INTERVAL` also doubles its time.
const DEPTH_OF_INTERVAL: usize = 100;

/// Refuses statements on Iceberg tables that could overflow the stack.
pub fn check_depth(tokens: &[Token], has_own_tables: bool) -> Result<(), ParserError> {
    let is_allowed =
        |depth: Depth| depth.levels <= MAX_DEPTH || !(has_own_tables || depth.names_iceberg);
    if is_allowed(Depth::of(tokens, DEPTH_OF_JOIN))
        || is_allowed(Depth::of(without_time_series(tokens), DEPTH_OF_JOIN))
    {
        return Ok(());
    }
    Err(ParserError::ParserError(format!(
        "A statement on Iceberg tables can have up to about {} operators in a row, where UNION and JOIN count as {}. Use IN with a list of values instead of a chain of OR, or divide the query",
        MAX_DEPTH,
        DEPTH_OF_JOIN
    )))
}

pub struct Depth {
    /// The parser itself limits parentheses, but builds a level for each operator of `a + b + c`.
    pub levels: usize,
    /// Whether the statement uses an Iceberg table with the name of its source, or creates a view.
    names_iceberg: bool,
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
    has_select: bool,
    /// How many clauses the last `SELECT` has, such as `WHERE`. A chain that has them as names of
    /// columns has more.
    clauses: usize,
    unions: usize,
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
    has_type: bool,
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
        self.has_type = false;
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
        self.deepest + (self.unions + self.deepest_joins) * depth_of_join + 1
    }

    fn add_word(&mut self, word: Keyword, before: Keyword) {
        let operand = self.operand;
        let is_first_when = (before, word) == (Keyword::CASE, Keyword::WHEN);
        if follows_operand(word) && operand != Operand::Yes && !is_first_when {
            self.ors += usize::from(operand == Operand::Maybe);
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

    fn add_symbol(&mut self, token: &Token) {
        self.operand = match token {
            // The columns, or the rows in `count(*)`
            Token::Mul if self.operand == Operand::No => Operand::Yes,
            // Comes after its operand in Postgres.
            Token::ExclamationMark => Operand::Maybe,
            token if is_symbol_of_operator(token) => Operand::No,
            _ => Operand::Yes,
        };
        self.operators += usize::from(is_symbol_of_operator(token));
    }
}

impl Depth {
    pub fn of<'a>(tokens: impl IntoIterator<Item = &'a Token>, depth_of_join: usize) -> Self {
        let mut outer: Vec<Level> = Vec::new();
        let mut level = Level::default();
        let mut names_iceberg = false;
        let mut before = Keyword::NoKeyword;
        // The parts of the name of a table, and whether the next token can add one.
        let mut parts = 0;
        let mut takes_part = false;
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
        let tokens = tokens.into_iter();
        for token in tokens.filter(|token| !matches!(token, Token::Whitespace(_))) {
            let word = match token {
                // `t.by` is a column.
                Token::Word(word) if !is_after_period => word.keyword,
                _ => Keyword::NoKeyword,
            };
            match token {
                Token::Word(_) if takes_part => {
                    parts += 1;
                    names_iceberg |= parts == 3;
                    takes_part = false;
                }
                Token::Period if parts > 0 => takes_part = true,
                _ => parts = 0,
            }
            is_after_period = *token == Token::Period;
            match token {
                Token::LParen | Token::LBracket | Token::LBrace => {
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
                Token::Word(_) if word == Keyword::CASE && before != Keyword::AS => {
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
                Token::Comma if !level.has_type => {
                    level.end_expression();
                    level.joins += usize::from(level.is_in_from);
                    level.operand = Operand::No;
                    (parts, takes_part) = (0, level.is_in_from);
                }
                Token::Word(_) => {
                    // Then `case` was the name of a column.
                    while word == Keyword::FROM && level.is_case && before != Keyword::DISTINCT {
                        close(&mut level, &mut outer);
                    }
                    level.add_word(word, before);
                    names_iceberg |= creates_iceberg(before, word);
                    // Not that of `EXTRACT(YEAR FROM s.t.a)` or `a IS DISTINCT FROM s.t.a`
                    let is_clause = word != Keyword::FROM
                        || (outer.is_empty() || level.has_select) && before != Keyword::DISTINCT;
                    if parts <= 1 && comes_before_table(word) && is_clause {
                        (parts, takes_part) = (0, true);
                    }
                }
                Token::Period => {}
                token => {
                    level.has_type |= *token == Token::Lt && takes_types(before);
                    level.add_symbol(token);
                }
            }
            before = word;
        }
        let levels = level.levels(depth_of_join);
        let levels = outer.into_iter().rev().fold(levels, |levels, outer| {
            outer.levels(depth_of_join).saturating_add(levels)
        });
        Self {
            levels,
            names_iceberg,
        }
    }
}

/// The views of Cube Store, and the tables that it keeps in its own storage, are those of Iceberg.
fn creates_iceberg(before: Keyword, word: Keyword) -> bool {
    matches!(
        (before, word),
        (Keyword::CREATE | Keyword::REPLACE, Keyword::VIEW) | (Keyword::CREATE, Keyword::EXTERNAL)
    )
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

fn comes_before_table(word: Keyword) -> bool {
    matches!(
        word,
        Keyword::FROM
            | Keyword::JOIN
            | Keyword::INTO
            | Keyword::INSERT
            | Keyword::OVERWRITE
            | Keyword::MERGE
            | Keyword::DELETE
            | Keyword::UPDATE
            | Keyword::USING
            | Keyword::TABLE
            | Keyword::EXISTS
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

/// Leaves out the points of generated time series, because the parser makes a flat tree of them.
fn without_time_series(tokens: &[Token]) -> Vec<&Token> {
    let is_space = |token: &&Token| matches!(token, Token::Whitespace(_));
    let tokens: Vec<_> = tokens.iter().filter(|token| !is_space(token)).collect();
    let is_word =
        |token: &Token, keyword| matches!(token, Token::Word(word) if word.keyword == keyword);
    // The parser leaves out the walk of `INSERT ... VALUES` that balances them.
    if tokens
        .first()
        .is_some_and(|token| is_word(token, Keyword::INSERT))
        && tokens.iter().any(|token| is_word(token, Keyword::VALUES))
    {
        return tokens;
    }
    let mut left = Vec::with_capacity(tokens.len());
    let mut rest = tokens.as_slice();
    while let [token, after @ ..] = rest {
        left.push(*token);
        rest = match **token {
            Token::LParen => skip_time_series(after).unwrap_or(after),
            _ => after,
        };
    }
    left
}

/// Skips `SELECT to_timestamp('...') a, to_timestamp('...') b UNION ALL ...` up to its parenthesis.
/// Has to accept nothing that `BalanceTimeSeries` of the parser leaves as it is.
fn skip_time_series<'a, 'b>(mut tokens: &'a [&'b Token]) -> Option<&'a [&'b Token]> {
    let mut points = 0;
    let mut first_width = None;
    loop {
        let (width, after) = skip_point(tokens)?;
        points += 1;
        if *first_width.get_or_insert(width) != width {
            return None;
        }
        match after {
            [Token::Word(union), Token::Word(all), after @ ..]
                if (union.keyword, all.keyword) == (Keyword::UNION, Keyword::ALL) =>
            {
                tokens = after
            }
            [Token::RParen, ..] if points >= BALANCED_TIME_SERIES_MIN_POINTS => return Some(after),
            _ => return None,
        }
    }
}

fn skip_point<'a, 'b>(tokens: &'a [&'b Token]) -> Option<(usize, &'a [&'b Token])> {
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
            if alias.keyword != Keyword::UNION {
                tokens = after;
            }
        }
        match tokens {
            [Token::Comma, after @ ..] => tokens = after,
            _ => return Some((width, tokens)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::tokenizer::Tokenizer;

    fn depth(sql: &str) -> Depth {
        let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().unwrap();
        Depth::of(&tokens, 4)
    }

    fn is_accepted(sql: &str) -> bool {
        depth(sql).levels <= 1000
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
        let chain_of_cases = chain("CASE WHEN a = 1 THEN b + 1 ELSE 2 END", " + ", 990);
        assert!(is_accepted(&chain_of_cases));
        let cases = chain("WHEN a = 1 AND b = 2 THEN b + 1", " ", 5000);
        assert!(is_accepted(&format!("CASE {cases} END + 1")));
        // Operators with a keyword that ends an expression elsewhere
        for operator in [" IS DISTINCT FROM ", " IS NOT DISTINCT FROM "] {
            assert!(!is_accepted(&chain("a", operator, 1100)));
        }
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
    fn names_of_iceberg_tables() {
        for sql in [
            "SELECT 1 FROM lake.s.t",
            "SELECT 1 FROM s.a, `lake`.s.t",
            "SELECT 1 FROM s.a x JOIN s.b y ON x.a = y.a, lake.s.t",
            "SELECT 1 FROM (SELECT 1) x LEFT JOIN (lake . s . t) ON a = b",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM lake.s.t)",
            "DELETE FROM lake.s.t WHERE a = 1",
            "UPDATE lake.s.t SET a = 1",
            "INSERT INTO TABLE lake.s.t SELECT 1",
            "MERGE INTO s.a USING lake.s.t ON a = b WHEN MATCHED THEN DELETE",
            "INSERT lake.s.t SELECT a FROM s.a",
            "MERGE lake.s.t USING s.a ON a = b WHEN MATCHED THEN DELETE",
            "SELECT 1 AS case FROM lake.s.t",
            "SELECT case + 1 FROM lake.s.t",
            "CREATE TABLE IF NOT EXISTS lake.s.t AS SELECT 1",
            "CREATE OR REPLACE VIEW s.v AS SELECT 1",
            "CREATE EXTERNAL TABLE s.t AS SELECT 1",
        ] {
            assert!(depth(sql).names_iceberg, "{}", sql);
        }
        for sql in [
            "SELECT s.t.a, s.t.b FROM s.t WHERE s.t.a = 1 ORDER BY s.t.a, s.t.b",
            "SELECT 1 FROM s.a JOIN s.b ON s.a.id = s.b.id GROUP BY 1, s.a.id",
            "CREATE TABLE s.t (a int, b text)",
            "INSERT INTO s.t (a, b) SELECT s.u.a, s.u.b FROM s.u",
            "SELECT EXTRACT(YEAR FROM s.t.a), s.t.b IS DISTINCT FROM s.t.a FROM s.t",
        ] {
            assert!(!depth(sql).names_iceberg, "{}", sql);
        }
    }

    #[test]
    fn deep_statements() {
        let sql = |table: &str, n: usize| {
            let filters = vec!["b LIKE '%a%'"; n].join(" OR ");
            Tokenizer::new(
                &GenericDialect {},
                &format!("SELECT a FROM {table} WHERE {filters}"),
            )
            .tokenize()
            .unwrap()
        };
        assert!(check_depth(&sql("lake.s.t", 3990), false).is_ok());
        assert!(check_depth(&sql("lake.s.t", 4100), false).is_err());
        assert!(check_depth(&sql("s.t", 4100), true).is_err());
        let query = |points: &str| {
            let sql = format!("WITH ts AS ({points}) SELECT 1 FROM ts JOIN lake.s.t ON a = b");
            let tokens = Tokenizer::new(&GenericDialect {}, &sql).tokenize().unwrap();
            check_depth(&tokens, false).is_ok()
        };
        let point = "SELECT to_timestamp('2026-01-01') a, to_timestamp('2026-01-02') AS b";
        let series = |last: &str| format!("{}{}", format!("{point} UNION ALL ").repeat(5000), last);
        assert!(query(&series(point)));
        // The parser balances none of these.
        for last in [
            "SELECT to_timestamp('2026-01-01') a",
            "SELECT to_timestamp('2026-01-01') a, now() b",
            "SELECT 1 UNION ALL SELECT 2",
        ] {
            assert!(!query(&series(last)), "{}", last);
        }
        let insert = format!("INSERT INTO lake.s.t VALUES (({}))", series(point));
        let tokens = Tokenizer::new(&GenericDialect {}, &insert)
            .tokenize()
            .unwrap();
        assert!(check_depth(&tokens, false).is_err());
        let union = series(point).replacen("UNION ALL", "UNION", 1);
        assert!(!query(&union));
        // Other queries of Cube Store
        assert!(check_depth(&sql("s.t", 4100), false).is_ok());
    }
}
