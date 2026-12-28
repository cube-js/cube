//! How deep a statement gets. Most of what works on a query recurses over it, so a long chain such as
//! `a + b + c` can overflow the stack, which ends the process.

use sqlparser::keywords::Keyword;
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;

/// In release builds, the first chains that overflow the stack of 8 MiB have 5600 operators or 2600
/// times `UNION`. What the views of a query add is limited on its own.
const MAX_DEPTH: usize = 4000;
const DEPTH_OF_JOIN: usize = 2;
/// `INTERVAL INTERVAL '1' DAY` is no valid query, but the parser recurses without its own limit.
const DEPTH_OF_INTERVAL: usize = 25;

/// Refuses statements on Iceberg tables that could overflow the stack.
pub fn check_depth(tokens: &[Token], has_own_tables: bool) -> Result<(), ParserError> {
    let depth = Depth::of(tokens, DEPTH_OF_JOIN);
    if depth.levels <= MAX_DEPTH || !(has_own_tables || depth.names_iceberg) {
        return Ok(());
    }
    Err(ParserError::ParserError(format!(
        "A query of Iceberg tables can have up to {} operators in a row, or {} times UNION or JOIN. Use IN with a list of values instead of a chain of OR, or divide the query",
        MAX_DEPTH,
        MAX_DEPTH / DEPTH_OF_JOIN
    )))
}

pub struct Depth {
    /// The parser itself limits parentheses, but builds a level for each operator of `a + b + c`.
    pub levels: usize,
    /// Whether the statement uses an Iceberg table with the name of its source, or creates a view.
    names_iceberg: bool,
}

/// What is between two parentheses, or `CASE` and `END`.
#[derive(Default)]
struct Level {
    is_case: bool,
    unions: usize,
    /// Since the last `UNION`.
    joins: usize,
    is_in_from: bool,
    /// Since the last comma.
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
    }

    fn levels(mut self, depth_of_join: usize) -> usize {
        self.end_select();
        self.deepest + (self.unions + self.deepest_joins) * depth_of_join + 1
    }

    fn add_word(&mut self, word: Keyword, before: Keyword) {
        match word {
            Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT | Keyword::MINUS => {
                self.end_select();
                self.unions += 1;
            }
            Keyword::JOIN => {
                self.end_expression();
                self.joins += 1;
            }
            // `a IS DISTINCT FROM b` is an operator.
            Keyword::FROM if before != Keyword::DISTINCT => {
                self.end_expression();
                self.is_in_from = true;
            }
            Keyword::WHERE | Keyword::HAVING | Keyword::BY => {
                self.end_expression();
                self.is_in_from = false;
            }
            Keyword::WHEN | Keyword::THEN | Keyword::ELSE => self.end_expression(),
            Keyword::OR | Keyword::XOR => {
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
            word => self.operators += usize::from(is_operator(word)),
        }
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
            }
        };
        let tokens = tokens.into_iter();
        for token in tokens.filter(|token| !matches!(token, Token::Whitespace(_))) {
            let word = match token {
                Token::Word(word) => word.keyword,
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
                Token::Word(_) if word == Keyword::CASE => {
                    let case = Level {
                        is_case: true,
                        ..Level::default()
                    };
                    outer.push(std::mem::replace(&mut level, case));
                }
                Token::Word(_) if word == Keyword::END && level.is_case => {
                    close(&mut level, &mut outer)
                }
                // The comma of `x::STRUCT<a INT, b INT> + y` doesn't end the expression.
                Token::Comma if !level.has_type => {
                    level.end_expression();
                    level.joins += usize::from(level.is_in_from);
                    (parts, takes_part) = (0, level.is_in_from);
                }
                Token::Word(_) => {
                    level.add_word(word, before);
                    names_iceberg |= creates_iceberg(before, word);
                    if parts <= 1 && comes_before_table(word) {
                        (parts, takes_part) = (0, true);
                    }
                }
                token => {
                    level.has_type |= *token == Token::Lt && takes_types(before);
                    level.operators += usize::from(is_symbol_of_operator(token));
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

fn comes_before_table(word: Keyword) -> bool {
    matches!(
        word,
        Keyword::FROM
            | Keyword::JOIN
            | Keyword::INTO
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
            ("INTERVAL", " ", 40),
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
        // Other queries of Cube Store
        assert!(check_depth(&sql("s.t", 4100), false).is_ok());
    }
}
