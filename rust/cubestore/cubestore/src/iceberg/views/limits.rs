//! Limits on the queries of views. Anyone who can write to a catalog can put SQL there, and most of
//! what works on a query recurses over it, so a long chain could overflow the stack of the process.

use crate::iceberg::query_error;
use crate::CubeError;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{Expr, LogicalPlan};
use sqlparser::ast::{Query, TableFactor, Visit, Visitor};
use sqlparser::keywords::Keyword;
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;
use std::ops::ControlFlow;

/// As many characters as Trino takes by default.
const MAX_SQL_SIZE: usize = 1_000_000;
/// Operators in a row, counted with those in parentheses.
const MAX_OPERATORS: usize = 1000;
/// `UNION` and `JOIN` take more of the stack than an operator of an expression.
const OPERATORS_OF_JOIN: usize = 4;
/// `INTERVAL INTERVAL '1' DAY` is no valid query, but the parser recurses without its own limit.
const OPERATORS_OF_INTERVAL: usize = 25;
const INTERVALS: (Keyword, Keyword) = (Keyword::INTERVAL, Keyword::INTERVAL);
const MAX_TABLES: usize = 500;
const MAX_PLAN_HEIGHT: usize = 600;
const MAX_PLAN_NODES: usize = 20_000;
const MAX_PLAN_EXPRESSIONS: usize = 1_000_000;
/// More than one view can have, so that it can be read by others.
const MAX_EXPRESSION_DEPTH: usize = 1200;

fn too_long(what: &str, limit: usize) -> ParserError {
    ParserError::ParserError(format!(
        "The query of a view can have up to {} {}. Divide it into several views",
        limit, what
    ))
}

pub fn check_size(sql: &str) -> Result<(), ParserError> {
    match sql.len() > MAX_SQL_SIZE {
        true => Err(too_long("bytes", MAX_SQL_SIZE)),
        false => Ok(()),
    }
}

/// The tokens between two parentheses.
#[derive(Default)]
struct Level {
    unions: usize,
    /// Since the last comma.
    operators: usize,
    nested: usize,
    /// Of what is before the last comma.
    deepest: usize,
    has_type: bool,
}

impl Level {
    fn end_expression(&mut self) {
        self.deepest = self.deepest.max(self.operators + self.nested);
        self.operators = 0;
        self.nested = 0;
        self.has_type = false;
    }

    fn depth(mut self) -> usize {
        self.end_expression();
        self.deepest + self.unions * OPERATORS_OF_JOIN + 1
    }
}

/// Checks a query before it's parsed, because dropping a deep one can overflow the stack too. The
/// parser itself limits parentheses, but builds one level for each operator of `a + b + c`.
pub fn check_operators<'a>(tokens: impl IntoIterator<Item = &'a Token>) -> Result<(), ParserError> {
    let mut outer = Vec::new();
    let mut level = Level::default();
    let tokens = tokens.into_iter();
    let mut before = Keyword::NoKeyword;
    for token in tokens.filter(|token| !matches!(token, Token::Whitespace(_))) {
        match token {
            Token::LParen | Token::LBracket | Token::LBrace => {
                // Subscripts follow each other without an operator.
                level.operators += usize::from(*token == Token::LBracket);
                outer.push(std::mem::take(&mut level));
            }
            Token::RParen | Token::RBracket | Token::RBrace => {
                // The parser refuses what doesn't match.
                if let Some(parent) = outer.pop() {
                    let nested = std::mem::replace(&mut level, parent).depth();
                    level.nested = level.nested.max(nested);
                }
            }
            // The comma of `x::STRUCT<a INT, b INT> + y` doesn't end the expression.
            Token::Comma if !level.has_type => level.end_expression(),
            Token::Word(word) if is_set_operator(word.keyword) => {
                level.end_expression();
                level.unions += 1;
            }
            token => {
                level.has_type |= *token == Token::Lt && takes_types(before);
                level.operators += match token {
                    Token::Word(word) if word.keyword == Keyword::JOIN => OPERATORS_OF_JOIN,
                    Token::Word(word) if (word.keyword, before) == INTERVALS => {
                        OPERATORS_OF_INTERVAL
                    }
                    token => usize::from(is_operator(token)),
                };
            }
        }
        before = match token {
            Token::Word(word) => word.keyword,
            _ => Keyword::NoKeyword,
        };
    }
    let depth = outer.into_iter().rev().fold(level.depth(), |depth, outer| {
        outer.depth().saturating_add(depth)
    });
    match depth > MAX_OPERATORS {
        true => Err(too_long(
            "operators in a row, or 250 times UNION or JOIN",
            MAX_OPERATORS,
        )),
        false => Ok(()),
    }
}

fn takes_types(keyword: Keyword) -> bool {
    matches!(keyword, Keyword::STRUCT | Keyword::ARRAY | Keyword::MAP)
}

fn is_set_operator(keyword: Keyword) -> bool {
    matches!(
        keyword,
        Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT | Keyword::MINUS
    )
}

/// Everything that can follow an expression and take it as a part of a longer one. In doubt, a token
/// counts.
fn is_operator(token: &Token) -> bool {
    match token {
        Token::Word(word) => matches!(
            word.keyword,
            Keyword::OR
                | Keyword::AND
                | Keyword::XOR
                | Keyword::NOT
                | Keyword::IS
                | Keyword::NOTNULL
                | Keyword::IN
                | Keyword::BETWEEN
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
        ),
        Token::Whitespace(_)
        | Token::Comma
        | Token::Period
        | Token::SemiColon
        | Token::EOF
        | Token::Number(_, _)
        | Token::SingleQuotedString(_)
        | Token::DoubleQuotedString(_) => false,
        _ => true,
    }
}

/// Every table of a join is a level of the plan.
pub fn check_tables(query: &Query) -> Result<(), ParserError> {
    struct Count(usize);

    impl Visitor for Count {
        type Break = ();

        fn pre_visit_table_factor(&mut self, _factor: &TableFactor) -> ControlFlow<()> {
            self.0 += 1;
            match self.0 > MAX_TABLES {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }

    match query.visit(&mut Count(0)) {
        ControlFlow::Break(()) => Err(too_long("tables and subqueries", MAX_TABLES)),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The plan has those of the views in it that the query reads, once for each time that it names
/// them, so a few levels of small views can make it huge.
pub fn check_plan(plan: &LogicalPlan) -> Result<(), CubeError> {
    let mut size = PlanSize::default();
    match size.is_allowed(plan, Position::default()).map_err(query_error)? {
        true => Ok(()),
        false => Err(CubeError::user(
            "The query of a view is too long, together with the views that it reads. Read fewer views, or each of them less often".to_string(),
        )),
    }
}

/// What is above a node of the plan.
#[derive(Clone, Copy, Default)]
struct Position {
    height: usize,
    /// Of the expressions, because the optimizer can make one of those that are above each other.
    depth: usize,
}

#[derive(Default)]
struct PlanSize {
    nodes: usize,
    expressions: usize,
}

impl PlanSize {
    /// Stops at the limits, because the plan can have more nodes than there is time to count.
    fn is_allowed(&mut self, plan: &LogicalPlan, position: Position) -> DFResult<bool> {
        let mut left = vec![(plan, position)];
        while let Some((plan, above)) = left.pop() {
            let mut depth = ExpressionDepth::default();
            plan.apply_expressions(|expr| expr.visit(&mut depth))?;
            self.nodes += 1;
            self.expressions += depth.count;
            let below = Position {
                height: above.height + 1,
                depth: above.depth + depth.deepest,
            };
            if below.height > MAX_PLAN_HEIGHT
                || below.depth > MAX_EXPRESSION_DEPTH
                || self.nodes > MAX_PLAN_NODES
                || self.expressions > MAX_PLAN_EXPRESSIONS
            {
                return Ok(false);
            }
            left.extend(plan.inputs().into_iter().map(|input| (input, below)));
            let mut is_allowed = true;
            plan.apply_subqueries(|subquery| {
                is_allowed = self.is_allowed(subquery, below)?;
                Ok(match is_allowed {
                    true => TreeNodeRecursion::Continue,
                    false => TreeNodeRecursion::Stop,
                })
            })?;
            if !is_allowed {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Levels of operations. A column under another name adds none.
#[derive(Default)]
struct ExpressionDepth {
    count: usize,
    now: usize,
    deepest: usize,
}

impl<'n> TreeNodeVisitor<'n> for ExpressionDepth {
    type Node = Expr;

    fn f_down(&mut self, expr: &'n Expr) -> DFResult<TreeNodeRecursion> {
        self.count += 1;
        self.now += usize::from(is_operation(expr));
        self.deepest = self.deepest.max(self.now);
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, expr: &'n Expr) -> DFResult<TreeNodeRecursion> {
        self.now -= usize::from(is_operation(expr));
        Ok(TreeNodeRecursion::Continue)
    }
}

fn is_operation(expr: &Expr) -> bool {
    !matches!(expr, Expr::Column(_) | Expr::Alias(_) | Expr::Literal(..))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::tokenizer::Tokenizer;

    fn is_accepted(sql: &str) -> bool {
        let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().unwrap();
        check_operators(&tokens).is_ok()
    }

    #[test]
    fn chains_of_operators() {
        let chain = |part: &str, between: &str, n: usize| vec![part; n].join(between);
        for (part, between, limit) in [
            ("a", " + ", 1000),
            ("a = 1", " OR ", 500),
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
        // Parentheses in the middle of a chain
        let half = chain("a", " + ", 600);
        assert!(is_accepted(&format!("f({half}), ({half})")));
        assert!(!is_accepted(&format!("{half} + ({half})")));
        assert!(!is_accepted(&format!("({half}) + {half}")));
    }
}
