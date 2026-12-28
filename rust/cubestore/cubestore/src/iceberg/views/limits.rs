//! Limits on the queries of views. Anyone who can write to a catalog can put SQL there, and most of
//! what works on a query recurses over it, so a long chain could overflow the stack of the process.

use crate::iceberg::query_error;
use crate::sql::depth::depth_of;
use crate::CubeError;
use datafusion::common::plan_err;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{Expr, LogicalPlan};
use sqlparser::ast::{Query, TableFactor, Visit, Visitor};
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;
use std::ops::ControlFlow;

/// As many characters as Trino takes by default.
const MAX_SQL_SIZE: usize = 1_000_000;
/// Operators in a row, counted with those in parentheses.
const MAX_OPERATORS: usize = 1000;
/// `UNION` and `JOIN` take more of the stack than an operator of an expression.
const OPERATORS_OF_JOIN: usize = 4;
const MAX_TABLES: usize = 500;
const OF_VIEW: PlanLimits = PlanLimits {
    height: 600,
    // More than one view can have, so that it can be read by others.
    depth: 1200,
    nodes: 20_000,
    expressions: 1_000_000,
};
/// Of a statement with the views that it reads. What overflows the stack in release builds has a
/// height of 2600 or a depth of 5600.
const OF_STATEMENT: PlanLimits = PlanLimits {
    height: 2400,
    depth: 5200,
    nodes: usize::MAX,
    expressions: usize::MAX,
};

struct PlanLimits {
    height: usize,
    /// Of expressions
    depth: usize,
    nodes: usize,
    expressions: usize,
}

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

/// Checks a query before it's parsed, because dropping a deep one can overflow the stack too.
pub fn check_operators<'a>(tokens: impl IntoIterator<Item = &'a Token>) -> Result<(), ParserError> {
    match depth_of(tokens, OPERATORS_OF_JOIN) > MAX_OPERATORS {
        true => Err(too_long(
            "operators in a row, or 250 times UNION or JOIN",
            MAX_OPERATORS,
        )),
        false => Ok(()),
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
    match PlanSize::is_allowed(plan, &OF_VIEW).map_err(query_error)? {
        true => Ok(()),
        false => Err(CubeError::user(
            "The query of a view is too long, together with the views that it reads. Read fewer views, or each of them less often".to_string(),
        )),
    }
}

/// Subqueries can stack expressions that are short enough each.
pub fn check_statement_plan(plan: &LogicalPlan) -> DFResult<()> {
    match PlanSize::is_allowed(plan, &OF_STATEMENT)? {
        true => Ok(()),
        false => plan_err!(
            "The statement has too many operators on top of each other, together with its subqueries and the views that it reads. Divide it into several"
        ),
    }
}

/// What is above a node of the plan.
#[derive(Clone, Copy, Default)]
struct Position {
    height: usize,
    /// Of the expressions, because the optimizer can make one of those that are above each other.
    depth: usize,
}

struct PlanSize<'a> {
    limits: &'a PlanLimits,
    nodes: usize,
    expressions: usize,
}

impl PlanSize<'_> {
    fn is_allowed(plan: &LogicalPlan, limits: &PlanLimits) -> DFResult<bool> {
        let mut size = PlanSize {
            limits,
            nodes: 0,
            expressions: 0,
        };
        size.add(plan, Position::default())
    }

    /// Stops at the limits, because the plan can have more nodes than there is time to count.
    fn add(&mut self, plan: &LogicalPlan, position: Position) -> DFResult<bool> {
        let mut left = vec![(plan, position)];
        while let Some((plan, above)) = left.pop() {
            let mut depth = ExpressionDepth::default();
            plan.apply_expressions(|expr| expr.visit(&mut depth))?;
            self.nodes += 1;
            self.expressions += depth.count;
            let below = Position {
                // `UNION` is one on top of a `UNION ALL`, and doesn't overflow the stack earlier.
                height: above.height + usize::from(!matches!(plan, LogicalPlan::Distinct(_))),
                depth: above.depth + depth.deepest,
            };
            if below.height > self.limits.height
                || below.depth > self.limits.depth
                || self.nodes > self.limits.nodes
                || self.expressions > self.limits.expressions
            {
                return Ok(false);
            }
            left.extend(plan.inputs().into_iter().map(|input| (input, below)));
            let mut is_allowed = true;
            plan.apply_subqueries(|subquery| {
                is_allowed = self.add(subquery, below)?;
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
    use datafusion::logical_expr::{Distinct, LogicalPlanBuilder, Union};
    use std::sync::Arc;

    #[test]
    fn unions_on_top_of_each_other() {
        let is_allowed = |count: usize, is_distinct: bool| {
            let table = Arc::new(LogicalPlanBuilder::empty(true).build().unwrap());
            let plan = (0..count).fold(table.clone(), |plan, _| {
                let union = Union::try_new(vec![plan, table.clone()]).unwrap();
                let union = Arc::new(LogicalPlan::Union(union));
                match is_distinct {
                    true => Arc::new(LogicalPlan::Distinct(Distinct::All(union))),
                    false => union,
                }
            });
            check_statement_plan(&plan).is_ok()
        };
        let check = move || {
            for is_distinct in [false, true] {
                assert!(is_allowed(2300, is_distinct));
                assert!(!is_allowed(2500, is_distinct));
            }
        };
        // Dropping the plan recurses.
        let thread = std::thread::Builder::new().stack_size(64 << 20);
        thread.spawn(check).unwrap().join().unwrap();
    }
}
