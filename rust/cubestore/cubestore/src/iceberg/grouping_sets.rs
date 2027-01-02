//! Forms of `GROUP BY` with grouping sets that DataFusion doesn't plan, written as those it does.

use crate::CubeError;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::GroupingSet;
use datafusion::logical_expr::{Aggregate, Expr as LogicalExpr, LogicalPlan};
use itertools::Itertools;
use sqlparser::ast::{
    Expr, GroupByExpr, Select, SelectItem, Statement, Value, VisitMut, VisitorMut,
};
use std::ops::ControlFlow;

/// As in Postgres. There is a set for each combination of the elements.
const MAX_CUBE_ELEMENTS: usize = 12;

pub fn rewrite_grouping_sets(statement: &mut Statement) -> Result<(), CubeError> {
    match statement.visit(&mut Rewrite) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

struct Rewrite;

impl VisitorMut for Rewrite {
    type Break = CubeError;

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<CubeError> {
        let (GroupByExpr::All(modifiers) | GroupByExpr::Expressions(_, modifiers)) =
            &select.group_by;
        // DataFusion ignores them.
        if !modifiers.is_empty() {
            return ControlFlow::Break(CubeError::user(
                "Columns before GROUPING SETS are not supported. Write GROUP BY GROUPING SETS (...), or put a comma before GROUPING SETS to add the columns to every set"
                    .to_string(),
            ));
        }
        let GroupByExpr::Expressions(groups, _) = &mut select.group_by else {
            return ControlFlow::Continue(());
        };
        for group in groups {
            if let Err(e) = rewrite(group, &select.projection) {
                return ControlFlow::Break(e);
            }
        }
        ControlFlow::Continue(())
    }
}

fn rewrite(group: &mut Expr, projection: &[SelectItem]) -> Result<(), CubeError> {
    let (Expr::Rollup(elements) | Expr::Cube(elements) | Expr::GroupingSets(elements)) = group
    else {
        return Ok(());
    };
    for key in elements.iter_mut().flatten() {
        if let Some(selected) = selected_by_position(key, projection)? {
            *key = selected.clone();
        }
    }
    // DataFusion takes no elements of several columns in these two, and no column twice, also if it
    // has two names. As grouping sets, it takes all of them.
    match group {
        Expr::Cube(elements) if elements.len() > MAX_CUBE_ELEMENTS => {
            return Err(CubeError::user(format!(
                "CUBE is limited to {} elements",
                MAX_CUBE_ELEMENTS
            )));
        }
        Expr::Rollup(elements) => {
            let sets = (0..=elements.len()).rev();
            *group = Expr::GroupingSets(sets.map(|n| columns(&elements[..n])).collect());
        }
        Expr::Cube(elements) => {
            let sets = (0..1_usize << elements.len()).map(|left_out| {
                let elements = elements.iter().enumerate();
                let elements = elements.filter(|(i, _)| left_out & (1 << i) == 0);
                columns(elements.map(|(_, element)| element))
            });
            *group = Expr::GroupingSets(sets.collect());
        }
        _ => {}
    }
    Ok(())
}

/// The columns of the elements, each once.
fn columns<'a>(elements: impl IntoIterator<Item = &'a Vec<Expr>>) -> Vec<Expr> {
    elements.into_iter().flatten().unique().cloned().collect()
}

/// The selected expression that a number in `GROUP BY` stands for. DataFusion finds only those that
/// are not in a grouping set, and groups by the number itself otherwise.
fn selected_by_position<'a>(
    key: &Expr,
    projection: &'a [SelectItem],
) -> Result<Option<&'a Expr>, CubeError> {
    let Expr::Value(value) = key else {
        return Ok(None);
    };
    let Value::Number(number, _) = &value.value else {
        return Ok(None);
    };
    let position = number.parse::<usize>().ok().and_then(|n| n.checked_sub(1));
    let selected = position.and_then(|position| {
        // A wildcard stands for any number of columns.
        let items = projection.iter().map(|item| match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
            _ => None,
        });
        items.take_while(Option::is_some).flatten().nth(position)
    });
    match selected {
        Some(selected) => Ok(Some(selected)),
        None => Err(CubeError::user(format!(
            "Position {} in GROUP BY is not in the list of selected columns",
            number
        ))),
    }
}

/// Gives the columns of all sets of an aggregation the same order. DataFusion numbers repeated sets,
/// and chooses the type of the numbers by sets that are equal with their order, but counts them
/// without it. So the numbers could be too large for their type.
pub fn order_grouping_sets(plan: LogicalPlan) -> Result<LogicalPlan, DataFusionError> {
    let plan = plan.transform_up_with_subqueries(|plan| match plan {
        LogicalPlan::Aggregate(aggregate) => {
            let [LogicalExpr::GroupingSet(GroupingSet::GroupingSets(sets))] =
                aggregate.group_expr.as_slice()
            else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            let columns = sets.iter().flatten().unique().collect::<Vec<_>>();
            let sets = sets.iter().map(|set| {
                let set = columns.iter().filter(|column| set.contains(column));
                set.map(|column| (*column).clone()).collect()
            });
            let sets = LogicalExpr::GroupingSet(GroupingSet::GroupingSets(sets.collect()));
            let aggregate = Aggregate::try_new(aggregate.input, vec![sets], aggregate.aggr_expr)?;
            Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
        }
        _ => Ok(Transformed::no(plan)),
    });
    plan.data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::{CubeStoreParser, Statement as CubeStoreStatement};

    fn rewritten(sql: &str) -> Result<String, CubeError> {
        let statement = CubeStoreParser::new(sql, None)?.parse_statement()?;
        let CubeStoreStatement::Statement(mut statement) = statement else {
            panic!("Unexpected statement {:?}", statement)
        };
        rewrite_grouping_sets(&mut statement)?;
        Ok(statement.to_string())
    }

    #[test]
    fn grouping_sets_are_rewritten() {
        let sql = |group: &str| format!("SELECT a, b + 1 AS c, sum(d) FROM s.n.t GROUP BY {group}");
        for (group, expected) in [
            ("ROLLUP (a, b)", "GROUPING SETS ((a, b), (a), ())"),
            ("ROLLUP (1, 2)", "GROUPING SETS ((a, b + 1), (a), ())"),
            ("ROLLUP (a, 1)", "GROUPING SETS ((a), (a), ())"),
            ("a, CUBE (2)", "a, GROUPING SETS ((b + 1), ())"),
            (
                "GROUPING SETS ((1, 2), 1, ())",
                "GROUPING SETS ((a, b + 1), (a), ())",
            ),
            ("ROLLUP ((a, b), 1)", "GROUPING SETS ((a, b), (a, b), ())"),
            (
                "CUBE ((a, b), d)",
                "GROUPING SETS ((a, b, d), (d), (a, b), ())",
            ),
        ] {
            assert_eq!(rewritten(&sql(group)).unwrap(), sql(expected));
        }
        let nested = |group: &str| format!("SELECT * FROM ({}) AS t", sql(group));
        assert_eq!(
            rewritten(&nested("CUBE (1)")).unwrap(),
            nested("GROUPING SETS ((a), ())")
        );

        let error = |sql: &str| rewritten(sql).unwrap_err().message;
        for position in ["0", "4", "1.5"] {
            let message = error(&sql(&format!("ROLLUP ({position})")));
            assert!(message.contains("not in the list"), "{}", message);
        }
        let message = error("SELECT *, a FROM s.n.t GROUP BY ROLLUP (2)");
        assert!(message.contains("not in the list"), "{}", message);
        let message = error(&sql(&format!("CUBE (a{})", ", a".repeat(12))));
        assert!(message.contains("limited to 12"), "{}", message);
    }
}
