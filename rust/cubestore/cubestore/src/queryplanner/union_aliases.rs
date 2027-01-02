use datafusion::sql::parser::Statement;
use sqlparser::ast::{
    Ident, Query, Select, SetExpr, SetOperator, TableAlias, TableFactor, TableWithJoins, VisitMut,
    VisitorMut,
};
use std::ops::ControlFlow;

/// Aliases the unions a join reads unaliased. DataFusion leaves union columns unqualified and
/// rejects a join where one shares a name with another column, even if the query doesn't use it.
pub fn alias_joined_unions(statement: &mut Statement) {
    if let Statement::Statement(statement) = statement {
        let _ = statement.visit(&mut AliasJoinedUnions { aliases: 0 });
    }
}

struct AliasJoinedUnions {
    aliases: usize,
}

impl VisitorMut for AliasJoinedUnions {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let joined = select.from.len() > 1;
        self.visit_tables(&mut select.from, joined);
        ControlFlow::Continue(())
    }
}

impl AliasJoinedUnions {
    fn visit_tables(&mut self, tables: &mut [TableWithJoins], joined: bool) {
        for table in tables {
            let joined = joined || !table.joins.is_empty();
            self.visit_relation(&mut table.relation, joined);
            for join in &mut table.joins {
                self.visit_relation(&mut join.relation, true);
            }
        }
    }

    fn visit_relation(&mut self, relation: &mut TableFactor, joined: bool) {
        match relation {
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => self.visit_tables(
                std::slice::from_mut(table_with_joins),
                joined && alias.is_none(),
            ),
            TableFactor::Derived {
                subquery,
                alias: alias @ None,
                ..
            } if joined => {
                if is_union(subquery) {
                    self.aliases += 1;
                    *alias = Some(TableAlias {
                        explicit: true,
                        name: Ident::new(format!("__union_{}", self.aliases)),
                        columns: Vec::new(),
                        at: None,
                    });
                } else if let Some(select) = first_select(&mut subquery.body) {
                    // Its columns keep the qualifiers of the tables it reads.
                    self.visit_tables(&mut select.from, true);
                }
            }
            _ => {}
        }
    }
}

/// Whether the columns of `query` are the ones of a union. `INTERSECT` and `EXCEPT` have the
/// columns of their left side.
fn is_union(query: &Query) -> bool {
    let mut body = query.body.as_ref();
    loop {
        body = match body {
            SetExpr::SetOperation {
                op: SetOperator::Union,
                ..
            } => return true,
            SetExpr::SetOperation { left, .. } => left,
            SetExpr::Query(query) => &query.body,
            _ => return false,
        }
    }
}

/// The select that names the columns of a query that isn't a union.
fn first_select(body: &mut SetExpr) -> Option<&mut Select> {
    match body {
        SetExpr::Select(select) => Some(select),
        SetExpr::Query(query) => first_select(&mut query.body),
        SetExpr::SetOperation { left, .. } => first_select(left),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::{CubeStoreParser, Statement as CubeStoreStatement};
    use pretty_assertions::assert_eq;

    fn aliased(sql: &str) -> String {
        let statement = CubeStoreParser::new(sql, None)
            .unwrap()
            .parse_statement()
            .unwrap();
        let CubeStoreStatement::Statement(statement) = statement else {
            panic!("not a query: {:?}", statement)
        };
        let mut statement = Statement::Statement(Box::new(statement));
        alias_joined_unions(&mut statement);
        statement.to_string()
    }

    #[test]
    fn aliases_joined_unions() {
        const UNION: &str = "(SELECT x FROM a UNION ALL SELECT x FROM b)";
        for (sql, expected) in [
            (
                format!("SELECT x FROM {UNION} JOIN {UNION} ON true"),
                format!("SELECT x FROM {UNION} AS __union_1 JOIN {UNION} AS __union_2 ON true"),
            ),
            (
                format!("SELECT x FROM c, {UNION}"),
                format!("SELECT x FROM c, {UNION} AS __union_1"),
            ),
            (
                format!("SELECT x FROM (SELECT x FROM {UNION}) JOIN c ON true"),
                format!("SELECT x FROM (SELECT x FROM {UNION} AS __union_1) JOIN c ON true"),
            ),
            (
                format!("SELECT x FROM ({UNION} JOIN c ON true)"),
                format!("SELECT x FROM ({UNION} AS __union_1 JOIN c ON true)"),
            ),
            (
                format!("SELECT x FROM ({UNION} EXCEPT SELECT x FROM d) JOIN c ON true"),
                format!(
                    "SELECT x FROM ({UNION} EXCEPT SELECT x FROM d) AS __union_1 JOIN c ON true"
                ),
            ),
            (
                format!(
                    "SELECT x FROM (SELECT x FROM {UNION} EXCEPT SELECT x FROM d) JOIN c ON true"
                ),
                format!(
                    "SELECT x FROM (SELECT x FROM {UNION} AS __union_1 EXCEPT SELECT x FROM d) \
                     JOIN c ON true"
                ),
            ),
            (
                format!("SELECT x FROM c WHERE x IN (SELECT x FROM {UNION} JOIN d ON true)"),
                format!(
                    "SELECT x FROM c WHERE x IN \
                     (SELECT x FROM {UNION} AS __union_1 JOIN d ON true)"
                ),
            ),
        ] {
            assert_eq!(aliased(&sql), expected);
        }
    }

    #[test]
    fn keeps_other_queries() {
        const UNION: &str = "(SELECT x FROM a UNION ALL SELECT x FROM b)";
        for sql in [
            format!("SELECT x FROM {UNION}"),
            format!("SELECT x FROM {UNION} AS u JOIN c ON true"),
            format!("SELECT x FROM (SELECT x FROM {UNION}) AS u JOIN c ON true"),
            "SELECT x FROM (SELECT x FROM a) JOIN c ON true".to_string(),
            "SELECT x FROM (SELECT x FROM a EXCEPT SELECT x FROM b) JOIN c ON true".to_string(),
        ] {
            assert_eq!(aliased(&sql), sql);
        }
    }
}
