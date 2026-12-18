use crate::physical_plan::sql_nodes::SqlNode;
use crate::physical_plan::SqlEvaluatorVisitor;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::CubeTableSymbol;
use cubenativeutils::CubeError;
use lazy_static::lazy_static;
use regex::Regex;
use std::rc::Rc;

/// Renders a cube's table expression: `sql_table:` as is, `sql:` in
/// parentheses, or just the table name for a plain `SELECT * FROM table`.
pub fn cube_table_sql(
    symbol: &CubeTableSymbol,
    visitor: &SqlEvaluatorVisitor,
    node_processor: Rc<dyn SqlNode>,
    query_tools: Rc<QueryTools>,
    templates: &PlanSqlTemplates,
) -> Result<String, CubeError> {
    if let Some(member_sql) = symbol.member_sql() {
        lazy_static! {
            static ref SIMPLE_ASTERIX_RE: Regex =
                Regex::new(r#"(?i)^\s*select\s+\*\s+from\s+([a-zA-Z0-9_\-`".*]+)\s*$"#).unwrap();
        }
        let sql = member_sql.eval(visitor, node_processor, query_tools, templates)?;
        let res = if symbol.is_table_sql() {
            sql
        } else {
            if let Some(captures) = SIMPLE_ASTERIX_RE.captures(&sql) {
                if let Some(table) = captures.get(1) {
                    table.as_str().to_owned()
                } else {
                    format!("({})", sql)
                }
            } else {
                format!("({})", sql)
            }
        };
        Ok(res)
    } else {
        Err(CubeError::internal(format!(
            "Cube {} doesn't have sql evaluator",
            symbol.cube_id()
        )))
    }
}
