use super::SqlNode;
use crate::physical_plan::SqlEvaluatorVisitor;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::SingleRow;
use crate::planner::MemberSymbol;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// Renders measures inside an ungrouped query as their aggregate over the
/// single row each result row comes from.
pub struct UngroupedQueryFinalMeasureSqlNode {
    input: Rc<dyn SqlNode>,
}

impl UngroupedQueryFinalMeasureSqlNode {
    pub fn new(input: Rc<dyn SqlNode>) -> Rc<Self> {
        Rc::new(Self { input })
    }

    pub fn input(&self) -> &Rc<dyn SqlNode> {
        &self.input
    }
}

impl SqlNode for UngroupedQueryFinalMeasureSqlNode {
    fn to_sql(
        &self,
        visitor: &SqlEvaluatorVisitor,
        node: &Rc<MemberSymbol>,
        query_tools: Rc<QueryTools>,
        node_processor: Rc<dyn SqlNode>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let single_row = node.as_measure()?.kind().aggregate_wrap().on_single_row();
        // `CASE WHEN … IS NOT NULL THEN 1 END` is paren-safe around its child;
        // a bare value must propagate the flag.
        let child_visitor = match single_row {
            SingleRow::NotNullIndicator => visitor.with_arg_needs_paren_safe(false),
            SingleRow::Value => visitor.clone(),
        };
        let input = self.input.to_sql(
            &child_visitor,
            node,
            query_tools.clone(),
            node_processor.clone(),
            templates,
        )?;

        Ok(if input == "*" {
            "1".to_string()
        } else {
            match single_row {
                SingleRow::NotNullIndicator => {
                    format!("CASE WHEN ({}) IS NOT NULL THEN 1 END", input) //TODO templates!!
                }
                SingleRow::Value => input,
            }
        })
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self.clone()
    }

    fn childs(&self) -> Vec<Rc<dyn SqlNode>> {
        vec![self.input.clone()]
    }
}
