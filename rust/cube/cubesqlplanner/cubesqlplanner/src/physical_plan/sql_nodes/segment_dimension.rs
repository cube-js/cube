use super::SqlNode;
use crate::physical_plan::SqlEvaluatorVisitor;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::MemberSymbol;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// Wraps a segment projected as a dimension with the dialect's segment form
/// (e.g. MSSQL `CAST(... AS BIT)`), so a boolean segment is a valid selected
/// value. Pass-through for everything else.
pub struct SegmentDimensionSqlNode {
    input: Rc<dyn SqlNode>,
}

impl SegmentDimensionSqlNode {
    pub fn new(input: Rc<dyn SqlNode>) -> Rc<Self> {
        Rc::new(Self { input })
    }

    pub fn input(&self) -> &Rc<dyn SqlNode> {
        &self.input
    }
}

impl SqlNode for SegmentDimensionSqlNode {
    fn to_sql(
        &self,
        visitor: &SqlEvaluatorVisitor,
        node: &Rc<MemberSymbol>,
        query_tools: Rc<QueryTools>,
        node_processor: Rc<dyn SqlNode>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let input = self.input.to_sql(
            visitor,
            node,
            query_tools.clone(),
            node_processor.clone(),
            templates,
        )?;
        match node.as_ref() {
            MemberSymbol::MemberExpression(e) if e.is_segment() => {
                templates.wrap_segment_select(input)
            }
            MemberSymbol::Dimension(_)
            | MemberSymbol::TimeDimension(_)
            | MemberSymbol::Measure(_)
            | MemberSymbol::MemberExpression(_)
            | MemberSymbol::Ref(_)
            | MemberSymbol::SharedDimension(_) => Ok(input),
        }
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self.clone()
    }

    fn childs(&self) -> Vec<Rc<dyn SqlNode>> {
        vec![self.input.clone()]
    }
}
