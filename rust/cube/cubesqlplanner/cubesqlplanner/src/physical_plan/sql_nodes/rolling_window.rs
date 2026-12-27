use super::SqlNode;
use crate::physical_plan::SqlEvaluatorVisitor;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::AggregateWrap;
use crate::planner::MemberSymbol;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// Merges the partial values a rolling window produces over `input`.
/// Kinds whose partials do not merge are delegated to `default_processor`,
/// which renders them as a plain aggregation.
pub struct RollingWindowNode {
    input: Rc<dyn SqlNode>,
    default_processor: Rc<dyn SqlNode>,
}

impl RollingWindowNode {
    pub fn new(input: Rc<dyn SqlNode>, default_processor: Rc<dyn SqlNode>) -> Rc<Self> {
        Rc::new(Self {
            input,
            default_processor,
        })
    }

    pub fn input(&self) -> &Rc<dyn SqlNode> {
        &self.input
    }
}

impl SqlNode for RollingWindowNode {
    fn to_sql(
        &self,
        visitor: &SqlEvaluatorVisitor,
        node: &Rc<MemberSymbol>,
        query_tools: Rc<QueryTools>,
        node_processor: Rc<dyn SqlNode>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let m = node.as_measure()?;
        let delegate = || {
            self.default_processor.to_sql(
                visitor,
                node,
                query_tools.clone(),
                node_processor.clone(),
                templates,
            )
        };
        let render_input = || -> Result<String, CubeError> {
            let inner_visitor = visitor.with_arg_needs_paren_safe(false);
            self.input.to_sql(
                &inner_visitor,
                node,
                query_tools.clone(),
                node_processor.clone(),
                templates,
            )
        };
        Ok(match m.kind().partial_merge() {
            Some(AggregateWrap::Function(name)) => format!("{}({})", name, render_input()?),
            Some(AggregateWrap::CountDistinctApprox) => {
                templates.hll_cardinality_merge(render_input()?)?
            }
            Some(
                AggregateWrap::PassThrough
                | AggregateWrap::CountDistinct
                | AggregateWrap::CountDistinctApproxState,
            ) => {
                return Err(CubeError::internal(format!(
                    "Unexpected partial merge for rolling window measure {}",
                    node.full_name()
                )))
            }
            None => delegate()?,
        })
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self.clone()
    }

    fn childs(&self) -> Vec<Rc<dyn SqlNode>> {
        vec![self.input.clone()]
    }
}
