use crate::cube_bridge::base_tools::BaseTools;
use crate::cube_bridge::member_sql::MemberSql;
use crate::cube_bridge::query_context::{
    QueryContextData, QueryContextFilter, QueryContextTimeDimension,
};
use crate::planner::QueryNodeContext;
use cubenativeutils::CubeError;
use std::rc::Rc;

/// The condition of a measure `case.when[].context` branch: a data model function of the
/// query node, bound to the cube that declares it.
#[derive(Clone)]
pub struct QueryContextCondition {
    condition: Rc<dyn MemberSql>,
    cube_name: String,
    base_tools: Rc<dyn BaseTools>,
}

impl QueryContextCondition {
    pub(crate) fn new(
        condition: Rc<dyn MemberSql>,
        cube_name: String,
        base_tools: Rc<dyn BaseTools>,
    ) -> Self {
        Self {
            condition,
            cube_name,
            base_tools,
        }
    }

    pub fn holds(&self, node: &QueryNodeContext) -> Result<bool, CubeError> {
        self.base_tools.evaluate_query_context_condition(
            self.condition.clone(),
            self.cube_name.clone(),
            to_bridge(node),
        )
    }
}

fn to_bridge(node: &QueryNodeContext) -> QueryContextData {
    QueryContextData {
        dimensions: node.dimensions.clone(),
        time_dimensions: node
            .time_dimensions
            .iter()
            .map(|td| QueryContextTimeDimension {
                dimension: td.dimension.clone(),
                granularity: td.granularity.clone(),
            })
            .collect(),
        measures: node.measures.clone(),
        filters: node
            .filters
            .iter()
            .map(|filter| QueryContextFilter {
                member: filter.member.clone(),
                operator: filter.operator.clone(),
                values: filter.values.clone(),
            })
            .collect(),
        segments: node.segments.clone(),
    }
}
