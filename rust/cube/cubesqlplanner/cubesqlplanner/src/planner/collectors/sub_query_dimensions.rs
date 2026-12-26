use crate::planner::query_tools::QueryTools;
use crate::planner::{DimensionSymbol, JoinTree, MemberSymbol, TraversalVisitor};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::collections::HashSet;
use std::rc::Rc;

pub struct SubQueryDimensionsCollector<'a> {
    pub sub_query_dimensions: Vec<Rc<MemberSymbol>>,
    // A masked member renders its mask filter, whose members it doesn't
    // depend on, so with these the filter is traversed along with the member.
    query_tools: Option<&'a QueryTools>,
    traversed_mask_filters: HashSet<String>,
}

impl<'a> SubQueryDimensionsCollector<'a> {
    pub fn new() -> Self {
        Self {
            sub_query_dimensions: vec![],
            query_tools: None,
            traversed_mask_filters: HashSet::new(),
        }
    }

    pub fn with_mask_filters(query_tools: &'a QueryTools) -> Self {
        Self {
            sub_query_dimensions: vec![],
            query_tools: Some(query_tools),
            traversed_mask_filters: HashSet::new(),
        }
    }

    fn traverse_mask_filter(&mut self, node: &Rc<MemberSymbol>) -> Result<(), CubeError> {
        let Some(query_tools) = self.query_tools else {
            return Ok(());
        };
        let full_name = node.full_name();
        let Some(filter) = query_tools.member_mask_filter(&full_name) else {
            return Ok(());
        };
        if self.traversed_mask_filters.insert(full_name) {
            for member in filter.all_member_evaluators() {
                self.apply(&member, &())?;
            }
        }
        Ok(())
    }

    pub fn extract_result(self) -> Vec<Rc<MemberSymbol>> {
        self.sub_query_dimensions
            .into_iter()
            .unique_by(|m| m.id().clone())
            .collect()
    }

    fn check_dim_has_measures(&self, dim: &DimensionSymbol) -> bool {
        for dep in dim.get_dependencies().iter() {
            if dep.is_measure() {
                return true;
            }
        }
        false
    }
}

impl TraversalVisitor for SubQueryDimensionsCollector<'_> {
    type State = ();
    fn on_node_traverse(
        &mut self,
        node: &Rc<MemberSymbol>,
        _state: &Self::State,
    ) -> Result<Option<Self::State>, CubeError> {
        self.traverse_mask_filter(node)?;
        match node.as_ref() {
            MemberSymbol::Dimension(dim) => {
                if dim.is_sub_query() {
                    if !self.check_dim_has_measures(dim) {
                        return Err(CubeError::user(format!(
                            "Subquery dimension {} should reference at least one measure",
                            dim.full_name()
                        )));
                    }
                    self.sub_query_dimensions.push(node.clone());
                    // Its own subquery plans the sub_query dimensions its SQL reads,
                    // over a join that has their cubes; the query reading it may not.
                    return Ok(None);
                }
                Ok(Some(()))
            }
            MemberSymbol::TimeDimension(dim) => self.on_node_traverse(dim.base_symbol(), &()),
            MemberSymbol::Measure(_) | MemberSymbol::MemberExpression(_) | MemberSymbol::Ref(_) => {
                Ok(Some(()))
            }
        }
    }
}

pub fn collect_sub_query_dimensions_from_members(
    members: &Vec<Rc<MemberSymbol>>,
    join: &JoinTree,
    query_tools: &QueryTools,
) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
    collect_sub_query_dimensions_from_symbols(members, join, query_tools)
}

pub fn collect_sub_query_dimensions_from_symbols(
    members: &Vec<Rc<MemberSymbol>>,
    join: &JoinTree,
    query_tools: &QueryTools,
) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
    let mut visitor = SubQueryDimensionsCollector::with_mask_filters(query_tools);
    for member in members.iter() {
        visitor.apply(member, &())?;
    }
    for join_item in join.joins() {
        for dep in join_item.on_sql().get_dependencies() {
            visitor.apply(&dep, &())?;
        }
    }
    Ok(visitor.extract_result())
}

pub fn collect_sub_query_dimensions(
    node: &Rc<MemberSymbol>,
) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
    let mut visitor = SubQueryDimensionsCollector::new();
    visitor.apply(node, &())?;
    Ok(visitor.extract_result())
}
