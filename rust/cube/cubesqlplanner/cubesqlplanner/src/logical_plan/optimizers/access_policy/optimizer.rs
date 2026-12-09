use crate::logical_plan::visitor::{LogicalPlanRewriter, NodeRewriteResult};
use crate::logical_plan::*;
use crate::planner::access_policy::{QueryAccessPolicies, RowAccess};
use crate::planner::filter::compiler::FilterCompiler;
use crate::planner::state::State;
use crate::planner::{CubeId, MemberSymbol, TraversalVisitor};
use cubenativeutils::CubeError;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// Gives every query reading a cube the read filter the access policies of
/// its user put on that cube. Runs before pre-aggregations are matched, so a
/// rollup serves a query only together with its read filter.
pub struct AccessPolicyOptimizer {
    query_tools: Rc<State>,
}

impl AccessPolicyOptimizer {
    pub fn new(query_tools: Rc<State>) -> Self {
        Self { query_tools }
    }

    pub fn optimize(&self, plan: Rc<RootQuery>) -> Result<Rc<RootQuery>, CubeError> {
        let Some(user_groups) = self.query_tools.request_options().user_groups() else {
            return Ok(plan);
        };
        let mut cubes = HashSet::new();
        LogicalPlanRewriter::new().rewrite_top_down_with(plan.clone(), |node| {
            if let PlanNode::Query(query) = node {
                cubes.extend(read_cubes(query).map(|cube| cube.target().to_string()));
            }
            Ok(NodeRewriteResult::pass())
        })?;
        let security_context = self
            .query_tools
            .compiler()
            .borrow()
            .security_context()
            .clone();
        let policies = self.query_tools.model_context().access_policies().compile(
            cubes.iter().map(|cube| cube.as_str()),
            &security_context,
            user_groups,
        )?;

        LogicalPlanRewriter::new().rewrite_top_down_with(plan, |node| {
            let PlanNode::Query(query) = node else {
                return Ok(NodeRewriteResult::pass());
            };
            let read_filter = self.read_filter(query, &policies)?;
            Ok(match read_filter {
                ReadFilter::Unrestricted => NodeRewriteResult::pass(),
                read_filter => {
                    NodeRewriteResult::rewritten(query.with_read_filter(read_filter).as_plan_node())
                }
            })
        })
    }

    fn read_filter(
        &self,
        query: &Rc<Query>,
        policies: &QueryAccessPolicies,
    ) -> Result<ReadFilter, CubeError> {
        let members = MembersRead::collect(query)?;
        let mut items = vec![];
        for cube in read_cubes(query) {
            let access = if members.via_view.contains(cube) {
                policies.row_access(cube.target(), [])
            } else {
                let names = members.by_cube.get(cube).into_iter().flatten();
                policies.row_access(cube.target(), names.map(|name| name.as_str()))
            };
            match access {
                RowAccess::Unrestricted => {}
                RowAccess::Denied => return Ok(ReadFilter::Denied),
                RowAccess::Filtered(filter) => {
                    let mut compiler = self.query_tools.compiler().borrow_mut();
                    let filter_compiler =
                        FilterCompiler::new(&mut compiler, self.query_tools.query_tools().clone());
                    let mut filter_compiler = if cube.is_joined() {
                        filter_compiler.for_owner(cube.clone())
                    } else {
                        filter_compiler
                    };
                    items.push(filter.compile(&mut filter_compiler)?);
                }
            }
        }
        Ok(if items.is_empty() {
            ReadFilter::Unrestricted
        } else {
            ReadFilter::Rows(items)
        })
    }
}

fn read_cubes(query: &Query) -> impl Iterator<Item = &CubeId> {
    let from = query.from();
    from.root()
        .into_iter()
        .chain(from.joins().iter().map(|join| join.relation()))
        .filter_map(|relation| match relation {
            Relation::Cube { cube, .. } => Some(cube.cube_id()),
            _ => None,
        })
}

/// The members of each cube a query reads, as access policies name them,
/// and the cubes it reads through a view.
#[derive(Default)]
struct MembersRead {
    by_cube: HashMap<CubeId, HashSet<String>>,
    via_view: HashSet<CubeId>,
}

impl MembersRead {
    fn collect(query: &Query) -> Result<Self, CubeError> {
        let mut symbols = all_symbols(query.schema(), query.filter());
        symbols.extend(
            query
                .modifers()
                .order_by
                .iter()
                .map(|item| item.member_symbol()),
        );
        for conditional in query.conditional_measures() {
            symbols.push(conditional.base.clone());
            symbols.extend(conditional.condition.all_member_evaluators());
        }
        let mut result = Self::default();
        for symbol in symbols.iter() {
            result.apply(symbol, &false)?;
        }
        Ok(result)
    }
}

impl TraversalVisitor for MembersRead {
    // Whether the member is reached through a view.
    type State = bool;

    fn on_node_traverse(
        &mut self,
        node: &Rc<MemberSymbol>,
        via_view: &bool,
    ) -> Result<Option<bool>, CubeError> {
        let is_view = match node.as_ref() {
            MemberSymbol::TimeDimension(time_dimension) => {
                return self.on_node_traverse(time_dimension.base_symbol(), via_view);
            }
            MemberSymbol::Dimension(dimension) => dimension.is_view(),
            MemberSymbol::Measure(measure) => measure.is_view(),
            MemberSymbol::Ref(reference) => reference.target_member().is_some(),
            MemberSymbol::MemberExpression(_) => return Ok(Some(*via_view)),
        };
        if is_view {
            return Ok(Some(true));
        }
        let cube = node.cube_id();
        if *via_view {
            self.via_view.insert(cube.clone());
        }
        self.by_cube
            .entry(cube.clone())
            .or_default()
            .insert(format!("{}.{}", cube.target(), node.name()));
        Ok(Some(*via_view))
    }
}
