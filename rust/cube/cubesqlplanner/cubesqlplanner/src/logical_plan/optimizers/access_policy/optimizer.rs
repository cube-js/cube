use crate::logical_plan::visitor::{LogicalPlanRewriter, NodeRewriteResult};
use crate::logical_plan::*;
use crate::planner::access_policy::{
    ModelAccessPolicies, QueryAccessPolicies, QueryPolicyFilter, RowAccess,
};
use crate::planner::collectors::{collect_cube_names_from_symbols, collect_sub_query_dimensions};
use crate::planner::filter::compiler::FilterCompiler;
use crate::planner::filter::FilterItem;
use crate::planner::planners::multi_stage::PlanningScope;
use crate::planner::planners::{CommonUtils, QueryPlanner};
use crate::planner::state::State;
use crate::planner::{CubeId, MemberSymbol, QueryProperties, TraversalVisitor};
use cubenativeutils::CubeError;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// Gives every query reading a cube the read filter the access policies of
/// its user put on that cube. Runs before pre-aggregations are matched, so a
/// rollup serves a query only together with its read filter.
pub struct AccessPolicyOptimizer {
    query_tools: Rc<State>,
    requested: HashSet<String>,
}

impl AccessPolicyOptimizer {
    /// `requested` names the members the query asks for; a primary key it
    /// doesn't name is one the planner reads to join or deduplicate rows.
    pub fn new(query_tools: Rc<State>, requested: &[Rc<MemberSymbol>]) -> Self {
        Self {
            query_tools,
            requested: requested.iter().map(|member| member.full_name()).collect(),
        }
    }

    pub fn optimize(&self, plan: Rc<RootQuery>) -> Result<Rc<RootQuery>, CubeError> {
        let Some(user_groups) = self.query_tools.request_options().user_groups() else {
            return Ok(plan);
        };
        let mut cubes_and_views = HashSet::new();
        let mut keys_measures = HashMap::new();
        LogicalPlanRewriter::new().rewrite_top_down_with(plan.clone(), |node| {
            match node {
                PlanNode::Query(query) => {
                    cubes_and_views.extend(read_cubes(query).map(|cube| cube.target().to_string()));
                    cubes_and_views.extend(
                        MembersRead::collect(query, &[], |_| false)?
                            .by_view
                            .into_keys(),
                    );
                }
                PlanNode::AggregateMultipliedSubquery(agg) if agg.measure_values.is_none() => {
                    let measures = agg.schema.measures.clone();
                    cubes_and_views.extend(MembersRead::of(&measures)?.by_view.into_keys());
                    keys_measures.insert(agg.keys.id(), measures);
                }
                _ => {}
            }
            Ok(NodeRewriteResult::pass())
        })?;
        let security_context = self.query_tools.access_policy_security_context();
        let evaluator = self.query_tools.cube_evaluator();
        let mut definitions = vec![];
        for name in cubes_and_views.iter() {
            definitions.extend(evaluator.access_policies_for_cube(name.clone())?);
        }
        let policies = ModelAccessPolicies::try_new(&definitions)?.compile(
            cubes_and_views.iter().map(|name| name.as_str()),
            &security_context,
            user_groups,
        )?;

        let plan = LogicalPlanRewriter::new().rewrite_top_down_with(plan, |node| {
            let PlanNode::Query(query) = node else {
                return Ok(NodeRewriteResult::pass());
            };
            let read_filter = self.read_filter(query, &[], &policies)?;
            Ok(match read_filter {
                ReadFilter::Unrestricted => NodeRewriteResult::pass(),
                read_filter => {
                    NodeRewriteResult::rewritten(query.with_read_filter(read_filter).as_plan_node())
                }
            })
        })?;
        if keys_measures.is_empty() {
            return Ok(plan);
        }

        // A multiplied measure is aggregated over the rows its keys query
        // reads, so that query is held to the policies of the measure too.
        LogicalPlanRewriter::new().rewrite_top_down_with(plan, |node| {
            let PlanNode::Subquery(subquery) = node else {
                return Ok(NodeRewriteResult::pass());
            };
            let (Some(measures), SubqueryBody::Query(keys)) =
                (keys_measures.get(&subquery.id), &subquery.body)
            else {
                return Ok(NodeRewriteResult::pass());
            };
            let read_filter = self.read_filter(keys, measures, &policies)?;
            let keys = keys.with_read_filter(read_filter);
            Ok(NodeRewriteResult::rewritten(
                subquery.with_body(SubqueryBody::Query(keys)).as_plan_node(),
            ))
        })
    }

    fn read_filter(
        &self,
        query: &Rc<Query>,
        measures: &[Rc<MemberSymbol>],
        policies: &QueryAccessPolicies,
    ) -> Result<ReadFilter, CubeError> {
        let members = MembersRead::collect(query, measures, |member| self.is_planner_key(member))?;
        let mut items = vec![];
        let mut semi_joins = vec![];
        let mut view_filters = HashMap::new();
        for cube in read_cubes(query) {
            let views = members.views_of.get(cube);
            match members.row_access(policies, cube.target(), members.by_cube.get(cube)) {
                RowAccess::Unrestricted => {}
                RowAccess::Denied => return Ok(ReadFilter::Denied),
                RowAccess::Filtered(policy_filter) => {
                    let filter = self.compile(&policy_filter, None)?;
                    if !reads_only(&filter, &CubeId::cube(cube.target()))? {
                        semi_joins.push(self.semi_join(cube, filter)?);
                    } else if cube.is_joined() {
                        items.push(self.compile(&policy_filter, Some(cube))?);
                    } else {
                        items.push(filter);
                    }
                }
            }
            for view in views.into_iter().flatten() {
                if !view_filters.contains_key(view) {
                    let access = members.row_access(policies, view, members.by_view.get(view));
                    let filter = match access {
                        RowAccess::Unrestricted => None,
                        RowAccess::Denied => return Ok(ReadFilter::Denied),
                        RowAccess::Filtered(filter) => Some(self.compile(&filter, None)?),
                    };
                    view_filters.insert(view.clone(), filter);
                }
                if let Some(filter) = &view_filters[view] {
                    if reads_only(filter, cube)? {
                        items.push(filter.clone());
                    } else {
                        semi_joins.push(self.semi_join(cube, filter.clone())?);
                    }
                }
            }
        }
        Ok(ReadFilter::new(items, semi_joins))
    }

    // A primary key the query doesn't ask for: access policies don't hold it to
    // member-level access, the same way they don't hold the columns of a join.
    fn is_planner_key(&self, member: &Rc<MemberSymbol>) -> bool {
        let MemberSymbol::Dimension(dimension) = member.as_ref() else {
            return false;
        };
        if dimension.is_view() || self.requested.contains(&member.full_name()) {
            return false;
        }
        self.query_tools
            .cube_evaluator()
            .static_data()
            .primary_keys
            .get(member.cube_id().target())
            .is_some_and(|keys| keys.iter().any(|key| key == &member.name()))
    }

    // `owner` resolves the members against a joined instance of their cube.
    fn compile(
        &self,
        filter: &QueryPolicyFilter,
        owner: Option<&CubeId>,
    ) -> Result<FilterItem, CubeError> {
        let mut compiler = self.query_tools.compiler().borrow_mut();
        let filter_compiler =
            FilterCompiler::new(&mut compiler, self.query_tools.query_tools().clone());
        let mut filter_compiler = match owner {
            Some(owner) => filter_compiler.for_owner(owner.clone()),
            None => filter_compiler,
        };
        filter.compile(&mut filter_compiler)
    }

    // The rows of `cube` that `filter`, written against the cube it
    // instantiates or a view over it, keeps. Planned without access policies:
    // a policy filter reads whatever its author wrote it against.
    fn semi_join(&self, cube: &CubeId, filter: FilterItem) -> Result<Rc<SemiJoin>, CubeError> {
        let utils = CommonUtils::new(self.query_tools.clone());
        let keys = utils.primary_keys_dimensions(cube)?;
        let selected_keys = utils.primary_keys_dimensions(&CubeId::cube(cube.target()))?;
        if keys.is_empty() {
            return Err(CubeError::user(format!(
                "Cube '{}' needs a primary key: an access policy filters it by other cubes",
                cube.target()
            )));
        }
        let properties = QueryProperties::builder()
            .query_tools(self.query_tools.clone())
            .dimensions(selected_keys)
            .dimensions_filters(vec![filter.clone()])
            .order_by(vec![])
            .build()?;
        let mut scope = PlanningScope::new();
        let query = QueryPlanner::new(properties, self.query_tools.clone()).plan(&mut scope)?;
        let plan = Rc::new(
            RootQuery::builder()
                .subqueries(scope.into_members())
                .query(query)
                .build(),
        );
        Ok(Rc::new(SemiJoin { keys, filter, plan }))
    }
}

// Whether every member `filter` reads belongs to `cube` itself. A sub-query
// dimension reads other cubes through a subquery the read doesn't join.
fn reads_only(filter: &FilterItem, cube: &CubeId) -> Result<bool, CubeError> {
    let members = filter.all_member_evaluators();
    for member in members.iter() {
        if !collect_sub_query_dimensions(member)?.is_empty() {
            return Ok(false);
        }
    }
    let cubes = collect_cube_names_from_symbols(&members)?;
    Ok(cubes.iter().all(|read| read == cube))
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

/// How a query reads one cube or view: the members it names directly, as
/// access policies name them, and whether it also reads it through a view.
#[derive(Default)]
struct Reads {
    direct: HashSet<String>,
    through_view: bool,
}

impl Reads {
    fn record(&mut self, name: String, path: &ReadPath) {
        if !path.views.is_empty() {
            self.through_view = true;
        } else if path.named {
            self.direct.insert(name);
        }
    }
}

/// How the traversal reached a member: the views it went through, outermost
/// first, and whether the query names it rather than another member's SQL.
#[derive(Clone)]
struct ReadPath {
    views: Vec<String>,
    named: bool,
}

/// The members of each cube and view a query reads, and the views it reads
/// each cube through.
#[derive(Default)]
struct MembersRead {
    by_cube: HashMap<CubeId, Reads>,
    by_view: HashMap<String, Reads>,
    views_of: HashMap<CubeId, HashSet<String>>,
}

impl MembersRead {
    fn collect(
        query: &Query,
        measures: &[Rc<MemberSymbol>],
        skip: impl Fn(&Rc<MemberSymbol>) -> bool,
    ) -> Result<Self, CubeError> {
        let mut symbols = all_symbols(query.schema(), query.filter());
        symbols.retain(|symbol| !skip(symbol));
        symbols.extend(measures.iter().cloned());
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
        Self::of(&symbols)
    }

    fn of(symbols: &[Rc<MemberSymbol>]) -> Result<Self, CubeError> {
        let mut result = Self::default();
        for symbol in symbols.iter() {
            result.apply(
                symbol,
                &ReadPath {
                    views: vec![],
                    named: true,
                },
            )?;
        }
        Ok(result)
    }

    // A view grants the members it exposes, so only the members read directly
    // are held to member-level access.
    fn row_access(
        &self,
        policies: &QueryAccessPolicies,
        target: &str,
        reads: Option<&Reads>,
    ) -> RowAccess {
        match reads {
            Some(reads) => policies.row_access(
                target,
                reads.direct.iter().map(|name| name.as_str()),
                reads.through_view,
            ),
            None => policies.row_access(target, [], false),
        }
    }
}

impl TraversalVisitor for MembersRead {
    type State = ReadPath;

    // The members another member's SQL references are not held to member-level
    // access: its author granted them, the same way a view does.
    fn on_node_traverse(
        &mut self,
        node: &Rc<MemberSymbol>,
        path: &ReadPath,
    ) -> Result<Option<ReadPath>, CubeError> {
        let is_view = match node.as_ref() {
            MemberSymbol::TimeDimension(time_dimension) => {
                return self.on_node_traverse(time_dimension.base_symbol(), path);
            }
            MemberSymbol::Dimension(dimension) => dimension.is_view(),
            MemberSymbol::Measure(measure) => measure.is_view(),
            MemberSymbol::Ref(reference) => reference.target_member().is_some(),
            MemberSymbol::MemberExpression(_) => return Ok(Some(path.clone())),
        };
        let cube = node.cube_id();
        let name = format!("{}.{}", cube.target(), node.name());
        if is_view {
            let view = cube.target().to_string();
            self.by_view
                .entry(view.clone())
                .or_default()
                .record(name, path);
            let mut views = path.views.clone();
            views.push(view);
            return Ok(Some(ReadPath {
                views,
                named: false,
            }));
        }
        if !path.views.is_empty() {
            self.views_of
                .entry(cube.clone())
                .or_default()
                .extend(path.views.iter().cloned());
        }
        self.by_cube
            .entry(cube.clone())
            .or_default()
            .record(name, path);
        Ok(Some(ReadPath {
            views: path.views.clone(),
            named: false,
        }))
    }
}
