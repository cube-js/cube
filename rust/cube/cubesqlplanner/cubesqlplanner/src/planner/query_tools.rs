use super::{CubeId, JoinTree, ModelCubes, ParamsAllocator};
use crate::cube_bridge::base_query_options::{FilterValue, MaskedMemberItem};
use crate::cube_bridge::base_tools::BaseTools;
use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::cube_bridge::join_graph::JoinGraph;
use crate::cube_bridge::sql_templates_render::SqlTemplatesRender;
use crate::planner::filter::FilterItem;
use crate::planner::model_context::QueryModelContext;
use crate::planner::naming;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::MemberSymbol;
use chrono_tz::Tz;
use cubenativeutils::CubeError;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// The edges of a join tree, comparable across trees: the root and every
/// `(parent, cube)` pair.
#[derive(Debug, Hash, PartialEq, Eq, Clone)]
pub struct JoinKey {
    root: CubeId,
    joins: Vec<(CubeId, CubeId)>,
}

impl JoinKey {
    pub fn from_tree(tree: &JoinTree) -> Self {
        Self {
            root: tree.root().cube_id().clone(),
            joins: tree
                .joins()
                .iter()
                .map(|item| (item.original_from().clone(), item.cube().cube_id().clone()))
                .collect(),
        }
    }

    /// Whether all of this key's joins appear in `other`, which walks from the
    /// same root and holds strictly more of them.
    ///
    /// Containment of the edge set, not of a path: `other` may extend this key
    /// along a sibling branch rather than along the same walk. That is still a
    /// tree this key's rows survive in, which is all the caller needs.
    pub fn is_nested_in(&self, other: &JoinKey) -> bool {
        self.root == other.root
            && self.joins.len() < other.joins.len()
            && self.joins.iter().all(|item| other.joins.contains(item))
    }

    /// Whether `other` is a different tree that reads every cube this key
    /// reads, whichever cube either one walks from.
    pub fn cubes_within(&self, other: &JoinKey) -> bool {
        self != other && self.cubes().all(|cube| other.cubes().any(|c| c == cube))
    }

    fn cubes(&self) -> impl Iterator<Item = &CubeId> {
        std::iter::once(&self.root).chain(self.joins.iter().map(|(_, cube)| cube))
    }
}

pub struct QueryTools {
    cube_evaluator: Rc<dyn CubeEvaluator>,
    model_cubes: Rc<ModelCubes>,
    base_tools: Rc<dyn BaseTools>,
    join_graph: Rc<dyn JoinGraph>,
    templates_render: Rc<dyn SqlTemplatesRender>,
    model_context: QueryModelContext,
    params_allocator: Rc<RefCell<ParamsAllocator>>,
    timezone: Tz,
    convert_tz_for_raw_time_dimension: bool,
    masked_members: HashSet<String>,
    // Compiled mask filters keyed by member full path. Populated once by
    // `State` after the `Rc<QueryTools>` exists (the FilterCompiler needs it),
    // then read-only — the `RefCell` only carries the construction phase.
    // Nothing reachable from a stored `FilterItem` holds an `Rc<QueryTools>`,
    // so this cache forms no reference cycle. It stays here only until the
    // early-compilation refactor resolves mask filters up front.
    member_mask_filters: RefCell<HashMap<String, FilterItem>>,
    // Filters the sub-queries of `sub_query` dimensions always apply, keyed by
    // dimension full path. Compiled and installed by `State` like the mask filters.
    sub_query_filters: RefCell<HashMap<String, FilterItem>>,
    // Building templates re-fetches them from JS and recompiles them, and the
    // planner asks for them several times per query.
    plan_sql_templates: RefCell<Option<PlanSqlTemplates>>,
    external_plan_sql_templates: RefCell<Option<PlanSqlTemplates>>,
}

impl QueryTools {
    /// Builds the per-query leaf. The mutable per-query state (the
    /// `Compiler` and the join-tree cache) lives in `State`, which owns
    /// this and fills `member_mask_filters` once it has a `Compiler`.
    /// Keeping `QueryTools` free of any cache that can hold an
    /// `Rc<QueryTools>` is what prevents the planner's reference-cycle leaks.
    pub fn try_new(
        cube_evaluator: Rc<dyn CubeEvaluator>,
        base_tools: Rc<dyn BaseTools>,
        join_graph: Rc<dyn JoinGraph>,
        timezone_name: Option<String>,
        export_annotated_sql: bool,
        convert_tz_for_raw_time_dimension: bool,
        masked_members: Option<Vec<MaskedMemberItem>>,
        model_context: QueryModelContext,
    ) -> Result<Rc<Self>, CubeError> {
        let templates_render = model_context.sql_templates(false, || base_tools.sql_templates())?;
        let timezone = if let Some(timezone) = timezone_name {
            timezone
                .parse::<Tz>()
                .map_err(|_| CubeError::user(format!("Incorrect timezone {}", timezone)))?
        } else {
            Tz::UTC
        };

        let mut masked_set = HashSet::new();
        if let Some(items) = &masked_members {
            for item in items {
                masked_set.insert(item.member.clone());
            }
        }

        Ok(Rc::new(Self {
            model_cubes: ModelCubes::new(cube_evaluator.clone()),
            cube_evaluator,
            base_tools,
            join_graph,
            templates_render,
            model_context,
            params_allocator: Rc::new(RefCell::new(ParamsAllocator::new(export_annotated_sql))),
            timezone,
            convert_tz_for_raw_time_dimension,
            masked_members: masked_set,
            member_mask_filters: RefCell::new(HashMap::new()),
            sub_query_filters: RefCell::new(HashMap::new()),
            plan_sql_templates: RefCell::new(None),
            external_plan_sql_templates: RefCell::new(None),
        }))
    }

    /// Installs the compiled mask filters. Called once by `State` after it
    /// has compiled them (it owns the `Compiler` needed to do so).
    pub(crate) fn set_member_mask_filters(&self, filters: HashMap<String, FilterItem>) {
        *self.member_mask_filters.borrow_mut() = filters;
    }

    pub(crate) fn set_sub_query_filters(&self, filters: HashMap<String, FilterItem>) {
        *self.sub_query_filters.borrow_mut() = filters;
    }

    pub fn sub_query_filter(&self, dimension_path: &str) -> Option<FilterItem> {
        self.sub_query_filters.borrow().get(dimension_path).cloned()
    }

    pub fn has_sub_query_filters(&self) -> bool {
        !self.sub_query_filters.borrow().is_empty()
    }

    pub fn is_member_masked(&self, member_path: &str) -> bool {
        self.masked_members.contains(member_path)
    }

    /// Whether anything `symbol` reads, directly or transitively, is masked.
    pub fn reads_masked_member(&self, symbol: &MemberSymbol) -> bool {
        symbol.get_dependencies().iter().any(|dependency| {
            // A time dimension is masked by its member's name, but its granularity
            // `sql` is a dependency of its own, so recurse into it as it is.
            let named = match dependency.as_ref() {
                MemberSymbol::TimeDimension(time_dimension) => time_dimension.base_symbol(),
                _ => dependency,
            };
            self.is_member_masked(&named.full_name()) || self.reads_masked_member(dependency)
        })
    }

    /// Whether the query has any masked members at all. `masked_members` is
    /// fixed at `try_new`, so this is a cheap, stable signal used to skip
    /// building the unmasked reference tree for queries with no masking.
    pub fn has_masked_members(&self) -> bool {
        !self.masked_members.is_empty()
    }

    pub fn member_mask_filter(&self, member_path: &str) -> Option<FilterItem> {
        self.member_mask_filters.borrow().get(member_path).cloned()
    }

    /// The members the mask filters of the query read. A mask filter renders
    /// them unmasked.
    pub fn mask_filter_members(&self) -> Vec<Rc<MemberSymbol>> {
        self.member_mask_filters
            .borrow()
            .values()
            .flat_map(|filter| filter.all_member_evaluators())
            .collect()
    }

    pub fn cube_evaluator(&self) -> &Rc<dyn CubeEvaluator> {
        &self.cube_evaluator
    }

    pub fn model_cubes(&self) -> &Rc<ModelCubes> {
        &self.model_cubes
    }

    pub fn plan_sql_templates(&self, external: bool) -> Result<PlanSqlTemplates, CubeError> {
        let cache = if external {
            &self.external_plan_sql_templates
        } else {
            &self.plan_sql_templates
        };
        if let Some(templates) = cache.borrow().as_ref() {
            return Ok(templates.clone());
        }
        let driver_tools = self.base_tools.driver_tools(external)?;
        let templates = if external {
            let render = self
                .model_context
                .sql_templates(true, || driver_tools.sql_templates())?;
            PlanSqlTemplates::new(render, driver_tools, true)
        } else {
            // `driverTools(false)` is the base query itself, whose templates
            // `try_new` already fetched.
            PlanSqlTemplates::new(self.templates_render.clone(), driver_tools, false)
        };
        *cache.borrow_mut() = Some(templates.clone());
        Ok(templates)
    }

    pub fn base_tools(&self) -> &Rc<dyn BaseTools> {
        &self.base_tools
    }

    pub fn join_graph(&self) -> &Rc<dyn JoinGraph> {
        &self.join_graph
    }

    pub fn timezone(&self) -> Tz {
        self.timezone
    }

    pub fn convert_tz_for_raw_time_dimension(&self) -> bool {
        self.convert_tz_for_raw_time_dimension
    }

    pub fn alias_name(&self, name: &str) -> String {
        naming::alias_name(name)
    }

    pub fn cube_alias_name(&self, name: &str, prefix: &Option<String>) -> String {
        if let Some(prefix) = prefix {
            self.alias_name(&format!("{}__{}", prefix, self.alias_name(name)))
        } else {
            self.alias_name(name)
        }
    }

    pub fn alias_for_cube(&self, cube_id: &CubeId) -> Result<String, CubeError> {
        if cube_id.is_joined() {
            return self.model_cubes.alias_base(cube_id);
        }
        let cube_definition = self
            .cube_evaluator()
            .cube_from_path(cube_id.target().to_string())?;
        let res = if let Some(sql_alias) = &cube_definition.static_data().sql_alias {
            sql_alias.clone()
        } else {
            cube_id.to_string()
        };
        Ok(res)
    }

    pub fn templates_render(&self) -> Rc<dyn SqlTemplatesRender> {
        self.templates_render.clone()
    }

    pub fn allocate_param(&self, name: &str) -> String {
        self.params_allocator.borrow_mut().allocate_param(name)
    }
    pub fn get_allocated_params(&self) -> Vec<FilterValue> {
        self.params_allocator.borrow().get_params().clone()
    }
    /// Resolves param placeholders for the dialect the SQL is rendered for.
    /// Params may only be shared between placeholders when the dialect's
    /// placeholder addresses its value by index.
    pub fn build_sql_and_params(
        &self,
        sql: &str,
        templates: &PlanSqlTemplates,
    ) -> Result<(String, Vec<FilterValue>), CubeError> {
        let native_allocated_params = self.base_tools.get_allocated_params()?;
        self.params_allocator.borrow().build_sql_and_params(
            sql,
            native_allocated_params,
            templates.should_reuse_params()?,
            templates,
        )
    }
}
