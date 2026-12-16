use super::{CommonUtils, QueryPlanner};
use crate::logical_plan::{pretty_print_rc, DimensionSubQuery};
use crate::physical_plan::QualifiedColumnName;
use crate::planner::collectors::collect_sub_query_dimensions;
use crate::planner::filter::FilterItem;
use crate::planner::planners::multi_stage::PlanningScope;
use crate::planner::state::State;
use crate::planner::QueryProperties;
use crate::planner::{MemberExpressionExpression, MemberExpressionSymbol, MemberSymbol};
use cubenativeutils::CubeError;
use std::cell::{Ref, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// Plans `DimensionSubQuery` nodes for `sub_query: true` dimensions.
/// Each subquery dimension becomes its own `Query` over the owning
/// cube's primary keys plus the dimension's measure expression, then
/// gets joined back into the host query on those keys.
pub struct DimensionSubqueryPlanner {
    utils: CommonUtils,
    query_tools: Rc<State>,
    query_properties: Rc<QueryProperties>,
    sub_query_dims: HashMap<String, Vec<Rc<MemberSymbol>>>,
    dimensions_refs: RefCell<HashMap<String, QualifiedColumnName>>,
}

impl DimensionSubqueryPlanner {
    /// Planner with no sub-query dimensions — used when the host
    /// query has none.
    pub fn empty(query_tools: Rc<State>, query_properties: Rc<QueryProperties>) -> Self {
        Self {
            sub_query_dims: HashMap::new(),
            utils: CommonUtils::new(query_tools.clone()),
            query_tools,
            query_properties,
            dimensions_refs: RefCell::new(HashMap::new()),
        }
    }
    /// Builds a planner over the given sub-query dimensions, indexed
    /// by owning cube.
    pub fn try_new(
        dimensions: &Vec<Rc<MemberSymbol>>,
        query_tools: Rc<State>,
        query_properties: Rc<QueryProperties>,
    ) -> Result<Self, CubeError> {
        let mut sub_query_dims: HashMap<String, Vec<Rc<MemberSymbol>>> = HashMap::new();
        for subquery_dimension in dimensions.iter() {
            let cube_name = subquery_dimension.cube_name().clone();
            sub_query_dims
                .entry(cube_name.clone())
                .or_default()
                .push(subquery_dimension.clone());
        }

        Ok(Self {
            sub_query_dims,
            utils: CommonUtils::new(query_tools.clone()),
            query_tools,
            query_properties,
            dimensions_refs: RefCell::new(HashMap::new()),
        })
    }

    /// Plans one `DimensionSubQuery` per dimension in the input list.
    /// `scope` is the plan-wide CTE accumulator: a non-simple
    /// subquery (e.g. with a multiplied measure) registers its CTEs
    /// there so they land in the root `WITH` list.
    pub fn plan_queries(
        &self,
        dimensions: &Vec<Rc<MemberSymbol>>,
        scope: &mut PlanningScope,
    ) -> Result<Vec<Rc<DimensionSubQuery>>, CubeError> {
        let query_tools = self.query_tools.query_tools();
        let mut read_by_mask_filters = HashSet::new();
        for member in query_tools.mask_filter_members() {
            for dimension in collect_sub_query_dimensions(&member)? {
                read_by_mask_filters.insert(dimension.full_name());
            }
        }

        let mut result = Vec::new();
        for subquery_dimension in dimensions.iter() {
            // The sub-query computes the dimension unmasked. Without it the
            // dimension stays computed, and so renders its mask. A mask filter
            // reads the dimension unmasked, so it needs the sub-query.
            let full_name = subquery_dimension.full_name();
            if query_tools.is_member_masked(&full_name)
                && query_tools.member_mask_filter(&full_name).is_none()
                && !read_by_mask_filters.contains(&full_name)
            {
                continue;
            }
            result.push(self.plan_query(subquery_dimension.clone(), scope)?)
        }
        Ok(result)
    }

    fn plan_query(
        &self,
        subquery_dimension: Rc<MemberSymbol>,
        scope: &mut PlanningScope,
    ) -> Result<Rc<DimensionSubQuery>, CubeError> {
        let dim_name = subquery_dimension.name();
        let cube_name = subquery_dimension.cube_name().clone();
        let dimension_symbol = subquery_dimension.as_dimension()?;

        let primary_keys_dimensions = self.utils.primary_keys_dimensions(&cube_name)?;

        let expression = if let Some(sql_call) = dimension_symbol.member_sql() {
            sql_call.clone()
        } else {
            return Err(CubeError::user(format!(
                "Subquery dimension {} must have `sql` field",
                subquery_dimension.full_name()
            )));
        };

        let cube_symbol = self
            .query_tools
            .compiler()
            .borrow_mut()
            .add_cube_table_evaluator(cube_name.clone(), vec![])?;
        let member_expression_symbol = MemberExpressionSymbol::try_new(
            cube_symbol,
            dim_name.clone(),
            MemberExpressionExpression::SqlCall(expression),
            None,
            None,
            vec![cube_name.clone()],
        )?;
        let measure = MemberSymbol::new_member_expression(member_expression_symbol);

        let (mut dimensions_filters, time_dimensions_filters) = if dimension_symbol
            .propagate_filters_to_sub_query()
        {
            let dimensions_filters = self
                .extract_filters_without_subqueries(self.query_properties.dimensions_filters())?;
            let time_dimensions_filters = self.extract_filters_without_subqueries(
                self.query_properties.time_dimensions_filters(),
            )?;
            (dimensions_filters, time_dimensions_filters)
        } else {
            (vec![], vec![])
        };
        // Set by access policies of the cubes the sub-query reads, so it applies
        // whether or not the dimension propagates the query filters
        let full_name = subquery_dimension.full_name();
        if let Some(required_filter) = self.query_tools.sub_query_filter(&full_name) {
            dimensions_filters.push(required_filter);
        }

        let sub_query_properties = QueryProperties::builder()
            .query_tools(self.query_tools.clone())
            .measures(vec![measure.clone()])
            .dimensions(primary_keys_dimensions.clone())
            .time_dimensions_filters(time_dimensions_filters)
            .dimensions_filters(dimensions_filters)
            // Aggregated per primary key and joined back by it — order is
            // meaningless and a default one breaks targets that require
            // OFFSET/FETCH (e.g. MSSQL) when this subquery sits in a derived table.
            .order_by(Some(vec![]))
            .ignore_cumulative(true)
            .disable_external_pre_aggregations(
                self.query_properties.disable_external_pre_aggregations(),
            )
            .build()?;
        let query_planner = QueryPlanner::new(sub_query_properties, self.query_tools.clone());
        let sub_query = self
            .query_tools
            .with_planning_sub_query_dimension(&full_name, || query_planner.plan(scope))?;
        let result = Rc::new(DimensionSubQuery {
            query: sub_query,
            primary_keys_dimensions,
            subquery_dimension,
            measure_for_subquery_dimension: measure,
        });
        pretty_print_rc(&result);
        Ok(result)
    }

    fn extract_filters_without_subqueries(
        &self,
        filters: &Vec<FilterItem>,
    ) -> Result<Vec<FilterItem>, CubeError> {
        let mut result = vec![];
        for item in filters.iter() {
            if self.is_filter_without_subqueries(item)? {
                result.push(item.clone());
            }
        }

        Ok(result)
    }

    fn is_filter_without_subqueries(&self, filter_item: &FilterItem) -> Result<bool, CubeError> {
        match filter_item {
            FilterItem::Group(group) => {
                for item in group.items.iter() {
                    if !self.is_filter_without_subqueries(item)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            FilterItem::Item(filter_item) => {
                Ok(collect_sub_query_dimensions(&filter_item.member_evaluator())?.is_empty())
            }
            FilterItem::Segment(filter_item) => {
                Ok(collect_sub_query_dimensions(&filter_item.member_evaluator())?.is_empty())
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sub_query_dims.is_empty()
    }

    pub fn dimensions_refs(&self) -> Ref<'_, HashMap<String, QualifiedColumnName>> {
        self.dimensions_refs.borrow()
    }
}
