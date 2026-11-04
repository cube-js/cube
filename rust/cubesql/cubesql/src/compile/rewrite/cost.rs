use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    fmt::Debug,
    hash::Hash,
    marker::PhantomData,
    mem::take,
    sync::Arc,
};

use crate::{
    compile::rewrite::{
        rules::utils::granularity_str_to_int_order, AggregateFunctionExprDistinct,
        AllMembersSelected, BinaryExprOp, CubeScanLimit, CubeScanUngrouped, CubeScanWrapped,
        DimensionName, LogicalPlanLanguage, MemberErrorPriority, ScalarUDFExprFun, ScanWrapping,
        TimeDimensionGranularity, WrappedSelectLimit, WrappedSelectPushToCube,
        WrappedSelectUngroupedScan, WRAPPED_SELECT_LIMIT,
    },
    transport::{MetaContext, V1CubeMetaDimensionExt},
};
use datafusion::logical_plan::Operator;
use egg::{Analysis, EGraph, Id, Language, RecExpr};
use indexmap::IndexSet;

/// Whether a query carrying this limit still gets truncated by the row cap.
///
/// No limit is capped at `max_row_limit`, and so is any limit above it, since
/// [`CubeScanExecutionPlan::execute`] clamps the request back down to the cap before
/// sending it.
pub fn is_limitless(limit: &Option<usize>, max_row_limit: usize) -> bool {
    limit.is_none_or(|limit| limit > max_row_limit)
}

#[derive(Debug)]
pub struct BestCubePlan {
    meta_context: Arc<MetaContext>,
    penalize_post_processing: bool,
    penalize_limitless_post_processing: bool,
    // Whether a distinct aggregate over an unlimited Cube query counts as truncating post
    // processing: only where pre-aggregations are planned
    penalize_distinct_post_processing: bool,
    max_row_limit: usize,
    // Whether to extract the plan that reads Cube Store pre-aggregations wherever it can,
    // or the plan that never does
    prefer_pre_aggregations: bool,
    // Scans over pre-aggregations, and push-to-Cube selects over them, as egraph e-nodes,
    // that Cube matched no rollup for: the plan extracted next has none of them
    rejected_pre_aggregation_scans: HashSet<LogicalPlanLanguage>,
}

impl BestCubePlan {
    pub fn new(
        meta_context: Arc<MetaContext>,
        penalize_post_processing: bool,
        penalize_limitless_post_processing: bool,
        penalize_distinct_post_processing: bool,
        max_row_limit: usize,
        prefer_pre_aggregations: bool,
        rejected_pre_aggregation_scans: HashSet<LogicalPlanLanguage>,
    ) -> Self {
        Self {
            meta_context,
            penalize_post_processing,
            penalize_limitless_post_processing,
            penalize_distinct_post_processing,
            max_row_limit,
            prefer_pre_aggregations,
            rejected_pre_aggregation_scans,
        }
    }

    pub fn initial_cost(&self, enode: &LogicalPlanLanguage) -> CubePlanCost {
        let table_scans = match enode {
            LogicalPlanLanguage::TableScan(_) => 1,
            _ => 0,
        };

        let forbidden_pre_aggregation_scans =
            match enode {
                LogicalPlanLanguage::CubeScanWrapped(CubeScanWrapped(
                    ScanWrapping::PreAggregation,
                )) if !self.prefer_pre_aggregations => 1,
                LogicalPlanLanguage::CubeScan(_) | LogicalPlanLanguage::WrappedSelect(_)
                    if self.rejected_pre_aggregation_scans.contains(enode) =>
                {
                    1
                }
                _ => 0,
            };

        let wrapped_scans_without_pre_aggregation = match enode {
            LogicalPlanLanguage::CubeScanWrapped(CubeScanWrapped(ScanWrapping::DataSource))
                if self.prefer_pre_aggregations =>
            {
                1
            }
            _ => 0,
        };

        let pre_aggregation_scans_inside = match enode {
            LogicalPlanLanguage::CubeScanWrapped(CubeScanWrapped(ScanWrapping::PreAggregation)) => {
                1
            }
            _ => 0,
        };

        let data_source_scans_inside = match enode {
            LogicalPlanLanguage::CubeScanWrapped(CubeScanWrapped(ScanWrapping::DataSource)) => 1,
            _ => 0,
        };

        let non_detected_cube_scans = match enode {
            LogicalPlanLanguage::CubeScan(_) => 1,
            _ => 0,
        };

        let cube_scan_nodes = match enode {
            LogicalPlanLanguage::CubeScan(_) => 1,
            _ => 0,
        };

        let non_pushed_down_window = match enode {
            LogicalPlanLanguage::Window(_) => 1,
            _ => 0,
        };

        let non_pushed_down_grouping_sets = match enode {
            LogicalPlanLanguage::GroupingSetExpr(_) => 1,
            _ => 0,
        };

        // What a wrapper does on its own, as opposed to merely holding a scan: a wrapper
        // with none of it is an empty wrapper, and preferring it over the plain scan it
        // wraps would be pointless
        let ast_size_inside_wrapper = match enode {
            LogicalPlanLanguage::WrappedSelect(_) => 1,
            LogicalPlanLanguage::WrappedUnion(_) => 1,
            _ => 0,
        };

        let joins = match enode {
            LogicalPlanLanguage::Join(_) => 1,
            LogicalPlanLanguage::CrossJoin(_) => 1,
            _ => 0,
        };

        let wrapper_nodes = match enode {
            LogicalPlanLanguage::CubeScanWrapper(_) => 1,
            _ => 0,
        };

        let filter_members = match enode {
            LogicalPlanLanguage::FilterMember(_) => 1,
            _ => 0,
        };

        let filters = match enode {
            LogicalPlanLanguage::Filter(_) => 1,
            _ => 0,
        };

        let wrapped_select_filters = match enode {
            LogicalPlanLanguage::WrappedSelectFilterExpr(list) if !list.is_empty() => 1,
            _ => 0,
        };

        let sql_conjunctions = match enode {
            LogicalPlanLanguage::BinaryExprOp(BinaryExprOp(Operator::And)) => 1,
            _ => 0,
        };

        let member_errors = match enode {
            LogicalPlanLanguage::MemberError(_) => 1,
            _ => 0,
        };

        let zero_members_wrapper = match enode {
            LogicalPlanLanguage::WrappedSelect(_) => 1,
            _ => 0,
        };

        let cube_members = match enode {
            LogicalPlanLanguage::Measure(_) => 1,
            LogicalPlanLanguage::Dimension(_) => 1,
            LogicalPlanLanguage::ChangeUser(_) => 1,
            LogicalPlanLanguage::VirtualField(_) => 1,
            LogicalPlanLanguage::LiteralMember(_) => 1,
            LogicalPlanLanguage::AllMembersSelected(AllMembersSelected(true)) => 1,
            LogicalPlanLanguage::TimeDimensionGranularity(TimeDimensionGranularity(Some(_))) => 1,
            // MemberError must be present here as well in order to preserve error priority
            LogicalPlanLanguage::MemberError(_) => 1,
            _ => 0,
        };

        let this_replacers = match enode {
            LogicalPlanLanguage::OrderReplacer(_) => 1,
            LogicalPlanLanguage::MemberReplacer(_) => 1,
            LogicalPlanLanguage::FilterReplacer(_) => 1,
            LogicalPlanLanguage::FilterSimplifyPushDownReplacer(_) => 1,
            LogicalPlanLanguage::FilterSimplifyPullUpReplacer(_) => 1,
            LogicalPlanLanguage::TimeDimensionDateRangeReplacer(_) => 1,
            LogicalPlanLanguage::InnerAggregateSplitReplacer(_) => 1,
            LogicalPlanLanguage::OuterProjectionSplitReplacer(_) => 1,
            LogicalPlanLanguage::OuterAggregateSplitReplacer(_) => 1,
            LogicalPlanLanguage::GroupExprSplitReplacer(_) => 1,
            LogicalPlanLanguage::GroupAggregateSplitReplacer(_) => 1,
            LogicalPlanLanguage::MemberPushdownReplacer(_) => 1,
            LogicalPlanLanguage::EventNotification(_) => 1,
            LogicalPlanLanguage::CaseExprReplacer(_) => 1,
            LogicalPlanLanguage::WrapperPushdownReplacer(_) => 1,
            LogicalPlanLanguage::WrapperPullupReplacer(_) => 1,
            LogicalPlanLanguage::FlattenPushdownReplacer(_) => 1,
            LogicalPlanLanguage::AggregateSplitPushDownReplacer(_) => 1,
            LogicalPlanLanguage::AggregateSplitPullUpReplacer(_) => 1,
            LogicalPlanLanguage::ProjectionSplitPushDownReplacer(_) => 1,
            LogicalPlanLanguage::ProjectionSplitPullUpReplacer(_) => 1,
            LogicalPlanLanguage::QueryParam(_) => 1,
            LogicalPlanLanguage::JoinCheckStage(_) => 1,
            LogicalPlanLanguage::JoinCheckPushDown(_) => 1,
            LogicalPlanLanguage::JoinCheckPullUp(_) => 1,
            LogicalPlanLanguage::MultiFactJoinWrapper(_) => 1,
            LogicalPlanLanguage::FilterSplitStage(_) => 1,
            LogicalPlanLanguage::FilterSplitPushDown(_) => 1,
            LogicalPlanLanguage::FilterSplitPullUp(_) => 1,
            LogicalPlanLanguage::SortProjectionPushdownReplacer(_) => 1,
            LogicalPlanLanguage::SortProjectionPullupReplacer(_) => 1,
            // Not really replacers but those should be deemed as mandatory rewrites and as soon as
            // there's always rewrite rule it's fine to have replacer cost.
            // Needs to be added as alias rewrite always more expensive than original function.
            LogicalPlanLanguage::ScalarUDFExprFun(ScalarUDFExprFun(fun))
                if fun.as_str() == "current_timestamp" =>
            {
                1
            }
            LogicalPlanLanguage::ScalarUDFExprFun(ScalarUDFExprFun(fun))
                if fun.as_str() == "localtimestamp" =>
            {
                1
            }
            _ => 0,
        };

        let time_dimensions_used_as_dimensions = match enode {
            LogicalPlanLanguage::DimensionName(DimensionName(name)) => {
                if let Some(dimension) = self.meta_context.find_dimension_with_name(name) {
                    if dimension.is_time() {
                        1
                    } else {
                        0
                    }
                } else {
                    0
                }
            }
            _ => 0,
        };

        let max_time_dimensions_granularity = match enode {
            LogicalPlanLanguage::TimeDimensionGranularity(TimeDimensionGranularity(Some(
                granularity,
            ))) => (8 - granularity_str_to_int_order(granularity, Some(false)).unwrap_or(0)) as i64,
            _ => 0,
        };

        let this_errors = match enode {
            LogicalPlanLanguage::MemberErrorPriority(MemberErrorPriority(priority)) => {
                (100 - priority) as i64
            }
            _ => 0,
        };

        let structure_points = match enode {
            // TODO needed to get rid of FilterOpFilters on upper level
            LogicalPlanLanguage::FilterOpFilters(_) => 1,
            LogicalPlanLanguage::Join(_) => 1,
            LogicalPlanLanguage::CrossJoin(_) => 1,
            _ => 0,
        };

        let ast_size_without_alias = match enode {
            LogicalPlanLanguage::AliasExpr(_) => 0,
            LogicalPlanLanguage::AliasExprAlias(_) => 0,
            _ => 1,
        };

        let ungrouped_nodes = match enode {
            LogicalPlanLanguage::CubeScanUngrouped(CubeScanUngrouped(true)) => 1,
            _ => 0,
        };

        let distinct_aggregates = match enode {
            LogicalPlanLanguage::AggregateFunctionExprDistinct(AggregateFunctionExprDistinct(
                true,
            )) => 1,
            _ => 0,
        };

        let wrapped_select_non_push_to_cube = match enode {
            LogicalPlanLanguage::WrappedSelectPushToCube(WrappedSelectPushToCube(false)) => 1,
            _ => 0,
        };

        let wrapped_select_ungrouped_scan = match enode {
            LogicalPlanLanguage::WrappedSelectUngroupedScan(WrappedSelectUngroupedScan(true)) => 1,
            _ => 0,
        };

        let unwrapped_subqueries = match enode {
            LogicalPlanLanguage::Subquery(_) => 1,
            _ => 0,
        };

        // A Cube query is capped at `non_streaming_query_max_row_limit` rows when it runs,
        // without any ordering. That cap is harmless for the rows the client receives, but
        // anything computed on top of a capped result in DataFusion sees an arbitrary slice
        // of it.
        //
        // A limit of its own only helps while it is at or below the cap, since anything
        // above is clamped back down to it and truncates just the same. BI tools often send
        // a large defensive limit, so those queries are read as unlimited here.
        let limitless_scans = match enode {
            LogicalPlanLanguage::CubeScanLimit(CubeScanLimit(limit))
                if is_limitless(limit, self.max_row_limit) =>
            {
                1
            }
            _ => 0,
        };

        CubePlanCost {
            replacers: this_replacers,
            forbidden_pre_aggregation_scans,
            wrapped_scans_without_pre_aggregation,
            mixed_wrappers: 0,
            pre_aggregation_scans_inside: Unordered(pre_aggregation_scans_inside),
            data_source_scans_inside: Unordered(data_source_scans_inside),
            // Will be filled in finalize
            plan_nodes_inside_wrapper: 0,
            // Will be filled in finalize
            penalized_ast_size_outside_wrapper: 0,
            table_scans,
            filters,
            filter_members,
            wrapped_select_filters,
            sql_conjunctions,
            non_detected_cube_scans,
            member_errors,
            non_pushed_down_window,
            non_pushed_down_grouping_sets,
            // Will be filled in finalize
            non_pushed_down_limit_sort: 0,
            zero_members_wrapper,
            cube_members,
            errors: this_errors,
            time_dimensions_used_as_dimensions,
            max_time_dimensions_granularity,
            structure_points,
            ungrouped_aggregates: 0,
            // Will be filled in finalize
            limitless_post_processing: 0,
            wrapper_nodes,
            joins,
            wrapped_select_non_push_to_cube,
            wrapped_select_ungrouped_scan,
            empty_wrappers: 0,
            ast_size_outside_wrapper: 0,
            ast_size_inside_wrapper,
            cube_scan_nodes,
            ast_size_without_alias,
            ast_size: 1,
            ungrouped_nodes,
            distinct_aggregates: Unordered(distinct_aggregates),
            unwrapped_subqueries,
            limitless_scans: Unordered(limitless_scans),
            // Will be filled in finalize
            limitless_ungrouped_aggregates: Unordered(0),
        }
    }
}

/// A cost field that carries a value forward without taking part in the comparison.
///
/// [`CubePlanCost`] derives its ordering from the declaration order of its fields, so any
/// field it holds is also a tie breaker. Some fields are only inputs to other fields and
/// have no ordering of their own to express - preferring more of them or fewer of them
/// would both be arbitrary - so they are wrapped here and compare equal to each other.
#[derive(Debug, Clone, Copy, Default)]
pub struct Unordered<T>(pub T);

impl<T> PartialEq for Unordered<T> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl<T> Eq for Unordered<T> {}

impl<T> PartialOrd for Unordered<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for Unordered<T> {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}

#[derive(Clone, Copy)]
pub struct CubePlanCostOptions {
    penalize_post_processing: bool,
    penalize_limitless_post_processing: bool,
    penalize_distinct_post_processing: bool,
    prefer_pre_aggregations: bool,
}

/// This cost struct maintains following structural relationships:
/// - `replacers` > other nodes - having replacers in structure means not finished processing
/// - `forbidden_pre_aggregation_scans` > other nodes - the plan that must not read pre-aggregations never does
/// - `mixed_wrappers` > other nodes - one pushed down query reads from one place, Cube Store or the data source
/// - `plan_nodes_inside_wrapper` > other nodes - a DataFusion node under a wrapper cannot be rendered as SQL, which matters where a wrapper reads a class that also holds plain forms (the queries of a pushed down union)
/// - `penalized_ast_size_outside_wrapper` > other nodes - this is used to force "no post processing" mode, only CubeScan and CubeScanWrapped are expected as result
/// - `table_scans` > other nodes - having table scan means not detected cube scan
/// - `empty_wrappers` > `non_detected_cube_scans` - we don't want empty wrapper to hide non detected cube scan errors
/// - `non_detected_cube_scans` > other nodes - minimize cube scans without members
/// - `filters` > `filter_members` - optimize for push down of filters
/// - `zero_members_wrapper` > `filter_members` - prefer CubeScan(filters) to WrappedSelect(CubeScan(*), filters)
/// - `wrapped_select_filters` > `filter_members` - prefer a member filter on CubeScan to the same filter in a WrappedSelect
/// - `sql_conjunctions` > `filter_members` - prefer a WrappedSelect that hands conjuncts of its filter to the CubeScan as member filters to one that keeps them all
/// - `filter_members` > `cube_members` - optimize for `inDateRange` filter push down to time dimension
/// - `member_errors` > `cube_members` - extra cube members may be required (e.g. CASE)
/// - `member_errors` > `wrapper_nodes` - use SQL push down where possible if cube scan can't be detected
/// - `limitless_post_processing` > `wrapper_nodes`, `ast_size_outside_wrapper` - row dropping or
///   row multiplying post processing on top of an unlimited Cube query reads a truncated result,
///   so prefer SQL push down over any representation that leaves such a query to post processing
/// - `wrapped_scans_without_pre_aggregation` > `wrapper_nodes` - among wrapped plans prefer the
///   one reading pre-aggregations, but never wrap just to read one: a plain scan reads them anyway
/// - `non_pushed_down_window` > `wrapper_nodes` - prefer to always push down window functions
/// - `non_pushed_down_limit_sort` > `wrapper_nodes` - prefer to always push down limit-sort expressions
/// - `wrapped_select_non_push_to_cube` > `wrapped_select_ungrouped_scan` - otherwise cost would prefer any aggregation, even non-push-to-Cube
/// - match errors by priority - optimize for more specific errors
#[derive(Debug, Clone, Ord, PartialOrd, Eq, PartialEq)]
pub struct CubePlanCost {
    replacers: i64,
    // Wrapped scans over pre-aggregations, in the plan extracted to fall back to when Cube
    // matches none
    forbidden_pre_aggregation_scans: usize,
    // Wrappers holding scans over a pre-aggregation next to scans over the data source:
    // both variants of a scan share an e-class, so nothing else keeps them apart
    mixed_wrappers: usize,
    // A DataFusion plan node under a `CubeScanWrapper` has no SQL to render, so a plan
    // with one is not an answer, however cheap the rest of it is
    plan_nodes_inside_wrapper: usize,
    penalized_ast_size_outside_wrapper: usize,
    table_scans: i64,
    empty_wrappers: i64,
    non_detected_cube_scans: i64,
    unwrapped_subqueries: usize,
    member_errors: i64,
    ungrouped_aggregates: usize,
    // TODO if pre-aggregation can be used for window functions, then it'd be suboptimal
    non_pushed_down_window: i64,
    non_pushed_down_grouping_sets: i64,
    non_pushed_down_limit_sort: i64,
    joins: usize,
    limitless_post_processing: usize,
    // Wrapped scans over the data source, in the plan that prefers pre-aggregations
    wrapped_scans_without_pre_aggregation: usize,
    wrapper_nodes: i64,
    ast_size_outside_wrapper: usize,
    wrapped_select_non_push_to_cube: usize,
    wrapped_select_ungrouped_scan: usize,
    filters: i64,
    structure_points: i64,
    // This is separate from both non_detected_cube_scans and cube_members
    // Because it's ok to use all members inside wrapper (so non_detected_cube_scans would be zero)
    // And we want to select representation with less members
    // But only when members are present!
    zero_members_wrapper: i64,
    // Filters evaluated in a wrapped select rather than as member filters. Pushed to Cube, they
    // become SQL segments, which FILTER_PARAMS can't see
    wrapped_select_filters: i64,
    // `AND`s left in SQL: a filter split between member filters and SQL has fewer of them
    // than the same filter all in SQL, with as many filter expressions in the select
    sql_conjunctions: i64,
    filter_members: i64,
    cube_members: i64,
    errors: i64,
    time_dimensions_used_as_dimensions: i64,
    max_time_dimensions_granularity: i64,
    cube_scan_nodes: i64,
    ast_size_without_alias: usize,
    ast_size: usize,
    ast_size_inside_wrapper: usize,
    ungrouped_nodes: usize,
    // Input for `limitless_post_processing`: distinct aggregates outside any wrapper
    distinct_aggregates: Unordered<usize>,
    // Input for `limitless_post_processing`, which is what expresses the preference
    limitless_scans: Unordered<usize>,
    // Reported rather than preferred: extraction prices these through
    // `ungrouped_aggregates`, this only records the ones that read a truncated scan
    limitless_ungrouped_aggregates: Unordered<usize>,
    // Inputs for `mixed_wrappers`: the wrapped scans below, by what they read from
    pre_aggregation_scans_inside: Unordered<usize>,
    data_source_scans_inside: Unordered<usize>,
}

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
pub enum CubePlanState {
    Wrapped,
    Unwrapped(usize),
    Wrapper,
}

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
pub enum SortState {
    None,
    Current,
    DirectChild,
}

impl CubePlanCost {
    /// Whether this plan computes something in DataFusion over a Cube query that the row
    /// cap truncates, and so would answer with a number that is wrong rather than short.
    ///
    /// Two shapes qualify. `limitless_post_processing` counts the post processing that
    /// extraction already prefers to push down. An `Aggregate` over an ungrouped scan is
    /// the other: extraction prices it through `ungrouped_aggregates` instead, but the
    /// rows it reads are raw and capped, so its result is just as wrong.
    ///
    /// Both are counted at the node that does the reading, so neither can pair an
    /// aggregate in one branch with an unlimited scan in another.
    pub fn truncates_post_processing(&self) -> bool {
        self.limitless_post_processing > 0 || self.limitless_ungrouped_aggregates.0 > 0
    }

    pub fn add_child(&self, other: &Self) -> Self {
        Self {
            replacers: self.replacers + other.replacers,
            forbidden_pre_aggregation_scans: self.forbidden_pre_aggregation_scans
                + other.forbidden_pre_aggregation_scans,
            mixed_wrappers: self.mixed_wrappers + other.mixed_wrappers,
            pre_aggregation_scans_inside: Unordered(
                self.pre_aggregation_scans_inside.0 + other.pre_aggregation_scans_inside.0,
            ),
            data_source_scans_inside: Unordered(
                self.data_source_scans_inside.0 + other.data_source_scans_inside.0,
            ),
            wrapped_scans_without_pre_aggregation: self.wrapped_scans_without_pre_aggregation
                + other.wrapped_scans_without_pre_aggregation,
            plan_nodes_inside_wrapper: self.plan_nodes_inside_wrapper
                + other.plan_nodes_inside_wrapper,
            // Will be filled in finalize
            penalized_ast_size_outside_wrapper: 0,
            table_scans: self.table_scans + other.table_scans,
            filters: self.filters + other.filters,
            non_detected_cube_scans: (if other.cube_members == 0 {
                self.non_detected_cube_scans
            } else {
                0
            }) + other.non_detected_cube_scans,
            filter_members: self.filter_members + other.filter_members,
            wrapped_select_filters: self.wrapped_select_filters + other.wrapped_select_filters,
            sql_conjunctions: self.sql_conjunctions + other.sql_conjunctions,
            non_pushed_down_window: self.non_pushed_down_window + other.non_pushed_down_window,
            non_pushed_down_grouping_sets: self.non_pushed_down_grouping_sets
                + other.non_pushed_down_grouping_sets,
            non_pushed_down_limit_sort: self.non_pushed_down_limit_sort
                + other.non_pushed_down_limit_sort,
            member_errors: self.member_errors + other.member_errors,
            zero_members_wrapper: (if other.cube_members == 0 {
                self.zero_members_wrapper
            } else {
                0
            }) + other.zero_members_wrapper,
            cube_members: self.cube_members + other.cube_members,
            errors: self.errors + other.errors,
            structure_points: self.structure_points + other.structure_points,
            joins: self.joins + other.joins,
            empty_wrappers: self.empty_wrappers + other.empty_wrappers,
            ast_size_outside_wrapper: self.ast_size_outside_wrapper
                + other.ast_size_outside_wrapper,
            ungrouped_aggregates: self.ungrouped_aggregates + other.ungrouped_aggregates,
            wrapper_nodes: self.wrapper_nodes + other.wrapper_nodes,
            wrapped_select_non_push_to_cube: self.wrapped_select_non_push_to_cube
                + other.wrapped_select_non_push_to_cube,
            wrapped_select_ungrouped_scan: self.wrapped_select_ungrouped_scan
                + other.wrapped_select_ungrouped_scan,
            cube_scan_nodes: self.cube_scan_nodes + other.cube_scan_nodes,
            time_dimensions_used_as_dimensions: self.time_dimensions_used_as_dimensions
                + other.time_dimensions_used_as_dimensions,
            max_time_dimensions_granularity: self
                .max_time_dimensions_granularity
                .max(other.max_time_dimensions_granularity),
            ast_size_without_alias: self.ast_size_without_alias + other.ast_size_without_alias,
            ast_size: self.ast_size + other.ast_size,
            ast_size_inside_wrapper: self.ast_size_inside_wrapper + other.ast_size_inside_wrapper,
            ungrouped_nodes: self.ungrouped_nodes + other.ungrouped_nodes,
            distinct_aggregates: Unordered(
                self.distinct_aggregates.0 + other.distinct_aggregates.0,
            ),
            unwrapped_subqueries: self.unwrapped_subqueries + other.unwrapped_subqueries,
            limitless_post_processing: self.limitless_post_processing
                + other.limitless_post_processing,
            limitless_scans: Unordered(self.limitless_scans.0 + other.limitless_scans.0),
            limitless_ungrouped_aggregates: Unordered(
                self.limitless_ungrouped_aggregates.0 + other.limitless_ungrouped_aggregates.0,
            ),
        }
    }

    pub fn finalize(
        &self,
        state: &CubePlanState,
        sort_state: &SortState,
        under_limit: bool,
        wrapper_depth: usize,
        enode: &LogicalPlanLanguage,
        options: CubePlanCostOptions,
    ) -> Self {
        // `wrapper_depth` counts this node, so a wrapper is inside another at depth two
        let plan_node_inside_wrapper = wrapper_depth > 0 && is_post_processing_node(enode);
        // A joined side can be the scan itself rather than its wrapper, and it reads the
        // data source all the same: the leaf counters below only see wrapped scans
        let plain_scan_inside_wrapper = wrapper_depth > 0
            && matches!(enode, LogicalPlanLanguage::CubeScan(_))
            && matches!(state, CubePlanState::Unwrapped(_));
        // A wrapper inside a wrapper is how a pushed down union reads its queries and how a
        // wrapped select holds a joined side: it renders as the plan it holds, so it costs
        // like none
        let nested_wrapper =
            wrapper_depth > 1 && matches!(enode, LogicalPlanLanguage::CubeScanWrapper(_));
        let ast_size_outside_wrapper = match state {
            CubePlanState::Wrapped => 0,
            CubePlanState::Unwrapped(size) => *size,
            CubePlanState::Wrapper => 0,
        } + self.ast_size_outside_wrapper;
        let penalized_ast_size_outside_wrapper = if options.penalize_post_processing {
            ast_size_outside_wrapper
        } else {
            0
        };

        Self {
            replacers: self.replacers,
            forbidden_pre_aggregation_scans: self.forbidden_pre_aggregation_scans,
            mixed_wrappers: self.mixed_wrappers
                + if matches!(enode, LogicalPlanLanguage::CubeScanWrapper(_))
                    && self.pre_aggregation_scans_inside.0 > 0
                    && self.data_source_scans_inside.0 > 0
                {
                    1
                } else {
                    0
                },
            pre_aggregation_scans_inside: self.pre_aggregation_scans_inside,
            data_source_scans_inside: Unordered(
                self.data_source_scans_inside.0 + if plain_scan_inside_wrapper { 1 } else { 0 },
            ),
            wrapped_scans_without_pre_aggregation: self.wrapped_scans_without_pre_aggregation
                + if plain_scan_inside_wrapper && options.prefer_pre_aggregations {
                    1
                } else {
                    0
                },
            plan_nodes_inside_wrapper: self.plan_nodes_inside_wrapper
                + if plan_node_inside_wrapper { 1 } else { 0 },
            penalized_ast_size_outside_wrapper,
            table_scans: self.table_scans,
            filters: self.filters,
            non_detected_cube_scans: match state {
                CubePlanState::Wrapped => 0,
                CubePlanState::Unwrapped(_) => self.non_detected_cube_scans,
                CubePlanState::Wrapper => 0,
            },
            filter_members: self.filter_members,
            wrapped_select_filters: self.wrapped_select_filters,
            sql_conjunctions: self.sql_conjunctions,
            member_errors: self.member_errors,
            non_pushed_down_window: self.non_pushed_down_window,
            non_pushed_down_grouping_sets: match state {
                CubePlanState::Wrapped => 0,
                CubePlanState::Unwrapped(_) => self.non_pushed_down_grouping_sets,
                CubePlanState::Wrapper => 0,
            },
            non_pushed_down_limit_sort: match sort_state {
                SortState::Current => self.non_pushed_down_limit_sort + 1,
                _ => self.non_pushed_down_limit_sort,
            },
            // Don't track state here: we want representation that have fewer wrappers with zero members _in total_
            zero_members_wrapper: self.zero_members_wrapper,
            cube_members: self.cube_members,
            errors: self.errors,
            structure_points: self.structure_points,
            joins: self.joins,
            ast_size_outside_wrapper,
            empty_wrappers: match state {
                CubePlanState::Wrapped => 0,
                CubePlanState::Unwrapped(_) => 0,
                CubePlanState::Wrapper => {
                    if self.ast_size_inside_wrapper == 0 {
                        1
                    } else {
                        0
                    }
                }
            } + self.empty_wrappers,
            time_dimensions_used_as_dimensions: self.time_dimensions_used_as_dimensions,
            max_time_dimensions_granularity: self.max_time_dimensions_granularity,
            ungrouped_aggregates: match state {
                CubePlanState::Wrapped => 0,
                CubePlanState::Unwrapped(_) => {
                    if let LogicalPlanLanguage::Aggregate(_) = enode {
                        if self.ungrouped_nodes > 0 {
                            1
                        } else {
                            0
                        }
                    } else {
                        0
                    }
                }
                CubePlanState::Wrapper => 0,
            } + self.ungrouped_aggregates,
            // A Cube query the user did not limit is capped at the maximum row limit when it
            // runs, with no ordering, so post processing reads an arbitrary slice of the rows.
            // A node whose output for a given row depends only on that row is no worse off
            // than the client would have been reading the capped result directly:
            //
            // - `Projection`, `TableUDFs`, `Repartition` are row-wise, so their output is the
            //   same slice with the same expressions applied
            // - `Limit` on its own narrows an unordered result, which SQL already leaves
            //   unspecified; a `Sort` underneath it is what makes the choice of rows wrong,
            //   and that is caught below
            // - `Aggregate` re-aggregates rows the Cube query already grouped. That holds
            //   while its grouping matches the scan's, where the cap lands on the rows the
            //   client asked for rather than on hidden detail. A coarser rollup, such as
            //   `SUM(cnt)` over a scan grouped by city, does read a capped slice and is
            //   wrong - it is exempt here because pushing harder proved counterproductive,
            //   full push down being ungrouped itself, not because it is safe. Where
            //   pre-aggregations are planned a distinct aggregate is not exempt: the distinct
            //   values it counts are the very rows the cap drops, and pushing it down counts
            //   them exactly
            //
            // Everything else reads the slice as if it were the whole population:
            //
            // - `Sort` orders the slice, so the leading rows are not the true leading rows
            // - `Filter` and `Distinct` decide what to keep by looking at rows that are missing
            // - `Window` evaluates over a whole partition, which the cap has cut short
            // - `Join`, `CrossJoin`, `Union` and `Subquery` pair the slice with other data, so
            //   the rows dropped by the cap silently drop matches too
            limitless_post_processing: match state {
                CubePlanState::Unwrapped(_)
                    if options.penalize_limitless_post_processing && self.limitless_scans.0 > 0 =>
                {
                    match enode {
                        LogicalPlanLanguage::Sort(_)
                        | LogicalPlanLanguage::Filter(_)
                        | LogicalPlanLanguage::Distinct(_)
                        | LogicalPlanLanguage::Window(_)
                        | LogicalPlanLanguage::Join(_)
                        | LogicalPlanLanguage::CrossJoin(_)
                        | LogicalPlanLanguage::Union(_)
                        | LogicalPlanLanguage::Subquery(_) => 1,
                        LogicalPlanLanguage::Aggregate(_)
                            if options.penalize_distinct_post_processing
                                && self.distinct_aggregates.0 > 0 =>
                        {
                            1
                        }
                        _ => 0,
                    }
                }
                _ => 0,
            } + self.limitless_post_processing,
            unwrapped_subqueries: self.unwrapped_subqueries,
            wrapper_nodes: self.wrapper_nodes - if nested_wrapper { 1 } else { 0 },
            wrapped_select_non_push_to_cube: self.wrapped_select_non_push_to_cube,
            wrapped_select_ungrouped_scan: self.wrapped_select_ungrouped_scan,
            cube_scan_nodes: self.cube_scan_nodes,
            ast_size_without_alias: self.ast_size_without_alias,
            ast_size: self.ast_size,
            ast_size_inside_wrapper: self.ast_size_inside_wrapper,
            ungrouped_nodes: self.ungrouped_nodes,
            // A wrapper renders its distinct aggregates as SQL, and an aggregate has already
            // counted its own, so neither passes them further up
            distinct_aggregates: match (state, enode) {
                (CubePlanState::Wrapper, _)
                | (CubePlanState::Unwrapped(_), LogicalPlanLanguage::Aggregate(_)) => Unordered(0),
                _ => self.distinct_aggregates,
            },
            // A limit above bounds every scan below it, so nothing there is left to be
            // truncated by the row limit
            limitless_scans: if under_limit {
                Unordered(0)
            } else {
                self.limitless_scans
            },
            // Counted at the `Aggregate` itself, so the scan it reads is the one in its
            // own subtree rather than any unlimited scan elsewhere in the plan
            limitless_ungrouped_aggregates: Unordered(
                match state {
                    CubePlanState::Unwrapped(_)
                        if self.ungrouped_nodes > 0 && self.limitless_scans.0 > 0 =>
                    {
                        match enode {
                            LogicalPlanLanguage::Aggregate(_) => 1,
                            _ => 0,
                        }
                    }
                    _ => 0,
                } + self.limitless_ungrouped_aggregates.0,
            ),
        }
    }
}

/// A DataFusion plan node the wrapper cannot render, so one that runs as post processing
/// when it is outside a wrapper and makes the plan invalid when it is inside one. Every
/// plan variant of the language is here except the ones SQL generation handles: the Cube
/// nodes (`CubeScan`, `CubeScanWrapper`, `WrappedSelect`, `WrappedUnion`,
/// `WrappedSubquery`) and `EmptyRelation`.
///
/// One list serves both directions: it is what `plan_nodes_inside_wrapper` rejects and
/// what `ast_size_outside_wrapper` counts, so a variant added or removed here changes the
/// post processing penalty as much as the wrapper check.
fn is_post_processing_node(node: &LogicalPlanLanguage) -> bool {
    matches!(
        node,
        LogicalPlanLanguage::Projection(_)
            | LogicalPlanLanguage::Filter(_)
            | LogicalPlanLanguage::Window(_)
            | LogicalPlanLanguage::Aggregate(_)
            | LogicalPlanLanguage::Sort(_)
            | LogicalPlanLanguage::Join(_)
            | LogicalPlanLanguage::CrossJoin(_)
            | LogicalPlanLanguage::Repartition(_)
            | LogicalPlanLanguage::Subquery(_)
            | LogicalPlanLanguage::Union(_)
            | LogicalPlanLanguage::TableScan(_)
            | LogicalPlanLanguage::Limit(_)
            | LogicalPlanLanguage::TableUDFs(_)
            | LogicalPlanLanguage::CreateExternalTable(_)
            | LogicalPlanLanguage::Values(_)
            | LogicalPlanLanguage::Distinct(_)
            | LogicalPlanLanguage::Extension(_)
    )
}

pub trait TopDownCost: Clone + Debug + PartialOrd {
    fn add(&self, other: &Self) -> Self;
}

pub trait TopDownState<L>: Clone + Debug + Eq + Hash
where
    L: Language,
{
    /// Transforms the current state based on node's contents.
    fn transform<A>(&self, node: &L, egraph: &EGraph<L, A>) -> Self
    where
        A: Analysis<L>;
}

/// Simple implementation of TopDownState for lack of state.
impl<L> TopDownState<L> for ()
where
    L: Language,
{
    fn transform<A>(&self, _: &L, _: &EGraph<L, A>) -> Self
    where
        A: Analysis<L>,
    {
        ()
    }
}

pub trait TopDownCostFunction<L, S, C>: Debug
where
    L: Language,
    S: TopDownState<L>,
    C: TopDownCost,
{
    /// Returns the cost for the current node.
    fn cost(&self, node: &L) -> C;

    // Finalize the cost based on node and state.
    fn finalize(&self, cost: C, node: &L, state: &S) -> C;
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct IdWithState<L, S>
where
    L: Language,
    S: TopDownState<L>,
{
    id: Id,
    state: Arc<S>,
    phantom: PhantomData<L>,
}

impl<L, S> IdWithState<L, S>
where
    L: Language,
    S: TopDownState<L>,
{
    pub fn new(id: Id, state: Arc<S>) -> Self {
        Self {
            id,
            state,
            phantom: PhantomData,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TopDownExtractor<'a, L, A, C, S, CF>
where
    L: Language,
    A: Analysis<L>,
    C: TopDownCost,
    S: TopDownState<L>,
    CF: TopDownCostFunction<L, S, C>,
{
    egraph: &'a EGraph<L, A>,
    // Caches results. `None` for nodes in progress to prevent recursion.
    // The cost is boxed: it is large, and the table would hold it in every empty bucket too
    extract_map: HashMap<IdWithState<L, S>, Option<(usize, Box<C>)>>,
    has_deep_recursion: bool,
    // Cache for second pass to calculate recursive nodes cost.
    extract_map_recursive_cache: Option<HashMap<IdWithState<L, S>, Option<(usize, Box<C>)>>>,
    cost_fn: Arc<CF>,
    root_state: Arc<S>,
}

impl<'a, L, A, C, S, CF> TopDownExtractor<'a, L, A, C, S, CF>
where
    L: Language,
    A: Analysis<L>,
    C: TopDownCost,
    S: TopDownState<L>,
    CF: TopDownCostFunction<L, S, C>,
{
    pub fn new(egraph: &'a EGraph<L, A>, cost_fn: CF, root_state: S) -> Self {
        Self {
            egraph,
            extract_map: HashMap::new(),
            has_deep_recursion: false,
            extract_map_recursive_cache: None,
            cost_fn: Arc::new(cost_fn),
            root_state: Arc::new(root_state),
        }
    }

    /// Returns cost and path for best plan for provided root eclass.
    ///
    /// If all nodes happen to be recursive, returns `None`.
    ///
    /// If there were any nodes with deep recursion, the cost is calculated in two passes;
    /// the second pass fetches the cost from the extract map obtained on the first pass
    /// for recursive nodes only.
    ///
    /// Also returns the e-node of the egraph each node of the expression was built from,
    /// at the same index: the expression renumbers children, so this is how a node of the
    /// plan is told apart from its alternatives in the egraph
    pub fn find_best_with_egraph_nodes(&mut self, root: Id) -> Option<(C, RecExpr<L>, Vec<L>)> {
        let mut cost = self.extract(root, Arc::clone(&self.root_state))?;
        if self.has_deep_recursion {
            self.extract_map_recursive_cache = Some(take(&mut self.extract_map));
            cost = self.extract(root, Arc::clone(&self.root_state))?;
        }

        let root_id_with_state = IdWithState::new(root, Arc::clone(&self.root_state));
        let root_node = self.choose_node(&root_id_with_state)?;
        let (recexpr, egraph_nodes) =
            self.build_recexpr(&root_node, root_id_with_state.state, |id_with_state| {
                self.choose_node(id_with_state)
            })?;
        Some((cost, recexpr, egraph_nodes))
    }

    /// Recursively extracts the cost of each node in the eclass
    /// and returns cost of the node with least cost based on the passed state,
    /// caching the cost together with node index inside eclass in `extract_map`.
    /// If `extract_map_recursive_cache` is available, fetches the costs
    /// of deep recursion nodes from there.
    ///
    /// Yields `None` if eclass is already in progress
    /// or all its nodes happen to be recursive.
    fn extract(&mut self, eclass: Id, state: Arc<S>) -> Option<C> {
        let id_with_state = IdWithState::new(eclass, state);
        if let Some(cached_index_and_cost) = self.extract_map.get(&id_with_state) {
            // If the cost has been computed, return it
            if let Some((_, cached_cost)) = cached_index_and_cost {
                // TODO: avoid cloning here?
                return Some(cached_cost.as_ref().clone());
            }

            // If the cost is recursive, fetch from recursive cache if available
            if let Some(extract_map_recursive_cache) = &self.extract_map_recursive_cache {
                if let Some(Some((_, cached_cost))) =
                    extract_map_recursive_cache.get(&id_with_state)
                {
                    // TODO: avoid cloning here?
                    return Some(cached_cost.as_ref().clone());
                }
            }

            // Otherwise, mark this extractor as having deep recursion
            self.has_deep_recursion = true;
            return None;
        }

        // Mark this eclass as in progress
        self.extract_map.insert(id_with_state.clone(), None);

        // Compute the cost of each node, take the minimum
        let mut min_index = None;
        let mut min_cost = None;
        'nodes: for (index, node) in self.egraph[eclass].nodes.iter().enumerate() {
            // Compute the cost of this node
            let this_node_cost = self.cost_fn.cost(node);

            // Get state for this node and its children
            let new_state = Arc::new(id_with_state.state.transform(node, self.egraph));

            // Recursively get children cost
            let mut total_node_cost = this_node_cost;
            for child in node.children() {
                // If a child is recursive to self, skip this node, as it will never compute
                // the cost
                if child == &eclass {
                    continue 'nodes;
                }

                let Some(child_cost) = self.extract(*child, Arc::clone(&new_state)) else {
                    // This path is inevitably recursive, try the next node
                    continue 'nodes;
                };
                total_node_cost = total_node_cost.add(&child_cost);
            }
            total_node_cost = self.cost_fn.finalize(total_node_cost, node, &new_state);

            // Now that we've finalized the cost, check if it's lower than the minimum
            if let Some(min_cost) = &min_cost {
                if &total_node_cost > min_cost {
                    continue;
                }
            }

            min_index = Some(index);
            min_cost = Some(total_node_cost);
        }

        let (Some(min_index), Some(min_cost)) = (min_index, min_cost) else {
            // All nodes were recursive
            self.extract_map.remove(&id_with_state);
            return None;
        };

        self.extract_map
            .insert(id_with_state, Some((min_index, Box::new(min_cost.clone()))));
        Some(min_cost)
    }

    /// A custom version of [`egg::Language::build_recexpr`], accepting state
    /// in addition to [`egg::Id`].
    fn build_recexpr<F>(
        &self,
        node: &L,
        start_state: Arc<S>,
        get_node: F,
    ) -> Option<(RecExpr<L>, Vec<L>)>
    where
        F: Fn(&IdWithState<L, S>) -> Option<L>,
    {
        let state = Arc::new(start_state.transform(node, self.egraph));
        let mut set = IndexSet::<L>::default();
        let mut egraph_nodes = Vec::<L>::new();
        let mut ids = HashMap::<IdWithState<L, S>, Id>::default();
        let mut todo = node
            .children()
            .iter()
            .map(|id| IdWithState::new(*id, Arc::clone(&state)))
            .collect::<Vec<_>>();

        while let Some(id_with_state) = todo.last().cloned() {
            if ids.contains_key(&id_with_state) {
                todo.pop();
                continue;
            }

            let node = get_node(&id_with_state)?;
            let node_state = Arc::new(id_with_state.state.transform(&node, self.egraph));

            // Check to see if we can do this node yet
            let mut ids_has_all_children = true;
            for child in node.children() {
                let child_id_with_state = IdWithState::new(*child, Arc::clone(&node_state));
                if !ids.contains_key(&child_id_with_state) {
                    ids_has_all_children = false;
                    todo.push(child_id_with_state);
                }
            }

            // All children are processed, so we can lookup this node safely
            if ids_has_all_children {
                let egraph_node = node.clone();
                let node = node.map_children(|id| {
                    let id_with_state = IdWithState::new(id, Arc::clone(&node_state));
                    ids[&id_with_state]
                });
                let (new_id, inserted) = set.insert_full(node);
                if inserted {
                    egraph_nodes.push(egraph_node);
                }
                ids.insert(id_with_state, Id::from(new_id));
                todo.pop();
            }
        }

        // Finally, add the root node and create the expression
        let mut nodes = set.into_iter().collect::<Vec<_>>();
        nodes.push(node.clone().map_children(|id| {
            let id_with_state = IdWithState::new(id, Arc::clone(&state));
            ids[&id_with_state]
        }));
        egraph_nodes.push(node.clone());
        Some((RecExpr::from(nodes), egraph_nodes))
    }

    fn choose_node(&self, id_with_state: &IdWithState<L, S>) -> Option<L> {
        let index = *self
            .extract_map
            .get(&id_with_state)?
            .as_ref()
            .map(|(index, _)| index)?;
        Some(self.egraph[id_with_state.id].nodes[index].clone())
    }
}

impl TopDownCost for CubePlanCost {
    fn add(&self, other: &Self) -> Self {
        self.add_child(other)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct CubePlanTopDownState {
    wrapped: CubePlanState,
    limit: SortState,
    /// Whether a select above bounds the rows every scan below it can return
    under_limit: bool,
    /// How many `CubeScanWrapper` nodes are above, this node included: 0 outside any, 1 in
    /// one, 2 in a wrapper nested in another. Saturates at 2, both because deeper nesting
    /// changes nothing and because the state is part of the extraction memo key: the
    /// e-graph has cycles, and a state that kept growing along one would never repeat
    wrapper_depth: usize,
    max_row_limit: usize,
}

impl CubePlanTopDownState {
    pub fn new(max_row_limit: usize) -> Self {
        Self {
            wrapped: CubePlanState::Unwrapped(0),
            limit: SortState::None,
            under_limit: false,
            wrapper_depth: 0,
            max_row_limit,
        }
    }

    /// Whether this node bounds the rows every scan below it can return.
    ///
    /// A push to Cube wrapper carries the user's limit on its select rather than on the
    /// scan below it, so the scan itself still looks unlimited. Reading the limit here and
    /// carrying it down the plan means a scan is judged by the query it actually ends up
    /// in, and a limited scan can never stand in for an unlimited one in a sibling branch.
    pub fn introduces_limit<A>(
        &self,
        node: &LogicalPlanLanguage,
        egraph: &EGraph<LogicalPlanLanguage, A>,
    ) -> bool
    where
        A: Analysis<LogicalPlanLanguage>,
    {
        let limit_id = match node {
            LogicalPlanLanguage::WrappedSelect(params) => params[WRAPPED_SELECT_LIMIT],
            LogicalPlanLanguage::CubeScan(params) => params[4],
            _ => return false,
        };
        // Anything but a single limit at or below the row cap leaves the scans below
        // unbounded, which is the safe reading: the penalty applies rather than being
        // silently skipped
        let nodes = &egraph[limit_id].nodes;
        !nodes.is_empty()
            && nodes.iter().all(|node| match node {
                LogicalPlanLanguage::WrappedSelectLimit(WrappedSelectLimit(limit))
                | LogicalPlanLanguage::CubeScanLimit(CubeScanLimit(limit)) => {
                    !is_limitless(limit, self.max_row_limit)
                }
                _ => false,
            })
    }

    pub fn is_wrapped<A>(
        &self,
        node: &LogicalPlanLanguage,
        egraph: &EGraph<LogicalPlanLanguage, A>,
    ) -> bool
    where
        A: Analysis<LogicalPlanLanguage>,
    {
        let LogicalPlanLanguage::CubeScan(cube_scan) = node else {
            return false;
        };
        let wrapped_index = 8;
        let wrapped_id = cube_scan[wrapped_index];
        for node in &egraph[wrapped_id].nodes {
            if !matches!(
                node,
                LogicalPlanLanguage::CubeScanWrapped(CubeScanWrapped(
                    ScanWrapping::DataSource | ScanWrapping::PreAggregation
                ))
            ) {
                return false;
            }
        }
        return true;
    }
}

impl TopDownState<LogicalPlanLanguage> for CubePlanTopDownState {
    fn transform<A>(
        &self,
        node: &LogicalPlanLanguage,
        egraph: &EGraph<LogicalPlanLanguage, A>,
    ) -> Self
    where
        A: Analysis<LogicalPlanLanguage>,
    {
        let wrapped = match node {
            LogicalPlanLanguage::CubeScanWrapper(_) => CubePlanState::Wrapper,
            _ if self.wrapped == CubePlanState::Wrapped => CubePlanState::Wrapped,
            LogicalPlanLanguage::CubeScan(_) if self.is_wrapped(node, egraph) => {
                CubePlanState::Wrapped
            }
            _ => {
                let ast_size_outside_wrapper = if is_post_processing_node(node) { 1 } else { 0 };
                CubePlanState::Unwrapped(ast_size_outside_wrapper)
            }
        };

        let limit = match node {
            LogicalPlanLanguage::Limit(_) => SortState::DirectChild,
            LogicalPlanLanguage::Sort(_) if self.limit == SortState::DirectChild => {
                SortState::Current
            }
            _ => SortState::None,
        };

        let under_limit = self.under_limit || self.introduces_limit(node, egraph);

        let wrapper_depth = match node {
            LogicalPlanLanguage::CubeScanWrapper(_) => (self.wrapper_depth + 1).min(2),
            _ => self.wrapper_depth,
        };

        Self {
            wrapped,
            limit,
            under_limit,
            wrapper_depth,
            max_row_limit: self.max_row_limit,
        }
    }
}

impl TopDownCostFunction<LogicalPlanLanguage, CubePlanTopDownState, CubePlanCost> for BestCubePlan {
    fn cost(&self, node: &LogicalPlanLanguage) -> CubePlanCost {
        self.initial_cost(node)
    }

    fn finalize(
        &self,
        cost: CubePlanCost,
        node: &LogicalPlanLanguage,
        state: &CubePlanTopDownState,
    ) -> CubePlanCost {
        CubePlanCost::finalize(
            &cost,
            &state.wrapped,
            &state.limit,
            state.under_limit,
            state.wrapper_depth,
            node,
            CubePlanCostOptions {
                penalize_post_processing: self.penalize_post_processing,
                penalize_limitless_post_processing: self.penalize_limitless_post_processing,
                penalize_distinct_post_processing: self.penalize_distinct_post_processing,
                prefer_pre_aggregations: self.prefer_pre_aggregations,
            },
        )
    }
}
