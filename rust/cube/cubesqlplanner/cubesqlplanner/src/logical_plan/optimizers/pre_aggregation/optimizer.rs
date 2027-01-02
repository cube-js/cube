use super::PreAggregationsCompiler;
use super::*;
use crate::logical_plan::visitor::{LogicalPlanRewriter, NodeRewriteResult};
use crate::logical_plan::*;
use crate::planner::collectors::{
    collect_cube_names_from_symbols, collect_join_hints, has_multi_stage_members,
};
use crate::planner::dimension_remap::{are_remaps_applied, has_remaps, has_remaps_for};
use crate::planner::filter::operators::date_range::DateRangeKind;
use crate::planner::filter::typed_filter::resolve_base_symbol;
use crate::planner::filter::FilterItem;
use crate::planner::filter::{FilterOp, RollingScanBand};
use crate::planner::join_hints::JoinHints;
use crate::planner::multi_fact_join_groups::{
    MeasuresJoinHints, MeasuresJoinHintsBuilder, MultiFactJoinGroups,
};
use crate::planner::planners::multi_stage::TimeShiftState;
use crate::planner::planners::CommonUtils;
use crate::planner::state::State;
use crate::planner::symbols::MeasureTimeShifts;
use crate::planner::time_dimension::{QueryDateTime, QueryDateTimeHelper};
use crate::planner::JoinTree;
use crate::planner::{CubeId, InputId, MemberId, MemberSymbol};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

pub struct PreAggregationUsage {
    pub index: usize,
    pub pre_aggregation: Rc<PreAggregation>,
    pub date_range: Option<(String, String)>,
    /// The usage reads a band with no bound to state — e.g. an `unbounded`
    /// rolling window — so no partition can be ruled out for it.
    pub unbounded: bool,
}

/// The dates a matched node reads from its pre-aggregation.
enum UsageScanRange {
    /// No time-dimension filter states a range.
    Unfiltered,
    Bounded(String, String),
    /// A rolling window whose band has no bound to state.
    Unbounded,
}

impl PreAggregationUsage {
    pub fn name(&self) -> &String {
        self.pre_aggregation.name()
    }

    pub fn cube_name(&self) -> &String {
        self.pre_aggregation.cube_name()
    }

    pub fn external(&self) -> bool {
        self.pre_aggregation.external()
    }
}

/// What a query does with the rows underneath it, which decides whether a
/// pre-aggregation's grain has to match those rows one for one.
enum RowGrain {
    /// The query aggregates, so a coarser stored grain is still usable.
    Aggregated,
    /// The query returns raw rows over the given join. `None` when the node is
    /// not a plain cube join, leaving nothing to establish row identity against.
    RawRows(Option<Rc<JoinTree>>),
}

// Outcome of one matching pass over a single set of candidate pre-aggregations.
enum SubqueryMatch {
    Matched(Rc<RootQuery>),
    // A subquery matched no candidate, so no subset of the candidates covers it
    // either.
    UnmatchedSubquery,
    // Every subquery matched, but the matches span both external types, so no one
    // query can read them all.
    ExternalTypesSplit,
}

// What a matched pre-aggregation is read for: the measures the query consumes
// and the stored time-dimension columns its reads resolve to.
struct PreAggregationMatch {
    measures: HashSet<MemberId>,
    time_dimensions: Vec<Rc<MemberSymbol>>,
}

pub struct PreAggregationOptimizer {
    query_tools: Rc<State>,
    // The join hints the query was planned with. A query whose members alone don't
    // determine a join root resolves only with these, so the query-side hint sets
    // rebuilt here have to start from them.
    query_join_hints: Rc<JoinHints>,
    allow_multi_stage: bool,
    usages: Vec<PreAggregationUsage>,
    usage_counter: usize,
    /// Resolved primary-key names per cube. Every candidate pre-aggregation asks
    /// for the same cubes, and resolving them crosses the JS bridge.
    primary_keys_cache: RefCell<HashMap<CubeId, Vec<MemberId>>>,
    /// The pre-aggregation was asked for by id: the query is its own refresh query.
    requested_by_id: bool,
}

impl PreAggregationOptimizer {
    pub fn new(
        query_tools: Rc<State>,
        query_join_hints: Rc<JoinHints>,
        allow_multi_stage: bool,
    ) -> Self {
        Self {
            query_tools,
            query_join_hints,
            allow_multi_stage,
            usages: Vec::new(),
            usage_counter: 0,
            primary_keys_cache: RefCell::new(HashMap::new()),
            requested_by_id: false,
        }
    }

    pub fn try_optimize(
        &mut self,
        plan: Rc<RootQuery>,
        disable_external_pre_aggregations: bool,
        pre_aggregation_id: Option<&str>,
    ) -> Result<Option<Rc<RootQuery>>, CubeError> {
        let cube_names = collect_cube_names_from_node(&plan)?;
        let mut compiler = PreAggregationsCompiler::try_new(self.query_tools.clone(), &cube_names)?;

        self.requested_by_id = pre_aggregation_id.is_some();
        let compiled_pre_aggregations = if let Some(id) = pre_aggregation_id {
            compiler.compile_requested_pre_aggregation(id, disable_external_pre_aggregations)?
        } else {
            compiler.compile_all_pre_aggregations(disable_external_pre_aggregations)?
        };

        self.try_rewrite_root(&plan, &compiled_pre_aggregations)
    }

    fn try_rewrite_root(
        &mut self,
        root: &Rc<RootQuery>,
        compiled_pre_aggregations: &[Rc<CompiledPreAggregation>],
    ) -> Result<Option<Rc<RootQuery>>, CubeError> {
        // A pre-aggregation covering the whole query replaces it
        // entirely — subqueries included.
        if let Some(rewritten) = self.try_rewrite_query(
            root.query(),
            compiled_pre_aggregations,
            &TimeShiftState::default(),
            root.query().modifers().ungrouped,
        )? {
            return Ok(Some(Rc::new(
                RootQuery::builder()
                    .subqueries(vec![])
                    .query(rewritten)
                    .build(),
            )));
        }

        if self.allow_multi_stage && root.subqueries().iter().any(|s| !s.inline) {
            return self.try_rewrite_root_with_subqueries(root, compiled_pre_aggregations);
        }

        Ok(None)
    }

    pub fn get_usages(&self) -> &Vec<PreAggregationUsage> {
        &self.usages
    }

    pub fn take_usages(&mut self) -> Vec<PreAggregationUsage> {
        std::mem::take(&mut self.usages)
    }

    // A leaf of an ungrouped stage emits one value per source row, so only a
    // rollup keeping those rows serves it.
    fn reads_row_values(leaf: &Query) -> bool {
        leaf.evaluation_context()
            .as_ref()
            .is_some_and(|context| context.measure_for_ungrouped)
    }

    // Under a rolling-window base a non-additive measure's row value is its
    // input, e.g. the user id under a distinct count, which no stored aggregate
    // holds. Other ungrouped leaves are refused too, conservatively.
    fn has_non_additive_measure(leaf: &Query) -> bool {
        leaf.schema().measures.iter().any(|measure| {
            measure
                .peel_refs()
                .as_measure()
                .map_or(true, |measure| !measure.is_rollup_additive())
        })
    }

    // `reads_raw_rows` requires a pre-aggregation that keeps the node's rows one
    // for one.
    fn try_rewrite_query(
        &mut self,
        query: &Rc<Query>,
        compiled_pre_aggregations: &[Rc<CompiledPreAggregation>],
        time_shifts: &TimeShiftState,
        reads_raw_rows: bool,
    ) -> Result<Option<Rc<Query>>, CubeError> {
        let mut refused_branches = HashSet::new();
        for pre_aggregation in compiled_pre_aggregations.iter() {
            if refused_branches.contains(&(&pre_aggregation.cube_name, &pre_aggregation.name)) {
                continue;
            }
            let external = pre_aggregation.external.unwrap_or(false);
            let scan_range = Self::extract_scan_range(
                &query.filter(),
                pre_aggregation,
                &self.query_tools,
                time_shifts,
                external,
            );
            if let Some(rewritten) = self.try_rewrite_simple_query(
                query,
                pre_aggregation,
                scan_range,
                reads_raw_rows,
                time_shifts,
            )? {
                return Ok(Some(rewritten));
            }
            refused_branches.extend(Self::lambda_branches(pre_aggregation));
        }

        Ok(None)
    }

    // A branch holds only part of its lambda's time range, so it must not serve
    // a node the lambda itself was refused for.
    fn lambda_branches(
        pre_aggregation: &CompiledPreAggregation,
    ) -> impl Iterator<Item = (&String, &String)> {
        let items = match pre_aggregation.source.as_ref() {
            PreAggregationSource::Union(union) => union.items.as_slice(),
            _ => &[],
        };
        items
            .iter()
            .map(|item| (&item.table.cube_name, &item.table.name))
    }

    // A leg of view measures, planned on its own and merged with the other
    // legs: under remaps, or of a view's own measure. Under its
    // own evaluation context its inputs would not be matched alike.
    fn is_view_measures_leg(query: &Query) -> bool {
        let schema = query.schema();
        let plain_context = query
            .evaluation_context()
            .as_ref()
            .is_none_or(|context| context.time_shifts.is_empty() && !context.measure_for_ungrouped);
        let view_measures = !schema.measures.is_empty()
            && schema.measures.iter().all(|measure| {
                measure
                    .as_ref_symbol()
                    .is_ok_and(|reference| !reference.is_terminal())
            });
        let dimensions = schema.all_dimensions().cloned().collect::<Vec<_>>();
        plain_context && (view_measures || has_remaps_for(&schema.measures, &dimensions))
    }

    fn try_rewrite_simple_query(
        &mut self,
        query: &Rc<Query>,
        pre_aggregation: &Rc<CompiledPreAggregation>,
        scan_range: UsageScanRange,
        reads_raw_rows: bool,
        time_shifts: &TimeShiftState,
    ) -> Result<Option<Rc<Query>>, CubeError> {
        // Row identity for an ungrouped read is judged against the join this
        // node means, taken from the node itself rather than re-resolved, so
        // the two can never disagree.
        let row_grain = if reads_raw_rows {
            RowGrain::RawRows(query.join().clone())
        } else {
            RowGrain::Aggregated
        };
        if let Some(matched) = self.is_schema_and_filters_match(
            &query.schema(),
            &query.filter(),
            pre_aggregation,
            row_grain,
        )? {
            if !Self::can_carry_time_shifts(
                pre_aggregation,
                &matched.measures,
                &Self::read_member_ids(&query.schema(), &query.filter()),
                time_shifts,
            ) {
                return Ok(None);
            }
            let source = self.make_pre_aggregation_source(pre_aggregation, matched, scan_range)?;
            Ok(Some(
                query.reading_rows_of(LogicalFrom::pre_aggregation(source)?)?,
            ))
        } else {
            Ok(None)
        }
    }

    // Builds a self-contained Rc<Query> wrapping a matching pre-aggregation for
    // a node that has schema and filter but no native Rc<Query> container
    // (e.g. AggregateMultipliedSubquery).
    fn try_rewrite_schema_and_filter(
        &mut self,
        schema: &Rc<LogicalSchema>,
        filter: &Rc<LogicalFilter>,
        compiled_pre_aggregations: &[Rc<CompiledPreAggregation>],
    ) -> Result<Option<Rc<Query>>, CubeError> {
        let mut refused_branches = HashSet::new();
        for pre_aggregation in compiled_pre_aggregations.iter() {
            if refused_branches.contains(&(&pre_aggregation.cube_name, &pre_aggregation.name)) {
                continue;
            }
            let external = pre_aggregation.external.unwrap_or(false);
            let scan_range = Self::extract_scan_range(
                filter,
                pre_aggregation,
                &self.query_tools,
                &TimeShiftState::default(),
                external,
            );
            // This node holds no `Query` of its own, so its `ungrouped` flag is
            // not reachable here and no join is available to judge row identity
            // against. An ungrouped request routed through here can still be
            // served by a pre-aggregation that collapses its rows.
            if let Some(matched) = self.is_schema_and_filters_match(
                schema,
                filter,
                pre_aggregation,
                RowGrain::Aggregated,
            )? {
                let source =
                    self.make_pre_aggregation_source(pre_aggregation, matched, scan_range)?;
                let new_query = Query::builder()
                    .schema(schema.clone())
                    .filter(filter.clone())
                    .modifers(Rc::new(LogicalQueryModifiers {
                        offset: None,
                        limit: None,
                        ungrouped: false,
                        distinct: false,
                        order_by: vec![],
                    }))
                    .from(LogicalFrom::pre_aggregation(source)?)
                    .build()?;
                return Ok(Some(new_query));
            }
            refused_branches.extend(Self::lambda_branches(pre_aggregation));
        }
        Ok(None)
    }

    fn try_rewrite_root_with_subqueries(
        &mut self,
        root: &Rc<RootQuery>,
        compiled_pre_aggregations: &[Rc<CompiledPreAggregation>],
    ) -> Result<Option<Rc<RootQuery>>, CubeError> {
        // Its subqueries served by rollups would mix stored values with live
        // rows of the source tables, so such a root is served from source only.
        if Self::reads_source_tables(root.query()) {
            return Ok(None);
        }
        match self.match_subqueries(root, compiled_pre_aggregations)? {
            SubqueryMatch::Matched(rewritten) => return Ok(Some(rewritten)),
            SubqueryMatch::UnmatchedSubquery => return Ok(None),
            SubqueryMatch::ExternalTypesSplit => {}
        }

        // Retrying within a single external type trades per-subquery precision for
        // a set one query can read, against an alternative of reading the fact
        // table. CubeStore goes first as the default and faster store.
        for external in [true, false] {
            let is_in_pass = |pa: &CompiledPreAggregation| pa.external.unwrap_or(false) == external;
            let left_out_branches: HashSet<_> = compiled_pre_aggregations
                .iter()
                .filter(|pa| !is_in_pass(pa))
                .flat_map(|pa| Self::lambda_branches(pa))
                .collect();
            let candidates: Vec<_> = compiled_pre_aggregations
                .iter()
                .filter(|pa| {
                    is_in_pass(pa) && !left_out_branches.contains(&(&pa.cube_name, &pa.name))
                })
                .cloned()
                .collect();
            let outcome = self.match_subqueries(root, &candidates)?;
            // These candidates share one external type, and that is the same
            // value a usage built from them reports, so the pass cannot split.
            debug_assert!(
                !matches!(outcome, SubqueryMatch::ExternalTypesSplit),
                "a pass over one external type reported a split"
            );
            if let SubqueryMatch::Matched(rewritten) = outcome {
                return Ok(Some(rewritten));
            }
        }

        Ok(None)
    }

    fn reads_source_tables(query: &Query) -> bool {
        let from = query.from();
        from.root()
            .into_iter()
            .chain(from.joins().iter().map(|join| join.relation()))
            .any(|relation| matches!(relation, Relation::Cube { .. } | Relation::RawSql { .. }))
    }

    fn match_subqueries(
        &mut self,
        root: &Rc<RootQuery>,
        compiled_pre_aggregations: &[Rc<CompiledPreAggregation>],
    ) -> Result<SubqueryMatch, CubeError> {
        let query = root.query();
        let rewriter = LogicalPlanRewriter::new();
        let mut has_unrewritten_leaf = false;

        // Save state in case we need to rollback
        let saved_usages_len = self.usages.len();
        let saved_counter = self.usage_counter;

        // Multiplied-measure subqueries don't carry their own filter — logically
        // they apply the same filter as the root query, so we match against it.
        let root_filter = query.filter().clone();

        // Subqueries are processed in reverse definition order (dependents
        // before dependencies) tracking which names are still
        // referenced. When a leaf is rewritten to a pre-aggregation
        // scan, the subqueries it used to read from become unreachable and
        // are dropped instead of being rewritten on their own.
        // Dimension-calculation subqueries are always kept, even when no
        // reader is left, so that a rewrite never drops one from the SQL.
        let mut needed: HashSet<InputId> = HashSet::new();
        collect_subquery_refs(&query.as_plan_node(), &mut needed);

        let mut kept_subqueries_rev = Vec::new();
        for subquery in root.subqueries().iter().rev() {
            let is_dimension_calc = matches!(
                subquery.body,
                SubqueryBody::MultiStageDimensionCalculation(_)
            );
            if !is_dimension_calc && !needed.contains(&subquery.id) {
                continue;
            }
            // Rendered by its reader, so it is served along with that reader.
            if subquery.inline {
                collect_subquery_refs(&subquery.as_plan_node(), &mut needed);
                kept_subqueries_rev.push(subquery.clone());
                continue;
            }
            let rewritten = rewriter.rewrite_top_down_with(subquery.clone(), |plan_node| {
                let res = match plan_node {
                    PlanNode::Subquery(member) => match &member.body {
                        SubqueryBody::Query(leaf) => {
                            let time_shifts = leaf
                                .evaluation_context()
                                .as_ref()
                                .map(|context| context.time_shifts.clone())
                                .unwrap_or_default();
                            let reads_row_values = Self::reads_row_values(leaf);
                            let rewritten =
                                if reads_row_values && Self::has_non_additive_measure(leaf) {
                                    None
                                } else {
                                    self.try_rewrite_query(
                                        &leaf,
                                        compiled_pre_aggregations,
                                        &time_shifts,
                                        reads_row_values,
                                    )?
                                };
                            if let Some(rewritten) = rewritten {
                                let new_member = member.with_body(SubqueryBody::Query(rewritten));
                                NodeRewriteResult::rewritten(new_member.as_plan_node())
                            } else if leaf.from().as_merge().is_some()
                                && Self::is_view_measures_leg(leaf)
                            {
                                // Not a leaf: it merges subqueries matched on their own.
                                NodeRewriteResult::pass()
                            } else {
                                has_unrewritten_leaf = true;
                                NodeRewriteResult::stop()
                            }
                        }
                        SubqueryBody::AggregateMultipliedSubquery(agg) => {
                            // Hoisted out of a multi-stage leaf, it renders under that
                            // leaf's evaluation, so the root filter does not describe it.
                            if agg.evaluation_context.is_some() {
                                has_unrewritten_leaf = true;
                                NodeRewriteResult::stop()
                            } else if let Some(rewritten) = self.try_rewrite_schema_and_filter(
                                &agg.schema,
                                &root_filter,
                                compiled_pre_aggregations,
                            )? {
                                let new_member = member.with_body(SubqueryBody::Query(rewritten));
                                NodeRewriteResult::rewritten(new_member.as_plan_node())
                            } else {
                                has_unrewritten_leaf = true;
                                NodeRewriteResult::stop()
                            }
                        }
                        _ => NodeRewriteResult::pass(),
                    },
                    _ => NodeRewriteResult::stop(),
                };
                Ok(res)
            })?;
            // The whole attempt rolls back on any unrewritten leaf — no
            // point matching the remaining subqueries.
            if has_unrewritten_leaf {
                break;
            }
            collect_subquery_refs(&rewritten.as_plan_node(), &mut needed);
            kept_subqueries_rev.push(rewritten);
        }
        let kept_subqueries = kept_subqueries_rev.into_iter().rev().collect();

        if has_unrewritten_leaf {
            // Rollback usages added during failed attempt
            self.usages.truncate(saved_usages_len);
            self.usage_counter = saved_counter;
            return Ok(SubqueryMatch::UnmatchedSubquery);
        }

        // One query cannot read both external types, so a set that spans
        // them is unusable as a whole.
        let new_usages = &self.usages[saved_usages_len..];
        if !new_usages.is_empty() {
            let first_external = new_usages[0].external();
            if new_usages.iter().any(|u| u.external() != first_external) {
                self.usages.truncate(saved_usages_len);
                self.usage_counter = saved_counter;
                return Ok(SubqueryMatch::ExternalTypesSplit);
            }
        }

        Ok(SubqueryMatch::Matched(Rc::new(
            RootQuery::builder()
                .subqueries(kept_subqueries)
                .query(query.clone())
                .build(),
        )))
    }

    fn make_pre_aggregation_source(
        &mut self,
        pre_aggregation: &Rc<CompiledPreAggregation>,
        matched: PreAggregationMatch,
        scan_range: UsageScanRange,
    ) -> Result<Rc<PreAggregation>, CubeError> {
        let usage_index = self.usage_counter;
        self.usage_counter += 1;

        let filtered_measures: Vec<Rc<MemberSymbol>> = pre_aggregation
            .measures
            .iter()
            .filter(|m| matched.measures.contains(m.peel_refs().id()))
            .cloned()
            .collect();
        let schema = LogicalSchema {
            time_dimensions: vec![],
            dimensions: pre_aggregation
                .dimensions
                .iter()
                .cloned()
                .chain(matched.time_dimensions.iter().cloned())
                .chain(pre_aggregation.segments.iter().cloned())
                .collect(),
            measures: filtered_measures.clone(),
        };

        // Set usage_index on the source table so the physical plan can generate unique placeholders
        let source = Self::source_with_usage_index(&pre_aggregation.source, usage_index);

        // Only consumed measures get a column, so calculated ones decompose into
        // their stored bases. Grains of one time dimension share a column key,
        // so only the grain chosen for its reads is kept.
        let pre_aggregation_node = PreAggregation::builder()
            .name(pre_aggregation.name.clone())
            .time_dimensions(matched.time_dimensions)
            .dimensions(pre_aggregation.dimensions.clone())
            .segments(pre_aggregation.segments.clone())
            .measures(filtered_measures)
            .schema(Rc::new(schema))
            .external(pre_aggregation.external.unwrap_or_default())
            .granularity(pre_aggregation.granularity.clone())
            .source(source)
            .cube_name(pre_aggregation.cube_name.clone())
            .usage_index(Some(usage_index))
            .build();
        let result = Rc::new(pre_aggregation_node);

        let (date_range, unbounded) = match scan_range {
            UsageScanRange::Unfiltered => (None, false),
            UsageScanRange::Bounded(from, to) => (Some((from, to)), false),
            UsageScanRange::Unbounded => (None, true),
        };
        self.usages.push(PreAggregationUsage {
            index: usage_index,
            pre_aggregation: result.clone(),
            date_range,
            unbounded,
        });

        Ok(result)
    }

    fn source_with_usage_index(
        source: &Rc<PreAggregationSource>,
        usage_index: usize,
    ) -> Rc<PreAggregationSource> {
        match source.as_ref() {
            PreAggregationSource::Single(table) => {
                Rc::new(PreAggregationSource::Single(PreAggregationTable {
                    usage_index: Some(usage_index),
                    ..table.clone()
                }))
            }
            PreAggregationSource::Union(union) => {
                let items = union
                    .items
                    .iter()
                    .map(|item| PreAggregationUnionItem {
                        table: Rc::new(PreAggregationTable {
                            usage_index: Some(usage_index),
                            ..item.table.as_ref().clone()
                        }),
                        ..item.clone()
                    })
                    .collect();
                Rc::new(PreAggregationSource::Union(PreAggregationUnion { items }))
            }
            PreAggregationSource::Join(join) => {
                let items = join
                    .items
                    .iter()
                    .map(|item| PreAggregationJoinItem {
                        from: Self::source_with_usage_index(&item.from, usage_index),
                        to: Self::source_with_usage_index(&item.to, usage_index),
                        ..item.clone()
                    })
                    .collect();
                Rc::new(PreAggregationSource::Join(PreAggregationJoin {
                    root: Self::source_with_usage_index(&join.root, usage_index),
                    items,
                }))
            }
        }
    }

    // A stored member is shifted by offsetting its column as a whole, which
    // only reproduces the shifted values when the shift can be attributed to
    // that column. A column built from several members of which just some are
    // shifted has no such offset — moving it would carry along rows the shift
    // must leave in place — and the lookup cannot attribute a shift to it
    // either, so the two agree: whenever a shift is involved but cannot be
    // attributed, the pre-aggregation cannot serve the shifted leaf.
    //
    // Grouping members — time dimensions, dimensions and segments — are
    // substituted by column, so a pre-aggregation can only serve a shifted
    // leaf when every stored member a shift reaches is one whose column can
    // carry that shift. `shift_for_substituted_column` decides that, and the
    // rendering node asks it too, so a member admitted here is one that will
    // actually be offset.
    //
    // A measure column holds an aggregate, and a shift changes which rows
    // feed it rather than the value itself, so no offset applies at all. A
    // stored measure reading a shifted member is therefore always unusable,
    // however cleanly the shift could be attributed to it. Only the measures
    // matching consumed are examined, since the rest are never read.
    // Resolved ids of every member the query reads, so a stored member no
    // one reads cannot decide anything.
    fn read_member_ids(schema: &LogicalSchema, filter: &LogicalFilter) -> HashSet<MemberId> {
        let mut symbols: Vec<Rc<MemberSymbol>> = schema
            .dimensions
            .iter()
            .chain(schema.time_dimensions.iter())
            .chain(schema.measures.iter())
            .cloned()
            .collect();
        for item in filter
            .dimensions_filters
            .iter()
            .chain(filter.time_dimensions_filters.iter())
            .chain(filter.segments.iter())
        {
            item.find_all_member_evaluators(&mut symbols);
        }
        symbols
            .into_iter()
            .map(|symbol| {
                resolve_base_symbol(&symbol)
                    .resolve_reference_chain()
                    .id()
                    .clone()
            })
            .collect()
    }

    fn can_carry_time_shifts(
        pre_aggregation: &CompiledPreAggregation,
        matched_measures: &HashSet<MemberId>,
        read_members: &HashSet<MemberId>,
        time_shifts: &TimeShiftState,
    ) -> bool {
        if time_shifts.is_empty() {
            return true;
        }
        let is_read = |member: &Rc<MemberSymbol>| {
            read_members.contains(resolve_base_symbol(member).resolve_reference_chain().id())
        };
        let grouping_members_carry_shift = pre_aggregation
            .time_dimensions
            .iter()
            .chain(pre_aggregation.dimensions.iter())
            .chain(pre_aggregation.segments.iter())
            .filter(|member| is_read(member))
            .all(|member| {
                !time_shifts.has_shift_under(member)
                    || time_shifts.shift_for_substituted_column(member).is_some()
            });
        grouping_members_carry_shift
            && pre_aggregation
                .measures
                .iter()
                .filter(|measure| matched_measures.contains(measure.peel_refs().id()))
                .all(|measure| !time_shifts.has_shift_under(measure))
    }

    // A shift lands only on the time members a query reads: named and common
    // shifts on all of them, a dimension shift on those it lists. Dropping a
    // stored member the build shifted would drop part of the stored shift.
    fn stored_shifts_carry_over(
        pre_aggregation: &CompiledPreAggregation,
        matched_measures: &HashSet<MemberId>,
        schema: &LogicalSchema,
        filter: &LogicalFilter,
    ) -> Result<bool, CubeError> {
        let base_name = |member: &Rc<MemberSymbol>| {
            resolve_base_symbol(member)
                .resolve_reference_chain()
                .id()
                .clone()
        };
        let stored_time_members: Vec<MemberId> = pre_aggregation
            .time_dimensions
            .iter()
            .chain(pre_aggregation.dimensions.iter())
            .filter(|member| {
                resolve_base_symbol(member)
                    .resolve_reference_chain()
                    .as_dimension()
                    .is_ok_and(|dimension| dimension.is_time())
            })
            .map(base_name)
            .collect();
        let read = Self::read_member_ids(schema, filter);

        for stored in pre_aggregation
            .measures
            .iter()
            .filter(|m| matched_measures.contains(m.peel_refs().id()))
        {
            let mut on_every_member = false;
            let mut targets = HashSet::new();
            let mut measure = stored.peel_refs().as_measure()?;
            loop {
                match measure.time_shift() {
                    Some(MeasureTimeShifts::Dimensions(shifts)) => {
                        targets.extend(shifts.iter().map(|shift| base_name(&shift.dimension)))
                    }
                    Some(_) => on_every_member = true,
                    None => {}
                }
                match measure.time_shift_proxy_target() {
                    Some(target) => measure = target.as_measure()?,
                    None => break,
                }
            }
            if stored_time_members
                .iter()
                .filter(|name| on_every_member || targets.contains(*name))
                .any(|name| !read.contains(name))
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The dates a node reads, taken from its filters on the pre-aggregation's
    /// partition time dimension.
    fn extract_scan_range(
        filter: &LogicalFilter,
        pre_aggregation: &CompiledPreAggregation,
        query_tools: &Rc<State>,
        time_shifts: &TimeShiftState,
        external: bool,
    ) -> UsageScanRange {
        let precision = query_tools
            .plan_sql_templates(external)
            .ok()
            .and_then(|templates| templates.timestamp_precision().ok())
            .unwrap_or(3);
        // Partitions are cut on the first time dimension, as in the JS side.
        let partition_dimension = pre_aggregation.time_dimensions.first().map(|td| {
            resolve_base_symbol(td)
                .resolve_reference_chain()
                .id()
                .clone()
        });
        // Top-level items are ANDed, and a date range on the partition dimension
        // can come as a plain filter as well as a time-dimension one.
        let mut unbounded = false;
        for item in filter
            .time_dimensions_filters
            .iter()
            .chain(filter.dimensions_filters.iter())
        {
            if let FilterItem::Item(base_filter) = item {
                let member = base_filter.member_evaluator();
                if partition_dimension.as_ref() != Some(member.resolve_reference_chain().id()) {
                    continue;
                }
                let range = match base_filter.operation() {
                    FilterOp::DateRange(date_range_op)
                        if matches!(date_range_op.kind, DateRangeKind::InRange) =>
                    {
                        date_range_op.formatted_date_range(precision).ok()
                    }
                    // An excluded range bounds nothing.
                    FilterOp::DateRange(_) => None,
                    // A band that can't be worked out leaves the partitions
                    // unbounded rather than failing the query, unless another
                    // filter bounds them.
                    op => match Self::rolling_scan_range(op, query_tools, external, precision) {
                        Ok(Some(RollingScanBand::Bounded(from, to))) => Some((from, to)),
                        Ok(Some(RollingScanBand::Unbounded)) | Err(_) => {
                            unbounded = true;
                            None
                        }
                        Ok(None) => None,
                    },
                };
                if let Some((from, to)) = range {
                    // Apply time shift for this dimension if present.
                    // SQL renders `column + interval`, so actual data range is `date - interval`.
                    if let Some(interval) = time_shifts
                        .get_for_symbol(base_filter.raw_member_evaluator_ref())
                        .and_then(|s| s.interval.as_ref())
                    {
                        let tz = query_tools.timezone();
                        let neg = -interval.clone();
                        let shifted_from = QueryDateTime::from_date_str(tz, &from)
                            .and_then(|dt| dt.add_interval(&neg))
                            .map(|dt| dt.default_format())
                            .unwrap_or(from);
                        // A month shift clamps the day of month, so either end alone
                        // can lose the last source day; the later of the two covers both.
                        let tick = chrono::Duration::milliseconds(1);
                        let inclusive = QueryDateTime::from_date_str(tz, &to)
                            .and_then(|dt| dt.add_interval(&neg))
                            .map(|dt| dt.default_format());
                        let exclusive = QueryDateTime::from_date_str(tz, &to)
                            .and_then(|dt| dt.add_duration(tick))
                            .and_then(|dt| dt.add_interval(&neg))
                            .and_then(|dt| dt.add_duration(-tick))
                            .map(|dt| dt.default_format());
                        let shifted_to = match (inclusive, exclusive) {
                            (Ok(a), Ok(b)) => std::cmp::max(a, b),
                            (Ok(a), Err(_)) | (Err(_), Ok(a)) => a,
                            (Err(_), Err(_)) => to,
                        };
                        return UsageScanRange::Bounded(shifted_from, shifted_to);
                    }
                    return UsageScanRange::Bounded(from, to);
                }
            }
        }
        if unbounded {
            UsageScanRange::Unbounded
        } else {
            UsageScanRange::Unfiltered
        }
    }

    /// A rolling-window filter's band, formatted to the dialect's precision.
    fn rolling_scan_range(
        op: &FilterOp,
        query_tools: &Rc<State>,
        external: bool,
        precision: u32,
    ) -> Result<Option<RollingScanBand>, CubeError> {
        // The series ends where the usage's own dialect renders it.
        let templates = query_tools.plan_sql_templates(external)?;
        let band = op.rolling_scan_band(query_tools.timezone(), |span| {
            Ok(span.end(&templates)?.clone())
        })?;
        Ok(match band {
            Some(RollingScanBand::Bounded(from, to)) => Some(RollingScanBand::Bounded(
                QueryDateTimeHelper::format_from_date(&from, precision)?,
                QueryDateTimeHelper::format_to_date(&to, precision)?,
            )),
            other => other,
        })
    }

    fn is_schema_and_filters_match(
        &self,
        schema: &Rc<LogicalSchema>,
        filters: &Rc<LogicalFilter>,
        pre_aggregation: &CompiledPreAggregation,
        row_grain: RowGrain,
    ) -> Result<Option<PreAggregationMatch>, CubeError> {
        let helper = OptimizerHelper::new();
        let all_measures = helper.all_measures(schema, filters);

        if all_measures.iter().any(has_remaps) {
            let mut dimensions = schema.all_dimensions().cloned().collect::<Vec<_>>();
            for item in filters
                .dimensions_filters
                .iter()
                .chain(filters.time_dimensions_filters.iter())
                .chain(filters.segments.iter())
            {
                item.find_all_member_evaluators(&mut dimensions);
            }
            if !are_remaps_applied(&all_measures, &dimensions) {
                return Ok(None);
            }
        }

        let (match_state, read_time_dimensions) =
            self.match_dimensions(schema, filters, pre_aggregation)?;

        if match_state == MatchState::NotMatched {
            return Ok(None);
        }

        if !self.are_masks_renderable(schema, filters, &all_measures, pre_aggregation)? {
            return Ok(None);
        }

        if self.reads_filtered_sub_query_dimension() {
            return Ok(None);
        }

        if let RowGrain::RawRows(node_join) = &row_grain {
            if !self.is_raw_rows_match(node_join.as_ref(), pre_aggregation)? {
                return Ok(None);
            }
        }

        // A refresh query lists the rollup's own members, but not in the order they
        // are declared in. Where cubes join each other both ways the order picks the
        // join root, so its own join could differ from the rollup's.
        let query_groups = if self.requested_by_id
            && match_state == MatchState::Full
            && self.is_built_over_own_join(pre_aggregation)?
        {
            pre_aggregation.multi_fact_join_groups.clone()
        } else {
            // No single join (a view measure over unrelated facts): served per leg.
            let Ok(query_groups) = self.query_join_groups(schema, filters, &all_measures)? else {
                return Ok(None);
            };
            query_groups
        };

        // A measure sitting under a row-multiplying join can't be rolled
        // up from a partially matching pre-aggregation.
        if match_state == MatchState::Partial && query_groups.has_multiplied_measures()? {
            return Ok(None);
        }

        let matched = self.try_match_measures(
            &all_measures,
            pre_aggregation,
            match_state == MatchState::Partial,
        )?;
        let Some(matched_measures) = matched else {
            return Ok(None);
        };

        if match_state == MatchState::Partial
            && !Self::stored_shifts_carry_over(pre_aggregation, &matched_measures, schema, filters)?
        {
            return Ok(None);
        }

        // An ungrouped read projects stored columns as they are, with no
        // aggregate around them, so a measure kept as a mergeable sketch would
        // reach the client as the sketch instead of a number, unless the node
        // itself asks for the sketch for an outer stage to merge.
        if matches!(row_grain, RowGrain::RawRows(_)) {
            let read_as_state = schema
                .measures
                .iter()
                .filter_map(|measure| {
                    let measure = measure.peel_refs();
                    let is_state = measure.as_measure().ok()?.kind().is_state_form();
                    is_state.then(|| measure.id().clone())
                })
                .collect::<HashSet<_>>();
            for symbol in pre_aggregation.measures.iter() {
                let symbol = symbol.peel_refs();
                let id = symbol.id();
                if !matched_measures.contains(id) || read_as_state.contains(id) {
                    continue;
                }
                if symbol.as_measure()?.rollup_kind().is_stored_as_state() {
                    return Ok(None);
                }
            }
        }

        // Even when the query itself has no multiplied measures, a measure that
        // is multiplied in the pre-aggregation (because the pre-agg groups by a
        // multiplier dimension) stores a different value than the query expects,
        // so the pre-aggregation can't serve it.
        let pre_aggr_multiplied = pre_aggregation
            .multi_fact_join_groups
            .multiplied_measures()?;
        if matched_measures
            .iter()
            .any(|m| pre_aggr_multiplied.contains(m))
        {
            let query_has_multi_stage =
                all_measures
                    .iter()
                    .try_fold(false, |acc, m| -> Result<bool, CubeError> {
                        Ok(acc || has_multi_stage_members(m, false)?)
                    })?;
            if !query_has_multi_stage && !query_groups.has_multiplied_measures()? {
                return Ok(None);
            }
        }

        if !self.are_join_paths_matching(
            schema,
            filters,
            &all_measures,
            &query_groups,
            pre_aggregation,
        )? && !self.are_leaf_join_paths_matching(
            schema,
            filters,
            &all_measures,
            pre_aggregation,
        )? {
            return Ok(None);
        }

        Ok(Some(PreAggregationMatch {
            measures: matched_measures,
            time_dimensions: read_time_dimensions,
        }))
    }

    // An ungrouped query returns raw rows, so a pre-aggregation may serve it
    // only when each of its stored rows is exactly one row of the raw join.
    //
    // What identifies such a row is the key of the join root plus the key of
    // every cube joined in on an edge that splits a row of its parent into
    // several. A cube reached only over non-splitting edges cannot make the
    // output finer, so its key is not needed, while a cube that merely transits
    // the tree still splits rows and counts even when the query names no member
    // of it. The root is always needed: it is what tells apart the rows an outer
    // join leaves unmatched. A cube without a primary key has no row identity at
    // all, so nothing can be read raw from it.
    //
    // The join comes from the node being rewritten, so it is by construction the
    // one that node renders — filters, join hints and order-by members included.
    //
    // A lambda's branches hold disjoint time ranges, so its union is one row per
    // raw row exactly when every branch is.
    fn is_raw_rows_match(
        &self,
        node_join: Option<&Rc<JoinTree>>,
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<bool, CubeError> {
        // Anything but a plain cube join — a merge, or a source
        // already rewritten to a pre-aggregation — has no single join to judge
        // row identity against.
        let Some(node_join) = node_join else {
            return Ok(false);
        };
        let root = node_join.root();

        // Each joined cube, and whether it is needed to identify a row.
        let joined_cubes: Vec<(CubeId, bool)> = std::iter::once((root.cube_id().clone(), true))
            .chain(
                node_join
                    .joins()
                    .iter()
                    .map(|item| (item.cube().cube_id().clone(), item.splits_rows())),
            )
            .collect();

        match pre_aggregation.source.as_ref() {
            PreAggregationSource::Single(_) => self.is_branch_raw_rows_match(
                &pre_aggregation.dimensions,
                &pre_aggregation.time_dimensions,
                &pre_aggregation.segments,
                &HashMap::new(),
                &joined_cubes,
            ),
            PreAggregationSource::Union(union) => {
                let Some(first) = union.items.first() else {
                    return Ok(false);
                };
                let lambda_cube = CubeId::cube(&first.table.cube_name);
                for item in union.items.iter() {
                    let Some(branch_cubes) =
                        Self::lambda_branch_cubes(pre_aggregation, &lambda_cube, item)
                    else {
                        return Ok(false);
                    };
                    if !self.is_branch_raw_rows_match(
                        &item.dimensions,
                        &item.time_dimensions,
                        &item.segments,
                        &branch_cubes,
                        &joined_cubes,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            // A join source is described by declared members that need not
            // reflect what its rollups actually store.
            PreAggregationSource::Join(_) => Ok(false),
        }
    }

    // `branch_cubes` maps a cube of the node's join to the cube a lambda branch
    // stores it as; a cube absent from it is stored as itself.
    fn is_branch_raw_rows_match(
        &self,
        dimensions: &[Rc<MemberSymbol>],
        time_dimensions: &[Rc<MemberSymbol>],
        segments: &[Rc<MemberSymbol>],
        branch_cubes: &HashMap<CubeId, CubeId>,
        joined_cubes: &[(CubeId, bool)],
    ) -> Result<bool, CubeError> {
        let as_stored = |cube: &CubeId| branch_cubes.get(cube).unwrap_or(cube).clone();

        let stored_dimensions: HashSet<MemberId> = dimensions
            .iter()
            .map(|d| d.clone().resolve_reference_chain().id().clone())
            .collect();

        // The rows must not be stored at a finer grain than the node reads
        // either: a cube grouped by but never joined splits them further, so the
        // same row would come back more than once.
        let stored_cubes: HashSet<CubeId> = joined_cubes
            .iter()
            .map(|(cube, _)| as_stored(cube))
            .collect();
        for cube_name in Self::grain_cubes(dimensions, time_dimensions, segments)? {
            if !stored_cubes.contains(&cube_name) {
                return Ok(false);
            }
        }

        let identifying_cubes = joined_cubes
            .iter()
            .filter(|(_, identifying)| *identifying)
            .map(|(cube, _)| as_stored(cube));
        for cube_name in identifying_cubes {
            let keys = self.resolved_primary_keys(&cube_name)?;
            if keys.is_empty() {
                return Ok(false);
            }
            if !keys.iter().all(|key| stored_dimensions.contains(key)) {
                return Ok(false);
            }
        }

        Ok(true)
    }

    // A branch on another cube stores the lambda cube's members under its own
    // same-named ones. Any other cube must be stored as itself: a same-named
    // column on the branch cube says nothing about that cube's rows.
    fn lambda_branch_cubes(
        pre_aggregation: &CompiledPreAggregation,
        lambda_cube: &CubeId,
        item: &PreAggregationUnionItem,
    ) -> Option<HashMap<CubeId, CubeId>> {
        let time_base = |td: &Rc<MemberSymbol>| match td.as_time_dimension() {
            Ok(t) => t.base_symbol().clone(),
            Err(_) => td.clone(),
        };
        let branch_time_bases = item
            .time_dimensions
            .iter()
            .map(time_base)
            .collect::<Vec<_>>();
        let pairs = pre_aggregation
            .dimensions
            .iter()
            .map(|d| Some((d.clone(), item.find_member(d, &item.dimensions).ok()?)))
            .chain(pre_aggregation.time_dimensions.iter().map(|td| {
                let lambda_base = time_base(td);
                let branch_base = item.find_member(&lambda_base, &branch_time_bases).ok()?;
                Some((lambda_base, branch_base))
            }));

        let mut branch_cubes = HashMap::new();
        for pair in pairs {
            let (lambda_member, branch_member) = pair?;
            let (from, to) = (lambda_member.cube_id(), branch_member.cube_id());
            if from == to {
                continue;
            }
            if &from != lambda_cube {
                return None;
            }
            if branch_cubes
                .insert(from, to.clone())
                .is_some_and(|prev| prev != to)
            {
                return None;
            }
        }
        Some(branch_cubes)
    }

    // A rollup's grain is its GROUP BY: segments are materialized as grouping
    // columns too, while a measure's own joins are aggregated away inside it.
    fn grain_cubes(
        dimensions: &[Rc<MemberSymbol>],
        time_dimensions: &[Rc<MemberSymbol>],
        segments: &[Rc<MemberSymbol>],
    ) -> Result<Vec<CubeId>, CubeError> {
        let members = dimensions
            .iter()
            .chain(time_dimensions.iter())
            .chain(segments.iter())
            .cloned()
            .collect::<Vec<_>>();
        collect_cube_names_from_symbols(&members)
    }

    fn resolved_primary_keys(&self, cube_id: &CubeId) -> Result<Vec<MemberId>, CubeError> {
        if let Some(cached) = self.primary_keys_cache.borrow().get(cube_id) {
            return Ok(cached.clone());
        }
        let keys = CommonUtils::new(self.query_tools.clone())
            .primary_keys_dimensions(cube_id)?
            .into_iter()
            .map(|key| key.resolve_reference_chain().id().clone())
            .collect::<Vec<_>>();
        self.primary_keys_cache
            .borrow_mut()
            .insert(cube_id.clone(), keys.clone());
        Ok(keys)
    }

    fn query_join_groups(
        &self,
        schema: &Rc<LogicalSchema>,
        filters: &Rc<LogicalFilter>,
        measures: &[Rc<MemberSymbol>],
    ) -> Result<Result<MultiFactJoinGroups, CubeError>, CubeError> {
        let hints = Self::query_join_hints_builder(&self.query_join_hints, schema, filters)
            .build(measures)?;
        MultiFactJoinGroups::try_new_if_joinable(self.query_tools.clone(), hints)
    }

    // The query is planned with its filters: their members' join hints pick
    // the path to a cube, can multiply measures, or be the only link between cubes.
    fn query_join_hints_builder(
        query_join_hints: &JoinHints,
        schema: &LogicalSchema,
        filters: &LogicalFilter,
    ) -> MeasuresJoinHintsBuilder {
        MeasuresJoinHints::builder(query_join_hints)
            .add_dimensions(&schema.dimensions)
            .add_dimensions(&schema.time_dimensions)
            .add_filters(&filters.dimensions_filters)
            .add_filters(&filters.time_dimensions_filters)
            .add_filters(&filters.segments)
    }

    // A node of only multi-stage measures names no cube they are joined from,
    // while a rollup storing them may hold that cube's members. Their stored
    // values were built over the join of their leaf measures, so compare that.
    fn are_leaf_join_paths_matching(
        &self,
        schema: &Rc<LogicalSchema>,
        filters: &Rc<LogicalFilter>,
        measures: &[Rc<MemberSymbol>],
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<bool, CubeError> {
        let Some(hints) = Self::query_join_hints_builder(&self.query_join_hints, schema, filters)
            .build_joined_from_leaves(measures)?
        else {
            return Ok(false);
        };
        let Ok(groups) = MultiFactJoinGroups::try_new_if_joinable(self.query_tools.clone(), hints)?
        else {
            return Ok(false);
        };
        self.are_join_paths_matching(schema, filters, measures, &groups, pre_aggregation)
    }

    /// The member order must mirror `rollupPreAggregationQuery` (by kind, sorted by
    /// name, explicit join paths first): it picks the join of the build SQL, and a
    /// rollup built over another join holds rows its queries don't expect.
    fn is_built_over_own_join(
        &self,
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<bool, CubeError> {
        // Joins and lambdas have no SQL of their own: other rollups make them up.
        if !matches!(
            pre_aggregation.source.as_ref(),
            PreAggregationSource::Single(_)
        ) {
            return Ok(false);
        }
        let by_name = |members: &[Rc<MemberSymbol>]| {
            members
                .iter()
                .cloned()
                .sorted_by_cached_key(|member| {
                    format!("{}.{}", member.path().iter().join("."), member.name())
                })
                .collect_vec()
        };
        let (with_path, bare): (Vec<_>, Vec<_>) = by_name(&pre_aggregation.measures)
            .into_iter()
            .chain(by_name(&pre_aggregation.dimensions))
            .chain(by_name(&pre_aggregation.segments))
            .chain(pre_aggregation.time_dimensions.iter().cloned())
            .partition(|member| member.path().len() > 1);

        let mut hints = JoinHints::new();
        for member in with_path.iter().chain(bare.iter()) {
            hints.extend(&collect_join_hints(member)?);
        }
        let build_hints = MeasuresJoinHints::builder(&hints).build(&pre_aggregation.measures)?;
        let Ok(build_groups) =
            MultiFactJoinGroups::try_new_if_joinable(self.query_tools.clone(), build_hints)?
        else {
            return Ok(false);
        };

        let own_groups = &pre_aggregation.multi_fact_join_groups;
        let same_dimension_paths = pre_aggregation
            .dimensions
            .iter()
            .chain(pre_aggregation.time_dimensions.iter())
            .chain(pre_aggregation.segments.iter())
            .all(|member| {
                own_groups.resolve_join_path_for_dimension(member)
                    == build_groups.resolve_join_path_for_dimension(member)
            });
        let same_measure_paths = pre_aggregation.measures.iter().all(|measure| {
            own_groups.resolve_join_path_for_measure(measure)
                == build_groups.resolve_join_path_for_measure(measure)
        });
        Ok(same_dimension_paths && same_measure_paths)
    }

    fn are_join_paths_matching(
        &self,
        schema: &Rc<LogicalSchema>,
        filters: &Rc<LogicalFilter>,
        measures: &[Rc<MemberSymbol>],
        query_groups: &MultiFactJoinGroups,
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<bool, CubeError> {
        let pre_aggr_groups = &pre_aggregation.multi_fact_join_groups;

        // A filter member stored over another path than the query's is another
        // column under the same name.
        let filter_members: Vec<_> = [
            &filters.dimensions_filters,
            &filters.time_dimensions_filters,
            &filters.segments,
        ]
        .into_iter()
        .flatten()
        .flat_map(|item| item.all_member_evaluators())
        .collect();

        for dim in schema
            .dimensions
            .iter()
            .chain(schema.time_dimensions.iter())
            .chain(filter_members.iter())
        {
            let query_path = query_groups.resolve_join_path_for_dimension(dim);
            let pre_aggr_path = pre_aggr_groups.resolve_join_path_for_dimension(dim);
            match (query_path, pre_aggr_path) {
                (Some(qp), Some(pp)) if qp != pp => return Ok(false),
                _ => {}
            }
        }

        for measure in measures.iter() {
            let query_path = query_groups.resolve_join_path_for_measure(measure);
            let pre_aggr_path = pre_aggr_groups.resolve_join_path_for_measure(measure);
            match (query_path, pre_aggr_path) {
                (Some(qp), Some(pp)) if qp != pp => return Ok(false),
                _ => {}
            }
        }

        Ok(true)
    }

    fn try_match_measures(
        &self,
        measures: &Vec<Rc<MemberSymbol>>,
        pre_aggregation: &CompiledPreAggregation,
        only_additive: bool,
    ) -> Result<Option<HashSet<MemberId>>, CubeError> {
        let mut matcher = MeasureMatcher::new(pre_aggregation, only_additive);
        for measure in measures.iter() {
            if !matcher.try_match(measure)? {
                return Ok(None);
            }
        }
        Ok(Some(matcher.matched_measures().clone()))
    }

    fn are_masks_renderable(
        &self,
        schema: &Rc<LogicalSchema>,
        filters: &Rc<LogicalFilter>,
        all_measures: &Vec<Rc<MemberSymbol>>,
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<bool, CubeError> {
        if !self.query_tools.query_tools().has_masked_members() {
            return Ok(true);
        }
        let filter_members = filters
            .dimensions_filters
            .iter()
            .chain(filters.time_dimensions_filters.iter())
            .chain(filters.segments.iter())
            .flat_map(|item| item.all_member_evaluators())
            .collect::<Vec<_>>();
        MaskMatcher::new(self.query_tools.query_tools().clone(), pre_aggregation).try_match(
            schema
                .dimensions
                .iter()
                .chain(schema.time_dimensions.iter())
                .chain(all_measures.iter())
                .chain(filter_members.iter()),
        )
    }

    // A rollup stores a sub-query dimension computed over all rows, so it can't
    // serve one whose sub-query has to apply a filter of its own. Only the
    // dimensions a query reaches get such a filter, wherever it reaches them from.
    fn reads_filtered_sub_query_dimension(&self) -> bool {
        self.query_tools.query_tools().has_sub_query_filters()
    }

    fn match_dimensions(
        &self,
        schema: &LogicalSchema,
        filters: &LogicalFilter,
        pre_aggregation: &CompiledPreAggregation,
    ) -> Result<(MatchState, Vec<Rc<MemberSymbol>>), CubeError> {
        let mut matcher =
            DimensionMatcher::new(self.query_tools.query_tools().clone(), pre_aggregation);
        matcher.try_match(
            &schema.dimensions,
            &schema.time_dimensions,
            &filters.dimensions_filters,
            &filters.time_dimensions_filters,
            &filters.segments,
        )?;
        // A query reading no rollup column besides calc groups the rollup does
        // not store would scan it for zero columns, which Arrow rejects.
        let reads_measure = !schema.measures.is_empty() || !filters.measures_filter.is_empty();
        if !reads_measure && !matcher.projects_stored_dimension() {
            return Ok((MatchState::NotMatched, vec![]));
        }
        let Some(read_time_dimensions) = matcher.read_time_dimensions() else {
            return Ok((MatchState::NotMatched, vec![]));
        };
        Ok((matcher.result(), read_time_dimensions))
    }
}

/// Collects the subqueries the given subtree references — every node
/// contributes via `LogicalNode::referenced_inputs`.
fn collect_subquery_refs(node: &PlanNode, result: &mut HashSet<InputId>) {
    result.extend(node.referenced_inputs());
    for input in node.inputs() {
        collect_subquery_refs(&input, result);
    }
}
