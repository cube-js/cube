//! The `/v1/sql-members` API: the members every Cube scan of a query's plan
//! reads, each scan as a REST query.

mod columns;
mod conditions;

use self::{
    columns::{
        column_of, extend_outputs, join_outputs, members_of, outputs_of, scan_columns,
        ColumnMembers, Outputs,
    },
    conditions::{condition_filter, split_conjunction},
};
use super::report::report_filter;
use crate::{
    compile::{
        engine::df::{
            scan::CubeScanNode,
            wrapper::{CubeScanWrappedSqlNode, CubeScanWrapperNode, WrappedSelectNode},
        },
        rewrite::{extract_exprlist_from_groupping_set, WrappedSelectType},
    },
    transport::{MetaContext, V1CubeMetaExt},
    CubeError,
};
use cubeclient::models::{
    V1LoadRequestQuery, V1LoadRequestQueryFilterItem, V1LoadRequestQueryTimeDimension,
};
use datafusion::logical_plan::{Expr, LogicalPlan};
use std::{collections::HashSet, iter};

/// The members every Cube scan of a plan reads, in plan order: CTEs, joins,
/// unions and subqueries included, with SQL pushdown and without.
pub fn extract_members_from_plan(
    plan: &LogicalPlan,
    ctx: &MetaContext,
) -> Result<Vec<V1LoadRequestQuery>, CubeError> {
    let mut walk = MembersWalk {
        ctx,
        scans: Vec::new(),
    };
    walk.plan(plan)?;
    Ok(walk.scans.into_iter().map(ScanReads::into_query).collect())
}

struct MembersWalk<'ctx> {
    ctx: &'ctx MetaContext,
    scans: Vec<ScanReads>,
}

impl MembersWalk<'_> {
    fn plan(&mut self, plan: &LogicalPlan) -> Result<Outputs, CubeError> {
        match plan {
            LogicalPlan::Extension(ext) => {
                let node = ext.node.as_any();
                if let Some(scan) = node.downcast_ref::<CubeScanNode>() {
                    let mut reads = ScanReads::default();
                    reads.read_request(&scan.request, self.ctx);
                    self.scans.push(reads);
                    return Ok(Some(scan_columns(scan, self.scans.len() - 1)));
                }
                if let Some(wrapper) = node.downcast_ref::<CubeScanWrapperNode>() {
                    return self.plan(&wrapper.wrapped_plan);
                }
                if let Some(wrapper) = node.downcast_ref::<CubeScanWrappedSqlNode>() {
                    return self.plan(&wrapper.wrapped_plan);
                }
                if let Some(select) = node.downcast_ref::<WrappedSelectNode>() {
                    return self.select(select);
                }
                self.inputs(plan)
            }
            // What the engine computes over the scans, without SQL pushdown or
            // above what was pushed down, adds granularities and conditions
            LogicalPlan::Projection(projection) => {
                let input = self.plan(&projection.input)?;
                let columns = ColumnMembers::new(&input, HashSet::new(), HashSet::new());
                self.read_expressions(projection.expr.iter(), &columns, false)?;
                Ok(outputs_of(&projection.schema, &projection.expr, &columns))
            }
            LogicalPlan::Filter(filter) => {
                let input = self.plan(&filter.input)?;
                let columns = ColumnMembers::new(&input, HashSet::new(), HashSet::new());
                self.read_expressions(iter::once(&filter.predicate), &columns, false)?;
                self.read_conditions(iter::once(&filter.predicate), &columns)?;
                Ok(input)
            }
            LogicalPlan::Aggregate(aggregate) => {
                let input = self.plan(&aggregate.input)?;
                let columns = ColumnMembers::new(&input, HashSet::new(), HashSet::new());
                let expressions = extract_exprlist_from_groupping_set(&aggregate.group_expr)
                    .into_iter()
                    .chain(aggregate.aggr_expr.iter().cloned())
                    .collect::<Vec<_>>();
                self.read_expressions(expressions.iter(), &columns, false)?;
                Ok(outputs_of(&aggregate.schema, &expressions, &columns))
            }
            LogicalPlan::Window(window) => {
                let input = self.plan(&window.input)?;
                let columns = ColumnMembers::new(&input, HashSet::new(), HashSet::new());
                self.read_expressions(window.window_expr.iter(), &columns, false)?;
                Ok(extend_outputs(input, &window.schema))
            }
            LogicalPlan::Sort(sort) => {
                let input = self.plan(&sort.input)?;
                let columns = ColumnMembers::new(&input, HashSet::new(), HashSet::new());
                self.read_expressions(sort.expr.iter(), &columns, false)?;
                Ok(input)
            }
            LogicalPlan::Limit(limit) => self.plan(&limit.input),
            LogicalPlan::Distinct(distinct) => self.plan(&distinct.input),
            LogicalPlan::Join(join) => {
                let left = self.plan(&join.left)?;
                let right = self.plan(&join.right)?;
                Ok(join_outputs(left, right, &join.schema))
            }
            LogicalPlan::CrossJoin(join) => {
                let left = self.plan(&join.left)?;
                let right = self.plan(&join.right)?;
                Ok(join_outputs(left, right, &join.schema))
            }
            LogicalPlan::Subquery(subquery) => {
                let input = self.plan(&subquery.input)?;
                for plan in &subquery.subqueries {
                    self.plan(plan)?;
                }
                Ok(extend_outputs(input, &subquery.schema))
            }
            _ => self.inputs(plan),
        }
    }

    /// Walks the inputs of a plan whose columns aren't followed.
    fn inputs(&mut self, plan: &LogicalPlan) -> Result<Outputs, CubeError> {
        for input in plan.inputs() {
            self.plan(input)?;
        }
        Ok(None)
    }

    /// A select over an ungrouped scan reads the members its expressions
    /// stand on; a select over anything else adds granularities and
    /// conditions to what that reads. Joined plans and subqueries are scans
    /// of their own.
    fn select(&mut self, select: &WrappedSelectNode) -> Result<Outputs, CubeError> {
        let from = select
            .from_with_pruned_projection(self.ctx)
            .map_err(|e| CubeError::internal(e.to_string()))?;
        let (from_outputs, direct) = match ungrouped_scan(&from) {
            // The members of an ungrouped scan are read only as the select
            // over it uses them
            Some(scan) => {
                let mut reads = ScanReads::default();
                reads.read_request(&scan.request, self.ctx);
                self.scans.push(reads);
                (Some(scan_columns(scan, self.scans.len() - 1)), true)
            }
            None => (self.plan(&from)?, false),
        };
        for (join, _, _) in &select.joins {
            self.plan(join)?;
        }
        for subquery in &select.subqueries {
            self.plan(subquery)?;
        }

        let joined = select
            .joins
            .iter()
            .filter_map(|(plan, _, _)| {
                plan.schema()
                    .fields()
                    .iter()
                    .find_map(|field| field.qualifier().cloned())
            })
            .collect();
        let columns = ColumnMembers::new(&from_outputs, select.subqueries_names()?, joined);
        let expressions = select
            .projection_expr
            .iter()
            .chain(select.group_expr.iter())
            .chain(select.aggr_expr.iter())
            .chain(select.window_expr.iter())
            .chain(select.filter_expr.iter())
            .chain(select.having_expr.iter())
            .chain(select.order_expr.iter())
            .chain(select.joins.iter().map(|(_, condition, _)| condition));
        self.read_expressions(expressions, &columns, direct)?;
        self.read_conditions(
            select.filter_expr.iter().chain(select.having_expr.iter()),
            &columns,
        )?;

        let expressions = match select.select_type {
            WrappedSelectType::Projection => select
                .projection_expr
                .iter()
                .chain(select.window_expr.iter())
                .cloned()
                .collect::<Vec<_>>(),
            WrappedSelectType::Aggregate => extract_exprlist_from_groupping_set(&select.group_expr)
                .into_iter()
                .chain(select.aggr_expr.iter().cloned())
                .collect(),
        };
        Ok(outputs_of(&select.schema, &expressions, &columns))
    }

    /// The members expressions stand on, with the granularity a `DATE_TRUNC`
    /// gives them. Over another plan rather than the scan itself, only the
    /// granularities are new: the plan under reads the members.
    fn read_expressions<'e>(
        &mut self,
        expressions: impl Iterator<Item = &'e Expr>,
        columns: &ColumnMembers,
        direct: bool,
    ) -> Result<(), CubeError> {
        for expr in expressions {
            for (member, granularity) in members_of(expr, columns)? {
                if direct || granularity.is_some() {
                    self.scans[member.scan].read(&member.member, granularity.as_deref(), self.ctx);
                }
            }
        }
        Ok(())
    }

    /// Conditions as filters on the scan of their members. A segment applies
    /// by being read; a condition no filter states names its members alone.
    fn read_conditions<'e>(
        &mut self,
        conditions: impl Iterator<Item = &'e Expr>,
        columns: &ColumnMembers,
    ) -> Result<(), CubeError> {
        let ctx = self.ctx;
        for condition in conditions {
            let mut conjuncts = Vec::new();
            split_conjunction(condition, &mut conjuncts);
            for conjunct in conjuncts {
                if column_of(conjunct)
                    .and_then(|column| columns.member(column))
                    .is_some_and(|member| find_segment(&member.member, ctx).is_some())
                {
                    continue;
                }
                if let Some((scan, filter)) = condition_filter(conjunct, columns, ctx) {
                    self.scans[scan].filter(filter);
                    continue;
                }
                for (member, _) in members_of(conjunct, columns)? {
                    if find_segment(&member.member, ctx).is_none() {
                        self.scans[member.scan].filter(V1LoadRequestQueryFilterItem {
                            member: Some(canonical_name(&member.member, ctx)),
                            ..Default::default()
                        });
                    }
                }
            }
        }
        Ok(())
    }
}

/// The ungrouped scan a select reads from, through any wrappers around it.
fn ungrouped_scan(plan: &LogicalPlan) -> Option<&CubeScanNode> {
    let LogicalPlan::Extension(ext) = plan else {
        return None;
    };
    let node = ext.node.as_any();
    if let Some(wrapper) = node.downcast_ref::<CubeScanWrapperNode>() {
        return ungrouped_scan(&wrapper.wrapped_plan);
    }
    node.downcast_ref::<CubeScanNode>()
        .filter(|scan| scan.request.ungrouped == Some(true))
}

/// What one scan reads, as the parts of a REST query.
#[derive(Default)]
struct ScanReads {
    measures: Vec<String>,
    dimensions: Vec<String>,
    time_dimensions: Vec<V1LoadRequestQueryTimeDimension>,
    segments: Vec<String>,
    filters: Vec<V1LoadRequestQueryFilterItem>,
}

fn push_unique(list: &mut Vec<String>, value: &str) {
    if !list.iter().any(|item| item == value) {
        list.push(value.to_string());
    }
}

impl ScanReads {
    /// Records a member under its kind in the model; a time dimension with
    /// the granularity it is truncated to, if any.
    fn read(&mut self, member: &str, granularity: Option<&str>, ctx: &MetaContext) {
        if let Some(measure) = ctx.find_measure_with_name(member) {
            push_unique(&mut self.measures, &measure.name);
        } else if let Some(dimension) = ctx.find_dimension_with_name(member) {
            if dimension.r#type == "time" {
                self.read_time_dimension(V1LoadRequestQueryTimeDimension {
                    dimension: dimension.name.clone(),
                    granularity: granularity.map(|g| g.to_string()),
                    date_range: None,
                });
            } else {
                push_unique(&mut self.dimensions, &dimension.name);
            }
        } else if let Some(segment) = find_segment(member, ctx) {
            push_unique(&mut self.segments, &segment);
        }
    }

    /// One entry per time dimension and granularity; a date range joins the
    /// entry it belongs to.
    fn read_time_dimension(&mut self, time_dimension: V1LoadRequestQueryTimeDimension) {
        let existing = self.time_dimensions.iter_mut().find(|entry| {
            entry.dimension == time_dimension.dimension
                && entry.granularity == time_dimension.granularity
        });
        match existing {
            Some(entry) => {
                if entry.date_range.is_none() {
                    entry.date_range = time_dimension.date_range;
                }
            }
            None => self.time_dimensions.push(time_dimension),
        }
    }

    fn read_request(&mut self, request: &V1LoadRequestQuery, ctx: &MetaContext) {
        for member in request
            .measures
            .iter()
            .chain(request.dimensions.iter())
            .chain(request.segments.iter())
            .flatten()
        {
            self.read(member, None, ctx);
        }
        for time_dimension in request.time_dimensions.iter().flatten() {
            self.read_time_dimension(time_dimension.clone());
        }
        for filter in request.filters.iter().flatten() {
            self.filter(report_filter(filter.clone(), ctx));
        }
    }

    fn filter(&mut self, filter: V1LoadRequestQueryFilterItem) {
        if !self.filters.contains(&filter) {
            self.filters.push(filter);
        }
    }

    fn into_query(self) -> V1LoadRequestQuery {
        V1LoadRequestQuery {
            measures: Some(self.measures),
            dimensions: Some(self.dimensions),
            time_dimensions: Some(self.time_dimensions),
            segments: Some(self.segments),
            filters: Some(self.filters),
            ..V1LoadRequestQuery::new()
        }
    }
}

fn find_segment(member: &str, ctx: &MetaContext) -> Option<String> {
    let (cube, name) = member.split_once('.')?;
    ctx.find_cube_with_name(cube)?
        .lookup_segment(name)
        .map(|segment| segment.name.clone())
}

/// A member as the model spells it.
fn canonical_name(member: &str, ctx: &MetaContext) -> String {
    ctx.find_measure_with_name(member)
        .map(|measure| measure.name.clone())
        .or_else(|| {
            ctx.find_dimension_with_name(member)
                .map(|dimension| dimension.name.clone())
        })
        .or_else(|| find_segment(member, ctx))
        .unwrap_or_else(|| member.to_string())
}
