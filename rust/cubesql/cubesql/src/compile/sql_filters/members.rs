//! The `/v1/sql-members` API: the members every Cube scan of a query's plan
//! reads, each scan as a REST query.

use super::report::{report_date_value, report_filter};
use crate::{
    compile::{
        engine::df::{
            scan::{CubeScanNode, MemberField},
            wrapper::{CubeScanWrappedSqlNode, CubeScanWrapperNode, WrappedSelectNode},
        },
        rewrite::rules::utils::granularity_str_to_int_order,
    },
    transport::{MetaContext, V1CubeMetaExt},
    CubeError,
};
use chrono::{DateTime, NaiveDate};
use cubeclient::models::{
    V1LoadRequestQuery, V1LoadRequestQueryFilterItem, V1LoadRequestQueryTimeDimension,
};
use datafusion::{
    logical_plan::{
        Column, ExprVisitable, ExpressionVisitor, LogicalPlan, Operator, Recursion,
    },
    physical_plan::functions::BuiltinScalarFunction,
    prelude::Expr,
    scalar::ScalarValue,
};
use std::collections::HashSet;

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
    fn plan(&mut self, plan: &LogicalPlan) -> Result<(), CubeError> {
        if let LogicalPlan::Extension(ext) = plan {
            let node = ext.node.as_any();
            if let Some(scan) = node.downcast_ref::<CubeScanNode>() {
                let mut reads = ScanReads::default();
                reads.read_request(&scan.request, self.ctx);
                self.scans.push(reads);
                return Ok(());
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
        }
        // `inputs` holds the subqueries of a `Subquery` node too
        for input in plan.inputs() {
            self.plan(input)?;
        }
        Ok(())
    }

    /// A select over an ungrouped scan reads the members its expressions name;
    /// a select over anything else reads what that reads. Joined plans and
    /// subqueries are scans of their own.
    fn select(&mut self, select: &WrappedSelectNode) -> Result<(), CubeError> {
        let from = select
            .from_with_pruned_projection(self.ctx)
            .map_err(|e| CubeError::internal(e.to_string()))?;
        match ungrouped_scan(&from) {
            Some(scan) => {
                let mut reads = ScanReads::default();
                reads.read_request(&scan.request, self.ctx);
                let resolver = ScanColumns::new(select, scan)?;
                reads.read_select(select, &resolver, self.ctx)?;
                self.scans.push(reads);
            }
            None => self.plan(&from)?,
        }
        for (join, _, _) in &select.joins {
            self.plan(join)?;
        }
        for subquery in &select.subqueries {
            self.plan(subquery)?;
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

/// Resolves the columns of a select's expressions to the members of the scan
/// it reads from. Columns of joined plans and subqueries are theirs.
struct ScanColumns<'a> {
    scan: &'a CubeScanNode,
    subqueries: HashSet<String>,
    joined: HashSet<String>,
}

impl<'a> ScanColumns<'a> {
    fn new(select: &WrappedSelectNode, scan: &'a CubeScanNode) -> Result<Self, CubeError> {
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
        Ok(Self {
            scan,
            subqueries: select.subqueries_names()?,
            joined,
        })
    }

    fn member(&self, column: &Column) -> Option<&'a str> {
        if self.subqueries.contains(&column.flat_name())
            || column
                .relation
                .as_ref()
                .is_some_and(|relation| self.joined.contains(relation))
        {
            return None;
        }
        let (_, member) = self
            .scan
            .schema
            .fields()
            .iter()
            .zip(self.scan.member_fields.iter())
            .find(|(field, _)| {
                field.name() == &column.name
                    && column
                        .relation
                        .as_ref()
                        .map_or(true, |relation| Some(relation) == field.qualifier())
            })?;
        match member {
            MemberField::Member(member) => Some(member.member.as_str()),
            MemberField::Literal(_) => None,
        }
    }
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

    /// The members a select's expressions name, the granularities its
    /// `DATE_TRUNC`s give them, and its conditions as filters.
    fn read_select(
        &mut self,
        select: &WrappedSelectNode,
        columns: &ScanColumns,
        ctx: &MetaContext,
    ) -> Result<(), CubeError> {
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
        for expr in expressions {
            for (member, granularity) in members_of(expr, columns)? {
                self.read(&member, granularity.as_deref(), ctx);
            }
        }
        for condition in select.filter_expr.iter().chain(select.having_expr.iter()) {
            let mut conjuncts = Vec::new();
            split_conjunction(condition, &mut conjuncts);
            for conjunct in conjuncts {
                // A segment applies by being read
                if column_of(conjunct)
                    .and_then(|column| columns.member(column))
                    .is_some_and(|member| find_segment(member, ctx).is_some())
                {
                    continue;
                }
                match condition_filter(conjunct, columns, ctx) {
                    Some(filter) => self.filter(filter),
                    None => {
                        for (member, _) in members_of(conjunct, columns)? {
                            if find_segment(&member, ctx).is_none() {
                                self.filter(
                                    V1LoadRequestQueryFilterItem {
                                        member: Some(canonical_name(&member, ctx)),
                                        ..Default::default()
                                });
                            }
                        }
                    }
                }
            }
        }
        Ok(())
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

/// The scan members an expression reads, each with the granularity a
/// `DATE_TRUNC` around it gives it.
fn members_of(
    expr: &Expr,
    columns: &ScanColumns,
) -> Result<Vec<(String, Option<String>)>, CubeError> {
    struct Visitor<'v, 'a> {
        columns: &'v ScanColumns<'a>,
        members: Vec<(String, Option<String>)>,
    }

    impl ExpressionVisitor for Visitor<'_, '_> {
        fn pre_visit(mut self, expr: &Expr) -> datafusion::error::Result<Recursion<Self>> {
            if let Some((column, granularity)) = date_trunc(expr) {
                if let Some(member) = self.columns.member(column) {
                    self.members.push((member.to_string(), Some(granularity)));
                    return Ok(Recursion::Stop(self));
                }
            }
            if let Expr::Column(column) = expr {
                if let Some(member) = self.columns.member(column) {
                    self.members.push((member.to_string(), None));
                }
            }
            Ok(Recursion::Continue(self))
        }
    }

    let visitor = expr
        .accept(Visitor {
            columns,
            members: Vec::new(),
        })
        .map_err(|e| CubeError::internal(e.to_string()))?;
    Ok(visitor.members)
}

/// `DATE_TRUNC('<granularity>', <column>)`, for a granularity Cube knows.
fn date_trunc(expr: &Expr) -> Option<(&Column, String)> {
    let Expr::ScalarFunction {
        fun: BuiltinScalarFunction::DateTrunc,
        args,
    } = expr
    else {
        return None;
    };
    let [Expr::Literal(ScalarValue::Utf8(Some(granularity))), Expr::Column(column)] = &args[..]
    else {
        return None;
    };
    let granularity = granularity.to_ascii_lowercase();
    granularity_str_to_int_order(&granularity, Some(false))?;
    Some((column, granularity))
}

fn split_conjunction<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
    match expr {
        Expr::BinaryExpr {
            left,
            op: Operator::And,
            right,
        } => {
            split_conjunction(left, out);
            split_conjunction(right, out);
        }
        Expr::Alias(inner, _) => split_conjunction(inner, out),
        other => out.push(other),
    }
}

fn split_disjunction<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
    match expr {
        Expr::BinaryExpr {
            left,
            op: Operator::Or,
            right,
        } => {
            split_disjunction(left, out);
            split_disjunction(right, out);
        }
        other => out.push(other),
    }
}

/// The column an operand stands on, through casts and the aggregate a measure
/// is read with.
fn column_of(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } | Expr::Alias(expr, _) => {
            column_of(expr)
        }
        Expr::AggregateFunction { args, .. } | Expr::AggregateUDF { args, .. } => match &args[..]
        {
            [arg] => column_of(arg),
            _ => None,
        },
        _ => None,
    }
}

/// A literal operand as a filter value, through casts.
fn literal_value(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } => literal_value(expr),
        Expr::Literal(value) => scalar_value(value),
        Expr::Negative(expr) => literal_value(expr).map(|value| format!("-{}", value)),
        _ => None,
    }
}

fn scalar_value(value: &ScalarValue) -> Option<String> {
    let value = match value {
        ScalarValue::Utf8(Some(value)) | ScalarValue::LargeUtf8(Some(value)) => value.clone(),
        ScalarValue::Boolean(Some(value)) => value.to_string(),
        ScalarValue::Int8(Some(value)) => value.to_string(),
        ScalarValue::Int16(Some(value)) => value.to_string(),
        ScalarValue::Int32(Some(value)) => value.to_string(),
        ScalarValue::Int64(Some(value)) => value.to_string(),
        ScalarValue::UInt8(Some(value)) => value.to_string(),
        ScalarValue::UInt16(Some(value)) => value.to_string(),
        ScalarValue::UInt32(Some(value)) => value.to_string(),
        ScalarValue::UInt64(Some(value)) => value.to_string(),
        ScalarValue::Float32(Some(value)) => value.to_string(),
        ScalarValue::Float64(Some(value)) => value.to_string(),
        ScalarValue::Date32(Some(days)) => NaiveDate::from_num_days_from_ce_opt(days + 719_163)?
            .format("%Y-%m-%d")
            .to_string(),
        ScalarValue::TimestampNanosecond(Some(nanos), _) => DateTime::from_timestamp_nanos(*nanos)
            .naive_utc()
            .format("%Y-%m-%dT%H:%M:%S%.3f")
            .to_string(),
        _ => return None,
    };
    Some(value)
}

/// A condition on one member that a Cube filter states: a comparison, `IN`,
/// `IS NULL`, `LIKE` or `BETWEEN`, or an `OR` of them. Anything else is not.
fn condition_filter(
    expr: &Expr,
    columns: &ScanColumns,
    ctx: &MetaContext,
) -> Option<V1LoadRequestQueryFilterItem> {
    let member = |operand: &Expr| {
        column_of(operand)
            .and_then(|column| columns.member(column))
            .map(|member| canonical_name(member, ctx))
    };
    let is_time = |member: &str| {
        ctx.find_dimension_with_name(member)
            .is_some_and(|dimension| dimension.r#type == "time")
    };
    let leaf = |member: String, operator: &str, values: Vec<String>| {
        let values = if is_time(&member) {
            values
                .iter()
                .map(|value| report_date_value(value, false))
                .collect()
        } else {
            values
        };
        Some(V1LoadRequestQueryFilterItem {
            member: Some(member),
            operator: Some(operator.to_string()),
            values: (!values.is_empty()).then_some(values),
            ..Default::default()
        })
    };
    let group = |items: Vec<&Expr>| {
        items
            .into_iter()
            .map(|item| {
                condition_filter(item, columns, ctx)
                    .and_then(|filter| serde_json::to_value(filter).ok())
            })
            .collect::<Option<Vec<_>>>()
    };

    match expr {
        Expr::BinaryExpr {
            op: Operator::Or, ..
        } => {
            let mut items = Vec::new();
            split_disjunction(expr, &mut items);
            Some(V1LoadRequestQueryFilterItem {
                or: Some(group(items)?),
                ..Default::default()
            })
        }
        Expr::BinaryExpr {
            op: Operator::And, ..
        } => {
            let mut items = Vec::new();
            split_conjunction(expr, &mut items);
            Some(V1LoadRequestQueryFilterItem {
                and: Some(group(items)?),
                ..Default::default()
            })
        }
        Expr::BinaryExpr { left, op, right } => {
            let (member, value, op) = match (member(left), literal_value(right)) {
                (Some(member), Some(value)) => (member, value, *op),
                _ => (member(right)?, literal_value(left)?, flip(*op)?),
            };
            let operator = if is_time(&member) {
                match op {
                    Operator::Eq => "equals",
                    Operator::NotEq => "notEquals",
                    Operator::Gt => "afterDate",
                    Operator::GtEq => "afterOrOnDate",
                    Operator::Lt => "beforeDate",
                    Operator::LtEq => "beforeOrOnDate",
                    _ => return None,
                }
            } else {
                match op {
                    Operator::Eq => "equals",
                    Operator::NotEq => "notEquals",
                    Operator::Gt => "gt",
                    Operator::GtEq => "gte",
                    Operator::Lt => "lt",
                    Operator::LtEq => "lte",
                    _ => return None,
                }
            };
            leaf(member, operator, vec![value])
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let values = list.iter().map(literal_value).collect::<Option<Vec<_>>>()?;
            let operator = if *negated { "notEquals" } else { "equals" };
            leaf(member(expr)?, operator, values)
        }
        Expr::IsNull(expr) => leaf(member(expr)?, "notSet", vec![]),
        Expr::IsNotNull(expr) => leaf(member(expr)?, "set", vec![]),
        Expr::Like(like) | Expr::ILike(like) if like.escape_char.is_none() => {
            let pattern = literal_value(&like.pattern)?;
            if pattern.contains('_') {
                return None;
            }
            let (operator, value) = match (
                pattern.strip_prefix('%').and_then(|p| p.strip_suffix('%')),
                pattern.strip_prefix('%'),
                pattern.strip_suffix('%'),
            ) {
                (Some(inner), _, _) => (["contains", "notContains"], inner),
                (None, Some(inner), None) => (["endsWith", "notEndsWith"], inner),
                (None, None, Some(inner)) => (["startsWith", "notStartsWith"], inner),
                (None, None, None) => (["equals", "notEquals"], pattern.as_str()),
                _ => return None,
            };
            if value.contains('%') {
                return None;
            }
            let operator = operator[usize::from(like.negated)];
            leaf(member(&like.expr)?, operator, vec![value.to_string()])
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let member = member(expr)?;
            let (low, high) = (literal_value(low)?, literal_value(high)?);
            if is_time(&member) {
                let operator = if *negated {
                    "notInDateRange"
                } else {
                    "inDateRange"
                };
                leaf(member, operator, vec![low, high])
            } else if *negated {
                None
            } else {
                let bound = |operator: &str, value: String| {
                    serde_json::to_value(leaf(member.clone(), operator, vec![value])?).ok()
                };
                Some(V1LoadRequestQueryFilterItem {
                    and: Some(vec![bound("gte", low)?, bound("lte", high)?]),
                    ..Default::default()
                })
            }
        }
        _ => None,
    }
}

/// The operator with its operands swapped.
fn flip(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Eq | Operator::NotEq => op,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        _ => return None,
    })
}
