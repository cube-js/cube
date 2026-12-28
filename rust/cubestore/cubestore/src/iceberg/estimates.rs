//! Estimates of how many rows the steps of a plan return. Joins are ordered and their sides are
//! picked by them. DataFusion's own ones take a condition on text for a fifth of the rows, and the
//! columns of a composite key for independent of each other.

use crate::iceberg::cube_store::CubeStoreScanExec;
use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::spilling_aggregate::SpillingAggregateExec;
use crate::iceberg::spilling_sort::SpillingSortExec;
use crate::iceberg::step_wrapper::WrappedStep;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, JoinSide, JoinType, ScalarValue, Statistics};
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{split_conjunction, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::operator_statistics::{
    ndv_after_selectivity, AggregateStatisticsProvider, DefaultStatisticsProvider,
    ExtendedStatistics, ProjectionStatisticsProvider, StatisticsProvider, StatisticsRegistry,
    StatisticsResult,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// The part of rows that a condition keeps about which nothing is known. DataFusion's default.
const UNKNOWN_CONDITION: f64 = 0.2;
/// The same for a comparison with `<` or `>`.
const UNKNOWN_COMPARISON: f64 = 1.0 / 3.0;
/// The least that is taken to be left where a condition or a join is not met. Nobody would ask for
/// it if it was nothing.
const LEAST_REST: f64 = 0.1;
/// Bytes of a value whose type doesn't tell its size.
const ASSUMED_WIDTH: usize = 32;

pub fn statistics_registry() -> StatisticsRegistry {
    let mut registry = StatisticsRegistry::default_with_builtin_providers();
    registry.register(Arc::new(Estimates));
    registry
}

/// Rows of the largest table below a step, before any filter.
#[derive(Debug, Clone, Copy)]
struct TableRows {
    rows: f64,
    /// Whether the step returns the rows of a scan as they are.
    is_scan: bool,
}

/// The result of a `GROUP BY`, or a part of its groups that a condition on them kept.
#[derive(Debug, Clone)]
struct Groups {
    /// The columns that it is grouped by.
    columns: Vec<usize>,
    kept: f64,
}

impl Groups {
    /// The same groups in a step that returns other columns. `position` tells where it returns one.
    fn moved(&self, position: impl Fn(usize) -> Option<usize>) -> Option<Self> {
        let columns = self.columns.iter().map(|column| position(*column));
        Some(Self {
            columns: columns.collect::<Option<_>>()?,
            kept: self.kept,
        })
    }
}

/// The most of the rows of another table that can match by the columns `keys`. If each key is
/// there once, a condition that keeps a part of the rows keeps this part of the keys, no matter
/// how many keys there are.
pub fn kept_keys(statistics: &ExtendedStatistics, keys: &[Option<usize>]) -> f64 {
    let groups = statistics.get_extension::<Groups>();
    let is_key = |column: &usize| keys.contains(&Some(*column));
    let groups = groups.filter(|groups| groups.columns.iter().all(is_key));
    groups.map_or(1.0, |groups| groups.kept)
}

/// How many different values the join's `keys` have on a side with all results of a `GROUP BY` that
/// has them among its columns. `None` for other sides, or if it isn't known.
pub fn grouped_keys(statistics: &ExtendedStatistics, keys: &[Option<usize>]) -> Option<f64> {
    let groups = statistics.get_extension::<Groups>()?;
    let is_column = |key: &Option<usize>| key.is_some_and(|key| groups.columns.contains(&key));
    if groups.kept != 1.0 || !keys.iter().all(is_column) {
        return None;
    }
    let rows = rows(statistics.base())?;
    let is_key = |column: &usize| keys.contains(&Some(*column));
    if groups.columns.iter().all(is_key) {
        return Some(rows);
    }
    let columns = &statistics.base().column_statistics;
    Some(distinct_rows(columns, keys)?.min(rows))
}

/// The most different values that `keys` can have together, if it's known for each of them.
pub fn distinct_rows(columns: &[ColumnStatistics], keys: &[Option<usize>]) -> Option<f64> {
    let counts = keys.iter().map(|key| distinct(columns.get((*key)?)?));
    counts.product()
}

pub fn table_rows(statistics: &ExtendedStatistics) -> Option<f64> {
    let rows = rows(statistics.base())?;
    let table = statistics.get_extension::<TableRows>();
    Some(table.map_or(rows, |table| table.rows.max(rows)))
}

pub fn rows(statistics: &Statistics) -> Option<f64> {
    statistics.num_rows.get_value().map(|rows| *rows as f64)
}

pub fn distinct(column: &ColumnStatistics) -> Option<f64> {
    let count = column.distinct_count.get_value()?;
    Some((*count).max(1) as f64)
}

/// Bytes of a value of a column.
pub fn width(column: &ColumnStatistics, data_type: &DataType, rows: f64) -> f64 {
    match column.byte_size.get_value() {
        Some(size) if rows >= 1.0 => *size as f64 / rows,
        _ => data_type.primitive_width().unwrap_or(ASSUMED_WIDTH) as f64,
    }
}

/// The part of rows for which something isn't true.
fn rest(part: f64) -> f64 {
    (1.0 - part).max(LEAST_REST)
}

fn inexact(value: f64) -> Precision<usize> {
    Precision::Inexact(value.round() as usize)
}

#[derive(Debug)]
struct Estimates;

impl StatisticsProvider for Estimates {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        inputs: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let estimated = if let Some(scan) = plan.downcast_ref::<CubeStoreScanExec>() {
            let table = TableRows {
                rows: scan.scan().rows() as f64,
                is_scan: true,
            };
            let scan = DefaultStatisticsProvider.compute_statistics(plan, inputs)?;
            return Ok(with_extension(scan, Some(table)));
        } else if let Some((_, splits)) = iceberg_scan(plan) {
            let scan = DefaultStatisticsProvider.compute_statistics(plan, inputs)?;
            let table = splits.table_rows().map(|n| TableRows {
                rows: n as f64,
                is_scan: true,
            });
            return Ok(with_extension(scan, table));
        } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let projected = ProjectionStatisticsProvider.compute_statistics(plan, inputs)?;
            let table = inputs.first().and_then(|i| i.get_extension::<TableRows>());
            let groups = inputs.first().and_then(|i| i.get_extension::<Groups>());
            let groups = groups.and_then(|groups| {
                groups.moved(|column| {
                    let mut returned = projection.expr().iter();
                    returned.position(|e| column_index(&e.expr) == Some(column))
                })
            });
            let projected = with_extension(projected, table.copied());
            return Ok(with_extension(projected, groups));
        } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
            let grouping = aggregate.group_expr();
            if *aggregate.mode() == AggregateMode::Partial || !grouping.is_single() {
                return Ok(StatisticsResult::Delegate);
            }
            let grouped = AggregateStatisticsProvider.compute_statistics(plan, inputs)?;
            let grouped = match grouped {
                StatisticsResult::Delegate => {
                    DefaultStatisticsProvider.compute_statistics(plan, inputs)?
                }
                computed => computed,
            };
            let groups = Groups {
                columns: (0..grouping.expr().len()).collect(),
                kept: 1.0,
            };
            return Ok(with_extension(grouped, Some(groups)));
        } else if let (true, [input]) = (
            plan.is::<SpillingAggregateExec>() || plan.is::<SpillingSortExec>(),
            inputs,
        ) {
            Some(input.clone())
        } else if let (Some(filter), [input]) = (plan.downcast_ref::<FilterExec>(), inputs) {
            filtered(filter, input)
        } else if let (Some(join), [left, right]) = (plan.downcast_ref::<HashJoinExec>(), inputs) {
            joined(join, left, right)
        } else {
            None
        };
        Ok(estimated.map_or(StatisticsResult::Delegate, StatisticsResult::Computed))
    }
}

fn with_extension<T: Send + Sync + 'static>(
    result: StatisticsResult,
    extension: Option<T>,
) -> StatisticsResult {
    match (result, extension) {
        (StatisticsResult::Computed(mut statistics), Some(extension)) => {
            statistics.set_extension(extension);
            StatisticsResult::Computed(statistics)
        }
        (result, _) => result,
    }
}

fn filtered(filter: &FilterExec, input: &ExtendedStatistics) -> Option<ExtendedStatistics> {
    let input_rows = rows(input.base())?;
    // The scan may have skipped files by the same conditions, and statistics of columns are of the
    // whole table.
    let table = input.get_extension::<TableRows>().filter(|t| t.is_scan);
    let all_rows = table.map_or(input_rows, |table| table.rows.max(input_rows));
    let columns = &input.base().column_statistics;
    let kept = Kept::by(filter.predicate(), columns, Some(input_rows));
    let num_rows = (all_rows * kept.rows).min(input_rows);
    let mut statistics = scale(input.base(), num_rows);
    for (index, part) in kept.values {
        if let Some(count) = columns.get(index).and_then(distinct) {
            let count = (count * part).clamp(1.0, num_rows.max(1.0));
            statistics.column_statistics[index].distinct_count = inexact(count);
        }
    }
    let statistics = statistics.project(filter.projection().as_ref());
    let mut statistics = ExtendedStatistics::new(statistics);
    statistics.set_extension(TableRows {
        rows: table_rows(input)?,
        is_scan: false,
    });
    let groups = input.get_extension::<Groups>().and_then(|groups| {
        groups.moved(|column| match filter.projection().as_ref() {
            Some(returned) => returned.iter().position(|c| *c == column),
            None => Some(column),
        })
    });
    if let Some(groups) = groups {
        statistics.set_extension(Groups {
            kept: groups.kept * kept.rows,
            ..groups
        });
    }
    Some(statistics)
}

/// Statistics of some of the rows, or of rows that are there several times.
fn scale(statistics: &Statistics, new_rows: f64) -> Statistics {
    let mut scaled = statistics.clone().to_inexact();
    let old_rows = rows(statistics).unwrap_or(0.0);
    let part = if old_rows > 0.0 {
        new_rows / old_rows
    } else {
        0.0
    };
    let scale = |size: Precision<usize>| match size.get_value() {
        Some(size) => inexact(*size as f64 * part),
        None => Precision::Absent,
    };
    scaled.num_rows = inexact(new_rows);
    scaled.total_byte_size = scale(statistics.total_byte_size);
    for column in &mut scaled.column_statistics {
        column.byte_size = scale(column.byte_size);
        column.null_count = scale(column.null_count);
        column.sum_value = Precision::Absent;
        if let Some(count) = column.distinct_count.get_value() {
            let count = ndv_after_selectivity(*count, old_rows as usize, part);
            // A scan has the count of its table, which can have more rows.
            column.distinct_count = inexact((count as f64).min(new_rows.max(1.0)));
        }
    }
    scaled
}

fn joined(
    join: &HashJoinExec,
    left: &ExtendedStatistics,
    right: &ExtendedStatistics,
) -> Option<ExtendedStatistics> {
    let (left_rows, right_rows) = (rows(left.base())?, rows(right.base())?);
    let (left_table, right_table) = (table_rows(left)?, table_rows(right)?);
    let (left_columns, right_columns) = (
        &left.base().column_statistics,
        &right.base().column_statistics,
    );
    let index = |key: &Arc<dyn PhysicalExpr>| key.downcast_ref::<Column>().map(|c| c.index());
    let keys = join.on().iter().map(|(l, r)| (index(l), index(r)));
    let keys = keys.collect::<Vec<_>>();
    let count = |columns: &[ColumnStatistics], index: Option<usize>| distinct(columns.get(index?)?);
    let counts = keys
        .iter()
        .map(|(l, r)| (count(left_columns, *l), count(right_columns, *r)))
        .collect::<Vec<_>>();
    let different = distinct_keys(&counts, (left_table, right_table), (left_rows, right_rows));
    let filter = join.filter().map_or(1.0, |filter| {
        let columns = filter.column_indices().iter().map(|column| {
            let columns = match column.side {
                JoinSide::Left => left_columns,
                _ => right_columns,
            };
            columns.get(column.index).cloned().unwrap_or_default()
        });
        join_filter_part(filter, &columns.collect::<Vec<_>>())
    });
    let inner = left_rows * right_rows / different * filter;
    let (left_keys, right_keys) = keys.iter().copied().unzip::<_, _, Vec<_>, Vec<_>>();
    let left_counts = counts.iter().copied();
    let right_counts = counts.iter().map(|(l, r)| (*r, *l));
    let left_kept = kept_keys(right, &right_keys);
    let right_kept = kept_keys(left, &left_keys);
    let num_rows = match join.join_type() {
        JoinType::Inner => inner,
        JoinType::Left => inner.max(left_rows),
        JoinType::Right => inner.max(right_rows),
        JoinType::Full => inner.max(left_rows + right_rows - inner),
        JoinType::LeftSemi => left_rows * matched_part(left_counts).min(left_kept) * filter,
        JoinType::RightSemi => right_rows * matched_part(right_counts).min(right_kept) * filter,
        JoinType::LeftAnti => left_rows * unmatched_part(left_counts, left_kept, filter),
        JoinType::RightAnti => right_rows * unmatched_part(right_counts, right_kept, filter),
        JoinType::LeftMark | JoinType::RightMark => return None,
    };
    let (with_left, with_right) = match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti => (true, false),
        JoinType::RightSemi | JoinType::RightAnti => (false, true),
        _ => (true, true),
    };
    let mut left_columns = scale(left.base(), num_rows).column_statistics;
    let mut right_columns = scale(right.base(), num_rows).column_statistics;
    if *join.join_type() == JoinType::Inner {
        // Only values that both sides have are left.
        for (l, r) in &keys {
            let left = l.and_then(|l| left_columns.get_mut(l));
            let right = r.and_then(|r| right_columns.get_mut(r));
            if let Some((left, right)) = left.zip(right) {
                let counts = [distinct(left), distinct(right)].into_iter().flatten();
                if let Some(count) = counts.reduce(f64::min) {
                    left.distinct_count = inexact(count);
                    right.distinct_count = inexact(count);
                }
            }
        }
    }
    let unmatched = (num_rows - inner).max(num_rows * LEAST_REST);
    let add_nulls = |columns: &mut Vec<ColumnStatistics>| {
        for column in columns {
            let nulls = column.null_count.get_value().copied().unwrap_or(0) as f64;
            column.null_count = inexact((nulls + unmatched).min(num_rows));
        }
    };
    if matches!(join.join_type(), JoinType::Right | JoinType::Full) {
        add_nulls(&mut left_columns);
    }
    if matches!(join.join_type(), JoinType::Left | JoinType::Full) {
        add_nulls(&mut right_columns);
    }
    let mut columns = Vec::new();
    if with_left {
        columns.extend(left_columns);
    }
    if with_right {
        columns.extend(right_columns);
    }
    let statistics = Statistics {
        num_rows: inexact(num_rows),
        total_byte_size: Precision::Absent,
        column_statistics: columns,
    };
    let mut statistics = statistics.project(join.projection.as_ref());
    let schema = join.schema();
    let size = schema
        .fields()
        .iter()
        .zip(&statistics.column_statistics)
        .map(|(field, column)| width(column, field.data_type(), num_rows) * num_rows)
        .sum::<f64>();
    statistics.total_byte_size = inexact(size);
    let mut statistics = ExtendedStatistics::new(statistics);
    statistics.set_extension(TableRows {
        rows: left_table.max(right_table),
        is_scan: false,
    });
    Some(statistics)
}

/// How many different keys the side of a join has that has more of them, which is how many pairs of
/// rows there are for one that matches. `counts` has the distinct values of each column of the key
/// on both sides. The values of the other side are taken for a part of them.
pub fn distinct_keys(
    counts: &[(Option<f64>, Option<f64>)],
    table_rows: (f64, f64),
    rows: (f64, f64),
) -> f64 {
    let largest = counts.iter().map(|(left, right)| match (left, right) {
        (Some(left), Some(right)) => left.max(*right),
        (Some(count), None) | (None, Some(count)) => *count,
        // The key most likely identifies the rows of the smaller table.
        (None, None) => table_rows.0.min(table_rows.1).max(1.0),
    });
    let all_pairs = largest.clone().product::<f64>();
    if counts.len() < 2 {
        return all_pairs;
    }
    // Not each value of one column comes with each one of another. A side has no more keys than it
    // has rows, and the keys of the side with less rows are most likely unique.
    let largest = largest.fold(1.0, f64::max);
    all_pairs.min(rows.0.min(rows.1).max(largest))
}

/// The part of a side's rows that have a match, if the other side's keys are among its own.
/// `counts` has the distinct values of each column of the key, first those of the side itself.
pub fn matched_part(counts: impl Iterator<Item = (Option<f64>, Option<f64>)>) -> f64 {
    let parts = counts.filter_map(|(own, other)| Some((other? / own?).min(1.0)));
    parts.fold(1.0, f64::min)
}

/// The part of a side's rows that have no match, or 1 if the statistics don't tell. `kept` and
/// `filter` are the parts of the matches that conditions on the other side and on both keep.
pub fn unmatched_part(
    counts: impl Iterator<Item = (Option<f64>, Option<f64>)> + Clone,
    kept: f64,
    filter: f64,
) -> f64 {
    let is_known = counts.clone().all(|(l, r)| l.is_some() && r.is_some());
    // This is the most that can match. If that is all, a key without counts can make it far less.
    let matched = matched_part(counts).min(kept);
    if is_known || matched < 1.0 {
        rest(matched * filter)
    } else {
        1.0
    }
}

/// The part of matching rows that the other conditions of a join keep. `columns` are those that the
/// filter uses.
pub fn join_filter_part(filter: &JoinFilter, columns: &[ColumnStatistics]) -> f64 {
    Kept::by(filter.expression(), columns, None).rows
}

/// What a condition keeps.
struct Kept {
    /// The part of the rows.
    rows: f64,
    /// The parts of the distinct values of columns that it compares with constants.
    values: Vec<(usize, f64)>,
}

impl Kept {
    /// `input_rows` are those that `columns` are of, if they are the same for all.
    fn by(
        condition: &Arc<dyn PhysicalExpr>,
        columns: &[ColumnStatistics],
        input_rows: Option<f64>,
    ) -> Self {
        let mut rows = 1.0;
        let mut values = Vec::new();
        let mut ranges = Vec::<(usize, f64, f64)>::new();
        let mut has_unknown = false;
        for condition in split_conjunction(condition) {
            if let Some((column, from, to)) = range(condition, columns) {
                match ranges.iter_mut().find(|range| range.0 == column) {
                    Some(range) => *range = (column, range.1.max(from), range.2.min(to)),
                    None => ranges.push((column, from, to)),
                }
                continue;
            }
            match part(condition, columns, input_rows) {
                Some(part) => {
                    rows *= part;
                    if let Some(column) = compared_column(condition) {
                        values.push((column, part));
                    }
                }
                None => has_unknown = true,
            }
        }
        for (column, from, to) in ranges {
            // A single value at least.
            let count = columns.get(column).and_then(distinct);
            let least = count.map_or(0.0, |count| 1.0 / count);
            let part = (to - from).clamp(least, 1.0);
            rows *= part;
            values.push((column, part));
        }
        // Several conditions that nothing is known about often say the same.
        if has_unknown {
            rows *= UNKNOWN_CONDITION;
        }
        Self { rows, values }
    }
}

/// The part of the rows that a condition keeps, if there is a way to tell.
fn part(
    condition: &Arc<dyn PhysicalExpr>,
    columns: &[ColumnStatistics],
    rows: Option<f64>,
) -> Option<f64> {
    let column = |expr| column_index(expr).and_then(|index| columns.get(index));
    if let Some(binary) = condition.downcast_ref::<BinaryExpr>() {
        let (left, right) = (binary.left(), binary.right());
        return match binary.op() {
            Operator::And => Some(Kept::by(condition, columns, rows).rows),
            Operator::Or => {
                let others = [left, right].map(|side| {
                    let part = Kept::by(side, columns, rows).rows;
                    1.0 - part
                });
                Some(1.0 - others[0] * others[1])
            }
            Operator::Eq | Operator::IsNotDistinctFrom => equal(left, right, columns),
            Operator::NotEq | Operator::IsDistinctFrom => equal(left, right, columns).map(rest),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                let (_, from, to) =
                    range(condition, columns).unwrap_or((0, 0.0, UNKNOWN_COMPARISON));
                Some(to - from)
            }
            _ => None,
        };
    }
    if let Some(list) = condition.downcast_ref::<InListExpr>() {
        let part = list.len() as f64 / distinct(column(list.expr())?)?;
        let part = part.min(1.0);
        return Some(if list.negated() { rest(part) } else { part });
    }
    if let Some(not) = condition.downcast_ref::<NotExpr>() {
        return part(not.arg(), columns, rows).map(rest);
    }
    if let Some(is_null) = condition.downcast_ref::<IsNullExpr>() {
        let nulls = *column(is_null.arg())?.null_count.get_value()? as f64;
        return Some((nulls / rows?.max(1.0)).min(1.0));
    }
    if let Some(is_not_null) = condition.downcast_ref::<IsNotNullExpr>() {
        let nulls = *column(is_not_null.arg())?.null_count.get_value()? as f64;
        return Some(rest(nulls / rows?.max(1.0)));
    }
    None
}

/// The part of rows that have equal values, one of which may be a constant.
fn equal(
    left: &Arc<dyn PhysicalExpr>,
    right: &Arc<dyn PhysicalExpr>,
    columns: &[ColumnStatistics],
) -> Option<f64> {
    let count = |expr| column_index(expr).and_then(|index| distinct(columns.get(index)?));
    let is_constant = |expr: &Arc<dyn PhysicalExpr>| expr.is::<Literal>();
    let count = match (count(left), count(right)) {
        (Some(left), Some(right)) => left.max(right),
        (Some(count), None) if is_constant(right) => count,
        (None, Some(count)) if is_constant(left) => count,
        _ => return None,
    };
    Some(1.0 / count)
}

/// The column whose values the condition compares with constants for equality.
fn compared_column(condition: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    if let Some(binary) = condition.downcast_ref::<BinaryExpr>() {
        return match binary.op() {
            Operator::Eq if binary.right().is::<Literal>() => column_index(binary.left()),
            Operator::Eq if binary.left().is::<Literal>() => column_index(binary.right()),
            // Short lists are planned as `a = 1 OR a = 2`.
            Operator::Or => {
                let (left, right) = (binary.left(), binary.right());
                compared_column(left).filter(|column| compared_column(right) == Some(*column))
            }
            _ => None,
        };
    }
    let list = condition.downcast_ref::<InListExpr>()?;
    (!list.negated())
        .then(|| column_index(list.expr()))
        .flatten()
}

fn column_index(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return column_index(cast.expr());
    }
    expr.downcast_ref::<Column>().map(|column| column.index())
}

/// The part of a column's range of values that a comparison with a constant keeps, as a column and
/// two numbers between 0 and 1.
fn range(
    condition: &Arc<dyn PhysicalExpr>,
    columns: &[ColumnStatistics],
) -> Option<(usize, f64, f64)> {
    let binary = condition.downcast_ref::<BinaryExpr>()?;
    let literal = |expr: &Arc<dyn PhysicalExpr>| {
        expr.downcast_ref::<Literal>()
            .map(|literal| literal.value().clone())
    };
    let (index, value, op) = match literal(binary.right()) {
        Some(value) => (column_index(binary.left())?, value, *binary.op()),
        None => (
            column_index(binary.right())?,
            literal(binary.left())?,
            binary.op().swap()?,
        ),
    };
    let is_upper = match op {
        Operator::Lt | Operator::LtEq => true,
        Operator::Gt | Operator::GtEq => false,
        _ => return None,
    };
    let column = columns.get(index)?;
    let (min, max) = (column.min_value.get_value()?, column.max_value.get_value()?);
    let value = number(&value.cast_to(&min.data_type()).ok()?)?;
    let (min, max) = (number(min)?, number(max)?);
    // Floats can be infinite.
    let width = max - min;
    if !width.is_finite() || width <= 0.0 {
        return None;
    }
    let at = ((value - min) / width).clamp(0.0, 1.0);
    Some(if is_upper {
        (index, 0.0, at)
    } else {
        (index, at, 1.0)
    })
}

/// A value on a line, to tell how far apart two are.
pub fn number(value: &ScalarValue) -> Option<f64> {
    let data_type = value.data_type();
    let value = if data_type.is_temporal() {
        // Dates have 32 bits and convert to nothing longer than that.
        let bits = match data_type {
            DataType::Date32 => DataType::Int32,
            _ => DataType::Int64,
        };
        value.cast_to(&bits).ok()?
    } else if data_type.is_numeric() {
        value.clone()
    } else {
        return None;
    };
    match value.cast_to(&DataType::Float64).ok()? {
        ScalarValue::Float64(number) => number.filter(|n| !n.is_nan()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::{
        binary, col, in_list, is_not_null, is_null, lit, not,
    };
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::HashJoinExecBuilder;

    /// 1000 rows with `a` from 0 to 99, `b` of which nothing is known and `c` with 10 texts.
    fn columns() -> (Schema, Vec<ColumnStatistics>) {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Utf8, true),
        ]);
        let a = ColumnStatistics::new_unknown()
            .with_min_value(Precision::Inexact(ScalarValue::from(0i64)))
            .with_max_value(Precision::Inexact(ScalarValue::from(100i64)))
            .with_null_count(Precision::Inexact(250))
            .with_distinct_count(Precision::Inexact(100));
        let c = ColumnStatistics::new_unknown().with_distinct_count(Precision::Inexact(10));
        (schema, vec![a, ColumnStatistics::new_unknown(), c])
    }

    #[test]
    fn rows_without_a_match_need_counts_of_all_keys() {
        let known = (Some(100.0), Some(100.0));
        let fewer = (Some(100.0), Some(40.0));
        let unknown = (Some(100.0), None);
        let part = |counts: &[_], kept| unmatched_part(counts.iter().copied(), kept, 1.0);
        assert_eq!(part(&[known], 1.0), LEAST_REST);
        assert_eq!(part(&[unknown], 1.0), 1.0);
        assert_eq!(part(&[known, unknown], 1.0), 1.0);
        // Most rows have no match, whatever the other key is.
        assert_eq!(part(&[fewer, unknown], 1.0), 0.6);
        assert_eq!(part(&[unknown], 0.25), 0.75);
    }

    #[test]
    fn conditions_on_groups_keep_the_same_part_of_the_keys() {
        let column = |name: &str| {
            (
                name.to_string(),
                Arc::new(Int64Array::from_iter(0..60)) as _,
            )
        };
        let batch = RecordBatch::try_from_iter(["a", "b", "c"].map(column)).unwrap();
        let rows = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None);
        let rows = rows.unwrap() as Arc<dyn ExecutionPlan>;
        let schema = rows.schema();
        let kept = |mode, keys: &[Option<usize>]| {
            let grouping = ["a", "b"].map(|name| (col(name, &schema).unwrap(), name.to_string()));
            let grouping = PhysicalGroupBy::new_single(grouping.to_vec());
            let groups = AggregateExec::try_new(
                mode,
                grouping,
                Vec::new(),
                Vec::new(),
                rows.clone(),
                schema.clone(),
            );
            let mut groups = Arc::new(groups.unwrap()) as Arc<dyn ExecutionPlan>;
            if SpillingAggregateExec::supports(groups.as_ref()) {
                groups = Arc::new(SpillingAggregateExec::try_new(groups).unwrap());
            }
            let schema = groups.schema();
            let unknown = binary(
                col("a", &schema).unwrap(),
                Operator::NotEq,
                col("b", &schema).unwrap(),
                &schema,
            );
            let groups = Arc::new(FilterExec::try_new(unknown.unwrap(), groups).unwrap());
            let swapped = ["b", "a"].map(|name| (col(name, &schema).unwrap(), name.to_string()));
            let swapped = ProjectionExec::try_new(swapped, groups).unwrap();
            kept_keys(&statistics_registry().compute(&swapped).unwrap(), keys)
        };
        let single = AggregateMode::Single;
        assert_eq!(kept(single, &[Some(1), Some(0)]), UNKNOWN_CONDITION);
        // Several groups can have the same `a`.
        assert_eq!(kept(single, &[Some(1)]), 1.0);
        assert_eq!(kept(single, &[Some(1), None]), 1.0);
        assert_eq!(kept(AggregateMode::Partial, &[Some(1), Some(0)]), 1.0);
    }

    #[test]
    fn conditions_keep_a_part() {
        let (schema, columns) = columns();
        let name = |name: &str| col(name, &schema).unwrap();
        let op = |l, op, r| binary(l, op, r, &schema).unwrap();
        let a_is = |n: i64| op(name("a"), Operator::Eq, lit(n));
        let c_is = |text: &str| op(name("c"), Operator::Eq, lit(text));
        let b_is = |text: &str| op(name("b"), Operator::Eq, lit(text));
        let from = |n: i64| op(name("a"), Operator::GtEq, lit(n));
        let to = |n: i64| op(lit(n), Operator::Gt, name("a"));
        let and = |l, r| op(l, Operator::And, r);
        let texts = ["x", "y", "z"].map(lit).to_vec();
        let list = |negated| in_list(name("c"), texts.clone(), &negated, &schema).unwrap();
        for (condition, expected) in [
            (a_is(3), 0.01),
            (c_is("x"), 0.1),
            (not(c_is("x")).unwrap(), 0.9),
            (op(name("c"), Operator::NotEq, lit("x")), 0.9),
            (op(c_is("x"), Operator::Or, c_is("y")), 0.19),
            (list(false), 0.3),
            (list(true), 0.7),
            (and(a_is(3), c_is("x")), 0.001),
            (from(80), 0.2),
            // Both ends of a range, not two conditions that are independent.
            (and(from(40), to(50)), 0.1),
            (and(from(40), and(c_is("x"), to(50))), 0.01),
            (from(200), 0.01),
            (is_null(name("a")).unwrap(), 0.25),
            (is_not_null(name("a")).unwrap(), 0.75),
            (is_null(name("b")).unwrap(), UNKNOWN_CONDITION),
            // Unknown ones count once.
            (b_is("x"), UNKNOWN_CONDITION),
            (
                and(b_is("x"), and(b_is("y"), c_is("x"))),
                0.1 * UNKNOWN_CONDITION,
            ),
            (op(name("b"), Operator::Lt, lit("x")), UNKNOWN_COMPARISON),
        ] {
            let kept = Kept::by(&condition, &columns, Some(1000.0)).rows;
            assert!((kept - expected).abs() < 1e-9, "{}: {}", condition, kept);
        }
    }

    #[test]
    fn infinite_bounds_tell_nothing() {
        let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        for (min, max) in [
            (0.0, f64::INFINITY),
            (f64::NEG_INFINITY, 0.0),
            (f64::MIN, f64::MAX),
        ] {
            let column = ColumnStatistics::new_unknown()
                .with_min_value(Precision::Inexact(ScalarValue::from(min)))
                .with_max_value(Precision::Inexact(ScalarValue::from(max)));
            for op in [Operator::Lt, Operator::Gt] {
                let condition = binary(col("f", &schema).unwrap(), op, lit(100.0), &schema);
                let kept = Kept::by(&condition.unwrap(), &[column.clone()], Some(1000.0));
                assert_eq!(kept.rows, UNKNOWN_COMPARISON);
            }
        }
    }

    #[test]
    fn keys_of_several_columns_are_not_independent() {
        let known = |left: f64, right: f64| (Some(left), Some(right));
        let tables = (6e6, 8e5);
        assert_eq!(distinct_keys(&[known(2e5, 1e5)], tables, tables), 2e5);
        // 800,000 pairs of parts and suppliers, although there are 2 billion possible ones.
        let both = [known(2e5, 2e5), known(1e4, 1e4)];
        assert_eq!(distinct_keys(&both, tables, tables), 8e5);
        assert_eq!(distinct_keys(&both, tables, (10.0, 8e5)), 2e5);
        let few = [known(10.0, 10.0), known(5.0, 3.0)];
        assert_eq!(distinct_keys(&few, tables, tables), 50.0);
        assert_eq!(distinct_keys(&[(Some(7.0), None)], tables, tables), 7.0);
        assert_eq!(distinct_keys(&[(None, None)], tables, (3.0, 8e5)), 8e5);
    }

    fn input(rows: usize, columns: Vec<ColumnStatistics>) -> ExtendedStatistics {
        ExtendedStatistics::new(Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: columns,
        })
    }

    #[test]
    fn skipped_files_do_not_count_twice() {
        let (schema, columns) = columns();
        let scan = Arc::new(EmptyExec::new(Arc::new(schema.clone())));
        let first = binary(
            col("a", &schema).unwrap(),
            Operator::Lt,
            lit(10i64),
            &schema,
        );
        let filter = FilterExec::try_new(first.unwrap(), scan).unwrap();
        for (table, read, expected) in [(1000, 1000, 100), (1000, 120, 100), (1000, 50, 50)] {
            let mut scan = input(read, columns.clone());
            scan.set_extension(TableRows {
                rows: table as f64,
                is_scan: true,
            });
            let filtered = filtered(&filter, &scan).unwrap();
            assert_eq!(filtered.base().num_rows, Precision::Inexact(expected));
            assert_eq!(table_rows(&filtered), Some(table as f64));
            // The filter leaves 10 of the 100 numbers.
            let count = filtered.base().column_statistics[0].distinct_count;
            assert_eq!(count, Precision::Inexact(10));
        }
    }

    #[test]
    fn values_of_skipped_files_count() {
        // A tenth of a percent of the table is read, which has fewer rows than the table has ids.
        let (schema, mut columns) = columns();
        columns[0].distinct_count = Precision::Inexact(100_000);
        let scan = Arc::new(EmptyExec::new(Arc::new(schema.clone())));
        let mut read = input(1000, columns);
        read.set_extension(TableRows {
            rows: 1e6,
            is_scan: true,
        });
        let a_is_5 = binary(col("a", &schema).unwrap(), Operator::Eq, lit(5i64), &schema);
        let filter = FilterExec::try_new(a_is_5.unwrap(), scan).unwrap();
        let filtered = filtered(&filter, &read).unwrap();
        assert_eq!(filtered.base().num_rows, Precision::Inexact(10));
        // What is left has no more values than rows.
        let scaled = scale(read.base(), 500.0);
        let count = scaled.column_statistics[0].distinct_count;
        assert_eq!(count, Precision::Inexact(500));
    }

    #[test]
    fn filters_after_joins_keep_a_part_of_the_joined_rows() {
        let side = |name| {
            let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
            Arc::new(EmptyExec::new(Arc::new(schema))) as Arc<dyn ExecutionPlan>
        };
        let (left, right) = (side("l"), side("r"));
        let on = (
            col("l", &left.schema()).unwrap(),
            col("r", &right.schema()).unwrap(),
        );
        let join = HashJoinExecBuilder::new(left, right, vec![on], JoinType::Left).build();
        let join = join.unwrap();
        let count = |n| ColumnStatistics::new_unknown().with_distinct_count(Precision::Inexact(n));
        let sales = input(10_000, vec![count(10_000)]);
        let mut returns = input(1_000_000, vec![count(1_000_000)]);
        returns.set_extension(TableRows {
            rows: 1_000_000.0,
            is_scan: true,
        });
        let joined = joined(&join, &sales, &returns).unwrap();
        assert_eq!(joined.base().num_rows, Precision::Inexact(10_000));
        let missing = Arc::new(IsNullExpr::new(col("r", &join.schema()).unwrap()));
        let filter = FilterExec::try_new(missing, Arc::new(join)).unwrap();
        let filtered = filtered(&filter, &joined).unwrap();
        assert_eq!(filtered.base().num_rows, Precision::Inexact(1000));
    }

    #[test]
    fn joins_keep_rows_by_their_type() {
        let side = |name| {
            let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
            Arc::new(EmptyExec::new(Arc::new(schema))) as Arc<dyn ExecutionPlan>
        };
        let (left, right) = (side("l"), side("r"));
        let count = |n| ColumnStatistics::new_unknown().with_distinct_count(Precision::Inexact(n));
        // Each of 100 orders has 10 lines. Only 40 of the orders are left.
        let (orders, lines) = (input(40, vec![count(40)]), input(1000, vec![count(100)]));
        for (join_type, rows, columns) in [
            (JoinType::Inner, 400, 2),
            (JoinType::Left, 400, 2),
            (JoinType::Right, 1000, 2),
            (JoinType::Full, 640, 2),
            (JoinType::LeftSemi, 40, 1),
            (JoinType::RightSemi, 400, 1),
            (JoinType::LeftAnti, 4, 1),
            (JoinType::RightAnti, 600, 1),
        ] {
            let on = (
                col("l", &left.schema()).unwrap(),
                col("r", &right.schema()).unwrap(),
            );
            let join =
                HashJoinExecBuilder::new(left.clone(), right.clone(), vec![on], join_type).build();
            let joined = joined(&join.unwrap(), &orders, &lines).unwrap();
            let joined = joined.base();
            assert_eq!(joined.num_rows, Precision::Inexact(rows), "{}", join_type);
            assert_eq!(joined.column_statistics.len(), columns, "{}", join_type);
            let size = Precision::Inexact(rows * columns * size_of::<i64>());
            assert_eq!(joined.total_byte_size, size, "{}", join_type);
            // `LEFT JOIN ... WHERE r IS NULL` finds rows without a match.
            let nulls = match join_type {
                JoinType::Right => Precision::Inexact(600),
                JoinType::Full => Precision::Inexact(240),
                JoinType::Left => Precision::Absent,
                _ => continue,
            };
            assert_eq!(joined.column_statistics[0].null_count, nulls);
        }
        // Without counts, nothing tells whether rows have a match.
        let unknown = || vec![ColumnStatistics::new_unknown()];
        let (orders, lines) = (input(40, unknown()), input(1000, unknown()));
        for (join_type, rows) in [(JoinType::LeftAnti, 40), (JoinType::RightAnti, 1000)] {
            let on = (
                col("l", &left.schema()).unwrap(),
                col("r", &right.schema()).unwrap(),
            );
            let join =
                HashJoinExecBuilder::new(left.clone(), right.clone(), vec![on], join_type).build();
            let joined = joined(&join.unwrap(), &orders, &lines).unwrap();
            let expected = Precision::Inexact(rows);
            assert_eq!(joined.base().num_rows, expected, "{}", join_type);
        }
    }
}
