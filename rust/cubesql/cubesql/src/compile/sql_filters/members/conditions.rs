//! Conditions over scan members, as the Cube filters that state them.

use super::{super::report::report_date_value, canonical_name, columns::ColumnMembers};
use crate::transport::MetaContext;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use cubeclient::models::V1LoadRequestQueryFilterItem;
use datafusion::{
    logical_plan::{Expr, Operator},
    scalar::ScalarValue,
};
use std::{cell::RefCell, collections::HashSet};

pub(super) fn split_conjunction<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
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
        ScalarValue::Date32(Some(days)) => (NaiveDate::from_ymd_opt(1970, 1, 1)?
            + Duration::try_days((*days).into())?)
        .format("%Y-%m-%d")
        .to_string(),
        ScalarValue::TimestampSecond(Some(seconds), _) => {
            timestamp(DateTime::from_timestamp(*seconds, 0)?)
        }
        ScalarValue::TimestampMillisecond(Some(millis), _) => {
            timestamp(DateTime::from_timestamp_millis(*millis)?)
        }
        ScalarValue::TimestampMicrosecond(Some(micros), _) => {
            timestamp(DateTime::from_timestamp_micros(*micros)?)
        }
        ScalarValue::TimestampNanosecond(Some(nanos), _) => {
            timestamp(DateTime::from_timestamp_nanos(*nanos))
        }
        _ => return None,
    };
    Some(value)
}

/// A timestamp as the filter values of `/v1/load` write it, in UTC.
fn timestamp(value: DateTime<Utc>) -> String {
    value
        .naive_utc()
        .format("%Y-%m-%dT%H:%M:%S%.3f")
        .to_string()
}

/// A condition that a Cube filter on one scan states: a comparison, `IN`,
/// `IS NULL`, `LIKE` or `BETWEEN` on a member, or an `AND` or `OR` of them.
/// Anything else is not.
pub(super) fn condition_filter(
    expr: &Expr,
    columns: &ColumnMembers,
    ctx: &MetaContext,
) -> Option<(usize, V1LoadRequestQueryFilterItem)> {
    let scans = RefCell::new(HashSet::new());
    let filter = scan_filter(expr, columns, ctx, &scans)?;
    let scans = scans.into_inner();
    match &scans.into_iter().collect::<Vec<_>>()[..] {
        [scan] => Some((*scan, filter)),
        _ => None,
    }
}

fn scan_filter(
    expr: &Expr,
    columns: &ColumnMembers,
    ctx: &MetaContext,
    scans: &RefCell<HashSet<usize>>,
) -> Option<V1LoadRequestQueryFilterItem> {
    let member = |operand: &Expr| {
        // A truncated time dimension holds values of its own
        let member = columns
            .operand(operand, ctx)
            .filter(|member| member.granularity.is_none())?;
        scans.borrow_mut().insert(member.scan);
        Some(canonical_name(&member.member, ctx))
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
                scan_filter(item, columns, ctx, scans)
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
            let case_insensitive = matches!(expr, Expr::ILike(_));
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
                // `equals` is case-sensitive
                (None, None, None) if !case_insensitive => {
                    (["equals", "notEquals"], pattern.as_str())
                }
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
