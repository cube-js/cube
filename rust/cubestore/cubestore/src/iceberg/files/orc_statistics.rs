//! Tells which parts of an ORC file can't have rows that a scan looks for.

use iceberg::expr::{BoundPredicate, PredicateOperator};
use iceberg::spec::{Datum, PrimitiveLiteral, PrimitiveType};
use orc_rust::statistics::{ColumnStatistics, TypeStatistics};
use std::cmp::Ordering;

/// Statistics of timestamps without a time zone are off by that of the writer.
const MICROS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

/// False if no row matches. `statistics` finds those of a column by its id.
pub fn may_match<'a>(
    predicate: &BoundPredicate,
    statistics: &dyn Fn(i32) -> Option<&'a ColumnStatistics>,
) -> bool {
    match predicate {
        BoundPredicate::AlwaysFalse => false,
        BoundPredicate::And(p) => p.inputs().iter().all(|p| may_match(p, statistics)),
        BoundPredicate::Or(p) => p.inputs().iter().any(|p| may_match(p, statistics)),
        BoundPredicate::Unary(p) => match statistics(p.term().field().id) {
            Some(column) if p.op() == PredicateOperator::NotNull => {
                column.number_of_values() > 0 || !column.has_null()
            }
            _ => true,
        },
        BoundPredicate::Binary(p) => match statistics(p.term().field().id) {
            Some(column) => compare(p.op(), column, p.literal()),
            None => true,
        },
        BoundPredicate::Set(p) if p.op() == PredicateOperator::In => {
            match statistics(p.term().field().id) {
                Some(column) => p
                    .literals()
                    .iter()
                    .any(|v| compare(PredicateOperator::Eq, column, v)),
                None => true,
            }
        }
        BoundPredicate::AlwaysTrue | BoundPredicate::Not(_) | BoundPredicate::Set(_) => true,
    }
}

fn compare(op: PredicateOperator, column: &ColumnStatistics, value: &Datum) -> bool {
    if op == PredicateOperator::StartsWith {
        return may_start_with(column, value);
    }
    let Some((min, max)) = compare_bounds(column, value) else {
        return true;
    };
    match op {
        PredicateOperator::Eq => min.is_le() && max.is_ge(),
        PredicateOperator::LessThan => min.is_lt(),
        PredicateOperator::LessThanOrEq => min.is_le(),
        PredicateOperator::GreaterThan => max.is_gt(),
        PredicateOperator::GreaterThanOrEq => max.is_ge(),
        _ => true,
    }
}

/// How the smallest and the largest value compare to this one, if both are known.
fn compare_bounds(column: &ColumnStatistics, value: &Datum) -> Option<(Ordering, Ordering)> {
    let of_numbers = |min: i64, max: i64, value: i64| Some((min.cmp(&value), max.cmp(&value)));
    match (
        column.type_statistics()?,
        value.data_type(),
        value.literal(),
    ) {
        (
            TypeStatistics::Integer { min, max, .. },
            PrimitiveType::Int,
            PrimitiveLiteral::Int(value),
        ) => of_numbers(*min, *max, i64::from(*value)),
        (
            TypeStatistics::Integer { min, max, .. },
            PrimitiveType::Long,
            PrimitiveLiteral::Long(value),
        ) => of_numbers(*min, *max, *value),
        (TypeStatistics::Date { min, max }, PrimitiveType::Date, PrimitiveLiteral::Int(value)) => {
            of_numbers(i64::from(*min), i64::from(*max), i64::from(*value))
        }
        (
            TypeStatistics::Timestamp {
                min_utc, max_utc, ..
            },
            PrimitiveType::Timestamp | PrimitiveType::Timestamptz,
            PrimitiveLiteral::Long(value),
        ) if (*min_utc, *max_utc) != (0, 0) => of_numbers(
            min_utc.saturating_mul(1000).saturating_sub(MICROS_PER_DAY),
            max_utc.saturating_mul(1000).saturating_add(MICROS_PER_DAY),
            *value,
        ),
        (
            TypeStatistics::String {
                lower_bound,
                upper_bound,
                ..
            },
            PrimitiveType::String,
            PrimitiveLiteral::String(value),
        ) if !upper_bound.is_empty() => Some((lower_bound.cmp(value), upper_bound.cmp(value))),
        _ => None,
    }
}

fn may_start_with(column: &ColumnStatistics, prefix: &Datum) -> bool {
    match (column.type_statistics(), prefix.literal()) {
        (
            Some(TypeStatistics::String {
                lower_bound,
                upper_bound,
                ..
            }),
            PrimitiveLiteral::String(prefix),
        ) if !upper_bound.is_empty() => {
            upper_bound >= prefix && (lower_bound <= prefix || lower_bound.starts_with(prefix))
        }
        _ => true,
    }
}
