//! What a join filter tells about single columns: the values or the range that they have to be in.
//! Files and row groups can be skipped with it.

use crate::iceberg::statistics::ColumnBounds;
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::scalar::ScalarValue;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::Datum;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The reader of files compares each row with each of these.
const MAX_VALUES_IN_PREDICATE: usize = 16;

/// To skip rows, the reader reads the column twice. That pays off only if a file has enough of them.
const MAX_SHARE: f64 = 0.8;

/// Whether values of a type have one order, in files and here. Floats have several.
pub fn is_ordered(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            | DataType::Decimal128(_, _)
            | DataType::Utf8
    )
}

/// Takes values of different types for equal, so that neither can rule out the other.
fn compare(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    a.partial_cmp(b).unwrap_or(Ordering::Equal)
}

#[derive(Clone, Debug, PartialEq)]
enum Values {
    /// Sorted.
    In(Vec<ScalarValue>),
    Between(Option<ScalarValue>, Option<ScalarValue>),
}

impl Values {
    fn min(&self) -> Option<&ScalarValue> {
        match self {
            Values::In(values) => values.first(),
            Values::Between(min, _) => min.as_ref(),
        }
    }

    fn max(&self) -> Option<&ScalarValue> {
        match self {
            Values::In(values) => values.last(),
            Values::Between(_, max) => max.as_ref(),
        }
    }

    fn data_type(&self) -> Option<DataType> {
        Some(self.min().or(self.max())?.data_type())
    }

    fn is_empty(&self) -> bool {
        match self {
            Values::In(values) => values.is_empty(),
            Values::Between(Some(min), Some(max)) => compare(min, max) == Ordering::Greater,
            Values::Between(..) => false,
        }
    }

    /// Those that are not outside of a range.
    fn within(self, min: Option<&ScalarValue>, max: Option<&ScalarValue>) -> Self {
        match self {
            Values::In(mut values) => {
                if let Some(max) = max {
                    values.truncate(values.partition_point(|v| compare(v, max).is_le()));
                }
                if let Some(min) = min {
                    values.drain(..values.partition_point(|v| compare(v, min).is_lt()));
                }
                Values::In(values)
            }
            Values::Between(from, to) => {
                let larger = |a, b| if compare(&a, &b).is_ge() { a } else { b };
                let smaller = |a, b| if compare(&a, &b).is_le() { a } else { b };
                Values::Between(
                    either(from, min.cloned(), larger),
                    either(to, max.cloned(), smaller),
                )
            }
        }
    }

    fn intersect(self, other: Self) -> Self {
        match (self, other) {
            (Values::In(a), Values::In(b)) => {
                let is_in_b = |v: &ScalarValue| b.binary_search_by(|x| compare(x, v)).is_ok();
                Values::In(a.into_iter().filter(is_in_b).collect())
            }
            (a @ Values::In(_), b) | (b, a) => a.within(b.min(), b.max()),
        }
    }

    fn union(self, other: Self) -> Self {
        match (self, other) {
            (a, b) if a.is_empty() => b,
            (a, b) if b.is_empty() => a,
            // The column is compared as two types.
            (a, b) if a.data_type() != b.data_type() => Values::Between(None, None),
            (Values::In(mut a), Values::In(b)) => {
                a.extend(b);
                a.sort_by(compare);
                a.dedup();
                Values::In(a)
            }
            (a, b) => {
                let of = |a: Option<&_>, b: Option<&_>, prefer: Ordering| {
                    let (a, b): (&ScalarValue, &ScalarValue) = a.zip(b)?;
                    Some(if compare(a, b) == prefer { a } else { b }.clone())
                };
                Values::Between(
                    of(a.min(), b.min(), Ordering::Less),
                    of(a.max(), b.max(), Ordering::Greater),
                )
            }
        }
    }
}

fn either<T>(a: Option<T>, b: Option<T>, both: impl Fn(T, T) -> T) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(both(a, b)),
        (a, b) => a.or(b),
    }
}

/// What rows need to have in a column.
#[derive(Clone, Debug, PartialEq)]
struct Needed {
    values: Values,
    or_null: bool,
}

/// What rows need to have to pass a filter, by the index of the column. Rows can lack more than it
/// tells. `None` if no row passes.
#[derive(Clone, Debug, PartialEq)]
pub struct NeededKeys(Option<BTreeMap<usize, Needed>>);

/// What to do with a file.
#[derive(Debug, PartialEq)]
pub enum FilePart {
    Skip,
    /// Rows that don't pass the predicate can be skipped.
    Read(Option<Predicate>),
}

pub struct FileColumn<'a> {
    pub name: &'a str,
    pub data_type: &'a DataType,
    pub bounds: Option<&'a ColumnBounds>,
    /// Whether the reader of files can skip rows by it. It can't if the file may lack the column but
    /// the table has a value for it, or if the file may have the column with an old type.
    pub is_comparable: bool,
}

impl NeededKeys {
    fn anything() -> Self {
        Self(Some(BTreeMap::new()))
    }

    fn column(index: usize, values: Values, or_null: bool) -> Self {
        Self(Some(BTreeMap::from([(index, Needed { values, or_null })])))
    }

    /// `schema` is that of the scan.
    fn of(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Self {
        Self::try_of(expr, schema).unwrap_or_else(Self::anything)
    }

    /// What rows need that have to pass all filters.
    pub fn of_all(filters: &[Arc<dyn PhysicalExpr>], schema: &Schema) -> Self {
        let filters = filters.iter().map(|filter| Self::of(filter, schema));
        filters.fold(Self::anything(), Self::and)
    }

    /// `None` for expressions that tell nothing.
    fn try_of(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Self> {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            let (left, right) = (binary.left(), binary.right());
            return match binary.op() {
                Operator::And => Some(Self::of(left, schema).and(Self::of(right, schema))),
                Operator::Or => Some(Self::of(left, schema).or(Self::of(right, schema))),
                op => {
                    let value = right.downcast_ref::<Literal>()?.value();
                    let index = column_of(left, &value.data_type(), schema)?;
                    let is_null = value.is_null();
                    let value = Some(value.clone());
                    // Ends that are not included make no difference worth to tell.
                    let values = match op {
                        Operator::Eq => Values::In(value.into_iter().collect()),
                        Operator::GtEq | Operator::Gt => Values::Between(value, None),
                        Operator::LtEq | Operator::Lt => Values::Between(None, value),
                        // Such as those that take NULLs for equal.
                        _ => return None,
                    };
                    if is_null {
                        return Some(Self(None));
                    }
                    Some(Self::column(index, values, false))
                }
            };
        }
        if let Some(list) = expr.downcast_ref::<InListExpr>() {
            let values = list.list().iter().map(|value| {
                let value = value.downcast_ref::<Literal>()?.value();
                Some(value.clone())
            });
            let mut values = values.collect::<Option<Vec<_>>>()?;
            let data_type = values.first()?.data_type();
            let index = column_of(list.expr(), &data_type, schema)?;
            if list.negated() || values.iter().any(|v| v.data_type() != data_type) {
                return None;
            }
            values.retain(|value| !value.is_null());
            values.sort_by(compare);
            return Some(Self::column(index, Values::In(values), false));
        }
        if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
            let column = is_null.arg().downcast_ref::<Column>()?;
            return Some(Self::column(column.index(), Values::In(Vec::new()), true));
        }
        match expr.downcast_ref::<Literal>()?.value() {
            ScalarValue::Boolean(Some(false) | None) => Some(Self(None)),
            _ => None,
        }
    }

    fn and(self, other: Self) -> Self {
        let (Some(mut all), Some(other)) = (self.0, other.0) else {
            return Self(None);
        };
        for (index, needed) in other {
            let needed = match all.remove(&index) {
                Some(known) => Needed {
                    values: known.values.intersect(needed.values),
                    or_null: known.or_null && needed.or_null,
                },
                None => needed,
            };
            if needed.values.is_empty() && !needed.or_null {
                return Self(None);
            }
            all.insert(index, needed);
        }
        Self(Some(all))
    }

    fn or(self, other: Self) -> Self {
        let (all, mut other) = match (self.0, other.0) {
            (Some(all), Some(other)) => (all, other),
            (all, other) => return Self(all.or(other)),
        };
        let both = all.into_iter().filter_map(|(index, needed)| {
            let other = other.remove(&index)?;
            let needed = Needed {
                values: needed.values.union(other.values),
                or_null: needed.or_null || other.or_null,
            };
            Some((index, needed))
        });
        Self(Some(both.collect()))
    }

    /// Whether no file and no row can be skipped with it.
    pub fn tells_nothing(&self) -> bool {
        self.0.as_ref().is_some_and(|columns| columns.is_empty())
    }

    /// `column` tells what is known of a column of the file.
    pub fn in_file<'a>(&self, column: impl Fn(usize) -> FileColumn<'a>) -> FilePart {
        let Some(columns) = &self.0 else {
            return FilePart::Skip;
        };
        let mut all = None;
        for (index, needed) in columns {
            let column = column(*index);
            match needed.in_file(column.name, column.data_type, column.bounds) {
                FilePart::Skip => return FilePart::Skip,
                FilePart::Read(_) if !column.is_comparable => {}
                FilePart::Read(predicate) => all = either(all, predicate, Predicate::and),
            }
        }
        FilePart::Read(all)
    }
}

impl Needed {
    fn in_file(&self, name: &str, data_type: &DataType, bounds: Option<&ColumnBounds>) -> FilePart {
        let or_null = self.or_null && bounds.is_none_or(|bounds| bounds.has_nulls());
        // Integers are compared as the type of the filter, which may be a wider one.
        let filter_type = self.values.data_type().unwrap_or(data_type.clone());
        let range = bounds.and_then(|bounds| bounds.range(data_type));
        let range = range.and_then(|(min, max)| {
            let cast = |value: ScalarValue| value.cast_to(&filter_type).ok();
            cast(min).zip(cast(max))
        });
        let is_only_null = bounds.is_some_and(|bounds| bounds.is_only_null());
        let values = match &range {
            _ if is_only_null => Values::In(Vec::new()),
            Some((min, max)) => self.values.clone().within(Some(min), Some(max)),
            None => self.values.clone(),
        };
        if values.is_empty() {
            return match or_null {
                true => FilePart::Read(Some(Reference::new(name).is_null())),
                false => FilePart::Skip,
            };
        }
        if range.is_some_and(|(min, max)| values.share_of(&min, &max) > MAX_SHARE) {
            return FilePart::Read(None);
        }
        let predicate = values.predicate(name, data_type);
        FilePart::Read(match or_null {
            true => predicate.map(|p| p.or(Reference::new(name).is_null())),
            false => predicate,
        })
    }
}

/// Where a value is between two others, from 0 to 1. `None` if they don't tell.
fn position(value: &ScalarValue, min: &ScalarValue, max: &ScalarValue) -> Option<f64> {
    let text = |value: &ScalarValue| value.try_as_str().flatten().map(str::to_string);
    let (value, min, max) = match (text(value), text(min), text(max)) {
        (Some(value), Some(min), Some(max)) => {
            let same = min.bytes().zip(max.bytes()).take_while(|(a, b)| a == b);
            let same = same.count();
            let number = |text: String| {
                let rest = text.bytes().skip(same).chain(std::iter::repeat(0));
                rest.take(8).fold(0.0, |n, byte| n * 256.0 + byte as f64)
            };
            (number(value), number(min), number(max))
        }
        _ => {
            let number = |value: &ScalarValue| match value.cast_to(&DataType::Int64).ok()? {
                ScalarValue::Int64(value) => value.map(|value| value as f64),
                _ => None,
            };
            (number(value)?, number(min)?, number(max)?)
        }
    };
    (min < max).then(|| (value - min) / (max - min))
}

impl Values {
    /// Which part of the values between two others may be among these.
    fn share_of(&self, min: &ScalarValue, max: &ScalarValue) -> f64 {
        if min == max {
            return 1.0;
        }
        match self {
            Values::In(values) if values.len() <= MAX_VALUES_IN_PREDICATE => 0.0,
            _ => {
                let place = |value: Option<_>, otherwise| match value {
                    Some(value) => position(value, min, max),
                    None => Some(otherwise),
                };
                let ends = place(self.min(), 0.0).zip(place(self.max(), 1.0));
                ends.map_or(0.0, |(from, to)| to - from)
            }
        }
    }

    fn predicate(&self, name: &str, data_type: &DataType) -> Option<Predicate> {
        let datum = |value: &ScalarValue| datum(&value.cast_to(data_type).ok()?);
        match self {
            Values::In(values) if values.len() <= MAX_VALUES_IN_PREDICATE => {
                let values = values.iter().map(&datum).collect::<Option<Vec<_>>>()?;
                Some(Reference::new(name).is_in(values))
            }
            _ => {
                let min = self.min().and_then(&datum);
                let min = min.map(|min| Reference::new(name).greater_than_or_equal_to(min));
                let max = self.max().and_then(&datum);
                let max = max.map(|max| Reference::new(name).less_than_or_equal_to(max));
                either(min, max, Predicate::and)
            }
        }
    }
}

/// The column that is compared with values of a type.
fn column_of(expr: &Arc<dyn PhysicalExpr>, data_type: &DataType, schema: &Schema) -> Option<usize> {
    let cast = expr.downcast_ref::<CastExpr>().map(|cast| cast.expr());
    let column = cast.unwrap_or(expr).downcast_ref::<Column>()?.index();
    let from = schema.fields().get(column)?.data_type();
    // A cast to a wider integer is the only one that surely keeps the value.
    let is_same = from == data_type || (*from == DataType::Int32 && *data_type == DataType::Int64);
    (is_ordered(data_type) && is_same).then_some(column)
}

pub fn datum(value: &ScalarValue) -> Option<Datum> {
    Some(match value {
        ScalarValue::Boolean(Some(v)) => Datum::bool(*v),
        ScalarValue::Int32(Some(v)) => Datum::int(*v),
        ScalarValue::Int64(Some(v)) => Datum::long(*v),
        ScalarValue::Date32(Some(v)) => Datum::date(*v),
        ScalarValue::TimestampMicrosecond(Some(v), None) => Datum::timestamp_micros(*v),
        ScalarValue::TimestampMicrosecond(Some(v), Some(_)) => Datum::timestamptz_micros(*v),
        ScalarValue::TimestampNanosecond(Some(v), None) => Datum::timestamp_nanos(*v),
        ScalarValue::TimestampNanosecond(Some(v), Some(_)) => Datum::timestamptz_nanos(*v),
        ScalarValue::Utf8(Some(v)) => Datum::string(v),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::{binary, cast, col, in_list, is_null, lit};

    fn schema() -> Schema {
        let field = |name, data_type| Field::new(name, data_type, true);
        Schema::new(vec![
            field("a", DataType::Int64),
            field("b", DataType::Utf8),
            field("c", DataType::Float64),
            field("d", DataType::Int32),
        ])
    }

    fn compare_with(
        column: &str,
        op: Operator,
        value: impl datafusion::logical_expr::Literal,
    ) -> Arc<dyn PhysicalExpr> {
        let schema = schema();
        let (column, value) = (col(column, &schema).unwrap(), lit(value));
        let value_type = value.data_type(&schema).unwrap();
        let column = match column.data_type(&schema).unwrap() {
            DataType::Int32 => cast(column, &schema, value_type).unwrap(),
            _ => column,
        };
        binary(column, op, value, &schema).unwrap()
    }

    fn both(
        a: Arc<dyn PhysicalExpr>,
        op: Operator,
        b: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        binary(a, op, b, &schema()).unwrap()
    }

    fn between(column: &str, min: i64, max: i64) -> Arc<dyn PhysicalExpr> {
        let min = compare_with(column, Operator::GtEq, min);
        both(
            min,
            Operator::And,
            compare_with(column, Operator::LtEq, max),
        )
    }

    fn one_of(values: &[i64]) -> Arc<dyn PhysicalExpr> {
        let schema = schema();
        let values = values.iter().map(|v| lit(*v)).collect();
        in_list(col("a", &schema).unwrap(), values, &false, &schema).unwrap()
    }

    /// Tells what to read of a file whose column `a` has these bounds.
    fn read(expr: Arc<dyn PhysicalExpr>, bounds: Option<ColumnBounds>) -> String {
        let schema = schema();
        let part = NeededKeys::of(&expr, &schema).in_file(|index| FileColumn {
            name: schema.field(index).name(),
            data_type: schema.field(index).data_type(),
            bounds: bounds.as_ref().filter(|_| index == 0),
            is_comparable: true,
        });
        match part {
            FilePart::Skip => "skip".to_string(),
            FilePart::Read(None) => "all".to_string(),
            FilePart::Read(Some(predicate)) => predicate.to_string(),
        }
    }

    fn file(min: i64, max: i64, has_nulls: bool) -> Option<ColumnBounds> {
        let (min, max) = (Datum::long(min), Datum::long(max));
        Some(ColumnBounds::between(min, max, has_nulls))
    }

    #[test]
    fn files_out_of_range_are_skipped() {
        assert_eq!(read(between("a", 5, 9), file(10, 20, true)), "skip");
        assert_eq!(read(between("a", 5, 10), file(11, 20, false)), "skip");
        assert_eq!(read(between("a", 5, 30), file(10, 20, false)), "all");
        assert_eq!(
            read(between("a", 15, 30), file(10, 20, false)),
            "(a >= 15) AND (a <= 20)"
        );
        assert_eq!(read(between("a", 15, 30), None), "(a >= 15) AND (a <= 30)");
        // Skips too few rows.
        assert_eq!(read(between("a", 11, 30), file(10, 20, false)), "all");
        assert_eq!(read(one_of(&[1, 9, 21]), file(10, 20, false)), "skip");
        assert_eq!(read(one_of(&[1, 9, 10]), file(10, 10, false)), "all");
        assert_eq!(read(lit(false), None), "skip");
        assert_eq!(read(lit(true), None), "all");
        assert_eq!(
            read(between("a", 1, 2), Some(ColumnBounds::only_nulls())),
            "skip"
        );
    }

    #[test]
    fn alternatives_need_only_one_to_match() {
        let either = |a, b| both(a, Operator::Or, b);
        let tasks = either(between("a", 1, 2), between("a", 8, 9));
        assert_eq!(read(tasks.clone(), file(3, 7, false)), "all");
        assert_eq!(read(tasks, file(10, 20, false)), "skip");
        // An empty task has nothing to add, one that isn't known may have anything.
        assert_eq!(
            read(either(between("a", 1, 2), lit(false)), file(3, 7, false)),
            "skip"
        );
        assert_eq!(
            read(either(between("a", 1, 2), lit(true)), file(3, 7, false)),
            "all"
        );
        // A column that is compared as two types.
        let as_long = between("d", 100, 200);
        let as_int = both(
            compare_with("d", Operator::GtEq, 1),
            Operator::And,
            compare_with("d", Operator::LtEq, 2),
        );
        assert_eq!(read(either(as_int.clone(), as_long.clone()), None), "all");
        let one = "(d >= 100) AND (d <= 200)";
        assert_eq!(read(both(as_int, Operator::And, as_long), None), one);
        // Different columns.
        let b = compare_with("b", Operator::Eq, "x");
        assert_eq!(
            read(either(between("a", 1, 2), b.clone()), file(3, 7, false)),
            "all"
        );
        let all = both(between("a", 1, 2), Operator::And, b);
        assert_eq!(read(all, file(3, 7, false)), "skip");
    }

    #[test]
    fn nulls_can_match() {
        let null = is_null(col("a", &schema()).unwrap()).unwrap();
        let or_null = both(null, Operator::Or, between("a", 1, 2));
        assert_eq!(read(or_null.clone(), file(3, 7, false)), "skip");
        assert_eq!(read(or_null.clone(), file(3, 7, true)), "a IS NULL");
        assert!(read(or_null, None).ends_with("OR (a IS NULL)"));
    }

    #[test]
    fn texts_have_a_position() {
        let place = |value, min, max| {
            let text = |text: &str| ScalarValue::Utf8(Some(text.to_string()));
            position(&text(value), &text(min), &text(max))
        };
        let half = place("order-5", "order-0", "order-:").unwrap();
        assert!((half - 0.5).abs() < 0.01, "{}", half);
        assert_eq!(place("a", "a", "b"), Some(0.0));
        assert_eq!(place("b", "b", "b"), None);
    }

    #[test]
    fn many_values_become_a_range() {
        let values = (0..100).rev().collect::<Vec<_>>();
        assert_eq!(read(one_of(&values), None), "(a >= 0) AND (a <= 99)");
        assert_eq!(read(one_of(&values), file(200, 300, false)), "skip");
    }

    #[test]
    fn other_expressions_tell_nothing() {
        assert_eq!(read(compare_with("c", Operator::Eq, 1.0), None), "all");
        assert_eq!(read(compare_with("a", Operator::NotEq, 1i64), None), "all");
        let null = ScalarValue::Int64(None);
        let distinct = compare_with("a", Operator::IsDistinctFrom, null.clone());
        assert_eq!(read(distinct, None), "all");
        assert_eq!(read(compare_with("a", Operator::Eq, null), None), "skip");
        let sum = compare_with("a", Operator::Plus, 1i64);
        assert_eq!(read(both(sum, Operator::Eq, lit(5i64)), None), "all");
    }

    #[test]
    fn columns_that_the_reader_cannot_compare_only_skip_files() {
        let schema = schema();
        let needed = NeededKeys::of(&between("a", 15, 30), &schema);
        let read = |bounds: Option<ColumnBounds>| {
            needed.in_file(|index| FileColumn {
                name: "a",
                data_type: schema.field(index).data_type(),
                bounds: bounds.as_ref(),
                is_comparable: false,
            })
        };
        assert_eq!(read(None), FilePart::Read(None));
        assert_eq!(read(file(1, 2, false)), FilePart::Skip);
    }
}
