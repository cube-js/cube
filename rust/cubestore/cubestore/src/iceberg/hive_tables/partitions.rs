use crate::iceberg::hive_tables::definition::{is_parquet, Definition};
use crate::iceberg::join_filters::datum;
use crate::iceberg::statistics::ColumnBounds;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array};
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::Session;
use datafusion::common::cast::{as_boolean_array, as_uint32_array};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{exec_err, plan_err, Column, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::Expr;
use hive_metastore::model::Partition;
use iceberg::spec::{Datum, Literal, PrimitiveType, Struct};
use std::collections::HashSet;
use std::sync::Arc;

/// How Hive writes null in the name of a partition.
const NULL: &str = "__HIVE_DEFAULT_PARTITION__";
/// Of the column that numbers the partitions. Hive refuses such a name.
const INDEX: &str = "<index>";

/// All partitions of a table by their names, which have the values of its partition columns.
pub struct PartitionList {
    /// As the metastore has them.
    names: Vec<String>,
    /// A row for each, and the number of the row in the last column.
    values: RecordBatch,
}

/// Whether the filter is only about partition columns, so that it can be answered without files.
pub fn is_of_partitions(filter: &Expr, partitions: &Schema) -> bool {
    let columns = filter.column_refs();
    // Their values are only known when the query runs.
    let is_open = filter.exists(|e| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::OuterReferenceColumn(_, _)
                | Expr::Placeholder(_)
        ))
    });
    !columns.is_empty()
        && columns.iter().all(|c| partitions.index_of(&c.name).is_ok())
        && !filter.is_volatile()
        && !is_open.unwrap_or(true)
}

impl PartitionList {
    pub fn try_new(definition: &Definition, names: Vec<String>) -> Result<Self> {
        let schema = definition.partition_schema();
        let mut texts = vec![Vec::with_capacity(names.len()); schema.fields().len()];
        for name in &names {
            let parts = name.split('/').map(|part| part.split_once('='));
            let Some(parts) = parts.collect::<Option<Vec<_>>>() else {
                return exec_err!("The metastore has a partition with the invalid name '{name}'");
            };
            if parts.len() != texts.len() {
                return exec_err!(
                    "The metastore has the partition '{name}' for a table with {} partition columns",
                    texts.len()
                );
            }
            for (text, (_, value)) in texts.iter_mut().zip(parts) {
                text.push((value != NULL).then(|| unescape(value)));
            }
        }
        let mut columns = Vec::with_capacity(texts.len() + 1);
        for (field, texts) in schema.fields().iter().zip(texts) {
            columns.push(parse(texts.into(), field)?);
        }
        columns.push(Arc::new(UInt32Array::from_iter_values(
            0..names.len() as u32,
        )));
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(INDEX, DataType::UInt32, false)));
        let values = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        Ok(Self { names, values })
    }

    /// Those that pass the filters, which are only about partition columns.
    pub fn select(&self, state: &dyn Session, filters: &[Expr]) -> Result<Vec<&str>> {
        let schema = DFSchema::try_from(self.values.schema().as_ref().clone())?;
        let mut left = self.values.clone();
        for filter in filters {
            let filter = filter
                .clone()
                .transform(|e| {
                    Ok(match e {
                        Expr::Column(c) if c.relation.is_some() => {
                            Transformed::yes(Expr::Column(Column::from_name(c.name)))
                        }
                        e => Transformed::no(e),
                    })
                })
                .data()?;
            let filter = state.create_physical_expr(filter, &schema)?;
            // One by one: a filter can fail for values that the ones before it exclude.
            let passes = filter.evaluate(&left)?.into_array(left.num_rows())?;
            left = filter_record_batch(&left, as_boolean_array(&passes)?)?;
        }
        let rows = as_uint32_array(left.column(left.num_columns() - 1))?;
        let rows = rows.values().iter();
        Ok(rows.map(|i| self.names[*i as usize].as_str()).collect())
    }
}

/// The values of a partition column, which the metastore has as text.
fn parse(texts: StringArray, field: &Field) -> Result<ArrayRef> {
    let values = cast(&texts, field.data_type())?;
    // What can't be read becomes null.
    if let Some(i) = (0..texts.len()).find(|i| values.is_null(*i) && texts.is_valid(*i)) {
        return exec_err!(
            "A partition has the value '{}' for {}, which is not a {}",
            texts.value(i),
            field.name(),
            field.data_type()
        );
    }
    Ok(values)
}

/// Hive writes characters that can't be in a path as `%` and two hexadecimal digits.
fn unescape(value: &str) -> String {
    if !value.contains('%') {
        return value.to_string();
    }
    let bytes = value.as_bytes();
    let mut result = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let code = (bytes[i] == b'%')
            .then(|| bytes.get(i + 1..i + 3))
            .flatten();
        let code = code.and_then(|code| hex::decode(code).ok());
        match code {
            Some(code) => {
                result.extend(code);
                i += 3;
            }
            None => {
                result.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&result).into_owned()
}

/// A directory of files that have the same values in the partition columns.
pub struct Directory {
    pub location: String,
    pub values: Struct,
    /// What is known about each partition column in all files there.
    pub bounds: Vec<Option<ColumnBounds>>,
}

/// The directories of partitions that the metastore has returned.
pub fn directories(definition: &Definition, partitions: Vec<Partition>) -> Result<Vec<Directory>> {
    let schema = definition.partition_schema();
    let mut columns = vec![Vec::with_capacity(partitions.len()); schema.fields().len()];
    for partition in &partitions {
        let values = &partition.values;
        if values.len() != columns.len() {
            return exec_err!("The metastore has a partition with the values {values:?}");
        }
        for (column, value) in columns.iter_mut().zip(values) {
            column.push((value != NULL).then_some(value.as_str()));
        }
    }
    let columns = schema.fields().iter().zip(columns);
    let columns = columns
        .map(|(field, texts)| parse(texts.into(), field))
        .collect::<Result<Vec<_>>>()?;
    let mut locations = HashSet::new();
    let mut directories = Vec::with_capacity(partitions.len());
    for (row, partition) in partitions.into_iter().enumerate() {
        if !is_parquet(&partition.sd) {
            return plan_err!(
                "Can't read the partition {:?} of the Hive table {}.{}: it has the input format '{}', and only Parquet is supported",
                partition.values,
                definition.database,
                definition.name,
                partition.sd.input_format
            );
        }
        let Some(location) = partition.sd.location.filter(|l| !l.is_empty()) else {
            return exec_err!(
                "The metastore has no location for the partition {:?} of the Hive table {}.{}",
                partition.values,
                definition.database,
                definition.name
            );
        };
        // The metastore repeats a partition if its name was asked for twice.
        if !locations.insert((location.clone(), partition.values)) {
            continue;
        }
        let values = columns.iter();
        let values = values.map(|column| ScalarValue::try_from_array(column, row));
        let values = values.collect::<Result<Vec<_>>>()?;
        directories.push(Directory {
            location,
            bounds: values.iter().map(bounds).collect(),
            values: values
                .into_iter()
                .map(literal)
                .collect::<Result<Struct>>()?,
        });
    }
    Ok(directories)
}

fn bounds(value: &ScalarValue) -> Option<ColumnBounds> {
    if value.is_null() {
        return Some(ColumnBounds::only_nulls());
    }
    let value = match value {
        ScalarValue::Decimal128(Some(v), precision, scale) => {
            let data_type = PrimitiveType::Decimal {
                precision: u32::from(*precision),
                scale: u32::try_from(*scale).ok()?,
            };
            Datum::try_from_bytes(&v.to_be_bytes(), data_type).ok()?
        }
        value => datum(value)?,
    };
    Some(ColumnBounds::between(value.clone(), value, false))
}

fn literal(value: ScalarValue) -> Result<Option<Literal>> {
    Ok(match value {
        value if value.is_null() => None,
        ScalarValue::Boolean(Some(v)) => Some(Literal::bool(v)),
        ScalarValue::Int32(Some(v)) => Some(Literal::int(v)),
        ScalarValue::Int64(Some(v)) => Some(Literal::long(v)),
        ScalarValue::Float32(Some(v)) => Some(Literal::float(v)),
        ScalarValue::Float64(Some(v)) => Some(Literal::double(v)),
        ScalarValue::Utf8(Some(v)) => Some(Literal::string(v)),
        ScalarValue::Date32(Some(v)) => Some(Literal::date(v)),
        ScalarValue::TimestampMicrosecond(Some(v), _) => Some(Literal::timestamp(v)),
        ScalarValue::Decimal128(Some(v), _, _) => Some(Literal::decimal(v)),
        value => return exec_err!("Partitions can't have the value {value}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::hive_tables::definition::tests::table;
    use datafusion::functions::expr_fn::concat;
    use datafusion::functions_aggregate::expr_fn::max;
    use datafusion::prelude::{col, lit, SessionContext};
    use std::sync::Arc;

    fn definition() -> Definition {
        let partitions = [("bucket", "int"), ("date", "date"), ("hour", "string")];
        Definition::try_new(&table(&[("id", "bigint")], &partitions, "s3://b/t")).unwrap()
    }

    fn date(days: i32) -> Expr {
        lit(ScalarValue::Date32(Some(days)))
    }

    #[test]
    fn partitions_are_selected_by_filters() {
        let names = [
            "bucket=1/date=1970-01-02/hour=1970-01-02T10%3A00",
            "bucket=1/date=1970-01-03/hour=100%",
            "bucket=2/date=1970-01-03/hour=__HIVE_DEFAULT_PARTITION__",
        ];
        let names = names.map(str::to_string);
        let list = PartitionList::try_new(&definition(), names.to_vec()).unwrap();
        let state = SessionContext::new().state();
        let select = |filters: &[Expr]| {
            let selected = list.select(&state, filters).unwrap();
            let selected = selected.iter().map(|s| names.iter().position(|n| n == s));
            selected.map(Option::unwrap).collect::<Vec<_>>()
        };
        assert_eq!(select(&[]), [0, 1, 2]);
        assert_eq!(select(&[col("t.date").gt(date(1))]), [1, 2]);
        let hour = concat(vec![col("hour"), lit(":00")]);
        let filters = [
            col("bucket").eq(lit(1)),
            hour.eq(lit("1970-01-02T10:00:00")),
        ];
        assert_eq!(select(&filters), [0]);
        assert_eq!(select(&[col("hour").eq(lit("100%"))]), [1]);
        assert_eq!(select(&[col("hour").is_null()]), [2]);
        assert_eq!(select(&[col("bucket").eq(lit(3))]), [0; 0]);

        for name in ["bucket=1", "bucket=x/date=1970-01-02/hour=1", "a/b/c"] {
            assert!(PartitionList::try_new(&definition(), vec![name.to_string()]).is_err());
        }
    }

    #[test]
    fn bounds_of_values() {
        for value in [
            ScalarValue::Decimal128(Some(-1250), 10, 2),
            ScalarValue::Decimal128(Some(10_i128.pow(30)), 38, 4),
            ScalarValue::Date32(Some(1)),
        ] {
            let found = bounds(&value).unwrap();
            let range = found.range(&value.data_type());
            assert_eq!(range, Some((value.clone(), value)));
        }
    }

    #[test]
    fn filters_of_partitions() {
        let schema = definition().partition_schema();
        let is_of = |filter: Expr| is_of_partitions(&filter, &schema);
        assert!(is_of(col("date").gt(date(1)).or(col("hour").is_null())));
        assert!(!is_of(col("date").gt(date(1)).or(col("id").is_null())));
        assert!(!is_of(lit(true)));
        let query = SessionContext::new().read_empty().unwrap();
        let query = query.aggregate(vec![], vec![max(lit(1))]).unwrap();
        let query = Arc::new(query.into_unoptimized_plan());
        assert!(!is_of(
            col("bucket").eq(datafusion::logical_expr::scalar_subquery(query))
        ));
    }

    #[test]
    fn directories_have_the_values_of_partitions() {
        let partition = |values: [&str; 3], location: &str| {
            let mut partition = Partition::default();
            partition.values = values.map(str::to_string).to_vec();
            partition.sd = table(&[("id", "bigint")], &[], location).sd;
            partition
        };
        let found = directories(
            &definition(),
            vec![
                partition(["1", "1970-01-02", "a:b"], "s3://b/1"),
                partition(["1", "1970-01-02", "a:b"], "s3://b/1"),
                partition(["2", NULL, NULL], "s3://b/2"),
            ],
        );
        let found = found.unwrap();
        let locations = found.iter().map(|d| d.location.as_str());
        assert_eq!(locations.collect::<Vec<_>>(), ["s3://b/1", "s3://b/2"]);
        let values = [Literal::int(1), Literal::date(1), Literal::string("a:b")];
        assert_eq!(found[0].values, Struct::from_iter(values.map(Some)));
        assert_eq!(
            found[1].values,
            Struct::from_iter([Some(Literal::int(2)), None, None])
        );
        assert!(found[1].bounds[2].as_ref().unwrap().is_only_null());

        let error = |partition| {
            let error = directories(&definition(), vec![partition]).err().unwrap();
            error.to_string()
        };
        let mut text = partition(["1", "1970-01-02", "a"], "s3://b/1");
        text.sd.input_format = "org.apache.hadoop.mapred.TextInputFormat".to_string();
        assert!(error(text).contains("only Parquet is supported"));
        assert!(error(partition(["x", "1970-01-02", "a"], "s3://b/1")).contains("'x' for bucket"));
        assert!(error(partition(["1", "1970-01-02", "a"], "")).contains("no location"));
    }
}
