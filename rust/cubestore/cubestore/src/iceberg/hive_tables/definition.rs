use crate::iceberg::hive_tables::types::{parse_type, FieldIds};
use crate::iceberg::table::arrow_schema;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use hive_metastore::model::{StorageDescriptor, Table};
use iceberg::spec::{
    NestedField, PartitionSpec, PartitionSpecRef, PrimitiveType, Schema, SchemaRef, Transform, Type,
};
use iceberg::{Error, ErrorKind, Result};
use std::sync::Arc;

/// What the metastore says about a table.
#[derive(Debug)]
pub struct Definition {
    pub database: String,
    pub name: String,
    pub location: String,
    /// The columns of the files, and after them those of the partitions.
    pub schema: SchemaRef,
    pub arrow_schema: ArrowSchemaRef,
    pub partition_spec: PartitionSpecRef,
    /// How many columns at the end of the schema are those of the partitions.
    pub partition_columns: usize,
}

/// Why a table that isn't in the Iceberg format can't be read. `None` if it can.
pub fn refusal(table: &Table) -> Option<String> {
    let parameter = |name: &str| table.parameters.get(name).map(|v| v.to_ascii_lowercase());
    let is = |name: &str, value: &str| parameter(name).as_deref() == Some(value);
    if table.table_type.to_ascii_uppercase().contains("VIEW") {
        return Some("it is a view".to_string());
    }
    for format in ["delta", "hudi"] {
        if is("spark.sql.sources.provider", format)
            || is("table_type", format)
            || table.sd.input_format.to_ascii_lowercase().contains(format)
        {
            return Some(format!("tables in the {} format are not supported", format));
        }
    }
    if is("transactional", "true") {
        return Some("transactional tables of Hive are not supported".to_string());
    }
    if !is_parquet(&table.sd) {
        return Some(format!(
            "only tables of Parquet files are supported, and this one has the input format '{}'",
            table.sd.input_format
        ));
    }
    if table.sd.location.as_deref().unwrap_or_default().is_empty() {
        return Some("the metastore has no location for it".to_string());
    }
    None
}

pub fn is_parquet(storage: &StorageDescriptor) -> bool {
    // Not the format alone: tables of links to files have the same serializer.
    let format = &storage.input_format;
    format.ends_with(".MapredParquetInputFormat")
        || format.ends_with(".DeprecatedParquetInputFormat")
}

impl Definition {
    pub fn try_new(table: &Table) -> Result<Self> {
        let unsupported = |reason: String| {
            let message = format!(
                "Can't read the Hive table {}.{}: {}",
                table.db_name, table.table_name, reason
            );
            Error::new(ErrorKind::FeatureUnsupported, message)
        };
        if let Some(reason) = refusal(table) {
            return Err(unsupported(reason));
        }
        let mut ids = FieldIds::default();
        let mut fields = Vec::new();
        for column in &table.sd.columns {
            let id = ids.next();
            match parse_type(&column.field_type, &mut ids) {
                Some(field_type) => {
                    let field = NestedField::optional(id, column.name.to_lowercase(), field_type);
                    fields.push(Arc::new(field));
                }
                // As in Trino, the others can still be read.
                None => log::debug!(
                    "Leaving out column {} of the Hive table {}.{}: its type is {}",
                    column.name,
                    table.db_name,
                    table.table_name,
                    column.field_type
                ),
            }
        }
        for column in &table.partition_keys {
            let id = ids.next();
            let field_type = parse_type(&column.field_type, &mut ids);
            let field_type = field_type.filter(can_partition).ok_or_else(|| {
                unsupported(format!(
                    "its partition column {} has the type {}, which is not supported",
                    column.name, column.field_type
                ))
            })?;
            let field = NestedField::optional(id, column.name.to_lowercase(), field_type);
            fields.push(Arc::new(field));
        }
        let partition_columns = table.partition_keys.len();
        let partition_names = fields[fields.len() - partition_columns..].iter();
        let partition_names = partition_names.map(|f| f.name.clone()).collect::<Vec<_>>();
        let schema = Arc::new(Schema::builder().with_fields(fields).build()?);
        let mut spec = PartitionSpec::builder(schema.clone());
        for name in &partition_names {
            spec = spec.add_partition_field(name, name, Transform::Identity)?;
        }
        let partition_spec = Arc::new(spec.build()?);
        let arrow_schema = arrow_schema(&schema).map_err(|e| unsupported(e.to_string()))?;
        let location = table.sd.location.clone().unwrap_or_default();
        Ok(Self {
            database: table.db_name.clone(),
            name: table.table_name.clone(),
            location,
            schema,
            arrow_schema,
            partition_spec,
            partition_columns,
        })
    }

    /// The columns of the partitions, in the order that the metastore has them.
    pub fn partition_schema(&self) -> datafusion::arrow::datatypes::Schema {
        let fields = self.arrow_schema.fields();
        let first = fields.len() - self.partition_columns;
        datafusion::arrow::datatypes::Schema::new(fields[first..].to_vec())
    }
}

fn can_partition(field_type: &Type) -> bool {
    matches!(field_type, Type::Primitive(t) if *t != PrimitiveType::Binary)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use hive_metastore::model::FieldSchema;

    pub fn table(columns: &[(&str, &str)], partitions: &[(&str, &str)], location: &str) -> Table {
        let fields = |columns: &[(&str, &str)]| {
            let fields = columns.iter().map(|(n, t)| FieldSchema::new(*n, *t));
            fields.collect::<Vec<_>>()
        };
        let storage = StorageDescriptor::builder()
            .columns(fields(columns))
            .location(location)
            .input_format("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
            .build();
        let mut table = Table::builder("db", "t").sd(storage).build();
        table.table_type = "EXTERNAL_TABLE".to_string();
        table.partition_keys = fields(partitions);
        table
    }

    #[test]
    fn columns() {
        let columns = [("Id", "bigint"), ("u", "uniontype<int>"), ("s", "string")];
        let table = table(&columns, &[("Day", "date"), ("hour", "string")], "s3://b/t");
        let definition = Definition::try_new(&table).unwrap();
        let fields = definition.arrow_schema.fields().iter();
        let names = fields.map(|f| f.name().as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["id", "s", "day", "hour"]);
        let partitions = definition.partition_schema();
        assert_eq!(partitions.field(0).name(), "day");
        assert_eq!(definition.partition_spec.fields().len(), 2);
    }

    #[test]
    fn other_formats_are_refused() {
        let table = || table(&[("id", "bigint")], &[], "s3://b/t");
        let message = |table: &Table| Definition::try_new(table).unwrap_err().to_string();

        let mut text = table();
        text.sd.input_format = "org.apache.hadoop.mapred.TextInputFormat".to_string();
        assert!(message(&text).contains("only tables of Parquet files"));

        let mut links = table();
        links.sd.input_format = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat".to_string();
        assert!(message(&links).contains("only tables of Parquet files"));

        let mut view = table();
        view.table_type = "VIRTUAL_VIEW".to_string();
        assert!(message(&view).contains("is a view"));

        for (name, value, expected) in [
            ("transactional", "TRUE", "transactional tables"),
            ("spark.sql.sources.provider", "delta", "delta format"),
            ("spark.sql.sources.provider", "hudi", "hudi format"),
        ] {
            let mut other = table();
            other.parameters.insert(name.to_string(), value.to_string());
            assert!(message(&other).contains(expected), "{}", message(&other));
        }

        let mut nowhere = table();
        nowhere.sd.location = None;
        assert!(message(&nowhere).contains("no location"));
    }
}
