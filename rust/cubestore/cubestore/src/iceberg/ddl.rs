use crate::iceberg::output::is_fixed;
use crate::queryplanner::numeric_ops::stored_decimal;
use crate::CubeError;
use datafusion::arrow::datatypes::{DataType as ArrowType, Field, Schema as ArrowSchema, TimeUnit};
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::metadata_columns::is_metadata_column_name;
use iceberg::spec::{
    FormatVersion, NestedField, PartitionField, PrimitiveType, Schema, TableProperties, Transform,
    Type, UnboundPartitionSpec,
};
use iceberg::TableCreation;
use sqlparser::ast::{
    ColumnDef, ColumnOption, CreateTable, CreateTableOptions, DataType, ExactNumberInfo, Expr,
    FunctionArg, FunctionArgExpr, FunctionArguments, SqlOption, TimezoneInfo, Value, ValueWithSpan,
};
use std::collections::HashMap;

/// Where the Iceberg format starts to count partition fields.
const FIRST_PARTITION_FIELD_ID: i32 = 1000;

/// Option of `WITH (...)` that is not a table property.
pub const LOCATION_OPTION: &str = "location";

/// Option of `WITH (...)` with the metadata file of a table that already exists.
pub const METADATA_LOCATION_OPTION: &str = "metadata_location";

/// How Arrow tells UUIDs from other values of 16 bytes.
const EXTENSION_KEY: &str = "ARROW:extension:name";
const UUID_EXTENSION: &str = "arrow.uuid";

/// Decimals without a precision, as Cube Store defines them.
const DEFAULT_DECIMAL: (u32, u32) = (18, 5);

/// Options of `WITH (...)` that decide where the files of a table go.
pub const LOCATION_OPTIONS: &[&str] = &[
    LOCATION_OPTION,
    METADATA_LOCATION_OPTION,
    TableProperties::PROPERTY_WRITE_METADATA_PATH,
    TableProperties::PROPERTY_WRITE_DATA_LOCATION,
    TableProperties::PROPERTY_WRITE_FOLDER_STORAGE_LOCATION,
    TableProperties::PROPERTY_WRITE_OBJECT_STORAGE_LOCATION,
];

/// Tables of `OWN_SOURCE` can't share files, because dropping one deletes them.
pub fn check_has_no_location(statement: &CreateTable) -> Result<(), CubeError> {
    let properties = table_properties(&statement.table_options)?;
    let mut options = LOCATION_OPTIONS.iter();
    match options.find(|name| properties.contains_key(**name)) {
        Some(name) => Err(CubeError::user(format!(
            "Cube Store chooses where to keep this table, so {} is not supported. To choose it yourself, create the table in a source created with CREATE SOURCE OR UPDATE ... AS 'iceberg'.",
            name
        ))),
        None => Ok(()),
    }
}

/// The metadata file of the existing table that a `CREATE TABLE` adds to the catalog. Everything
/// else about the table is in that file.
pub fn metadata_location(statement: &CreateTable) -> Result<Option<String>, CubeError> {
    let mut properties = table_properties(&statement.table_options)?;
    let Some(location) = properties.remove(METADATA_LOCATION_OPTION) else {
        return Ok(None);
    };
    let describes_table = !statement.columns.is_empty()
        || !statement.constraints.is_empty()
        || statement.like.is_some()
        || statement.query.is_some()
        || statement.partition_by.is_some();
    if describes_table || !properties.is_empty() {
        return Err(CubeError::user(format!(
            "CREATE TABLE with {} takes everything else from that file. Remove the columns, AS, PARTITION BY and other options.",
            METADATA_LOCATION_OPTION
        )));
    }
    Ok(Some(location))
}

/// Describes the table of a `CREATE TABLE`, whose columns come from the statement or, for
/// `CREATE TABLE ... AS`, from the query.
pub fn table_creation(
    statement: &CreateTable,
    name: String,
    query_schema: Option<&ArrowSchema>,
) -> Result<TableCreation, CubeError> {
    if !statement.constraints.is_empty() || statement.like.is_some() {
        return Err(CubeError::user(
            "Iceberg tables don't support constraints and LIKE in CREATE TABLE".to_string(),
        ));
    }
    let schema = match query_schema {
        Some(_) if !statement.columns.is_empty() => {
            return Err(CubeError::user(
                "CREATE TABLE ... AS takes the columns of an iceberg table from the query. Remove the column list."
                    .to_string(),
            ))
        }
        Some(schema) => schema_of_query(schema)?,
        None => schema_of_columns(&statement.columns)?,
    };
    let mut names = schema.as_struct().fields().iter().map(|f| &f.name);
    if let Some(name) = names.find(|name| is_metadata_column_name(name)) {
        return Err(CubeError::user(format!(
            "Iceberg tables can't have a column '{}', because its name is reserved",
            name
        )));
    }
    let partition_spec = statement
        .partition_by
        .as_deref()
        .map(|expr| partition_spec(expr, &schema))
        .transpose()?;
    let mut properties = table_properties(&statement.table_options)?;
    let location = properties.remove(LOCATION_OPTION);
    let format_version = properties.remove(TableProperties::PROPERTY_FORMAT_VERSION);
    let format_version = match format_version.as_deref() {
        None | Some("2") => FormatVersion::V2,
        Some("3") => FormatVersion::V3,
        Some(version) => {
            return Err(CubeError::user(format!(
                "Iceberg tables can't be created with format version {}, only with 2 or 3",
                version
            )))
        }
    };
    if partition_spec.is_some() {
        let (name, value) = sorted_partitioned_writes();
        properties.entry(name).or_insert(value);
    }
    Ok(TableCreation::builder()
        .name(name)
        .location_opt(location)
        .schema(schema)
        .partition_spec_opt(partition_spec)
        .properties(properties)
        .format_version(format_version)
        .build())
}

/// The property that makes writes sort rows by partition first, which can spill to disk. Otherwise
/// they keep a file open for every partition they meet, all in memory.
pub fn sorted_partitioned_writes() -> (String, String) {
    let name = TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED;
    (name.to_string(), "false".to_string())
}

fn schema_of_columns(columns: &[ColumnDef]) -> Result<Schema, CubeError> {
    if columns.is_empty() {
        return Err(CubeError::user(
            "An iceberg table needs at least one column".to_string(),
        ));
    }
    let mut fields = Vec::with_capacity(columns.len());
    for (i, column) in columns.iter().enumerate() {
        let mut required = false;
        let mut doc = None;
        for option in &column.options {
            match &option.option {
                ColumnOption::NotNull => required = true,
                ColumnOption::Null => required = false,
                ColumnOption::Comment(comment) => doc = Some(comment.clone()),
                x => {
                    return Err(CubeError::user(format!(
                        "Unsupported option of iceberg column '{}': {}",
                        column.name, x
                    )))
                }
            }
        }
        let field_type = column_type(&column.data_type).ok_or_else(|| {
            CubeError::user(format!(
                "Unsupported type of iceberg column '{}': {}",
                column.name, column.data_type
            ))
        })?;
        let mut field = NestedField::new(
            i as i32 + 1,
            &column.name.value,
            Type::Primitive(field_type),
            required,
        );
        if let Some(doc) = doc {
            field = field.with_doc(doc);
        }
        fields.push(field.into());
    }
    Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(invalid)
}

pub fn column_type(data_type: &DataType) -> Option<PrimitiveType> {
    Some(match data_type {
        DataType::Boolean | DataType::Bool => PrimitiveType::Boolean,
        DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int(_)
        | DataType::Integer(_)
        | DataType::Int32 => PrimitiveType::Int,
        DataType::BigInt(_) | DataType::Int64 => PrimitiveType::Long,
        DataType::Real | DataType::Float4 | DataType::Float32 => PrimitiveType::Float,
        // As in Postgres, the precision is in bits, and FLOAT on its own is a double.
        DataType::Float(ExactNumberInfo::Precision(1..=24)) => PrimitiveType::Float,
        DataType::Float(ExactNumberInfo::None | ExactNumberInfo::Precision(25..=53))
        | DataType::Double(_)
        | DataType::DoublePrecision
        | DataType::Float8
        | DataType::Float64 => PrimitiveType::Double,
        DataType::Decimal(info) | DataType::Numeric(info) => {
            let (precision, scale) = match info {
                ExactNumberInfo::None => DEFAULT_DECIMAL,
                ExactNumberInfo::Precision(p) => (u32::try_from(*p).ok()?, 0),
                ExactNumberInfo::PrecisionAndScale(p, s) => {
                    (u32::try_from(*p).ok()?, u32::try_from(*s).ok()?)
                }
            };
            if !(1..=38).contains(&precision) || scale > precision {
                return None;
            }
            PrimitiveType::Decimal { precision, scale }
        }
        DataType::Text
        | DataType::String(_)
        | DataType::Varchar(_)
        | DataType::Char(_)
        | DataType::Character(_)
        | DataType::CharacterVarying(_)
        | DataType::CharVarying(_) => PrimitiveType::String,
        DataType::Date => PrimitiveType::Date,
        DataType::Time(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            PrimitiveType::Time
        }
        DataType::Timestamp(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone)
        | DataType::Datetime(_) => PrimitiveType::Timestamp,
        DataType::Timestamp(_, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => {
            PrimitiveType::Timestamptz
        }
        DataType::Binary(_) | DataType::Varbinary(_) | DataType::Bytea | DataType::Blob(_) => {
            PrimitiveType::Binary
        }
        _ => return None,
    })
}

pub fn schema_of_query(schema: &ArrowSchema) -> Result<Schema, CubeError> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            // That this result has no NULL doesn't mean that later rows can't.
            let stored = Field::new(field.name(), stored_type(field.data_type()), true);
            if *stored.data_type() == ArrowType::FixedSizeBinary(16) && !is_fixed(field) {
                stored.with_metadata([(EXTENSION_KEY.into(), UUID_EXTENSION.into())].into())
            } else {
                stored
            }
        })
        .collect::<Vec<_>>();
    arrow_schema_to_schema_auto_assign_ids(&ArrowSchema::new(fields)).map_err(invalid)
}

/// The type to store values of a query in. Iceberg has fewer types than queries produce.
fn stored_type(data_type: &ArrowType) -> ArrowType {
    match data_type {
        ArrowType::Null | ArrowType::Utf8View | ArrowType::LargeUtf8 => ArrowType::Utf8,
        ArrowType::Int8 | ArrowType::Int16 | ArrowType::UInt8 | ArrowType::UInt16 => {
            ArrowType::Int32
        }
        ArrowType::UInt32 | ArrowType::UInt64 => ArrowType::Int64,
        ArrowType::Float16 => ArrowType::Float32,
        ArrowType::Decimal256(precision, scale) => stored_decimal(*precision, *scale),
        ArrowType::Date64 => ArrowType::Date32,
        ArrowType::Time32(_) | ArrowType::Time64(_) => ArrowType::Time64(TimeUnit::Microsecond),
        ArrowType::Timestamp(_, zone) => ArrowType::Timestamp(
            TimeUnit::Microsecond,
            zone.as_ref().map(|_| "+00:00".into()),
        ),
        ArrowType::BinaryView => ArrowType::LargeBinary,
        ArrowType::Dictionary(_, value) => stored_type(value),
        t => t.clone(),
    }
}

fn table_properties(options: &CreateTableOptions) -> Result<HashMap<String, String>, CubeError> {
    let options = match options {
        CreateTableOptions::None => return Ok(HashMap::new()),
        CreateTableOptions::With(options) | CreateTableOptions::TableProperties(options) => options,
        x => {
            return Err(CubeError::user(format!(
                "Unsupported options of an iceberg table: {}",
                x
            )))
        }
    };
    options_of_statement(options)
}

pub fn options_of_statement(options: &[SqlOption]) -> Result<HashMap<String, String>, CubeError> {
    unique_options(options.iter().map(|option| {
        let (name, value) = property(option)?;
        Ok((property_name(&name), value))
    }))
}

/// Options of the statement, unlike table properties, can be in any case.
pub fn property_name(name: &str) -> String {
    let options = [
        LOCATION_OPTION,
        METADATA_LOCATION_OPTION,
        TableProperties::PROPERTY_FORMAT_VERSION,
    ];
    let option = options.into_iter().find(|o| name.eq_ignore_ascii_case(o));
    option.unwrap_or(name).to_string()
}

/// Collects options and refuses a name that is there twice.
pub fn unique_options(
    options: impl Iterator<Item = Result<(String, String), CubeError>>,
) -> Result<HashMap<String, String>, CubeError> {
    let mut unique = HashMap::new();
    for option in options {
        let (name, value) = option?;
        if unique.contains_key(&name) {
            return Err(CubeError::user(format!(
                "Iceberg option '{}' is set twice",
                name
            )));
        }
        unique.insert(name, value);
    }
    Ok(unique)
}

/// Reads `name = value`, where the value is a string, a number or a boolean.
pub fn property(option: &SqlOption) -> Result<(String, String), CubeError> {
    let SqlOption::KeyValue { key, value } = option else {
        return Err(CubeError::user(format!(
            "Expected `name = value` as an iceberg option, got '{}'",
            option
        )));
    };
    Ok((key.value.clone(), property_value(&key.value, value)?))
}

pub fn property_value(name: &str, value: &Expr) -> Result<String, CubeError> {
    let text = match value {
        Expr::Value(ValueWithSpan { value, .. }) => match value {
            Value::SingleQuotedString(s) => Some(s.clone()),
            Value::Boolean(b) => Some(b.to_string()),
            Value::Number(n, _) => Some(n.clone()),
            _ => None,
        },
        _ => None,
    };
    text.ok_or_else(|| {
        CubeError::user(format!(
            "Iceberg option '{}' must be a string, a number or a boolean",
            name
        ))
    })
}

/// Reads `PARTITION BY (city, month(created_at), bucket(16, id))`.
fn partition_spec(expr: &Expr, schema: &Schema) -> Result<UnboundPartitionSpec, CubeError> {
    let items = match expr {
        Expr::Tuple(items) => items.iter().collect(),
        Expr::Nested(item) => vec![item.as_ref()],
        item => vec![item],
    };
    let fields = partition_fields(items, schema)?;
    unbound_spec(0, fields).map_err(invalid)
}

/// Spec and field ids are optional for the library, but other catalogs are free to refuse a spec
/// without them, as Iceberg's Java code does.
pub fn unbound_spec(
    spec_id: i32,
    fields: impl IntoIterator<Item = PartitionField>,
) -> iceberg::Result<UnboundPartitionSpec> {
    let fields = fields.into_iter().map(PartitionField::into_unbound);
    let spec = UnboundPartitionSpec::builder().with_spec_id(spec_id);
    Ok(spec.add_partition_fields(fields)?.build())
}

/// The partition fields of a new table, one per item of `PARTITION BY`.
pub fn partition_fields<'a>(
    items: impl IntoIterator<Item = &'a Expr>,
    schema: &Schema,
) -> Result<Vec<PartitionField>, CubeError> {
    let items = (FIRST_PARTITION_FIELD_ID..).zip(items);
    let fields = items.map(|(field_id, item)| {
        let (column, transform, suffix) = partition_field(item).ok_or_else(|| {
            CubeError::user(format!(
                "Unsupported partitioning '{}'. Use a column, or year, month, day or hour of it, bucket(count, column) or truncate(width, column).",
                item
            ))
        })?;
        let source_id = schema.field_id_by_name(column).ok_or_else(|| {
            CubeError::user(format!("Partition column '{}' is not in the table", column))
        })?;
        let name = match suffix {
            Some(suffix) => format!("{}_{}", column, suffix),
            None => column.to_string(),
        };
        Ok(PartitionField {
            source_id,
            field_id,
            name,
            transform,
        })
    });
    fields.collect()
}

/// The column, its transform and what the name of the partition field ends with.
fn partition_field(expr: &Expr) -> Option<(&str, Transform, Option<&'static str>)> {
    let function = match expr {
        Expr::Identifier(column) => return Some((&column.value, Transform::Identity, None)),
        Expr::Function(function) => function,
        _ => return None,
    };
    let FunctionArguments::List(arguments) = &function.args else {
        return None;
    };
    let arguments = arguments
        .args
        .iter()
        .map(|argument| match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let name = function.name.to_string().to_ascii_lowercase();
    match (name.as_str(), arguments.as_slice()) {
        (name, [Expr::Identifier(column)]) => {
            let (transform, suffix) = match name {
                "year" => (Transform::Year, "year"),
                "month" => (Transform::Month, "month"),
                "day" => (Transform::Day, "day"),
                "hour" => (Transform::Hour, "hour"),
                _ => return None,
            };
            Some((&column.value, transform, Some(suffix)))
        }
        (name, [Expr::Value(number), Expr::Identifier(column)]) => {
            let Value::Number(number, _) = &number.value else {
                return None;
            };
            let number = number.parse::<u32>().ok().filter(|n| *n > 0)?;
            let (transform, suffix) = match name {
                "bucket" => (Transform::Bucket(number), "bucket"),
                "truncate" => (Transform::Truncate(number), "trunc"),
                _ => return None,
            };
            Some((&column.value, transform, Some(suffix)))
        }
        _ => None,
    }
}

pub fn invalid(error: iceberg::Error) -> CubeError {
    CubeError::user(format!("Invalid iceberg table: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::output::mark_fixed;
    use crate::sql::parser::{CubeStoreParser, Statement};
    use sqlparser::ast::Statement as SqlStatement;

    fn create(sql: &str) -> Result<TableCreation, CubeError> {
        create_as(sql, None)
    }

    fn create_as(sql: &str, query: Option<&ArrowSchema>) -> Result<TableCreation, CubeError> {
        match CubeStoreParser::new(sql, None)?.parse_statement()? {
            Statement::CreateTable {
                create_table: SqlStatement::CreateTable(statement),
                ..
            } => table_creation(&statement, "t".to_string(), query),
            s => panic!("Expected CREATE TABLE, got {:?}", s),
        }
    }

    #[test]
    fn format_version() {
        let version = |options: &str| {
            let table = create(&format!("CREATE TABLE lake.db.t (a INT) {}", options))?;
            assert!(table.properties.is_empty());
            Ok::<_, CubeError>(table.format_version)
        };
        assert_eq!(version("").unwrap(), FormatVersion::V2);
        for (value, expected) in [("2", FormatVersion::V2), ("'3'", FormatVersion::V3)] {
            let options = format!("WITH (\"format-version\" = {})", value);
            assert_eq!(version(&options).unwrap(), expected);
        }
        for value in ["1", "4", "'v3'"] {
            let error = version(&format!("WITH (\"format-version\" = {})", value)).unwrap_err();
            assert!(error.message.contains("only with 2 or 3"));
        }
    }

    #[test]
    fn columns() {
        let table = create(
            "CREATE TABLE lake.db.t (a INT NOT NULL, b bigint, c decimal(10, 2), d varchar(5), e timestamp, f timestamp with time zone, g date, h double, i boolean)",
        )
        .unwrap();
        let fields = table.schema.as_struct().fields();
        let types = fields.iter().map(|f| f.field_type.to_string());
        assert_eq!(
            types.collect::<Vec<_>>(),
            [
                "int",
                "long",
                "decimal(10, 2)",
                "string",
                "timestamp",
                "timestamptz",
                "date",
                "double",
                "boolean"
            ]
        );
        assert!(fields[0].required && !fields[1].required);
        for (name, expected) in [
            ("real", "float"),
            ("float4", "float"),
            ("float(24)", "float"),
            ("float", "double"),
            ("float(25)", "double"),
            ("float(53)", "double"),
            ("float8", "double"),
        ] {
            let table = create(&format!("CREATE TABLE lake.db.t (a {})", name)).unwrap();
            let field = &table.schema.as_struct().fields()[0];
            assert_eq!(field.field_type.to_string(), expected, "{}", name);
        }
        for (columns, error) in [
            ("a json", "Unsupported type"),
            ("a float(54)", "Unsupported type"),
            ("a decimal(50, 2)", "Unsupported type"),
            ("a int primary key", "Unsupported option"),
        ] {
            let sql = format!("CREATE TABLE lake.db.t ({})", columns);
            let message = create(&sql).unwrap_err().message;
            assert!(message.contains(error), "{}: {}", columns, message);
        }
    }

    #[test]
    fn columns_of_a_query() {
        let dictionary = |value| ArrowType::Dictionary(Box::new(ArrowType::Int32), Box::new(value));
        let (types, expected): (Vec<_>, Vec<_>) = [
            (ArrowType::Null, "string"),
            (ArrowType::Utf8View, "string"),
            (ArrowType::LargeUtf8, "string"),
            (ArrowType::Boolean, "boolean"),
            (ArrowType::Int8, "int"),
            (ArrowType::Int16, "int"),
            (ArrowType::Int32, "int"),
            (ArrowType::Int64, "long"),
            (ArrowType::UInt8, "int"),
            (ArrowType::UInt16, "int"),
            (ArrowType::UInt32, "long"),
            (ArrowType::UInt64, "long"),
            (ArrowType::Float16, "float"),
            (ArrowType::Float32, "float"),
            (ArrowType::Float64, "double"),
            (ArrowType::Decimal128(12, 3), "decimal(12, 3)"),
            (ArrowType::Date32, "date"),
            (ArrowType::Date64, "date"),
            (ArrowType::Time32(TimeUnit::Second), "time"),
            (ArrowType::Time64(TimeUnit::Nanosecond), "time"),
            (
                ArrowType::Timestamp(TimeUnit::Nanosecond, None),
                "timestamp",
            ),
            (
                ArrowType::Timestamp(TimeUnit::Millisecond, Some("Europe/Oslo".into())),
                "timestamptz",
            ),
            (ArrowType::Binary, "binary"),
            (ArrowType::BinaryView, "binary"),
            (dictionary(ArrowType::Utf8), "string"),
            (dictionary(ArrowType::UInt16), "int"),
            (ArrowType::FixedSizeBinary(16), "uuid"),
            (ArrowType::FixedSizeBinary(8), "fixed(8)"),
        ]
        .into_iter()
        .unzip();
        let fields = types.into_iter().enumerate();
        let query = ArrowSchema::new(
            fields
                .map(|(i, t)| Field::new(format!("c{}", i), t, true))
                .collect::<Vec<_>>(),
        );
        let table = create_as("CREATE TABLE lake.db.t AS SELECT 1", Some(&query)).unwrap();
        let fields = table.schema.as_struct().fields();
        let types = fields.iter().map(|f| f.field_type.to_string());
        assert_eq!(types.collect::<Vec<_>>(), expected);

        let digest = mark_fixed(Field::new("c", ArrowType::FixedSizeBinary(16), true));
        let schema = schema_of_query(&ArrowSchema::new(vec![digest])).unwrap();
        let digest = &schema.as_struct().fields()[0];
        assert_eq!(digest.field_type.to_string(), "fixed(16)");
    }

    #[test]
    fn partitioning_and_properties() {
        let both = "CREATE TABLE lake.db.t (id int) WITH (a = 'b') TBLPROPERTIES (c = 'd')";
        create(both).unwrap_err();
        for twice in [
            "a = 'b', a = 'c'",
            "location = 's3://b/1', LOCATION = 's3://b/2'",
        ] {
            let sql = format!("CREATE TABLE lake.db.t (id int) WITH ({})", twice);
            let message = create(&sql).unwrap_err().message;
            assert!(message.contains("is set twice"), "{}", message);
        }
        let properties = create("CREATE TABLE lake.db.t (id int) TBLPROPERTIES (c = 'd')");
        let properties = properties.unwrap().properties;
        assert_eq!(properties["c"], "d");
        let fanout = TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED;
        assert!(!properties.contains_key(fanout));
        let sql = format!(
            "CREATE TABLE lake.db.t (id int) WITH (LOCATION = 's3://b/u', \"{}\" = true) PARTITION BY (id)",
            fanout
        );
        let table = create(&sql).unwrap();
        assert_eq!(table.properties[fanout], "true");
        assert_eq!(table.location.as_deref(), Some("s3://b/u"));
        assert_eq!(table.properties.len(), 1);

        let table = create(
            "CREATE TABLE lake.db.t (id bigint, city text, at timestamp) WITH (location = 's3://b/t', \"write.parquet.compression-codec\" = 'zstd') PARTITION BY (city, day(at), bucket(16, id), truncate(2, city))",
        )
        .unwrap();
        assert_eq!(table.location.as_deref(), Some("s3://b/t"));
        assert_eq!(table.properties["write.parquet.compression-codec"], "zstd");
        assert!(!table.properties.contains_key("location"));
        assert_eq!(table.properties[fanout], "false");
        let spec = table.partition_spec.unwrap();
        assert_eq!(spec.spec_id(), Some(0));
        let ids = spec.fields().iter().map(|f| f.field_id());
        assert_eq!(ids.collect::<Vec<_>>(), [1000, 1001, 1002, 1003].map(Some));
        let fields = spec.fields().iter();
        assert_eq!(
            fields
                .map(|f| (f.name().to_string(), f.transform().to_string()))
                .collect::<Vec<_>>(),
            [
                ("city", "identity"),
                ("at_day", "day"),
                ("id_bucket", "bucket[16]"),
                ("city_trunc", "truncate[2]"),
            ]
            .map(|(name, transform)| (name.to_string(), transform.to_string()))
        );

        for (partitioning, error) in [
            ("(missing)", "is not in the table"),
            ("(id + 1)", "Unsupported partitioning"),
            ("(bucket(0, id))", "Unsupported partitioning"),
        ] {
            let sql = format!(
                "CREATE TABLE lake.db.t (id int) PARTITION BY {}",
                partitioning
            );
            let message = create(&sql).unwrap_err().message;
            assert!(message.contains(error), "{}: {}", partitioning, message);
        }
    }
}
