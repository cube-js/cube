use super::*;
use crate::sql::parser::{CubeStoreParser, Statement};
use iceberg::spec::{NullOrder, SortDirection, SortField, SortOrder, TableMetadataBuilder};
use iceberg::TableCreation;
use pretty_assertions::assert_eq;
use sqlparser::ast::Statement as SqlStatement;

fn parse(sql: &str) -> Statement {
    let parser = CubeStoreParser::new(sql, None).unwrap().parse_statement();
    parser.unwrap()
}

fn build(creation: TableCreation) -> TableMetadata {
    let builder = TableMetadataBuilder::from_table_creation(creation).unwrap();
    builder.build().unwrap().metadata
}

/// The table of `CREATE TABLE t (...)`, for example `(a int) PARTITION BY (a)`.
fn table(definition: &str) -> TableMetadata {
    let sql = format!("CREATE TABLE lake.db.t {}", definition);
    let Statement::CreateTable {
        create_table: SqlStatement::CreateTable(statement),
        ..
    } = parse(&sql)
    else {
        panic!("Not a table: {}", sql)
    };
    let mut creation = ddl::table_creation(&statement, "t".to_string(), None).unwrap();
    creation.location = Some("s3://lake/t".to_string());
    build(creation)
}

/// Creation gives the columns their ids level by level, which these already are.
fn nested_table() -> TableMetadata {
    let field = |id, name: &str, t| NestedFieldRef::from(NestedField::optional(id, name, t));
    let int = || Type::Primitive(PrimitiveType::Int);
    let address = StructType::new(vec![field(6, "city", int()), field(7, "zip", int())]);
    let item = StructType::new(vec![field(9, "sku", int())]);
    let list = |id, t| ListType::new(field(id, "element", t));
    let map = MapType::new(
        NestedField::required(10, "key", int()).into(),
        field(11, "value", int()),
    );
    let schema = Schema::builder().with_fields([
        field(1, "id", int()),
        field(2, "address", Type::Struct(address)),
        field(3, "items", Type::List(list(8, Type::Struct(item)))),
        field(4, "counts", Type::Map(map)),
        field(5, "scores", Type::List(list(12, int()))),
    ]);
    let creation = TableCreation::builder()
        .name("t".to_string())
        .location("s3://lake/t".to_string())
        .schema(schema.build().unwrap())
        .build();
    build(creation)
}

fn change(table: &TableMetadata, sql: &str) -> Result<Option<TableMetadata>, CubeError> {
    let sql = format!("ALTER TABLE lake.db.t {}", sql);
    let Statement::AlterTable { alteration, .. } = parse(&sql) else {
        panic!("Not a change: {}", sql)
    };
    let Some(change) = change_metadata(table, &alteration, false)? else {
        return Ok(None);
    };
    for requirement in &change.requirements {
        requirement.check(Some(table)).unwrap();
    }
    let mut builder = table.clone().into_builder(None);
    for update in change.updates {
        builder = update.apply(builder).map_err(ddl::invalid)?;
    }
    Ok(Some(builder.build().map_err(ddl::invalid)?.metadata))
}

fn changed(table: &TableMetadata, sql: &str) -> TableMetadata {
    let changed = change(table, sql).unwrap_or_else(|e| panic!("{}: {}", sql, e));
    changed.unwrap_or_else(|| panic!("{} changed nothing", sql))
}

fn assert_same(table: &TableMetadata, sql: &str) {
    assert!(change(table, sql).unwrap().is_none(), "{}", sql);
}

fn error(table: &TableMetadata, sql: &str) -> String {
    match change(table, sql) {
        Err(e) => e.message,
        Ok(_) => panic!("{} should fail", sql),
    }
}

fn assert_errors(table: &TableMetadata, expected: &[(&str, &str)]) {
    for (sql, expected) in expected {
        let error = error(table, sql);
        assert!(error.contains(expected), "{}: {}", sql, error);
    }
}

/// The columns with their ids, such as `1 a int`.
fn columns(table: &TableMetadata) -> Vec<String> {
    let fields = table.current_schema().as_struct().fields();
    describe(&fields.iter().collect::<Vec<_>>())
}

fn describe(fields: &[&NestedFieldRef]) -> Vec<String> {
    let describe = |field: &&NestedFieldRef| {
        let nested = children(&field.field_type);
        let t = if nested.is_empty() {
            field.field_type.to_string()
        } else {
            format!("({})", describe(&nested).join(", "))
        };
        let required = if field.required { " required" } else { "" };
        format!("{} {} {}{}", field.id, field.name, t, required)
    };
    fields.iter().map(describe).collect()
}

fn partitions(table: &TableMetadata) -> Vec<String> {
    let fields = table.default_partition_spec().fields().iter();
    let describe =
        |f: &PartitionField| format!("{} {} {}({})", f.field_id, f.name, f.transform, f.source_id);
    fields.map(describe).collect()
}

#[test]
fn columns_are_added() {
    let first = table("(a int not null, b text)");
    let added = changed(&first, "ADD COLUMN c decimal(10, 2) COMMENT 'Price'");
    assert_eq!(
        columns(&added),
        ["1 a int required", "2 b string", "3 c decimal(10, 2)"]
    );
    let doc = &added.current_schema().field_by_id(3).unwrap().doc;
    assert_eq!(doc.as_deref(), Some("Price"));
    let added = changed(&added, "ADD COLUMN d date FIRST");
    let added = changed(&added, "ADD COLUMN e bigint AFTER a");
    assert_eq!(
        columns(&added),
        [
            "4 d date",
            "1 a int required",
            "5 e long",
            "2 b string",
            "3 c decimal(10, 2)"
        ]
    );
    assert_eq!(added.last_column_id(), 5);
    assert_same(&added, "ADD COLUMN IF NOT EXISTS e text");
    assert_errors(
        &added,
        &[
            ("ADD COLUMN e text", "'e' already exists"),
            ("ADD COLUMN f int NOT NULL", "can't be added with NOT NULL"),
            ("ADD COLUMN f json", "Unsupported type"),
            ("ADD COLUMN f int AFTER g", "'g' does not exist"),
            ("ADD COLUMN _file text", "is reserved"),
            ("ADD COLUMN f.g int", "'f' does not exist"),
            ("ADD COLUMN a.g int", "is not a struct"),
        ],
    );
}

#[test]
fn columns_are_dropped_and_renamed() {
    let first = table("(a int, b text, c int)");
    let dropped = changed(&first, "DROP COLUMN b");
    assert_eq!(columns(&dropped), ["1 a int", "3 c int"]);
    // A new column doesn't get the values of the old one.
    let again = changed(&dropped, "ADD COLUMN b text");
    assert_eq!(columns(&again), ["1 a int", "3 c int", "4 b string"]);

    let renamed = changed(&first, "RENAME COLUMN a TO d");
    assert_eq!(columns(&renamed), ["1 d int", "2 b string", "3 c int"]);
    let back = changed(&renamed, "RENAME COLUMN d TO a");
    assert_eq!(columns(&back), columns(&first));
    assert_eq!(back.current_schema_id(), first.current_schema_id());
    assert_same(&first, "RENAME COLUMN a TO a");
    assert_same(&first, "DROP COLUMN IF EXISTS d");
    assert_same(&first, "RENAME COLUMN IF EXISTS d TO e");
    assert_errors(
        &first,
        &[
            ("DROP COLUMN d", "'d' does not exist"),
            ("RENAME COLUMN d TO e", "'d' does not exist"),
            ("RENAME COLUMN a TO b", "'b' already exists"),
            ("RENAME COLUMN a TO _pos", "is reserved"),
        ],
    );
    let only = table("(a int)");
    assert_errors(&only, &[("DROP COLUMN a", "it is the only one")]);
}

#[test]
fn columns_that_the_table_needs_stay() {
    let first = table("(a int, b text, c int) PARTITION BY (bucket(4, a))");
    assert_errors(&first, &[("DROP COLUMN a", "is partitioned by it")]);
    let unpartitioned = changed(&first, "SET PARTITION BY ()");
    let error = [("DROP COLUMN a", "was partitioned by it before")];
    assert_errors(&unpartitioned, &error);

    let order = SortOrder::builder()
        .with_sort_field(SortField {
            source_id: 2,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        })
        .build_unbound();
    let sorted = TableCreation::builder()
        .name("t".to_string())
        .location("s3://lake/t".to_string())
        .schema(first.current_schema().as_ref().clone())
        .sort_order(order.unwrap())
        .build();
    let sorted = build(sorted);
    assert_errors(&sorted, &[("DROP COLUMN b", "is sorted by it")]);

    let id = Schema::builder()
        .with_schema_id(1)
        .with_identifier_field_ids([1])
        .with_fields([
            NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "b", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build();
    let creation = TableCreation::builder()
        .name("t".to_string())
        .location("s3://lake/t".to_string())
        .schema(id.unwrap())
        .build();
    let identified = build(creation);
    assert_errors(
        &identified,
        &[
            ("DROP COLUMN a", "it identifies the rows"),
            ("ALTER COLUMN a DROP NOT NULL", "it identifies the rows"),
        ],
    );
    let renamed = changed(&identified, "RENAME COLUMN a TO c");
    let ids = renamed.current_schema().identifier_field_ids();
    assert_eq!(ids.collect::<Vec<_>>(), [1]);
}

#[test]
fn types_are_widened() {
    let first = table("(a int not null, b real, c decimal(10, 2), d text)");
    let wider = changed(&first, "ALTER COLUMN a SET DATA TYPE bigint");
    let wider = changed(&wider, "ALTER COLUMN b TYPE double");
    let wider = changed(&wider, "ALTER COLUMN c SET DATA TYPE decimal(20, 2)");
    let wider = changed(&wider, "ALTER COLUMN a DROP NOT NULL");
    assert_eq!(
        columns(&wider),
        ["1 a long", "2 b double", "3 c decimal(20, 2)", "4 d string"]
    );
    assert_same(&wider, "ALTER COLUMN a SET DATA TYPE bigint");
    assert_same(&wider, "ALTER COLUMN a DROP NOT NULL");
    for (column, data_type) in [
        ("a", "int"),
        ("a", "text"),
        ("b", "real"),
        ("c", "decimal(20, 3)"),
        ("c", "decimal(19, 2)"),
        ("d", "int"),
    ] {
        let sql = format!("ALTER COLUMN {} SET DATA TYPE {}", column, data_type);
        assert_errors(&wider, &[(&sql, "can't change from")]);
    }
}

#[test]
fn defaults_get_the_type_of_their_column() {
    let field = |id, name: &str, t, default: Literal| {
        let field = NestedField::optional(id, name, Type::Primitive(t));
        let field = field.with_initial_default(default.clone());
        NestedFieldRef::from(field.with_write_default(default))
    };
    let decimal = PrimitiveType::Decimal {
        precision: 10,
        scale: 2,
    };
    let schema = Schema::builder().with_fields([
        field(1, "a", PrimitiveType::Int, Literal::int(7)),
        field(2, "b", PrimitiveType::Float, Literal::float(0.5)),
        field(3, "c", decimal, Literal::decimal(125)),
    ]);
    let creation = TableCreation::builder()
        .name("t".to_string())
        .location("s3://lake/t".to_string())
        .schema(schema.build().unwrap())
        .format_version(FormatVersion::V3)
        .build();
    let mut table = build(creation);
    for (sql, default) in [
        ("ALTER COLUMN a TYPE bigint", Literal::long(7)),
        ("ALTER COLUMN b TYPE double", Literal::double(0.5)),
        ("ALTER COLUMN c TYPE decimal(20, 2)", Literal::decimal(125)),
    ] {
        table = changed(&table, sql);
        let column = sql.split(' ').nth(2).unwrap();
        let field = table.current_schema().field_by_name(column).unwrap();
        assert_eq!(field.initial_default.as_ref(), Some(&default));
        assert_eq!(field.write_default.as_ref(), Some(&default));
    }
    let json = serde_json::to_string(&table).unwrap();
    assert_eq!(serde_json::from_str::<TableMetadata>(&json).unwrap(), table);
}

#[test]
fn nested_columns() {
    let first = nested_table();
    let mut now = first.clone();
    for sql in [
        "ADD COLUMN address.street text FIRST",
        "RENAME COLUMN address.zip TO code",
        "DROP COLUMN address.city",
        "ALTER COLUMN items.element.sku SET DATA TYPE bigint",
        "ADD COLUMN items.element.price double",
        "ALTER COLUMN counts.value SET DATA TYPE bigint",
        "ALTER COLUMN scores.element SET DATA TYPE bigint",
    ] {
        now = changed(&now, sql);
    }
    assert_eq!(
        columns(&now),
        [
            "1 id int",
            "2 address (13 street string, 7 code int)",
            "3 items (8 element (9 sku long, 14 price double))",
            "4 counts (10 key int required, 11 value long)",
            "5 scores (12 element long)",
        ]
    );
    assert_errors(
        &first,
        &[
            ("DROP COLUMN items.element", "is not a struct"),
            ("DROP COLUMN items.element.sku", "it is the only one"),
            ("DROP COLUMN address.street", "'address.street' does not"),
            ("ALTER COLUMN counts.key TYPE bigint", "keys of iceberg"),
            ("ALTER COLUMN address TYPE bigint", "from a struct to long"),
        ],
    );
    let by_city = changed(&first, "ADD COLUMN a int");
    let field = PartitionField {
        source_id: 6,
        field_id: 1000,
        name: "city".to_string(),
        transform: Transform::Identity,
    };
    let builder = by_city.into_builder(None);
    let builder = builder.add_default_partition_spec(ddl::unbound_spec(1, [field]).unwrap());
    let by_city = builder.unwrap().build().unwrap().metadata;
    assert_errors(&by_city, &[("DROP COLUMN address", "is partitioned by it")]);
}

#[test]
fn columns_are_still_found_by_name() {
    let mapping = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["address"],"fields":[{"field-id":6,"names":["city"]},{"field-id":7,"names":["zip"]}]},{"names":["counts"]}]"#;
    let sql = format!(
        "SET PROPERTIES \"schema.name-mapping.default\" = '{}'",
        mapping
    );
    let mut now = changed(&nested_table(), &sql);
    for sql in [
        "RENAME COLUMN id TO key",
        "RENAME COLUMN address.zip TO code",
        "DROP COLUMN address.city",
        "ADD COLUMN address.zip text",
        "ADD COLUMN id text",
    ] {
        now = changed(&now, sql);
    }
    // The last two are the names that new columns have now.
    let expected = r#"[{"field-id":1,"names":["key"]},{"field-id":2,"names":["address"],"fields":[{"field-id":6,"names":["city"]},{"field-id":7,"names":["code"]},{"field-id":13,"names":["zip"]}]},{"names":["counts"]},{"field-id":14,"names":["id"]}]"#;
    let mapping = &now.properties()[TableProperties::PROPERTY_DEFAULT_NAME_MAPPING];
    assert_eq!(mapping, expected);
}

#[test]
fn partitioning() {
    let fanout = TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED;
    let first = table("(id bigint, city text, at timestamp)");
    assert_same(&first, "SET PARTITION BY ()");
    let by_day = changed(&first, "SET PARTITION BY (day(at), bucket(16, id))");
    assert_eq!(
        partitions(&by_day),
        ["1000 at_day day(3)", "1001 id_bucket bucket[16](1)"]
    );
    assert_eq!(by_day.properties()[fanout], "false");
    assert_same(&by_day, "SET PARTITION BY (day(at), bucket(16, id))");

    // Fields that the table had before keep their ids and names.
    let other = changed(&by_day, "SET PARTITION BY (city, bucket(8, id), day(at))");
    assert_eq!(
        partitions(&other),
        [
            "1002 city identity(2)",
            "1003 id_bucket_1003 bucket[8](1)",
            "1000 at_day day(3)"
        ]
    );
    assert_eq!(other.default_partition_spec_id(), 2);
    let none = changed(&other, "SET PARTITION BY ()");
    assert_eq!(partitions(&none), Vec::<String>::new());
    let back = changed(&none, "SET PARTITION BY (day(at), bucket(16, id))");
    assert_eq!(partitions(&back), partitions(&by_day));
    assert_eq!(
        back.default_partition_spec_id(),
        by_day.default_partition_spec_id()
    );

    let renamed = changed(&other, "RENAME COLUMN city TO town");
    let renamed = changed(&renamed, "SET PARTITION BY (town)");
    assert_eq!(partitions(&renamed), ["1002 city identity(2)"]);
    // The library doesn't let another column have the name of a partition field.
    let unpartitioned = changed(&renamed, "SET PARTITION BY ()");
    assert_errors(
        &unpartitioned,
        &[
            ("ADD COLUMN city text", "conflicts with a partition field"),
            (
                "RENAME COLUMN id TO city",
                "conflicts with a partition field",
            ),
        ],
    );
    changed(&unpartitioned, "RENAME COLUMN town TO city");

    let two = "SET PARTITION BY (truncate(2, city), truncate(4, city))";
    assert_eq!(
        partitions(&changed(&first, two)),
        [
            "1000 city_trunc truncate[2](2)",
            "1001 city_trunc_1001 truncate[4](2)"
        ]
    );

    assert_errors(
        &first,
        &[
            ("SET PARTITION BY (town)", "'town' is not in the table"),
            ("SET PARTITION BY (id + 1)", "Unsupported partitioning"),
            ("SET PARTITION BY (day(city))", "Invalid iceberg table"),
            ("SET PARTITION BY (id, id)", "Invalid iceberg table"),
        ],
    );
}

#[test]
fn properties() {
    let first = table("(id bigint)");
    let set = changed(&first, "SET PROPERTIES a = 'x', \"write.b\" = 5, c = true");
    let property = |name: &str| set.properties().get(name).map(|v| v.as_str());
    assert_eq!(property("a"), Some("x"));
    assert_eq!(property("write.b"), Some("5"));
    assert_eq!(property("c"), Some("true"));
    assert_same(&set, "SET PROPERTIES a = 'x', d = DEFAULT");
    let unset = changed(&set, "SET PROPERTIES a = DEFAULT, c = false");
    assert_eq!(unset.properties().get("a"), None);
    assert_eq!(unset.properties()["c"], "false");

    assert_same(&first, "SET PROPERTIES \"format-version\" = 2");
    let upgraded = changed(&first, "SET PROPERTIES \"Format-Version\" = '3', a = 'x'");
    assert_eq!(upgraded.format_version(), FormatVersion::V3);
    assert_eq!(upgraded.properties().len(), 1);
    assert_errors(
        &upgraded,
        &[
            ("SET PROPERTIES \"format-version\" = 2", "can't go back"),
            ("SET PROPERTIES \"format-version\" = 4", "only to 2 or 3"),
            ("SET PROPERTIES \"format-version\" = DEFAULT", "only to 2"),
            ("SET PROPERTIES LOCATION = 's3://b'", "can't be changed"),
            ("SET PROPERTIES metadata_location = 'b'", "can't be changed"),
            ("SET PROPERTIES uuid = 'b'", "is reserved"),
            ("SET PROPERTIES a = 'b', a = 'c'", "is set twice"),
            ("SET PROPERTIES a = b", "must be a string"),
        ],
    );
    let path = [(Ident::new("write.data.path"), None)];
    set_properties(&first, &path, false).unwrap();
    let error = set_properties(&first, &path, true).err().unwrap();
    assert!(error.message.contains("Cube Store chooses"));
}

#[test]
fn tables_of_version_1() {
    let mut creation = TableCreation::builder()
        .name("t".to_string())
        .location("s3://lake/t".to_string())
        .schema(table("(id int)").current_schema().as_ref().clone())
        .build();
    creation.format_version = FormatVersion::V1;
    let first = build(creation);
    assert_errors(&first, &[("SET PARTITION BY (id)", "Upgrade the table")]);
    let added = changed(&first, "ADD COLUMN a int");
    let upgraded = changed(&added, "SET PROPERTIES \"format-version\" = 2");
    let partitioned = changed(&upgraded, "SET PARTITION BY (a)");
    assert_eq!(partitions(&partitioned), ["1000 a identity(2)"]);
}
