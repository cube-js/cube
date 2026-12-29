//! What `ALTER TABLE` makes of the metadata of an Iceberg table. Its files stay as they are.

use crate::iceberg::commit::metadata::MetadataChange;
use crate::iceberg::commit::Retries;
use crate::iceberg::ddl;
use crate::iceberg::metastore_catalog::is_metastore_error;
use crate::sql::alter_table::{ColumnPosition, NewColumn, TableAlteration};
use crate::CubeError;
use iceberg::metadata_columns::is_metadata_column_name;
use iceberg::spec::{
    FormatVersion, ListType, Literal, MapType, MappedField, NameMapping, NestedField,
    NestedFieldRef, PartitionField, PrimitiveLiteral, PrimitiveType, Schema, StructType,
    TableMetadata, TableProperties, Transform, Type,
};
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, TableIdent, TableRequirement, TableUpdate};
use sqlparser::ast::{Expr, Ident};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use tokio::time::Instant;

/// Stands for the schema or partitioning that was added in the same commit.
const LAST_ADDED: i32 = -1;

/// Returns nothing if the table is as asked for already. Tables of `OWN_SOURCE` can't choose where
/// their files are.
pub fn change_metadata(
    table: &TableMetadata,
    alteration: &TableAlteration,
    is_own: bool,
) -> Result<Option<MetadataChange>, CubeError> {
    match alteration {
        TableAlteration::SetPartitioning { partition_by } => set_partitioning(table, partition_by),
        TableAlteration::SetProperties(properties) => set_properties(table, properties, is_own),
        _ => change_columns(table, alteration),
    }
}

/// Gives a table a new name. Its files stay where they are.
pub async fn rename_table(
    catalog: &dyn Catalog,
    table: &Table,
    new_ident: &TableIdent,
    deadline: Instant,
) -> Result<(), CubeError> {
    let ident = table.identifier();
    let failed = |e: iceberg::Error| CubeError::user(format!("Iceberg catalog error: {}", e));
    let namespace = new_ident.namespace();
    if namespace != ident.namespace()
        && !catalog.namespace_exists(namespace).await.map_err(failed)?
    {
        return Err(CubeError::user(format!(
            "Iceberg schema '{}' does not exist",
            namespace
        )));
    }
    if catalog.table_exists(new_ident).await.map_err(failed)? {
        return Err(CubeError::user(format!(
            "Iceberg table '{}' already exists",
            new_ident
        )));
    }
    let is_same = |found: &Table| found.metadata().uuid() == table.metadata().uuid();
    let retries = Retries::new(table.metadata()).unwrap_or_else(|_| Retries::with_defaults());
    let mut attempt = 0;
    let error = loop {
        let Err(error) = catalog.rename_table(ident, new_ident).await else {
            return Ok(());
        };
        // Nothing was changed after a conflict.
        if error.kind() != ErrorKind::CatalogCommitConflicts {
            break error;
        }
        // Nobody waits for the rename after the deadline.
        match retries.delay(attempt) {
            Some(delay) if Instant::now() + delay < deadline => tokio::time::sleep(delay).await,
            _ => break error,
        }
        if !matches!(catalog.load_table(ident).await, Ok(found) if is_same(&found)) {
            break error;
        }
        attempt += 1;
    };
    // The answer can be lost, or be to a request that was repeated after the first one worked.
    let is_there = match catalog.load_table(new_ident).await {
        Ok(found) => is_same(&found) && !is_metastore_error(&error),
        Err(_) => false,
    };
    if is_there && matches!(catalog.table_exists(ident).await, Ok(false)) {
        return Ok(());
    }
    Err(CubeError::user(format!(
        "Unable to rename iceberg table '{}' to '{}'. Check which of the names exist before you repeat the statement: {}",
        ident, new_ident, error
    )))
}

/// What new ids and names depend on.
fn layout_requirements(table: &TableMetadata) -> Vec<TableRequirement> {
    vec![
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: table.current_schema_id(),
        },
        TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: table.last_column_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: table.default_partition_spec_id(),
        },
        TableRequirement::LastAssignedPartitionIdMatch {
            last_assigned_partition_id: table.last_partition_id(),
        },
    ]
}

fn change_columns(
    table: &TableMetadata,
    alteration: &TableAlteration,
) -> Result<Option<MetadataChange>, CubeError> {
    let schema = table.current_schema();
    let columns = Type::Struct(schema.as_struct().clone());
    let changed = match alteration {
        TableAlteration::AddColumn(column) => add_column(table, &columns, column)?,
        TableAlteration::DropColumn { column, if_exists } => {
            match find(&columns, column) {
                Some(field) => check_can_drop(table, field, &path_name(column))?,
                None if *if_exists => return Ok(None),
                None => return Err(missing(column)),
            }
            Some(change_siblings(&columns, column, |fields, i| {
                if fields.len() == 1 {
                    return Err(CubeError::user(format!(
                        "Iceberg column '{}' can't be dropped, because it is the only one",
                        path_name(column)
                    )));
                }
                fields.remove(i);
                Ok(())
            })?)
        }
        TableAlteration::RenameColumn {
            column,
            if_exists,
            new_name,
        } => {
            if *if_exists && find(&columns, column).is_none() {
                return Ok(None);
            }
            let renamed = change_siblings(&columns, column, |fields, i| {
                let others = fields.iter().enumerate().filter(|(other, _)| *other != i);
                check_name(others.map(|(_, field)| field), new_name, column.len() == 1)?;
                let mut field = fields[i].as_ref().clone();
                field.name = new_name.value.clone();
                fields[i] = field.into();
                Ok(())
            })?;
            Some(renamed)
        }
        TableAlteration::SetColumnType { column, data_type } => {
            let wanted = ddl::column_type(data_type).ok_or_else(|| {
                CubeError::user(format!(
                    "Unsupported type of iceberg column '{}': {}",
                    path_name(column),
                    data_type
                ))
            })?;
            let retyped = change_type(&columns, column, &mut |old| {
                match old {
                Type::Primitive(old) if *old == wanted || can_widen(old, &wanted) => {
                    Ok(Type::Primitive(wanted.clone()))
                }
                old => Err(CubeError::user(format!(
                    "The type of iceberg column '{}' can't change from {} to {}. Only int to bigint, float to double and decimals to a higher precision are possible.",
                    path_name(column),
                    type_name(old),
                    wanted
                ))),
            }
            })?;
            Some(retyped)
        }
        TableAlteration::DropNotNull { column } => {
            let field = find(&columns, column).ok_or_else(|| missing(column))?;
            if schema.identifier_field_ids().any(|id| id == field.id) {
                return Err(CubeError::user(format!(
                    "Iceberg column '{}' can't have NULLs, because it identifies the rows",
                    path_name(column)
                )));
            }
            Some(change_siblings(&columns, column, |fields, i| {
                let mut field = fields[i].as_ref().clone();
                field.required = false;
                fields[i] = field.into();
                Ok(())
            })?)
        }
        TableAlteration::Rename(_)
        | TableAlteration::SetPartitioning { .. }
        | TableAlteration::SetProperties(_) => {
            return Err(CubeError::internal(format!(
                "Not a change of columns: {:?}",
                alteration
            )))
        }
    };
    let changed = match changed {
        Some(Type::Struct(changed)) if changed != *schema.as_struct() => changed,
        _ => return Ok(None),
    };

    let mut updates = Vec::new();
    // Goes first, as Iceberg's Java code has it.
    if let Some(mapping) = table
        .properties()
        .get(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
    {
        let mapping = update_name_mapping(mapping, schema.as_struct(), &changed)?;
        updates.push(TableUpdate::SetProperties {
            updates: HashMap::from([(
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.to_string(),
                mapping,
            )]),
        });
    }
    let last_schema_id = table.schemas_iter().map(|s| s.schema_id()).max();
    let schema = Schema::builder()
        .with_schema_id(last_schema_id.unwrap_or(0) + 1)
        .with_identifier_field_ids(schema.identifier_field_ids())
        .with_fields(changed.fields().iter().cloned())
        .build()
        .map_err(ddl::invalid)?;
    updates.push(TableUpdate::AddSchema { schema });
    updates.push(TableUpdate::SetCurrentSchema {
        schema_id: LAST_ADDED,
    });
    Ok(Some(MetadataChange {
        updates,
        requirements: layout_requirements(table),
    }))
}

fn add_column(
    table: &TableMetadata,
    columns: &Type,
    column: &NewColumn,
) -> Result<Option<Type>, CubeError> {
    let name = path_name(&column.column);
    if column.if_not_exists && find(columns, &column.column).is_some() {
        return Ok(None);
    }
    if column.not_null {
        return Err(CubeError::user(format!(
            "Iceberg column '{}' can't be added with NOT NULL, because the rows that the table has would have no value for it",
            name
        )));
    }
    let Some((new_name, parent)) = column.column.split_last() else {
        return Err(missing(&column.column));
    };
    let field_type = ddl::column_type(&column.data_type).ok_or_else(|| {
        CubeError::user(format!(
            "Unsupported type of iceberg column '{}': {}",
            name, column.data_type
        ))
    })?;
    let mut field = NestedField::optional(
        table.last_column_id() + 1,
        &new_name.value,
        Type::Primitive(field_type),
    );
    field.doc = column.comment.clone();
    let field = NestedFieldRef::from(field);
    let added = change_type(columns, parent, &mut |t| {
        let Type::Struct(siblings) = t else {
            return Err(not_a_struct(parent));
        };
        let mut fields = siblings.fields().to_vec();
        check_name(fields.iter(), new_name, parent.is_empty())?;
        let position = match &column.position {
            None | Some(ColumnPosition::Last) => fields.len(),
            Some(ColumnPosition::First) => 0,
            Some(ColumnPosition::After(other)) => {
                position(&fields, other).ok_or_else(|| missing(std::slice::from_ref(other)))? + 1
            }
        };
        fields.insert(position, field.clone());
        Ok(Type::Struct(StructType::new(fields)))
    })?;
    Ok(Some(added))
}

fn check_name<'a>(
    mut others: impl Iterator<Item = &'a NestedFieldRef>,
    name: &Ident,
    is_column: bool,
) -> Result<(), CubeError> {
    if name.value.is_empty() || is_column && is_metadata_column_name(&name.value) {
        return Err(CubeError::user(format!(
            "Iceberg tables can't have a column '{}', because its name is reserved",
            name.value
        )));
    }
    if others.any(|field| field.name == name.value) {
        return Err(CubeError::user(format!(
            "Iceberg column '{}' already exists",
            name.value
        )));
    }
    Ok(())
}

/// Other parts of the table may still need the column.
fn check_can_drop(
    table: &TableMetadata,
    field: &NestedFieldRef,
    name: &str,
) -> Result<(), CubeError> {
    let mut ids = HashSet::new();
    collect_ids(field, &mut ids);
    let refuse = |reason: &str| {
        Err(CubeError::user(format!(
            "Iceberg column '{}' can't be dropped, because {}",
            name, reason
        )))
    };
    let mut identifiers = table.current_schema().identifier_field_ids();
    if identifiers.any(|id| ids.contains(&id)) {
        return refuse("it identifies the rows");
    }
    let is_source = |field: &PartitionField| {
        ids.contains(&field.source_id) && field.transform != Transform::Void
    };
    if (table.default_partition_spec().fields().iter()).any(is_source) {
        return refuse("the table is partitioned by it");
    }
    // Readers look up its type for the files that were written then.
    if (table.partition_specs_iter()).any(|spec| spec.fields().iter().any(is_source)) {
        return refuse("the table was partitioned by it before");
    }
    let mut sorted_by = table.default_sort_order().fields.iter();
    if sorted_by.any(|field| ids.contains(&field.source_id)) {
        return refuse("the table is sorted by it");
    }
    Ok(())
}

fn collect_ids(field: &NestedFieldRef, ids: &mut HashSet<i32>) {
    ids.insert(field.id);
    for child in children(&field.field_type) {
        collect_ids(child, ids);
    }
}

fn children(t: &Type) -> Vec<&NestedFieldRef> {
    match t {
        Type::Struct(t) => t.fields().iter().collect(),
        Type::List(t) => vec![&t.element_field],
        Type::Map(t) => vec![&t.key_field, &t.value_field],
        _ => Vec::new(),
    }
}

/// Changes of a type that values written before can be read with.
fn can_widen(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    match (from, to) {
        (PrimitiveType::Int, PrimitiveType::Long)
        | (PrimitiveType::Float, PrimitiveType::Double) => true,
        (
            PrimitiveType::Decimal { precision, scale },
            PrimitiveType::Decimal {
                precision: new_precision,
                scale: new_scale,
            },
        ) => new_precision >= precision && new_scale == scale,
        _ => false,
    }
}

fn type_name(t: &Type) -> String {
    match t {
        Type::Struct(_) => "a struct".to_string(),
        Type::List(_) => "a list".to_string(),
        Type::Map(_) => "a map".to_string(),
        t => t.to_string(),
    }
}

/// Column paths go through structs by the names of their fields, through lists by `element` and
/// through the values of maps by `value`.
fn find<'a>(t: &'a Type, path: &[Ident]) -> Option<&'a NestedFieldRef> {
    let (name, rest) = path.split_first()?;
    let field = children(t).into_iter().find(|f| f.name == name.value)?;
    if rest.is_empty() {
        Some(field)
    } else {
        find(&field.field_type, rest)
    }
}

/// Returns `t` with another type at `path`.
fn change_type(
    t: &Type,
    path: &[Ident],
    change: &mut dyn FnMut(&Type) -> Result<Type, CubeError>,
) -> Result<Type, CubeError> {
    let Some((name, rest)) = path.split_first() else {
        return change(t);
    };
    let mut changed = |field: &NestedFieldRef| {
        let mut field = field.as_ref().clone();
        field.field_type = Box::new(change_type(&field.field_type, rest, change)?);
        for default in [&mut field.initial_default, &mut field.write_default] {
            *default = default.take().map(|v| widen_value(v, &field.field_type));
        }
        Ok::<_, CubeError>(NestedFieldRef::from(field))
    };
    let missing = || CubeError::user(format!("Iceberg column '{}' does not exist", name.value));
    Ok(match t {
        Type::Struct(t) => {
            let mut fields = t.fields().to_vec();
            let i = position(&fields, name).ok_or_else(missing)?;
            fields[i] = changed(&fields[i])?;
            Type::Struct(StructType::new(fields))
        }
        Type::List(t) if t.element_field.name == name.value => {
            Type::List(ListType::new(changed(&t.element_field)?))
        }
        Type::Map(t) if t.value_field.name == name.value => {
            Type::Map(MapType::new(t.key_field.clone(), changed(&t.value_field)?))
        }
        Type::Map(t) if t.key_field.name == name.value => {
            return Err(CubeError::user(
                "The keys of iceberg maps can't be changed".to_string(),
            ))
        }
        _ => return Err(missing()),
    })
}

/// The value of a column in the type that the column got.
fn widen_value(value: Literal, to: &Type) -> Literal {
    match (&value, to) {
        (Literal::Primitive(PrimitiveLiteral::Int(v)), Type::Primitive(PrimitiveType::Long)) => {
            Literal::long(*v)
        }
        (
            Literal::Primitive(PrimitiveLiteral::Float(v)),
            Type::Primitive(PrimitiveType::Double),
        ) => Literal::double(v.0),
        _ => value,
    }
}

/// Changes the fields of the struct that has the column at `path`, which is the one at the index
/// that `change` gets.
fn change_siblings(
    columns: &Type,
    path: &[Ident],
    change: impl Fn(&mut Vec<NestedFieldRef>, usize) -> Result<(), CubeError>,
) -> Result<Type, CubeError> {
    let Some((name, parent)) = path.split_last() else {
        return Err(missing(path));
    };
    change_type(columns, parent, &mut |t| {
        let Type::Struct(siblings) = t else {
            return Err(not_a_struct(parent));
        };
        let mut fields = siblings.fields().to_vec();
        let i = position(&fields, name).ok_or_else(|| missing(path))?;
        change(&mut fields, i)?;
        Ok(Type::Struct(StructType::new(fields)))
    })
}

fn position(fields: &[NestedFieldRef], name: &Ident) -> Option<usize> {
    fields.iter().position(|field| field.name == name.value)
}

fn path_name(path: &[Ident]) -> String {
    let names = path.iter().map(|name| name.value.as_str());
    names.collect::<Vec<_>>().join(".")
}

fn missing(path: &[Ident]) -> CubeError {
    CubeError::user(format!(
        "Iceberg column '{}' does not exist",
        path_name(path)
    ))
}

fn not_a_struct(path: &[Ident]) -> CubeError {
    CubeError::user(format!(
        "Iceberg column '{}' is not a struct, so it has no fields to change",
        path_name(path)
    ))
}

/// Files without field ids are read by the names in the mapping. A column keeps those that it had,
/// so that it is still found in them.
fn update_name_mapping(
    mapping: &str,
    old: &StructType,
    new: &StructType,
) -> Result<String, CubeError> {
    let invalid = |e: String| {
        CubeError::user(format!(
            "Invalid iceberg table property '{}': {}",
            TableProperties::PROPERTY_DEFAULT_NAME_MAPPING,
            e
        ))
    };
    let mapping = NameMapping::from_str(mapping).map_err(|e| invalid(e.to_string()))?;
    let mapped = mapping.fields().iter().collect::<Vec<_>>();
    let old = old.fields().iter().collect::<Vec<_>>();
    let new = new.fields().iter().collect::<Vec<_>>();
    let mapping = NameMapping::new(update_mapped_fields(&mapped, &old, &new));
    serde_json::to_string(&mapping).map_err(|e| invalid(e.to_string()))
}

fn update_mapped_fields(
    mapped: &[&MappedField],
    old: &[&NestedFieldRef],
    new: &[&NestedFieldRef],
) -> Vec<MappedField> {
    let old_field = |id: i32| old.iter().find(|field| field.id == id);
    // Only new names. The table may read other columns by mapped names on purpose.
    let assigned = new
        .iter()
        .filter(|field| old_field(field.id).map_or(true, |old| old.name != field.name))
        .map(|field| (field.name.as_str(), field.id))
        .collect::<HashMap<_, _>>();
    let mut result = Vec::with_capacity(mapped.len());
    for mapping in mapped {
        let id = mapping.field_id();
        let mut names = mapping.names().to_vec();
        names.retain(|name| (assigned.get(name.as_str())).map_or(true, |owner| Some(*owner) == id));
        let nested = mapping.fields().iter().map(|field| field.as_ref());
        let nested = nested.collect::<Vec<_>>();
        let mut nested_result = nested.iter().map(|field| (*field).clone()).collect();
        if let Some(field) = new.iter().find(|field| Some(field.id) == id) {
            if assigned.contains_key(field.name.as_str()) && !names.contains(&field.name) {
                names.push(field.name.clone());
            }
            let old = old_field(field.id).map(|old| children(&old.field_type));
            let new = children(&field.field_type);
            nested_result = update_mapped_fields(&nested, &old.unwrap_or_default(), &new);
        }
        result.push(MappedField::new(id, names, nested_result));
    }
    for field in new.iter().filter(|field| old_field(field.id).is_none()) {
        result.push(new_mapped_field(field));
    }
    result
}

fn new_mapped_field(field: &NestedFieldRef) -> MappedField {
    let nested = children(&field.field_type)
        .into_iter()
        .map(new_mapped_field)
        .collect();
    MappedField::new(Some(field.id), vec![field.name.clone()], nested)
}

/// Rows that the table has stay in the partitions that they are in.
fn set_partitioning(
    table: &TableMetadata,
    partition_by: &[Expr],
) -> Result<Option<MetadataChange>, CubeError> {
    if table.format_version() < FormatVersion::V2 {
        return Err(CubeError::user(format!(
            "The partitioning of iceberg tables of format version 1 can't be changed. Upgrade the table first: ALTER TABLE ... SET PROPERTIES \"{}\" = 2",
            TableProperties::PROPERTY_FORMAT_VERSION
        )));
    }
    let known = || (table.partition_specs_iter()).flat_map(|spec| spec.fields());
    let mut last_id = table.last_partition_id();
    let mut fields = ddl::partition_fields(partition_by, table.current_schema())?;
    let mut new_names = HashSet::new();
    for field in &mut fields {
        let same = known()
            .filter(|f| f.source_id == field.source_id && f.transform == field.transform)
            .max_by_key(|f| f.field_id);
        if let Some(same) = same {
            *field = same.clone();
            continue;
        }
        last_id += 1;
        field.field_id = last_id;
        // Metadata tables show the partition fields that the table has ever had together.
        if new_names.contains(&field.name) || known().any(|f| f.name == field.name) {
            field.name = format!("{}_{}", field.name, last_id);
        }
        new_names.insert(field.name.clone());
    }
    if fields == table.default_partition_spec().fields() {
        return Ok(None);
    }
    let is_partitioned = !fields.is_empty();
    let last_spec_id = table.partition_specs_iter().map(|s| s.spec_id()).max();
    let spec = ddl::unbound_spec(last_spec_id.unwrap_or(0) + 1, fields).map_err(ddl::invalid)?;
    let mut updates = vec![
        TableUpdate::AddSpec { spec },
        TableUpdate::SetDefaultSpec {
            spec_id: LAST_ADDED,
        },
    ];
    let fanout = TableProperties::PROPERTY_DATAFUSION_WRITE_FANOUT_ENABLED;
    if is_partitioned && !table.properties().contains_key(fanout) {
        updates.push(TableUpdate::SetProperties {
            updates: HashMap::from([ddl::sorted_partitioned_writes()]),
        });
    }
    Ok(Some(MetadataChange {
        updates,
        requirements: layout_requirements(table),
    }))
}

fn set_properties(
    table: &TableMetadata,
    properties: &[(Ident, Option<Expr>)],
    is_own: bool,
) -> Result<Option<MetadataChange>, CubeError> {
    let mut names = HashSet::new();
    let mut updates = Vec::new();
    let mut new_values = HashMap::new();
    let mut removals = Vec::new();
    for (name, value) in properties {
        let name = ddl::property_name(&name.value);
        if !names.insert(name.clone()) {
            return Err(CubeError::user(format!(
                "Iceberg option '{}' is set twice",
                name
            )));
        }
        let value = value
            .as_ref()
            .map(|value| ddl::property_value(&name, value))
            .transpose()?;
        if name == TableProperties::PROPERTY_FORMAT_VERSION {
            let format_version = format_version(table, value.as_deref())?;
            if format_version != table.format_version() {
                updates.push(TableUpdate::UpgradeFormatVersion { format_version });
            }
            continue;
        }
        check_property(&name, is_own)?;
        match value {
            Some(value) if table.properties().get(&name) != Some(&value) => {
                new_values.insert(name, value);
            }
            None if table.properties().contains_key(&name) => removals.push(name),
            _ => {}
        }
    }
    if !new_values.is_empty() {
        updates.push(TableUpdate::SetProperties {
            updates: new_values,
        });
    }
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    Ok((!updates.is_empty()).then_some(MetadataChange {
        updates,
        requirements: Vec::new(),
    }))
}

fn format_version(table: &TableMetadata, value: Option<&str>) -> Result<FormatVersion, CubeError> {
    let current = table.format_version();
    let version = match value {
        Some("1") => FormatVersion::V1,
        Some("2") => FormatVersion::V2,
        Some("3") => FormatVersion::V3,
        value => {
            return Err(CubeError::user(format!(
                "Iceberg tables can't be changed to format version {}, only to 2 or 3",
                value.unwrap_or("DEFAULT")
            )))
        }
    };
    if version < current {
        return Err(CubeError::user(format!(
            "The iceberg table has format version {}, and can't go back to {}",
            current, version
        )));
    }
    Ok(version)
}

fn check_property(name: &str, is_own: bool) -> Result<(), CubeError> {
    if [ddl::LOCATION_OPTION, ddl::METADATA_LOCATION_OPTION].contains(&name) {
        return Err(CubeError::user(format!(
            "The {} of an iceberg table can't be changed",
            name
        )));
    }
    if is_own && ddl::LOCATION_OPTIONS.contains(&name) {
        return Err(CubeError::user(format!(
            "Cube Store chooses where to keep this table, so {} is not supported",
            name
        )));
    }
    if TableProperties::RESERVED_PROPERTIES.contains(&name) {
        return Err(CubeError::user(format!(
            "Iceberg table property '{}' is reserved, so it can't be set",
            name
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
