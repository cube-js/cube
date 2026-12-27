//! Turns the columns of a file into those of its table. The table can have changed since the file
//! was written, so columns are matched by their ids.

use datafusion::arrow::array::{
    new_empty_array, Array, ArrayRef, AsArray, FixedSizeBinaryBuilder, ListArray, MapArray,
    RecordBatch, RecordBatchOptions, StructArray,
};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Field, Fields, Float32Type, Float64Type, SchemaRef as ArrowSchemaRef,
};
use datafusion::common::{exec_datafusion_err, exec_err, ScalarValue};
use datafusion::error::Result;
use iceberg::spec::{
    Literal, MappedField, NameMapping, NestedField, NestedFieldRef, PrimitiveLiteral, StructType,
    Type,
};
use std::borrow::Borrow;
use std::sync::Arc;

/// Where Parquet files keep the ids of their columns, in Arrow form.
const ARROW_FIELD_ID: &str = "PARQUET:field_id";

const LIST_ELEMENT: &str = "element";
const MAP_KEY: &str = "key";
const MAP_VALUE: &str = "value";

/// A column of a file. The children are the fields of a struct, the element of a list, or the key
/// and value of a map.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileColumn {
    pub id: Option<i32>,
    pub name: String,
    pub children: Vec<FileColumn>,
}

impl FileColumn {
    pub fn list(element: FileColumn) -> Vec<FileColumn> {
        vec![element.named(LIST_ELEMENT)]
    }

    pub fn map(key: FileColumn, value: FileColumn) -> Vec<FileColumn> {
        vec![key.named(MAP_KEY), value.named(MAP_VALUE)]
    }

    fn named(mut self, name: &str) -> Self {
        self.name = name.to_string();
        self
    }

    pub fn from_arrow(field: &Field) -> Self {
        let children = match field.data_type() {
            DataType::Struct(fields) => fields.iter().map(|f| Self::from_arrow(f)).collect(),
            DataType::List(element) => Self::list(Self::from_arrow(element)),
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => {
                    Self::map(Self::from_arrow(&fields[0]), Self::from_arrow(&fields[1]))
                }
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let id = field.metadata().get(ARROW_FIELD_ID);
        Self {
            id: id.and_then(|id| id.parse().ok()),
            name: field.name().clone(),
            children,
        }
    }

    fn has_id(&self) -> bool {
        self.id.is_some() || self.children.iter().any(Self::has_id)
    }
}

/// Finds columns by name in a file that has no ids, such as one that was added to the table
/// without writing it again.
pub fn assign_missing_ids(
    columns: &mut [FileColumn],
    mapping: Option<&NameMapping>,
    table: &StructType,
) {
    if columns.iter().any(FileColumn::has_id) {
        return;
    }
    match mapping {
        Some(mapping) => assign_ids(columns, mapping.fields()),
        None => assign_ids(columns, &names_of_fields(table.fields())),
    }
}

pub fn assign_ids(columns: &mut [FileColumn], names: &[impl Borrow<MappedField>]) {
    for column in columns {
        let mut names = names.iter().map(|n| n.borrow());
        if let Some(found) = names.find(|n| n.names().contains(&column.name)) {
            column.id = found.field_id();
            assign_ids(&mut column.children, found.fields());
        }
    }
}

pub fn names_of_fields(fields: &[NestedFieldRef]) -> Vec<MappedField> {
    fields.iter().map(|f| names_of(f, &f.name)).collect()
}

fn names_of(field: &NestedField, name: &str) -> MappedField {
    let children = match field.field_type.as_ref() {
        Type::Struct(fields) => names_of_fields(fields.fields()),
        Type::List(list) => vec![names_of(&list.element_field, LIST_ELEMENT)],
        Type::Map(map) => vec![
            names_of(&map.key_field, MAP_KEY),
            names_of(&map.value_field, MAP_VALUE),
        ],
        _ => Vec::new(),
    };
    MappedField::new(Some(field.id), vec![name.to_string()], children)
}

/// What a column of a scan is made of.
#[derive(Clone, Debug)]
pub enum ColumnValue {
    /// A column of the table, which the file may lack.
    Field(NestedFieldRef),
    /// The same value in every row of the file.
    Constant(Option<PrimitiveLiteral>),
    /// The position of the row in the file, starting from this number.
    Position(i64),
    /// The column with this id, or the other value where it is null.
    Stored(i32, Box<ColumnValue>),
}

impl ColumnValue {
    /// The column to read from the file.
    pub fn field_id(&self) -> Option<i32> {
        match self {
            Self::Field(field) => Some(field.id),
            Self::Stored(id, _) => Some(*id),
            Self::Constant(_) | Self::Position(_) => None,
        }
    }
}

/// Makes the rows of a scan from rows of a file.
pub struct ColumnMapper {
    pub schema: ArrowSchemaRef,
    /// One for each column of the schema.
    pub values: Vec<ColumnValue>,
    /// The columns that are read from the file.
    pub file: Vec<FileColumn>,
}

impl ColumnMapper {
    pub fn map(&self, first_row: u64, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = self
            .values
            .iter()
            .zip(self.schema.fields())
            .map(|(value, field)| self.column(value, field.data_type(), first_row, batch))
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let schema = self.schema.clone();
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }

    fn column(
        &self,
        value: &ColumnValue,
        to: &DataType,
        first_row: u64,
        batch: &RecordBatch,
    ) -> Result<ArrayRef> {
        let stored = |id: i32| self.file.iter().position(|c| c.id == Some(id));
        match value {
            ColumnValue::Field(field) => match stored(field.id) {
                Some(i) => convert(batch.column(i), &self.file[i], &field.field_type, to),
                None => missing(field, to, batch.num_rows()),
            },
            ColumnValue::Constant(value) => constant(value.as_ref(), to, batch.num_rows()),
            ColumnValue::Position(offset) => {
                let start = offset + first_row as i64;
                let rows = start..start + batch.num_rows() as i64;
                Ok(Arc::new(
                    datafusion::arrow::array::Int64Array::from_iter_values(rows),
                ))
            }
            ColumnValue::Stored(id, otherwise) => {
                let otherwise = self.column(otherwise, to, first_row, batch)?;
                let Some(i) = stored(*id) else {
                    return Ok(otherwise);
                };
                let own = cast(batch.column(i), to)?;
                let is_known = datafusion::arrow::compute::is_not_null(&own)?;
                Ok(datafusion::arrow::compute::kernels::zip::zip(
                    &is_known, &own, &otherwise,
                )?)
            }
        }
    }
}

/// The values of a column that was added after the file was written.
fn missing(field: &NestedField, to: &DataType, rows: usize) -> Result<ArrayRef> {
    match (&field.initial_default, field.field_type.as_ref(), to) {
        (None, _, _) if field.required => {
            exec_err!("The file lacks the required column {}", field.name)
        }
        (None, _, _) => constant(None, to, rows),
        (Some(Literal::Primitive(value)), _, _) => constant(Some(value), to, rows),
        // The default of a struct is always one of the defaults of its fields.
        (Some(Literal::Struct(_)), Type::Struct(from), DataType::Struct(fields)) => {
            let columns = from.fields().iter().zip(fields);
            let columns = columns
                .map(|(from, field)| missing(from, field.data_type(), rows))
                .collect::<Result<Vec<_>>>()?;
            struct_array(fields, columns, rows, None)
        }
        _ => exec_err!(
            "Default values of type {} are not supported (column {})",
            field.field_type,
            field.name
        ),
    }
}

fn constant(value: Option<&PrimitiveLiteral>, to: &DataType, rows: usize) -> Result<ArrayRef> {
    let value = match (value, to) {
        (None, _) => ScalarValue::try_from(to)?,
        (Some(PrimitiveLiteral::Boolean(v)), _) => ScalarValue::Boolean(Some(*v)),
        (Some(PrimitiveLiteral::Int(v)), _) => ScalarValue::Int32(Some(*v)),
        (Some(PrimitiveLiteral::Long(v)), _) => ScalarValue::Int64(Some(*v)),
        (Some(PrimitiveLiteral::Float(v)), _) => ScalarValue::Float32(Some(v.0)),
        (Some(PrimitiveLiteral::Double(v)), _) => ScalarValue::Float64(Some(v.0)),
        (Some(PrimitiveLiteral::String(v)), _) => ScalarValue::Utf8(Some(v.clone())),
        (Some(PrimitiveLiteral::Binary(v)), DataType::FixedSizeBinary(size)) => {
            ScalarValue::FixedSizeBinary(*size, Some(v.clone()))
        }
        (Some(PrimitiveLiteral::Binary(v)), _) => ScalarValue::Binary(Some(v.clone())),
        (Some(PrimitiveLiteral::UInt128(v)), DataType::FixedSizeBinary(16)) => {
            ScalarValue::FixedSizeBinary(16, Some(v.to_be_bytes().to_vec()))
        }
        // Decimals can get more digits, but the scale stays.
        (Some(PrimitiveLiteral::Int128(v)), DataType::Decimal128(precision, scale)) => {
            ScalarValue::Decimal128(Some(*v), *precision, *scale)
        }
        (Some(value), _) => return exec_err!("{:?} is not a value of {}", value, to),
    };
    cast(&value.to_array_of_size(rows)?, to)
}

fn mismatch(column: &FileColumn, array: &ArrayRef, to: &Type) -> Result<ArrayRef> {
    exec_err!(
        "Column {} of the file has type {}, which can't be read as {}",
        column.name,
        array.data_type(),
        to
    )
}

fn convert(array: &ArrayRef, column: &FileColumn, to: &Type, arrow: &DataType) -> Result<ArrayRef> {
    match (to, arrow) {
        (Type::Struct(to_struct), DataType::Struct(fields)) => {
            let Some(from) = array.as_struct_opt() else {
                return mismatch(column, array, to);
            };
            let columns = to_struct.fields().iter().zip(fields).map(|(to, field)| {
                let own = column.children.iter().position(|c| c.id == Some(to.id));
                match own {
                    Some(i) => convert(
                        from.column(i),
                        &column.children[i],
                        &to.field_type,
                        field.data_type(),
                    ),
                    None => missing(to, field.data_type(), from.len()),
                }
            });
            let columns = columns.collect::<Result<Vec<_>>>()?;
            struct_array(fields, columns, from.len(), from.nulls().cloned())
        }
        (Type::List(list), DataType::List(field)) => {
            let (Some(from), [element]) = (array.as_list_opt::<i32>(), &column.children[..]) else {
                return mismatch(column, array, to);
            };
            let values = convert(
                from.values(),
                element,
                &list.element_field.field_type,
                field.data_type(),
            )?;
            Ok(Arc::new(ListArray::try_new(
                field.clone(),
                from.offsets().clone(),
                values,
                from.nulls().cloned(),
            )?))
        }
        (Type::Map(map), DataType::Map(entries, sorted)) => {
            // Avro has maps with other keys than strings as lists of entries.
            let (offsets, nulls, from) = if let Some(from) = array.as_map_opt() {
                (from.offsets(), from.nulls(), from.entries())
            } else if let Some(from) = array.as_list_opt::<i32>() {
                match from.values().as_struct_opt() {
                    Some(values) => (from.offsets(), from.nulls(), values),
                    None => return mismatch(column, array, to),
                }
            } else {
                return mismatch(column, array, to);
            };
            let (DataType::Struct(fields), [key, value], 2) = (
                entries.data_type(),
                &column.children[..],
                from.num_columns(),
            ) else {
                return mismatch(column, array, to);
            };
            let (to_key, to_value) = (&map.key_field.field_type, &map.value_field.field_type);
            let columns = vec![
                convert(from.column(0), key, to_key, fields[0].data_type())?,
                convert(from.column(1), value, to_value, fields[1].data_type())?,
            ];
            let from = StructArray::try_new(fields.clone(), columns, None)?;
            Ok(Arc::new(MapArray::try_new(
                entries.clone(),
                offsets.clone(),
                from,
                nulls.cloned(),
                *sorted,
            )?))
        }
        (Type::Primitive(_), _) if !array.data_type().is_nested() => cast(array, arrow),
        _ => mismatch(column, array, to),
    }
}

fn struct_array(
    fields: &Fields,
    columns: Vec<ArrayRef>,
    rows: usize,
    nulls: Option<datafusion::arrow::buffer::NullBuffer>,
) -> Result<ArrayRef> {
    Ok(Arc::new(StructArray::try_new_with_length(
        fields.clone(),
        columns,
        nulls,
        rows,
    )?))
}

/// Values that don't fit are errors, not nulls.
fn cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    if array.is_empty() {
        return Ok(new_empty_array(to));
    }
    // ORC has no type for bytes of a fixed length.
    if let (Some(bytes), DataType::FixedSizeBinary(size)) = (array.as_binary_opt::<i32>(), to) {
        let mut result = FixedSizeBinaryBuilder::with_capacity(bytes.len(), *size);
        for value in bytes {
            match value {
                Some(value) => result.append_value(value)?,
                None => result.append_null(),
            }
        }
        return Ok(Arc::new(result.finish()));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let result = cast_with_options(array, to, &options).map_err(|e| {
        exec_datafusion_err!(
            "The file has values of type {} that are not {}: {}",
            array.data_type(),
            to,
            e
        )
    })?;
    // The cast makes infinity of values that are too large.
    if let (Some(from), Some(result)) = (
        array.as_primitive_opt::<Float64Type>(),
        result.as_primitive_opt::<Float32Type>(),
    ) {
        let mut values = from.iter().flatten().zip(result.iter().flatten());
        if let Some((value, _)) = values.find(|(from, to)| from.is_finite() && !to.is_finite()) {
            return exec_err!(
                "The file has values of type {} that are not {}: {}",
                array.data_type(),
                to,
                value
            );
        }
    }
    Ok(result)
}
