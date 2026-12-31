//! Gives the results of a view the names and types that its metadata has.

use crate::iceberg::ddl::schema_of_query;
use crate::CubeError;
use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use iceberg::arrow::type_to_arrow_type;
use iceberg::spec::{PrimitiveType, Schema, Type};
use itertools::Itertools;

/// What a query that takes all columns of a table calls the stored columns.
pub struct QueryNames {
    pub names: Vec<String>,
    /// Other engines find names in any case, and the reader of their SQL changes it.
    pub ignores_case: bool,
    /// Other columns would change the rows, as with `SELECT DISTINCT *`, or `*` in a `UNION`.
    pub is_exact: bool,
}

impl QueryNames {
    fn is_same(&self, name: &str, found: &str) -> bool {
        name == found || self.ignores_case && name.to_lowercase() == found.to_lowercase()
    }
}

/// `names` are for queries that take all columns of a table: those can have changed since, so the
/// place of a column says nothing.
pub fn with_stored_columns(
    plan: LogicalPlan,
    stored: &Schema,
    names: Option<&QueryNames>,
) -> Result<LogicalPlan, CubeError> {
    let schema = plan.schema().clone();
    let found = schema.iter().collect_vec();
    let stored = stored.as_struct().fields();
    if let Some(names) = names.filter(|n| n.names.len() != stored.len()) {
        return Err(CubeError::user(format!(
            "It has {} columns, and names {} columns of its query",
            stored.len(),
            names.names.len()
        )));
    }
    if names.is_none_or(|names| names.is_exact) && found.len() != stored.len() {
        return Err(changed(format!(
            "it has {} columns and its query returns {}",
            stored.len(),
            found.len()
        )));
    }
    let is_in_place = |names: &QueryNames| {
        let mut names_and_found = names.names.iter().zip(&found);
        names_and_found.all(|(name, (_, from))| names.is_same(name, from.name()))
    };
    let mut columns = Vec::with_capacity(stored.len());
    for (i, field) in stored.iter().enumerate() {
        let (qualifier, from) = if let Some(names) = names {
            let name = &names.names[i];
            let same_name = found
                .iter()
                .filter(|(_, from)| names.is_same(name, from.name()));
            match same_name.collect_vec().as_slice() {
                [column] => **column,
                [] => {
                    return Err(changed(format!(
                        "its query doesn't return the column '{}'",
                        name
                    )))
                }
                _ => {
                    return Err(changed(format!(
                        "its query returns several columns '{}'",
                        name
                    )))
                }
            }
        } else {
            found[i]
        };
        let column = Expr::Column(Column::from((qualifier, from)));
        let from = stored_type(from)?;
        let to = field.field_type.as_ref();
        let column = if name_of(&from) == name_of(to) {
            column
        } else if is_wider(&from, to) {
            let to = type_to_arrow_type(to).map_err(|e| CubeError::user(e.to_string()))?;
            column.cast_to(&to, &schema)?
        } else {
            return Err(changed(format!(
                "the column '{}' is '{}' and its query returns '{}'",
                field.name,
                name_of(to),
                name_of(&from)
            )));
        };
        columns.push(column.alias(&field.name));
    }
    if names.is_some_and(|names| names.is_exact && !is_in_place(names)) {
        return Err(changed(
            "its query returns them in another order".to_string(),
        ));
    }
    Ok(LogicalPlanBuilder::from(plan).project(columns)?.build()?)
}

fn changed(what: String) -> CubeError {
    CubeError::user(format!(
        "Its columns have changed: {}. Create the view again with CREATE OR REPLACE VIEW, in the engine that created it.",
        what
    ))
}

/// The type in which Iceberg keeps the values of a column.
fn stored_type(field: &Field) -> Result<Type, CubeError> {
    let schema = schema_of_query(&ArrowSchema::new(vec![field.clone()]))?;
    let field = &schema.as_struct().fields()[0];
    Ok(field.field_type.as_ref().clone())
}

/// Equal for types that differ only in the ids of the fields inside, or in whether those can be null.
fn name_of(t: &Type) -> String {
    match t {
        Type::Struct(t) => {
            let fields = t.fields().iter();
            let mut fields = fields.map(|f| format!("{:?} {}", f.name, name_of(&f.field_type)));
            format!("struct<{}>", fields.join(", "))
        }
        Type::List(t) => format!("list<{}>", name_of(&t.element_field.field_type)),
        Type::Map(t) => {
            let (key, value) = (&t.key_field.field_type, &t.value_field.field_type);
            format!("map<{}, {}>", name_of(key), name_of(value))
        }
        t => t.to_string(),
    }
}

/// Whether the types are of the same kind and no digit is lost. A number that is too large for the
/// stored type is an error when the query runs.
fn is_wider(from: &Type, to: &Type) -> bool {
    use PrimitiveType::*;
    let (Type::Primitive(from), Type::Primitive(to)) = (from, to) else {
        return false;
    };
    match (from, to) {
        (Int | Long, Int | Long) | (Float, Double) => true,
        (Decimal { scale: from, .. }, Decimal { scale: to, .. }) => from <= to,
        (Timestamp, TimestampNs) | (Timestamptz, TimestamptzNs) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::lit;
    use iceberg::spec::{ListType, MapType, NestedField, StructType};

    fn stored(columns: &[(&str, PrimitiveType)]) -> Schema {
        let fields = columns.iter().enumerate().map(|(i, (name, t))| {
            NestedField::optional(i as i32 + 1, *name, Type::Primitive(t.clone())).into()
        });
        Schema::builder().with_fields(fields).build().unwrap()
    }

    fn found(columns: &[(&str, ScalarValue)]) -> LogicalPlan {
        let columns = columns
            .iter()
            .map(|(name, value)| lit(value.clone()).alias(*name));
        let row = LogicalPlanBuilder::empty(true);
        row.project(columns.collect_vec()).unwrap().build().unwrap()
    }

    fn fit(
        columns: &[(&str, ScalarValue)],
        to: &[(&str, PrimitiveType)],
        by_name: bool,
    ) -> Result<Vec<(String, DataType)>, String> {
        let names = to.iter().map(|(name, _)| name.to_string()).collect_vec();
        let names = by_name.then_some(QueryNames {
            names,
            ignores_case: false,
            is_exact: false,
        });
        let plan = with_stored_columns(found(columns), &stored(to), names.as_ref());
        let plan = plan.map_err(|e| e.message)?;
        let fields = plan.schema().fields().iter();
        Ok(fields
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect())
    }

    #[test]
    fn names_and_types() {
        use PrimitiveType::{Decimal, Int, Long, String as Text};
        let (one, text) = (ScalarValue::Int64(Some(1)), ScalarValue::from("a"));
        let columns = [("x", one.clone()), ("y", text.clone())];
        assert_eq!(
            fit(&columns, &[("a", Int), ("b", Text)], false).unwrap(),
            [("a".into(), DataType::Int32), ("b".into(), DataType::Utf8)]
        );
        // The table has a new column, or its columns are in another order.
        assert_eq!(
            fit(&columns, &[("y", Text)], true).unwrap(),
            [("y".into(), DataType::Utf8)]
        );
        let names = QueryNames {
            names: vec!["y".to_string(), "x".to_string()],
            ignores_case: false,
            is_exact: true,
        };
        let to = stored(&[("y", Text), ("x", Long)]);
        let error = with_stored_columns(found(&columns), &to, Some(&names)).unwrap_err();
        assert!(error.message.contains("another order"), "{}", error);
        let error = |to: &[(&str, PrimitiveType)], by_name| fit(&columns, to, by_name).unwrap_err();
        assert!(error(&[("y", Text)], false).contains("returns 2"));
        assert!(error(&[("z", Text)], true).contains("doesn't return the column 'z'"));
        assert!(error(&[("x", Text)], true).contains("'x' is 'string'"));
        assert!(error(&[("y", Long)], true).contains("OR REPLACE"));

        let decimal = |scale| Decimal {
            precision: 38,
            scale,
        };
        let price = [("p", ScalarValue::Decimal128(Some(105), 5, 2))];
        assert_eq!(
            fit(&price, &[("p", decimal(4))], false).unwrap(),
            [("p".into(), DataType::Decimal128(38, 4))]
        );
        assert!(fit(&price, &[("p", decimal(1))], false).is_err());
    }

    #[test]
    fn nested_types() {
        let list_of = |id, element: PrimitiveType| {
            let element = NestedField::list_element(id, Type::Primitive(element), true);
            Type::List(ListType::new(element.into()))
        };
        let struct_of = |fields: &[(&str, Type)]| {
            let fields = fields.iter().zip(20..);
            let fields =
                fields.map(|((name, t), id)| NestedField::optional(id, *name, t.clone()).into());
            Type::Struct(StructType::new(fields.collect()))
        };
        let map_of = |key: PrimitiveType, value: Type| {
            let key = NestedField::map_key_element(30, Type::Primitive(key));
            let value = NestedField::map_value_element(31, value, false);
            Type::Map(MapType::new(key.into(), value.into()))
        };
        let (int, text) = (PrimitiveType::Int, PrimitiveType::String);
        let tags =
            |id, element: &PrimitiveType| struct_of(&[("tags", list_of(id, element.clone()))]);
        let stored = map_of(text.clone(), tags(7, &text));
        let fits = |table: &Type| {
            let table = Field::new("c", type_to_arrow_type(table).unwrap(), true);
            let row = ScalarValue::try_new_null(table.data_type()).unwrap();
            let columns = NestedField::optional(1, "c", stored.clone()).into();
            let columns = Schema::builder().with_fields([columns]).build().unwrap();
            with_stored_columns(found(&[("c", row)]), &columns, None).map_err(|e| e.message)
        };
        fits(&map_of(text.clone(), tags(8, &text))).unwrap();
        let error = fits(&map_of(text.clone(), tags(8, &int))).unwrap_err();
        let expected = r#"is 'map<string, struct<"tags" list<string>>>' and its query returns 'map<string, struct<"tags" list<int>>>'"#;
        assert!(error.contains(expected), "{}", error);
        let list = || list_of(8, text.clone());
        for changed in [
            map_of(int.clone(), tags(8, &text)),
            map_of(text.clone(), struct_of(&[("labels", list())])),
            map_of(
                text.clone(),
                struct_of(&[("tags", list()), ("n", Type::Primitive(int.clone()))]),
            ),
        ] {
            assert!(fits(&changed).is_err(), "{:?}", changed);
        }
    }
}
