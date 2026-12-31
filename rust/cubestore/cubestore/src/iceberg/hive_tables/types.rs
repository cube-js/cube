use iceberg::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, StructType, Type,
};

const MAX_DEPTH: usize = 64;

/// Gives each field of a table its id. Hive has none, so they are only good for one query.
#[derive(Default)]
pub struct FieldIds(i32);

impl FieldIds {
    pub fn next(&mut self) -> i32 {
        self.0 += 1;
        self.0
    }
}

/// The type that a column of a Hive type is read as. `None` if there is no such type, like for
/// unions and intervals.
pub fn parse_type(text: &str, ids: &mut FieldIds) -> Option<Type> {
    let mut parser = Parser { rest: text, ids };
    let parsed = parser.any_type(0)?;
    parser.rest.trim().is_empty().then_some(parsed)
}

struct Parser<'a> {
    rest: &'a str,
    ids: &'a mut FieldIds,
}

impl<'a> Parser<'a> {
    fn take(&mut self, symbol: char) -> Option<()> {
        self.rest = self.rest.trim_start().strip_prefix(symbol)?;
        Some(())
    }

    /// All up to the next one of `ends`.
    fn until(&mut self, ends: &[char]) -> &'a str {
        let end = self.rest.find(ends).unwrap_or(self.rest.len());
        let (text, rest) = self.rest.split_at(end);
        self.rest = rest;
        text.trim()
    }

    fn any_type(&mut self, depth: usize) -> Option<Type> {
        if depth > MAX_DEPTH {
            return None;
        }
        let name = self.until(&['<', '>', '(', ',']).to_ascii_lowercase();
        Some(Type::Primitive(match name.as_str() {
            "array" => {
                self.take('<')?;
                let element = self.field("element", depth)?;
                self.take('>')?;
                return Some(Type::List(ListType::new(element)));
            }
            "map" => {
                self.take('<')?;
                let key = self.ids.next();
                let key_type = self.any_type(depth + 1)?;
                let key = NestedField::required(key, "key", key_type);
                self.take(',')?;
                let value = self.field("value", depth)?;
                self.take('>')?;
                return Some(Type::Map(MapType::new(key.into(), value)));
            }
            "struct" => {
                self.take('<')?;
                let mut fields = Vec::new();
                loop {
                    let name = self.until(&[':', '<', '>', ',']).to_lowercase();
                    self.take(':')?;
                    fields.push(self.field(&name, depth)?);
                    if self.take(',').is_none() {
                        break;
                    }
                }
                self.take('>')?;
                return Some(Type::Struct(StructType::new(fields)));
            }
            "boolean" => PrimitiveType::Boolean,
            "tinyint" | "smallint" | "int" | "integer" => PrimitiveType::Int,
            "bigint" => PrimitiveType::Long,
            "float" => PrimitiveType::Float,
            "double" | "double precision" => PrimitiveType::Double,
            "date" => PrimitiveType::Date,
            "timestamp" => PrimitiveType::Timestamp,
            "timestamp with local time zone" => PrimitiveType::Timestamptz,
            "string" => PrimitiveType::String,
            "varchar" | "char" => {
                self.arguments()?;
                PrimitiveType::String
            }
            "binary" => PrimitiveType::Binary,
            "decimal" | "numeric" => {
                let (precision, scale) = match self.arguments()?.as_slice() {
                    [] => (10, 0),
                    [precision] => (*precision, 0),
                    [precision, scale] => (*precision, *scale),
                    _ => return None,
                };
                if precision == 0 || precision > 38 || scale > precision {
                    return None;
                }
                PrimitiveType::Decimal { precision, scale }
            }
            _ => return None,
        }))
    }

    fn field(&mut self, name: &str, depth: usize) -> Option<NestedFieldRef> {
        let id = self.ids.next();
        Some(NestedField::optional(id, name, self.any_type(depth + 1)?).into())
    }

    /// The numbers after a type, such as `(10,2)`.
    fn arguments(&mut self) -> Option<Vec<u32>> {
        if self.take('(').is_none() {
            return Some(Vec::new());
        }
        let numbers = self.until(&[')']).split(',');
        let numbers = numbers.map(|n| n.trim().parse().unwrap_or(0)).collect();
        self.take(')')?;
        Some(numbers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Option<String> {
        parse_type(text, &mut FieldIds::default()).map(|t| t.to_string())
    }

    #[test]
    fn types() {
        for (text, expected) in [
            ("smallint", "int"),
            ("bigint", "long"),
            ("varchar(20)", "string"),
            ("decimal(12,2)", "decimal(12, 2)"),
            ("decimal", "decimal(10, 0)"),
            ("timestamp with local time zone", "timestamptz"),
        ] {
            assert_eq!(parse(text).as_deref(), Some(expected), "{}", text);
        }
        for text in [
            "",
            "uniontype<int,string>",
            "array<int",
            "array<int>>",
            "struct<a>",
            "decimal(50,2)",
            "decimal(10",
            "int)",
            "interval_day_time",
            &format!("{}int{}", "array<".repeat(100), ">".repeat(100)),
        ] {
            assert_eq!(parse(text), None, "{}", text);
        }
    }

    #[test]
    fn nested_types() {
        let mut ids = FieldIds::default();
        let text =
            "struct<Name:string,tags:array<varchar(5)>,m:map<string,struct<x:decimal(5,1),y:int>>>";
        let Some(Type::Struct(fields)) = parse_type(text, &mut ids) else {
            panic!("Expected a struct");
        };
        let names = fields.fields().iter().map(|f| f.name.as_str());
        assert_eq!(names.collect::<Vec<_>>(), ["name", "tags", "m"]);
        // Three fields, an element, a key, a value and its two fields.
        assert_eq!(ids.next(), 9);
        let Type::Map(map) = fields.fields()[2].field_type.as_ref() else {
            panic!("Expected a map");
        };
        let Type::Struct(value) = map.value_field.field_type.as_ref() else {
            panic!("Expected a struct");
        };
        assert_eq!(value.fields()[0].field_type.to_string(), "decimal(5, 1)");
    }
}
