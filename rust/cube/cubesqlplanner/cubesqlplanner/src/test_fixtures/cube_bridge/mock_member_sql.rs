use crate::cube_bridge::member_sql::{
    CompiledMemberTemplate, FilterGroupItem, FilterParamsColumn, FilterParamsItem, MemberSql,
    SqlTemplate, SqlTemplateArgs,
};
use crate::test_fixtures::cube_bridge::MockFilterParamsCallback;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// Test helper: extract the compiled `(template, args)` from a mock member sql.
pub fn mock_compiled(sql: Rc<dyn MemberSql>) -> (SqlTemplate, SqlTemplateArgs) {
    let c = sql
        .as_any()
        .downcast::<MockMemberSql>()
        .expect("expected MockMemberSql")
        .compiled();
    (c.template, c.args)
}

/// Mock implementation of MemberSql for testing
/// Parses template strings like "{CUBE.field} / {other_cube.field} + {revenue}"
/// and converts them to "{arg:0} / {arg:1} + {arg:2}" with extracted symbol paths
#[derive(Debug)]
pub struct MockMemberSql {
    template: SqlTemplate,
    args: SqlTemplateArgs,
    args_names: Vec<String>,
}

impl MockMemberSql {
    /// Create a new MockMemberSql from a template string
    /// Example: "{CUBE.field} / {other_cube.cube2.field} + {revenue}"
    pub fn new(template: impl Into<String>) -> Result<Self, CubeError> {
        let template_str = template.into();
        let (parsed_template, args, args_names) = Self::parse_template(&template_str)?;

        Ok(Self {
            template: SqlTemplate::String(parsed_template),
            args,
            args_names,
        })
    }

    /// Keeps `text` verbatim with no references, for a function whose body is not a
    /// SQL template, such as a `case.when[].context` condition.
    pub fn literal(text: impl Into<String>) -> Self {
        Self {
            template: SqlTemplate::String(text.into()),
            args: SqlTemplateArgs::default(),
            args_names: Vec::new(),
        }
    }

    /// Pre-aggregation single reference: "orders.created_at" → (orders) => orders.created_at → "orders.created_at"
    pub fn pre_agg_single_ref(member_path: impl Into<String>) -> Result<Self, CubeError> {
        let path = member_path.into();
        let path_parts: Vec<String> = path.split('.').map(|s| s.to_string()).collect();

        if path_parts.is_empty() || path_parts.iter().any(|p| p.is_empty()) {
            return Err(CubeError::user(format!(
                "Invalid path in pre-aggregation: {}",
                path
            )));
        }

        let mut args = SqlTemplateArgs::default();
        let arg_name = path_parts[0].clone();
        let index = args.insert_symbol_path(path_parts);

        Ok(Self {
            template: SqlTemplate::String(format!("{{arg:{}}}", index)),
            args,
            args_names: vec![arg_name],
        })
    }

    /// Pre-aggregation array references: ["orders.status", "line_items.id"] → (orders, line_items) => [orders.status, line_items.id]
    pub fn pre_agg_array_refs(member_paths: Vec<impl Into<String>>) -> Result<Rc<Self>, CubeError> {
        let paths: Vec<String> = member_paths.into_iter().map(|p| p.into()).collect();

        if paths.is_empty() {
            return Err(CubeError::user(
                "Pre-aggregation array references cannot be empty".to_string(),
            ));
        }

        let mut all_args = SqlTemplateArgs::default();
        let mut all_args_names = Vec::new();
        let mut template_elements = Vec::new();

        for path in &paths {
            let path_parts: Vec<String> = path.split('.').map(|s| s.to_string()).collect();

            if path_parts.is_empty() || path_parts.iter().any(|p| p.is_empty()) {
                return Err(CubeError::user(format!(
                    "Invalid path in pre-aggregation: {}",
                    path
                )));
            }

            let arg_name = path_parts[0].clone();
            if !all_args_names.contains(&arg_name) {
                all_args_names.push(arg_name);
            }

            let index = all_args.insert_symbol_path(path_parts);
            template_elements.push(format!("{{arg:{}}}", index));
        }

        Ok(Rc::new(Self {
            template: SqlTemplate::StringVec(template_elements),
            args: all_args,
            args_names: all_args_names,
        }))
    }

    /// Pre-aggregation array references where an element may interpolate the
    /// cube itself: `["{CUBE}.count", "{CUBE.status}", "city"]`. A brace-free
    /// element is a plain member path, recorded the way
    /// `pre_agg_array_refs` records it, so both forms can be mixed in one list.
    pub fn pre_agg_array_templates(members: Vec<String>) -> Result<Rc<Self>, CubeError> {
        let mut args = SqlTemplateArgs::default();
        let mut args_names = Vec::new();
        let mut template_elements = Vec::new();

        for member in &members {
            if member.contains('{') {
                template_elements.push(Self::parse_template_into(
                    member,
                    &mut args,
                    &mut args_names,
                )?);
            } else {
                let path_parts: Vec<String> = member.split('.').map(|s| s.to_string()).collect();
                if path_parts.iter().any(|p| p.is_empty()) {
                    return Err(CubeError::user(format!(
                        "Invalid path in pre-aggregation: {}",
                        member
                    )));
                }
                let arg_name = path_parts[0].clone();
                if !args_names.contains(&arg_name) {
                    args_names.push(arg_name);
                }
                let index = args.insert_symbol_path(path_parts);
                template_elements.push(format!("{{arg:{}}}", index));
            }
        }

        Ok(Rc::new(Self {
            template: SqlTemplate::StringVec(template_elements),
            args,
            args_names,
        }))
    }

    /// Parse the template string and extract symbol paths
    /// Converts "{path.to.symbol}" to "{arg:N}" and collects paths
    fn parse_template(template: &str) -> Result<(String, SqlTemplateArgs, Vec<String>), CubeError> {
        let mut args = SqlTemplateArgs::default();
        let mut args_names = Vec::new();
        let result = Self::parse_template_into(template, &mut args, &mut args_names)?;
        Ok((result, args, args_names))
    }

    // Parses one template, recording its dependencies into the given args so
    // several templates can share one dependency list.
    fn parse_template_into(
        template: &str,
        args: &mut SqlTemplateArgs,
        args_names: &mut Vec<String>,
    ) -> Result<String, CubeError> {
        let mut result = String::new();

        let mut chars = template.chars().peekable();

        while let Some(ch) = chars.next() {
            if ch == '{' {
                // Check if it's an escaped brace
                if chars.peek() == Some(&'{') {
                    chars.next(); // consume second '{'
                    result.push_str("{{");
                    continue;
                }

                // Extract content until closing '}'
                let mut path = String::new();
                let mut found_closing = false;

                for ch in chars.by_ref() {
                    if ch == '}' {
                        found_closing = true;
                        break;
                    }
                    path.push(ch);
                }

                if !found_closing {
                    return Err(CubeError::user(format!(
                        "Unclosed brace in template: {}",
                        template
                    )));
                }

                // `{SECURITY_VALUE:<value>}` records a security context value and
                // yields `{sv:N}`. Equal values collapse to one index, the way the
                // JS member-sql compiler dedups them.
                if let Some(value) = path.strip_prefix("SECURITY_VALUE:") {
                    let index = args.insert_security_context_value(value.to_string());
                    result.push_str(&format!("{{sv:{}}}", index));
                    continue;
                }

                // `{FILTER_PARAMS_COLUMN:<member>:<column>}` records a FILTER_PARAMS
                // binding whose column is a plain string, the way
                // `.filter('created_at')` is written in the data model, and
                // `{FILTER_PARAMS:<member>:<column>}` one whose column is a
                // callback, where `[path]` is a member reference recorded into
                // this template's own args and `%N` stands for the Nth filter
                // value the planner passes at render time. `<member>` is
                // `<cube>.<member>` optionally followed by `@<shift>`, which
                // addresses the named time shift the way
                // `.time_shifts.<shift>.filter(...)` does.
                if path.starts_with("FILTER_PARAMS_COLUMN:") || path.starts_with("FILTER_PARAMS:") {
                    let item = Self::parse_filter_params_item(&path, args, args_names)?;
                    let index = args.insert_filter_params(item);
                    result.push_str(&format!("{{fp:{}}}", index));
                    continue;
                }

                // `{FILTER_GROUP|<item>|<item>}` records several of the bindings
                // above as one group and yields `{fg:N}`. `|` separates the
                // items, since the scanner above stops at the first `}` and so
                // cannot nest their braces.
                if let Some(body) = path.strip_prefix("FILTER_GROUP|") {
                    let filter_params = body
                        .split('|')
                        .map(|spec| Self::parse_filter_params_item(spec.trim(), args, args_names))
                        .collect::<Result<Vec<_>, _>>()?;
                    let index = args.insert_filter_group(FilterGroupItem { filter_params });
                    result.push_str(&format!("{{fg:{}}}", index));
                    continue;
                }

                // Parse the path and add to symbol_paths
                let path_parts: Vec<String> = path.split('.').map(|s| s.to_string()).collect();

                if path_parts.is_empty() || path_parts.iter().any(|p| p.is_empty()) {
                    return Err(CubeError::user(format!(
                        "Invalid path in template: {}",
                        path
                    )));
                }

                // Extract top-level arg name
                let arg_name = path_parts[0].clone();
                if !args_names.contains(&arg_name) {
                    args_names.push(arg_name);
                }

                let index = args.insert_symbol_path(path_parts);
                result.push_str(&format!("{{arg:{}}}", index));
            } else if ch == '}' {
                // Check if it's an escaped brace
                if chars.peek() == Some(&'}') {
                    chars.next(); // consume second '}'
                    result.push_str("}}");
                    continue;
                }
                result.push(ch);
            } else {
                result.push(ch);
            }
        }

        Ok(result)
    }

    // Parses one `FILTER_PARAMS_COLUMN:<member>:<column>` /
    // `FILTER_PARAMS:<member>:<column>` binding spec.
    fn parse_filter_params_item(
        spec: &str,
        args: &mut SqlTemplateArgs,
        args_names: &mut Vec<String>,
    ) -> Result<FilterParamsItem, CubeError> {
        if let Some(body) = spec.strip_prefix("FILTER_PARAMS_COLUMN:") {
            let (cube_name, name, time_shift_name, column) = Self::parse_filter_params_body(body)?;
            Ok(FilterParamsItem {
                cube_name,
                name,
                time_shift_name,
                column: FilterParamsColumn::String(column),
            })
        } else if let Some(body) = spec.strip_prefix("FILTER_PARAMS:") {
            let (cube_name, name, time_shift_name, column) = Self::parse_filter_params_body(body)?;
            let column = Self::parse_column_references(&column, args, args_names)?;
            Ok(FilterParamsItem {
                cube_name,
                name,
                time_shift_name,
                column: FilterParamsColumn::Callback(Rc::new(MockFilterParamsCallback::new(
                    column,
                ))),
            })
        } else {
            Err(CubeError::user(format!(
                "FILTER_PARAMS binding must start with `FILTER_PARAMS:` or \
                 `FILTER_PARAMS_COLUMN:`: {}",
                spec
            )))
        }
    }

    // Splits a `<cube>[.<alias>...].<member>[@<shift>]:<column>` FILTER_PARAMS body.
    fn parse_filter_params_body(
        body: &str,
    ) -> Result<(String, String, Option<String>, String), CubeError> {
        let (member, column) = body.split_once(':').ok_or_else(|| {
            CubeError::user(format!(
                "FILTER_PARAMS needs a `<cube>.<member>:<column>` body: {}",
                body
            ))
        })?;
        // The scanner above stops at the first `}`, so a column carrying one
        // would have been cut short here.
        if column.is_empty() || column.contains('{') {
            return Err(CubeError::user(format!(
                "FILTER_PARAMS column must be non-empty and reference members as `[path]`: {}",
                column
            )));
        }
        let (member, time_shift_name) = match member.split_once('@') {
            Some((member, shift)) if !shift.is_empty() => (member, Some(shift.to_string())),
            Some(_) => {
                return Err(CubeError::user(format!(
                    "FILTER_PARAMS time shift name must be non-empty: {}",
                    member
                )))
            }
            None => (member, None),
        };
        // A path through join aliases keeps them in the cube part, the way
        // `FILTER_PARAMS.<cube>.<alias>.<member>` records it.
        let (cube_path, name) = member
            .rsplit_once('.')
            .filter(|(cube_path, name)| {
                !name.is_empty() && cube_path.split('.').all(|p| !p.is_empty())
            })
            .ok_or_else(|| {
                CubeError::user(format!(
                    "FILTER_PARAMS member must be `<cube>[.<alias>...].<member>`: {}",
                    member
                ))
            })?;
        Ok((
            cube_path.to_string(),
            name.to_string(),
            time_shift_name,
            column.to_string(),
        ))
    }

    // Replaces every `[path.to.member]` in a callback column with the `{arg:N}`
    // placeholder of its recorded path.
    fn parse_column_references(
        column: &str,
        args: &mut SqlTemplateArgs,
        args_names: &mut Vec<String>,
    ) -> Result<String, CubeError> {
        let mut result = String::new();
        let mut rest = column;

        while let Some(open) = rest.find('[') {
            result.push_str(&rest[..open]);
            let after = &rest[open + 1..];
            let close = after.find(']').ok_or_else(|| {
                CubeError::user(format!("Unclosed member reference in column: {}", column))
            })?;

            let path_parts: Vec<String> =
                after[..close].split('.').map(|s| s.to_string()).collect();
            if path_parts.iter().any(|p| p.is_empty()) {
                return Err(CubeError::user(format!(
                    "Invalid member reference in column: {}",
                    column
                )));
            }

            let arg_name = path_parts[0].clone();
            if !args_names.contains(&arg_name) {
                args_names.push(arg_name);
            }
            let index = args.insert_symbol_path(path_parts);
            result.push_str(&format!("{{arg:{}}}", index));

            rest = &after[close + 1..];
        }
        result.push_str(rest);

        Ok(result)
    }
}

impl MockMemberSql {
    pub fn compiled(&self) -> CompiledMemberTemplate {
        CompiledMemberTemplate {
            template: self.template.clone(),
            args: self.args.clone(),
        }
    }
}

impl MemberSql for MockMemberSql {
    fn args_names(&self) -> &Vec<String> {
        &self.args_names
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_path() {
        let mock = MockMemberSql::new("{CUBE.field}").unwrap();

        assert_eq!(mock.template, SqlTemplate::String("{arg:0}".to_string()));
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(mock.args_names, vec!["CUBE"]);
    }

    #[test]
    fn test_multiple_paths() {
        let mock = MockMemberSql::new("{CUBE.field} / {other_cube.field}").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("{arg:0} / {arg:1}".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 2);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(mock.args.symbol_paths[1], vec!["other_cube", "field"]);
        assert_eq!(mock.args_names, vec!["CUBE", "other_cube"]);
    }

    #[test]
    fn test_nested_path() {
        let mock = MockMemberSql::new("{other_cube.cube2.field}").unwrap();

        assert_eq!(mock.template, SqlTemplate::String("{arg:0}".to_string()));
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(
            mock.args.symbol_paths[0],
            vec!["other_cube", "cube2", "field"]
        );
        assert_eq!(mock.args_names, vec!["other_cube"]);
    }

    #[test]
    fn test_complex_expression() {
        let mock =
            MockMemberSql::new("{CUBE.field} / {other_cube.cube2.field} + {revenue}").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("{arg:0} / {arg:1} + {arg:2}".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 3);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(
            mock.args.symbol_paths[1],
            vec!["other_cube", "cube2", "field"]
        );
        assert_eq!(mock.args.symbol_paths[2], vec!["revenue"]);
        assert_eq!(mock.args_names, vec!["CUBE", "other_cube", "revenue"]);
    }

    #[test]
    fn test_duplicate_paths() {
        let mock = MockMemberSql::new("{CUBE.field} + {CUBE.field}").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("{arg:0} + {arg:0}".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(mock.args_names, vec!["CUBE"]);
    }

    #[test]
    fn test_same_top_level_different_paths() {
        let mock = MockMemberSql::new("{CUBE.field1} + {CUBE.field2}").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("{arg:0} + {arg:1}".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 2);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field1"]);
        assert_eq!(mock.args.symbol_paths[1], vec!["CUBE", "field2"]);
        assert_eq!(mock.args_names, vec!["CUBE"]);
    }

    #[test]
    fn test_with_text() {
        let mock = MockMemberSql::new("SUM({CUBE.amount}) * 100").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("SUM({arg:0}) * 100".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "amount"]);
        assert_eq!(mock.args_names, vec!["CUBE"]);
    }

    #[test]
    fn test_escaped_braces() {
        let mock = MockMemberSql::new("{{literal}} {CUBE.field}").unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::String("{{literal}} {arg:0}".to_string())
        );
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(mock.args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(mock.args_names, vec!["CUBE"]);
    }

    #[test]
    fn test_unclosed_brace_error() {
        let result = MockMemberSql::new("{CUBE.field");

        assert!(result.is_err());
        assert!(result.unwrap_err().message.contains("Unclosed brace"));
    }

    #[test]
    fn test_empty_path_error() {
        let result = MockMemberSql::new("{}");

        assert!(result.is_err());
        assert!(result.unwrap_err().message.contains("Invalid path"));
    }

    #[test]
    fn test_compile_template_sql() {
        let mock = Rc::new(MockMemberSql::new("{CUBE.field} / {other.field}").unwrap());
        let (template, args) = mock_compiled(mock);

        match template {
            SqlTemplate::String(s) => {
                assert_eq!(s, "{arg:0} / {arg:1}");
            }
            _ => panic!("Expected String template"),
        }

        assert_eq!(args.symbol_paths.len(), 2);
        assert_eq!(args.symbol_paths[0], vec!["CUBE", "field"]);
        assert_eq!(args.symbol_paths[1], vec!["other", "field"]);
    }

    #[test]
    fn test_pre_agg_single_ref() {
        let mock = MockMemberSql::pre_agg_single_ref("orders.created_at").unwrap();

        assert_eq!(mock.template, SqlTemplate::String("{arg:0}".to_string()));
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(mock.args.symbol_paths[0], vec!["orders", "created_at"]);
        assert_eq!(mock.args_names, vec!["orders"]);
    }

    #[test]
    fn test_pre_agg_single_ref_with_joins() {
        let mock = MockMemberSql::pre_agg_single_ref("users.orders.created_at").unwrap();

        assert_eq!(mock.template, SqlTemplate::String("{arg:0}".to_string()));
        assert_eq!(mock.args.symbol_paths.len(), 1);
        assert_eq!(
            mock.args.symbol_paths[0],
            vec!["users", "orders", "created_at"]
        );
        assert_eq!(mock.args_names, vec!["users"]);
    }

    #[test]
    fn test_pre_agg_array_refs_simple() {
        let mock =
            MockMemberSql::pre_agg_array_refs(vec!["orders.status", "orders.amount"]).unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::StringVec(vec!["{arg:0}".to_string(), "{arg:1}".to_string()])
        );
        assert_eq!(mock.args.symbol_paths.len(), 2);
        assert_eq!(mock.args.symbol_paths[0], vec!["orders", "status"]);
        assert_eq!(mock.args.symbol_paths[1], vec!["orders", "amount"]);
        assert_eq!(mock.args_names, vec!["orders"]);
    }

    #[test]
    fn test_pre_agg_array_refs_multiple_cubes() {
        let mock = MockMemberSql::pre_agg_array_refs(vec![
            "orders.status",
            "line_items.product_id",
            "orders.amount",
        ])
        .unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::StringVec(vec![
                "{arg:0}".to_string(),
                "{arg:1}".to_string(),
                "{arg:2}".to_string()
            ])
        );
        assert_eq!(mock.args.symbol_paths.len(), 3);
        assert_eq!(mock.args.symbol_paths[0], vec!["orders", "status"]);
        assert_eq!(mock.args.symbol_paths[1], vec!["line_items", "product_id"]);
        assert_eq!(mock.args.symbol_paths[2], vec!["orders", "amount"]);
        assert_eq!(mock.args_names, vec!["orders", "line_items"]);
    }

    #[test]
    fn test_pre_agg_array_refs_with_joins() {
        let mock =
            MockMemberSql::pre_agg_array_refs(vec!["visitors.aaa.dim_1", "visitors.bbb.dim2"])
                .unwrap();

        assert_eq!(
            mock.template,
            SqlTemplate::StringVec(vec!["{arg:0}".to_string(), "{arg:1}".to_string()])
        );
        assert_eq!(mock.args.symbol_paths.len(), 2);
        assert_eq!(mock.args.symbol_paths[0], vec!["visitors", "aaa", "dim_1"]);
        assert_eq!(mock.args.symbol_paths[1], vec!["visitors", "bbb", "dim2"]);
        assert_eq!(mock.args_names, vec!["visitors"]);
    }

    #[test]
    fn test_pre_agg_array_refs_empty_error() {
        let empty_vec: Vec<String> = vec![];
        let result = MockMemberSql::pre_agg_array_refs(empty_vec);
        assert!(result.is_err());
        assert!(result.unwrap_err().message.contains("cannot be empty"));
    }

    #[test]
    fn test_pre_agg_array_refs_compile_to_string_vec() {
        let mock =
            MockMemberSql::pre_agg_array_refs(vec!["orders.status", "line_items.product_id"])
                .unwrap();

        let (template, args) = mock_compiled(mock);

        match template {
            SqlTemplate::StringVec(vec) => {
                assert_eq!(vec.len(), 2);
                assert_eq!(vec[0], "{arg:0}");
                assert_eq!(vec[1], "{arg:1}");
            }
            _ => panic!("Expected StringVec template"),
        }

        assert_eq!(args.symbol_paths.len(), 2);
        assert_eq!(args.symbol_paths[0], vec!["orders", "status"]);
        assert_eq!(args.symbol_paths[1], vec!["line_items", "product_id"]);
    }
}
