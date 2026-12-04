use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::sql_templates::PlanSqlTemplates;
use cubenativeutils::CubeError;
use lazy_static::lazy_static;
use regex::{Captures, Regex};
use std::collections::HashMap;

//const PARAMS_MATCH_REGEXP = /\$(\d+)\$/g;
lazy_static! {
    static ref PARAMS_MATCH_RE: Regex = Regex::new(r"\$_(\d+)_\$").unwrap();
}

/// Placeholders are plain text, so a `$` in a caller-named identifier could
/// complete one. cubesql resolves annotated SQL last and swaps the stand-in back
/// itself: its `SqlQuery::PLACEHOLDER_DOLLAR` must stay equal to this one.
///
/// Three Private Use Area code points: Unicode assigns them no character, so
/// they show as empty boxes or as whatever icons the font puts there. They never
/// reach the database, only annotated SQL on its way to cubesql carries them.
pub const PLACEHOLDER_DOLLAR: &str = "\u{E000}\u{E001}\u{E002}";

pub fn protect_identifier(identifier: String) -> String {
    if identifier.contains('$') {
        identifier.replace('$', PLACEHOLDER_DOLLAR)
    } else {
        identifier
    }
}

/// What the dialect renders a param as, to find placeholders the allocator did
/// not render.
enum PlaceholderShape {
    /// The same token for every param, e.g. `?`.
    Positional(String),
    /// A prefix followed by the param number, e.g. `$1`, `@_1` or `:b0`.
    Numbered(String),
}

impl PlaceholderShape {
    /// `placeholder` is what the dialect renders some param as.
    fn of(placeholder: &str) -> Option<Self> {
        match placeholder.find(|c: char| c.is_ascii_digit()) {
            None if placeholder.is_empty() => None,
            None => Some(Self::Positional(placeholder.to_string())),
            Some(0) => None,
            Some(digit) => Some(Self::Numbered(placeholder[..digit].to_string())),
        }
    }

    fn example(&self) -> String {
        match self {
            Self::Positional(token) => token.clone(),
            Self::Numbered(prefix) => format!("{}1", prefix),
        }
    }

    /// Counts placeholders outside string literals, quoted identifiers and
    /// comments. The text never starts inside a literal: the planner does not
    /// put params into one. A backslash escapes the next character in quotes in
    /// every dialect here: where it does not, the scan ends up inside a literal
    /// and misses placeholders instead of failing a query that is fine.
    fn count_in(&self, text: &str) -> usize {
        let bytes = text.as_bytes();
        let mut count = 0;
        let mut i = 0;
        while i < bytes.len() {
            if let Some(end) = self.dollar_quoted_end(bytes, i) {
                i = end;
                continue;
            }
            match bytes[i] {
                quote @ (b'\'' | b'"' | b'`') => {
                    i += 1;
                    while i < bytes.len() && bytes[i] != quote {
                        i += if bytes[i] == b'\\' { 2 } else { 1 };
                    }
                    i += 1;
                }
                b'-' if bytes.get(i + 1) == Some(&b'-') => {
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                }
                b'/' if bytes.get(i + 1) == Some(&b'*') => {
                    i += 2;
                    while i < bytes.len() && !bytes[i..].starts_with(b"*/") {
                        i += 1;
                    }
                    i += 2;
                }
                // cubesql's own marker, which the SQL API load path leaves
                // unresolved in SQL it does not run. Not a placeholder to any
                // driver: the database rejects it instead of binding a param.
                b'$' if Self::annotated_marker_end(bytes, i).is_some() => {
                    i = Self::annotated_marker_end(bytes, i).unwrap();
                }
                _ => match self {
                    Self::Positional(token) if bytes[i..].starts_with(token.as_bytes()) => {
                        count += 1;
                        i += token.len();
                    }
                    Self::Numbered(prefix)
                        if bytes[i..].starts_with(prefix.as_bytes())
                            && bytes
                                .get(i + prefix.len())
                                .is_some_and(|b| b.is_ascii_digit())
                            && (i == 0 || !is_identifier_byte(bytes[i - 1])) =>
                    {
                        count += 1;
                        i += prefix.len();
                    }
                    _ => i += 1,
                },
            }
        }
        count
    }

    /// End of the `$N$` marker at `start`, if there is one.
    fn annotated_marker_end(bytes: &[u8], start: usize) -> Option<usize> {
        let digits = bytes[start + 1..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        let end = start + 1 + digits;
        (digits > 0 && bytes.get(end) == Some(&b'$')).then_some(end + 1)
    }

    /// End of the `$tag$ ... $tag$` string opening at `start`, if one does.
    /// Such strings exist in the Postgres family only, the same dialects that
    /// number their params as `$1`. A tag cannot start with a digit, so `$1` is
    /// never an opening.
    fn dollar_quoted_end(&self, bytes: &[u8], start: usize) -> Option<usize> {
        if bytes[start] != b'$'
            || !matches!(self, Self::Numbered(prefix) if prefix == "$")
            || (start > 0 && is_identifier_byte(bytes[start - 1]))
        {
            return None;
        }
        let tag_len = bytes[start + 1..]
            .iter()
            .position(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))?;
        let tag_end = start + 1 + tag_len;
        if bytes[tag_end] != b'$' || bytes[start + 1].is_ascii_digit() {
            return None;
        }
        let tag = &bytes[start..=tag_end];
        let body = tag_end + 1;
        let close = bytes[body..].windows(tag.len()).position(|w| w == tag)?;
        Some(body + close + tag.len())
    }
}

/// `$` too: Postgres allows it inside unquoted identifiers, `a$1` is not a param.
fn is_identifier_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

pub struct ParamsAllocator {
    params: Vec<FilterValue>,
    export_annotated_sql: bool,
}

impl ParamsAllocator {
    pub fn new(export_annotated_sql: bool) -> ParamsAllocator {
        ParamsAllocator {
            params: Vec::new(),
            export_annotated_sql,
        }
    }

    pub fn make_placeholder(&self, index: usize) -> String {
        format!("$_{}_$", index)
    }

    pub fn allocate_param(&mut self, name: &str) -> String {
        // Params allocated during Rust-side planning are already normalized to a
        // string at the call site, so they enter the channel as `FilterValue::Str`.
        // Native params (from the JS side) join later in `build_sql_and_params`
        // and keep their natural type, including `Null`.
        self.params.push(FilterValue::Str(name.to_string()));
        self.make_placeholder(self.params.len() - 1)
    }

    pub fn get_params(&self) -> &Vec<FilterValue> {
        &self.params
    }

    pub fn build_sql_and_params(
        &self,
        sql: &str,
        native_allocated_params: Vec<FilterValue>,
        should_reuse_params: bool,
        templates: &PlanSqlTemplates,
    ) -> Result<(String, Vec<FilterValue>), CubeError> {
        let (sql, params) = self.add_native_allocated_params(sql, &native_allocated_params)?;

        let mut params_in_sql_order = Vec::new();
        let mut param_index_map: HashMap<usize, usize> = HashMap::new();
        let mut error = None;

        let placeholder = |index: usize, error: &mut Option<CubeError>| {
            if self.export_annotated_sql {
                return format!("${}$", index);
            }
            match templates.param(index) {
                Ok(res) => res,
                Err(e) => {
                    if error.is_none() {
                        *error = Some(e);
                    }
                    "$error$".to_string()
                }
            }
        };

        // cubesql scans annotated SQL for `$N$` again
        let push_text = |result: &mut String, text: &str| {
            if self.export_annotated_sql {
                if text.contains('$') {
                    result.push_str(&text.replace('$', PLACEHOLDER_DOLLAR));
                    return;
                }
            } else if text.contains(PLACEHOLDER_DOLLAR) {
                result.push_str(&text.replace(PLACEHOLDER_DOLLAR, "$"));
                return;
            }
            result.push_str(text);
        };

        let mut result_sql = String::with_capacity(sql.len());
        let mut texts = Vec::new();
        let mut text_start = 0;
        for caps in PARAMS_MATCH_RE.captures_iter(&sql) {
            let marker = caps.get(0).unwrap();
            // Not allocated by the planner: text from the data model
            let Some((ind, param)) = Self::param_by_marker(&caps, &params) else {
                continue;
            };
            texts.push(&sql[text_start..marker.start()]);
            push_text(&mut result_sql, &sql[text_start..marker.start()]);
            text_start = marker.end();

            let new_index = match param_index_map.get(&ind) {
                Some(index) if should_reuse_params => *index,
                _ => {
                    let index = params_in_sql_order.len();
                    params_in_sql_order.push(param.clone());
                    param_index_map.insert(ind, index);
                    index
                }
            };
            result_sql.push_str(&placeholder(new_index, &mut error));
        }
        texts.push(&sql[text_start..]);
        push_text(&mut result_sql, &sql[text_start..]);

        if let Some(error) = error {
            return Err(error);
        }
        Self::check_no_stray_placeholders(&texts, params_in_sql_order.len(), templates)?;
        Ok((result_sql, params_in_sql_order))
    }

    /// The driver binds params to every placeholder it sees, so one in the text
    /// would shift each param after it to the wrong position. Annotated SQL is
    /// checked too: cubesql renders its placeholders with the same template.
    ///
    /// Without params there is nothing to shift, and the database rejects the
    /// placeholder itself.
    fn check_no_stray_placeholders(
        texts: &[&str],
        params_count: usize,
        templates: &PlanSqlTemplates,
    ) -> Result<(), CubeError> {
        if params_count == 0 {
            return Ok(());
        }
        let Some(shape) = PlaceholderShape::of(&templates.param(0)?) else {
            return Ok(());
        };
        let stray: usize = texts
            .iter()
            .map(|text| {
                if text.contains(PLACEHOLDER_DOLLAR) {
                    shape.count_in(&text.replace(PLACEHOLDER_DOLLAR, "$"))
                } else {
                    shape.count_in(text)
                }
            })
            .sum();
        if stray == 0 {
            return Ok(());
        }
        // Neither the SQL nor the values go into the message: they can carry
        // data of the security context.
        Err(CubeError::user(format!(
            "Generated SQL has {} parameter placeholder(s) outside of string literals \
             that Cube did not allocate, so the {} query parameter(s) would be bound \
             to the wrong positions. Check the data model SQL for a bare `{}`.",
            stray,
            params_count,
            shape.example(),
        )))
    }

    fn param_by_marker<'a>(
        caps: &Captures,
        params: &'a [FilterValue],
    ) -> Option<(usize, &'a FilterValue)> {
        let ind = caps[1].parse::<usize>().ok()?;
        params.get(ind).map(|param| (ind, param))
    }

    fn add_native_allocated_params(
        &self,
        sql: &str,
        native_allocated_params: &[FilterValue],
    ) -> Result<(String, Vec<FilterValue>), CubeError> {
        lazy_static! {
            static ref NATIVE_PARAMS_MATCH_RE: Regex = Regex::new(r"\$(\d+)\$").unwrap();
        }

        if native_allocated_params.is_empty() {
            Ok((sql.to_string(), self.params.clone()))
        } else {
            let mut result_params = self.params.clone();
            // Occurrences of the same native param index must map to the same
            // internal param: databases like Postgres require expressions in
            // GROUP BY and window PARTITION BY/ORDER BY to be strictly equal,
            // and that includes param placeholders
            let mut native_index_map: HashMap<usize, usize> = HashMap::new();
            let sql = NATIVE_PARAMS_MATCH_RE
                .replace_all(sql, |caps: &Captures| {
                    let Some((ind, param)) = Self::param_by_marker(caps, native_allocated_params)
                    else {
                        return caps[0].to_string();
                    };
                    let internal_ind = *native_index_map.entry(ind).or_insert_with(|| {
                        result_params.push(param.clone());
                        result_params.len() - 1
                    });
                    self.make_placeholder(internal_ind)
                })
                .to_string();
            Ok((sql, result_params))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures::cube_bridge::{MockDriverTools, MockSqlTemplatesRender};
    use std::rc::Rc;

    /// Dialect rendering params as positional `?`, i.e. everything but Postgres.
    fn positional_templates() -> PlanSqlTemplates {
        let driver_tools = MockDriverTools::with_sql_templates(
            MockSqlTemplatesRender::default_templates_with_positional_params(),
        )
        .without_params_reuse();
        PlanSqlTemplates::try_new(Rc::new(driver_tools), false).unwrap()
    }

    fn allocator_with_two_params(export_annotated_sql: bool) -> ParamsAllocator {
        let mut allocator = ParamsAllocator::new(export_annotated_sql);
        allocator.allocate_param("alpha");
        allocator.allocate_param("beta");
        allocator
    }

    #[test]
    fn positional_params_render_one_placeholder_per_param() {
        let allocator = allocator_with_two_params(false);

        let (sql, params) = allocator
            .build_sql_and_params(
                "SELECT $_0_$, $_0_$, $_1_$",
                vec![],
                false,
                &positional_templates(),
            )
            .unwrap();

        assert_eq!(sql, "SELECT ?, ?, ?");
        assert_eq!(
            params,
            vec![
                FilterValue::Str("alpha".to_string()),
                FilterValue::Str("alpha".to_string()),
                FilterValue::Str("beta".to_string()),
            ]
        );
    }

    #[test]
    fn annotated_sql_keeps_placeholders_unrendered_without_reuse() {
        let allocator = allocator_with_two_params(true);

        // The SQL API asks for annotated SQL so that cubesql can re-allocate the
        // params itself; the dialect placeholder must not be rendered here.
        let (sql, params) = allocator
            .build_sql_and_params(
                "SELECT $_0_$, $_0_$, $_1_$",
                vec![],
                false,
                &positional_templates(),
            )
            .unwrap();

        assert_eq!(sql, "SELECT $0$, $1$, $2$");
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn annotated_sql_keeps_placeholders_unrendered_with_reuse() {
        let allocator = allocator_with_two_params(true);

        let (sql, params) = allocator
            .build_sql_and_params(
                "SELECT $_0_$, $_0_$, $_1_$",
                vec![],
                true,
                &positional_templates(),
            )
            .unwrap();

        assert_eq!(sql, "SELECT $0$, $0$, $1$");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn allocated_params_enter_channel_as_str() {
        let mut allocator = ParamsAllocator::new(false);
        let p0 = allocator.allocate_param("alpha");
        let p1 = allocator.allocate_param("beta");

        assert_eq!(p0, "$_0_$");
        assert_eq!(p1, "$_1_$");
        assert_eq!(
            allocator.get_params(),
            &vec![
                FilterValue::Str("alpha".to_string()),
                FilterValue::Str("beta".to_string()),
            ]
        );
    }

    #[test]
    fn native_params_keep_natural_type_including_null() {
        let mut allocator = ParamsAllocator::new(false);
        allocator.allocate_param("internal_a"); // $_0_$
        allocator.allocate_param("internal_b"); // $_1_$

        // Native placeholders use the single-`$` form; a `null` securityContext
        // field, a number, and a boolean must survive the merge with their type
        // intact — `Null` in particular must NOT collapse to an empty string.
        let sql = "SELECT $_0_$, $_1_$, $0$, $1$, $2$";
        let native = vec![
            FilterValue::Null,
            FilterValue::Num(42.0),
            FilterValue::Bool(true),
        ];

        let (rewritten_sql, params) = allocator
            .add_native_allocated_params(sql, &native)
            .expect("merge should succeed");

        // Native placeholders are rewritten into the internal `$_N_$` space,
        // appended after the two internal params.
        assert_eq!(rewritten_sql, "SELECT $_0_$, $_1_$, $_2_$, $_3_$, $_4_$");
        assert_eq!(
            params,
            vec![
                FilterValue::Str("internal_a".to_string()),
                FilterValue::Str("internal_b".to_string()),
                FilterValue::Null,
                FilterValue::Num(42.0),
                FilterValue::Bool(true),
            ]
        );
    }

    #[test]
    fn repeated_native_param_maps_to_single_internal_param() {
        let allocator = ParamsAllocator::new(false);

        // The same native param referenced from several member expressions
        // (e.g. a dimension and window function PARTITION BY inside a measure)
        // must stay a single param, otherwise Postgres rejects the query with
        // "must appear in the GROUP BY clause" as the expressions stop being equal.
        let sql = "SELECT TO_CHAR(d, $0$) x, LAG(m) OVER (PARTITION BY TO_CHAR(d, $0$)), $1$";
        let native = vec![
            FilterValue::Str("month".to_string()),
            FilterValue::Str("other".to_string()),
        ];

        let (rewritten_sql, params) = allocator
            .add_native_allocated_params(sql, &native)
            .expect("merge should succeed");

        assert_eq!(
            rewritten_sql,
            "SELECT TO_CHAR(d, $_0_$) x, LAG(m) OVER (PARTITION BY TO_CHAR(d, $_0_$)), $_1_$"
        );
        assert_eq!(
            params,
            vec![
                FilterValue::Str("month".to_string()),
                FilterValue::Str("other".to_string()),
            ]
        );
    }

    #[test]
    fn protected_identifier_gets_its_dollars_back_in_final_sql() {
        let allocator = allocator_with_two_params(false);

        for identifier in ["cap$_0_$", "$0$", "$", "a\u{E000}1b"] {
            let sql = format!(
                "SELECT $_1_$ \"{}\"",
                protect_identifier(identifier.to_string())
            );
            assert!(!sql["SELECT $_1_$".len()..].contains('$'), "sql: {}", sql);

            let (sql, params) = allocator
                .build_sql_and_params(&sql, vec![], false, &positional_templates())
                .unwrap();

            assert_eq!(sql, format!("SELECT ? \"{}\"", identifier));
            assert_eq!(params, vec![FilterValue::Str("beta".to_string())]);
        }
    }

    #[test]
    fn annotated_sql_keeps_every_other_dollar_protected() {
        let allocator = allocator_with_two_params(true);
        let d = PLACEHOLDER_DOLLAR;

        let sql = format!(
            "SELECT $_1_$ \"{}\", '$0$ off' FROM t WHERE a = $_0_$",
            protect_identifier("$0$".to_string())
        );

        let (sql, params) = allocator
            .build_sql_and_params(&sql, vec![], true, &positional_templates())
            .unwrap();

        assert_eq!(
            sql,
            format!("SELECT $0$ \"{d}0{d}\", '{d}0{d} off' FROM t WHERE a = $1$")
        );
        assert_eq!(
            params,
            vec![
                FilterValue::Str("beta".to_string()),
                FilterValue::Str("alpha".to_string()),
            ]
        );
    }

    #[test]
    fn marker_of_a_param_never_allocated_is_left_as_text() {
        let allocator = allocator_with_two_params(false);

        // The same literal must render the same whether or not the query
        // happens to carry params allocated on the JS side.
        for native in [vec![], vec![FilterValue::Str("native".to_string())]] {
            let (sql, params) = allocator
                .build_sql_and_params(
                    "SELECT '$5$ each', '$_7_$', '$_99999999999999999999999_$', $_1_$",
                    native,
                    true,
                    &positional_templates(),
                )
                .unwrap();

            assert_eq!(
                sql,
                "SELECT '$5$ each', '$_7_$', '$_99999999999999999999999_$', ?"
            );
            assert_eq!(params, vec![FilterValue::Str("beta".to_string())]);
        }
    }

    fn numbered_templates() -> PlanSqlTemplates {
        let driver_tools =
            MockDriverTools::with_sql_templates(MockSqlTemplatesRender::default_templates());
        PlanSqlTemplates::try_new(Rc::new(driver_tools), false).unwrap()
    }

    #[test]
    fn bare_positional_placeholder_in_text_fails_the_query() {
        let allocator = allocator_with_two_params(false);

        for sql in [
            "SELECT ? FROM t WHERE a = $_0_$",
            "SELECT $_1_$ FROM t WHERE a = $_0_$ AND b IN (?)",
            "SELECT 'it\\'s' ? FROM t WHERE a = $_0_$",
        ] {
            let err = allocator
                .build_sql_and_params(sql, vec![], false, &positional_templates())
                .unwrap_err();
            assert!(
                err.message.contains("1 parameter placeholder"),
                "{}",
                err.message
            );
            assert!(!err.message.contains("alpha"), "{}", err.message);
        }
    }

    #[test]
    fn positional_placeholder_in_literals_and_comments_is_fine() {
        let allocator = allocator_with_two_params(false);

        let (sql, params) = allocator
            .build_sql_and_params(
                "SELECT split_part(u, '?', 1), 'a''?', \"c?\", `d?`, 'e\\'?' -- ?\n\
                 /* ? */ FROM t WHERE a = $_0_$",
                vec![],
                false,
                &positional_templates(),
            )
            .unwrap();

        assert!(sql.ends_with("WHERE a = ?"), "{}", sql);
        assert_eq!(params, vec![FilterValue::Str("alpha".to_string())]);
    }

    #[test]
    fn bare_numbered_placeholder_in_text_fails_the_query() {
        let allocator = allocator_with_two_params(false);

        let err = allocator
            .build_sql_and_params(
                "SELECT $1 FROM t WHERE a = $_0_$",
                vec![],
                false,
                &numbered_templates(),
            )
            .unwrap_err();
        assert!(err.message.contains("`$1`"), "{}", err.message);

        let (sql, _) = allocator
            .build_sql_and_params(
                "SELECT a$1, '$1', $$x$$, \"$_9_$\" FROM t WHERE a = $_0_$",
                vec![],
                false,
                &numbered_templates(),
            )
            .unwrap();
        assert!(sql.ends_with("WHERE a = $1"), "{}", sql);
    }

    #[test]
    fn unresolved_annotated_marker_is_not_a_stray_placeholder() {
        // The SQL API load path plans the query without the values of cubesql's
        // member expressions and runs cubesql's SQL instead of this one
        for annotated in [true, false] {
            let allocator = allocator_with_two_params(annotated);

            allocator
                .build_sql_and_params(
                    "SELECT DATE_TRUNC($0$, d), $12$ FROM t WHERE a = $_0_$",
                    vec![],
                    false,
                    &numbered_templates(),
                )
                .unwrap();
        }
    }

    #[test]
    fn dollar_quoted_strings_are_not_scanned() {
        let allocator = allocator_with_two_params(false);

        let (sql, _) = allocator
            .build_sql_and_params(
                "SELECT $$ $1 $$, $fn$ $2 $$ $fn$, $x FROM t WHERE a = $_0_$",
                vec![],
                false,
                &numbered_templates(),
            )
            .unwrap();
        assert!(sql.ends_with("WHERE a = $1"), "{}", sql);

        allocator
            .build_sql_and_params(
                "SELECT $fn$ x $fn$, $1 FROM t WHERE a = $_0_$",
                vec![],
                false,
                &numbered_templates(),
            )
            .unwrap_err();
    }

    #[test]
    fn annotated_sql_is_checked_against_the_dialect_placeholder() {
        let allocator = allocator_with_two_params(true);

        allocator
            .build_sql_and_params("SELECT ?, $_0_$", vec![], false, &positional_templates())
            .unwrap_err();

        // `$1$` never reaches the database as a param: cubesql gets it protected
        let (sql, _) = allocator
            .build_sql_and_params("SELECT '?', $_0_$", vec![], false, &numbered_templates())
            .unwrap();
        assert_eq!(sql, "SELECT '?', $0$");
    }

    #[test]
    fn query_without_params_is_not_checked() {
        let allocator = allocator_with_two_params(false);

        let (sql, params) = allocator
            .build_sql_and_params("SELECT a ? b : c", vec![], false, &positional_templates())
            .unwrap();
        assert_eq!(sql, "SELECT a ? b : c");
        assert!(params.is_empty());
    }
}
