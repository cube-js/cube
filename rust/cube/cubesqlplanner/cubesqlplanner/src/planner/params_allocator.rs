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
#[derive(Debug, PartialEq)]
enum PlaceholderShape {
    /// The same token for every param, e.g. `?`.
    Positional(String),
    /// A prefix followed by the param number, e.g. `$1`, `@_1` or `:b0`.
    Numbered(String),
}

/// Lexical rules that differ between dialects, told apart by the placeholder.
#[derive(Clone, Copy, PartialEq)]
enum Lexis {
    /// `$1`: Postgres and what derives from it.
    Postgres,
    /// `@_1`: MSSQL.
    Mssql,
    /// `?` and the rest: one placeholder for dialects with different rules.
    Mixed,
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

    fn lexis(&self) -> Lexis {
        match self {
            Self::Numbered(prefix) if prefix == "$" => Lexis::Postgres,
            Self::Numbered(prefix) if prefix.starts_with('@') => Lexis::Mssql,
            _ => Lexis::Mixed,
        }
    }

    /// Cheap check that spares most queries the scan.
    fn may_occur_in(&self, text: &str) -> bool {
        match self {
            Self::Positional(token) => text.contains(token.as_str()),
            Self::Numbered(prefix) => {
                text.contains(prefix.as_str())
                    || (prefix.contains('$') && text.contains(PLACEHOLDER_DOLLAR))
            }
        }
    }

    /// Counts placeholders outside string literals, quoted identifiers and
    /// comments. Stops at the first construct that dialects read differently:
    /// a missed placeholder is better than failing a query that is fine.
    fn count_in(&self, sql: &str) -> usize {
        let lexis = self.lexis();
        let bytes = sql.as_bytes();
        let mut count = 0;
        let mut i = 0;
        while i < bytes.len() {
            let rest = &bytes[i..];
            let after_identifier = i > 0 && is_identifier_byte(bytes[i - 1]);
            let skipped = match bytes[i] {
                // A triple-quoted string in BigQuery, a quote inside a string
                // in the others
                quote @ (b'\'' | b'"')
                    if lexis == Lexis::Mixed && rest.starts_with(&[quote; 3]) =>
                {
                    None
                }
                quote @ (b'\'' | b'"' | b'`') => quoted_len(rest, quote, lexis),
                b'[' if lexis == Lexis::Mssql => bracketed_len(rest),
                b'-' if rest.starts_with(b"--") => Some(line_len(rest)),
                b'/' if rest.starts_with(b"/*") => block_comment_len(rest, lexis),
                b'/' if lexis == Lexis::Mixed && rest.starts_with(b"//") => Some(line_len(rest)),
                b'#' if lexis == Lexis::Mixed && !after_identifier => Some(line_len(rest)),
                b'$' if !after_identifier && annotated_marker_len(rest).is_some() => {
                    annotated_marker_len(rest)
                }
                b'$' if !after_identifier
                    && lexis != Lexis::Mssql
                    && dollar_quote_tag(rest).is_some() =>
                {
                    dollar_quoted_len(rest)
                }
                _ => {
                    let placeholder_len = match self {
                        Self::Positional(token) if rest.starts_with(token.as_bytes()) => {
                            Some(token.len())
                        }
                        Self::Numbered(prefix)
                            if !after_identifier
                                && rest.starts_with(prefix.as_bytes())
                                && rest.get(prefix.len()).is_some_and(u8::is_ascii_digit) =>
                        {
                            Some(prefix.len())
                        }
                        _ => None,
                    };
                    count += usize::from(placeholder_len.is_some());
                    Some(placeholder_len.unwrap_or(1))
                }
            };
            let Some(skipped) = skipped else {
                break;
            };
            i += skipped;
        }
        count
    }
}

/// Length of the quoted run `rest` opens with. `None` when it has no end, or
/// when a `\` before the quote may or may not escape it: MSSQL never escapes
/// with it, the others depend on the dialect, the literal prefix and settings.
fn quoted_len(rest: &[u8], quote: u8, lexis: Lexis) -> Option<usize> {
    let mut i = 1;
    while i < rest.len() {
        match rest[i] {
            b'\\' if lexis != Lexis::Mssql => match rest.get(i + 1) {
                Some(next) if *next == quote => return None,
                Some(b'\\') => i += 2,
                _ => i += 1,
            },
            b if b == quote => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// Length of the MSSQL `[identifier]` that `rest` opens with, `]]` is a `]`.
fn bracketed_len(rest: &[u8]) -> Option<usize> {
    let mut i = 1;
    while i < rest.len() {
        match rest[i] {
            b']' if rest.get(i + 1) == Some(&b']') => i += 2,
            b']' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

fn line_len(rest: &[u8]) -> usize {
    rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len())
}

/// Length of the block comment `rest` opens with. Postgres and MSSQL nest
/// them; whether `/*` inside one opens another is unknown for the rest.
fn block_comment_len(rest: &[u8], lexis: Lexis) -> Option<usize> {
    let mut depth = 1;
    let mut i = 2;
    while i < rest.len() {
        if rest[i..].starts_with(b"*/") {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return Some(i);
            }
        } else if rest[i..].starts_with(b"/*") {
            if lexis == Lexis::Mixed {
                return None;
            }
            depth += 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    None
}

/// Length of the `$N$` marker `rest` opens with. It is cubesql's own, left
/// unresolved by the SQL API load path in SQL it does not run, and no driver
/// reads it as a placeholder.
fn annotated_marker_len(rest: &[u8]) -> Option<usize> {
    let digits = rest[1..].iter().take_while(|b| b.is_ascii_digit()).count();
    (digits > 0 && rest.get(digits + 1) == Some(&b'$')).then_some(digits + 2)
}

/// The `$tag$` that `rest` opens a dollar-quoted string with. A tag cannot
/// start with a digit, so `$1` is never an opening.
fn dollar_quote_tag(rest: &[u8]) -> Option<&[u8]> {
    let tag_len = rest[1..]
        .iter()
        .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
        .count();
    let is_tag = rest.get(tag_len + 1) == Some(&b'$') && !rest[1].is_ascii_digit();
    is_tag.then(|| &rest[..tag_len + 2])
}

fn dollar_quoted_len(rest: &[u8]) -> Option<usize> {
    let tag = dollar_quote_tag(rest)?;
    let close = rest[tag.len()..]
        .windows(tag.len())
        .position(|window| window == tag)?;
    Some(close + 2 * tag.len())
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
        let mut rendered_placeholder = None;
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
            let rendered = placeholder(new_index, &mut error);
            result_sql.push_str(&rendered);
            if rendered_placeholder.is_none() && !self.export_annotated_sql {
                rendered_placeholder = Some(rendered);
            }
        }
        texts.push(&sql[text_start..]);
        push_text(&mut result_sql, &sql[text_start..]);

        if let Some(error) = error {
            return Err(error);
        }
        if !params_in_sql_order.is_empty() {
            // Annotated SQL renders no placeholder here, cubesql does it later
            // with the same template. A template that fails is its error to report.
            let placeholder = rendered_placeholder.or_else(|| templates.param(0).ok());
            if let Some(shape) = placeholder.as_deref().and_then(PlaceholderShape::of) {
                Self::check_no_stray_placeholders(&texts, params_in_sql_order.len(), &shape)?;
            }
        }
        Ok((result_sql, params_in_sql_order))
    }

    /// The driver binds params to every placeholder it sees, so one in the text
    /// would shift each param after it to the wrong position.
    fn check_no_stray_placeholders(
        texts: &[&str],
        params_count: usize,
        shape: &PlaceholderShape,
    ) -> Result<(), CubeError> {
        if !texts.iter().any(|text| shape.may_occur_in(text)) {
            return Ok(());
        }
        // One scan over the whole SQL: a literal or a comment can span a param
        let sql = texts.join(" ").replace(PLACEHOLDER_DOLLAR, "$");
        let stray = shape.count_in(&sql);
        if stray == 0 {
            return Ok(());
        }
        // No SQL and no values here: they can carry data of the security context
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
            "SELECT 'it''s' ? FROM t WHERE a = $_0_$",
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
                "SELECT split_part(u, '?', 1), 'a''?', \"c?\", `d?`, 'e\\\\?' -- ?\n\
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

    fn count(placeholder: &str, sql: &str) -> usize {
        PlaceholderShape::of(placeholder).unwrap().count_in(sql)
    }

    #[test]
    fn placeholder_shape_comes_from_what_the_dialect_renders() {
        let numbered = |prefix: &str| Some(PlaceholderShape::Numbered(prefix.to_string()));
        assert_eq!(
            PlaceholderShape::of("?"),
            Some(PlaceholderShape::Positional("?".to_string()))
        );
        assert_eq!(PlaceholderShape::of("$4"), numbered("$"));
        assert_eq!(PlaceholderShape::of("@_1"), numbered("@_"));
        assert_eq!(PlaceholderShape::of(":b0"), numbered(":b"));
        assert_eq!(PlaceholderShape::of(""), None);
        assert_eq!(PlaceholderShape::of("1"), None);
    }

    #[test]
    fn backslash_before_a_quote_never_fails_a_query() {
        // Postgres reads `'\'` as a whole literal, MySQL as an open one
        let sql = r"replace(path, '\', '/') || to_char(amount, '$999')";
        assert_eq!(count("$1", sql), 0);
        assert_eq!(count("?", r"replace(path, '\', '/') || '?'"), 0);
        assert_eq!(count("?", r"'it\'s' || '?'"), 0);
        // The same either way: an escaped backslash or two of them
        assert_eq!(count("?", r"'a\\' ? 'b'"), 1);
        assert_eq!(count("$1", r"$1 || '\'"), 1);
        // MSSQL never escapes with a backslash
        assert_eq!(count("@_1", r"'C:\' + @_1 + 'D:\'"), 1);
        assert_eq!(count("@_1", r"'C:\' + '@_1'"), 0);
    }

    #[test]
    fn dialect_comments_and_strings_hide_placeholders() {
        for sql in [
            "# is this right?\nSELECT 1",
            "# don't drop\nSELECT x LIKE '%?%'",
            "SELECT 1 // why?\n",
            "SELECT '''it's done?'''",
            "SELECT \"\"\"it's done?\"\"\"",
            "SELECT regexp_like(c, $$^a?b$$)",
            "/* outer /* inner */ why? */",
        ] {
            assert_eq!(count("?", sql), 0, "{}", sql);
        }
        // `#` is a part of the name in Oracle
        assert_eq!(count("?", "SELECT emp# + ?"), 1);
        // Not comments in Postgres
        assert_eq!(count("$1", "SELECT a # $1, b #> $2"), 2);
        assert_eq!(count("$1", "/* outer /* inner */ uses $1 here */ $2"), 1);
        assert_eq!(count("$1", "SELECT ''''"), 0);
    }

    #[test]
    fn mssql_brackets_quote_an_identifier() {
        assert_eq!(
            count("@_1", "SELECT [col @_1], [O'Brien], [a]]@_2], @_3"),
            1
        );
        assert_eq!(count("@_1", "SELECT @x, a@_1, '@_1'"), 0);
    }

    #[test]
    fn literal_or_comment_spanning_a_param_is_scanned_as_one() {
        let allocator = allocator_with_two_params(false);

        for sql in [
            "SELECT 1 /* scoped by $_0_$ - ok? */ WHERE a = $_1_$",
            "SELECT 1 WHERE a = $_1_$ -- tenant = $_0_$ ?",
            "SELECT 'prefix $_0_$ it''s ?' WHERE a = $_1_$",
        ] {
            allocator
                .build_sql_and_params(sql, vec![], false, &positional_templates())
                .unwrap();
        }
    }
}
