use crate::CubeError;
use lazy_static::lazy_static;
use regex::Regex;
use std::borrow::Cow;
use std::ffi::OsString;
use std::path::PathBuf;

pub fn path_to_string(p: PathBuf) -> Result<String, CubeError> {
    os_to_string(p.into_os_string())
}

pub fn os_to_string(s: OsString) -> Result<String, CubeError> {
    match s.into_string() {
        Ok(s) => Ok(s),
        Err(s) => Err(CubeError::internal(format!(
            "Cannot convert string to UTF8: {:?}",
            s
        ))),
    }
}

lazy_static! {
    static ref SOURCE_STATEMENT: Regex = {
        let gap = r"(?:\s|--[^\n]*(?:\n|$)|/\*.*?\*/)";
        let name = r#"(?:\w+|"[^"]*"|`[^`]*`)"#;
        // The first word can be anything, so that a mistyped CREATE matches too.
        Regex::new(&format!(
            r"(?is)^{gap}*(\w+){gap}+source\b(?:{gap}+or{gap}+update\b)?(?:{gap}+{name})?"
        ))
        .expect("valid regex")
    };
}

/// The text of a query for logs, without the options of `CREATE SOURCE`, which hold credentials.
/// Also works for text that doesn't parse.
pub fn sql_for_log(query: &str) -> Cow<'_, str> {
    let Some(found) = SOURCE_STATEMENT.captures(query) else {
        return Cow::Borrowed(query);
    };
    let is_query = ["select", "with"]
        .iter()
        .any(|word| found[1].eq_ignore_ascii_case(word));
    if is_query || found[0].len() == query.len() {
        return Cow::Borrowed(query);
    }
    Cow::Owned(format!("{} <options hidden>", &found[0]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_hide_source_options() {
        let options = "AS 'iceberg' VALUES (type = 'rest', credential = 'id:secret')";
        for start in [
            "CREATE SOURCE lake",
            "create source or update \"my lake\"",
            "  CRATE\n/* a */ SOURCE -- b\n OR UPDATE `lake`",
            "CREATE SOURCE",
        ] {
            let logged = sql_for_log(&format!("{} {}", start, options)).to_string();
            assert!(logged.starts_with(start), "{}", logged);
            assert!(!logged.contains("secret"), "{}", logged);
        }
        for query in [
            "SELECT source FROM t WHERE a = 'b'",
            "SELECT a source, b FROM t",
            "WITH source AS (SELECT 1) SELECT * FROM source",
            "INSERT INTO t (source) VALUES ('a')",
            "CREATE TABLE source (id int)",
        ] {
            assert_eq!(sql_for_log(query), query);
        }
    }
}
