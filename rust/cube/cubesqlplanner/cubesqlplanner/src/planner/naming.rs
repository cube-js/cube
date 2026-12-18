use convert_case::{Boundary, Case, Casing};

const UNDERSCORE_UPPER_BOUND: Boundary = Boundary {
    name: "UnderscoreUpper",
    condition: |s, _| {
        s.first() == Some(&"_")
            && s.get(1)
                .map(|c| c.to_uppercase() != c.to_lowercase() && *c == c.to_uppercase())
                == Some(true)
    },
    arg: None,
    start: 0,
    len: 0,
};

fn grapheme_is_uppercase(c: &&str) -> bool {
    c.to_uppercase() != c.to_lowercase() && *c == c.to_uppercase()
}

const UPPER_UPPER_BOUND: Boundary = Boundary {
    name: "UpperUpper",
    condition: |s, _| {
        s.first().map(grapheme_is_uppercase) == Some(true)
            && s.get(1).map(grapheme_is_uppercase) == Some(true)
    },
    arg: None,
    start: 1,
    len: 0,
};

pub fn alias_name(name: &str) -> String {
    let res = name
        .with_boundaries(&[
            UNDERSCORE_UPPER_BOUND,
            UPPER_UPPER_BOUND,
            Boundary::LOWER_UPPER,
            Boundary::DIGIT_UPPER,
            Boundary::ACRONYM,
        ])
        .to_case(Case::Snake)
        .replace(".", "__");
    res
}

pub fn member_alias_name(cube_name: &str, name: &str, suffix: &Option<String>) -> String {
    let suffix = if let Some(suffix) = suffix {
        format!("_{}", suffix)
    } else {
        format!("")
    };

    // For strange reasons, the javascript snake caser used in cube
    // changes first UPPERCASE letter to "_lowercase", prepending "_"
    // This is weird, but to be compatible we have to add it too.
    let mut member_alias = alias_name(name);

    if let Some(fl) = name.chars().next() {
        if fl.is_uppercase() {
            member_alias = format!("_{}", member_alias);
        }
    }

    format!("{}__{}{}", alias_name(cube_name), member_alias, suffix)
}

/// A member's `(alias, canonical alias)`. The canonical alias is the one a query
/// asking for no override gets: it names the member's column in a pre-aggregation
/// table. The default alias is prefixed by `alias_cube`, or is the bare member name
/// without one; the canonical alias is always prefixed by `canonical_cube`.
pub fn member_aliases(
    name: &str,
    alias_override: Option<String>,
    alias_cube: Option<&str>,
    canonical_cube: &str,
) -> (String, String) {
    let alias = alias_override.unwrap_or_else(|| match alias_cube {
        Some(cube) => member_alias_name(cube, name, &None),
        None => alias_name(name),
    });
    let canonical_alias = member_alias_name(canonical_cube, name, &None);
    (alias, canonical_alias)
}
