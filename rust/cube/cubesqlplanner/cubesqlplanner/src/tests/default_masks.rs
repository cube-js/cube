//! A masked member with no `mask` of its own renders the default mask for its
//! type (`CUBEJS_ACCESS_POLICY_MASK_*`), or `NULL` when its type has none.

use crate::cube_bridge::base_query_options::FilterValue;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: secrets
              sql_table: secrets
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: code
                    type: string
                    sql: code
                  - name: score
                    type: number
                    sql: score
                  - name: is_active
                    type: boolean
                    sql: is_active
                  - name: created_at
                    type: time
                    sql: created_at
                  - name: own_mask
                    type: string
                    sql: code
                    mask: own
              measures:
                  - name: count
                    type: count
                  - name: total_score
                    type: number
                    sql: SUM(score)
        views:
            - name: secrets_view
              cubes:
                  - join_path: secrets
                    includes:
                        - code
                        - score
    "})
    .unwrap()
}

fn context() -> TestContext {
    TestContext::new(schema()).unwrap()
}

const DEFAULT_MASKS: &str = indoc! {"
    defaultMasks:
      string: hidden
      number: '-1'
      boolean: 'TRUE'
      time: '2000-01-01'
"};

/// A query for `dimensions` and `measures` with all of them masked.
fn query(dimensions: &[&str], measures: &[&str], default_masks: &str) -> String {
    let list = |items: &[&str]| -> String { items.iter().map(|m| format!("  - {m}\n")).collect() };
    let masked: String = dimensions
        .iter()
        .chain(measures)
        .map(|m| format!("  - member: {m}\n"))
        .collect();
    format!(
        "dimensions:\n{}measures:\n{}maskedMembers:\n{masked}{default_masks}",
        list(dimensions),
        list(measures)
    )
}

fn str_param(value: &str) -> FilterValue {
    FilterValue::Str(value.to_string())
}

#[test]
fn default_masks_render_by_member_type() {
    let ctx = context();
    let dimensions = [
        "secrets.code",
        "secrets.score",
        "secrets.is_active",
        "secrets.created_at",
    ];

    let (sql, params) = ctx
        .build_sql_and_params(&query(&dimensions, &["secrets.total_score"], DEFAULT_MASKS))
        .unwrap();

    assert!(sql.contains("$1 \"secrets__code\""), "{sql}");
    assert!(sql.contains("(-1) \"secrets__score\""), "{sql}");
    assert!(sql.contains("(TRUE) \"secrets__is_active\""), "{sql}");
    assert!(
        sql.contains("$2::timestamptz \"secrets__created_at\""),
        "{sql}"
    );
    assert!(sql.contains("(-1) \"secrets__total_score\""), "{sql}");
    assert!(!sql.contains("NULL"), "{sql}");
    assert_eq!(params, vec![str_param("hidden"), str_param("2000-01-01")]);
}

#[test]
fn members_without_a_default_mask_render_null() {
    let ctx = context();
    let dimensions = ["secrets.code", "secrets.score"];
    let measures = ["secrets.count"];

    // `count` is not one of the four types, so `number` doesn't apply to it.
    let sql = ctx
        .build_sql(&query(&dimensions, &measures, DEFAULT_MASKS))
        .unwrap();
    assert!(sql.contains("(NULL) \"secrets__count\""), "{sql}");

    let (sql, params) = ctx
        .build_sql_and_params(&query(&dimensions, &measures, ""))
        .unwrap();
    assert!(sql.contains("(NULL) \"secrets__code\""), "{sql}");
    assert!(sql.contains("(NULL) \"secrets__score\""), "{sql}");
    assert!(sql.contains("(NULL) \"secrets__count\""), "{sql}");
    assert!(params.is_empty(), "{params:?}");
}

#[test]
fn boolean_default_mask_is_true_only_for_true() {
    let ctx = context();
    for (value, expected) in [
        ("'true'", "(TRUE)"),
        ("'false'", "(FALSE)"),
        ("'yes'", "(FALSE)"),
    ] {
        let default_masks = format!("defaultMasks:\n  boolean: {value}\n");
        let sql = ctx
            .build_sql(&query(&["secrets.is_active"], &[], &default_masks))
            .unwrap();
        assert!(
            sql.contains(&format!("{expected} \"secrets__is_active\"")),
            "{value}: {sql}"
        );
    }
}

// The time zone and granularity functions take the time mask as a timestamp.
#[test]
fn time_default_mask_takes_a_granularity() {
    let ctx = context();
    let query = format!(
        "{}{}",
        indoc! {"
            measures:
              - secrets.count
            time_dimensions:
              - dimension: secrets.created_at
                granularity: month
            maskedMembers:
              - member: secrets.created_at
        "},
        DEFAULT_MASKS
    );

    let (sql, params) = ctx.build_sql_and_params(&query).unwrap();

    assert!(sql.contains("$1::timestamptz"), "{sql}");
    assert_eq!(params, vec![str_param("2000-01-01")]);
}

// An empty number mask would render `()`.
#[test]
fn empty_number_default_mask_renders_null() {
    let ctx = context();

    let sql = ctx
        .build_sql(&query(
            &["secrets.score"],
            &[],
            "defaultMasks:\n  number: ''\n",
        ))
        .unwrap();

    assert!(sql.contains("(NULL) \"secrets__score\""), "{sql}");
}

// A dialect without boolean literals gets its own spelling of `TRUE`.
#[test]
fn boolean_default_mask_uses_the_dialect_literal() {
    let ctx = TestContext::new_with_bit_booleans(schema()).unwrap();

    let sql = ctx
        .build_sql(&query(&["secrets.is_active"], &[], DEFAULT_MASKS))
        .unwrap();

    assert!(
        sql.contains("(CAST(1 AS BIT)) \"secrets__is_active\""),
        "{sql}"
    );
}

#[test]
fn own_mask_wins_over_the_default_mask() {
    let ctx = context();
    let (sql, params) = ctx
        .build_sql_and_params(&query(&["secrets.own_mask"], &[], DEFAULT_MASKS))
        .unwrap();

    assert!(!params.contains(&str_param("hidden")), "{params:?}");
    assert!(sql.contains("'own'"), "{sql}");
}

#[test]
fn view_member_takes_its_cube_member_type() {
    let ctx = context();
    let (sql, params) = ctx
        .build_sql_and_params(&query(
            &["secrets_view.code", "secrets_view.score"],
            &[],
            DEFAULT_MASKS,
        ))
        .unwrap();

    assert!(sql.contains("$1 \"secrets_view__code\""), "{sql}");
    assert!(sql.contains("(-1) \"secrets_view__score\""), "{sql}");
    assert_eq!(params, vec![str_param("hidden")]);
}

#[test]
fn conditional_mask_falls_back_to_the_default_mask() {
    let ctx = context();
    let query = format!(
        "{}{}",
        indoc! {"
            dimensions:
              - secrets.code
              - secrets.id
            maskedMembers:
              - member: secrets.code
                filter:
                  member: secrets.id
                  operator: equals
                  values: ['1']
        "},
        DEFAULT_MASKS
    );

    let (sql, params) = ctx.build_sql_and_params(&query).unwrap();

    assert!(sql.contains("CASE"), "{sql}");
    assert!(params.contains(&str_param("hidden")), "{params:?}");
    assert!(!sql.contains("NULL"), "{sql}");
}
