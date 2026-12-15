//! A multi-stage `sum` over each measure kind, and a multi-stage member of
//! each kind reading a dimension its grain does not carry. Whether the stage
//! takes the window path, and how the grain error reads, depend on the kind.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_measure_kinds.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_measure_kinds_tables.sql";

/// Window path or JOIN-model, per measure kind of the input of `window_<kind>`.
const WINDOW_PATH: &[(&str, bool)] = &[
    ("no_pk.window_count", true),
    ("single_pk.window_count", true),
    ("composite_pk.window_count", true),
    ("single_pk.window_sum", true),
    ("single_pk.window_avg", false),
    ("single_pk.window_min", false),
    ("single_pk.window_max", false),
    ("single_pk.window_count_distinct", false),
    ("single_pk.window_count_distinct_approx", false),
    ("single_pk.window_number_agg", false),
    ("single_pk.window_calculated", false),
];

#[tokio::test(flavor = "multi_thread")]
async fn test_window_path_per_input_kind() {
    let ctx = create_context();
    for (measure, uses_window) in WINDOW_PATH {
        let cube = measure.split('.').next().unwrap();
        let query = format!(
            "measures:\n  - {measure}\ndimensions:\n  - {cube}.status\n  - {cube}.category\norder:\n  - id: {cube}.status\n  - id: {cube}.category\n"
        );

        let sql = ctx.build_sql(&query).unwrap();
        assert_eq!(
            sql.contains("OVER (PARTITION BY"),
            *uses_window,
            "{measure}: window path expected {uses_window}, got SQL:\n{sql}"
        );

        if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
            insta::assert_snapshot!(measure.replace('.', "__"), result);
        }
    }
}

const GRAIN_ERRORS: &[&str] = &[
    "single_pk.grain_count",
    "single_pk.grain_sum",
    "single_pk.grain_avg",
    "single_pk.grain_min",
    "single_pk.grain_max",
    "single_pk.grain_count_distinct",
    "single_pk.grain_count_distinct_approx",
    "single_pk.grain_number_agg",
    "single_pk.grain_calculated",
];

#[test]
fn test_grain_error_per_member_kind() {
    let ctx = create_context();
    for measure in GRAIN_ERRORS {
        let query = format!("measures:\n  - {measure}\n");
        let message = match ctx.build_sql(&query) {
            Ok(sql) => panic!("Expected a planning error for {measure}, got SQL:\n{sql}"),
            Err(e) => e.to_string(),
        };
        insta::assert_snapshot!(measure.replace('.', "__"), message);
    }
}

// Planned only: its input stage is `SELECT *` with no FROM, which Postgres
// rejects.
#[test]
fn test_multi_stage_count_without_sql_and_without_primary_key() {
    let ctx = create_context();
    let sql = ctx
        .build_sql("measures:\n  - no_pk.multi_stage_count\n")
        .unwrap();
    assert!(
        sql.contains("SELECT * ),") && sql.contains(r#"count(*) "no_pk__multi_stage_count""#),
        "expected a count over a stage with no source, got SQL:\n{sql}"
    );
}

#[test]
fn test_multi_stage_count_without_sql_with_primary_key() {
    let ctx = create_context();
    for measure in [
        "single_pk.multi_stage_count",
        "composite_pk.multi_stage_count",
    ] {
        let query = format!("measures:\n  - {measure}\n");
        let message = match ctx.build_sql(&query) {
            Ok(sql) => panic!("Expected a planning error for {measure}, got SQL:\n{sql}"),
            Err(e) => e.to_string(),
        };
        insta::assert_snapshot!(measure.replace('.', "__"), message);
    }
}
