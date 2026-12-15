//! An ungrouped read of a rollup grouped by the primary key, per measure kind.
//! A rollup that stores a measure as a mergeable sketch cannot hand it to an
//! ungrouped query as a number.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;

fn create_context() -> TestContext {
    let schema = MockSchema::from_yaml_file("common/integration_measure_kinds_pre_agg.yaml");
    TestContext::new(schema).unwrap()
}

const SEED: &str = "integration_measure_kinds_tables.sql";

/// Pre-aggregations the ungrouped query reads, per measure.
const UNGROUPED_ROLLUP_READS: &[(&str, &[&str])] = &[
    ("single_pk.count", &["by_key"]),
    ("composite_pk.count", &["by_key"]),
    ("single_pk.sum", &["by_key"]),
    ("single_pk.avg", &["by_key"]),
    ("single_pk.min", &["by_key"]),
    ("single_pk.max", &["by_key"]),
    ("single_pk.count_distinct", &["by_key"]),
    ("single_pk.count_distinct_approx", &[]),
    ("single_pk.number_agg", &["by_key"]),
    ("single_pk.calculated", &["by_key"]),
];

fn ungrouped_query(measure: &str) -> String {
    let cube = measure.split('.').next().unwrap();
    let key = if cube == "composite_pk" {
        "  - composite_pk.id\n  - composite_pk.customer_id\n".to_string()
    } else {
        format!("  - {cube}.id\n")
    };
    format!(
        "measures:\n  - {measure}\ndimensions:\n{key}  - {cube}.status\norder:\n  - id: {cube}.id\nungrouped: true\n"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ungrouped_rollup_read_per_measure_kind() {
    let ctx = create_context();
    for (measure, expected) in UNGROUPED_ROLLUP_READS {
        let query = ungrouped_query(measure);

        let (sql, used) = ctx.build_sql_with_used_pre_aggregations(&query).unwrap();
        let used = used.iter().map(|u| u.name().clone()).collect::<Vec<_>>();
        assert_eq!(
            &used, expected,
            "{measure}: pre-aggregations read, SQL:\n{sql}"
        );

        if let Some(result) = ctx.try_execute_pg(&query, SEED).await {
            insta::assert_snapshot!(measure.replace('.', "__"), result);
        }
    }
}
