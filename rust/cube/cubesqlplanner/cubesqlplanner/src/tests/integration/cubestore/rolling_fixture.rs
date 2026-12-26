//! Helpers shared by the week and quarter rolling-window tests.

use super::switch_rolling::normalize;
use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::formatdoc;

/// A model whose rollups named `*_external` live in CubeStore, the others in Postgres.
pub(super) struct RollingFixture {
    pub yaml: &'static str,
    pub seed: &'static str,
}

impl RollingFixture {
    pub fn ctx(&self, pre_aggs: &[&str]) -> TestContext {
        let schema = MockSchema::from_yaml_file(self.yaml).only_pre_aggregations(pre_aggs);
        if pre_aggs.iter().any(|name| name.ends_with("_external")) {
            TestContext::new_with_external_cubestore(schema).unwrap()
        } else {
            TestContext::new(schema).unwrap()
        }
    }

    /// Executes `query` over `rollup` and over the source tables, asserts both
    /// agree, and returns the source result.
    pub async fn assert_rollup_matches_source(&self, rollup: &str, query: &str) -> Option<String> {
        let rollup_ctx = self.ctx(&[rollup]);
        let used = used_pre_aggregations(&rollup_ctx, query);
        assert!(
            !used.is_empty() && used.iter().all(|name| name == rollup),
            "expected the query to be served by {rollup}, got {used:?}"
        );
        let from_rollup = if rollup.ends_with("_external") {
            rollup_ctx.try_execute_cubestore(query, self.seed).await
        } else {
            rollup_ctx.try_execute_pg(query, self.seed).await
        };
        let from_source = self.ctx(&[]).try_execute_pg(query, self.seed).await;
        if let (Some(from_rollup), Some(from_source)) = (&from_rollup, &from_source) {
            assert_eq!(
                normalize(from_rollup),
                normalize(from_source),
                "rollup and source disagree\n--- rollup ---\n{from_rollup}\n--- source ---\n{from_source}"
            );
        }
        from_source
    }
}

pub(super) fn query(measures: &[&str], granularity: &str, from: &str, to: &str) -> String {
    let measures = measures
        .iter()
        .map(|m| format!("  - events.{m}"))
        .collect::<Vec<_>>()
        .join("\n");
    formatdoc! {r#"
        measures:
        {measures}
        time_dimensions:
          - dimension: events.created_at
            granularity: {granularity}
            dateRange:
              - "{from}"
              - "{to}"
        order:
          - id: events.created_at
    "#}
}

pub(super) fn used_pre_aggregations(ctx: &TestContext, query: &str) -> Vec<String> {
    let (_sql, used) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let mut names = used.iter().map(|u| u.name().clone()).collect::<Vec<_>>();
    names.dedup();
    names
}

pub(super) fn data_rows(table: &str) -> Vec<String> {
    normalize(table)
        .lines()
        .skip(1)
        .map(str::to_string)
        .collect()
}
