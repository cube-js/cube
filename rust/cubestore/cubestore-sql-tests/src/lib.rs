#![feature(test)]

pub use crate::benches::cubestore_benches;
pub use crate::tests::{to_rows, TestFn};
extern crate test;
use async_trait::async_trait;
use cubestore::sql::{QueryPlans, SqlQueryContext, SqlService};
use cubestore::store::DataFrame;
use cubestore::CubeError;
use std::env::args;
use std::panic::RefUnwindSafe;
use std::process::ExitCode;
use std::sync::Arc;
use test::TestFn::DynTestFn;
use test::{ShouldPanic, TestDesc, TestDescAndFn, TestName, TestType};
use tests::sql_tests;

mod benches;
pub mod files;
mod iceberg;
#[cfg(not(target_os = "windows"))]
pub mod multiproc;
#[allow(unused_parens, non_snake_case)]
mod rows;
mod tests;

#[async_trait]
pub trait SqlClient: Send + Sync {
    async fn exec_query(&self, query: &str) -> Result<Arc<DataFrame>, CubeError>;
    async fn exec_query_with_context(
        &self,
        context: SqlQueryContext,
        query: &str,
    ) -> Result<Arc<DataFrame>, CubeError>;
    async fn plan_query(&self, query: &str) -> Result<QueryPlans, CubeError>;
    fn prefix(&self) -> &str;
    /// For tests that read a result in parts.
    fn service(&self) -> Option<&Arc<dyn SqlService>> {
        None
    }
    /// Used by FilterWritesSqlClient in migration tests, ignored for others.
    fn migration_run_next_query(&self) {}
    /// Used by FilterWritesSqlClient in migration tests, ignored for others.
    fn migration_hardcode_next_query(&self, _next_result: Result<Arc<DataFrame>, CubeError>) {}
}

impl dyn SqlClient {
    /// Use this instead of prefix() so that other uses of prefix() are easily searchable and
    /// enumerable.
    fn is_migration(&self) -> bool {
        self.prefix() == "migration"
    }

    /// Doesn't do anything but is a searchable token for later test management.
    fn note_non_idempotent_migration_test(&self) {}

    /// We tolerate the next query but we want to revisit later because maybe it should be a rule in
    /// the FilterWritesSqlClient's recognized queries list.
    fn tolerate_next_query_revisit(&self) {
        self.migration_run_next_query()
    }

    /// Hardcodes an error return value, for when the presence of an error but not the message is asserted.
    fn migration_hardcode_generic_err(&self) {
        self.migration_hardcode_next_query(Err(CubeError::user(String::new())));
    }
}

/// The part of the tests that this process runs: `2/6` is the second of six.
const SLICE_ENV: &str = "CUBESTORE_TEST_SLICE";

/// Index and number of slices from `CUBESTORE_TEST_SLICE`. All tests are one slice without it.
pub fn test_slice() -> (usize, usize) {
    match std::env::var(SLICE_ENV) {
        Ok(slice) => parse_slice(&slice)
            .unwrap_or_else(|| panic!("{} is not like 2/6: {:?}", SLICE_ENV, slice)),
        Err(_) => (0, 1),
    }
}

fn parse_slice(slice: &str) -> Option<(usize, usize)> {
    let (number, count) = slice.split_once('/')?;
    let (number, count) = (number.parse::<usize>().ok()?, count.parse().ok()?);
    (1..=count).contains(&number).then(|| (number - 1, count))
}

/// All targets have the same tests, and the same ones are slow. So each target starts at another slice. These
/// numbers gave the most even times with the 8 slices of CI.
fn first_slice(prefix: &str) -> usize {
    match prefix {
        "cluster" => 5,
        "multi_process" => 1,
        _ => 0,
    }
}

pub fn run_sql_tests(
    prefix: &str,
    extra_args: Vec<String>,
    runner: impl Fn(/*test_name*/ &str, TestFn) + RefUnwindSafe + Send + Sync + Clone + 'static,
) {
    let (slice, slices) = test_slice();
    let tests: Vec<TestDescAndFn> = sql_tests(prefix)
        .into_iter()
        .enumerate()
        .filter(|(i, _)| (i + first_slice(prefix)) % slices == slice)
        .map(|(_, (name, test_fn))| {
            let runner = runner.clone();
            TestDescAndFn {
                desc: TestDesc {
                    name: TestName::DynTestName(format!("cubesql::{}::{}", prefix, name)),
                    ignore: false,
                    should_panic: ShouldPanic::No,
                    ignore_message: None,
                    source_file: "",
                    start_line: 0,
                    start_col: 0,
                    end_line: 0,
                    compile_fail: false,
                    no_run: false,
                    test_type: TestType::IntegrationTest,
                    end_col: 0,
                },
                testfn: DynTestFn(Arc::new(move || {
                    runner(name, test_fn.clone());
                    Ok(())
                })),
            }
        })
        .collect();

    let tests: Vec<&TestDescAndFn> = tests.iter().collect();
    let exit_code = test::test_main(&merge_args(args().collect(), extra_args), &tests);
    // libtest no longer exits the process itself on failure.
    if exit_code != ExitCode::SUCCESS {
        std::process::exit(test::ERROR_EXIT_CODE.into());
    }
}

fn merge_args(mut base: Vec<String>, extra: Vec<String>) -> Vec<String> {
    for extra_arg in extra.into_iter() {
        if let Some((arg_name, _arg_value)) = extra_arg.split_once('=') {
            base.retain(|a| !a.starts_with(arg_name));
        }

        base.push(extra_arg.to_string());
    }

    base
}

pub struct BasicSqlClient {
    /// Used rarely in some test cases, or maybe frequently for the "migration" prefix.
    pub prefix: &'static str,
    pub service: Arc<dyn SqlService>,
}

#[async_trait]
impl SqlClient for BasicSqlClient {
    async fn exec_query(&self, query: &str) -> Result<Arc<DataFrame>, CubeError> {
        self.service
            .as_ref()
            .exec_query(query)
            .await?
            .collect()
            .await
    }

    async fn exec_query_with_context(
        &self,
        context: SqlQueryContext,
        query: &str,
    ) -> Result<Arc<DataFrame>, CubeError> {
        self.service
            .as_ref()
            .exec_query_with_context(context, query)
            .await?
            .collect()
            .await
    }

    async fn plan_query(&self, query: &str) -> Result<QueryPlans, CubeError> {
        self.service.as_ref().plan_query(query).await
    }

    fn prefix(&self) -> &str {
        self.prefix
    }

    fn service(&self) -> Option<&Arc<dyn SqlService>> {
        Some(&self.service)
    }
}

#[cfg(test)]
mod test_helpers {
    use super::*;

    #[test]
    fn test_parse_slice() {
        assert_eq!(parse_slice("1/6"), Some((0, 6)));
        assert_eq!(parse_slice("6/6"), Some((5, 6)));
        for wrong in ["", "1", "0/6", "7/6", "1/0", "a/6"] {
            assert_eq!(parse_slice(wrong), None, "{}", wrong);
        }
    }

    #[test]
    fn test_merge_args() {
        let base = vec![
            "path/to/executable".to_string(),
            "--test-threads=1".to_string(),
        ];
        let extra = vec![
            "--test-threads=2".to_string(),
            "--skip=planning_inplace_aggregate2".to_string(),
        ];

        let merged = merge_args(base, extra);
        assert_eq!(
            merged,
            vec![
                "path/to/executable",
                "--test-threads=2",
                "--skip=planning_inplace_aggregate2"
            ]
        );
    }
}
