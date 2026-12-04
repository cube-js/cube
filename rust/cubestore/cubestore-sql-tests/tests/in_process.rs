//! Runs SQL tests in a single process.
use cubestore::config::Config;
use cubestore_sql_tests::{nested_aggregate_pushdown_test, run_sql_tests, BasicSqlClient};
use tokio::runtime::Builder;

fn main() {
    let prefix: &'static str = "in_process";

    run_sql_tests(prefix, vec![], move |test_name, test_fn| {
        let r = Builder::new_current_thread()
            .thread_stack_size(4 * 1024 * 1024)
            .enable_all()
            .build()
            .unwrap();
        // Add a suffix to avoid clashes with other configurations run concurrently.
        // TODO: run each test in unique temp folder.
        let nested_aggregate_pushdown = nested_aggregate_pushdown_test(test_name);
        let test_name = test_name.to_owned() + "-1p";
        r.block_on(
            Config::test(&test_name)
                .update_config(|mut c| {
                    c.nested_aggregate_pushdown_enabled = nested_aggregate_pushdown;
                    c
                })
                .start_test(|services| async move {
                    test_fn(Box::new(BasicSqlClient {
                        prefix,
                        service: services.sql_service,
                    }))
                    .await
                    .unwrap();
                    Ok(())
                }),
        );
    });
}
