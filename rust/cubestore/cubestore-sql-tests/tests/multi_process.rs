//! Runs the SQL tests with 2 select worker processes.
use cubestore::config::Config;
use cubestore::util::respawn;
use cubestore_sql_tests::{nested_aggregate_pushdown_test, run_sql_tests};
use tokio::runtime::Builder;

#[cfg(not(target_os = "windows"))]
fn main() {
    use cubestore_sql_tests::BasicSqlClient;

    respawn::init(); // TODO: logs on workers.

    let prefix: &'static str = "multi_process";

    run_sql_tests(prefix, vec![], move |test_name, test_fn| {
        let r = Builder::new_current_thread().enable_all().build().unwrap();
        // Add a suffix to avoid clashes with other configurations run concurrently.
        // TODO: run each test in unique temp folder.
        let nested_aggregate_pushdown = nested_aggregate_pushdown_test(test_name);
        let test_name = test_name.to_owned() + "-2w";
        r.block_on(
            Config::test(&test_name)
                .update_config(|mut c| {
                    c.select_worker_pool_size = 2;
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

#[cfg(target_os = "windows")]
fn main() {
    // We do not procspawn on Windows.
}
