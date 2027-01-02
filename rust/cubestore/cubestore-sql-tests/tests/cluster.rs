//! Runs the SQL tests with a cluster that consists of 1 router and 2 select workers.
//! Note that each worker will also spawns 2 subprocesses for actual processing. One of them also takes
//! Iceberg queries.

use async_trait::async_trait;
use serde_derive::{Deserialize, Serialize};

use cubestore::cluster::register_select_worker_configure_fn;
use cubestore::config::{Config, ConfigObjImpl};
use cubestore::util::respawn;
use cubestore::util::respawn::register_pushdownable_envs;
use cubestore_sql_tests::multiproc::{
    multiproc_child_main, run_multiproc_test, MultiProcTest, SignalInit, WaitCompletion, WorkerProc,
};
use cubestore_sql_tests::{run_sql_tests, test_slice, BasicSqlClient, TestFn};
use futures::FutureExt;
use std::time::Duration;

/// The metastore listens on this one and the workers on the next ones. Below the ports that Linux gives to
/// clients and to servers without a fixed port, which could take one of these.
const FIRST_PORT: u16 = 21336;
const WORKERS: u16 = 2;
/// Tells the subprocesses of a worker which one that is.
const WORKER_ENV: &str = "CUBESTORE_TEST_CLUSTER_WORKER";

#[cfg(not(target_os = "windows"))]
fn main() {
    register_pushdownable_envs(&["CUBESTORE_TEST_LOG_WORKER"]);
    respawn::register_handler(multiproc_child_main::<ClusterSqlTest>);
    register_select_worker_configure_fn(|| {
        async {
            let worker = std::env::var(WORKER_ENV).unwrap();
            let config = worker_config(&serde_json::from_str(&worker).unwrap());
            config.configure_injector().await;
            config
        }
        .boxed()
    });
    respawn::init(); // TODO: logs in worker processes.

    // We run only 1 test in parallel to avoid using the ports concurrently. Each slice has its own ports.
    // We skip `planning_inplace_aggregate2` as planning results differ on cluster with 2 nodes.
    run_sql_tests(
        "cluster",
        vec![
            "--test-threads=1".to_string(),
            "--skip".to_string(),
            "planning_inplace_aggregate2".to_string(),
        ],
        |test_name, test_fn| {
            // Add a suffix to avoid clashes with other configurations run concurrently.
            // TODO: run each test in unique temp folder.
            run_multiproc_test(ClusterSqlTest {
                test_name: test_name.to_owned() + "-cluster",
                test_fn,
                metastore_port: FIRST_PORT + test_slice().0 as u16 * (WORKERS + 1),
            });
        },
    );
}

struct ClusterSqlTest {
    test_name: String,
    test_fn: TestFn,
    metastore_port: u16,
}

#[derive(Serialize, Deserialize)]
struct WorkerArgs {
    id: usize,
    test_name: String,
    metastore_port: u16,
}

#[async_trait]
impl MultiProcTest for ClusterSqlTest {
    type WorkerArgs = WorkerArgs;
    type WorkerProc = WorkerFn;

    fn worker_arguments(&self) -> Vec<WorkerArgs> {
        (0..WORKERS as usize)
            .map(|i| WorkerArgs {
                test_name: self.test_name.clone(),
                id: i,
                metastore_port: self.metastore_port,
            })
            .collect()
    }

    // Other slices can keep the machine busy.
    fn timeout(&self) -> Duration {
        Duration::from_secs(180)
    }

    fn worker_init_timeout(&self) -> Duration {
        Duration::from_secs(20)
    }

    async fn drive(self) {
        Config::test(&self.test_name)
            .update_config(|mut c| {
                c.server_name = address(self.metastore_port);
                c.metastore_bind_address = Some(c.server_name.clone());
                configure_node(&mut c, self.metastore_port);
                c
            })
            .start_test(|services| async move {
                (self.test_fn)(Box::new(BasicSqlClient {
                    prefix: "cluster",
                    service: services.sql_service,
                }))
                .await
                .unwrap();
                Ok(())
            })
            .await;
    }
}

fn has_worker_logs() -> bool {
    std::env::var("CUBESTORE_TEST_LOG_WORKER").is_ok()
}

fn address(port: u16) -> String {
    format!("localhost:{}", port)
}

fn worker_address(metastore_port: u16, id: usize) -> String {
    address(metastore_port + 1 + id as u16)
}

fn configure_node(c: &mut ConfigObjImpl, metastore_port: u16) {
    // The default of tests is 15 s, which large queries can exceed when other slices keep the machine busy.
    c.query_timeout = 60;
    c.not_used_timeout = 2 * c.query_timeout;
    c.select_workers = (0..WORKERS as usize)
        .map(|id| worker_address(metastore_port, id))
        .collect();
    c.iceberg.select_workers = if has_worker_logs() { 0 } else { 1 };
}

fn worker_config(
    WorkerArgs {
        id,
        test_name,
        metastore_port,
    }: &WorkerArgs,
) -> Config {
    Config::test(test_name).update_config(|mut c| {
        c.select_worker_pool_size = if has_worker_logs() { 0 } else { 2 };
        // Nodes have disks of their own. The main process removes all of them in the end, but this
        // one can still write to its disk then.
        c.data_dir = c.data_dir.join(format!("worker-{}", id));
        c.server_name = worker_address(*metastore_port, *id);
        c.worker_bind_address = Some(c.server_name.clone());
        c.metastore_remote_address = Some(address(*metastore_port));
        configure_node(&mut c, *metastore_port);
        c
    })
}

#[derive(Default)]
struct WorkerFn;
#[async_trait]
impl WorkerProc<WorkerArgs> for WorkerFn {
    async fn run(self, worker: WorkerArgs, init: SignalInit, done: WaitCompletion) {
        // Note that Rust's libtest does not consume output in subprocesses.
        // Disable logs to keep output compact.
        if !has_worker_logs() {
            *cubestore::config::TEST_LOGGING_INITIALIZED.write().await = true;
        }
        std::env::set_var(WORKER_ENV, serde_json::to_string(&worker).unwrap());
        let config = worker_config(&worker);
        let data_dir = config.local_dir().parent().unwrap().to_path_buf();
        config
            .start_test_worker(|_| async move {
                init.signal().await;
                done.wait_completion().await;
                Ok(())
            })
            .await;
        // The last worker leaves it empty.
        let _ = std::fs::remove_dir(&data_dir);
    }
}

#[cfg(target_os = "windows")]
fn main() {
    // We do not procspawn on Windows.
}
