use std::collections::HashMap;
use std::mem::ManuallyDrop;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::Duration;
use testcontainers::core::error::{ClientError, TestcontainersError};
use testcontainers::core::{CmdWaitFor, ExecCommand};
use testcontainers::runners::AsyncRunner;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use tokio::sync::OnceCell;
use tokio_postgres::{Client, NoTls};

type PgContainer = testcontainers::ContainerAsync<Postgres>;

struct PgInstance {
    // ManuallyDrop prevents async Drop which panics when tokio runtime is gone at process exit.
    // Cleanup is handled by atexit callback instead.
    _container: ManuallyDrop<PgContainer>,
    host: String,
    port: u16,
}

// TODO: Remove manual atexit cleanup once testcontainers-rs supports Ryuk.
// See: https://github.com/testcontainers/testcontainers-rs/issues/577
static CLEANUP_CONTAINER_ID: OnceLock<String> = OnceLock::new();

extern "C" fn cleanup_container() {
    if let Some(id) = CLEANUP_CONTAINER_ID.get() {
        // `-v` removes the container's anonymous volumes. Without it the
        // Postgres data dir accumulates as dangling volumes on every run
        // and eventually fills the Docker disk.
        //
        // Not waited for: deleting the databases of all tests takes about a
        // minute. The output is closed, so that nothing that reads the output
        // of the tests waits for it either.
        let _ = std::process::Command::new("docker")
            .args(["rm", "-fv", id])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
    }
}

fn register_atexit_cleanup(container_id: String) {
    CLEANUP_CONTAINER_ID.set(container_id).ok();
    extern "C" {
        fn atexit(cb: extern "C" fn()) -> std::os::raw::c_int;
    }
    unsafe {
        atexit(cleanup_container);
    }
}

static PG_INSTANCE: OnceCell<PgInstance> = OnceCell::const_new();
static DB_COUNTER: AtomicU64 = AtomicU64::new(0);
/// Name of the seeded database by seed file.
static SEEDED_DBS: LazyLock<Mutex<HashMap<String, Arc<OnceCell<String>>>>> =
    LazyLock::new(Mutex::default);

const ADMIN: &str = "postgres";
/// Reads every table, and creates only temporary ones.
const READER: &str = "reader";

async fn start_pg_container() -> PgContainer {
    const RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(10)];
    // Per process: after a failed init every Postgres test gets here again and shouldn't wait too.
    static RETRIES: AtomicUsize = AtomicUsize::new(0);

    loop {
        // The databases outlive a test, so autovacuum could analyze their tables in the middle of a
        // run. That changes plans, and the order of rows in queries without ORDER BY.
        let image = Postgres::default().with_tag("16-bookworm").with_cmd([
            "postgres",
            "-c",
            "fsync=off",
            "-c",
            "autovacuum=off",
        ]);
        let err = match image.start().await {
            Ok(container) => return container,
            Err(err) => err,
        };
        let is_pull = matches!(
            err,
            TestcontainersError::Client(ClientError::PullImage { .. })
        );
        let delay = RETRY_DELAYS.get(RETRIES.load(Ordering::Relaxed));
        let Some(delay) = delay.filter(|_| is_pull) else {
            panic!("Failed to start Postgres container: {err:?}");
        };
        RETRIES.fetch_add(1, Ordering::Relaxed);
        eprintln!("Failed to pull the Postgres image, next attempt in {delay:?}: {err}");
        tokio::time::sleep(*delay).await;
    }
}

async fn init_pg() -> PgInstance {
    let container = start_pg_container().await;

    // Install HLL extension for countDistinctApprox support
    container
        .exec(
            ExecCommand::new(vec![
                "sh",
                "-c",
                "apt-get update -qq && apt-get install -y -qq postgresql-16-hll > /dev/null 2>&1",
            ])
            .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
        )
        .await
        .expect("Failed to install postgresql-16-hll");

    let host = container
        .get_host()
        .await
        .expect("Failed to get container host")
        .to_string();
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("Failed to get container port");

    register_atexit_cleanup(container.id().to_string());

    let pg = PgInstance {
        _container: ManuallyDrop::new(container),
        host,
        port,
    };
    connect_to(&pg, ADMIN, "postgres")
        .await
        .batch_execute(&format!(
            "CREATE ROLE {READER} LOGIN PASSWORD 'postgres' IN ROLE pg_read_all_data"
        ))
        .await
        .expect("Failed to create the role of the tests");
    pg
}

async fn connect_to(pg: &PgInstance, user: &str, db_name: &str) -> Client {
    let conn_str = format!(
        "host={} port={} user={} password=postgres dbname={}",
        pg.host, pg.port, user, db_name
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .unwrap_or_else(|e| panic!("Failed to connect to {}: {}", db_name, e));

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Postgres connection error: {}", e);
        }
    });

    client
}

async fn create_seeded_db(pg: &PgInstance, seed_file: &str) -> String {
    let id = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    let db_name = format!("test_{}", id);

    let admin = connect_to(pg, ADMIN, "postgres").await;
    // FILE_COPY doesn't write the new database to the WAL as well. The checkpoints
    // it needs are cheap, because the container runs with fsync off.
    admin
        .execute(
            &format!("CREATE DATABASE \"{db_name}\" STRATEGY FILE_COPY"),
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("Failed to create database {}: {}", db_name, e));
    drop(admin);

    let client = connect_to(pg, ADMIN, &db_name).await;
    let seed_path = format!(
        "{}/src/test_fixtures/schemas/yaml_files/seeds/{}",
        env!("CARGO_MANIFEST_DIR"),
        seed_file
    );
    let sql = std::fs::read_to_string(&seed_path)
        .unwrap_or_else(|e| panic!("Failed to read seed file {}: {}", seed_path, e));
    client
        .batch_execute(&sql)
        .await
        .unwrap_or_else(|e| panic!("Failed to execute seed SQL from {}: {}", seed_file, e));

    db_name
}

/// Connects to the database seeded from `seed_file`. All tests with this seed share it, so the
/// connection can only read its tables. Tables that a test needs for itself have to be temporary.
pub async fn connect_and_seed(seed_file: &str) -> Client {
    let pg = PG_INSTANCE.get_or_init(init_pg).await;
    let db = SEEDED_DBS
        .lock()
        .unwrap()
        .entry(seed_file.to_string())
        .or_default()
        .clone();
    let db_name = db.get_or_init(|| create_seeded_db(pg, seed_file)).await;
    connect_to(pg, READER, db_name).await
}
