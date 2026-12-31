//! Tests that need settings of their own.

use super::hive_table_tests::iceberg_hive_tables;
use super::lake::Lake;
use super::s3_server::S3Server;
use super::tests::{
    create_orders, create_sales, first_join, keep_stages, long, longs, plan, query, query_error,
    scanned, spilled, stage_splits, stage_tasks, string, TestResult, SALES_OF_A_KIND,
};
use crate::rows::rows;
use crate::{BasicSqlClient, SqlClient};
use cubestore::config::{Config, ConfigObjImpl, CubeServices, FileStoreProvider};
use cubestore::iceberg::batch_size;
use cubestore::metastore::chunks::chunk_file_name;
use cubestore::metastore::Partition;
use cubestore::sql::{QueryResult, SqlService};
use cubestore::store::ChunkDataStore;
use cubestore::table::{Row, TableValue};
use cubestore::CubeError;
use datafusion::arrow::array::{Int64Array, StringArray};
use futures::StreamExt;
use iceberg::spec::Transform;
use pretty_assertions::assert_eq;
use std::fmt::Write;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

async fn with_service<T: Future<Output = TestResult> + Send>(
    name: &str,
    update_config: impl FnOnce(&mut ConfigObjImpl),
    test: impl FnOnce(Arc<dyn SqlService>) -> T,
) {
    let config = Config::test(name).update_config(|mut c| {
        update_config(&mut c);
        c
    });
    config
        .start_test(|services| test(services.sql_service))
        .await;
}

fn client(service: &Arc<dyn SqlService>) -> BasicSqlClient {
    BasicSqlClient {
        prefix: "in_process",
        service: service.clone(),
    }
}

#[tokio::test]
async fn joins_keep_their_order_without_reordering() {
    let keep = |c: &mut ConfigObjImpl| c.iceberg.join_reordering = false;
    with_service("iceberg_kept_join_order", keep, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_sales(&lake).await;
        let plan = plan(&service, SALES_OF_A_KIND).await;
        assert!(first_join(&plan).contains("(customer@"), "{}", plan);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn files_are_not_kept_if_that_is_off() {
    let config = Config::test("iceberg_no_file_cache").update_config(|mut c| {
        c.iceberg.file_cache = false;
        c
    });
    let kept = config.local_dir().join("iceberg-files");
    let earlier = kept.clone();
    // Runs before the node starts.
    let keep = |_| async move {
        std::fs::create_dir_all(earlier.join("00")).unwrap();
        std::fs::write(earlier.join("00").join("file"), "rows").unwrap();
    };
    let test = |services: CubeServices| async move {
        let service = client(&services.sql_service);
        let storage = S3Server::start();
        let sql = format!(
            "CREATE SOURCE OR UPDATE remote AS 'iceberg' VALUES (type = 'cubestore', warehouse = 's3://bucket/lake', {})",
            storage.options()
        );
        service.exec_query(&sql).await?;
        service.exec_query("CREATE SCHEMA remote.db").await?;
        let sql = "CREATE TABLE remote.db.t AS SELECT n FROM generate_series(1, 9) AS t(n)";
        service.exec_query(sql).await?;
        for plus in 0..2 {
            storage.take_data_reads();
            let sql = format!("SELECT sum(n + {}) FROM remote.db.t", plus);
            assert_eq!(query(&service, &sql).await, rows(&[45 + 9 * plus]));
            assert!(!storage.take_data_reads().is_empty());
        }
        for _ in 0..100 {
            if !kept.exists() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("Files that were kept before are still there");
    };
    config.start_with_injector_override(keep, test).await;
}

#[tokio::test]
async fn hive_tables_without_kept_files() {
    let off = |c: &mut ConfigObjImpl| c.iceberg.file_cache = false;
    with_service("iceberg_hive_no_file_cache", off, |service| async move {
        iceberg_hive_tables(Box::new(client(&service))).await
    })
    .await;
}

#[tokio::test]
async fn late_queries_fail() {
    let limit = |c: &mut ConfigObjImpl| {
        c.query_timeout = 1;
        c.iceberg.memory_limit = 8 << 30;
    };
    with_service("iceberg_late_queries", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        // Has rows from the start, so a part of them could be taken for the result.
        let numbers = "(SELECT unnest(generate_series(1, 100000)) n FROM lake.db.orders)";
        let sql = format!("SELECT a.n FROM {numbers} a JOIN {numbers} b ON a.n <> b.n");
        let message = query_error(&service, &sql).await;
        assert!(message.contains("timed out"), "{}", message);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn slow_readers_do_not_make_queries_late() {
    let limit = |c: &mut ConfigObjImpl| c.query_timeout = 3;
    with_service("iceberg_slow_readers", limit, |service| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        create_orders(&lake).await;
        // Far more batches than wait for the reader.
        let numbers = "SELECT unnest(generate_series(1, 50000)) n FROM lake.db.orders";
        let QueryResult::Stream { mut batches, .. } = service.exec_query(numbers).await? else {
            panic!("The result is not a stream");
        };
        let mut count = 0;
        for pause in [1300, 1300, 1300] {
            count += batches.next().await.unwrap()?.num_rows();
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
        while let Some(batch) = batches.next().await {
            count += batch?.num_rows();
        }
        let sql = format!("SELECT count(*) FROM ({numbers}) t");
        assert_eq!(query(&client, &sql).await, rows(&[count as i64]));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn dropped_results_free_memory() {
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 8 << 20;
    with_service("iceberg_dropped_results", limit, |service| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        lake.create_table("wide", vec![("text", string())], None)
            .await;
        let text = StringArray::from_iter_values((0..10_000).map(|n| format!("{:0>200}", n)));
        lake.append("wide", vec![Arc::new(text)]).await;
        // Each result takes a quarter of the memory.
        for _ in 0..20 {
            let result = service.exec_query("SELECT text FROM lake.db.wide").await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(result);
        }
        let sql = "SELECT text FROM lake.db.wide";
        assert_eq!(query(&client, sql).await.len(), 10_000);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn partitions_count_towards_the_memory_limit() {
    // Each takes 512 bytes, however many files it has.
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 4 << 10;
    with_service("iceberg_partition_memory", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        for (table, partitions, appends) in [("few", 4, 3), ("many", 12, 1)] {
            let columns = vec![("id", long()), ("n", long())];
            let by_id = Some(("id", Transform::Identity));
            lake.create_table(table, columns, by_id).await;
            for _ in 0..appends {
                let rows = vec![longs(0..partitions), longs(0..partitions)];
                lake.append(table, rows).await;
            }
        }
        let sql = "SELECT file_count FROM lake.db.\"few$partitions\"";
        assert_eq!(query(&service, sql).await, rows(&[3, 3, 3, 3]));
        let sql = "SELECT file_count FROM lake.db.\"many$partitions\"";
        let message = query_error(&service, sql).await;
        assert!(
            message.contains("partitions of an iceberg table"),
            "{}",
            message
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn late_writes_are_cleaned_up() {
    let limit = |c: &mut ConfigObjImpl| c.import_job_timeout = 5;
    with_service("iceberg_late_writes", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;

        lake.server.delay_commits(Duration::from_secs(20));
        let sql = "CREATE TABLE lake.db.late AS SELECT * FROM lake.db.orders";
        let message = query_error(&service, sql).await;
        assert!(message.contains("in 5 seconds"), "{}", message);
        assert!(!message.contains("could not be removed"), "{}", message);
        let message = query_error(&service, "SELECT * FROM lake.db.late").await;
        assert!(message.contains("not found"), "{}", message);

        // Rows that others added in the meantime are kept.
        let commits = lake.server.delayed_commits();
        let others = async {
            while lake.server.delayed_commits() == commits {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            lake.server.delay_commits(Duration::ZERO);
            query(
                &service,
                "INSERT INTO lake.db.late SELECT * FROM lake.db.orders LIMIT 1",
            )
            .await;
        };
        let (message, _) = tokio::join!(query_error(&service, sql), others);
        assert!(message.contains("was kept"), "{}", message);
        let rows = query(&service, "SELECT * FROM lake.db.late").await;
        assert_eq!(rows.len(), 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn late_tables_are_dropped() {
    let limit = |c: &mut ConfigObjImpl| c.import_job_timeout = 2;
    with_service("iceberg_late_tables", limit, |service| async move {
        let service = client(&service);
        query(&service, "CREATE SCHEMA foo").await;
        query(&service, "CREATE TABLE foo.n (n int)").await;
        let numbers = (0..3000).map(|n| format!("({})", n)).collect::<Vec<_>>();
        let sql = format!("INSERT INTO foo.n (n) VALUES {}", numbers.join(", "));
        query(&service, &sql).await;

        let sql = "CREATE TABLE foo.late AS SELECT sum(a.n * b.n + c.n) total FROM foo.n a, foo.n b, foo.n c";
        let message = query_error(&service, sql).await;
        assert!(message.contains("in 2 seconds"), "{}", message);
        let sql = "SELECT table_name FROM system.tables";
        assert_eq!(query(&service, sql).await, rows(&["n"]));
        query(&service, "CREATE TABLE foo.late AS SELECT sum(n) total FROM foo.n").await;
        let sql = "SELECT total FROM foo.late";
        assert_eq!(query(&service, sql).await, rows(&[2999 * 1500]));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn new_tables_can_be_larger_than_the_memory_limit() {
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 20 << 20;
    with_service("iceberg_large_table", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_wide(&lake, 6).await;
        query(&service, "CREATE SCHEMA foo").await;
        let sql = "CREATE TABLE foo.wide AS SELECT * FROM lake.db.wide";
        query(&service, sql).await;
        let sql = "SELECT count(*), sum(length(text)) FROM foo.wide";
        assert_eq!(query(&service, sql).await, rows(&[(240_000, 48_000_000)]));
        Ok(())
    })
    .await;
}

const SORT: &str = "SELECT text FROM foo.wide ORDER BY text";

/// Sorts 40 MB of rows of a Cube Store table with a memory limit.
async fn sort_with_limit(
    name: &str,
    limit: usize,
    sql: &'static str,
    check: fn(Result<Vec<Row>, CubeError>),
) {
    const ROWS: usize = 200_000;
    let limit = |c: &mut ConfigObjImpl| c.query_memory_limit = Some(limit);
    with_service(name, limit, |service| async move {
        let service = client(&service);
        let dir = tempfile::tempdir()?;
        let mut csv = "id,text\n".to_string();
        for n in 0..ROWS {
            writeln!(csv, "{},{:0>200}", n, n * 7919 % ROWS).unwrap();
        }
        let file = dir.path().join("wide.csv");
        std::fs::write(&file, csv)?;
        query(&service, "CREATE SCHEMA foo").await;
        let create = format!(
            "CREATE TABLE foo.wide (id int, text text) LOCATION '{}'",
            file.display()
        );
        query(&service, &create).await;
        let sorted = service.exec_query(sql).await;
        check(sorted.map(|rows| rows.get_rows().clone()));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn sorts_of_cube_store_tables_spill() {
    sort_with_limit("query_memory_limit_spill", 30 << 20, SORT, |sorted| {
        let sorted = sorted.unwrap();
        assert_eq!(sorted.len(), 200_000);
        for n in [0, 1, 199_999] {
            let expected = TableValue::String(format!("{:0>200}", n));
            assert_eq!(sorted[n], Row::new(vec![expected]));
        }
    })
    .await;
}

#[tokio::test]
async fn queries_of_cube_store_tables_fail_at_the_limit() {
    // The first query sorts when it merges the partitions, the second one in every partition.
    for (name, sql) in [
        ("query_memory_limit_fail", SORT),
        (
            "query_memory_limit_fail_topk",
            "SELECT text FROM foo.wide ORDER BY text LIMIT 100000",
        ),
    ] {
        sort_with_limit(name, 1 << 20, sql, |sorted| {
            let message = sorted.unwrap_err().message;
            assert!(
                message.contains("CUBESTORE_QUERY_MEMORY_LIMIT"),
                "{}",
                message
            );
        })
        .await;
    }
}

/// Passes connections on to `target` until it is dropped.
async fn proxy(address: &str, target: &'static str) -> JoinSet<()> {
    let listener = TcpListener::bind(address).await.unwrap();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((mut from, _)) = listener.accept().await {
            connections.spawn(async move {
                if let Ok(mut to) = TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                }
            });
        }
    });
    tasks
}

/// Like `proxy`, but breaks a connection after `limit` bytes from `target`. Also returns the
/// number of connections it broke.
async fn breaking_proxy(
    address: &str,
    target: &'static str,
    limit: u64,
) -> (JoinSet<()>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind(address).await.unwrap();
    let broken = Arc::new(AtomicUsize::new(0));
    let count = broken.clone();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((mut from, _)) = listener.accept().await {
            let count = count.clone();
            connections.spawn(async move {
                let Ok(mut to) = TcpStream::connect(target).await else {
                    return;
                };
                let (mut requests, mut responses) = from.split();
                let (answers, mut calls) = to.split();
                let mut answers = answers.take(limit);
                tokio::select! {
                    _ = tokio::io::copy(&mut requests, &mut calls) => {}
                    copied = tokio::io::copy(&mut answers, &mut responses) => {
                        if copied.is_ok_and(|bytes| bytes == limit) {
                            count.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });
    (tasks, broken)
}

/// Creates `lake.db.wide` of `files` files with 40,000 texts of 200 bytes that don't compress. Those
/// of a file sort after those of the files before it.
async fn create_wide(lake: &Lake, files: u64) {
    lake.create_table("wide", vec![("text", string())], None)
        .await;
    let mut state = 1u64;
    let mut word = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        format!("{:0>20}", state)
    };
    for file in 0..files {
        let text = (0..40_000).map(|_| {
            let words = (0..10).map(|_| word()).collect::<String>();
            format!("{:0>3}{}", file, &words[3..])
        });
        let text = Arc::new(StringArray::from_iter_values(text));
        lake.append("wide", vec![text]).await;
    }
}

/// Runs a test on a router whose only worker listens on `port + 1`. The router keeps its metastore
/// on `port` and reaches the worker at `addresses`.
async fn with_worker<T: Future<Output = TestResult> + Send>(
    name: &str,
    port: u16,
    addresses: Vec<String>,
    update_router: impl FnOnce(&mut ConfigObjImpl),
    update_worker: impl FnOnce(&mut ConfigObjImpl),
    test: impl FnOnce(Arc<dyn SqlService>) -> T + Send,
) {
    let meta = format!("localhost:{}", port);
    let router = Config::test(name).update_config(|mut c| {
        c.server_name = meta.clone();
        c.metastore_bind_address = Some(meta.clone());
        c.select_workers = addresses;
        update_router(&mut c);
        c
    });
    // Nodes of a cluster have the same remote storage.
    let store_provider = FileStoreProvider::Filesystem {
        remote_dir: Some(router.remote_dir().clone()),
    };
    let worker = Config::test(&format!("{}_1", name)).update_config(|mut c| {
        c.server_name = format!("localhost:{}", port + 1);
        c.worker_bind_address = Some(c.server_name.clone());
        c.metastore_remote_address = Some(meta.clone());
        c.store_provider = store_provider;
        update_worker(&mut c);
        c
    });
    let test = |services: CubeServices| async move {
        let test = |_| test(services.sql_service);
        worker.start_test_worker(test).await;
        Ok(())
    };
    router.start_test(test).await;
}

#[tokio::test]
async fn joins_of_large_tables_spill() {
    const ROWS: usize = 100_000;
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 30 << 20;
    with_service("iceberg_large_join", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        for table in ["a", "b"] {
            lake.create_table(table, vec![("text", string())], None)
                .await;
            let text = (0..ROWS).map(|n| format!("{:0>200}", n));
            let text = Arc::new(StringArray::from_iter_values(text));
            lake.append(table, vec![text]).await;
        }
        let sql =
            "SELECT count(*), sum(length(b.text)) FROM lake.db.a JOIN lake.db.b ON a.text = b.text";
        let plan = plan(&service, sql).await;
        let join = plan.lines().find(|l| l.contains("SpillingJoinExec"));
        assert!(join.is_some_and(spilled), "{}", plan);
        let expected = [ROWS, ROWS * 200].map(|n| TableValue::Int(n as i64));
        assert_eq!(query(&service, sql).await, [expected]);

        let sql = "SELECT count(*) FROM lake.db.a WHERE NOT EXISTS (SELECT 1 FROM lake.db.b WHERE a.text = b.text)";
        let plan = self::plan(&service, sql).await;
        let join = plan.lines().find(|l| l.contains("SpillingJoinExec"));
        assert!(join.is_some_and(spilled), "{}", plan);
        assert_eq!(query(&service, sql).await, [[TableValue::Int(0)]]);
        // Holds the rows until it has seen the whole subquery, for a NULL among its values.
        let texts = "SELECT text FROM lake.db.a UNION ALL SELECT text FROM lake.db.a";
        let not_in = "text NOT IN (SELECT text FROM lake.db.b)";
        let sql = format!("SELECT count(*) FROM ({}) t WHERE {}", texts, not_in);
        let message = query_error(&service, &sql).await;
        assert!(
            message.contains("CUBESTORE_ICEBERG_MEMORY_LIMIT"),
            "{}",
            message
        );
        Ok(())
    })
    .await;
}

const LONG_ROWS: i64 = 40_000;
const LONG_LENGTH: usize = 2000;

/// `lake.db.queries` has a text for each `id`, in the same order.
async fn with_long_values<F: Future<Output = ()> + Send>(
    name: &str,
    limit: usize,
    test: impl FnOnce(BasicSqlClient) -> F + Send,
) {
    let set = move |c: &mut ConfigObjImpl| c.iceberg.memory_limit = limit;
    with_service(&format!("{}_{}", name, limit), set, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        let columns = vec![("id", long()), ("text", string())];
        lake.create_table("queries", columns, None).await;
        for part in 0..4 {
            let ids = part * LONG_ROWS / 4..(part + 1) * LONG_ROWS / 4;
            let texts = ids.clone().map(|id| format!("{:0>1$}", id, LONG_LENGTH));
            let texts = Arc::new(StringArray::from_iter_values(texts));
            lake.append("queries", vec![longs(ids), texts]).await;
        }
        test(service).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn groups_with_long_values_spill() {
    // With the first, all groups fit, but not a second copy of them.
    for limit in [110 << 20, 16 << 20] {
        with_long_values("iceberg_long_groups", limit, |service| async move {
            let expected = [LONG_ROWS, LONG_ROWS * LONG_LENGTH as i64].map(TableValue::Int);
            for (key, value) in [
                ("id", "any_value(text)"),
                ("id", "max(text)"),
                ("id", "first_value(text ORDER BY id)"),
                ("text", "text"),
            ] {
                let sql = format!(
                    "SELECT count(*), sum(length(value)) FROM \
                     (SELECT {} AS value FROM lake.db.queries GROUP BY {}) t",
                    value, key
                );
                assert_eq!(query(&service, &sql).await, [expected.clone()], "{}", sql);
            }
        })
        .await;
    }
}

#[tokio::test]
async fn sorts_with_long_values_spill() {
    for limit in [110 << 20, 16 << 20] {
        with_long_values("iceberg_long_sorts", limit, |service| async move {
            let sorted = "SELECT id FROM lake.db.queries ORDER BY text DESC";
            let expected = (0..LONG_ROWS).rev().map(|id| vec![TableValue::Int(id)]);
            assert_eq!(query(&service, sorted).await, expected.collect::<Vec<_>>());
            // The rows that a limit leaves don't fit in memory either.
            let first = LONG_ROWS * 3 / 4;
            let sql = format!(
                "SELECT count(*), sum(length(text)), max(id) FROM \
                 (SELECT id, text FROM lake.db.queries ORDER BY text LIMIT {}) t",
                first
            );
            let expected = [first, first * LONG_LENGTH as i64, first - 1].map(TableValue::Int);
            assert_eq!(query(&service, &sql).await, [expected]);
            // The number of rows before each, and the length of the text next to it.
            for (window, expected) in [("", "id"), ("PARTITION BY id % 4", "id / 4")] {
                let sql = format!(
                    "SELECT count(*), sum(length(next)) FROM \
                     (SELECT id, row_number() OVER ({0} ORDER BY text) AS n, \
                      lead(text) OVER ({0} ORDER BY text) AS next FROM lake.db.queries) t \
                     WHERE n = {1} + 1",
                    window, expected
                );
                let windows = if window.is_empty() { 1 } else { 4 };
                let length = (LONG_ROWS - windows) * LONG_LENGTH as i64;
                let expected = [LONG_ROWS, length].map(TableValue::Int);
                assert_eq!(query(&service, &sql).await, [expected], "{}", sql);
            }
        })
        .await;
    }
}

#[tokio::test]
async fn distinct_values_of_a_few_groups_spill() {
    const ROWS: i64 = 1_000_000;
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 64 << 20;
    with_service("iceberg_distinct_values", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        let columns = vec![("flag", long()), ("n", long())];
        lake.create_table("numbers", columns, None).await;
        for part in 0..4 {
            let rows = part * ROWS / 4..(part + 1) * ROWS / 4;
            let flags = longs(rows.clone().map(|n| n % 2));
            lake.append("numbers", vec![flags, longs(rows)]).await;
        }
        let sql = "SELECT flag, count(*), sum(n), count(DISTINCT n) FROM lake.db.numbers \
                   GROUP BY flag ORDER BY flag";
        let half = ROWS / 2;
        let row = |flag| [flag, half, half * (half - 1) + flag * half, half].map(TableValue::Int);
        assert_eq!(query(&service, sql).await, [row(0), row(1)]);
        // The way around FILTER that the docs give.
        let sql =
            "SELECT count(*), count(DISTINCT CASE WHEN flag = 0 THEN n END) FROM lake.db.numbers";
        assert_eq!(
            query(&service, sql).await,
            [[ROWS, half].map(TableValue::Int)]
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn distinct_values_of_many_groups_spill() {
    const ORDERS: i64 = 250_000;
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 32 << 20;
    with_service("iceberg_distinct_groups", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        let columns = vec![("id", long()), ("supplier", long()), ("days", long())];
        lake.create_table("lines", columns, None).await;
        for part in 0..4 {
            let lines = part * ORDERS..(part + 1) * ORDERS;
            let ids = longs(lines.clone().map(|n| n / 4));
            let suppliers = longs(lines.clone().map(|n| n % 4));
            lake.append("lines", vec![ids, suppliers, longs(lines)])
                .await;
        }
        // Distinct values of two expressions stay sets of each group.
        let sql = "SELECT count(*), sum(suppliers), sum(late) FROM (\
                   SELECT id, count(DISTINCT supplier) suppliers, \
                   count(DISTINCT CASE WHEN days % 4 < 2 THEN supplier END) late \
                   FROM lake.db.lines GROUP BY id) t";
        let expected = [ORDERS, 4 * ORDERS, 2 * ORDERS].map(TableValue::Int);
        assert_eq!(query(&service, sql).await, [expected]);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn joins_do_not_depend_on_the_wait_for_filters() {
    for wait in [0, 1] {
        let port = 52481 + 2 * wait as u16;
        let set = |c: &mut ConfigObjImpl| {
            c.iceberg.join_filter_wait = Duration::from_millis(wait);
            // Both sides of a join move.
            c.iceberg.broadcast_size = 1;
        };
        let test = |service| async move {
            let service = client(&service);
            let lake = Lake::connect(&service).await;
            for (table, files) in [("visits", 8), ("ids", 3)] {
                lake.create_table(table, vec![("id", long())], None).await;
                for file in 0..files {
                    let ids = Int64Array::from_iter_values(file * 10_000..(file + 1) * 10_000);
                    lake.append(table, vec![Arc::new(ids)]).await;
                }
            }
            for (below, rows) in [(20, 10), (20_000, 10_000)] {
                // Takes longer to read than the scan of the other side.
                let ids = format!("SELECT id, count(*) c FROM lake.db.ids WHERE id % 2 = 0 AND id < {} GROUP BY id", below);
                let sql = format!(
                    "SELECT count(*), sum(v.id) FROM lake.db.visits v JOIN ({}) i ON v.id = i.id",
                    ids
                );
                let plan = plan(&service, &sql).await;
                assert_eq!(plan.contains("join_filters"), wait > 0, "{}", plan);
                for step in ["DistributedExec", "SpillingJoinExec"] {
                    assert!(plan.contains(step), "{}", plan);
                }
                let expected = [rows, rows * (rows - 1)].map(TableValue::Int);
                assert_eq!(query(&service, &sql).await, [expected]);
            }
            Ok(())
        };
        let name = format!("iceberg_filter_wait_{}", wait);
        let workers = vec![format!("localhost:{}", port + 1); 2];
        with_worker(&name, port, workers, set, |_| {}, test).await;
    }
}

#[tokio::test]
async fn groups_that_a_join_does_not_need_are_not_computed() {
    const VISITS: i64 = 80_000;
    const MARKS: i64 = 30_000;
    // Both sides of a join move.
    let set = |c: &mut ConfigObjImpl| c.iceberg.broadcast_size = 1;
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        let columns = |last| ["page", "hour", last].map(|name| (name, long())).to_vec();
        lake.create_table("visits", columns("day"), None).await;
        for file in 0..8 {
            let ids = file * VISITS / 8..(file + 1) * VISITS / 8;
            let columns = [5_000, 24, 7].map(|count| longs(ids.clone().map(|id| id % count)));
            lake.append("visits", columns.to_vec()).await;
        }
        lake.create_table("marks", columns("mark"), None).await;
        for file in 0..3 {
            let ids = file * MARKS / 3..(file + 1) * MARKS / 3;
            let columns = [1_000, 24, 5].map(|count| longs(ids.clone().map(|id| id % count)));
            lake.append("marks", columns.to_vec()).await;
        }
        // There are fewer groups than marks, so they would be read first. The marks are of a few
        // pages, but of all hours.
        for (column, grouping, is_filtered, expected) in [
            ("page", "page", true, (6_000, 1_000)),
            ("hour", "hour", false, (6_000, 24)),
            // More groups than hours don't make a difference.
            ("hour", "hour, day", false, (7 * 6_000, 24)),
        ] {
            let groups = format!(
                "SELECT {} FROM lake.db.visits GROUP BY {}",
                column, grouping
            );
            let sql = format!("SELECT count(*), max(v.{1}) + 1 FROM ({0}) v JOIN lake.db.marks m ON v.{1} = m.{1} WHERE m.mark = 4", groups, column);
            let plan = plan(&service, &sql).await;
            for step in ["DistributedExec", "mode=Partitioned"] {
                assert!(plan.contains(step), "{}", plan);
            }
            let scans = plan.lines().filter(|line| line.contains("DataSourceExec"));
            let mut of_visits = scans.filter(|line| !line.contains("mark"));
            let has_filter = of_visits.any(|line| line.contains("join_filters"));
            assert_eq!(has_filter, is_filtered, "{}", plan);
            let has_dropped = scanned(&plan, "filtered_rows") > 0;
            assert_eq!(has_dropped, is_filtered, "{}", plan);
            let expected = rows(&[expected]);
            assert_eq!(query(&service, &sql).await, expected, "{}", sql);
        }
        Ok(())
    };
    let workers = vec!["localhost:22492".to_string(); 2];
    with_worker("iceberg_filtered_groups", 22491, workers, set, |_| {}, test).await;
}

const CITIES: &str = "SELECT city, count(*), sum(id) FROM lake.db.orders GROUP BY city ORDER BY 1";

#[tokio::test]
async fn a_lost_worker_is_replaced() {
    const WORKER: &str = "localhost:52412";
    const PROXIES: [&str; 2] = ["localhost:52413", "localhost:52414"];
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        let _first = proxy(PROXIES[0], WORKER).await;
        let second = proxy(PROXIES[1], WORKER).await;

        let expected = query(&service, CITIES).await;
        let shared = plan(&service, CITIES).await;
        assert!(shared.contains("DistributedExec"), "{}", shared);

        // The router still takes it for available.
        drop(second);
        assert_eq!(query(&service, CITIES).await, expected);
        let shared = plan(&service, CITIES).await;
        assert!(shared.contains("DistributedExec"), "{}", shared);
        Ok(())
    };
    with_worker(
        "iceberg_lost_worker",
        52411,
        addresses,
        |_| {},
        |_| {},
        test,
    )
    .await;
}

/// Runs `run` and cuts the connections to a worker in the middle of it.
async fn lose_worker<T>(connections: JoinSet<()>, run: impl Future<Output = T>) -> T {
    let mut run = pin!(run);
    let early = tokio::time::timeout(Duration::from_millis(500), &mut run).await;
    assert!(early.is_err(), "ended before the worker was lost");
    drop(connections);
    run.await
}

#[tokio::test]
async fn queries_run_again_without_a_lost_worker() {
    const WORKER: &str = "localhost:52442";
    const PROXIES: [&str; 4] = [
        "localhost:52443",
        "localhost:52444",
        "localhost:52445",
        "localhost:52446",
    ];
    const ROWS: i64 = 2000;
    const SLOW: &str = "SELECT a.city, count(*), sum(a.n * b.n) \
        FROM lake.db.numbers a JOIN lake.db.numbers b ON a.n + b.n > 0 GROUP BY a.city";
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        lake.create_table("numbers", vec![("n", long()), ("city", string())], None)
            .await;
        for city in ["Paris", "Oslo"] {
            let cities = StringArray::from_iter_values((0..ROWS).map(|_| city));
            lake.append("numbers", vec![longs(1..=ROWS), Arc::new(cities)])
                .await;
        }
        let _first = proxy(PROXIES[0], WORKER).await;
        let second = proxy(PROXIES[1], WORKER).await;
        let third = proxy(PROXIES[2], WORKER).await;
        let fourth = proxy(PROXIES[3], WORKER).await;
        let plan = plan(&service, SLOW).await;
        assert!(plan.contains("DistributedExec"), "{}", plan);

        let sum = ROWS * (ROWS + 1) / 2;
        let expected = ["Oslo", "Paris"].map(|city| {
            let numbers = [2 * ROWS * ROWS, 2 * sum * sum].map(TableValue::Int);
            let [count, sum] = numbers;
            vec![TableValue::String(city.to_string()), count, sum]
        });
        let sorted = format!("{} ORDER BY 1", SLOW);
        let rows = lose_worker(second, service.exec_query(&sorted)).await?;
        assert_eq!(rows.get_rows(), &expected.clone().map(Row::new));

        // The rows are there once, whatever the first attempt wrote.
        let create = format!("CREATE TABLE lake.db.sums AS {}", SLOW);
        lose_worker(third, service.exec_query(&create)).await?;
        let rows = query(&service, "SELECT * FROM lake.db.sums ORDER BY 1").await;
        assert_eq!(rows, expected);

        query(&service, "CREATE SCHEMA foo").await;
        let columns = "city, count(*) numbers, sum(a.n * b.n) total";
        let named = SLOW.replace("city, count(*), sum(a.n * b.n)", columns);
        let create = format!("CREATE TABLE foo.sums AS {}", named);
        lose_worker(fourth, service.exec_query(&create)).await?;
        // Queries of Cube Store's tables alone don't replace workers.
        let _fourth = proxy(PROXIES[3], WORKER).await;
        let rows = query(&service, "SELECT * FROM foo.sums ORDER BY 1").await;
        assert_eq!(rows, expected);
        Ok(())
    };
    // With kept results, the second run of the join would end too early.
    let off = |c: &mut ConfigObjImpl| c.iceberg.stage_cache_size = 0;
    with_worker("iceberg_rerun", 52441, addresses, off, off, test).await;
}

#[tokio::test]
async fn finished_tasks_do_not_run_again() {
    const WORKER: &str = "localhost:52512";
    const PROXIES: [&str; 3] = ["localhost:52513", "localhost:52514", "localhost:52515"];
    const ROWS: i64 = 4000;
    // The join of the two results is slow. NOW() is the same in all of its attempts.
    const SQL: &str = "SELECT count(a.t), sum(a.n * b.n) \
        FROM (SELECT n, max(now()) t FROM lake.db.numbers GROUP BY n) a \
        JOIN (SELECT n, count(*) FROM lake.db.numbers GROUP BY n) b ON a.n + b.n > 0";
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        lake.create_table("numbers", vec![("n", long())], None)
            .await;
        for _ in 0..3 {
            lake.append("numbers", vec![longs(1..=ROWS)]).await;
        }
        let _first = proxy(PROXIES[0], WORKER).await;
        let second = proxy(PROXIES[1], WORKER).await;
        let _third = proxy(PROXIES[2], WORKER).await;
        let kept_files = || {
            let files = std::fs::read_dir("iceberg_tasks-upstream/iceberg-stages");
            files.into_iter().flatten().count()
        };
        let mut run = pin!(service.exec_query(SQL));
        // All stages below the join.
        while kept_files() < 9 {
            let early = tokio::time::timeout(Duration::from_millis(10), &mut run).await;
            assert!(early.is_err(), "ended before the worker was lost");
        }
        drop(second);
        let rows = run.await?;
        let sum = ROWS * (ROWS + 1) / 2;
        let expected = [ROWS * ROWS, sum * sum].map(TableValue::Int);
        assert_eq!(rows.get_rows(), &vec![Row::new(expected.to_vec())]);
        // Tasks that run again would add their files.
        assert!(kept_files() <= 12, "{}", kept_files());
        Ok(())
    };
    with_worker("iceberg_tasks", 52511, addresses, |_| {}, |_| {}, test).await;
}

#[tokio::test]
async fn queries_compute_results_again_if_the_disk_is_full() {
    const ROWS: i64 = 50_000;
    const SQL: &str = "WITH p AS (SELECT n, count(*) c FROM lake.db.numbers GROUP BY n) \
        SELECT count(*), sum(a.c + b.c) FROM p a JOIN p b ON a.n = b.n";
    const WORKER: &str = "localhost:52562";
    // One worker counts as two, so that they divide the rows.
    const PROXIES: [&str; 2] = ["localhost:52563", "localhost:52564"];
    for (name, size, is_shared) in [
        ("iceberg_large_disk", 1 << 30, true),
        ("iceberg_small_disk", 100_000, false),
    ] {
        let test = move |service| async move {
            let _first = proxy(PROXIES[0], WORKER).await;
            let _second = proxy(PROXIES[1], WORKER).await;
            let service = client(&service);
            let lake = Lake::connect(&service).await;
            lake.create_table("numbers", vec![("n", long())], None)
                .await;
            for _ in 0..2 {
                lake.append("numbers", vec![longs(1..=ROWS)]).await;
            }
            assert_eq!(query(&service, SQL).await, rows(&[(ROWS, 4 * ROWS)]));
            let sql = SQL.replace("GROUP BY", "WHERE n > 0 GROUP BY");
            let plan = plan(&service, &sql).await;
            assert_eq!(scanned(&plan, "shared_tasks") > 0, is_shared, "{}", plan);
            Ok(())
        };
        let set = move |c: &mut ConfigObjImpl| c.iceberg.max_spill_size = size;
        let addresses = PROXIES.map(|p| p.to_string()).to_vec();
        with_worker(name, 52561, addresses, set, set, test).await;
    }
}

#[tokio::test]
async fn queries_run_without_workers_that_lose_each_other() {
    const PROXIES: [&str; 2] = ["localhost:52463", "localhost:52464"];
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_wide(&lake, 2).await;
        let (_first, first_broken) = breaking_proxy(PROXIES[0], "localhost:52462", 1 << 20).await;
        let (_second, second_broken) = breaking_proxy(PROXIES[1], "localhost:52462", 1 << 20).await;
        let sql = "SELECT text, count(*) FROM lake.db.wide GROUP BY text";
        let sql = format!(
            "SELECT count(*), sum(n) FROM ({}) t",
            sql.replace("count(*)", "count(*) n")
        );
        assert_eq!(query(&service, &sql).await, rows(&[(80_000, 80_000)]));
        let broken = [first_broken, second_broken].map(|b| b.load(Ordering::Relaxed));
        // Both workers answer the router, so it tries them twice.
        assert!(broken.iter().sum::<usize>() >= 2, "{:?}", broken);
        Ok(())
    };
    with_worker("iceberg_attempts", 52461, addresses, |_| {}, |_| {}, test).await;
}

#[tokio::test]
async fn results_are_not_cut_short_by_a_lost_worker() {
    const PROXIES: [&str; 2] = ["localhost:52473", "localhost:52474"];
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service: Arc<dyn SqlService>| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        create_wide(&lake, 8).await;
        let first = proxy(PROXIES[0], "localhost:52472").await;
        let second = proxy(PROXIES[1], "localhost:52472").await;
        let result = service.exec_query("SELECT text FROM lake.db.wide").await?;
        let QueryResult::Stream { mut batches, .. } = result else {
            panic!("Expected a stream");
        };
        let mut rows = batches.next().await.unwrap()?.num_rows();
        // The client has rows already, so the query can't run again.
        drop((first, second));
        let error = loop {
            match batches.next().await {
                Some(Ok(batch)) => rows += batch.num_rows(),
                Some(Err(error)) => break error,
                None => panic!("The result ends after {} rows", rows),
            }
        };
        let expected = "lost the connection to a worker";
        assert!(error.message.contains(expected), "{}", error);
        Ok(())
    };
    with_worker("iceberg_cut_result", 52471, addresses, |_| {}, |_| {}, test).await;
}

#[tokio::test]
async fn slow_readers_leave_memory_to_others() {
    const FILES: u64 = 8;
    const PROXIES: [&str; 2] = ["localhost:52523", "localhost:52524"];
    let addresses = PROXIES.map(|p| p.to_string()).to_vec();
    let test = |service: Arc<dyn SqlService>| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        create_wide(&lake, FILES).await;
        create_orders(&lake).await;
        let _first = proxy(PROXIES[0], "localhost:52522").await;
        let _second = proxy(PROXIES[1], "localhost:52522").await;
        let cities = query(&client, CITIES).await;
        // Together, the results are larger than the memory of the router.
        let mut readers = Vec::new();
        for _ in 0..10 {
            let result = service.exec_query("SELECT text FROM lake.db.wide").await?;
            let QueryResult::Stream {
                mut batches,
                memory: Some(memory),
                ..
            } = result
            else {
                panic!("Expected a stream that counts its memory");
            };
            let rows = batches.next().await.unwrap()?.num_rows();
            readers.push((rows, batches, memory));
        }
        // Enough for the workers to send all that the router takes.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let others = tokio::time::timeout(Duration::from_secs(20), query(&client, CITIES)).await;
        assert_eq!(others.expect("slow readers hold up others"), cities);
        for (mut rows, mut batches, memory) in readers {
            while let Some(batch) = batches.next().await {
                let batch = batch?;
                rows += batch.num_rows();
                // Servers do the same with batches they have sent.
                memory.shrink(batch_size(&batch));
            }
            assert_eq!(rows as u64, FILES * 40_000);
        }
        Ok(())
    };
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 320 << 20;
    let name = "iceberg_slow_result_readers";
    with_worker(name, 52521, addresses, limit, |_| {}, test).await;
}

#[tokio::test]
async fn large_sorted_results_do_not_hang() {
    const FILES: u64 = 8;
    let addresses = vec!["localhost:52532".to_string(); 2];
    let test = |service: Arc<dyn SqlService>| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        // The merge needs all rows of a file before it takes the second batch of the next one.
        create_wide(&lake, FILES).await;
        let sql = "SELECT text FROM lake.db.wide ORDER BY text";
        let read = async {
            let result = service.exec_query(sql).await?;
            let QueryResult::Stream { mut batches, .. } = result else {
                panic!("Expected a stream");
            };
            let mut rows = 0;
            while let Some(batch) = batches.next().await {
                rows += batch?.num_rows();
            }
            Ok::<_, CubeError>(rows)
        };
        let rows = tokio::time::timeout(Duration::from_secs(60), read).await;
        assert_eq!(rows.expect("the query hangs")? as u64, FILES * 40_000);
        Ok(())
    };
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 256 << 20;
    with_worker(
        "iceberg_sorted_result",
        52531,
        addresses,
        limit,
        |_| {},
        test,
    )
    .await;
}

#[tokio::test]
async fn queries_wait_until_others_release_memory() {
    // No query counts for less than this part of the memory.
    const AT_ONCE: usize = 64;
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 128 << 20;
    with_service("iceberg_queue", limit, |service| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        lake.create_table("numbers", vec![("n", long())], None)
            .await;
        lake.append("numbers", vec![longs(0..10_000)]).await;
        // Has too many rows to end before someone reads them.
        let sql = "SELECT a.n FROM lake.db.numbers a CROSS JOIN lake.db.numbers b";
        let mut running = Vec::new();
        for _ in 0..AT_ONCE {
            running.push(service.exec_query(sql).await?);
        }
        let mut next = Box::pin(service.exec_query(sql));
        let waited = tokio::time::timeout(Duration::from_secs(1), &mut next).await;
        assert!(waited.is_err(), "The query didn't wait");
        running.pop();
        next.await?;
        Ok(())
    })
    .await;
}

/// Whether a query of a few small files goes to workers.
async fn is_shared(name: &str, port: u16, task_size: usize) -> bool {
    let shared = Arc::new(AtomicBool::new(false));
    let result = shared.clone();
    let addresses = vec![format!("localhost:{}", port + 1); 2];
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        let plan = plan(&service, CITIES).await;
        result.store(plan.contains("DistributedExec"), Ordering::Relaxed);
        assert!(!plan.contains("MaterializeExec"), "{}", plan);
        Ok(())
    };
    let config = |c: &mut ConfigObjImpl| {
        c.iceberg.task_size = task_size;
        c.iceberg.stage_cache_size = 0;
    };
    with_worker(name, port, addresses, config, |_| {}, test).await;
    shared.load(Ordering::Relaxed)
}

#[tokio::test]
async fn small_scans_stay_on_the_router() {
    assert!(!is_shared("iceberg_small_scan", 52421, 1 << 20).await);
    assert!(is_shared("iceberg_shared_scan", 52431, 100).await);
}

#[tokio::test]
async fn the_router_reads_cube_store_tables_from_workers() {
    let addresses = vec!["localhost:52492".to_string(); 2];
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        for sql in [
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.cities (city text, people int)",
            "INSERT INTO pre.cities (city, people) VALUES ('Oslo', 700), ('Rome', 2800)",
            // The rows of tables with a unique key are only in the memory of the worker.
            "CREATE TABLE pre.prices (city text, price int) UNIQUE KEY (city)",
            "INSERT INTO pre.prices (city, price, __seq) VALUES ('Rome', 6, 1), ('Oslo', 8, 2)",
            "INSERT INTO pre.prices (city, price, __seq) VALUES ('Rome', 7, 3)",
        ] {
            query(&service, sql).await;
        }
        let sql = "SELECT o.id, c.people, p.price FROM lake.db.orders o JOIN pre.cities c ON o.city = c.city JOIN pre.prices p ON o.city = p.city ORDER BY 1";
        let expected = rows(&[(3, 700, 8), (4, 2800, 7)]);
        assert_eq!(query(&service, sql).await, expected);
        let plan = plan(&service, sql).await;
        assert!(!plan.contains("DistributedExec"), "{}", plan);
        let sql = "SELECT count(*) FROM lake.db.orders CROSS JOIN pre.prices";
        assert_eq!(query(&service, sql).await, rows(&[8]));
        Ok(())
    };
    let config = |c: &mut ConfigObjImpl| c.iceberg.task_size = 1 << 30;
    let name = "iceberg_with_tables_of_workers";
    with_worker(name, 52491, addresses, config, |_| {}, test).await;
}

#[tokio::test]
async fn a_split_leaves_one_version_of_each_row() {
    // Without jobs, the chunk that is there before the split stays with the old partition.
    let config = Config::test("iceberg_with_a_split_table").update_config(|mut c| {
        c.job_runners_count = 0;
        c.long_term_job_runners_count = 0;
        c
    });
    let test = |services: CubeServices| async move {
        let service = client(&services.sql_service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        for sql in [
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.prices (city text, price int) UNIQUE KEY (city)",
            "INSERT INTO pre.prices (city, price, __seq) VALUES ('Oslo', 8, 1), ('Rome', 6, 2)",
        ] {
            query(&service, sql).await;
        }

        let store = &services.meta_store;
        let table = store.get_table("pre".to_string(), "prices".to_string());
        let index = store.get_default_index(table.await?.get_id()).await?;
        let partitions = store.get_active_partitions_by_index_id(index.get_id());
        let old = partitions.await?.remove(0);
        let children = vec![Partition::new_child(&old, None); 2];
        let children = store.create_partitions(children).await?;
        let children = children.into_iter().map(|child| (child, 1)).collect();
        let bound = Some(Row::new(vec![TableValue::String("P".to_string())]));
        let bounds = vec![
            (0, (None, bound.clone()), (None, None)),
            (0, (bound, None), (None, None)),
        ];
        store
            .swap_active_partitions(vec![(old.clone(), Vec::new())], children, bounds)
            .await?;
        let sql = "INSERT INTO pre.prices (city, price, __seq) VALUES ('Rome', 7, 3)";
        query(&service, sql).await;
        let left = store.get_chunks_by_partition(old.get_id(), false).await?;
        assert_eq!(left.len(), 1);

        let own = "SELECT city, price FROM pre.prices ORDER BY 1, 2";
        let expected = rows(&[("Oslo", 8), ("Rome", 7)]);
        assert_eq!(query(&service, own).await, expected);
        let joined = "SELECT p.city, p.price FROM lake.db.orders o JOIN pre.prices p ON o.city = p.city ORDER BY 1, 2";
        assert_eq!(query(&service, joined).await, expected);
        Ok(())
    };
    config.start_test(test).await;
}

#[tokio::test]
async fn queries_run_again_when_rows_in_memory_are_gone() {
    let config = Config::test("iceberg_with_lost_chunks").update_config(|mut c| {
        c.job_runners_count = 0;
        c.long_term_job_runners_count = 0;
        c
    });
    let test = |services: CubeServices| async move {
        let service = client(&services.sql_service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        let insert = "INSERT INTO pre.prices (city, price, __seq) VALUES ('Oslo', 8, 1)";
        for sql in [
            "CREATE SCHEMA pre",
            "CREATE TABLE pre.prices (city text, price int) UNIQUE KEY (city)",
            insert,
        ] {
            query(&service, sql).await;
        }
        let store = &services.meta_store;
        let table = store.get_table("pre".to_string(), "prices".to_string());
        let index = store.get_default_index(table.await?.get_id()).await?;
        let partitions = store.get_active_partitions_by_index_id(index.get_id());
        let partition = partitions.await?.remove(0).get_id();
        let lose_rows = async || {
            let chunks = store.get_chunks_by_partition(partition, false).await;
            let chunk = chunks.unwrap().remove(0);
            let name = chunk_file_name(chunk.get_id(), chunk.get_row().suffix());
            let chunks = services.injector.get_service_typed::<dyn ChunkDataStore>();
            chunks.await.free_memory_chunk(name).await.unwrap();
            chunk.get_id()
        };
        let mut chunk = lose_rows().await;

        let sql = "SELECT o.id, p.price FROM lake.db.orders o JOIN pre.prices p ON o.city = p.city";
        let message = query_error(&service, sql).await;
        let expected = "Rows of a Cube Store table were moved";
        assert!(message.contains(expected), "{}", message);
        let message = query_error(
            &service,
            "CREATE TABLE lake.db.prices AS SELECT * FROM pre.prices",
        );
        let message = message.await;
        assert!(message.contains(expected), "{}", message);

        // The rows are somewhere else before the last attempt.
        let union = "SELECT 3, 0 UNION ALL SELECT 4, price FROM pre.prices UNION ALL SELECT id, 0 FROM lake.db.orders WHERE id < 0";
        for (sql, expected) in [
            (sql, rows(&[(3, 8)])),
            // Has other rows to return before it misses some.
            (union, rows(&[(3, 0), (4, 8)])),
        ] {
            let moved = async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                store.deactivate_chunk(chunk).await?;
                services.sql_service.exec_query(insert).await
            };
            let (mut result, moved) = tokio::join!(query(&service, sql), moved);
            moved?;
            result.sort_by_key(|row| format!("{:?}", row));
            assert_eq!(result, expected);
            chunk = lose_rows().await;
        }
        Ok(())
    };
    config.start_test(test).await;
}

#[tokio::test]
async fn workers_check_locations_by_their_own_settings() {
    let addresses = vec!["localhost:52452".to_string(); 2];
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        let message = query_error(&service, CITIES).await;
        let setting = "CUBESTORE_LOCATION_ALLOW_LOCAL_FS";
        assert!(message.contains(setting), "{}", message);
        // The router itself may read the files.
        let ids = "SELECT city FROM lake.db.orders WHERE id = 3";
        assert_eq!(query(&service, ids).await.len(), 1);
        Ok(())
    };
    let deny = |c: &mut ConfigObjImpl| c.location_allow_local_fs = false;
    let name = "iceberg_worker_locations";
    with_worker(name, 52451, addresses, |_| {}, deny, test).await;
}

#[tokio::test]
async fn queries_run_without_kept_results_that_are_gone() {
    let addresses = vec!["localhost:52502".to_string(); 2];
    let test = |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        // Each of its stages reads another one that is kept.
        let nested = "SELECT c, count(*) FROM (SELECT a.city, count(*) c FROM (SELECT city, id FROM lake.db.orders GROUP BY city, id) a JOIN (SELECT city, max(id) m FROM lake.db.orders GROUP BY city) b ON a.city = b.city GROUP BY a.city) t GROUP BY c ORDER BY c";
        let kept_files = || {
            let directories = ["-upstream", "-local-store", "_1-local-store"].into_iter();
            let paths = directories.map(|d| format!("iceberg_missing_stages{}/iceberg-stages", d));
            let files = paths.flat_map(|path| std::fs::read_dir(path).into_iter().flatten());
            let files = files.map(|file| file.unwrap().path());
            files.filter(|file| file.is_file()).collect::<Vec<_>>()
        };
        for sql in [CITIES, nested] {
            let expected = query(&service, sql).await;
            for is_deleted in [true, false] {
                keep_stages(&service, sql).await;
                assert!(stage_tasks(&service, sql).await.1 > 0);
                assert_eq!(query(&service, sql).await, expected);
                let files = kept_files();
                assert!(!files.is_empty());
                for file in files {
                    if is_deleted {
                        std::fs::remove_file(file)?;
                    } else {
                        // The size and the index at the end stay as they were.
                        let mut file = std::fs::File::options().write(true).open(file)?;
                        std::io::Write::write_all(&mut file, &[0; 64])?;
                    }
                }
                assert_eq!(query(&service, sql).await, expected);
            }
        }

        // One task returns its rows while the file of another one is broken.
        let sql = "SELECT id, count(*) FROM lake.db.orders GROUP BY id";
        let sorted = async || {
            let rows = query(&service, sql).await;
            let mut rows = rows.iter().map(|r| format!("{:?}", r)).collect::<Vec<_>>();
            rows.sort();
            rows
        };
        let expected = sorted().await;
        keep_stages(&service, sql).await;
        for file in kept_files() {
            let mut file = std::fs::File::options().write(true).open(file)?;
            std::io::Write::write_all(&mut file, &[0; 64])?;
            assert_eq!(sorted().await, expected);
            keep_stages(&service, sql).await;
        }

        // After a new file is added, the results of the others are used, unless they are broken.
        for (id, is_broken) in [(5, false), (6, true)] {
            keep_stages(&service, CITIES).await;
            if is_broken {
                for file in kept_files() {
                    let mut file = std::fs::File::options().write(true).open(file)?;
                    std::io::Write::write_all(&mut file, &[0; 64])?;
                }
            }
            let city = Arc::new(StringArray::from(vec!["Oslo"]));
            lake.append("orders", vec![longs([id]), city, longs([50])])
                .await;
            if !is_broken {
                let (read, reused) = stage_splits(&service, CITIES).await;
                assert!(read == 1 && reused > 0, "{} {}", read, reused);
            }
            let oslo = if is_broken { (3, 14) } else { (2, 8) };
            assert_eq!(
                query(&service, CITIES).await,
                rows(&[("Oslo", oslo.0, oslo.1), ("Paris", 2, 3), ("Rome", 1, 4)])
            );
        }
        Ok(())
    };
    let name = "iceberg_missing_stages";
    with_worker(name, 52501, addresses, |_| {}, |_| {}, test).await;
}
