use super::lake::Lake;
use super::tests::{is_cluster, long, longs, query, query_error, TestResult};
use crate::rows::rows;
use crate::SqlClient;
use std::fs::{read_dir, read_to_string};
use std::process::Command;
use std::time::Duration;

/// Field 4 of `/proc/pid/stat`. The name before it can have spaces.
fn parent(process: u32) -> Option<u32> {
    let stat = read_to_string(format!("/proc/{}/stat", process)).ok()?;
    let (_, fields) = stat.rsplit_once(')')?;
    fields.split_whitespace().nth(1)?.parse().ok()
}

fn has_thread(process: u32, name: &str) -> bool {
    let threads = read_dir(format!("/proc/{}/task", process));
    threads.is_ok_and(|threads| {
        threads.flatten().any(|thread| {
            let found = read_to_string(thread.path().join("comm"));
            found.is_ok_and(|found| found.trim() == name)
        })
    })
}

/// Processes of the test's workers that run an Iceberg query, or did.
fn query_processes() -> Vec<u32> {
    let is_query = |process: &u32| {
        // The main process of a worker starts them, and passes on their requests.
        let Some(worker) = parent(*process).filter(|p| has_thread(*p, "iceberg-proxy")) else {
            return false;
        };
        let mut ancestors = std::iter::successors(Some(worker), |process| parent(*process));
        ancestors.any(|process| process == std::process::id())
            && has_thread(*process, "iceberg-query")
    };
    let entries = read_dir("/proc").unwrap().flatten();
    let processes = entries.filter_map(|entry| entry.file_name().to_str()?.parse().ok());
    processes.filter(is_query).collect()
}

/// Kills up to `count` of them as they start, and tells how many it did.
async fn kill_query_processes(killed: &mut usize, count: usize) {
    loop {
        for process in query_processes() {
            if *killed == count {
                return;
            }
            let status = Command::new("kill")
                .args(["-9", &process.to_string()])
                .status();
            // There is none if the node under test has waited for all of its child processes.
            *killed += status.map_or(true, |status| status.success()) as usize;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// As when a node runs out of memory.
pub async fn iceberg_killed_processes(service: Box<dyn SqlClient>) -> TestResult {
    const FILES: i64 = 4;
    const ROWS: i64 = 3_000;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("numbers", vec![("n", long())], None)
        .await;
    for file in 0..FILES {
        lake.append("numbers", vec![longs((0..ROWS).map(|n| n * FILES + file))])
            .await;
    }
    if !is_cluster(service) || !cfg!(target_os = "linux") {
        return Ok(());
    }
    let count = ROWS * FILES;
    // Takes much longer than it takes to find its processes. Each one has another filter, so that it
    // can't use what is kept of those before.
    let sql = |least: i64| {
        format!(
            "SELECT count(*) FROM lake.db.numbers a JOIN lake.db.numbers b ON a.n + b.n >= {}",
            least
        )
    };
    let expected = rows(&[count * count]);
    let [once, always, never] = [0, -1, -2].map(sql);

    let mut killed = 0;
    let (result, _) = tokio::join!(query(service, &once), kill_query_processes(&mut killed, 1));
    assert_eq!(result, expected);
    assert_eq!(killed, 1);

    // The router doesn't run it, or it could end like the workers.
    let mut killed = 0;
    let error = tokio::select! {
        error = query_error(service, &always) => error,
        _ = kill_query_processes(&mut killed, usize::MAX) => unreachable!(),
    };
    assert!(error.contains("lost its process on a worker"), "{}", error);
    assert!(killed >= 3, "{}", killed);

    // Their places are free again.
    assert_eq!(query(service, &never).await, expected);
    Ok(())
}
