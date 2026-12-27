use std::path::PathBuf;
use std::time::Duration;

/// Settings of the Iceberg query engine.
#[derive(Debug, Clone)]
pub struct IcebergConfig {
    /// Memory that operators of all running Iceberg queries may reserve together. Sorts,
    /// aggregations, joins and repartitions spill to disk when they reach it.
    pub memory_limit: usize,
    /// Directory for spill files. `None` places them under the data directory.
    pub spill_dir: Option<PathBuf>,
    /// Disk space that spill files of all running Iceberg queries may take together.
    pub max_spill_size: usize,
    /// Partitions a query runs in on one node.
    pub target_partitions: usize,
    /// Bytes of table files that are worth a task on one more worker.
    pub task_size: usize,
    /// Bytes of the smaller side of a join up to which every node gets a copy of it.
    pub broadcast_size: usize,
    /// How long a scan waits for a join to tell which rows it needs. 0 turns that off.
    pub join_filter_wait: Duration,
    /// Whether the statistics of tables decide the order of joins, or only the query does.
    pub join_reordering: bool,
    /// Bytes of results of query stages to keep for later queries. 0 turns it off.
    pub stage_cache_size: usize,
    /// How long a result is kept that no query uses.
    pub stage_cache_ttl: Duration,
    /// Results that take less time than this to compute are not kept.
    pub stage_cache_min_time: Duration,
    /// Whether files of tables are kept on the local disk, within the disk space limit of the
    /// node.
    pub file_cache: bool,
    /// Part of the disk that kept files leave free.
    pub file_cache_free_percent: u64,
    /// The shortest time for which maintenance of tables can be told to keep old files.
    pub min_retention: Duration,
}

const FALLBACK_MEMORY_LIMIT: usize = 2 << 30;

impl IcebergConfig {
    pub fn default_memory_limit() -> usize {
        available_memory().map_or(FALLBACK_MEMORY_LIMIT, |bytes| bytes / 2)
    }

    pub fn default_target_partitions() -> usize {
        std::thread::available_parallelism().map_or(4, |n| n.get())
    }
}

/// Memory this process may use: the container limit if there is one, the machine's otherwise.
fn available_memory() -> Option<usize> {
    let machine = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|content| parse_mem_total(&content));
    let container = [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .find_map(|path| std::fs::read_to_string(path).ok())
    .and_then(|content| parse_cgroup_limit(&content));
    match (machine, container) {
        (Some(machine), Some(container)) => Some(machine.min(container)),
        (machine, container) => machine.or(container),
    }
}

fn parse_mem_total(content: &str) -> Option<usize> {
    let line = content.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kilobytes = line.split_whitespace().nth(1)?.parse::<usize>().ok()?;
    kilobytes.checked_mul(1024)
}

/// cgroup v2 writes `max` when there is no limit, v1 a number close to `i64::MAX`.
fn parse_cgroup_limit(content: &str) -> Option<usize> {
    content.trim().parse::<usize>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_memory_limits() {
        assert_eq!(
            parse_mem_total("MemTotal:       16384 kB\nMemFree:        1024 kB\n"),
            Some(16384 * 1024)
        );
        assert_eq!(parse_mem_total("MemFree: 1024 kB\n"), None);
        assert_eq!(parse_cgroup_limit("1073741824\n"), Some(1 << 30));
        assert_eq!(parse_cgroup_limit("max\n"), None);
    }
}
