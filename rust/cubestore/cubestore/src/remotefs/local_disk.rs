//! What Cube Store keeps on the local disk of a node, and how it makes room there. Files that are
//! also in the remote storage can go: they are downloaded again when a query needs them.

use crate::app_metrics;
use crate::config::ConfigObj;
use parking_lot::Mutex;
use serde_derive::{Deserialize, Serialize};
use std::fs::{File, TryLockError};
use std::io::{ErrorKind, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};
use tokio::task::spawn_blocking;

/// Directories with parts of the files of Iceberg tables start with this name.
pub const ICEBERG_FILES_DIR: &str = "iceberg-files";
/// Directory of kept results of Iceberg query stages, in the remote storage and in the local one.
pub const ICEBERG_STAGES_DIR: &str = "iceberg-stages";
/// What is in the directories, for all processes of a node, such as those of queries and of other
/// tenants. Locked while one of them looks or makes room.
const SHARED_USAGE: &str = "disk-usage.json";

/// Parts of the limit, in percent: where files start to go, where that stops, and where the warmup
/// of a node stops, so that new files have room.
const REMOVE_ABOVE: u64 = 95;
const REMOVE_DOWN_TO: u64 = 90;
const WARM_UP_TO: u64 = 80;
/// Parts of the disk that are free, in percent, for the same. Kept Iceberg files go at 20 already,
/// so the warmup goes on below that, and Kubernetes evicts pods at 10.
const REMOVE_BELOW_FREE: u64 = 15;
const REMOVE_UP_TO_FREE: u64 = 17;
const WARM_UP_ABOVE_FREE: u64 = 18;

/// Files say when they were used with this precision, to not write for every query.
const TOUCH_INTERVAL: Duration = Duration::from_secs(60);
/// The processes of a node look at all of its files this often together.
const SHARED_USAGE_INTERVAL: Duration = Duration::from_secs(10);
const WARMUP_CHECK_INTERVAL: Duration = Duration::from_secs(5);

pub struct DiskSpace {
    pub total: u64,
    pub available: u64,
}

impl DiskSpace {
    fn has_free(&self, percent: u64) -> bool {
        u128::from(self.available) * 100 >= u128::from(self.total) * u128::from(percent)
    }
}

pub fn disk_space(path: &Path) -> std::io::Result<DiskSpace> {
    let stats = fs4::statvfs(path)?;
    Ok(DiskSpace {
        total: stats.total_space(),
        available: stats.available_space(),
    })
}

#[derive(Debug)]
pub struct LocalDisk {
    data_dir: PathBuf,
    /// Has the data directories of all tenants of this node, as `<tenant>/<name of data_dir>`.
    shared_dir: Option<PathBuf>,
    /// Can be inside of the data directory. It isn't a copy of anything.
    remote_dir: Option<PathBuf>,
    /// Disk space for everything in the directories.
    max_size: Option<u64>,
    /// Queries and jobs can still read files that were used this recently.
    unused_for: Duration,
    shared_usage_interval: Duration,
    disk_space: fn(&Path) -> std::io::Result<DiskSpace>,
    /// When the warmup was last checked, and whether it could go on.
    warmup: Mutex<Option<(Instant, bool)>>,
}

/// What is in the directories of a node.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Usage {
    /// Bytes of everything but the kept files of Iceberg tables, which have a budget of their own.
    pub size: u64,
    /// With kept files of Iceberg tables, of all tenants.
    pub iceberg_directories: Vec<PathBuf>,
    /// Files that are in the remote storage too.
    #[serde(skip)]
    copies: Vec<Copy>,
}

#[derive(Debug)]
struct Copy {
    path: PathBuf,
    size: u64,
    used_at: SystemTime,
}

/// What `make_room` did.
#[derive(Debug, Default, PartialEq)]
pub struct Removed {
    pub files: usize,
    pub size: u64,
    /// Whether there is still too little room, because the rest is in use or can't be removed.
    pub is_full: bool,
}

/// The path without links, also if it or its last parts don't exist yet.
pub fn resolved(path: &Path) -> PathBuf {
    if let Ok(path) = path.canonicalize() {
        return path;
    }
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => resolved(parent).join(name),
        _ => path,
    }
}

impl LocalDisk {
    pub fn new(config: &dyn ConfigObj) -> Self {
        Self {
            data_dir: resolved(config.data_dir()),
            // Without eviction, the limit is for each tenant.
            shared_dir: config
                .shared_data_dir()
                .filter(|_| config.evicts_local_files())
                .map(|dir| resolved(&dir)),
            remote_dir: config.remote_dir().map(|dir| resolved(&dir)),
            max_size: Some(config.max_disk_space_per_worker()).filter(|size| *size > 0),
            unused_for: Duration::from_secs(
                config.query_timeout().max(config.import_job_timeout()),
            ) + TOUCH_INTERVAL,
            shared_usage_interval: SHARED_USAGE_INTERVAL,
            disk_space,
            warmup: Mutex::new(None),
        }
    }

    /// Whether anything depends on what is in the directories.
    pub fn is_measured(&self) -> bool {
        self.max_size.is_some() || self.shared_dir.is_some()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn max_size(&self) -> Option<u64> {
        self.max_size
    }

    fn root(&self) -> &Path {
        self.shared_dir.as_ref().unwrap_or(&self.data_dir)
    }

    fn is_data_dir(&self, directory: &Path) -> bool {
        directory == self.data_dir
            || self.shared_dir.is_some()
                && directory.file_name() == self.data_dir.file_name()
                && directory.parent().and_then(|tenant| tenant.parent())
                    == self.shared_dir.as_deref()
    }

    /// What is in the directories, without the list of copies if another process looked just before.
    pub fn usage(&self) -> std::io::Result<Usage> {
        let mut file = self.open_shared_usage()?;
        file.lock()?;
        if let Some(usage) = self.read_shared_usage(&file)? {
            return Ok(usage);
        }
        let usage = self.measure()?;
        write_shared_usage(&mut file, &usage);
        Ok(usage)
    }

    fn open_shared_usage(&self) -> std::io::Result<File> {
        let mut options = File::options();
        let options = options.read(true).write(true).create(true).truncate(false);
        options.open(self.root().join(SHARED_USAGE))
    }

    fn read_shared_usage(&self, file: &File) -> std::io::Result<Option<Usage>> {
        let age = file.metadata()?.modified()?.elapsed();
        if !age.is_ok_and(|age| age < self.shared_usage_interval) {
            return Ok(None);
        }
        // It is empty if it is new, and cut short after a crash.
        Ok(serde_json::from_reader(file).ok())
    }

    fn measure(&self) -> std::io::Result<Usage> {
        let mut usage = Usage::default();
        let mut directories = vec![self.root().to_path_buf()];
        while let Some(directory) = directories.pop() {
            let entries = match std::fs::read_dir(&directory) {
                // Other tasks delete files and directories at the same time.
                // Some can belong to others, such as `lost+found`.
                Err(e) if directory != self.root() => {
                    if e.kind() != ErrorKind::NotFound {
                        log::debug!("Can't measure {}: {}", directory.display(), e);
                    }
                    continue;
                }
                entries => entries?,
            };
            let is_data_dir = self.is_data_dir(&directory);
            let has_stages = directory.ends_with(ICEBERG_STAGES_DIR)
                && directory.parent().is_some_and(|d| self.is_data_dir(d));
            for entry in entries {
                let Ok(entry) = entry else { continue };
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if file_type.is_dir() {
                    if Some(&path) == self.remote_dir.as_ref() {
                        continue;
                    }
                    if !is_data_dir || !name.starts_with(ICEBERG_FILES_DIR) {
                        directories.push(path);
                    } else {
                        usage.iceberg_directories.push(path);
                    }
                    continue;
                }
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                if !file_type.is_file() || name == SHARED_USAGE {
                    continue;
                }
                usage.size += metadata.len();
                if is_data_dir && name.ends_with(".parquet")
                    || has_stages && name.ends_with(".arrow")
                {
                    usage.copies.push(Copy {
                        path,
                        size: metadata.len(),
                        used_at: metadata.modified()?,
                    });
                }
            }
        }
        Ok(usage)
    }

    /// Whether `size` is more than this part of the limit.
    fn is_above(&self, size: u64, percent: u64) -> bool {
        self.max_size
            .is_some_and(|max| u128::from(size) * 100 > u128::from(max) * u128::from(percent))
    }

    fn has_free(&self, percent: u64) -> std::io::Result<bool> {
        Ok((self.disk_space)(self.root())?.has_free(percent))
    }

    /// Removes the copies that were not used for the longest time if the limit or the end of the
    /// disk is near. Only for nodes whose files are all in the remote storage.
    pub fn make_room(&self) -> std::io::Result<Removed> {
        let mut file = self.open_shared_usage()?;
        file.lock()?;
        if let Some(usage) = self.read_shared_usage(&file)? {
            if !self.is_above(usage.size, REMOVE_ABOVE) && self.has_free(REMOVE_BELOW_FREE)? {
                app_metrics::LOCAL_DISK_USED.report(usage.size as i64);
                return Ok(Removed::default());
            }
        }
        let mut usage = self.measure()?;
        let removed = self.make_room_in(&mut usage)?;
        write_shared_usage(&mut file, &usage);
        Ok(removed)
    }

    fn make_room_in(&self, usage: &mut Usage) -> std::io::Result<Removed> {
        app_metrics::LOCAL_DISK_USED.report(usage.size as i64);
        let is_disk_low = !self.has_free(REMOVE_BELOW_FREE)?;
        if !is_disk_low && !self.is_above(usage.size, REMOVE_ABOVE) {
            return Ok(Removed::default());
        }
        // Others can fill the disk or make room on it at the same time, so it is asked every time.
        let has_room = |size| {
            Ok::<_, std::io::Error>(
                !self.is_above(size, REMOVE_DOWN_TO)
                    && (!is_disk_low || self.has_free(REMOVE_UP_TO_FREE)?),
            )
        };
        let mut removed = Removed::default();
        usage.copies.sort_by_key(|copy| copy.used_at);
        let now = SystemTime::now();
        for copy in std::mem::take(&mut usage.copies) {
            let unused_for = now.duration_since(copy.used_at).unwrap_or_default();
            if unused_for < self.unused_for || has_room(usage.size)? {
                break;
            }
            match remove_unused(&copy) {
                Ok(true) => {
                    usage.size -= copy.size;
                    removed.files += 1;
                    removed.size += copy.size;
                }
                Ok(false) => {}
                // The next ones can still make room.
                Err(e) => log::debug!("Can't remove {}: {}", copy.path.display(), e),
            }
        }
        // Between the two marks there is enough.
        removed.is_full =
            self.is_above(usage.size, REMOVE_ABOVE) || !self.has_free(REMOVE_BELOW_FREE)?;
        app_metrics::LOCAL_FILES_EVICTED.add(removed.files as i64);
        app_metrics::LOCAL_FILES_EVICTED_BYTES.add(removed.size as i64);
        Ok(removed)
    }

    /// Whether a node may go on with files that no query has asked for yet.
    pub async fn has_room_for_warmup(self: &std::sync::Arc<Self>) -> bool {
        if let Some((checked_at, has_room)) = *self.warmup.lock() {
            if checked_at.elapsed() < WARMUP_CHECK_INTERVAL {
                return has_room;
            }
        }
        let this = self.clone();
        let checked = spawn_blocking(move || {
            // The node can start for the first time.
            std::fs::create_dir_all(&this.data_dir)?;
            Ok::<_, std::io::Error>(
                this.has_free(WARM_UP_ABOVE_FREE)?
                    && !this.is_above(this.usage()?.size, WARM_UP_TO),
            )
        });
        let has_room = match checked.await {
            Ok(Ok(has_room)) => {
                if !has_room {
                    log::info!("Startup warmup stopped: the local disk has no room for more files");
                }
                has_room
            }
            Ok(Err(e)) => {
                log::error!("Can't measure local files before the warmup: {}", e);
                false
            }
            Err(e) => {
                log::error!("Can't measure local files before the warmup: {}", e);
                false
            }
        };
        *self.warmup.lock() = Some((Instant::now(), has_room));
        has_room
    }
}

/// Others look for themselves if this fails, for example because the disk is full.
fn write_shared_usage(file: &mut File, usage: &Usage) {
    let mut write = || {
        file.set_len(0)?;
        file.rewind()?;
        file.write_all(&serde_json::to_vec(usage)?)
    };
    if let Err(e) = write() {
        log::debug!("Can't write {}: {}", SHARED_USAGE, e);
    }
}

/// Returns false if the file is in use or gone.
fn remove_unused(copy: &Copy) -> std::io::Result<bool> {
    let file = match File::open(&copy.path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        file => file?,
    };
    // `touch` has it locked while it notes a use.
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(false),
        Err(TryLockError::Error(e)) => return Err(e),
    }
    if file.metadata()?.modified()? != copy.used_at {
        return Ok(false);
    }
    match std::fs::remove_file(&copy.path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        removed => removed.map(|_| true),
    }
}

/// Whether the use of a file has to be noted again.
pub fn is_touch_due(used_at: SystemTime) -> bool {
    // A time in the future is no reason to keep it.
    used_at.elapsed().map_or(true, |e| e > TOUCH_INTERVAL)
}

/// Notes that a file is used now, so that it stays. Returns false if it was removed just before.
pub fn touch(path: &Path) -> std::io::Result<bool> {
    let file = match File::options().write(true).open(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        file => file?,
    };
    file.lock_shared()?;
    file.set_modified(SystemTime::now())?;
    // It can be removed between the first two lines, but not anymore.
    path.try_exists()
}

/// Makes files that no query has used yet go in this order from last to first.
pub fn touch_in_order(paths: &[String]) {
    for path in paths.iter().rev() {
        if let Err(e) = touch(Path::new(path)) {
            log::debug!("Can't note the use of {}: {}", path, e);
        }
    }
}

#[cfg(test)]
impl LocalDisk {
    pub fn of(data_dir: &Path, max_size: Option<u64>) -> Self {
        Self {
            data_dir: resolved(data_dir),
            shared_dir: None,
            remote_dir: None,
            max_size,
            unused_for: Duration::from_secs(100),
            shared_usage_interval: Duration::ZERO,
            disk_space: |_| {
                Ok(DiskSpace {
                    total: 100,
                    available: 100,
                })
            },
            warmup: Mutex::new(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    /// A file of 10 bytes.
    fn write(path: PathBuf, unused_for: u64) -> PathBuf {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, [0; 10]).unwrap();
        let used_at = SystemTime::now() - Duration::from_secs(unused_for);
        let file = File::options().write(true).open(&path).unwrap();
        file.set_modified(used_at).unwrap();
        path
    }

    #[test]
    fn everything_counts_and_only_old_copies_go() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let in_dir = |name: &str, unused_for| write(dir.join(name), unused_for);
        let oldest = in_dir("1-a.parquet", 5000);
        let stage = in_dir("iceberg-stages/r.arrow", 4000);
        let chunk = in_dir("2-b.chunk.parquet", 3000);
        let used = in_dir("3-c.parquet", 2000);
        let others = [
            in_dir("iceberg-spill/cubestore-iceberg-1/spilled", 9000),
            in_dir("uploads/4-d.parquet", 9000),
            in_dir("downloads/.tmp1", 9000),
            in_dir("metastore/1.sst", 9000),
            in_dir("remote/1-a.parquet", 9000),
        ];
        in_dir("iceberg-files/ab/part", 9000);
        let recent = in_dir("5-e.parquet", 50);
        let mut disk = LocalDisk::of(dir, Some(200));
        disk.remote_dir = Some(dir.join("remote"));
        assert_eq!(disk.measure().unwrap().size, 90);
        assert_eq!(disk.make_room().unwrap(), Removed::default());

        disk.max_size = Some(100);
        in_dir("uploads/5", 0);
        let removed = disk.make_room().unwrap();
        assert_eq!(
            (removed.files, removed.size, removed.is_full),
            (1, 10, false)
        );
        assert!(!oldest.exists() && stage.exists());

        // A query came first.
        assert!(touch(&used).unwrap());
        assert!(!touch(&oldest).unwrap());
        disk.max_size = Some(20);
        let removed = disk.make_room().unwrap();
        assert_eq!((removed.files, removed.is_full), (2, true));
        assert!(!stage.exists() && !chunk.exists());
        assert!(used.exists() && recent.exists());
        assert!(others.iter().all(|path| path.exists()));
    }

    /// Permissions don't stop root, so a link to itself takes the place of a file that can't be
    /// opened.
    #[cfg(unix)]
    #[test]
    fn what_cannot_be_removed_does_not_stop_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let broken = write(dir.path().join("1-a.parquet"), 5000);
        let old = write(dir.path().join("2-a.parquet"), 4000);
        let disk = LocalDisk::of(dir.path(), Some(1));
        let mut usage = disk.measure().unwrap();
        std::fs::remove_file(&broken).unwrap();
        std::os::unix::fs::symlink(&broken, &broken).unwrap();
        let removed = disk.make_room_in(&mut usage).unwrap();
        assert_eq!((removed.files, removed.is_full), (1, true));
        assert!(!old.exists());
    }

    #[cfg(unix)]
    #[test]
    fn links_are_resolved_before_paths_are_compared() {
        let dir = tempfile::tempdir().unwrap();
        let real = resolved(dir.path()).join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert_eq!(resolved(&link), real);
        assert_eq!(resolved(&link.join("a/b")), real.join("a/b"));
    }

    #[test]
    fn a_file_that_was_used_after_the_listing_stays() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path().join("1-a.parquet"), 5000);
        let disk = LocalDisk::of(dir.path(), None);
        let copy = || disk.measure().unwrap().copies.pop().unwrap();

        let listed = copy();
        assert!(touch(&path).unwrap());
        assert!(!remove_unused(&listed).unwrap());

        let listed = copy();
        let file = File::open(&path).unwrap();
        file.lock_shared().unwrap();
        assert!(!remove_unused(&listed).unwrap());
        drop(file);
        assert!(remove_unused(&listed).unwrap());
        assert!(!remove_unused(&listed).unwrap());
    }

    #[test]
    fn copies_go_when_the_disk_is_nearly_full() {
        static AVAILABLE: AtomicU64 = AtomicU64::new(0);
        let dir = tempfile::tempdir().unwrap();
        for i in 0..5 {
            write(dir.path().join(format!("{i}-a.parquet")), 5000 - i);
        }
        let mut disk = LocalDisk::of(dir.path(), None);
        disk.disk_space = |_| {
            Ok(DiskSpace {
                total: 100,
                // Each look finds one more percent free, as if others made room too.
                available: AVAILABLE.fetch_add(1, Ordering::Relaxed),
            })
        };
        AVAILABLE.store(15, Ordering::Relaxed);
        assert_eq!(disk.make_room().unwrap(), Removed::default());
        // 14 is low, 15 and 16 are not enough, 17 is.
        AVAILABLE.store(14, Ordering::Relaxed);
        let removed = disk.make_room().unwrap();
        assert_eq!((removed.files, removed.is_full), (2, false));
        assert!(!dir.path().join("1-a.parquet").exists());
        assert!(dir.path().join("2-a.parquet").exists());
    }

    #[test]
    fn tenants_share_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let tenant = |name: &str| dir.path().join(name).join("data");
        let own = write(tenant("a").join("1-a.parquet"), 2000);
        let other = write(tenant("b").join("1-a.parquet"), 3000);
        let cache = write(dir.path().join("b/cache/1.parquet"), 9000);
        write(tenant("a").join("iceberg-files/ab/part"), 0);
        write(tenant("b").join("iceberg-files-2/ab/part"), 0);
        let mut disk = LocalDisk::of(&tenant("a"), Some(25));
        assert_eq!(disk.measure().unwrap().size, 10);

        disk.shared_dir = Some(resolved(dir.path()));
        let usage = disk.measure().unwrap();
        assert_eq!(usage.size, 30);
        assert_eq!(usage.iceberg_directories.len(), 2);

        assert_eq!(disk.make_room().unwrap().files, 1);
        assert!(own.exists() && !other.exists() && cache.exists());

        // Others don't look again until the time comes.
        disk.shared_usage_interval = Duration::from_secs(1000);
        let counted = disk.usage().unwrap().size;
        write(tenant("a").join("2-a.parquet"), 2000);
        let usage = disk.usage().unwrap();
        assert_eq!((usage.size, usage.iceberg_directories.len()), (counted, 2));
        assert_eq!(disk.make_room().unwrap(), Removed::default());
        disk.shared_usage_interval = Duration::ZERO;
        assert_eq!(disk.make_room().unwrap().files, 1);
    }

    #[test]
    fn the_most_wanted_files_of_the_warmup_go_last() {
        let dir = tempfile::tempdir().unwrap();
        // Downloaded in this order.
        let files = [3, 2, 1].map(|i| write(dir.path().join(format!("{i}-a.parquet")), 100 + i));
        touch_in_order(&files.each_ref().map(|f| f.to_string_lossy().into_owned()));
        let mut disk = LocalDisk::of(dir.path(), Some(25));
        disk.unused_for = Duration::ZERO;
        assert_eq!(disk.make_room().unwrap().files, 1);
        assert_eq!(files.each_ref().map(|f| f.exists()), [true, true, false]);
    }

    #[test]
    fn a_failed_write_of_the_usage_is_no_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path().join(SHARED_USAGE), 0);
        write_shared_usage(&mut File::open(path).unwrap(), &Usage::default());
    }

    #[tokio::test]
    async fn warmup_stops_before_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..8 {
            write(dir.path().join(format!("{i}-a.parquet")), 0);
        }
        let has_room = async |max_size| {
            let disk = Arc::new(LocalDisk::of(dir.path(), max_size));
            disk.has_room_for_warmup().await
        };
        assert!(has_room(None).await);
        let new = LocalDisk::of(&dir.path().join("new/data"), Some(100));
        assert!(Arc::new(new).has_room_for_warmup().await);
        assert!(has_room(Some(100)).await);
        write(dir.path().join("8-a.parquet"), 0);
        assert!(!has_room(Some(100)).await);
        let mut disk = LocalDisk::of(dir.path(), None);
        disk.disk_space = |_| {
            Ok(DiskSpace {
                total: 100,
                available: 17,
            })
        };
        assert!(!Arc::new(disk).has_room_for_warmup().await);
    }
}
