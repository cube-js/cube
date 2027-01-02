//! Parts of the files of Iceberg tables on the local disk. Files of a table never change, so a part
//! is good for as long as it is kept. They share the disk space limit of the node with everything
//! else that it has on its disk, and are the first to go.

use crate::app_metrics;
use crate::remotefs::local_disk::{disk_space, DiskSpace, LocalDisk, ICEBERG_FILES_DIR};
use crate::util::metrics;
use bytes::{Bytes, BytesMut};
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use futures::{StreamExt, TryStreamExt};
use iceberg::io::FileRead;
use iceberg::{Error, ErrorKind, Result};
use lru::LruCache;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{File, TryLockError};
use std::future::Future;
use std::io::{ErrorKind as IoErrorKind, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::task::spawn_blocking;
use tokio_util::sync::CancellationToken;

pub const DIRECTORY: &str = ICEBERG_FILES_DIR;
const LOCK: &str = "lock";

/// Files are kept in parts of this size, which start at its multiples.
const PART_SIZE: u64 = 1 << 20;
/// Follows the content of each part.
const CHECKSUM_SIZE: usize = 4;
/// Files that are read at once are kept in one piece up to this size.
const MAX_WHOLE_SIZE: usize = 32 << 20;
/// In place of the number of a part.
const WHOLE: u64 = u64::MAX;
/// Bytes on their way to the disk. More are not kept, so that queries don't wait for a slow disk.
const MAX_PENDING: usize = 64 << 20;
/// Longer ranges are left to object storage to refuse: a damaged file can ask for anything.
const MAX_RANGE: u64 = 1 << 30;
/// Requests for the parts that one read lacks.
const CONCURRENT_REQUESTS: usize = 8;
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60);
/// How often the other files of the node are measured, if there is a limit.
const MEASURE_INTERVAL: Duration = Duration::from_secs(10);
/// Queries over kept files can fill the disk fast when they spill.
const DISK_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// Queries wait this long for the list of kept files after a restart, and only once.
const OPEN_TIMEOUT: Duration = Duration::from_secs(1);
/// How long to wait for another process that uses the directory.
const LOCK_TIMEOUT: Duration = Duration::from_secs(2);
const LOCK_INTERVAL: Duration = Duration::from_millis(20);
/// Files say when they were used with this precision, to not write with every read.
const TOUCH_INTERVAL: Duration = Duration::from_secs(600);

pub type Key = [u8; 32];

pub struct FileCache {
    /// One for each process of the node that can read files at the same time. A process takes the
    /// first one that is free.
    directories: Vec<PathBuf>,
    /// Everything that the node has on its disk.
    local_disk: LocalDisk,
    /// Part of the disk that stays free for partitions and for queries that spill.
    free_percent: u64,
    disk_space: fn(&Path) -> std::io::Result<DiskSpace>,
    /// Bytes of partitions, temporary files and everything else that isn't kept here.
    others_size: AtomicU64,
    /// Directories like these, of other tenants that share the limit.
    other_directories: Mutex<Vec<PathBuf>>,
    /// Empty while the directory can't be used.
    opened: OnceCell<Opened>,
    /// Whether the last attempt to open the directory failed.
    failed: AtomicBool,
    /// Whether opening the directory took longer than `OPEN_TIMEOUT`. It goes on.
    opens_slowly: AtomicBool,
    /// Whether the free space of the disk was unknown the last time.
    disk_failed: AtomicBool,
    /// Whether a part could not be written. Cleared from time to time to try again.
    write_failed: AtomicBool,
    /// Whether at least one part could be kept the last time that room was made.
    has_room: AtomicBool,
    pending: Arc<Semaphore>,
    /// Parts on their way to the disk, so that they can be read before they get there.
    writing: Mutex<HashMap<Key, (u64, Bytes)>>,
}

struct Opened {
    directory: PathBuf,
    /// Tell apart the sizes of the directories of one node.
    tags: Vec<String>,
    entries: Mutex<Entries>,
    /// Locked for as long as the process runs.
    _lock: File,
}

struct Entries {
    by_use: LruCache<Key, Entry>,
    /// Also of parts that are being written.
    size: u64,
}

struct Entry {
    /// Each file has a name of its own, so deleting one can't hit a newer one with the same key.
    id: u64,
    size: u64,
    touched_at: Instant,
}

/// Parts that one read hands over to the disk.
struct Writing {
    cache: Arc<FileCache>,
    /// Comes with its parts in the map, as others can write the same ones.
    id: u64,
    keys: Vec<Key>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Writing {
    fn drop(&mut self) {
        let mut writing = self.cache.writing.lock();
        for key in &self.keys {
            if writing.get(key).is_some_and(|(id, _)| *id == self.id) {
                writing.remove(key);
            }
        }
    }
}

impl Opened {
    fn path(&self, key: &Key, id: u64) -> PathBuf {
        let name = hex::encode(key);
        self.directory
            .join(&name[..2])
            .join(format!("{}-{:016x}", name, id))
    }
}

impl std::fmt::Debug for FileCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileCache").finish_non_exhaustive()
    }
}

impl FileCache {
    /// Nothing is read or written until the first use.
    pub fn new(directories: Vec<PathBuf>, local_disk: LocalDisk, free_percent: u64) -> Self {
        Self {
            directories,
            local_disk,
            free_percent,
            disk_space,
            others_size: AtomicU64::new(0),
            other_directories: Mutex::default(),
            opened: OnceCell::new(),
            failed: AtomicBool::new(false),
            opens_slowly: AtomicBool::new(false),
            disk_failed: AtomicBool::new(false),
            write_failed: AtomicBool::new(false),
            has_room: AtomicBool::new(true),
            pending: Arc::new(Semaphore::new(MAX_PENDING)),
            writing: Mutex::new(HashMap::new()),
        }
    }

    async fn opened(self: &Arc<Self>) -> Option<&Opened> {
        if self.opened.get().is_none() && !self.opens_slowly.load(Ordering::Relaxed) {
            let opening = tokio::time::timeout(OPEN_TIMEOUT, self.open(false));
            if opening.await.is_err() {
                self.opens_slowly.store(true, Ordering::Relaxed);
            }
        }
        self.opened.get()
    }

    /// `retry` is for `maintain`, so that queries don't try again and again.
    async fn open(self: &Arc<Self>, retry: bool) -> Option<&Opened> {
        if self.opened.get().is_none() && (retry || !self.failed.load(Ordering::Relaxed)) {
            let this = self.clone();
            // Goes on if this query is cancelled or stops waiting: the next one couldn't lock the directory again.
            let opening = tokio::spawn(async move {
                let open = || this.clone().try_open(retry);
                // The error is in the log.
                let _ = this.opened.get_or_try_init(open).await;
            });
            if let Err(e) = opening.await {
                log::error!("Can't open the kept Iceberg files: {}", e);
            }
        }
        self.opened.get()
    }

    async fn try_open(self: Arc<Self>, retry: bool) -> std::io::Result<Opened> {
        if !retry && self.failed.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("another query could not open it"));
        }
        let this = self.clone();
        let opened = spawn_blocking(move || this.open_free_directory()).await;
        let opened = opened.unwrap_or_else(|e| Err(std::io::Error::other(e)));
        match &opened {
            Ok(_) => self.failed.store(false, Ordering::Relaxed),
            Err(e) => {
                let level = first_as_warning(&self.failed);
                log::log!(level, "Iceberg files are not kept on the disk: {}", e);
            }
        }
        opened
    }

    /// Whether it makes sense to read whole parts.
    async fn has_room(self: &Arc<Self>) -> bool {
        self.opened().await.is_some()
            && self.has_room.load(Ordering::Relaxed)
            && !self.write_failed.load(Ordering::Relaxed)
            && self.pending.available_permits() >= PART_SIZE as usize
    }

    /// Opens the first directory that no other process uses.
    fn open_free_directory(&self) -> std::io::Result<Opened> {
        let started_at = Instant::now();
        loop {
            for directory in &self.directories {
                if let Some(opened) = self.open_directory(directory)? {
                    return Ok(opened);
                }
            }
            // `maintain_unused` has one only for a moment.
            if self.directories.len() == 1 || started_at.elapsed() > LOCK_TIMEOUT {
                return Err(std::io::Error::other("another process uses the directory"));
            }
            std::thread::sleep(LOCK_INTERVAL);
        }
    }

    /// `None` if another process uses it.
    fn open_directory(&self, directory: &Path) -> std::io::Result<Option<Opened>> {
        std::fs::create_dir_all(directory)?;
        let lock = File::create(directory.join(LOCK))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(e)) => return Err(e),
        }
        self.measure_others()?;
        let name = directory.file_name().unwrap_or_default().to_string_lossy();
        let opened = Opened {
            tags: vec![metrics::format_tag("directory", &name)],
            directory: directory.to_path_buf(),
            entries: Mutex::new(find_entries(directory)?),
            _lock: lock,
        };
        self.make_room(&opened, 0);
        Ok(Some(opened))
    }

    fn is_used(&self) -> bool {
        self.directories.iter().any(|directory| directory.exists())
    }

    /// What is on the disk of this node now. Skipped if nothing needs it.
    fn measure_others(&self) -> std::io::Result<()> {
        if self.local_disk.is_measured() {
            let usage = self.local_disk.usage()?;
            self.others_size.store(usage.size, Ordering::Relaxed);
            let mut others = usage.iceberg_directories;
            others.retain(|directory| directory.parent() != Some(self.local_disk.data_dir()));
            *self.other_directories.lock() = others;
        }
        Ok(())
    }

    /// Bytes that kept files may take in one directory, if they take `size` now.
    fn budget(&self, directory: &Path, size: u64) -> u64 {
        let others = self.others_size.load(Ordering::Relaxed);
        let by_limit = self
            .local_disk
            .max_size()
            .map_or(u64::MAX, |max| max.saturating_sub(others));
        // Others can fill theirs at the same time. Those that no process has used yet take nothing.
        let used = self.directories.iter().filter(|d| d.exists()).count()
            + self.other_directories.lock().len();
        let by_limit = by_limit / used.max(1) as u64;
        let by_disk = match (self.disk_space)(directory) {
            Ok(disk) => {
                self.disk_failed.store(false, Ordering::Relaxed);
                (size + disk.available).saturating_sub(disk.total / 100 * self.free_percent)
            }
            Err(e) => {
                let level = first_as_warning(&self.disk_failed);
                log::log!(level, "Can't tell the free space for Iceberg files: {}", e);
                size
            }
        };
        by_limit.min(by_disk)
    }

    /// Whether the disk has less free space than kept files have to leave.
    fn is_disk_full(&self) -> bool {
        self.directories
            .iter()
            .filter(|d| d.exists())
            .any(|directory| {
                (self.disk_space)(directory)
                    .is_ok_and(|disk| disk.available < disk.total / 100 * self.free_percent)
            })
    }

    /// Counts `new` bytes in, and removes what was not used for the longest time until they fit.
    /// Returns false if they can't.
    fn make_room(&self, opened: &Opened, new: u64) -> bool {
        let mut removed = Vec::new();
        let fits = {
            let mut entries = opened.entries.lock();
            let budget = self.budget(&opened.directory, entries.size);
            let has_room = budget >= PART_SIZE + CHECKSUM_SIZE as u64;
            self.has_room.store(has_room, Ordering::Relaxed);
            // Nothing makes room for what can't fit.
            let wanted = if new <= budget { new } else { 0 };
            while entries.size + wanted > budget {
                let Some((key, entry)) = entries.by_use.pop_lru() else {
                    break;
                };
                entries.size -= entry.size;
                removed.push(opened.path(&key, entry.id));
            }
            // Parts that are being written count, but can't be removed yet.
            let fits = entries.size + new <= budget;
            if fits {
                entries.size += new;
            }
            app_metrics::ICEBERG_FILE_CACHE_SIZE
                .report_with_tags(entries.size as i64, Some(&opened.tags));
            fits
        };
        for path in removed {
            remove_file(&path);
        }
        fits
    }

    /// The content of a part if at least its first `size` bytes are kept.
    fn get(&self, opened: &Opened, key: &Key, size: u64) -> Option<Bytes> {
        let (id, touch) = {
            let mut entries = opened.entries.lock();
            let entry = entries.by_use.get_mut(key)?;
            if entry.size < size + CHECKSUM_SIZE as u64 {
                return None;
            }
            let touch = entry.touched_at.elapsed() > TOUCH_INTERVAL;
            if touch {
                entry.touched_at = Instant::now();
            }
            (entry.id, touch)
        };
        let path = opened.path(key, id);
        match read_part(&path, touch) {
            Ok(content) if content.len() as u64 >= size => return Some(content),
            Ok(_) => log::warn!("Kept Iceberg file {} is cut short", path.display()),
            Err(e) => {
                // It can be removed after the lookup.
                if e.kind() != IoErrorKind::NotFound {
                    log::warn!("Can't read kept Iceberg file {}: {}", path.display(), e);
                }
            }
        }
        let mut entries = opened.entries.lock();
        if entries.by_use.peek(key).is_some_and(|entry| entry.id == id) {
            if let Some(entry) = entries.by_use.pop(key) {
                entries.size -= entry.size;
            }
            remove_file(&path);
        }
        None
    }

    fn put(&self, opened: &Opened, key: Key, content: &[u8]) -> std::io::Result<()> {
        let size = (content.len() + CHECKSUM_SIZE) as u64;
        // Others can read the same part at the same time.
        let is_kept = |entries: &Entries| entries.by_use.peek(&key).is_some_and(|e| e.size >= size);
        if is_kept(&opened.entries.lock()) || !self.make_room(opened, size) {
            return Ok(());
        }
        let id = rand::random();
        let path = opened.path(&key, id);
        let written = write_part(&path, content);
        let mut entries = opened.entries.lock();
        if written.is_err() || is_kept(&entries) {
            entries.size -= size;
            drop(entries);
            remove_file(&path);
            return written;
        }
        let entry = Entry {
            id,
            size,
            touched_at: Instant::now(),
        };
        if let Some(old) = entries.by_use.put(key, entry) {
            entries.size -= old.size;
            drop(entries);
            remove_file(&opened.path(&key, old.id));
        }
        Ok(())
    }

    /// Looks up parts by their keys, each with the size it has to have.
    async fn find(self: &Arc<Self>, parts: Vec<(Key, u64)>) -> Vec<Option<Bytes>> {
        let count = parts.len();
        // Before the disk: parts stay in this map until their write ends.
        let found = self.find_writing(&parts);
        if found.iter().all(|part| part.is_some()) || self.opened().await.is_none() {
            return found;
        }
        let this = self.clone();
        let read = spawn_blocking(move || {
            let opened = this.opened.get();
            let get = |((key, size), found): (_, Option<Bytes>)| {
                found.or_else(|| this.get(opened?, &key, size))
            };
            parts.into_iter().zip(found).map(get).collect()
        });
        read.await.unwrap_or_else(|e| {
            log::error!("Reading kept Iceberg files failed: {}", e);
            vec![None; count]
        })
    }

    fn find_writing(&self, parts: &[(Key, u64)]) -> Vec<Option<Bytes>> {
        let writing = self.writing.lock();
        let get = |(key, size): &(Key, u64)| {
            let (_, content) = writing.get(key)?;
            (content.len() as u64 >= *size).then(|| content.clone())
        };
        parts.iter().map(get).collect()
    }

    /// Whether a part is kept, but maybe not all of it.
    fn has_some_of(&self, key: &Key) -> bool {
        let is_kept = |opened: &Opened| opened.entries.lock().by_use.contains(key);
        self.writing.lock().contains_key(key) || self.opened.get().is_some_and(is_kept)
    }

    /// Writes parts in the background.
    async fn keep(self: &Arc<Self>, parts: Vec<(Key, Bytes)>) {
        if parts.is_empty() || self.opened().await.is_none() {
            return;
        }
        let size = parts
            .iter()
            .map(|(_, content)| content.len())
            .sum::<usize>();
        let permits = size.min(MAX_PENDING) as u32;
        let Ok(permit) = self.pending.clone().try_acquire_many_owned(permits) else {
            return;
        };
        let writing = self.start_writing(&parts, permit);
        let this = self.clone();
        spawn_blocking(move || {
            let _writing = writing;
            let Some(opened) = this.opened.get() else {
                return;
            };
            for (key, content) in parts {
                if let Err(e) = this.put(opened, key, &content) {
                    let level = first_as_warning(&this.write_failed);
                    log::log!(level, "Can't keep a part of an Iceberg file: {}", e);
                    return;
                }
            }
        });
    }

    fn start_writing(
        self: &Arc<Self>,
        parts: &[(Key, Bytes)],
        permit: OwnedSemaphorePermit,
    ) -> Writing {
        let id = rand::random();
        let mut writing = self.writing.lock();
        for (key, content) in parts {
            let longer = |(_, other): &(u64, Bytes)| other.len() >= content.len();
            if !writing.get(key).is_some_and(longer) {
                writing.insert(*key, (id, content.clone()));
            }
        }
        Writing {
            cache: self.clone(),
            id,
            keys: parts.iter().map(|(key, _)| *key).collect(),
            _permit: permit,
        }
    }

    /// Reads a file at once, from the disk if it is there.
    pub async fn read(
        self: &Arc<Self>,
        scope: &Key,
        path: &str,
        read: impl Future<Output = Result<Bytes>>,
    ) -> Result<Bytes> {
        let key = part_key(scope, path, WHOLE);
        if let Some(Some(content)) = self.find(vec![(key, 0)]).await.pop() {
            count_kept(content.len());
            return Ok(content);
        }
        let content = read.await?;
        count_fetched(content.len());
        if content.len() <= MAX_WHOLE_SIZE {
            self.keep(vec![(key, content.clone())]).await;
        }
        Ok(content)
    }

    /// Makes room for everything else that the node has on its disk, and for others that fill it.
    /// Runs until `stop_token` is cancelled.
    pub async fn maintain(self: &Arc<Self>, stop_token: CancellationToken) {
        let mut maintained_at: Option<Instant> = None;
        let mut measured_at: Option<Instant> = None;
        loop {
            let measure = measured_at.is_none_or(|at| at.elapsed() >= MEASURE_INTERVAL);
            if measure {
                measured_at = Some(Instant::now());
            }
            if maintained_at.is_none_or(|at| at.elapsed() >= MAINTENANCE_INTERVAL) {
                maintained_at = Some(Instant::now());
                self.write_failed.store(false, Ordering::Relaxed);
                // Nodes that never read an Iceberg table have no such directory.
                if self.failed.load(Ordering::Relaxed) || self.is_used() {
                    self.open(true).await;
                }
            }
            if self.opened.get().is_some() {
                let this = self.clone();
                let maintained = spawn_blocking(move || {
                    let measured = match measure {
                        true => this.measure_others(),
                        false => Ok(()),
                    };
                    if let Some(opened) = this.opened.get() {
                        this.make_room(opened, 0);
                    }
                    measured
                });
                match maintained.await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => log::error!("Can't measure the files on disk: {}", e),
                    Err(e) => log::error!("Can't make room for partitions: {}", e),
                }
            }
            tokio::select! {
                _ = stop_token.cancelled() => return,
                _ = tokio::time::sleep(DISK_CHECK_INTERVAL) => {}
            }
        }
    }

    /// Does the same in the directories that no process uses now, those of other tenants included.
    /// Those that do can stop at any time, and start again when a query needs them.
    pub async fn maintain_unused(self: &Arc<Self>, stop_token: CancellationToken) {
        let mut maintained_at: Option<Instant> = None;
        // Others fill the disk if it isn't enough to remove kept files.
        let mut frees_enough = true;
        loop {
            let is_time = maintained_at.is_none_or(|at| at.elapsed() >= MAINTENANCE_INTERVAL);
            if is_time {
                maintained_at = Some(Instant::now());
            }
            if is_time || frees_enough {
                let this = self.clone();
                let maintained = spawn_blocking(move || {
                    if !is_time && !this.is_disk_full() {
                        return true;
                    }
                    let others = this.other_directories.lock().clone();
                    let directories = this.directories.iter().chain(&others);
                    for directory in directories.filter(|d| d.exists()) {
                        // Makes room, and closes it again.
                        if let Err(e) = this.open_directory(directory) {
                            log::error!("Can't make room in {}: {}", directory.display(), e);
                        }
                    }
                    !this.is_disk_full()
                });
                match maintained.await {
                    Ok(is_enough) => frees_enough = is_enough,
                    Err(e) => log::error!("Can't make room for partitions: {}", e),
                }
            }
            tokio::select! {
                _ = stop_token.cancelled() => return,
                _ = tokio::time::sleep(DISK_CHECK_INTERVAL) => {}
            }
        }
    }

    /// Removes what was kept before the cache was turned off.
    pub async fn remove(directory: PathBuf) {
        match tokio::fs::remove_dir_all(&directory).await {
            Err(e) if e.kind() != IoErrorKind::NotFound => {
                log::warn!("Can't remove {}: {}", directory.display(), e)
            }
            _ => {}
        }
    }

    #[cfg(test)]
    pub async fn flush(&self) {
        let _ = self.pending.acquire_many(MAX_PENDING as u32).await;
    }

    #[cfg(test)]
    fn size(&self) -> u64 {
        let opened = self.opened.get().unwrap();
        opened.entries.lock().size
    }
}

/// For an error that can repeat until something else changes.
fn first_as_warning(failed: &AtomicBool) -> log::Level {
    match failed.swap(true, Ordering::Relaxed) {
        true => log::Level::Debug,
        false => log::Level::Warn,
    }
}

fn parse_name(name: &str) -> Option<(Key, u64)> {
    let (key, id) = name.split_once('-')?;
    let mut parsed = Key::default();
    hex::decode_to_slice(key, &mut parsed).ok()?;
    Some((parsed, u64::from_str_radix(id, 16).ok()?))
}

/// What an earlier process has kept.
fn find_entries(directory: &Path) -> std::io::Result<Entries> {
    let mut found = Vec::new();
    for group in std::fs::read_dir(directory)? {
        let group = group?;
        if !group.file_type()?.is_dir() {
            continue;
        }
        for file in std::fs::read_dir(group.path())? {
            let file = file?;
            let Some((key, id)) = file.file_name().to_str().and_then(parse_name) else {
                continue;
            };
            let metadata = file.metadata()?;
            let used_at = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            found.push((used_at, key, id, metadata.len(), file.path()));
        }
    }
    found.sort_by_key(|(used_at, ..)| *used_at);
    let mut entries = Entries {
        by_use: LruCache::unbounded(),
        size: 0,
    };
    // The process can have stopped between writing a longer part and removing the shorter one.
    let mut paths = HashMap::new();
    let touched_at = Instant::now();
    for (_, key, id, size, path) in found {
        entries.size += size;
        let entry = Entry {
            id,
            size,
            touched_at,
        };
        if let Some(old) = entries.by_use.put(key, entry) {
            entries.size -= old.size;
        }
        if let Some(old) = paths.insert(key, path) {
            remove_file(&old);
        }
    }
    Ok(entries)
}

fn remove_file(path: &Path) {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != IoErrorKind::NotFound => {
            log::warn!("Can't remove kept Iceberg file {}: {}", path.display(), e)
        }
        _ => {}
    }
}

fn read_part(path: &Path, touch: bool) -> std::io::Result<Bytes> {
    let mut file = File::open(path)?;
    if touch {
        // Tells the next process what was used. Without it, only the order of removal is worse.
        let _ = file.set_modified(SystemTime::now());
    }
    let mut content = Vec::with_capacity(file.metadata()?.len() as usize);
    file.read_to_end(&mut content)?;
    let damaged = || std::io::Error::new(IoErrorKind::InvalidData, "the content is damaged");
    let size = content.len().checked_sub(CHECKSUM_SIZE);
    let mut content = Bytes::from(content);
    let checksum = content.split_off(size.ok_or_else(damaged)?);
    if checksum != crc32fast::hash(&content).to_le_bytes().as_slice() {
        return Err(damaged());
    }
    Ok(content)
}

/// A crash can leave a file without all of its content, which the checksum tells.
fn write_part(path: &Path, content: &[u8]) -> std::io::Result<()> {
    let mut file = match File::create(path) {
        Err(e) if e.kind() == IoErrorKind::NotFound => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            File::create(path)?
        }
        file => file?,
    };
    file.write_all(content)?;
    file.write_all(&crc32fast::hash(content).to_le_bytes())
}

/// `scope` tells apart those who may read different files, or different files of the same name.
fn part_key(scope: &Key, path: &str, part: u64) -> Key {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(path);
    hash.update(part.to_le_bytes());
    hash.finalize().into()
}

/// Opens files in object storage. Called only for what is not on the disk.
#[async_trait::async_trait]
pub trait OpenFile: Send + Sync {
    async fn open(&self, path: &str) -> Result<Box<dyn FileRead>>;

    async fn size(&self, path: &str) -> Result<u64>;
}

/// Reads ranges of a file, from the disk if they are there.
pub struct CachedFile {
    cache: Arc<FileCache>,
    scope: Key,
    path: String,
    source: Box<dyn OpenFile>,
    opened: OnceCell<Box<dyn FileRead>>,
    /// The file is at least as long. Most readers start with its end, so mostly this is its size.
    known_size: AtomicU64,
}

impl CachedFile {
    pub fn new(cache: Arc<FileCache>, scope: Key, path: String, source: Box<dyn OpenFile>) -> Self {
        Self {
            cache,
            scope,
            path,
            source,
            opened: OnceCell::new(),
            known_size: AtomicU64::new(0),
        }
    }

    async fn fetch(&self, range: Range<u64>) -> Result<Bytes> {
        let open = || self.source.open(&self.path);
        let file = self.opened.get_or_try_init(open).await?;
        let size = range.end - range.start;
        let content = file.read(range).await?;
        if content.len() as u64 != size {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "Read {} bytes instead of {} from {}",
                    content.len(),
                    size,
                    self.path
                ),
            ));
        }
        count_fetched(content.len());
        Ok(content)
    }
}

#[async_trait::async_trait]
impl FileRead for CachedFile {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        let is_sane = range.end - range.start <= MAX_RANGE && range.end <= u64::MAX / 2;
        if !is_sane {
            return self.fetch(range).await;
        }
        let has_room = self.cache.has_room().await;
        let known_size = self.known_size.fetch_max(range.end, Ordering::Relaxed);
        let mut known_size = known_size.max(range.end);
        let first = range.start / PART_SIZE;
        let count = ((range.end - 1) / PART_SIZE - first + 1) as usize;
        // From the start of each part to the end of what is needed of it.
        let needed = |i: usize| {
            let start = (first + i as u64) * PART_SIZE;
            start..(start + PART_SIZE).min(range.end)
        };
        let key = |i: usize| part_key(&self.scope, &self.path, first + i as u64);
        let wanted = (0..count).map(|i| (key(i), needed(i).end - needed(i).start));
        let mut parts = self.cache.find(wanted.collect()).await;
        if !has_room && parts.iter().any(|part| part.is_none()) {
            return self.fetch(range).await;
        }

        let slice = |content: &Bytes, i: usize| {
            let part = needed(i);
            let start = range.start.max(part.start) - part.start;
            content.slice(start as usize..(part.end - part.start) as usize)
        };
        let kept = parts.iter().enumerate();
        let kept = kept.filter_map(|(i, part)| Some(slice(part.as_ref()?, i).len()));
        count_kept(kept.sum());

        // Small pieces of one file, such as deletion vectors, are read one by one, each with a new
        // reader. Without the size, each would read the part again up to its own end.
        let last = count - 1;
        let is_open_ended = known_size < needed(last).start + PART_SIZE;
        if is_open_ended && parts[last].is_none() && self.cache.has_some_of(&key(last)) {
            let size = self.source.size(&self.path).await?;
            known_size = known_size.max(size);
            self.known_size.fetch_max(size, Ordering::Relaxed);
        }

        let missing = missing_runs(&parts);
        let fetched = futures::stream::iter(missing)
            .map(|run| async move {
                let start = needed(run.start).start;
                let end = needed(run.end - 1).start + PART_SIZE;
                let content = self.fetch(start..end.min(known_size)).await?;
                Ok::<_, Error>((run, content))
            })
            .buffer_unordered(CONCURRENT_REQUESTS)
            .try_collect::<Vec<_>>()
            .await?;
        let mut new = Vec::new();
        for (run, content) in &fetched {
            for i in run.clone() {
                let start = (i - run.start) * PART_SIZE as usize;
                let end = (start + PART_SIZE as usize).min(content.len());
                let part = content.slice(start..end);
                new.push((key(i), part.clone()));
                parts[i] = Some(part);
            }
        }
        self.cache.keep(new).await;

        // Doesn't copy what came with one request.
        if let [(run, content)] = fetched.as_slice() {
            if run.len() == count {
                let start = first * PART_SIZE;
                return Ok(
                    content.slice((range.start - start) as usize..(range.end - start) as usize)
                );
            }
        }
        let parts = parts.iter().enumerate();
        let mut parts = parts.filter_map(|(i, part)| Some(slice(part.as_ref()?, i)));
        if count == 1 {
            return Ok(parts.next().unwrap_or_default());
        }
        let mut result = BytesMut::with_capacity((range.end - range.start) as usize);
        parts.for_each(|part| result.extend_from_slice(&part));
        Ok(result.freeze())
    }
}

/// Neighbors that are missing, to read each run with one request.
fn missing_runs(parts: &[Option<Bytes>]) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = Vec::new();
    for (i, _) in parts.iter().enumerate().filter(|(_, part)| part.is_none()) {
        match runs.last_mut() {
            Some(run) if run.end == i => run.end += 1,
            _ => runs.push(i..i + 1),
        }
    }
    runs
}

/// Where a scan read its files, for `EXPLAIN ANALYZE`. Scans that don't use the cache show nothing.
#[derive(Clone)]
pub struct ReadMetrics(Arc<ReadCounts>);

struct ReadCounts {
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    kept: OnceLock<Count>,
    fetched: OnceLock<Count>,
}

tokio::task_local! {
    static READ_METRICS: ReadMetrics;
}

impl ReadMetrics {
    pub fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self(Arc::new(ReadCounts {
            metrics: metrics.clone(),
            partition,
            kept: OnceLock::new(),
            fetched: OnceLock::new(),
        }))
    }

    /// Counts what `poll` reads, but not what it leaves to other tasks, such as file footers.
    pub fn count<T>(&self, poll: impl FnOnce() -> T) -> T {
        READ_METRICS.sync_scope(self.clone(), poll)
    }

    /// The same for a future.
    pub async fn count_in<F: Future>(&self, future: F) -> F::Output {
        READ_METRICS.scope(self.clone(), future).await
    }

    fn add(
        &self,
        count: impl Fn(&ReadCounts) -> &OnceLock<Count>,
        name: &'static str,
        bytes: usize,
    ) {
        let new = || MetricBuilder::new(&self.0.metrics).counter(name, self.0.partition);
        count(&self.0).get_or_init(new).add(bytes);
    }
}

fn count_kept(bytes: usize) {
    app_metrics::ICEBERG_FILE_CACHE_READ_BYTES.add(bytes as i64);
    let _ = READ_METRICS.try_with(|m| m.add(|c| &c.kept, "disk_cache_bytes", bytes));
}

fn count_fetched(bytes: usize) {
    app_metrics::ICEBERG_FILE_CACHE_FETCHED_BYTES.add(bytes as i64);
    let _ = READ_METRICS.try_with(|m| m.add(|c| &c.fetched, "storage_bytes", bytes));
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCOPE: Key = [1; 32];
    const MB: u64 = 1 << 20;

    /// A file in object storage that notes which ranges were read.
    #[derive(Clone)]
    struct Remote {
        content: Bytes,
        reads: Arc<Mutex<Vec<Range<u64>>>>,
        /// How often the size was asked for.
        sizes: Arc<AtomicU64>,
    }

    impl Remote {
        fn new(size: u64) -> Self {
            let content = (0..size).map(|i| (i / 7 % 251) as u8).collect::<Vec<_>>();
            Self {
                content: content.into(),
                reads: Default::default(),
                sizes: Default::default(),
            }
        }

        fn open(&self, cache: &Arc<FileCache>, scope: Key, path: &str) -> CachedFile {
            let source = Box::new(self.clone());
            CachedFile::new(cache.clone(), scope, path.to_string(), source)
        }

        fn take_reads(&self) -> Vec<Range<u64>> {
            let mut reads = std::mem::take(&mut *self.reads.lock());
            reads.sort_by_key(|range| range.start);
            reads
        }

        async fn check(&self, file: &CachedFile, range: Range<u64>) {
            let expected = self.content.slice(range.start as usize..range.end as usize);
            assert!(
                file.read(range.clone()).await.unwrap() == expected,
                "{:?}",
                range
            );
            file.cache.flush().await;
        }
    }

    #[async_trait::async_trait]
    impl FileRead for Remote {
        async fn read(&self, range: Range<u64>) -> Result<Bytes> {
            self.reads.lock().push(range.clone());
            // Like object storage, fails past the end.
            assert!(range.end <= self.content.len() as u64, "{:?}", range);
            Ok(self.content.slice(range.start as usize..range.end as usize))
        }
    }

    #[async_trait::async_trait]
    impl OpenFile for Remote {
        async fn open(&self, _path: &str) -> Result<Box<dyn FileRead>> {
            Ok(Box::new(self.clone()))
        }

        async fn size(&self, _path: &str) -> Result<u64> {
            self.sizes.fetch_add(1, Ordering::Relaxed);
            Ok(self.content.len() as u64)
        }
    }

    fn cache(dir: &Path, max_size: Option<u64>) -> Arc<FileCache> {
        let files = dir.join(DIRECTORY);
        Arc::new(FileCache::new(vec![files], LocalDisk::of(dir, max_size), 0))
    }

    fn size_on_disk(cache: &FileCache) -> u64 {
        let groups = std::fs::read_dir(&cache.directories[0]).unwrap();
        let groups = groups.map(|g| g.unwrap().path()).filter(|g| g.is_dir());
        let files = groups.flat_map(|g| std::fs::read_dir(g).unwrap());
        files.map(|f| f.unwrap().metadata().unwrap().len()).sum()
    }

    #[tokio::test]
    async fn ranges_are_read_once() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let size = 5 * MB + 100;
        let remote = Remote::new(size);
        let file = remote.open(&cache, SCOPE, "f");
        remote.check(&file, size - 8..size).await;
        assert_eq!(remote.take_reads(), [5 * MB..size]);
        remote.check(&file, 2 * MB + 5..3 * MB + 5).await;
        assert_eq!(remote.take_reads(), [2 * MB..4 * MB]);
        // Only what is missing, on both sides.
        remote.check(&file, 1..size).await;
        assert_eq!(remote.take_reads(), [0..2 * MB, 4 * MB..5 * MB]);

        let file = remote.open(&cache, SCOPE, "f");
        for range in [
            0..size,
            0..1,
            MB - 1..MB + 1,
            MB..2 * MB,
            size - 1..size,
            7..7,
        ] {
            remote.check(&file, range).await;
        }
        assert!(remote.take_reads().is_empty());
        assert_eq!(cache.size(), size_on_disk(&cache));
        assert_eq!(cache.size(), size + 6 * CHECKSUM_SIZE as u64);
    }

    #[tokio::test]
    async fn queries_do_not_wait_for_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(MB);
        let file = remote.open(&cache, SCOPE, "f");
        // As if that much was being written.
        let pending = cache.pending.acquire_many(MAX_PENDING as u32).await;
        assert_eq!(file.read(0..MB).await.unwrap(), remote.content);
        // The end is known now, but reading up to it would be for nothing.
        assert_eq!(file.read(5..10).await.unwrap(), remote.content[5..10]);
        assert_eq!(remote.take_reads(), [0..MB, 5..10]);
        drop(pending);
        assert_eq!(size_on_disk(&cache), 0);
        remote.check(&file, 0..MB).await;
        assert_eq!(size_on_disk(&cache), MB + CHECKSUM_SIZE as u64);
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn parts_are_found_while_they_are_written() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(MB);
        let file = remote.open(&cache, SCOPE, "f");
        let opened = cache.opened().await.unwrap();
        // The write can't go on without the lock, and neither can lookups on the disk.
        let entries = opened.entries.lock();
        let part = (part_key(&SCOPE, "f", 0), remote.content.clone());
        cache.keep(vec![part]).await;
        assert_eq!(file.read(10..20).await.unwrap(), remote.content[10..20]);
        assert_eq!(remote.take_reads(), []);
        drop(entries);
        cache.flush().await;
        assert!(cache.writing.lock().is_empty());
        remote.check(&file, 0..MB).await;
        assert_eq!(remote.take_reads(), []);
    }

    #[tokio::test]
    async fn the_longest_of_the_parts_being_written_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let start = |size: usize| {
            let permit = cache.pending.clone().try_acquire_owned().unwrap();
            let content = Bytes::from(vec![0; size]);
            cache.start_writing(&[(SCOPE, content)], permit)
        };
        let found = |size: u64| cache.find_writing(&[(SCOPE, size)])[0].is_some();

        let (short, long) = (start(10), start(20));
        assert!(found(20));
        drop(short);
        assert!(found(20));
        drop(long);
        assert!(!found(0));

        let (long, short) = (start(20), start(10));
        assert!(found(20));
        drop(short);
        assert!(found(20));
        drop(long);
        assert!(!found(0));
        assert!(cache.writing.lock().is_empty());
    }

    #[tokio::test]
    async fn queries_do_not_wait_for_a_large_directory() {
        static OPENING: Mutex<()> = Mutex::new(());
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join(DIRECTORY);
        let mut cache = FileCache::new(vec![files], LocalDisk::of(dir.path(), None), 0);
        cache.disk_space = |path| {
            let _opening = OPENING.lock();
            disk_space(path)
        };
        let cache = Arc::new(cache);
        let remote = Remote::new(100);
        let file = remote.open(&cache, SCOPE, "f");
        let (locked, is_locked) = tokio::sync::oneshot::channel();
        let (unlock, unlocked) = std::sync::mpsc::channel::<()>();
        let slow = std::thread::spawn(move || {
            let _opening = OPENING.lock();
            locked.send(()).unwrap();
            unlocked.recv().unwrap();
        });
        is_locked.await.unwrap();
        for _ in 0..2 {
            remote.check(&file, 5..10).await;
            assert_eq!(remote.take_reads(), [5..10]);
        }

        unlock.send(()).unwrap();
        slow.join().unwrap();
        for _ in 0..100 {
            if cache.opened.get().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        remote.check(&file, 5..10).await;
        assert_eq!(remote.take_reads(), [0..10]);
        remote.check(&file, 5..10).await;
        assert_eq!(remote.take_reads(), []);
    }

    #[tokio::test]
    async fn exact_ranges_are_read_while_the_disk_can_not_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(100);
        let kept = remote.open(&cache, SCOPE, "kept");
        remote.check(&kept, 0..100).await;
        remote.take_reads();
        // Another file in place of the directory for this one.
        let blocked = hex::encode(part_key(&SCOPE, "f", 0));
        let blocked = dir.path().join(DIRECTORY).join(&blocked[..2]);
        File::create(&blocked).unwrap();
        let file = remote.open(&cache, SCOPE, "f");
        for expected in [0..10, 5..10, 5..10] {
            remote.check(&file, 5..10).await;
            assert_eq!(remote.take_reads(), [expected]);
            remote.check(&kept, 5..10).await;
            assert_eq!(remote.take_reads(), []);
        }

        std::fs::remove_file(blocked).unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        cache.maintain(stop).await;
        remote.check(&file, 5..10).await;
        assert_eq!(remote.take_reads(), [0..10]);
        remote.check(&file, 5..10).await;
        assert_eq!(remote.take_reads(), []);
    }

    #[tokio::test]
    async fn absurd_ranges_go_to_storage() {
        struct Refusing;

        #[async_trait::async_trait]
        impl FileRead for Refusing {
            async fn read(&self, range: Range<u64>) -> Result<Bytes> {
                Err(Error::new(ErrorKind::Unexpected, format!("{:?}", range)))
            }
        }

        #[async_trait::async_trait]
        impl OpenFile for Refusing {
            async fn open(&self, _path: &str) -> Result<Box<dyn FileRead>> {
                Ok(Box::new(Refusing))
            }

            async fn size(&self, _path: &str) -> Result<u64> {
                unreachable!()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let file = CachedFile::new(cache, SCOPE, "f".to_string(), Box::new(Refusing));
        for range in [0..u64::MAX, 4..1 << 50, u64::MAX - 8..u64::MAX] {
            let message = file.read(range.clone()).await.unwrap_err().to_string();
            assert!(message.contains(&format!("{:?}", range)), "{}", message);
        }
    }

    #[tokio::test]
    async fn parts_grow_when_the_end_was_not_known() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(MB);
        let file = remote.open(&cache, SCOPE, "f");
        remote.check(&file, 0..10).await;
        remote.check(&file, 5..20).await;
        assert_eq!(remote.take_reads(), [0..10, 0..MB]);
        remote.check(&file, 0..MB).await;
        assert!(remote.take_reads().is_empty());
        assert_eq!(size_on_disk(&cache), MB + CHECKSUM_SIZE as u64);
        assert_eq!(cache.size(), size_on_disk(&cache));
    }

    #[tokio::test]
    async fn small_pieces_do_not_read_a_part_again_and_again() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(MB + MB / 2);
        // Like deletion vectors, which are read without the end of their file.
        for start in (4..remote.content.len() as u64 - 1000).step_by(1000) {
            let file = remote.open(&cache, SCOPE, "f");
            remote.check(&file, start..start + 1000).await;
        }
        let read = remote.take_reads();
        let read = read.iter().map(|r| r.end - r.start).sum::<u64>();
        assert!(read < 2 * MB, "{}", read);
        assert_eq!(remote.sizes.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn others_read_for_themselves() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(10);
        for (scope, path) in [(SCOPE, "f"), (SCOPE, "g"), ([2; 32], "f")] {
            remote.check(&remote.open(&cache, scope, path), 0..10).await;
            assert_eq!(remote.take_reads().len(), 1);
        }
        let read = |content: &'static str| async move { Ok(Bytes::from(content)) };
        for expected in ["first", "first"] {
            let content = cache.read(&SCOPE, "f", read(expected)).await.unwrap();
            assert_eq!(content, "first");
            cache.flush().await;
        }
        let kept = cache.read(&SCOPE, "f", read("second")).await.unwrap();
        assert_eq!(kept, "first");
    }

    #[tokio::test]
    async fn least_recently_used_files_make_room() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), Some(3 * MB + 100));
        let remote = Remote::new(MB);
        let read = async |path: &str| {
            remote.check(&remote.open(&cache, SCOPE, path), 0..MB).await;
            !remote.take_reads().is_empty()
        };
        for path in ["a", "b", "c"] {
            assert!(read(path).await);
        }
        assert!(!read("a").await);
        assert!(read("d").await);
        assert!(!read("a").await);
        assert!(read("b").await);
        assert!(cache.size() <= 3 * MB + 100);
        assert_eq!(cache.size(), size_on_disk(&cache));
    }

    #[tokio::test]
    async fn partitions_push_files_out_and_stay() {
        let dir = tempfile::tempdir().unwrap();
        let partition = dir.path().join("1-abc.parquet");
        std::fs::write(&partition, vec![0; MB as usize]).unwrap();
        let cache = cache(dir.path(), Some(3 * MB + 100));
        let remote = Remote::new(MB);
        let read = async |path: &str| {
            remote.check(&remote.open(&cache, SCOPE, path), 0..MB).await;
            !remote.take_reads().is_empty()
        };
        for path in ["a", "b", "c"] {
            read(path).await;
        }
        assert_eq!(cache.size(), 2 * (MB + CHECKSUM_SIZE as u64));

        let maintain = || async {
            let stop = CancellationToken::new();
            stop.cancel();
            cache.maintain(stop).await;
        };
        let chunk = dir.path().join("2-abc.chunk.parquet");
        std::fs::write(&chunk, vec![0; MB as usize]).unwrap();
        maintain().await;
        assert_eq!(size_on_disk(&cache), MB + CHECKSUM_SIZE as u64);
        assert!(!read("c").await);

        // More than the limit, and nothing is left for other files.
        std::fs::write(&chunk, vec![0; 5 * MB as usize]).unwrap();
        maintain().await;
        assert!(read("c").await);
        assert_eq!((cache.size(), size_on_disk(&cache)), (0, 0));
        assert!(partition.exists() && chunk.exists());

        // Temporary files of queries count too.
        std::fs::remove_file(&chunk).unwrap();
        maintain().await;
        assert!(read("c").await && !read("c").await);
        let spilled = dir.path().join("iceberg-spill/cubestore-iceberg-1");
        std::fs::create_dir_all(&spilled).unwrap();
        std::fs::write(spilled.join("1"), vec![0; 2 * MB as usize]).unwrap();
        maintain().await;
        assert_eq!(size_on_disk(&cache), 0);
    }

    #[tokio::test]
    async fn parts_being_written_take_space() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), Some(5 * MB));
        let opened = cache.opened().await.unwrap();
        for fits in [true, true, false] {
            assert_eq!(cache.make_room(opened, 2 * MB), fits);
        }
        assert_eq!(cache.size(), 4 * MB);
    }

    #[tokio::test]
    async fn a_part_of_the_disk_stays_free() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(MB);
        let open = |free_percent| {
            let files = dir.path().join(DIRECTORY);
            let disk = LocalDisk::of(dir.path(), None);
            Arc::new(FileCache::new(vec![files], disk, free_percent))
        };
        let first = open(0);
        remote.check(&remote.open(&first, SCOPE, "a"), 0..MB).await;
        assert_eq!(size_on_disk(&first), MB + CHECKSUM_SIZE as u64);
        while Arc::strong_count(&first) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(first);

        // The whole disk has to be free.
        let second = open(100);
        for path in ["a", "b"] {
            remote
                .check(&remote.open(&second, SCOPE, path), 0..MB)
                .await;
            assert_eq!((second.size(), size_on_disk(&second)), (0, 0));
        }
        // Nothing can be kept, so nothing more than needed is read.
        remote.take_reads();
        remote.check(&remote.open(&second, SCOPE, "c"), 5..10).await;
        assert_eq!(remote.take_reads(), [5..10]);
    }

    #[tokio::test]
    async fn files_make_room_when_the_disk_fills_up() {
        static AVAILABLE: AtomicU64 = AtomicU64::new(100 * MB);
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join(DIRECTORY);
        let mut cache = FileCache::new(vec![files], LocalDisk::of(dir.path(), None), 10);
        cache.disk_space = |_| {
            Ok(DiskSpace {
                total: 100 * MB,
                available: AVAILABLE.load(Ordering::Relaxed),
            })
        };
        let cache = Arc::new(cache);
        let remote = Remote::new(MB);
        for path in ["a", "b", "c"] {
            remote.check(&remote.open(&cache, SCOPE, path), 0..MB).await;
        }
        let stop = CancellationToken::new();
        let maintaining = tokio::spawn({
            let (cache, stop) = (cache.clone(), stop.clone());
            async move { cache.maintain(stop).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(cache.size(), 3 * (MB + CHECKSUM_SIZE as u64));

        // Nothing reads or keeps files now, and partitions are not measured for a minute.
        AVAILABLE.store(9 * MB, Ordering::Relaxed);
        for _ in 0..100 {
            if cache.size() < 3 * MB {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(cache.size() < 3 * MB);
        stop.cancel();
        maintaining.await.unwrap();
    }

    #[tokio::test]
    async fn a_directory_in_use_is_opened_later() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(DIRECTORY)).unwrap();
        let lock = File::create(dir.path().join(DIRECTORY).join(LOCK)).unwrap();
        lock.lock().unwrap();
        let cache = cache(dir.path(), None);
        let remote = Remote::new(100);
        let file = remote.open(&cache, SCOPE, "f");
        let maintain = || async {
            let stop = CancellationToken::new();
            stop.cancel();
            cache.maintain(stop).await;
        };
        for _ in 0..2 {
            remote.check(&file, 5..10).await;
            assert_eq!(remote.take_reads(), [5..10]);
            maintain().await;
        }

        drop(lock);
        maintain().await;
        remote.check(&file, 5..10).await;
        assert_eq!(remote.take_reads(), [0..10]);
        remote.check(&file, 5..10).await;
        assert!(remote.take_reads().is_empty());
    }

    #[tokio::test]
    async fn files_are_kept_over_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(MB);
        let first = cache(dir.path(), None);
        for path in ["a", "b", "c"] {
            remote.check(&remote.open(&first, SCOPE, path), 0..MB).await;
        }
        remote.take_reads();
        // Another process can't use them at the same time, but it can read.
        let second = cache(dir.path(), None);
        remote.check(&remote.open(&second, SCOPE, "a"), 0..MB).await;
        assert_eq!(remote.take_reads().len(), 1);
        let opened = first.opened.get().unwrap();
        let path = |path: &str| {
            let key = part_key(&SCOPE, path, 0);
            let id = opened.entries.lock().by_use.peek(&key).unwrap().id;
            opened.path(&key, id)
        };
        let (a, b, c) = (path("a"), path("b"), path("c"));
        let old = SystemTime::now() - Duration::from_secs(1000);
        for (file, used_at) in [(&c, old), (&a, old + Duration::from_secs(1))] {
            let file = File::options().write(true).open(file).unwrap();
            file.set_modified(used_at).unwrap();
        }
        // What a crash can do.
        let mut damaged = std::fs::read(&b).unwrap();
        damaged[1000..2000].fill(0);
        std::fs::write(&b, damaged).unwrap();
        // The threads that wrote let go of it a moment after the last file is there.
        while Arc::strong_count(&first) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(first);

        let next = cache(dir.path(), Some(2 * MB + 100));
        for (path, is_read) in [
            ("a", false),
            ("b", true),
            ("a", false),
            ("b", false),
            ("c", true),
        ] {
            remote.check(&remote.open(&next, SCOPE, path), 0..MB).await;
            assert_eq!(!remote.take_reads().is_empty(), is_read, "{}", path);
        }
        assert_eq!(next.size(), size_on_disk(&next));
    }

    #[tokio::test]
    async fn processes_have_directories_of_their_own() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(MB);
        let names = [DIRECTORY, "iceberg-files-2"];
        let cache = || {
            let files = names.map(|name| dir.path().join(name)).to_vec();
            let disk = LocalDisk::of(dir.path(), Some(4 * MB + 1000));
            Arc::new(FileCache::new(files, disk, 0))
        };
        let (first, second) = (cache(), cache());
        // The first has all of the space until another process needs some.
        for (cache, parts) in [(&first, 3), (&second, 2)] {
            for path in ["a", "b", "c"] {
                remote.check(&remote.open(cache, SCOPE, path), 0..MB).await;
            }
            assert_eq!(cache.size(), parts * (MB + CHECKSUM_SIZE as u64));
        }
        first.make_room(first.opened.get().unwrap(), 0);
        assert_eq!(first.size(), 2 * (MB + CHECKSUM_SIZE as u64));
        assert_eq!(remote.take_reads().len(), 6);
        while Arc::strong_count(&first) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(first);

        // Room is made in the one that is free too.
        std::fs::write(dir.path().join("1.parquet"), vec![0; 3 * MB as usize]).unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        cache().maintain_unused(stop).await;
        let size = |name| {
            let opened = find_entries(&dir.path().join(name)).unwrap();
            opened.size
        };
        assert_eq!(size(names[0]), 0);
        assert_eq!(size(names[1]), 2 * (MB + CHECKSUM_SIZE as u64));

        let next = cache();
        remote.check(&remote.open(&next, SCOPE, "a"), 0..MB).await;
        assert_eq!(
            next.opened.get().unwrap().directory,
            dir.path().join(names[0])
        );
    }

    #[tokio::test]
    async fn readers_at_the_same_time_agree() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), Some(5 * MB));
        let remote = Remote::new(4 * MB + 10);
        let readers = (0..200u64).map(|i| {
            let (cache, remote) = (cache.clone(), remote.clone());
            tokio::spawn(async move {
                let path = ["a", "b", "c"][i as usize % 3];
                let file = remote.open(&cache, SCOPE, path);
                let start = i * 7919 * 131 % (3 * MB);
                let range = start..start + i * 5003 % MB + 1;
                let content = file.read(range.clone()).await.unwrap();
                assert!(content == remote.content[range.start as usize..range.end as usize]);
            })
        });
        for reader in futures::future::join_all(readers).await {
            reader.unwrap();
        }
        cache.flush().await;
        assert!(cache.size() <= 5 * MB);
        assert_eq!(cache.size(), size_on_disk(&cache));
    }
}
