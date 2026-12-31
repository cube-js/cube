use crate::app_metrics;
use crate::telemetry::process::slot_tag;
use crate::CubeError;
use datafusion::execution::disk_manager::DiskManager;
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const REPORT_INTERVAL: Duration = Duration::from_secs(5);

/// A directory for the spill files of this process. Others can use the same parent directory.
pub struct SpillDir {
    pub path: PathBuf,
    /// Locked for as long as the process runs.
    _lock: File,
}

impl SpillDir {
    const PREFIX: &str = "cubestore-iceberg-";
    const LOCK: &str = "lock";

    pub fn create(parent: &Path) -> Result<Self, CubeError> {
        std::fs::create_dir_all(parent)?;
        if let Err(e) = Self::remove_abandoned(parent) {
            log::warn!("Can't clear {}: {}", parent.display(), e);
        }
        loop {
            let path = parent.join(format!("{}{}", Self::PREFIX, uuid::Uuid::new_v4()));
            let lock_path = path.with_extension(Self::LOCK);
            let lock = File::create(&lock_path)?;
            match lock.try_lock() {
                // Another process took it for abandoned before it was locked.
                Ok(()) if !lock_path.exists() => continue,
                Err(TryLockError::WouldBlock) => continue,
                Ok(()) => {}
                Err(e) => log::warn!("{} will stay after a crash: {}", path.display(), e),
            }
            std::fs::create_dir(&path)?;
            return Ok(Self { path, _lock: lock });
        }
    }

    /// Removes what processes that crashed or stopped left there.
    fn remove_abandoned(parent: &Path) -> std::io::Result<()> {
        for entry in std::fs::read_dir(parent)? {
            let lock = entry?.path();
            let name = lock.file_name().unwrap_or_default().to_string_lossy();
            let is_lock = lock.extension().is_some_and(|e| e == Self::LOCK);
            if !is_lock || !name.starts_with(Self::PREFIX) {
                continue;
            }
            // Another process that starts now may remove it first.
            let Ok(file) = File::open(&lock) else {
                continue;
            };
            if file.try_lock().is_err() {
                continue;
            }
            match std::fs::remove_dir_all(lock.with_extension("")) {
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            // Still locked, so that its owner can't take it for its own.
            std::fs::remove_file(&lock)?;
            drop(file);
        }
        Ok(())
    }
}

/// Reports how much the queries of this process keep on disk, until it is dropped.
pub async fn report_usage(disk: Arc<DiskManager>) {
    let tags = vec![slot_tag()];
    let mut interval = tokio::time::interval(REPORT_INTERVAL);
    loop {
        interval.tick().await;
        app_metrics::ICEBERG_SPILL_SIZE
            .report_with_tags(disk.used_disk_space() as i64, Some(&tags));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::metrics::test_capture;

    #[tokio::test(start_paused = true)]
    async fn usage_is_reported_until_files_are_gone() {
        const NAME: &str = "cs.iceberg.spill.size";
        // Not a size that another test would report.
        const SIZE: usize = 12_347;
        let disk = Arc::new(DiskManager::builder().build().unwrap());
        test_capture::watch(NAME);
        let reported = |size: i64| {
            let samples = test_capture::samples(NAME);
            samples.iter().filter(|(value, _)| *value == size).count()
        };
        let task = tokio::spawn(report_usage(disk.clone()));

        let file = disk.create_tmp_file("a test").unwrap();
        let mut writer = file.open_writer().unwrap();
        writer.write_all(&[0; SIZE]).unwrap();
        writer.finish().unwrap();
        tokio::time::sleep(REPORT_INTERVAL * 2).await;
        assert!(reported(SIZE as i64) > 0);

        let zeros = reported(0);
        drop(writer);
        drop(file);
        tokio::time::sleep(REPORT_INTERVAL).await;
        let before = reported(SIZE as i64);
        tokio::time::sleep(REPORT_INTERVAL * 3).await;
        assert_eq!(reported(SIZE as i64), before);
        assert!(reported(0) > zeros);
        task.abort();
    }

    #[test]
    fn processes_can_start_together() {
        let parent = tempfile::tempdir().unwrap();
        let start = || {
            let dirs = (0..50).map(|_| SpillDir::create(parent.path()).unwrap());
            dirs.collect::<Vec<_>>()
        };
        std::thread::scope(|scope| {
            let started = [(); 4].map(|_| scope.spawn(start));
            for dir in started.map(|dirs| dirs.join().unwrap()).iter().flatten() {
                assert!(dir.path.exists());
                assert!(dir.path.with_extension(SpillDir::LOCK).exists());
            }
        });
    }

    #[test]
    fn only_abandoned_directories_are_removed() {
        let parent = tempfile::tempdir().unwrap();
        let other = parent.path().join("cubestore-iceberg-notes");
        std::fs::create_dir(&other).unwrap();

        let running = SpillDir::create(parent.path()).unwrap();
        let crashed = SpillDir::create(parent.path()).unwrap();
        for dir in [&running, &crashed] {
            std::fs::write(dir.path.join("spilled"), "rows").unwrap();
        }
        let crashed_path = crashed.path.clone();
        drop(crashed);

        let next = SpillDir::create(parent.path()).unwrap();
        assert!(running.path.join("spilled").exists());
        assert!(!crashed_path.exists());
        assert!(next.path.exists());
        assert!(other.exists());
        // Two directories with their locks, and the one that isn't from here.
        assert_eq!(std::fs::read_dir(parent.path()).unwrap().count(), 5);
    }
}
