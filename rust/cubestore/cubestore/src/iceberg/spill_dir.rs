use crate::CubeError;
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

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

#[cfg(test)]
mod tests {
    use super::*;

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
