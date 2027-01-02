use crate::config::ConfigObj;
use crate::metastore::MetaStore;
use crate::remotefs::local_disk::LocalDisk;
use crate::remotefs::{RemoteFs, ICEBERG_TABLES_DIR};
use crate::{app_metrics, CubeError};
use chrono::Utc;
use datafusion::cube_ext;
use futures::StreamExt;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

/// Files of spilling queries and downloads can fill a disk fast.
const MAKE_ROOM_INTERVAL: Duration = Duration::from_secs(10);

pub struct RemoteFsCleanup {
    config: Arc<dyn ConfigObj>,
    remote_fs: Arc<dyn RemoteFs>,
    metastore: Arc<dyn MetaStore>,
    stopped_token: CancellationToken,
}

crate::di_service!(RemoteFsCleanup, []);

impl RemoteFsCleanup {
    pub fn new(
        config: Arc<dyn ConfigObj>,
        remote_fs: Arc<dyn RemoteFs>,
        metastore: Arc<dyn MetaStore>,
    ) -> Self {
        Self {
            config,
            remote_fs,
            metastore,
            stopped_token: CancellationToken::new(),
        }
    }

    pub async fn wait_local_cleanup_loop(&self) {
        tokio::join!(self.cleanup_local_files_loop(), self.make_room_loop());
    }

    /// Removes local copies that no query has used for long when they take too much space.
    async fn make_room_loop(&self) {
        if !self.config.evicts_local_files() {
            return;
        }
        let disk = Arc::new(LocalDisk::new(self.config.as_ref()));
        // Each problem is in the log once, until it is over.
        let (mut was_full, mut failed) = (false, false);
        loop {
            tokio::select! {
                () = tokio::time::sleep(MAKE_ROOM_INTERVAL) => {},
                _ = self.stopped_token.cancelled() => return,
            }
            let to_move = disk.clone();
            let removed = cube_ext::spawn_blocking(move || to_move.make_room()).await;
            match removed.unwrap_or_else(|e| Err(std::io::Error::other(e))) {
                Ok(removed) => {
                    if removed.files > 0 {
                        log::info!(
                            "Removed {} local copies ({} bytes) to make room",
                            removed.files,
                            removed.size
                        );
                    }
                    if removed.is_full && !was_full {
                        log::warn!(
                            "The local disk has too little room, and the files that are left are in use or can't be removed"
                        );
                    }
                    (was_full, failed) = (removed.is_full, false);
                }
                Err(e) => {
                    let level = if failed {
                        log::Level::Debug
                    } else {
                        log::Level::Error
                    };
                    log::log!(level, "Can't make room for local files: {}", e);
                    failed = true;
                }
            }
        }
    }

    #[allow(dead_code)]
    pub async fn wait_remote_fs_cleanup_loop(&self, stat_tags: Vec<String>) {
        self.cleanup_remotefs_loop(stat_tags).await;
    }

    pub fn stop(&self) {
        self.stopped_token.cancel()
    }

    async fn cleanup_remotefs_loop(&self, stat_tags: Vec<String>) -> () {
        let token = self.stopped_token.child_token();
        let cleanup_interval =
            Duration::from_secs(self.config.remote_files_cleanup_interval_secs());
        let cleanup_files_delay = self.config.remote_files_cleanup_delay_secs() as i64;
        let remote_fs = self.remote_fs.clone();
        let mut files_to_remove: HashSet<String> = HashSet::new();
        let cleanup_enabled = self.config.enable_remove_orphaned_remote_files();
        let batch_size = self.config.remote_files_cleanup_batch_size();
        let delete_concurrency = self.config.remote_files_cleanup_delete_concurrency().max(1);
        loop {
            // Do the cleanup every now and then.
            tokio::select! {
                () = tokio::time::sleep(cleanup_interval) => {},
                _ = token.cancelled() => {
                    return;
                }
            }
            //We delete files on the next iteration after building the file list in order to give time for requests that may use these files to complete
            if cleanup_enabled && !files_to_remove.is_empty() {
                log::debug!("Cleaning up {} files in remote fs", files_to_remove.len());
                log::trace!("The files being removed are {:?}", files_to_remove);
                //Double check that files don't exists in metastore
                let files_from_metastore = match self.metastore.get_all_filenames().await {
                    Err(e) => {
                        log::error!("could not get the list of files from metastore: {}", e);
                        continue;
                    }
                    Ok(f) => f,
                };

                // Only keep the files we want to remove in `local_files`.
                for f in files_from_metastore {
                    files_to_remove.remove(&f);
                }
            }
            if cleanup_enabled && !files_to_remove.is_empty() {
                let delete_fs = &remote_fs;
                let removed = futures::stream::iter(files_to_remove.iter().cloned())
                    .map(move |f| async move {
                        match delete_fs.delete_file(f.clone()).await {
                            Ok(()) => 1,
                            Err(e) => {
                                log::error!("Error while deleting {} in remote fs: {}", f, e);
                                0
                            }
                        }
                    })
                    .buffer_unordered(delete_concurrency)
                    .take_until(token.cancelled())
                    .fold(0i64, |acc, n| async move { acc + n })
                    .await;
                log::info!(
                    "Removed {} of {} orphaned files from remote fs",
                    removed,
                    files_to_remove.len()
                );
                app_metrics::REMOTE_FS_FILES_REMOVED.add_with_tags(removed, Some(&stat_tags));
                if token.is_cancelled() {
                    return;
                }
            }

            files_to_remove.clear();

            let res_remote_files = remote_fs.list_with_metadata("".to_string()).await;
            let remote_files = match res_remote_files {
                Err(e) => {
                    log::error!("could not get the list of remote files: {}", e);
                    continue;
                }
                Ok(f) => f,
            };

            let files_from_metastore = match self.metastore.get_all_filenames().await {
                Err(e) => {
                    log::error!("could not get the list of files from metastore: {}", e);
                    continue;
                }
                Ok(f) => f.into_iter().collect::<HashSet<_>>(),
            };

            let mut files_to_remove_size = 0;
            let mut files_to_remove_count = 0;

            for f in remote_files {
                let file_name = f.remote_path();
                if !file_name.ends_with(".parquet") {
                    continue;
                }
                // The metastore doesn't list the files of Iceberg tables.
                if Path::new(file_name).starts_with(ICEBERG_TABLES_DIR) {
                    continue;
                }
                if files_from_metastore.get(file_name).is_some() {
                    continue;
                }
                if Utc::now()
                    .signed_duration_since(f.updated().clone())
                    .num_seconds()
                    < cleanup_files_delay
                {
                    continue;
                }
                files_to_remove_size += f.file_size;
                files_to_remove_count += 1;
                if (files_to_remove.len() as u64) < batch_size {
                    files_to_remove.insert(file_name.to_string());
                }
            }
            app_metrics::REMOTE_FS_FILES_TO_REMOVE
                .report_with_tags(files_to_remove_count as i64, Some(&stat_tags));

            app_metrics::REMOTE_FS_FILES_SIZE_TO_REMOVE
                .report_with_tags(files_to_remove_size as i64, Some(&stat_tags));
        }
    }

    async fn cleanup_local_files_loop(&self) {
        let token = self.stopped_token.child_token();
        let remote_fs = self.remote_fs.clone();
        let local_dir = remote_fs.local_path().await.unwrap();
        let cleanup_interval = Duration::from_secs(self.config.local_files_cleanup_interval_secs());
        let cleanup_local_files_delay =
            Duration::from_secs(self.config.local_files_cleanup_delay_secs());

        let mut files_to_remove: HashSet<String> = HashSet::new();
        loop {
            // Do the cleanup every now and then.
            tokio::select! {
                () = tokio::time::sleep(cleanup_interval) => {},
                _ = token.cancelled() => {
                    return;
                }
            }

            //We delete files on the next iteration after building the file list in order to give time for requests that may use these files to complete
            if !files_to_remove.is_empty() {
                log::debug!(
                    "Cleaning up {} files that were removed remotely",
                    files_to_remove.len()
                );
                log::trace!("The files being removed are {:?}", files_to_remove);
                //Double check that files don't exists in metastore
                let files_from_metastore = match self.metastore.get_all_filenames().await {
                    Err(e) => {
                        log::error!("could not get the list of files from metastore: {}", e);
                        continue;
                    }
                    Ok(f) => f,
                };

                // Only keep the files we want to remove in `local_files`.
                for f in files_from_metastore {
                    files_to_remove.remove(&f);
                }

                let local_dir_copy = local_dir.clone();
                let mut files_to_remove_to_move = HashSet::new();
                std::mem::swap(&mut files_to_remove, &mut files_to_remove_to_move);
                cube_ext::spawn_blocking(move || {
                    for f in files_to_remove_to_move {
                        let _ = std::fs::remove_file(Path::new(&local_dir_copy).join(f));
                    }
                })
                .await
                .unwrap();
            }
            files_to_remove.clear();

            let local_dir_copy = local_dir.clone();
            let res_local_files =
                cube_ext::spawn_blocking(move || -> Result<HashSet<String>, std::io::Error> {
                    let mut local_files = HashSet::new();
                    for res_entry in Path::new(&local_dir_copy).read_dir()? {
                        let entry = match res_entry {
                            Err(_) => continue, // ignore errors, might come from concurrent fs ops.
                            Ok(e) => e,
                        };

                        let ft = match entry.file_type() {
                            Err(_) => continue,
                            Ok(ft) => ft,
                        };
                        if !ft.is_file() {
                            continue;
                        }

                        let file_name = match entry.file_name().into_string() {
                            Err(_) => {
                                log::error!("could not convert file name {:?}", entry.file_name());
                                continue;
                            }
                            Ok(name) => name,
                        };

                        if !file_name.ends_with(".parquet") {
                            continue;
                        }

                        let should_deleted = if let Ok(metadata) = entry.metadata() {
                            match metadata.created() {
                                Ok(created) => {
                                    if created
                                        .elapsed()
                                        .map_or(true, |e| e < cleanup_local_files_delay)
                                    {
                                        false
                                    } else {
                                        true
                                    }
                                }
                                Err(e) => {
                                    log::error!(
                                        "error while getting created time for file {:?}:{}",
                                        entry.file_name(),
                                        e
                                    );
                                    false
                                }
                            }
                        } else {
                            false
                        };
                        if !should_deleted {
                            continue;
                        }

                        local_files.insert(file_name);
                    }
                    Ok(local_files)
                })
                .await
                .unwrap();

            let mut local_files = match res_local_files {
                Err(e) => {
                    log::error!("error while trying to list local files: {}", e);
                    continue;
                }
                Ok(f) => f,
            };

            if local_files.is_empty() {
                continue;
            }

            let files_from_metastore = match self.metastore.get_all_filenames().await {
                Err(e) => {
                    log::error!("could not get the list of files from metastore: {}", e);
                    continue;
                }
                Ok(f) => f,
            };

            // Only keep the files we want to remove in `local_files`.
            for f in files_from_metastore {
                local_files.remove(&f);
            }

            if !local_files.is_empty() {
                files_to_remove = local_files;
            }
        }
    }
}
#[cfg(test)]
mod test {
    use super::*;
    use crate::config::Config;
    use crate::remotefs::RemoteFile;
    use async_trait::async_trait;
    use futures_timer::Delay;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn is_root_partition(name: &str) -> bool {
        name.starts_with("1-") && !name.ends_with(".chunk.parquet")
    }

    fn remove_root_paritition(names: Vec<String>) -> Vec<String> {
        names
            .into_iter()
            .filter(|name| !is_root_partition(name))
            .collect::<Vec<_>>()
    }

    fn plant_remote_file(remote_dir: &Path, name: &str) -> std::path::PathBuf {
        let path = remote_dir.join(name);
        std::fs::write(&path, b"orphan").unwrap();
        path
    }

    #[tokio::test]
    async fn local_copies_make_room_and_come_back() {
        Config::test("local_copies_make_room")
            .update_config(|mut c| {
                c.local_files_eviction = true;
                // Less than each build stores, which makes no build fail.
                c.max_disk_space_per_worker = 100;
                c.select_workers = Vec::new();
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let run = async |query: &str| {
                    let result = service.exec_query(query).await.unwrap();
                    result.collect().await.unwrap().get_rows().clone()
                };
                run("CREATE SCHEMA s").await;
                run("CREATE TABLE s.t (a int)").await;
                for i in 0..3 {
                    run(&format!("INSERT INTO s.t (a) VALUES ({})", i)).await;
                }
                // Another text each time, or the result comes from the cache.
                let sum =
                    async |limit| run(&format!("SELECT sum(a) FROM s.t WHERE a < {}", limit)).await;
                let expected = sum(10).await;

                let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
                let local_dir = remote_fs.local_path().await.unwrap();
                let copies = || {
                    let files = std::fs::read_dir(&local_dir).unwrap();
                    let files = files.map(|f| f.unwrap().path());
                    files
                        .filter(|f| f.extension().is_some_and(|e| e == "parquet"))
                        .collect::<Vec<_>>()
                };
                let config = services.injector.get_service_typed::<dyn ConfigObj>().await;
                let disk = LocalDisk::new(config.as_ref());
                let count = copies().len();
                assert!(count > 0);
                // All were used just now.
                assert!(disk.make_room().unwrap().is_full);
                assert_eq!(copies().len(), count);

                let make_old = || {
                    let used_at = std::time::SystemTime::now() - Duration::from_secs(10_000);
                    for path in copies() {
                        let file = std::fs::File::options().write(true).open(path).unwrap();
                        file.set_modified(used_at).unwrap();
                    }
                };
                // A query notes the use, so its files stay.
                make_old();
                assert_eq!(sum(11).await, expected);
                let used = copies()
                    .iter()
                    .filter(|f| {
                        let used_at = f.metadata().unwrap().modified().unwrap();
                        used_at.elapsed().unwrap() < Duration::from_secs(1000)
                    })
                    .count();
                assert!(used > 0);
                disk.make_room().unwrap();
                assert_eq!(copies().len(), used);

                make_old();
                disk.make_room().unwrap();
                assert!(copies().is_empty());
                assert_eq!(sum(12).await, expected);
                assert!(!copies().is_empty());
                Ok(())
            })
            .await;
    }

    async fn remote_cleanup_test(name: &str, enabled: bool) {
        let name = name.to_string();
        Config::test(&name)
            .update_config(|mut c| {
                c.enable_remove_orphaned_remote_files = enabled;
                c.remote_files_cleanup_interval_secs = 1;
                c.remote_files_cleanup_delay_secs = 0;
                c.remote_files_cleanup_delete_concurrency = 4;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let meta_store = services.meta_store;
                let remote_dir =
                    Config::test_remote_dir_path(&std::env::current_dir().unwrap(), &name);
                for q in [
                    "CREATE SCHEMA test",
                    "CREATE TABLE test.tst (a int, b int)",
                    "INSERT INTO test.tst (a, b) VALUES (10, 10), (20, 20)",
                ] {
                    service
                        .exec_query(q)
                        .await
                        .unwrap()
                        .collect()
                        .await
                        .unwrap();
                }
                // A just-created partition is referenced before it is ever uploaded.
                let referenced = meta_store
                    .get_all_filenames()
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|f| remote_dir.join(f))
                    .filter(|p| p.exists())
                    .collect::<Vec<_>>();
                assert!(!referenced.is_empty());

                let orphans = (0..10)
                    .map(|i| {
                        plant_remote_file(&remote_dir, &format!("{}-orphan.parquet", 900000 + i))
                    })
                    .collect::<Vec<_>>();
                let not_parquet = plant_remote_file(&remote_dir, "orphan.txt");
                let iceberg_dir = remote_dir.join(ICEBERG_TABLES_DIR).join("sales/data");
                std::fs::create_dir_all(&iceberg_dir).unwrap();
                let iceberg = plant_remote_file(&iceberg_dir, "1.parquet");

                let cleanup = services
                    .injector
                    .get_service_typed::<RemoteFsCleanup>()
                    .await;
                let cleanup_to_move = cleanup.clone();
                let handle = cube_ext::spawn(async move {
                    cleanup_to_move.wait_remote_fs_cleanup_loop(vec![]).await
                });

                // Two passes: one lists the orphans, the next deletes them.
                let deadline = std::time::Instant::now() + Duration::from_secs(20);
                while enabled
                    && orphans.iter().any(|o| o.exists())
                    && std::time::Instant::now() < deadline
                {
                    Delay::new(Duration::from_millis(200)).await;
                }
                if !enabled {
                    Delay::new(Duration::from_millis(3500)).await;
                }
                cleanup.stop();
                handle.await.unwrap();

                for o in orphans.iter() {
                    assert_eq!(o.exists(), !enabled, "{:?}", o);
                }
                assert!(not_parquet.exists());
                assert!(iceberg.exists());
                for f in referenced.iter() {
                    assert!(f.exists(), "referenced {:?} was deleted", f);
                }
                let rows = service
                    .exec_query("SELECT count(*) FROM test.tst")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                assert_eq!(rows.get_rows().len(), 1);
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn remote_cleanup_deletes_orphans_only() {
        remote_cleanup_test("remote_cleanup_deletes_orphans_only", true).await;
    }

    #[tokio::test]
    async fn remote_cleanup_disabled_deletes_nothing() {
        remote_cleanup_test("remote_cleanup_disabled_deletes_nothing", false).await;
    }

    const SLOW_FS_FILES: usize = 64;

    #[derive(Debug, Default)]
    struct SlowDeleteFs {
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        deleted: AtomicUsize,
    }

    crate::di_service!(SlowDeleteFs, [RemoteFs]);

    #[async_trait]
    impl RemoteFs for SlowDeleteFs {
        async fn temp_upload_path(&self, _remote_path: String) -> Result<String, CubeError> {
            unimplemented!()
        }

        async fn uploads_dir(&self) -> Result<String, CubeError> {
            unimplemented!()
        }

        async fn check_upload_file(
            &self,
            _remote_path: String,
            _expected_size: u64,
        ) -> Result<(), CubeError> {
            unimplemented!()
        }

        async fn upload_file(
            &self,
            _temp_upload_path: String,
            _remote_path: String,
        ) -> Result<u64, CubeError> {
            unimplemented!()
        }

        async fn download_file(
            &self,
            _remote_path: String,
            _expected_file_size: Option<u64>,
        ) -> Result<String, CubeError> {
            unimplemented!()
        }

        async fn delete_file(&self, _remote_path: String) -> Result<(), CubeError> {
            let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(n, Ordering::SeqCst);
            Delay::new(Duration::from_millis(200)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.deleted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn list(&self, _remote_prefix: String) -> Result<Vec<String>, CubeError> {
            unimplemented!()
        }

        async fn list_with_metadata(
            &self,
            _remote_prefix: String,
        ) -> Result<Vec<RemoteFile>, CubeError> {
            Ok((0..SLOW_FS_FILES)
                .map(|i| RemoteFile {
                    remote_path: format!("{}-orphan.parquet", 900000 + i),
                    updated: Utc::now(),
                    file_size: 1,
                })
                .collect())
        }

        async fn local_path(&self) -> Result<String, CubeError> {
            unimplemented!()
        }

        async fn local_file(&self, _remote_path: String) -> Result<String, CubeError> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn remote_cleanup_deletes_concurrently_and_stops_mid_batch() {
        Config::test("remote_cleanup_deletes_concurrently_and_stops_mid_batch")
            .update_config(|mut c| {
                c.enable_remove_orphaned_remote_files = true;
                c.remote_files_cleanup_interval_secs = 1;
                c.remote_files_cleanup_delay_secs = 0;
                c.remote_files_cleanup_delete_concurrency = 4;
                c
            })
            .start_test(async move |services| {
                let config = services.injector.get_service_typed::<dyn ConfigObj>().await;
                let fs = Arc::new(SlowDeleteFs::default());
                let cleanup = Arc::new(RemoteFsCleanup::new(
                    config,
                    fs.clone(),
                    services.meta_store,
                ));
                let cleanup_to_move = cleanup.clone();
                let handle = cube_ext::spawn(async move {
                    cleanup_to_move.wait_remote_fs_cleanup_loop(vec![]).await
                });

                // The whole batch takes 3.2 s at 4-way; stop once the first wave has landed.
                let deadline = std::time::Instant::now() + Duration::from_secs(20);
                while fs.deleted.load(Ordering::SeqCst) < 4 && std::time::Instant::now() < deadline
                {
                    Delay::new(Duration::from_millis(50)).await;
                }
                cleanup.stop();
                tokio::time::timeout(Duration::from_secs(5), handle)
                    .await
                    .expect("cleanup loop did not stop")
                    .unwrap();

                assert!(fs.max_in_flight.load(Ordering::SeqCst) > 1);
                let deleted = fs.deleted.load(Ordering::SeqCst);
                assert!(
                    deleted >= 4 && deleted < SLOW_FS_FILES,
                    "deleted {}",
                    deleted
                );
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn queue_cleanup_local_files() {
        Config::test("cleanup_local_files")
            .update_config(|mut c| {
                c.local_files_cleanup_delay_secs = 2;
                c.local_files_cleanup_interval_secs = 1;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let meta_store = services.meta_store;
                let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let _ = service
                    .exec_query("CREATE TABLE test.tst (a int, b int)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let _ = service
                    .exec_query("INSERT INTO test.tst (a, b) VALUES (10, 10), (20 , 20)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let _ = service
                    .exec_query("INSERT INTO test.tst (a, b) VALUES (20, 20), (40 , 40)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let files = remove_root_paritition(meta_store.get_all_filenames().await.unwrap());
                assert_eq!(files.len(), 2);
                for f in files.iter() {
                    let path = remote_fs.local_file(f.clone()).await.unwrap();
                    assert!(Path::new(&path).exists());
                }
                let path = remote_fs.local_file("metastore".to_string()).await.unwrap();
                assert!(Path::new(&path).exists());

                meta_store
                    .delete_chunks_without_checks(vec![1])
                    .await
                    .unwrap();

                assert_eq!(
                    remove_root_paritition(meta_store.get_all_filenames().await.unwrap()).len(),
                    1
                );
                for f in files.iter() {
                    let path = remote_fs.local_file(f.clone()).await.unwrap();
                    assert!(Path::new(&path).exists());
                }
                Delay::new(Duration::from_millis(4000)).await; // TODO logger init conflict

                let path = remote_fs.local_file(files[0].clone()).await.unwrap();
                assert!(!Path::new(&path).exists());

                let path = remote_fs.local_file(files[1].clone()).await.unwrap();
                assert!(Path::new(&path).exists());

                let path = remote_fs.local_file("metastore".to_string()).await.unwrap();
                assert!(Path::new(&path).exists());

                let _ = service
                    .exec_query("SELECT * FROM test.tst")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                Ok::<(), CubeError>(())
            })
            .await;
    }
}
