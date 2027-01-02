use crate::config::ConfigObj;
use crate::di_service;
use crate::remotefs::local_disk::{is_touch_due, touch};
use crate::remotefs::{
    CommonRemoteFsUtils, ExtendedRemoteFs, IcebergLocation, RemoteFile, RemoteFs,
};
use crate::util::lock::acquire_lock;
use crate::{app_metrics, CubeError};
use async_trait::async_trait;
use core::fmt;
use datafusion::cube_ext;
use deadqueue::unlimited;
use futures::future::join_all;
use futures::stream::BoxStream;
use log::error;
use parking_lot::Mutex;
use smallvec::alloc::fmt::Formatter;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::fs::Metadata;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::{broadcast, watch, Notify, RwLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DownloadPriority {
    /// A query waits for the file.
    Query,
    /// Jobs and warmup.
    Background,
}

tokio::task_local! {
    static DOWNLOAD_PRIORITY: DownloadPriority;
}

/// Runs `download`, whose downloads go before those of jobs and warmup. Doesn't cover tasks that it
/// spawns. Not an argument of `download_file`, so that wrappers of `QueueRemoteFs` can't drop it.
pub async fn with_query_priority<T>(download: impl Future<Output = T>) -> T {
    DOWNLOAD_PRIORITY
        .scope(DownloadPriority::Query, download)
        .await
}

enum DownloadState {
    Queued(DownloadPriority),
    Running,
}

#[derive(Default)]
struct DownloadQueueState {
    query: VecDeque<(String, Option<u64>)>,
    /// Can have files that were moved to `query` since. `files` tells them apart.
    background: VecDeque<(String, Option<u64>)>,
    /// Files that are queued or being downloaded.
    files: HashMap<String, DownloadState>,
    background_running: usize,
}

/// Files to download: those of queries first, the rest in order of arrival.
struct DownloadQueue {
    state: Mutex<DownloadQueueState>,
    changed: Notify,
    /// Less than all places, as a running download isn't stopped when a query comes.
    max_background: usize,
}

impl DownloadQueue {
    fn new(concurrency: usize) -> Self {
        let reserved = match concurrency {
            0 | 1 => 0,
            n => (n / 4).max(1),
        };
        Self {
            state: Mutex::default(),
            changed: Notify::new(),
            max_background: concurrency - reserved,
        }
    }

    /// Adds a file unless it is there already. One that waits for a job moves up for a query.
    fn push(&self, path: String, size: Option<u64>, priority: DownloadPriority) {
        {
            let mut state = self.state.lock();
            let is_query = priority == DownloadPriority::Query;
            match state.files.get(&path) {
                None => {}
                Some(DownloadState::Queued(DownloadPriority::Background)) if is_query => {}
                Some(_) => return,
            }
            state
                .files
                .insert(path.clone(), DownloadState::Queued(priority));
            match priority {
                DownloadPriority::Query => state.query.push_back((path, size)),
                DownloadPriority::Background => state.background.push_back((path, size)),
            }
        }
        self.changed.notify_waiters();
    }

    async fn pop(&self) -> Download<'_> {
        loop {
            // Created before the check, so that a change in between wakes it up.
            let changed = self.changed.notified();
            if let Some(download) = self.try_pop() {
                return download;
            }
            changed.await;
        }
    }

    fn try_pop(&self) -> Option<Download<'_>> {
        let mut state = self.state.lock();
        let (priority, (path, size)) = if let Some(file) = state.query.pop_front() {
            (DownloadPriority::Query, file)
        } else if state.background_running < self.max_background {
            loop {
                let file = state.background.pop_front()?;
                if let Some(DownloadState::Queued(DownloadPriority::Background)) =
                    state.files.get(&file.0)
                {
                    break (DownloadPriority::Background, file);
                }
            }
        } else {
            return None;
        };
        state.files.insert(path.clone(), DownloadState::Running);
        if priority == DownloadPriority::Background {
            state.background_running += 1;
        }
        Some(Download {
            queue: self,
            path,
            size,
            priority,
        })
    }
}

/// A download that takes a place until it is dropped.
struct Download<'a> {
    queue: &'a DownloadQueue,
    path: String,
    size: Option<u64>,
    priority: DownloadPriority,
}

impl Download<'_> {
    /// Who asks for the file while `send` runs waits until it is done, and starts a new download.
    fn finish<T>(self, send: impl FnOnce(String) -> T) -> T {
        let queue = self.queue;
        let mut state = queue.state.lock();
        let result = send(self.path.clone());
        state.files.remove(&self.path);
        drop(state);
        result
    }
}

impl Drop for Download<'_> {
    fn drop(&mut self) {
        if self.priority == DownloadPriority::Background {
            self.queue.state.lock().background_running -= 1;
            self.queue.changed.notify_waiters();
        }
    }
}

pub struct QueueRemoteFs {
    config: Arc<dyn ConfigObj>,
    remote_fs: Arc<dyn ExtendedRemoteFs>,
    upload_queue: unlimited::Queue<RemoteFsOp>,
    download_queue: DownloadQueue,
    // TODO not used
    deleted: RwLock<HashSet<String>>,
    _result_receiver: broadcast::Receiver<RemoteFsOpResult>,
    result_sender: broadcast::Sender<RemoteFsOpResult>,
    stopped_rx: watch::Receiver<bool>,
    stopped_tx: watch::Sender<bool>,
}

impl Debug for QueueRemoteFs {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueRemoteFs").finish()
        //TODO FIX IT
        /* .field("remote_fs", &self.remote_fs)
        .finish() */
    }
}

#[derive(Debug)]
pub enum RemoteFsOp {
    Upload {
        temp_upload_path: String,
        remote_path: String,
    },
    Delete(String),
}

#[derive(Debug, Clone)]
pub enum RemoteFsOpResult {
    Upload(String, Result<u64, CubeError>),
    Delete(String, Result<(), CubeError>),
    Download(String, Result<String, CubeError>),
}

di_service!(QueueRemoteFs, [RemoteFs, ExtendedRemoteFs]);

impl QueueRemoteFs {
    pub fn new(config: Arc<dyn ConfigObj>, remote_fs: Arc<dyn ExtendedRemoteFs>) -> Arc<Self> {
        let (stopped_tx, stopped_rx) = watch::channel(false);
        let (tx, rx) = broadcast::channel(16384);
        let download_queue = DownloadQueue::new(config.download_concurrency() as usize);
        Arc::new(Self {
            config,
            remote_fs,
            upload_queue: unlimited::Queue::new(),
            download_queue,
            deleted: RwLock::new(HashSet::new()),
            result_sender: tx,
            _result_receiver: rx,
            stopped_tx,
            stopped_rx,
        })
    }

    pub async fn wait_processing_loops(queue_remote_fs: Arc<Self>) -> Result<(), CubeError> {
        let mut futures = Vec::new();
        for _ in 0..queue_remote_fs.config.upload_concurrency() {
            let to_move = queue_remote_fs.clone();
            futures.push(cube_ext::spawn(async move {
                let mut stopped_rx = to_move.stopped_rx.clone();
                loop {
                    let to_process = tokio::select! {
                        to_process = to_move.upload_queue.pop() => {
                            to_process
                        }
                        res = stopped_rx.changed() => {
                            if res.is_err() || *stopped_rx.borrow() {
                                return;
                            }
                            continue;
                        }
                    };

                    if let Err(err) = to_move.upload_loop(to_process).await {
                        error!("Error during upload: {:?}", err);
                    }
                }
            }));
        }

        for _ in 0..queue_remote_fs.config.download_concurrency() {
            let to_move = queue_remote_fs.clone();
            futures.push(cube_ext::spawn(async move {
                let mut stopped_rx = to_move.stopped_rx.clone();
                loop {
                    let to_process = tokio::select! {
                        to_process = to_move.download_queue.pop() => {
                            to_process
                        }
                        res = stopped_rx.changed() => {
                            if res.is_err() || *stopped_rx.borrow() {
                                return;
                            }
                            continue;
                        }
                    };

                    if let Err(err) = to_move.download_loop(to_process).await {
                        error!("Error during download: {:?}", err);
                    }
                }
            }));
        }

        join_all(futures)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }

    pub fn stop_processing_loops(&self) -> Result<(), CubeError> {
        Ok(self.stopped_tx.send(true)?)
    }

    async fn upload_loop(&self, to_process: RemoteFsOp) -> Result<(), CubeError> {
        match to_process {
            RemoteFsOp::Upload {
                temp_upload_path,
                remote_path,
            } => {
                if !acquire_lock("upload loop deleted", self.deleted.read())
                    .await?
                    .contains(remote_path.as_str())
                {
                    let res = self
                        .remote_fs
                        .upload_file(temp_upload_path, remote_path.clone())
                        .await;
                    self.result_sender
                        .send(RemoteFsOpResult::Upload(remote_path, res))?;
                }
            }
            RemoteFsOp::Delete(file) => {
                self.result_sender.send(RemoteFsOpResult::Delete(
                    file.to_string(),
                    self.remote_fs.delete_file(file.to_string()).await,
                ))?;
            }
        }
        Ok(())
    }

    async fn download_loop(&self, download: Download<'_>) -> Result<(), CubeError> {
        let result = self
            .remote_fs
            .download_file(download.path.clone(), download.size)
            .await;
        download.finish(|path| {
            self.result_sender
                .send(RemoteFsOpResult::Download(path, result))
        })?;
        Ok(())
    }
}

#[async_trait]
impl RemoteFs for QueueRemoteFs {
    async fn temp_upload_path(&self, remote_path: String) -> Result<String, CubeError> {
        CommonRemoteFsUtils::temp_upload_path(self, remote_path).await
    }

    async fn uploads_dir(&self) -> Result<String, CubeError> {
        CommonRemoteFsUtils::uploads_dir(self).await
    }

    async fn check_upload_file(
        &self,
        remote_path: String,
        expected_size: u64,
    ) -> Result<(), CubeError> {
        CommonRemoteFsUtils::check_upload_file(self, remote_path, expected_size).await
    }

    async fn upload_file(
        &self,
        local_upload_path: String,
        remote_path: String,
    ) -> Result<u64, CubeError> {
        if !self.config.upload_to_remote() {
            log::info!("Skipping upload {}", remote_path);
            return Ok(tokio::fs::metadata(local_upload_path).await?.len());
        }
        let mut receiver = self.result_sender.subscribe();
        self.upload_queue.push(RemoteFsOp::Upload {
            temp_upload_path: local_upload_path.to_string(),
            remote_path: remote_path.to_string(),
        });
        loop {
            let res = receiver.recv().await?;
            if let RemoteFsOpResult::Upload(file, result) = res {
                if file == remote_path {
                    return result;
                }
            }
        }
    }

    async fn download_file(
        &self,
        remote_path: String,
        expected_file_size: Option<u64>,
    ) -> Result<String, CubeError> {
        // We might be lucky and the file has already been downloaded.
        if let Ok(local_path) = self.local_file(remote_path.clone()).await {
            let metadata = tokio::fs::metadata(&local_path).await;
            if metadata.is_ok() {
                let used_at = metadata.as_ref().ok().and_then(|m| m.modified().ok());
                if let Err(e) = QueueRemoteFs::check_file_size(
                    &remote_path,
                    expected_file_size,
                    &local_path,
                    metadata.unwrap(),
                )
                .await
                {
                    return Err(e);
                }
                if self.keep_local(&local_path, used_at).await {
                    return Ok(local_path);
                }
            }
        }
        let mut receiver = self.result_sender.subscribe();
        let priority = DOWNLOAD_PRIORITY
            .try_with(|p| *p)
            .unwrap_or(DownloadPriority::Background);
        self.download_queue
            .push(remote_path.clone(), expected_file_size, priority);
        loop {
            let res = receiver.recv().await?;
            if let RemoteFsOpResult::Download(file, result) = res {
                if file == remote_path {
                    match result {
                        Ok(f) => {
                            let local_path = self.local_file(remote_path.clone()).await?;
                            let metadata = tokio::fs::metadata(&local_path).await.map_err(|e| {
                                CubeError::internal(format!(
                                    "Error while listing local file for consistency check {}: {}",
                                    local_path, e
                                ))
                            })?;
                            if let Err(e) = QueueRemoteFs::check_file_size(
                                &remote_path,
                                expected_file_size,
                                &local_path,
                                metadata,
                            )
                            .await
                            {
                                return Err(e);
                            }
                            return Ok(f);
                        }
                        Err(err) => {
                            // A listing is the only way to tell an absent object from a remote
                            // that can't be reached at all: object stores answer 404 for both a
                            // missing key and a missing bucket. A listing that fails itself leaves
                            // the download error to speak for both, rather than replacing it.
                            match self.remote_fs.list(file.clone()).await {
                                Ok(listing) if listing.is_empty() => {
                                    return Err(CubeError::file_not_found(format!(
                                        "File {} doesn't exist in remote file system",
                                        file
                                    )));
                                }
                                Ok(_) => {}
                                Err(list_err) => log::warn!(
                                    "Could not check whether {} exists in remote fs: {}",
                                    file,
                                    list_err
                                ),
                            }
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
        if !self.config.upload_to_remote() {
            log::info!("Skipping delete {}", remote_path);
            return Ok(());
        }
        let mut receiver = self.result_sender.subscribe();
        self.upload_queue
            .push(RemoteFsOp::Delete(remote_path.to_string()));
        loop {
            let res = receiver.recv().await?;
            if let RemoteFsOpResult::Delete(file, result) = res {
                if file == remote_path {
                    return result;
                }
            }
        }
    }

    async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
        self.remote_fs.list(remote_prefix).await
    }

    async fn list_with_metadata(
        &self,
        remote_prefix: String,
    ) -> Result<Vec<RemoteFile>, CubeError> {
        self.remote_fs.list_with_metadata(remote_prefix).await
    }

    async fn local_path(&self) -> Result<String, CubeError> {
        self.remote_fs.local_path().await
    }

    async fn local_file(&self, remote_path: String) -> Result<String, CubeError> {
        self.remote_fs.local_file(remote_path).await
    }
}

#[async_trait]
impl ExtendedRemoteFs for QueueRemoteFs {
    async fn list_by_page(
        &self,
        remote_prefix: String,
    ) -> Result<BoxStream<'static, Result<Vec<String>, CubeError>>, CubeError> {
        self.remote_fs.list_by_page(remote_prefix).await
    }

    fn iceberg_location(&self) -> Result<IcebergLocation, CubeError> {
        self.remote_fs.iceberg_location()
    }
}

impl QueueRemoteFs {
    /// Notes that a local file is used. Returns false if it was removed to make room just before.
    async fn keep_local(&self, local_path: &str, used_at: Option<SystemTime>) -> bool {
        let is_noted = used_at.is_some_and(|used_at| !is_touch_due(used_at));
        if is_noted || !self.config.evicts_local_files() {
            return true;
        }
        let path = PathBuf::from(local_path);
        let touched = cube_ext::spawn_blocking(move || touch(&path)).await;
        touched
            .unwrap_or_else(|e| Err(std::io::Error::other(e)))
            .unwrap_or_else(|e| {
                log::warn!("Can't note the use of {}: {}", local_path, e);
                true
            })
    }

    async fn check_file_size(
        remote_path: &str,
        expected_file_size: Option<u64>,
        local_path: &str,
        metadata: Metadata,
    ) -> Result<(), CubeError> {
        if let Some(expected_file_size) = expected_file_size {
            let actual_size = metadata.len();
            if actual_size != expected_file_size {
                app_metrics::REMOTE_FS_FILE_SIZE_MISMATCH.increment();
                tokio::fs::remove_file(local_path).await?;
                return Err(CubeError::corrupt_data(format!(
                    "Expected file size for '{}' is {} but {} received",
                    remote_path, expected_file_size, actual_size
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub mod test {

    use super::*;
    use crate::config::injection::Injector;
    use crate::config::{Config, CubeServices};
    use crate::remotefs::LocalDirRemoteFs;
    use std::env;
    use std::fs::File;
    use std::io::Write;
    use std::time::Duration;
    enum MockFSError {
        None,
        WrongSize,
        MissingFile,
    }
    struct MockFs {
        base_fs: Arc<LocalDirRemoteFs>,
        error: MockFSError,
        download_error: bool,
    }
    impl Debug for MockFs {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.debug_struct("MockFs").finish()
        }
    }

    di_service!(MockFs, [RemoteFs, ExtendedRemoteFs]);

    #[async_trait]
    impl RemoteFs for MockFs {
        async fn temp_upload_path(&self, remote_path: String) -> Result<String, CubeError> {
            CommonRemoteFsUtils::temp_upload_path(self, remote_path).await
        }

        async fn uploads_dir(&self) -> Result<String, CubeError> {
            CommonRemoteFsUtils::uploads_dir(self).await
        }

        async fn check_upload_file(
            &self,
            remote_path: String,
            expected_size: u64,
        ) -> Result<(), CubeError> {
            CommonRemoteFsUtils::check_upload_file(self, remote_path, expected_size).await
        }

        async fn upload_file(
            &self,
            local_upload_path: String,
            remote_path: String,
        ) -> Result<u64, CubeError> {
            let res = self
                .base_fs
                .upload_file(local_upload_path, remote_path.clone())
                .await;
            if let Ok(size) = res {
                self.check_upload_file(remote_path, size).await?
            }
            res
        }

        async fn download_file(
            &self,
            remote_path: String,
            expected_file_size: Option<u64>,
        ) -> Result<String, CubeError> {
            if remote_path.starts_with("slow/") {
                std::future::pending::<()>().await;
            }
            let res = self
                .base_fs
                .download_file(remote_path, expected_file_size)
                .await;
            if self.download_error {
                return Err(CubeError::internal("test download error".to_string()));
            }
            res
        }

        async fn delete_file(&self, _remote_path: String) -> Result<(), CubeError> {
            Ok(())
        }

        async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
            self.base_fs.list(remote_prefix).await
        }

        async fn list_with_metadata(
            &self,
            remote_prefix: String,
        ) -> Result<Vec<RemoteFile>, CubeError> {
            let mut res = self
                .base_fs
                .list_with_metadata(remote_prefix)
                .await
                .unwrap();
            match self.error {
                MockFSError::MissingFile => {
                    res.remove(0);
                }
                MockFSError::WrongSize => {
                    res[0].file_size = 1;
                }
                MockFSError::None => {}
            }
            Ok(res)
        }

        async fn local_path(&self) -> Result<String, CubeError> {
            self.base_fs.local_path().await
        }

        async fn local_file(&self, remote_path: String) -> Result<String, CubeError> {
            self.base_fs.local_file(remote_path).await
        }
    }

    #[async_trait]
    impl ExtendedRemoteFs for MockFs {}

    fn make_test_csv() -> std::path::PathBuf {
        let dir = env::temp_dir();

        let path = tempfile::Builder::new()
            .prefix("foo.csv")
            .tempfile_in(dir)
            .unwrap()
            .path()
            .to_path_buf();

        let mut file = File::create(path.clone()).unwrap();

        file.write_all("id,city,arr,t\n".as_bytes()).unwrap();
        file.write_all("1,San Francisco,\"[\"\"Foo\"\",\"\"Bar\"\",\"\"FooBar\"\"]\",\"2021-01-24 12:12:23 UTC\"\n".as_bytes()).unwrap();
        file.write_all("2,\"New York\",\"[\"\"\"\"]\",2021-01-24 19:12:23 UTC\n".as_bytes())
            .unwrap();
        file.write_all("3,New York,,2021-01-25 19:12:23 UTC\n".as_bytes())
            .unwrap();
        file.write_all("4,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes())
            .unwrap();
        file.write_all("5,New York,\"\",2021-01-25 19:12:23 UTC\n".as_bytes())
            .unwrap();

        path
    }
    #[tokio::test]
    async fn queue_upload() {
        let config = Config::test("upload_retries_all_fail");
        config.configure_injector().await;
        let failed_fs = Arc::new(MockFs {
            base_fs: config.injector().get_service("original_remote_fs").await,
            error: MockFSError::None,
            download_error: false,
        });
        let queue_fs = QueueRemoteFs::new(config.config_obj(), failed_fs.clone());

        let path = make_test_csv();

        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));
        let res = queue_fs
            .upload_file(
                path.to_str().unwrap().to_string(),
                "temp-upload/foo.csv".to_string(),
            )
            .await;
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        assert!(res.is_ok());
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }
    #[tokio::test]
    async fn queue_upload_wrong_size() {
        let config = Config::test("upload_upload_wrong_size");
        config.configure_injector().await;
        let failed_fs = Arc::new(MockFs {
            base_fs: config.injector().get_service("original_remote_fs").await,
            error: MockFSError::WrongSize,
            download_error: false,
        });
        let queue_fs = QueueRemoteFs::new(config.config_obj(), failed_fs.clone());

        let path = make_test_csv();

        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));
        let res = queue_fs
            .upload_file(
                path.to_str().unwrap().to_string(),
                "temp-upload/foo.csv".to_string(),
            )
            .await;
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        assert!(res.is_err());
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }
    #[tokio::test]
    async fn queue_upload_missing_file() {
        let config = Config::test("upload_missing_file");
        config.configure_injector().await;
        let failed_fs = Arc::new(MockFs {
            base_fs: config.injector().get_service("original_remote_fs").await,
            error: MockFSError::MissingFile,
            download_error: false,
        });
        let queue_fs = QueueRemoteFs::new(config.config_obj(), failed_fs.clone());

        let path = make_test_csv();

        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));
        let res = queue_fs
            .upload_file(
                path.to_str().unwrap().to_string(),
                "temp-upload/foo.csv".to_string(),
            )
            .await;
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        assert!(res.is_err());
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }
    #[tokio::test]
    async fn queue_download_missing_file() {
        let config = Config::test("download_missing_file");
        config.configure_injector().await;

        let queue_fs = QueueRemoteFs::new(
            config.config_obj(),
            config.injector().get_service("original_remote_fs").await,
        );
        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));
        let res = queue_fs
            .download_file("temp-upload/foo.csv".to_string(), None)
            .await;
        match res {
            Ok(_) => assert!(false),
            Err(e) => assert!(e.is_corrupt_data()),
        };
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }
    #[tokio::test]
    async fn queue_download_wrong_file_size() {
        let config = Config::test("download_wrong_file_size");
        config.configure_injector().await;

        let path = make_test_csv();
        let queue_fs = QueueRemoteFs::new(
            config.config_obj(),
            config.injector().get_service("original_remote_fs").await,
        );
        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));
        queue_fs
            .upload_file(
                path.to_str().unwrap().to_string(),
                "temp-upload/foo.csv".to_string(),
            )
            .await
            .unwrap();

        std::fs::remove_file(
            queue_fs
                .local_file("temp-upload/foo.csv".to_string())
                .await
                .unwrap(),
        )
        .unwrap();

        let res = queue_fs
            .download_file("temp-upload/foo.csv".to_string(), Some(1))
            .await;

        match res {
            Ok(_) => assert!(false),
            Err(e) => assert!(e.is_corrupt_data()),
        };
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }
    #[tokio::test]
    async fn queue_download_remotefs_error() {
        let config = Config::test("download_remotefs_error");
        config.configure_injector().await;

        let failed_fs = Arc::new(MockFs {
            base_fs: config.injector().get_service("original_remote_fs").await,
            error: MockFSError::None,
            download_error: true,
        });
        let path = make_test_csv();
        let queue_fs = QueueRemoteFs::new(config.config_obj(), failed_fs.clone());

        let r = tokio::spawn(QueueRemoteFs::wait_processing_loops(queue_fs.clone()));

        queue_fs
            .upload_file(
                path.to_str().unwrap().to_string(),
                "temp-upload/foo.csv".to_string(),
            )
            .await
            .unwrap();
        std::fs::remove_file(
            queue_fs
                .local_file("temp-upload/foo.csv".to_string())
                .await
                .unwrap(),
        )
        .unwrap();

        let res = queue_fs
            .download_file("temp-upload/foo.csv".to_string(), None)
            .await;

        match res {
            Ok(_) => assert!(false),
            Err(e) => {
                assert!(!e.is_corrupt_data());
                assert_eq!(e.message, "test download error")
            }
        };
        queue_fs.stop_processing_loops().unwrap();
        r.await.unwrap().unwrap();
        let _ = std::fs::remove_dir_all(config.local_dir());
        let _ = std::fs::remove_dir_all(config.remote_dir());
    }

    fn popped(queue: &DownloadQueue) -> Option<String> {
        queue.try_pop().map(|download| download.path.clone())
    }

    #[test]
    fn downloads_of_queries_go_first() {
        use DownloadPriority::{Background, Query};
        let queue = DownloadQueue::new(1);
        for (path, priority) in [
            ("job1", Background),
            ("job2", Background),
            ("query1", Query),
            ("job2", Query),
            ("query1", Background),
            ("job3", Background),
        ] {
            queue.push(path.to_string(), None, priority);
        }
        let order = std::iter::from_fn(|| popped(&queue)).collect::<Vec<_>>();
        assert_eq!(order, ["query1", "job2", "job1", "job3"]);
    }

    #[test]
    fn a_file_is_queued_again_only_when_it_is_done() {
        let queue = DownloadQueue::new(8);
        let push = |priority| queue.push("file".to_string(), None, priority);
        push(DownloadPriority::Background);
        let running = queue.try_pop().unwrap();
        push(DownloadPriority::Query);
        assert_eq!(popped(&queue), None);

        running.finish(|_| ());
        push(DownloadPriority::Background);
        assert_eq!(popped(&queue).as_deref(), Some("file"));
    }

    #[test]
    fn jobs_leave_places_to_queries() {
        for (places, for_jobs) in [(1, 1), (2, 1), (3, 2), (8, 6)] {
            let queue = DownloadQueue::new(places);
            for i in 0..places + 1 {
                queue.push(format!("job{}", i), None, DownloadPriority::Background);
            }
            let mut running = Vec::new();
            running.extend(std::iter::from_fn(|| queue.try_pop()));
            assert_eq!(running.len(), for_jobs);

            queue.push("query".to_string(), None, DownloadPriority::Query);
            let of_query = queue.try_pop().unwrap();
            assert_eq!(of_query.path, "query");
            drop(of_query);
            assert!(queue.try_pop().is_none());
            running.pop();
            assert!(queue.try_pop().is_some());
        }
    }

    /// Makes downloads of files in `slow/` never end.
    pub async fn add_slow_downloads(injector: Arc<Injector>) {
        injector
            .register_typed_with_default::<dyn RemoteFs, QueueRemoteFs, _, _>(async move |i| {
                let fs = MockFs {
                    base_fs: i.get_service("original_remote_fs").await,
                    error: MockFSError::None,
                    download_error: false,
                };
                QueueRemoteFs::new(i.get_service_typed().await, Arc::new(fs))
            })
            .await;
    }

    /// Queues more downloads of jobs than there are places, all of them slow, and `files` behind
    /// them. Removes the local copies of `files` first.
    pub async fn block_jobs(services: &CubeServices, files: Vec<String>) -> Result<(), CubeError> {
        let fs = services.injector.get_service_typed::<QueueRemoteFs>().await;
        for file in &files {
            tokio::fs::remove_file(fs.local_file(file.clone()).await?).await?;
        }
        // All slow ones first. A file that is queued before them could be downloaded right away.
        let slow = (0..20).map(|i| format!("slow/{}", i)).collect::<Vec<_>>();
        let mut queued = 0;
        for group in [slow, files] {
            queued += group.len();
            for file in group {
                let fs = fs.clone();
                cube_ext::spawn(async move { fs.download_file(file, None).await });
            }
            while fs.download_queue.state.lock().files.len() < queued {
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_select_does_not_wait_for_downloads_of_jobs() {
        let test = async move |services: CubeServices| {
            let sql = services.sql_service.clone();
            sql.exec_query("CREATE SCHEMA s").await?;
            sql.exec_query("CREATE TABLE s.t (a int)").await?;
            sql.exec_query("INSERT INTO s.t (a) VALUES (1), (2)")
                .await?;

            let fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
            let mut chunks = fs.list("".to_string()).await?;
            chunks.retain(|f| f.ends_with(".chunk.parquet"));
            assert!(!chunks.is_empty());
            block_jobs(&services, chunks).await?;

            let select = async { sql.exec_query("SELECT a FROM s.t").await?.collect().await };
            let rows = tokio::time::timeout(Duration::from_secs(60), select)
                .await
                .expect("the select waits for downloads of jobs")?;
            assert_eq!(rows.len(), 2);
            Ok(())
        };
        Config::test("select_before_jobs")
            .start_with_injector_override(add_slow_downloads, test)
            .await;
    }
}
