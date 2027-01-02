use crate::config::jittered;
use crate::iceberg::stages::spool::{CompleteFile, SpoolSpace, StageFile};
use crate::iceberg::stages::{SharedRuns, StageTask};
use crate::metastore::iceberg_stage::IcebergStage;
use crate::metastore::{IdRow, MetaStore};
use crate::remotefs::local_disk::ICEBERG_STAGES_DIR as DIRECTORY;
use crate::remotefs::queue::with_query_priority;
use crate::remotefs::RemoteFs;
use crate::CubeError;
use chrono::{DateTime, Utc};
use datafusion::error::{DataFusionError, Result};
use serde_derive::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const EXTENSION: &str = ".arrow";
/// One result may take this part of the cache.
const FILES_IN_CACHE: u64 = 4;
/// Queries that found an entry have this long to open its file after the entry is gone.
const CLEANUP_INTERVAL: Duration = Duration::from_secs(600);
/// Entries say when they were used with this precision, to not write for every query.
const USE_INTERVAL: Duration = Duration::from_secs(60);

/// Results of stages, in the metastore and in the storage of Cube Store.
pub struct StageStore {
    meta_store: Arc<dyn MetaStore>,
    remote_fs: Arc<dyn RemoteFs>,
    max_size: u64,
    max_age: Duration,
    min_time: Duration,
    /// For results on their way to the next stage, whether they are kept or not.
    spool_space: Arc<SpoolSpace>,
    shared_runs: SharedRuns,
    /// Held while entries without a file are looked for.
    finding_gone: Arc<Mutex<()>>,
    /// Threads of the services, which don't have to wait for queries.
    service_runtime: Handle,
}

impl std::fmt::Debug for StageStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StageStore").finish_non_exhaustive()
    }
}

/// A file with the result of a task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeptFile {
    pub key: String,
    pub run_id: String,
    pub size: u64,
}

impl KeptFile {
    pub fn of(stage: &IcebergStage) -> Self {
        Self {
            key: stage.key().clone(),
            run_id: stage.run_id().clone(),
            size: stage.file_size(),
        }
    }
}

/// A file that the metastore names is not there, or one for several stages of a query is not whole.
#[derive(Debug)]
struct MissingFile(String);

const MISSING_FILE: &str = "Can't read the kept result of an Iceberg stage";

impl std::fmt::Display for MissingFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", MISSING_FILE, self.0)
    }
}

impl std::error::Error for MissingFile {}

/// Whether a query can run without the kept or shared results that made it fail.
pub fn is_missing_file(error: &DataFusionError) -> bool {
    match error.find_root() {
        // Workers send the text only.
        DataFusionError::External(e) => e.to_string().contains(MISSING_FILE),
        _ => false,
    }
}

/// Makes the query run again without kept and shared results.
pub fn missing_file(reason: String) -> DataFusionError {
    DataFusionError::External(Box::new(MissingFile(reason)))
}

async fn has_file(
    remote_fs: &dyn RemoteFs,
    path: &str,
    size: Option<u64>,
) -> Result<bool, CubeError> {
    let files = remote_fs.list_with_metadata(path.to_string()).await?;
    let mut files = files.iter().filter(|file| file.remote_path == path);
    Ok(files.any(|file| size.is_none_or(|size| file.file_size == size)))
}

/// Forgets all results whose files are gone from the remote storage.
async fn forget_gone(
    meta_store: &dyn MetaStore,
    remote_fs: &dyn RemoteFs,
) -> Result<(), CubeError> {
    // Read before the files are listed: a file is uploaded before its entry is added.
    let stages = meta_store.iceberg_stages().await?;
    let files = remote_fs.list(format!("{}/", DIRECTORY)).await?;
    let runs = files.iter().filter_map(|file| run_of_file(file));
    let mut gone: HashSet<_> = stages
        .iter()
        .map(|s| s.get_row().run_id().as_str())
        .collect();
    runs.for_each(|run| {
        gone.remove(run);
    });
    if gone.is_empty() {
        return Ok(());
    }
    // Entries got new files if queries ran again in the meantime.
    let stages = meta_store.iceberg_stages().await?;
    let gone = stages
        .iter()
        .filter(|stage| gone.contains(stage.get_row().run_id().as_str()));
    let gone = gone.map(|stage| stage.get_id()).collect();
    meta_store.delete_iceberg_stages(gone).await?;
    Ok(())
}

fn remote_path(run_id: &str) -> String {
    format!("{}/{}{}", DIRECTORY, run_id, EXTENSION)
}

/// The run that a file is from. `None` for files that are not results.
fn run_of_file(path: &str) -> Option<&str> {
    path.rsplit('/').next()?.strip_suffix(EXTENSION)
}

impl StageStore {
    /// Has to be called on the threads of the services.
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        remote_fs: Arc<dyn RemoteFs>,
        max_size: u64,
        max_age: Duration,
        min_time: Duration,
        spool_space: Arc<SpoolSpace>,
    ) -> Arc<Self> {
        Arc::new(Self {
            meta_store,
            remote_fs,
            max_size,
            max_age,
            min_time,
            spool_space,
            shared_runs: SharedRuns::default(),
            finding_gone: Arc::default(),
            service_runtime: Handle::current(),
        })
    }

    /// A size of 0 turns it off. Cleanup then removes everything that was kept before.
    pub fn is_on(&self) -> bool {
        self.max_size > 0
    }

    pub fn shared_runs(&self) -> &SharedRuns {
        &self.shared_runs
    }

    pub fn spool_space(&self) -> &Arc<SpoolSpace> {
        &self.spool_space
    }

    /// Whether a task took long enough. Otherwise the next query is as fast without its result.
    pub fn is_worth(&self, started_at: Instant) -> bool {
        started_at.elapsed() >= self.min_time
    }

    /// Runs on the threads of the services.
    async fn on_service<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, CubeError>> + Send + 'static,
    ) -> Result<T, CubeError> {
        self.service_runtime.spawn(work).await?
    }

    /// Finds results by their keys, and notes that they are used.
    pub async fn find(
        &self,
        keys: Vec<String>,
    ) -> Result<HashMap<String, IcebergStage>, CubeError> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let meta_store = self.meta_store.clone();
        let find = async move { meta_store.find_iceberg_stages(keys).await };
        let found = self.on_service(find).await?;
        let found = self.use_stages(found).into_iter();
        Ok(found.map(|stage| (stage.key().clone(), stage)).collect())
    }

    /// Finds results that have some of `splits` apart from others, by the steps of each.
    pub async fn find_parts(
        &self,
        splits: HashMap<String, HashSet<String>>,
    ) -> Result<Vec<IcebergStage>, CubeError> {
        if splits.is_empty() {
            return Ok(Vec::new());
        }
        let meta_store = self.meta_store.clone();
        let steps = splits.keys().cloned().collect();
        let find = async move { meta_store.find_iceberg_stage_parts(steps).await };
        let found = needed_parts(self.on_service(find).await?, splits);
        Ok(self.use_stages(found))
    }

    /// Notes that results are used. Doesn't look for their files, because that takes longer than
    /// many queries. If one is gone, `open` forgets it and the query runs again, or fails if it has
    /// returned rows already.
    fn use_stages(&self, found: Vec<IdRow<IcebergStage>>) -> Vec<IcebergStage> {
        let now = Utc::now();
        let used = found
            .iter()
            .filter(|stage| age(stage.get_row().used_at(), &now) > USE_INTERVAL);
        let used = used.map(|stage| stage.get_id()).collect::<Vec<_>>();
        if !used.is_empty() {
            let meta_store = self.meta_store.clone();
            // The query doesn't wait for other changes of the metastore.
            self.service_runtime.spawn(async move {
                if let Err(e) = meta_store.use_iceberg_stages(used, now).await {
                    log::warn!("Can't note the use of Iceberg stages: {}", e);
                }
            });
        }
        found.into_iter().map(|stage| stage.into_row()).collect()
    }

    /// Keeps the result of a task. The query doesn't wait for it.
    pub fn keep(self: &Arc<Self>, task: StageTask, file: CompleteFile, splits: Vec<String>) {
        if file.size > self.max_size / FILES_IN_CACHE {
            return;
        }
        let this = self.clone();
        self.service_runtime.spawn(async move {
            // Deleted when `file` is dropped.
            let uploaded = match file.path() {
                Ok(path) => this.upload(task, path, file.size, splits).await,
                Err(e) => Err(e.into()),
            };
            if let Err(e) = uploaded {
                log::warn!("Can't keep the result of an Iceberg stage: {}", e);
            }
        });
    }

    async fn upload(
        &self,
        task: StageTask,
        file: &Path,
        size: u64,
        splits: Vec<String>,
    ) -> Result<(), CubeError> {
        let path = remote_path(&task.run_id);
        let upload = self.remote_fs.temp_upload_path(path.clone()).await?;
        if let Some(directory) = Path::new(&upload).parent() {
            tokio::fs::create_dir_all(directory).await?;
        }
        let copied = tokio::fs::copy(file, &upload).await;
        let uploaded = match copied {
            Ok(_) => {
                self.remote_fs
                    .upload_file(upload.clone(), path.clone())
                    .await
            }
            Err(e) => Err(e.into()),
        };
        if let Err(e) = uploaded {
            let _ = tokio::fs::remove_file(&upload).await;
            return Err(e);
        }
        let mut stage = IcebergStage::new(task.key, task.run_id, task.inputs, size);
        if let Some(parts) = task.parts.filter(|_| !splits.is_empty()) {
            stage = stage.with_parts(parts.steps, splits);
        }
        // Cleanup deletes the file if this fails, and that of an entry which this one replaces.
        self.meta_store.put_iceberg_stage(stage).await?;
        Ok(())
    }

    /// Opens the local copy of a result.
    pub async fn open(&self, file: &KeptFile) -> Result<(PathBuf, StageFile)> {
        let (meta_store, remote_fs) = (self.meta_store.clone(), self.remote_fs.clone());
        let finding_gone = self.finding_gone.clone();
        let (path, size) = (remote_path(&file.run_id), Some(file.size));
        let open = async move {
            let download = remote_fs.download_file(path.clone(), size);
            let local = match with_query_priority(download).await {
                Ok(local) => local,
                // Other nodes may be able to read it, unless it is gone.
                Err(e) => {
                    let exists = has_file(remote_fs.as_ref(), &path, size).await;
                    if let (Ok(false), Ok(guard)) = (&exists, finding_gone.try_lock_owned()) {
                        // Others may be gone too. The query doesn't wait for them.
                        let remote_fs = remote_fs.clone();
                        tokio::spawn(async move {
                            let _guard = guard;
                            let forgotten = forget_gone(meta_store.as_ref(), remote_fs.as_ref());
                            if let Err(e) = forgotten.await {
                                log::warn!("Can't forget lost results of Iceberg stages: {}", e);
                            }
                        });
                    }
                    // The next query downloads it again if the local copy is damaged.
                    let _ = tokio::fs::remove_file(remote_fs.local_file(path).await?).await;
                    return Ok(Err((e.message, matches!(exists, Ok(false)))));
                }
            };
            Ok(match StageFile::open(Path::new(&local)) {
                Ok(file) => Ok((local.into(), file)),
                Err(e) => Err((e.to_string(), true)),
            })
        };
        match self.on_service(open).await {
            Ok(Ok(opened)) => Ok(opened),
            Ok(Err((reason, true))) => Err(self.forget(file, reason).await),
            Ok(Err((reason, false))) => Err(missing_file(reason)),
            Err(e) => Err(missing_file(e.message)),
        }
    }

    /// Forgets a result that can't be read. Returns the error that lets the query run again.
    pub async fn forget(&self, file: &KeptFile, reason: String) -> DataFusionError {
        let meta_store = self.meta_store.clone();
        let (key, run_id) = (file.key.clone(), file.run_id.clone());
        let forget = async move {
            let found = meta_store.find_iceberg_stages(vec![key]).await?;
            let broken = found.iter().filter(|s| *s.get_row().run_id() == run_id);
            let broken = broken.map(|stage| stage.get_id()).collect();
            meta_store.delete_iceberg_stages(broken).await
        };
        if let Err(e) = self.on_service(forget).await {
            log::warn!("Can't forget the result of an Iceberg stage: {}", e);
        }
        missing_file(reason)
    }

    /// Removes what is not needed anymore until it is cancelled. Only one node of a cluster,
    /// `is_router`, does it for the metastore and the remote storage.
    pub async fn clean_up(&self, is_router: bool, stop_token: CancellationToken) {
        let mut unknown = HashSet::new();
        let mut may_have_files = true;
        loop {
            tokio::select! {
                _ = stop_token.cancelled() => return,
                _ = tokio::time::sleep(jittered(CLEANUP_INTERVAL)) => {}
            }
            let removed = async {
                if is_router {
                    // Deployments that don't use Iceberg shouldn't pay for listing files.
                    may_have_files |= self.remove_old().await? > 0;
                }
                let with_remote = is_router && may_have_files;
                self.remove_files(&unknown, with_remote).await
            };
            match removed.await {
                Ok(new) => {
                    may_have_files = !new.is_empty();
                    unknown = new;
                }
                Err(e) => log::error!("Can't remove old results of Iceberg stages: {}", e),
            }
        }
    }

    /// Forgets results that were not used for long, and the oldest ones if they take too much
    /// space. Returns how many there were.
    async fn remove_old(&self) -> Result<usize, CubeError> {
        let stages = self.meta_store.iceberg_stages().await?;
        let count = stages.len();
        let old = old_stages(stages, self.max_size, self.max_age, Utc::now());
        if !old.is_empty() {
            self.meta_store.delete_iceberg_stages(old).await?;
        }
        Ok(count)
    }

    /// Deletes files that the metastore doesn't name now and didn't at the last call, which
    /// returned them as `unknown`. Until then queries may read them.
    async fn remove_files(
        &self,
        unknown: &HashSet<String>,
        with_remote: bool,
    ) -> Result<HashSet<String>, CubeError> {
        let mut files = self.local_files().await?;
        if with_remote {
            let remote = self.remote_fs.list(format!("{}/", DIRECTORY)).await?;
            files.extend(
                remote
                    .iter()
                    .filter_map(|f| run_of_file(f))
                    .map(String::from),
            );
        }
        if files.is_empty() {
            return Ok(files);
        }
        // Read after the files are listed, or it could lack a result that was just added.
        for stage in self.meta_store.iceberg_stages().await? {
            files.remove(stage.get_row().run_id());
        }
        let (old, new) = files.into_iter().partition(|f| unknown.contains(f));
        let old: HashSet<String> = old;
        for run_id in old {
            let path = remote_path(&run_id);
            if with_remote {
                self.remote_fs.delete_file(path).await?;
            } else {
                let path = self.remote_fs.local_file(path).await?;
                match tokio::fs::remove_file(path).await {
                    // Removed to make room.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    removed => removed?,
                }
            }
        }
        Ok(new)
    }

    async fn local_files(&self) -> Result<HashSet<String>, CubeError> {
        let mut files = HashSet::new();
        let directory = Path::new(&self.remote_fs.local_path().await?).join(DIRECTORY);
        let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
            // Nothing was kept yet.
            return Ok(files);
        };
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            files.extend(name.to_str().and_then(run_of_file).map(String::from));
        }
        Ok(files)
    }
}

/// The results that have a split which no newer one has.
fn needed_parts(
    mut found: Vec<IdRow<IcebergStage>>,
    mut splits: HashMap<String, HashSet<String>>,
) -> Vec<IdRow<IcebergStage>> {
    found.sort_by_key(|stage| std::cmp::Reverse(stage.get_id()));
    found.retain(|stage| {
        let stage = stage.get_row();
        let splits = stage.steps().as_ref().and_then(|s| splits.get_mut(s));
        let Some(splits) = splits else {
            return false;
        };
        let missing = splits.len();
        stage.parts().iter().for_each(|part| {
            splits.remove(part);
        });
        splits.len() < missing
    });
    found
}

fn age(at: &DateTime<Utc>, now: &DateTime<Utc>) -> Duration {
    now.signed_duration_since(*at).to_std().unwrap_or_default()
}

fn old_stages(
    mut stages: Vec<IdRow<IcebergStage>>,
    max_size: u64,
    max_age: Duration,
    now: DateTime<Utc>,
) -> Vec<u64> {
    stages.sort_by_key(|stage| std::cmp::Reverse(*stage.get_row().used_at()));
    let mut size = 0u64;
    let old = stages.iter().filter(|stage| {
        size = size.saturating_add(stage.get_row().file_size());
        size > max_size || age(stage.get_row().used_at(), &now) > max_age
    });
    old.map(|stage| stage.get_id()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, CubeServices};
    use crate::iceberg::stages::spool::Spool;
    use crate::remotefs::queue::test::{add_slow_downloads, block_jobs};
    use datafusion::execution::TaskContext;

    #[tokio::test]
    async fn results_are_kept_and_removed() {
        let test = async |services: CubeServices| {
            let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
            let space = SpoolSpace::new(u64::MAX);
            let store = |max_size| {
                let (meta_store, remote_fs) = (services.meta_store.clone(), remote_fs.clone());
                let (day, no_time) = (Duration::from_secs(86400), Duration::ZERO);
                StageStore::new(meta_store, remote_fs, max_size, day, no_time, space.clone())
            };
            assert!(!store(0).is_on());
            let kept = store(1 << 20);
            let task = StageTask {
                key: "k".to_string(),
                run_id: "r".to_string(),
                inputs: "i".to_string(),
                kept: None,
                is_wanted: false,
                parts: None,
                can_keep: true,
                shared: None,
            };
            let key = || vec!["k".to_string()];
            let mut stored = KeptFile {
                key: "k".to_string(),
                run_id: "r".to_string(),
                size: 1,
            };
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));

            let spool = Spool::new(1, &TaskContext::default(), &space, false).unwrap();
            let file = spool.complete(HashMap::new()).unwrap().unwrap();
            let (path, size) = (file.path().unwrap(), file.size);
            kept.upload(task.clone(), path, size, vec![]).await?;
            let found = kept.find(key()).await?;
            assert_eq!(found["k"].file_size(), size);
            assert_eq!(found["k"].inputs(), "i");
            stored.size = size;
            kept.open(&stored).await.unwrap();

            // The first call finds nothing to delete, whatever the metastore says.
            let nothing = HashSet::new();
            assert_eq!(kept.remove_files(&nothing, true).await?, nothing);
            assert_eq!(kept.remove_old().await?, 1);
            assert_eq!(kept.find(key()).await?.len(), 1);
            assert_eq!(store(0).remove_old().await?, 1);
            assert!(kept.find(key()).await?.is_empty());
            let unknown = kept.remove_files(&nothing, true).await?;
            assert_eq!(unknown.len(), 1);
            kept.open(&stored).await.unwrap();
            assert_eq!(kept.remove_files(&unknown, true).await?, nothing);
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));

            // One that only this node can't read stays, and is downloaded again.
            kept.upload(task.clone(), path, size, vec![]).await?;
            let local = remote_fs.local_file(remote_path("r")).await?;
            std::fs::write(&local, "x").unwrap();
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));
            assert_eq!(kept.find(key()).await?.len(), 1);
            kept.open(&stored).await.unwrap();

            // A result whose content is broken is forgotten.
            std::fs::write(&local, vec![0; size as usize]).unwrap();
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));
            assert!(kept.find(key()).await?.is_empty());

            // So is one whose file is gone from the remote storage.
            kept.upload(task.clone(), path, size, vec![]).await?;
            assert_eq!(kept.find(key()).await?.len(), 1);
            remote_fs.delete_file(remote_path("r")).await?;
            // Finding it reads only the metastore.
            assert_eq!(kept.find(key()).await?.len(), 1);
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));
            assert!(kept.find(key()).await?.is_empty());
            assert!(services.meta_store.iceberg_stages().await?.is_empty());

            // All others whose files are gone are forgotten with it.
            for name in ["r", "gone", "there"] {
                let mut task = task.clone();
                (task.key, task.run_id) = (name.to_string(), name.to_string());
                kept.upload(task, path, size, vec![]).await?;
            }
            for name in ["r", "gone"] {
                remote_fs.delete_file(remote_path(name)).await?;
            }
            stored.key = "r".to_string();
            assert!(is_missing_file(&kept.open(&stored).await.err().unwrap()));
            let left = async {
                loop {
                    let stages = services.meta_store.iceberg_stages().await.unwrap();
                    if stages.len() == 1 {
                        return stages[0].get_row().key().clone();
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let left = tokio::time::timeout(Duration::from_secs(10), left).await;
            assert_eq!(left.unwrap(), "there");
            Ok(())
        };
        Config::test("iceberg_stage_store").start_test(test).await;
    }

    #[test]
    fn newer_parts_are_used() {
        let stage = |id: u64, steps: &str, parts: &[&str]| {
            let parts = parts.iter().map(|part| part.to_string()).collect();
            let stage = IcebergStage::new(id.to_string(), id.to_string(), String::new(), 1);
            IdRow::new(id, stage.with_parts(steps.to_string(), parts))
        };
        let found = vec![
            stage(1, "s", &["1", "2"]),
            stage(2, "s", &["2", "3"]),
            stage(3, "s", &["3", "4"]),
            stage(4, "s", &["5"]),
            stage(5, "t", &["1"]),
        ];
        let needed = |splits: &[&str]| {
            let splits = splits.iter().map(|split| split.to_string()).collect();
            let needed = needed_parts(found.clone(), HashMap::from([("s".to_string(), splits)]));
            needed.iter().map(|s| s.get_id()).collect::<Vec<_>>()
        };
        assert_eq!(needed(&["1", "2", "3"]), [3, 2, 1]);
        assert_eq!(needed(&["2", "3"]), [3, 2]);
        assert_eq!(needed(&["3", "4", "6"]), [3]);
        assert!(needed(&["6"]).is_empty());
    }

    #[test]
    fn old_stages_go_first() {
        let now = Utc::now();
        let stage = |id: u64, size, minutes| {
            let stage = IcebergStage::new(id.to_string(), id.to_string(), String::new(), size);
            IdRow::new(
                id,
                stage.with_used_at(now - chrono::Duration::minutes(minutes)),
            )
        };
        let stages = vec![stage(1, 10, 50), stage(2, 10, 5), stage(3, 10, 20)];
        let old = |size, minutes: u64| {
            let mut old = old_stages(stages.clone(), size, Duration::from_secs(minutes * 60), now);
            old.sort();
            old
        };
        assert_eq!(old(100, 100), Vec::<u64>::new());
        assert_eq!(old(20, 100), [1]);
        assert_eq!(old(10, 100), [1, 3]);
        assert_eq!(old(100, 30), [1]);
        assert_eq!(old(0, 100), [1, 2, 3]);
    }

    #[tokio::test]
    async fn a_kept_result_does_not_wait_for_downloads_of_jobs() {
        let test = async |services: CubeServices| {
            let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
            let space = SpoolSpace::new(u64::MAX);
            let (meta_store, day) = (services.meta_store.clone(), Duration::from_secs(86400));
            let kept = StageStore::new(meta_store, remote_fs, 1 << 20, day, day, space.clone());
            let task = StageTask {
                key: "k".to_string(),
                run_id: "r".to_string(),
                inputs: "i".to_string(),
                kept: None,
                is_wanted: false,
                parts: None,
                can_keep: true,
                shared: None,
            };
            let spool = Spool::new(1, &TaskContext::default(), &space, false).unwrap();
            let file = spool.complete(HashMap::new()).unwrap().unwrap();
            let size = file.size;
            kept.upload(task, file.path().unwrap(), size, vec![])
                .await?;

            block_jobs(&services, vec![remote_path("r")]).await?;
            let stored = KeptFile {
                key: "k".to_string(),
                run_id: "r".to_string(),
                size,
            };
            tokio::time::timeout(Duration::from_secs(60), kept.open(&stored))
                .await
                .expect("a kept result waits for downloads of jobs")
                .unwrap();
            Ok(())
        };
        Config::test("kept_result_before_jobs")
            .start_with_injector_override(add_slow_downloads, test)
            .await;
    }
}
