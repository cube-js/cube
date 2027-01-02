pub mod cleanup;
pub mod gcs;
pub mod local_disk;
pub mod minio;
pub mod queue;
pub mod s3;

use crate::config::injection::DIService;
use crate::di_service;
use crate::util::lock::acquire_lock;
use crate::CubeError;
use ::s3::Bucket;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion::cube_ext;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::FutureExt;
use log::debug;
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Debug;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use tempfile::{NamedTempFile, PathPersistError};
use tokio::fs;
use tokio::sync::{Mutex, RwLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteFile {
    pub remote_path: String,
    pub updated: DateTime<Utc>,
    pub file_size: u64,
}

impl RemoteFile {
    pub fn remote_path(&self) -> &str {
        self.remote_path.as_str()
    }

    pub fn updated(&self) -> &DateTime<Utc> {
        &self.updated
    }
}

#[cuberpc::service]
pub trait RemoteFs: DIService + Send + Sync + Debug {
    /// Use this path to prepare files for upload. Writing into `local_path()` directly can result
    /// in files being deleted by the background cleanup process, see `QueueRemoteFs::cleanup_loop`.
    async fn temp_upload_path(&self, remote_path: String) -> Result<String, CubeError>;

    /// Convention is to use this directory for creating files to be uploaded later.
    async fn uploads_dir(&self) -> Result<String, CubeError>;

    /// Check existance and size of uploaded file. Raise error if file doesn't exists or has wrong
    /// size
    async fn check_upload_file(
        &self,
        remote_path: String,
        expected_size: u64,
    ) -> Result<(), CubeError>;

    /// In addition to uploading this file to the remote filesystem, this function moves the file
    /// from `temp_upload_path` to `self.local_path(remote_path)` on the local file system.
    async fn upload_file(
        &self,
        temp_upload_path: String,
        remote_path: String,
    ) -> Result<u64, CubeError>;

    async fn download_file(
        &self,
        remote_path: String,
        expected_file_size: Option<u64>,
    ) -> Result<String, CubeError>;

    async fn delete_file(&self, remote_path: String) -> Result<(), CubeError>;

    async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError>;

    async fn list_with_metadata(&self, remote_prefix: String)
        -> Result<Vec<RemoteFile>, CubeError>;

    async fn local_path(&self) -> Result<String, CubeError>;

    async fn local_file(&self, remote_path: String) -> Result<String, CubeError>;
}

/// Directory of the Iceberg tables that Cube Store keeps in its own storage. Nothing in there is
/// known to the metastore by file name.
pub const ICEBERG_TABLES_DIR: &str = "iceberg-tables";

/// Where Iceberg tables go in the storage of a `RemoteFs`.
#[derive(Clone, PartialEq)]
pub struct IcebergLocation {
    /// URL of `ICEBERG_TABLES_DIR`.
    pub url: String,
    pub access: IcebergAccess,
}

/// What files of Iceberg tables are opened with.
#[derive(Clone)]
pub enum IcebergAccess {
    /// Settings for a client of the Iceberg library, with the current credentials. The library makes
    /// a client for each file, so credentials that have to be exchanged for a token don't belong here.
    Properties(HashMap<String, String>),
    /// A client for the whole bucket that replaces its credentials itself.
    Client(Arc<dyn ObjectStore>),
}

impl PartialEq for IcebergAccess {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Properties(a), Self::Properties(b)) => a == b,
            (Self::Client(a), Self::Client(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl IcebergLocation {
    /// `key` is the one of `ICEBERG_TABLES_DIR` in the bucket. `client` has to be the same one in
    /// each call, or files are opened again.
    pub fn with_client(
        scheme: &str,
        bucket: &str,
        key: &str,
        client: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            url: Self::url_of(scheme, bucket, key),
            access: IcebergAccess::Client(client),
        }
    }

    /// The storage client drops repeated slashes of a key, which a sub path can bring. With them,
    /// listed files would have other names than in the metadata of tables.
    fn url_of(scheme: &str, bucket: &str, key: &str) -> String {
        let key = key
            .split('/')
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        format!("{}://{}/{}", scheme, bucket, key)
    }

    /// `key` is the one of `ICEBERG_TABLES_DIR` in the bucket.
    fn in_s3(bucket: &Bucket, key: &str, path_style: bool) -> Result<Self, CubeError> {
        let region = match bucket.region.to_string() {
            region if region.is_empty() => "us-east-1".to_string(),
            region => region,
        };
        let host = bucket.region.host();
        let endpoint = format!("{}://{}", bucket.scheme(), host.trim_end_matches('/'));
        let mut properties = HashMap::from([
            ("s3.region", region),
            ("s3.endpoint", endpoint),
            ("s3.path-style-access", path_style.to_string()),
            // Credentials come from here only, not from the environment or the machine.
            ("s3.disable-config-load", "true".to_string()),
            ("s3.disable-ec2-metadata", "true".to_string()),
        ]);
        let credentials = &bucket.credentials;
        let token = credentials.session_token.as_ref();
        for (name, value) in [
            ("s3.access-key-id", credentials.access_key.as_ref()),
            ("s3.secret-access-key", credentials.secret_key.as_ref()),
            (
                "s3.session-token",
                token.or(credentials.security_token.as_ref()),
            ),
        ] {
            if let Some(value) = value {
                properties.insert(name, value.clone());
            }
        }
        match bucket.server_side_encryption.as_deref() {
            None => {}
            Some("AES256") => drop(properties.insert("s3.sse.type", "s3".to_string())),
            Some("aws:kms") => drop(properties.insert("s3.sse.type", "kms".to_string())),
            Some(x) => {
                return Err(CubeError::user(format!(
                    "Iceberg tables can't be stored with the encryption '{}' of CUBESTORE_S3_SSE",
                    x
                )))
            }
        }
        Ok(Self {
            url: Self::url_of("s3", &bucket.name, key),
            access: IcebergAccess::Properties(
                properties
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value))
                    .collect(),
            ),
        })
    }
}

/// This has `RemoteFs` methods that can't be used in a cuberpc::service.
#[async_trait]
pub trait ExtendedRemoteFs: DIService + RemoteFs {
    /// Like `Remotefs::list` but returns the resulting set of strings with a Stream of filenames in
    /// pages.  Note that the default implementation returns all the pages in a single batch.
    async fn list_by_page(
        &self,
        remote_prefix: String,
    ) -> Result<BoxStream<'static, Result<Vec<String>, CubeError>>, CubeError> {
        // Note, this implementation doesn't actually paginate.
        let list: Vec<String> = self.list(remote_prefix).await?;

        let stream: BoxStream<_> = if list.is_empty() {
            Box::pin(futures::stream::empty())
        } else {
            Box::pin(futures::stream::once(async { Ok(list) }))
        };
        Ok(stream)
    }

    /// Where Iceberg tables go that are created without a source. Called for each file that is
    /// opened, so it has to be fast.
    fn iceberg_location(&self) -> Result<IcebergLocation, CubeError> {
        Err(CubeError::user(
            "Iceberg tables can't be created in this type of storage. Use a source created with CREATE SOURCE OR UPDATE ... AS 'iceberg'."
                .to_string(),
        ))
    }
}

pub struct CommonRemoteFsUtils;

impl CommonRemoteFsUtils {
    ///
    /// Use this path to prepare files for upload. Writing into `local_path()` directly can result
    /// in files being deleted by the background cleanup process, see `QueueRemoteFs::cleanup_loop`.
    pub async fn temp_upload_path(
        remote_fs: &dyn RemoteFs,
        remote_path: String,
    ) -> Result<String, CubeError> {
        // Putting files into a subdirectory prevents cleanups from removing them.
        remote_fs
            .local_file(format!("uploads/{}", remote_path))
            .await
    }

    /// Convention is to use this directory for creating files to be uploaded later.
    pub async fn uploads_dir(remote_fs: &dyn RemoteFs) -> Result<String, CubeError> {
        // Call to `temp_upload_path` ensures we created the uploads dir.
        let file_in_dir = remote_fs
            .temp_upload_path("never_created_remote_fs_file".to_string())
            .await?;
        Ok(Path::new(&file_in_dir)
            .parent()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned())
    }
    /// Check existance and size of uploaded file. Raise error if file doesn't exists or has wrong
    /// size
    pub async fn check_upload_file(
        remote_fs: &dyn RemoteFs,
        remote_path: String,
        expected_size: u64,
    ) -> Result<(), CubeError> {
        match remote_fs.list_with_metadata(remote_path.clone()).await {
            Ok(list) => {
                let list_res = list.iter().next().ok_or(CubeError::internal(
                        format!("File {} can't be listed after upload. Either there's Cube Store cluster misconfiguration, or storage can't provide the required consistency.", remote_path),
                        ));
                match list_res {
                    Ok(file) => {
                        if file.file_size != expected_size {
                            Err(CubeError::internal(format!(
                                        "File sizes for {} doesn't match after upload. Expected to be {} but {} uploaded",
                                        remote_path,
                                        expected_size,
                                        file.file_size
                                        )))
                        } else {
                            Ok(())
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }
}

/// Resolves `remote_path` under `root`. Remote paths reach here from clients (upload names,
/// `temp://` import locations), so a path that could resolve outside `root` is rejected.
pub fn join_remote_path(root: &Path, remote_path: &str) -> Result<PathBuf, CubeError> {
    let relative = Path::new(remote_path);
    let is_contained = relative
        .components()
        .all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
    if remote_path.is_empty() || !is_contained {
        return Err(CubeError::user(format!(
            "Invalid remote path: {:?}",
            remote_path
        )));
    }
    Ok(root.join(relative))
}

pub fn ensure_temp_file_is_dropped(path: String) {
    if std::fs::metadata(path.clone()).is_ok() {
        if let Err(e) = std::fs::remove_file(path) {
            log::error!("Error during cleaning up temp file: {}", e);
        }
    }
}

#[derive(Debug)]
pub struct LocalDirRemoteFs {
    _remote_dir_for_debug: Option<PathBuf>,
    remote_dir: RwLock<Option<PathBuf>>,
    iceberg_dir: PathBuf,
    dir: PathBuf,
    dir_delete_mut: Mutex<()>,
}

impl LocalDirRemoteFs {
    pub fn new(remote_dir: Option<PathBuf>, dir: PathBuf) -> Arc<LocalDirRemoteFs> {
        Arc::new(LocalDirRemoteFs {
            _remote_dir_for_debug: remote_dir.clone(),
            iceberg_dir: remote_dir.as_ref().unwrap_or(&dir).join(ICEBERG_TABLES_DIR),
            remote_dir: RwLock::new(remote_dir),
            dir,
            dir_delete_mut: Mutex::new(()),
        })
    }

    pub fn new_noop(dir: PathBuf) -> Arc<LocalDirRemoteFs> {
        Arc::new(LocalDirRemoteFs {
            _remote_dir_for_debug: None,
            iceberg_dir: dir.join(ICEBERG_TABLES_DIR),
            remote_dir: RwLock::new(None),
            dir,
            dir_delete_mut: Mutex::new(()),
        })
    }

    pub async fn drop_local_path(&self) -> Result<(), CubeError> {
        Ok(fs::remove_dir_all(&*self.dir).await?)
    }
}

di_service!(LocalDirRemoteFs, [RemoteFs, ExtendedRemoteFs]);
di_service!(RemoteFsRpcClient, [RemoteFs]);

#[async_trait]
impl RemoteFs for LocalDirRemoteFs {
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
        temp_upload_path: String,
        remote_path: String,
    ) -> Result<u64, CubeError> {
        let mut has_remote = false;
        if let Some(remote_dir) = self.remote_dir.write().await.as_ref() {
            has_remote = true;
            debug!("Uploading {}", remote_path);
            let dest = join_remote_path(&remote_dir, &remote_path)?;
            fs::create_dir_all(dest.parent().unwrap())
                .await
                .map_err(|e| {
                    CubeError::internal(format!(
                        "Create dir {}: {}",
                        dest.parent().as_ref().unwrap().to_string_lossy(),
                        e
                    ))
                })?;
            fs::copy(&temp_upload_path, dest.clone())
                .await
                .map_err(|e| {
                    CubeError::internal(format!(
                        "Copy {} -> {}: {}",
                        temp_upload_path,
                        dest.to_string_lossy(),
                        e
                    ))
                })?;
        }
        if has_remote {
            let size = fs::metadata(&temp_upload_path).await?.len();
            self.check_upload_file(remote_path.clone(), size).await?;
        }

        let local_path = join_remote_path(&self.dir, &remote_path)?;

        if Path::new(&temp_upload_path) != local_path {
            fs::create_dir_all(local_path.parent().unwrap())
                .await
                .map_err(|e| {
                    CubeError::internal(format!(
                        "Create dir {}: {}",
                        local_path.parent().as_ref().unwrap().to_string_lossy(),
                        e
                    ))
                })?;
            fs::rename(&temp_upload_path, local_path.clone())
                .await
                .map_err(|e| {
                    CubeError::internal(format!(
                        "Rename {} -> {}: {}",
                        temp_upload_path,
                        local_path.to_string_lossy(),
                        e
                    ))
                })?;
        }
        Ok(fs::metadata(local_path).await?.len())
    }

    async fn download_file(
        &self,
        remote_path: String,
        _expected_file_size: Option<u64>,
    ) -> Result<String, CubeError> {
        let mut local_file = join_remote_path(&self.dir, &remote_path)?;
        let local_dir = local_file.parent().unwrap();
        let downloads_dir = local_dir.join("downloads");
        fs::create_dir_all(&downloads_dir).await?;
        if !local_file.exists() {
            debug!("Downloading {}", remote_path);
            if let Some(remote_dir) = self.remote_dir.write().await.as_ref() {
                let temp_path =
                    cube_ext::spawn_blocking(move || NamedTempFile::new_in(downloads_dir))
                        .await??
                        .into_temp_path();
                fs::copy(join_remote_path(&remote_dir, &remote_path)?, &temp_path)
                    .await
                    .map_err(|e| {
                        CubeError::internal(format!(
                            "Error during downloading of {}: {}",
                            remote_path, e
                        ))
                    })?;
                local_file =
                    cube_ext::spawn_blocking(move || -> Result<PathBuf, PathPersistError> {
                        temp_path.persist(&local_file)?;
                        Ok(local_file)
                    })
                    .await??;
            } else {
                return Err(CubeError::internal(format!(
                    "File not found: {}",
                    local_file.as_os_str().to_string_lossy()
                )));
            }
        }
        Ok(local_file.into_os_string().into_string().unwrap())
    }

    async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
        debug!("Deleting {}", remote_path);
        {
            if let Some(remote_dir) = self.remote_dir.write().await.as_ref() {
                let remote = join_remote_path(&remote_dir, &remote_path)?;
                if fs::metadata(remote.clone()).await.is_ok() {
                    fs::remove_file(remote.clone()).await?;
                    Self::remove_empty_paths(remote_dir.clone(), remote.clone()).await?;
                }
            }
        }

        let _local_guard = acquire_lock("delete file", self.dir_delete_mut.lock()).await?;
        let local = join_remote_path(&self.dir, &remote_path)?;
        if fs::metadata(local.clone()).await.is_ok() {
            fs::remove_file(local.clone()).await?;
            LocalDirRemoteFs::remove_empty_paths(self.dir.as_path().to_path_buf(), local.clone())
                .await?;
        }

        Ok(())
    }

    async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
        Ok(self
            .list_with_metadata(remote_prefix)
            .await?
            .into_iter()
            .map(|f| f.remote_path)
            .collect::<Vec<_>>())
    }

    async fn list_with_metadata(
        &self,
        remote_prefix: String,
    ) -> Result<Vec<RemoteFile>, CubeError> {
        let remote_dir = self.remote_dir.read().await.as_ref().cloned();
        let result = Self::list_recursive(
            remote_dir.clone().unwrap_or(self.dir.clone()),
            remote_prefix.to_string(),
        )
        .await?;
        Ok(result)
    }

    async fn local_path(&self) -> Result<String, CubeError> {
        Ok(self.dir.to_str().unwrap().to_owned())
    }

    async fn local_file(&self, remote_path: String) -> Result<String, CubeError> {
        let buf = join_remote_path(&self.dir, &remote_path)?;
        fs::create_dir_all(buf.parent().unwrap()).await?;
        Ok(buf.to_str().unwrap().to_string())
    }
}

#[async_trait]
impl ExtendedRemoteFs for LocalDirRemoteFs {
    fn iceberg_location(&self) -> Result<IcebergLocation, CubeError> {
        let dir = std::path::absolute(&self.iceberg_dir)?;
        Ok(IcebergLocation {
            url: format!("file://{}", dir.display()),
            access: IcebergAccess::Properties(HashMap::new()),
        })
    }
}

impl LocalDirRemoteFs {
    fn remove_empty_paths_boxed(
        root: PathBuf,
        path: PathBuf,
    ) -> BoxFuture<'static, Result<(), CubeError>> {
        async move { Self::remove_empty_paths(root, path).await }.boxed()
    }

    pub async fn remove_empty_paths(root: PathBuf, path: PathBuf) -> Result<(), CubeError> {
        if let Some(parent_path) = path.parent() {
            let mut dir = fs::read_dir(parent_path).await?;
            if !parent_path
                .as_os_str()
                .to_string_lossy()
                .contains("temp-uploads")
                && dir.next_entry().await?.is_none()
            {
                fs::remove_dir(parent_path).await.map_err(|e| {
                    CubeError::internal(format!(
                        "Error during removal of empty path '{}': {}",
                        parent_path.as_os_str().to_string_lossy(),
                        e
                    ))
                })?;
            }
            if root != parent_path.to_path_buf() {
                return Ok(Self::remove_empty_paths_boxed(root, parent_path.to_path_buf()).await?);
            }
        }
        Ok(())
    }

    pub async fn list_recursive(
        remote_dir: PathBuf,
        remote_prefix: String,
    ) -> Result<Vec<RemoteFile>, CubeError> {
        let mut result_builder = Vec::new();
        // Other directories can have many more files.
        let (dir, mut relative_prefix) = match remote_prefix.rsplit_once('/') {
            Some((directory, _)) if !directory.is_empty() => {
                (join_remote_path(&remote_dir, directory)?, directory.into())
            }
            _ => (remote_dir, PathBuf::new()),
        };
        Self::list_recursive_helper(
            dir,
            remote_prefix,
            &mut result_builder,
            &mut relative_prefix,
        )
        .await?;
        Ok(result_builder)
    }

    fn list_recursive_boxed_helper<'a>(
        dir: PathBuf,
        remote_prefix: String,
        result_builder: &'a mut Vec<RemoteFile>,
        relative_prefix: &'a mut PathBuf,
    ) -> BoxFuture<'a, Result<(), CubeError>> {
        async move {
            Self::list_recursive_helper(dir, remote_prefix, result_builder, relative_prefix).await
        }
        .boxed()
    }

    async fn list_recursive_helper(
        dir: PathBuf,
        remote_prefix: String,
        result_builder: &mut Vec<RemoteFile>,
        relative_prefix: &mut PathBuf,
    ) -> Result<(), CubeError> {
        if fs::metadata(dir.clone()).await.is_err() {
            return Ok(());
        }
        if let Ok(mut dir) = fs::read_dir(dir).await {
            while let Ok(Some(file)) = dir.next_entry().await {
                if let Ok(true) = file.file_type().await.map(|r| r.is_dir()) {
                    relative_prefix.push(file.file_name());
                    Self::list_recursive_boxed_helper(
                        file.path(),
                        remote_prefix.to_string(),
                        result_builder,
                        relative_prefix,
                    )
                    .await?;
                    relative_prefix.pop();
                } else {
                    let relative_path = relative_prefix.join(file.file_name());
                    let relative_name = relative_path.to_str().unwrap();
                    if !relative_name.starts_with(&remote_prefix) {
                        continue;
                    }
                    if let Ok(metadata) = file.metadata().await {
                        result_builder.push(RemoteFile {
                            remote_path: relative_name.to_string(),
                            updated: DateTime::from(metadata.modified()?),
                            file_size: metadata.len(),
                        });
                    }
                }
            }
        }
        Ok(())
    }
}

// CI sets CUBESTORE_TEST_AWS_S3 with a GitHub OIDC session in AWS_*; S3RemoteFs falls back to it.
// A test that checks this has to be listed in rust-cubestore-master.yml, or it never runs against S3.
#[cfg(test)]
pub(crate) fn aws_s3_tests_enabled() -> bool {
    std::env::var("CUBESTORE_AWS_ACCESS_KEY_ID").is_ok()
        || std::env::var("CUBESTORE_TEST_AWS_S3").is_ok()
}

#[cfg(test)]
mod tests {
    use super::gcs::GCSRemoteFs;
    use super::minio::MINIORemoteFs;
    use super::s3::S3RemoteFs;
    use super::*;
    use crate::config::init_test_logger;
    use std::io::prelude::*;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::{env, fs};
    use uuid::Uuid;

    #[derive(Clone)]
    struct NameMaker {
        prefix: String,
    }

    impl NameMaker {
        pub fn new(prefix: String) -> Self {
            Self { prefix }
        }
        pub fn name(&self, name: &str) -> String {
            format!("{}{}", self.prefix, name)
        }
    }

    fn get_test_local_dir(fs_name: &str) -> PathBuf {
        env::current_dir()
            .unwrap()
            .join(".cubestore")
            .join("fs-test")
            .join(fs_name)
    }

    fn clear_test_dir(fs_name: &str) {
        let _ = fs::remove_dir_all(get_test_local_dir(fs_name));
    }

    async fn create_and_upload_file(
        remote_fs: &Arc<dyn RemoteFs>,
        remote_file: &str,
    ) -> Result<String, CubeError> {
        let temp_upload_path = remote_fs.temp_upload_path(remote_file.to_string()).await?;
        let mut file = fs::File::create(&temp_upload_path).unwrap();
        file.write_all(b"test").unwrap();
        remote_fs
            .upload_file(temp_upload_path.clone(), remote_file.to_string())
            .await?;

        Ok(temp_upload_path)
    }

    async fn test_remote_filesystem(
        remote_fs: Arc<dyn RemoteFs>,
        local_dir: &Path,
        name_maker: NameMaker,
        download_test: bool,
    ) {
        assert_eq!(
            remote_fs.local_path().await.unwrap(),
            local_dir.to_str().unwrap()
        );

        let local_file = remote_fs
            .local_file("test.tst".to_string())
            .await
            .ok()
            .unwrap();
        assert_eq!(local_file, local_dir.join("test.tst").to_str().unwrap());

        let local_file_path = Path::new("test_dir")
            .join("test.tst")
            .to_str()
            .unwrap()
            .to_owned();
        let local_file = remote_fs
            .local_file(local_file_path.to_string())
            .await
            .unwrap();

        assert_eq!(
            local_file,
            local_dir.join(local_file_path).to_str().unwrap()
        );

        assert!(local_dir.join("test_dir").is_dir());

        let root_files = vec![name_maker.name("test-1.txt"), name_maker.name("test-2.txt")];
        let subdir_files = vec![
            name_maker.name("subdir/test-1.txt"),
            name_maker.name("subdir/test-2.txt"),
        ];

        for filename in root_files.iter().chain(subdir_files.iter()) {
            let temp_upload_path = create_and_upload_file(&remote_fs, filename).await.unwrap();

            assert!(!Path::new(&temp_upload_path).is_file());
            assert!(local_dir.join(filename).is_file());
        }

        let mut remote_list = remote_fs.list(name_maker.name("test-")).await.unwrap();
        remote_list.sort();
        remote_list
            .iter()
            .zip(root_files.iter())
            .for_each(|(list_name, origin_name)| {
                assert_eq!(list_name, origin_name);
            });

        let mut remote_list = remote_fs.list(name_maker.name("subdir/")).await.unwrap();
        remote_list.sort();
        remote_list
            .iter()
            .zip(subdir_files.iter())
            .for_each(|(list_name, origin_name)| {
                assert_eq!(list_name, origin_name);
            });

        let mut remote_list = remote_fs
            .list_with_metadata(name_maker.name("test"))
            .await
            .unwrap();

        remote_list.sort_by(|a, b| a.remote_path().partial_cmp(b.remote_path()).unwrap());

        remote_list
            .iter()
            .zip(root_files.iter())
            .for_each(|(list_file, origin_name)| {
                assert_eq!(&list_file.remote_path, origin_name);
            });

        if download_test {
            root_files.iter().for_each(|filename| {
                fs::remove_file(local_dir.join(filename)).unwrap();
            });
            fs::remove_dir_all(local_dir.join(name_maker.name("subdir"))).unwrap();

            for filename in root_files.iter().chain(subdir_files.iter()) {
                assert!(!local_dir.join(filename).is_file());
                remote_fs
                    .download_file(filename.clone(), None)
                    .await
                    .unwrap();
                assert!(local_dir.join(filename).is_file());
            }
        }

        for filename in root_files.iter().chain(subdir_files.iter()) {
            assert!(local_dir.join(&filename).is_file());
            assert_eq!(
                &remote_fs.list(filename.clone()).await.unwrap()[0],
                filename
            );

            remote_fs.delete_file(filename.clone()).await.unwrap();

            assert!(!local_dir.join(&filename).is_file());
            assert!(&remote_fs.list(filename.clone()).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn local_dir_lists_files_by_prefix() -> Result<(), CubeError> {
        let root = tempfile::tempdir()?;
        for file in ["a.x", "d/a.x", "d/ab.x", "d/b.x", "d/a/c.x", "da/a.x"] {
            let path = root.path().join(file);
            std::fs::create_dir_all(path.parent().unwrap())?;
            std::fs::write(path, file)?;
        }
        let remote_fs = LocalDirRemoteFs::new(None, root.path().to_path_buf());
        for (prefix, expected) in [
            (
                "",
                vec!["a.x", "d/a.x", "d/a/c.x", "d/ab.x", "d/b.x", "da/a.x"],
            ),
            ("d", vec!["d/a.x", "d/a/c.x", "d/ab.x", "d/b.x", "da/a.x"]),
            ("d/", vec!["d/a.x", "d/a/c.x", "d/ab.x", "d/b.x"]),
            ("d/a", vec!["d/a.x", "d/a/c.x", "d/ab.x"]),
            ("d/a/", vec!["d/a/c.x"]),
            ("d/b.x", vec!["d/b.x"]),
            ("none/a", vec![]),
        ] {
            let mut files = remote_fs.list(prefix.to_string()).await?;
            files.sort();
            assert_eq!(files, expected, "{}", prefix);
        }
        Ok(())
    }

    #[tokio::test]
    async fn local_dir() {
        clear_test_dir("local");
        let local_path = get_test_local_dir("local");
        let remote_fs = LocalDirRemoteFs::new(None, local_path.clone());

        let name_maker = NameMaker::new("".to_string());
        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), false).await;

        let local_upstream = get_test_local_dir("local-upstream");

        clear_test_dir("local");
        clear_test_dir("local-upstream");

        let remote_fs = LocalDirRemoteFs::new(Some(local_upstream.clone()), local_path.clone());

        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("local");
        clear_test_dir("local-upstream");
    }

    #[test]
    fn join_remote_path_rejects_escaping_paths() {
        let root = Path::new("/data");
        assert_eq!(
            join_remote_path(root, "temp-uploads/a.csv.gz").unwrap(),
            PathBuf::from("/data/temp-uploads/a.csv.gz")
        );
        for bad in [
            "",
            "..",
            "../etc/passwd",
            "temp-uploads/../../etc/passwd",
            "temp-uploads/..",
            "/etc/passwd",
        ] {
            assert!(join_remote_path(root, bad).is_err(), "accepted {:?}", bad);
        }
    }

    #[tokio::test]
    async fn local_dir_rejects_traversal() {
        let base = get_test_local_dir("local-traversal");
        let _ = fs::remove_dir_all(&base);
        let local_dir = base.join("local");
        let remote_dir = base.join("remote");
        fs::create_dir_all(&local_dir).unwrap();
        fs::create_dir_all(&remote_dir).unwrap();
        let remote_fs = LocalDirRemoteFs::new(Some(remote_dir.clone()), local_dir.clone());

        let escape = "temp-uploads/../../escaped.txt".to_string();
        let temp_upload = local_dir.join("upload.tmp");
        fs::write(&temp_upload, "payload").unwrap();
        assert!(remote_fs
            .upload_file(temp_upload.to_str().unwrap().to_string(), escape.clone())
            .await
            .is_err());
        assert!(!base.join("escaped.txt").exists());
        assert!(temp_upload.exists());

        let victim = base.join("victim.txt");
        fs::write(&victim, "keep").unwrap();
        let victim_path = "temp-uploads/../../victim.txt".to_string();
        assert!(remote_fs.delete_file(victim_path.clone()).await.is_err());
        assert!(victim.exists());
        assert!(remote_fs
            .download_file(victim_path.clone(), None)
            .await
            .is_err());
        assert!(remote_fs.local_file(victim_path).await.is_err());

        fs::remove_dir_all(&base).unwrap();
    }

    #[tokio::test]
    async fn aws_s3() -> Result<(), CubeError> {
        if !aws_s3_tests_enabled() {
            return Ok(());
        }

        init_test_logger().await;
        let region = "us-west-2".to_string();
        let bucket_name = "cube-store-ci-test".to_string();

        clear_test_dir("aws_s3");
        let local_path = get_test_local_dir("aws_s3");

        let remote_fs = S3RemoteFs::new(
            local_path.clone(),
            region.clone(),
            bucket_name.clone(),
            None,
        )?;

        let name_maker = NameMaker::new(Uuid::new_v4().to_string());
        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("aws_s3");

        let remote_fs = S3RemoteFs::new(
            local_path.clone(),
            region.clone(),
            bucket_name.clone(),
            Some("remotefs_test_subpathdir".to_string()),
        )
        .unwrap();

        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("aws_s3");
        Ok(())
    }

    #[test]
    fn iceberg_location_in_s3() {
        let credentials = ::s3::creds::Credentials {
            access_key: Some("key".to_string()),
            secret_key: Some("secret".to_string()),
            security_token: Some("token".to_string()),
            session_token: None,
            expiration: None,
        };
        let region = "eu-west-1".parse().unwrap();
        let mut bucket = Bucket::new("bucket", region, credentials).unwrap();
        bucket.set_server_side_encryption(Some("aws:kms".to_string()));
        let location = IcebergLocation::in_s3(&bucket, "/tenant//iceberg-tables", false).unwrap();
        assert_eq!(location.url, "s3://bucket/tenant/iceberg-tables");
        let expected = [
            ("s3.region", "eu-west-1"),
            ("s3.endpoint", "https://s3-eu-west-1.amazonaws.com"),
            ("s3.path-style-access", "false"),
            ("s3.disable-config-load", "true"),
            ("s3.disable-ec2-metadata", "true"),
            ("s3.access-key-id", "key"),
            ("s3.secret-access-key", "secret"),
            ("s3.session-token", "token"),
            ("s3.sse.type", "kms"),
        ];
        let expected = expected.map(|(name, value)| (name.to_string(), value.to_string()));
        let expected = IcebergAccess::Properties(expected.into());
        assert!(location.access == expected);

        bucket.set_server_side_encryption(Some("aws:kms:dsse".to_string()));
        assert!(IcebergLocation::in_s3(&bucket, "iceberg-tables", false).is_err());
    }

    #[tokio::test]
    async fn minio_remote_fs() -> Result<(), CubeError> {
        if env::var("CUBESTORE_MINIO_ACCESS_KEY_ID").is_err() {
            return Ok(());
        }

        init_test_logger().await;
        let bucket_name = "cube-store-ci-test".to_string();

        clear_test_dir("minio_remote_fs");
        let local_path = get_test_local_dir("minio_remote_fs");

        let remote_fs = MINIORemoteFs::new(local_path.clone(), bucket_name.clone(), None)?;

        let name_maker = NameMaker::new(Uuid::new_v4().to_string());
        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("aws_s3");

        let remote_fs = MINIORemoteFs::new(
            local_path.clone(),
            bucket_name.clone(),
            Some("remotefs_test_subpathdir".to_string()),
        )
        .unwrap();

        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("aws_s3");
        Ok(())
    }

    #[tokio::test]
    async fn gcp_remote_fs() -> Result<(), CubeError> {
        if env::var("CUBESTORE_GCP_CREDENTIALS").is_err() {
            return Ok(());
        }

        init_test_logger().await;
        let bucket_name = "cube-store-ci-test-v2".to_string();

        clear_test_dir("gcp_remote_fs");
        let local_path = get_test_local_dir("gcp_remote_fs");

        let remote_fs = GCSRemoteFs::new(local_path.clone(), bucket_name.clone(), None)?;

        let name_maker = NameMaker::new(Uuid::new_v4().to_string());
        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("gcp_remote_fs");

        let remote_fs = GCSRemoteFs::new(
            local_path.clone(),
            bucket_name.clone(),
            Some("remotefs_test_subpathdir".to_string()),
        )
        .unwrap();

        test_remote_filesystem(remote_fs, local_path.as_ref(), name_maker.clone(), true).await;

        clear_test_dir("gcp_remote_fs");
        Ok(())
    }
}
