use crate::app_metrics;
use crate::di_service;
use crate::remotefs::ExtendedRemoteFs;
use crate::remotefs::{
    join_remote_path, CommonRemoteFsUtils, IcebergAccess, IcebergLocation, LocalDirRemoteFs,
    RemoteFile, RemoteFs, ICEBERG_TABLES_DIR,
};
use crate::util::lock::acquire_lock;
use crate::CubeError;
use async_trait::async_trait;
use cloud_storage::Object;
use datafusion::cube_ext;
use futures::{Stream, StreamExt};
use log::{debug, info};
use regex::{NoExpand, Regex};
use std::fmt;
use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Once, OnceLock};
use std::task::Poll;
use std::time::SystemTime;
use tempfile::{NamedTempFile, PathPersistError};
use tokio::fs;
use tokio::fs::File;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio_util::codec::{BytesCodec, FramedRead};

static INIT_CREDENTIALS: Once = Once::new();
fn ensure_credentials_init() {
    // The cloud storage library uses env vars to get access tokens.
    // We decided CubeStore needs its own alias for it, so rewrite and hope no one read it before.
    // TODO: switch to something that allows to configure without env vars.
    // TODO: remove `SERVICE_ACCOUNT` completely.
    INIT_CREDENTIALS.call_once(|| {
        let mut creds_json = None;
        if let Ok(c) = std::env::var("CUBESTORE_GCP_CREDENTIALS") {
            match decode_credentials(&c) {
                Ok(s) => creds_json = Some((s, "CUBESTORE_GCP_CREDENTIALS".to_string())),
                Err(e) => log::error!("Could not decode 'CUBESTORE_GCP_CREDENTIALS': {}", e),
            }
        }
        let mut creds_path = match std::env::var("CUBESTORE_GCP_KEY_FILE") {
            Ok(s) => Some((s, "CUBESTORE_GCP_KEY_FILE".to_string())),
            Err(_) => None,
        };

        // TODO: this handles deprecated variable names, remove them.
        for (var, is_path) in &[
            ("SERVICE_ACCOUNT", true),
            ("GOOGLE_APPLICATION_CREDENTIALS", true),
            ("SERVICE_ACCOUNT_JSON", false),
            ("GOOGLE_APPLICATION_CREDENTIALS_JSON", false),
        ] {
            for var in &[&format!("CUBESTORE_GCP_{}", var), *var] {
                if let Ok(var_value) = std::env::var(&var) {
                    let (upgrade_var, read_value) = if *is_path {
                        ("CUBESTORE_GCP_KEY_FILE", &mut creds_path)
                    } else {
                        ("CUBESTORE_GCP_CREDENTIALS", &mut creds_json)
                    };

                    match read_value {
                        None => {
                            *read_value = Some((var_value, var.to_string()));
                            log::warn!(
                                "Environment variable '{}' is deprecated and will be ignored in future versions, use '{}' instead",
                                var,
                                upgrade_var
                            );
                        }
                        Some((prev_val, prev_var)) => {
                            if prev_val != &var_value {
                                log::warn!(
                                    "Values of '{}' and '{}' differ, preferring the latter",
                                    var,
                                    prev_var
                                );
                            }
                        }
                    }
                }
            }
        }

        match creds_json {
            Some((v, _)) => std::env::set_var("SERVICE_ACCOUNT_JSON", v),
            None => std::env::remove_var("SERVICE_ACCOUNT_JSON"),
        }
        match creds_path {
            Some((v, _)) => std::env::set_var("SERVICE_ACCOUNT", v),
            None => std::env::remove_var("SERVICE_ACCOUNT"),
        }
    })
}

fn decode_credentials(creds_base64: &str) -> Result<String, CubeError> {
    Ok(String::from_utf8(base64::decode(creds_base64)?)?)
}

pub struct GCSRemoteFs {
    dir: PathBuf,
    bucket: String,
    sub_path: Option<String>,
    delete_mut: Mutex<()>,
    /// Read when the first Iceberg table is used.
    iceberg_key: OnceLock<String>,
}

impl fmt::Debug for GCSRemoteFs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Do not expose the key.
        f.debug_struct("GCSRemoteFs")
            .field("dir", &self.dir)
            .field("bucket", &self.bucket)
            .field("sub_path", &self.sub_path)
            .finish_non_exhaustive()
    }
}

impl GCSRemoteFs {
    pub fn new(
        dir: PathBuf,
        bucket_name: String,
        sub_path: Option<String>,
    ) -> Result<Arc<Self>, CubeError> {
        ensure_credentials_init();
        Ok(Arc::new(Self {
            dir,
            bucket: bucket_name.to_string(),
            sub_path,
            delete_mut: Mutex::new(()),
            iceberg_key: OnceLock::new(),
        }))
    }
}

di_service!(GCSRemoteFs, [RemoteFs, ExtendedRemoteFs]);

/// GCS answers 404 for an object that is already gone where S3 answers 204. Absent is the state a
/// caller of `delete_file` asked for and none of them can act on the difference, so it is reported
/// as done rather than as a failure they have to log.
///
/// A missing bucket carries the same reason, and the client crate keeps the message and the code
/// private, so the two cannot be told apart here. A bucket that is not there fails every upload and
/// download loudly, which is the signal to go by.
fn is_absent_object(e: &cloud_storage::Error) -> bool {
    match e {
        cloud_storage::Error::Google(response) => {
            response.errors_has_reason(&cloud_storage::Reason::NotFound)
        }
        _ => false,
    }
}

const DOWNLOAD_BUFFER_SIZE: usize = 1024 * 1024;

/// Writes a stream of single bytes, all the client crate offers, and returns how many there were.
/// The bytes at hand are taken without an `await` for each: that alone kept downloads under 100 MB/s.
async fn write_bytes<E>(
    stream: &mut (impl Stream<Item = Result<u8, E>> + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<u64, CubeError>
where
    CubeError: From<E>,
{
    let mut buffer = Vec::with_capacity(DOWNLOAD_BUFFER_SIZE);
    let mut written = 0;
    let mut finished = false;
    while !finished {
        finished = poll_fn(|cx| {
            while buffer.len() < DOWNLOAD_BUFFER_SIZE {
                match stream.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(byte))) => buffer.push(byte),
                    Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                    Poll::Ready(None) => return Poll::Ready(Ok(true)),
                    Poll::Pending if buffer.is_empty() => return Poll::Pending,
                    Poll::Pending => break,
                }
            }
            Poll::Ready(Ok(false))
        })
        .await?;
        writer.write_all(&buffer).await?;
        written += buffer.len() as u64;
        buffer.clear();
    }
    writer.flush().await?;
    Ok(written)
}

#[async_trait]
impl RemoteFs for GCSRemoteFs {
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
        let local_path = join_remote_path(&self.dir, &remote_path)?;
        app_metrics::REMOTE_FS_OPERATION_CORE.add_with_tags(
            1,
            Some(&vec![
                "operation:upload_file".to_string(),
                "driver:gcs".to_string(),
            ]),
        );
        let time = SystemTime::now();
        debug!("Uploading {}", remote_path);
        let file = File::open(temp_upload_path.clone()).await?;
        let stream = FramedRead::new(file, BytesCodec::new());
        let stream = stream.map(|r| r.map(|b| b.to_vec()));
        Object::create_streamed(
            self.bucket.as_str(),
            stream,
            None,
            self.gcs_path(&remote_path).as_str(),
            "application/octet-stream",
        )
        .await?;

        let size = fs::metadata(temp_upload_path.clone()).await?.len();
        self.check_upload_file(remote_path.clone(), size).await?;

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
            fs::rename(&temp_upload_path, local_path.clone()).await?;
        }
        info!("Uploaded {} ({:?})", remote_path, time.elapsed()?);
        Ok(fs::metadata(local_path).await?.len())
    }

    async fn download_file(
        &self,
        remote_path: String,
        _expected_file_size: Option<u64>,
    ) -> Result<String, CubeError> {
        let mut local_file = join_remote_path(&self.dir, &remote_path)?;
        let local_dir = local_file.parent().unwrap();
        let downloads_dirs = local_dir.join("downloads");

        fs::create_dir_all(&downloads_dirs).await?;
        if !local_file.exists() {
            app_metrics::REMOTE_FS_OPERATION_CORE.add_with_tags(
                1,
                Some(&vec![
                    "operation:download_file".to_string(),
                    "driver:gcs".to_string(),
                ]),
            );
            let time = SystemTime::now();
            debug!("Downloading {}", remote_path);
            let (temp_file, temp_path) =
                cube_ext::spawn_blocking(move || NamedTempFile::new_in(downloads_dirs))
                    .await??
                    .into_parts();
            let mut writer = File::from_std(temp_file);
            let mut stream = Object::download_streamed(
                self.bucket.as_str(),
                self.gcs_path(&remote_path).as_str(),
            )
            .await?;

            let c = write_bytes(&mut stream, &mut writer).await?;

            local_file = cube_ext::spawn_blocking(move || -> Result<PathBuf, PathPersistError> {
                temp_path.persist(&local_file)?;
                Ok(local_file)
            })
            .await??;

            info!(
                "Downloaded {} ({:?}) ({} bytes)",
                remote_path,
                time.elapsed()?,
                c
            );
        }
        Ok(local_file.into_os_string().into_string().unwrap())
    }

    async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
        let local = join_remote_path(&self.dir, &remote_path)?;
        app_metrics::REMOTE_FS_OPERATION_CORE.add_with_tags(
            1,
            Some(&vec![
                "operation:delete_file".to_string(),
                "driver:gcs".to_string(),
            ]),
        );
        let time = SystemTime::now();
        debug!("Deleting {}", remote_path);
        match Object::delete(self.bucket.as_str(), self.gcs_path(&remote_path).as_str()).await {
            Ok(()) => info!("Deleting {} ({:?})", remote_path, time.elapsed()?),
            Err(e) if is_absent_object(&e) => {
                debug!("File {} is already absent in remote fs", remote_path);
            }
            Err(e) => return Err(e.into()),
        }

        let _guard = acquire_lock("delete file", self.delete_mut.lock()).await?;
        if fs::metadata(local.clone()).await.is_ok() {
            fs::remove_file(local.clone()).await?;
            LocalDirRemoteFs::remove_empty_paths(self.dir.as_path().to_path_buf(), local.clone())
                .await?;
        }

        Ok(())
    }

    async fn list(&self, remote_prefix: String) -> Result<Vec<String>, CubeError> {
        let leading_subpath = self.leading_subpath_regex();
        self.list_with_metadata_and_map(remote_prefix, |obj: Object| {
            Self::object_key_to_remote_path(&leading_subpath, &obj.name)
        })
        .await
    }

    async fn list_with_metadata(
        &self,
        remote_prefix: String,
    ) -> Result<Vec<RemoteFile>, CubeError> {
        let leading_subpath = self.leading_subpath_regex();
        self.list_with_metadata_and_map(remote_prefix, |obj: Object| RemoteFile {
            remote_path: Self::object_key_to_remote_path(&leading_subpath, &obj.name),
            updated: obj.updated,
            file_size: obj.size,
        })
        .await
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

// TODO: Make a faster implementation
#[async_trait]
impl ExtendedRemoteFs for GCSRemoteFs {
    fn iceberg_location(&self) -> Result<IcebergLocation, CubeError> {
        let key = match self.iceberg_key.get() {
            Some(key) => key,
            None => {
                let key = service_account_key()?;
                self.iceberg_key.get_or_init(|| key)
            }
        };
        let encoded_key = base64::encode(key);
        let path = self.gcs_path(ICEBERG_TABLES_DIR);
        Ok(IcebergLocation {
            url: IcebergLocation::url_of("gs", &self.bucket, &path),
            access: IcebergAccess::Properties(
                [
                    ("gcs.credentials-json", encoded_key.as_str()),
                    ("gcs.disable-config-load", "true"),
                    ("gcs.disable-vm-metadata", "true"),
                ]
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .into(),
            ),
        })
    }
}

/// The key that the cloud storage library uses, which it doesn't show.
fn service_account_key() -> Result<String, CubeError> {
    if let Ok(path) = std::env::var("SERVICE_ACCOUNT") {
        return Ok(std::fs::read_to_string(path)?);
    }
    std::env::var("SERVICE_ACCOUNT_JSON").map_err(|_| {
        CubeError::user(
            "CUBESTORE_GCP_CREDENTIALS or CUBESTORE_GCP_KEY_FILE is required to store Iceberg tables"
                .to_string(),
        )
    })
}

struct LeadingSubpath(Regex);

impl GCSRemoteFs {
    fn leading_subpath_regex(&self) -> LeadingSubpath {
        LeadingSubpath(Regex::new(format!("^{}", self.gcs_path("")).as_str()).unwrap())
    }

    fn object_key_to_remote_path(leading_subpath: &LeadingSubpath, obj_name: &String) -> String {
        leading_subpath
            .0
            .replace(&obj_name, NoExpand(""))
            .to_string()
    }

    async fn list_with_metadata_and_map<T, F>(
        &self,
        remote_prefix: String,
        mut f: F,
    ) -> Result<Vec<T>, CubeError>
    where
        F: FnMut(Object) -> T + Copy,
    {
        let prefix = self.gcs_path(&remote_prefix);
        let list = Object::list_prefix(self.bucket.as_str(), prefix.as_str()).await?;
        tokio::pin!(list);
        let mut result = Vec::new();
        let mut pages_count: i64 = 0;
        while let Some(objects) = list.next().await {
            let objects = objects?;
            pages_count += 1;
            result.extend(objects.into_iter().map(&mut f));
        }
        if pages_count > 100 {
            log::warn!("GCS list returned more than 100 pages: {}", pages_count);
        }
        app_metrics::REMOTE_FS_OPERATION_CORE.add_with_tags(
            pages_count,
            Some(&vec![
                "operation:list".to_string(),
                "driver:gcs".to_string(),
            ]),
        );
        Ok(result)
    }

    fn gcs_path(&self, remote_path: &str) -> String {
        format!(
            "{}/{}",
            self.sub_path
                .as_ref()
                .map(|p| p.to_string())
                .unwrap_or_else(|| "".to_string()),
            remote_path
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use itertools::Itertools;

    /// The payload a bucket really answers with, so a change in how the crate maps reasons shows
    /// up here instead of as a returning flood of errors from the scheduler.
    const NOT_FOUND_RESPONSE: &str = r#"{"error":{"errors":[{"domain":"global",
        "reason":"notFound","message":"No such object: bucket/1829139-ihr4wfxi.parquet"}],
        "code":404,"message":"No such object: bucket/1829139-ihr4wfxi.parquet"}}"#;

    const FORBIDDEN_RESPONSE: &str = r#"{"error":{"errors":[{"domain":"global",
        "reason":"forbidden","message":"Access denied"}],"code":403,"message":"Access denied"}}"#;

    fn google_error(payload: &str) -> cloud_storage::Error {
        cloud_storage::Error::Google(serde_json::from_str(payload).unwrap())
    }

    #[test]
    fn iceberg_location_in_gcs() {
        let key = r#"{"type":"service_account"}"#;
        let location = |sub_path: Option<&str>| {
            let remote_fs = GCSRemoteFs {
                dir: PathBuf::new(),
                bucket: "bucket".to_string(),
                sub_path: sub_path.map(|p| p.to_string()),
                delete_mut: Mutex::new(()),
                iceberg_key: OnceLock::from(key.to_string()),
            };
            assert!(!format!("{:?}", remote_fs).contains("service_account"));
            remote_fs.iceberg_location().unwrap()
        };
        assert_eq!(location(None).url, "gs://bucket/iceberg-tables");
        let in_sub_path = location(Some("tenant/a"));
        assert_eq!(in_sub_path.url, "gs://bucket/tenant/a/iceberg-tables");
        let IcebergAccess::Properties(properties) = &in_sub_path.access else {
            panic!("Expected properties");
        };
        let encoded = &properties["gcs.credentials-json"];
        assert_eq!(decode_credentials(encoded).unwrap(), key);
    }

    fn bytes_of(
        parts: Vec<Result<Vec<u8>, CubeError>>,
    ) -> impl Stream<Item = Result<u8, CubeError>> + Unpin {
        // Each part arrives after the task was woken up, as it does from the network.
        Box::pin(
            futures::stream::iter(parts)
                .then(|part| async {
                    tokio::task::yield_now().await;
                    part
                })
                .map(|part| match part {
                    Ok(bytes) => futures::stream::iter(bytes.into_iter().map(Ok).collect_vec()),
                    Err(e) => futures::stream::iter(vec![Err(e)]),
                })
                .flatten(),
        )
    }

    #[tokio::test]
    async fn write_bytes_keeps_all_of_them_in_order() {
        let content = (0..DOWNLOAD_BUFFER_SIZE * 2 + 12345)
            .map(|i| (i % 251) as u8)
            .collect_vec();
        for part_size in [1000, DOWNLOAD_BUFFER_SIZE, content.len()] {
            let parts = content.chunks(part_size).map(|c| Ok(c.to_vec())).collect();
            let mut written = Vec::new();
            let size = write_bytes(&mut bytes_of(parts), &mut written)
                .await
                .unwrap();
            assert_eq!(size, content.len() as u64);
            assert!(written == content, "parts of {} bytes", part_size);
        }
    }

    #[tokio::test]
    async fn write_bytes_of_an_empty_object() {
        let mut written = Vec::new();
        let size = write_bytes(&mut bytes_of(vec![]), &mut written)
            .await
            .unwrap();
        assert_eq!((size, written.len()), (0, 0));
    }

    #[tokio::test]
    async fn write_bytes_fails_with_the_stream() {
        let parts = vec![Ok(vec![1; 10]), Err(CubeError::internal("reset".into()))];
        let result = write_bytes(&mut bytes_of(parts), &mut Vec::new()).await;
        assert!(result.unwrap_err().message.contains("reset"));
    }

    #[test]
    fn absent_object_is_recognized() {
        assert!(is_absent_object(&google_error(NOT_FOUND_RESPONSE)));
    }

    #[test]
    fn other_failures_are_not_absent_objects() {
        assert!(!is_absent_object(&google_error(FORBIDDEN_RESPONSE)));
        assert!(!is_absent_object(&cloud_storage::Error::Other(
            "connection reset".to_string()
        )));
    }
}
