use crate::di_service;
use crate::remotefs::{
    join_remote_path, CommonRemoteFsUtils, ExtendedRemoteFs, IcebergLocation, LocalDirRemoteFs,
    RemoteFile, RemoteFs, ICEBERG_TABLES_DIR,
};
use crate::util::lock::acquire_lock;
use crate::CubeError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion::cube_ext;
use log::{debug, info};
use regex::{NoExpand, Regex};
use s3::creds::Credentials;
use s3::{Bucket, Region};
use std::env;
use std::fmt;
use std::fmt::Formatter;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::{NamedTempFile, PathPersistError};
use tokio::fs;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

pub struct MINIORemoteFs {
    dir: PathBuf,
    bucket: arc_swap::ArcSwap<Bucket>,
    sub_path: Option<String>,
    delete_mut: Mutex<()>,
}

//TODO Not if this needs any changes
impl fmt::Debug for MINIORemoteFs {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let mut s = f.debug_struct("MINIORemoteFs");
        s.field("dir", &self.dir).field("sub_path", &self.sub_path);
        let bucket = self.bucket.load();
        // Do not expose MINIO (secret) credentials.
        s.field("bucket_name", &bucket.name)
            .field("bucket_region", &bucket.region);
        s.finish_non_exhaustive()
    }
}

impl MINIORemoteFs {
    pub fn new(
        dir: PathBuf,
        bucket_name: String,
        sub_path: Option<String>,
    ) -> Result<Arc<Self>, CubeError> {
        // Incorrect naming for ENV variables...
        let access_key = env::var("CUBESTORE_MINIO_ACCESS_KEY_ID").ok();
        let secret_key = env::var("CUBESTORE_MINIO_SECRET_ACCESS_KEY").ok();

        if access_key.is_none() || secret_key.is_none() {
            return Err(CubeError::user(
                "Both CUBESTORE_MINIO_ACCESS_KEY_ID and CUBESTORE_MINIO_SECRET_ACCESS_KEY must be defined".to_string()
            ));
        }

        let minio_server_endpoint = env::var("CUBESTORE_MINIO_SERVER_ENDPOINT").ok();
        if minio_server_endpoint.is_none() {
            return Err(CubeError::user(
                "CUBESTORE_MINIO_SERVER_ENDPOINT must be defined".to_string(),
            ));
        }

        // Optional
        let s3_region_id = env::var("CUBESTORE_MINIO_REGION").ok();

        // We use direct construction of Credentials, because STS, profile, IAM is not supported
        let credentials = Credentials {
            access_key: access_key.clone(),
            secret_key: secret_key.clone(),
            security_token: None,
            session_token: None,
            expiration: None,
        };

        let region = Region::Custom {
            region: s3_region_id.as_deref().unwrap_or("").to_string(),
            endpoint: minio_server_endpoint
                .as_deref()
                .unwrap_or("localhost:")
                .to_string(),
        };
        let bucket = Bucket::new(&bucket_name, region.clone(), credentials)?.with_path_style();
        let fs = Arc::new(Self {
            dir,
            bucket: arc_swap::ArcSwap::new(Arc::new(bucket)),
            sub_path,
            delete_mut: Mutex::new(()),
        });
        spawn_creds_refresh_loop(access_key, secret_key, bucket_name, region, &fs);

        Ok(fs)
    }
}

fn spawn_creds_refresh_loop(
    access_key: Option<String>,
    secret_key: Option<String>,
    bucket_name: String,
    region: Region,
    fs: &Arc<MINIORemoteFs>,
) {
    // Refresh credentials. TODO: use expiration time.
    let refresh_every = refresh_interval_from_env();
    if refresh_every.as_secs() == 0 {
        return;
    }

    let fs = Arc::downgrade(fs);
    std::thread::spawn(move || {
        log::debug!("Started MINIO credentials refresh loop");
        loop {
            std::thread::sleep(refresh_every);
            let fs = match fs.upgrade() {
                None => {
                    log::debug!("Stopping MINIO credentials refresh loop");
                    return;
                }
                Some(fs) => fs,
            };
            let c = Credentials {
                access_key: access_key.clone(),
                secret_key: secret_key.clone(),
                security_token: None,
                session_token: None,
                expiration: None,
            };
            let b = match Bucket::new(&bucket_name, region.clone(), c) {
                Ok(b) => b,
                Err(e) => {
                    log::error!("Failed to refresh minIO credentials: {}", e);
                    continue;
                }
            }
            .with_path_style();
            fs.bucket.swap(Arc::new(b));
            log::debug!("Successfully refreshed minIO credentials")
        }
    });
}

fn refresh_interval_from_env() -> Duration {
    let mut mins = 180; // 3 hours by default.
    if let Ok(s) = std::env::var("CUBESTORE_MINIO_CREDS_REFRESH_EVERY_MINS") {
        match s.parse::<u64>() {
            Ok(i) => mins = i,
            Err(e) => log::error!("Could not parse CUBESTORE_MINIO_CREDS_REFRESH_EVERY_MINS. Refreshing every {} minutes. Error: {}", mins, e),
        };
    };
    Duration::from_secs(60 * mins)
}

di_service!(MINIORemoteFs, [RemoteFs, ExtendedRemoteFs]);

#[async_trait]
impl RemoteFs for MINIORemoteFs {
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
        {
            let time = SystemTime::now();
            debug!("Uploading {}", remote_path);
            let path = self.s3_path(&remote_path);

            let bucket = self.bucket.load();
            let mut temp_upload_file = File::open(&temp_upload_path).await?;
            let status_code = bucket
                .put_object_stream(&mut temp_upload_file, path)
                .await?;

            if status_code != 200 {
                return Err(CubeError::user(format!(
                    "minIO upload returned non OK status: {}",
                    status_code
                )));
            }
            info!("Uploaded {} ({:?})", remote_path, time.elapsed()?);
        }

        let size = fs::metadata(&temp_upload_path).await?.len();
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
        Ok(fs::metadata(local_path).await?.len())
    }

    async fn download_file(
        &self,
        remote_path: String,
        _expected_file_size: Option<u64>,
    ) -> Result<String, CubeError> {
        let local_file = join_remote_path(&self.dir, &remote_path)?;
        let local_dir = local_file.parent().unwrap();
        let downloads_dir = local_dir.join("downloads");

        let local_file_str = local_file.to_str().unwrap().to_string(); // return value.

        fs::create_dir_all(&downloads_dir).await?;
        if !local_file.exists() {
            let time = SystemTime::now();
            debug!("Downloading {}", remote_path);
            let path = self.s3_path(&remote_path);
            let bucket = self.bucket.load();

            let (temp_file, temp_path) =
                cube_ext::spawn_blocking(move || NamedTempFile::new_in(&downloads_dir))
                    .await??
                    .into_parts();

            let mut writter = File::from_std(temp_file);
            let status_code = bucket
                .get_object_stream(path.as_str(), &mut writter)
                .await?;
            if status_code != 200 {
                return Err(CubeError::user(format!(
                    "minIO download returned non OK status: {}",
                    status_code
                )));
            }

            writter.flush().await?;

            cube_ext::spawn_blocking(move || -> Result<(), PathPersistError> {
                temp_path.persist(&local_file)
            })
            .await??;

            info!("Downloaded {} ({:?})", remote_path, time.elapsed()?);
        }

        Ok(local_file_str)
    }

    async fn delete_file(&self, remote_path: String) -> Result<(), CubeError> {
        let local = join_remote_path(&self.dir, &remote_path)?;
        let time = SystemTime::now();
        debug!("Deleting {}", remote_path);
        info!("remote_path {}", remote_path);
        let path = self.s3_path(&remote_path);
        info!("path {}", remote_path);
        let bucket = self.bucket.load();
        let res = bucket.delete_object(path).await?;

        if res.status_code() != 204 {
            return Err(CubeError::user(format!(
                "minIO delete returned non OK status: {}",
                res.status_code()
            )));
        }

        let _guard = acquire_lock("delete file", self.delete_mut.lock()).await?;
        if fs::metadata(local.clone()).await.is_ok() {
            fs::remove_file(local.clone()).await?;
            LocalDirRemoteFs::remove_empty_paths(self.dir.as_path().to_path_buf(), local.clone())
                .await?;
        }

        info!("Deleted {} ({:?})", remote_path, time.elapsed()?);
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
        let path = self.s3_path(&remote_prefix);
        let bucket = self.bucket.load();
        let list = bucket.list(path, None).await?;
        let leading_slash =
            Regex::new(format!("^{}", regex::escape(&self.s3_path(""))).as_str()).unwrap();
        let result = list
            .iter()
            .flat_map(|res| {
                res.contents
                    .iter()
                    .map(|o| -> Result<RemoteFile, CubeError> {
                        Ok(RemoteFile {
                            remote_path: leading_slash.replace(&o.key, NoExpand("")).to_string(),
                            updated: DateTime::parse_from_rfc3339(&o.last_modified)?
                                .with_timezone(&Utc),
                            file_size: o.size,
                        })
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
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
impl ExtendedRemoteFs for MINIORemoteFs {
    fn iceberg_location(&self) -> Result<IcebergLocation, CubeError> {
        IcebergLocation::in_s3(&self.bucket.load(), &self.s3_path(ICEBERG_TABLES_DIR), true)
    }
}

fn s3_path_for(sub_path: Option<&str>, remote_path: &str) -> String {
    let sub_path = sub_path
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty());
    match sub_path {
        Some(p) => format!("{}/{}", p, remote_path),
        None => remote_path.to_string(),
    }
}

impl MINIORemoteFs {
    fn s3_path(&self, remote_path: &str) -> String {
        s3_path_for(self.sub_path.as_deref(), remote_path)
    }

    #[cfg(test)]
    fn new_for_test(
        dir: PathBuf,
        endpoint: String,
        bucket_name: String,
        sub_path: Option<String>,
    ) -> Result<Arc<Self>, CubeError> {
        let credentials = Credentials {
            access_key: Some("test-access-key".to_string()),
            secret_key: Some("test-secret-key".to_string()),
            security_token: None,
            session_token: None,
            expiration: None,
        };
        let region = Region::Custom {
            region: "us-east-1".to_string(),
            endpoint,
        };
        let bucket = Bucket::new(&bucket_name, region, credentials)?.with_path_style();
        Ok(Arc::new(Self {
            dir,
            bucket: arc_swap::ArcSwap::new(Arc::new(bucket)),
            sub_path,
            delete_mut: Mutex::new(()),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex as StdMutex;
    use warp::Filter;

    #[test]
    fn s3_path_omits_leading_slash_without_sub_path() {
        assert_eq!(
            s3_path_for(None, "cachestore-123/CURRENT"),
            "cachestore-123/CURRENT"
        );
        assert_eq!(s3_path_for(None, "cachestore-"), "cachestore-");
        assert_eq!(s3_path_for(None, ""), "");
        assert_eq!(s3_path_for(Some(""), "cachestore-"), "cachestore-");
        assert_eq!(s3_path_for(Some("/"), "cachestore-"), "cachestore-");
    }

    #[test]
    fn s3_path_joins_normalized_sub_path() {
        assert_eq!(
            s3_path_for(Some("sub"), "cachestore-123/CURRENT"),
            "sub/cachestore-123/CURRENT"
        );
        assert_eq!(s3_path_for(Some("sub"), ""), "sub/");
        assert_eq!(
            s3_path_for(Some("/sub/"), "cachestore-123/CURRENT"),
            "sub/cachestore-123/CURRENT"
        );
        assert_eq!(s3_path_for(Some("a/b"), "file.parquet"), "a/b/file.parquet");
    }

    async fn spawn_mock_s3() -> (
        String,
        Arc<StdMutex<BTreeMap<String, Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let store: Arc<StdMutex<BTreeMap<String, Vec<u8>>>> =
            Arc::new(StdMutex::new(BTreeMap::new()));

        let put_store = store.clone();
        let put = warp::put()
            .and(warp::path("test-bucket"))
            .and(warp::path::tail())
            .and(warp::body::bytes())
            .map(move |tail: warp::path::Tail, body: bytes::Bytes| {
                put_store
                    .lock()
                    .unwrap()
                    .insert(tail.as_str().to_string(), body.to_vec());
                warp::reply::with_status("", warp::http::StatusCode::OK)
            });

        let list_store = store.clone();
        let list = warp::get()
            .and(warp::path("test-bucket"))
            .and(warp::path::end())
            .and(warp::query::<std::collections::HashMap<String, String>>())
            .map(move |params: std::collections::HashMap<String, String>| {
                let prefix = params.get("prefix").cloned().unwrap_or_default();
                let entries: Vec<(String, usize)> = list_store
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, v)| (k.clone(), v.len()))
                    .collect();
                let mut xml = String::from(
                    r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><IsTruncated>false</IsTruncated>"#,
                );
                for (key, size) in &entries {
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"etag\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                        key, size
                    ));
                }
                xml.push_str("</ListBucketResult>");
                warp::reply::with_header(xml, "content-type", "application/xml")
            });

        let get_store = store.clone();
        let get = warp::get()
            .and(warp::path("test-bucket"))
            .and(warp::path::tail())
            .map(move |tail: warp::path::Tail| {
                match get_store.lock().unwrap().get(tail.as_str()).cloned() {
                    Some(body) => warp::reply::with_status(body, warp::http::StatusCode::OK),
                    None => warp::reply::with_status(Vec::new(), warp::http::StatusCode::NOT_FOUND),
                }
            });

        let delete_store = store.clone();
        let delete = warp::delete()
            .and(warp::path("test-bucket"))
            .and(warp::path::tail())
            .map(move |tail: warp::path::Tail| {
                delete_store.lock().unwrap().remove(tail.as_str());
                warp::reply::with_status("", warp::http::StatusCode::NO_CONTENT)
            });

        let routes = put.or(list).or(get).or(delete);
        let (addr, server) = warp::serve(routes).bind_ephemeral(([127, 0, 0, 1], 0));
        let handle = tokio::spawn(server);
        (format!("http://{}", addr), store, handle)
    }

    async fn run_minio_roundtrip(sub_path: Option<&str>, expected_stored_key: &str) {
        let (endpoint, store, server) = spawn_mock_s3().await;
        let tmp = tempfile::tempdir().unwrap();
        let remote_fs = MINIORemoteFs::new_for_test(
            tmp.path().to_path_buf(),
            endpoint,
            "test-bucket".to_string(),
            sub_path.map(|s| s.to_string()),
        )
        .unwrap();

        let remote_path = "cachestore-1/CURRENT".to_string();
        let upload_src = tmp.path().join("upload-src");
        tokio::fs::write(&upload_src, b"MANIFEST-001")
            .await
            .unwrap();

        // upload_file invokes check_upload_file, which lists the exact uploaded key.
        // With a leading slash on LIST prefix, strict S3 stores return an empty list and fail here.
        let uploaded_size = remote_fs
            .upload_file(
                upload_src.to_string_lossy().to_string(),
                remote_path.clone(),
            )
            .await
            .unwrap();
        assert_eq!(uploaded_size, 12);
        assert!(store.lock().unwrap().contains_key(expected_stored_key));

        // Prefix listing used by delete_old_snapshots / cold-start recovery.
        let listed = remote_fs.list("cachestore-".to_string()).await.unwrap();
        assert_eq!(listed, vec![remote_path.clone()]);

        // Remove local copy and verify download from remote.
        let local_file = remote_fs.local_file(remote_path.clone()).await.unwrap();
        tokio::fs::remove_file(&local_file).await.unwrap();
        let downloaded = remote_fs
            .download_file(remote_path.clone(), None)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&downloaded).await.unwrap(), b"MANIFEST-001");

        // Delete removes both remote object and local cached copy.
        remote_fs.delete_file(remote_path.clone()).await.unwrap();
        assert!(!store.lock().unwrap().contains_key(expected_stored_key));
        assert!(!Path::new(&local_file).exists());
        assert!(remote_fs
            .list("cachestore-".to_string())
            .await
            .unwrap()
            .is_empty());

        server.abort();
    }

    #[tokio::test]
    async fn minio_roundtrip_without_sub_path() {
        run_minio_roundtrip(None, "cachestore-1/CURRENT").await;
    }

    #[tokio::test]
    async fn minio_roundtrip_with_sub_path() {
        run_minio_roundtrip(Some("prefix.v1"), "prefix.v1/cachestore-1/CURRENT").await;
    }
}
