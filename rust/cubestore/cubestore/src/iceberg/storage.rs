use crate::iceberg::catalog::check_endpoints;
use crate::import::host_filter::LocationHostFilter;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use serde_derive::{Deserialize, Serialize};
use std::sync::Arc;

/// Builds object storage clients by the scheme of each path. Locations and storage endpoints
/// come from the catalog, so they are held to what the node allows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergStorageFactory {
    allow_local_fs: bool,
    allow_hosts: Vec<String>,
    deny_private_ips: bool,
}

impl IcebergStorageFactory {
    pub fn new(allow_local_fs: bool, allow_hosts: Vec<String>, deny_private_ips: bool) -> Self {
        Self {
            allow_local_fs,
            allow_hosts,
            deny_private_ips,
        }
    }
}

#[typetag::serde(name = "CubeStoreIcebergStorageFactory")]
impl StorageFactory for IcebergStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        LocationHostFilter::new(&self.allow_hosts, self.deny_private_ips)
            .and_then(|filter| check_endpoints(&filter, config.props()))
            .map_err(|e| Error::new(ErrorKind::FeatureUnsupported, e.message))?;
        let inner = OpenDalResolvingStorageFactory::new().build(config)?;
        Ok(if self.allow_local_fs {
            inner
        } else {
            Arc::new(RemoteOnlyStorage { inner })
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RemoteOnlyStorage {
    inner: Arc<dyn Storage>,
}

impl RemoteOnlyStorage {
    fn for_path(&self, path: &str) -> Result<&Arc<dyn Storage>> {
        check_is_remote(path)?;
        Ok(&self.inner)
    }
}

fn check_is_remote(path: &str) -> Result<()> {
    let is_local = match url::Url::parse(path) {
        Ok(url) => matches!(url.scheme(), "file" | "memory"),
        Err(_) => true,
    };
    if is_local {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Iceberg location '{}' is not in object storage. Set CUBESTORE_LOCATION_ALLOW_LOCAL_FS=true to allow local paths.",
                path
            ),
        ));
    }
    Ok(())
}

#[async_trait]
#[typetag::serde(name = "CubeStoreRemoteOnlyStorage")]
impl Storage for RemoteOnlyStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.for_path(path)?.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.for_path(path)?.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.for_path(path)?.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.for_path(path)?.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.for_path(path)?.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.for_path(path)?.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.for_path(path)?.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.for_path(path)?.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        use futures::StreamExt;
        let paths = paths.collect::<Vec<_>>().await;
        for path in &paths {
            check_is_remote(path)?;
        }
        self.inner
            .delete_stream(futures::stream::iter(paths).boxed())
            .await
    }

    // The files returned here keep `inner`: their path was checked and never changes.
    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.for_path(path)?.new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.for_path(path)?.new_output(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::io::FileIOBuilder;

    fn factory(allow_local_fs: bool) -> IcebergStorageFactory {
        IcebergStorageFactory::new(
            allow_local_fs,
            vec!["storage.example.com".to_string()],
            true,
        )
    }

    #[tokio::test]
    async fn local_paths_need_permission() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, "data").unwrap();
        let location = format!("file://{}", path.display());

        let open = |allow| FileIOBuilder::new(Arc::new(factory(allow))).build();
        assert_eq!(
            open(true)
                .new_input(&location)
                .unwrap()
                .read()
                .await
                .unwrap(),
            Bytes::from("data")
        );
        for denied in [location.as_str(), path.to_str().unwrap(), "memory:/f"] {
            let err = open(false).new_input(denied).unwrap_err();
            assert!(
                err.to_string()
                    .contains("CUBESTORE_LOCATION_ALLOW_LOCAL_FS"),
                "{}: {}",
                denied,
                err
            );
        }
        assert!(check_is_remote("s3://bucket/f").is_ok());
    }

    #[test]
    fn endpoints_follow_the_allowlist() {
        let open = |endpoint: &str| {
            FileIOBuilder::new(Arc::new(factory(false)))
                .with_prop("s3.endpoint", endpoint)
                .with_prop("s3.region", "us-east-1")
                .build()
                .new_input("s3://bucket/f")
        };
        open("https://storage.example.com").unwrap();
        let err = open("http://169.254.169.254").unwrap_err();
        assert!(err.to_string().contains("s3.endpoint"), "{}", err);
    }

    #[test]
    fn the_permission_survives_serialization() {
        let io = FileIOBuilder::new(Arc::new(factory(false))).build();
        let io = iceberg::io::FileIO::deserialize_all(&io.serialize_all().unwrap()).unwrap();
        assert!(io.new_input("file:///f").is_err());
    }
}
