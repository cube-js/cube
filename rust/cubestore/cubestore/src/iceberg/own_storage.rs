//! Iceberg tables in the storage that Cube Store keeps its own files in.

use crate::iceberg::client_storage::ClientStorage;
use crate::metastore::source::IcebergCatalogSettings;
use crate::remotefs::{ExtendedRemoteFs, IcebergAccess, IcebergLocation};
use crate::CubeError;
use async_trait::async_trait;
use bytes::Bytes;
use iceberg::io::{FileRead, Storage, StorageConfig, StorageFactory};
use iceberg::{Error, ErrorKind, Result};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use parking_lot::Mutex;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

/// The source that is always there. `CREATE EXTERNAL TABLE sales.orders` creates the table
/// `cubestore.sales.orders`.
pub const OWN_SOURCE: &str = "cubestore";

/// Property of storage clients that open files with the settings of this node. Workers get it in
/// place of credentials.
pub const OWN_STORAGE: &str = "cubestore.own-storage";

type LocationSource =
    Box<dyn Fn() -> std::result::Result<IcebergLocation, CubeError> + Send + Sync>;

/// Opens files in the directory for Iceberg tables, and no others: other tenants can have files in
/// the same bucket.
pub struct OwnStorage {
    current_location: LocationSource,
    opened: Mutex<Option<(IcebergLocation, Arc<dyn Storage>)>>,
}

impl fmt::Debug for OwnStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnStorage").finish_non_exhaustive()
    }
}

impl OwnStorage {
    pub fn new(remote_fs: Arc<dyn ExtendedRemoteFs>) -> Arc<Self> {
        Self::with_location(Box::new(move || remote_fs.iceberg_location()))
    }

    pub(super) fn with_location(current_location: LocationSource) -> Arc<Self> {
        Arc::new(Self {
            current_location,
            opened: Mutex::default(),
        })
    }

    /// Settings of `OWN_SOURCE`.
    pub fn catalog_settings(&self) -> std::result::Result<IcebergCatalogSettings, CubeError> {
        let location = (self.current_location)()?;
        Ok(IcebergCatalogSettings {
            catalog_type: "cubestore".to_string(),
            properties: [
                ("warehouse".to_string(), location.url),
                (OWN_STORAGE.to_string(), "true".to_string()),
            ]
            .into(),
        })
    }

    pub fn check_path(&self, path: &str) -> Result<()> {
        check_is_inside(&self.location()?.url, path)
    }

    /// What to open `path` with now, for clients of another kind.
    pub fn access_for(&self, path: &str) -> Result<IcebergAccess> {
        let location = self.location()?;
        check_is_inside(&location.url, path)?;
        Ok(location.access)
    }

    /// Storage with the current credentials. The same one until they change.
    pub fn for_path(&self, path: &str) -> Result<Arc<dyn Storage>> {
        let location = self.location()?;
        check_is_inside(&location.url, path)?;
        let mut opened = self.opened.lock();
        if let Some((_, storage)) = opened.as_ref().filter(|(known, _)| *known == location) {
            return Ok(storage.clone());
        }
        let storage: Arc<dyn Storage> = match &location.access {
            IcebergAccess::Properties(properties) => {
                let config = StorageConfig::from_props(properties.clone());
                OpenDalResolvingStorageFactory::new().build(&config)?
            }
            IcebergAccess::Client(client) => Arc::new(ClientStorage::new(client.clone())),
        };
        *opened = Some((location, storage.clone()));
        Ok(storage)
    }

    pub async fn reader(self: &Arc<Self>, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(self.open_reader(path).await?))
    }

    async fn open_reader(self: &Arc<Self>, path: &str) -> Result<OwnReader> {
        let storage = self.for_path(path)?;
        let reader = Arc::from(storage.reader(path).await?);
        Ok(OwnReader {
            own: self.clone(),
            path: path.to_string(),
            open: Mutex::new((storage, reader)),
        })
    }

    fn location(&self) -> Result<IcebergLocation> {
        let location = (self.current_location)();
        location.map_err(|e| Error::new(ErrorKind::FeatureUnsupported, e.message))
    }
}

fn check_is_inside(directory: &str, path: &str) -> Result<()> {
    let inside = path
        .strip_prefix(directory)
        .and_then(|rest| rest.strip_prefix('/'));
    if inside.is_some_and(|rest| rest.split('/').all(|part| part != ".." && part != ".")) {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::FeatureUnsupported,
        format!(
            "'{}' is outside of the directory that Cube Store keeps Iceberg tables in, '{}'. For tables in other places, use a source created with CREATE SOURCE OR UPDATE ... AS 'iceberg'.",
            path, directory
        ),
    ))
}

/// A file that can be read for longer than the credentials it was opened with are valid.
struct OwnReader {
    own: Arc<OwnStorage>,
    path: String,
    open: Mutex<(Arc<dyn Storage>, Arc<dyn FileRead>)>,
}

#[async_trait]
impl FileRead for OwnReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let current = self.own.for_path(&self.path)?;
        let (storage, mut reader) = self.open.lock().clone();
        if !Arc::ptr_eq(&storage, &current) {
            reader = Arc::from(current.reader(&self.path).await?);
            *self.open.lock() = (current, reader.clone());
        }
        reader.read(range).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn new_credentials_reopen_files() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let path = format!("{}/a", url);
        std::fs::write(dir.path().join("a"), "content").unwrap();
        let key = Arc::new(Mutex::new("old"));
        let current = key.clone();
        let own = OwnStorage::with_location(Box::new(move || {
            let properties = [("s3.access-key-id".to_string(), current.lock().to_string())];
            Ok(IcebergLocation {
                url: url.clone(),
                access: IcebergAccess::Properties(properties.into()),
            })
        }));

        let first = own.for_path(&path).unwrap();
        assert!(Arc::ptr_eq(&first, &own.for_path(&path).unwrap()));
        let reader = own.open_reader(&path).await.unwrap();
        assert_eq!(reader.read(0..3).await.unwrap(), "con");
        assert!(Arc::ptr_eq(&first, &reader.open.lock().0));

        *key.lock() = "new";
        let second = own.for_path(&path).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(reader.read(3..7).await.unwrap(), "tent");
        assert!(Arc::ptr_eq(&second, &reader.open.lock().0));
    }

    #[test]
    fn paths_stay_inside() {
        let dir = "s3://bucket/tenant-1/iceberg-tables";
        let is_inside = |path: &str| check_is_inside(dir, path).is_ok();
        assert!(is_inside(
            "s3://bucket/tenant-1/iceberg-tables/db/t/data/a.parquet"
        ));
        assert!(is_inside("s3://bucket/tenant-1/iceberg-tables/db/t..x/a"));
        for path in [
            "s3://bucket/tenant-1/iceberg-tables",
            "s3://bucket/tenant-1/iceberg-tables-2/a",
            "s3://bucket/tenant-1/iceberg-tables/../metastore/a",
            "s3://bucket/tenant-1/iceberg-tables/./a",
            "s3://bucket/tenant-2/iceberg-tables/a",
            "s3://other/tenant-1/iceberg-tables/a",
            "file:///etc/passwd",
        ] {
            assert!(!is_inside(path), "{}", path);
        }
    }
}
