//! Lists files in storage, which the `Storage` of iceberg-rust can't do.

use crate::iceberg::client_storage::ClientStorage;
use crate::iceberg::hdfs::{is_hdfs, HdfsStorage};
use crate::iceberg::storage::{azure_endpoint, IcebergStorageFactory, IO_TIMEOUT};
use crate::remotefs::IcebergAccess;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use iceberg::io::{FileRead, Storage, StorageConfig, StorageFactory};
use iceberg::{Error, ErrorKind, Result};
use iceberg_storage_opendal::{OpenDalStorage, OpenDalStorageFactory};
use opendal::layers::{RetryLayer, TimeoutLayer};
use opendal::services::FsConfig;
use opendal::{Configurator, Metadata, Operator, Reader};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use url::Url;

pub struct ListedFile {
    /// The full location, as tables name it.
    pub path: String,
    /// Milliseconds since the epoch, if the storage tells it.
    pub modified_at: Option<i64>,
    pub size: u64,
    /// Differs between contents of the same path, if the storage has such a tag.
    pub etag: Option<String>,
}

impl ListedFile {
    /// Tells contents of the same path apart. `None` if the storage says too little for that.
    pub fn version(&self) -> Option<i64> {
        let content = match (&self.etag, self.modified_at) {
            // Some servers leave out the quotes in lists.
            (Some(etag), _) => format!("{} {}", self.size, etag.trim_matches('"')),
            (None, Some(modified_at)) => format!("{} at {}", self.size, modified_at),
            (None, None) => return None,
        };
        let hash = Sha256::digest(content.as_bytes());
        let (first, _) = hash.split_first_chunk::<8>()?;
        Some(i64::from_le_bytes(*first))
    }
}

/// Lists all files under the directory `location`, with the settings that `config` has for
/// reading it.
pub async fn list_files(
    storage: &IcebergStorageFactory,
    config: &StorageConfig,
    location: &str,
) -> Result<BoxStream<'static, Result<ListedFile>>> {
    match storage
        .access_for(config, &directory_name(location))
        .await?
    {
        IcebergAccess::Properties(properties) => {
            let opened = OpenStorage::with(storage, config, properties, location)?;
            opened.list_directory(location, true).await
        }
        IcebergAccess::Client(client) => {
            let root = root_of(location);
            ClientStorage::new(client).list(root, directory_of(root, location)?)
        }
    }
}

/// The client of one bucket, to list many of its directories. A new one can have to sign in first.
pub struct OpenStorage {
    client: StorageClient,
    allowed: IcebergStorageFactory,
    config: StorageConfig,
    /// The part of locations that names the storage, with the slash after it.
    root: String,
}

enum StorageClient {
    ObjectStorage(Operator),
    Hdfs(HdfsStorage),
}

impl OpenStorage {
    pub async fn of(
        storage: &IcebergStorageFactory,
        config: &StorageConfig,
        location: &str,
    ) -> Result<Self> {
        let access = storage
            .access_for(config, &directory_name(location))
            .await?;
        match access {
            IcebergAccess::Properties(properties) => {
                Self::with(storage, config, properties, location)
            }
            // Only for tables that nothing but Cube Store writes.
            IcebergAccess::Client(_) => Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("'{}' is in the storage of Cube Store", location),
            )),
        }
    }

    fn with(
        storage: &IcebergStorageFactory,
        config: &StorageConfig,
        properties: HashMap<String, String>,
        location: &str,
    ) -> Result<Self> {
        let client = if is_hdfs(location) {
            StorageClient::Hdfs(HdfsStorage::new(storage, &properties))
        } else {
            let properties = StorageConfig::from_props(properties);
            StorageClient::ObjectStorage(open(&properties, location)?)
        };
        Ok(Self {
            client,
            allowed: storage.clone(),
            config: config.clone(),
            root: root_of(location).to_string(),
        })
    }

    pub fn has(&self, location: &str) -> bool {
        location.starts_with(&self.root)
    }

    /// Lists the files in a directory of this storage, and those in directories below it if
    /// `is_recursive`.
    pub async fn list(
        &self,
        location: &str,
        is_recursive: bool,
    ) -> Result<BoxStream<'static, Result<ListedFile>>> {
        // Refuses what the node doesn't allow.
        self.allowed
            .access_for(&self.config, &directory_name(location))
            .await?;
        if !self.has(location) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("'{}' is not in '{}'", location, self.root),
            ));
        }
        let name = &location[self.root.len()..];
        let has_empty_names = name.starts_with('/') || name.contains("//");
        if matches!(self.client, StorageClient::ObjectStorage(_)) && has_empty_names {
            // The client leaves the empty names out, and would list another directory.
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("Can't list files in '{}': it has empty names", location),
            ));
        }
        self.list_directory(location, is_recursive).await
    }

    async fn list_directory(
        &self,
        location: &str,
        is_recursive: bool,
    ) -> Result<BoxStream<'static, Result<ListedFile>>> {
        let directory = directory_of(&self.root, location)?;
        match &self.client {
            StorageClient::Hdfs(client) => client.list(location, is_recursive).await,
            StorageClient::ObjectStorage(operator) => {
                list_objects(operator, &self.root, directory, is_recursive).await
            }
        }
    }
}

/// In the message of the error if a file isn't the one that was listed.
pub const LOST_FILE: &str = "The file was deleted or replaced after it was listed";

/// Reads one version of a file whose content can be replaced by another one.
pub struct FileVersion {
    storage: Arc<OpenStorage>,
    path: String,
    version: i64,
    client: VersionClient,
}

enum VersionClient {
    /// The storage refuses to read another version.
    Checked(Reader),
    Unchecked(Reader),
    Hdfs(Box<dyn FileRead>),
}

impl OpenStorage {
    async fn stat(&self, path: &str) -> Result<ListedFile> {
        let (modified_at, size, etag) = match &self.client {
            StorageClient::Hdfs(client) => {
                let found = client.size_and_time(path).await?;
                let (size, modified_at) = found.ok_or_else(|| lost(path))?;
                (Some(modified_at), size, None)
            }
            StorageClient::ObjectStorage(operator) => {
                let found = operator.stat(&path[self.root.len()..]).await;
                let found = found.map_err(|e| read_error(path, e))?;
                let etag = found.etag().map(str::to_string);
                (time_of(&found), found.content_length(), etag)
            }
        };
        Ok(ListedFile {
            path: path.to_string(),
            modified_at,
            size,
            etag,
        })
    }

    /// Fails with `LOST_FILE` if the file has another version.
    pub async fn check_version(&self, path: &str, version: i64) -> Result<ListedFile> {
        let file = self.stat(path).await?;
        if file.version() != Some(version) {
            return Err(lost(path));
        }
        Ok(file)
    }

    pub async fn open_version(self: Arc<Self>, path: &str, version: i64) -> Result<FileVersion> {
        let file = self.check_version(path, version).await?;
        let client = match &self.client {
            StorageClient::Hdfs(client) => VersionClient::Hdfs(client.reader(path).await?),
            StorageClient::ObjectStorage(operator) => {
                let can_check = operator.info().capability().read_with_if_match;
                let reader = operator.reader_with(&path[self.root.len()..]);
                match file.etag.filter(|_| can_check) {
                    Some(etag) => VersionClient::Checked(
                        reader
                            .if_match(&etag)
                            .await
                            .map_err(|e| read_error(path, e))?,
                    ),
                    None => {
                        VersionClient::Unchecked(reader.await.map_err(|e| read_error(path, e))?)
                    }
                }
            }
        };
        Ok(FileVersion {
            storage: self,
            path: path.to_string(),
            version,
            client,
        })
    }
}

#[async_trait::async_trait]
impl FileRead for FileVersion {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let content = match &self.client {
            VersionClient::Hdfs(reader) => reader.read(range).await?,
            VersionClient::Checked(reader) | VersionClient::Unchecked(reader) => {
                let content = reader.read(range).await;
                content.map_err(|e| read_error(&self.path, e))?.to_bytes()
            }
        };
        if !matches!(self.client, VersionClient::Checked(_)) {
            // It was the same all the time if it still is.
            self.storage.check_version(&self.path, self.version).await?;
        }
        Ok(content)
    }
}

fn read_error(path: &str, error: opendal::Error) -> Error {
    match error.kind() {
        opendal::ErrorKind::NotFound | opendal::ErrorKind::ConditionNotMatch => lost(path),
        _ => {
            Error::new(ErrorKind::Unexpected, format!("Unable to read {}", path)).with_source(error)
        }
    }
}

fn lost(path: &str) -> Error {
    Error::new(ErrorKind::Unexpected, format!("{}: {}", LOST_FILE, path))
}

/// Credentials can be for all that starts with the directory and its slash.
fn directory_name(location: &str) -> String {
    format!("{}/", location.trim_end_matches('/'))
}

/// The path of a directory in its storage.
fn directory_of<'a>(root: &str, location: &'a str) -> Result<&'a str> {
    let directory = location[root.len()..].trim_matches('/');
    if directory.is_empty() {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Can't tell the files of a table from others in '{}', the root of its storage",
                location
            ),
        ));
    }
    Ok(directory)
}

async fn list_objects(
    operator: &Operator,
    root: &str,
    directory: &str,
    is_recursive: bool,
) -> Result<BoxStream<'static, Result<ListedFile>>> {
    // Ends with a slash, or it would also match other names that start with the same letters.
    let directory = format!("{}/", directory);
    let entries = operator.lister_with(&directory).recursive(is_recursive);
    let entries = match entries.await {
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => {
            return Ok(futures::stream::empty().boxed())
        }
        entries => entries.map_err(storage_error)?,
    };
    let root = root.to_string();
    let files = entries.filter_map(move |entry| {
        let file = match entry {
            Ok(entry) if entry.metadata().is_file() => Some(Ok(ListedFile {
                path: format!("{}{}", root, entry.path()),
                modified_at: time_of(entry.metadata()),
                size: entry.metadata().content_length(),
                etag: entry.metadata().etag().map(str::to_string),
            })),
            Ok(_) => None,
            Err(e) => Some(Err(storage_error(e))),
        };
        futures::future::ready(file)
    });
    Ok(files.boxed())
}

/// When the file at `path` was written, by the clock of the storage.
pub async fn modified_at(
    storage: &IcebergStorageFactory,
    config: &StorageConfig,
    path: &str,
) -> Result<Option<i64>> {
    match storage.access_for(config, path).await? {
        IcebergAccess::Properties(properties) if is_hdfs(path) => {
            let storage = HdfsStorage::new(storage, &properties);
            storage.modified_at(path).await.map(Some)
        }
        IcebergAccess::Properties(properties) => {
            let operator = open(&StorageConfig::from_props(properties), path)?;
            let metadata = operator.stat(&path[root_of(path).len()..]).await;
            Ok(time_of(&metadata.map_err(storage_error)?))
        }
        IcebergAccess::Client(client) => ClientStorage::new(client).modified_at(path).await,
    }
}

fn time_of(metadata: &Metadata) -> Option<i64> {
    let time = metadata.last_modified()?;
    Some(time.into_inner().as_millisecond())
}

/// The part of `location` that names its storage, with the slash after it.
pub fn root_of(location: &str) -> &str {
    if location.starts_with("file:") {
        let root = ["file:///", "file:/"]
            .iter()
            .find(|root| location.starts_with(**root));
        return &location[..root.map_or(0, |root| root.len())];
    }
    let authority = location.find("://").map_or(0, |i| i + "://".len());
    let root = location[authority..].find('/');
    &location[..root.map_or(location.len(), |i| authority + i + 1)]
}

/// Opens the storage of `location`.
fn open(config: &StorageConfig, location: &str) -> Result<Operator> {
    let url = Url::parse(location)?;
    let factory = match url.scheme() {
        "file" => {
            let mut config = FsConfig::default();
            config.root = Some("/".to_string());
            return Operator::from_config(config).map_err(storage_error);
        }
        "s3" | "s3a" | "s3n" => OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        },
        "gs" | "gcs" => OpenDalStorageFactory::Gcs,
        "abfs" | "abfss" | "wasb" | "wasbs" => OpenDalStorageFactory::Azdls,
        scheme => {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("Can't list files in storage of type '{}'", scheme),
            ))
        }
    };
    let host = url.host_str().unwrap_or_default();
    let operator = match settings(&factory, config)? {
        OpenDalStorage::S3 { config, .. } => {
            Operator::new(config.as_ref().clone().into_builder().bucket(host))
        }
        OpenDalStorage::Gcs { config, .. } => {
            let mut config = config.as_ref().clone();
            config.bucket = host.to_string();
            Operator::from_config(config)
        }
        OpenDalStorage::Azdls { config, .. } => {
            let mut builder = config.as_ref().clone().into_builder();
            if config.endpoint.is_none() {
                builder = builder.endpoint(&azure_endpoint(location).unwrap_or_default());
            }
            Operator::new(builder.filesystem(url.username()))
        }
        _ => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Unexpected storage of '{}'", url.scheme()),
            ))
        }
    };
    Ok(operator
        .map_err(storage_error)?
        .layer(TimeoutLayer::new().with_io_timeout(IO_TIMEOUT))
        .layer(RetryLayer::new()))
}

/// The settings of the storage client that iceberg-rust reads from `config`. It gives them out in
/// serialized form only.
fn settings(factory: &OpenDalStorageFactory, config: &StorageConfig) -> Result<OpenDalStorage> {
    let mut storage = serde_json::to_value(factory.build(config)?.as_ref())?;
    // Says which implementation of the trait this is.
    if let Some(fields) = storage.as_object_mut() {
        fields.remove("type");
    }
    Ok(serde_json::from_value(storage)?)
}

fn storage_error(error: opendal::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "Unable to list files").with_source(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::own_storage::{OwnStorage, OWN_STORAGE};
    use crate::remotefs::IcebergLocation;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::ObjectStore;
    use parking_lot::Mutex;

    fn config(properties: &[(&str, &str)]) -> StorageConfig {
        let properties = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()));
        StorageConfig::from_props(properties.collect())
    }

    #[tokio::test]
    async fn versions_of_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t").join("data");
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        let write = |content: &str, seconds: u64| {
            std::fs::write(&path, content).unwrap();
            let file = std::fs::File::options().write(true).open(&path).unwrap();
            let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds);
            file.set_modified(time).unwrap();
        };
        write("first", 1000);
        let factory = IcebergStorageFactory::new(true, Vec::new(), false);
        let location = format!("file://{}", path.display());
        let storage = OpenStorage::of(&factory, &config(&[]), &location).await;
        let storage = Arc::new(storage.unwrap());
        let version = storage.stat(&location).await.unwrap().version().unwrap();
        let file = storage.clone().open_version(&location, version).await;
        let file = file.unwrap();
        assert_eq!(file.read(0..5).await.unwrap(), "first");
        let is_lost = |e: Error| e.to_string().contains(LOST_FILE);
        // Of the same size.
        write("other", 2000);
        assert!(is_lost(file.read(0..5).await.unwrap_err()));
        let opened = storage.clone().open_version(&location, version).await;
        assert!(is_lost(opened.err().unwrap()));
        std::fs::remove_file(&path).unwrap();
        assert!(is_lost(file.read(0..5).await.unwrap_err()));
    }

    #[tokio::test]
    async fn files_of_a_directory() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["t/data/city=a b%2F/1.parquet", "t/2.avro", "t-other/3.avro"] {
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "data").unwrap();
        }
        let storage = IcebergStorageFactory::new(true, vec!["*".to_string()], false);
        let list = async |location: String| {
            let files = list_files(&storage, &config(&[]), &location).await.unwrap();
            let files: Vec<_> = files.try_collect().await.unwrap();
            assert!(files.iter().all(|f| f.modified_at.unwrap() > 0));
            assert!(files.iter().all(|f| f.size == "data".len() as u64));
            let mut paths: Vec<_> = files.into_iter().map(|f| f.path).collect();
            paths.sort();
            paths
        };
        let root = format!("file://{}", dir.path().display());
        for location in [format!("{}/t", root), format!("{}/t/", root)] {
            assert_eq!(
                list(location).await,
                [
                    format!("{}/t/2.avro", root),
                    format!("{}/t/data/city=a b%2F/1.parquet", root)
                ]
            );
        }
        assert!(list(format!("{}/missing", root)).await.is_empty());

        let location = format!("{}/t", root);
        let opened = OpenStorage::of(&storage, &config(&[]), &location).await;
        let opened = opened.unwrap();
        let files = opened.list(&location, false).await.unwrap();
        let files: Vec<_> = files.map_ok(|f| f.path).try_collect().await.unwrap();
        assert_eq!(files, [format!("{}/2.avro", location)]);
        for location in [format!("{}//t", root), format!("{}//", location)] {
            let message = opened.list(&location, true).await.err().unwrap();
            assert!(message.to_string().contains("empty names"), "{}", message);
        }

        let remote = IcebergStorageFactory::new(false, vec!["*".to_string()], false);
        for location in [root.as_str(), "s3://bucket", "s3://bucket/"] {
            let config = config(&[("s3.region", "us-east-1")]);
            assert!(list_files(&remote, &config, location).await.is_err());
        }
    }

    #[tokio::test]
    async fn own_storage_with_a_client() {
        let new_client = || -> Arc<dyn ObjectStore> { Arc::new(InMemory::new()) };
        let client = Arc::new(Mutex::new(new_client()));
        let current = client.clone();
        let own = OwnStorage::with_location(Box::new(move || {
            Ok(IcebergLocation::with_client(
                "abfss",
                "fs@account.dfs.core.windows.net",
                "tenant//iceberg-tables",
                current.lock().clone(),
            ))
        }));
        let factory =
            IcebergStorageFactory::new(false, vec![], false).with_own_storage(own.clone());
        let config = config(&[(OWN_STORAGE, "true")]);
        let storage = factory.build(&config).unwrap();

        let root = "abfss://fs@account.dfs.core.windows.net/tenant";
        let table = format!("{}/iceberg-tables/t", root);
        let files = ["1.avro", "city=a b%2F/2.parquet"].map(|name| format!("{}/{}", table, name));
        let other = format!("{}-other/3", table);
        for path in files.iter().chain([&other]) {
            storage.write(path, "data".into()).await.unwrap();
        }
        for location in [table.clone(), format!("{}/", table)] {
            let listed = list_files(&factory, &config, &location).await.unwrap();
            let mut listed: Vec<_> = listed.map_ok(|file| file.path).try_collect().await.unwrap();
            listed.sort();
            assert_eq!(listed, files);
        }
        let modified = modified_at(&factory, &config, &files[1]).await;
        assert!(modified.unwrap().unwrap() > 0);

        let outside = format!("{}/metastore/1", root);
        assert!(storage.read(&outside).await.is_err());
        assert!(list_files(&factory, &config, &outside).await.is_err());
        assert!(modified_at(&factory, &config, &outside).await.is_err());

        let paths = futures::stream::iter(files.clone()).boxed();
        storage.delete_stream(paths).await.unwrap();
        assert!(!storage.exists(&files[0]).await.unwrap());
        assert!(storage.exists(&other).await.unwrap());

        let opened = own.for_path(&other).unwrap();
        assert!(Arc::ptr_eq(&opened, &own.for_path(&other).unwrap()));
        *client.lock() = new_client();
        assert!(!Arc::ptr_eq(&opened, &own.for_path(&other).unwrap()));
        assert!(!storage.exists(&other).await.unwrap());
    }

    #[test]
    fn storage_has_the_settings_of_the_table() {
        let config = config(&[
            ("s3.region", "eu-north-1"),
            ("s3.endpoint", "http://localhost:9000"),
            ("s3.access-key-id", "id"),
            ("s3.secret-access-key", "secret"),
            ("s3.session-token", "token"),
            ("gcs.oauth2.token", "token"),
            ("adls.account-name", "account"),
            ("adls.account-key", "a2V5"),
        ]);
        let s3 = OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        };
        let OpenDalStorage::S3 { config: s3, .. } = settings(&s3, &config).unwrap() else {
            panic!("Expected S3");
        };
        assert_eq!(s3.region.as_deref(), Some("eu-north-1"));
        assert_eq!(s3.endpoint.as_deref(), Some("http://localhost:9000"));
        assert_eq!(s3.access_key_id.as_deref(), Some("id"));
        assert_eq!(s3.secret_access_key.as_deref(), Some("secret"));
        assert_eq!(s3.session_token.as_deref(), Some("token"));
        let OpenDalStorage::Gcs { config: gcs, .. } =
            settings(&OpenDalStorageFactory::Gcs, &config).unwrap()
        else {
            panic!("Expected Google Cloud Storage");
        };
        assert_eq!(gcs.token.as_deref(), Some("token"));
        let OpenDalStorage::Azdls { config: azure, .. } =
            settings(&OpenDalStorageFactory::Azdls, &config).unwrap()
        else {
            panic!("Expected Azure");
        };
        assert_eq!(azure.account_name.as_deref(), Some("account"));
        assert_eq!(azure.account_key.as_deref(), Some("a2V5"));

        for (location, root, name) in [
            ("s3://bucket/a/b", "s3://bucket/", "bucket"),
            ("s3a://bucket/a", "s3a://bucket/", "bucket"),
            ("gs://bucket/a", "gs://bucket/", "bucket"),
            (
                "abfss://fs@account.dfs.core.windows.net/a",
                "abfss://fs@account.dfs.core.windows.net/",
                "fs",
            ),
            (
                "wasbs://fs@account.blob.core.windows.net/a",
                "wasbs://fs@account.blob.core.windows.net/",
                "fs",
            ),
        ] {
            let operator = open(&config, location).unwrap();
            assert_eq!(operator.info().name(), name);
            assert_eq!(root_of(location), root);
        }
    }
}
