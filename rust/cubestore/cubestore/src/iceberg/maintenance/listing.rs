//! Lists files in storage, which the `Storage` of iceberg-rust can't do.

use crate::iceberg::client_storage::ClientStorage;
use crate::iceberg::hdfs::{is_hdfs, HdfsStorage};
use crate::iceberg::storage::{azure_endpoint, IcebergStorageFactory};
use crate::remotefs::IcebergAccess;
use futures::stream::{BoxStream, StreamExt};
use iceberg::io::{StorageConfig, StorageFactory};
use iceberg::{Error, ErrorKind, Result};
use iceberg_storage_opendal::{OpenDalStorage, OpenDalStorageFactory};
use opendal::layers::{RetryLayer, TimeoutLayer};
use opendal::services::FsConfig;
use opendal::{Configurator, Metadata, Operator};
use url::Url;

pub struct ListedFile {
    /// The full location, as tables name it.
    pub path: String,
    /// Milliseconds since the epoch, if the storage tells it.
    pub modified_at: Option<i64>,
}

/// Lists all files under the directory `location`, with the settings that `config` has for
/// reading it.
pub async fn list_files(
    storage: &IcebergStorageFactory,
    config: &StorageConfig,
    location: &str,
) -> Result<BoxStream<'static, Result<ListedFile>>> {
    // Credentials can be for all that starts with the directory and its slash.
    let directory = format!("{}/", location.trim_end_matches('/'));
    let access = storage.access_for(config, &directory).await?;
    let root = root_of(location);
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
    let operator = match access {
        IcebergAccess::Properties(properties) if is_hdfs(location) => {
            let storage = HdfsStorage::new(storage, &properties);
            return storage.list(location).await;
        }
        IcebergAccess::Properties(properties) => {
            open(&StorageConfig::from_props(properties), location)?
        }
        IcebergAccess::Client(client) => return ClientStorage::new(client).list(root, directory),
    };
    // Ends with a slash, or it would also match other names that start with the same letters.
    let directory = format!("{}/", directory);
    let entries = match operator.lister_with(&directory).recursive(true).await {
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
fn root_of(location: &str) -> &str {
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
        .layer(TimeoutLayer::new())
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
    use std::sync::Arc;

    fn config(properties: &[(&str, &str)]) -> StorageConfig {
        let properties = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()));
        StorageConfig::from_props(properties.collect())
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
