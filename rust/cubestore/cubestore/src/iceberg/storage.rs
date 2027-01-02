use crate::iceberg::catalog::{check_endpoints, check_token_host, check_unresolved_host};
use crate::iceberg::file_cache::{CachedFile, FileCache, Key, OpenFile};
use crate::iceberg::hdfs::{self, HdfsStorage};
use crate::iceberg::maintenance::listing::{root_of, FileVersion, OpenStorage};
use crate::iceberg::own_storage::{OwnStorage, OWN_STORAGE};
use crate::iceberg::vended::{current_settings, VendedStorage, VENDED_ACCESS};
use crate::import::host_filter::LocationHostFilter;
use crate::remotefs::IcebergAccess;
use crate::CubeError;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use iceberg_storage_opendal::{OpenDalResolvingStorageFactory, OPENDAL_IO_TIMEOUT_MS};
use serde_derive::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Steps of queries can keep a busy node from reading an answer that is there, and a query that
/// can't read a file fails.
pub const IO_TIMEOUT: Duration = Duration::from_secs(60);

/// Builds object storage clients by the scheme of each path. Locations and storage endpoints
/// come from the catalog, so they are held to what the node allows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergStorageFactory {
    allow_local_fs: bool,
    allow_hosts: Vec<String>,
    deny_private_ips: bool,
    /// Keeps files that were read. Each node has its own.
    #[serde(skip)]
    cache: Option<Arc<FileCache>>,
    /// Each node has its own.
    #[serde(skip)]
    own: Option<Arc<OwnStorage>>,
}

impl IcebergStorageFactory {
    pub fn new(allow_local_fs: bool, allow_hosts: Vec<String>, deny_private_ips: bool) -> Self {
        Self {
            allow_local_fs,
            allow_hosts,
            deny_private_ips,
            cache: None,
            own: None,
        }
    }

    pub fn with_cache(mut self, cache: Option<Arc<FileCache>>) -> Self {
        self.cache = cache;
        self
    }

    /// What opens `path` now, for clients that can't replace credentials. Refuses a path or settings
    /// that the node doesn't allow.
    pub async fn access_for(&self, config: &StorageConfig, path: &str) -> Result<IcebergAccess> {
        if config.props().contains_key(OWN_STORAGE) {
            return self.own_storage()?.access_for(path);
        }
        let config = current_settings(self, config, path).await?;
        check_endpoints(&self.filter()?, config.props()).map_err(denied)?;
        self.check_path(path)?;
        Ok(IcebergAccess::Properties(config.props().clone()))
    }

    pub fn with_own_storage(mut self, own: Arc<OwnStorage>) -> Self {
        self.own = Some(own);
        self
    }

    fn own_storage(&self) -> Result<&Arc<OwnStorage>> {
        self.own.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "This node doesn't know the storage of Cube Store",
            )
        })
    }

    pub fn filter(&self) -> Result<LocationHostFilter> {
        LocationHostFilter::new(&self.allow_hosts, self.deny_private_ips).map_err(denied)
    }

    /// Refuses a server that the node may not connect to. `name` tells where its address is from.
    pub fn check_server(&self, name: &str, address: &str) -> Result<()> {
        let filter = self.filter()?;
        let url = format!("http://{}", address);
        filter.check(&url).map_err(denied)?;
        check_unresolved_host(&filter, name, &url).map_err(denied)
    }

    fn check_path(&self, path: &str) -> Result<()> {
        if !self.allow_local_fs {
            check_is_remote(path)?;
        }
        let Some(endpoint) = azure_endpoint(path) else {
            return Ok(());
        };
        if !is_exact(path) {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Can't use '{}': Azure Storage would open another file",
                    path
                ),
            ));
        }
        let filter = self.filter()?;
        check_endpoints(&filter, [(&"endpoint".to_string(), &endpoint)]).map_err(denied)?;
        check_token_host(&filter, "location", &endpoint).map_err(denied)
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

/// Whether a file never changes once it is there, and takes longer to read than from the disk.
fn can_be_kept(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or_default();
    // Some catalogs name the metadata of each version of a table by its number only, and a table
    // that is created again starts from the same one.
    let is_metadata = name.contains(".metadata.json") || name.starts_with("version-hint");
    !is_metadata && check_is_remote(path).is_ok()
}

/// Whether a property says where files are or with what they are opened.
pub fn is_storage_property(name: &str) -> bool {
    ["s3.", "gcs.", "adls.", "client."]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || hdfs::is_option(name)
}

/// Tells who may read the files, so that nobody gets files that others have read. Doesn't have the
/// name of the source, because files are the same whatever table they are in.
fn cache_scope(properties: &HashMap<String, String>, inner: &Inner) -> Result<Key> {
    let identity = match inner {
        Inner::Fixed(_) => {
            let properties = properties
                .iter()
                .filter(|(name, _)| is_storage_property(name));
            serde_json::to_vec(&properties.collect::<BTreeMap<_, _>>())?
        }
        Inner::Vended(storage) => storage.identity()?,
        // Without the credentials, which are replaced while the node runs.
        Inner::Own => OWN_STORAGE.as_bytes().to_vec(),
    };
    Ok(Sha256::digest(&identity).into())
}

/// Paths of Azure storage name the host to connect to, unlike those of S3 and Google Cloud.
pub fn azure_endpoint(path: &str) -> Option<String> {
    let url = url::Url::parse(path).ok()?;
    let scheme = match url.scheme() {
        "abfs" | "wasb" => "http",
        "abfss" | "wasbs" => "https",
        _ => return None,
    };
    let host = url.host_str()?.to_ascii_lowercase();
    // Blob storage is read through the other service of the same account.
    Some(format!(
        "{}://{}",
        scheme,
        host.replacen(".blob.", ".dfs.", 1)
    ))
}

/// Whether the storage client opens the file that the path names. For Azure, it parses the path as a
/// URL and takes as many characters from the end of the original as the parsed path has. These are
/// of another file if parsing changes the path, like `%2e%2e`, `?` and spaces do.
pub fn is_exact(path: &str) -> bool {
    if azure_endpoint(path).is_none() {
        return true;
    }
    let written = path
        .split_once("://")
        .and_then(|(_, rest)| rest.find('/').map(|start| &rest[start..]));
    url::Url::parse(path).is_ok_and(|url| Some(url.path()) == written)
}

fn denied(error: CubeError) -> Error {
    Error::new(ErrorKind::FeatureUnsupported, error.message)
}

/// Opens storage whose endpoints the node allows. Paths are left to the caller to check.
pub fn open_storage(
    factory: &IcebergStorageFactory,
    properties: HashMap<String, String>,
) -> Result<Arc<dyn Storage>> {
    check_endpoints(&factory.filter()?, &properties).map_err(denied)?;
    let hdfs = HdfsStorage::new(factory, &properties);
    Ok(Arc::new(StorageByScheme {
        hdfs: Arc::new(hdfs),
        other: open_client(properties)?,
    }))
}

/// Opens storage of the kinds that the library has clients for.
pub fn open_client(mut properties: HashMap<String, String>) -> Result<Arc<dyn Storage>> {
    properties
        .entry(OPENDAL_IO_TIMEOUT_MS.to_string())
        .or_insert_with(|| IO_TIMEOUT.as_millis().to_string());
    OpenDalResolvingStorageFactory::new().build(&StorageConfig::from_props(properties))
}

/// Opens HDFS with a client of its own, because that of the library can't sign in with a keytab.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StorageByScheme {
    hdfs: Arc<dyn Storage>,
    other: Arc<dyn Storage>,
}

impl StorageByScheme {
    fn of(&self, path: &str) -> &Arc<dyn Storage> {
        match hdfs::is_hdfs(path) {
            true => &self.hdfs,
            false => &self.other,
        }
    }
}

#[async_trait]
#[typetag::serde(name = "CubeStoreStorageByScheme")]
impl Storage for StorageByScheme {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.of(path).exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.of(path).metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.of(path).read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.of(path).reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.of(path).write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.of(path).writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.of(path).delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.of(path).delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        let paths = paths.collect::<Vec<_>>().await;
        let (hdfs, other): (Vec<_>, Vec<_>) = paths.into_iter().partition(|p| hdfs::is_hdfs(p));
        let mut deleted = Ok(());
        for (storage, paths) in [(&self.hdfs, hdfs), (&self.other, other)] {
            if !paths.is_empty() {
                let paths = futures::stream::iter(paths).boxed();
                deleted = deleted.and(storage.delete_stream(paths).await);
            }
        }
        deleted
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.of(path).new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.of(path).new_output(path)
    }
}

#[typetag::serde(name = "CubeStoreIcebergStorageFactory")]
impl StorageFactory for IcebergStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let properties = config.props().clone();
        let inner = if properties.contains_key(OWN_STORAGE) {
            Inner::Own
        } else {
            match config.get(VENDED_ACCESS) {
                Some(access) => {
                    Inner::Vended(VendedStorage::new(self.clone(), properties, access)?)
                }
                None => Inner::Fixed(open_storage(self, properties)?),
            }
        };
        let kept = match &self.cache {
            Some(cache) => Some((cache.clone(), cache_scope(config.props(), &inner)?)),
            None => None,
        };
        Ok(Arc::new(CheckedStorage {
            inner,
            allowed: self.clone(),
            kept,
            config: config.clone(),
            clients: Default::default(),
        }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Inner {
    Fixed(Arc<dyn Storage>),
    Vended(VendedStorage),
    /// The storage of Cube Store itself.
    Own,
}

tokio::task_local! {
    static OUTPUTS: parking_lot::Mutex<Vec<String>>;
}

/// Runs `write` and returns also the paths of the files that it wrote itself, not in other tasks.
pub async fn with_outputs<T>(write: impl Future<Output = T>) -> (T, Vec<String>) {
    let write = async {
        let result = write.await;
        (
            result,
            OUTPUTS.with(|outputs| std::mem::take(&mut *outputs.lock())),
        )
    };
    OUTPUTS.scope(Default::default(), write).await
}

tokio::task_local! {
    static VERSION: Option<i64>;
}

/// Runs `open`, which opens a file whose content can be replaced by another one. `version` tells its
/// contents apart, as `ListedFile::version` does. Reading fails if the file has another version. A
/// file whose version is not known is not checked, and not kept.
pub async fn with_version<T>(version: Option<i64>, open: impl Future<Output = T>) -> T {
    VERSION.scope(version, open).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckedStorage {
    inner: Inner,
    allowed: IcebergStorageFactory,
    /// Where files are kept that were read, and the scope of these.
    #[serde(skip)]
    kept: Option<(Arc<FileCache>, Key)>,
    config: StorageConfig,
    #[serde(skip)]
    clients: VersionClients,
}

/// By the part of paths that names the storage. A new client can have to sign in first.
#[derive(Clone, Default)]
struct VersionClients(Arc<tokio::sync::Mutex<HashMap<String, Arc<OpenStorage>>>>);

impl std::fmt::Debug for VersionClients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VersionClients")
    }
}

/// Opens one version of files whose content can be replaced by another one.
struct VersionedStorage {
    storage: CheckedStorage,
    version: i64,
}

#[async_trait]
impl OpenFile for VersionedStorage {
    async fn open(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let client = self.storage.client(path).await?;
        let file: FileVersion = client.open_version(path, self.version).await?;
        Ok(Box::new(file))
    }

    async fn size(&self, path: &str) -> Result<u64> {
        let client = self.storage.client(path).await?;
        Ok(client.check_version(path, self.version).await?.size)
    }
}

impl CheckedStorage {
    fn cache_for(&self, path: &str) -> Option<&(Arc<FileCache>, Key)> {
        self.kept.as_ref().filter(|_| can_be_kept(path))
    }

    async fn client(&self, path: &str) -> Result<Arc<OpenStorage>> {
        self.check_path(path)?;
        let mut clients = self.clients.0.lock().await;
        if let Some(client) = clients.get(root_of(path)) {
            return Ok(client.clone());
        }
        let client = Arc::new(OpenStorage::of(&self.allowed, &self.config, path).await?);
        clients.insert(root_of(path).to_string(), client.clone());
        Ok(client)
    }

    fn check_path(&self, path: &str) -> Result<()> {
        match &self.inner {
            Inner::Own => self.allowed.own_storage()?.check_path(path),
            _ => self.allowed.check_path(path),
        }
    }

    async fn for_path(&self, path: &str) -> Result<Arc<dyn Storage>> {
        self.check_path(path)?;
        match &self.inner {
            Inner::Own => self.allowed.own_storage()?.for_path(path),
            Inner::Fixed(storage) => Ok(storage.clone()),
            Inner::Vended(storage) => storage.for_path(path).await,
        }
    }
}

#[async_trait]
impl OpenFile for CheckedStorage {
    async fn open(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.check_path(path)?;
        match &self.inner {
            Inner::Fixed(storage) => storage.reader(path).await,
            Inner::Vended(storage) => storage.reader(path).await,
            Inner::Own => self.allowed.own_storage()?.reader(path).await,
        }
    }

    async fn size(&self, path: &str) -> Result<u64> {
        Ok(Storage::metadata(self, path).await?.size)
    }
}

#[async_trait]
#[typetag::serde(name = "CubeStoreCheckedStorage")]
impl Storage for CheckedStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.for_path(path).await?.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        if let Ok(Some(version)) = VERSION.try_with(|version| *version) {
            let storage = self.clone();
            let size = VersionedStorage { storage, version }.size(path).await?;
            return Ok(FileMetadata { size });
        }
        self.for_path(path).await?.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let read = async { self.for_path(path).await?.read(path).await };
        match self.cache_for(path) {
            Some((cache, scope)) => {
                self.check_path(path)?;
                cache.read(scope, path, read).await
            }
            None => read.await,
        }
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.check_path(path)?;
        let source: Box<dyn OpenFile>;
        let version = VERSION.try_with(|version| *version);
        match version {
            // Files of Iceberg tables have one content.
            Err(_) => source = Box::new(self.clone()),
            Ok(Some(version)) => {
                let storage = self.clone();
                source = Box::new(VersionedStorage { storage, version });
            }
            Ok(None) => return self.open(path).await,
        }
        let Some((cache, scope)) = self.cache_for(path) else {
            return source.open(path).await;
        };
        let scope = match version {
            Ok(Some(version)) => {
                let scope = Sha256::new().chain_update(scope);
                scope.chain_update(version.to_le_bytes()).finalize().into()
            }
            _ => *scope,
        };
        let file = CachedFile::new(cache.clone(), scope, path.to_string(), source);
        Ok(Box::new(file))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.for_path(path).await?.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.for_path(path).await?.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.for_path(path).await?.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.for_path(path).await?.delete_prefix(path).await
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        // Files of a table can need different credentials. If some of these can't delete files, the
        // files of the others still go.
        let mut failed = None;
        let mut groups: Vec<(Arc<dyn Storage>, Vec<String>)> = Vec::new();
        while let Some(path) = paths.next().await {
            let storage = match self.for_path(&path).await {
                Ok(storage) => storage,
                Err(e) => {
                    failed.get_or_insert(e);
                    continue;
                }
            };
            match groups.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &storage)) {
                Some((_, paths)) => paths.push(path),
                None => groups.push((storage, vec![path])),
            }
        }
        for (storage, paths) in groups {
            let paths = futures::stream::iter(paths).boxed();
            if let Err(e) = storage.delete_stream(paths).await {
                failed.get_or_insert(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    // The files returned here have only `inner` if it never changes, the cache doesn't take them,
    // and nobody replaces them: their path was checked and doesn't change either.
    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.check_path(path)?;
        let is_plain = self.cache_for(path).is_none() && VERSION.try_with(|_| ()).is_err();
        match &self.inner {
            Inner::Fixed(storage) if is_plain => storage.new_input(path),
            _ => Ok(InputFile::new(Arc::new(self.clone()), path.to_string())),
        }
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.check_path(path)?;
        let _ = OUTPUTS.try_with(|outputs| outputs.lock().push(path.to_string()));
        match &self.inner {
            Inner::Fixed(storage) => storage.new_output(path),
            Inner::Vended(_) | Inner::Own => {
                Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
            }
        }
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

    #[tokio::test]
    async fn files_are_deleted_if_those_in_other_storage_can_not_be() {
        let hosts = vec!["other.example.com".to_string()];
        let factory = IcebergStorageFactory::new(true, hosts, false);
        let storage = open_storage(&factory, HashMap::new()).unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        let paths = [
            "hdfs://nn.example.com/w/f".to_string(),
            format!("file://{}", file.path().display()),
        ];
        let paths = futures::stream::iter(paths).boxed();
        let error = storage.delete_stream(paths).await.unwrap_err();
        assert!(error.to_string().contains("ALLOW_HOSTS"), "{}", error);
        assert!(!file.path().exists());
    }

    #[test]
    fn busy_nodes_have_time_to_read_answers() {
        let timeout = |properties: &[(&str, &str)]| {
            let properties = properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()));
            let storage = open_storage(&factory(false), properties.collect()).unwrap();
            let storage = serde_json::to_value(&storage).unwrap();
            storage["other"]["props"][OPENDAL_IO_TIMEOUT_MS].clone()
        };
        assert_eq!(timeout(&[]), "60000");
        assert_eq!(timeout(&[(OPENDAL_IO_TIMEOUT_MS, "5000")]), "5000");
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
    fn unresolved_hosts_have_to_be_listed_by_name() {
        let open = |deny: bool, endpoint: &str, path: &str| {
            let factory = IcebergStorageFactory::new(false, vec!["*".to_string()], deny);
            FileIOBuilder::new(Arc::new(factory))
                .with_prop("s3.endpoint", endpoint)
                .with_prop("s3.region", "us-east-1")
                .build()
                .new_input(path)
                .map(|_| ())
        };
        // `localhost` stands for any name that leads to a private address.
        let azure = "abfss://fs@account.dfs.core.windows.net/f";
        open(false, "http://localhost:9000", "s3://bucket/f").unwrap();
        open(false, "https://1.1.1.1", azure).unwrap();
        for (deny, endpoint, path) in [
            (true, "http://localhost:9000", "s3://bucket/f"),
            // Could redirect to a private address.
            (true, "https://1.1.1.1", "s3://bucket/f"),
            (
                false,
                "https://1.1.1.1",
                "abfss://fs@account.dfs.example.com/f",
            ),
            (
                false,
                "https://1.1.1.1",
                "wasb://fs@account.blob.example.com/f",
            ),
        ] {
            let err = open(deny, endpoint, path).unwrap_err().to_string();
            assert!(err.contains("has to be listed"), "{}: {}", path, err);
        }
        let listed = factory(false);
        listed
            .check_path("abfss://fs@a.dfs.example.com/f")
            .unwrap_err();
    }

    #[test]
    fn azure_paths_that_name_another_file() {
        let hosts = vec!["account.dfs.core.windows.net".to_string()];
        let factory = IcebergStorageFactory::new(false, hosts, false);
        let start = "abfss://fs@account.dfs.core.windows.net";
        for path in ["/t/data/1.parquet", "/t/data/a=%20b%2F..c/1.parquet", "/f"] {
            factory.check_path(&format!("{}{}", start, path)).unwrap();
        }
        for path in [
            "/t/data/%2e%2e/%2E%2E/other/1.parquet",
            "/t/data/../../other/1.parquet",
            "/t/data/./1.parquet",
            "/t/data/a?/other/1.parquet",
            "/t/data/a#/other/1.parquet",
            "/t/data/a b.parquet",
            "/t/data/a\tb.parquet",
            "/t/data/1.parquet ",
            "?/t/data/1.parquet",
            "",
        ] {
            let path = format!("{}{}", start, path);
            let error = factory.check_path(&path).unwrap_err().to_string();
            assert!(error.contains("another file"), "{}: {}", path, error);
        }
        // Others take the path as it is.
        assert!(is_exact("s3://b/t/data/a?b#c d.parquet"));
        assert!(is_exact("/t/data/a?b.parquet"));
    }

    #[test]
    fn only_remote_files_that_never_change_are_kept() {
        for path in [
            "s3://b/t/data/a.parquet",
            "gs://b/t/metadata/snap-1.avro",
            "abfss://fs@a.dfs.core.windows.net/t/stats.puffin",
        ] {
            assert!(can_be_kept(path), "{}", path);
        }
        for path in [
            "s3://b/t/metadata/v1.metadata.json",
            "s3://b/t/metadata/v1.metadata.json.gz",
            "s3://b/t/metadata/v1.gz.metadata.json",
            "s3://b/t/metadata/version-hint.text",
            "file:///t/data/a.parquet",
            "/t/data/a.parquet",
        ] {
            assert!(!can_be_kept(path), "{}", path);
        }
    }

    #[test]
    fn kept_files_are_for_those_with_the_same_access() {
        let scope = |options: &[(&str, &str)]| {
            let options = options.iter();
            let options = options.map(|(name, value)| (name.to_string(), value.to_string()));
            let options = options.collect::<HashMap<_, _>>();
            let storage = open_storage(&factory(false), HashMap::new()).unwrap();
            cache_scope(&options, &Inner::Fixed(storage)).unwrap()
        };
        let (id, key) = (("s3.access-key-id", "a"), ("s3.secret-access-key", "k"));
        let own = scope(&[id, key]);
        assert_eq!(own, scope(&[key, ("warehouse", "s3://b/w"), id]));
        assert_ne!(own, scope(&[id, ("s3.secret-access-key", "other")]));
        assert_ne!(own, scope(&[id, key, ("s3.endpoint", "https://1.1.1.1")]));
        assert_ne!(own, scope(&[]));

        // Tables in the storage of Cube Store are apart from sources without options.
        let own_storage = cache_scope(&HashMap::new(), &Inner::Own).unwrap();
        assert_ne!(own_storage, scope(&[]));
    }

    #[test]
    fn the_permission_survives_serialization() {
        let io = FileIOBuilder::new(Arc::new(factory(false))).build();
        let io = iceberg::io::FileIO::deserialize_all(&io.serialize_all().unwrap()).unwrap();
        assert!(io.new_input("file:///f").is_err());
    }
}
