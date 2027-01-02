//! Storage credentials that a REST catalog sends with a table. They are short-lived, so the files
//! are opened with new ones when the old ones are about to expire.

use crate::iceberg::own_storage::OWN_STORAGE;
use crate::iceberg::rest_catalog::RestConnection;
use crate::iceberg::storage::{is_storage_property, open_storage, IcebergStorageFactory};
use async_trait::async_trait;
use bytes::Bytes;
use iceberg::io::{FileRead, Storage, StorageConfig, StorageFactory};
use iceberg::{Error, ErrorKind, NamespaceIdent, Result, Runtime, TableIdent};
use iceberg_catalog_rest::{LoadTableResult, StorageCredential};
use parking_lot::Mutex;
use serde_derive::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Property of storage clients with a `VendedAccess`. Everything that opens the files of a table,
/// here or on a worker, gets its properties.
pub const VENDED_ACCESS: &str = "cubestore.vended-access";

/// Files that are being written keep the credentials they were opened with, so new ones are
/// requested well before the old ones expire.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
/// For credentials without a time of expiry. The clouds issue none for less than 15 minutes.
const DEFAULT_LIFETIME: Duration = Duration::from_secs(900);
const RETRY_INTERVAL: Duration = Duration::from_secs(30);

const SAS_TOKEN: &str = "adls.sas-token";
const SAS_TOKEN_EXPIRY: &str = "adls.sas-token-expires-at-ms";

/// Credentials for one kind of storage. A source that has some of them uses them alone, because
/// parts of two credentials don't work together.
struct StorageKind {
    credentials: &'static [&'static str],
    /// What expires, with the time when it does.
    temporary: (&'static str, &'static str),
    refresh_endpoint: &'static str,
    refresh_enabled: &'static str,
}

const STORAGE_KINDS: &[StorageKind] = &[
    StorageKind {
        credentials: &[
            "s3.access-key-id",
            "s3.secret-access-key",
            "s3.session-token",
            "s3.session-token-expires-at-ms",
            // The node can assume the role, but the user of the catalog's credentials can't.
            "client.assume-role.arn",
        ],
        temporary: ("s3.session-token", "s3.session-token-expires-at-ms"),
        refresh_endpoint: "client.refresh-credentials-endpoint",
        refresh_enabled: "client.refresh-credentials-enabled",
    },
    StorageKind {
        credentials: &[
            "gcs.oauth2.token",
            "gcs.oauth2.token-expires-at",
            "gcs.credentials-json",
        ],
        temporary: ("gcs.oauth2.token", "gcs.oauth2.token-expires-at"),
        refresh_endpoint: "gcs.oauth2.refresh-credentials-endpoint",
        refresh_enabled: "gcs.oauth2.refresh-credentials-enabled",
    },
    StorageKind {
        credentials: &[
            SAS_TOKEN,
            SAS_TOKEN_EXPIRY,
            "adls.account-key",
            "adls.connection-string",
            "adls.client-id",
            "adls.client-secret",
        ],
        temporary: (SAS_TOKEN, SAS_TOKEN_EXPIRY),
        refresh_endpoint: "adls.refresh-credentials-endpoint",
        refresh_enabled: "adls.refresh-credentials-enabled",
    },
];

impl StorageKind {
    fn is_credential(&self, name: &str) -> bool {
        self.credentials.contains(&name)
            // Those of Azure can end with the name of the account.
            || [SAS_TOKEN, SAS_TOKEN_EXPIRY].iter().any(|sas| {
                self.credentials.contains(sas)
                    && name.strip_prefix(sas).is_some_and(|rest| rest.starts_with('.'))
            })
    }

    fn is_used_by<'a>(&self, mut names: impl Iterator<Item = &'a String>) -> bool {
        names.any(|name| self.is_credential(name))
    }
}

/// The credentials of one response, each for the files that start with its prefix.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StorageCredentials(Vec<StorageCredential>);

impl StorageCredentials {
    /// Whether the options of a source have credentials for storage.
    pub fn has_any(properties: &BTreeMap<String, String>) -> bool {
        STORAGE_KINDS
            .iter()
            .any(|kind| kind.is_used_by(properties.keys()))
    }

    /// Older catalogs send credentials in the configuration of a table. Those of the list win.
    pub fn from_response(
        config: &HashMap<String, String>,
        credentials: Option<Vec<StorageCredential>>,
    ) -> Self {
        let credentials = credentials.unwrap_or_default();
        if !credentials.is_empty() {
            return Self(credentials);
        }
        let config = config
            .iter()
            .filter(|(name, _)| is_credential(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        if config.is_empty() {
            return Self::default();
        }
        Self(vec![StorageCredential {
            prefix: String::new(),
            config,
        }])
    }

    /// Without what the source has credentials of its own for.
    fn without_own(mut self, own: &BTreeMap<String, String>) -> Self {
        for kind in own_kinds(own) {
            for credential in &mut self.0 {
                credential
                    .config
                    .retain(|name, _| !kind.is_credential(name));
            }
        }
        self.0.retain(|credential| !credential.config.is_empty());
        self
    }

    /// Without settings that say where the storage is.
    fn only_credentials(mut self) -> Self {
        for credential in &mut self.0 {
            credential.config.retain(|name, _| is_credential(name));
        }
        self
    }

    /// The most specific one for a file.
    fn position(&self, path: &str) -> Option<usize> {
        let path = plain_scheme(path);
        self.0
            .iter()
            .enumerate()
            .filter(|(_, credential)| path.starts_with(&plain_scheme(&credential.prefix)))
            .max_by_key(|(_, credential)| credential.prefix.len())
            .map(|(i, _)| i)
    }

    /// When the first of them expires. `None` if they are not of the kind that does.
    fn lifetime(&self, issued_at: SystemTime) -> Option<Lifetime> {
        let configs = || self.0.iter().map(|credential| &credential.config);
        let mut is_temporary = false;
        let mut expires_at = None::<SystemTime>;
        for kind in STORAGE_KINDS {
            let (token, expiry) = kind.temporary;
            let with_name = |known: &str, name: &str| {
                name.strip_prefix(known)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
            };
            for (name, value) in configs().flatten() {
                is_temporary |= with_name(token, name);
                if !with_name(expiry, name) {
                    continue;
                }
                if let Ok(millis) = value.parse::<u64>() {
                    let at = UNIX_EPOCH + Duration::from_millis(millis);
                    expires_at = Some(expires_at.map_or(at, |other| other.min(at)));
                }
            }
        }
        if !is_temporary {
            return None;
        }
        let left = expires_at.map_or(DEFAULT_LIFETIME, |at| {
            at.duration_since(issued_at).unwrap_or_default()
        });
        // Credentials for a few minutes would otherwise be replaced with every request.
        let margin = REFRESH_MARGIN.min(left / 2);
        Some(Lifetime {
            refresh_at: issued_at + left - margin,
            expires_at,
        })
    }
}

fn is_credential(name: &str) -> bool {
    STORAGE_KINDS.iter().any(|kind| kind.is_credential(name))
}

/// Paths of S3 have three schemes for the same thing.
fn plain_scheme(path: &str) -> String {
    match path.split_once("://") {
        Some(("s3a" | "s3n", rest)) => format!("s3://{}", rest),
        _ => path.to_string(),
    }
}

fn own_kinds(own: &BTreeMap<String, String>) -> impl Iterator<Item = &'static StorageKind> + '_ {
    STORAGE_KINDS
        .iter()
        .filter(|kind| kind.is_used_by(own.keys()))
}

#[derive(Debug, Clone, Copy)]
struct Lifetime {
    refresh_at: SystemTime,
    /// As the catalog has told.
    expires_at: Option<SystemTime>,
}

/// What it takes to open files with the credentials of a catalog, and to ask it for new ones.
#[derive(Clone, Serialize, Deserialize)]
struct VendedAccess {
    /// Options of the source.
    source: BTreeMap<String, String>,
    namespace: Vec<String>,
    table: String,
    /// Where the catalog gives new credentials. Without it, the table is loaded again.
    refresh_endpoint: Option<String>,
    can_refresh: bool,
    credentials: StorageCredentials,
    /// Files can be opened long after that, and on another node.
    issued_at: SystemTime,
    /// Ignores all else that the catalog sends with them, such as an endpoint.
    #[serde(default)]
    only_credentials: bool,
}

/// What the files of a table are opened with.
pub struct TableStorage {
    pub properties: HashMap<String, String>,
    /// For new queries, because each worker would have to replace older credentials.
    pub good_until: Option<SystemTime>,
}

/// Properties of the source win over those of the table, and these over those of the catalog.
pub fn table_storage(
    source: &BTreeMap<String, String>,
    catalog: &HashMap<String, String>,
    table: &TableIdent,
    loaded: &LoadTableResult,
) -> Result<TableStorage> {
    let mut properties = catalog.clone();
    properties.extend(loaded.config.clone());
    properties.retain(|name, _| {
        name != VENDED_ACCESS
            && name != OWN_STORAGE
            && !own_kinds(source).any(|kind| kind.is_credential(name))
    });
    properties.extend(source.clone());

    let credentials =
        StorageCredentials::from_response(&loaded.config, loaded.storage_credentials.clone())
            .without_own(source);
    if credentials.0.is_empty() {
        return Ok(TableStorage {
            properties,
            good_until: None,
        });
    }
    let property = |name: &str| {
        let sent = credentials.0.iter().find_map(|c| c.config.get(name));
        properties.get(name).or(sent).cloned()
    };
    let kinds = || {
        STORAGE_KINDS.iter().filter(|kind| {
            let mut configs = credentials.0.iter().map(|c| &c.config);
            configs.any(|config| kind.is_used_by(config.keys()))
        })
    };
    let access = VendedAccess {
        source: source.clone(),
        namespace: table.namespace().as_ref().clone(),
        table: table.name().to_string(),
        refresh_endpoint: kinds().find_map(|kind| property(kind.refresh_endpoint)),
        can_refresh: !kinds()
            .any(|kind| property(kind.refresh_enabled).is_some_and(|enabled| enabled == "false")),
        credentials,
        issued_at: SystemTime::now(),
        only_credentials: false,
    };
    properties.insert(VENDED_ACCESS.to_string(), serde_json::to_string(&access)?);
    let lifetime = access.credentials.lifetime(access.issued_at);
    let good_until = lifetime.map(|lifetime| match access.can_refresh {
        true => lifetime.refresh_at,
        false => access.issued_at,
    });
    Ok(TableStorage {
        properties,
        good_until,
    })
}

/// The settings of a table for statements that delete files, which have to find all files of the
/// table in the storage that has its `directory`. A catalog could name another endpoint for some of
/// them, now or with new credentials.
pub fn in_one_storage(config: &StorageConfig, directory: &str) -> Result<StorageConfig> {
    let Some(access) = config.get(VENDED_ACCESS) else {
        return Ok(config.clone());
    };
    let mut access: VendedAccess = serde_json::from_str(access)?;
    let mut properties = config.props().clone();
    if let Some(i) = access.credentials.position(directory) {
        let sent = access.credentials.0[i].config.iter();
        let sent = sent.filter(|(name, _)| !is_credential(name) && *name != OWN_STORAGE);
        properties.extend(sent.map(|(name, value)| (name.clone(), value.clone())));
        properties.extend(access.source.clone());
    }
    access.only_credentials = true;
    properties.insert(VENDED_ACCESS.to_string(), serde_json::to_string(&access)?);
    Ok(StorageConfig::from_props(properties))
}

/// The settings that open the files in `directory` now, for clients that can't replace credentials.
pub async fn current_settings(
    factory: &IcebergStorageFactory,
    config: &StorageConfig,
    directory: &str,
) -> Result<StorageConfig> {
    let Some(access) = config.get(VENDED_ACCESS) else {
        return Ok(config.clone());
    };
    let storage = VendedStorage::new(factory.clone(), config.props().clone(), access)?;
    let credentials = &storage.current().await?.credentials;
    let credential = credentials.position(directory).map(|i| &credentials.0[i]);
    Ok(StorageConfig::from_props(storage.properties(credential)))
}

/// For the library's client, which passes on everything that a catalog sends. With an access of its
/// own making, a catalog could have this node sign in elsewhere.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WithoutAccess(pub Arc<dyn StorageFactory>);

#[typetag::serde(name = "CubeStoreWithoutAccess")]
impl StorageFactory for WithoutAccess {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let mut properties = config.props().clone();
        properties.remove(VENDED_ACCESS);
        properties.remove(OWN_STORAGE);
        self.0.build(&StorageConfig::from_props(properties))
    }
}

/// Opens files with the current credentials of a catalog.
#[derive(Clone, Serialize, Deserialize)]
pub struct VendedStorage {
    factory: IcebergStorageFactory,
    properties: HashMap<String, String>,
    access: VendedAccess,
    #[serde(skip)]
    state: Arc<State>,
}

impl fmt::Debug for VendedStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedStorage")
            .field("namespace", &self.access.namespace)
            .field("table", &self.access.table)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct State {
    opened: Mutex<Option<Arc<Opened>>>,
    /// Held while new credentials are requested.
    refresh: tokio::sync::Mutex<()>,
}

struct Opened {
    credentials: StorageCredentials,
    /// One for each of the credentials.
    storages: Vec<Arc<dyn Storage>>,
    /// For files that none of them is for.
    other: Arc<dyn Storage>,
    lifetime: Option<Lifetime>,
}

impl Opened {
    fn needs_refresh(&self) -> bool {
        let refresh_at = self.lifetime.map(|lifetime| lifetime.refresh_at);
        // After a failure `refresh_at` can be later than the expiry.
        self.is_expired() || refresh_at.is_some_and(|at| SystemTime::now() >= at)
    }

    fn is_expired(&self) -> bool {
        let expires_at = self.lifetime.and_then(|lifetime| lifetime.expires_at);
        expires_at.is_some_and(|at| SystemTime::now() >= at)
    }

    fn for_path(&self, path: &str) -> Arc<dyn Storage> {
        let position = self.credentials.position(path);
        position.map_or(&self.other, |i| &self.storages[i]).clone()
    }
}

impl VendedStorage {
    pub fn new(
        factory: IcebergStorageFactory,
        mut properties: HashMap<String, String>,
        access: &str,
    ) -> Result<Self> {
        let access: VendedAccess = serde_json::from_str(access)?;
        properties.remove(VENDED_ACCESS);
        let storage = Self {
            factory,
            properties,
            access,
            state: Arc::default(),
        };
        // Finds out now if this node may not connect to the storage.
        storage.opened()?;
        Ok(storage)
    }

    fn opened(&self) -> Result<Arc<Opened>> {
        let mut opened = self.state.opened.lock();
        if let Some(opened) = opened.as_ref() {
            return Ok(opened.clone());
        }
        let new = Arc::new(self.open(self.access.credentials.clone(), self.access.issued_at)?);
        *opened = Some(new.clone());
        Ok(new)
    }

    fn open(&self, mut credentials: StorageCredentials, issued_at: SystemTime) -> Result<Opened> {
        if self.access.only_credentials {
            credentials = credentials.only_credentials();
        }
        let storages = credentials
            .0
            .iter()
            .map(|credential| open_storage(&self.factory, self.properties(Some(credential))))
            .collect::<Result<_>>()?;
        Ok(Opened {
            lifetime: credentials.lifetime(issued_at),
            credentials,
            storages,
            other: open_storage(&self.factory, self.properties(None))?,
        })
    }

    /// Settings for the files that `credential` is for, or for those that none is for.
    fn properties(&self, credential: Option<&StorageCredential>) -> HashMap<String, String> {
        let mut properties = self.properties.clone();
        // Those that came with the table are in the list too, and will be too old there.
        properties.retain(|name, _| self.access.source.contains_key(name) || !is_credential(name));
        if let Some(credential) = credential {
            properties.extend(credential.config.clone());
            properties.extend(self.access.source.clone());
            use_plain_sas_token(&mut properties, &credential.prefix);
        }
        properties
    }

    /// Files opened with credentials that are valid for a while.
    async fn current(&self) -> Result<Arc<Opened>> {
        let opened = self.opened()?;
        if !self.access.can_refresh || !opened.needs_refresh() {
            return Ok(opened);
        }
        let _refresh = match self.state.refresh.try_lock() {
            Ok(guard) => guard,
            // Another reader is at it, and the old ones do until then.
            Err(_) if !opened.is_expired() => return Ok(opened),
            Err(_) => self.state.refresh.lock().await,
        };
        let opened = self.opened()?;
        if !opened.needs_refresh() {
            return Ok(opened);
        }
        let requested_at = SystemTime::now();
        let new = match self.request().await {
            Ok(credentials) => self.open(credentials, requested_at)?,
            Err(e) if opened.is_expired() => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "The storage credentials of table {} have expired and the catalog gave no new ones: {}",
                        self.access.table, e
                    ),
                ))
            }
            Err(e) => {
                log::warn!(
                    "Can't get new storage credentials for Iceberg table {}: {}",
                    self.access.table,
                    e
                );
                Opened {
                    credentials: opened.credentials.clone(),
                    storages: opened.storages.clone(),
                    other: opened.other.clone(),
                    lifetime: opened.lifetime.map(|lifetime| Lifetime {
                        refresh_at: SystemTime::now() + RETRY_INTERVAL,
                        ..lifetime
                    }),
                }
            }
        };
        let new = Arc::new(new);
        *self.state.opened.lock() = Some(new.clone());
        Ok(new)
    }

    async fn request(&self) -> Result<StorageCredentials> {
        let access = &self.access;
        let filter = self.factory.filter()?;
        // Not kept, because the library doesn't renew the OAuth2 token of a connection.
        let runtime = Runtime::try_current()?;
        let connection = RestConnection::open("", &access.source, &filter, None, runtime).await?;
        let namespace = NamespaceIdent::from_vec(access.namespace.clone())?;
        let table = TableIdent::new(namespace, access.table.clone());
        let endpoint = access.refresh_endpoint.as_deref();
        let new = connection.refresh(&table, endpoint, &filter).await?;
        let new = new.without_own(&access.source);
        if new.0.is_empty() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "the response has no credentials",
            ));
        }
        Ok(new)
    }

    /// Tells who may read the files. Not by the credentials, because each query can have new ones:
    /// the catalog gives them to those who sign in like this source, and for this table.
    pub fn identity(&self) -> Result<Vec<u8>> {
        let properties = self
            .properties
            .iter()
            .filter(|(name, _)| is_storage_property(name) && !is_credential(name));
        let access = &self.access;
        Ok(serde_json::to_vec(&(
            properties.collect::<BTreeMap<_, _>>(),
            &access.source,
            &access.namespace,
            &access.table,
        ))?)
    }

    pub async fn for_path(&self, path: &str) -> Result<Arc<dyn Storage>> {
        Ok(self.current().await?.for_path(path))
    }

    pub async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let opened = self.current().await?;
        let reader = Arc::from(opened.for_path(path).reader(path).await?);
        Ok(Box::new(VendedReader {
            storage: self.clone(),
            path: path.to_string(),
            open: Mutex::new((opened, reader)),
        }))
    }
}

/// The library reads one token, while catalogs name the account that each token is for.
fn use_plain_sas_token(properties: &mut HashMap<String, String>, prefix: &str) {
    if properties.contains_key(SAS_TOKEN) {
        return;
    }
    let host = url::Url::parse(prefix)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_default();
    let mut tokens = properties
        .iter()
        .filter_map(|(name, token)| {
            let account = name.strip_prefix(SAS_TOKEN)?.strip_prefix('.')?;
            let is_same = host == account || host.starts_with(&format!("{}.", account));
            Some((!is_same, account.to_string(), token.clone()))
        })
        .collect::<Vec<_>>();
    tokens.sort();
    if let Some((_, _, token)) = tokens.into_iter().next() {
        properties.insert(SAS_TOKEN.to_string(), token);
    }
}

/// A file that is read for longer than its credentials are valid.
struct VendedReader {
    storage: VendedStorage,
    path: String,
    open: Mutex<(Arc<Opened>, Arc<dyn FileRead>)>,
}

#[async_trait]
impl FileRead for VendedReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let current = self.storage.current().await?;
        let (opened, mut reader) = self.open.lock().clone();
        if !Arc::ptr_eq(&opened, &current) {
            let storage = current.for_path(&self.path);
            reader = Arc::from(storage.reader(&self.path).await?);
            *self.open.lock() = (current, reader.clone());
        }
        reader.read(range).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::file_cache::FileCache;
    use crate::iceberg::rest_catalog::CubeRestCatalog;
    use crate::import::host_filter::LocationHostFilter;
    use futures::StreamExt;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::{Schema, TableMetadataBuilder};
    use iceberg::{Catalog, TableCreation};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use warp::http::{HeaderMap, Method, Response, StatusCode};
    use warp::path::FullPath;
    use warp::Filter;

    const LOCATION: &str = "s3://bucket/t";
    const CONTENT: &str = "0123456789";

    fn map<const N: usize>(entries: [(&str, &str); N]) -> HashMap<String, String> {
        let entries = entries.into_iter();
        entries
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn credential(prefix: &str, config: HashMap<String, String>) -> StorageCredential {
        StorageCredential {
            prefix: prefix.to_string(),
            config,
        }
    }

    /// A catalog and the storage of its tables. The storage takes the latest token only, and metadata
    /// files have one of their own.
    struct Server {
        /// Files that were written or deleted.
        changes: Mutex<Vec<(Method, String)>>,
        /// Requests for the content of files.
        reads: AtomicUsize,
        issued: AtomicUsize,
        loads: AtomicUsize,
        refreshes: AtomicUsize,
        has_endpoint: bool,
        is_down: AtomicBool,
        lifetime: Duration,
        authorizations: Mutex<Vec<String>>,
        delegations: Mutex<Vec<String>>,
    }

    impl Server {
        fn start(has_endpoint: bool, lifetime: Duration) -> (Arc<Self>, String) {
            let server = Arc::new(Self {
                changes: Mutex::default(),
                reads: AtomicUsize::new(0),
                issued: AtomicUsize::new(0),
                loads: AtomicUsize::new(0),
                refreshes: AtomicUsize::new(0),
                has_endpoint,
                is_down: AtomicBool::new(false),
                lifetime,
                authorizations: Mutex::default(),
                delegations: Mutex::default(),
            });
            let (address_sender, address) = std::sync::mpsc::channel::<String>();
            let address = Arc::new(Mutex::new((address, String::new())));
            let handler = server.clone();
            let request = warp::method().and(warp::path::full());
            let request = request.and(warp::header::headers_cloned());
            let route = request.and(warp::body::bytes()).map(
                move |method: Method, path: FullPath, headers: HeaderMap, body: Bytes| {
                    let mut url = address.lock();
                    if url.1.is_empty() {
                        url.1 = url.0.recv().unwrap();
                    }
                    handler.reply(&url.1, &method, path.as_str(), &headers, &body)
                },
            );
            let (address, serving) = warp::serve(route).bind_ephemeral(([127, 0, 0, 1], 0));
            tokio::spawn(serving);
            let url = format!("http://{}", address);
            address_sender.send(url.clone()).unwrap();
            (server, url)
        }

        fn credentials(&self, url: &str) -> Value {
            let token = self.issued.fetch_add(1, Ordering::SeqCst) + 1;
            let expires_at = SystemTime::now() + self.lifetime;
            let expires_at = expires_at.duration_since(UNIX_EPOCH).unwrap().as_millis();
            let mut config = json!({
                "s3.access-key-id": "id",
                "s3.secret-access-key": "secret",
                "s3.session-token": token.to_string(),
                "s3.session-token-expires-at-ms": expires_at.to_string(),
                "s3.endpoint": url,
            });
            if self.has_endpoint {
                config["client.refresh-credentials-endpoint"] = json!("v1/credentials");
            }
            let mut metadata = config.clone();
            metadata["s3.session-token"] = json!(format!("{}-metadata", token));
            json!([
                {"prefix": LOCATION, "config": config},
                {"prefix": format!("{}/metadata/", LOCATION), "config": metadata},
            ])
        }

        fn reply(
            &self,
            url: &str,
            method: &Method,
            path: &str,
            headers: &HeaderMap,
            body: &[u8],
        ) -> Response<Vec<u8>> {
            let header = |name: &str| headers.get(name).map(|v| v.to_str().unwrap().to_string());
            let reply = |status: StatusCode, body: Vec<u8>| {
                let response = Response::builder().status(status);
                response.body(body).unwrap()
            };
            if let Some(file) = path.strip_prefix("/bucket") {
                let file = file.trim_start_matches('/');
                // Several files are deleted with one request that lists them.
                let body = String::from_utf8_lossy(body);
                let files = match method == Method::POST {
                    true => {
                        let keys = body.split("<Key>").skip(1);
                        keys.map(|k| k.split('<').next().unwrap()).collect()
                    }
                    false => vec![file],
                };
                let latest = self.issued.load(Ordering::SeqCst).to_string();
                if files.contains(&"t/metadata/kept") {
                    return reply(StatusCode::FORBIDDEN, Vec::new());
                }
                for file in &files {
                    let token = match file.starts_with("t/metadata/") {
                        true => format!("{}-metadata", latest),
                        false => latest.clone(),
                    };
                    if header("x-amz-security-token") != Some(token) {
                        return reply(StatusCode::FORBIDDEN, Vec::new());
                    }
                }
                if [Method::PUT, Method::POST, Method::DELETE].contains(method) {
                    let changes = files.iter().map(|f| (method.clone(), f.to_string()));
                    self.changes.lock().extend(changes);
                    if method == Method::DELETE {
                        return reply(StatusCode::NO_CONTENT, Vec::new());
                    }
                    let deleted = files
                        .iter()
                        .map(|f| format!("<Deleted><Key>{}</Key></Deleted>", f));
                    let deleted = deleted.collect::<String>();
                    let body = format!("<DeleteResult>{}</DeleteResult>", deleted);
                    return reply(StatusCode::OK, body.into_bytes());
                }
                if method == Method::GET {
                    self.reads.fetch_add(1, Ordering::SeqCst);
                }
                let Some(range) = header("range") else {
                    return reply(StatusCode::OK, CONTENT.into());
                };
                let range = range.trim_start_matches("bytes=").split_once('-').unwrap();
                let (start, end) = (range.0.parse::<usize>(), range.1.parse::<usize>());
                let part = &CONTENT[start.unwrap()..=end.unwrap()];
                return reply(StatusCode::PARTIAL_CONTENT, part.into());
            }
            self.authorizations
                .lock()
                .push(header("authorization").unwrap_or_default());
            if self.is_down.load(Ordering::SeqCst) {
                return reply(StatusCode::SERVICE_UNAVAILABLE, Vec::new());
            }
            if method == Method::HEAD {
                return reply(StatusCode::NO_CONTENT, Vec::new());
            }
            if headers.contains_key("if-none-match") {
                return reply(StatusCode::NOT_MODIFIED, Vec::new());
            }
            let body = match path {
                "/v1/config" => json!({"defaults": {}, "overrides": {}}),
                "/v1/credentials" => {
                    self.refreshes.fetch_add(1, Ordering::SeqCst);
                    json!({"storage-credentials": self.credentials(url)})
                }
                "/v1/namespaces/db/tables/t" => {
                    self.loads.fetch_add(1, Ordering::SeqCst);
                    let delegation = header("x-iceberg-access-delegation");
                    self.delegations.lock().extend(delegation);
                    let creation = TableCreation::builder()
                        .name("t".to_string())
                        .location(LOCATION.to_string())
                        .schema(Schema::builder().build().unwrap())
                        .build();
                    let metadata = TableMetadataBuilder::from_table_creation(creation);
                    let metadata = metadata.unwrap().build().unwrap().metadata;
                    json!({
                        "metadata-location": format!("{}/metadata/1.json", LOCATION),
                        "metadata": metadata,
                        "storage-credentials": self.credentials(url),
                    })
                }
                _ => return reply(StatusCode::NOT_FOUND, b"{}".to_vec()),
            };
            let response = Response::builder().header("etag", "\"1\"");
            response.body(body.to_string().into_bytes()).unwrap()
        }
    }

    fn table() -> TableIdent {
        TableIdent::from_strs(["db", "t"]).unwrap()
    }

    fn factory() -> Arc<IcebergStorageFactory> {
        let hosts = vec!["127.0.0.1".to_string()];
        Arc::new(IcebergStorageFactory::new(false, hosts, false))
    }

    async fn open(url: &str, extra: HashMap<String, String>) -> CubeRestCatalog {
        open_with(url, extra, factory()).await
    }

    async fn open_with(
        url: &str,
        extra: HashMap<String, String>,
        factory: Arc<IcebergStorageFactory>,
    ) -> CubeRestCatalog {
        let mut source: BTreeMap<_, _> = extra.into_iter().collect();
        source.insert("uri".to_string(), url.to_string());
        source.insert("s3.path-style-access".to_string(), "true".to_string());
        source.insert("s3.region".to_string(), "us-east-1".to_string());
        crate::iceberg::rest_catalog::ask_for_credentials(&mut source);
        let filter = LocationHostFilter::new(&["127.0.0.1".to_string()], false).unwrap();
        let runtime = Runtime::try_current().unwrap();
        CubeRestCatalog::open("lake", source, &filter, factory, runtime, false)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn files_are_read_with_new_credentials() {
        for has_endpoint in [true, false] {
            let (server, url) = Server::start(has_endpoint, Duration::from_secs(2));
            let catalog = open(&url, HashMap::new()).await;
            let loaded = catalog.load_table(&table()).await.unwrap();
            assert_eq!(server.delegations.lock()[0], "vended-credentials");
            let path = format!("{}/data/f", LOCATION);
            let file = loaded.file_io().new_input(&path).unwrap();
            assert_eq!(file.read().await.unwrap(), CONTENT);
            let reader = file.reader().await.unwrap();
            assert_eq!(reader.read(0..3).await.unwrap(), "012");
            let requests = |server: &Server| {
                let refreshes = server.refreshes.load(Ordering::SeqCst);
                (server.issued.load(Ordering::SeqCst), refreshes)
            };
            let before = requests(&server);

            // They are replaced before they expire.
            tokio::time::sleep(Duration::from_millis(1200)).await;
            assert_eq!(reader.read(3..6).await.unwrap(), "345");
            assert_eq!(file.read().await.unwrap(), CONTENT);
            let after = (before.0 + 1, before.1 + usize::from(has_endpoint));
            assert_eq!(requests(&server), after);

            // A worker gets the old ones and replaces them too.
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let properties = loaded.file_io().config().props().clone();
            let worker = FileIOBuilder::new(factory()).with_props(properties).build();
            let file = worker.new_input(&path).unwrap();
            assert_eq!(file.read().await.unwrap(), CONTENT);

            // The catalog comes back between a failed attempt and the expiry.
            tokio::time::sleep(Duration::from_millis(1200)).await;
            server.is_down.store(true, Ordering::SeqCst);
            assert_eq!(file.read().await.unwrap(), CONTENT);
            server.is_down.store(false, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(1000)).await;
            assert_eq!(file.read().await.unwrap(), CONTENT);

            tokio::time::sleep(Duration::from_millis(2100)).await;
            server.is_down.store(true, Ordering::SeqCst);
            let err = file.read().await.unwrap_err().to_string();
            assert!(err.contains("have expired"), "{}", err);
        }
    }

    #[tokio::test]
    async fn kept_files_outlive_their_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join("files");
        let disk = crate::remotefs::local_disk::LocalDisk::of(dir.path(), None);
        let cache = Arc::new(FileCache::new(vec![files], disk, 0));
        let factory = factory().as_ref().clone().with_cache(Some(cache.clone()));
        let (server, url) = Server::start(true, Duration::from_secs(2));
        let catalog = open_with(&url, HashMap::new(), Arc::new(factory)).await;
        let path = format!("{}/data/f", LOCATION);
        let load = || async {
            let loaded = catalog.load_table(&table()).await.unwrap();
            let file = loaded.file_io().new_input(&path).unwrap();
            file.reader().await.unwrap()
        };
        let reader = load().await;
        assert_eq!(reader.read(0..3).await.unwrap(), "012");
        cache.flush().await;
        assert_eq!(server.reads.load(Ordering::SeqCst), 1);

        // What is not kept yet needs new credentials.
        tokio::time::sleep(Duration::from_millis(2100)).await;
        assert_eq!(reader.read(3..10).await.unwrap(), "3456789");
        cache.flush().await;
        assert_eq!(server.refreshes.load(Ordering::SeqCst), 1);
        assert_eq!(server.reads.load(Ordering::SeqCst), 2);

        // The table comes with other ones now.
        let loads = server.loads.load(Ordering::SeqCst);
        let reader = load().await;
        assert_eq!(server.loads.load(Ordering::SeqCst), loads + 1);
        assert_eq!(reader.read(0..10).await.unwrap(), CONTENT);
        assert_eq!(server.reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn files_are_changed_with_their_own_credentials() {
        let (server, url) = Server::start(true, Duration::from_secs(2));
        let catalog = open(&url, HashMap::new()).await;
        let loaded = catalog.load_table(&table()).await.unwrap();
        let files = ["data/a", "metadata/b", "data/c"].map(|f| format!("{}/{}", LOCATION, f));
        for refreshes in 0..2 {
            for file in &files {
                let output = loaded.file_io().new_output(file).unwrap();
                output.write(CONTENT.into()).await.unwrap();
            }
            assert_eq!(server.refreshes.load(Ordering::SeqCst), refreshes);
            let written = std::mem::take(&mut *server.changes.lock());
            let expected = ["t/data/a", "t/metadata/b", "t/data/c"];
            assert_eq!(written, expected.map(|f| (Method::PUT, f.to_string())));
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
        let paths = futures::stream::iter(files).boxed();
        loaded.file_io().delete_stream(paths).await.unwrap();
        let changes = server.changes.lock();
        let mut deleted = changes.iter().map(|(_, f)| f.as_str()).collect::<Vec<_>>();
        deleted.sort();
        assert_eq!(deleted, ["t/data/a", "t/data/c", "t/metadata/b"]);
        assert!(changes.iter().all(|(method, _)| *method != Method::PUT));
    }

    #[tokio::test]
    async fn files_are_deleted_if_others_can_not_be() {
        let (server, url) = Server::start(true, Duration::from_secs(3600));
        let catalog = open(&url, HashMap::new()).await;
        let loaded = catalog.load_table(&table()).await.unwrap();
        let files = ["metadata/kept", "data/a"].map(|f| format!("{}/{}", LOCATION, f));
        let denied = "abfss://fs@account.example.com/a".to_string();
        let paths = futures::stream::iter([denied].into_iter().chain(files));
        let deleted = loaded.file_io().delete_stream(paths.boxed()).await;
        assert!(deleted.is_err());
        let changes = server.changes.lock();
        let deleted = changes.iter().map(|(_, f)| f.as_str()).collect::<Vec<_>>();
        assert_eq!(deleted, ["t/data/a"]);
    }

    #[tokio::test]
    async fn accepted_changes_are_not_reported_as_failed() {
        let (server, url) = Server::start(true, Duration::from_secs(3600));
        let catalog = open(&url, HashMap::new()).await;
        let loaded = catalog.load_table(&table()).await.unwrap();
        server.is_down.store(true, Ordering::SeqCst);
        let kept = catalog.reloaded(loaded.clone()).await;
        assert_eq!(kept.metadata_location(), loaded.metadata_location());
        // Only an access from here is kept, and this one could be from the catalog.
        let properties = kept.file_io().config().props();
        assert!(!properties.contains_key(VENDED_ACCESS));
        assert_eq!(properties["uri"], url);
    }

    #[tokio::test]
    async fn one_storage_for_all_files() {
        let credential = |prefix: &str, key: &str, endpoint: &str| StorageCredential {
            prefix: prefix.to_string(),
            config: map([
                ("s3.access-key-id", key),
                ("s3.secret-access-key", "secret"),
                ("s3.endpoint", endpoint),
                // For the tables of Cube Store itself. No catalog can ask for it.
                (OWN_STORAGE, "true"),
            ]),
        };
        let access = VendedAccess {
            source: BTreeMap::new(),
            namespace: vec!["db".to_string()],
            table: "t".to_string(),
            refresh_endpoint: None,
            can_refresh: false,
            credentials: StorageCredentials(vec![
                credential("s3://bucket/t/", "a", "http://127.0.0.1:1"),
                credential("s3://bucket/t/data/", "b", "http://127.0.0.1:2"),
            ]),
            issued_at: SystemTime::now(),
            only_credentials: false,
        };
        let access = serde_json::to_string(&access).unwrap();
        let config =
            StorageConfig::from_props(map([(VENDED_ACCESS, &access), ("s3.region", "us-east-1")]));
        let pinned = in_one_storage(&config, "s3://bucket/t/").unwrap();
        assert_eq!(pinned.get(OWN_STORAGE), None);
        for (config, data) in [
            (&config, "http://127.0.0.1:2"),
            (&pinned, "http://127.0.0.1:1"),
        ] {
            for (directory, key, endpoint) in [
                ("s3://bucket/t/", "a", "http://127.0.0.1:1"),
                ("s3://bucket/t/data/", "b", data),
            ] {
                let found = current_settings(&factory(), config, directory).await;
                let found = found.unwrap();
                let get = |name: &str| found.get(name).map(String::as_str);
                assert_eq!(get("s3.access-key-id"), Some(key));
                assert_eq!(get("s3.endpoint"), Some(endpoint));
                assert_eq!(get("s3.region"), Some("us-east-1"));
                assert_eq!(get(VENDED_ACCESS), None);
            }
        }
        // Files that none of the credentials is for are in the same storage too.
        let other = current_settings(&factory(), &pinned, "s3://bucket/other/").await;
        assert_eq!(
            other.unwrap().get("s3.endpoint").unwrap(),
            "http://127.0.0.1:1"
        );
    }

    #[test]
    fn catalogs_can_not_send_an_access() {
        let config = StorageConfig::from_props(map([(VENDED_ACCESS, "{}")]));
        assert!(factory().build(&config).is_err());
        WithoutAccess(factory()).build(&config).unwrap();
    }

    #[tokio::test]
    async fn tables_are_kept_while_their_credentials_are_new() {
        let (server, url) = Server::start(true, Duration::from_secs(4));
        let catalog = open(&url, HashMap::new()).await;
        let file = format!("{}/data/a", LOCATION);
        for loads in 1..3 {
            for _ in 0..2 {
                let loaded = catalog.load_table(&table()).await.unwrap();
                let content = loaded.file_io().new_input(&file).unwrap().read().await;
                assert_eq!(content.unwrap(), CONTENT);
                assert_eq!(server.loads.load(Ordering::SeqCst), loads);
            }
            tokio::time::sleep(Duration::from_millis(2100)).await;
        }
        assert_eq!(server.refreshes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tables_are_not_kept_if_their_credentials_can_not_be_replaced() {
        let (server, url) = Server::start(true, Duration::from_secs(3600));
        let disabled = map([("client.refresh-credentials-enabled", "false")]);
        let catalog = open(&url, disabled).await;
        catalog.load_table(&table()).await.unwrap();
        catalog.load_table(&table()).await.unwrap();
        assert_eq!(server.loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn requests_are_signed() {
        let (server, url) = Server::start(true, Duration::from_secs(3600));
        let catalog = open(
            &url,
            map([
                ("rest.auth.type", "sigv4"),
                ("rest.signing-name", "s3tables"),
                ("rest.access-key-id", "AKID"),
                ("rest.secret-access-key", "secret"),
            ]),
        )
        .await;
        catalog.load_table(&table()).await.unwrap();
        let authorizations = server.authorizations.lock().clone();
        assert!(authorizations.len() >= 2);
        for authorization in authorizations {
            assert!(
                authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKID/")
                    && authorization.contains("/us-east-1/s3tables/aws4_request"),
                "{}",
                authorization
            );
        }
    }

    #[test]
    fn own_credentials_are_used_alone() {
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location(LOCATION.to_string())
            .schema(Schema::builder().build().unwrap())
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation);
        let sent = map([
            ("s3.access-key-id", "sent"),
            ("s3.session-token", "sent"),
            ("s3.endpoint", "https://storage.example.com"),
        ]);
        let loaded = LoadTableResult {
            metadata_location: None,
            metadata: metadata.unwrap().build().unwrap().metadata,
            config: sent.clone(),
            storage_credentials: None,
        };
        let catalog = map([(VENDED_ACCESS, "{}")]);
        let own = [("s3.access-key-id".to_string(), "own".to_string())];
        let storage = table_storage(&own.into(), &catalog, &table(), &loaded).unwrap();
        assert!(storage.good_until.is_none());
        let role = "client.assume-role.arn".to_string();
        let own = BTreeMap::from([(role, "arn:aws:iam::1:role/r".to_string())]);
        assert!(StorageCredentials::has_any(&own));
        let with_role = table_storage(&own, &catalog, &table(), &loaded).unwrap();
        assert!(!with_role.properties.contains_key(VENDED_ACCESS));
        assert!(!with_role.properties.contains_key("s3.session-token"));
        assert_eq!(
            storage.properties,
            map([
                ("s3.access-key-id", "own"),
                ("s3.endpoint", "https://storage.example.com"),
            ])
        );
        let storage = table_storage(&BTreeMap::new(), &catalog, &table(), &loaded).unwrap();
        assert!(storage.good_until.unwrap() > SystemTime::now());
        let access: VendedAccess =
            serde_json::from_str(&storage.properties[VENDED_ACCESS]).unwrap();
        assert_eq!(access.credentials.0[0].config.len(), 2);
    }

    #[test]
    fn identity_is_of_the_sign_in_and_the_table() {
        let identity = |sign_in: &str, namespace: &str, name: &str, token: &str| {
            let creation = TableCreation::builder()
                .name(name.to_string())
                .location(LOCATION.to_string())
                .schema(Schema::builder().build().unwrap())
                .build();
            let metadata = TableMetadataBuilder::from_table_creation(creation);
            let loaded = LoadTableResult {
                metadata_location: None,
                metadata: metadata.unwrap().build().unwrap().metadata,
                config: map([
                    ("s3.access-key-id", token),
                    ("s3.secret-access-key", token),
                    ("s3.session-token", token),
                    ("s3.session-token-expires-at-ms", token),
                    ("s3.region", "us-east-1"),
                ]),
                storage_credentials: None,
            };
            let source = BTreeMap::from([("credential".to_string(), sign_in.to_string())]);
            let table = TableIdent::from_strs([namespace, name]).unwrap();
            let opened = table_storage(&source, &HashMap::new(), &table, &loaded).unwrap();
            let factory = IcebergStorageFactory::new(false, Default::default(), false);
            let access = opened.properties[VENDED_ACCESS].clone();
            let storage = VendedStorage::new(factory, opened.properties, &access).unwrap();
            storage.identity().unwrap()
        };
        let own = identity("me", "db", "t", "1");
        assert_eq!(own, identity("me", "db", "t", "2"));
        assert_ne!(own, identity("other", "db", "t", "1"));
        assert_ne!(own, identity("me", "other", "t", "1"));
        assert_ne!(own, identity("me", "db", "other", "1"));
    }

    #[test]
    fn credentials_are_chosen_by_prefix() {
        let credentials = StorageCredentials(vec![
            credential("s3", HashMap::new()),
            credential("s3://bucket/a/b", HashMap::new()),
            credential("s3://bucket/a", HashMap::new()),
        ]);
        for (path, expected) in [
            ("s3://bucket/a/b/f", Some(1)),
            ("s3a://bucket/a/c/f", Some(2)),
            ("s3://other/f", Some(0)),
            ("gs://bucket/a/f", None),
        ] {
            assert_eq!(credentials.position(path), expected, "{}", path);
        }
    }

    #[test]
    fn lifetime_of_credentials() {
        let now = SystemTime::now();
        let left = |config| {
            let credentials = StorageCredentials(vec![credential("", config)]);
            let lifetime = credentials.lifetime(now)?;
            Some(lifetime.refresh_at.duration_since(now).unwrap().as_secs())
        };
        let hour = now + Duration::from_secs(3600);
        let hour = hour.duration_since(UNIX_EPOCH).unwrap().as_millis();
        let hour = (hour + 999).to_string();
        for (token, expiry) in [
            ("s3.session-token", "s3.session-token-expires-at-ms"),
            ("gcs.oauth2.token", "gcs.oauth2.token-expires-at"),
            (
                "adls.sas-token.account",
                "adls.sas-token-expires-at-ms.account",
            ),
        ] {
            assert_eq!(left(map([(token, "t"), (expiry, &hour)])), Some(3300));
            assert_eq!(left(map([(token, "t")])), Some(600));
        }
        // The time before the files are opened counts too.
        let old = StorageCredentials(vec![credential("", map([("s3.session-token", "t")]))]);
        let lifetime = old.lifetime(now - 2 * DEFAULT_LIFETIME).unwrap();
        assert!(lifetime.refresh_at < now);
        // Keys that don't expire.
        assert_eq!(left(map([("s3.access-key-id", "id")])), None);
    }

    #[test]
    fn sas_tokens_of_accounts() {
        let mut properties = map([
            ("adls.sas-token.other.dfs.core.windows.net", "1"),
            ("adls.sas-token.mine.dfs.core.windows.net", "2"),
        ]);
        use_plain_sas_token(&mut properties, "abfss://fs@mine.dfs.core.windows.net/t");
        assert_eq!(properties[SAS_TOKEN], "2");
        let mut properties = map([("adls.sas-token.mine", "3")]);
        use_plain_sas_token(&mut properties, "abfss://fs@mine.dfs.core.windows.net/t");
        assert_eq!(properties[SAS_TOKEN], "3");
    }
}
