use crate::iceberg::catalog::{check_token_host, http_client, REQUEST_TIMEOUT};
use crate::iceberg::own_storage::OWN_STORAGE;
use crate::iceberg::rest_auth::{
    check_origin, read_configuration, AuthType, CheckedAuth, ResolvedCatalog,
};
use crate::iceberg::vended::{table_storage, StorageCredentials, WithoutAccess, VENDED_ACCESS};
use crate::iceberg::views::{check_size, no_view, NewView, ViewCatalog, MAX_METADATA_SIZE};
use crate::import::host_filter::LocationHostFilter;
use async_trait::async_trait;
use iceberg::io::{FileIO, FileIOBuilder, StorageFactory};
use iceberg::spec::{TableProperties, ViewMetadata};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime,
    TableCommit, TableCreation, TableIdent,
};
use iceberg_catalog_rest::{
    HttpRequest, LoadTableResult, RestCatalog, RestCatalogBuilder, StorageCredential,
    REST_CATALOG_PROP_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS, REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES,
    REST_CATALOG_PROP_URI,
};
use moka::future::Cache;
use reqwest_iceberg::header::{
    HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE, ETAG, IF_NONE_MATCH,
};
use reqwest_iceberg::{Client, Method, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde_derive::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

const HEADER_PREFIX: &str = "header.";
/// Asks the catalog for credentials that open the files of a table.
const DELEGATION_HEADER: &str = "x-iceberg-access-delegation";
const VENDED_CREDENTIALS: &str = "vended-credentials";

const CACHED_TABLES: u64 = 100;
const CACHED_TABLE_AGE: Duration = Duration::from_secs(300);

/// Adds the header that asks for storage credentials, unless the source has its own ones or says
/// what to ask for.
pub fn ask_for_credentials(properties: &mut BTreeMap<String, String>) {
    let is_set = properties.keys().any(|name| {
        name.strip_prefix(HEADER_PREFIX)
            .is_some_and(|name| name.eq_ignore_ascii_case(DELEGATION_HEADER))
    });
    if !is_set && !StorageCredentials::has_any(properties) {
        properties.insert(
            format!("{}{}", HEADER_PREFIX, DELEGATION_HEADER),
            VENDED_CREDENTIALS.to_string(),
        );
    }
}

/// A REST catalog and the way to send it requests that the library's client has no methods for.
#[derive(Debug)]
pub struct RestConnection {
    catalog: RestCatalog,
    client: Client,
    auth_type: AuthType,
    resolved: Arc<OnceLock<ResolvedCatalog>>,
}

impl RestConnection {
    /// `properties` are those of the source. `storage` can be left out by those who only need
    /// credentials.
    pub async fn open(
        name: &str,
        properties: &BTreeMap<String, String>,
        filter: &LocationHostFilter,
        storage: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
    ) -> Result<Self> {
        let refused = |e: crate::CubeError| Error::new(ErrorKind::FeatureUnsupported, e.message);
        let resolved = Arc::new(OnceLock::new());
        let auth =
            CheckedAuth::new(filter.clone(), properties, resolved.clone()).map_err(refused)?;
        // A redirect would repeat the signature, which is only good for the first address.
        let auth_type = AuthType::of(properties).map_err(refused)?;
        let client = http_client(filter, auth_type != AuthType::SigV4).map_err(refused)?;
        let mut builder = RestCatalogBuilder::default()
            .with_auth_manager(auth)
            .with_client(client.clone())
            .with_runtime(runtime);
        if let Some(storage) = storage {
            builder = builder.with_storage_factory(Arc::new(WithoutAccess(storage)));
        }
        let catalog = builder
            .load(name, properties.clone().into_iter().collect())
            .await?;
        Ok(Self {
            catalog,
            client,
            auth_type,
            resolved,
        })
    }

    /// The configuration of the catalog.
    async fn resolved(&self) -> Result<&ResolvedCatalog> {
        if self.resolved.get().is_none() {
            let read = read_configuration(self.catalog.list_namespaces(None)).await;
            if self.resolved.get().is_none() {
                read?;
            }
        }
        self.resolved.get().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "Iceberg REST catalog has no configuration",
            )
        })
    }

    async fn get(
        &self,
        resolved: &ResolvedCatalog,
        url: &str,
        etag: Option<&str>,
    ) -> Result<(StatusCode, HeaderMap, Vec<u8>)> {
        self.send(resolved, Method::GET, url, etag, None, u64::MAX)
            .await
    }

    /// Leaves out the rest of a response that is larger than `max_size`.
    async fn send(
        &self,
        resolved: &ResolvedCatalog,
        method: Method,
        url: &str,
        etag: Option<&str>,
        body: Option<Vec<u8>>,
        max_size: u64,
    ) -> Result<(StatusCode, HeaderMap, Vec<u8>)> {
        let failed = |e: reqwest_iceberg::Error| {
            Error::new(
                ErrorKind::Unexpected,
                "Request to the Iceberg REST catalog failed",
            )
            .with_source(e.without_url())
        };
        let headers = extra_headers(&resolved.properties)?;
        let mut request = self
            .client
            .request(method, url)
            .timeout(REQUEST_TIMEOUT)
            .headers(headers.clone());
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        let mut request = request.build().map_err(failed)?;
        // Only the library can take a request out of its type, so what was signed is copied.
        let mut signed = HttpRequest::new(request.try_clone().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "Request to the catalog can't be signed",
            )
        })?);
        resolved.session.authenticate(&mut signed).await?;
        *request.url_mut() = Url::parse(signed.url_str())?;
        *request.headers_mut() = signed.headers().clone();
        // As in the library's client, headers of the source win over those of the sign-in.
        request.headers_mut().extend(headers);

        let mut response = self.client.execute(request).await.map_err(failed)?;
        let status = response.status();
        let headers = response.headers().clone();
        let mut body = Vec::new();
        while body.len() as u64 <= max_size {
            match response.chunk().await.map_err(failed)? {
                Some(chunk) => body.extend_from_slice(&chunk),
                None => break,
            }
        }
        Ok((status, headers, body))
    }

    /// Loads a table. Returns nothing if it is still the one that `etag` stands for.
    async fn load(
        &self,
        table: &TableIdent,
        etag: Option<&str>,
    ) -> Result<Option<(LoadTableResult, Option<String>)>> {
        check_ident(table)?;
        let resolved = self.resolved().await?;
        let url = format!(
            "{}/tables/{}",
            namespace_url(resolved, table.namespace()),
            table.name()
        );
        let (status, headers, body) = self.get(resolved, &url, etag).await?;
        match status {
            StatusCode::OK => {
                let etag = headers.get(ETAG).and_then(|etag| etag.to_str().ok());
                Ok(Some((parse(&body)?, etag.map(str::to_string))))
            }
            StatusCode::NOT_MODIFIED if etag.is_some() => Ok(None),
            StatusCode::NOT_FOUND => Err(Error::new(
                ErrorKind::TableNotFound,
                format!("Table {} does not exist", table),
            )),
            status => Err(response_error(status, &body)),
        }
    }

    /// New credentials for the files of a table, with the properties that go with them.
    /// `endpoint` is what the catalog named for this, as a URL or as a path on the catalog.
    pub async fn refresh(
        &self,
        table: &TableIdent,
        endpoint: Option<&str>,
        filter: &LocationHostFilter,
    ) -> Result<StorageCredentials> {
        let Some(endpoint) = endpoint else {
            let loaded = self.load(table, None).await?;
            let (loaded, _) = loaded.ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "The catalog sent no credentials")
            })?;
            return Ok(StorageCredentials::from_response(
                &loaded.config,
                loaded.storage_credentials,
            ));
        };
        let resolved = self.resolved().await?;
        let uri = resolved
            .properties
            .get(REST_CATALOG_PROP_URI)
            .map_or("", |uri| uri);
        let url = refresh_url(uri, endpoint);
        let refused = |e: crate::CubeError| Error::new(ErrorKind::FeatureUnsupported, e.message);
        filter.check(&url).map_err(refused)?;
        if self.auth_type.is_bound_to_origin() {
            check_origin("refresh-credentials-endpoint", &url, uri)?;
        }
        if self.auth_type == AuthType::Google {
            check_token_host(filter, "refresh-credentials-endpoint", &url).map_err(refused)?;
        }
        let (status, _, body) = self.get(resolved, &url, None).await?;
        if status != StatusCode::OK {
            return Err(response_error(status, &body));
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "kebab-case")]
        struct LoadCredentialsResult {
            storage_credentials: Vec<StorageCredential>,
        }
        let loaded: LoadCredentialsResult = parse(&body)?;
        Ok(StorageCredentials::from_response(
            &HashMap::new(),
            Some(loaded.storage_credentials),
        ))
    }
}

fn namespace_url(resolved: &ResolvedCatalog, namespace: &NamespaceIdent) -> String {
    let property = |name: &str| resolved.properties.get(name);
    let uri = property(REST_CATALOG_PROP_URI).map_or("", |uri| uri.trim_end_matches('/'));
    let prefix = property("prefix").map_or(String::new(), |prefix| format!("/{}", prefix));
    format!(
        "{}/v1{}/namespaces/{}",
        uri,
        prefix,
        namespace.to_url_string()
    )
}

/// The library's client puts names into URLs as they are, where these would lead to another table
/// or namespace.
fn check_names<'a>(names: impl IntoIterator<Item = &'a String>) -> Result<()> {
    for name in names {
        let is_path = name.contains(['/', '\\', '?', '#', '%']) || name == "." || name == "..";
        if is_path || name.chars().any(char::is_control) {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Name '{}' is not supported in Iceberg REST catalogs, because it has characters with a meaning in URLs",
                    name.escape_default()
                ),
            ));
        }
    }
    Ok(())
}

fn check_ident(table: &TableIdent) -> Result<()> {
    check_names(table.namespace().as_ref())?;
    check_names([&table.name])
}

fn refresh_url(uri: &str, endpoint: &str) -> String {
    if Url::parse(endpoint).is_ok_and(|url| url.has_host()) {
        return endpoint.to_string();
    }
    format!(
        "{}/{}",
        uri.trim_end_matches('/'),
        endpoint.trim_start_matches('/')
    )
}

/// Headers that the options of the source or the catalog itself set.
fn extra_headers(properties: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (name, value) in properties {
        let Some(name) = name.strip_prefix(HEADER_PREFIX) else {
            continue;
        };
        // The value may be a secret.
        let invalid = || {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid header '{}' for the Iceberg REST catalog", name),
            )
        };
        headers.insert(
            HeaderName::from_str(name).map_err(|_| invalid())?,
            HeaderValue::from_str(value).map_err(|_| invalid())?,
        );
    }
    Ok(headers)
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    // The body is not in the message, because it can have credentials.
    serde_json::from_slice(body).map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            "Failed to parse the response of the Iceberg REST catalog",
        )
        .with_source(e)
    })
}

fn response_error(status: StatusCode, body: &[u8]) -> Error {
    let error = Error::new(
        ErrorKind::Unexpected,
        "Received response with unexpected status code",
    )
    .with_context("status", status.to_string());
    if body.is_empty() {
        return error;
    }
    error.with_context("json", String::from_utf8_lossy(body))
}

/// Loads tables with the storage credentials that the catalog sends for them, and leaves the rest
/// to the library's client, which passes most of these credentials over.
#[derive(Debug)]
pub struct CubeRestCatalog {
    connection: RestConnection,
    properties: BTreeMap<String, String>,
    storage: Arc<dyn StorageFactory>,
    runtime: Runtime,
    is_s3_tables: bool,
    /// Tables that the catalog can confirm to be current.
    tables: Cache<TableIdent, CachedTable>,
    /// Access to the files of loaded tables.
    file_ios: Cache<TableIdent, FileIO>,
}

#[derive(Debug, Clone)]
struct CachedTable {
    etag: String,
    table: Table,
    /// When its storage credentials have to be replaced. A confirmation comes without new ones.
    good_until: Option<SystemTime>,
}

impl CubeRestCatalog {
    pub async fn open(
        name: &str,
        properties: BTreeMap<String, String>,
        filter: &LocationHostFilter,
        storage: Arc<dyn StorageFactory>,
        runtime: Runtime,
        is_s3_tables: bool,
    ) -> Result<Self> {
        let connection = RestConnection::open(
            name,
            &properties,
            filter,
            Some(storage.clone()),
            runtime.clone(),
        )
        .await?;
        let number = |name: &str| properties.get(name).and_then(|v| v.parse::<u64>().ok());
        let max_tables = number(REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES);
        let max_age = number(REST_CATALOG_PROP_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS)
            .map_or(CACHED_TABLE_AGE, Duration::from_millis);
        Ok(Self {
            connection,
            properties,
            storage,
            runtime,
            is_s3_tables,
            tables: Cache::builder()
                .max_capacity(max_tables.unwrap_or(CACHED_TABLES))
                // More than any opened catalog is kept for, and less than the library accepts.
                .time_to_live(max_age.min(Duration::from_secs(24 * 3600)))
                .build(),
            file_ios: Cache::new(CACHED_TABLES),
        })
    }

    fn table(
        &self,
        ident: &TableIdent,
        file_io: FileIO,
        metadata: iceberg::spec::TableMetadataRef,
        metadata_location: Option<String>,
    ) -> Result<Table> {
        let mut table = Table::builder()
            .identifier(ident.clone())
            .file_io(file_io)
            .metadata(metadata)
            .runtime(self.runtime.clone());
        if let Some(location) = metadata_location {
            table = table.metadata_location(location);
        }
        table.build()
    }

    async fn file_io(
        &self,
        table: &TableIdent,
        loaded: &LoadTableResult,
    ) -> Result<(FileIO, Option<SystemTime>)> {
        let resolved = self.connection.resolved().await?;
        let storage = table_storage(&self.properties, &resolved.properties, table, loaded)?;
        let file_io = FileIOBuilder::new(self.storage.clone())
            .with_props(storage.properties)
            .build();
        Ok((file_io, storage.good_until))
    }

    /// The same table with access to its files, which the library's client leaves without the
    /// credentials of the catalog.
    async fn with_access(&self, table: Table) -> Result<Table> {
        let ident = table.identifier();
        let Some(file_io) = self.file_ios.get(ident) else {
            return Ok(self.reloaded(table).await);
        };
        let location = table.metadata_location().map(|l| l.to_string());
        self.table(ident, file_io, table.metadata_ref(), location)
    }

    /// `table` is what the catalog has made or changed already, so it's returned as it is if it
    /// can't be loaded. An error would make clients repeat the change.
    pub(super) async fn reloaded(&self, table: Table) -> Table {
        match self.load_table(table.identifier()).await {
            Ok(loaded) => loaded,
            Err(e) => {
                log::warn!(
                    "Can't load Iceberg table {} after it was changed: {}",
                    table.identifier(),
                    e
                );
                // Workers get these properties too.
                let mut properties = table.file_io().config().props().clone();
                properties.remove(VENDED_ACCESS);
                properties.remove(OWN_STORAGE);
                let file_io = FileIOBuilder::new(self.storage.clone()).with_props(properties);
                let location = table.metadata_location().map(|l| l.to_string());
                let (ident, metadata) = (table.identifier(), table.metadata_ref());
                self.table(ident, file_io.build(), metadata, location)
                    .unwrap_or(table)
            }
        }
    }
}

#[async_trait]
impl Catalog for CubeRestCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.connection.catalog.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let catalog = &self.connection.catalog;
        check_names(namespace.as_ref())?;
        catalog.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        check_names(namespace.as_ref())?;
        self.connection.catalog.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        check_names(namespace.as_ref())?;
        self.connection.catalog.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let catalog = &self.connection.catalog;
        check_names(namespace.as_ref())?;
        catalog.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        check_names(namespace.as_ref())?;
        self.connection.catalog.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        check_names(namespace.as_ref())?;
        self.connection.catalog.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        let catalog = &self.connection.catalog;
        check_names(namespace.as_ref())?;
        check_names([&creation.name])?;
        // The service would ignore it.
        if self.is_s3_tables && creation.location.is_some() {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "S3 Tables chooses the location of a table itself. Remove the option 'location'.",
            ));
        }
        // The library doesn't send the version, and the REST API only takes it as a property. Without
        // it, the catalog chooses one.
        creation.properties.insert(
            TableProperties::PROPERTY_FORMAT_VERSION.to_string(),
            (creation.format_version as u8).to_string(),
        );
        let created = catalog.create_table(namespace, creation).await?;
        Ok(self.reloaded(created).await)
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let is_good = |until: Option<SystemTime>| until.is_none_or(|at| SystemTime::now() < at);
        let cached = self.tables.get(table).filter(|c| is_good(c.good_until));
        let etag = cached.as_ref().map(|cached| cached.etag.as_str());
        let (loaded, etag) = match (self.connection.load(table, etag).await?, cached) {
            (Some(loaded), _) => loaded,
            (None, Some(cached)) => return Ok(cached.table),
            (None, None) => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "The catalog did not send the table",
                ))
            }
        };
        let (file_io, good_until) = self.file_io(table, &loaded).await?;
        self.file_ios.insert(table.clone(), file_io.clone()).await;
        let result = self.table(
            table,
            file_io,
            Arc::new(loaded.metadata),
            loaded.metadata_location,
        )?;
        if let Some(etag) = etag.filter(|_| is_good(good_until)) {
            let cached = CachedTable {
                etag,
                table: result.clone(),
                good_until,
            };
            self.tables.insert(table.clone(), cached).await;
        }
        Ok(result)
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        if self.is_s3_tables {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "S3 Tables deletes the files of a table with it. Add PURGE to drop both.",
            ));
        }
        check_ident(table)?;
        self.connection.catalog.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        check_ident(table)?;
        self.connection.catalog.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        check_ident(table)?;
        self.connection.catalog.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        check_ident(src)?;
        check_ident(dest)?;
        self.connection.catalog.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        let catalog = &self.connection.catalog;
        check_ident(table)?;
        let registered = catalog.register_table(table, metadata_location).await?;
        Ok(self.reloaded(registered).await)
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        check_ident(commit.identifier())?;
        let updated = self.connection.catalog.update_table(commit).await?;
        self.with_access(updated).await
    }
}

/// Whether a catalog without views can answer with this to a request about them.
fn has_no_views(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_ACCEPTABLE
            | StatusCode::UNPROCESSABLE_ENTITY
            | StatusCode::NOT_IMPLEMENTED
    )
}

#[derive(Deserialize)]
struct ListViewsResult {
    #[serde(default)]
    identifiers: Vec<TableIdent>,
    #[serde(default, rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct LoadViewResult {
    metadata: ViewMetadata,
}

impl CubeRestCatalog {
    /// `view` is left out for requests about all views of a namespace.
    async fn send_about_views(
        &self,
        method: Method,
        namespace: &NamespaceIdent,
        view: Option<&str>,
        query: Option<(&str, &str)>,
        body: Option<serde_json::Value>,
    ) -> Result<(StatusCode, Vec<u8>)> {
        check_names(namespace.as_ref())?;
        let resolved = self.connection.resolved().await?;
        let mut url = format!("{}/views", namespace_url(resolved, namespace));
        if let Some(view) = view {
            check_names([&view.to_string()])?;
            url = format!("{}/{}", url, view);
        }
        if let Some(parameter) = query {
            url = Url::parse_with_params(&url, [parameter])?.to_string();
        }
        let body = body.map(|body| serde_json::to_vec(&body)).transpose()?;
        // Pages of a listing have no limit.
        let max_size = view.map_or(u64::MAX, |_| MAX_METADATA_SIZE);
        let connection = &self.connection;
        let sent = connection.send(resolved, method, &url, None, body, max_size);
        let (status, _, body) = sent.await?;
        Ok((status, body))
    }

    /// What the catalog says about a view. `None` if there is no view with the name.
    async fn view_response(&self, view: &TableIdent) -> Result<Option<Vec<u8>>> {
        let (namespace, name) = (view.namespace(), Some(view.name()));
        let sent = self.send_about_views(Method::GET, namespace, name, None, None);
        let (status, body) = sent.await?;
        match status {
            StatusCode::OK => Ok(Some(body)),
            status if status == StatusCode::NOT_FOUND || has_no_views(status) => Ok(None),
            status => Err(response_error(status, &body)),
        }
    }
}

#[async_trait]
impl ViewCatalog for CubeRestCatalog {
    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let mut views = Vec::new();
        let mut page: Option<String> = None;
        loop {
            let query = page.as_deref().map(|page| ("pageToken", page));
            let sent = self.send_about_views(Method::GET, namespace, None, query, None);
            let (status, body) = sent.await?;
            if page.is_none() && (status == StatusCode::NOT_FOUND || has_no_views(status)) {
                return Ok(Vec::new());
            }
            if status != StatusCode::OK {
                return Err(response_error(status, &body));
            }
            let listed: ListViewsResult = parse(&body)?;
            views.extend(listed.identifiers);
            match listed.next_page_token {
                Some(next) if !next.is_empty() && page.as_ref() != Some(&next) => page = Some(next),
                _ => return Ok(views),
            }
        }
    }

    async fn load_view(&self, view: &TableIdent) -> Result<Option<ViewMetadata>> {
        let Some(body) = self.view_response(view).await? else {
            return Ok(None);
        };
        check_size(body.len() as u64, "the REST catalog")?;
        Ok(Some(parse::<LoadViewResult>(&body)?.metadata))
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        Ok(self.view_response(view).await?.is_some())
    }

    async fn create_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        // The catalog chooses the location.
        let metadata = new.create(view, String::new())?;
        let request = serde_json::json!({
            "name": view.name(),
            "schema": metadata.current_schema(),
            "view-version": metadata.current_version(),
            "properties": metadata.properties(),
        });
        check_names([&view.name])?;
        let namespace = view.namespace();
        let sent = self.send_about_views(Method::POST, namespace, None, None, Some(request));
        let (status, body) = sent.await?;
        match status {
            status if status.is_success() => Ok(()),
            StatusCode::CONFLICT => Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("{} already exists", view),
            )),
            status => Err(view_error(status, &body)),
        }
    }

    async fn replace_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        let current = self.load_view(view).await?.ok_or_else(|| no_view(view))?;
        let uuid = current.uuid();
        let mut updates = serde_json::to_value(new.replace(view, current)?.1)?;
        // Iceberg's own client takes a number here or nothing.
        for update in updates.as_array_mut().into_iter().flatten() {
            if update["last-column-id"].is_null() {
                update.as_object_mut().map(|u| u.remove("last-column-id"));
            }
        }
        let request = serde_json::json!({
            "identifier": view,
            "requirements": [{"type": "assert-view-uuid", "uuid": uuid}],
            "updates": updates,
        });
        let (namespace, name) = (view.namespace(), Some(view.name()));
        let sent = self.send_about_views(Method::POST, namespace, name, None, Some(request));
        let (status, body) = sent.await?;
        match status {
            status if status.is_success() => Ok(()),
            StatusCode::NOT_FOUND => Err(no_view(view)),
            StatusCode::CONFLICT => Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                format!("View {} was changed by another statement", view),
            )),
            status => Err(view_error(status, &body)),
        }
    }

    async fn drop_view(&self, view: &TableIdent) -> Result<()> {
        let (namespace, name) = (view.namespace(), Some(view.name()));
        let sent = self.send_about_views(Method::DELETE, namespace, name, None, None);
        let (status, body) = sent.await?;
        match status {
            status if status.is_success() => Ok(()),
            StatusCode::NOT_FOUND => Err(no_view(view)),
            status => Err(view_error(status, &body)),
        }
    }
}

fn view_error(status: StatusCode, body: &[u8]) -> Error {
    let error = response_error(status, body);
    if matches!(
        status,
        StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED | StatusCode::NOT_FOUND
    ) {
        return Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "The catalog refused the view. It may not support views: {}",
                error
            ),
        );
    }
    error
}
