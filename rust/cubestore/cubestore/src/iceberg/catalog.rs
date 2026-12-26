use crate::iceberg::ddl::{property, unique_options};
use crate::iceberg::metastore_catalog::MetastoreCatalog;
use crate::import::host_filter::LocationHostFilter;
use crate::metastore::source::IcebergCatalogSettings;
use crate::metastore::MetaStore;
use crate::CubeError;
use async_trait::async_trait;
use iceberg::io::{FileIOBuilder, StorageConfig, StorageFactory};
use iceberg::{Catalog, CatalogBuilder, Runtime, TableIdent};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::{
    AuthManager, AuthSession, HttpClient, NoopAuthManager, OAuth2Manager, RestCatalogBuilder,
    AUTH_TYPE_NONE, AUTH_TYPE_OAUTH2, REST_CATALOG_PROP_AUTH_TYPE, REST_CATALOG_PROP_URI,
};
use parking_lot::Mutex;
use sqlparser::ast::SqlOption;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use url::Url;
use uuid::Uuid;

/// Opened catalogs hold access tokens and settings fetched from the catalog service. Both are
/// refreshed by opening the catalog again after this time.
const MAX_CATALOG_AGE: Duration = Duration::from_secs(600);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Properties of the clients that read table files.
const STORAGE_PREFIXES: &[&str] = &["s3.", "gcs.", "adls."];
/// Those of storage that takes tokens. Any host that gets one can use it, unlike signatures.
const TOKEN_PREFIXES: &[&str] = &["gcs.", "adls."];
/// Hosts of the clouds that these tokens are for. Nobody else can have a name under them.
const TOKEN_HOSTS: &[&str] = &[
    ".googleapis.com",
    ".dfs.core.windows.net",
    ".dfs.core.chinacloudapi.cn",
    ".dfs.core.usgovcloudapi.net",
    "login.microsoftonline.com",
    "login.microsoftonline.us",
    "login.chinacloudapi.cn",
    "login.partner.microsoftonline.cn",
];
const GOOGLE_CREDENTIALS: &str = "gcs.credentials-json";

const TYPE_PROPERTY: &str = "type";

/// Reads the options of `CREATE SOURCE ... AS 'iceberg' VALUES (...)`.
pub fn settings_from_options(options: &[SqlOption]) -> Result<IcebergCatalogSettings, CubeError> {
    let options = options.iter().map(|option| {
        let (name, value) = property(option)?;
        let is_name_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
        if name.is_empty() || !name.chars().all(is_name_char) {
            return Err(CubeError::user(format!(
                "Invalid iceberg source option name '{}'",
                name
            )));
        }
        Ok((name, value))
    });
    let mut properties: BTreeMap<_, _> = unique_options(options)?.into_iter().collect();
    let catalog_type = properties.remove(TYPE_PROPERTY).ok_or_else(|| {
        CubeError::user(
            "type is required for iceberg source: 'cubestore', 'rest' or 'glue'".to_string(),
        )
    })?;
    let required = match catalog_type.as_str() {
        "rest" => "uri",
        "cubestore" | "glue" => "warehouse",
        x => {
            return Err(CubeError::user(format!(
                "Unsupported iceberg catalog type '{}', expected 'cubestore', 'rest' or 'glue'",
                x
            )))
        }
    };
    if !properties.contains_key(required) {
        return Err(CubeError::user(format!(
            "{} is required for iceberg source of type '{}'",
            required, catalog_type
        )));
    }
    let has_bad_warehouse = catalog_type == "cubestore"
        && !properties
            .get("warehouse")
            .is_some_and(|w| Url::parse(w).is_ok());
    if has_bad_warehouse {
        return Err(CubeError::user(
            "warehouse of an iceberg source of type 'cubestore' has to be a URL, such as 's3://bucket/path'"
                .to_string(),
        ));
    }
    Ok(IcebergCatalogSettings {
        catalog_type,
        properties,
    })
}

/// Refuses a source whose endpoints the location allowlist does not cover.
pub fn check_source(
    filter: &LocationHostFilter,
    settings: &IcebergCatalogSettings,
) -> Result<(), CubeError> {
    check_endpoints(filter, &settings.properties)?;
    if let ("glue", Some(uri)) = (
        settings.catalog_type.as_str(),
        settings.properties.get("uri"),
    ) {
        let url = endpoint_url("uri", uri).unwrap_or_default();
        check_unresolved_host(filter, "uri", &url)?;
    }
    Ok(())
}

/// Refuses endpoints that the location allowlist does not cover.
pub fn check_endpoints<'a>(
    filter: &LocationHostFilter,
    properties: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> Result<(), CubeError> {
    for (name, value) in properties {
        // Identifiers for the token server that are often URLs. Nothing connects to them.
        if matches!(name.as_str(), "scope" | "audience" | "resource") {
            continue;
        }
        if name == GOOGLE_CREDENTIALS {
            check_google_credentials(value)?;
            continue;
        }
        if name.ends_with("region") || name.ends_with("region_name") {
            check_region(name, value)?;
            continue;
        }
        let Some(url) = endpoint_url(name, value) else {
            continue;
        };
        // The URL may hold a password, so the message names the property only.
        if filter.check(&url).is_err() {
            return Err(CubeError::user(format!(
                "Host of iceberg property '{}' is not allowed. Add it to CUBESTORE_LOCATION_ALLOW_HOSTS.",
                name
            )));
        }
        let has_prefix = |prefixes: &[&str]| prefixes.iter().any(|p| name.starts_with(p));
        if has_prefix(TOKEN_PREFIXES) && !PATH_ENDPOINTS.contains(&name.as_str()) {
            check_token_host(filter, name, &url)?;
        } else if has_prefix(STORAGE_PREFIXES) {
            check_unresolved_host(filter, name, &url)?;
        }
    }
    Ok(())
}

/// Other kinds of credentials name files, commands and addresses to get a token from.
fn check_google_credentials(value: &str) -> Result<(), CubeError> {
    let json = base64::decode(value).unwrap_or_default();
    let json = serde_json::from_slice::<serde_json::Value>(&json).unwrap_or_default();
    if json["type"] == "service_account" {
        return Ok(());
    }
    Err(CubeError::user(format!(
        "Iceberg property '{}' has to be the key of a service account, encoded as base64",
        GOOGLE_CREDENTIALS
    )))
}

/// The credentials may be those of the node, and whoever names the host may not have them.
pub fn check_token_host(
    filter: &LocationHostFilter,
    name: &str,
    url: &str,
) -> Result<(), CubeError> {
    let is_trusted = Url::parse(url).is_ok_and(|url| {
        let host = url.host_str().unwrap_or_default();
        let is_cloud = TOKEN_HOSTS
            .iter()
            .any(|known| host == *known || known.starts_with('.') && host.ends_with(known));
        is_cloud || filter.lists_host(&url)
    });
    if is_trusted {
        return Ok(());
    }
    Err(CubeError::user(format!(
        "Host of iceberg property '{}' has to be listed in CUBESTORE_LOCATION_ALLOW_HOSTS, because it gets the access token of the storage. '*' is not enough.",
        name
    )))
}

/// Checks a URL for the clients of object storage and Glue. They resolve hosts on their own, so
/// when private addresses are denied they may only go to hosts that are listed by name.
pub fn check_unresolved_host(
    filter: &LocationHostFilter,
    name: &str,
    url: &str,
) -> Result<(), CubeError> {
    let has_unchecked_name =
        filter.denies_private_ips() && Url::parse(url).map_or(true, |url| !filter.lists_host(&url));
    if has_unchecked_name {
        return Err(CubeError::user(format!(
            "Host of iceberg property '{}' has to be listed in CUBESTORE_LOCATION_ALLOW_HOSTS, because CUBESTORE_LOCATION_DENY_PRIVATE_IPS is on. '*' is not enough.",
            name
        )));
    }
    Ok(())
}

/// Clients put the region into the host name of a service.
fn check_region(name: &str, value: &str) -> Result<(), CubeError> {
    if value.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Ok(());
    }
    Err(CubeError::user(format!(
        "Invalid region in iceberg property '{}'",
        name
    )))
}

/// Endpoints that REST catalogs may send as a path on the catalog itself.
const PATH_ENDPOINTS: &[&str] = &[
    "s3.signer.endpoint",
    "client.refresh-credentials-endpoint",
    "gcs.oauth2.refresh-credentials-endpoint",
    "adls.refresh-credentials-endpoint",
];

/// The address a client will connect to because of this property. Endpoints may be written
/// without a scheme, which clients take as `https`.
fn endpoint_url(name: &str, value: &str) -> Option<String> {
    let is_http = Url::parse(value).is_ok_and(|url| matches!(url.scheme(), "http" | "https"));
    if is_http {
        return Some(value.to_string());
    }
    if PATH_ENDPOINTS.contains(&name) {
        return None;
    }
    ["endpoint", "uri", "url", "host"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
        .then(|| format!("https://{}", value))
}

fn glue_location(database: Option<&str>, warehouse: &str, table: &TableIdent) -> String {
    let database = match database {
        Some(location) => location.trim_end_matches('/').to_string(),
        None => format!(
            "{}/{}.db",
            warehouse.trim_end_matches('/'),
            table.namespace().to_url_string()
        ),
    };
    let id = Uuid::new_v4().to_simple();
    format!("{}/{}-{}", database, table.name(), id)
}

struct OpenCatalog {
    settings: IcebergCatalogSettings,
    opened_at: Instant,
    catalog: Arc<dyn Catalog>,
    storage: Option<StorageConfig>,
}

/// Opens catalogs and keeps them for the queries that follow.
pub struct IcebergCatalogs {
    meta_store: Arc<dyn MetaStore>,
    storage: Arc<dyn StorageFactory>,
    host_filter: LocationHostFilter,
    http_client: reqwest_iceberg::Client,
    runtime: Runtime,
    open: Mutex<HashMap<String, OpenCatalog>>,
}

impl IcebergCatalogs {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        storage: Arc<dyn StorageFactory>,
        host_filter: LocationHostFilter,
        runtime: Runtime,
    ) -> Result<Self, CubeError> {
        Ok(Self {
            meta_store,
            storage,
            http_client: http_client(&host_filter)?,
            host_filter,
            runtime,
            open: Mutex::new(HashMap::new()),
        })
    }

    pub async fn get(
        &self,
        name: &str,
        settings: &IcebergCatalogSettings,
    ) -> Result<Arc<dyn Catalog>, CubeError> {
        if let Some(open) = self.open.lock().get(name) {
            if open.settings == *settings && open.opened_at.elapsed() < MAX_CATALOG_AGE {
                return Ok(open.catalog.clone());
            }
        }
        // Not under the lock: a slow catalog must not hold up queries to the others.
        let (catalog, storage) = self.open(name, settings).await?;
        self.open.lock().insert(
            name.to_string(),
            OpenCatalog {
                settings: settings.clone(),
                opened_at: Instant::now(),
                catalog: catalog.clone(),
                storage,
            },
        );
        Ok(catalog)
    }

    /// The storage settings that all tables of an open catalog have. REST catalogs give them out
    /// with each table.
    pub fn storage_settings(&self, name: &str) -> Option<StorageConfig> {
        self.open.lock().get(name)?.storage.clone()
    }

    /// A directory of its own for a new table, if the catalog wouldn't choose one. The client of
    /// Glue takes one that has just the name of the table, where others can have files already.
    pub async fn new_location(
        &self,
        name: &str,
        catalog: &dyn Catalog,
        table: &TableIdent,
    ) -> iceberg::Result<Option<String>> {
        let warehouse = {
            let open = self.open.lock();
            let settings = open.get(name).map(|open| &open.settings);
            let Some(settings) = settings.filter(|s| s.catalog_type == "glue") else {
                return Ok(None);
            };
            settings.properties.get("warehouse").cloned()
        };
        let namespace = catalog.get_namespace(table.namespace()).await?;
        Ok(Some(glue_location(
            namespace.properties().get("location").map(String::as_str),
            &warehouse.unwrap_or_default(),
            table,
        )))
    }

    async fn open(
        &self,
        name: &str,
        settings: &IcebergCatalogSettings,
    ) -> Result<(Arc<dyn Catalog>, Option<StorageConfig>), CubeError> {
        check_source(&self.host_filter, settings)?;
        let properties = settings.properties.clone().into_iter().collect();
        let opened: iceberg::Result<(Arc<dyn Catalog>, Option<StorageConfig>)> =
            match settings.catalog_type.as_str() {
                "cubestore" => {
                    let warehouse = settings.properties.get("warehouse").map_or("", |w| w);
                    let file_io = FileIOBuilder::new(self.storage.clone())
                        .with_props(&settings.properties)
                        .build();
                    let storage = file_io.config().clone();
                    let catalog = MetastoreCatalog::new(
                        name.to_string(),
                        warehouse,
                        self.meta_store.clone(),
                        file_io,
                        self.runtime.clone(),
                    );
                    Ok((Arc::new(catalog), Some(storage)))
                }
                "rest" => RestCatalogBuilder::default()
                    .with_auth_manager(CheckedAuth::new(
                        self.host_filter.clone(),
                        &settings.properties,
                    )?)
                    .with_client(self.http_client.clone())
                    .with_storage_factory(self.storage.clone())
                    .with_runtime(self.runtime.clone())
                    .load(name, properties)
                    .await
                    .map(|c| (Arc::new(c) as Arc<dyn Catalog>, None)),
                "glue" => GlueCatalogBuilder::default()
                    .with_storage_factory(self.storage.clone())
                    .with_runtime(self.runtime.clone())
                    .load(name, properties)
                    .await
                    .map(|c| {
                        let storage = c.file_io().config().clone();
                        (Arc::new(c) as Arc<dyn Catalog>, Some(storage))
                    }),
                x => {
                    return Err(CubeError::user(format!(
                        "Iceberg catalog type '{}' is not supported by this version",
                        x
                    )))
                }
            };
        opened.map_err(|e| {
            CubeError::user(format!("Unable to open iceberg catalog '{}': {}", name, e))
        })
    }
}

/// Authenticates to a REST catalog like the client does by default, but first checks the endpoints
/// that the catalog's own configuration sends.
#[derive(Debug)]
struct CheckedAuth {
    filter: LocationHostFilter,
    use_oauth: bool,
}

impl CheckedAuth {
    fn new(
        filter: LocationHostFilter,
        properties: &BTreeMap<String, String>,
    ) -> Result<Self, CubeError> {
        let auth_type = properties
            .get(REST_CATALOG_PROP_AUTH_TYPE)
            .map(|auth_type| auth_type.to_ascii_lowercase());
        let use_oauth = match auth_type.as_deref() {
            Some(AUTH_TYPE_OAUTH2) => true,
            Some(AUTH_TYPE_NONE) => false,
            Some(x) => {
                return Err(CubeError::user(format!(
                    "Unsupported {} '{}' of an iceberg source, expected '{}' or '{}'",
                    REST_CATALOG_PROP_AUTH_TYPE, x, AUTH_TYPE_OAUTH2, AUTH_TYPE_NONE
                )))
            }
            None => ["token", "credential", "oauth2-server-uri"]
                .iter()
                .any(|name| properties.contains_key(*name)),
        };
        Ok(Self { filter, use_oauth })
    }

    fn manager(&self, props: &HashMap<String, String>) -> iceberg::Result<Box<dyn AuthManager>> {
        check_endpoints(&self.filter, props)
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::FeatureUnsupported, e.message))?;
        if !self.use_oauth {
            return Ok(Box::new(NoopAuthManager));
        }
        let uri = props.get(REST_CATALOG_PROP_URI).map_or("", |uri| uri);
        // Applies when the properties, which the manager reads too, have no `oauth2-server-uri`.
        let token_endpoint = format!("{}/v1/oauth/tokens", uri);
        Ok(Box::new(OAuth2Manager::new(token_endpoint)))
    }
}

#[async_trait]
impl AuthManager for CheckedAuth {
    async fn init_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> iceberg::Result<Box<dyn AuthSession>> {
        self.manager(props)?.init_session(client, props).await
    }

    async fn catalog_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> iceberg::Result<Arc<dyn AuthSession>> {
        self.manager(props)?.catalog_session(client, props).await
    }
}

fn http_client(filter: &LocationHostFilter) -> Result<reqwest_iceberg::Client, CubeError> {
    use reqwest_iceberg::redirect::Policy;

    let mut builder = reqwest_iceberg::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT);
    if !filter.is_unrestricted() {
        let filter = filter.clone();
        builder = builder.redirect(Policy::custom(move |attempt| {
            match filter.check_redirect(attempt.previous().len(), attempt.url()) {
                Ok(()) => attempt.follow(),
                Err(e) => attempt.error(e),
            }
        }));
    }
    if filter.denies_private_ips() {
        builder = builder
            .dns_resolver(PermittedIpResolver {
                filter: filter.clone(),
            })
            // A proxy would resolve the host itself, out of the resolver's reach.
            .no_proxy();
    }
    builder
        .build()
        .map_err(|e| CubeError::internal(format!("Unable to create a catalog HTTP client: {}", e)))
}

struct PermittedIpResolver {
    filter: LocationHostFilter,
}

impl reqwest_iceberg::dns::Resolve for PermittedIpResolver {
    fn resolve(&self, name: reqwest_iceberg::dns::Name) -> reqwest_iceberg::dns::Resolving {
        let filter = self.filter.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: reqwest_iceberg::dns::Addrs =
                Box::new(filter.resolve(&host).await?.into_iter());
            Ok(addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queryplanner::test_utils::MetaStoreMock;
    use crate::sql::parser::{CubeStoreParser, Statement};
    use warp::Filter;

    #[test]
    fn glue_tables_get_their_own_directory() {
        let table = TableIdent::from_strs(["sales", "orders"]).unwrap();
        for (database, directory) in [
            (None, "s3://b/warehouse/sales.db/orders-"),
            (Some("s3://b/other/"), "s3://b/other/orders-"),
        ] {
            let location = || glue_location(database, "s3://b/warehouse/", &table);
            assert!(location().starts_with(directory), "{}", location());
            assert_ne!(location(), location());
        }
    }

    fn parse(options: &str) -> Result<IcebergCatalogSettings, CubeError> {
        let sql = format!("CREATE SOURCE OR UPDATE lake AS 'iceberg' VALUES ({options})");
        match CubeStoreParser::new(&sql, None)?.parse_statement()? {
            Statement::CreateSource { credentials, .. } => settings_from_options(&credentials),
            s => panic!("Expected CREATE SOURCE, got {:?}", s),
        }
    }

    #[test]
    fn source_options() {
        let settings = parse(
            "type = 'rest', uri = 'http://localhost', \"s3.path-style-access\" = true, \"rest-page-size\" = 10",
        )
        .unwrap();
        assert_eq!(settings.catalog_type, "rest");
        assert_eq!(settings.properties["s3.path-style-access"], "true");
        assert_eq!(settings.properties["rest-page-size"], "10");
        assert!(!settings.properties.contains_key("type"));

        for (options, error) in [
            ("uri = 'http://localhost'", "type is required"),
            (
                "type = 'hive', uri = 'a'",
                "Unsupported iceberg catalog type",
            ),
            ("type = 'rest'", "uri is required"),
            ("type = 'glue'", "warehouse is required"),
            (
                "type = 'cubestore', warehouse = 'my-bucket/path'",
                "has to be a URL",
            ),
            ("type = 'rest', uri = 'a', uri = 'b'", "is set twice"),
            ("type = 'rest', uri = now()", "must be a string"),
            ("type = 'rest', uri = 'a', \"a b\" = 'c'", "Invalid"),
        ] {
            let message = parse(options).unwrap_err().message;
            assert!(message.contains(error), "{}: {}", options, message);
        }
    }

    #[test]
    fn endpoints_follow_the_allowlist() {
        let filter = LocationHostFilter::new(&["catalog.example.com".to_string()], true).unwrap();
        let check = |name: &str, value: &str| {
            check_endpoints(&filter, [(&name.to_string(), &value.to_string())])
        };
        check("s3.endpoint", "https://catalog.example.com/v1").unwrap();
        check("s3.endpoint", "catalog.example.com:9000").unwrap();
        check("warehouse", "main").unwrap();
        for name in ["scope", "audience", "resource"] {
            check(name, "https://storage.azure.com/.default").unwrap();
        }
        check("s3.signer.endpoint", "v1/aws/s3/sign").unwrap();
        check("s3.signer.endpoint", "https://other.example.com/sign").unwrap_err();
        for name in [
            "client.refresh-credentials-endpoint",
            "gcs.oauth2.refresh-credentials-endpoint",
            "adls.refresh-credentials-endpoint",
        ] {
            check(name, "v1/namespaces/db/tables/t/credentials").unwrap();
            check(name, "/v1/namespaces/db/tables/t/credentials").unwrap();
            check(name, "https://other.example.com/credentials").unwrap_err();
        }
        for denied in [
            "http://other.example.com",
            "HTTP://169.254.169.254/",
            "http:\\\\169.254.169.254",
            "169.254.169.254:80",
        ] {
            let message = check("s3.endpoint", denied).unwrap_err().message;
            assert!(message.contains("s3.endpoint"), "{}", message);
        }
    }

    #[test]
    fn tokens_go_to_known_hosts_only() {
        let any = LocationHostFilter::new(&["*".to_string()], false).unwrap();
        let listed = ["gcs.example.com".to_string(), "10.0.0.5".to_string()];
        let listed = LocationHostFilter::new(&listed, false).unwrap();
        let check = |filter, name: &str, value: &str| {
            check_endpoints(filter, [(&name.to_string(), &value.to_string())])
        };
        for (name, value) in [
            ("gcs.service.host", "https://storage.googleapis.com"),
            ("adls.authority-host", "https://login.microsoftonline.com"),
            (
                "gcs.oauth2.refresh-credentials-endpoint",
                "https://catalog.example.com/v1",
            ),
            // The secret of a signature isn't sent.
            ("s3.endpoint", "http://minio:9000"),
        ] {
            check(&any, name, value).unwrap();
        }
        for (name, value) in [
            ("gcs.service.host", "https://gcs.example.com"),
            ("gcs.service.host", "http://10.0.0.5"),
            ("gcs.service.host", "https://googleapis.com.example.com"),
            ("adls.authority-host", "https://gcs.example.com"),
        ] {
            let message = check(&any, name, value).unwrap_err().message;
            assert!(message.contains("gets the access token"), "{}", message);
        }
        check(&listed, "gcs.service.host", "https://gcs.example.com").unwrap();
        check(&listed, "gcs.service.host", "http://10.0.0.5").unwrap();
    }

    #[test]
    fn google_credentials_are_keys_of_service_accounts() {
        let filter = LocationHostFilter::new(&["*".to_string()], false).unwrap();
        let check =
            |value: String| check_endpoints(&filter, [(&GOOGLE_CREDENTIALS.to_string(), &value)]);
        check(base64::encode(r#"{"type": "service_account"}"#)).unwrap();
        for denied in [
            base64::encode(r#"{"type": "external_account", "credential_source": {"file": "/f"}}"#),
            base64::encode(r#"{"type": "authorized_user"}"#),
            base64::encode("{}"),
            r#"{"type": "service_account"}"#.to_string(),
        ] {
            let message = check(denied).unwrap_err().message;
            assert!(message.contains("service account"), "{}", message);
        }
    }

    #[test]
    fn glue_hosts_have_to_be_listed_by_name() {
        let any = LocationHostFilter::new(&["*".to_string()], true).unwrap();
        let named = LocationHostFilter::new(&["glue.example.com".to_string()], true).unwrap();
        for uri in ["https://glue.example.com", "glue.example.com"] {
            let glue = parse(&format!(
                "type = 'glue', warehouse = 's3://b/w', uri = '{uri}'"
            ))
            .unwrap();
            let message = check_source(&any, &glue).unwrap_err().message;
            assert!(message.contains("has to be listed"), "{}", message);
            check_source(&named, &glue).unwrap();
            // The client of REST catalogs checks the addresses that it resolves.
            let rest = parse(&format!("type = 'rest', uri = '{uri}'")).unwrap();
            check_source(&any, &rest).unwrap();
        }
    }

    #[test]
    fn regions_stay_inside_host_names() {
        let filter = LocationHostFilter::new(&["*".to_string()], false).unwrap();
        for name in ["s3.region", "client.region", "region_name"] {
            let check =
                |value: &str| check_endpoints(&filter, [(&name.to_string(), &value.to_string())]);
            check("us-east-1").unwrap();
            check("evil.example.com/").unwrap_err();
        }
    }

    #[tokio::test]
    async fn catalog_configuration_follows_the_allowlist() {
        let filter = LocationHostFilter::new(&["127.0.0.1".to_string()], false).unwrap();
        for (overrides, name) in [
            (r#"{"uri": "http://other.example.com"}"#, "uri"),
            (
                r#"{"oauth2-server-uri": "http://other.example.com"}"#,
                "oauth2-server-uri",
            ),
        ] {
            let config = format!(r#"{{"defaults": {{}}, "overrides": {}}}"#, overrides);
            let route = warp::any().map(move || config.clone());
            let (address, serving) = warp::serve(route).bind_ephemeral(([127, 0, 0, 1], 0));
            tokio::spawn(serving);
            let catalogs = IcebergCatalogs::new(
                Arc::new(MetaStoreMock {}),
                Arc::new(crate::iceberg::storage::IcebergStorageFactory::new(
                    false,
                    vec!["127.0.0.1".to_string()],
                    false,
                )),
                filter.clone(),
                Runtime::try_current().unwrap(),
            )
            .unwrap();
            let settings = parse(&format!(
                "type = 'rest', uri = 'http://{address}', token = 't'"
            ))
            .unwrap();
            let catalog = catalogs.get("lake", &settings).await.unwrap();
            let err = catalog.list_namespaces(None).await.unwrap_err().to_string();
            assert!(
                err.contains(&format!("'{}' is not allowed", name)),
                "{}",
                err
            );
        }
    }
}
