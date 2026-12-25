use crate::import::host_filter::LocationHostFilter;
use crate::metastore::source::IcebergCatalogSettings;
use crate::CubeError;
use iceberg::io::StorageFactory;
use iceberg::{Catalog, CatalogBuilder, Runtime};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use parking_lot::Mutex;
use sqlparser::ast::{Expr, SqlOption, Value, ValueWithSpan};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use url::Url;

/// Opened catalogs hold access tokens and settings fetched from the catalog service. Both are
/// refreshed by opening the catalog again after this time.
const MAX_CATALOG_AGE: Duration = Duration::from_secs(600);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

const TYPE_PROPERTY: &str = "type";

/// Reads the options of `CREATE SOURCE ... AS 'iceberg' VALUES (...)`.
pub fn settings_from_options(options: &[SqlOption]) -> Result<IcebergCatalogSettings, CubeError> {
    let mut properties = BTreeMap::new();
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            return Err(CubeError::user(format!(
                "Expected `name = value` as an iceberg source option, got '{}'",
                option
            )));
        };
        let is_name_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
        if key.value.is_empty() || !key.value.chars().all(is_name_char) {
            return Err(CubeError::user(format!(
                "Invalid iceberg source option name '{}'",
                key.value
            )));
        }
        let value = match value {
            Expr::Value(ValueWithSpan { value, .. }) => match value {
                Value::SingleQuotedString(s) => Some(s.clone()),
                Value::Boolean(b) => Some(b.to_string()),
                Value::Number(n, _) => Some(n.clone()),
                _ => None,
            },
            _ => None,
        }
        .ok_or_else(|| {
            CubeError::user(format!(
                "Iceberg source option '{}' must be a string, a number or a boolean",
                key.value
            ))
        })?;
        if properties.insert(key.value.clone(), value).is_some() {
            return Err(CubeError::user(format!(
                "Iceberg source option '{}' is set twice",
                key.value
            )));
        }
    }
    let catalog_type = properties.remove(TYPE_PROPERTY).ok_or_else(|| {
        CubeError::user("type is required for iceberg source: 'rest' or 'glue'".to_string())
    })?;
    let required = match catalog_type.as_str() {
        "rest" => "uri",
        "glue" => "warehouse",
        x => {
            return Err(CubeError::user(format!(
                "Unsupported iceberg catalog type '{}', expected 'rest' or 'glue'",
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
    Ok(IcebergCatalogSettings {
        catalog_type,
        properties,
    })
}

/// Refuses endpoints that the location allowlist does not cover.
pub fn check_endpoints<'a>(
    filter: &LocationHostFilter,
    properties: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> Result<(), CubeError> {
    for (name, value) in properties {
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
    }
    Ok(())
}

/// The address a client will connect to because of this property. Endpoints may be written
/// without a scheme, which clients take as `https`.
fn endpoint_url(name: &str, value: &str) -> Option<String> {
    let is_http = Url::parse(value).is_ok_and(|url| matches!(url.scheme(), "http" | "https"));
    if is_http {
        return Some(value.to_string());
    }
    ["endpoint", "uri", "url"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
        .then(|| format!("https://{}", value))
}

struct OpenCatalog {
    settings: IcebergCatalogSettings,
    opened_at: Instant,
    catalog: Arc<dyn Catalog>,
}

/// Opens catalogs and keeps them for the queries that follow.
pub struct IcebergCatalogs {
    storage: Arc<dyn StorageFactory>,
    host_filter: LocationHostFilter,
    http_client: reqwest_iceberg::Client,
    runtime: Runtime,
    open: Mutex<HashMap<String, OpenCatalog>>,
}

impl IcebergCatalogs {
    pub fn new(
        storage: Arc<dyn StorageFactory>,
        host_filter: LocationHostFilter,
        runtime: Runtime,
    ) -> Result<Self, CubeError> {
        Ok(Self {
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
        let catalog = self.open(name, settings).await?;
        self.open.lock().insert(
            name.to_string(),
            OpenCatalog {
                settings: settings.clone(),
                opened_at: Instant::now(),
                catalog: catalog.clone(),
            },
        );
        Ok(catalog)
    }

    async fn open(
        &self,
        name: &str,
        settings: &IcebergCatalogSettings,
    ) -> Result<Arc<dyn Catalog>, CubeError> {
        check_endpoints(&self.host_filter, &settings.properties)?;
        let properties = settings.properties.clone().into_iter().collect();
        let opened: iceberg::Result<Arc<dyn Catalog>> = match settings.catalog_type.as_str() {
            "rest" => RestCatalogBuilder::default()
                .with_client(self.http_client.clone())
                .with_storage_factory(self.storage.clone())
                .with_runtime(self.runtime.clone())
                .load(name, properties)
                .await
                .map(|c| Arc::new(c) as Arc<dyn Catalog>),
            "glue" => GlueCatalogBuilder::default()
                .with_storage_factory(self.storage.clone())
                .with_runtime(self.runtime.clone())
                .load(name, properties)
                .await
                .map(|c| Arc::new(c) as Arc<dyn Catalog>),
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
    use crate::sql::parser::{CubeStoreParser, Statement};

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
}
