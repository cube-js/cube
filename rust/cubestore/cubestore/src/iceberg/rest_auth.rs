use crate::iceberg::catalog::{check_endpoints, check_token_host, GOOGLE_AUTH_CREDENTIALS};
use crate::import::host_filter::LocationHostFilter;
use crate::CubeError;
use async_trait::async_trait;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use bytes::Bytes;
use iceberg::{Error, ErrorKind, Result, SessionContext};
use iceberg_catalog_rest::{
    AuthManager, AuthSession, Credentials, HttpClient, HttpRequest, NoopAuthManager, OAuth2Manager,
    PayloadHashMode, SigV4Signer, AUTH_TYPE_NONE, AUTH_TYPE_OAUTH2, REST_CATALOG_PROP_AUTH_TYPE,
    REST_CATALOG_PROP_URI,
};
use reqsign_core::{Context, OsEnv, ProvideCredential};
use reqsign_google::{
    DefaultCredentialProvider, EnvCredentialProvider, ServiceAccountTokenCredentialProvider,
    StaticCredentialProvider, Token, VmMetadataCredentialProvider, WellKnownCredentialProvider,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, OnceCell};
use url::Url;

pub const AUTH_TYPE_SIGV4: &str = "sigv4";
pub const AUTH_TYPE_GOOGLE: &str = "google";

/// The older way to ask for signatures, which the docs of AWS use.
const SIGV4_ENABLED: &str = "rest.sigv4-enabled";
pub const SIGNING_REGION: &str = "rest.signing-region";
pub const SIGNING_NAME: &str = "rest.signing-name";
pub const ACCESS_KEY_ID: &str = "rest.access-key-id";
pub const SECRET_ACCESS_KEY: &str = "rest.secret-access-key";
pub const SESSION_TOKEN: &str = "rest.session-token";
const DEFAULT_SIGNING_NAME: &str = "execute-api";
/// Services that catalogs run on. The credentials of the node sign for no other, because who
/// creates a source could have the node call any service otherwise.
const CATALOG_SERVICES: [&str; 3] = [DEFAULT_SIGNING_NAME, "glue", "s3tables"];

const GOOGLE_SCOPES: &str = "gcp.auth.scopes";
const GOOGLE_DEFAULT_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const GOOGLE_STORAGE_CREDENTIALS: &str = "gcs.credentials-json";

/// Between attempts to renew credentials after one has failed.
const RETRY_INTERVAL: Duration = Duration::from_secs(30);
/// Credentials are replaced when they are valid for less than this.
const EXPIRY_MARGIN: Duration = Duration::from_secs(300);
const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthType {
    None,
    OAuth2,
    SigV4,
    Google,
}

impl AuthType {
    /// If requests carry an identity that works for more than the catalog.
    pub fn is_bound_to_origin(self) -> bool {
        matches!(self, Self::SigV4 | Self::Google)
    }

    pub fn of(properties: &BTreeMap<String, String>) -> std::result::Result<Self, CubeError> {
        let has_oauth = ["token", "credential", "oauth2-server-uri"]
            .iter()
            .any(|name| properties.contains_key(*name));
        let is_signed = properties
            .get(SIGV4_ENABLED)
            .is_some_and(|enabled| enabled.eq_ignore_ascii_case("true"));
        let auth_type = properties
            .get(REST_CATALOG_PROP_AUTH_TYPE)
            .map(|auth_type| auth_type.to_ascii_lowercase());
        match auth_type.as_deref() {
            Some(AUTH_TYPE_OAUTH2) => Ok(Self::OAuth2),
            Some(AUTH_TYPE_NONE) => Ok(Self::None),
            Some(AUTH_TYPE_SIGV4) => Ok(Self::SigV4),
            Some(AUTH_TYPE_GOOGLE) => Ok(Self::Google),
            Some(x) => Err(CubeError::user(format!(
                "Unsupported {} '{}' of an iceberg source, expected '{}', '{}', '{}' or '{}'",
                REST_CATALOG_PROP_AUTH_TYPE,
                x,
                AUTH_TYPE_OAUTH2,
                AUTH_TYPE_SIGV4,
                AUTH_TYPE_GOOGLE,
                AUTH_TYPE_NONE
            ))),
            None if is_signed => Ok(Self::SigV4),
            None if has_oauth => Ok(Self::OAuth2),
            None => Ok(Self::None),
        }
    }
}

/// What the client works with after it has read the catalog's own configuration.
#[derive(Debug)]
pub struct ResolvedCatalog {
    pub properties: HashMap<String, String>,
    pub session: Arc<dyn AuthSession>,
}

/// Authenticates to a REST catalog, but first checks the endpoints that the catalog's own
/// configuration sends.
#[derive(Debug)]
pub struct CheckedAuth {
    filter: LocationHostFilter,
    auth_type: AuthType,
    /// Address of the catalog as the source has it.
    uri: String,
    /// Tokens of the catalog's own, which signatures can be combined with.
    has_oauth: bool,
    aws: Arc<AwsCredentials>,
    google: Arc<GoogleTokens>,
    resolved: Arc<OnceLock<ResolvedCatalog>>,
}

impl CheckedAuth {
    pub fn new(
        filter: LocationHostFilter,
        properties: &BTreeMap<String, String>,
        resolved: Arc<OnceLock<ResolvedCatalog>>,
    ) -> std::result::Result<Self, CubeError> {
        Ok(Self {
            filter,
            auth_type: AuthType::of(properties)?,
            uri: properties
                .get(REST_CATALOG_PROP_URI)
                .cloned()
                .unwrap_or_default(),
            has_oauth: ["token", "credential"]
                .iter()
                .any(|name| properties.contains_key(*name)),
            aws: Arc::new(AwsCredentials::new(properties)?),
            google: Arc::new(GoogleTokens::new(properties)),
            resolved,
        })
    }

    /// Finds out if the source may sign in to the catalog at `uri`, which the catalog can change
    /// like the other `props`.
    fn check_sign_in(&self, uri: &str, props: &HashMap<String, String>) -> Result<()> {
        check_catalog_uri(uri)?;
        if let Some(prefix) = props.get("prefix") {
            check_prefix(prefix)?;
        }
        if self.auth_type.is_bound_to_origin() {
            check_origin(REST_CATALOG_PROP_URI, uri, &self.uri)?;
        }
        let name = signing_name(props);
        let is_catalog = self.aws.fixed.is_some() || CATALOG_SERVICES.contains(&name);
        if self.auth_type == AuthType::SigV4 && !is_catalog {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "{} '{}' needs keys in the source. The AWS credentials of the environment are only used for: {}",
                    SIGNING_NAME,
                    name,
                    CATALOG_SERVICES.join(", ")
                ),
            ));
        }
        Ok(())
    }

    async fn session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
        is_init: bool,
    ) -> Result<Arc<dyn AuthSession>> {
        check_endpoints(&self.filter, props).map_err(unsupported)?;
        let uri = props.get(REST_CATALOG_PROP_URI).map_or("", |uri| uri);
        self.check_sign_in(uri, props)?;
        let uses_oauth = match self.auth_type {
            AuthType::OAuth2 => true,
            AuthType::SigV4 => self.has_oauth,
            AuthType::None | AuthType::Google => false,
        };
        let manager: Box<dyn AuthManager> = if uses_oauth {
            // Applies when the properties, which the manager reads too, have no
            // `oauth2-server-uri`.
            Box::new(OAuth2Manager::new(format!("{}/v1/oauth/tokens", uri)))
        } else {
            Box::new(NoopAuthManager)
        };
        let session = if is_init {
            Arc::from(manager.init_session(client, props).await?)
        } else {
            manager.catalog_session(client, props).await?
        };
        match self.auth_type {
            AuthType::None | AuthType::OAuth2 => Ok(session),
            AuthType::SigV4 => {
                let region = [SIGNING_REGION, "client.region", "s3.region"]
                    .iter()
                    .find_map(|name| props.get(*name).cloned());
                let region = match region {
                    Some(region) => region,
                    None => self.aws.default_region().await?,
                };
                let name = signing_name(props);
                let signer = SigV4Signer::builder()
                    .region(region)
                    .service(name)
                    .mode(PayloadHashMode::StandardAws)
                    .build();
                Ok(Arc::new(SigV4Session {
                    inner: session,
                    signer,
                    credentials: self.aws.clone(),
                }))
            }
            AuthType::Google => {
                check_token_host(&self.filter, REST_CATALOG_PROP_URI, uri).map_err(unsupported)?;
                Ok(Arc::new(GoogleSession {
                    tokens: self.google.clone(),
                }))
            }
        }
    }
}

fn signing_name(props: &HashMap<String, String>) -> &str {
    props
        .get(SIGNING_NAME)
        .map_or(DEFAULT_SIGNING_NAME, |name| name)
}

/// Paths are appended to it, which has no effect after a `?` or `#`.
fn check_catalog_uri(uri: &str) -> Result<()> {
    if uri.contains(['?', '#']) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "uri of an iceberg source can't have a query or a fragment",
        ));
    }
    Ok(())
}

/// It becomes a part of the path as it is, so it must not lead out of the catalog.
fn check_prefix(prefix: &str) -> Result<()> {
    let is_parent = |part: &str| part.to_lowercase().replace("%2e", ".") == "..";
    if prefix.contains(['?', '#', '\\']) || prefix.split('/').any(is_parent) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "prefix '{}' of an iceberg source is not a path",
                prefix.escape_default()
            ),
        ));
    }
    Ok(())
}

/// Requests that are signed or have a token of the cloud go to the catalog of the source only.
/// Other services of the cloud would accept them too.
pub fn check_origin(name: &str, url: &str, catalog: &str) -> Result<()> {
    let origin = |url: &str| Url::parse(url).map(|url| url.origin());
    if origin(url)? != origin(catalog)? {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "The iceberg catalog sent a {} on another host than its own, where the source can't sign in",
                name
            ),
        ));
    }
    Ok(())
}

fn unsupported(error: CubeError) -> Error {
    Error::new(ErrorKind::FeatureUnsupported, error.message)
}

#[async_trait]
impl AuthManager for CheckedAuth {
    async fn init_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Box<dyn AuthSession>> {
        let session = self.session(client, props, true).await?;
        Ok(Box::new(SharedSession(session)))
    }

    async fn catalog_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn AuthSession>> {
        let session = self.session(client, props, false).await?;
        // Set already only when the client starts over after an error.
        let _ = self.resolved.set(ResolvedCatalog {
            properties: props.clone(),
            session: session.clone(),
        });
        Ok(session)
    }

    async fn contextual_session(
        &self,
        _context: &SessionContext,
        catalog_session: Arc<dyn AuthSession>,
    ) -> Result<Arc<dyn AuthSession>> {
        if ONLY_CONFIGURATION.try_with(|_| ()).is_ok() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Only the configuration of the catalog was asked for",
            ));
        }
        Ok(catalog_session)
    }
}

tokio::task_local! {
    static ONLY_CONFIGURATION: ();
}

/// Runs any call of the library's client up to where it has read the configuration of the catalog,
/// which it has no call for. The request itself is not sent.
pub async fn read_configuration<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    ONLY_CONFIGURATION.scope((), call).await
}

#[derive(Debug)]
struct SharedSession(Arc<dyn AuthSession>);

#[async_trait]
impl AuthSession for SharedSession {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        self.0.authenticate(request).await
    }
}

/// Credentials that are replaced before they expire.
struct Renewed<T>(Mutex<Option<Current<T>>>);

struct Current<T> {
    value: T,
    expires_at: Option<SystemTime>,
    renew_at: Option<SystemTime>,
}

impl<T> Default for Renewed<T> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<T: Clone> Renewed<T> {
    /// `request` gives new credentials and when they expire. If it fails, the current ones do as
    /// long as they are valid.
    async fn get(
        &self,
        request: impl Future<Output = Result<(T, Option<SystemTime>)>>,
    ) -> Result<T> {
        let mut current = self.0.lock().await;
        let is_past = |at: Option<SystemTime>| at.is_some_and(|at| SystemTime::now() >= at);
        if let Some(current) = current.as_ref() {
            if !is_past(current.renew_at) && !is_past(current.expires_at) {
                return Ok(current.value.clone());
            }
        }
        match (request.await, current.as_mut()) {
            (Ok((value, expires_at)), _) => {
                *current = Some(Current {
                    value: value.clone(),
                    expires_at,
                    renew_at: expires_at.and_then(|at| at.checked_sub(EXPIRY_MARGIN)),
                });
                Ok(value)
            }
            (Err(e), Some(current)) if !is_past(current.expires_at) => {
                log::warn!("Can't renew credentials that expire soon: {}", e);
                current.renew_at = Some(SystemTime::now() + RETRY_INTERVAL);
                Ok(current.value.clone())
            }
            (Err(e), _) => Err(e),
        }
    }
}

/// Signatures are for the host of this header if there is one, and the clouds pass requests on by it.
/// So with another host than the one of the catalog, another service could take this node's sign-in.
fn check_host_header(request: &HttpRequest) -> Result<()> {
    if !request.headers().contains_key(http_iceberg::header::HOST) {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::DataInvalid,
        "Can't sign in to the catalog if requests have a header 'host' of their own",
    ))
}

/// Signs requests for services of AWS.
#[derive(Debug)]
struct SigV4Session {
    inner: Arc<dyn AuthSession>,
    signer: SigV4Signer,
    credentials: Arc<AwsCredentials>,
}

#[async_trait]
impl AuthSession for SigV4Session {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        self.inner.authenticate(request).await?;
        check_host_header(request)?;
        let credentials = self.credentials.get().await?;
        self.signer.sign(request, &credentials)
    }
}

/// Keys from the options of the source, or else those that the node has.
struct AwsCredentials {
    fixed: Option<Credentials>,
    provider: OnceCell<SharedCredentialsProvider>,
    current: Renewed<Credentials>,
}

impl fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsCredentials").finish_non_exhaustive()
    }
}

impl AwsCredentials {
    fn new(properties: &BTreeMap<String, String>) -> std::result::Result<Self, CubeError> {
        let property = |name: &str| properties.get(name).cloned();
        let fixed = match (property(ACCESS_KEY_ID), property(SECRET_ACCESS_KEY)) {
            (Some(id), Some(secret)) => Some(Credentials::new(
                id,
                secret,
                property(SESSION_TOKEN),
                None,
                "iceberg source",
            )),
            (None, None) => None,
            _ => {
                return Err(CubeError::user(format!(
                    "Iceberg source needs both {} and {}, or none of them",
                    ACCESS_KEY_ID, SECRET_ACCESS_KEY
                )))
            }
        };
        Ok(Self {
            fixed,
            provider: OnceCell::new(),
            current: Renewed::default(),
        })
    }

    async fn get(&self) -> Result<Credentials> {
        if let Some(fixed) = &self.fixed {
            return Ok(fixed.clone());
        }
        self.current.get(self.request()).await
    }

    async fn request(&self) -> Result<(Credentials, Option<SystemTime>)> {
        let provider = self
            .provider
            .get_or_try_init(|| async {
                aws_config::load_defaults(aws_config::BehaviorVersion::latest())
                    .await
                    .credentials_provider()
                    .ok_or_else(|| credentials_error("AWS", "no provider is configured"))
            })
            .await?;
        let new = provider
            .provide_credentials()
            .await
            .map_err(|e| credentials_error("AWS", &e).with_source(e))?;
        let expires_at = new.expiry();
        Ok((new, expires_at))
    }

    async fn default_region(&self) -> Result<String> {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        config.region().map(|r| r.to_string()).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("{} is required to sign requests", SIGNING_REGION),
            )
        })
    }
}

fn credentials_error(cloud: &str, reason: impl fmt::Display) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!(
            "Unable to get {} credentials for the iceberg catalog: {}",
            cloud, reason
        ),
    )
}

#[derive(Debug)]
struct GoogleSession {
    tokens: Arc<GoogleTokens>,
}

#[async_trait]
impl AuthSession for GoogleSession {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        check_host_header(request)?;
        let token = self.tokens.get().await?;
        let mut value = http_iceberg::HeaderValue::from_str(&format!("Bearer {}", token))
            .map_err(|_| credentials_error("Google", "the token is not a valid header"))?;
        value.set_sensitive(true);
        request
            .headers_mut()
            .insert(http_iceberg::header::AUTHORIZATION, value);
        Ok(())
    }
}

/// Access tokens for the service account of the source, or else for the one that the node has.
struct GoogleTokens {
    /// Key of a service account, encoded as base64.
    key: Option<String>,
    scopes: String,
    context: OnceCell<Context>,
    current: Renewed<String>,
}

impl fmt::Debug for GoogleTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GoogleTokens")
            .field("scopes", &self.scopes)
            .finish_non_exhaustive()
    }
}

impl GoogleTokens {
    fn new(properties: &BTreeMap<String, String>) -> Self {
        let key = [GOOGLE_AUTH_CREDENTIALS, GOOGLE_STORAGE_CREDENTIALS]
            .iter()
            .find_map(|name| properties.get(*name).cloned());
        let scopes = properties
            .get(GOOGLE_SCOPES)
            .map_or(GOOGLE_DEFAULT_SCOPE, |scopes| scopes);
        Self {
            key,
            // Lists are written with commas here and with spaces in requests.
            scopes: scopes
                .split([',', ' '])
                .filter(|scope| !scope.is_empty())
                .collect::<Vec<_>>()
                .join(" "),
            context: OnceCell::new(),
            current: Renewed::default(),
        }
    }

    async fn get(&self) -> Result<String> {
        self.current.get(self.new_token()).await
    }

    async fn new_token(&self) -> Result<(String, Option<SystemTime>)> {
        let context = self
            .context
            .get_or_try_init(|| async {
                let client = reqwest_iceberg::Client::builder()
                    .timeout(TOKEN_REQUEST_TIMEOUT)
                    .redirect(reqwest_iceberg::redirect::Policy::none())
                    .build()
                    .map_err(|e| credentials_error("Google", e))?;
                Ok::<_, Error>(
                    Context::new()
                        .with_env(OsEnv)
                        .with_file_read(reqsign_file_read_tokio::TokioFileRead)
                        .with_http_send(TokenClient(client)),
                )
            })
            .await?;
        let token = self
            .request(context)
            .await
            .map_err(|e| credentials_error("Google", e))?
            .ok_or_else(|| credentials_error("Google", "none are configured"))?;
        let expires_at = token.expires_at.map(|at| at.as_system_time());
        Ok((token.access_token, expires_at))
    }

    async fn request(&self, context: &Context) -> reqsign_core::Result<Option<Token>> {
        let found = match &self.key {
            Some(key) => {
                StaticCredentialProvider::from_base64(key)?
                    .provide_credential(context)
                    .await?
            }
            None => {
                DefaultCredentialProvider::builder()
                    .env(EnvCredentialProvider::new().with_scope(&self.scopes))
                    .well_known(WellKnownCredentialProvider::new().with_scope(&self.scopes))
                    .vm_metadata(VmMetadataCredentialProvider::new().with_scope(&self.scopes))
                    .build()
                    .provide_credential(context)
                    .await?
            }
        };
        let Some(found) = found else {
            return Ok(None);
        };
        if found.token.is_some() {
            return Ok(found.token);
        }
        let Some(service_account) = found.service_account else {
            return Ok(None);
        };
        let exchanged = ServiceAccountTokenCredentialProvider::new(service_account)
            .with_scope(&self.scopes)
            .provide_credential(context)
            .await?;
        Ok(exchanged.and_then(|credential| credential.token))
    }
}

/// Sends requests for tokens. They go to addresses of Google or to those that the node's own
/// credentials name, never to one from the options of a source.
#[derive(Debug)]
struct TokenClient(reqwest_iceberg::Client);

impl reqsign_core::HttpSend for TokenClient {
    async fn http_send(
        &self,
        request: http_iceberg::Request<Bytes>,
    ) -> reqsign_core::Result<http_iceberg::Response<Bytes>> {
        let failed = |e: reqwest_iceberg::Error| {
            reqsign_core::Error::unexpected(e.without_url().to_string())
        };
        let request = reqwest_iceberg::Request::try_from(request).map_err(failed)?;
        let response = self.0.execute(request).await.map_err(failed)?;
        let mut result = http_iceberg::Response::new(Bytes::new());
        *result.status_mut() = response.status();
        *result.headers_mut() = response.headers().clone();
        *result.body_mut() = response.bytes().await.map_err(failed)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens<const N: usize>(properties: [(&str, &str); N]) -> GoogleTokens {
        let properties = properties.into_iter();
        GoogleTokens::new(
            &properties
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        )
    }

    #[test]
    fn google_options() {
        let default = tokens([]);
        assert_eq!(default.key, None);
        assert_eq!(default.scopes, GOOGLE_DEFAULT_SCOPE);
        assert_eq!(tokens([(GOOGLE_SCOPES, "a, b,c")]).scopes, "a b c");

        let storage = (GOOGLE_STORAGE_CREDENTIALS, "storage");
        assert_eq!(tokens([storage]).key.as_deref(), Some("storage"));
        let both = tokens([storage, (GOOGLE_AUTH_CREDENTIALS, "catalog")]);
        assert_eq!(both.key.as_deref(), Some("catalog"));
    }

    fn request() -> HttpRequest {
        let client = reqwest_iceberg::Client::new();
        HttpRequest::new(client.get("https://example.com/").build().unwrap())
    }

    #[tokio::test]
    async fn google_tokens_are_sent() {
        let tokens = Arc::new(tokens([(GOOGLE_AUTH_CREDENTIALS, "not a key")]));
        let session = GoogleSession {
            tokens: tokens.clone(),
        };
        let err = session.authenticate(&mut request()).await.unwrap_err();
        assert!(err.to_string().contains("Google credentials"), "{}", err);

        let token = async { Ok(("secret".to_string(), None)) };
        tokens.current.get(token).await.unwrap();
        let mut signed = request();
        session.authenticate(&mut signed).await.unwrap();
        assert_eq!(signed.headers()["authorization"], "Bearer secret");

        let mut other = request();
        let host = "storage.googleapis.com".parse().unwrap();
        other.headers_mut().insert("host", host);
        let err = session.authenticate(&mut other).await.unwrap_err();
        assert!(err.to_string().contains("'host'"), "{}", err);
        assert!(!other.headers().contains_key("authorization"));
    }

    #[tokio::test]
    async fn valid_credentials_are_used_when_renewal_fails() {
        let renewed = Renewed::default();
        let new =
            |value: u32, left: Duration| async move { Ok((value, Some(SystemTime::now() + left))) };
        let failing = || async { Err(credentials_error("test", "out of order")) };

        // For a while they are good without asking.
        assert_eq!(renewed.get(new(1, EXPIRY_MARGIN * 2)).await.unwrap(), 1);
        assert_eq!(renewed.get(new(2, EXPIRY_MARGIN)).await.unwrap(), 1);

        let renewed = Renewed::default();
        let short = Duration::from_millis(500);
        assert_eq!(renewed.get(new(1, short)).await.unwrap(), 1);
        assert_eq!(renewed.get(failing()).await.unwrap(), 1);
        // The next attempt is not made at once.
        assert_eq!(renewed.get(new(2, short)).await.unwrap(), 1);
        tokio::time::sleep(short).await;
        assert!(renewed.get(failing()).await.is_err());
        assert_eq!(renewed.get(new(3, EXPIRY_MARGIN * 2)).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn no_other_host_is_signed() {
        let keys = [(ACCESS_KEY_ID, "id"), (SECRET_ACCESS_KEY, "secret")];
        let keys = keys.map(|(name, value)| (name.to_string(), value.to_string()));
        let session = SigV4Session {
            inner: Arc::new(NoSession),
            signer: SigV4Signer::builder()
                .region("us-east-1")
                .service("sts")
                .mode(PayloadHashMode::StandardAws)
                .build(),
            credentials: Arc::new(AwsCredentials::new(&BTreeMap::from(keys)).unwrap()),
        };
        session.authenticate(&mut request()).await.unwrap();
        let mut other = request();
        let host = "sts.amazonaws.com".parse().unwrap();
        other.headers_mut().insert("host", host);
        let err = session.authenticate(&mut other).await.unwrap_err();
        assert!(err.to_string().contains("'host'"), "{}", err);
        assert!(!other.headers().contains_key("authorization"));
    }

    #[test]
    fn sign_in_is_for_the_catalog_only() {
        let check = |source: &[(&str, &str)], sent: &[(&str, &str)]| {
            let map = |entries: &[(&str, &str)]| -> BTreeMap<String, String> {
                let entries = entries.iter();
                entries
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect()
            };
            let mut source = map(source);
            source.insert("rest.auth.type".to_string(), "sigv4".to_string());
            let filter = LocationHostFilter::new(&["*".to_string()], false).unwrap();
            let auth = CheckedAuth::new(filter, &source, Arc::default()).unwrap();
            let mut props = source.into_iter().collect::<HashMap<_, _>>();
            props.extend(map(sent));
            auth.check_sign_in(&props["uri"], &props)
        };
        let keys = [(ACCESS_KEY_ID, "id"), (SECRET_ACCESS_KEY, "secret")];
        let uri = ("uri", "https://catalog.example.com/iceberg");
        let iam = (SIGNING_NAME, "iam");

        check(&[uri], &[]).unwrap();
        check(&[uri], &[(SIGNING_NAME, "glue")]).unwrap();
        check(&[uri], &[("prefix", "projects/a%3Ab/c..d")]).unwrap();
        check(&[uri, iam, keys[0], keys[1]], &[]).unwrap();
        for (source, sent) in [
            (vec![uri, iam], vec![]),
            (vec![uri], vec![iam]),
            (vec![uri, ("prefix", "a?Action=x")], vec![]),
            (vec![uri], vec![("prefix", "a/../../b")]),
            (vec![uri], vec![("prefix", ".%2E/b")]),
            (vec![uri], vec![("uri", "https://glue.example.com/iceberg")]),
            (
                vec![("uri", "https://catalog.example.com/?Action=x&y=")],
                vec![],
            ),
        ] {
            assert!(check(&source, &sent).is_err(), "{:?} {:?}", source, sent);
        }
    }

    #[derive(Debug)]
    struct NoSession;

    #[async_trait]
    impl AuthSession for NoSession {
        async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
            Ok(())
        }
    }
}
