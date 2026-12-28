//! How a source connects to its Hive Metastore and signs in there.

use crate::iceberg::kerberos::{Identity, KerberosMechanism};
use crate::CubeError;
use hive_metastore::sasl::{PlainMechanism, SaslConfig};
use hive_metastore::transport::{ClientIdentity, Framing, TlsConfig};
use hive_metastore::{Client, Endpoint};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const URI: &str = "uri";
const TRANSPORT: &str = "thrift_transport";
/// All options that start with it are for the metastore. The names are those of Trino.
const PREFIX: &str = "hive.metastore.";
const AUTHENTICATION: &str = "hive.metastore.authentication.type";
const USER_NAME: &str = "hive.metastore.username";
const PASSWORD: &str = "hive.metastore.password";
const SERVICE_PRINCIPAL: &str = "hive.metastore.service.principal";
const CLIENT_PRINCIPAL: &str = "hive.metastore.client.principal";
const CLIENT_KEYTAB: &str = "hive.metastore.client.keytab";
const TLS_ENABLED: &str = "hive.metastore.thrift.client.ssl.enabled";
const TLS_TRUSTED: &str = "hive.metastore.thrift.client.ssl.trust-certificate";
const TLS_KEY: &str = "hive.metastore.thrift.client.ssl.key";
const OPTIONS: &[&str] = &[
    AUTHENTICATION,
    USER_NAME,
    PASSWORD,
    SERVICE_PRINCIPAL,
    CLIENT_PRINCIPAL,
    CLIENT_KEYTAB,
    TLS_ENABLED,
    TLS_TRUSTED,
    TLS_KEY,
];

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

type Options = BTreeMap<String, String>;

pub struct Connection {
    pub client: Client,
    /// Who takes locks and owns new tables.
    pub user: String,
}

/// Whether an option is for the metastore. Clients of storage have no use for it.
pub fn is_metastore_option(name: &str) -> bool {
    name.starts_with(PREFIX) || [URI, TRANSPORT].contains(&name)
}

/// Hosts and ports from `thrift://host:9083,thrift://host2`.
pub fn metastore_addresses(options: &Options) -> Result<Vec<String>, CubeError> {
    let uri = options.get(URI).map_or("", |uri| uri);
    uri.split(',')
        .map(|uri| match uri.trim().parse::<Endpoint>() {
            Ok(endpoint) if uri.trim().starts_with("thrift://") => Ok(endpoint.authority()),
            _ => Err(CubeError::user(
                "uri of an iceberg source of type 'hive' has to be the address of a metastore, such as 'thrift://host:9083', or a list of them with commas"
                    .to_string(),
            )),
        })
        .collect()
}

/// Checks all options. Connects with the first request only.
pub fn connect(options: &Options) -> Result<Connection, CubeError> {
    let unknown = options
        .keys()
        .find(|name| name.starts_with(PREFIX) && !OPTIONS.contains(&name.as_str()));
    if let Some(name) = unknown {
        return Err(CubeError::user(format!(
            "Unknown option '{}' of an iceberg source of type 'hive'",
            name
        )));
    }
    let framing = match options.get(TRANSPORT).map(|t| t.as_str()) {
        None | Some("buffered") => Framing::Buffered,
        Some("framed") => Framing::Framed,
        Some(x) => return Err(unsupported(TRANSPORT, x, "'buffered' or 'framed'")),
    };
    let addresses = metastore_addresses(options)?;
    let mut client = Client::builder()
        .uris(addresses.iter().map(|a| format!("thrift://{}", a)))
        .framing(framing)
        .connect_timeout(CONNECT_TIMEOUT)
        .attempt_timeout(REQUEST_TIMEOUT)
        .request_timeout(REQUEST_TIMEOUT);

    let tls = tls(options)?;
    let has_tls = tls.is_some();
    if let Some(tls) = tls {
        client = client.tls(tls);
    }

    let mut user = options.get(USER_NAME).cloned();
    match authentication(options)? {
        Authentication::None => {
            if let Some(user) = &user {
                client = client.ugi(user, Vec::<String>::new());
            }
        }
        Authentication::Plain => {
            let password = required(options, PASSWORD, "PLAIN")?;
            if !has_tls {
                return Err(CubeError::user(format!(
                    "'{}' needs '{}' = 'true', because anyone on the network could read the password without TLS",
                    PASSWORD, TLS_ENABLED
                )));
            }
            let user = required(options, USER_NAME, "PLAIN")?;
            client = client.sasl(SaslConfig::new(PlainMechanism::new(user, password)));
        }
        Authentication::Kerberos => {
            let service = required(options, SERVICE_PRINCIPAL, "KERBEROS")?;
            let option = |name| options.get(name).map(|value: &String| value.as_str());
            let principal = option(CLIENT_PRINCIPAL);
            let identity = Identity::new(principal, option(CLIENT_KEYTAB)).map_err(|e| {
                CubeError::user(format!(
                    "Invalid '{}' or '{}': {}",
                    CLIENT_PRINCIPAL, CLIENT_KEYTAB, e
                ))
            })?;
            // The metastore knows users by the first part of their principal.
            let name = principal.and_then(|p| p.split(['/', '@']).next());
            user = user.or(name.map(str::to_string));
            let mechanism = KerberosMechanism::new(Arc::new(identity), service);
            client = client.sasl(SaslConfig::new(mechanism));
        }
    }
    let client = client
        .build()
        .map_err(|e| CubeError::user(format!("Invalid options for a Hive Metastore: {}", e)))?;
    Ok(Connection {
        client,
        user: user.unwrap_or_else(|| "cubestore".to_string()),
    })
}

enum Authentication {
    None,
    Plain,
    Kerberos,
}

fn authentication(options: &Options) -> Result<Authentication, CubeError> {
    let kind = options.get(AUTHENTICATION).map_or("NONE", |kind| kind);
    let (authentication, own): (_, &[&str]) = match kind.to_ascii_uppercase().as_str() {
        "NONE" => (Authentication::None, &[]),
        "PLAIN" => (Authentication::Plain, &[PASSWORD]),
        "KERBEROS" => (
            Authentication::Kerberos,
            &[SERVICE_PRINCIPAL, CLIENT_PRINCIPAL, CLIENT_KEYTAB],
        ),
        _ => {
            return Err(unsupported(
                AUTHENTICATION,
                kind,
                "'NONE', 'PLAIN' or 'KERBEROS'",
            ))
        }
    };
    // Otherwise the source would connect without the credentials that it was given.
    let of_others = [PASSWORD, SERVICE_PRINCIPAL, CLIENT_PRINCIPAL, CLIENT_KEYTAB]
        .into_iter()
        .find(|name| options.contains_key(*name) && !own.contains(name));
    match of_others {
        Some(name) => Err(CubeError::user(format!(
            "'{}' has no use with '{}' = '{}'",
            name, AUTHENTICATION, kind
        ))),
        None => Ok(authentication),
    }
}

fn unsupported(name: &str, value: &str, expected: &str) -> CubeError {
    CubeError::user(format!(
        "Unsupported {} '{}', expected {}",
        name, value, expected
    ))
}

fn required<'a>(options: &'a Options, name: &str, kind: &str) -> Result<&'a str, CubeError> {
    let value = options.get(name).filter(|value| !value.is_empty());
    value.map(|value| value.as_str()).ok_or_else(|| {
        CubeError::user(format!(
            "'{}' is required with '{}' = '{}'",
            name, AUTHENTICATION, kind
        ))
    })
}

fn tls(options: &Options) -> Result<Option<TlsConfig>, CubeError> {
    let is_enabled = match options.get(TLS_ENABLED).map(|v| v.to_ascii_lowercase()) {
        None => false,
        Some(value) => match value.as_str() {
            "true" => true,
            "false" => false,
            x => return Err(unsupported(TLS_ENABLED, x, "'true' or 'false'")),
        },
    };
    if !is_enabled {
        let unused = [TLS_TRUSTED, TLS_KEY].into_iter();
        return match unused.into_iter().find(|name| options.contains_key(*name)) {
            Some(name) => Err(CubeError::user(format!(
                "'{}' needs '{}' = 'true'",
                name, TLS_ENABLED
            ))),
            None => Ok(None),
        };
    }
    let mut tls =
        TlsConfig::new().with_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()));
    tls = match options.get(TLS_TRUSTED) {
        Some(pem) => tls.with_root_certificates(certificates(TLS_TRUSTED, pem)?),
        None => {
            let known = rustls_native_certs::load_native_certs();
            if known.certs.is_empty() {
                return Err(CubeError::user(format!(
                    "The node has no trusted certificates. Set '{}'.",
                    TLS_TRUSTED
                )));
            }
            tls.with_root_certificates(known.certs)
        }
    };
    if let Some(pem) = options.get(TLS_KEY) {
        let key = PrivateKeyDer::from_pem_slice(pem.as_bytes())
            .map_err(|_| invalid_pem(TLS_KEY, "a private key and the certificate for it"))?;
        let chain = certificates(TLS_KEY, pem)?;
        tls = tls.with_client_identity(ClientIdentity::new(chain, key));
    }
    Ok(Some(tls))
}

fn certificates(name: &str, pem: &str) -> Result<Vec<CertificateDer<'static>>, CubeError> {
    let certificates = CertificateDer::pem_slice_iter(pem.as_bytes());
    match certificates.collect::<Result<Vec<_>, _>>() {
        Ok(certificates) if !certificates.is_empty() => Ok(certificates),
        _ => Err(invalid_pem(name, "certificates")),
    }
}

/// Doesn't repeat the value, which can be a private key.
fn invalid_pem(name: &str, what: &str) -> CubeError {
    CubeError::user(format!(
        "'{}' has to be the text of a PEM file with {}, not its path",
        name, what
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const KERBEROS: (&str, &str) = (AUTHENTICATION, "KERBEROS");
    const PLAIN: (&str, &str) = (AUTHENTICATION, "PLAIN");
    const SERVICE: (&str, &str) = (SERVICE_PRINCIPAL, "hive/_HOST@R");
    const PRINCIPAL: (&str, &str) = (CLIENT_PRINCIPAL, "cube/node@R");
    const KEYTAB: (&str, &str) = (CLIENT_KEYTAB, "BQIAAAA=");
    const TLS: (&str, &str) = (TLS_ENABLED, "true");
    const USER: (&str, &str) = (USER_NAME, "alice");

    fn open(options: &[(&str, &str)]) -> Result<Connection, CubeError> {
        let uri = [(URI, "thrift://hive.example.com")];
        let options = uri.iter().chain(options);
        connect(
            &options
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[tokio::test]
    async fn users() {
        for (options, user) in [
            (&[][..], "cubestore"),
            (&[USER], "alice"),
            (&[KERBEROS, SERVICE], "cubestore"),
            (&[KERBEROS, SERVICE, PRINCIPAL, KEYTAB], "cube"),
            (&[KERBEROS, SERVICE, PRINCIPAL, KEYTAB, USER], "alice"),
        ] {
            assert_eq!(open(options).unwrap().user, user);
        }
    }

    #[tokio::test]
    async fn options_that_do_not_fit() {
        for (options, error) in [
            (&[(AUTHENTICATION, "LDAP")][..], "expected 'NONE', 'PLAIN'"),
            (&[KERBEROS], "service.principal' is required"),
            (&[KERBEROS, SERVICE, PRINCIPAL], "have to be set together"),
            (
                &[KERBEROS, SERVICE, PRINCIPAL, (CLIENT_KEYTAB, "/a.keytab")],
                "encoded as base64",
            ),
            (&[PRINCIPAL, KEYTAB], "has no use with"),
            (&[PLAIN, USER], "password' is required"),
            (
                &[PLAIN, USER, (PASSWORD, "secret")],
                "could read the password",
            ),
            (&[USER, (PASSWORD, "secret")], "has no use with"),
            (&[(TLS_TRUSTED, "pem")], "needs"),
            (&[TLS, (TLS_TRUSTED, "/ca.pem")], "not its path"),
            (&[(TLS_ENABLED, "yes")], "expected 'true' or 'false'"),
            (&[("hive.metastore.client.keytap", "x")], "Unknown option"),
            (
                &[KERBEROS, SERVICE, (TRANSPORT, "framed")],
                "Invalid options",
            ),
        ] {
            let message = open(options).err().expect(error).message;
            assert!(message.contains(error), "{}: {}", error, message);
            assert!(!message.contains("secret"), "{}", message);
        }
    }
}
