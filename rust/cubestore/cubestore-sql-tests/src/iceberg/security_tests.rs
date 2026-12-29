//! Tests of Hive Metastores that need TLS or a password, and of tables in HDFS.

use super::hive_server::HiveServer;
use super::hive_table_tests::PARQUET;
use super::tests::{query, query_error, TestResult};
use crate::rows::rows;
use crate::SqlClient;
use cubestore::table::TableValue;
use pretty_assertions::assert_eq;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use std::sync::Arc;
use tokio::io::{copy_bidirectional, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{crypto::ring, RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

/// Signs the certificates of a test.
struct Authority {
    issuer: Issuer<'static, KeyPair>,
    certificate: rcgen::Certificate,
}

impl Authority {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let certificate = params.self_signed(&key).unwrap();
        Self {
            issuer: Issuer::new(params, key),
            certificate,
        }
    }

    fn sign(&self, host: &str) -> (rcgen::Certificate, KeyPair) {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new([host.to_string()]).unwrap();
        (params.signed_by(&key, &self.issuer).unwrap(), key)
    }

    /// Settings of a server with a certificate for `host`.
    fn server(&self, host: &str, needs_client_certificate: bool) -> TlsAcceptor {
        let provider = Arc::new(ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider.clone());
        let config = config.with_safe_default_protocol_versions().unwrap();
        let config = if needs_client_certificate {
            let mut roots = RootCertStore::empty();
            roots.add(self.certificate.der().clone()).unwrap();
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build();
            config.with_client_cert_verifier(verifier.unwrap())
        } else {
            config.with_no_client_auth()
        };
        let (certificate, key) = self.sign(host);
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
        let config = config.with_single_cert(vec![certificate.der().clone()], key);
        TlsAcceptor::from(Arc::new(config.unwrap()))
    }
}

/// Puts TLS in front of a metastore, and asks for a user and a password if there are `login`s.
async fn protect(
    uri: &str,
    tls: TlsAcceptor,
    login: Option<(&'static str, &'static str)>,
) -> String {
    let metastore = uri.trim_start_matches("thrift://").to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (tls, metastore) = (tls.clone(), metastore.clone());
            // Ends with an error when the client disconnects.
            tokio::spawn(async move {
                let mut client = tls.accept(client).await?;
                let mut server = TcpStream::connect(metastore).await?;
                match login {
                    None => copy_bidirectional(&mut client, &mut server)
                        .await
                        .map(|_| ()),
                    Some(login) => serve_with_password(client, server, login).await,
                }
            });
        }
    });
    format!("thrift://localhost:{}", port)
}

/// The messages of Thrift for SASL: before the sign-in is done, they start with their kind.
async fn serve_with_password(
    client: impl AsyncRead + AsyncWrite,
    server: TcpStream,
    (user, password): (&str, &str),
) -> std::io::Result<()> {
    const START: u8 = 1;
    const BAD: u8 = 3;
    const COMPLETE: u8 = 5;
    let (mut from_client, mut to_client) = tokio::io::split(client);
    let (mut from_server, mut to_server) = server.into_split();
    let kind = from_client.read_u8().await?;
    let mechanism = read_frame(&mut from_client).await?;
    assert_eq!((kind, mechanism.as_slice()), (START, &b"PLAIN"[..]));
    from_client.read_u8().await?;
    let given = read_frame(&mut from_client).await?;
    let is_right = given == format!("\0{}\0{}", user, password).as_bytes();
    to_client
        .write_u8(if is_right { COMPLETE } else { BAD })
        .await?;
    let answer = if is_right { "" } else { "Wrong password" };
    write_frame(&mut to_client, answer.as_bytes()).await?;
    if !is_right {
        return Ok(());
    }
    let requests = async {
        loop {
            let frame = read_frame(&mut from_client).await?;
            to_server.write_all(&frame).await?;
        }
    };
    let answers = async {
        let mut bytes = vec![0; 1 << 16];
        loop {
            match from_server.read(&mut bytes).await? {
                0 => return Ok(()),
                n => write_frame(&mut to_client, &bytes[..n]).await?,
            }
        }
    };
    tokio::select! {
        result = requests => result,
        result = answers => result,
    }
}

async fn read_frame(input: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    let mut frame = vec![0; input.read_u32().await? as usize];
    input.read_exact(&mut frame).await?;
    Ok(frame)
}

async fn write_frame(output: &mut (impl AsyncWrite + Unpin), frame: &[u8]) -> std::io::Result<()> {
    output.write_u32(frame.len() as u32).await?;
    output.write_all(frame).await?;
    output.flush().await
}

pub async fn iceberg_hive_security(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    let (server, uri) = HiveServer::start(4).await;
    let authority = Authority::new();
    let trusted = authority.certificate.pem();
    let source = |uri: &str, options: &[(&str, &str)]| {
        let mut sql = format!(
            "CREATE SOURCE OR UPDATE safe AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 'file://{}', \"hive.metastore.thrift.client.ssl.enabled\" = 'true'",
            uri,
            warehouse.path().display()
        );
        for (name, value) in options {
            sql += &format!(", \"hive.metastore.{}\" = '{}'", name, value);
        }
        sql + ")"
    };
    let trust = ("thrift.client.ssl.trust-certificate", trusted.as_str());
    let schemas =
        "SELECT schema_name FROM safe.information_schema.schemata WHERE schema_name = 'db'";

    let tls = protect(&uri, authority.server("localhost", false), None).await;
    service.exec_query(&source(&tls, &[trust])).await?;
    service.exec_query("CREATE SCHEMA safe.db").await?;
    query(service, "CREATE TABLE safe.db.t AS SELECT 1 AS id").await;
    query(service, "INSERT INTO safe.db.t VALUES (2)").await;
    let sum = "SELECT sum(id) FROM safe.db.t";
    assert_eq!(query(service, sum).await, rows(&[3]));
    assert_eq!(server.held_locks(), 0);

    // Only the metastore with a certificate that the source trusts for this host is used.
    let other = Authority::new().certificate.pem();
    let other = ("thrift.client.ssl.trust-certificate", other.as_str());
    let elsewhere = protect(&uri, authority.server("example.com", false), None).await;
    for (uri, trust) in [(&tls, other), (&elsewhere, trust)] {
        service.exec_query(&source(uri, &[trust])).await?;
        let message = query_error(service, schemas).await;
        assert!(message.contains("certificate"), "{}", message);
    }

    // The metastore can ask for a certificate too.
    let mutual = protect(&uri, authority.server("localhost", true), None).await;
    service.exec_query(&source(&mutual, &[trust])).await?;
    query_error(service, schemas).await;
    let (certificate, key) = authority.sign("cubestore");
    let key = key.serialize_pem() + &certificate.pem();
    let key = ("thrift.client.ssl.key", key.as_str());
    service.exec_query(&source(&mutual, &[trust, key])).await?;
    assert_eq!(query(service, schemas).await, rows(&["db"]));

    let login = Some(("etl", "right"));
    let plain = protect(&uri, authority.server("localhost", false), login).await;
    let options = |password| {
        [
            trust,
            ("authentication.type", "PLAIN"),
            ("username", "etl"),
            ("password", password),
        ]
    };
    let wrong = source(&plain, &options("not-this-one"));
    service.exec_query(&wrong).await?;
    let message = query_error(service, schemas).await;
    assert!(message.contains("Wrong password"), "{}", message);
    assert!(!message.contains("not-this-one"), "{}", message);
    service
        .exec_query(&source(&plain, &options("right")))
        .await?;
    query(service, "INSERT INTO safe.db.t VALUES (3)").await;
    assert_eq!(query(service, sum).await, rows(&[6]));
    query(service, "CREATE TABLE safe.db.owned (id bigint)").await;
    assert_eq!(server.owner("db", "owned"), "etl");
    Ok(())
}

/// Runs with the sources in the file `CUBESTORE_TEST_HDFS_SOURCES`, which has the options of one
/// source, as after `VALUES`, in each paragraph. Their catalogs have to be empty.
pub async fn iceberg_hdfs(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let Ok(sources) = std::env::var("CUBESTORE_TEST_HDFS_SOURCES") else {
        return Ok(());
    };
    for (i, options) in std::fs::read_to_string(sources)?.split("\n\n").enumerate() {
        let name = format!("lake{}", i);
        println!("Tables in HDFS with source {}", i);
        let source = format!(
            "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES ({})",
            name, options
        );
        service.exec_query(&source).await?;
        hdfs_works(service, &format!("{}.db", name)).await?;
        // The metastore of the test has no sign-in.
        if !options.contains("hive.metastore.") {
            hive_tables_in_hdfs(service, &format!("{}.raw", name), options).await?;
        }
    }
    Ok(())
}

async fn hdfs_works(service: &dyn SqlClient, schema: &str) -> TestResult {
    service
        .exec_query(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let table = &format!("{schema}.cities");
    let create = format!(
        "CREATE TABLE {table} (id bigint, city text, at timestamp) PARTITION BY (city, day(at))"
    );
    service.exec_query(&create).await?;
    // The names of directories have these values.
    let cities = [
        "Oslo", "a/b", "a b", "a:b", "100%", "a%2Fb", "Zürich", "?#&=",
    ];
    for (id, city) in cities.iter().enumerate() {
        let day = id + 1;
        let insert =
            format!("INSERT INTO {table} VALUES ({id}, '{city}', '2026-01-0{day}T01:02:03')");
        query(service, &insert).await;
    }
    let names = query(service, &format!("SELECT city FROM {table} ORDER BY id")).await;
    assert_eq!(names, rows(&cities));
    let one = format!("SELECT id FROM {table} WHERE city = 'a/b'");
    assert_eq!(query(service, &one).await, rows(&[1]));

    let update = format!("UPDATE {table} SET id = id + 100 WHERE id < 2");
    assert_eq!(query(service, &update).await, rows(&[2]));
    let delete = format!("DELETE FROM {table} WHERE city = '100%'");
    assert_eq!(query(service, &delete).await, rows(&[1]));
    let sum = format!("SELECT count(*), sum(id) FROM {table}");
    let expected = rows(&[(7, 224)]);
    assert_eq!(query(service, &sum).await, expected);

    // More than fits in one block or packet.
    let big = &format!("{schema}.big");
    let digits = "(VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) AS";
    let create = format!(
        "CREATE TABLE {big} AS SELECT a.n + 10 * b.n + 100 * c.n + 1000 * d.n + 10000 * e.n AS id, md5(CAST(a.n + 10 * b.n + 100 * c.n + 1000 * d.n + 10000 * e.n AS text)) AS hash FROM {digits} a (n), {digits} b (n), {digits} c (n), {digits} d (n), {digits} e (n)"
    );
    service.exec_query(&create).await?;
    let check = format!("SELECT count(*), sum(id) FROM {big} WHERE hash = md5(CAST(id AS text))");
    let all = rows(&[(100_000_i64, 4_999_950_000_i64)]);
    assert_eq!(query(service, &check).await, all);

    for call in [
        "optimize",
        "expire_snapshots(retention_threshold => '0s')",
        "remove_orphan_files(retention_threshold => '0s')",
    ] {
        let sql = format!("ALTER TABLE {table} EXECUTE {call}");
        println!("{}: {:?}", call, query(service, &sql).await);
        assert_eq!(query(service, &sum).await, expected);
    }
    // All is gone that was replaced, so there is nothing left to find.
    let orphans =
        format!("ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '0s')");
    for metric in query(service, &orphans).await {
        println!("{:?}", metric);
        if matches!(&metric[0], TableValue::String(name) if name.starts_with("deleted")) {
            assert_eq!(metric[1], TableValue::Int(0));
        }
    }
    for table in [table, big] {
        let drop = format!("DROP TABLE {table} PURGE");
        service.exec_query(&drop).await?;
    }
    service.exec_query(&format!("DROP SCHEMA {schema}")).await?;
    Ok(())
}

/// Reads the files of Iceberg tables as those of Hive tables.
async fn hive_tables_in_hdfs(service: &dyn SqlClient, schema: &str, options: &str) -> TestResult {
    let (server, uri) = HiveServer::start(3).await;
    let options = match options.split_once("uri = '") {
        Some((before, after)) => {
            let after = after.split_once('\'').unwrap().1;
            format!("{before}uri = '{uri}'{after}")
        }
        None => options.replace(
            "type = 'cubestore'",
            &format!("type = 'hive', uri = '{uri}'"),
        ),
    };
    for (name, more) in [
        ("flat", ""),
        ("deep", ", \"hive.recursive-directories\" = 'true'"),
    ] {
        let source =
            format!("CREATE SOURCE OR UPDATE {name} AS 'iceberg' VALUES ({options}{more})");
        service.exec_query(&source).await?;
    }
    service.exec_query("CREATE SCHEMA flat.raw").await?;
    service
        .exec_query(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let columns = [("id", "bigint"), ("city", "string")];
    let values = "VALUES (1, 'Oslo'), (2, 'Rome')";
    for (table, partitions) in [("plain", ""), ("parts", "PARTITION BY (city)")] {
        let name = format!("{schema}.{table}");
        let create = format!("CREATE TABLE {name} (id bigint, city text) {partitions}");
        service.exec_query(&create).await?;
        query(service, &format!("INSERT INTO {name} {values}")).await;
        let files = format!("SELECT file_path FROM {schema}.\"{table}$files\"");
        let files = query(service, &files).await;
        let TableValue::String(file) = &files[0][0] else {
            panic!("Expected a path, got {:?}", files);
        };
        let directory = &file[..file.find("/data/").unwrap() + "/data".len()];
        server.add_file_table(&format!("raw.{table}"), &columns, &[], PARQUET, directory);
    }
    let sum = |source: &str, table: &str| format!("SELECT sum(id) FROM {source}.raw.{table}");
    assert_eq!(query(service, &sum("flat", "plain")).await, rows(&[3]));
    // Each file is in a directory of its own.
    let count = "SELECT count(*) FROM flat.raw.parts";
    assert_eq!(query(service, count).await, rows(&[0]));
    assert_eq!(query(service, &sum("deep", "parts")).await, rows(&[3]));
    let insert = format!("INSERT INTO {schema}.plain VALUES (4, 'Bern')");
    query(service, &insert).await;
    assert_eq!(query(service, &sum("flat", "plain")).await, rows(&[7]));

    for table in ["plain", "parts"] {
        let drop = format!("DROP TABLE {schema}.{table} PURGE");
        service.exec_query(&drop).await?;
    }
    let count = "SELECT count(*) FROM flat.raw.plain";
    assert_eq!(query(service, count).await, rows(&[0]));
    service.exec_query(&format!("DROP SCHEMA {schema}")).await?;
    Ok(())
}
