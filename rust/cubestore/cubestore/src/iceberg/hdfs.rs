//! Files of tables in HDFS.

use crate::iceberg::kerberos::Identity;
use crate::iceberg::maintenance::listing::ListedFile;
use crate::iceberg::storage::IcebergStorageFactory;
use crate::CubeError;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use hdfs_native::client::FileStatus;
use hdfs_native::file::{FileReader, FileWriter};
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use iceberg::io::{FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};
use iceberg::{Error, ErrorKind, Result};
use parking_lot::Mutex;
use rand::Rng;
use serde_derive::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio::sync::OnceCell;
use tokio_util::task::AbortOnDropHandle;

/// Without Kerberos, the user to be. With it, the user to act for.
const USER_NAME: &str = "hdfs.username";
const CLIENT_PRINCIPAL: &str = "hdfs.client.principal";
const CLIENT_KEYTAB: &str = "hdfs.client.keytab";
const OPTIONS: &[&str] = &[USER_NAME, CLIENT_PRINCIPAL, CLIENT_KEYTAB];
/// Settings of Hadoop, which the client takes as they are.
const HADOOP_PREFIXES: &[&str] = &["dfs.", "hadoop.security.", "hadoop.rpc."];
const HADOOP_AUTHENTICATION: &str = "hadoop.security.authentication";
const NAMENODES: &str = "dfs.ha.namenodes.";
const NAMENODE_ADDRESS: &str = "dfs.namenode.rpc-address";
const KEY_PROVIDER: &str = "hadoop.security.key.provider.path";

/// How many copies less than usual a file is started with, each time that this fails. The server can
/// place it on nodes that are down, and a small cluster can have too few others.
const FEWER_COPIES: &[u32] = &[0, 1, 1, 1, 2, 2, 2, 2, 2];
/// After this time it isn't started again.
const MAX_STARTING: Duration = Duration::from_secs(120);
/// Files up to this size are kept in memory, to be started again. It's more than the client has on the
/// way to a DataNode (200 packets of 64 KB), so it finds out in time that it can't reach one.
const MAX_KEPT: usize = 16 << 20;

const MAX_IDLE: Duration = Duration::from_secs(600);

type Options = BTreeMap<String, String>;

pub fn is_hdfs(path: &str) -> bool {
    path.starts_with("hdfs://")
}

/// Whether a property says how HDFS is opened.
pub fn is_option(name: &str) -> bool {
    let prefixes = HADOOP_PREFIXES.iter().chain(&["hdfs."]);
    { prefixes }.any(|prefix| name.starts_with(prefix))
}

/// Refuses options of a new source that can't work.
pub fn check_options(options: &Options) -> std::result::Result<(), CubeError> {
    let unknown = options
        .keys()
        .find(|name| name.starts_with("hdfs.") && !OPTIONS.contains(&name.as_str()));
    if let Some(name) = unknown {
        return Err(CubeError::user(format!("Unknown option '{}'", name)));
    }
    identity(options).map(|_| ())
}

fn identity(options: &Options) -> std::result::Result<Identity, CubeError> {
    let option = |name| options.get(name).map(|value: &String| value.as_str());
    Identity::new(option(CLIENT_PRINCIPAL), option(CLIENT_KEYTAB)).map_err(|e| {
        CubeError::user(format!(
            "Invalid '{}' or '{}': {}",
            CLIENT_PRINCIPAL, CLIENT_KEYTAB, e
        ))
    })
}

/// Whether it's a host with or without a port, and nothing that parsers of URLs understand in
/// different ways. The filter of hosts and the client have to see the same host.
fn is_address(address: &str) -> bool {
    let has_only = |text: &str, others: &[char]| {
        let mut chars = text.chars();
        !text.is_empty() && chars.all(|c| c.is_ascii_alphanumeric() || others.contains(&c))
    };
    let is_port = |port: &str| port.parse::<u16>().is_ok() && has_only(port, &[]);
    if let Some(rest) = address.strip_prefix('[') {
        return rest.split_once(']').is_some_and(|(ip, port)| {
            ip.parse::<std::net::Ipv6Addr>().is_ok()
                && (port.is_empty() || port.strip_prefix(':').is_some_and(is_port))
        });
    }
    let (host, port) = match address.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (address, None),
    };
    has_only(host, &['.', '-', '_']) && port.is_none_or(is_port)
}

/// The servers that the client connects to because of a property, as URLs for the filter of hosts.
/// `None` for other properties.
pub fn servers(name: &str, value: &str) -> Option<std::result::Result<Vec<String>, CubeError>> {
    let addresses = if name.starts_with(NAMENODE_ADDRESS) {
        Some(vec![value.to_string()])
    } else if name == KEY_PROVIDER {
        key_servers(value)
    } else {
        // Others are not addresses, whatever their names end with.
        return is_option(name).then(|| Ok(Vec::new()));
    };
    let addresses = addresses.filter(|all| all.iter().all(|address| is_address(address)));
    let urls = addresses.map(|all| all.iter().map(|a| format!("http://{}", a)).collect());
    Some(urls.ok_or_else(|| CubeError::user(format!("Invalid address in '{}': {}", name, value))))
}

/// Hosts and ports from `kms://https@host1;host2:9600/kms`.
fn key_servers(url: &str) -> Option<Vec<String>> {
    let (_, address) = url.strip_prefix("kms://")?.split_once('@')?;
    let address = address.split('/').next()?;
    let (hosts, port) = match address.split_once(':') {
        Some((hosts, port)) => (hosts, format!(":{}", port)),
        None => (address, String::new()),
    };
    let hosts = hosts.split(';');
    Some(hosts.map(|host| format!("{}{}", host, port)).collect())
}

/// The server or the name of the cluster, and the path there. Hadoop doesn't decode paths, so they
/// are not read as URLs.
fn parts(path: &str) -> Result<(&str, String)> {
    let rest = path.strip_prefix("hdfs://").unwrap_or_default();
    let (authority, file) = rest.split_once('/').unwrap_or((rest, ""));
    // The server refuses these. Hadoop's own client leaves them out too.
    let file = file.split('/').filter(|part| !part.is_empty());
    let file = file.fold(String::new(), |path, part| format!("{}/{}", path, part));
    if file.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("'{}' has no path in HDFS", path),
        ));
    }
    if !authority.is_empty() && !is_address(authority) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("'{}' doesn't have a valid host", path),
        ));
    }
    Ok((authority, file))
}

/// Whether the options have the addresses of all servers of a cluster. If they don't, the client
/// can take its name for that of a server. It always does that if there is a port or an IPv6 address.
fn has_servers(options: &Options, cluster: &str) -> bool {
    if cluster.contains(':') {
        return false;
    }
    let servers = options.get(&format!("{}{}", NAMENODES, cluster));
    servers.is_some_and(|servers| {
        servers.split(',').all(|server| {
            let address = format!("{}.{}.{}", NAMENODE_ADDRESS, cluster, server);
            options.contains_key(&address)
        })
    })
}

fn hdfs_error(error: HdfsError) -> Error {
    let message = error.to_string();
    let needs_kerberos = matches!(error, HdfsError::NoSASLMechanism)
        || message.contains("SIMPLE authentication is not enabled");
    let hint = match needs_kerberos {
        true => ". The cluster needs Kerberos, see hdfs.client.principal and hdfs.client.keytab",
        false => "",
    };
    Error::new(ErrorKind::Unexpected, format!("HDFS: {}{}", message, hint))
}

/// How many copies to start a file with after `failures`, or `None` to give up.
fn next_copies(failures: usize, elapsed: Duration, usual: u32) -> Option<u32> {
    let fewer = FEWER_COPIES.get(failures.checked_sub(1)?)?;
    (elapsed < MAX_STARTING).then(|| usual.saturating_sub(*fewer).max(1))
}

/// How long to wait before the file is started again. At first it isn't, because a new file can get
/// other nodes. Later, a node may be back.
fn delay(failures: usize) -> Duration {
    let Some(doublings) = failures.checked_sub(3) else {
        return Duration::ZERO;
    };
    let longest = Duration::from_millis(200 << doublings.min(5));
    longest.mul_f64(rand::thread_rng().gen_range(0.5..1.0))
}

/// What to put before the paths of listed files, so that they start like `location`, as in the
/// metadata of the table. `directory` is the path of `location` in the cluster. `None` if they are
/// not written alike.
fn listed_root(location: &str, directory: &str) -> Option<String> {
    let root = location.trim_end_matches('/').strip_suffix(directory)?;
    Some(root.to_string())
}

/// Connections are kept between queries, whose threads can end before that. So all work with them
/// is done on these threads.
static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("iceberg-hdfs")
        .enable_all()
        .build()
        .expect("Unable to start the threads for HDFS")
});

/// Stops the work if nobody waits for it any more.
async fn run<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    joined(AbortOnDropHandle::new(RUNTIME.spawn(work)).await)
}

fn joined<T>(result: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    result.unwrap_or_else(|e| {
        Err(Error::new(ErrorKind::Unexpected, "HDFS: the client has failed").with_source(e))
    })
}

struct Cluster {
    client: Client,
    /// Has the keytab file, which the client reads again when its ticket expires.
    _identity: Identity,
}

/// Settings that differ from those of Hadoop, unless the node has a Hadoop configuration.
fn add_defaults(options: &mut Options, has_kerberos: bool) {
    // A query fails after about half a minute if the servers refuse connections, and after two if
    // they don't answer. With the settings of Hadoop, it takes several times as long.
    let servers = options
        .iter()
        .filter(|(name, _)| name.starts_with(NAMENODES))
        .map(|(_, servers)| servers.split(',').count());
    let servers = servers.max().unwrap_or(1);
    let mut add = |name: &str, value: String| {
        options.entry(name.to_string()).or_insert(value);
    };
    add(
        "dfs.client.failover.max.attempts",
        (servers * 7).to_string(),
    );
    add("dfs.client.failover.sleep.max.millis", "5000".to_string());
    add("ipc.client.connect.timeout", "10000".to_string());
    // If a DataNode is down and there is no other to replace it, a file gets fewer copies at first. The
    // client of Hadoop allows that for new blocks without this setting, but ours doesn't.
    let best_effort = "dfs.client.block.write.replace-datanode-on-failure.best-effort";
    add(best_effort, "true".to_string());
    if has_kerberos {
        // The first one that the server has too. Hadoop takes only the last by default, which many
        // clusters refuse.
        let all = "privacy,integrity,authentication";
        add("hadoop.rpc.protection", all.to_string());
        add("dfs.data.transfer.protection", all.to_string());
    }
}

type Key = (String, Options);

struct Opened {
    cluster: Arc<OnceCell<Arc<Cluster>>>,
    used_at: Instant,
}

/// Clients share nothing with each other, neither connections nor what they know of the cluster.
static OPENED: LazyLock<Mutex<HashMap<Key, Opened>>> = LazyLock::new(Mutex::default);

async fn cluster(authority: &str, options: &Options) -> Result<Arc<Cluster>> {
    let key = (authority.to_string(), options.clone());
    let cluster = {
        let mut all = OPENED.lock();
        all.retain(|_, opened| opened.used_at.elapsed() < MAX_IDLE);
        let opened = all.entry(key.clone()).or_insert_with(|| Opened {
            cluster: Arc::default(),
            used_at: Instant::now(),
        });
        opened.used_at = Instant::now();
        opened.cluster.clone()
    };
    let cluster = cluster.get_or_try_init(|| async {
        // Reads files and may connect to the Kerberos server.
        let opened = RUNTIME.spawn_blocking(move || open(&key.0, key.1));
        joined(opened.await).map(Arc::new)
    });
    cluster.await.cloned()
}

fn open(authority: &str, mut options: Options) -> Result<Cluster> {
    let invalid = |e: CubeError| Error::new(ErrorKind::DataInvalid, e.message);
    let identity = identity(&options).map_err(invalid)?;
    let mut client = ClientBuilder::new()
        .with_url(format!("hdfs://{}", authority))
        .with_io_runtime(RUNTIME.handle().clone());
    if let Some(user) = options.remove(USER_NAME) {
        client = client.with_user(user);
    }
    if let (Some(principal), Some(keytab), Some(cache)) = (
        identity.principal(),
        identity.keytab(),
        identity.ticket_cache(),
    ) {
        client = client
            .with_kerberos_principal(principal)
            .with_kerberos_keytab(keytab)
            .with_kerberos_cache(cache);
        options
            .entry(HADOOP_AUTHENTICATION.to_string())
            .or_insert_with(|| "kerberos".to_string());
    }
    let needs_ticket = options
        .get(HADOOP_AUTHENTICATION)
        .is_some_and(|kind| kind.eq_ignore_ascii_case("kerberos"));
    if needs_ticket {
        // The client doesn't tell why it can't sign in.
        identity.sign_in().map_err(invalid)?;
    }
    options.retain(|name, _| !OPTIONS.contains(&name.as_str()));
    let has_configuration = ["HADOOP_CONF_DIR", "HADOOP_HOME"]
        .iter()
        .any(|name| std::env::var_os(name).is_some());
    if !has_configuration {
        add_defaults(&mut options, needs_ticket);
    }
    Ok(Cluster {
        client: client.with_config(options).build().map_err(hdfs_error)?,
        _identity: identity,
    })
}

#[derive(Clone, Serialize, Deserialize)]
pub struct HdfsStorage {
    options: Options,
    allowed: IcebergStorageFactory,
}

impl fmt::Debug for HdfsStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsStorage").finish_non_exhaustive()
    }
}

impl HdfsStorage {
    /// Leaves it to the caller to check the addresses in `properties`.
    pub fn new(allowed: &IcebergStorageFactory, properties: &HashMap<String, String>) -> Self {
        let options = properties.iter().filter(|(name, _)| is_option(name));
        Self {
            options: options.map(|(k, v)| (k.clone(), v.clone())).collect(),
            allowed: allowed.clone(),
        }
    }

    /// The cluster of `path`, and the path there.
    async fn open(&self, path: &str) -> Result<(Arc<Cluster>, String)> {
        let (authority, file) = parts(path)?;
        // Without a name, it's the cluster in the settings of the node.
        if !authority.is_empty() && !has_servers(&self.options, authority) {
            self.allowed.check_server("location", authority)?;
        }
        Ok((cluster(authority, &self.options).await?, file))
    }

    async fn status(&self, path: &str) -> Result<Option<FileStatus>> {
        let (cluster, file) = self.open(path).await?;
        run(async move {
            match cluster.client.get_file_info(&file).await {
                Ok(status) => Ok(Some(status)),
                Err(HdfsError::FileNotFound(_)) => Ok(None),
                Err(e) => Err(hdfs_error(e)),
            }
        })
        .await
    }

    async fn existing(&self, path: &str) -> Result<FileStatus> {
        self.status(path).await?.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!("HDFS: {} doesn't exist", path),
            )
        })
    }

    async fn open_reader(&self, path: &str) -> Result<HdfsReader> {
        let (cluster, file) = self.open(path).await?;
        let path = path.to_string();
        run(async move {
            let reader = cluster.client.read(&file).await.map_err(hdfs_error)?;
            Ok(HdfsReader {
                reader: Arc::new(reader),
                path,
                _cluster: cluster,
            })
        })
        .await
    }

    async fn open_writer(&self, path: &str) -> Result<HdfsWriter> {
        let (cluster, path) = self.open(path).await?;
        run(async move {
            let writer = StartedFile::new(HdfsFile { cluster, path }).await;
            let writer = writer.map_err(hdfs_error)?;
            Ok(HdfsWriter {
                writer: Arc::new(tokio::sync::Mutex::new(writer)),
                size: 0,
            })
        })
        .await
    }

    async fn delete_all(&self, path: &str, recursive: bool) -> Result<()> {
        let (cluster, file) = self.open(path).await?;
        // It's no error if there is nothing to delete.
        run(async move {
            let deleted = cluster.client.delete(&file, recursive).await;
            deleted.map(|_| ()).map_err(hdfs_error)
        })
        .await
    }

    /// Milliseconds since the epoch, by the clock of the server.
    pub async fn modified_at(&self, path: &str) -> Result<i64> {
        Ok(self.existing(path).await?.modification_time as i64)
    }

    /// `None` if there is no such file.
    pub async fn size_and_time(&self, path: &str) -> Result<Option<(u64, i64)>> {
        let file = self.status(path).await?;
        Ok(file.map(|file| (file.length as u64, file.modification_time as i64)))
    }

    /// Lists the files in a directory, and those in directories below it if `is_recursive`. There
    /// are none if it doesn't exist.
    pub async fn list(
        &self,
        location: &str,
        is_recursive: bool,
    ) -> Result<BoxStream<'static, Result<ListedFile>>> {
        let (cluster, directory) = self.open(location).await?;
        let Some(root) = listed_root(location, &directory) else {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("Can't list files in '{}': it has empty names", location),
            ));
        };
        if self.status(location).await?.is_none() {
            return Ok(futures::stream::empty().boxed());
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(1000);
        let listing = RUNTIME.spawn(async move {
            let files = cluster.client.list_status_iter(&directory, is_recursive);
            let mut files = files.into_stream();
            while let Some(file) = files.next().await {
                let file = match file {
                    Ok(file) if file.isdir => continue,
                    Ok(file) => Ok(ListedFile {
                        path: format!("{}{}", root, file.path),
                        modified_at: Some(file.modification_time as i64),
                        size: file.length as u64,
                        etag: None,
                    }),
                    Err(e) => Err(hdfs_error(e)),
                };
                if sender.send(file).await.is_err() {
                    break;
                }
            }
            Ok(())
        });
        // If the client panics, the list isn't complete.
        let end = futures::stream::once(async move { joined(listing.await) });
        let end = end.filter_map(|end| async move { end.err().map(Err) });
        let files = tokio_stream::wrappers::ReceiverStream::new(receiver);
        Ok(files.chain(end).boxed())
    }
}

struct HdfsReader {
    reader: Arc<FileReader>,
    path: String,
    _cluster: Arc<Cluster>,
}

#[async_trait]
impl FileRead for HdfsReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let size = self.reader.file_length() as u64;
        // The client panics.
        if range.start > range.end || range.end > size {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("HDFS: {} has {} bytes, not {:?}", self.path, size, range),
            ));
        }
        let (start, length) = (range.start as usize, (range.end - range.start) as usize);
        if length == 0 {
            return Ok(Bytes::new());
        }
        let reader = self.reader.clone();
        let read = async move { reader.read_range(start, length).await.map_err(hdfs_error) };
        let bytes = run(read).await?;
        if bytes.len() != length {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("HDFS: {} ended before {:?}", self.path, range),
            ));
        }
        Ok(bytes)
    }
}

/// A file that can be started again, which replaces it.
#[async_trait]
trait Target: Send + Sync {
    type Writer: Send;

    /// With the usual number of copies, or with `copies`.
    async fn create(&self, copies: Option<u32>) -> hdfs_native::Result<Self::Writer>;
    async fn write(&self, writer: &mut Self::Writer, bytes: Bytes) -> hdfs_native::Result<()>;
    async fn close(&self, writer: &mut Self::Writer) -> hdfs_native::Result<()>;
    async fn copies(&self) -> hdfs_native::Result<u32>;
    async fn set_copies(&self, copies: u32) -> hdfs_native::Result<()>;
}

struct HdfsFile {
    cluster: Arc<Cluster>,
    path: String,
}

#[async_trait]
impl Target for HdfsFile {
    type Writer = FileWriter;

    async fn create(&self, copies: Option<u32>) -> hdfs_native::Result<FileWriter> {
        // Like object storage, which knows no other way.
        let mut options = WriteOptions::default().overwrite(true);
        if let Some(copies) = copies {
            options = options.replication(copies);
        }
        self.cluster.client.create(&self.path, options).await
    }

    async fn write(&self, writer: &mut FileWriter, bytes: Bytes) -> hdfs_native::Result<()> {
        writer.write_bytes(bytes).await.map(|_| ())
    }

    async fn close(&self, writer: &mut FileWriter) -> hdfs_native::Result<()> {
        writer.close().await
    }

    async fn copies(&self) -> hdfs_native::Result<u32> {
        let info = self.cluster.client.get_file_info(&self.path).await?;
        Ok(info.replication.unwrap_or(1))
    }

    async fn set_copies(&self, copies: u32) -> hdfs_native::Result<()> {
        let set = self.cluster.client.set_replication(&self.path, copies);
        set.await.map(|_| ())
    }
}

struct StartedFile<T: Target> {
    target: T,
    writer: T::Writer,
    /// All that was written, until that's too much to start the file again.
    kept: Option<Vec<Bytes>>,
    failures: usize,
    /// How many copies the file has to have, if it was started with fewer.
    missing_copies: Option<u32>,
}

impl<T: Target> StartedFile<T> {
    async fn new(target: T) -> hdfs_native::Result<Self> {
        Ok(Self {
            writer: target.create(None).await?,
            target,
            kept: Some(Vec::new()),
            failures: 0,
            missing_copies: None,
        })
    }

    /// Writes the next bytes, or closes the file if there are none. The client doesn't look for
    /// another node if it can't reach one that the server chose, but a new file can get others. That
    /// it can't is known only after some packets, or at the end of a small file.
    async fn go_on(&mut self, bytes: Option<Bytes>) -> hdfs_native::Result<()> {
        let started_at = Instant::now();
        let is_last = bytes.is_none();
        if let (Some(kept), Some(bytes)) = (&mut self.kept, &bytes) {
            kept.push(bytes.clone());
        }
        let mut done = self.write_all(bytes.into_iter().collect(), is_last).await;
        while let Err(HdfsError::IOError(_) | HdfsError::DataTransferError(_)) = &done {
            let Some(kept) = self.kept.clone() else {
                break;
            };
            self.failures += 1;
            let level = match self.failures {
                1 => log::Level::Warn,
                _ => log::Level::Debug,
            };
            log::log!(level, "Unable to write a file to HDFS: {:?}", done);
            let usual = match self.missing_copies {
                Some(copies) => copies,
                None => match self.target.copies().await {
                    Ok(copies) => copies,
                    Err(e) => {
                        log::warn!("Unable to start the file again: {}", e);
                        break;
                    }
                },
            };
            let Some(copies) = next_copies(self.failures, started_at.elapsed(), usual) else {
                break;
            };
            self.missing_copies = Some(usual);
            tokio::time::sleep(delay(self.failures)).await;
            match self.target.create(Some(copies)).await {
                Ok(writer) => self.writer = writer,
                Err(e) => {
                    log::warn!("Unable to start the file again: {}", e);
                    break;
                }
            }
            done = self.write_all(kept, is_last).await;
        }
        let kept = self.kept.iter().flatten().map(Bytes::len).sum::<usize>();
        if kept > MAX_KEPT {
            self.kept = None;
        }
        done
    }

    async fn write_all(&mut self, all: Vec<Bytes>, is_last: bool) -> hdfs_native::Result<()> {
        for bytes in all {
            self.target.write(&mut self.writer, bytes).await?;
        }
        if is_last {
            self.target.close(&mut self.writer).await?;
        }
        Ok(())
    }

    async fn close(&mut self) -> hdfs_native::Result<()> {
        self.go_on(None).await?;
        if let Some(copies) = self.missing_copies {
            // The server makes them on its own.
            if let Err(e) = self.target.set_copies(copies).await {
                log::warn!("A file in HDFS has fewer copies than it should: {}", e);
            }
        }
        Ok(())
    }
}

struct HdfsWriter {
    writer: Arc<tokio::sync::Mutex<StartedFile<HdfsFile>>>,
    size: u64,
}

#[async_trait]
impl FileWrite for HdfsWriter {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let writer = self.writer.clone();
        self.size += bs.len() as u64;
        // Goes on if nobody waits any more, because a part of a write can't be repeated.
        let write = RUNTIME.spawn(async move {
            let written = writer.lock().await.go_on(Some(bs)).await;
            written.map_err(hdfs_error)
        });
        joined(write.await)
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let writer = self.writer.clone();
        let close = async move { writer.lock().await.close().await.map_err(hdfs_error) };
        joined(RUNTIME.spawn(close).await)?;
        Ok(FileMetadata { size: self.size })
    }
}

#[async_trait]
#[typetag::serde(name = "CubeStoreHdfsStorage")]
impl Storage for HdfsStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.status(path).await?.is_some())
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let size = self.existing(path).await?.length as u64;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let reader = self.open_reader(path).await?;
        let size = reader.reader.file_length() as u64;
        reader.read(0..size).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(self.open_reader(path).await?))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let mut writer = self.open_writer(path).await?;
        writer.write(bs).await?;
        writer.close().await.map(|_| ())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        Ok(Box::new(self.open_writer(path).await?))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.delete_all(path, false).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.delete_all(path, true).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        // Those that can be deleted go, even if others can't.
        let deleted = paths
            .map(|path| async move { self.delete(&path).await })
            .buffer_unordered(16)
            .collect::<Vec<_>>();
        deleted.await.into_iter().collect()
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(options: &[(&str, &str)]) -> Options {
        let options = options.iter();
        options
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn paths() {
        for (path, authority, file) in [
            ("hdfs://nn:8020/w/t/a.parquet", "nn:8020", "/w/t/a.parquet"),
            ("hdfs://ha/w//t/c=a%2Fb c?#/f", "ha", "/w/t/c=a%2Fb c?#/f"),
            ("hdfs:///w/t/", "", "/w/t"),
        ] {
            assert_eq!(parts(path).unwrap(), (authority, file.to_string()));
        }
        for path in [
            "hdfs://nn",
            "hdfs://nn/",
            "hdfs://nn//",
            "hdfs://allowed.example.com\\@10.0.0.5:8020/t",
            "hdfs://user@nn/t",
            "hdfs://nn?a/t",
            "hdfs://nn#a/t",
            "hdfs://nn%2e/t",
            "hdfs://nn:80:20/t",
            "hdfs://nn:/t",
        ] {
            parts(path).unwrap_err();
        }
    }

    #[test]
    fn addresses() {
        for address in [
            "nn_1.example.com",
            "10.0.0.5:8020",
            "[::1]",
            "[fe80::1]:8020",
        ] {
            assert!(is_address(address), "{}", address);
        }
        for address in [
            "", ":8020", "nn:+80", "nn:99999", "a b", "[::1", "[::1]x", "[a@b]", "::1",
        ] {
            assert!(!is_address(address), "{}", address);
        }
    }

    #[test]
    fn files_are_started_with_fewer_copies() {
        let copies = |usual| {
            let copies = (1..).map_while(|n| next_copies(n, Duration::ZERO, usual));
            copies.collect::<Vec<_>>()
        };
        assert_eq!(copies(3), [3, 2, 2, 2, 1, 1, 1, 1, 1]);
        assert_eq!(copies(1), [1; 9]);
        assert_eq!(next_copies(1, MAX_STARTING, 3), None);

        assert_eq!(delay(1) + delay(2), Duration::ZERO);
        assert!(delay(3) >= Duration::from_millis(100));
        let all = (1..=FEWER_COPIES.len()).map(delay).sum::<Duration>();
        assert!(
            all > Duration::from_secs(5) && all < MAX_STARTING,
            "{:?}",
            all
        );
    }

    #[test]
    fn listed_files_are_named_as_in_metadata() {
        for (location, file, expected) in [
            ("hdfs://nn:8020/w/t", "/w/t/a", "hdfs://nn:8020/w/t/a"),
            (
                "hdfs://nn/w/t//",
                "/w/t/c=a%2Fb/a",
                "hdfs://nn/w/t/c=a%2Fb/a",
            ),
            ("hdfs:///w/t", "/w/t/a", "hdfs:///w/t/a"),
        ] {
            let (_, directory) = parts(location).unwrap();
            let root = listed_root(location, &directory).unwrap();
            assert_eq!(root + file, expected);
        }
        let (_, directory) = parts("hdfs://nn/w//t").unwrap();
        assert_eq!(listed_root("hdfs://nn/w//t", &directory), None);
    }

    #[test]
    fn servers_in_options() {
        let servers = |name, value| servers(name, value).map(|urls| urls.unwrap());
        let kms = "kms://https@kms1;kms2:9700/kms";
        let urls = servers("hadoop.security.key.provider.path", kms).unwrap();
        assert_eq!(urls, ["http://kms1:9700", "http://kms2:9700"]);
        let urls = servers("dfs.namenode.rpc-address.ha.nn1", "host1:8020").unwrap();
        assert_eq!(urls, ["http://host1:8020"]);
        assert!(servers("dfs.client.use.datanode.hostname", "true")
            .unwrap()
            .is_empty());
        assert_eq!(servers("s3.endpoint", "host"), None);
        for (name, value) in [
            ("dfs.namenode.rpc-address", "allowed\\@10.0.0.5:8020"),
            ("dfs.namenode.rpc-address", "host/a"),
            (KEY_PROVIDER, "kms://https@allowed\\@10.0.0.5:9600/kms"),
            (KEY_PROVIDER, "jceks://file/a"),
        ] {
            let checked = super::servers(name, value).unwrap();
            assert!(checked.is_err(), "{}", value);
        }

        let mut known = options(&[
            ("dfs.ha.namenodes.ha", "nn1,nn2"),
            ("dfs.namenode.rpc-address.ha.nn1", "host1:8020"),
        ]);
        // The second server isn't known, so `ha` can still be taken for a host.
        assert!(!has_servers(&known, "ha"));
        let address = "dfs.namenode.rpc-address.ha.nn2".to_string();
        known.insert(address, "host2:8020".to_string());
        assert!(has_servers(&known, "ha"));
        assert!(!has_servers(&known, "other"));
        // The client connects to these without looking at the options.
        for address in ["10.0.0.5:8020", "[::1]"] {
            let direct = options(&[
                (&format!("dfs.ha.namenodes.{}", address), "x"),
                (&format!("dfs.namenode.rpc-address.{}.x", address), "nn"),
            ]);
            assert!(!has_servers(&direct, address));
        }
    }

    #[test]
    fn options_of_a_source() {
        check_options(&options(&[
            ("hdfs.username", "a"),
            ("dfs.replication", "2"),
        ]))
        .unwrap();
        for (name, value) in [
            ("hdfs.user", "a"),
            ("hdfs.client.principal", "a@B"),
            ("hdfs.client.keytab", "BQIAAAA="),
        ] {
            check_options(&options(&[(name, value)])).unwrap_err();
        }
    }

    #[test]
    fn defaults() {
        let attempts = "dfs.client.failover.max.attempts";
        let mut one = options(&[("dfs.data.transfer.protection", "privacy")]);
        add_defaults(&mut one, true);
        assert_eq!(one[attempts], "7");
        assert_eq!(one["dfs.data.transfer.protection"], "privacy");
        assert!(one.contains_key("hadoop.rpc.protection"));
        let mut two = options(&[("dfs.ha.namenodes.ha", "nn1,nn2")]);
        add_defaults(&mut two, false);
        assert_eq!(two[attempts], "14");
        assert!(!two.contains_key("hadoop.rpc.protection"));
    }

    /// Fails at some of its calls, counted over all writers.
    #[derive(Default)]
    struct FakeFile {
        failing: Vec<usize>,
        copies_are_known: bool,
        state: Mutex<FakeState>,
    }

    #[derive(Default)]
    struct FakeState {
        calls: usize,
        created: Vec<Option<u32>>,
        closed: Option<Vec<u8>>,
        set_copies: Option<u32>,
    }

    impl FakeFile {
        fn call(&self) -> hdfs_native::Result<()> {
            let mut state = self.state.lock();
            state.calls += 1;
            match self.failing.contains(&state.calls) {
                true => Err(HdfsError::DataTransferError("a node is down".to_string())),
                false => Ok(()),
            }
        }
    }

    #[async_trait]
    impl Target for FakeFile {
        type Writer = Vec<u8>;

        async fn create(&self, copies: Option<u32>) -> hdfs_native::Result<Vec<u8>> {
            self.state.lock().created.push(copies);
            Ok(Vec::new())
        }

        async fn write(&self, writer: &mut Vec<u8>, bytes: Bytes) -> hdfs_native::Result<()> {
            self.call()?;
            writer.extend_from_slice(&bytes);
            Ok(())
        }

        async fn close(&self, writer: &mut Vec<u8>) -> hdfs_native::Result<()> {
            self.call()?;
            self.state.lock().closed = Some(writer.clone());
            Ok(())
        }

        async fn copies(&self) -> hdfs_native::Result<u32> {
            match self.copies_are_known {
                true => Ok(3),
                false => Err(HdfsError::OperationFailed("no server".to_string())),
            }
        }

        async fn set_copies(&self, copies: u32) -> hdfs_native::Result<()> {
            self.state.lock().set_copies = Some(copies);
            Ok(())
        }
    }

    async fn write_parts(
        failing: &[usize],
        copies_are_known: bool,
        parts: &[Bytes],
    ) -> (hdfs_native::Result<()>, FakeState) {
        let target = FakeFile {
            failing: failing.to_vec(),
            copies_are_known,
            ..Default::default()
        };
        let mut file = StartedFile::new(target).await.unwrap();
        let mut done = Ok(());
        for part in parts {
            if done.is_ok() {
                done = file.go_on(Some(part.clone())).await;
            }
        }
        if done.is_ok() {
            done = file.close().await;
        }
        (done, file.target.state.into_inner())
    }

    #[tokio::test(start_paused = true)]
    async fn files_are_started_again() {
        let parts = ["a", "b", "c"].map(Bytes::from);
        // Which calls fail, and the copies of each start. Without failures, call 4 closes the file.
        for (failing, created) in [
            (&[][..], &[None][..]),
            (&[1], &[None, Some(3)]),
            (&[2], &[None, Some(3)]),
            (&[4], &[None, Some(3)]),
            (&[4, 5, 7, 11], &[None, Some(3), Some(2), Some(2), Some(2)]),
        ] {
            let (done, state) = write_parts(failing, true, &parts).await;
            done.unwrap();
            assert_eq!(state.closed.unwrap(), b"abc", "{:?}", failing);
            assert_eq!(state.created, created, "{:?}", failing);
            let usual = (!failing.is_empty()).then_some(3);
            assert_eq!(state.set_copies, usual, "{:?}", failing);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn files_that_can_not_be_started_again_fail() {
        let is_first_error = |done: hdfs_native::Result<()>| {
            assert!(done.unwrap_err().to_string().contains("a node is down"));
        };
        let small = [Bytes::from("a")];
        let (done, state) = write_parts(&(1..100).collect::<Vec<_>>(), true, &small).await;
        is_first_error(done);
        assert_eq!(state.created.len(), 1 + FEWER_COPIES.len());

        let (done, _) = write_parts(&[1], false, &small).await;
        is_first_error(done);

        let large = [Bytes::from(vec![0; MAX_KEPT + 1]), Bytes::from("a")];
        let (done, state) = write_parts(&[2], true, &large).await;
        is_first_error(done);
        assert_eq!(state.created, [None]);
        write_parts(&[1], true, &large).await.0.unwrap();
    }

    #[tokio::test]
    async fn servers_have_to_be_allowed() {
        let open = |hosts: &[&str], deny_private_ips| {
            let hosts = hosts.iter().map(|h| h.to_string()).collect();
            let factory = IcebergStorageFactory::new(false, hosts, deny_private_ips);
            let storage = HdfsStorage::new(&factory, &HashMap::new());
            async move {
                storage
                    .open("hdfs://nn.example.com:8020/f")
                    .await
                    .map(|_| ())
            }
        };
        open(&["*"], false).await.unwrap();
        open(&["nn.example.com"], true).await.unwrap();
        for (hosts, deny_private_ips) in [(&["other.example.com"], false), (&["*"], true)] {
            let error = open(hosts, deny_private_ips).await.unwrap_err();
            assert!(error.to_string().contains("ALLOW_HOSTS"), "{}", error);
        }
    }
}
