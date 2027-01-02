//! Runs the parts of each query in a process of its own, apart from the one that serves the node.
//! That one passes on the requests of routers and other workers. Queries take select workers, after
//! the selects that wait for one. Statements that write are jobs.

use crate::cluster::Cluster;
use crate::iceberg::distributed::channels::{CONNECTION_WINDOW, STREAM_WINDOW};
use crate::iceberg::distributed::connector::{IcebergConnections, NodeStream, ServedStream};
use crate::iceberg::distributed::server::{builder, PENDING_CONNECTIONS};
use crate::iceberg::distributed::{Capacity, LOST_PROCESS, WRITE_HEADER};
use crate::iceberg::{IcebergService, QueryRuntime};
use crate::CubeError;
use datafusion_distributed::grpc::TASK_KEY_QUERY_ID_HEADER;
use datafusion_distributed::Worker;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt};
use http_body::Frame;
use http_body_util::{BodyStream, StreamBody};
use http_iceberg::{HeaderMap, HeaderValue, Request, Response};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Display;
use std::future::Future;
use std::net::Shutdown;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::InspectReader;
use tonic::body::Body;
use tonic::server::NamedService;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::Status;
use tower::{Service, ServiceExt};

/// Between the node's process and that of a query. One thread at each end moves the bytes of a
/// connection.
const CONNECTIONS: usize = 4;
const THREADS: usize = 4;
/// The router starts a query only when a process is free for it, or is about to be.
const LONG_WAIT: Duration = Duration::from_secs(1);

impl IcebergConnections {
    /// Opens the connections and serves them until the other end has closed all.
    pub async fn serve(&self, iceberg: Arc<dyn IcebergService>) -> Result<(), CubeError> {
        let (open, mut closed) = mpsc::channel::<Infallible>(1);
        for _ in 0..CONNECTIONS {
            let stream = match UnixStream::connect(&self.socket).await {
                Ok(stream) => stream,
                Err(e) => {
                    log::debug!("An Iceberg query ended before it got a process: {}", e);
                    break;
                }
            };
            let open = open.clone();
            // Dropped with the connection.
            let stream = InspectReader::new(stream, move |_| {
                let _held = &open;
            });
            iceberg.serve_here(Box::new(stream)).await?;
        }
        drop(open);
        closed.recv().await;
        Ok(())
    }
}

/// Takes the connections of routers and other workers.
pub struct HostServer {
    connections: mpsc::Sender<std::io::Result<ServedStream>>,
    /// Apart from the threads of the metastore and the cluster, which have to answer in time.
    _runtime: QueryRuntime,
}

impl HostServer {
    pub fn start(cluster: Arc<dyn Cluster>, capacity: Capacity) -> Result<Self, CubeError> {
        let runtime = QueryRuntime::new(THREADS, "iceberg-proxy", None)?;
        let service = Forward {
            hosts: Arc::new(Hosts {
                cluster,
                queries: Default::default(),
                last_id: Default::default(),
            }),
            info: Arc::new(Worker::default().with_version(capacity.with_version())),
        };
        let (connections, incoming) = mpsc::channel(PENDING_CONNECTIONS);
        let server = builder()
            .add_service(service)
            .serve_with_incoming(ReceiverStream::new(incoming));
        runtime.get()?.spawn(async move {
            if let Err(e) = server.await {
                log::error!("Passing on the parts of Iceberg queries failed: {}", e);
            }
        });
        Ok(Self {
            connections,
            _runtime: runtime,
        })
    }

    pub async fn serve(&self, connection: Box<dyn NodeStream>) -> Result<(), CubeError> {
        let sent = self.connections.send(Ok(ServedStream(connection))).await;
        sent.map_err(|_| CubeError::internal("Iceberg worker server is stopped".to_string()))
    }
}

#[derive(Clone)]
struct Forward {
    hosts: Arc<Hosts>,
    /// Answers questions about the node, which need no process.
    info: Arc<Worker>,
}

impl NamedService for Forward {
    const NAME: &'static str = "worker.WorkerService";
}

impl Service<Request<Body>> for Forward {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if request.uri().path().ends_with("/GetWorkerInfo") {
            let info = Worker::clone(&self.info).into_worker_server();
            return info.oneshot(request).boxed();
        }
        let hosts = self.hosts.clone();
        let forward = async move {
            let forwarded = hosts.forward(request).await;
            Ok(forwarded.unwrap_or_else(|e| lost_process(e).into_http()))
        };
        forward.boxed()
    }
}

type Opened = Shared<BoxFuture<'static, Result<Arc<Connections>, CubeError>>>;

/// Connections to the process of a query. It is free again when all of them are closed.
struct Connections {
    channels: Vec<Channel>,
    sockets: Vec<StdUnixStream>,
}

impl Drop for Connections {
    fn drop(&mut self) {
        // A channel closes its connection too, but sometimes misses that its last request ended.
        // The process would wait for that until the next keepalive.
        for socket in &self.sockets {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

/// Queries that have a process on this node, or wait for one.
struct Hosts {
    cluster: Arc<dyn Cluster>,
    queries: Mutex<HashMap<HeaderValue, HostedQuery>>,
    last_id: AtomicUsize,
}

struct HostedQuery {
    id: usize,
    /// The process is free again when these are dropped.
    connections: Opened,
    is_write: bool,
    /// Open ones. The router keeps one for each task until the query ends.
    requests: usize,
    last_connection: usize,
}

struct OpenRequest {
    hosts: Arc<Hosts>,
    query: HeaderValue,
    id: usize,
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        let mut queries = self.hosts.queries.lock();
        let Some(hosted) = queries.get_mut(&self.query) else {
            return;
        };
        if hosted.id != self.id {
            return;
        }
        hosted.requests -= 1;
        if hosted.requests == 0 {
            let ended = queries.remove(&self.query);
            // Closes the connections without the lock.
            drop(queries);
            drop(ended);
        }
    }
}

impl Hosts {
    async fn forward(self: Arc<Self>, request: Request<Body>) -> Result<Response<Body>, CubeError> {
        let headers = request.headers();
        let query = headers.get(TASK_KEY_QUERY_ID_HEADER).cloned();
        let query = query.ok_or_else(|| {
            CubeError::internal("The request doesn't name its Iceberg query".to_string())
        })?;
        let is_write = headers.contains_key(WRITE_HEADER);
        let (open, connections, next) = self.open_request(query, is_write);
        let connections = connections.await?;
        let channels = &connections.channels;
        let connection = channels[next % channels.len()].clone();
        let response = connection.oneshot(request).await;
        let response = response.map_err(|e| CubeError::internal(e.to_string()))?;
        // The body holds the request until it ends or is dropped.
        Ok(response.map(|body| {
            let frames = BodyStream::new(body).map(move |frame| {
                let _held = &open;
                frame.or_else(|e| {
                    // An error here would only reset the stream, without a reason.
                    let mut trailers = HeaderMap::new();
                    lost_process(e).add_header(&mut trailers)?;
                    Ok::<_, Status>(Frame::trailers(trailers))
                })
            });
            Body::new(StreamBody::new(frames))
        }))
    }

    fn open_request(
        self: &Arc<Self>,
        query: HeaderValue,
        is_write: bool,
    ) -> (OpenRequest, Opened, usize) {
        let mut queries = self.queries.lock();
        let hosted = queries.entry(query.clone()).or_insert_with(|| HostedQuery {
            id: self.last_id.fetch_add(1, Ordering::Relaxed),
            connections: Self::connect(self.cluster.clone(), is_write)
                .boxed()
                .shared(),
            is_write,
            requests: 0,
            last_connection: 0,
        });
        debug_assert_eq!(hosted.is_write, is_write, "requests of a query differ");
        hosted.requests += 1;
        hosted.last_connection += 1;
        let request = OpenRequest {
            hosts: self.clone(),
            query,
            id: hosted.id,
        };
        (request, hosted.connections.clone(), hosted.last_connection)
    }

    async fn connect(
        cluster: Arc<dyn Cluster>,
        is_write: bool,
    ) -> Result<Arc<Connections>, CubeError> {
        let host =
            |connections| async move { cluster.host_iceberg_query(connections, is_write).await };
        open_connections(host).await.map(Arc::new)
    }
}

/// The router runs the query again after this status.
fn lost_process(reason: impl Display) -> Status {
    Status::unavailable(format!("{}: {}", LOST_PROCESS, reason))
}

/// Waits until the query gets a process.
async fn open_connections<F>(
    host: impl FnOnce(IcebergConnections) -> F,
) -> Result<Connections, CubeError>
where
    F: Future<Output = Result<(), CubeError>> + Send + 'static,
{
    // Not in the data directory: the path of a socket has to be short.
    let directory = tempfile::Builder::new().prefix("iceberg-").tempdir()?;
    let socket = directory.path().join("socket");
    let listener = UnixListener::bind(&socket)?;
    let connections = IcebergConnections { socket };
    let asked_at = Instant::now();
    // Goes on after this function returns. If the query ends before, the process finds no socket.
    let mut hosted = tokio::spawn(host(connections));
    let mut opened = Connections {
        channels: Vec::with_capacity(CONNECTIONS),
        sockets: Vec::with_capacity(CONNECTIONS),
    };
    while opened.channels.len() < CONNECTIONS {
        let stream = tokio::select! {
            stream = listener.accept() => stream?.0,
            hosted = &mut hosted => {
                hosted??;
                return Err(CubeError::internal(
                    "The process of an Iceberg query closed its connections".to_string(),
                ));
            }
        };
        let stream = stream.into_std()?;
        opened.sockets.push(stream.try_clone()?);
        let stream = UnixStream::from_std(stream)?;
        opened.channels.push(channel(stream).await?);
    }
    if asked_at.elapsed() > LONG_WAIT {
        log::warn!(
            "An Iceberg query that had a place waited {:?} for a process",
            asked_at.elapsed()
        );
    }
    Ok(opened)
}

async fn channel(stream: UnixStream) -> Result<Channel, CubeError> {
    let mut stream = Some(TokioIo::new(stream));
    let connector = tower::service_fn(move |_: Uri| {
        let stream = stream.take();
        async move { stream.ok_or_else(|| std::io::Error::other("the process is gone")) }
    });
    let endpoint = Endpoint::from_static("http://iceberg-query")
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW);
    let channel = endpoint.connect_with_connector(connector).await;
    channel.map_err(|e| {
        CubeError::internal(format!("Can't use the process of an Iceberg query: {}", e))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::try_join_all;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn processes_are_free_when_their_query_ends() {
        let host = |connections: IcebergConnections| async move {
            let connect = (0..CONNECTIONS).map(|_| UnixStream::connect(&connections.socket));
            let streams = try_join_all(connect).await?;
            let mut read = vec![Vec::new(); CONNECTIONS];
            let ends = streams.into_iter().zip(&mut read);
            try_join_all(
                ends.map(|(mut stream, read)| async move { stream.read_to_end(read).await }),
            )
            .await?;
            Ok(())
        };
        let (ended, mut end) = mpsc::channel(1);
        let host = |connections| async move {
            let result = host(connections).await;
            let _ = ended.send(()).await;
            result
        };
        let connections = open_connections(host).await.unwrap();
        // As one that doesn't notice that it isn't used anymore.
        let _open = connections.channels.clone();
        assert!(end.try_recv().is_err());
        drop(connections);
        let ended = tokio::time::timeout(Duration::from_secs(5), end.recv()).await;
        ended.expect("the process waits").unwrap();
    }
}
