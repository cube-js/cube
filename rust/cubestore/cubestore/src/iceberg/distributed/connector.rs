use crate::config::injection::DIService;
#[cfg(target_os = "windows")]
use crate::iceberg::IcebergService;
use crate::CubeError;
use async_trait::async_trait;
use serde_derive::{Deserialize, Serialize};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tonic::transport::server::Connected;

/// Bytes between two nodes that run a query together.
pub trait NodeStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> NodeStream for T {}

/// Opens connections that the worker at the other end passes to `IcebergService::serve_worker`.
#[async_trait]
pub trait WorkerConnector: DIService + Send + Sync {
    /// `worker` is one of the select workers, `host:port`, with the host as URLs spell it: in lower
    /// case.
    async fn connect(&self, worker: &str) -> Result<Box<dyn NodeStream>, CubeError>;

    /// How long a worker may take to answer a new connection before queries go on without it.
    fn answer_timeout(&self) -> Duration;
}

/// What a process needs to serve the parts of an Iceberg query.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IcebergConnections {
    /// The node's main process takes the connections there.
    pub socket: PathBuf,
}

#[cfg(target_os = "windows")]
impl IcebergConnections {
    pub async fn serve(&self, _: Arc<dyn IcebergService>) -> Result<(), CubeError> {
        Err(CubeError::internal(
            "Iceberg queries have no process of their own on Windows".to_string(),
        ))
    }
}

/// Connects to the port on which workers take all other messages too.
pub struct TcpWorkerConnector;

crate::di_service!(TcpWorkerConnector, [WorkerConnector]);

impl TcpWorkerConnector {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

#[async_trait]
impl WorkerConnector for TcpWorkerConnector {
    async fn connect(&self, worker: &str) -> Result<Box<dyn NodeStream>, CubeError> {
        let stream = TcpStream::connect(worker).await?;
        stream.set_nodelay(true)?;
        Ok(Box::new(stream))
    }

    fn answer_timeout(&self) -> Duration {
        Duration::from_secs(2)
    }
}

/// A connection as the gRPC server takes it.
pub struct ServedStream(pub Box<dyn NodeStream>);

impl Connected for ServedStream {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

impl AsyncRead for ServedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for ServedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
}
