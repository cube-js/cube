use cubestore::CubeError;
use std::io::Write;
use std::net::SocketAddr;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

pub fn write_tmp_file(text: &str) -> Result<NamedTempFile, CubeError> {
    let mut file = NamedTempFile::new()?;
    file.write_all(text.as_bytes())?;
    return Ok(file);
}

/// Serves one in-memory file over HTTP, for as long as this value is alive.
pub struct TestFileServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl TestFileServer {
    pub fn url(&self, name: &str) -> String {
        format!("http://{}/{}", self.addr, name)
    }
}

impl Drop for TestFileServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// `download_delay` holds back the body, so a caller can observe the state a
/// location is in while its download is still running. Head requests are
/// answered immediately.
pub async fn serve_file(
    body: String,
    download_delay: Duration,
) -> Result<TestFileServer, CubeError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let body = body.clone();
            tokio::spawn(async move {
                if let Err(e) = serve_one_request(socket, &body, download_delay).await {
                    log::error!("Test file server: {}", e);
                }
            });
        }
    });
    Ok(TestFileServer { addr, task })
}

async fn serve_one_request(
    mut socket: TcpStream,
    body: &str,
    download_delay: Duration,
) -> Result<(), CubeError> {
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let read = socket.read(&mut buf).await?;
        if read == 0 {
            return Ok(());
        }
        request.extend_from_slice(&buf[..read]);
    }

    let mut response = format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/csv\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    if !request.starts_with(b"HEAD ") {
        tokio::time::sleep(download_delay).await;
        response += body;
    }

    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await?;
    Ok(())
}
