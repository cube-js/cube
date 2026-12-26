use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion_distributed::grpc::{create_worker_client, BoxCloneSyncChannel};
use datafusion_distributed::{ChannelResolver, WorkerChannel};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tonic::transport::Channel;
use url::Url;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Finds workers that are gone without closing the connection, and ends the queries they hold up.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Connections to workers. One that breaks is opened again by the next request.
#[derive(Clone)]
pub struct Channels {
    open: Arc<Mutex<HashMap<Url, Channel>>>,
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
}

impl Default for Channels {
    fn default() -> Self {
        Self::new(KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT)
    }
}

impl Channels {
    fn new(keepalive_interval: Duration, keepalive_timeout: Duration) -> Self {
        Self {
            open: Default::default(),
            keepalive_interval,
            keepalive_timeout,
        }
    }

    fn get(&self, url: &Url) -> Result<Channel> {
        let mut channels = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(channel) = channels.get(url) {
            return Ok(channel.clone());
        }
        let channel = Channel::from_shared(url.to_string())
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .connect_timeout(CONNECT_TIMEOUT)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(self.keepalive_interval)
            .keep_alive_timeout(self.keepalive_timeout)
            .connect_lazy();
        channels.insert(url.clone(), channel.clone());
        Ok(channel)
    }
}

#[async_trait]
impl ChannelResolver for Channels {
    async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
        let channel = BoxCloneSyncChannel::new(self.get(url)?);
        Ok(create_worker_client(channel))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_distributed::GetWorkerInfoRequest;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn silent_workers_are_given_up() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // Takes connections and never says anything on them.
        let _worker = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                connections.push(connection);
            }
        });
        let url = Url::parse(&format!("http://{}", address)).unwrap();
        let channels = Channels::new(Duration::from_millis(50), Duration::from_millis(50));
        let mut worker = channels.get_worker_client_for_url(&url).await.unwrap();
        let request = worker.get_worker_info(GetWorkerInfoRequest {});
        let result = tokio::time::timeout(Duration::from_secs(10), request).await;
        assert!(result.expect("the request hangs").is_err());
    }
}
