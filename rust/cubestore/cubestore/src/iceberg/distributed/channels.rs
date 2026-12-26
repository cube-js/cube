use crate::iceberg::distributed::connector::WorkerConnector;
use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion_distributed::grpc::{create_worker_client, BoxCloneSyncChannel};
use datafusion_distributed::{ChannelResolver, WorkerChannel};
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tonic::transport::{Channel, Endpoint, Uri};
use url::Url;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Finds workers that are gone without closing the connection, and ends the queries they hold up.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Connections to workers. One that breaks is opened again by the next request.
#[derive(Clone)]
pub struct Channels {
    connector: Arc<dyn WorkerConnector>,
    open: Arc<Mutex<HashMap<Url, Channel>>>,
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
}

impl Channels {
    pub fn new(connector: Arc<dyn WorkerConnector>) -> Self {
        Self::with_keepalive(connector, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT)
    }

    fn with_keepalive(
        connector: Arc<dyn WorkerConnector>,
        keepalive_interval: Duration,
        keepalive_timeout: Duration,
    ) -> Self {
        Self {
            connector,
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
        let connector = self.connector.clone();
        let connect = tower::service_fn(move |uri: Uri| {
            let connector = connector.clone();
            async move {
                // A URL leaves out the default port of its scheme.
                let port = uri.port_u16().unwrap_or(80);
                let worker = format!("{}:{}", uri.host().unwrap_or_default(), port);
                connector.connect(&worker).await.map(TokioIo::new)
            }
        });
        let answer_timeout = self.connector.answer_timeout();
        let channel = Endpoint::from_shared(url.to_string())
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .connect_timeout(CONNECT_TIMEOUT.max(answer_timeout))
            .http2_keep_alive_interval(self.keepalive_interval)
            // Workers that are starting may not answer pings of an open connection either.
            .keep_alive_timeout(self.keepalive_timeout.max(answer_timeout))
            .connect_with_connector_lazy(connect);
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
    use crate::iceberg::distributed::TcpWorkerConnector;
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
        let channels = Channels::with_keepalive(
            TcpWorkerConnector::new(),
            Duration::from_millis(50),
            Duration::from_millis(50),
        );
        let mut worker = channels.get_worker_client_for_url(&url).await.unwrap();
        let request = worker.get_worker_info(GetWorkerInfoRequest {});
        let result = tokio::time::timeout(Duration::from_secs(10), request).await;
        assert!(result.expect("the request hangs").is_err());
    }
}
