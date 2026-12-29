use crate::http::{HttpCommand, HttpMessage, MessageKey, SocketMessage};
use crate::sql::{ArrowChunk, ArrowChunks};
use crate::CubeError;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Sender;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// Bytes of rows in a message of a streamed result. A smaller result is sent as one message.
pub const RESULT_CHUNK_SIZE: usize = 1 << 20;

/// Messages of one result that can wait for the client, whatever window it asks for.
const MAX_WINDOW: usize = 64;

/// What the client of a streamed result has asked for so far.
pub struct StreamReader {
    window: usize,
    credits: Semaphore,
    cancelled: CancellationToken,
}

impl StreamReader {
    fn new(window: u32) -> Self {
        let window = (window as usize).clamp(1, MAX_WINDOW);
        Self {
            window,
            credits: Semaphore::new(window),
            cancelled: CancellationToken::new(),
        }
    }

    /// Only the task of the connection calls this, so the credits can't grow past the window.
    pub fn control(&self, credit: u32, cancel: bool) {
        let missing = self.window.saturating_sub(self.credits.available_permits());
        self.credits.add_permits(missing.min(credit as usize));
        if cancel {
            self.cancelled.cancel();
        }
    }

    async fn take_credit(&self, idle_timeout: Duration) -> Result<(), CubeError> {
        let credit = tokio::time::timeout(idle_timeout, self.credits.acquire())
            .await
            .map_err(|_| {
                CubeError::user(format!(
                    "The client has not read the query result for {} seconds",
                    idle_timeout.as_secs()
                ))
            })?
            .map_err(CubeError::from_error)?;
        credit.forget();
        Ok(())
    }
}

/// The result of a query which is still running.
pub struct ResultStream {
    first: ArrowChunk,
    rest: ArrowChunks,
    reader: Arc<StreamReader>,
}

impl ResultStream {
    pub fn new(first: ArrowChunk, rest: ArrowChunks, window: u32) -> Self {
        Self {
            first,
            rest,
            reader: Arc::new(StreamReader::new(window)),
        }
    }
}

impl From<ArrowChunk> for HttpCommand {
    fn from(chunk: ArrowChunk) -> Self {
        HttpCommand::QueryResultArrow {
            data: chunk.data,
            is_last: chunk.is_last,
        }
    }
}

/// Sends a result as fast as the client takes it. The query stops once the client cancels it,
/// leaves, or takes nothing for `idle_timeout`.
pub(super) async fn send_stream(
    sender: Sender<SocketMessage>,
    key: MessageKey,
    stream: ResultStream,
    idle_timeout: Duration,
) {
    let ResultStream {
        first,
        mut rest,
        reader,
    } = stream;
    let response = |command| {
        let (connection_id, message_id) = key.clone();
        SocketMessage::Response(Arc::new(HttpMessage {
            message_id,
            connection_id,
            command,
        }))
    };
    let send_chunks = async {
        let opened = SocketMessage::OpenStream(key.clone(), reader.clone());
        let mut is_open = sender.send(opened).await.is_ok();
        let mut chunk = first;
        while is_open {
            reader.take_credit(idle_timeout).await?;
            let is_last = chunk.is_last;
            is_open = sender.send(response(chunk.into())).await.is_ok();
            if is_last {
                break;
            }
            chunk = rest.next().await?;
        }
        Ok::<_, CubeError>(())
    };
    let result = tokio::select! {
        biased;
        _ = sender.closed() => {
            log::debug!("The connection was closed while it read the result of {:?}", key);
            return;
        }
        _ = reader.cancelled.cancelled() => {
            Err(CubeError::user("The client cancelled the query".to_string()))
        }
        result = send_chunks => result,
    };
    if let Err(e) = result {
        if !reader.cancelled.is_cancelled() {
            log::error!(
                "Error sending the result of {:?}: {}",
                key,
                e.display_with_backtrace()
            );
        }
        let error = e.to_string();
        // Fails only when the connection is gone.
        let _ = sender.send(response(HttpCommand::Error { error })).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::HttpServer;
    use crate::mysql::MockSqlAuthService;
    use crate::sql::{MockSqlService, QueryResult};
    use cubeshared::codegen::{root_as_http_message, QueryResultFormat, SqlDialect};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::ipc::reader::StreamReader as IpcReader;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::cube_ext;
    use futures::{SinkExt, StreamExt};
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpStream;
    use tokio::sync::RwLock;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

    const ROWS: usize = RESULT_CHUNK_SIZE / 8;

    /// Counts batches of all running queries: `made` ever, `live` queries not dropped yet.
    #[derive(Default)]
    struct Counters {
        started: AtomicUsize,
        /// Queries whose caller said that it reads the result in parts.
        streamed: AtomicUsize,
        made: AtomicUsize,
        live: AtomicUsize,
        /// No query makes a batch while a test holds this for writing.
        hold: RwLock<()>,
    }

    struct LiveQuery(Arc<Counters>);

    impl Drop for LiveQuery {
        fn drop(&mut self) {
            self.0.live.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Batches as large as a message. The first value of each is its number.
    fn numbered(count: usize, counters: Arc<Counters>) -> QueryResult {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        counters.started.fetch_add(1, Ordering::SeqCst);
        counters.live.fetch_add(1, Ordering::SeqCst);
        let live = Arc::new(LiveQuery(counters));
        let batch_schema = schema.clone();
        let batches = futures::stream::iter(0..count).then(move |i| {
            let live = live.clone();
            let schema = batch_schema.clone();
            async move {
                let _hold = live.0.hold.read().await;
                live.0.made.fetch_add(1, Ordering::SeqCst);
                let values = Int64Array::from(vec![i as i64; ROWS]);
                Ok(RecordBatch::try_new(schema, vec![Arc::new(values)])?)
            }
        });
        QueryResult::Stream {
            schema,
            batches: batches.boxed(),
            memory: None,
        }
    }

    /// The query is the number of batches to return.
    async fn start(address: &str, idle_timeout: Duration) -> (Arc<HttpServer>, Arc<Counters>) {
        let mut auth = MockSqlAuthService::new();
        auth.expect_authenticate().return_const(Ok(None));
        let counters = Arc::new(Counters::default());
        let service_counters = counters.clone();
        let mut service = MockSqlService::new();
        service
            .expect_exec_query_with_context()
            .returning(move |context, query| {
                service_counters
                    .streamed
                    .fetch_add(context.stream_result as usize, Ordering::SeqCst);
                Ok(numbered(query.parse().unwrap(), service_counters.clone()))
            });
        let server = HttpServer::new(
            address.to_string(),
            Arc::new(auth),
            Arc::new(service),
            Duration::from_secs(1),
            Duration::from_secs(60),
            Duration::from_secs(60),
            0,
            64 << 20,
            64 << 20,
            0,
            idle_timeout,
        );
        let running = server.clone();
        cube_ext::spawn(async move { running.run_server().await });
        (server, counters)
    }

    fn query(batches: usize, stream_window: u32, format: QueryResultFormat) -> HttpCommand {
        HttpCommand::Query {
            query: batches.to_string(),
            inline_tables: vec![],
            trace_obj: None,
            parameters: None,
            response_format: format,
            dialect: SqlDialect::Legacy,
            stream_window,
        }
    }

    struct Client(WebSocketStream<MaybeTlsStream<TcpStream>>);

    impl Client {
        async fn connect(address: &str) -> Self {
            loop {
                if let Ok((socket, _)) = connect_async(format!("ws://{}/ws", address)).await {
                    return Self(socket);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        async fn send(&mut self, message_id: u32, command: HttpCommand) {
            self.send_from(Some("c"), message_id, command).await;
        }

        async fn send_from(
            &mut self,
            connection_id: Option<&str>,
            message_id: u32,
            command: HttpCommand,
        ) {
            let message = HttpMessage {
                message_id,
                connection_id: connection_id.map(|id| id.to_string()),
                command,
            };
            self.0.send(Message::binary(message.bytes())).await.unwrap();
        }

        async fn query(&mut self, message_id: u32, batches: usize, stream_window: u32) {
            let command = query(batches, stream_window, QueryResultFormat::Arrow);
            self.send(message_id, command).await;
        }

        async fn control(&mut self, message_id: u32, credit: u32, cancel: bool) {
            self.send(message_id, HttpCommand::ResultControl { credit, cancel })
                .await;
        }

        /// Numbers of the batches in the next message and whether it's the last one, or an error.
        async fn next(&mut self) -> (u32, Result<(Vec<i64>, bool), String>) {
            let next = tokio::time::timeout(Duration::from_secs(20), self.0.next());
            let data = next.await.unwrap().unwrap().unwrap().into_data();
            let message = root_as_http_message(&data).unwrap();
            let id = message.message_id();
            if let Some(error) = message.command_as_http_error() {
                return (id, Err(error.error().unwrap().to_string()));
            }
            let result = message.command_as_http_query_result().unwrap();
            let arrow = result.data_as_http_query_result_arrow().unwrap();
            let batches = IpcReader::try_new(Cursor::new(arrow.data().bytes()), None).unwrap();
            let numbers = batches.map(|batch| {
                let batch = batch.unwrap();
                let values = batch.column(0).as_any().downcast_ref::<Int64Array>();
                values.unwrap().value(0)
            });
            (id, Ok((numbers.collect(), arrow.is_last())))
        }

        async fn assert_silent(&mut self) {
            let next = tokio::time::timeout(Duration::from_millis(300), self.0.next());
            assert!(next.await.is_err());
        }
    }

    async fn wait_until_dropped(counters: &Counters) {
        for _ in 0..500 {
            if counters.live.load(Ordering::SeqCst) == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("The query still runs");
    }

    #[tokio::test]
    async fn slow_clients_hold_the_query_back() {
        let address = "127.0.0.1:23041";
        let (server, counters) = start(address, Duration::from_secs(60)).await;
        let mut client = Client::connect(address).await;

        client.query(1, 6, 2).await;
        for i in 0..2 {
            assert_eq!(client.next().await, (1, Ok((vec![i], false))));
        }
        client.assert_silent().await;
        assert!(counters.made.load(Ordering::SeqCst) <= 3);

        // The connection still serves others.
        client.query(2, 0, 2).await;
        assert_eq!(client.next().await, (2, Ok((vec![], true))));

        client.control(1, 1, false).await;
        assert_eq!(client.next().await, (1, Ok((vec![2], false))));
        client.assert_silent().await;

        // No more than the window, whatever the client asks for.
        client.control(1, u32::MAX, false).await;
        for i in 3..5 {
            assert_eq!(client.next().await, (1, Ok((vec![i], false))));
        }
        client.assert_silent().await;
        client.control(1, 2, false).await;
        assert_eq!(client.next().await, (1, Ok((vec![5], false))));
        assert_eq!(client.next().await, (1, Ok((vec![], true))));
        // Late messages about a finished result change nothing.
        client.control(1, 1, true).await;

        // Clients that don't ask for a stream get one message.
        client.query(3, 6, 0).await;
        assert_eq!(client.next().await, (3, Ok(((0..6).collect(), true))));

        // Neither do those that can't get one: they don't identify their connection, or want
        // another format.
        let command = query(3, 2, QueryResultFormat::Arrow);
        client.send_from(None, 4, command).await;
        assert_eq!(client.next().await, (4, Ok(((0..3).collect(), true))));
        client.send(5, query(3, 2, QueryResultFormat::Legacy)).await;
        let data = client.0.next().await.unwrap().unwrap().into_data();
        let message = root_as_http_message(&data).unwrap();
        assert!(message.command_as_http_result_set().is_some());

        // The service knows which results are read in parts.
        assert_eq!(counters.started.load(Ordering::SeqCst), 5);
        assert_eq!(counters.streamed.load(Ordering::SeqCst), 2);
        server.stop_processing().await;
    }

    #[tokio::test]
    async fn queries_stop_with_their_client() {
        let address = "127.0.0.1:23042";
        let (server, counters) = start(address, Duration::from_secs(60)).await;
        let mut client = Client::connect(address).await;

        client.query(1, 1000, 1).await;
        assert_eq!(client.next().await, (1, Ok((vec![0], false))));
        client.control(1, 0, true).await;
        let (id, result) = client.next().await;
        assert_eq!(id, 1);
        assert!(result.unwrap_err().contains("cancelled"));
        wait_until_dropped(&counters).await;

        client.query(2, 1000, 1).await;
        assert_eq!(client.next().await, (2, Ok((vec![0], false))));
        drop(client);
        wait_until_dropped(&counters).await;

        // The same query runs again for a client that comes back.
        let mut client = Client::connect(address).await;
        client.query(2, 1000, 1).await;
        assert_eq!(client.next().await, (2, Ok((vec![0], false))));
        server.stop_processing().await;
    }

    #[tokio::test]
    async fn clients_can_reconnect_before_the_first_part() {
        let address = "127.0.0.1:23044";
        let (server, counters) = start(address, Duration::from_secs(60)).await;
        let hold = counters.hold.write().await;
        let mut client = Client::connect(address).await;
        client.query(1, 2, 2).await;
        while counters.started.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(client);

        let mut client = Client::connect(address).await;
        client.query(1, 2, 2).await;
        // The answer to a later query shows that the server has taken the earlier one.
        client.query(2, 0, 2).await;
        assert_eq!(client.next().await, (2, Ok((vec![], true))));
        drop(hold);

        for i in 0..2 {
            assert_eq!(client.next().await, (1, Ok((vec![i], false))));
        }
        client.control(1, 1, false).await;
        assert_eq!(client.next().await, (1, Ok((vec![], true))));
        // One for each message id.
        assert_eq!(counters.started.load(Ordering::SeqCst), 2);
        server.stop_processing().await;
    }

    #[tokio::test]
    async fn abandoned_results_time_out() {
        let address = "127.0.0.1:23043";
        let (server, counters) = start(address, Duration::from_millis(500)).await;
        let mut client = Client::connect(address).await;

        client.query(1, 1000, 1).await;
        assert_eq!(client.next().await, (1, Ok((vec![0], false))));
        assert!(client.next().await.1.unwrap_err().contains("has not read"));
        wait_until_dropped(&counters).await;
        server.stop_processing().await;
    }
}
