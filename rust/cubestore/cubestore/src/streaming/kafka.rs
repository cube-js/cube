use crate::config::injection::DIService;
use crate::metastore::table::StreamOffset;
use crate::metastore::Column;
use crate::queryplanner::metadata_cache::MetadataCacheFactory;
use crate::streaming::kafka_post_processing::{KafkaPostProcessPlan, KafkaPostProcessPlanner};
use crate::streaming::traffic_sender::TrafficSender;
use crate::streaming::{parse_json_payload_and_key, StreamingSource};
use crate::table::{Row, TableValue};
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::array::ArrayRef;
use futures::Stream;
use json::object::Object;
use json::JsonValue;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Clone)]
pub struct KafkaStreamingSource {
    table_id: u64,
    unique_key_columns: Vec<Column>,
    columns: Vec<Column>,
    seq_column_index: usize,
    user: Option<String>,
    password: Option<String>,
    topic: String,
    host: String,
    offset: Option<StreamOffset>,
    partition: usize,
    kafka_client: Arc<dyn KafkaClientService>,
    use_ssl: bool,
    post_processing_plan: Option<KafkaPostProcessPlan>,
    trace_obj: Option<String>,
}

impl KafkaStreamingSource {
    pub async fn try_new(
        table_id: u64,
        unique_key_columns: Vec<Column>,
        seq_column: Column,
        columns: Vec<Column>,
        user: Option<String>,
        password: Option<String>,
        topic: String,
        host: String,
        select_statement: Option<String>,
        source_columns: Option<Vec<Column>>,
        offset: Option<StreamOffset>,
        partition: usize,
        kafka_client: Arc<dyn KafkaClientService>,
        use_ssl: bool,
        trace_obj: Option<String>,
        metadata_cache_factory: Arc<dyn MetadataCacheFactory>,
    ) -> Result<Self, CubeError> {
        let (post_processing_plan, columns, unique_key_columns, seq_column_index) =
            if let Some(select_statement) = select_statement {
                let planner = KafkaPostProcessPlanner::new(
                    topic.clone(),
                    unique_key_columns.clone(),
                    seq_column,
                    columns.clone(),
                    source_columns,
                    metadata_cache_factory.clone(),
                );
                let plan = planner
                    .build(select_statement.clone(), metadata_cache_factory)
                    .await?;
                let columns = plan.source_columns().clone();
                let seq_column_index = plan.source_seq_column_index();
                let unique_columns = plan.source_unique_columns().clone();
                (Some(plan), columns, unique_columns, seq_column_index)
            } else {
                let seq_column_index = seq_column.get_index();
                (None, columns, unique_key_columns, seq_column_index)
            };

        Ok(KafkaStreamingSource {
            table_id,
            unique_key_columns,
            columns,
            seq_column_index,
            user,
            password,
            topic,
            host,
            offset,
            partition,
            kafka_client,
            use_ssl,
            post_processing_plan,
            trace_obj,
        })
    }
}

/// Where a stream starts reading a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaOffset {
    Beginning,
    End,
    Offset(i64),
}

#[async_trait]
pub trait KafkaClientService: DIService + Send + Sync {
    async fn create_message_stream(
        &self,
        table_id: u64,
        topic: String,
        partition: i32,
        offset: KafkaOffset,
        hosts: Vec<String>,
        user: &Option<String>,
        password: &Option<String>,
        use_ssl: bool,
        to_row: Arc<dyn Fn(KafkaMessage) -> Result<Option<Row>, CubeError> + Send + Sync>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>>, CubeError>;

    async fn calulate_lag(
        &self,
        _topic: String,
        _partition: i32,
        _current_seq: i64,
    ) -> Option<i64> {
        None
    }
}

pub enum KafkaMessage<'a> {
    Record {
        key: Option<&'a [u8]>,
        payload: Option<&'a [u8]>,
        offset: i64,
    },
    MockMessage {
        key: Option<String>,
        payload: Option<String>,
        offset: i64,
    },
}

impl<'a> KafkaMessage<'a> {
    pub fn key(&self) -> Option<&[u8]> {
        match self {
            KafkaMessage::Record { key, .. } => *key,
            KafkaMessage::MockMessage { key, .. } => key.as_ref().map(|k| k.as_bytes()),
        }
    }

    pub fn payload(&self) -> Option<&[u8]> {
        match self {
            KafkaMessage::Record { payload, .. } => *payload,
            KafkaMessage::MockMessage { payload, .. } => payload.as_ref().map(|k| k.as_bytes()),
        }
    }

    pub fn offset(&self) -> i64 {
        match self {
            KafkaMessage::Record { offset, .. } => *offset,
            KafkaMessage::MockMessage { offset, .. } => *offset,
        }
    }
}

#[cfg(not(target_os = "windows"))]
mod client {
    use super::{KafkaClientService, KafkaMessage, KafkaOffset};
    use crate::config::ConfigObj;
    use crate::streaming::kafka_consumer::{self, SharedConsumer, WeakConsumer};
    use crate::table::Row;
    use crate::CubeError;
    use async_trait::async_trait;
    use futures::{stream, Stream};
    use std::collections::{HashMap, VecDeque};
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    const SEEK_TIMEOUT: Duration = Duration::from_secs(60);
    const RETRIABLE_ERROR_BACKOFF: Duration = Duration::from_secs(1);
    /// How long polls may keep failing with retriable errors before the stream fails.
    const RETRIABLE_ERROR_LIMIT: Duration = Duration::from_secs(60);

    /// Consumers of the live streams by topic and partition, for lag requests. Weak: the row
    /// stream owns its consumer.
    type Consumers = Arc<Mutex<HashMap<(String, i32), WeakConsumer>>>;

    pub struct KafkaClientServiceImpl {
        config_obj: Arc<dyn ConfigObj>,
        consumers: Consumers,
    }

    impl KafkaClientServiceImpl {
        pub fn new(config_obj: Arc<dyn ConfigObj>) -> Arc<Self> {
            Arc::new(KafkaClientServiceImpl {
                config_obj,
                consumers: Arc::new(Mutex::new(HashMap::new())),
            })
        }
    }

    /// Unregisters and closes the consumer when the row stream that owns it is dropped.
    struct StreamConsumer {
        consumer: SharedConsumer,
        key: (String, i32),
        consumers: Consumers,
    }

    impl Drop for StreamConsumer {
        fn drop(&mut self) {
            let mut consumers = self.consumers.lock().unwrap();
            // A newer stream of the same partition may have replaced the entry.
            if consumers
                .get(&self.key)
                .is_some_and(|c| c.ptr_eq(&Arc::downgrade(&self.consumer)))
            {
                consumers.remove(&self.key);
            }
            drop(consumers);
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    runtime.spawn(kafka_consumer::close(self.consumer.clone()));
                }
                Err(_) => log::warn!(
                    "Kafka consumer for topic '{}' partition {} is dropped outside of a runtime and is not closed",
                    self.key.0,
                    self.key.1
                ),
            }
        }
    }

    #[async_trait]
    impl KafkaClientService for KafkaClientServiceImpl {
        async fn create_message_stream(
            &self,
            _table_id: u64,
            topic: String,
            partition: i32,
            offset: KafkaOffset,
            hosts: Vec<String>,
            user: &Option<String>,
            password: &Option<String>,
            use_ssl: bool,
            to_row: Arc<dyn Fn(KafkaMessage) -> Result<Option<Row>, CubeError> + Send + Sync>,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>>, CubeError> {
            let props = kafka_consumer::consumer_props(&hosts, user, password, use_ssl);
            let consumer = kafka_consumer::create(&props).map_err(|e| {
                CubeError::user(format!(
                    "Error during creating kafka stream consumer: {}",
                    kafka_consumer::error_chain(&e)
                ))
            })?;
            let guard = StreamConsumer {
                consumer: consumer.clone(),
                key: (topic.clone(), partition),
                consumers: self.consumers.clone(),
            };

            let seek_error = |e: String| {
                CubeError::user(format!(
                    "Error during kafka seek operation for topic '{}' partition {} to {:?} offset: {}",
                    &topic, partition, offset, e
                ))
            };
            tokio::time::timeout(
                SEEK_TIMEOUT,
                kafka_consumer::assign_and_seek(&consumer, &topic, partition, offset),
            )
            .await
            .map_err(|_| seek_error(format!("timed out after {:?}", SEEK_TIMEOUT)))?
            .map_err(seek_error)?;

            self.consumers
                .lock()
                .unwrap()
                .insert(guard.key.clone(), Arc::downgrade(&consumer));

            let config_obj = self.config_obj.clone();
            Ok(Box::pin(stream::unfold(
                (guard, VecDeque::new()),
                move |(guard, mut buffer)| {
                    let to_row = to_row.clone();
                    let config_obj = config_obj.clone();
                    async move {
                        let mut failing_since: Option<Instant> = None;
                        loop {
                            let record = match buffer.pop_front() {
                                Some(record) => record,
                                None => match kafka_consumer::poll(&guard.consumer).await {
                                    Ok(records) => {
                                        failing_since = None;
                                        buffer.extend(records);
                                        continue;
                                    }
                                    Err(e)
                                        if e.is_retriable_error()
                                            && failing_since
                                                .get_or_insert_with(Instant::now)
                                                .elapsed()
                                                < RETRIABLE_ERROR_LIMIT =>
                                    {
                                        log::warn!(
                                            "Retrying after error during fetching kafka message: {}",
                                            kafka_consumer::error_chain(&e)
                                        );
                                        tokio::time::sleep(RETRIABLE_ERROR_BACKOFF).await;
                                        continue;
                                    }
                                    Err(e) => {
                                        let e = CubeError::user(format!(
                                            "Error during fetching kafka message: {}",
                                            kafka_consumer::error_chain(&e)
                                        ));
                                        break Some((Err(e), (guard, buffer)));
                                    }
                                },
                            };
                            let mut row = to_row(KafkaMessage::Record {
                                key: record.key().map(|k| k.as_slice()),
                                payload: record.value().map(|v| v.as_slice()),
                                offset: record.offset(),
                            });
                            if config_obj.skip_kafka_parsing_errors() {
                                if let Err(e) = &row {
                                    log::error!(
                                        "Skipping parsing kafka message due to error: {}",
                                        e
                                    );
                                    row = Ok(None);
                                }
                            }
                            match row {
                                Ok(None) => continue,
                                Ok(Some(row)) => break Some((Ok(row), (guard, buffer))),
                                Err(e) => break Some((Err(e), (guard, buffer))),
                            }
                        }
                    }
                },
            )))
        }

        async fn calulate_lag(
            &self,
            topic: String,
            partition: i32,
            current_seq: i64,
        ) -> Option<i64> {
            let consumer = self
                .consumers
                .lock()
                .unwrap()
                .get(&(topic.clone(), partition))?
                .upgrade()?;
            // Must exceed the consumer's `fetch.max.wait.ms` (500ms by default): the broker
            // serves requests on a connection serially, so this request can wait behind an
            // in-flight long-poll Fetch.
            let timeout = Duration::from_millis(self.config_obj.streaming_lag_timeout_ms());
            match kafka_consumer::end_offset(&consumer, &topic, partition, timeout).await {
                Ok(last_offset) => last_offset.map(|lo| lo - current_seq),
                Err(e) => {
                    log::error!(
                        "KafraService: Error while fetching last_offset: {}",
                        kafka_consumer::error_chain(&e)
                    );
                    None
                }
            }
        }
    }
}

// The Kafka client does not support Windows.
#[cfg(target_os = "windows")]
mod client {
    use super::{KafkaClientService, KafkaMessage, KafkaOffset};
    use crate::config::ConfigObj;
    use crate::table::Row;
    use crate::CubeError;
    use async_trait::async_trait;
    use futures::Stream;
    use std::pin::Pin;
    use std::sync::Arc;

    pub struct KafkaClientServiceImpl;

    impl KafkaClientServiceImpl {
        pub fn new(_config_obj: Arc<dyn ConfigObj>) -> Arc<Self> {
            Arc::new(KafkaClientServiceImpl)
        }
    }

    #[async_trait]
    impl KafkaClientService for KafkaClientServiceImpl {
        async fn create_message_stream(
            &self,
            _table_id: u64,
            _topic: String,
            _partition: i32,
            _offset: KafkaOffset,
            _hosts: Vec<String>,
            _user: &Option<String>,
            _password: &Option<String>,
            _use_ssl: bool,
            _to_row: Arc<dyn Fn(KafkaMessage) -> Result<Option<Row>, CubeError> + Send + Sync>,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>>, CubeError> {
            Err(CubeError::user(
                "Kafka streaming is not supported on Windows".to_string(),
            ))
        }
    }
}

pub use client::KafkaClientServiceImpl;

crate::di_service!(KafkaClientServiceImpl, [KafkaClientService]);

#[async_trait]
impl StreamingSource for KafkaStreamingSource {
    async fn row_stream(
        &self,
        _columns: Vec<Column>,
        _seq_column: Column,
        initial_seq_value: Option<i64>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>>, CubeError> {
        let column_to_move = self.columns.clone();
        let unique_key_columns = self.unique_key_columns.clone();
        let seq_column_index_to_move = self.seq_column_index;
        let traffic_sender = TrafficSender::new(self.trace_obj.clone());
        let hosts = self
            .host
            .clone()
            .split(",")
            .filter(|s| !s.is_empty())
            .map(|s| s.trim().to_string())
            .collect();
        let stream = self
            .kafka_client
            .create_message_stream(
                self.table_id,
                self.topic.clone(),
                self.partition as i32,
                initial_seq_value
                    .map(|seq| KafkaOffset::Offset(seq))
                    .unwrap_or(
                        self.offset
                            .as_ref()
                            .map(|o| match o {
                                StreamOffset::Earliest => KafkaOffset::Beginning,
                                StreamOffset::Latest => KafkaOffset::End,
                            })
                            .unwrap_or(KafkaOffset::End),
                    ),
                hosts,
                &self.user,
                &self.password,
                self.use_ssl,
                Arc::new(move |m| -> Result<_, _> {
                    if let Some(payload_str) = m.payload().map(|p| String::from_utf8_lossy(p)) {
                        traffic_sender.process_event(payload_str.len() as u64)?;
                        let payload = json::parse(payload_str.as_ref()).map_err(|e| {
                            CubeError::user(format!("Can't parse '{}' payload: {}", payload_str, e))
                        })?;
                        // Kafka can store additional metadata in suffix that contains information about window size for example
                        // Another use case is streams would usually don't have any keys
                        let mut key = JsonValue::Object(Object::new());
                        if let Some(key_str) = m.key().map(|p| String::from_utf8_lossy(p)) {
                            if key_str.starts_with("{") {
                                if let Some(last_brace) = key_str.find("}") {
                                    key = json::parse(&key_str.as_ref()[0..last_brace + 1])
                                        .map_err(|e| {
                                            CubeError::user(format!(
                                                "Can't parse '{}' key: {}",
                                                key_str, e
                                            ))
                                        })?;
                                }
                            }
                        }

                        let mut values = parse_json_payload_and_key(
                            &column_to_move,
                            &unique_key_columns,
                            payload,
                            &key,
                        )
                        .map_err(|e| {
                            CubeError::user(format!(
                                "Can't parse kafka row with '{}' key and '{}' payload: {}",
                                key, payload_str, e
                            ))
                        })?;
                        values[seq_column_index_to_move] = TableValue::Int(m.offset());
                        Ok(Some(Row::new(values)))
                    } else {
                        Ok(None)
                    }
                }),
            )
            .await?;

        Ok(stream)
    }

    async fn apply_post_processing(&self, data: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, CubeError> {
        if let Some(post_processing_plan) = &self.post_processing_plan {
            post_processing_plan.apply(data).await
        } else {
            Ok(data)
        }
    }
    fn reports_lag(&self) -> bool {
        // No Kafka client on Windows.
        cfg!(not(target_os = "windows"))
    }

    async fn calulate_lag(&self, current_seq: i64) -> Option<i64> {
        self.kafka_client
            .calulate_lag(self.topic.clone(), self.partition as i32, current_seq)
            .await
    }

    fn source_columns(&self) -> &Vec<Column> {
        &self.columns
    }

    fn source_seq_column_index(&self) -> usize {
        self.seq_column_index
    }

    fn validate_table_location(&self) -> Result<(), CubeError> {
        // TODO
        // self.query(None)?;
        Ok(())
    }
}

/// Runs against a real broker: set `TEST_KAFKA_HOST` (and optionally `TEST_KAFKA_USER`,
/// `TEST_KAFKA_PASS`, `TEST_KAFKA_USE_SSL=true`). Skipped otherwise.
#[cfg(all(test, not(target_os = "windows")))]
mod broker_tests {
    use super::*;
    use crate::config::Config;
    use confluent_kafka::common::serialization::StringSerializer;
    use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};
    use futures::StreamExt;
    use std::env;
    use std::time::Duration;

    struct Broker {
        hosts: Vec<String>,
        user: Option<String>,
        password: Option<String>,
        use_ssl: bool,
    }

    impl Broker {
        fn from_env() -> Option<Self> {
            let hosts = env::var("TEST_KAFKA_HOST").ok()?;
            Some(Broker {
                hosts: hosts.split(',').map(|s| s.to_string()).collect(),
                user: env::var("TEST_KAFKA_USER").ok(),
                password: env::var("TEST_KAFKA_PASS").ok(),
                use_ssl: env::var("TEST_KAFKA_USE_SSL").is_ok_and(|v| v == "true"),
            })
        }

        async fn produce(&self, topic: &str, ids: std::ops::Range<i64>) {
            let mut props = crate::streaming::kafka_consumer::consumer_props(
                &self.hosts,
                &self.user,
                &self.password,
                self.use_ssl,
            );
            props.remove("group.protocol");
            props.remove("enable.auto.commit");
            let producer = KafkaProducer::<String, String>::new(
                ProducerConfig::new(&props).unwrap(),
                StringSerializer::new(),
                StringSerializer::new(),
            )
            .unwrap();
            for id in ids {
                let record = ProducerRecord::with_partition_key(
                    topic.to_string(),
                    Some(0),
                    Some(format!("{{\"ID\":{}}}", id)),
                    Some(format!("{{\"VALUE\":\"v{}\"}}", id)),
                )
                .unwrap();
                producer.send(record).await.unwrap().get().await.unwrap();
            }
            producer.close().await.unwrap();
        }

        async fn stream(
            &self,
            client: &Arc<KafkaClientServiceImpl>,
            topic: &str,
            offset: KafkaOffset,
        ) -> Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>> {
            client
                .create_message_stream(
                    1,
                    topic.to_string(),
                    0,
                    offset,
                    self.hosts.clone(),
                    &self.user,
                    &self.password,
                    self.use_ssl,
                    Arc::new(|m| {
                        Ok(Some(Row::new(vec![
                            TableValue::Int(m.offset()),
                            TableValue::String(
                                String::from_utf8_lossy(m.key().unwrap()).to_string(),
                            ),
                            TableValue::String(
                                String::from_utf8_lossy(m.payload().unwrap()).to_string(),
                            ),
                        ])))
                    }),
                )
                .await
                .unwrap()
        }
    }

    async fn take(
        stream: &mut Pin<Box<dyn Stream<Item = Result<Row, CubeError>> + Send>>,
        count: usize,
    ) -> Vec<Row> {
        let mut rows = Vec::new();
        while rows.len() < count {
            let row = tokio::time::timeout(Duration::from_secs(60), stream.next())
                .await
                .expect("timed out waiting for a kafka message")
                .expect("stream ended");
            rows.push(row.unwrap());
        }
        rows
    }

    fn row(id: i64) -> Row {
        Row::new(vec![
            TableValue::Int(id),
            TableValue::String(format!("{{\"ID\":{}}}", id)),
            TableValue::String(format!("{{\"VALUE\":\"v{}\"}}", id)),
        ])
    }

    #[tokio::test]
    async fn wrong_password_fails_stream_creation() {
        let Some(broker) = Broker::from_env().filter(|b| b.user.is_some()) else {
            println!("TEST_KAFKA_HOST and TEST_KAFKA_USER are not set, skipping");
            return;
        };
        let config = Config::test("kafka_wrong_password_fails_stream_creation");
        let client = KafkaClientServiceImpl::new(config.config_obj());
        let result = client
            .create_message_stream(
                1,
                "cubestore_test_wrong_password".to_string(),
                0,
                KafkaOffset::Beginning,
                broker.hosts.clone(),
                &broker.user,
                &Some(format!("{}-wrong", broker.password.unwrap_or_default())),
                broker.use_ssl,
                Arc::new(|_| Ok(None)),
            )
            .await;
        let error = result.err().expect("stream creation should fail").message;
        assert!(
            error.starts_with("Error during kafka seek operation"),
            "{}",
            error
        );
    }

    #[tokio::test]
    async fn unknown_partition_fails_stream_creation() {
        let Some(broker) = Broker::from_env() else {
            println!("TEST_KAFKA_HOST is not set, skipping");
            return;
        };
        let topic = format!("cubestore_test_unknown_partition_{}", std::process::id());
        broker.produce(&topic, 0..1).await;
        let config = Config::test("kafka_unknown_partition_fails_stream_creation");
        let client = KafkaClientServiceImpl::new(config.config_obj());
        let result = client
            .create_message_stream(
                1,
                topic,
                7,
                KafkaOffset::Offset(0),
                broker.hosts.clone(),
                &broker.user,
                &broker.password,
                broker.use_ssl,
                Arc::new(|_| Ok(None)),
            )
            .await;
        let error = result.err().expect("stream creation should fail").message;
        assert!(error.ends_with("unknown topic or partition"), "{}", error);
    }

    #[tokio::test]
    async fn stream_from_real_broker() {
        let Some(broker) = Broker::from_env() else {
            println!("TEST_KAFKA_HOST is not set, skipping");
            return;
        };
        let topic = format!(
            "cubestore_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let config = Config::test("kafka_stream_from_real_broker");
        let client = KafkaClientServiceImpl::new(config.config_obj());

        broker.produce(&topic, 0..20).await;

        let mut stream = broker.stream(&client, &topic, KafkaOffset::Beginning).await;
        assert_eq!(
            take(&mut stream, 20).await,
            (0..20).map(row).collect::<Vec<_>>()
        );
        drop(stream);

        let mut stream = broker
            .stream(&client, &topic, KafkaOffset::Offset(15))
            .await;
        assert_eq!(
            take(&mut stream, 5).await,
            (15..20).map(row).collect::<Vec<_>>()
        );
        assert_eq!(client.calulate_lag(topic.clone(), 0, 14).await, Some(6));
        drop(stream);

        let mut stream = broker.stream(&client, &topic, KafkaOffset::End).await;
        broker.produce(&topic, 20..22).await;
        assert_eq!(
            take(&mut stream, 2).await,
            (20..22).map(row).collect::<Vec<_>>()
        );
        assert_eq!(client.calulate_lag(topic.clone(), 0, 21).await, Some(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metastore::{Column, ColumnType};
    use crate::queryplanner::query_executor::batches_to_dataframe;
    use crate::queryplanner::{sql_to_rel_options, try_make_memory_data_source};
    use crate::sql::MySqlDialectWithBackTicks;
    use crate::streaming::topic_table_provider::TopicTableProvider;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::TableProvider;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::parser::Statement as DFStatement;
    use datafusion::sql::planner::SqlToRel;
    use sqlparser::parser::Parser;
    use sqlparser::tokenizer::Tokenizer;

    async fn run_single_value_query(select_statement: &str) -> TableValue {
        let dialect = &MySqlDialectWithBackTicks {};
        let mut tokenizer = Tokenizer::new(dialect, &select_statement);
        let tokens = tokenizer.tokenize().unwrap();
        let statement = Parser::new(dialect)
            .with_tokens(tokens)
            .parse_statement()
            .unwrap();

        let provider = TopicTableProvider::new("t".to_string(), &vec![]);
        let query_planner = SqlToRel::new_with_options(&provider, sql_to_rel_options());

        let logical_plan = query_planner
            .statement_to_plan(DFStatement::Statement(Box::new(statement.clone())))
            .unwrap();
        let plan_ctx = Arc::new(SessionContext::new());
        let phys_plan = plan_ctx
            .state()
            .create_physical_plan(&logical_plan)
            .await
            .unwrap();

        let batches = collect(phys_plan, plan_ctx.task_ctx()).await.unwrap();
        let res = batches_to_dataframe(batches).unwrap();
        res.get_rows()[0].values()[0].clone()
    }

    async fn run_array_query(select_statement: &str, input: Vec<String>) -> Vec<Row> {
        let provider = TopicTableProvider::new(
            "t".to_string(),
            &vec![Column::new("a".to_string(), ColumnType::String, 0)],
        );
        let schema = provider.schema();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(input))]).unwrap();
        let memery_input = vec![vec![batch]];
        let inp = try_make_memory_data_source(&memery_input, schema.clone(), None).unwrap();

        let dialect = &MySqlDialectWithBackTicks {};
        let mut tokenizer = Tokenizer::new(dialect, &select_statement);
        let tokens = tokenizer.tokenize().unwrap();
        let statement = Parser::new(dialect)
            .with_tokens(tokens)
            .parse_statement()
            .unwrap();

        let query_planner = SqlToRel::new_with_options(&provider, sql_to_rel_options());

        let logical_plan = query_planner
            .statement_to_plan(DFStatement::Statement(Box::new(statement.clone())))
            .unwrap();
        let plan_ctx = Arc::new(SessionContext::new());
        let phys_plan = plan_ctx
            .state()
            .create_physical_plan(&logical_plan)
            .await
            .unwrap();
        let phys_plan = phys_plan.with_new_children(vec![inp]).unwrap();

        let batches = collect(phys_plan, plan_ctx.task_ctx()).await.unwrap();
        let res = batches_to_dataframe(batches).unwrap();
        res.get_rows().to_vec()
    }

    fn assert_timestamp_val(v: &TableValue, expected: &str) {
        match v {
            TableValue::Timestamp(v) => {
                assert_eq!(&v.to_string(), expected);
            }
            _ => {
                assert!(false);
            }
        }
    }

    #[tokio::test]
    async fn test_scalar_parse_timestamp() {
        let select_statement = "SELECT PARSE_TIMESTAMP('2023-06-05T03:00:00.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-05T03:00:00.300Z",
        );

        let select_statement =
            "SELECT PARSE_TIMESTAMP('2023-06-05 03:00:00', 'yyyy-MM-dd HH:mm:ss')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-05T03:00:00.000Z",
        );

        let select_statement = "SELECT PARSE_TIMESTAMP('2023-06-05T06:12:23', 'yyyy-MM-dd''T''HH:mm:ss', 'Europe/Istanbul')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-05T03:12:23.000Z",
        );
    }

    #[tokio::test]
    async fn test_array_parse_timestamp() {
        let select_statement = "SELECT PARSE_TIMESTAMP(a, 'yyyy-MM-dd''T''HH:mm:ss', 'UTC') from t";
        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05T06:12:23".to_string(),
                "2023-06-05T06:12:25".to_string(),
                "2023-06-05T06:12:27".to_string(),
            ],
        )
        .await;

        assert_timestamp_val(&res[0].values()[0], "2023-06-05T06:12:23.000Z");
        assert_timestamp_val(&res[1].values()[0], "2023-06-05T06:12:25.000Z");
        assert_timestamp_val(&res[2].values()[0], "2023-06-05T06:12:27.000Z");

        let select_statement =
            "SELECT PARSE_TIMESTAMP(a, 'yyyy-MM-dd HH:mm:ss', 'Europe/Istanbul') from t";
        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05 06:12:23".to_string(),
                "2023-06-05 06:12:25".to_string(),
                "2023-06-05 06:12:27".to_string(),
            ],
        )
        .await;

        assert_timestamp_val(&res[0].values()[0], "2023-06-05T03:12:23.000Z");
        assert_timestamp_val(&res[1].values()[0], "2023-06-05T03:12:25.000Z");
        assert_timestamp_val(&res[2].values()[0], "2023-06-05T03:12:27.000Z");
    }

    #[tokio::test]
    async fn test_scalar_convert_tz() {
        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP('2023-06-05T03:00:00.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC'), 'UTC', 'UTC')";

        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-05T03:00:00.300Z",
        );

        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP('2023-06-05T03:12:23.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC'), 'UTC', 'Europe/Istanbul')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-05T06:12:23.300Z",
        );

        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP('2023-06-05T03:12:23.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC'), 'Asia/Krasnoyarsk', 'Europe/Istanbul')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2023-06-04T23:12:23.300Z",
        );

        // tzdb 2026b-2026e cancel the 2026-11-01 fall-back; a stale bundled tzdb is an hour off.
        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP('2026-11-02T12:00:00.000Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC'), 'UTC', 'America/Vancouver')";
        assert_timestamp_val(
            &run_single_value_query(select_statement).await,
            "2026-11-02T05:00:00.000Z",
        );
    }

    #[tokio::test]
    async fn test_array_convert_tz() {
        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP(a, 'yyyy-MM-dd''T''HH:mm:ss', 'UTC'), 'UTC', 'UTC') from t";
        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05T06:12:23".to_string(),
                "2023-06-05T06:12:25".to_string(),
                "2023-06-05T06:12:27".to_string(),
            ],
        )
        .await;

        assert_timestamp_val(&res[0].values()[0], "2023-06-05T06:12:23.000Z");
        assert_timestamp_val(&res[1].values()[0], "2023-06-05T06:12:25.000Z");
        assert_timestamp_val(&res[2].values()[0], "2023-06-05T06:12:27.000Z");

        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP(a, 'yyyy-MM-dd HH:mm:ss', 'UTC'), 'UTC', 'Europe/Istanbul') from t";
        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05 06:12:23".to_string(),
                "2023-06-05 06:12:25".to_string(),
                "2023-06-05 06:12:27".to_string(),
            ],
        )
        .await;

        assert_timestamp_val(&res[0].values()[0], "2023-06-05T09:12:23.000Z");
        assert_timestamp_val(&res[1].values()[0], "2023-06-05T09:12:25.000Z");
        assert_timestamp_val(&res[2].values()[0], "2023-06-05T09:12:27.000Z");

        let select_statement = "SELECT CONVERT_TZ_KSQL(PARSE_TIMESTAMP(a, 'yyyy-MM-dd HH:mm:ss', 'UTC'), 'Europe/Istanbul', 'Asia/Krasnoyarsk') from t";
        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05 06:12:23".to_string(),
                "2023-06-05 06:12:25".to_string(),
                "2023-06-05 06:12:27".to_string(),
            ],
        )
        .await;

        assert_timestamp_val(&res[0].values()[0], "2023-06-05T10:12:23.000Z");
        assert_timestamp_val(&res[1].values()[0], "2023-06-05T10:12:25.000Z");
        assert_timestamp_val(&res[2].values()[0], "2023-06-05T10:12:27.000Z");
    }

    #[tokio::test]
    async fn test_scalar_format_timestamp() {
        let select_statement = "SELECT \
                                FORMAT_TIMESTAMP(\
                                        CONVERT_TZ_KSQL(\
                                            PARSE_TIMESTAMP('2023-06-05T03:00:00.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC')\
                                        , 'UTC', 'UTC')\
                                     , 'yyyy-MM-dd HH:mm:ss')";

        let res = &run_single_value_query(select_statement).await;
        assert_eq!(res, &TableValue::String("2023-06-05 03:00:00".to_string()));

        let select_statement = "SELECT \
                                FORMAT_TIMESTAMP(\
                                        CONVERT_TZ_KSQL(\
                                            PARSE_TIMESTAMP('2023-06-05T03:24:50.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC')\
                                        , 'UTC', 'Europe/Istanbul')\
                                     , 'yyyy-MM-dd HH:mm:ss')";

        let res = &run_single_value_query(select_statement).await;
        assert_eq!(res, &TableValue::String("2023-06-05 06:24:50".to_string()));

        let select_statement = "SELECT \
                                FORMAT_TIMESTAMP(\
                                        CONVERT_TZ_KSQL(\
                                            PARSE_TIMESTAMP('2023-06-05T03:24:50.300Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSX', 'UTC')\
                                        , 'UTC', 'Europe/Istanbul')\
                                     , 'yyyy-MM-dd''T''HH:mm:00.000')";

        let res = &run_single_value_query(select_statement).await;
        assert_eq!(
            res,
            &TableValue::String("2023-06-05T06:24:00.000".to_string())
        );
    }

    #[tokio::test]
    async fn test_array_format_timestamp() {
        let select_statement = "SELECT \
                                FORMAT_TIMESTAMP(\
                                        CONVERT_TZ_KSQL(\
                                            PARSE_TIMESTAMP(a, 'yyyy-MM-dd''T''HH:mm:ss', 'UTC')\
                                        , 'UTC', 'UTC')\
                                     , 'yyyy-MM-dd HH:mm:ss') from t";

        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05T06:12:23".to_string(),
                "2023-06-05T06:12:25".to_string(),
                "2023-06-05T06:12:27".to_string(),
            ],
        )
        .await;

        assert_eq!(
            &res[0].values()[0],
            &TableValue::String("2023-06-05 06:12:23".to_string())
        );
        assert_eq!(
            &res[1].values()[0],
            &TableValue::String("2023-06-05 06:12:25".to_string())
        );
        assert_eq!(
            &res[2].values()[0],
            &TableValue::String("2023-06-05 06:12:27".to_string())
        );

        let select_statement = "SELECT \
                                FORMAT_TIMESTAMP(\
                                        CONVERT_TZ_KSQL(\
                                            PARSE_TIMESTAMP(a, 'yyyy-MM-dd''T''HH:mm:ss', 'UTC')\
                                        , 'UTC', 'Europe/Istanbul')\
                                     , 'yyyy-MM-dd''T''HH:00:00.000') from t";

        let res = run_array_query(
            select_statement,
            vec![
                "2023-06-05T06:12:23".to_string(),
                "2023-06-05T07:13:25".to_string(),
                "2023-06-05T06:12:27".to_string(),
            ],
        )
        .await;

        assert_eq!(
            &res[0].values()[0],
            &TableValue::String("2023-06-05T09:00:00.000".to_string())
        );
        assert_eq!(
            &res[1].values()[0],
            &TableValue::String("2023-06-05T10:00:00.000".to_string())
        );
        assert_eq!(
            &res[2].values()[0],
            &TableValue::String("2023-06-05T09:00:00.000".to_string())
        );
    }
}
