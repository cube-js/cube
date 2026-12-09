use crate::streaming::kafka::KafkaOffset;
use bytes::Bytes;
use confluent_kafka::common::serialization::BytesDeserializer;
use confluent_kafka::common::{Error, TopicPartition};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, ConsumerRecords, KafkaConsumer};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// `Bytes` keys and values are slices of the fetch response: no copy per record.
pub type RawRecords = ConsumerRecords<Bytes, Bytes>;

/// Every call of the consumer takes `&mut self`, and closing it is async, so the stream shares
/// it with the task that closes it. `None` once closed.
pub type SharedConsumer = Arc<Mutex<Option<KafkaConsumer<Bytes, Bytes>>>>;

const POLL_TIMEOUT: Duration = Duration::from_millis(500);
const METADATA_RETRY_BACKOFF: Duration = Duration::from_secs(1);
/// How long a topic may stay absent from the metadata before the stream fails: a topic that
/// was just created, or whose brokers restart, shows up within seconds.
const METADATA_RETRY_LIMIT: Duration = Duration::from_secs(10);

fn jaas_quote(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for c in value.chars() {
        match c {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            // A raw line terminator ends a JAAS string constant.
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            c => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

pub fn consumer_props(
    hosts: &[String],
    user: &Option<String>,
    password: &Option<String>,
    use_ssl: bool,
) -> HashMap<String, String> {
    let mut props = HashMap::new();
    props.insert("bootstrap.servers".to_string(), hosts.join(","));
    // The only group protocol the client implements. The partition is assigned manually and
    // offsets are tracked in the metastore, so no group is joined and nothing is committed.
    props.insert("group.protocol".to_string(), "consumer".to_string());
    props.insert("enable.auto.commit".to_string(), "false".to_string());
    // The default of 500 caps a single partition at about two thirds of this throughput.
    props.insert("max.poll.records".to_string(), "5000".to_string());
    // Rows are flushed once a second anyway, so let the broker gather up to 1 MiB, or
    // `fetch.max.wait.ms` (500 ms), per fetch. With the default of 1 byte a slow topic costs
    // a fetch round trip per produced batch.
    props.insert("fetch.min.bytes".to_string(), "1048576".to_string());
    // The client's default would create a missing topic on brokers that allow it.
    props.insert("allow.auto.create.topics".to_string(), "false".to_string());
    if use_ssl {
        if let Some(user) = user {
            props.insert("security.protocol".to_string(), "SASL_SSL".to_string());
            // The client defaults to GSSAPI, which it does not implement.
            props.insert("sasl.mechanism".to_string(), "PLAIN".to_string());
            props.insert(
                "sasl.jaas.config".to_string(),
                format!(
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username={} password={};",
                    jaas_quote(user),
                    jaas_quote(password.as_deref().unwrap_or(""))
                ),
            );
        } else {
            props.insert("security.protocol".to_string(), "SSL".to_string());
        }
    } else if user.is_some() {
        // rdkafka behaved the same way: SASL was configured but never used over PLAINTEXT.
        log::warn!("Kafka user and password are ignored unless use_ssl is enabled");
    }
    props
}

pub fn create(props: &HashMap<String, String>) -> Result<SharedConsumer, Error> {
    let config = ConsumerConfig::new(props)?;
    let consumer = KafkaConsumer::new(config, BytesDeserializer::new(), BytesDeserializer::new())?;
    Ok(Arc::new(Mutex::new(Some(consumer))))
}

pub async fn assign_and_seek(
    consumer: &SharedConsumer,
    topic: &str,
    partition: i32,
    offset: KafkaOffset,
) -> Result<(), String> {
    let mut consumer = consumer.lock().await;
    let consumer = consumer.as_mut().ok_or("consumer is closed")?;
    // Seeking to an explicit offset is local, so without this round trip a missing topic or
    // rejected credentials would only show up as a stream that never yields.
    let started = Instant::now();
    loop {
        let error = match consumer.partitions_for(topic).await {
            Ok(partitions) if partitions.iter().any(|p| p.partition() == partition) => break,
            // The topic is known, so waiting would not add the partition.
            Ok(partitions) if !partitions.is_empty() => {
                return Err("unknown topic or partition".to_string())
            }
            Ok(_) => "unknown topic or partition".to_string(),
            Err(e) if e.is_retriable_error() => error_chain(&e),
            Err(e) => return Err(error_chain(&e)),
        };
        if started.elapsed() >= METADATA_RETRY_LIMIT {
            return Err(error);
        }
        tokio::time::sleep(METADATA_RETRY_BACKOFF).await;
    }
    let topic_partition = TopicPartition::new(topic, partition);
    consumer
        .assign(vec![topic_partition.clone()])
        .await
        .map_err(|e| error_chain(&e))?;
    let seek = match offset {
        KafkaOffset::Beginning => {
            consumer
                .seek_to_beginning(std::slice::from_ref(&topic_partition))
                .await
        }
        KafkaOffset::End => {
            consumer
                .seek_to_end(std::slice::from_ref(&topic_partition))
                .await
        }
        KafkaOffset::Offset(offset) => {
            consumer
                .seek_with_offset(topic_partition.clone(), offset)
                .await
        }
    };
    seek.map_err(|e| error_chain(&e))?;
    // Seeks to the beginning and the end are lazy: resolve them now, so that `End` does not
    // skip messages produced before the first poll.
    consumer
        .position(&topic_partition)
        .await
        .map_err(|e| error_chain(&e))?;
    Ok(())
}

pub async fn poll(consumer: &SharedConsumer) -> Result<RawRecords, Error> {
    match consumer.lock().await.as_mut() {
        Some(consumer) => consumer.poll(POLL_TIMEOUT).await,
        None => Ok(ConsumerRecords::empty()),
    }
}

/// Serves the lag requests of every stream of one cluster. A request on a stream's own
/// consumer would hold it, and pause the stream, until the broker answers.
pub struct LagConsumer {
    props: HashMap<String, String>,
    consumer: Mutex<Option<KafkaConsumer<Bytes, Bytes>>>,
}

impl LagConsumer {
    /// Connects on the first request: lag is only requested when metrics are enabled.
    pub fn new(props: HashMap<String, String>) -> Self {
        Self {
            props,
            consumer: Mutex::new(None),
        }
    }

    pub fn props(&self) -> &HashMap<String, String> {
        &self.props
    }

    /// `timeout` also covers the wait for the requests of the other streams.
    pub async fn end_offset(
        &self,
        topic: &str,
        partition: i32,
        timeout: Duration,
    ) -> Result<Option<i64>, String> {
        let request = async {
            let mut consumer = self.consumer.lock().await;
            if consumer.is_none() {
                let config = ConsumerConfig::new(&self.props)?;
                *consumer = Some(KafkaConsumer::new(
                    config,
                    BytesDeserializer::new(),
                    BytesDeserializer::new(),
                )?);
            }
            let topic_partition = TopicPartition::new(topic, partition);
            let offsets = consumer
                .as_mut()
                .unwrap()
                .end_offsets_with_timeout(std::slice::from_ref(&topic_partition), timeout)
                .await?;
            Ok::<_, Error>(offsets.get(&topic_partition).copied())
        };
        match tokio::time::timeout(timeout, request).await {
            Ok(result) => result.map_err(|e| error_chain(&e)),
            Err(_) => Err(format!("timed out after {:?}", timeout)),
        }
    }
}

impl Drop for LagConsumer {
    fn drop(&mut self) {
        let Some(mut consumer) = self.consumer.get_mut().take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(e) = consumer.close().await {
                        log::warn!("Error during closing kafka lag consumer: {}", e);
                    }
                });
            }
            Err(_) => {
                log::warn!("Kafka lag consumer is dropped outside of a runtime and is not closed")
            }
        }
    }
}

/// The client's errors often name the cause only in their source chain.
pub fn error_chain(error: &Error) -> String {
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let cause_message = cause.to_string();
        if !message.contains(&cause_message) {
            message.push_str(": ");
            message.push_str(&cause_message);
        }
        source = cause.source();
    }
    message
}

/// The client keeps its network task and broker connections until `close` is called.
pub async fn close(consumer: SharedConsumer) {
    let consumer = consumer.lock().await.take();
    if let Some(mut consumer) = consumer {
        if let Err(e) = consumer.close().await {
            log::warn!("Error during closing kafka consumer: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hosts() -> Vec<String> {
        vec!["a:9092".to_string(), "b:9092".to_string()]
    }

    #[test]
    fn props_plaintext() {
        let props = consumer_props(&hosts(), &Some("u".to_string()), &None, false);
        assert_eq!(props["bootstrap.servers"], "a:9092,b:9092");
        assert_eq!(props["group.protocol"], "consumer");
        assert_eq!(props["enable.auto.commit"], "false");
        assert_eq!(props["allow.auto.create.topics"], "false");
        assert_eq!(props["max.poll.records"], "5000");
        assert_eq!(props["fetch.min.bytes"], "1048576");
        assert!(!props.contains_key("security.protocol"));
        assert!(!props.contains_key("sasl.jaas.config"));
        assert!(!props.contains_key("group.id"));
        ConsumerConfig::new(&props).unwrap();
    }

    #[test]
    fn props_ssl_without_user() {
        let props = consumer_props(&hosts(), &None, &None, true);
        assert_eq!(props["security.protocol"], "SSL");
        assert!(!props.contains_key("sasl.mechanism"));
        ConsumerConfig::new(&props).unwrap();
    }

    #[test]
    fn props_sasl_ssl() {
        let props = consumer_props(
            &hosts(),
            &Some("us\"er".to_string()),
            &Some("p\\a ss\n;".to_string()),
            true,
        );
        assert_eq!(props["security.protocol"], "SASL_SSL");
        assert_eq!(props["sasl.mechanism"], "PLAIN");
        assert_eq!(
            props["sasl.jaas.config"],
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"us\\\"er\" password=\"p\\\\a ss\\n;\";"
        );
        ConsumerConfig::new(&props).unwrap();
    }
}
