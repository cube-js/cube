use crate::streaming::kafka::KafkaOffset;
use confluent_kafka::common::serialization::ByteArrayDeserializer;
use confluent_kafka::common::{Error, TopicPartition};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, ConsumerRecord, KafkaConsumer};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::Mutex;

pub type RawRecord = ConsumerRecord<Vec<u8>, Vec<u8>>;

/// The consumer is `!Sync` and every call takes `&mut self`, so the row stream and the lag
/// reporter share it behind a mutex.
pub type SharedConsumer = Arc<Mutex<KafkaConsumer<Vec<u8>, Vec<u8>>>>;
pub type WeakConsumer = Weak<Mutex<KafkaConsumer<Vec<u8>, Vec<u8>>>>;

/// The mutex is held for the whole poll, so this bounds how long a lag request waits for it.
const POLL_TIMEOUT: Duration = Duration::from_secs(1);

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
    }
    props
}

pub fn create(props: &HashMap<String, String>) -> Result<SharedConsumer, Error> {
    let config = ConsumerConfig::new(props)?;
    let consumer = KafkaConsumer::new(
        config,
        ByteArrayDeserializer::new(),
        ByteArrayDeserializer::new(),
    )?;
    Ok(Arc::new(Mutex::new(consumer)))
}

pub async fn assign_and_seek(
    consumer: &SharedConsumer,
    topic: &str,
    partition: i32,
    offset: KafkaOffset,
) -> Result<(), Error> {
    let mut consumer = consumer.lock().await;
    let topic_partition = TopicPartition::new(topic, partition);
    consumer.assign(vec![topic_partition.clone()]).await?;
    match offset {
        KafkaOffset::Beginning => {
            consumer
                .seek_to_beginning(std::slice::from_ref(&topic_partition))
                .await?
        }
        KafkaOffset::End => {
            consumer
                .seek_to_end(std::slice::from_ref(&topic_partition))
                .await?
        }
        KafkaOffset::Offset(offset) => {
            consumer
                .seek_with_offset(topic_partition.clone(), offset)
                .await?
        }
    }
    // Seeks to the beginning and the end are lazy: resolving the position here reports an
    // unknown topic or failed authentication now rather than on the first poll.
    consumer.position(&topic_partition).await?;
    Ok(())
}

pub async fn poll(consumer: &SharedConsumer) -> Result<Vec<RawRecord>, Error> {
    let records = consumer.lock().await.poll(POLL_TIMEOUT).await?;
    Ok(records.into_iter().collect())
}

pub async fn end_offset(
    consumer: &SharedConsumer,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> Result<Option<i64>, Error> {
    let topic_partition = TopicPartition::new(topic, partition);
    let offsets = consumer
        .lock()
        .await
        .end_offsets_with_timeout(std::slice::from_ref(&topic_partition), timeout)
        .await?;
    Ok(offsets.get(&topic_partition).copied())
}

/// Closes the consumer when the row stream that owns it is dropped: the client keeps its
/// network task and broker connections until `close` is called.
pub struct CloseOnDrop(pub SharedConsumer);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let consumer = self.0.clone();
            runtime.spawn(async move {
                if let Err(e) = consumer.lock().await.close().await {
                    log::warn!("Error during closing kafka consumer: {}", e);
                }
            });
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
