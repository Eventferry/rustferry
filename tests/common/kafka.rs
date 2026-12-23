//! One shared `apache/kafka-native` container per test binary.
//!
//! Same pattern as `postgres.rs`: every test holds an `Arc` to the container, so the
//! last one to finish drops it and no container outlives `cargo test`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;
use eventferry::{
    JsonSerializer, OutboxRecord, OutboxStatus, PublishableMessage, build_publishable,
};
use futures_util::FutureExt;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

type Container = ContainerAsync<Kafka>;

// Async mutex: it stays locked across the container start, so concurrent tests wait for one container.
static SHARED: tokio::sync::Mutex<Weak<Container>> = tokio::sync::Mutex::const_new(Weak::new());
static NEXT_TOPIC: AtomicUsize = AtomicUsize::new(0);

/// A message with exactly this content, for tests that publish without a relay.
pub fn publishable(
    id: i64,
    topic: &str,
    key: &str,
    value: &[u8],
    headers: &[(&str, &str)],
) -> PublishableMessage {
    let record = OutboxRecord {
        id,
        message_id: format!("m{id}"),
        topic: topic.into(),
        aggregate_type: "order".into(),
        aggregate_id: "o-1".into(),
        key: Some(key.into()),
        payload: serde_json::Value::Null,
        headers: Default::default(),
        trace_id: None,
        status: OutboxStatus::Processing,
        attempts: 0,
        next_retry_at: None,
        created_at: Utc::now(),
        processed_at: None,
    };
    let built = build_publishable(&record, &JsonSerializer).now_or_never();
    let mut message = built.expect("no await").expect("JSON");
    message.value = value.to_vec();
    message.headers = headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    message
}

/// A handle on the shared broker.
pub struct TestKafka {
    pub brokers: String,
    _container: Arc<Container>,
}

/// A message read back from a topic.
#[derive(Debug)]
pub struct Got {
    pub partition: i32,
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub headers: Vec<(String, Vec<u8>)>,
}

impl TestKafka {
    pub async fn start() -> Self {
        let container = shared_container().await;
        let port = container
            .get_host_port_ipv4(KAFKA_PORT)
            .await
            .expect("mapped port");
        Self {
            brokers: format!("127.0.0.1:{port}"),
            _container: container,
        }
    }

    /// A topic name no other test uses.
    pub fn unique_topic(prefix: &str) -> String {
        format!("{prefix}-{}", NEXT_TOPIC.fetch_add(1, Ordering::Relaxed))
    }

    /// Creates a topic through the admin client and fails the test if the broker refuses.
    pub async fn create_topic(&self, name: &str, partitions: i32, configs: &[(&str, &str)]) {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("admin client");
        let mut topic = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
        for (k, v) in configs {
            topic = topic.set(k, v);
        }
        let results = admin
            .create_topics([&topic], &AdminOptions::new())
            .await
            .expect("create topic request");
        for result in results {
            result.unwrap_or_else(|(topic, code)| panic!("creating {topic} failed: {code}"));
        }
    }

    /// Reads from the start of `topic` until `want` messages arrived or `deadline` passed,
    /// and returns what it got.
    pub async fn read_until(&self, topic: &str, want: usize, deadline: Duration) -> Vec<Got> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", Self::unique_topic("test-group"))
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .create()
            .expect("consumer");
        consumer.subscribe(&[topic]).expect("subscribe");
        let end = Instant::now() + deadline;
        let mut got = Vec::new();
        while got.len() < want {
            let left = end.saturating_duration_since(Instant::now());
            let Ok(next) = tokio::time::timeout(left, consumer.recv()).await else {
                break;
            };
            let message = next.expect("consume");
            got.push(Got {
                partition: message.partition(),
                key: message.key().map(<[u8]>::to_vec),
                value: message.payload().unwrap_or_default().to_vec(),
                headers: message
                    .headers()
                    .map(|hs| {
                        hs.iter()
                            .map(|h| (h.key.to_owned(), h.value.unwrap_or_default().to_vec()))
                            .collect()
                    })
                    .unwrap_or_default(),
            });
        }
        got
    }

    /// The offset after the last message of partition 0: how many messages it holds.
    pub fn end_offset(&self, topic: &str) -> i64 {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("consumer");
        let (_, high) = consumer
            .fetch_watermarks(topic, 0, Duration::from_secs(10))
            .expect("watermarks");
        high
    }

    /// Like [`read_until`](Self::read_until), but fails with a clear message when fewer than `want` arrive.
    pub async fn consume(&self, topic: &str, want: usize) -> Vec<Got> {
        let got = self.read_until(topic, want, Duration::from_secs(30)).await;
        assert!(
            got.len() >= want,
            "expected {want} messages on {topic} within 30 s, got {}",
            got.len()
        );
        got
    }
}

async fn shared_container() -> Arc<Container> {
    let mut slot = SHARED.lock().await;
    if let Some(container) = slot.upgrade() {
        return container;
    }
    // The transaction log wants three brokers by default; there is one.
    let kafka = Kafka::default()
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    let container = Arc::new(kafka.start().await.expect("start kafka"));
    *slot = Arc::downgrade(&container);
    container
}
