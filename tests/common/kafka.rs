//! One shared `apache/kafka-native` container per test binary, and one more that obeys ACLs.
//!
//! Same pattern as `postgres.rs`: every test holds an `Arc` to the container, so the
//! last one to finish drops it and no container outlives `cargo test`.

use std::ffi::CString;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;
use eventferry::{
    JsonSerializer, OutboxRecord, OutboxStatus, PublishableMessage, build_publishable,
};
use futures_util::FutureExt;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::bindings as ffi;
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

type Container = ContainerAsync<Kafka>;
type Shared = tokio::sync::Mutex<Weak<Container>>;
pub use ffi::rd_kafka_AclOperation_t as AclOperation;

// Async mutex: it stays locked across the container start, so concurrent tests wait for one container.
static SHARED: Shared = Shared::const_new(Weak::new());
static WITH_ACLS: Shared = Shared::const_new(Weak::new());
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
        Self::on(&SHARED, &[]).await
    }

    /// The broker that obeys ACLs. Whatever has none stays open to everyone.
    pub async fn start_with_acls() -> Self {
        let authorizer = "org.apache.kafka.metadata.authorizer.StandardAuthorizer";
        let env = [
            ("KAFKA_AUTHORIZER_CLASS_NAME", authorizer),
            ("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true"),
        ];
        Self::on(&WITH_ACLS, &env).await
    }

    async fn on(slot: &Shared, env: &[(&str, &str)]) -> Self {
        let container = shared_container(slot, env).await;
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

    fn admin(&self) -> AdminClient<DefaultClientContext> {
        ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("admin client")
    }

    /// Creates a topic through the admin client and fails the test if the broker refuses. Returns once
    /// the topic is listed, which can take a moment.
    pub async fn create_topic(&self, name: &str, partitions: i32, configs: &[(&str, &str)]) {
        let admin = self.admin();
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
        self.wait_until(name, |partitions| partitions.is_some())
            .await;
    }

    /// Returns once `done` accepts the partition count of `topic`, see [`partitions`](Self::partitions).
    async fn wait_until(&self, topic: &str, done: impl Fn(Option<usize>) -> bool) {
        let end = Instant::now() + Duration::from_secs(20);
        while !done(self.partitions(topic)) {
            assert!(Instant::now() < end, "the topic list lags for {topic}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// How many partitions `topic` has, `None` if it does not exist. Asks for the whole list, because
    /// the broker creates a topic it is asked for by name.
    pub fn partitions(&self, topic: &str) -> Option<usize> {
        let admin = self.admin();
        let metadata = admin.inner().fetch_metadata(None, Duration::from_secs(10));
        let metadata = metadata.expect("topic list");
        let found = metadata.topics().iter().find(|t| t.name() == topic);
        found.map(|t| t.partitions().len())
    }

    /// Deletes `topic` and returns once it is gone from the topic list.
    pub async fn delete_topic(&self, topic: &str) {
        let results = self
            .admin()
            .delete_topics(&[topic], &AdminOptions::new())
            .await
            .expect("delete topic request");
        for result in results {
            result.unwrap_or_else(|(topic, code)| panic!("deleting {topic} failed: {code}"));
        }
        self.wait_until(topic, |partitions| partitions.is_none())
            .await;
    }

    /// The value of a topic setting, as the broker sees it.
    pub async fn topic_config(&self, topic: &str, key: &str) -> Option<String> {
        let topic = ResourceSpecifier::Topic(topic);
        let results = self
            .admin()
            .describe_configs([&topic], &AdminOptions::new())
            .await
            .expect("describe configs request");
        let resource = results.into_iter().next().expect("one resource");
        let resource = resource.expect("topic settings");
        resource.get(key).and_then(|entry| entry.value.clone())
    }

    /// Forbids everyone `operation` on `topic`, and returns once the broker obeys. Describe stays
    /// allowed, unless `operation` includes it. rdkafka has no call for ACLs, librdkafka has.
    pub async fn deny(&self, topic: &str, operation: AclOperation) {
        use ffi::rd_kafka_AclPermissionType_t::{
            RD_KAFKA_ACL_PERMISSION_TYPE_ALLOW as ALLOW, RD_KAFKA_ACL_PERMISSION_TYPE_DENY as DENY,
        };
        let admin = self.admin();
        let name = CString::new(topic).expect("topic name");
        // SAFETY: the client and the strings outlive every call, and what librdkafka hands out here
        // is destroyed once, after its last use.
        unsafe {
            let mut acls = [
                (operation, DENY),
                (AclOperation::RD_KAFKA_ACL_OPERATION_DESCRIBE, ALLOW),
            ]
            .map(|(operation, permission)| {
                ffi::rd_kafka_AclBinding_new(
                    ffi::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC,
                    name.as_ptr(),
                    ffi::rd_kafka_ResourcePatternType_t::RD_KAFKA_RESOURCE_PATTERN_LITERAL,
                    c"User:ANONYMOUS".as_ptr(),
                    c"*".as_ptr(),
                    operation,
                    permission,
                    null_mut(),
                    0,
                )
            });
            let client = admin.inner().native_ptr();
            let queue = ffi::rd_kafka_queue_new(client);
            ffi::rd_kafka_CreateAcls(client, acls.as_mut_ptr(), acls.len(), null(), queue);
            let event = ffi::rd_kafka_queue_poll(queue, 10_000);
            let result = ffi::rd_kafka_event_CreateAcls_result(event);
            assert!(!result.is_null(), "no answer to CreateAcls");
            let mut count = 0;
            let answers = ffi::rd_kafka_CreateAcls_result_acls(result, &mut count);
            assert_eq!(count, acls.len(), "CreateAcls failed");
            for i in 0..count {
                let error = ffi::rd_kafka_acl_result_error(*answers.add(i));
                assert!(error.is_null(), "ACL {i} for {topic} refused");
            }
            ffi::rd_kafka_event_destroy(event);
            ffi::rd_kafka_queue_destroy(queue);
            ffi::rd_kafka_AclBinding_destroy_array(acls.as_mut_ptr(), acls.len());
        }
        // The broker accepts an ACL a moment before it obeys it.
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("producer");
        let probe = || FutureRecord::<(), _>::to(topic).payload("probe");
        while producer.send(probe(), Duration::ZERO).await.is_ok() {}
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

async fn shared_container(slot: &Shared, env: &[(&str, &str)]) -> Arc<Container> {
    let mut slot = slot.lock().await;
    if let Some(container) = slot.upgrade() {
        return container;
    }
    // The transaction log wants three brokers by default; there is one.
    let mut kafka = Kafka::default()
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    for (key, value) in env {
        kafka = kafka.with_env_var(*key, *value);
    }
    let container = Arc::new(kafka.start().await.expect("start kafka"));
    *slot = Arc::downgrade(&container);
    container
}
