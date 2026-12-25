#![cfg(all(feature = "kafka", feature = "postgres"))]

#[allow(dead_code)] // shared with kafka_topics.rs, which uses the rest
#[path = "common/kafka.rs"]
mod kf;
#[path = "common/postgres.rs"]
mod pg;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::{PostgresStore, create_migration_sql};
use eventferry::{
    OutboxMessage, OutboxRecord, PublishError, PublishErrorKind, Publisher, Relay, RelayHooks,
    RetryConfig,
};
use kf::{AclOperation, TestKafka, publishable as message};
use rdkafka::mocking::MockCluster;
use rdkafka::types::RDKafkaRespErr;
use serde_json::json;

/// Java client's murmur2, the hash behind the `murmur2_random` partitioner.
fn murmur2(data: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let (chunks, rest) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M) ^ k;
    }
    if rest.len() >= 3 {
        h ^= u32::from(rest[2]) << 16;
    }
    if rest.len() >= 2 {
        h ^= u32::from(rest[1]) << 8;
    }
    if !rest.is_empty() {
        h ^= u32::from(rest[0]);
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^ (h >> 15)
}

async fn connected(kafka: &TestKafka) -> KafkaPublisher {
    let publisher = KafkaPublisher::new(KafkaConfig::new([kafka.brokers.clone()]));
    publisher.connect().await.expect("connect");
    publisher
}

#[tokio::test]
async fn delivers_key_value_and_headers() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 3, &[]).await;
    let publisher = connected(&kafka).await;

    let sent = message(
        1,
        &topic,
        "order-1",
        b"{\"n\":1}",
        &[("a", "1"), ("b", "2")],
    );
    let results = publisher.publish(&[sent]).await.unwrap();
    assert!(results.iter().all(|r| r.outcome.is_ok()), "{results:?}");

    let got = kafka.consume(&topic, 1).await;
    assert_eq!(got[0].key.as_deref(), Some(&b"order-1"[..]));
    assert_eq!(got[0].value, b"{\"n\":1}");
    assert_eq!(
        got[0].headers,
        vec![
            ("a".to_string(), b"1".to_vec()),
            ("b".to_string(), b"2".to_vec())
        ]
    );
    publisher.disconnect().await.unwrap();
    assert!(
        publisher
            .publish(&[message(2, &topic, "k", b"v", &[])])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn same_key_same_partition_as_java_murmur2() {
    const PARTITIONS: u32 = 12;
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, PARTITIONS as i32, &[]).await;
    let publisher = connected(&kafka).await;

    let keys: Vec<String> = (1..=20).map(|i| format!("order-{i}")).collect();
    let batch: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| message(i as i64, &topic, k, k.as_bytes(), &[]))
        .collect();
    let results = publisher.publish(&batch).await.unwrap();
    assert!(results.iter().all(|r| r.outcome.is_ok()), "{results:?}");

    for got in kafka.consume(&topic, keys.len()).await {
        let key = got.key.expect("key");
        let expected = (murmur2(&key) & 0x7fff_ffff) % PARTITIONS;
        assert_eq!(
            got.partition,
            expected as i32,
            "{}",
            String::from_utf8_lossy(&key)
        );
    }
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn empty_key_is_a_key_that_hashes_to_one_partition() {
    const PARTITIONS: u32 = 12;
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, PARTITIONS as i32, &[]).await;
    let publisher = connected(&kafka).await;

    // Separate calls, so a sticky random partitioner cannot land on one partition by accident.
    for i in 0..6 {
        let results = publisher
            .publish(&[message(i, &topic, "", b"v", &[])])
            .await
            .unwrap();
        assert!(results[0].outcome.is_ok(), "{results:?}");
    }

    let expected = (murmur2(b"") & 0x7fff_ffff) % PARTITIONS;
    for got in kafka.consume(&topic, 6).await {
        assert_eq!(got.key.as_deref(), Some(&b""[..]));
        assert_eq!(got.partition, expected as i32);
    }
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn publish_span_carries_the_messaging_fields() {
    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, SubscriberExt};
    use tracing_subscriber::{Layer, Registry};

    type Recorded = Vec<(String, Vec<(String, String)>)>;
    #[derive(Clone, Default)]
    struct Spans(Arc<Mutex<Recorded>>);
    struct Fields(Vec<(String, String)>);
    impl Visit for Fields {
        fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
            self.0.push((f.name().to_string(), format!("{v:?}")));
        }
    }
    impl<S: tracing::Subscriber> Layer<S> for Spans {
        fn on_new_span(
            &self,
            a: &tracing::span::Attributes<'_>,
            _: &tracing::Id,
            _: Context<'_, S>,
        ) {
            let mut fields = Fields(Vec::new());
            a.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((a.metadata().name().to_string(), fields.0));
        }
    }

    let mock = MockCluster::new(1).unwrap();
    mock.create_topic("orders", 1, 1).unwrap();
    let publisher = KafkaPublisher::new(KafkaConfig::new([mock.bootstrap_servers()]));
    publisher.connect().await.unwrap();

    // tracing caches whether a callsite is enabled for the whole process, and another test may have
    // reached this one first with no subscriber. Registering the callsite now makes the dispatcher
    // below rebuild that cache. The dispatcher is thread-local, on this test's own runtime.
    let warm_up = [message(0, "orders", "k", b"v", &[])];
    publisher.publish(&warm_up).await.unwrap();
    let spans = Spans::default();
    let _guard = tracing::subscriber::set_default(Registry::default().with(spans.clone()));
    let batch = [
        message(1, "orders", "k", b"v", &[]),
        message(2, "other", "k", b"v", &[]),
    ];
    publisher.publish(&batch).await.unwrap();

    let spans = spans.0.lock().unwrap();
    let (_, fields) = spans
        .iter()
        .find(|(n, _)| n == "publish")
        .expect("a publish span");
    let field = |name: &str| {
        fields
            .iter()
            .find(|(k, _)| k == name)
            .unwrap_or_else(|| panic!("no field {name}: {fields:?}"))
            .1
            .trim_matches('"')
            .to_string()
    };
    assert_eq!(field("otel.name"), "orders publish");
    assert_eq!(field("otel.kind"), "producer");
    assert_eq!(field("messaging.system"), "kafka");
    assert_eq!(field("messaging.operation.type"), "publish");
    assert_eq!(field("messaging.destination.name"), "orders");
    assert_eq!(field("messaging.batch.message_count"), "2");
}

#[tokio::test]
async fn oversized_record_fails_alone() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka
        .create_topic(&topic, 1, &[("max.message.bytes", "1000")])
        .await;
    let publisher = connected(&kafka).await;

    let big = vec![b'x'; 5 * 1024];
    let batch = [
        message(1, &topic, "k", b"small-1", &[]),
        message(2, &topic, "k", b"small-2", &[]),
        message(3, &topic, "k", &big, &[]),
        message(4, &topic, "k", b"small-3", &[]),
    ];
    let results = publisher.publish(&batch).await.unwrap();

    assert_eq!(
        results.iter().map(|r| r.record_id).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    let kinds: Vec<_> = results
        .iter()
        .map(|r| r.outcome.as_ref().err().map(|e| e.kind))
        .collect();
    assert_eq!(kinds, [None, None, Some(PublishErrorKind::Poison), None]);

    let got = kafka.consume(&topic, 3).await;
    assert_eq!(
        got.into_iter().map(|g| g.value).collect::<Vec<_>>(),
        [&b"small-1"[..], b"small-2", b"small-3"].map(<[u8]>::to_vec)
    );
    assert_eq!(
        kafka.end_offset(&topic),
        3,
        "the oversized record reached the topic"
    );
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn full_queue_is_backpressure() {
    let mock = MockCluster::new(1).unwrap();
    mock.create_topic("orders", 1, 1).unwrap();
    mock.broker_round_trip_time(1, Duration::from_millis(200))
        .unwrap();
    let config =
        KafkaConfig::new([mock.bootstrap_servers()]).set("queue.buffering.max.messages", "1");
    let publisher = KafkaPublisher::new(config);
    publisher.connect().await.unwrap();

    let batch: Vec<_> = (0..10)
        .map(|i| message(i, "orders", "k", b"v", &[]))
        .collect();
    let results = publisher.publish(&batch).await.unwrap();

    assert_eq!(
        results.iter().map(|r| r.record_id).collect::<Vec<_>>(),
        (0..10).collect::<Vec<_>>()
    );
    let backpressured = results
        .iter()
        .filter(|r| {
            r.outcome
                .as_ref()
                .is_err_and(|e| e.kind == PublishErrorKind::Backpressure)
        })
        .count();
    assert!(backpressured >= 1, "{results:?}");
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn unreachable_broker_fails_connect() {
    let mut config = KafkaConfig::new(["127.0.0.1:1"]).set("sasl.password", "hunter2");
    config.connect_timeout = Duration::from_secs(1);
    let publisher = KafkaPublisher::new(config);

    let error = publisher.connect().await.unwrap_err().to_string();

    // The error names the brokers, the timeout and the reason, never a property value.
    assert!(error.contains("127.0.0.1:1"), "{error}");
    assert!(error.contains("1s"), "{error}");
    let reason = error.split("last error: ").nth(1);
    assert!(
        reason.is_some_and(|r| !r.is_empty()),
        "no reason in: {error}"
    );
    assert!(!error.contains("hunter2"), "{error}");
}

#[tokio::test]
async fn bad_property_values_stay_out_of_the_connect_error() {
    // A password set under the wrong key must not end up in an error that gets logged.
    for key in [
        "security.protocol",
        "debug",
        "partitioner",
        "client.dns.lookup",
    ] {
        let publisher = KafkaPublisher::new(KafkaConfig::new(["127.0.0.1:1"]).set(key, "hunter2"));
        let error = publisher.connect().await.unwrap_err().to_string();
        assert!(error.contains(key), "{key}: {error}");
        assert!(!error.contains("hunter2"), "{key}: {error}");
    }
}

#[tokio::test]
async fn publish_before_connect_is_an_error() {
    let publisher = KafkaPublisher::new(KafkaConfig::new(["127.0.0.1:1"]));
    let batch = [message(1, "orders", "k", b"v", &[])];

    assert!(publisher.publish(&batch).await.is_err());
    assert!(publisher.publish(&[]).await.unwrap().is_empty());
    publisher.disconnect().await.unwrap(); // nothing to close
}

#[tokio::test]
async fn relay_end_to_end() {
    let kafka = TestKafka::start().await;
    let db = pg::TestDb::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        create_migration_sql(&db.table).unwrap(),
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    let store = PostgresStore::new(db.pool.clone())
        .table(&db.table)
        .unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    let mut outbox = OutboxMessage::new(&topic, "order", "order-1", json!({ "n": 1 }));
    outbox.headers = BTreeMap::from([("source".to_string(), "order-service".to_string())]);
    store.enqueue(&mut tx, outbox).await.unwrap();
    tx.commit().await.unwrap();

    let publisher = KafkaPublisher::new(KafkaConfig::new([kafka.brokers.clone()]));
    let relay = Relay::new(store, publisher).poll_interval(Duration::from_millis(100));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(relay.run_until(async {
        let _ = stopped.await;
    }));

    let got = kafka.consume(&topic, 1).await;
    assert_eq!(got[0].key.as_deref(), Some(&b"order-1"[..]));
    assert_eq!(got[0].value, b"{\"n\":1}");
    assert!(
        got[0]
            .headers
            .contains(&("source".to_string(), b"order-service".to_vec()))
    );

    let sql = format!("SELECT status FROM {}", db.table);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status: i16 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.clone()))
                .fetch_one(&db.pool)
                .await
                .unwrap();
            if status == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the row must end up done");

    let _ = stop.send(());
    running.await.unwrap().unwrap();
}

/// A fresh outbox table with one event per topic given, each of its own aggregate.
async fn outbox(db: &pg::TestDb, topics: impl IntoIterator<Item = &str>) -> PostgresStore {
    let topics: Vec<&str> = topics.into_iter().collect();
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        create_migration_sql(&db.table).unwrap(),
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    let insert = format!(
        "INSERT INTO {} (aggregate_type, aggregate_id, topic, payload) \
         SELECT 'order', 'order-' || n, topic, to_jsonb(n) \
         FROM unnest($1::text[]) WITH ORDINALITY AS t (topic, n) ORDER BY n",
        db.table
    );
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .bind(topics)
        .execute(&db.pool)
        .await
        .unwrap();
    PostgresStore::new(db.pool.clone())
        .table(&db.table)
        .unwrap()
}

/// Completes when no row is pending, processing or failed any more.
async fn drained(db: &pg::TestDb) {
    let open = format!(
        "SELECT count(*) FROM {} WHERE status IN (0, 1, 3)",
        db.table
    );
    while sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(open.clone()))
        .fetch_one(&db.pool)
        .await
        .unwrap()
        > 0
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// How many rows there are per topic, status and attempts, in that order.
async fn tally(db: &pg::TestDb) -> Vec<(String, i16, i32, i64)> {
    let sql = format!(
        "SELECT topic, status, attempts, count(*) FROM {} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
        db.table
    );
    sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .fetch_all(&db.pool)
        .await
        .unwrap()
}

const DONE: i16 = 2;
const DEAD: i16 = 4;

#[tokio::test]
async fn a_fenced_relay_stops_and_the_other_one_drains_the_table() {
    let kafka = TestKafka::start().await;
    let db = pg::TestDb::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    let store = outbox(&db, std::iter::repeat_n(topic.as_str(), 3000)).await;

    // As in a rolling deployment with one fixed id: the instance that connects last has it.
    let connected = async || {
        let mut config = KafkaConfig::new([kafka.brokers.clone()]);
        config.transactional_id = Some("order-service-rolling".into());
        let publisher = KafkaPublisher::new(config);
        publisher.connect().await.unwrap();
        Relay::new(store.clone(), publisher)
    };
    let (old, new) = (connected().await, connected().await);
    let both = async { tokio::join!(old.run(), new.run_until(drained(&db))) };
    let ended = tokio::time::timeout(Duration::from_secs(60), both).await;

    assert_eq!(tally(&db).await, [(topic, DONE, 0, 3000)]);
    let (old, new) = ended.expect("the fenced relay stops, and the other one drains the table");
    let fence = old.unwrap_err();
    let kind = fence.downcast_ref::<PublishError>().map(|e| e.kind);
    assert_eq!(kind, Some(PublishErrorKind::Fenced), "{fence}");
    new.unwrap();
}

#[tokio::test]
async fn a_bad_topic_harms_no_other_record_of_its_transaction() {
    const DENIED: &str = "orders.denied";
    const MISSING: &str = "orders.missing";
    for bad in [&[DENIED][..], &[MISSING], &[DENIED, MISSING]] {
        let mock = MockCluster::new(1).unwrap();
        for topic in ["orders", DENIED, MISSING] {
            mock.create_topic(topic, 1, 1).unwrap();
        }
        mock.topic_error(
            DENIED,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
        mock.topic_error(
            MISSING,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
        )
        .unwrap();

        let db = pg::TestDb::start().await;
        let healthy = || std::iter::repeat_n("orders", 20);
        let topics = healthy().chain(bad.iter().copied()).chain(healthy());
        let store = outbox(&db, topics).await;
        let mut config =
            KafkaConfig::new([mock.bootstrap_servers()]).set("message.timeout.ms", "2000");
        config.transactional_id = Some("order-service-0".into());
        let relay = Relay::new(store, KafkaPublisher::new(config)).retry(RetryConfig {
            max_attempts: 3,
            ..RetryConfig::default()
        });
        let run = relay.run_until(drained(&db));
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;

        let mut expected = vec![("orders".to_string(), DONE, 0, 40)];
        for topic in bad {
            // Not allowed is final; a missing topic may still be created.
            let attempts = if *topic == DENIED { 1 } else { 3 };
            expected.push((topic.to_string(), DEAD, attempts, 1));
        }
        assert_eq!(tally(&db).await, expected, "{bad:?}");
        ended.expect("every record comes to an end").unwrap();
    }
}

/// Collects the error classes of the records that end up dead.
#[derive(Clone, Default)]
struct DeadClasses(Arc<Mutex<BTreeSet<String>>>);

impl RelayHooks for DeadClasses {
    fn on_dead(&self, _: &OutboxRecord, error: &PublishError) {
        self.0.lock().unwrap().insert(error.class.clone());
    }
}

/// Relays one record for each item in one transaction, `true` for a topic on which `operation` is
/// denied. The others must go out, and only the forbidden ones may be dead.
async fn relay_with_a_forbidden_topic(operation: AclOperation, forbidden: &[bool]) {
    let kafka = TestKafka::start_with_acls().await;
    let db = pg::TestDb::start().await;
    let allowed = TestKafka::unique_topic("orders");
    let denied = TestKafka::unique_topic("payments");
    for topic in [&allowed, &denied] {
        kafka.create_topic(topic, 1, &[]).await;
    }
    let mut config = KafkaConfig::new([kafka.brokers.clone()]);
    config.transactional_id = Some(TestKafka::unique_topic("order-service-acl"));
    let publisher = KafkaPublisher::new(config);
    publisher.connect().await.unwrap();

    // The producer knows the topic from before it was forbidden. Otherwise it would not even ask for
    // a topic that is hidden from it, and the broker would have no partition to refuse.
    let before = [message(0, &denied, "k", b"v", &[])];
    let results = publisher.publish(&before).await.unwrap();
    assert!(results[0].outcome.is_ok(), "{results:?}");
    kafka.deny(&denied, operation).await;

    let topics = forbidden
        .iter()
        .map(|f| if *f { &*denied } else { &*allowed });
    let store = outbox(&db, topics).await;
    let dead = DeadClasses::default();
    let relay = Relay::new(store, publisher).hooks(dead.clone());
    let run = relay.run_until(drained(&db));
    let ended = tokio::time::timeout(Duration::from_secs(60), run).await;

    let bad = forbidden.iter().filter(|f| **f).count() as i64;
    let healthy = forbidden.len() as i64 - bad;
    let classes = dead.0.lock().unwrap().clone();
    assert_eq!(
        (tally(&db).await, classes),
        (
            vec![(allowed, DONE, 0, healthy), (denied, DEAD, 1, bad)],
            BTreeSet::from(["TopicAuthorizationFailed".to_string()])
        )
    );
    ended.expect("every record comes to an end").unwrap();
}

#[tokio::test]
async fn a_forbidden_record_harms_no_other_record_of_its_transaction() {
    let one_in_the_middle: Vec<_> = (0..100).map(|i| i == 50).collect();
    let write = AclOperation::RD_KAFKA_ACL_OPERATION_WRITE;
    relay_with_a_forbidden_topic(write, &one_in_the_middle).await;
}

#[tokio::test]
async fn a_record_for_a_hidden_topic_harms_no_other_record_of_its_transaction() {
    let one_in_the_middle: Vec<_> = (0..100).map(|i| i == 50).collect();
    let all = AclOperation::RD_KAFKA_ACL_OPERATION_ALL;
    relay_with_a_forbidden_topic(all, &one_in_the_middle).await;
}

#[tokio::test]
async fn healthy_records_get_through_a_mostly_forbidden_batch() {
    let one_in_ten_is_healthy: Vec<_> = (0..100).map(|i| i % 10 != 5).collect();
    let write = AclOperation::RD_KAFKA_ACL_OPERATION_WRITE;
    relay_with_a_forbidden_topic(write, &one_in_ten_is_healthy).await;
}
