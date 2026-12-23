#![cfg(all(feature = "kafka", feature = "postgres"))]

#[path = "common/kafka.rs"]
mod kf;
#[path = "common/postgres.rs"]
mod pg;

use std::collections::BTreeMap;
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::{PostgresStore, create_migration_sql};
use eventferry::{OutboxMessage, PublishErrorKind, PublishableMessage, Publisher, Relay};
use kf::TestKafka;
use rdkafka::mocking::MockCluster;
use serde_json::json;

fn message(
    id: i64,
    topic: &str,
    key: &str,
    value: &[u8],
    headers: &[(&str, &str)],
) -> PublishableMessage {
    PublishableMessage {
        topic: topic.into(),
        key: key.into(),
        value: value.to_vec(),
        headers: headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        record_id: id,
        message_id: format!("m{id}"),
    }
}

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
    assert!(
        error.to_lowercase().contains("broker"),
        "no reason in: {error}"
    );
    assert!(!error.contains("hunter2"), "{error}");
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
