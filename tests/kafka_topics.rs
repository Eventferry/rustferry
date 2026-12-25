//! Topics: the check at connect, and creating them. And the health check.
#![cfg(feature = "kafka")]

#[allow(dead_code)] // shared with kafka_publisher.rs, which uses the rest
#[path = "common/kafka.rs"]
mod kf;

use std::time::{Duration, Instant};

use eventferry::kafka::{KafkaAdmin, KafkaConfig, KafkaPublisher, TopicSpec};
use eventferry::{PublishableMessage, Publisher};
use futures_util::future::join_all;
use kf::{AclOperation, TestKafka};

fn message(topic: &str) -> [PublishableMessage; 1] {
    [kf::publishable(1, topic, "k", b"v", &[])]
}

fn config(kafka: &TestKafka) -> KafkaConfig {
    KafkaConfig::new([kafka.brokers.clone()])
}

fn transactional(kafka: &TestKafka, id: &str) -> KafkaConfig {
    let mut config = config(kafka);
    config.transactional_id = Some(id.into());
    config
}

async fn assert_publishes(publisher: &KafkaPublisher, topic: &str) {
    let results = publisher.publish(&message(topic)).await.unwrap();
    assert!(results[0].outcome.is_ok(), "{results:?}");
}

/// A topic with one partition.
async fn existing_topic(kafka: &TestKafka, prefix: &str) -> String {
    let topic = TestKafka::unique_topic(prefix);
    kafka.create_topic(&topic, 1, &[]).await;
    topic
}

#[tokio::test]
async fn connect_names_every_missing_topic() {
    let kafka = TestKafka::start().await;
    let orders = existing_topic(&kafka, "orders").await;
    let [payments, dlq] = ["payments", "dlq"].map(TestKafka::unique_topic);
    let mut config = config(&kafka);
    config.validate_topics = vec![orders.clone(), payments.clone(), dlq.clone()];
    let publisher = KafkaPublisher::new(config);

    // Twice: this broker creates a topic it is asked for by name, so a check that did so would pass
    // the second time.
    for _ in 0..2 {
        let error = publisher.connect().await.unwrap_err().to_string();
        assert!(error.contains(&payments), "{error}");
        assert!(error.contains(&dlq), "{error}");
        assert!(!error.contains(&orders), "{error}");
    }
    assert_eq!(kafka.partitions(&payments), None);

    kafka.create_topic(&payments, 1, &[]).await;
    kafka.create_topic(&dlq, 1, &[]).await;
    publisher.connect().await.unwrap();
    assert_publishes(&publisher, &payments).await;
    publisher.disconnect().await.unwrap();
}

// A broker lists a new topic a moment after it was created, longer under load. Here the topic is
// created only once the publisher is connecting, and well before it gives up.
#[tokio::test]
async fn connect_waits_a_moment_for_a_topic_that_is_not_listed_yet() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    let mut config = config(&kafka);
    config.validate_topics = vec![topic.clone()];
    let publisher = KafkaPublisher::new(config);

    let create = async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        kafka.create_topic(&topic, 1, &[]).await;
    };
    let (connected, ()) = tokio::join!(publisher.connect(), create);

    connected.unwrap();
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn a_failed_check_leaves_the_running_publisher_alone() {
    let kafka = TestKafka::start().await;
    let topic = existing_topic(&kafka, "orders").await;
    let running = KafkaPublisher::new(transactional(&kafka, "order-service-check"));
    running.connect().await.unwrap();
    assert_publishes(&running, &topic).await;

    let mut wrong = transactional(&kafka, "order-service-check");
    wrong.validate_topics = vec![TestKafka::unique_topic("typo")];
    KafkaPublisher::new(wrong).connect().await.unwrap_err();

    assert_publishes(&running, &topic).await;
    running.disconnect().await.unwrap();
}

#[tokio::test]
async fn a_reconnect_does_not_check_again() {
    let kafka = TestKafka::start().await;
    let orders = existing_topic(&kafka, "orders").await;
    let gone = existing_topic(&kafka, "gone").await;
    let mut config = transactional(&kafka, "order-service-reconnect");
    config.auto_recover_from_fence = true;
    config.validate_topics = vec![gone.clone()];
    let publisher = KafkaPublisher::new(config);
    publisher.connect().await.unwrap();

    // The fence makes the publisher connect again, now without the topic.
    kafka.delete_topic(&gone).await;
    let other = KafkaPublisher::new(transactional(&kafka, "order-service-reconnect"));
    other.connect().await.unwrap();

    assert_publishes(&publisher, &orders).await;
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn creates_what_is_missing_and_leaves_the_rest_alone() {
    let kafka = TestKafka::start().await;
    let [existing, new, plain] = ["existing", "new", "plain"].map(TestKafka::unique_topic);
    kafka.create_topic(&existing, 2, &[]).await;
    let admin = KafkaAdmin::new(config(&kafka));
    let topics = [
        TopicSpec::new(&existing)
            .partitions(5)
            .set("retention.ms", "86400000"),
        TopicSpec::new(&new)
            .partitions(3)
            .replication_factor(1)
            .set("retention.ms", "86400000"),
        TopicSpec::new(&plain),
    ];

    // The second time there is nothing left to do.
    for _ in 0..2 {
        admin.ensure_topics(topics.clone()).await.unwrap();
        let counts = [&existing, &new, &plain].map(|topic| kafka.partitions(topic));
        assert_eq!(counts, [Some(2), Some(3), Some(1)]);
    }
    let retention = |topic| kafka.topic_config(topic, "retention.ms");
    assert_eq!(retention(&new).await.as_deref(), Some("86400000"));
    assert_ne!(retention(&existing).await.as_deref(), Some("86400000"));
}

#[tokio::test]
async fn an_empty_list_asks_nobody() {
    let admin = KafkaAdmin::new(KafkaConfig::new(["127.0.0.1:1"]));
    admin.ensure_topics([]).await.unwrap();
}

#[tokio::test]
async fn grows_partitions_only_when_asked() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 2, &[]).await;
    let admin = KafkaAdmin::new(config(&kafka));

    let spec = TopicSpec::new(&topic).partitions(5).grow_partitions();
    admin.ensure_topics([spec]).await.unwrap();
    assert_eq!(kafka.partitions(&topic), Some(5));

    let fewer = TopicSpec::new(&topic).partitions(3).grow_partitions();
    admin.ensure_topics([fewer]).await.unwrap();
    assert_eq!(kafka.partitions(&topic), Some(5));
}

#[tokio::test]
async fn instances_that_start_together_all_succeed() {
    let kafka = TestKafka::start().await;
    let new: Vec<_> = (0..10).map(|_| TestKafka::unique_topic("new")).collect();
    let grown: Vec<_> = (0..10).map(|_| TestKafka::unique_topic("grown")).collect();
    for topic in &grown {
        kafka.create_topic(topic, 1, &[]).await;
    }
    let topics: Vec<_> = new
        .iter()
        .chain(&grown)
        .map(|topic| TopicSpec::new(topic).partitions(3).grow_partitions())
        .collect();

    let instances = (0..4).map(|_| {
        let (admin, topics) = (KafkaAdmin::new(config(&kafka)), topics.clone());
        async move { admin.ensure_topics(topics).await }
    });
    for result in join_all(instances).await {
        result.unwrap();
    }

    for topic in new.iter().chain(&grown) {
        assert_eq!(kafka.partitions(topic), Some(3), "{topic}");
    }
}

#[tokio::test]
async fn every_refused_topic_is_named_and_the_others_exist() {
    let kafka = TestKafka::start().await;
    let [replicated, typo, negative, good] =
        ["replicated", "typo", "negative", "good"].map(TestKafka::unique_topic);

    let result = KafkaAdmin::new(config(&kafka))
        .ensure_topics([
            TopicSpec::new(&replicated).replication_factor(3), // there is one broker
            TopicSpec::new(&typo).set("retention.mss", "1"),
            TopicSpec::new(&negative).partitions(-5), // librdkafka refuses this one by itself
            TopicSpec::new(&good),
        ])
        .await;

    let error = result.unwrap_err().to_string();
    for (topic, reason) in [
        (&replicated, "InvalidReplicationFactor"),
        (&typo, "InvalidConfig"),
        (&negative, "num_partitions"),
    ] {
        let named = error.split("; ").find(|part| part.contains(topic));
        assert!(named.is_some_and(|part| part.contains(reason)), "{error}");
    }
    assert!(!error.contains(&good), "{error}");
    assert_eq!(kafka.partitions(&good), Some(1));
}

#[tokio::test]
async fn an_unreachable_broker_is_named_after_the_connect_timeout() {
    let mut config = KafkaConfig::new(["127.0.0.1:1"]);
    config.connect_timeout = Duration::from_millis(300);
    let result = KafkaAdmin::new(config)
        .ensure_topics([TopicSpec::new("orders")])
        .await;
    let error = result.unwrap_err().to_string();
    assert!(error.contains("127.0.0.1:1 within 300ms"), "{error}");
    assert!(has_reason(&error), "{error}");
}

/// Whether the error passes on what librdkafka said, such as a refused login.
fn has_reason(error: &str) -> bool {
    let reason = error.split("last error: ").nth(1);
    reason.is_some_and(|reason| !reason.is_empty())
}

#[tokio::test]
async fn a_topic_named_twice_gets_the_larger_partition_count() {
    let kafka = TestKafka::start().await;
    let [new, existing] = ["new", "existing"].map(TestKafka::unique_topic);
    kafka.create_topic(&existing, 1, &[]).await;
    let topics = [&new, &existing].into_iter().flat_map(|topic| {
        [2, 4, 3].map(|count| TopicSpec::new(topic).partitions(count).grow_partitions())
    });
    let admin = KafkaAdmin::new(config(&kafka));
    admin.ensure_topics(topics).await.unwrap();
    assert_eq!(kafka.partitions(&new), Some(4));
    assert_eq!(kafka.partitions(&existing), Some(4));
}

#[tokio::test]
async fn a_hidden_topic_is_an_error_and_not_a_success() {
    let kafka = TestKafka::start_with_acls().await;
    let topic = TestKafka::unique_topic("hidden");
    kafka.create_topic(&topic, 2, &[]).await;
    kafka
        .deny(&topic, AclOperation::RD_KAFKA_ACL_OPERATION_DESCRIBE)
        .await;
    let mut config = config(&kafka);
    config.connect_timeout = Duration::from_secs(1);
    config.validate_topics = vec![topic.clone()];

    let spec = TopicSpec::new(&topic).partitions(5).grow_partitions();
    let ensured = KafkaAdmin::new(config.clone()).ensure_topics([spec]).await;
    let connected = KafkaPublisher::new(config).connect().await;

    for result in [ensured, connected] {
        let error = result.unwrap_err().to_string();
        assert!(error.contains(&topic), "{error}");
        assert!(error.contains("hidden from this client"), "{error}");
    }
}

#[tokio::test]
async fn admin_leaves_a_transactional_publisher_alone() {
    let kafka = TestKafka::start().await;
    let topic = existing_topic(&kafka, "orders").await;
    let config = transactional(&kafka, "order-service-admin");
    let publisher = KafkaPublisher::new(config.clone());
    publisher.connect().await.unwrap();
    assert_publishes(&publisher, &topic).await;

    let new = TestKafka::unique_topic("new");
    let admin = KafkaAdmin::new(config);
    admin.ensure_topics([TopicSpec::new(&new)]).await.unwrap();

    assert_eq!(kafka.partitions(&new), Some(1));
    assert_publishes(&publisher, &topic).await;
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn health_check_measures_a_reachable_broker() {
    let kafka = TestKafka::start().await;
    let limit = Duration::from_secs(10);
    let admin = KafkaAdmin::new(config(&kafka));
    let latency = admin.health_check(limit).await.unwrap();
    assert!(latency > Duration::ZERO && latency < limit, "{latency:?}");
}

#[tokio::test]
async fn health_check_keeps_to_its_own_timeout() {
    let config = KafkaConfig::new(["127.0.0.1:1"]).set("sasl.password", "hunter2");
    assert_eq!(config.connect_timeout, Duration::from_secs(10));
    let started = Instant::now();
    let result = KafkaAdmin::new(config)
        .health_check(Duration::from_millis(300))
        .await;

    let error = result.unwrap_err().to_string();
    assert!(started.elapsed() < Duration::from_secs(2), "{error}");
    assert!(error.contains("127.0.0.1:1 within 300ms"), "{error}");
    assert!(has_reason(&error), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
}

// Closing a client takes about 100 ms, and as long as a host name lookup if one is under way.
#[tokio::test]
async fn health_check_answers_before_its_client_is_closed() {
    let kafka = TestKafka::start().await;
    let admin = KafkaAdmin::new(config(&kafka));
    let mut shortest = Duration::MAX;
    for _ in 0..5 {
        let started = Instant::now();
        let latency = admin.health_check(Duration::from_secs(10)).await.unwrap();
        shortest = shortest.min(started.elapsed() - latency);
    }
    assert!(shortest < Duration::from_millis(50), "{shortest:?}");
}
