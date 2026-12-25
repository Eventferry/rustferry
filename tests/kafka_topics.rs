//! Topics: the check at connect.
#![cfg(feature = "kafka")]

#[allow(dead_code)] // shared with kafka_publisher.rs, which uses the rest
#[path = "common/kafka.rs"]
mod kf;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::{PublishableMessage, Publisher};
use kf::TestKafka;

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
