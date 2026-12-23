#![cfg(feature = "kafka")]

#[allow(dead_code)] // shared with kafka_publisher.rs, which uses the rest
#[path = "common/kafka.rs"]
mod kf;

use std::sync::Arc;
use std::time::{Duration, Instant};

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::{PublishErrorKind, PublishResult, PublishableMessage, Publisher};
use kf::TestKafka;
use rdkafka::mocking::{MockCluster, MockCoordinator};
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

use PublishErrorKind::{Backpressure, Fatal, Fenced, Poison, Retriable};

fn message(id: i64, topic: &str, value: &[u8]) -> PublishableMessage {
    kf::publishable(id, topic, "k", value, &[])
}

fn transactional(kafka: &TestKafka, id: &str) -> KafkaConfig {
    let mut config = KafkaConfig::new([kafka.brokers.clone()]);
    config.transactional_id = Some(id.into());
    config
}

async fn connected(config: KafkaConfig) -> KafkaPublisher {
    let publisher = KafkaPublisher::new(config);
    publisher.connect().await.expect("connect");
    publisher
}

/// The error kind of each result, `None` for a success.
fn kinds(results: &[PublishResult]) -> Vec<Option<PublishErrorKind>> {
    results
        .iter()
        .map(|r| r.outcome.as_ref().err().map(|e| e.kind))
        .collect()
}

/// Publishes one more message and returns every committed value up to it, so that a missing, doubled
/// or stray message shows without waiting for messages that never come.
async fn committed_values(
    kafka: &TestKafka,
    publisher: &KafkaPublisher,
    topic: &str,
    want: usize,
) -> Vec<String> {
    let marker = [message(99, topic, b"marker")];
    let results = publisher.publish(&marker).await.unwrap();
    assert_eq!(kinds(&results), [None], "{results:?}");
    let got = kafka.consume(topic, want + 1).await;
    let mut values: Vec<_> = got
        .into_iter()
        .map(|g| String::from_utf8(g.value).unwrap())
        .collect();
    assert_eq!(values.pop().as_deref(), Some("marker"), "after {values:?}");
    values
}

#[tokio::test]
async fn batch_commits_atomically() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    let publisher = connected(transactional(&kafka, "order-service-commit")).await;

    let batch = [
        message(1, &topic, b"a"),
        message(2, &topic, b"b"),
        message(3, &topic, b"c"),
    ];
    let results = publisher.publish(&batch).await.unwrap();

    assert_eq!(kinds(&results), [None; 3], "{results:?}");
    assert_eq!(
        committed_values(&kafka, &publisher, &topic, 3).await,
        ["a", "b", "c"]
    );
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn one_bad_record_aborts_then_isolates() {
    let kafka = TestKafka::start().await;
    // With one message per request, others are in flight behind the bad one. The broker refuses
    // them too, and librdkafka queues them again after the abort has begun.
    for per_request in ["10000", "1"] {
        let topic = TestKafka::unique_topic("orders");
        kafka
            .create_topic(&topic, 1, &[("max.message.bytes", "1000")])
            .await;
        let config = transactional(&kafka, &format!("order-service-poison-{per_request}"))
            .set("batch.num.messages", per_request);
        let publisher = connected(config).await;

        let batch = [
            message(1, &topic, b"small-1"),
            message(2, &topic, &[b'x'; 5 * 1024]),
            message(3, &topic, b"small-2"),
            message(4, &topic, b"small-3"),
        ];
        let results = publisher.publish(&batch).await.unwrap();

        let ids: Vec<_> = results.iter().map(|r| r.record_id).collect();
        assert_eq!(ids, [1, 2, 3, 4]);
        assert_eq!(
            kinds(&results),
            [None, Some(Poison), None, None],
            "{per_request} per request: {results:?}"
        );
        assert_eq!(
            committed_values(&kafka, &publisher, &topic, 3).await,
            ["small-1", "small-2", "small-3"]
        );
        publisher.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn a_rejected_message_does_not_fail_the_next_batch() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka
        .create_topic(&topic, 1, &[("max.message.bytes", "1000")])
        .await;
    let publisher = connected(transactional(&kafka, "order-service-gap")).await;

    // The rejected message used up a sequence number that the broker never saw.
    let big = [message(1, &topic, &[b'x'; 5 * 1024])];
    let results = publisher.publish(&big).await.unwrap();
    assert_eq!(kinds(&results), [Some(Poison)], "{results:?}");

    for id in [2, 3] {
        let value = format!("small-{id}");
        let results = publisher
            .publish(&[message(id, &topic, value.as_bytes())])
            .await
            .unwrap();
        assert_eq!(kinds(&results), [None], "message {id}: {results:?}");
    }
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn losing_instance_is_fenced() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    let loser = connected(transactional(&kafka, "order-service-shared")).await;
    let winner = connected(transactional(&kafka, "order-service-shared")).await;

    // The second publish must not take the id back from the winner.
    for id in [1, 2] {
        let results = loser
            .publish(&[message(id, &topic, b"loser")])
            .await
            .unwrap();
        assert_eq!(kinds(&results), [Some(Fenced)], "{results:?}");
    }

    let results = winner
        .publish(&[message(3, &topic, b"winner")])
        .await
        .unwrap();
    assert_eq!(kinds(&results), [None], "{results:?}");
    assert_eq!(
        committed_values(&kafka, &winner, &topic, 1).await,
        ["winner"]
    );
    loser.disconnect().await.unwrap();
    winner.disconnect().await.unwrap();
}

#[tokio::test]
async fn auto_recovery_retries_once() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    let mut config = transactional(&kafka, "order-service-recovery");
    config.auto_recover_from_fence = true;
    let publisher = connected(config).await;
    let _other = connected(transactional(&kafka, "order-service-recovery")).await;

    let results = publisher
        .publish(&[message(1, &topic, b"once")])
        .await
        .unwrap();

    assert_eq!(kinds(&results), [None], "{results:?}");
    assert_eq!(
        committed_values(&kafka, &publisher, &topic, 1).await,
        ["once"]
    );
    publisher.disconnect().await.unwrap();
}

#[tokio::test]
async fn a_dropped_connect_does_not_fence_the_next() {
    let kafka = TestKafka::start().await;
    let topic = TestKafka::unique_topic("orders");
    kafka.create_topic(&topic, 1, &[]).await;
    // A proxy at the bootstrap address, which can hold a client back.
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = transactional(&kafka, "order-service-dropped-connect");
    config.brokers = vec![proxy.local_addr().unwrap().to_string()];
    let publisher = Arc::new(KafkaPublisher::new(config));

    // Dropped as soon as its client has reached the proxy. The client lives on and waits there.
    // It has a runtime of its own, because dropping a runtime waits for the work left behind in it.
    let first_runtime = tokio::runtime::Runtime::new().unwrap();
    let first = first_runtime.spawn({
        let publisher = publisher.clone();
        async move { publisher.connect().await }
    });
    let (mut held, _) = proxy.accept().await.unwrap();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let brokers = kafka.brokers.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = proxy.accept().await {
            let mut broker = TcpStream::connect(&brokers).await.unwrap();
            tokio::spawn(async move { copy_bidirectional(&mut client, &mut broker).await });
        }
    });

    // The first client goes on when the second one has connected, so its `init_transactions` would
    // be the later one; or after 3 seconds, because the second one rightly waits for it.
    let (tell, second_connected) = tokio::sync::oneshot::channel();
    let second = async {
        let result = publisher.connect().await;
        let _ = tell.send(());
        result
    };
    let release = async {
        let _ = tokio::time::timeout(Duration::from_secs(3), second_connected).await;
        let mut broker = TcpStream::connect(&kafka.brokers).await.unwrap();
        let _ = copy_bidirectional(&mut held, &mut broker).await;
        let first_ended = tokio::task::spawn_blocking(move || drop(first_runtime));
        first_ended.await.unwrap();
    };
    let (connected, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(second, release)
    })
    .await
    .expect("both clients are done within 30 seconds");
    connected.expect("second connect");

    let results = publisher
        .publish(&[message(1, &topic, b"v")])
        .await
        .unwrap();
    assert_eq!(kinds(&results), [None], "{results:?}");
    publisher.disconnect().await.unwrap();
}

type Mock = MockCluster<'static, DefaultProducerContext>;

fn mock() -> Mock {
    let mock = MockCluster::new(1).unwrap();
    mock.create_topic("orders", 1, 1).unwrap();
    mock
}

/// The transactional id is set as a raw property here, which must count like the field.
fn mock_config(mock: &Mock) -> KafkaConfig {
    KafkaConfig::new([mock.bootstrap_servers()]).set("transactional.id", "order-service-0")
}

fn batch(size: i64) -> Vec<PublishableMessage> {
    (1..=size).map(|id| message(id, "orders", b"v")).collect()
}

#[tokio::test]
async fn broken_producer_is_rebuilt_on_the_next_publish() {
    let mock = mock();
    let mut config = mock_config(&mock);
    config.auto_recover_from_fence = true;
    let publisher = connected(config).await;

    // The batch is fenced, then the recovery cannot initialize its new producer.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH],
    );
    mock.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );
    let results = publisher.publish(&batch(2)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Fenced); 2], "{results:?}");

    let results = publisher.publish(&batch(2)).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");
}

#[tokio::test]
async fn an_abort_without_an_answer_costs_the_producer() {
    let mock = mock();
    let mut config = mock_config(&mock);
    config.connect_timeout = Duration::from_secs(2);
    let publisher = connected(config).await;

    // The coordinator puts the abort off for longer than the connect timeout.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE],
    );
    mock.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE; 1000],
    );
    let results = publisher.publish(&batch(1)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Poison)], "{results:?}");

    // Now the producer must be replaced first, which fails while the broker is away.
    mock.clear_request_errors(RDKafkaApiKey::EndTxn);
    mock.broker_down(1).unwrap();
    let error = publisher.publish(&batch(2)).await.unwrap_err().to_string();
    assert!(error.contains("no Kafka broker reachable"), "{error}");

    mock.broker_up(1).unwrap();
    let results = publisher.publish(&batch(2)).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");
}

#[tokio::test]
async fn a_failure_does_not_wait_for_a_silent_broker() {
    let mock: Mock = MockCluster::new(2).unwrap();
    for (topic, broker) in [("orders", 1), ("payments", 2)] {
        mock.create_topic(topic, 1, 1).unwrap();
        mock.partition_leader(topic, 0, Some(broker)).unwrap();
    }
    mock.coordinator(MockCoordinator::Transaction("order-service-0".into()), 1)
        .unwrap();
    let mut config = mock_config(&mock);
    config.connect_timeout = Duration::from_secs(2);
    let publisher = connected(config).await;
    let batch = [message(1, "orders", b"v"), message(2, "payments", b"v")];
    let results = publisher.publish(&batch).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");

    // Both brokers reject their message, but the answer of broker 2 takes 15 seconds. The one of
    // broker 1 takes long enough for both requests to be in flight when it arrives. The whole
    // `publish` is two round trips to broker 1 and the 2 seconds of the abort.
    for (broker, millis) in [(1, 1_500), (2, 15_000)] {
        mock.broker_round_trip_time(broker, Duration::from_millis(millis))
            .unwrap();
    }
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE; 2],
    );
    let started = Instant::now();
    let results = publisher.publish(&batch).await.unwrap();
    let took = started.elapsed();

    // The abort has to wait for broker 2 as well and gives up, which costs the producer.
    assert_eq!(kinds(&results), [Some(Retriable); 2], "{results:?}");
    assert!(took < Duration::from_secs(8), "publish took {took:?}");
}

#[tokio::test]
async fn a_dropped_publish_does_not_break_the_next() {
    let mock = mock();
    mock.broker_round_trip_time(1, Duration::from_millis(200))
        .unwrap();
    let publisher = connected(mock_config(&mock)).await;

    // A transaction is three round trips here: partition, message, commit.
    for cut in [100, 300, 500] {
        let batch = batch(2);
        let cut = Duration::from_millis(cut);
        let dropped = tokio::time::timeout(cut, publisher.publish(&batch)).await;
        assert!(dropped.is_err(), "publish ended within {cut:?}");

        let results = publisher.publish(&batch).await.unwrap();
        assert_eq!(kinds(&results), [None; 2], "after {cut:?}: {results:?}");
    }
}

#[tokio::test]
async fn a_second_fence_is_final() {
    let mock = mock();
    let mut config = mock_config(&mock);
    config.auto_recover_from_fence = true;
    let publisher = connected(config).await;

    // A third attempt would succeed. One message is one request, so each attempt takes one error.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH; 2],
    );
    let results = publisher.publish(&batch(1)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Fenced)], "{results:?}");

    let results = publisher.publish(&batch(1)).await.unwrap();
    assert_eq!(kinds(&results), [None], "{results:?}");
}

#[tokio::test]
async fn an_unclean_abort_in_the_second_round_spares_the_other_records() {
    let mock = mock();
    // One request at a time, so that the batch takes the first error and the single send the second.
    let mut config = mock_config(&mock)
        .set("batch.num.messages", "1")
        .set("max.in.flight.requests.per.connection", "1");
    config.connect_timeout = Duration::from_secs(2);
    let publisher = connected(config).await;

    // The batch and then its first record alone are rejected. The abort of the batch goes well, the
    // one of the single send gets no answer.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE; 2],
    );
    let mut aborts = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE; 1000];
    aborts[0] = RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR;
    mock.request_errors(RDKafkaApiKey::EndTxn, &aborts);

    // The other records are not known to be poison, so they must not go to the dead letters.
    let results = publisher.publish(&batch(4)).await.unwrap();
    assert_eq!(
        kinds(&results),
        [
            Some(Poison),
            Some(Retriable),
            Some(Retriable),
            Some(Retriable)
        ],
        "{results:?}"
    );
}

#[tokio::test]
async fn the_second_round_never_reconnects_after_a_fence() {
    let mock = mock();
    // One request at a time, so that the batch takes the first error and the single send the second.
    let mut config = mock_config(&mock)
        .set("batch.num.messages", "1")
        .set("max.in.flight.requests.per.connection", "1");
    config.auto_recover_from_fence = true;
    let publisher = connected(config).await;

    // The batch fails as poison, then the first record sent alone is fenced.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH,
        ],
    );
    let results = publisher.publish(&batch(3)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Fenced); 3], "{results:?}");

    let results = publisher.publish(&batch(3)).await.unwrap();
    assert_eq!(kinds(&results), [None; 3], "{results:?}");
}

#[tokio::test]
async fn a_forgotten_producer_id_repeats_the_transaction_once() {
    let mock = mock();
    let publisher = connected(mock_config(&mock)).await;

    // Two failures use up the first publish, the third one is repaired by the repeat. One message
    // is one request, so each attempt takes one error.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_PRODUCER_ID; 3],
    );
    // The numbering is lost, but nobody took the id over: this is no fence.
    let results = publisher.publish(&batch(1)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Retriable)], "{results:?}");

    let results = publisher.publish(&batch(1)).await.unwrap();
    assert_eq!(kinds(&results), [None], "{results:?}");
}

#[tokio::test]
async fn a_lost_sequence_costs_the_producer_but_is_no_fence() {
    let mock = mock();
    // The recovery after a fence stays off: a new producer must come without it.
    let publisher = connected(mock_config(&mock)).await;

    // librdkafka calls this one fatal, because no earlier request explains the gap.
    mock.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER; 2],
    );
    for expected in [Some(Retriable), Some(Retriable), None] {
        let results = publisher.publish(&batch(2)).await.unwrap();
        assert_eq!(kinds(&results), [expected; 2], "{results:?}");
    }
}

/// A mock with the topics `orders` and `payments`. The metadata of `payments` carries `error`.
fn mock_with_bad_payments(error: RDKafkaRespErr) -> Mock {
    let mock = mock();
    mock.create_topic("payments", 1, 1).unwrap();
    mock.topic_error("payments", error).unwrap();
    mock
}

fn batch_for(topics: &[&str]) -> Vec<PublishableMessage> {
    let ids = 1..;
    ids.zip(topics)
        .map(|(id, t)| message(id, t, b"v"))
        .collect()
}

#[tokio::test]
async fn an_unauthorized_topic_fails_only_its_own_records() {
    let mock = mock_with_bad_payments(RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
    let publisher = connected(mock_config(&mock)).await;
    let batch = batch_for(&["orders", "payments", "orders", "payments"]);

    let results = publisher.publish(&batch).await.unwrap();
    assert_eq!(
        kinds(&results),
        [None, Some(Fatal), None, Some(Fatal)],
        "{results:?}"
    );
}

#[tokio::test]
async fn a_missing_topic_fails_only_its_own_records() {
    let mock = mock_with_bad_payments(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
    let config = mock_config(&mock).set("message.timeout.ms", "2000");
    let publisher = connected(config).await;
    let batch = batch_for(&["orders", "payments", "orders", "payments", "payments"]);

    let started = Instant::now();
    let results = publisher.publish(&batch).await.unwrap();
    let took = started.elapsed();

    let (bad, spared) = (Some(Retriable), Some(Backpressure));
    assert_eq!(
        kinds(&results),
        [spared, bad, spared, bad, bad],
        "{results:?}"
    );
    let error = results[0].outcome.as_ref().unwrap_err();
    assert_eq!(error.class, "TransactionAborted");
    assert!(error.message.contains("payments"), "{error}");
    // One delivery timeout for the topic, not one for each of its records.
    assert!(took < Duration::from_secs(4), "publish took {took:?}");

    let results = publisher.publish(&batch_for(&["orders"; 2])).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");
}

#[tokio::test]
async fn an_unauthorized_and_a_missing_topic_spare_the_rest_of_the_batch() {
    let mock = mock_with_bad_payments(RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
    mock.create_topic("refunds", 1, 1).unwrap();
    mock.topic_error(
        "refunds",
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
    )
    .unwrap();
    let config = mock_config(&mock).set("message.timeout.ms", "2000");
    let publisher = connected(config).await;

    // The unauthorized topic sends every record alone, and the missing one ends that round.
    let batch = batch_for(&[
        "orders", "payments", "orders", "refunds", "refunds", "orders",
    ]);
    let results = publisher.publish(&batch).await.unwrap();
    assert_eq!(
        kinds(&results),
        [
            None,
            Some(Fatal),
            None,
            Some(Retriable),
            Some(Retriable),
            Some(Backpressure)
        ],
        "{results:?}"
    );
}

#[tokio::test]
async fn a_failure_that_names_no_message_is_shared_by_all() {
    let mock = mock();
    mock.create_topic("payments", 1, 1).unwrap();
    let publisher = connected(mock_config(&mock)).await;

    mock.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_ID_MAPPING],
    );
    let batch = batch_for(&["orders", "payments"]);
    let results = publisher.publish(&batch).await.unwrap();
    assert_eq!(kinds(&results), [Some(Retriable); 2], "{results:?}");

    let results = publisher.publish(&batch).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");
}

#[tokio::test]
async fn a_refused_partition_fails_the_batch_with_its_cause() {
    let mock = mock();
    let publisher = connected(mock_config(&mock)).await;

    // No message is sent at all here: librdkafka purges them, and a purge names no cause. The batch
    // takes the first error, and each record sent alone takes one more.
    mock.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 3],
    );
    let results = publisher.publish(&batch(2)).await.unwrap();
    assert_eq!(kinds(&results), [Some(Fatal); 2], "{results:?}");

    let results = publisher.publish(&batch(2)).await.unwrap();
    assert_eq!(kinds(&results), [None; 2], "{results:?}");
}

#[tokio::test]
async fn the_second_round_shares_a_retriable_error_without_a_new_producer() {
    let mock = mock();
    let publisher = connected(mock_config(&mock)).await;

    // The batch and then its first record alone are refused. The transaction was never opened, so its
    // abort is refused as well, which costs the producer; and the second time no new one comes about.
    mock.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 2],
    );
    mock.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_TXN_STATE; 2],
    );
    mock.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        ],
    );
    let results = publisher.publish(&batch(4)).await.unwrap();
    assert_eq!(
        kinds(&results),
        [
            Some(Fatal),
            Some(Retriable),
            Some(Retriable),
            Some(Retriable)
        ],
        "{results:?}"
    );
    let error = results[0].outcome.as_ref().unwrap_err();
    assert_eq!(error.class, "TopicAuthorizationFailed");

    let results = publisher.publish(&batch(4)).await.unwrap();
    assert_eq!(kinds(&results), [None; 4], "{results:?}");
}

#[tokio::test]
async fn an_invalid_state_from_before_the_abort_is_the_cause() {
    let mock = mock();
    let publisher = connected(mock_config(&mock)).await;

    // Fatal at once. The message is not sent any more, only purged, which names no cause.
    mock.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_TXN_STATE],
    );
    let results = publisher.publish(&batch(1)).await.unwrap();
    let error = results[0].outcome.as_ref().unwrap_err();
    assert_eq!(error.class, "InvalidTransactionalState", "{error}");
}

#[tokio::test]
async fn a_producer_without_transactions_is_never_fenced() {
    // The first error is fatal and costs the producer, the second is what a fenced one gets.
    for error in [
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH,
    ] {
        for auto_recover in [false, true] {
            let mock = mock();
            let mut config = KafkaConfig::new([mock.bootstrap_servers()]);
            config.auto_recover_from_fence = auto_recover;
            let publisher = connected(config).await;

            mock.request_errors(RDKafkaApiKey::Produce, &[error]);
            let results = publisher.publish(&batch(100)).await.unwrap();
            assert_eq!(kinds(&results), [Some(Retriable); 100], "{results:?}");

            let results = publisher.publish(&batch(100)).await.unwrap();
            assert_eq!(kinds(&results), [None; 100], "{results:?}");
        }
    }
}
