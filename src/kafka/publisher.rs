//! The Kafka [`Publisher`]: sends a batch, reports one result per message.

use std::slice;
use std::sync::{Arc, Mutex};

use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::types::RDKafkaConfRes;
use tokio::time::{Duration, Instant};
use tracing::Instrument;

use super::KafkaConfig;
use super::classify::to_publish_error;
use super::transaction::send_in_transaction;
use crate::{
    BoxError, PublishError, PublishErrorKind, PublishResult, PublishableMessage, Publisher,
};

/// Logs librdkafka's client errors and keeps the last reason, so a failed `connect` can name it.
#[derive(Clone, Default)]
pub(super) struct Context {
    last_error: Arc<Mutex<Option<String>>>,
}

impl ClientContext for Context {
    fn error(&self, error: KafkaError, reason: &str) {
        tracing::warn!(%error, reason, "kafka client error");
        if let Ok(mut last) = self.last_error.lock() {
            *last = Some(reason.to_owned());
        }
    }
}

pub(super) type Client = FutureProducer<Context>;

/// The producer, and whether the next `publish` has to replace it.
///
/// Give a producer up by dropping its slot, or inside a blocking task: closing a client joins
/// librdkafka's threads and may flush, so it must not run on an async worker, also not when a
/// future is dropped half way.
#[derive(Default)]
struct Slot {
    producer: Option<Client>,
    /// A transaction has begun and did not end cleanly, or a replacement could not connect.
    broken: bool,
}

impl Slot {
    fn fatal_error(&self) -> Option<RDKafkaErrorCode> {
        let producer = self.producer.as_ref()?;
        producer.client().fatal_error().map(|(code, _)| code)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let Some(producer) = self.producer.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || drop(producer));
            }
            Err(_) => drop(producer),
        }
    }
}

/// Publishes outbox batches to Kafka with librdkafka.
///
/// `publish` holds a lock for the whole batch, so batches never interleave. With a transactional id
/// each batch is one transaction. A producer that librdkafka declares broken, or whose transaction
/// did not end cleanly, is replaced by the next `publish`; a broken one also before the next record
/// that is sent alone.
pub struct KafkaPublisher {
    config: KafkaConfig,
    transactional: bool,
    context: Context,
    slot: tokio::sync::Mutex<Slot>,
    /// Held while a client connects, see [`KafkaPublisher::open`].
    opening: Arc<tokio::sync::Mutex<()>>,
}

impl KafkaPublisher {
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            transactional: config.properties().contains_key("transactional.id"),
            config,
            context: Context::default(),
            slot: tokio::sync::Mutex::default(),
            opening: Arc::default(),
        }
    }

    fn build_producer(&self) -> Result<Client, BoxError> {
        let mut client = ClientConfig::new();
        for (key, value) in self.config.properties() {
            client.set(key, value);
        }
        client
            .create_with_context(self.context.clone())
            .map_err(|e| self.property_error(e))
    }

    /// librdkafka's own error text often repeats the offending value, which may be a secret that
    /// was set under the wrong key, so the message is built from the key and the result code.
    fn property_error(&self, error: KafkaError) -> BoxError {
        match error {
            KafkaError::ClientConfig(code, desc, key, _) => {
                if desc.contains("not supported in this build") {
                    format!("Kafka property {key} is not supported in this build of eventferry")
                } else if code == RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN {
                    format!("unknown Kafka property {key}")
                } else {
                    format!("invalid value for Kafka property {key}")
                }
                .into()
            }
            KafkaError::ClientCreation(text) => redact(&text, self.config.raw_values()).into(),
            other => other.into(),
        }
    }

    /// The error of a `connect` that found no broker: where it looked, for how long, and why not.
    fn unreachable_error(&self) -> BoxError {
        let properties = self.config.properties();
        let brokers = properties
            .get("bootstrap.servers")
            .or_else(|| properties.get("metadata.broker.list"))
            .map_or("", String::as_str);
        let reason = self
            .context
            .last_error
            .lock()
            .ok()
            .and_then(|last| last.clone())
            .map(|r| format!("; last error: {r}"))
            .unwrap_or_default();
        format!(
            "no Kafka broker reachable at {brokers} within {:?}{reason}",
            self.config.connect_timeout
        )
        .into()
    }

    /// Connects a new producer. A transactional one takes over its transactional id, which also
    /// ends whatever the previous producer with that id left open.
    ///
    /// One at a time, also after a caller has dropped its future: the work goes on in its blocking
    /// task then, and an `init_transactions` that came late would fence the next producer.
    async fn open(&self) -> Result<Slot, BoxError> {
        let turn = self.opening.clone().lock_owned().await;
        if let Ok(mut last) = self.context.last_error.lock() {
            *last = None;
        }
        let producer = self.build_producer()?;
        let (transactional, limit) = (self.transactional, self.config.connect_timeout);
        let slot = tokio::task::spawn_blocking(move || {
            // Dropped in reverse order: a client that failed is closed before the turn ends, so
            // that nothing it still tries can reach the broker later.
            let _turn = turn;
            let producer = producer;
            if producer.client().fetch_cluster_id(limit).is_none() {
                return Ok(None);
            }
            if transactional {
                producer.init_transactions(limit)?;
            }
            Ok::<_, KafkaError>(Some(Slot {
                producer: Some(producer),
                broken: false,
            }))
        })
        .await??;
        slot.ok_or_else(|| self.unreachable_error())
    }

    /// Closes the producer and connects a new one. If that fails the next `publish` tries again.
    async fn replace(&self, slot: &mut Slot) -> Result<(), BoxError> {
        *slot = Slot {
            producer: None,
            broken: true,
        };
        *slot = self.open().await?;
        Ok(())
    }

    fn must_replace(&self, slot: &Slot) -> bool {
        match slot.fatal_error() {
            // Another instance took the transactional id. Taking it back would fence that one, and
            // the two would throw each other out for ever; so this producer stays, and fails.
            Some(RDKafkaErrorCode::Fenced) if self.transactional => {
                self.config.auto_recover_from_fence
            }
            Some(_) => true,
            None => slot.broken,
        }
    }

    /// Sends the messages once. Returns one result per message, in input order, and whether one
    /// message is known to have failed the transaction of all (never without a transaction).
    async fn send(
        &self,
        slot: &mut Slot,
        messages: &[PublishableMessage],
    ) -> (Vec<PublishResult>, bool) {
        let Some(producer) = &slot.producer else {
            // Only a replacement that could not connect leaves no producer here.
            let error = PublishError {
                kind: PublishErrorKind::Retriable,
                class: "NotConnected".into(),
                message: "the Kafka publisher lost its connection".into(),
            };
            return (shared_result(messages, &Err(error), None), false);
        };
        let (results, one_failed) = if self.transactional {
            // Stays set when this future is dropped before the transaction has ended.
            slot.broken = true;
            let limit = self.config.connect_timeout;
            let (outcome, ended) = send_in_transaction(producer, messages, limit).await;
            slot.broken = !ended;
            let culprit = outcome.as_ref().err().and_then(|(_, culprit)| *culprit);
            let topic = culprit.map(|i| messages[i].topic.as_str());
            let outcome = outcome.map_err(|(error, _)| error);
            (shared_result(messages, &outcome, topic), topic.is_some())
        } else {
            (send(producer, messages).await, false)
        };
        if let Some(error) = fence(&results) {
            tracing::warn!(%error, records = messages.len(), "kafka producer fenced");
        }
        (results, one_failed)
    }
}

impl Publisher for KafkaPublisher {
    async fn connect(&self) -> Result<(), BoxError> {
        let mut slot = self.slot.lock().await;
        if slot.producer.is_none() {
            *slot = self.open().await?;
        }
        Ok(())
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let mut slot = self.slot.lock().await;
        let started = Instant::now();
        if self.must_replace(&slot) {
            self.replace(&mut slot).await?;
        }
        if slot.producer.is_none() {
            return Err("the Kafka publisher is not connected".into());
        }

        // Tracing span names are static; `otel.name` carries the real one.
        let topic = &messages[0].topic;
        let span = tracing::info_span!(
            "publish",
            otel.name = %format!("{topic} publish"),
            otel.kind = "producer",
            messaging.system = "kafka",
            messaging.operation.type = "publish",
            messaging.destination.name = %topic,
            messaging.batch.message_count = messages.len(),
        );
        let results = async {
            let (mut results, _) = self.send(&mut slot, messages).await;
            if self.config.auto_recover_from_fence && fence(&results).is_some() {
                match self.replace(&mut slot).await {
                    Ok(()) => (results, _) = self.send(&mut slot, messages).await,
                    Err(error) => tracing::warn!(%error, "no new kafka producer after a fence"),
                }
            }
            // The sends run one after the other; the lock only lends the slot to each in turn.
            let slot = &tokio::sync::Mutex::new(&mut *slot);
            let send_one = |i| async move {
                let mut slot = slot.lock().await;
                // What broke the producer says nothing about this record. Only a fence stays, because
                // the id is not taken back here, not even with `auto_recover_from_fence`.
                let broken_by = slot.fatal_error();
                if broken_by.is_some_and(|code| code != RDKafkaErrorCode::Fenced)
                    && let Err(error) = self.replace(&mut slot).await
                {
                    tracing::warn!(%error, "no new kafka producer to send a record alone");
                }
                let message = slice::from_ref(&messages[i]);
                let (mut result, its_fault) = self.send(&mut slot, message).await;
                (result.remove(0), its_fault) // `send` answers once per message
            };
            isolate(messages, results, self.transactional, started, send_one).await
        }
        .instrument(span)
        .await;
        Ok(results)
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        let mut slot = std::mem::take(&mut *self.slot.lock().await);
        let Some(producer) = slot.producer.take() else {
            return Ok(());
        };
        let (broken, limit) = (slot.broken, self.config.connect_timeout);
        tokio::task::spawn_blocking(move || {
            // What a broken producer still holds belongs to a transaction nobody will commit.
            if broken {
                Ok(())
            } else {
                producer.flush(limit)
            }
        })
        .await??;
        Ok(())
    }
}

/// Replaces every occurrence of a configured value with `***`. librdkafka trims a value before it
/// repeats it.
fn redact<'a>(text: &str, values: impl Iterator<Item = &'a str>) -> String {
    values
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .fold(text.to_owned(), |text, v| text.replace(v, "***"))
}

/// The error of the first fenced record, if any.
fn fence(results: &[PublishResult]) -> Option<&PublishError> {
    let mut errors = results.iter().filter_map(|r| r.outcome.as_ref().err());
    errors.find(|e| e.kind == PublishErrorKind::Fenced)
}

/// Gives every message the outcome of their transaction; `topic` as in [`shared_error`].
fn shared_result(
    messages: &[PublishableMessage],
    outcome: &Result<(), PublishError>,
    topic: Option<&str>,
) -> Vec<PublishResult> {
    messages
        .iter()
        .map(|m| PublishResult {
            record_id: m.record_id,
            outcome: outcome.clone().map_err(|e| shared_error(&e, topic, m)),
        })
        .collect()
}

/// What the error of a failed transaction means for `m`. If a message for `topic` caused it, a
/// record of another topic is not at fault and must not count an attempt, or a missing topic would
/// use up those of the healthy ones. By topic and not by record, so that many records of a missing
/// topic cost one delivery timeout together and not one each.
fn shared_error(error: &PublishError, topic: Option<&str>, m: &PublishableMessage) -> PublishError {
    use PublishErrorKind::{Backpressure, Quota, Retriable};
    match topic {
        Some(topic) if topic != m.topic && matches!(error.kind, Retriable | Quota) => {
            PublishError {
                kind: Backpressure,
                class: "TransactionAborted".into(),
                message: format!("a message for topic {topic} failed the transaction: {error}"),
            }
        }
        _ => error.clone(),
    }
}

/// Queues a message and returns its delivery.
pub(super) fn enqueue(
    producer: &Client,
    m: &PublishableMessage,
) -> KafkaResult<impl Future<Output = KafkaResult<()>> + use<>> {
    let mut headers = OwnedHeaders::new_with_capacity(m.headers.len());
    for (key, value) in &m.headers {
        headers = headers.insert(Header {
            key,
            value: Some(value),
        });
    }
    // An empty key stays a key: it hashes to one fixed partition, as in TypeScript.
    let record = FutureRecord::<str, [u8]>::to(&m.topic)
        .payload(&m.value)
        .key(&m.key)
        .headers(headers);
    let delivery = producer.send_result(record).map_err(|(e, _)| e)?;
    Ok(async move {
        match delivery.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err((e, _))) => Err(e),
            Err(_) => Err(KafkaError::Canceled),
        }
    })
}

/// Queues the messages in order, then waits for every delivery. Returns one result per message,
/// in input order. A full queue fails that message at once (`Backpressure`) and does not wait.
async fn send(producer: &Client, messages: &[PublishableMessage]) -> Vec<PublishResult> {
    let fatal = || producer.client().fatal_error().map(|(code, _)| code);
    let queued: Vec<_> = messages.iter().map(|m| enqueue(producer, m)).collect();

    let mut results = Vec::with_capacity(messages.len());
    for (m, queued) in messages.iter().zip(queued) {
        let outcome = match queued {
            Ok(delivery) => delivery.await,
            Err(e) => Err(e),
        };
        let outcome = outcome.map_err(|e| {
            let mut error = to_publish_error(&e, fatal());
            // Without a transactional id nobody can take over: only the numbering was lost.
            if error.kind == PublishErrorKind::Fenced {
                error.kind = PublishErrorKind::Retriable;
            }
            error
        });
        results.push(PublishResult {
            record_id: m.record_id,
            outcome,
        });
    }
    results
}

/// How long after the start of a `publish` the second round of [`isolate`] may still take up a
/// record, its first one aside.
const ISOLATION_BUDGET: Duration = Duration::from_secs(10);

/// One bad record must not sink its batch mates: when two or more came back `Poison`, each is sent
/// again alone and takes the result of its own send. A transaction gives all its records one error, so
/// there this goes for `Fatal` too, such as a topic this client may not write to.
///
/// The first retriable failure there means the broker or the producer is gone, so the records not yet
/// sent again share that error (see [`shared_error`]) instead of each waiting out a delivery timeout.
/// Any other failure concerns its record only.
///
/// After the first one, no record is taken up once [`ISOLATION_BUDGET`] has passed since `started`; the
/// records left get a `Backpressure` error, which the relay requeues without counting an attempt.
///
/// `send_one` also says whether the message is known to be at fault, as [`KafkaPublisher::send`].
async fn isolate<F, Fut>(
    messages: &[PublishableMessage],
    mut results: Vec<PublishResult>,
    transactional: bool,
    started: Instant,
    mut send_one: F,
) -> Vec<PublishResult>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = (PublishResult, bool)>,
{
    let send_again = |e: &PublishError| match e.kind {
        PublishErrorKind::Poison => true,
        PublishErrorKind::Fatal => transactional,
        _ => false,
    };
    let suspects: Vec<usize> = (0..results.len())
        .filter(|&i| results[i].outcome.as_ref().is_err_and(send_again))
        .collect();
    if suspects.len() < 2 {
        return results;
    }
    let mut stopped_by: Option<(PublishError, Option<&str>)> = None;
    for (nth, i) in suspects.into_iter().enumerate() {
        if let Some((error, topic)) = &stopped_by {
            results[i].outcome = Err(shared_error(error, *topic, &messages[i]));
            continue;
        }
        // The first one goes out even when the batch used up the budget. Otherwise a batch that
        // always does would come back uncounted for ever, and its poison record with it.
        if nth > 0 && started.elapsed() >= ISOLATION_BUDGET {
            results[i].outcome = Err(PublishError {
                kind: PublishErrorKind::Backpressure,
                class: "IsolationBudgetExceeded".into(),
                message: "not sent again: the time budget for sending records alone is used up"
                    .into(),
            });
            continue;
        }
        let (result, its_fault) = send_one(i).await;
        if let Err(e) = &result.outcome
            && e.kind == PublishErrorKind::Retriable
        {
            let topic = its_fault.then_some(messages[i].topic.as_str());
            stopped_by = Some((e.clone(), topic));
        }
        results[i] = result;
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    fn failed(id: i64, kind: PublishErrorKind, class: &str) -> PublishResult {
        PublishResult {
            record_id: id,
            outcome: Err(PublishError {
                kind,
                class: class.into(),
                message: class.into(),
            }),
        }
    }

    fn ok(id: i64) -> PublishResult {
        PublishResult {
            record_id: id,
            outcome: Ok(()),
        }
    }

    fn message(id: i64) -> PublishableMessage {
        PublishableMessage {
            topic: "orders".into(),
            key: "k".into(),
            value: vec![],
            headers: Default::default(),
            record_id: id,
            message_id: format!("m{id}"),
        }
    }

    fn messages(n: i64) -> Vec<PublishableMessage> {
        (1..=n).map(message).collect()
    }

    /// Runs the rule outside a transaction, with `script` as the answers of the second round;
    /// returns the final classes (`ok` for a success) and how many records were sent again.
    async fn run(first: Vec<PublishResult>, script: Vec<PublishResult>) -> (Vec<String>, usize) {
        let mut script: VecDeque<_> = script.into();
        let mut resent = 0;
        let messages = messages(first.len() as i64);
        let results = isolate(&messages, first, false, Instant::now(), |_| {
            resent += 1;
            let next = script.pop_front().expect("sent again more than scripted");
            async move { (next, false) }
        })
        .await;
        let classes = results
            .iter()
            .map(|r| {
                r.outcome
                    .as_ref()
                    .err()
                    .map_or("ok".into(), |e| e.class.clone())
            })
            .collect();
        (classes, resent)
    }

    use PublishErrorKind::{Fatal, Poison, Retriable};

    /// A connected publisher on a slow mock broker with a cancelled `publish` in flight, so that
    /// closing its client has real work to do.
    async fn busy_publisher() -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        KafkaPublisher,
    ) {
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic("orders", 1, 1).unwrap();
        mock.broker_round_trip_time(1, std::time::Duration::from_secs(2))
            .unwrap();
        let publisher = KafkaPublisher::new(KafkaConfig::new([mock.bootstrap_servers()]));
        publisher.connect().await.unwrap();
        let batch = messages(1);
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            publisher.publish(&batch),
        )
        .await;
        (mock, publisher)
    }

    // Wall-clock, but relative: the same close done in place is the yardstick, not a fixed limit.
    #[tokio::test]
    async fn dropping_a_connected_publisher_does_not_wait_for_the_client() {
        let (_mock, in_place) = busy_publisher().await;
        let producer = in_place.slot.lock().await.producer.take().unwrap();
        let started = std::time::Instant::now();
        drop(producer);
        let close_time = started.elapsed();

        let (_mock2, publisher) = busy_publisher().await;
        let started = std::time::Instant::now();
        drop(publisher);
        let drop_time = started.elapsed();

        assert!(
            drop_time * 4 < close_time,
            "dropping took {drop_time:?}, closing the client takes {close_time:?}"
        );
    }

    #[tokio::test]
    async fn a_fatal_error_is_judged_per_record_only_in_a_transaction() {
        for (transactional, expected) in [(false, ["Denied"; 2]), (true, ["Alone"; 2])] {
            let first = vec![failed(1, Fatal, "Denied"), failed(2, Fatal, "Denied")];
            let alone = |_| async { (failed(1, Fatal, "Alone"), true) };
            let batch = messages(2);
            let results = isolate(&batch, first, transactional, Instant::now(), alone).await;
            let classes = results
                .iter()
                .map(|r| &r.outcome.as_ref().unwrap_err().class);
            assert_eq!(classes.collect::<Vec<_>>(), expected);
        }
    }

    #[tokio::test]
    async fn a_single_poison_record_is_not_sent_again() {
        let first = vec![ok(1), failed(2, Poison, "TooBig"), ok(3)];
        let (classes, resent) = run(first, vec![]).await;
        assert_eq!(classes, ["ok", "TooBig", "ok"]);
        assert_eq!(resent, 0);
    }

    #[tokio::test]
    async fn each_poison_record_takes_the_result_of_its_own_send() {
        let first = vec![failed(1, Poison, "A"), ok(2), failed(3, Poison, "B")];
        let again = vec![ok(1), failed(3, Poison, "C")];
        let (classes, resent) = run(first, again).await;
        assert_eq!(classes, ["ok", "ok", "C"]);
        assert_eq!(resent, 2);
    }

    #[tokio::test]
    async fn isolation_stops_when_the_broker_goes_away() {
        let first = vec![
            failed(1, Poison, "A"),
            failed(2, Poison, "B"),
            ok(3),
            failed(4, Poison, "C"),
        ];
        // The first send again hits a dead broker: the other two are not tried.
        let again = vec![failed(1, Retriable, "MessageTimedOut")];
        let (classes, resent) = run(first, again).await;
        assert_eq!(
            classes,
            [
                "MessageTimedOut",
                "MessageTimedOut",
                "ok",
                "MessageTimedOut"
            ]
        );
        assert_eq!(resent, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_second_round_stops_after_its_time_budget() {
        let first: Vec<_> = (1..=4).map(|i| failed(i, Poison, "A")).collect();
        let started = Instant::now();
        let mut resent = 0;
        let results = isolate(&messages(4), first, false, started, |i| {
            resent += 1;
            async move {
                tokio::time::sleep(Duration::from_secs(6)).await; // slow, but it succeeds
                (ok(i as i64 + 1), false)
            }
        })
        .await;
        // Sent at 0 s and 6 s; at 12 s the 10 s budget is gone.
        assert_eq!(resent, 2);
        let kinds: Vec<_> = results
            .iter()
            .map(|r| r.outcome.as_ref().err().map(|e| e.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                None,
                None,
                Some(PublishErrorKind::Backpressure),
                Some(PublishErrorKind::Backpressure)
            ]
        );
        let message = &results[3].outcome.as_ref().unwrap_err().message;
        assert!(message.contains("time budget"), "{message}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_record_is_sent_again_whatever_the_first_round_took() {
        let first = (1..=3).map(|i| failed(i, Poison, "A")).collect();
        let started = Instant::now();
        tokio::time::advance(ISOLATION_BUDGET * 2).await;
        let too_big = |_| async { (failed(1, Poison, "TooBig"), false) };
        let results = isolate(&messages(3), first, false, started, too_big).await;
        let classes: Vec<_> = results
            .iter()
            .map(|r| r.outcome.as_ref().unwrap_err().class.as_str())
            .collect();
        assert_eq!(
            classes,
            [
                "TooBig",
                "IsolationBudgetExceeded",
                "IsolationBudgetExceeded"
            ]
        );
    }

    #[test]
    fn redact_hides_configured_values_only() {
        let text = "Failed to open /etc/hunter2.pem with key hunter2 on broker a:9092";
        assert_eq!(
            redact(text, ["hunter2", ""].into_iter()),
            "Failed to open /etc/***.pem with key *** on broker a:9092"
        );
        // librdkafka trims a value before it repeats it.
        assert_eq!(
            redact("bad key hunter2", [" hunter2\n"].into_iter()),
            "bad key ***"
        );
    }

    #[tokio::test]
    async fn another_failure_in_the_second_round_concerns_its_record_only() {
        let first = vec![failed(1, Poison, "A"), failed(2, Poison, "B")];
        let again = vec![failed(1, Fatal, "Denied"), ok(2)];
        let (classes, resent) = run(first, again).await;
        assert_eq!(classes, ["Denied", "ok"]);
        assert_eq!(resent, 2);
    }
}
