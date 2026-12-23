//! The Kafka [`Publisher`]: sends a batch, reports one result per message.

use std::slice;
use std::sync::{Arc, Mutex};

use futures_util::stream::{FuturesUnordered, StreamExt};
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
use crate::{
    BoxError, PublishError, PublishErrorKind, PublishResult, PublishableMessage, Publisher,
};

/// Logs librdkafka's client errors and keeps the last reason, so a failed `connect` can name it.
#[derive(Clone, Default)]
struct Context {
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

type Client = FutureProducer<Context>;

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
/// did not end cleanly, is replaced by the next `publish`.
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

    /// Sends the messages once and reports one result per message, in input order.
    async fn send(&self, slot: &mut Slot, messages: &[PublishableMessage]) -> Vec<PublishResult> {
        let Some(producer) = &slot.producer else {
            // Only a fence recovery that could not connect leaves no producer here.
            let error = PublishError {
                kind: PublishErrorKind::Retriable,
                class: "NotConnected".into(),
                message: "the Kafka publisher lost its connection".into(),
            };
            return same_result(messages, &Err(error));
        };
        let results = if self.transactional {
            // Stays set when this future is dropped before the transaction has ended.
            slot.broken = true;
            let limit = self.config.connect_timeout;
            let (outcome, ended) = send_in_transaction(producer, messages, limit).await;
            slot.broken = !ended;
            same_result(messages, &outcome)
        } else {
            send(producer, messages).await
        };
        if let Some(error) = fence(&results) {
            tracing::warn!(%error, records = messages.len(), "kafka producer fenced");
        }
        results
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
            let mut results = self.send(&mut slot, messages).await;
            if self.config.auto_recover_from_fence && fence(&results).is_some() {
                match self.replace(&mut slot).await {
                    Ok(()) => results = self.send(&mut slot, messages).await,
                    Err(error) => tracing::warn!(%error, "no new kafka producer after a fence"),
                }
            }
            // The sends run one after the other; the lock only lends the slot to each in turn.
            let slot = &tokio::sync::Mutex::new(&mut *slot);
            isolate_poison(results, started, |i| async move {
                let mut slot = slot.lock().await;
                let mut result = self.send(&mut slot, slice::from_ref(&messages[i])).await;
                result.remove(0) // `send` answers once per message
            })
            .await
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

fn same_result(
    messages: &[PublishableMessage],
    outcome: &Result<(), PublishError>,
) -> Vec<PublishResult> {
    messages
        .iter()
        .map(|m| PublishResult {
            record_id: m.record_id,
            outcome: outcome.clone(),
        })
        .collect()
}

/// Queues a message and returns its delivery.
fn enqueue(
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
        results.push(PublishResult {
            record_id: m.record_id,
            outcome: outcome.map_err(|e| to_publish_error(&e, fatal())),
        });
    }
    results
}

/// Runs a transaction call, which blocks, on a blocking thread.
async fn blocking(
    producer: &Client,
    call: impl FnOnce(&Client) -> KafkaResult<()> + Send + 'static,
) -> KafkaResult<()> {
    let producer = producer.clone();
    tokio::task::spawn_blocking(move || call(&producer))
        .await
        .unwrap_or(Err(KafkaError::Canceled))
}

/// Sends the messages in one transaction. Returns the outcome they share, and whether the
/// transaction has ended for certain, so that the producer can begin another one.
async fn send_in_transaction(
    producer: &Client,
    messages: &[PublishableMessage],
    limit: Duration,
) -> (Result<(), PublishError>, bool) {
    let (mut outcome, mut ended) = transact(producer, messages, limit).await;
    // A message the broker rejected leaves a gap in the sequence numbers, and the next transaction
    // runs into it. Its abort repairs the producer, so repeat it once: without that, healthy records
    // would be dead-lettered as `Fenced`.
    if ended && outcome.as_ref().is_err_and(is_sequence_error) {
        (outcome, ended) = transact(producer, messages, limit).await;
    }
    let outcome = outcome.map_err(|e| match producer.client().fatal_error() {
        // This is the cause, whatever the first failure looked like.
        Some((cause, _)) => to_publish_error(&KafkaError::Global(cause), None),
        None => to_publish_error(&e, None),
    });
    (outcome, ended)
}

async fn transact(
    producer: &Client,
    messages: &[PublishableMessage],
    limit: Duration,
) -> (KafkaResult<()>, bool) {
    if let Err(e) = blocking(producer, |p| p.begin_transaction()).await {
        return (Err(e), false);
    }
    let error = match deliver_all(producer, messages).await {
        Ok(()) => match blocking(producer, move |p| p.commit_transaction(limit)).await {
            Ok(()) => return (Ok(()), true),
            Err(e) if requires_abort(&e) => e,
            // Unknown outcome: the commit may still go through.
            Err(e) => return (Err(e), false),
        },
        Err(e) => abort_reason(producer, e).await,
    };
    let aborted = blocking(producer, move |p| abort(p, limit)).await;
    let records = messages.len();
    match &aborted {
        Ok(()) => tracing::warn!(%error, records, "kafka transaction aborted"),
        Err(abort_error) => {
            tracing::warn!(%error, %abort_error, records, "kafka transaction not aborted cleanly");
        }
    }
    (Err(error), aborted.is_ok())
}

/// How long one abort call may take before [`abort`] makes the next one.
const ABORT_STEP: Duration = Duration::from_millis(250);

/// Aborts within `limit`, in short calls that resume each other. librdkafka purges its queue only
/// when a call starts, and a request in flight can fail after that and put its messages back. They
/// are never sent, so a single call would wait for them until its time is up.
fn abort(producer: &Client, limit: Duration) -> KafkaResult<()> {
    let started = std::time::Instant::now();
    loop {
        let left = limit.saturating_sub(started.elapsed());
        match producer.abort_transaction(left.min(ABORT_STEP)) {
            Err(KafkaError::Transaction(e))
                if e.code() == RDKafkaErrorCode::OperationTimedOut && left > ABORT_STEP => {}
            aborted => return aborted,
        }
    }
}

/// Queues the messages in order and waits for their deliveries. The first failure in time ends it:
/// one failed message fails the transaction, so there is no point in waiting for the others.
async fn deliver_all(producer: &Client, messages: &[PublishableMessage]) -> KafkaResult<()> {
    let mut deliveries = FuturesUnordered::new();
    for m in messages {
        deliveries.push(enqueue(producer, m)?);
    }
    while let Some(delivery) = deliveries.next().await {
        delivery?;
    }
    Ok(())
}

/// Once a transaction has failed, librdkafka purges what is queued and refuses what follows. These
/// errors can arrive before the one that caused them, or without it, so ask for the cause: `begin`
/// changes nothing in an open transaction, and is refused with the error that failed it.
async fn abort_reason(producer: &Client, error: KafkaError) -> KafkaError {
    use RDKafkaErrorCode::{PurgeInflight, PurgeQueue, State};
    if !matches!(
        error.rdkafka_error_code(),
        Some(PurgeQueue | PurgeInflight | State)
    ) {
        return error;
    }
    match blocking(producer, |p| p.begin_transaction()).await {
        Err(cause) if requires_abort(&cause) => cause,
        _ => error,
    }
}

/// The errors that make librdkafka renew the producer epoch, and with it the numbering, on abort.
fn is_sequence_error(error: &KafkaError) -> bool {
    use RDKafkaErrorCode::{OutOfOrderSequenceNumber, UnknownProducerId};
    matches!(
        error.rdkafka_error_code(),
        Some(OutOfOrderSequenceNumber | UnknownProducerId)
    )
}

fn requires_abort(error: &KafkaError) -> bool {
    matches!(error, KafkaError::Transaction(e) if e.txn_requires_abort())
}

/// How long after the start of a `publish` the second round of [`isolate_poison`] may still begin a
/// send, its first one aside.
const ISOLATION_BUDGET: Duration = Duration::from_secs(10);

/// One poison record must not sink its batch mates: when two or more came back `Poison`, each is
/// sent again alone and takes the result of its own send. The first retriable failure there means the
/// broker or the producer is gone, so the records not yet sent again take that error instead of each
/// waiting out a delivery timeout. Any other failure concerns its record only.
///
/// After the first one, no send starts once [`ISOLATION_BUDGET`] has passed since `started`; the
/// records left get a `Backpressure` error, which the relay requeues without counting an attempt.
async fn isolate_poison<F, Fut>(
    mut results: Vec<PublishResult>,
    started: Instant,
    mut send_one: F,
) -> Vec<PublishResult>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = PublishResult>,
{
    let poisoned: Vec<usize> = (0..results.len())
        .filter(|&i| {
            results[i]
                .outcome
                .as_ref()
                .is_err_and(|e| e.kind == PublishErrorKind::Poison)
        })
        .collect();
    if poisoned.len() < 2 {
        return results;
    }
    let mut stopped_by: Option<PublishError> = None;
    for (nth, i) in poisoned.into_iter().enumerate() {
        if let Some(error) = &stopped_by {
            results[i].outcome = Err(error.clone());
            continue;
        }
        // The first one goes out even when the batch used up the budget. Otherwise a batch that
        // always does would come back uncounted for ever, and its poison record with it.
        if nth > 0 && started.elapsed() >= ISOLATION_BUDGET {
            results[i].outcome = Err(PublishError {
                kind: PublishErrorKind::Backpressure,
                class: "IsolationBudgetExceeded".into(),
                message: "not sent again: poison isolation used up its time budget".into(),
            });
            continue;
        }
        let result = send_one(i).await;
        if let Err(e) = &result.outcome
            && e.kind == PublishErrorKind::Retriable
        {
            stopped_by = Some(e.clone());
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

    /// Runs the rule with `script` as the answers of the second round; returns the final classes
    /// (`ok` for a success) and how many records were sent again.
    async fn run(first: Vec<PublishResult>, script: Vec<PublishResult>) -> (Vec<String>, usize) {
        let mut script: VecDeque<_> = script.into();
        let mut resent = 0;
        let results = isolate_poison(first, Instant::now(), |_| {
            resent += 1;
            let next = script.pop_front().expect("sent again more than scripted");
            async move { next }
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

    use PublishErrorKind::{Poison, Retriable};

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
        let batch = [PublishableMessage {
            topic: "orders".into(),
            key: "k".into(),
            value: vec![],
            headers: Default::default(),
            record_id: 1,
            message_id: "m1".into(),
        }];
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
        let results = isolate_poison(first, started, |i| {
            resent += 1;
            async move {
                tokio::time::sleep(Duration::from_secs(6)).await; // slow, but it succeeds
                ok(i as i64 + 1)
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
        let results =
            isolate_poison(first, started, |_| async { failed(1, Poison, "TooBig") }).await;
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
        let again = vec![failed(1, PublishErrorKind::Fatal, "Denied"), ok(2)];
        let (classes, resent) = run(first, again).await;
        assert_eq!(classes, ["Denied", "ok"]);
        assert_eq!(resent, 2);
    }
}
