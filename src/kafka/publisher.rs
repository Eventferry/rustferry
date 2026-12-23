//! The Kafka [`Publisher`]: sends a batch, reports one result per message.

use std::slice;
use std::sync::{Arc, Mutex};

use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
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

/// Publishes outbox batches to Kafka with librdkafka.
///
/// `publish` holds a lock for the whole batch, so batches never interleave.
pub struct KafkaPublisher {
    config: KafkaConfig,
    context: Context,
    producer: tokio::sync::Mutex<Option<Client>>,
}

impl KafkaPublisher {
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            config,
            context: Context::default(),
            producer: tokio::sync::Mutex::new(None),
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
}

impl Drop for KafkaPublisher {
    /// Closing a client joins librdkafka's threads and may flush, so it must not run on an async worker.
    fn drop(&mut self) {
        let Some(producer) = self.producer.get_mut().take() else {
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

impl Publisher for KafkaPublisher {
    async fn connect(&self) -> Result<(), BoxError> {
        let mut slot = self.producer.lock().await;
        if slot.is_some() {
            return Ok(());
        }
        if let Ok(mut last) = self.context.last_error.lock() {
            *last = None;
        }
        let producer = self.build_producer()?;
        let (probe, timeout) = (producer.clone(), self.config.connect_timeout);
        let reachable =
            tokio::task::spawn_blocking(move || probe.client().fetch_cluster_id(timeout).is_some())
                .await?;
        if !reachable {
            close(producer).await?;
            return Err(self.unreachable_error());
        }
        *slot = Some(producer);
        Ok(())
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let slot = self.producer.lock().await;
        let producer = slot
            .as_ref()
            .ok_or("the Kafka publisher is not connected")?;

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
        let started = Instant::now();
        let results = async {
            let results = send(producer, messages).await;
            isolate_poison(results, started, |i| send_one(producer, &messages[i])).await
        }
        .instrument(span)
        .await;
        Ok(results)
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        let Some(producer) = self.producer.lock().await.take() else {
            return Ok(());
        };
        let limit = self.config.connect_timeout;
        tokio::task::spawn_blocking(move || producer.flush(limit)).await??;
        Ok(())
    }
}

/// Replaces every occurrence of a configured value with `***`.
fn redact<'a>(text: &str, values: impl Iterator<Item = &'a str>) -> String {
    values
        .filter(|v| !v.is_empty())
        .fold(text.to_owned(), |text, v| text.replace(v, "***"))
}

/// Drops the producer on a blocking thread: dropping waits for librdkafka's threads.
async fn close(producer: Client) -> Result<(), BoxError> {
    tokio::task::spawn_blocking(move || drop(producer)).await?;
    Ok(())
}

/// Queues the messages in order, then waits for every delivery. Returns one result per message,
/// in input order. A full queue fails that message at once (`Backpressure`) and does not wait.
async fn send(producer: &Client, messages: &[PublishableMessage]) -> Vec<PublishResult> {
    let fatal = || producer.client().fatal_error().map(|(code, _)| code);
    let mut queued = Vec::with_capacity(messages.len());
    for m in messages {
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
        queued.push(producer.send_result(record).map_err(|(e, _)| e));
    }

    let mut results = Vec::with_capacity(messages.len());
    for (m, queued) in messages.iter().zip(queued) {
        let failure = match queued {
            Ok(delivery) => match delivery.await {
                Ok(Ok(_)) => None,
                Ok(Err((e, _))) => Some(e),
                Err(_) => Some(KafkaError::Canceled),
            },
            Err(e) => Some(e),
        };
        results.push(PublishResult {
            record_id: m.record_id,
            outcome: failure.map_or(Ok(()), |e| Err(to_publish_error(&e, fatal()))),
        });
    }
    results
}

/// `send` for a single message.
async fn send_one(producer: &Client, message: &PublishableMessage) -> PublishResult {
    let mut results = send(producer, slice::from_ref(message)).await;
    results.remove(0) // `send` answers once per message
}

/// How long after the start of a `publish` the second round of [`isolate_poison`] may still begin a send.
const ISOLATION_BUDGET: Duration = Duration::from_secs(10);

/// One poison record must not sink its batch mates: when two or more came back `Poison`, each is
/// sent again alone and takes the result of its own send. The first retriable failure there means the
/// broker is gone, so the records not yet sent again take that error instead of each waiting
/// out a delivery timeout. Any other failure concerns its record only.
///
/// No further send starts once [`ISOLATION_BUDGET`] has passed since `started`; the records left
/// get a `Backpressure` error, which the relay requeues without counting an attempt.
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
    let mut broker_gone: Option<PublishError> = None;
    for i in poisoned {
        if let Some(error) = &broker_gone {
            results[i].outcome = Err(error.clone());
            continue;
        }
        if started.elapsed() >= ISOLATION_BUDGET {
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
            broker_gone = Some(e.clone());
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
        let producer = in_place.producer.lock().await.take().unwrap();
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

    #[test]
    fn redact_hides_configured_values_only() {
        let text = "Failed to open /etc/hunter2.pem with key hunter2 on broker a:9092";
        assert_eq!(
            redact(text, ["hunter2", ""].into_iter()),
            "Failed to open /etc/***.pem with key *** on broker a:9092"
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
