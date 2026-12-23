//! The Kafka [`Publisher`]: sends a batch, reports one result per message.

use std::slice;
use std::sync::{Arc, Mutex};

use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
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
            .map_err(|e| match e {
                // The stock message repeats the value, which may be a secret.
                KafkaError::ClientConfig(_, desc, key, _) => {
                    format!("invalid Kafka property {key}: {desc}").into()
                }
                other => other.into(),
            })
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
        let results = async {
            let results = send(producer, messages).await;
            isolate_poison(results, |i| send(producer, slice::from_ref(&messages[i]))).await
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

/// One poison record must not sink its batch mates: when two or more came back `Poison`, each is
/// sent again alone and takes the result of its own send. The first retriable failure there means the
/// broker is gone, so the records not yet sent again take that error instead of each waiting
/// out a delivery timeout. Any other failure concerns its record only.
async fn isolate_poison<F, Fut>(
    mut results: Vec<PublishResult>,
    mut send_one: F,
) -> Vec<PublishResult>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Vec<PublishResult>>,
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
        let mut again = send_one(i).await;
        let Some(result) = again.pop().filter(|_| again.is_empty()) else {
            continue; // not one result for one message: keep the first answer
        };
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
        let results = isolate_poison(first, |_| {
            resent += 1;
            let next = script.pop_front().expect("sent again more than scripted");
            async move { vec![next] }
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

    #[tokio::test]
    async fn another_failure_in_the_second_round_concerns_its_record_only() {
        let first = vec![failed(1, Poison, "A"), failed(2, Poison, "B")];
        let again = vec![failed(1, PublishErrorKind::Fatal, "Denied"), ok(2)];
        let (classes, resent) = run(first, again).await;
        assert_eq!(classes, ["Denied", "ok"]);
        assert_eq!(resent, 2);
    }
}
