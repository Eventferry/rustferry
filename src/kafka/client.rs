//! What every librdkafka client here shares: how it is built, what its errors say, and the topic list.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, FromClientConfigAndContext};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::types::RDKafkaConfRes;

use super::KafkaConfig;
use crate::BoxError;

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

/// The client of the publisher, and the one that `KafkaAdmin` connects with: rdkafka's `AdminClient`
/// never hands librdkafka's errors to its [`Context`], so it could not say why it reached no broker.
pub(super) type Client = FutureProducer<Context>;

/// Builds a client from the settings. `context` forgets the errors of the client before it.
pub(super) fn create<T>(config: &KafkaConfig, context: &Context) -> Result<T, BoxError>
where
    T: FromClientConfigAndContext<Context>,
{
    if let Ok(mut last) = context.last_error.lock() {
        *last = None;
    }
    let mut client = ClientConfig::new();
    for (key, value) in config.properties() {
        client.set(key, value);
    }
    client
        .create_with_context(context.clone())
        .map_err(|e| property_error(config, e))
}

/// librdkafka's own error text often repeats the offending value, which may be a secret that
/// was set under the wrong key, so the message is built from the key and the result code.
fn property_error(config: &KafkaConfig, error: KafkaError) -> BoxError {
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
        KafkaError::ClientCreation(text) => redact(&text, config.raw_values()).into(),
        other => other.into(),
    }
}

/// Waits until a broker has answered. Blocks.
pub(super) fn reach(
    client: &Client,
    config: &KafkaConfig,
    context: &Context,
    limit: Duration,
) -> Result<(), BoxError> {
    match client.client().fetch_cluster_id(limit) {
        Some(_) => Ok(()),
        None => Err(unreachable_error(config, context, limit)),
    }
}

/// The error of a client that found no broker: where it looked, for how long, and why not.
fn unreachable_error(config: &KafkaConfig, context: &Context, waited: Duration) -> BoxError {
    let properties = config.properties();
    let brokers = properties
        .get("bootstrap.servers")
        .or_else(|| properties.get("metadata.broker.list"))
        .map_or("", String::as_str);
    let reason = context
        .last_error
        .lock()
        .ok()
        .and_then(|last| last.clone())
        .map(|r| format!("; last error: {r}"))
        .unwrap_or_default();
    format!("no Kafka broker reachable at {brokers} within {waited:?}{reason}").into()
}

/// The topics a client may see, with their partition counts.
pub(super) type Topics = BTreeMap<String, usize>;

/// Always the whole list: a broker that creates topics by itself creates one it is asked for by name.
pub(super) fn list_topics(client: &Client, limit: Duration) -> KafkaResult<Topics> {
    let metadata = client.client().fetch_metadata(None, limit)?;
    let topics = metadata.topics().iter();
    Ok(topics
        .map(|t| (t.name().to_owned(), t.partitions().len()))
        .collect())
}

/// Calls `list` until `ready` accepts the topics, for at most `patience`, and returns the last ones.
/// A broker lists a change a moment after the controller has made it, later under load. Blocks.
pub(super) fn settle(
    patience: Duration,
    list: impl Fn() -> KafkaResult<Topics>,
    ready: impl Fn(&Topics) -> bool,
) -> KafkaResult<Topics> {
    let started = Instant::now();
    loop {
        let topics = list()?;
        if ready(&topics) || started.elapsed() >= patience {
            return Ok(topics);
        }
        std::thread::sleep(Duration::from_millis(50));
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn settle_looks_again_until_the_change_is_listed_or_its_patience_ends() {
        let looks = Cell::new(0);
        // Listed from the third look on.
        let list = || {
            looks.set(looks.get() + 1);
            let listed = (looks.get() >= 3).then(|| ("orders".to_owned(), 1));
            Ok(listed.into_iter().collect())
        };
        let ready = |topics: &Topics| topics.contains_key("orders");

        assert!(settle(Duration::ZERO, list, ready).unwrap().is_empty());
        assert_eq!(looks.get(), 1);
        assert!(ready(
            &settle(Duration::from_secs(60), list, ready).unwrap()
        ));
        assert_eq!(looks.get(), 3);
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
}
