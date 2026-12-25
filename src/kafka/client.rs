//! What every librdkafka client here shares: how it is built, what its errors say, and the topic list.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::client::{Client, ClientContext};
use rdkafka::config::{ClientConfig, FromClientConfigAndContext};
use rdkafka::error::{KafkaError, KafkaResult};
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

/// The error of a client that found no broker: where it looked, for how long, and why not.
pub(super) fn unreachable_error(
    config: &KafkaConfig,
    context: &Context,
    waited: Duration,
) -> BoxError {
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

/// The topics this client may see, with their partition counts.
///
/// Always the whole list: a broker that creates topics by itself creates one it is asked for by name.
pub(super) fn partition_counts<C: ClientContext>(
    client: &Client<C>,
    limit: Duration,
) -> KafkaResult<BTreeMap<String, usize>> {
    let metadata = client.fetch_metadata(None, limit)?;
    let topics = metadata.topics().iter();
    Ok(topics
        .map(|t| (t.name().to_owned(), t.partitions().len()))
        .collect())
}

/// How long a broker may take to list what the controller has created or grown.
const LISTING_LAG: Duration = Duration::from_secs(2);

/// [`partition_counts`] once `ready` accepts them, or as they are after [`LISTING_LAG`]. Blocks.
pub(super) fn settled_partition_counts<C: ClientContext>(
    client: &Client<C>,
    limit: Duration,
    ready: impl Fn(&BTreeMap<String, usize>) -> bool,
) -> KafkaResult<BTreeMap<String, usize>> {
    let started = Instant::now();
    loop {
        let counts = partition_counts(client, limit)?;
        if ready(&counts) || started.elapsed() >= LISTING_LAG {
            return Ok(counts);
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
