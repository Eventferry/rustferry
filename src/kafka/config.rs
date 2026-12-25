use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

/// Sets of librdkafka keys that name the same property: setting one drops our default for the others.
const ALIASES: &[&[&str]] = &[
    &["bootstrap.servers", "metadata.broker.list"],
    &["acks", "request.required.acks"],
    &["message.timeout.ms", "delivery.timeout.ms"],
];

/// Kafka producer settings. The defaults match the TypeScript publisher.
///
/// # Time limits
///
/// With the defaults and a healthy producer, one `publish` takes at most
///
/// * 40 seconds without a transactional id: 20 for the batch (`message.timeout.ms`) and 20 for a
///   record that is sent again alone, to find out which one was bad. More of those start only within
///   the first 10 seconds.
/// * 80 seconds with one: the same two sends, but each is a transaction of up to 40 seconds, because
///   its commit and its abort may take `connect_timeout` each.
///
/// Recovery comes on top. A broken producer is replaced, before the batch and also before a record
/// that is sent again alone: connecting takes up to `connect_timeout`, or twice that with a
/// transactional id. Before the batch it may have to wait as long again for a connect whose caller
/// gave up. With a transactional id there is more: after a fence the publisher may connect again and
/// send the batch once more (see [`auto_recover_from_fence`](Self::auto_recover_from_fence)), and
/// after a sequence error each transaction is repeated once, so a batch can go out four times. All of
/// it together is
///
/// * 70 seconds without a transactional id: 20 to connect, 20 for the batch, 10 to connect again and
///   20 for the record alone.
/// * 320 seconds with one: 40 to connect, 80 for the batch, 20 to connect after a fence, 80 for the
///   batch again, 20 to connect once more and 80 for the record alone.
///
/// With a transactional id, a record for a topic this client may not write to usually costs the
/// producer. A batch with many of them connects again and again, until the 10 seconds are over.
///
/// A relay tick publishes its batch and then the dead-letter copies, which can double these times.
/// Once a tick outlasts the claim timeout ([`crate::DEFAULT_CLAIM_TIMEOUT`], 60 seconds), another
/// relay may take the rows and send them again, so that consumers see them twice.
///
/// # Batch size
///
/// With a transactional id the whole batch has to fit into librdkafka's local queue
/// (`queue.buffering.max.messages`, `queue.buffering.max.kbytes`): a larger one fails with
/// `Backpressure` every time and never goes out.
#[derive(Clone)]
pub struct KafkaConfig {
    pub brokers: Vec<String>,
    /// Defaults to `"eventferry"`.
    pub client_id: String,
    /// Enables the transactional producer when set. Each running instance needs its own id.
    pub transactional_id: Option<String>,
    /// What to do when another producer with the same `transactional_id` has fenced this one.
    ///
    /// Off (the default), the publisher stays fenced: `publish` returns `Fenced`, and the relay gives
    /// its rows back and ends with that error. The other instance goes on alone.
    ///
    /// On, the publisher connects again and sends the batch once more. That takes the id back and
    /// fences the other producer, so two running instances that share an id would throw each other
    /// out; turn it on only if there is never more than one. The relay still ends if the second send
    /// is fenced as well, or if no new connection comes about.
    pub auto_recover_from_fence: bool,
    /// Limits each of these on its own: reaching a broker, listing the topics for
    /// [`validate_topics`](Self::validate_topics), taking over the transactional id, and committing or
    /// aborting a transaction. Also each step of [`KafkaAdmin::ensure_topics`](super::KafkaAdmin::ensure_topics).
    /// Defaults to 10 seconds.
    pub connect_timeout: Duration,
    /// Topics that must exist when the publisher connects, dead-letter topic included. Empty (the
    /// default) checks nothing.
    ///
    /// `connect` fails and names every topic that is missing, and with it the relay ends before it has
    /// claimed a row. It does so before it takes over the transactional id, so an instance with wrong
    /// settings leaves the running one alone. A topic this client may not describe counts as missing.
    /// A new topic can take a moment to show, so the check looks for up to 2 seconds before it fails.
    /// The check never creates a topic, and it is not repeated when a lost connection is replaced.
    pub validate_topics: Vec<String>,
    properties: BTreeMap<String, String>,
}

impl KafkaConfig {
    pub fn new(brokers: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            brokers: brokers.into_iter().map(Into::into).collect(),
            client_id: "eventferry".into(),
            transactional_id: None,
            auto_recover_from_fence: false,
            connect_timeout: Duration::from_secs(10),
            validate_topics: Vec::new(),
            properties: BTreeMap::new(),
        }
    }

    /// Sets a raw librdkafka property. It wins over our defaults, also through an alias.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    /// The values set with [`set`](Self::set): the ones that may be secrets.
    pub(crate) fn raw_values(&self) -> impl Iterator<Item = &str> {
        self.properties.values().map(String::as_str)
    }

    /// The settings for a client that sends no messages. It asks for no producer id, which would take
    /// rights of its own, and leaves the transactional id alone.
    pub(crate) fn without_producing(&self) -> Self {
        let mut config = self.clone();
        config.transactional_id = None;
        for key in ["transactional.id", "enable.gapless.guarantee"] {
            config.properties.remove(key);
        }
        config.set("enable.idempotence", "false")
    }

    pub(crate) fn properties(&self) -> BTreeMap<String, String> {
        let mut p: BTreeMap<String, String> = [
            ("bootstrap.servers", self.brokers.join(",")),
            ("client.id", self.client_id.clone()),
            ("partitioner", "murmur2_random".into()),
            ("enable.idempotence", "true".into()),
            ("acks", "all".into()),
            ("message.timeout.ms", "20000".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        if let Some(id) = &self.transactional_id {
            p.insert("transactional.id".into(), id.clone());
            p.insert("transaction.timeout.ms".into(), "60000".into());
        }
        for (key, value) in &self.properties {
            for alias in ALIASES.iter().filter(|set| set.contains(&key.as_str())) {
                for sibling in *alias {
                    p.remove(*sibling);
                }
            }
            p.insert(key.clone(), value.clone());
        }
        p
    }
}

// Raw properties can hold secrets (`sasl.password`, `ssl.key.pem`), so only their keys are shown.
impl fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("brokers", &self.brokers)
            .field("client_id", &self.client_id)
            .field("transactional_id", &self.transactional_id)
            .field("auto_recover_from_fence", &self.auto_recover_from_fence)
            .field("connect_timeout", &self.connect_timeout)
            .field("validate_topics", &self.validate_topics)
            .field("properties", &self.properties.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PublishErrorKind::{Fenced, Retriable};
    use crate::kafka::classify::to_publish_error;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    use std::time::Duration;

    #[test]
    fn defaults_match_the_ts_publisher() {
        let p = KafkaConfig::new(["a:9092", "b:9092"]).properties();
        for (k, v) in [
            ("bootstrap.servers", "a:9092,b:9092"),
            ("client.id", "eventferry"),
            ("partitioner", "murmur2_random"),
            ("enable.idempotence", "true"),
            ("acks", "all"),
            ("message.timeout.ms", "20000"),
        ] {
            assert_eq!(p[k], v, "{k}");
        }
        assert!(!p.contains_key("transactional.id"));
    }

    #[test]
    fn transactional_id_adds_the_transaction_settings() {
        let mut c = KafkaConfig::new(["a:9092"]);
        c.transactional_id = Some("orders-0".into());
        let p = c.properties();
        assert_eq!(
            (
                p["transactional.id"].as_str(),
                p["transaction.timeout.ms"].as_str()
            ),
            ("orders-0", "60000")
        );
    }

    #[test]
    fn raw_keys_win_even_through_aliases() {
        let p = KafkaConfig::new(["a:9092"])
            .set("delivery.timeout.ms", "5000")
            .set("request.required.acks", "1")
            .set("metadata.broker.list", "z:9092")
            .properties();
        assert_eq!(p["delivery.timeout.ms"], "5000");
        assert_eq!(p["metadata.broker.list"], "z:9092");
        for dropped in ["message.timeout.ms", "acks", "bootstrap.servers"] {
            assert!(!p.contains_key(dropped), "{dropped}");
        }
    }

    #[test]
    fn a_raw_transactional_id_is_passed_through() {
        let p = KafkaConfig::new(["a:9092"])
            .set("transactional.id", "raw-0")
            .properties();
        assert_eq!(p["transactional.id"], "raw-0");
    }

    #[test]
    fn a_client_that_sends_nothing_asks_for_no_producer_id() {
        let mut config = KafkaConfig::new(["a:9092"]).set("sasl.username", "me");
        config.transactional_id = Some("orders-0".into());
        for config in [config.clone(), config.set("transactional.id", "raw-0")] {
            let p = config.without_producing().properties();
            assert!(!p.contains_key("transactional.id"));
            assert_eq!(p["enable.idempotence"], "false");
            assert_eq!(p["sasl.username"], "me");
        }
    }

    #[test]
    fn raw_values_are_the_set_ones_not_our_defaults() {
        let c = KafkaConfig::new(["a:9092"]).set("sasl.password", "hunter2");
        assert_eq!(c.raw_values().collect::<Vec<_>>(), ["hunter2"]);
    }

    #[test]
    fn debug_never_prints_raw_values() {
        let c = KafkaConfig::new(["a:9092"]).set("sasl.password", "hunter2");
        let shown = format!("{c:?}");
        assert!(shown.contains("sasl.password"));
        assert!(!shown.contains("hunter2"));
    }

    #[test]
    fn delivery_gives_up_before_another_relay_reclaims() {
        let ms: u64 = KafkaConfig::new(["a:9092"]).properties()["message.timeout.ms"]
            .parse()
            .unwrap();
        // one tick publishes the batch, then the DLQ copies
        assert!(Duration::from_millis(ms) * 2 < crate::DEFAULT_CLAIM_TIMEOUT);
    }

    #[test]
    fn a_fatal_producer_is_judged_by_its_cause() {
        let e = KafkaError::MessageProduction(RDKafkaErrorCode::Fatal);
        let judged = |cause| to_publish_error(&e, Some(cause));
        assert_eq!(judged(RDKafkaErrorCode::Fenced).kind, Fenced);
        let lost = judged(RDKafkaErrorCode::OutOfOrderSequenceNumber);
        assert_eq!(
            (lost.kind, lost.class.as_str()),
            (Retriable, "OutOfOrderSequenceNumber")
        );
        assert_eq!(to_publish_error(&e, None).kind, Retriable); // the record is not at fault
        let too_large = KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge);
        assert_eq!(
            to_publish_error(&too_large, None).class,
            "MessageSizeTooLarge"
        );
    }
}
