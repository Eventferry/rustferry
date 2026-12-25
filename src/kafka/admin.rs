//! Prepares the topics a service needs, and checks that Kafka can be reached.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use rdkafka::admin::{
    AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication, TopicResult,
};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};

use super::KafkaConfig;
use super::client::{
    Context, create, partition_counts, settled_partition_counts, unreachable_error,
};
use crate::BoxError;

/// A topic for [`KafkaAdmin::ensure_topics`]. What you leave out is up to the broker's defaults.
#[derive(Debug, Clone)]
pub struct TopicSpec {
    name: String,
    /// `None` for the broker's default.
    partitions: Option<i32>,
    /// `None` for the broker's default.
    replication_factor: Option<i32>,
    config: Vec<(String, String)>,
    grow: bool,
}

impl TopicSpec {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            partitions: None,
            replication_factor: None,
            config: Vec::new(),
            grow: false,
        }
    }

    #[must_use]
    pub fn partitions(mut self, count: i32) -> Self {
        self.partitions = Some(count);
        self
    }

    #[must_use]
    pub fn replication_factor(mut self, factor: i32) -> Self {
        self.replication_factor = Some(factor);
        self
    }

    /// Sets a topic setting, such as `retention.ms`. It applies only if the topic is created.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.config.push((key.into(), value.into()));
        self
    }

    /// Adds partitions to an existing topic that has fewer than [`partitions`](Self::partitions).
    /// It never takes any away.
    ///
    /// Growing moves keys: Kafka picks the partition from the key's hash and the partition count. The
    /// old events of an aggregate stay where they are, its new ones may go to another partition, and
    /// a consumer can then read them in the wrong order.
    #[must_use]
    pub fn grow_partitions(mut self) -> Self {
        self.grow = true;
        self
    }

    fn to_create(&self) -> NewTopic<'_> {
        let replication = TopicReplication::Fixed(self.replication_factor.unwrap_or(-1));
        let topic = NewTopic::new(&self.name, self.partitions.unwrap_or(-1), replication);
        let config = self.config.iter();
        config.fold(topic, |topic, (key, value)| topic.set(key, value))
    }

    /// The partition count to grow to from `current`, if it is to grow.
    fn to_grow(&self, current: usize) -> Option<usize> {
        let wanted = usize::try_from(self.partitions?).ok()?;
        (self.grow && current < wanted).then_some(wanted)
    }
}

/// Prepares topics and checks the health of Kafka, over a connection of its own for each call.
///
/// It is separate from [`KafkaPublisher`](super::KafkaPublisher) so that it stays in your hands while
/// the relay owns the publisher.
#[derive(Debug, Clone)]
pub struct KafkaAdmin {
    config: KafkaConfig,
}

impl KafkaAdmin {
    /// Takes the settings of the publisher as they are, a transactional id included: the admin client
    /// does not take the id over.
    pub fn new(config: KafkaConfig) -> Self {
        Self { config }
    }

    /// Creates the topics that do not exist, and leaves the others as they are, except for
    /// [`TopicSpec::grow_partitions`].
    ///
    /// Several instances may call it at once. If a topic fails, the others are still prepared, and the
    /// error names each that failed, with the reason. The client needs the right to describe the
    /// topics, `Create` for the missing ones and `Alter` to grow one.
    ///
    /// [`KafkaConfig::connect_timeout`] limits each step: reaching a broker, listing, creating, growing.
    /// The work goes on if the returned future is dropped.
    pub async fn ensure_topics(
        &self,
        topics: impl IntoIterator<Item = TopicSpec>,
    ) -> Result<(), BoxError> {
        let topics: Vec<_> = topics.into_iter().collect();
        if topics.is_empty() {
            return Ok(());
        }
        let config = self.config.clone();
        let runtime = tokio::runtime::Handle::current();
        // On a blocking thread to the end, because closing a client blocks as well.
        tokio::task::spawn_blocking(move || runtime.block_on(ensure(&config, &topics))).await?
    }

    /// Connects to Kafka, asks a broker for the cluster id, and returns how long that took.
    ///
    /// This proves that the brokers can be reached and accept the login, not that a topic can be
    /// written to. Use it for readiness, not for liveness: a restart does not bring Kafka back.
    ///
    /// Each call opens and closes a connection of its own, so ask every few seconds, not on every
    /// request. `timeout` covers the connecting too; [`KafkaConfig::connect_timeout`] plays no part. A
    /// wrong password also shows only when it is over, because librdkafka keeps trying until then.
    pub async fn health_check(&self, timeout: Duration) -> Result<Duration, BoxError> {
        let config = self.config.clone();
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let _admin = connect(&config, timeout)?;
            Ok(started.elapsed())
        })
        .await?
    }
}

/// Opens a client and waits until a broker has answered. Blocks.
fn connect(config: &KafkaConfig, limit: Duration) -> Result<AdminClient<Context>, BoxError> {
    let context = Context::default();
    let admin: AdminClient<Context> = create(config, &context)?;
    match admin.inner().fetch_cluster_id(limit) {
        Some(_) => Ok(admin),
        None => Err(unreachable_error(config, &context, limit)),
    }
}

async fn ensure(config: &KafkaConfig, topics: &[TopicSpec]) -> Result<(), BoxError> {
    let limit = config.connect_timeout;
    let admin = &connect(config, limit)?;
    let options = &AdminOptions::new()
        .request_timeout(Some(limit))
        .operation_timeout(Some(limit));
    let mut counts = partition_counts(admin.inner(), limit)?;
    let mut failed = Vec::new();

    // One request per topic: librdkafka refuses a whole request over one bad topic, without its name.
    let missing = topics.iter().filter(|t| !counts.contains_key(&t.name));
    let answers = join_all(missing.map(|t| async move {
        let answer = admin.create_topics(&[t.to_create()], options).await;
        (t, single(answer))
    }))
    .await;
    if !answers.is_empty() {
        let mut created = Vec::new();
        for (topic, answer) in answers {
            match answer {
                // The second one: another instance was faster.
                Ok(()) | Err(KafkaError::AdminOp(RDKafkaErrorCode::TopicAlreadyExists)) => {
                    created.push(topic);
                }
                Err(error) => failed.push((topic, error)),
            }
        }
        // Whoever connects next should find them, and the other instance may want fewer partitions.
        counts = settled_partition_counts(admin.inner(), limit, |counts| {
            created.iter().all(|t| counts.contains_key(&t.name))
        })?;
    }

    let too_small =
        |t: &TopicSpec, counts: &BTreeMap<String, usize>| t.to_grow(*counts.get(&t.name)?);
    let growing = topics
        .iter()
        .filter_map(|t| Some((t, too_small(t, &counts)?)));
    let answers = join_all(growing.map(|(t, wanted)| async move {
        let partitions = NewPartitions::new(&t.name, wanted);
        let answer = admin.create_partitions(&[partitions], options).await;
        (t, single(answer))
    }))
    .await;
    if !answers.is_empty() {
        counts = settled_partition_counts(admin.inner(), limit, |counts| {
            answers.iter().all(|(t, _)| too_small(t, counts).is_none())
        })?;
        for (topic, answer) in answers {
            // If it is large enough now, another instance was faster.
            if let Err(error) = answer
                && too_small(topic, &counts).is_some()
            {
                failed.push((topic, error));
            }
        }
    }

    if failed.is_empty() {
        return Ok(());
    }
    let failed: Vec<_> = failed
        .iter()
        .map(|(t, e)| format!("{}: {e}", t.name))
        .collect();
    Err(format!("could not prepare Kafka topics: {}", failed.join("; ")).into())
}

/// The answer to a request about one topic.
fn single(answer: KafkaResult<Vec<TopicResult>>) -> KafkaResult<()> {
    for result in answer? {
        result.map_err(|(_, code)| KafkaError::AdminOp(code))?;
    }
    Ok(())
}
