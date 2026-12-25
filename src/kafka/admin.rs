//! Prepares the topics a service needs, and checks that Kafka can be reached.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::slice;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use rdkafka::admin::{
    AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication, TopicResult,
};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use tokio::runtime::Handle;

use super::KafkaConfig;
use super::client::{Client, Context, Topics, create, list_topics, reach, settle};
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

    /// The partition count asked for, 0 if there is none.
    fn wanted(&self) -> usize {
        self.partitions.map_or(0, |n| n.try_into().unwrap_or(0))
    }

    /// Whether the topic is listed and has to grow.
    fn is_too_small(&self, topics: &Topics) -> bool {
        let current = topics.get(&self.name);
        self.grow && current.is_some_and(|n| *n < self.wanted())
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
    /// Takes the settings of the publisher. A transactional id in them is not used, so that the
    /// publisher keeps it.
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            config: config.without_producing(),
        }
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
        self.with_client(self.config.connect_timeout, move |client| {
            Handle::current().block_on(ensure(client, &config, &topics))
        })
        .await
    }

    /// Connects to Kafka, asks a broker for the cluster id, and returns how long that took.
    ///
    /// This proves that the brokers can be reached and accept the login, not that a topic can be
    /// written to. Use it for readiness, not for liveness: a restart does not bring Kafka back.
    ///
    /// Each call opens and closes a connection of its own, so ask every few seconds, not on every
    /// request. `timeout` covers the connecting too; [`KafkaConfig::connect_timeout`] plays no part. A
    /// wrong password also shows only when it is over, because librdkafka keeps trying until then. If
    /// the returned future is dropped, the check still runs to its end in the background.
    pub async fn health_check(&self, timeout: Duration) -> Result<Duration, BoxError> {
        let started = Instant::now();
        self.with_client(timeout, move |_| Ok(started.elapsed()))
            .await
    }

    /// Runs `work` on a blocking thread once a broker has answered. The result is handed over before
    /// the client is closed: that waits for a host name lookup under way, however long it takes.
    async fn with_client<T: Send + 'static>(
        &self,
        limit: Duration,
        work: impl FnOnce(&Client) -> Result<T, BoxError> + Send + 'static,
    ) -> Result<T, BoxError> {
        let (config, context) = (self.config.clone(), Context::default());
        let client: Client = create(&config, &context)?;
        let (tell, result) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let reached = reach(&client, &config, &context, limit);
            let _ = tell.send(reached.and_then(|()| work(&client)));
        });
        result.await?
    }
}

async fn ensure(
    client: &Client,
    config: &KafkaConfig,
    specs: &[TopicSpec],
) -> Result<(), BoxError> {
    let limit = config.connect_timeout;
    let list = || list_topics(client, limit);
    let mut topics = list()?;
    // A topic may be named twice: its first entry creates it, the largest one grows it.
    let mut missing: Vec<_> = specs
        .iter()
        .filter(|s| !topics.contains_key(&s.name))
        .collect();
    missing.sort_by_key(|s| &s.name);
    missing.dedup_by_key(|s| &s.name);
    if missing.is_empty() && !specs.iter().any(|s| s.is_too_small(&topics)) {
        return Ok(());
    }

    let admin: AdminClient<Context> = create(config, &Context::default())?;
    let options = &AdminOptions::new()
        .request_timeout(Some(limit))
        .operation_timeout(Some(limit));
    let mut failed = Vec::new();
    // What was asked for is known to have happened, so the list gets the whole time limit to show it.
    // If it cannot be read, the old one stands, and what it lacks is reported.
    let look = |topics: &mut Topics, ready: &dyn Fn(&Topics) -> bool| {
        settle(limit, list, ready).map(|new| *topics = new).err()
    };

    if !missing.is_empty() {
        let mut refused = request(&missing, async |specs| {
            let new: Vec<_> = specs.iter().map(|s| s.to_create()).collect();
            admin.create_topics(&new, options).await
        })
        .await;
        // Another instance was faster.
        refused.retain(|_, e| *e != KafkaError::AdminOp(RDKafkaErrorCode::TopicAlreadyExists));
        let unlisted = look(&mut topics, &|topics| {
            let mut created = missing.iter().filter(|s| !refused.contains_key(&s.name));
            created.all(|s| topics.contains_key(&s.name))
        });
        failed.extend(unlisted.map(|e| format!("topic list: {e}")));
        failed.extend(missing.iter().filter_map(|s| match refused.get(&s.name) {
            Some(error) => Some(format!("{}: {error}", s.name)),
            None if topics.contains_key(&s.name) => None,
            None => Some(format!(
                "{}: it exists but is not listed after {limit:?}, or hidden from this client",
                s.name
            )),
        }));
    }

    let mut growing: Vec<_> = specs.iter().filter(|s| s.is_too_small(&topics)).collect();
    growing.sort_by_key(|s| (&s.name, Reverse(s.wanted())));
    growing.dedup_by_key(|s| &s.name);
    if !growing.is_empty() {
        let refused = request(&growing, async |specs| {
            let new = specs
                .iter()
                .map(|s| NewPartitions::new(&s.name, s.wanted()));
            let new: Vec<_> = new.collect();
            admin.create_partitions(&new, options).await
        })
        .await;
        // The answer if another instance was faster, but also if the count is not allowed.
        let raced = KafkaError::AdminOp(RDKafkaErrorCode::InvalidPartitions);
        let unlisted = look(&mut topics, &|topics| {
            let mut done = growing
                .iter()
                .filter(|s| refused.get(&s.name).is_none_or(|e| *e == raced));
            done.all(|s| !s.is_too_small(topics))
        });
        failed.extend(unlisted.map(|e| format!("topic list: {e}")));
        let small = growing.iter().filter(|s| s.is_too_small(&topics));
        failed.extend(small.map(|s| match refused.get(&s.name) {
            Some(error) => format!("{}: {error}", s.name),
            None => format!("{}: it has not grown after {limit:?}", s.name),
        }));
    }

    if failed.is_empty() {
        return Ok(());
    }
    Err(format!("could not prepare Kafka topics: {}", failed.join("; ")).into())
}

/// Sends one request for all `specs`, and returns the topics that were refused.
///
/// librdkafka refuses the whole request over one bad topic, without its name. Then each is asked for
/// alone, which is slower.
async fn request(
    specs: &[&TopicSpec],
    send: impl AsyncFn(&[&TopicSpec]) -> KafkaResult<Vec<TopicResult>>,
) -> BTreeMap<String, KafkaError> {
    let send = &send;
    let answers = match send(specs).await {
        Err(KafkaError::AdminOpCreation(_) | KafkaError::Nul(_)) => {
            let alone = specs.iter().map(|spec| async move {
                let specs = slice::from_ref(spec);
                (specs, send(specs).await)
            });
            join_all(alone).await
        }
        answer => vec![(specs, answer)],
    };
    let mut refused = BTreeMap::new();
    for (specs, answer) in answers {
        match answer {
            Ok(results) => {
                let errors = results.into_iter().filter_map(Result::err);
                refused.extend(errors.map(|(name, code)| (name, KafkaError::AdminOp(code))));
            }
            Err(error) => refused.extend(specs.iter().map(|s| (s.name.clone(), error.clone()))),
        }
    }
    refused
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    // One request per topic would take a broker seconds for a hundred of them.
    #[tokio::test]
    async fn topics_go_alone_only_after_librdkafka_refused_them_together() {
        let [good, bad, late] = ["good", "bad", "late"].map(TopicSpec::new);
        let sizes = RefCell::new(Vec::new());
        let send = async |specs: &[&TopicSpec]| {
            sizes.borrow_mut().push(specs.len());
            if specs.iter().any(|s| s.name == "bad") {
                return Err(KafkaError::AdminOpCreation("no name in here".into()));
            }
            let answer = |s: &&TopicSpec| match s.name.as_str() {
                "late" => Err((s.name.clone(), RDKafkaErrorCode::TopicAlreadyExists)),
                _ => Ok(s.name.clone()),
            };
            Ok(specs.iter().map(answer).collect())
        };

        let refused = request(&[&good, &late], send).await;
        assert_eq!(refused.keys().collect::<Vec<_>>(), ["late"]);
        assert_eq!(sizes.take(), [2]);

        let refused = request(&[&good, &bad, &late], send).await;
        assert_eq!(refused.keys().collect::<Vec<_>>(), ["bad", "late"]);
        assert_eq!(sizes.take(), [3, 1, 1, 1]);
    }

    #[tokio::test]
    async fn a_request_without_an_answer_fails_every_topic_once() {
        let [a, b] = ["a", "b"].map(TopicSpec::new);
        let calls = RefCell::new(0);
        let timed_out = KafkaError::AdminOp(RDKafkaErrorCode::OperationTimedOut);
        let refused = request(&[&a, &b], async |_| {
            *calls.borrow_mut() += 1;
            Err(timed_out.clone())
        })
        .await;
        assert_eq!(calls.take(), 1);
        assert_eq!(refused["a"], timed_out);
        assert_eq!(refused["b"], timed_out);
    }
}
