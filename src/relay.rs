use std::collections::HashMap;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use futures_util::FutureExt;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::backoff::{RetryConfig, retry_delay};
use crate::json::JsonSerializer;
use crate::message::{build_publishable, dlq_message};
use crate::traits::{OutboxStore, Publisher, RelayHooks, Serializer, WakeSource};
use crate::types::{BoxError, OutboxRecord, PublishError, PublishErrorKind, PublishResult};

/// A [`WakeSource`] with its type erased, ready to be spawned.
type WakeStarter = Box<dyn FnOnce(Arc<Notify>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

struct NoHooks;
impl RelayHooks for NoHooks {}

/// Drains the outbox: claims rows, publishes them and records the outcome.
pub struct Relay<S, P, Z = JsonSerializer> {
    store: S,
    publisher: P,
    serializer: Z,
    batch_size: u32,
    poll_interval: Duration,
    retry: RetryConfig,
    dlq_topic: Option<String>,
    hooks: Box<dyn RelayHooks>,
    wake: Arc<Notify>,
    // Behind a mutex only so that `Relay` stays `Sync`; taken once when the loop starts.
    wake_source: Mutex<Option<WakeStarter>>,
}

impl<S: OutboxStore, P: Publisher> Relay<S, P> {
    pub fn new(store: S, publisher: P) -> Self {
        Self {
            store,
            publisher,
            serializer: JsonSerializer,
            batch_size: 100,
            poll_interval: Duration::from_millis(200),
            retry: RetryConfig::default(),
            dlq_topic: None,
            hooks: Box::new(NoHooks),
            wake: Arc::new(Notify::new()),
            wake_source: Mutex::new(None),
        }
    }
}

impl<S: OutboxStore, P: Publisher, Z: Serializer> Relay<S, P, Z> {
    /// Rows claimed per tick.
    pub fn batch_size(mut self, n: u32) -> Self {
        self.batch_size = n;
        self
    }

    /// Idle wait between ticks that found nothing.
    pub fn poll_interval(mut self, d: Duration) -> Self {
        self.poll_interval = d;
        self
    }

    pub fn retry(mut self, config: RetryConfig) -> Self {
        self.retry = config;
        self
    }

    /// Topic that receives a copy of every record given up on. A record is marked dead
    /// only once the DLQ accepted its copy, otherwise it is retried every `retry.max`;
    /// if the serializer cannot encode a record, its copy carries the plain JSON payload.
    pub fn dlq_topic(mut self, topic: impl Into<String>) -> Self {
        self.dlq_topic = Some(topic.into());
        self
    }

    pub fn hooks(mut self, hooks: impl RelayHooks + 'static) -> Self {
        self.hooks = Box::new(hooks);
        self
    }

    pub fn serializer<Z2: Serializer>(self, serializer: Z2) -> Relay<S, P, Z2> {
        Relay {
            store: self.store,
            publisher: self.publisher,
            serializer,
            batch_size: self.batch_size,
            poll_interval: self.poll_interval,
            retry: self.retry,
            dlq_topic: self.dlq_topic,
            hooks: self.hooks,
            wake: self.wake,
            wake_source: self.wake_source,
        }
    }

    /// Lets `source` cut the idle wait short when new work arrives.
    pub fn wake_source(self, source: impl WakeSource) -> Self {
        let start: WakeStarter = Box::new(move |wake| Box::pin(source.run(wake)));
        *self.wake_source.lock().unwrap() = Some(start);
        self
    }

    /// Runs until the returned future is dropped.
    ///
    /// Dropping it can interrupt a batch half way; the rows of that batch are then reclaimed
    /// after the claim timeout and sent again. Use [`run_until`](Self::run_until) to stop cleanly.
    pub async fn run(self) -> Result<(), BoxError> {
        self.run_until(std::future::pending()).await
    }

    /// Runs until `shutdown` completes: the running tick finishes, the wake source stops and
    /// the publisher disconnects. A failing tick is reported to the hooks and does not end the loop.
    /// A shutdown is noticed only after `connect()` has finished.
    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), BoxError> {
        self.publisher.connect().await?;
        // The set aborts the wake task when it is dropped, so dropping this future stops it too.
        let mut wake_task = JoinSet::new();
        let starter = self.wake_source.lock().unwrap().take();
        if let Some(start) = starter {
            let wake_source = start(self.wake.clone());
            wake_task.spawn(async move {
                wake_source.await;
                tracing::warn!("wake source stopped by itself; the relay falls back to polling");
            });
        }

        let mut shutdown = pin!(shutdown);
        // `tick` is never cancelled; only the idle wait below is.
        while (&mut shutdown).now_or_never().is_none() {
            let idle = match self.tick().await {
                Ok(claimed) => claimed == 0,
                Err(e) => {
                    tracing::error!(error = %e, "relay tick failed");
                    self.hooks.on_error(&e);
                    true
                }
            };
            if idle {
                tokio::select! {
                    () = &mut shutdown => break,
                    () = self.wake.notified() => {}
                    () = tokio::time::sleep(self.poll_interval) => {}
                }
            }
        }

        wake_task.shutdown().await;
        self.publisher.disconnect().await
    }

    /// Runs one claim, publish and acknowledge cycle; returns the rows claimed.
    ///
    /// If `publish` fails for the whole batch the error is returned and nothing
    /// is acknowledged: the rows stay `processing` until the claim timeout.
    pub async fn tick(&self) -> Result<usize, BoxError> {
        let batch = self.store.claim_batch(self.batch_size).await?;
        if batch.is_empty() {
            return Ok(0);
        }
        self.hooks.on_batch_claimed(batch.len());

        let mut messages = Vec::with_capacity(batch.len());
        let mut unserializable = Vec::new();
        for record in &batch {
            match build_publishable(record, &self.serializer).await {
                Ok(message) => messages.push(message),
                Err(e) => unserializable
                    .push((record, error(PublishErrorKind::Poison, "SerializeError", e))),
            }
        }
        let results = if messages.is_empty() {
            Vec::new()
        } else {
            self.publisher.publish(&messages).await?
        };
        let by_id: HashMap<i64, &OutboxRecord> = batch.iter().map(|r| (r.id, r)).collect();

        // Successes first: a published row left `processing` would be re-sent.
        let published: Vec<&OutboxRecord> = results
            .iter()
            .filter(|r| r.outcome.is_ok())
            .filter_map(|r| by_id.get(&r.record_id).copied())
            .collect();
        if !published.is_empty() {
            let ids: Vec<i64> = published.iter().map(|r| r.id).collect();
            self.store.mark_done(&ids).await?;
            published.iter().for_each(|r| self.hooks.on_published(r));
        }

        // Retries and requeues are acknowledged before any dead-lettering, so a slow
        // DLQ publish cannot outlive the claims of rows that are still waiting.
        let mut terminal = Vec::new();
        let failures = unserializable
            .into_iter()
            .chain(
                results
                    .into_iter()
                    .filter_map(|PublishResult { record_id, outcome }| {
                        let record = by_id.get(&record_id).copied()?;
                        outcome.err().map(|e| (record, e))
                    }),
            );
        for (record, e) in failures {
            if let Some(dead) = self.handle_failure(record, e).await? {
                terminal.push(dead);
            }
        }
        self.dead_letter(terminal).await?;
        Ok(batch.len())
    }

    /// Acknowledges a retryable failure; hands back a record that must not be retried.
    async fn handle_failure<'a>(
        &self,
        record: &'a OutboxRecord,
        error: PublishError,
    ) -> Result<Option<(&'a OutboxRecord, PublishError)>, BoxError> {
        if error.kind == PublishErrorKind::Backpressure {
            // The producer is full, not the record's fault: no attempt is counted.
            self.hooks.on_failed(record, &error, true);
            let at = after(self.retry.backpressure_delay);
            self.store.requeue(record.id, at).await?;
            return Ok(None);
        }
        let Some(delay) = retry_delay(&self.retry, record.attempts + 1, error.kind) else {
            return Ok(Some((record, error)));
        };
        self.hooks.on_failed(record, &error, true);
        self.store.mark_failed(record.id, after(delay)).await?;
        Ok(None)
    }

    /// Copies the records to the DLQ (when configured) in one publish and marks each
    /// dead once its copy is accepted; a record whose copy is not accepted stays retryable.
    async fn dead_letter(
        &self,
        records: Vec<(&OutboxRecord, PublishError)>,
    ) -> Result<(), BoxError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut accepted: HashMap<i64, bool> = HashMap::new();
        if let Some(topic) = &self.dlq_topic {
            let mut copies = Vec::with_capacity(records.len());
            for (record, error) in &records {
                let base = match build_publishable(record, &self.serializer).await {
                    Ok(message) => message,
                    Err(_) => build_publishable(record, &JsonSerializer).await?,
                };
                copies.push(dlq_message(record, base, topic, error, Utc::now()));
            }
            match self.publisher.publish(&copies).await {
                Ok(results) => {
                    for r in results {
                        if let Err(e) = &r.outcome {
                            tracing::error!(record_id = r.record_id, dlq_topic = %topic, error = %e, "DLQ publish failed; keeping record retryable");
                        }
                        accepted.insert(r.record_id, r.outcome.is_ok());
                    }
                }
                Err(e) => {
                    tracing::error!(dlq_topic = %topic, error = %e, "DLQ publish failed; keeping records retryable");
                }
            }
            for (record, _) in &records {
                if !accepted.contains_key(&record.id) {
                    tracing::error!(record_id = record.id, dlq_topic = %topic, "DLQ publish returned no result; keeping record retryable");
                }
            }
        }
        for (record, error) in records {
            if self.dlq_topic.is_some() && !accepted.get(&record.id).copied().unwrap_or(false) {
                self.hooks.on_failed(record, &error, true);
                self.store
                    .mark_failed(record.id, after(self.retry.max))
                    .await?;
            } else {
                self.hooks.on_failed(record, &error, false);
                self.store.mark_dead(record.id).await?;
                self.hooks.on_dead(record, &error);
            }
        }
        Ok(())
    }
}

fn error(kind: PublishErrorKind, class: &str, source: BoxError) -> PublishError {
    PublishError {
        kind,
        class: class.into(),
        message: source.to_string(),
    }
}

/// `now + delay`, saturating instead of overflowing.
fn after(delay: Duration) -> DateTime<Utc> {
    TimeDelta::from_std(delay)
        .ok()
        .and_then(|d| Utc::now().checked_add_signed(d))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}
