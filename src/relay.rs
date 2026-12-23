use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use crate::backoff::{RetryConfig, retry_delay};
use crate::json::JsonSerializer;
use crate::message::{build_publishable, dlq_message};
use crate::traits::{OutboxStore, Publisher, RelayHooks, Serializer};
use crate::types::{
    BoxError, OutboxRecord, PublishError, PublishErrorKind, PublishResult, PublishableMessage,
};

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

    /// Topic that receives a copy of every record given up on.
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
        }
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

        for (record, e) in unserializable {
            self.handle_failure(record, e).await?;
        }
        for PublishResult { record_id, outcome } in results {
            if let (Err(e), Some(record)) = (outcome, by_id.get(&record_id)) {
                self.handle_failure(record, e).await?;
            }
        }
        Ok(batch.len())
    }

    async fn handle_failure(
        &self,
        record: &OutboxRecord,
        error: PublishError,
    ) -> Result<(), BoxError> {
        if error.kind == PublishErrorKind::Backpressure {
            // The producer is full, not the record's fault: no attempt is counted.
            self.hooks.on_failed(record, &error, true);
            return self
                .store
                .requeue(record.id, after(self.retry.backpressure_delay))
                .await;
        }
        match retry_delay(&self.retry, record.attempts + 1, error.kind) {
            Some(delay) => {
                self.hooks.on_failed(record, &error, true);
                self.store.mark_failed(record.id, after(delay)).await
            }
            None => self.give_up(record, error).await,
        }
    }

    /// Copies the record to the DLQ (when configured) and marks it dead. If the
    /// copy cannot be published the record stays retryable instead.
    async fn give_up(&self, record: &OutboxRecord, error: PublishError) -> Result<(), BoxError> {
        if let Some(topic) = &self.dlq_topic {
            let base = match build_publishable(record, &self.serializer).await {
                Ok(message) => message,
                Err(_) => build_publishable(record, &JsonSerializer).await?,
            };
            let copy = dlq_message(record, base, topic, &error, Utc::now());
            if !self.published_to_dlq(copy).await {
                self.hooks.on_failed(record, &error, true);
                return self
                    .store
                    .mark_failed(record.id, after(self.retry.max))
                    .await;
            }
        }
        self.hooks.on_failed(record, &error, false);
        self.store.mark_dead(record.id).await?;
        self.hooks.on_dead(record, &error);
        Ok(())
    }

    async fn published_to_dlq(&self, copy: PublishableMessage) -> bool {
        let id = copy.record_id;
        match self.publisher.publish(&[copy]).await {
            Ok(results) => results
                .iter()
                .any(|r| r.record_id == id && r.outcome.is_ok()),
            Err(_) => false,
        }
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
