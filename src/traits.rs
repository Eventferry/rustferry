use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::Notify;

use crate::types::{BoxError, OutboxRecord, PublishError, PublishResult, PublishableMessage};

/// Turns a record's payload into the bytes sent as the Kafka message value.
pub trait Serializer: Send + Sync {
    fn content_type(&self) -> &str;
    /// The text of an error is logged and sent in the `dlq-reason` header, so keep the payload out
    /// of it.
    fn serialize(
        &self,
        record: &OutboxRecord,
    ) -> impl Future<Output = Result<Vec<u8>, BoxError>> + Send;
}

/// Storage side of the outbox: claims rows and records how publishing went.
pub trait OutboxStore: Send + Sync {
    /// Claims up to `limit` due rows, marking them `processing`. It must return at most one
    /// row per aggregate, the oldest unfinished one, or the order inside an aggregate breaks.
    fn claim_batch(
        &self,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<OutboxRecord>, BoxError>> + Send;
    fn mark_done(&self, ids: &[i64]) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Counts the failed attempt and schedules the next one.
    fn mark_failed(
        &self,
        id: i64,
        retry_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Counts the failed attempt and parks the row for good.
    fn mark_dead(&self, id: i64) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Schedules another attempt without counting one.
    fn requeue(
        &self,
        id: i64,
        retry_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Broker side of the outbox.
pub trait Publisher: Send + Sync {
    fn connect(&self) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Sends the messages and reports one result per message. A message without a result
    /// is neither acknowledged nor retried: its row stays `processing` until the claim timeout.
    /// An error of the whole call does the same to every row, unless it is a [`PublishError`] of the
    /// kind `Fenced`, which counts for each message.
    fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> impl Future<Output = Result<Vec<PublishResult>, BoxError>> + Send;
    fn disconnect(&self) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Tells the relay that new work may exist, so it need not wait out the poll interval.
pub trait WakeSource: Send + 'static {
    /// Calls `wake.notify_one()` when new work may exist, and once after each (re)subscription,
    /// because the relay does not wait for the source to subscribe. Runs until the relay drops it.
    fn run(self, wake: Arc<Notify>) -> impl Future<Output = ()> + Send;
}

/// Synchronous observers of the relay; every method does nothing by default. They run inside the
/// relay's loop: one that blocks holds it up, and one that panics ends the relay.
#[allow(unused_variables, reason = "default bodies ignore their arguments")]
pub trait RelayHooks: Send + Sync {
    fn on_batch_claimed(&self, count: usize) {}
    fn on_published(&self, record: &OutboxRecord) {}
    fn on_failed(&self, record: &OutboxRecord, error: &PublishError, will_retry: bool) {}
    fn on_dead(&self, record: &OutboxRecord, error: &PublishError) {}
    fn on_error(&self, error: &BoxError) {}
}
