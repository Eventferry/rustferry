use chrono::{DateTime, Utc};

use crate::types::{BoxError, OutboxRecord, PublishError, PublishResult, PublishableMessage};

/// Turns a record's payload into the bytes sent as the Kafka message value.
pub trait Serializer: Send + Sync {
    fn content_type(&self) -> &str;
    fn serialize(
        &self,
        record: &OutboxRecord,
    ) -> impl Future<Output = Result<Vec<u8>, BoxError>> + Send;
}

/// Storage side of the outbox: claims rows and records how publishing went.
pub trait OutboxStore: Send + Sync {
    /// Claims up to `limit` due rows, marking them `processing`.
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
    /// Sends the messages and reports one result per message.
    fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> impl Future<Output = Result<Vec<PublishResult>, BoxError>> + Send;
    fn disconnect(&self) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Synchronous observers of the relay; every method does nothing by default.
#[allow(unused_variables, reason = "default bodies ignore their arguments")]
pub trait RelayHooks: Send + Sync {
    fn on_batch_claimed(&self, count: usize) {}
    fn on_published(&self, record: &OutboxRecord) {}
    fn on_failed(&self, record: &OutboxRecord, error: &PublishError, will_retry: bool) {}
    fn on_dead(&self, record: &OutboxRecord, error: &PublishError) {}
    fn on_error(&self, error: &BoxError) {}
}
