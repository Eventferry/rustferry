use crate::types::{BoxError, OutboxRecord};

/// Turns a record's payload into the bytes sent as the Kafka message value.
pub trait Serializer: Send + Sync {
    fn content_type(&self) -> &str;
    fn serialize(
        &self,
        record: &OutboxRecord,
    ) -> impl Future<Output = Result<Vec<u8>, BoxError>> + Send;
}
