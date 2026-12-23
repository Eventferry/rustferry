use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

/// Row status; the numeric codes are shared with the TypeScript packages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OutboxStatus {
    Pending,
    Processing,
    Done,
    Failed,
    Dead,
}

impl OutboxStatus {
    pub const fn code(self) -> i16 {
        match self {
            Self::Pending => 0,
            Self::Processing => 1,
            Self::Done => 2,
            Self::Failed => 3,
            Self::Dead => 4,
        }
    }

    /// Unknown codes map to `Pending`, as the TypeScript store does.
    pub const fn from_code(code: i16) -> Self {
        match code {
            1 => Self::Processing,
            2 => Self::Done,
            3 => Self::Failed,
            4 => Self::Dead,
            _ => Self::Pending,
        }
    }
}

/// A message to be written to the outbox. Build it with [`new`](Self::new), then set the fields you
/// need.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutboxMessage {
    pub topic: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
    pub payload: serde_json::Value,
    pub key: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub message_id: Option<String>,
    pub trace_id: Option<String>,
}

impl OutboxMessage {
    pub fn new(
        topic: impl Into<String>,
        aggregate_type: impl Into<String>,
        aggregate_id: impl Into<String>,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            topic: topic.into(),
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
            payload,
            key: None,
            headers: BTreeMap::new(),
            message_id: None,
            trace_id: None,
        }
    }
}

/// A row read back from the outbox table.
#[derive(Debug, Clone)]
pub struct OutboxRecord {
    pub id: i64,
    pub message_id: String,
    pub topic: String,
    pub aggregate_type: String,
    pub aggregate_id: String,
    pub key: Option<String>,
    pub payload: serde_json::Value,
    pub headers: BTreeMap<String, String>,
    pub trace_id: Option<String>,
    pub status: OutboxStatus,
    pub attempts: i32,
    pub next_retry_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub processed_at: Option<DateTime<Utc>>,
}

/// A record rendered into the bytes handed to the publisher, by [`crate::build_publishable`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PublishableMessage {
    pub topic: String,
    pub key: String,
    pub value: Vec<u8>,
    pub headers: BTreeMap<String, String>,
    pub record_id: i64,
    pub message_id: String,
}

/// What a failed publish means for its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishErrorKind {
    /// Tried again after a backoff, until the attempts are used up.
    Retriable,
    /// Not tried again: the client may not do this, whatever the record is.
    Fatal,
    /// Not tried again: the record itself is refused.
    Poison,
    /// Tried again soon without a counted attempt: the record is not at fault.
    Backpressure,
    /// Like `Retriable`, with a longer backoff.
    Quota,
    /// Another producer has taken over. Tried again without a counted attempt, and the relay ends.
    Fenced,
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct PublishError {
    pub kind: PublishErrorKind,
    pub class: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct PublishResult {
    pub record_id: i64,
    pub outcome: Result<(), PublishError>,
}

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_codes_match_the_shared_table() {
        use OutboxStatus::*;
        assert_eq!(
            [Pending, Processing, Done, Failed, Dead].map(OutboxStatus::code),
            [0, 1, 2, 3, 4]
        );
        assert_eq!(OutboxStatus::from_code(3), Failed);
        assert_eq!(OutboxStatus::from_code(99), Pending);
    }
}
