#![forbid(unsafe_code)]
//! Transactional outbox for Postgres and Kafka, wire-compatible with the
//! eventferry npm packages.

use std::time::Duration;

pub mod backoff;
pub mod json;
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod message;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod relay;
pub mod traits;
pub mod types;

pub use backoff::{BackoffStrategy, RetryConfig, compute_backoff, retry_delay};
pub use json::JsonSerializer;
pub use message::build_publishable;
pub use relay::Relay;
pub use traits::{OutboxStore, Publisher, RelayHooks, Serializer, WakeSource};
pub use types::{
    BoxError, OutboxMessage, OutboxRecord, OutboxStatus, PublishError, PublishErrorKind,
    PublishResult, PublishableMessage,
};

/// How long a claimed record stays `processing` before another relay may take it back.
pub const DEFAULT_CLAIM_TIMEOUT: Duration = Duration::from_secs(60);
