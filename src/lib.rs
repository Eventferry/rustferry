#![forbid(unsafe_code)]
//! Transactional outbox for Postgres and Kafka, wire-compatible with the
//! eventferry npm packages.

use std::time::Duration;

pub mod backoff;
pub mod types;

pub use backoff::{BackoffStrategy, RetryConfig, compute_backoff, retry_delay};
pub use types::{
    BoxError, OutboxMessage, OutboxRecord, OutboxStatus, PublishError, PublishErrorKind,
    PublishResult, PublishableMessage,
};

/// How long a claimed record stays `processing` before another relay may take it back.
pub const DEFAULT_CLAIM_TIMEOUT: Duration = Duration::from_secs(60);
