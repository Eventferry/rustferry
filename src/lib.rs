#![forbid(unsafe_code)]
//! Transactional outbox for Postgres, MySQL, MariaDB, SQL Server and Kafka, wire-compatible with
//! the eventferry npm packages.
//!
//! Your service writes an event into an outbox table in the same transaction as its data. A
//! [`Relay`] claims the rows, publishes them to Kafka and marks them done. It delivers at least
//! once and keeps the order of each aggregate. It uses the same table and sends the same messages
//! as the `@eventferry/*` packages for Node.js, so relays of both kinds can share one table.
//!
//! ```no_run
//! # #[cfg(all(feature = "postgres", feature = "kafka"))]
//! # async fn run(pool: sqlx::PgPool) -> Result<(), eventferry::BoxError> {
//! use eventferry::kafka::{KafkaConfig, KafkaPublisher};
//! use eventferry::postgres::PostgresStore;
//! use eventferry::{OutboxMessage, Relay};
//!
//! let store = PostgresStore::new(pool.clone()).table("orders_outbox")?;
//!
//! // In your request handler: the event commits with your data, or not at all.
//! let mut tx = pool.begin().await?;
//! // ... write your business rows here ...
//! let event = OutboxMessage::new("orders", "order", "order-1", serde_json::json!({ "id": "order-1" }));
//! store.enqueue(&mut tx, event).await?;
//! tx.commit().await?;
//!
//! // In a background task: ferry the rows to Kafka.
//! let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
//! Relay::new(store, publisher).dlq_topic("orders.dlq").run().await
//! # }
//! # fn main() {}
//! ```
//!
//! # Features
//!
//! None is on by default. Without them the crate holds the relay, the traits and the types.
//!
//! * `postgres`: `PostgresStore`, `PostgresNotifyWaker` and the SQL for the table.
//! * `mysql`: `MysqlStore` for MySQL and MariaDB, and the SQL for the table.
//! * `mssql`: `MssqlStore` for SQL Server, and the SQL for the table.
//! * `kafka`: `KafkaPublisher`, `KafkaAdmin` and `KafkaConfig`, on librdkafka.
//! * `kafka-ssl`, `kafka-ssl-vendored`: TLS and SCRAM for Kafka, with the system's or a vendored OpenSSL.
//! * `kafka-zstd`: the `zstd` compression codec.
//!
//! The [guide](https://eventferry.github.io/eventferry/rust/) has a page for each database,
//! for delivery and errors, for the Kafka settings, and for the use next to the Node.js packages.

use std::time::Duration;

mod backoff;
mod json;
#[cfg(feature = "kafka")]
pub mod kafka;
mod message;
#[cfg(feature = "mssql")]
pub mod mssql;
#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "postgres")]
pub mod postgres;
mod relay;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "mssql"))]
mod sql;
mod traits;
mod types;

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

// Compiles the Rust blocks of the README. It is not part of the crate documentation: the logo
// in its header has relative image links that docs.rs cannot resolve. The blocks use these
// features, so they are compiled only when all of them are on.
#[cfg(all(
    doctest,
    feature = "postgres",
    feature = "mysql",
    feature = "mssql",
    feature = "kafka"
))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
