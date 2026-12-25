//! The Kafka publisher, its settings and the mapping of Kafka errors to the shared error kinds.

mod classify;
mod client;
mod config;
mod publisher;
mod transaction;

pub use config::KafkaConfig;
pub use publisher::KafkaPublisher;
