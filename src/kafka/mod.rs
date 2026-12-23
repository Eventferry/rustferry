//! The Kafka publisher, its settings and the mapping of Kafka errors to the shared error kinds.

mod classify;
mod config;
mod publisher;

pub use config::KafkaConfig;
pub use publisher::KafkaPublisher;
