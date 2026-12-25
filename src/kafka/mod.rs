//! The Kafka publisher, its settings, the topics it needs, and the mapping of Kafka errors to the
//! shared error kinds.

mod admin;
mod classify;
mod client;
mod config;
mod publisher;
mod transaction;

pub use admin::{KafkaAdmin, TopicSpec};
pub use config::KafkaConfig;
pub use publisher::KafkaPublisher;
