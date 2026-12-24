//! Postgres outbox table, transactional enqueue and `LISTEN`/`NOTIFY` wake-ups (`postgres` feature).

mod migrations;
mod notify;
mod store;

pub use migrations::{create_migration_sql, create_notify_trigger_sql, create_retention_index_sql};
pub use notify::PostgresNotifyWaker;
pub use store::PostgresStore;

pub use crate::sql::InvalidIdentifier;
