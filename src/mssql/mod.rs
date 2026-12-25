//! SQL Server outbox table and transactional enqueue (`mssql` feature).

mod connections;
mod migrations;
mod store;

pub use migrations::{create_migration_sql, create_retention_index_sql};
pub use store::MssqlStore;

pub use crate::sql::InvalidIdentifier;
