//! SQL Server outbox table and transactional enqueue (`mssql` feature).

mod migrations;

pub use migrations::{create_migration_sql, create_retention_index_sql};

pub use crate::sql::InvalidIdentifier;
