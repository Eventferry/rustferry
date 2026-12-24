//! MySQL and MariaDB outbox table and transactional enqueue (`mysql` feature).

mod migrations;

pub use migrations::{create_migration_sql, create_retention_index_sql};

pub use crate::sql::InvalidIdentifier;
