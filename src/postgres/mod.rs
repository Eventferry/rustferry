//! Postgres outbox table, transactional enqueue and `LISTEN`/`NOTIFY` wake-ups (`postgres` feature).

mod migrations;
mod notify;
mod store;

pub use migrations::{create_migration_sql, create_notify_trigger_sql, create_retention_index_sql};
pub use notify::PostgresNotifyWaker;
pub use store::PostgresStore;

/// A table or channel name that is not a plain SQL identifier.
#[derive(Debug, Clone, thiserror::Error)]
#[error("invalid identifier {0:?}: must match ^[a-zA-Z_][a-zA-Z0-9_]*$")]
pub struct InvalidIdentifier(pub String);

/// Every name interpolated into SQL passes through here first.
pub(crate) fn check_identifier(name: &str) -> Result<&str, InvalidIdentifier> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(name)
    } else {
        Err(InvalidIdentifier(name.to_owned()))
    }
}
