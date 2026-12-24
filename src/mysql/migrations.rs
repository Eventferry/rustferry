//! DDL generators. The text matches `@eventferry/mysql` byte for byte, so both
//! libraries can create (and share) the same table.

use crate::sql::{InvalidIdentifier, check_identifier};

const MIGRATION: &str = r#"
CREATE TABLE IF NOT EXISTS `{t}` (
  id              BIGINT NOT NULL AUTO_INCREMENT,
  message_id      CHAR(36) NOT NULL,
  aggregate_type  VARCHAR(255) NOT NULL,
  aggregate_id    VARCHAR(255) NOT NULL,
  topic           VARCHAR(255) NOT NULL,
  `key`           TEXT,
  payload         JSON NOT NULL,
  headers         JSON NOT NULL,
  trace_id        VARCHAR(64),
  status          TINYINT NOT NULL DEFAULT 0,
  attempts        INT NOT NULL DEFAULT 0,
  next_retry_at   DATETIME(3),
  claimed_at      DATETIME(3),
  created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  processed_at    DATETIME(3),
  PRIMARY KEY (id),
  UNIQUE KEY uq_{t}_message_id (message_id),
  KEY idx_{t}_ready (status, id),
  KEY idx_{t}_agg_order (aggregate_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
"#;

const RETENTION_INDEX: &str = r#"
CREATE INDEX idx_{t}_done_processed ON `{t}` (processed_at);
"#;

/// DDL for the outbox table and its indexes. Safe to run repeatedly.
pub fn create_migration_sql(table: &str) -> Result<String, InvalidIdentifier> {
    let t = check_identifier(table)?;
    Ok(MIGRATION.trim().replace("{t}", t))
}

/// Optional index that speeds up purging `done` rows on high-volume tables.
/// MySQL has no `IF NOT EXISTS` for indexes: run it once.
pub fn create_retention_index_sql(table: &str) -> Result<String, InvalidIdentifier> {
    let t = check_identifier(table)?;
    Ok(RETENTION_INDEX.trim().replace("{t}", t))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsafe_identifiers() {
        for bad in [
            "",
            "1abc",
            "a-b",
            "a;drop table x",
            "a`b",
            "şema",
            "shop.outbox",
            "outbox\n",
        ] {
            assert!(create_migration_sql(bad).is_err(), "{bad}");
            assert!(create_retention_index_sql(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn substitutes_the_table_everywhere() {
        let sql = create_migration_sql("orders_outbox").unwrap();
        assert!(!sql.contains("{t}"));
        assert!(sql.starts_with("CREATE TABLE IF NOT EXISTS `orders_outbox` ("));
        assert!(sql.contains("KEY idx_orders_outbox_ready (status, id)"));
        assert!(sql.ends_with("COLLATE=utf8mb4_unicode_ci;"));
        assert_eq!(
            create_retention_index_sql("orders_outbox").unwrap(),
            "CREATE INDEX idx_orders_outbox_done_processed ON `orders_outbox` (processed_at);"
        );
    }
}
