//! DDL generators. The text matches `@eventferry/postgres` byte for byte, so both
//! libraries can create (and share) the same table.

use crate::sql::{InvalidIdentifier, check_identifier};

const MIGRATION: &str = r#"
CREATE TABLE IF NOT EXISTS {t} (
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id      UUID NOT NULL DEFAULT gen_random_uuid(),
  aggregate_type  VARCHAR(255) NOT NULL,
  aggregate_id    VARCHAR(255) NOT NULL,
  topic           VARCHAR(255) NOT NULL,
  "key"           TEXT,
  payload         JSONB NOT NULL,
  headers         JSONB NOT NULL DEFAULT '{}'::jsonb,
  trace_id        VARCHAR(64),
  status          SMALLINT NOT NULL DEFAULT 0,
  attempts        INT NOT NULL DEFAULT 0,
  next_retry_at   TIMESTAMPTZ,
  claimed_at      TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at    TIMESTAMPTZ
);

-- Upgrade path for tables created before claimed_at / the reaper existed.
ALTER TABLE {t} ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ;

-- The v0.1 index was keyed on created_at and excluded processing rows; the
-- ordered, reaper-aware claim needs id-ordered scans over unfinished rows.
DROP INDEX IF EXISTS idx_{t}_due;

-- Rides the claim's id-ordered scan over unfinished rows. processing(1) is
-- included so the reaper can find timed-out rows. done(2)/dead(4) are excluded
-- so the index stays tiny even with millions of completed rows.
CREATE INDEX IF NOT EXISTS idx_{t}_ready
  ON {t} (id)
  WHERE status IN (0, 1, 3);

-- Supports the per-aggregate head check (NOT EXISTS earlier unfinished row).
CREATE INDEX IF NOT EXISTS idx_{t}_agg_order
  ON {t} (aggregate_id, id)
  WHERE status IN (0, 1, 3);

-- Dedup / idempotency lookups by message_id.
CREATE UNIQUE INDEX IF NOT EXISTS uq_{t}_message_id
  ON {t} (message_id);
"#;

const NOTIFY_TRIGGER: &str = r#"
CREATE OR REPLACE FUNCTION {t}_notify() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('{ch}', '');
  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS {t}_notify_trg ON {t};
CREATE TRIGGER {t}_notify_trg
  AFTER INSERT ON {t}
  FOR EACH STATEMENT EXECUTE FUNCTION {t}_notify();
"#;

const RETENTION_INDEX: &str = r#"
CREATE INDEX IF NOT EXISTS idx_{t}_done_processed
  ON {t} (processed_at)
  WHERE status = 2;
"#;

/// DDL for the outbox table and its indexes. Safe to run repeatedly.
pub fn create_migration_sql(table: &str) -> Result<String, InvalidIdentifier> {
    let t = check_identifier(table)?;
    Ok(MIGRATION.trim().replace("{t}", t))
}

/// Trigger that sends an empty `NOTIFY` on `channel` for every insert statement,
/// so a LISTEN-based waker can wake the relay the moment a row commits.
pub fn create_notify_trigger_sql(table: &str, channel: &str) -> Result<String, InvalidIdentifier> {
    let t = check_identifier(table)?;
    let ch = check_identifier(channel)?;
    // Postgres folds unquoted channel names to lower case; the TypeScript version does the same.
    Ok(NOTIFY_TRIGGER
        .trim()
        .replace("{t}", t)
        .replace("{ch}", &ch.to_lowercase()))
}

/// Optional index that speeds up purging `done` rows on high-volume tables.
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
            "a\"b",
            "şema",
            "public.outbox",
            "outbox\n",
        ] {
            assert!(create_migration_sql(bad).is_err(), "{bad}");
            assert!(create_retention_index_sql(bad).is_err(), "{bad}");
        }
        assert!(create_notify_trigger_sql("outbox", "a'b").is_err());
        assert!(create_notify_trigger_sql("a b", "outbox").is_err());
    }

    #[test]
    fn substitutes_the_table_everywhere() {
        let sql = create_migration_sql("orders_outbox").unwrap();
        assert!(!sql.contains("{t}"));
        assert!(sql.starts_with("CREATE TABLE IF NOT EXISTS orders_outbox ("));
        assert!(sql.ends_with("ON orders_outbox (message_id);"));
    }

    #[test]
    fn lowercases_the_channel_only_inside_the_literal() {
        let sql = create_notify_trigger_sql("Orders", "Orders_Chan").unwrap();
        assert!(sql.contains("pg_notify('orders_chan', '')"));
        assert!(sql.contains("FUNCTION Orders_notify()"));
    }
}
