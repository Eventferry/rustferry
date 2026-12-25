//! DDL generators. The text matches `@eventferry/mssql` byte for byte, so both
//! libraries can create (and share) the same table.

use crate::sql::{InvalidIdentifier, check_identifier};

const MIGRATION: &str = r#"
IF OBJECT_ID(N'[{s}].[{t}]', N'U') IS NULL
BEGIN
    CREATE TABLE [{s}].[{t}] (
        id              BIGINT        IDENTITY(1,1) NOT NULL,
        message_id      NVARCHAR(64)  NOT NULL,
        aggregate_type  NVARCHAR(128) NOT NULL,
        aggregate_id    NVARCHAR(128) NOT NULL,
        topic           NVARCHAR(256) NOT NULL,
        [key]           NVARCHAR(256)     NULL,
        payload         NVARCHAR(MAX) NOT NULL CONSTRAINT [CK_{t}_payload_json] CHECK (ISJSON(payload) = 1),
        headers         NVARCHAR(MAX) NOT NULL CONSTRAINT [DF_{t}_headers] DEFAULT N'{}'
                                     CONSTRAINT [CK_{t}_headers_json] CHECK (ISJSON(headers) = 1),
        trace_id        NVARCHAR(64)      NULL,
        status          TINYINT       NOT NULL CONSTRAINT [DF_{t}_status]     DEFAULT (0),
        attempts        INT           NOT NULL CONSTRAINT [DF_{t}_attempts]   DEFAULT (0),
        next_retry_at   DATETIME2(3)      NULL,
        claimed_at      DATETIME2(3)      NULL,
        created_at      DATETIME2(3)  NOT NULL CONSTRAINT [DF_{t}_created_at] DEFAULT (SYSUTCDATETIME()),
        processed_at    DATETIME2(3)      NULL,
        CONSTRAINT [PK_{t}]            PRIMARY KEY CLUSTERED (id),
        CONSTRAINT [UQ_{t}_message_id] UNIQUE NONCLUSTERED (message_id),
        -- Invariant: a processing(1) row ALWAYS has a non-null claimed_at, so the
        -- reaper's claimed_at-window check can never miss a stuck row.
        CONSTRAINT [CK_{t}_claimed_at_when_processing]
                   CHECK (status <> 1 OR claimed_at IS NOT NULL)
    );
END;

-- Drives the head-of-aggregate NOT EXISTS probe inside the claim CTE.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE  name = N'IX_{t}_agg_id_id'
      AND  object_id = OBJECT_ID(N'[{s}].[{t}]')
)
    CREATE NONCLUSTERED INDEX [IX_{t}_agg_id_id]
        ON [{s}].[{t}] (aggregate_id, id)
        INCLUDE (status);

-- Filtered to the "claimable" universe so the claim scan is tiny.
-- Matches the predicate: pending(0) / failed(3) due, processing(1) reaper.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE  name = N'IX_{t}_claim_ready'
      AND  object_id = OBJECT_ID(N'[{s}].[{t}]')
)
    CREATE NONCLUSTERED INDEX [IX_{t}_claim_ready]
        ON [{s}].[{t}] (status, next_retry_at, id)
        INCLUDE (aggregate_id, claimed_at)
        WHERE status IN (0, 1, 3);

-- Retention scan for purgeDone.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE  name = N'IX_{t}_done_processed_at'
      AND  object_id = OBJECT_ID(N'[{s}].[{t}]')
)
    CREATE NONCLUSTERED INDEX [IX_{t}_done_processed_at]
        ON [{s}].[{t}] (processed_at, id)
        WHERE status = 2;
"#;

const RETENTION_INDEX: &str = r#"
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE  name = N'IX_{t}_done_processed_at'
      AND  object_id = OBJECT_ID(N'[{s}].[{t}]')
)
    CREATE NONCLUSTERED INDEX [IX_{t}_done_processed_at]
        ON [{s}].[{t}] (processed_at, id)
        WHERE status = 2;
"#;

/// DDL for the outbox table and its indexes. Safe to run repeatedly.
///
/// `schema` must exist; `dbo` always does. Run the text as one batch without parameters, with
/// `tiberius::Client::simple_query`.
pub fn create_migration_sql(table: &str, schema: &str) -> Result<String, InvalidIdentifier> {
    fill(MIGRATION, table, schema)
}

/// Only the index that speeds up purging `done` rows. [`create_migration_sql`] creates it too, so
/// this is for a table that lacks it. Safe to run repeatedly.
pub fn create_retention_index_sql(table: &str, schema: &str) -> Result<String, InvalidIdentifier> {
    fill(RETENTION_INDEX, table, schema)
}

fn fill(template: &str, table: &str, schema: &str) -> Result<String, InvalidIdentifier> {
    let schema = check_identifier(schema)?;
    let table = check_identifier(table)?;
    Ok(template.trim().replace("{s}", schema).replace("{t}", table))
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
            "a]b",
            "a'b",
            "şema",
            "dbo.outbox",
            "outbox\n",
        ] {
            assert!(create_migration_sql(bad, "dbo").is_err(), "{bad}");
            assert!(create_migration_sql("outbox", bad).is_err(), "{bad}");
            assert!(create_retention_index_sql(bad, "dbo").is_err(), "{bad}");
            assert!(create_retention_index_sql("outbox", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn substitutes_the_table_and_schema_everywhere() {
        let sql = create_migration_sql("orders_outbox", "sales").unwrap();
        assert!(!sql.contains("{t}") && !sql.contains("{s}"));
        assert!(sql.starts_with("IF OBJECT_ID(N'[sales].[orders_outbox]', N'U') IS NULL"));
        assert!(sql.contains("CREATE NONCLUSTERED INDEX [IX_orders_outbox_agg_id_id]"));
        assert!(sql.ends_with("WHERE status = 2;"));
        let index = create_retention_index_sql("orders_outbox", "sales").unwrap();
        assert!(index.starts_with("IF NOT EXISTS ("));
        assert!(sql.ends_with(&index));
    }
}
