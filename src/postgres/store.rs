use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};

use super::{InvalidIdentifier, check_identifier};
use crate::types::{BoxError, OutboxRecord, OutboxStatus};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage, OutboxStore};

// Statuses a late acknowledgement may still change: pending and processing. A relay that
// stalled past the claim timeout must not resurrect a row another relay already finished.
const LIVE_STATUSES: &str = "0, 1";
const DONE: i16 = 2;
const FAILED: i16 = 3;
const DEAD: i16 = 4;

type TraceInjector = Arc<dyn Fn(&mut BTreeMap<String, String>) + Send + Sync>;

/// Outbox store backed by Postgres.
#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
    table: String,
    claim_timeout: Duration,
    trace_injector: Option<TraceInjector>,
}

impl PostgresStore {
    /// Uses the table `outbox` and a 60 second claim timeout.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            table: "outbox".to_owned(),
            claim_timeout: DEFAULT_CLAIM_TIMEOUT,
            trace_injector: None,
        }
    }

    /// Outbox table name; must be a plain SQL identifier.
    pub fn table(mut self, name: &str) -> Result<Self, InvalidIdentifier> {
        self.table = check_identifier(name)?.to_owned();
        Ok(self)
    }

    /// How long a claimed row stays `processing` before another relay may take it back.
    pub fn claim_timeout(mut self, timeout: Duration) -> Self {
        self.claim_timeout = timeout;
        self
    }

    /// Adds trace-context headers (such as `traceparent`) to every enqueued message.
    pub fn trace_injector(
        mut self,
        f: impl Fn(&mut BTreeMap<String, String>) + Send + Sync + 'static,
    ) -> Self {
        self.trace_injector = Some(Arc::new(f));
        self
    }

    /// Inserts `message` inside the caller's transaction, so the event commits
    /// or rolls back together with the business state. Returns the message id.
    pub async fn enqueue(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        mut message: OutboxMessage,
    ) -> Result<String, sqlx::Error> {
        if let Some(inject) = &self.trace_injector {
            inject(&mut message.headers);
        }
        // The same writer the relay uses: jsonb keeps number scale, so `1.0` and `1` differ.
        let payload = text(crate::json::to_js_json(&message.payload));
        let headers = text(crate::json::to_js_json(
            &serde_json::to_value(&message.headers).unwrap_or_default(),
        ));

        let sql = format!(
            "INSERT INTO {}\n  (message_id, aggregate_type, aggregate_id, topic, \"key\", payload, headers, trace_id, status)\nVALUES\n  (COALESCE($1::uuid, gen_random_uuid()), $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8, 0)\nRETURNING message_id::text",
            self.table
        );
        let id: String = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(message.message_id)
            .bind(message.aggregate_type)
            .bind(message.aggregate_id)
            .bind(message.topic)
            .bind(message.key)
            .bind(payload)
            .bind(headers)
            .bind(message.trace_id)
            .fetch_one(&mut **tx)
            .await?;
        Ok(id)
    }
}

impl PostgresStore {
    /// Deletes `done` rows older than `older_than`, `batch_size` at a time, and returns how
    /// many went. `max_rows` caps the total deleted by this call; `batch_size` 0 deletes
    /// nothing. Run it periodically: there is no built-in scheduler. `dead` rows stay.
    pub async fn purge_done(
        &self,
        older_than: Duration,
        batch_size: u32,
        max_rows: Option<u64>,
    ) -> Result<u64, sqlx::Error> {
        if batch_size == 0 {
            return Ok(0);
        }
        let sql = format!(
            "DELETE FROM {t}\nWHERE id IN (\n  SELECT id FROM {t}\n  WHERE status = {DONE}\n    AND processed_at IS NOT NULL\n    AND processed_at < now() - ($1::float8 * interval '1 millisecond')\n  ORDER BY id\n  LIMIT $2\n)",
            t = self.table
        );
        let mut total = 0;
        loop {
            let mut limit = u64::from(batch_size);
            if let Some(max) = max_rows {
                limit = limit.min(max.saturating_sub(total));
            }
            if limit == 0 {
                break;
            }
            let deleted = sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(older_than.as_millis() as f64)
                .bind(limit as i64)
                .execute(&self.pool)
                .await?
                .rows_affected();
            total += deleted;
            if deleted < limit {
                break;
            }
        }
        Ok(total)
    }

    /// Counts a failed attempt and moves the row to `status`; no-op unless the row is live.
    async fn mark(
        &self,
        id: i64,
        status: i16,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<(), BoxError> {
        let sql = format!(
            "UPDATE {}\n   SET status = $2,\n       attempts = attempts + 1,\n       next_retry_at = $3\n WHERE id = $1 AND status IN ({LIVE_STATUSES})",
            self.table
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .bind(status)
            .bind(retry_at)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

impl OutboxStore for PostgresStore {
    async fn claim_batch(&self, limit: u32) -> Result<Vec<OutboxRecord>, BoxError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // Same conditions as the TypeScript store, which relays of both kinds share: a row
        // is claimable only when it is the head of its aggregate (no earlier unfinished row).
        // payload and headers come back as text and are decoded per row, so one bad row
        // cannot fail the whole query.
        let sql = format!(
            "WITH due AS (
  SELECT o.id
  FROM {t} o
  WHERE (
        o.status = 0
     OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= now()))
     OR (o.status = 1 AND o.claimed_at IS NOT NULL
           AND o.claimed_at <= now() - ($2::float8 * interval '1 millisecond'))
  )
  AND NOT EXISTS (
        SELECT 1
        FROM {t} earlier
        WHERE earlier.aggregate_id = o.aggregate_id
          AND earlier.id < o.id
          AND earlier.status IN (0, 1, 3)
  )
  ORDER BY o.id
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE {t} AS o
SET status = 1, claimed_at = now()
FROM due
WHERE o.id = due.id
RETURNING o.id, o.message_id::text AS message_id, o.aggregate_type, o.aggregate_id,
          o.topic, o.\"key\", o.payload::text AS payload, o.headers::text AS headers, o.trace_id,
          o.status, o.attempts, o.next_retry_at, o.created_at, o.processed_at",
            t = self.table
        );
        let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(i64::from(limit))
            .bind(self.claim_timeout.as_millis() as f64)
            .fetch_all(&self.pool)
            .await?;
        // UPDATE ... RETURNING does not promise an order.
        rows.sort_by_key(|row| row.get::<i64, _>("id"));

        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            // Plain columns fail for the whole table (a drifted schema), never for one row:
            // return that error and let the claim timeout hand the rows back.
            let id: i64 = row.try_get("id")?;
            let payload: String = row.try_get("payload")?;
            let headers: Option<String> = row.try_get("headers")?;
            let record = OutboxRecord {
                id,
                message_id: row.try_get("message_id")?,
                topic: row.try_get("topic")?,
                aggregate_type: row.try_get("aggregate_type")?,
                aggregate_id: row.try_get("aggregate_id")?,
                key: row.try_get("key")?,
                payload: serde_json::Value::Null,
                headers: BTreeMap::new(),
                trace_id: row.try_get("trace_id")?,
                status: OutboxStatus::from_code(row.try_get("status")?),
                attempts: row.try_get("attempts")?,
                next_retry_at: row.try_get("next_retry_at")?,
                created_at: row.try_get("created_at")?,
                processed_at: row.try_get("processed_at")?,
            };
            match decode_json(&payload, headers.as_deref()) {
                Ok((payload, headers)) => records.push(OutboxRecord {
                    payload,
                    headers,
                    ..record
                }),
                Err(error) => {
                    // Never the payload itself: it may hold personal data.
                    tracing::error!(row_id = id, table = %self.table, %error, "undecodable outbox row; marking it dead");
                    if let Err(e) = self.mark(id, DEAD, None).await {
                        // Failing the claim would strand the decodable rows as `processing`.
                        tracing::error!(row_id = id, table = %self.table, error = %e, "could not mark the undecodable row dead");
                    }
                }
            }
        }
        Ok(records)
    }

    async fn mark_done(&self, ids: &[i64]) -> Result<(), BoxError> {
        if ids.is_empty() {
            return Ok(());
        }
        let sql = format!(
            "UPDATE {}\n   SET status = {DONE}, processed_at = now()\n WHERE id = ANY($1::bigint[])",
            self.table
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(ids)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn mark_failed(&self, id: i64, retry_at: DateTime<Utc>) -> Result<(), BoxError> {
        self.mark(id, FAILED, Some(retry_at)).await
    }

    async fn mark_dead(&self, id: i64) -> Result<(), BoxError> {
        self.mark(id, DEAD, None).await
    }

    /// Back to `failed` without counting an attempt; clears `claimed_at` so the reaper
    /// does not race the row.
    async fn requeue(&self, id: i64, retry_at: DateTime<Utc>) -> Result<(), BoxError> {
        let sql = format!(
            "UPDATE {}\n   SET status = {FAILED},\n       claimed_at = NULL,\n       next_retry_at = $2\n WHERE id = $1 AND status IN ({LIVE_STATUSES})",
            self.table
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .bind(retry_at)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

fn decode_json(
    payload: &str,
    headers: Option<&str>,
) -> Result<(serde_json::Value, BTreeMap<String, String>), BoxError> {
    let headers = match headers {
        Some(text) => decode_headers(serde_json::from_str(text)?)?,
        None => BTreeMap::new(), // SQL NULL, as `headers ?? {}` in TypeScript
    };
    Ok((serde_json::from_str(payload)?, headers))
}

/// A header value that is not a string becomes its JSON text; JSON `null` means no headers.
fn decode_headers(value: serde_json::Value) -> Result<BTreeMap<String, String>, BoxError> {
    use serde_json::Value;
    match value {
        Value::Null => Ok(BTreeMap::new()),
        Value::Object(map) => Ok(map
            .into_iter()
            .map(|(k, v)| match v {
                Value::String(s) => (k, s),
                other => (k, text(crate::json::to_js_json(&other))),
            })
            .collect()),
        _ => Err("headers is not a JSON object".into()),
    }
}

fn text(bytes: Vec<u8>) -> String {
    // The writer emits valid UTF-8 only.
    String::from_utf8_lossy(&bytes).into_owned()
}
