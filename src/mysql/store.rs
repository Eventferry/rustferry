use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{MySql, MySqlPool, Row, Transaction};

use crate::sql::{
    DEAD, DONE, FAILED, InvalidIdentifier, LIVE_STATUSES, TraceInjector, check_identifier,
    decode_json, text,
};
use crate::types::{BoxError, OutboxRecord, OutboxStatus};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage, OutboxStore};

/// The time in the server's own zone, whatever the zone of the session.
///
/// `DATETIME` carries no zone, and relays of both kinds share its values. mysql2 leaves the
/// session in the server's zone, sqlx sets it to UTC. With `NOW()`, a server at UTC+3 would
/// make a row that one relay has just claimed look three hours old to the other.
const NOW: &str = "CONVERT_TZ(UTC_TIMESTAMP(3), '+00:00', @@global.time_zone)";

/// For the purge, whose locking read may scan the table. Under the default REPEATABLE READ it
/// would keep a lock on every row and gap it passes, and callers that enqueue would wait for it.
/// The setting applies to the one transaction started here.
const BEGIN_READ_COMMITTED: &str =
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; START TRANSACTION";

/// The most rows one claim takes. MariaDB turns a list of 1,000 ids into a join, and may then lock
/// the whole table for it.
const MAX_CLAIM: u32 = 999;

/// How often one claim looks for rows that are not being claimed by another relay.
const CLAIM_ROUNDS: usize = 10;

/// Outbox store backed by MySQL or MariaDB.
#[derive(Clone)]
pub struct MysqlStore {
    pool: MySqlPool,
    table: String,
    claim_timeout: Duration,
    trace_injector: Option<TraceInjector>,
}

impl MysqlStore {
    /// Uses the table `outbox` and a 60 second claim timeout.
    pub fn new(pool: MySqlPool) -> Self {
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
        tx: &mut Transaction<'_, MySql>,
        mut message: OutboxMessage,
    ) -> Result<String, sqlx::Error> {
        if let Some(inject) = &self.trace_injector {
            inject(&mut message.headers);
        }
        let payload = text(crate::json::to_js_json(&message.payload));
        let headers = text(crate::json::to_js_json(
            &serde_json::to_value(&message.headers).unwrap_or_default(),
        ));
        // The table has no default for it, and MySQL has no RETURNING to read one back.
        let id = message
            .message_id
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let sql = format!(
            "INSERT INTO `{}`\n  (message_id, aggregate_type, aggregate_id, topic, `key`, payload, headers, trace_id, status, created_at)\nVALUES\n  (?, ?, ?, ?, ?, ?, ?, ?, 0, {NOW})",
            self.table
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&id)
            .bind(message.aggregate_type)
            .bind(message.aggregate_id)
            .bind(message.topic)
            .bind(message.key)
            .bind(payload)
            .bind(headers)
            .bind(message.trace_id)
            .execute(&mut **tx)
            .await?;
        Ok(id)
    }
}

impl MysqlStore {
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
        let mut total = 0;
        loop {
            let mut limit = u64::from(batch_size);
            if let Some(max) = max_rows {
                limit = limit.min(max.saturating_sub(total));
            }
            if limit == 0 {
                break;
            }
            let deleted = retry_deadlocks(|| self.purge_batch(older_than, limit)).await?;
            total += deleted;
            if deleted < limit {
                break;
            }
        }
        Ok(total)
    }

    async fn purge_batch(&self, older_than: Duration, limit: u64) -> Result<u64, sqlx::Error> {
        let t = &self.table;
        let mut tx = self.pool.begin_with(BEGIN_READ_COMMITTED).await?;
        // A plain DELETE with this condition would wait for the callers' open transactions.
        let sql = format!(
            "SELECT id FROM `{t}`
WHERE status = {DONE}
  AND processed_at IS NOT NULL
  AND processed_at < DATE_SUB({NOW}, INTERVAL ? MICROSECOND)
ORDER BY id
LIMIT ?
FOR UPDATE SKIP LOCKED"
        );
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(micros(older_than))
            .bind(limit as i64)
            .fetch_all(&mut *tx)
            .await?;
        if ids.is_empty() {
            tx.rollback().await?;
            return Ok(0);
        }
        // DELETE may scan the table for the ids. The limit ends the scan at the last of them,
        // before it meets the newest rows.
        let sql = format!(
            "DELETE FROM `{t}` WHERE id IN ({}) ORDER BY id LIMIT {}",
            id_list(&ids),
            ids.len()
        );
        let deleted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        tx.commit().await?;
        Ok(deleted)
    }

    /// Counts a failed attempt and moves the row to `status`; no-op unless the row is live.
    async fn mark(
        &self,
        id: i64,
        status: i16,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<(), BoxError> {
        let sql = format!(
            "UPDATE `{}`\n   SET status = ?,\n       attempts = attempts + 1,\n       next_retry_at = DATE_ADD({NOW}, INTERVAL ? MICROSECOND)\n WHERE id = ? AND status IN ({LIVE_STATUSES})",
            self.table
        );
        retry_deadlocks(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(status)
                .bind(retry_at.map(from_now)) // NULL for a dead row, and so is the sum
                .bind(id)
                .execute(&self.pool)
        })
        .await?;
        Ok(())
    }
}

/// A claimed record without its payload and headers, and the JSON text of those two.
type Claimed = (OutboxRecord, String, Option<String>);

impl MysqlStore {
    /// Finds due rows without a lock, then claims those that no other relay is claiming.
    ///
    /// `@eventferry/mysql` 3.5.0 finds and locks in one statement. That statement can take two rows
    /// of one aggregate: it returns the newest rows, but looks for earlier ones in its older
    /// snapshot. It also locks every row it passes, so it deadlocks with callers that enqueue.
    async fn claim(&self, limit: u32) -> Result<Vec<Claimed>, sqlx::Error> {
        let t = &self.table;
        // Same conditions as the TypeScript store, which relays of both kinds share: a row
        // is claimable only when it is the head of its aggregate (no earlier unfinished row).
        let is_due = format!(
            "(
        o.status = 0
     OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= {NOW}))
     OR (o.status = 1 AND o.claimed_at IS NOT NULL
           AND o.claimed_at <= DATE_SUB({NOW}, INTERVAL {} MICROSECOND))
  )",
            micros(self.claim_timeout)
        );
        // The hint is for MySQL after a burst of inserts. Its statistics are then out of date, and
        // it would read the table once for every due row. Unlike FORCE INDEX, the hint is ignored
        // where the index has another name.
        let is_head = format!(
            "NOT EXISTS (
        SELECT /*+ INDEX(earlier idx_{t}_agg_order) */ 1
        FROM `{t}` earlier
        WHERE earlier.aggregate_id = o.aggregate_id
          AND earlier.id < o.id
          AND earlier.status IN (0, 1, 3)
  )"
        );

        // Rows that another relay got first; the next round looks past them.
        let mut passed: Vec<i64> = Vec::new();
        for _ in 0..CLAIM_ROUNDS {
            let not_passed = if passed.is_empty() {
                String::new()
            } else {
                format!("\n  AND o.id NOT IN ({})", id_list(&passed))
            };
            let sql = format!(
                "SELECT o.id\nFROM `{t}` o\nWHERE {is_due}\n  AND {is_head}{not_passed}\nORDER BY o.id\nLIMIT ?"
            );
            let candidates: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(i64::from(limit))
                .persistent(passed.is_empty())
                .fetch_all(&self.pool)
                .await?;
            if candidates.is_empty() {
                break;
            }
            let claimed = self.claim_rows(&candidates, &is_due).await?;
            if !claimed.is_empty() {
                return Ok(claimed);
            }
            passed.extend(candidates);
        }
        Ok(Vec::new())
    }

    /// Claims those of the rows `ids` that are free and still due. Each is the head of its
    /// aggregate, and stays it: earlier rows are finished.
    async fn claim_rows(&self, ids: &[i64], is_due: &str) -> Result<Vec<Claimed>, sqlx::Error> {
        let t = &self.table;
        let mut tx = self.pool.begin().await?;
        let sql = format!(
            "SELECT o.id, o.message_id, o.aggregate_type, o.aggregate_id, o.topic, o.`key`,
       CAST(o.payload AS CHAR) AS payload, CAST(o.headers AS CHAR) AS headers,
       o.trace_id, o.attempts,
       CONVERT_TZ(o.next_retry_at, @@global.time_zone, '+00:00') AS next_retry_at,
       CONVERT_TZ(o.created_at, @@global.time_zone, '+00:00') AS created_at,
       CONVERT_TZ(o.processed_at, @@global.time_zone, '+00:00') AS processed_at
FROM `{t}` o FORCE INDEX (PRIMARY)
WHERE o.id IN ({})
  AND {is_due}
ORDER BY o.id
FOR UPDATE SKIP LOCKED",
            id_list(ids)
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false) // the id list differs every time
            .fetch_all(&mut *tx)
            .await?;
        if rows.is_empty() {
            tx.rollback().await?;
            return Ok(Vec::new());
        }

        let mut claimed = Vec::with_capacity(rows.len());
        for row in &rows {
            // Plain columns fail for the whole table (a drifted schema), never for one row:
            // return that error, and the rollback leaves the rows as they were.
            let record = OutboxRecord {
                id: row.try_get("id")?,
                message_id: row.try_get("message_id")?,
                topic: row.try_get("topic")?,
                aggregate_type: row.try_get("aggregate_type")?,
                aggregate_id: row.try_get("aggregate_id")?,
                key: row.try_get("key")?,
                payload: serde_json::Value::Null,
                headers: BTreeMap::new(),
                trace_id: row.try_get("trace_id")?,
                status: OutboxStatus::Processing,
                attempts: row.try_get("attempts")?,
                next_retry_at: row.try_get("next_retry_at")?,
                created_at: row.try_get("created_at")?,
                processed_at: row.try_get("processed_at")?,
            };
            let payload: String = row.try_get("payload")?;
            let headers: Option<String> = row.try_get("headers")?;
            claimed.push((record, payload, headers));
        }
        let ids: Vec<i64> = claimed.iter().map(|(record, ..)| record.id).collect();
        let sql = format!(
            "UPDATE `{t}` FORCE INDEX (PRIMARY) SET status = 1, claimed_at = {NOW} WHERE id IN ({})",
            id_list(&ids)
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(claimed)
    }
}

impl OutboxStore for MysqlStore {
    async fn claim_batch(&self, limit: u32) -> Result<Vec<OutboxRecord>, BoxError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let claimed = retry_deadlocks(|| self.claim(limit.min(MAX_CLAIM))).await?;
        let mut records = Vec::with_capacity(claimed.len());
        for (record, payload, headers) in claimed {
            match decode_json(&payload, headers.as_deref()) {
                Ok((payload, headers)) => records.push(OutboxRecord {
                    payload,
                    headers,
                    ..record
                }),
                Err(error) => {
                    // Never the payload itself: it may hold personal data.
                    let id = record.id;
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
            "UPDATE `{}` FORCE INDEX (PRIMARY)\n   SET status = {DONE}, processed_at = {NOW}\n WHERE id IN ({})",
            self.table,
            id_list(ids)
        );
        retry_deadlocks(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .persistent(false) // the id list differs every time
                .execute(&self.pool)
        })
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
            "UPDATE `{}`\n   SET status = {FAILED},\n       claimed_at = NULL,\n       next_retry_at = DATE_ADD({NOW}, INTERVAL ? MICROSECOND)\n WHERE id = ? AND status IN ({LIVE_STATUSES})",
            self.table
        );
        retry_deadlocks(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(from_now(retry_at))
                .bind(id)
                .execute(&self.pool)
        })
        .await?;
        Ok(())
    }
}

/// InnoDB ends a deadlock by rolling one side back, and expects that side to start again. An
/// acknowledgement that gave up instead would leave records that are already in Kafka
/// `processing`, and they would go out a second time.
async fn retry_deadlocks<T, F>(mut run: impl FnMut() -> F) -> Result<T, sqlx::Error>
where
    F: Future<Output = Result<T, sqlx::Error>>,
{
    let mut retries = 10;
    loop {
        match run().await {
            Err(sqlx::Error::Database(e))
                if retries > 0 && e.code().as_deref() == Some("40001") =>
            {
                retries -= 1;
            }
            result => return result,
        }
    }
}

/// Integers need no placeholders, which MySQL limits to 65,535 per statement.
///
/// An UPDATE with such a list needs `FORCE INDEX (PRIMARY)`. Its plan can otherwise be a scan of
/// the whole table, which waits for the callers' open transactions.
fn id_list(ids: &[i64]) -> String {
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// How far ahead `at` is, in microseconds. The server adds it to its own clock, so its clock
/// and ours need not agree.
fn from_now(at: DateTime<Utc>) -> i64 {
    (at - Utc::now())
        .num_microseconds()
        .unwrap_or(i64::MAX)
        .max(0)
}
