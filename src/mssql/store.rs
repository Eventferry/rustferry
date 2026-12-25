use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use tiberius::error::Error;
use tiberius::{FromSql, Row};

use super::connections::Connections;
use crate::sql::{
    DEAD, DONE, FAILED, InvalidIdentifier, LIVE_STATUSES, TraceInjector, check_identifier,
    decode_json, text,
};
use crate::types::{BoxError, OutboxRecord, OutboxStatus};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage, OutboxStore};

/// The most rows one statement takes. SQL Server locks the whole table for a few thousand, and
/// callers that enqueue would wait for that.
const MAX_ROWS: u32 = 1_000;

/// Outbox store backed by SQL Server.
#[derive(Clone)]
pub struct MssqlStore {
    connections: Connections,
    schema: String,
    table: String,
    claim_timeout: Duration,
    trace_injector: Option<TraceInjector>,
}

impl MssqlStore {
    /// Uses the table `dbo.outbox` and a 60 second claim timeout.
    ///
    /// The store opens connections with `config` when it needs them, and keeps them for the next
    /// call. A relay mostly uses one.
    pub fn new(mut config: tiberius::Config) -> Self {
        // SQL Server stores half of a surrogate pair. Refusing it would fail the whole claim, over
        // and over, after the rows were taken.
        config.lossy_utf16_decoding(true);
        Self {
            connections: Connections::new(config),
            schema: "dbo".to_owned(),
            table: "outbox".to_owned(),
            claim_timeout: DEFAULT_CLAIM_TIMEOUT,
            trace_injector: None,
        }
    }

    /// Schema of the outbox table; must be a plain SQL identifier.
    pub fn schema(mut self, name: &str) -> Result<Self, InvalidIdentifier> {
        self.schema = check_identifier(name)?.to_owned();
        Ok(self)
    }

    /// Outbox table name, without the schema; must be a plain SQL identifier.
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
    ///
    /// `client` is any `tiberius` connection, a pooled one too. It must have an open transaction,
    /// begun with `begin_transaction()` or `BEGIN TRAN`; otherwise nothing is written and the
    /// server answers with an error. `tiberius` has no transaction type to ask for instead.
    ///
    /// SQL Server up to 2022 accepts only an object or an array as payload.
    pub async fn enqueue<S>(
        &self,
        client: &mut tiberius::Client<S>,
        mut message: OutboxMessage,
    ) -> Result<String, Error>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        if let Some(inject) = &self.trace_injector {
            inject(&mut message.headers);
        }
        let payload = text(crate::json::to_js_json(&message.payload));
        let headers = text(crate::json::to_js_json(
            &serde_json::to_value(&message.headers).unwrap_or_default(),
        ));
        // The table has no default for it, and OUTPUT without INTO fails on a table with triggers.
        let id = message
            .message_id
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let sql = format!(
            "IF @@TRANCOUNT = 0
  THROW 50000, N'eventferry: enqueue needs an open transaction on this connection', 1;
INSERT INTO {}
  (message_id, aggregate_type, aggregate_id, topic, [key], payload, headers, trace_id, status)
VALUES
  (@P1, @P2, @P3, @P4, @P5, @P6, @P7, @P8, 0);",
            self.qualified_table()
        );
        client
            .execute(
                sql,
                &[
                    &id,
                    &message.aggregate_type,
                    &message.aggregate_id,
                    &message.topic,
                    &message.key,
                    &payload,
                    &headers,
                    &message.trace_id,
                ],
            )
            .await?;
        Ok(id)
    }

    /// Deletes `done` rows older than `older_than`, `batch_size` at a time, and returns how
    /// many went. `max_rows` caps the total deleted by this call; `batch_size` 0 deletes
    /// nothing. Run it periodically: there is no built-in scheduler. `dead` rows stay.
    pub async fn purge_done(
        &self,
        older_than: Duration,
        batch_size: u32,
        max_rows: Option<u64>,
    ) -> Result<u64, Error> {
        // READPAST: two purges at the same time do not wait for each other.
        let sql = format!(
            "SET NOCOUNT ON;
WITH old AS (
  SELECT TOP (@P1) id
  FROM {} WITH (READCOMMITTEDLOCK, READPAST, ROWLOCK)
  WHERE status = {DONE}
    AND processed_at IS NOT NULL
    AND processed_at < DATEADD(MILLISECOND, -@P3, DATEADD(SECOND, -@P2, SYSUTCDATETIME()))
  ORDER BY processed_at, id
)
DELETE FROM old;
SELECT @@ROWCOUNT AS deleted;",
            self.qualified_table()
        );
        let (seconds, millis) = split(older_than);
        let mut total = 0;
        loop {
            let left = max_rows.map_or(u64::MAX, |max| max.saturating_sub(total));
            let limit =
                i64::from(batch_size.min(MAX_ROWS)).min(left.try_into().unwrap_or(i64::MAX));
            if limit == 0 {
                break;
            }
            let rows = self
                .connections
                .query(&sql, &[&limit, &seconds, &millis])
                .await?;
            let deleted: i32 = rows.first().map_or(Ok(0), |row| required(row, "deleted"))?;
            total += deleted as u64;
            if i64::from(deleted) < limit {
                break;
            }
        }
        Ok(total)
    }

    fn qualified_table(&self) -> String {
        format!("[{}].[{}]", self.schema, self.table)
    }
}

impl MssqlStore {
    /// Finds due rows without waiting for a lock, then takes those that are still free, due and
    /// the head of their aggregate. Both steps and their retries are one request.
    ///
    /// `@eventferry/mssql` does the same since 1.2.8. Before, one statement looked for earlier rows
    /// with a locking read. That read waits for every transaction that has written an event and is
    /// still open, and so does the whole relay. A read without locks does not wait, but it misses a
    /// row that is being updated: its index entry is gone for a moment. So the first step only finds
    /// candidates, and the second step looks for earlier rows again, with locks. There it seldom
    /// waits, because the first step leaves out aggregates with an uncommitted row.
    ///
    /// No step needs an explicit transaction, so a call that is dropped leaves none open.
    fn claim_sql(&self) -> String {
        let t = self.qualified_table();
        // Same conditions as the TypeScript store, which relays of both kinds share: a row
        // is claimable only when it is the head of its aggregate (no earlier unfinished row).
        let is_due = "(
        (o.status IN (0, 3) AND (o.next_retry_at IS NULL OR o.next_retry_at <= SYSUTCDATETIME()))
     OR (o.status = 1 AND o.claimed_at IS NOT NULL
           AND o.claimed_at <= DATEADD(MILLISECOND, -@P3, DATEADD(SECOND, -@P2, SYSUTCDATETIME())))
  )";
        // The index is not only for speed. Another one can hold a row twice or not at all while
        // its status changes.
        let is_head = |read: &str| {
            format!(
                "NOT EXISTS (
        SELECT 1
        FROM {t} AS earlier WITH ({read}, INDEX([IX_{}_agg_id_id]), FORCESEEK)
        WHERE earlier.aggregate_id = o.aggregate_id
          AND earlier.id < o.id
          AND earlier.status IN (0, 1, 3)
  )",
                self.table
            )
        };
        let (found, confirmed) = (is_head("READUNCOMMITTED"), is_head("READCOMMITTEDLOCK"));
        // Left to itself, the server sometimes reads every published row to find the due ones. It
        // accepts this index only with a condition on `status` that matches the filter of the index.
        let due_rows = format!("INDEX([IX_{}_claim_ready])", self.table);
        // READCOMMITTEDLOCK: under READ_COMMITTED_SNAPSHOT a plain read sees an older version.
        // OUTPUT INTO, because OUTPUT alone fails on a table with triggers.
        format!(
            "SET NOCOUNT ON;
DECLARE @due TABLE (id BIGINT NOT NULL PRIMARY KEY, round INT NOT NULL);
DECLARE @claimed TABLE (
  id              BIGINT        NOT NULL PRIMARY KEY,
  message_id      NVARCHAR(64)  NOT NULL,
  aggregate_type  NVARCHAR(128) NOT NULL,
  aggregate_id    NVARCHAR(128) NOT NULL,
  topic           NVARCHAR(256) NOT NULL,
  [key]           NVARCHAR(256)     NULL,
  payload         NVARCHAR(MAX) NOT NULL,
  headers         NVARCHAR(MAX)     NULL,
  trace_id        NVARCHAR(64)      NULL,
  attempts        INT           NOT NULL,
  next_retry_at   DATETIME2(3)      NULL,
  created_at      DATETIME2(3)  NOT NULL,
  processed_at    DATETIME2(3)      NULL
);
DECLARE @round INT = 0;
WHILE @round < 10
BEGIN
  INSERT INTO @due (id, round)
  SELECT TOP (@P1) o.id, @round
  FROM {t} AS o WITH (READCOMMITTEDLOCK, READPAST, {due_rows})
  WHERE o.status IN (0, 1, 3)
    AND {is_due}
    AND {found}
    AND NOT EXISTS (SELECT 1 FROM @due AS passed WHERE passed.id = o.id)
  ORDER BY o.id
  OPTION (MAXDOP 1);
  IF @@ROWCOUNT = 0 BREAK;

  UPDATE o
     SET status = 1,
         claimed_at = SYSUTCDATETIME(),
         attempts = CASE WHEN o.status = 1 THEN o.attempts + 1 ELSE o.attempts END
  OUTPUT inserted.id, inserted.message_id, inserted.aggregate_type, inserted.aggregate_id,
         inserted.topic, inserted.[key],
         CAST(inserted.payload AS NVARCHAR(MAX)), CAST(inserted.headers AS NVARCHAR(MAX)),
         inserted.trace_id, inserted.attempts, inserted.next_retry_at, inserted.created_at,
         inserted.processed_at
    INTO @claimed
  FROM {t} AS o WITH (READCOMMITTEDLOCK, READPAST, UPDLOCK, ROWLOCK, FORCESEEK)
  -- Only this round's rows: earlier ones can be free by now, and would exceed the limit.
  JOIN @due AS d ON d.id = o.id AND d.round = @round
  WHERE {is_due}
    AND {confirmed}
  OPTION (MAXDOP 1);

  -- Other relays took every one of them: look past these rows.
  IF EXISTS (SELECT 1 FROM @claimed) BREAK;
  SET @round += 1;
END;
SELECT * FROM @claimed ORDER BY id;"
        )
    }

    /// Counts a failed attempt and moves the row to `status`; no-op unless the row is live.
    async fn mark(
        &self,
        id: i64,
        status: i16,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<(), BoxError> {
        let sql = format!(
            "UPDATE {}
   SET status = @P1,
       attempts = attempts + 1,
       next_retry_at = DATEADD(MILLISECOND, @P3, DATEADD(SECOND, @P2, SYSUTCDATETIME()))
 WHERE id = @P4 AND status IN ({LIVE_STATUSES})",
            self.qualified_table()
        );
        // NULL for a dead row, and so is the sum.
        let (seconds, millis) = retry_at.map(from_now).unzip();
        self.connections
            .query(&sql, &[&status, &seconds, &millis, &id])
            .await?;
        Ok(())
    }
}

impl OutboxStore for MssqlStore {
    async fn claim_batch(&self, limit: u32) -> Result<Vec<OutboxRecord>, BoxError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::from(limit.min(MAX_ROWS));
        let (seconds, millis) = split(self.claim_timeout);
        let rows = self
            .connections
            .query(&self.claim_sql(), &[&limit, &seconds, &millis])
            .await?;
        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            let record = decode(row)?;
            let payload: &str = required(row, "payload")?;
            match decode_json(payload, row.try_get("headers")?) {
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
            "UPDATE o
   SET status = {DONE}, processed_at = SYSUTCDATETIME()
  FROM {} AS o WITH (FORCESEEK)
  JOIN OPENJSON(@P1) WITH (id BIGINT '$') AS done ON done.id = o.id",
            self.qualified_table()
        );
        let ids = serde_json::to_string(ids)?;
        self.connections.query(&sql, &[&ids]).await?;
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
            "UPDATE {}
   SET status = {FAILED},
       claimed_at = NULL,
       next_retry_at = DATEADD(MILLISECOND, @P2, DATEADD(SECOND, @P1, SYSUTCDATETIME()))
 WHERE id = @P3 AND status IN ({LIVE_STATUSES})",
            self.qualified_table()
        );
        let (seconds, millis) = from_now(retry_at);
        self.connections
            .query(&sql, &[&seconds, &millis, &id])
            .await?;
        Ok(())
    }
}

/// Everything but the payload and the headers.
fn decode(row: &Row) -> Result<OutboxRecord, Error> {
    let string = |column| required::<&str>(row, column).map(str::to_owned);
    let optional = |column| Ok::<_, Error>(row.try_get::<&str, _>(column)?.map(str::to_owned));
    Ok(OutboxRecord {
        id: required(row, "id")?,
        message_id: string("message_id")?,
        topic: string("topic")?,
        aggregate_type: string("aggregate_type")?,
        aggregate_id: string("aggregate_id")?,
        key: optional("key")?,
        payload: serde_json::Value::Null,
        headers: BTreeMap::new(),
        trace_id: optional("trace_id")?,
        status: OutboxStatus::Processing,
        attempts: required(row, "attempts")?,
        next_retry_at: row.try_get("next_retry_at")?,
        created_at: required(row, "created_at")?,
        processed_at: row.try_get("processed_at")?,
    })
}

fn required<'a, T: FromSql<'a>>(row: &'a Row, column: &str) -> Result<T, Error> {
    row.try_get(column)?
        .ok_or_else(|| Error::Conversion(format!("{column} is NULL").into()))
}

/// Whole seconds and the milliseconds that are left. `DATEADD` takes an `INT`, which holds the
/// milliseconds of 24 days only.
fn split(duration: Duration) -> (i32, i32) {
    let seconds = i32::try_from(duration.as_secs()).unwrap_or(i32::MAX);
    (seconds, duration.subsec_millis() as i32)
}

/// How far ahead `at` is. The server adds it to its own clock, so its clock and ours need not
/// agree.
fn from_now(at: DateTime<Utc>) -> (i32, i32) {
    split((at - Utc::now()).to_std().unwrap_or_default())
}
