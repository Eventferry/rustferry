use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sqlx::{MySql, MySqlPool, Transaction};

use crate::sql::{InvalidIdentifier, TraceInjector, check_identifier, text};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage};

/// The time in the server's own zone, whatever the zone of the session.
///
/// `DATETIME` carries no zone, and relays of both kinds share its values. mysql2 leaves the
/// session in the server's zone, sqlx sets it to UTC. With `NOW()`, a server at UTC+3 would
/// make a row that one relay has just claimed look three hours old to the other.
const NOW: &str = "CONVERT_TZ(UTC_TIMESTAMP(3), '+00:00', @@global.time_zone)";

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
