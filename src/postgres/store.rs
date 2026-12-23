use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sqlx::{PgPool, Postgres, Transaction};

use super::{InvalidIdentifier, check_identifier};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage};

type TraceInjector = Arc<dyn Fn(&mut BTreeMap<String, String>) + Send + Sync>;

/// Outbox store backed by Postgres.
#[derive(Clone)]
pub struct PostgresStore {
    #[allow(dead_code)] // read by the claim/ack queries
    pool: PgPool,
    table: String,
    #[allow(dead_code)] // read by the claim query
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

fn text(bytes: Vec<u8>) -> String {
    // The writer emits valid UTF-8 only.
    String::from_utf8_lossy(&bytes).into_owned()
}
