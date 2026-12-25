use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::io::{AsyncRead, AsyncWrite};

use crate::sql::{InvalidIdentifier, TraceInjector, check_identifier, text};
use crate::{DEFAULT_CLAIM_TIMEOUT, OutboxMessage};

/// Outbox store backed by SQL Server.
#[derive(Clone)]
pub struct MssqlStore {
    config: tiberius::Config,
    schema: String,
    table: String,
    claim_timeout: Duration,
    trace_injector: Option<TraceInjector>,
}

impl MssqlStore {
    /// Uses the table `dbo.outbox` and a 60 second claim timeout.
    pub fn new(config: tiberius::Config) -> Self {
        Self {
            config,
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
    ) -> Result<String, tiberius::error::Error>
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

    fn qualified_table(&self) -> String {
        format!("[{}].[{}]", self.schema, self.table)
    }
}
