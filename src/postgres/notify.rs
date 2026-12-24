use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgListener;
use sqlx::{Connection, PgConnection};
use tokio::sync::Notify;

use crate::sql::check_identifier;
use crate::traits::WakeSource;
use crate::types::BoxError;

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// How long one attempt to connect and LISTEN may take; a stalled proxy or host never replies.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

/// Wakes the relay when a row commits, through Postgres `LISTEN`/`NOTIFY`.
///
/// Pair it with the trigger from [`create_notify_trigger_sql`](super::create_notify_trigger_sql)
/// on the same channel. It holds a dedicated connection, so it is not taken from a pool.
/// The waker is subscribed when [`connect`](Self::connect) returns, so a commit before the
/// relay starts is not missed. It has no `Debug` impl: it keeps the connection url, password included.
///
/// A connection that dies without a reset (power loss, a dropped NAT entry) goes unnoticed while
/// it is idle, so the relay's poll interval stays the upper bound for the delay: do not set it very high.
pub struct PostgresNotifyWaker {
    url: String,
    channel: String,
    listener: PgListener,
}

impl PostgresNotifyWaker {
    /// Connects and starts listening on `channel`, which must match the trigger's
    /// (any case: Postgres folds it to lower case).
    pub async fn connect(url: &str, channel: &str) -> Result<Self, BoxError> {
        let channel = check_identifier(channel)?.to_lowercase();
        let listener = listen(url, &channel).await?;
        Ok(Self {
            url: url.to_owned(),
            channel,
            listener,
        })
    }
}

/// A connection that is subscribed to `channel`.
async fn listen(url: &str, channel: &str) -> Result<PgListener, BoxError> {
    tokio::time::timeout(ATTEMPT_TIMEOUT, async {
        // `PgListener::connect` goes through a pool that retries a refused connection for 30 s and
        // then reports only "pool timed out"; one plain connection first returns the real error at once.
        let probe = PgConnection::connect(url).await?;
        let _ = probe.close().await;
        let mut listener = PgListener::connect(url).await?;
        // Reconnecting is done by `run`, in one place; sqlx's own eager reconnect would be a second path.
        listener.eager_reconnect(false);
        listener.listen(channel).await?;
        Ok(listener)
    })
    .await
    .map_err(|_| -> BoxError { "Postgres did not answer in time".into() })?
}

impl WakeSource for PostgresNotifyWaker {
    async fn run(mut self, wake: Arc<Notify>) {
        loop {
            match self.listener.try_recv().await {
                Ok(Some(_)) => wake.notify_one(),
                // `None` and an error both mean the connection is lost. The listener is replaced
                // rather than reused: a reused one would reconnect and LISTEN again inside the next
                // `try_recv`, which then blocks, leaving no moment to wake the relay after the LISTEN.
                lost => {
                    let error = lost.err().map(|e| e.to_string());
                    tracing::warn!(?error, channel = %self.channel, "notify connection lost; reconnecting");
                    self.reconnect(&wake).await;
                }
            }
        }
    }
}

impl PostgresNotifyWaker {
    /// Rebuilds the listener, one second apart until it works, then wakes the relay once:
    /// notifications sent while nobody was listening are gone.
    async fn reconnect(&mut self, wake: &Notify) {
        self.listener = loop {
            tokio::time::sleep(RECONNECT_DELAY).await;
            match listen(&self.url, &self.channel).await {
                Ok(listener) => break listener,
                Err(e) => {
                    tracing::warn!(error = %e, channel = %self.channel, "notify reconnect failed");
                }
            }
        };
        wake.notify_one();
    }
}
