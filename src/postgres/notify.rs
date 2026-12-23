use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgListener;
use sqlx::{Connection, PgConnection};
use tokio::sync::Notify;

use super::check_identifier;
use crate::traits::WakeSource;
use crate::types::BoxError;

const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Wakes the relay when a row commits, through Postgres `LISTEN`/`NOTIFY`.
///
/// Pair it with the trigger from [`create_notify_trigger_sql`](super::create_notify_trigger_sql)
/// on the same channel. It holds a dedicated connection, so it is not taken from a pool.
/// The waker is subscribed when [`connect`](Self::connect) returns, so a commit before the
/// relay starts is not missed. It has no `Debug` impl: it keeps the connection url, password included.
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
    // `PgListener::connect` goes through a pool that retries a refused connection for 30 s and
    // then reports only "pool timed out"; one plain connection first returns the real error at once.
    let probe = PgConnection::connect(url).await?;
    let _ = probe.close().await;
    let mut listener = PgListener::connect(url).await?;
    listener.listen(channel).await?;
    Ok(listener)
}

impl WakeSource for PostgresNotifyWaker {
    async fn run(mut self, wake: Arc<Notify>) {
        loop {
            match self.listener.try_recv().await {
                // `None`: the connection dropped and sqlx re-listened; notifications may have
                // been missed meanwhile, so it wakes like a notification does.
                Ok(_) => wake.notify_one(),
                Err(e) => {
                    // A failed reconnect inside sqlx leaves the listener deaf or silently
                    // behind, so it is replaced rather than retried.
                    tracing::warn!(error = %e, channel = %self.channel, "notify connection lost; reconnecting");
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
        }
    }
}
