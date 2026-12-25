//! The connections of the store.
//!
//! A pool crate would add two problems. `bb8` hands out a connection whose last user left a
//! transaction open, and what a claim does on it would never commit. By default it also needs a
//! newer Rust than this crate.

use std::io::ErrorKind;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tiberius::error::Error;
use tiberius::{Config, Row, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

type Client = tiberius::Client<Compat<TcpStream>>;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// A connection that waited longer is not used again. Firewalls and Azure drop idle ones without
/// a word, and a query on such a connection waits until its timeout.
const MAX_IDLE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(super) struct Connections {
    config: Config,
    idle: Arc<Mutex<Vec<(Client, Instant)>>>,
}

impl Connections {
    pub(super) fn new(config: Config) -> Self {
        Self {
            config,
            idle: Arc::default(),
        }
    }

    /// Runs one request and returns the rows of its last result set.
    ///
    /// The request must be safe to repeat: it runs again after a deadlock, and on another
    /// connection if the server has closed the idle one.
    pub(super) async fn query(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>, Error> {
        let mut deadlocks = 0;
        loop {
            let idle = self.take_idle();
            let reused = idle.is_some();
            let mut client = match idle {
                Some(client) => client,
                None => self.connect().await?,
            };
            match run(&mut client, sql, params).await {
                Ok(rows) => {
                    // The only way back. After an error, or if the caller drops this future, the
                    // connection closes: part of an answer may still be on its way.
                    self.idle().push((client, Instant::now()));
                    return Ok(rows);
                }
                Err(e) if e.is_deadlock() && deadlocks < 10 => deadlocks += 1,
                Err(Error::Io { kind, .. }) if reused && kind != ErrorKind::TimedOut => {}
                Err(e) => return Err(e),
            }
        }
    }

    fn idle(&self) -> MutexGuard<'_, Vec<(Client, Instant)>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take_idle(&self) -> Option<Client> {
        let mut idle = self.idle();
        idle.retain(|(_, since)| since.elapsed() < MAX_IDLE);
        idle.pop().map(|(client, _)| client)
    }

    async fn connect(&self) -> Result<Client, Error> {
        match open(&self.config).await {
            // Azure SQL can send the client on to the node that holds the database.
            Err(Error::Routing { host, port }) => {
                let mut config = self.config.clone();
                config.host(host);
                config.port(port);
                open(&config).await
            }
            result => result,
        }
    }
}

async fn open(config: &Config) -> Result<Client, Error> {
    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(config.get_addr()))
        .await
        .map_err(std::io::Error::from)??;
    tcp.set_nodelay(true)?;
    Client::connect(config.clone(), tcp.compat_write()).await
}

async fn run(client: &mut Client, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>, Error> {
    let mut results = client.query(sql, params).await?.into_results().await?;
    Ok(results.pop().unwrap_or_default())
}
