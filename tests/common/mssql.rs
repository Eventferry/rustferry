//! One shared SQL Server container per test binary, with two databases.
//!
//! As in `postgres.rs`, every test holds an `Arc` to the container, so it does not outlive
//! `cargo test`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tiberius::{AuthMethod, Config, Row};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

pub type Client = tiberius::Client<Compat<TcpStream>>;

#[derive(Debug, Clone, Copy)]
pub enum Database {
    /// Readers wait for writers, the default of SQL Server.
    Plain,
    /// `READ_COMMITTED_SNAPSHOT`, the default of Azure SQL: readers see the last committed row.
    Rcsi,
}

// An async mutex: it stays locked across the container start, so concurrent tests wait for one container.
static CONTAINER: tokio::sync::Mutex<Weak<ContainerAsync<MssqlServer>>> =
    tokio::sync::Mutex::const_new(Weak::new());
static NEXT_TABLE: AtomicUsize = AtomicUsize::new(0);

/// A database on the shared container plus a table name no other test uses.
pub struct TestDb {
    pub config: Config,
    pub table: String,
    _container: Arc<ContainerAsync<MssqlServer>>,
}

impl TestDb {
    pub async fn start(database: Database) -> Self {
        let mut slot = CONTAINER.lock().await;
        let (container, is_new) = match slot.upgrade() {
            Some(container) => (container, false),
            None => {
                let container = MssqlServer::default()
                    .with_accept_eula()
                    .with_tag("2022-latest")
                    .with_env_var("MSSQL_MEMORY_LIMIT_MB", "3072")
                    // Local time is not UTC, so a query that used it would fail here.
                    .with_env_var("TZ", "Europe/Istanbul")
                    .start()
                    .await
                    .expect("start SQL Server");
                (Arc::new(container), true)
            }
        };
        let port = container
            .get_host_port_ipv4(1433)
            .await
            .expect("mapped port");
        let mut config = Config::new();
        config.host("127.0.0.1");
        config.port(port);
        config.authentication(AuthMethod::sql_server(
            "sa",
            MssqlServer::DEFAULT_SA_PASSWORD,
        ));
        config.trust_cert();
        if is_new {
            let mut client = connect(&config).await;
            for sql in [
                "CREATE DATABASE plain",
                "CREATE DATABASE rcsi",
                "ALTER DATABASE rcsi SET READ_COMMITTED_SNAPSHOT ON",
            ] {
                run(&mut client, sql).await;
            }
            *slot = Arc::downgrade(&container);
        }
        config.database(match database {
            Database::Plain => "plain",
            Database::Rcsi => "rcsi",
        });
        let table = format!(
            "orders_outbox_{}",
            NEXT_TABLE.fetch_add(1, Ordering::Relaxed)
        );
        // Names the store's sessions, so that a test can find them.
        config.application_name(&table);
        Self {
            config,
            table,
            _container: container,
        }
    }

    /// A connection of its own, which the store does not know.
    pub async fn client(&self) -> Client {
        let mut config = self.config.clone();
        config.application_name("test");
        connect(&config).await
    }
}

async fn connect(config: &Config) -> Client {
    let tcp = TcpStream::connect(config.get_addr()).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    Client::connect(config.clone(), tcp.compat_write())
        .await
        .expect("connect to the test database")
}

/// Runs a batch and returns the rows of its last result set.
pub async fn run(client: &mut Client, sql: &str) -> Vec<Row> {
    let stream = client.simple_query(sql).await.unwrap();
    let mut results = stream.into_results().await.unwrap();
    results.pop().unwrap_or_default()
}
