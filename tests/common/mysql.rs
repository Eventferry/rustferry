//! One shared container per engine and test binary.
//!
//! The servers run in UTC+3: sqlx sessions are always in UTC, so a store that trusted the
//! session clock would pass on a UTC server and fail here. As in `postgres.rs`, every test
//! holds an `Arc` to its container, so none outlives `cargo test`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use sqlx::MySqlPool;
use sqlx::mysql::MySqlPoolOptions;
use testcontainers_modules::mariadb::Mariadb;
use testcontainers_modules::mysql::Mysql;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, Image, ImageExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    Mysql8,
    Mariadb,
    /// With `innodb_snapshot_isolation`, under which statements fail with error 1020 where
    /// others would read a newer row than their snapshot has.
    MariadbSnapshotIsolation,
}

type Slot<I> = tokio::sync::Mutex<Weak<ContainerAsync<I>>>;

// Async mutexes: they stay locked across the container start, so concurrent tests wait for one container.
static MYSQL: Slot<Mysql> = Slot::const_new(Weak::new());
static MARIADB: Slot<Mariadb> = Slot::const_new(Weak::new());
static MARIADB_SNAPSHOT_ISOLATION: Slot<Mariadb> = Slot::const_new(Weak::new());
static NEXT_TABLE: AtomicUsize = AtomicUsize::new(0);

/// A pool on the engine's shared container plus a table name no other test uses.
pub struct TestDb {
    pub pool: MySqlPool,
    pub table: String,
    _container: Arc<dyn Send + Sync>,
}

impl TestDb {
    pub async fn start(engine: Engine) -> Self {
        let (port, container) = match engine {
            Engine::Mysql8 => shared(&MYSQL, "8.0", None).await,
            Engine::Mariadb => shared(&MARIADB, "10.11", None).await,
            Engine::MariadbSnapshotIsolation => {
                let option = Some("--innodb-snapshot-isolation=ON");
                shared(&MARIADB_SNAPSHOT_ISOLATION, "10.11", option).await
            }
        };
        let pool = MySqlPoolOptions::new()
            .max_connections(20)
            .min_connections(8)
            .connect(&format!("mysql://root@127.0.0.1:{port}/test"))
            .await
            .expect("connect to the test database");
        let table = format!(
            "orders_outbox_{}",
            NEXT_TABLE.fetch_add(1, Ordering::Relaxed)
        );
        Self {
            pool,
            table,
            _container: container,
        }
    }
}

async fn shared<I: Image + Default + 'static>(
    slot: &Slot<I>,
    tag: &str,
    option: Option<&str>,
) -> (u16, Arc<dyn Send + Sync>) {
    let mut slot = slot.lock().await;
    let container = match slot.upgrade() {
        Some(container) => container,
        None => {
            let options = [
                "--default-time-zone=+03:00",
                "--max-connections=600",
                "--innodb-flush-log-at-trx-commit=0",
                "--sync-binlog=0",
            ];
            let container = I::default()
                .with_tag(tag)
                .with_cmd(options.into_iter().chain(option))
                .start()
                .await
                .expect("start the database");
            let container = Arc::new(container);
            *slot = Arc::downgrade(&container);
            container
        }
    };
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mapped port");
    (port, container)
}
