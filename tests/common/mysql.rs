//! One shared MySQL and one shared MariaDB container per test binary.
//!
//! Both servers run in UTC+3: sqlx sessions are always in UTC, so a store that trusted the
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
}

type Slot<I> = tokio::sync::Mutex<Weak<ContainerAsync<I>>>;

// Async mutexes: they stay locked across the container start, so concurrent tests wait for one container.
static MYSQL: Slot<Mysql> = Slot::const_new(Weak::new());
static MARIADB: Slot<Mariadb> = Slot::const_new(Weak::new());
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
            Engine::Mysql8 => shared(&MYSQL, "8.0").await,
            Engine::Mariadb => shared(&MARIADB, "10.11").await,
        };
        let pool = MySqlPoolOptions::new()
            .max_connections(16)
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
) -> (u16, Arc<dyn Send + Sync>) {
    let mut slot = slot.lock().await;
    let container = match slot.upgrade() {
        Some(container) => container,
        None => {
            let container = I::default()
                .with_tag(tag)
                .with_cmd([
                    "--default-time-zone=+03:00",
                    "--max-connections=600",
                    "--innodb-flush-log-at-trx-commit=0",
                    "--sync-binlog=0",
                ])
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
