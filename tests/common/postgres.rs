//! One shared `postgres:16-alpine` container per test binary.
//!
//! Every test holds an `Arc` to the container, so the last one to finish drops it
//! and no container outlives `cargo test`. A plain `static` would never be dropped.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

type Container = ContainerAsync<Postgres>;

// Async mutex: it stays locked across the container start, so concurrent tests wait for one container.
static SHARED: tokio::sync::Mutex<Weak<Container>> = tokio::sync::Mutex::const_new(Weak::new());
static NEXT_TABLE: AtomicUsize = AtomicUsize::new(0);

/// A pool on the shared container plus a table name no other test uses.
pub struct TestDb {
    pub pool: PgPool,
    pub table: String,
    _container: Arc<Container>,
}

impl TestDb {
    pub async fn start() -> Self {
        let container = shared_container().await;
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped port");
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .min_connections(8)
            .connect(&url)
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

async fn shared_container() -> Arc<Container> {
    let mut slot = SHARED.lock().await;
    if let Some(container) = slot.upgrade() {
        return container;
    }
    // The module default is Postgres 11, which has no gen_random_uuid().
    let container = Postgres::default()
        .with_tag("16-alpine")
        // Every test's pool keeps 8 connections open; the default 100 is nearly used up by a dozen tests.
        .with_cmd(["-c", "fsync=off", "-c", "max_connections=400"])
        .start()
        .await
        .expect("start postgres");
    let container = Arc::new(container);
    *slot = Arc::downgrade(&container);
    container
}
