//! SQL Server for the store conformance kit.

use std::time::Duration;

use eventferry::mssql::{MssqlStore, create_migration_sql};
use eventferry::{BoxError, OutboxStatus};

use crate::conformance::{ConformanceStore, Fixture, Write};
use crate::ms::{Client, Database, TestDb, run};

/// A new outbox table, a connection of the test's own and a store.
pub async fn setup(database: Database) -> (TestDb, Client, MssqlStore) {
    let db = TestDb::start(database).await;
    let mut client = db.client().await;
    run(
        &mut client,
        &create_migration_sql(&db.table, "dbo").unwrap(),
    )
    .await;
    let store = MssqlStore::new(db.config.clone()).table(&db.table).unwrap();
    (db, client, store)
}

impl ConformanceStore for MssqlStore {
    async fn purge_done(&self, older_than: Duration, batch_size: u32) -> Result<u64, BoxError> {
        Ok(MssqlStore::purge_done(self, older_than, batch_size, None).await?)
    }
}

pub struct MsFixture {
    db: TestDb,
    business: String,
}

impl MsFixture {
    pub async fn start(database: Database) -> Self {
        let (db, mut client, _) = setup(database).await;
        let business = format!("{}_business", db.table);
        let ddl = format!("CREATE TABLE {business} (id NVARCHAR(64) PRIMARY KEY)");
        run(&mut client, &ddl).await;
        Self { db, business }
    }
}

impl Fixture for MsFixture {
    type Store = MssqlStore;
    const ATTEMPTS_AFTER_RECLAIM: i32 = 1;

    fn new_store(&self, claim_timeout: Option<Duration>) -> MssqlStore {
        let store = MssqlStore::new(self.db.config.clone())
            .table(&self.db.table)
            .unwrap();
        match claim_timeout {
            Some(timeout) => store.claim_timeout(timeout),
            None => store,
        }
    }

    async fn write_in_transaction(&self, write: Write<'_>) {
        let store = self.new_store(None);
        let mut client = self.db.client().await;
        client.begin_transaction().await.unwrap();
        client
            .execute(
                format!("INSERT INTO {} (id) VALUES (@P1)", self.business),
                &[&write.business_id],
            )
            .await
            .unwrap();
        for event in write.events {
            store.enqueue(&mut client, event).await.unwrap();
        }
        if let Some(hook) = write.while_open {
            hook.await;
        }
        if write.commit {
            client.commit_transaction().await.unwrap();
        } else {
            client.rollback_transaction().await.unwrap();
        }
    }

    async fn business_row_exists(&self, id: &str) -> bool {
        let sql = format!("SELECT id FROM {} WHERE id = '{id}'", self.business);
        !run(&mut self.db.client().await, &sql).await.is_empty()
    }

    async fn read_row(&self, id: i64) -> Option<(OutboxStatus, i32)> {
        let sql = format!(
            "SELECT status, attempts FROM {} WHERE id = {id}",
            self.db.table
        );
        let rows = run(&mut self.db.client().await, &sql).await;
        let row = rows.first()?;
        let status: u8 = row.get("status").unwrap();
        Some((
            OutboxStatus::from_code(status.into()),
            row.get("attempts").unwrap(),
        ))
    }
}
