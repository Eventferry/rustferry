#![cfg(feature = "postgres")]

#[path = "common/conformance.rs"]
mod conformance;
#[path = "common/postgres.rs"]
mod pg;

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use conformance::{ConformanceStore, Fixture, Write};
use eventferry::postgres::{PostgresStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, OutboxStatus, OutboxStore};
use serde_json::json;
use sqlx::Row;

async fn setup() -> (pg::TestDb, PostgresStore) {
    let db = pg::TestDb::start().await;
    let sql = create_migration_sql(&db.table).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&db.pool)
        .await
        .unwrap();
    let store = PostgresStore::new(db.pool.clone())
        .table(&db.table)
        .unwrap();
    (db, store)
}

fn message() -> OutboxMessage {
    let mut m = OutboxMessage::new("orders", "order", "o-1", json!({ "n": 1 }));
    m.headers = BTreeMap::from([("x".to_string(), "y".to_string())]);
    m
}

async fn count(db: &pg::TestDb) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn migration_is_idempotent() {
    let db = pg::TestDb::start().await;
    let sql = create_migration_sql(&db.table).unwrap();
    for _ in 0..2 {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.clone()))
            .execute(&db.pool)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn enqueue_commits_and_rolls_back_with_the_transaction() {
    let (db, store) = setup().await;

    let mut tx = db.pool.begin().await.unwrap();
    store.enqueue(&mut tx, message()).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&db).await, 0);

    let mut tx = db.pool.begin().await.unwrap();
    store.enqueue(&mut tx, message()).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&db).await, 1);

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT status, attempts, payload::text AS payload, headers::text AS headers FROM {}",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(row.get::<i16, _>("status"), 0);
    assert_eq!(row.get::<i32, _>("attempts"), 0);
    assert_eq!(row.get::<String, _>("payload"), r#"{"n": 1}"#);
    assert_eq!(row.get::<String, _>("headers"), r#"{"x": "y"}"#);
}

#[tokio::test]
async fn enqueue_returns_the_supplied_or_generated_message_id() {
    let (db, store) = setup().await;
    let mut tx = db.pool.begin().await.unwrap();

    let mut supplied = message();
    supplied.message_id = Some("3f0c1c2e-5b7a-4a52-9d57-0a1f6f3f2c11".into());
    let id = store.enqueue(&mut tx, supplied).await.unwrap();
    assert_eq!(id, "3f0c1c2e-5b7a-4a52-9d57-0a1f6f3f2c11");

    let generated = store.enqueue(&mut tx, message()).await.unwrap();
    assert_eq!(generated.len(), 36);
    tx.commit().await.unwrap();

    let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT message_id::text FROM {} WHERE id = (SELECT max(id) FROM {})",
        db.table, db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(stored, generated);
}

#[tokio::test]
async fn trace_injector_adds_headers_without_replacing_the_callers() {
    let (db, store) = setup().await;
    let store = store.trace_injector(|h| {
        h.insert("traceparent".into(), "00-abc-def-01".into());
    });
    let mut tx = db.pool.begin().await.unwrap();
    store.enqueue(&mut tx, message()).await.unwrap();
    tx.commit().await.unwrap();

    let headers: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT headers::text FROM {}",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let headers: serde_json::Value = serde_json::from_str(&headers).unwrap();
    assert_eq!(headers, json!({ "x": "y", "traceparent": "00-abc-def-01" }));
}

#[tokio::test]
async fn payload_numbers_keep_javascript_formatting() {
    let (db, store) = setup().await;
    let mut m = message();
    m.payload = serde_json::from_str(r#"{"price":1.0,"big":1e21}"#).unwrap();
    let mut tx = db.pool.begin().await.unwrap();
    store.enqueue(&mut tx, m).await.unwrap();
    tx.commit().await.unwrap();

    let payload: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT payload::text FROM {}",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(payload, r#"{"big": 1000000000000000000000, "price": 1}"#);
}

// --- conformance kit -------------------------------------------------------

impl ConformanceStore for PostgresStore {
    async fn purge_done(&self, older_than: Duration, batch_size: u32) -> Result<u64, BoxError> {
        Ok(PostgresStore::purge_done(self, older_than, batch_size, None).await?)
    }
}

struct PgFixture {
    db: pg::TestDb,
    business: String,
}

impl PgFixture {
    async fn start() -> Self {
        let (db, _) = setup().await;
        let business = format!("{}_business", db.table);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {business} (id text PRIMARY KEY)"
        )))
        .execute(&db.pool)
        .await
        .unwrap();
        Self { db, business }
    }
}

impl Fixture for PgFixture {
    type Store = PostgresStore;

    fn new_store(&self, claim_timeout: Option<Duration>) -> PostgresStore {
        let store = PostgresStore::new(self.db.pool.clone())
            .table(&self.db.table)
            .unwrap();
        match claim_timeout {
            Some(timeout) => store.claim_timeout(timeout),
            None => store,
        }
    }

    async fn write_in_transaction(&self, write: Write<'_>) {
        let store = self.new_store(None);
        let mut tx = self.db.pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {} (id) VALUES ($1)",
            self.business
        )))
        .bind(write.business_id)
        .execute(&mut *tx)
        .await
        .unwrap();
        for event in write.events {
            store.enqueue(&mut tx, event).await.unwrap();
        }
        if let Some(hook) = write.while_open {
            hook.await;
        }
        if write.commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
    }

    async fn business_row_exists(&self, id: &str) -> bool {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE id = $1)",
            self.business
        )))
        .bind(id)
        .fetch_one(&self.db.pool)
        .await
        .unwrap()
    }

    async fn read_row(&self, id: i64) -> Option<(OutboxStatus, i32)> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT status, attempts FROM {} WHERE id = $1",
            self.db.table
        )))
        .bind(id)
        .fetch_optional(&self.db.pool)
        .await
        .unwrap()?;
        Some((
            OutboxStatus::from_code(row.get("status")),
            row.get("attempts"),
        ))
    }
}

macro_rules! conformance_tests {
    ($($name:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $name() {
            conformance::$name(&PgFixture::start().await).await;
        }
    )+};
}

conformance_tests!(
    transactional_enqueue_is_atomic,
    never_double_claims_under_concurrent_relays,
    successor_waits_until_its_head_is_done_or_dead,
    ordering_holds_across_concurrent_relays,
    reaper_reclaims_a_stuck_row,
    retry_then_dead_then_dlq,
    purge_done_removes_only_old_published_rows,
    dead_rows_are_never_revived,
);

// --- Postgres specifics ----------------------------------------------------

async fn enqueue_all(db: &pg::TestDb, store: &PostgresStore, messages: Vec<OutboxMessage>) {
    let mut tx = db.pool.begin().await.unwrap();
    for m in messages {
        store.enqueue(&mut tx, m).await.unwrap();
    }
    tx.commit().await.unwrap();
}

fn event(aggregate_id: &str, n: i64) -> OutboxMessage {
    OutboxMessage::new("orders", "order", aggregate_id, json!({ "n": n }))
}

/// `(status, attempts, claimed_at IS NULL)` of one row.
async fn row_state(db: &pg::TestDb, id: i64) -> (i16, i32, bool) {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT status, attempts, claimed_at IS NULL AS unclaimed FROM {} WHERE id = $1",
        db.table
    )))
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    (row.get("status"), row.get("attempts"), row.get("unclaimed"))
}

/// Inserts a row the way a foreign writer could: payload and headers as raw JSON text.
async fn insert_raw(db: &pg::TestDb, aggregate_id: &str, payload: &str, headers: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (aggregate_type, aggregate_id, topic, payload, headers) VALUES ('order', $1, 'orders', $2::jsonb, $3::jsonb)",
        db.table
    )))
    .bind(aggregate_id)
    .bind(payload)
    .bind(headers)
    .execute(&db.pool)
    .await
    .unwrap();
}

async fn status_of(db: &pg::TestDb, aggregate_id: &str) -> (i16, i32) {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT status, attempts FROM {} WHERE aggregate_id = $1",
        db.table
    )))
    .bind(aggregate_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    (row.get("status"), row.get("attempts"))
}

#[tokio::test]
async fn late_failure_cannot_resurrect_a_done_row() {
    let (db, store) = setup().await;
    enqueue_all(&db, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    store.mark_done(&[id]).await.unwrap();

    let soon = Utc::now() + TimeDelta::seconds(1);
    store.mark_failed(id, soon).await.unwrap();
    store.mark_dead(id).await.unwrap();
    store.requeue(id, soon).await.unwrap();

    let (status, attempts, _) = row_state(&db, id).await;
    assert_eq!((status, attempts), (2, 0));
}

#[tokio::test]
async fn requeue_clears_the_claim_and_keeps_attempts() {
    let (db, store) = setup().await;
    enqueue_all(&db, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    assert_eq!(row_state(&db, id).await, (1, 0, false));

    store.requeue(id, Utc::now()).await.unwrap();
    assert_eq!(row_state(&db, id).await, (3, 0, true));
}

#[tokio::test]
async fn requeue_with_a_future_retry_time_is_not_claimable() {
    let (db, store) = setup().await;
    enqueue_all(&db, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;

    store
        .requeue(id, Utc::now() + TimeDelta::hours(1))
        .await
        .unwrap();
    assert!(store.claim_batch(10).await.unwrap().is_empty());
}

#[tokio::test]
async fn fifty_concurrent_claims_on_one_aggregate_return_one_row() {
    let (db, store) = setup().await;
    // Repeated on fresh aggregates: one round alone rarely overlaps the claims.
    for round in 0..20 {
        let agg = format!("o-{round}");
        enqueue_all(&db, &store, (0..5).map(|n| event(&agg, n)).collect()).await;
        let batches = futures_util::future::join_all((0..50).map(|_| store.claim_batch(10))).await;
        let got: Vec<_> = batches.into_iter().flat_map(|b| b.unwrap()).collect();
        assert_eq!(got.len(), 1, "round {round}");
        assert_eq!(got[0].payload, json!({ "n": 0 }));
    }
}

#[tokio::test]
async fn schema_mismatch_is_an_error_and_kills_no_row() {
    let (db, store) = setup().await;
    enqueue_all(
        &db,
        &store,
        (0..3).map(|i| event(&format!("o-{i}"), 1)).collect(),
    )
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {} ALTER COLUMN created_at TYPE timestamp",
        db.table
    )))
    .execute(&db.pool)
    .await
    .unwrap();

    assert!(store.claim_batch(10).await.is_err());
    let dead: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {} WHERE status = 4",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(dead, 0);
}

#[tokio::test]
async fn sql_null_headers_read_as_empty() {
    let (db, store) = setup().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {} ALTER COLUMN headers DROP NOT NULL",
        db.table
    )))
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (aggregate_type, aggregate_id, topic, payload, headers) VALUES ('order', 'o-1', 'orders', '{{}}', NULL)",
        db.table
    )))
    .execute(&db.pool)
    .await
    .unwrap();

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].headers.is_empty());
}

#[tokio::test]
async fn empty_inputs_are_no_ops() {
    let (_db, store) = setup().await;
    assert!(store.claim_batch(0).await.unwrap().is_empty());
    store.mark_done(&[]).await.unwrap();

    let now = Utc::now();
    store.mark_done(&[999_999]).await.unwrap();
    store.mark_failed(999_999, now).await.unwrap();
    store.mark_dead(999_999).await.unwrap();
    store.requeue(999_999, now).await.unwrap();
}

#[tokio::test]
async fn claimed_records_come_back_in_id_order() {
    let (db, store) = setup().await;
    let aggregates: Vec<String> = (0..10).map(|i| format!("o-{i}")).collect();
    enqueue_all(
        &db,
        &store,
        aggregates.iter().map(|a| event(a, 1)).collect(),
    )
    .await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert!(claimed.windows(2).all(|w| w[0].id < w[1].id));
    let order: Vec<_> = claimed.iter().map(|r| r.aggregate_id.clone()).collect();
    assert_eq!(order, aggregates);
}

#[tokio::test]
async fn non_string_header_values_become_json_text() {
    let (db, store) = setup().await;
    insert_raw(
        &db,
        "o-1",
        r#"{"n":1}"#,
        r#"{"retry": 3, "flag": true, "x": "y"}"#,
    )
    .await;
    insert_raw(&db, "o-2", r#"{"n":2}"#, "null").await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 2);
    let expected = BTreeMap::from([
        ("flag".to_string(), "true".to_string()),
        ("retry".to_string(), "3".to_string()),
        ("x".to_string(), "y".to_string()),
    ]);
    assert_eq!(claimed[0].headers, expected);
    // Headers stored as JSON null read as empty, as in TypeScript.
    assert!(claimed[1].headers.is_empty());
}

#[tokio::test]
async fn undecodable_payload_only_kills_its_own_row() {
    let (db, store) = setup().await;
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    insert_raw(&db, "huge", "1e400", "{}").await;
    insert_raw(&db, "ok", r#"{"n":1}"#, "{}").await;
    insert_raw(&db, "deep", &deep, "{}").await;
    insert_raw(&db, "headers", r#"{"n":2}"#, "[1]").await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].aggregate_id, "ok");
    for dead in ["huge", "deep", "headers"] {
        assert_eq!(status_of(&db, dead).await, (4, 1), "{dead}");
    }
    assert_eq!(status_of(&db, "ok").await, (1, 0));
}

#[tokio::test]
async fn purge_stops_at_max_rows_and_ignores_a_zero_batch() {
    let (db, store) = setup().await;
    enqueue_all(
        &db,
        &store,
        (0..5).map(|i| event(&format!("o-{i}"), 1)).collect(),
    )
    .await;
    let ids: Vec<i64> = store
        .claim_batch(10)
        .await
        .unwrap()
        .iter()
        .map(|r| r.id)
        .collect();
    store.mark_done(&ids).await.unwrap();

    let purge = |batch, max| store.purge_done(Duration::ZERO, batch, max);
    assert_eq!(purge(0, None).await.unwrap(), 0);
    assert_eq!(purge(2, Some(3)).await.unwrap(), 3); // the last batch is cut to what remains
    assert_eq!(purge(2, Some(0)).await.unwrap(), 0);
    assert_eq!(purge(10, None).await.unwrap(), 2);
}

#[tokio::test]
async fn a_table_with_an_int_id_is_an_error_and_not_a_panic() {
    let db = pg::TestDb::start().await;
    let sql = create_migration_sql(&db.table).unwrap();
    let narrow = sql.replace("BIGINT GENERATED", "INT GENERATED");
    assert_ne!(sql, narrow);
    sqlx::raw_sql(sqlx::AssertSqlSafe(narrow))
        .execute(&db.pool)
        .await
        .unwrap();
    let store = PostgresStore::new(db.pool.clone())
        .table(&db.table)
        .unwrap();
    // Two rows, because a single one is never compared with another.
    for aggregate in ["o-1", "o-2"] {
        let insert = format!(
            "INSERT INTO {} (aggregate_type, aggregate_id, topic, payload) \
             VALUES ('order', $1, 'orders', '{{}}')",
            db.table
        );
        sqlx::query(sqlx::AssertSqlSafe(insert))
            .bind(aggregate)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let error = store.claim_batch(10).await.unwrap_err().to_string();
    assert!(error.contains("\"id\""), "{error}");
}

/// The statement in the README must do what the text around it says.
#[tokio::test]
async fn the_readme_statement_puts_dead_rows_back() {
    let (db, store) = setup().await;
    let mut tx = db.pool.begin().await.unwrap();
    for (aggregate, n) in [("o-1", 1), ("o-1", 2), ("o-2", 1)] {
        store.enqueue(&mut tx, event(aggregate, n)).await.unwrap();
    }
    tx.commit().await.unwrap();

    // The first event of o-1 dies, and the second one overtakes it. The other row waits for a retry.
    let claimed = store.claim_batch(10).await.unwrap();
    let (first, waiting) = (claimed[0].id, claimed[1].id);
    let later = Utc::now() + TimeDelta::hours(1);
    store.mark_dead(first).await.unwrap();
    store.mark_failed(waiting, later).await.unwrap();
    let overtaking = store.claim_batch(10).await.unwrap();
    assert_eq!(overtaking.len(), 1);
    store.mark_done(&[overtaking[0].id]).await.unwrap();
    assert!(store.claim_batch(10).await.unwrap().is_empty());

    let readme = include_str!("../README.md");
    let (_, rest) = readme.split_once("```sql\n").expect("an SQL block");
    let (sql, _) = rest.split_once("```").expect("its end");
    assert!(sql.contains("orders_outbox"), "{sql}");
    let done = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.replace("orders_outbox", &db.table)))
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 1);

    let revived = store.claim_batch(10).await.unwrap();
    let revived: Vec<_> = revived.iter().map(|r| (r.id, r.attempts)).collect();
    assert_eq!(revived, [(first, 0)]);
}
