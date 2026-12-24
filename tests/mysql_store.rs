#![cfg(feature = "mysql")]

#[path = "common/conformance.rs"]
mod conformance;
#[path = "common/mysql.rs"]
mod my;

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use conformance::{ConformanceStore, Fixture, Write};
use eventferry::mysql::{MysqlStore, create_migration_sql, create_retention_index_sql};
use eventferry::{BoxError, OutboxMessage, OutboxStatus, OutboxStore};
use futures_util::FutureExt;
use futures_util::future::join_all;
use my::{Engine, TestDb};
use serde_json::json;
use sqlx::Row;

macro_rules! tests_on {
    ($module:ident, $engine:ident: $($name:ident),+ $(,)?) => {
        mod $module {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$name(super::Engine::$engine).await;
            })+
        }
    };
}

/// Runs each test on both engines, as `mysql8::<name>` and `mariadb::<name>`.
macro_rules! both_engines {
    ($($name:ident),+ $(,)?) => {
        tests_on!(mysql8, Mysql8: $($name),+);
        tests_on!(mariadb, Mariadb: $($name),+);
    };
}

both_engines!(
    migration_is_idempotent,
    enqueue_commits_and_rolls_back_with_the_transaction,
    enqueue_returns_the_supplied_or_generated_message_id,
    trace_injector_adds_headers_without_replacing_the_callers,
    created_at_is_the_moment_of_the_enqueue,
    // the conformance kit
    transactional_enqueue_is_atomic,
    never_double_claims_under_concurrent_relays,
    successor_waits_until_its_head_is_done_or_dead,
    ordering_holds_across_concurrent_relays,
    reaper_reclaims_a_stuck_row,
    retry_then_dead_then_dlq,
    purge_done_removes_only_old_published_rows,
    dead_rows_are_never_revived,
    // what the kit does not cover
    one_row_per_aggregate_while_writers_commit,
    a_deadlock_is_retried,
    an_open_business_transaction_blocks_no_relay,
    rows_locked_by_a_stuck_relay_are_passed_over,
    the_server_clock_decides,
    payload_values_round_trip,
    late_failure_cannot_resurrect_a_done_row,
    requeue_clears_the_claim_and_keeps_attempts,
    a_future_retry_time_is_not_claimable,
    fifty_concurrent_claims_on_one_aggregate_return_one_row,
    schema_mismatch_is_an_error_and_changes_no_row,
    sql_null_headers_read_as_empty,
    claimed_records_come_back_in_id_order,
    non_string_header_values_become_json_text,
    an_undecodable_row_only_kills_itself,
    empty_inputs_are_no_ops,
    purge_stops_at_max_rows_and_ignores_a_zero_batch,
    the_readme_statement_puts_dead_rows_back,
    a_burst_is_claimed_without_a_scan_per_row,
    a_large_claim_is_capped,
);

tests_on!(
    mariadb_snapshot_isolation, MariadbSnapshotIsolation:
    one_row_per_aggregate_while_writers_commit,
    an_open_business_transaction_blocks_no_relay,
    fifty_concurrent_claims_on_one_aggregate_return_one_row,
);

async fn setup(engine: Engine) -> (TestDb, MysqlStore) {
    let db = TestDb::start(engine).await;
    execute(&db, &create_migration_sql(&db.table).unwrap()).await;
    let store = MysqlStore::new(db.pool.clone()).table(&db.table).unwrap();
    (db, store)
}

async fn execute(db: &TestDb, sql: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&db.pool)
        .await
        .unwrap();
}

fn message() -> OutboxMessage {
    let mut m = OutboxMessage::new("orders", "order", "o-1", json!({ "n": 1 }));
    m.headers = BTreeMap::from([("x".to_string(), "y".to_string())]);
    m
}

async fn enqueue(db: &TestDb, store: &MysqlStore, message: OutboxMessage) -> String {
    let mut tx = db.pool.begin().await.unwrap();
    let id = store.enqueue(&mut tx, message).await.unwrap();
    tx.commit().await.unwrap();
    id
}

async fn count(db: &TestDb) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM `{}`",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn migration_is_idempotent(engine: Engine) {
    let (db, _) = setup(engine).await;
    execute(&db, &create_migration_sql(&db.table).unwrap()).await;
    execute(&db, &create_retention_index_sql(&db.table).unwrap()).await;
}

async fn enqueue_commits_and_rolls_back_with_the_transaction(engine: Engine) {
    let (db, store) = setup(engine).await;

    let mut tx = db.pool.begin().await.unwrap();
    store.enqueue(&mut tx, message()).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&db).await, 0);

    enqueue(&db, &store, message()).await;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT topic, aggregate_type, aggregate_id, `key`, trace_id, status, attempts, CAST(payload AS CHAR) AS payload, CAST(headers AS CHAR) AS headers FROM `{}`",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("topic"), "orders");
    assert_eq!(row.get::<String, _>("aggregate_type"), "order");
    assert_eq!(row.get::<String, _>("aggregate_id"), "o-1");
    assert_eq!(row.get::<Option<String>, _>("key"), None);
    assert_eq!(row.get::<Option<String>, _>("trace_id"), None);
    assert_eq!(row.get::<i16, _>("status"), 0);
    assert_eq!(row.get::<i32, _>("attempts"), 0);
    // MySQL reformats JSON, MariaDB keeps the text: compare the values.
    let parse = |text: String| serde_json::from_str::<serde_json::Value>(&text).unwrap();
    assert_eq!(parse(row.get("payload")), json!({ "n": 1 }));
    assert_eq!(parse(row.get("headers")), json!({ "x": "y" }));
}

async fn enqueue_returns_the_supplied_or_generated_message_id(engine: Engine) {
    let (db, store) = setup(engine).await;

    let mut supplied = message();
    supplied.message_id = Some("3f0c1c2e-5b7a-4a52-9d57-0a1f6f3f2c11".into());
    let supplied = enqueue(&db, &store, supplied).await;
    assert_eq!(supplied, "3f0c1c2e-5b7a-4a52-9d57-0a1f6f3f2c11");

    let generated = enqueue(&db, &store, message()).await;
    assert_eq!(generated.len(), 36);
    assert_eq!(generated.as_bytes()[14], b'4', "a version 4 UUID");

    let stored: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT message_id FROM `{}` ORDER BY id",
        db.table
    )))
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(stored, [supplied, generated]);
}

async fn trace_injector_adds_headers_without_replacing_the_callers(engine: Engine) {
    let (db, store) = setup(engine).await;
    let store = store.trace_injector(|h| {
        h.insert("traceparent".into(), "00-abc-def-01".into());
    });
    enqueue(&db, &store, message()).await;

    let headers: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CAST(headers AS CHAR) FROM `{}`",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let headers: serde_json::Value = serde_json::from_str(&headers).unwrap();
    assert_eq!(headers, json!({ "x": "y", "traceparent": "00-abc-def-01" }));
}

/// The column holds the server's local time, as a row written by the TypeScript package does.
async fn created_at_is_the_moment_of_the_enqueue(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue(&db, &store, message()).await;
    let created_at: DateTime<Utc> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CONVERT_TZ(created_at, '+03:00', '+00:00') FROM `{}`",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let age = (Utc::now() - created_at).num_milliseconds();
    assert!(age.abs() < 5_000, "created {age} ms ago");
}

// --- conformance kit -------------------------------------------------------

impl ConformanceStore for MysqlStore {
    async fn purge_done(&self, older_than: Duration, batch_size: u32) -> Result<u64, BoxError> {
        Ok(MysqlStore::purge_done(self, older_than, batch_size, None).await?)
    }
}

struct MyFixture {
    db: TestDb,
    business: String,
}

impl MyFixture {
    async fn start(engine: Engine) -> Self {
        let (db, _) = setup(engine).await;
        let business = format!("{}_business", db.table);
        execute(
            &db,
            &format!("CREATE TABLE {business} (id VARCHAR(64) PRIMARY KEY)"),
        )
        .await;
        Self { db, business }
    }
}

impl Fixture for MyFixture {
    type Store = MysqlStore;

    fn new_store(&self, claim_timeout: Option<Duration>) -> MysqlStore {
        let store = MysqlStore::new(self.db.pool.clone())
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
            "INSERT INTO {} (id) VALUES (?)",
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
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {} WHERE id = ?",
            self.business
        )))
        .bind(id)
        .fetch_optional(&self.db.pool)
        .await
        .unwrap()
        .is_some()
    }

    async fn read_row(&self, id: i64) -> Option<(OutboxStatus, i32)> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT status, attempts FROM {} WHERE id = ?",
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
        async fn $name(engine: Engine) {
            conformance::$name(&MyFixture::start(engine).await).await;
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

// --- MySQL and MariaDB specifics -------------------------------------------

fn event(aggregate_id: &str, n: i64) -> OutboxMessage {
    OutboxMessage::new("orders", "order", aggregate_id, json!({ "n": n }))
}

async fn enqueue_all(db: &TestDb, store: &MysqlStore, messages: Vec<OutboxMessage>) {
    let mut tx = db.pool.begin().await.unwrap();
    for m in messages {
        store.enqueue(&mut tx, m).await.unwrap();
    }
    tx.commit().await.unwrap();
}

/// `(status, attempts, claimed_at IS NULL)` of the one row of an aggregate.
async fn row_state(db: &TestDb, aggregate_id: &str) -> (i16, i32, bool) {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT status, attempts, claimed_at FROM `{}` WHERE aggregate_id = ?",
        db.table
    )))
    .bind(aggregate_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let claimed_at: Option<DateTime<Utc>> = row.get("claimed_at");
    (row.get("status"), row.get("attempts"), claimed_at.is_none())
}

/// Inserts a row the way a foreign writer could: payload and headers as raw JSON text.
async fn insert_raw(db: &TestDb, aggregate_id: &str, payload: &str, headers: Option<&str>) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO `{}` (message_id, aggregate_type, aggregate_id, topic, payload, headers) VALUES (UUID(), 'order', ?, 'orders', ?, ?)",
        db.table
    )))
    .bind(aggregate_id)
    .bind(payload)
    .bind(headers)
    .execute(&db.pool)
    .await
    .unwrap();
}

/// A locking read sees rows that committed after its snapshot, but the "no earlier unfinished
/// row" check inside it does not. A claim that trusts that check alone takes two rows of one
/// aggregate. A claim that takes gap locks makes the writers' transactions deadlock.
async fn one_row_per_aggregate_while_writers_commit(engine: Engine) {
    const WRITERS: usize = 10;
    const RELAYS: usize = 6;
    let (db, store) = setup(engine).await;
    let end = Instant::now() + Duration::from_secs(5);
    let in_flight = Mutex::new(HashSet::new());
    let (violations, published) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (db, store) = (&db, &store);

    let writer = |w: usize| async move {
        // Half of them write one event per transaction, the others three.
        let per_transaction = [1, 3][w % 2];
        let mut n = 0;
        while Instant::now() < end {
            // 9 in a row for an aggregate, 20 aggregates in turn.
            let events =
                (n..n + per_transaction).map(|n| event(&format!("w{w}-{}", (n / 9) % 20), n));
            enqueue_all(db, store, events.collect()).await;
            n += per_transaction;
        }
    };
    let relay = || async {
        while Instant::now() < end {
            let rows = store.claim_batch(50).await.unwrap();
            for row in &rows {
                if !in_flight.lock().unwrap().insert(row.aggregate_id.clone()) {
                    violations.fetch_add(1, Ordering::Relaxed);
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
            // Before `mark_done`, which lets another relay take the next row.
            for row in &rows {
                in_flight.lock().unwrap().remove(&row.aggregate_id);
            }
            let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
            store.mark_done(&ids).await.unwrap();
            published.fetch_add(ids.len(), Ordering::Relaxed);
        }
    };
    let purger = async {
        while Instant::now() < end {
            store.purge_done(Duration::ZERO, 100, None).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    let mut tasks = vec![purger.boxed()];
    tasks.extend((0..WRITERS).map(|w| writer(w).boxed()));
    tasks.extend((0..RELAYS).map(|_| relay().boxed()));
    join_all(tasks).await;

    let (violations, published) = (violations.into_inner(), published.into_inner());
    assert_eq!(violations, 0, "of {published} published rows");
    assert!(published > 100, "only {published} rows: no real contention");
}

/// InnoDB rolls back the side that did less. If that is `mark_done`, records that are already in
/// Kafka would stay `processing` and go out a second time.
async fn a_deadlock_is_retried(engine: Engine) {
    let (db, store) = setup(engine).await;
    let events = (0..50).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&db, &store, events).await;
    let claimed = store.claim_batch(50).await.unwrap();
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    let touch = |id: i64| {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE `{}` SET trace_id = 'x' WHERE id = {id}",
            db.table
        )))
    };

    // The other transaction holds every row but the first and has done more work. One row per
    // statement: a long id list scans the table, which would lock the first row too.
    let mut other = db.pool.begin().await.unwrap();
    for &id in &ids[1..] {
        touch(id).execute(&mut *other).await.unwrap();
    }
    let first_two = &ids[..2];
    let (done, ()) = tokio::join!(store.mark_done(first_two), async {
        // By now `mark_done` holds the first row and waits for the second.
        tokio::time::sleep(Duration::from_millis(500)).await;
        touch(ids[0]).execute(&mut *other).await.unwrap();
        other.commit().await.unwrap();
    });
    done.unwrap();
    for aggregate in ["o-0", "o-1"] {
        assert_eq!(row_state(&db, aggregate).await.0, 2, "{aggregate}");
    }
}

/// A service may keep its transaction open for a while after it wrote an event. An
/// acknowledgement that waited for it could miss the claim timeout.
async fn an_open_business_transaction_blocks_no_relay(engine: Engine) {
    let (db, store) = setup(engine).await;
    let events = (0..10).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&db, &store, events).await;
    let mut open = db.pool.begin().await.unwrap();
    store.enqueue(&mut open, event("open", 1)).await.unwrap();

    let relay = async {
        let claimed = store.claim_batch(10).await.unwrap();
        assert_eq!(claimed.len(), 10);
        let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
        store.mark_failed(ids[0], Utc::now()).await.unwrap();
        store.requeue(ids[1], Utc::now()).await.unwrap();
        store.mark_done(&ids).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        store.purge_done(Duration::ZERO, 100, None).await.unwrap()
    };
    let purged = tokio::time::timeout(Duration::from_secs(5), relay).await;
    assert_eq!(purged.expect("no wait for the open transaction"), 10);
    open.commit().await.unwrap();
}

/// The server frees the locks of a relay that froze inside a claim only when its connection ends.
async fn rows_locked_by_a_stuck_relay_are_passed_over(engine: Engine) {
    let (db, store) = setup(engine).await;
    // A claim timeout past the range of DATETIME means never.
    let store = store.claim_timeout(Duration::MAX);
    let events = (0..30).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&db, &store, events).await;
    let mut stuck = db.pool.begin().await.unwrap();
    for id in 1..=20 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM `{}` WHERE id = {id} FOR UPDATE",
            db.table
        )))
        .execute(&mut *stuck)
        .await
        .unwrap();
    }

    let claimed = store.claim_batch(10).await.unwrap();
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    assert_eq!(ids, (21..=30).collect::<Vec<_>>());
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    stuck.rollback().await.unwrap();
    assert_eq!(store.claim_batch(30).await.unwrap().len(), 20);
}

/// The TypeScript relay writes and compares `NOW(3)` in the server's zone. These servers run in
/// UTC+3 and the store's sessions in UTC.
async fn the_server_clock_decides(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue_all(
        &db,
        &store,
        ["taken", "retry", "new"].map(|a| event(a, 1)).into(),
    )
    .await;
    // Detached: this session stays in the server's zone, and must not go back to the pool.
    let mut typescript = db.pool.acquire().await.unwrap().detach();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET time_zone = DEFAULT;
         UPDATE `{t}` SET status = 1, claimed_at = NOW(3) WHERE aggregate_id = 'taken';
         UPDATE `{t}` SET status = 3, next_retry_at = NOW(3) WHERE aggregate_id = 'retry'",
        t = db.table
    )))
    .execute(&mut typescript)
    .await
    .unwrap();

    let claimed = store.claim_batch(10).await.unwrap();
    let aggregates: Vec<_> = claimed.iter().map(|r| r.aggregate_id.as_str()).collect();
    assert_eq!(aggregates, ["retry", "new"]);
    let near = |at: DateTime<Utc>, expected: DateTime<Utc>| {
        let off = (at - expected).num_milliseconds();
        assert!(off.abs() < 5_000, "{off} ms off");
    };
    near(claimed[0].next_retry_at.unwrap(), Utc::now());
    near(claimed[1].created_at, Utc::now());

    let in_an_hour = Utc::now() + TimeDelta::hours(1);
    store.mark_failed(claimed[0].id, in_an_hour).await.unwrap();
    store.mark_done(&[claimed[1].id]).await.unwrap();
    let mut seconds = async |expression: &str, aggregate: &str| -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT TIMESTAMPDIFF(SECOND, NOW(3), {expression}) FROM `{}` WHERE aggregate_id = ?",
            db.table
        )))
        .bind(aggregate)
        .fetch_one(&mut typescript)
        .await
        .unwrap()
    };
    assert!(seconds("claimed_at", "new").await.abs() < 5);
    assert!((seconds("next_retry_at", "retry").await - 3600).abs() < 5);

    assert!(seconds("processed_at", "new").await.abs() < 5);
}

async fn payload_values_round_trip(engine: Engine) {
    let (db, store) = setup(engine).await;
    let mut numbers = event("numbers", 0);
    numbers.payload =
        serde_json::from_str(r#"[1e20, 18446744073709551615, 0.1, "🎉", null]"#).unwrap();
    let mut large = event("large", 0);
    large.payload = json!({ "text": "ş🎉".repeat(200_000) });
    enqueue_all(&db, &store, vec![numbers, large.clone()]).await;

    let claimed = store.claim_batch(10).await.unwrap();
    let values = &claimed[0].payload;
    assert_eq!(values[0].as_f64(), Some(1e20));
    assert_eq!(values[1].as_u64(), Some(u64::MAX));
    assert_eq!(values[2].as_f64(), Some(0.1));
    assert_eq!(values[3], "🎉");
    assert!(values[4].is_null());
    assert!(claimed[1].payload == large.payload, "the large payload");
}

async fn late_failure_cannot_resurrect_a_done_row(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue(&db, &store, event("o-1", 1)).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    store.mark_done(&[id]).await.unwrap();

    let soon = Utc::now() + TimeDelta::seconds(1);
    store.mark_failed(id, soon).await.unwrap();
    store.mark_dead(id).await.unwrap();
    store.requeue(id, soon).await.unwrap();

    let (status, attempts, _) = row_state(&db, "o-1").await;
    assert_eq!((status, attempts), (2, 0));
}

async fn requeue_clears_the_claim_and_keeps_attempts(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue(&db, &store, event("o-1", 1)).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    assert_eq!(row_state(&db, "o-1").await, (1, 0, false));

    store.requeue(id, Utc::now()).await.unwrap();
    assert_eq!(row_state(&db, "o-1").await, (3, 0, true));
    assert_eq!(store.claim_batch(10).await.unwrap().len(), 1);
}

async fn a_future_retry_time_is_not_claimable(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue_all(&db, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    let claimed = store.claim_batch(10).await.unwrap();

    let later = Utc::now() + TimeDelta::hours(1);
    store.requeue(claimed[0].id, later).await.unwrap();
    store.mark_failed(claimed[1].id, later).await.unwrap();
    assert!(store.claim_batch(10).await.unwrap().is_empty());
}

async fn fifty_concurrent_claims_on_one_aggregate_return_one_row(engine: Engine) {
    let (db, store) = setup(engine).await;
    // Repeated on fresh aggregates: one round alone rarely overlaps the claims.
    for round in 0..20 {
        let agg = format!("o-{round}");
        enqueue_all(&db, &store, (0..5).map(|n| event(&agg, n)).collect()).await;
        let batches = join_all((0..50).map(|_| store.claim_batch(10))).await;
        let got: Vec<_> = batches.into_iter().flat_map(|b| b.unwrap()).collect();
        assert_eq!(got.len(), 1, "round {round}");
        assert_eq!(got[0].payload, json!({ "n": 0 }));
    }
}

async fn schema_mismatch_is_an_error_and_changes_no_row(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue(&db, &store, event("o-1", 1)).await;
    execute(
        &db,
        &format!("ALTER TABLE `{}` MODIFY attempts VARCHAR(10)", db.table),
    )
    .await;

    let error = store.claim_batch(10).await.unwrap_err().to_string();
    assert!(error.contains("attempts"), "{error}");
    let pending: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM `{}` WHERE status = 0 AND claimed_at IS NULL",
        db.table
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
}

async fn sql_null_headers_read_as_empty(engine: Engine) {
    let (db, store) = setup(engine).await;
    execute(
        &db,
        &format!("ALTER TABLE `{}` MODIFY headers JSON NULL", db.table),
    )
    .await;
    insert_raw(&db, "o-1", "{}", None).await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].headers.is_empty());
}

async fn claimed_records_come_back_in_id_order(engine: Engine) {
    let (db, store) = setup(engine).await;
    let aggregates: Vec<String> = (0..10).map(|i| format!("o-{i}")).collect();
    let events = aggregates.iter().map(|a| event(a, 1)).collect();
    enqueue_all(&db, &store, events).await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert!(claimed.windows(2).all(|w| w[0].id < w[1].id));
    let order: Vec<_> = claimed.iter().map(|r| r.aggregate_id.clone()).collect();
    assert_eq!(order, aggregates);
    assert!(claimed.iter().all(|r| r.status == OutboxStatus::Processing));
}

async fn non_string_header_values_become_json_text(engine: Engine) {
    let (db, store) = setup(engine).await;
    let headers = r#"{"retry": 3, "flag": true, "x": "y"}"#;
    insert_raw(&db, "o-1", r#"{"n":1}"#, Some(headers)).await;
    insert_raw(&db, "o-2", r#"{"n":2}"#, Some("null")).await;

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

async fn an_undecodable_row_only_kills_itself(engine: Engine) {
    let (db, store) = setup(engine).await;
    insert_raw(&db, "bad", r#"{"n":1}"#, Some("[1]")).await;
    insert_raw(&db, "ok", r#"{"n":2}"#, Some("{}")).await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].aggregate_id, "ok");
    let (status, attempts, _) = row_state(&db, "bad").await;
    assert_eq!((status, attempts), (4, 1));
    assert_eq!(row_state(&db, "ok").await, (1, 0, false));
}

async fn empty_inputs_are_no_ops(engine: Engine) {
    let (_db, store) = setup(engine).await;
    assert!(store.claim_batch(0).await.unwrap().is_empty());
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    store.mark_done(&[]).await.unwrap();

    let now = Utc::now();
    store.mark_done(&[999_999]).await.unwrap();
    store.mark_failed(999_999, now).await.unwrap();
    store.mark_dead(999_999).await.unwrap();
    store.requeue(999_999, now).await.unwrap();
}

async fn purge_stops_at_max_rows_and_ignores_a_zero_batch(engine: Engine) {
    let (db, store) = setup(engine).await;
    let events = (0..5).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&db, &store, events).await;
    let claimed = store.claim_batch(10).await.unwrap();
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    store.mark_done(&ids).await.unwrap();
    // `processed_at` has millisecond precision, and only strictly older rows go.
    tokio::time::sleep(Duration::from_millis(5)).await;

    let purge = |batch, max| store.purge_done(Duration::ZERO, batch, max);
    assert_eq!(purge(0, None).await.unwrap(), 0);
    assert_eq!(purge(2, Some(3)).await.unwrap(), 3); // the last batch is cut to what remains
    assert_eq!(purge(2, Some(0)).await.unwrap(), 0);
    assert_eq!(purge(10, None).await.unwrap(), 2);
}

/// The statement in the README must do on these engines what it does on Postgres.
async fn the_readme_statement_puts_dead_rows_back(engine: Engine) {
    let (db, store) = setup(engine).await;
    enqueue_all(&db, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    let claimed = store.claim_batch(10).await.unwrap();
    store.mark_dead(claimed[0].id).await.unwrap();
    store.mark_done(&[claimed[1].id]).await.unwrap();

    let readme = include_str!("../README.md");
    let (_, rest) = readme.split_once("```sql\n").expect("an SQL block");
    let (sql, _) = rest.split_once("```").expect("its end");
    let done = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.replace("orders_outbox", &db.table)))
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 1);

    let revived = store.claim_batch(10).await.unwrap();
    let revived: Vec<_> = revived.iter().map(|r| (r.id, r.attempts)).collect();
    assert_eq!(revived, [(claimed[0].id, 0)]);
}

/// Writes `n` due rows, each of its own aggregate, in one statement.
async fn insert_burst(db: &TestDb, n: usize) {
    let rows: Vec<_> = (0..n)
        .map(|i| format!("('{i}', 'order', 'o-{i}', 'orders', '{{}}', '{{}}')"))
        .collect();
    let sql = format!(
        "INSERT INTO {} (message_id, aggregate_type, aggregate_id, topic, payload, headers) VALUES {}",
        db.table,
        rows.join(",")
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&db.pool)
        .await
        .unwrap();
}

/// After a burst the statistics still describe the old, small table. The claim must not fall for
/// a plan that reads the table once for every due row. Counts rows, because time says little.
async fn a_burst_is_claimed_without_a_scan_per_row(engine: Engine) {
    let db = TestDb::start(engine).await;
    let ddl = create_migration_sql(&db.table).unwrap();
    // Without the automatic update the statistics stay as they are right after a burst.
    let ddl = ddl.replace("ENGINE=InnoDB", "ENGINE=InnoDB STATS_AUTO_RECALC=0");
    sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
        .execute(&db.pool)
        .await
        .unwrap();
    insert_burst(&db, 2_000).await;

    // One connection, so that its session counters cover the whole claim.
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with((*db.pool.connect_options()).clone())
        .await
        .unwrap();
    let rows_read = async || {
        let counters = sqlx::query("SHOW SESSION STATUS LIKE 'Handler_read%'")
            .fetch_all(&pool)
            .await
            .unwrap();
        let counters = counters.iter().map(|r| r.get::<String, _>(1));
        counters.map(|n| n.parse::<u64>().unwrap()).sum::<u64>()
    };
    let store = MysqlStore::new(pool.clone()).table(&db.table).unwrap();
    let before = rows_read().await;
    assert_eq!(store.claim_batch(500).await.unwrap().len(), 500);
    let read = rows_read().await - before;
    assert!(read < 50_000, "{read} rows read to claim 500 of 2,000");

    // The hint names the index. A table whose index has another name must still work.
    let rename = format!(
        "ALTER TABLE {0} RENAME INDEX idx_{0}_agg_order TO renamed",
        db.table
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(rename))
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(store.claim_batch(500).await.unwrap().len(), 500);
}

/// MariaDB turns a list of 1,000 ids into a join, and the claim would then lock the whole table.
async fn a_large_claim_is_capped(engine: Engine) {
    let (db, store) = setup(engine).await;
    insert_burst(&db, 1_001).await;
    assert_eq!(store.claim_batch(5_000).await.unwrap().len(), 999);
    assert_eq!(store.claim_batch(5_000).await.unwrap().len(), 2);
}
