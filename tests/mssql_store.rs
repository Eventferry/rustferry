#![cfg(feature = "mssql")]

#[path = "common/conformance.rs"]
mod conformance;
#[path = "common/mssql_fixture.rs"]
mod fixture;
#[path = "common/mssql.rs"]
mod ms;

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use eventferry::mssql::{MssqlStore, create_migration_sql, create_retention_index_sql};
use eventferry::{OutboxMessage, OutboxStatus, OutboxStore};
use fixture::{MsFixture, setup};
use futures_util::FutureExt;
use futures_util::future::join_all;
use ms::{Client, Database, run};
use serde_json::json;

macro_rules! tests_on {
    ($module:ident, $database:ident: $($name:ident),+ $(,)?) => {
        mod $module {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$name(super::Database::$database).await;
            })+
        }
    };
}

/// Runs each test in both databases, as `plain::<name>` and `rcsi::<name>`.
macro_rules! both_databases {
    ($($name:ident),+ $(,)?) => {
        tests_on!(plain, Plain: $($name),+);
        tests_on!(rcsi, Rcsi: $($name),+);
    };
}

both_databases!(
    migration_is_idempotent,
    enqueue_commits_and_rolls_back_with_the_transaction,
    enqueue_without_a_transaction_writes_nothing,
    a_refused_message_leaves_the_transaction_usable,
    enqueue_returns_the_supplied_or_generated_message_id,
    trace_injector_adds_headers_without_replacing_the_callers,
    created_at_is_the_moment_of_the_enqueue,
    the_schema_is_used,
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
    an_open_business_transaction_blocks_no_relay,
    a_record_never_passes_the_one_being_updated,
    one_row_per_aggregate_while_writers_commit,
    fifty_concurrent_claims_on_one_aggregate_return_one_row,
    rows_locked_by_someone_else_are_passed_over,
    a_deadlock_is_retried,
    a_large_claim_is_capped,
    a_second_look_does_not_exceed_the_limit,
    a_reclaimed_row_counts_an_attempt,
    a_retry_far_ahead_is_kept,
    a_future_retry_time_is_not_claimable,
    a_pending_row_waits_for_its_retry_time,
    requeue_clears_the_claim_and_keeps_attempts,
    late_failure_cannot_resurrect_a_done_row,
    payload_values_round_trip,
    claimed_records_come_back_in_id_order,
    non_string_header_values_become_json_text,
    sql_null_headers_read_as_empty,
    an_undecodable_row_only_kills_itself,
    half_an_emoji_holds_nothing_up,
    schema_mismatch_is_an_error_and_changes_no_row,
    empty_inputs_are_no_ops,
    purge_stops_at_max_rows_and_ignores_a_zero_batch,
    purge_reaches_back_ninety_days,
    purge_waits_for_nobody,
    a_connection_closed_by_the_server_is_replaced,
    a_dropped_call_leaves_nothing_behind,
    the_readme_statement_puts_dead_rows_back,
);

fn message() -> OutboxMessage {
    let mut m = OutboxMessage::new("orders", "order", "o-1", json!({ "n": 1 }));
    m.headers = BTreeMap::from([("x".to_string(), "y".to_string())]);
    m
}

async fn enqueue(client: &mut Client, store: &MssqlStore, message: OutboxMessage) -> String {
    client.begin_transaction().await.unwrap();
    let id = store.enqueue(client, message).await.unwrap();
    client.commit_transaction().await.unwrap();
    id
}

async fn count(client: &mut Client, table: &str) -> i32 {
    let rows = run(client, &format!("SELECT COUNT(*) FROM {table}")).await;
    rows[0].get(0).unwrap()
}

async fn migration_is_idempotent(database: Database) {
    let (db, mut client, _) = setup(database).await;
    for sql in [create_migration_sql, create_retention_index_sql] {
        run(&mut client, &sql(&db.table, "dbo").unwrap()).await;
    }
}

async fn enqueue_commits_and_rolls_back_with_the_transaction(database: Database) {
    let (db, mut client, store) = setup(database).await;

    client.begin_transaction().await.unwrap();
    store.enqueue(&mut client, message()).await.unwrap();
    client.rollback_transaction().await.unwrap();
    assert_eq!(count(&mut client, &db.table).await, 0);

    // A transaction that was begun with SQL counts as well.
    run(&mut client, "BEGIN TRAN").await;
    store.enqueue(&mut client, message()).await.unwrap();
    run(&mut client, "COMMIT").await;

    let rows = run(&mut client, &format!("SELECT * FROM {}", db.table)).await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get("topic"), Some("orders"));
    assert_eq!(row.get("aggregate_type"), Some("order"));
    assert_eq!(row.get("aggregate_id"), Some("o-1"));
    assert_eq!(row.get::<&str, _>("key"), None);
    assert_eq!(row.get::<&str, _>("trace_id"), None);
    assert_eq!(row.get("status"), Some(0_u8));
    assert_eq!(row.get("attempts"), Some(0_i32));
    assert_eq!(row.get("payload"), Some(r#"{"n":1}"#));
    assert_eq!(row.get("headers"), Some(r#"{"x":"y"}"#));
}

/// tiberius has no transaction type, so the compiler cannot ask for one as it does with sqlx.
async fn enqueue_without_a_transaction_writes_nothing(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let error = store.enqueue(&mut client, message()).await.unwrap_err();
    assert!(error.to_string().contains("open transaction"), "{error}");
    assert_eq!(count(&mut client, &db.table).await, 0);
}

async fn a_refused_message_leaves_the_transaction_usable(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let mut scalar = message();
    scalar.payload = json!("text"); // ISJSON in SQL Server 2022 and older wants an object or array
    let mut too_long = message();
    too_long.aggregate_id = "x".repeat(129);

    client.begin_transaction().await.unwrap();
    for refused in [scalar, too_long] {
        store.enqueue(&mut client, refused).await.unwrap_err();
    }
    store.enqueue(&mut client, message()).await.unwrap();
    client.commit_transaction().await.unwrap();
    assert_eq!(count(&mut client, &db.table).await, 1);
}

async fn enqueue_returns_the_supplied_or_generated_message_id(database: Database) {
    let (db, mut client, store) = setup(database).await;

    let mut supplied = message();
    supplied.message_id = Some("order-1-created".into());
    let supplied = enqueue(&mut client, &store, supplied).await;
    assert_eq!(supplied, "order-1-created");

    let generated = enqueue(&mut client, &store, message()).await;
    assert_eq!(generated.len(), 36);
    assert_eq!(generated.as_bytes()[14], b'4', "a version 4 UUID");

    let sql = format!("SELECT message_id FROM {} ORDER BY id", db.table);
    let rows = run(&mut client, &sql).await;
    let stored: Vec<&str> = rows.iter().map(|r| r.get(0).unwrap()).collect();
    assert_eq!(stored, [supplied, generated]);
}

async fn trace_injector_adds_headers_without_replacing_the_callers(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let store = store.trace_injector(|h| {
        h.insert("traceparent".into(), "00-abc-def-01".into());
    });
    enqueue(&mut client, &store, message()).await;

    let rows = run(&mut client, &format!("SELECT headers FROM {}", db.table)).await;
    let headers: serde_json::Value = serde_json::from_str(rows[0].get(0).unwrap()).unwrap();
    assert_eq!(headers, json!({ "x": "y", "traceparent": "00-abc-def-01" }));
}

async fn created_at_is_the_moment_of_the_enqueue(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue(&mut client, &store, message()).await;
    let rows = run(&mut client, &format!("SELECT created_at FROM {}", db.table)).await;
    let created_at: DateTime<Utc> = rows[0].get(0).unwrap();
    let age = (Utc::now() - created_at).num_milliseconds();
    assert!(age.abs() < 5_000, "created {age} ms ago");
}

async fn the_schema_is_used(database: Database) {
    let (db, mut client, store) = setup(database).await;
    // Both databases and every run of this test share the schema.
    run(
        &mut client,
        "IF SCHEMA_ID(N'sales') IS NULL EXEC(N'CREATE SCHEMA sales')",
    )
    .await;
    let ddl = create_migration_sql(&db.table, "sales").unwrap();
    run(&mut client, &ddl).await;

    let store = store.schema("sales").unwrap();
    enqueue(&mut client, &store, message()).await;
    assert_eq!(count(&mut client, &format!("sales.{}", db.table)).await, 1);
    assert_eq!(count(&mut client, &db.table).await, 0);
    assert!(store.schema("sales]").is_err());
}

// --- conformance kit -------------------------------------------------------

macro_rules! conformance_tests {
    ($($name:ident),+ $(,)?) => {$(
        async fn $name(database: Database) {
            conformance::$name(&MsFixture::start(database).await).await;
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

// --- SQL Server specifics --------------------------------------------------

fn event(aggregate_id: &str, n: i64) -> OutboxMessage {
    OutboxMessage::new("orders", "order", aggregate_id, json!({ "n": n }))
}

async fn enqueue_all(client: &mut Client, store: &MssqlStore, messages: Vec<OutboxMessage>) {
    client.begin_transaction().await.unwrap();
    for m in messages {
        store.enqueue(client, m).await.unwrap();
    }
    client.commit_transaction().await.unwrap();
}

/// `(status, attempts, claimed_at IS NULL)` of the one row of an aggregate.
async fn row_state(client: &mut Client, table: &str, aggregate_id: &str) -> (u8, i32, bool) {
    let sql = format!(
        "SELECT status, attempts, claimed_at FROM {table} WHERE aggregate_id = '{aggregate_id}'"
    );
    let rows = run(client, &sql).await;
    assert_eq!(rows.len(), 1);
    let claimed_at: Option<DateTime<Utc>> = rows[0].get("claimed_at");
    (
        rows[0].get("status").unwrap(),
        rows[0].get("attempts").unwrap(),
        claimed_at.is_none(),
    )
}

/// Inserts a row the way a foreign writer could: payload and headers as SQL expressions.
async fn insert_raw(
    client: &mut Client,
    table: &str,
    aggregate: &str,
    payload: &str,
    headers: &str,
) {
    let sql = format!(
        "INSERT INTO {table} (message_id, aggregate_type, aggregate_id, topic, payload, headers)
         VALUES (CONVERT(NVARCHAR(36), NEWID()), 'order', '{aggregate}', 'orders', {payload}, {headers})"
    );
    run(client, &sql).await;
}

/// A service may keep its transaction open for a while after it wrote an event. Only later events
/// of the same aggregate have to wait for it.
async fn an_open_business_transaction_blocks_no_relay(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let mut open = db.client().await;
    open.begin_transaction().await.unwrap();
    store.enqueue(&mut open, event("A", 1)).await.unwrap();
    let events = vec![event("A", 2), event("B", 1), event("C", 1)];
    enqueue_all(&mut client, &store, events).await;

    let relay = async {
        let claimed = store.claim_batch(50).await.unwrap();
        let aggregates: Vec<_> = claimed.iter().map(|r| r.aggregate_id.as_str()).collect();
        assert_eq!(aggregates, ["B", "C"]);
        store.mark_failed(claimed[0].id, Utc::now()).await.unwrap();
        store.requeue(claimed[1].id, Utc::now()).await.unwrap();
        store
            .mark_done(&[claimed[0].id, claimed[1].id])
            .await
            .unwrap();
    };
    let done = tokio::time::timeout(Duration::from_secs(2), relay).await;
    done.expect("no wait for the open transaction");

    open.commit_transaction().await.unwrap();
    let claimed = store.claim_batch(50).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].payload, json!({ "n": 1 }));
}

/// An UPDATE takes the row's index entry out for a moment and puts it back. A read without locks
/// does not see the row then, and the claim would take the next event of the aggregate.
async fn a_record_never_passes_the_one_being_updated(database: Database) {
    let (db, mut client, store) = setup(database).await;
    // Rows 1 to 50 are each the first of an aggregate, 51 to 100 the second.
    let events = (0..100).map(|i| event(&format!("o-{}", i % 50), i / 50));
    enqueue_all(&mut client, &store, events.collect()).await;
    // Two states in which a row is unfinished and not due.
    let flip = format!(
        "UPDATE {t} SET status = 3, claimed_at = NULL, next_retry_at = DATEADD(HOUR, 1, SYSUTCDATETIME()) WHERE id <= 50;
         UPDATE {t} SET status = 1, claimed_at = SYSUTCDATETIME(), next_retry_at = NULL WHERE id <= 50;",
        t = db.table
    );
    run(&mut client, &flip).await;
    let flips = format!(
        "SET NOCOUNT ON; DECLARE @end DATETIME2 = DATEADD(SECOND, 1, SYSUTCDATETIME());
         WHILE SYSUTCDATETIME() < @end BEGIN {flip} END"
    );

    // Without the locked check in the claim, one of the first 20 claims takes a wrong row.
    const CLAIMS: usize = 60;
    let deadline = Instant::now() + Duration::from_secs(60);
    let claims = AtomicUsize::new(0);
    let unfinished = || claims.load(Ordering::Relaxed) < CLAIMS && Instant::now() < deadline;
    let relay = async || {
        while unfinished() {
            let claimed = store.claim_batch(100).await.unwrap();
            let before = claims.fetch_add(1, Ordering::Relaxed);
            let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
            assert!(ids.is_empty(), "claimed {ids:?} after {before} claims");
        }
    };
    tokio::join!(relay(), relay(), relay(), relay(), async {
        while unfinished() {
            run(&mut client, &flips).await;
        }
    });
    assert!(claims.into_inner() >= CLAIMS, "out of time");
}

async fn one_row_per_aggregate_while_writers_commit(database: Database) {
    const WRITERS: usize = 6;
    const RELAYS: usize = 4;
    let (db, _, store) = setup(database).await;
    let end = Instant::now() + Duration::from_secs(5);
    let in_flight = Mutex::new(HashSet::new());
    let (violations, published) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (db, store) = (&db, &store);

    let writer = |w: usize| async move {
        let mut client = db.client().await;
        // Half of them write one event per transaction, the others three.
        let per_transaction = [1, 3][w % 2];
        let mut n = 0;
        while Instant::now() < end {
            // 9 in a row for an aggregate, 20 aggregates in turn.
            let events =
                (n..n + per_transaction).map(|n| event(&format!("w{w}-{}", (n / 9) % 20), n));
            enqueue_all(&mut client, store, events.collect()).await;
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

    let mut tasks: Vec<_> = (0..WRITERS).map(|w| writer(w).boxed()).collect();
    tasks.extend((0..RELAYS).map(|_| relay().boxed()));
    join_all(tasks).await;

    let (violations, published) = (violations.into_inner(), published.into_inner());
    assert_eq!(violations, 0, "of {published} published rows");
    assert!(published > 100, "only {published} rows: no real contention");
}

async fn fifty_concurrent_claims_on_one_aggregate_return_one_row(database: Database) {
    let (_db, mut client, store) = setup(database).await;
    // Repeated on fresh aggregates: one round alone rarely overlaps the claims.
    for round in 0..20 {
        let agg = format!("o-{round}");
        let events = (0..5).map(|n| event(&agg, n)).collect();
        enqueue_all(&mut client, &store, events).await;
        let batches = join_all((0..50).map(|_| store.claim_batch(10))).await;
        let got: Vec<_> = batches.into_iter().flat_map(|b| b.unwrap()).collect();
        assert_eq!(got.len(), 1, "round {round}");
        assert_eq!(got[0].payload, json!({ "n": 0 }));
    }
}

async fn rows_locked_by_someone_else_are_passed_over(database: Database) {
    let (db, mut client, store) = setup(database).await;
    // A claim timeout longer than SQL Server can count means never.
    let store = store.claim_timeout(Duration::MAX);
    let events = (0..30).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&mut client, &store, events).await;
    // An update lock does not keep readers away, so the claim finds these rows and cannot take them.
    let lock = format!(
        "BEGIN TRAN; SELECT id FROM {} WITH (UPDLOCK, ROWLOCK) WHERE id <= 20",
        db.table
    );
    assert_eq!(run(&mut client, &lock).await.len(), 20);

    let claimed = store.claim_batch(10).await.unwrap();
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    assert_eq!(ids, (21..=30).collect::<Vec<_>>());
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    run(&mut client, "ROLLBACK").await;
    assert_eq!(store.claim_batch(30).await.unwrap().len(), 20);
}

/// SQL Server ends a deadlock by rolling one side back. If that is `mark_done`, records that are
/// already in Kafka would stay `processing` and go out a second time.
async fn a_deadlock_is_retried(database: Database) {
    let (db, mut other, store) = setup(database).await;
    enqueue_all(&mut other, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    let claimed = store.claim_batch(10).await.unwrap();
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    let touch = |id: i64| format!("UPDATE {} SET trace_id = 'x' WHERE id = {id}", db.table);

    // The server rolls back the side with the lower priority.
    run(&mut other, "SET DEADLOCK_PRIORITY HIGH; BEGIN TRAN").await;
    run(&mut other, &touch(ids[1])).await;
    let (done, ()) = tokio::join!(store.mark_done(&ids), async {
        // By now `mark_done` holds the first row and waits for the second.
        tokio::time::sleep(Duration::from_millis(500)).await;
        run(&mut other, &touch(ids[0])).await;
        run(&mut other, "COMMIT").await;
    });
    done.unwrap();
    for aggregate in ["o-1", "o-2"] {
        assert_eq!(row_state(&mut other, &db.table, aggregate).await.0, 2);
    }
}

/// From about 2,500 rows on SQL Server locks the whole table for a claim, and callers that enqueue
/// have to wait.
async fn a_large_claim_is_capped(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let burst = format!(
        "INSERT INTO {} (message_id, aggregate_type, aggregate_id, topic, payload)
         SELECT TOP (1500) CONVERT(NVARCHAR(36), NEWID()), 'order',
                CONCAT('o-', ROW_NUMBER() OVER (ORDER BY (SELECT 1))), 'orders', '{{}}'
         FROM sys.all_columns",
        db.table
    );
    run(&mut client, &burst).await;
    let table_locks = format!(
        "SELECT SUM(index_lock_promotion_count)
         FROM sys.dm_db_index_operational_stats(DB_ID(), OBJECT_ID('{}'), NULL, NULL)",
        db.table
    );
    let before: Option<i64> = run(&mut client, &table_locks).await[0].get(0);
    assert_eq!(store.claim_batch(5_000).await.unwrap().len(), 1_000);
    assert_eq!(store.claim_batch(5_000).await.unwrap().len(), 500);
    let after: Option<i64> = run(&mut client, &table_locks).await[0].get(0);
    assert_eq!(after, before);
}

/// A claim looks again when it gets none of the rows it found. Those can be free by then.
async fn a_second_look_does_not_exceed_the_limit(database: Database) {
    let (db, mut first, store) = setup(database).await;
    let events = [("o-1", 1), ("o-2", 1), ("o-1", 2), ("o-2", 2)];
    let events = events.map(|(aggregate, n)| event(aggregate, n));
    enqueue_all(&mut first, &store, events.into()).await;
    assert_eq!(store.claim_batch(10).await.unwrap().len(), 2);
    let done = |id: i64| format!("UPDATE {} SET status = 2 WHERE id = {id}", db.table);
    let (mut second, mut third) = (db.client().await, db.client().await);
    run(&mut first, &format!("BEGIN TRAN; {}", done(1))).await;
    run(&mut second, &format!("BEGIN TRAN; {}", done(2))).await;

    let finish_row_1 = done(1);
    let pause = || tokio::time::sleep(Duration::from_millis(400));
    let (claimed, ()) = tokio::join!(store.claim_batch(1), async {
        // The claim has found row 3 and waits for row 1, which stays unfinished at first.
        pause().await;
        tokio::join!(run(&mut third, &finish_row_1), async {
            pause().await;
            run(&mut first, "ROLLBACK").await;
        });
        // Row 3 is free now. The claim has found row 4 and waits for row 2.
        pause().await;
        run(&mut second, "COMMIT").await;
    });
    let ids: Vec<i64> = claimed.unwrap().iter().map(|r| r.id).collect();
    assert_eq!(ids, [4]);
}

async fn a_reclaimed_row_counts_an_attempt(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let mut claimed_ago = async |seconds: i32| {
        let sql = format!(
            "UPDATE {} SET status = 1, claimed_at = DATEADD(SECOND, -{seconds}, SYSUTCDATETIME())",
            db.table
        );
        run(&mut client, &sql).await;
        store.claim_batch(10).await.unwrap()
    };
    assert!(claimed_ago(55).await.is_empty()); // the timeout is 60 seconds by default
    let claimed = claimed_ago(61).await;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].attempts, 1);
}

/// The milliseconds of 60 days do not fit the INT that DATEADD takes.
async fn a_retry_far_ahead_is_kept(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    let at = Utc::now() + TimeDelta::days(60);
    store.mark_failed(id, at).await.unwrap();
    let sql = format!("SELECT next_retry_at FROM {}", db.table);
    let stored: DateTime<Utc> = run(&mut client, &sql).await[0].get(0).unwrap();
    let off = (stored - at).num_milliseconds();
    assert!(off.abs() < 5_000, "{off} ms off");
}

async fn a_future_retry_time_is_not_claimable(database: Database) {
    let (_db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    let claimed = store.claim_batch(10).await.unwrap();

    let later = Utc::now() + TimeDelta::hours(1);
    store.requeue(claimed[0].id, later).await.unwrap();
    store.mark_failed(claimed[1].id, later).await.unwrap();
    assert!(store.claim_batch(10).await.unwrap().is_empty());
}

async fn requeue_clears_the_claim_and_keeps_attempts(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    let state = row_state(&mut client, &db.table, "o-1").await;
    assert_eq!(state, (1, 0, false));

    store.requeue(id, Utc::now()).await.unwrap();
    let state = row_state(&mut client, &db.table, "o-1").await;
    assert_eq!(state, (3, 0, true));
    assert_eq!(store.claim_batch(10).await.unwrap().len(), 1);
}

async fn late_failure_cannot_resurrect_a_done_row(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let id = store.claim_batch(10).await.unwrap()[0].id;
    store.mark_done(&[id]).await.unwrap();

    let soon = Utc::now() + TimeDelta::seconds(1);
    store.mark_failed(id, soon).await.unwrap();
    store.mark_dead(id).await.unwrap();
    store.requeue(id, soon).await.unwrap();

    let (status, attempts, _) = row_state(&mut client, &db.table, "o-1").await;
    assert_eq!((status, attempts), (2, 0));
}

async fn payload_values_round_trip(database: Database) {
    let (_db, mut client, store) = setup(database).await;
    let mut numbers = event("numbers", 0);
    numbers.payload =
        serde_json::from_str(r#"[1e20, 18446744073709551615, 0.1, "🎉", null]"#).unwrap();
    let mut large = event("large", 0);
    large.payload = json!({ "text": "ş🎉".repeat(200_000) });
    let expected = [numbers.payload.clone(), large.payload.clone()];
    enqueue_all(&mut client, &store, vec![numbers, large]).await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed[0].payload, expected[0]);
    assert!(claimed[1].payload == expected[1], "the large payload");
}

async fn claimed_records_come_back_in_id_order(database: Database) {
    let (_db, mut client, store) = setup(database).await;
    let aggregates: Vec<String> = (0..10).map(|i| format!("o-{i}")).collect();
    let events = aggregates.iter().map(|a| event(a, 1)).collect();
    enqueue_all(&mut client, &store, events).await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert!(claimed.windows(2).all(|w| w[0].id < w[1].id));
    let order: Vec<_> = claimed.iter().map(|r| r.aggregate_id.clone()).collect();
    assert_eq!(order, aggregates);
    assert!(claimed.iter().all(|r| r.status == OutboxStatus::Processing));
}

async fn non_string_header_values_become_json_text(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let headers = r#"'{"retry": 3, "flag": true, "x": "y"}'"#;
    insert_raw(&mut client, &db.table, "o-1", "'{}'", headers).await;

    let claimed = store.claim_batch(10).await.unwrap();
    let expected = BTreeMap::from([
        ("flag".to_string(), "true".to_string()),
        ("retry".to_string(), "3".to_string()),
        ("x".to_string(), "y".to_string()),
    ]);
    assert_eq!(claimed[0].headers, expected);
}

async fn sql_null_headers_read_as_empty(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let alter = format!(
        "ALTER TABLE {} ALTER COLUMN headers NVARCHAR(MAX) NULL",
        db.table
    );
    run(&mut client, &alter).await;
    insert_raw(&mut client, &db.table, "o-1", "'{}'", "NULL").await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].headers.is_empty());
}

async fn an_undecodable_row_only_kills_itself(database: Database) {
    let (db, mut client, store) = setup(database).await;
    insert_raw(&mut client, &db.table, "bad", "'{}'", "'[1]'").await;
    // What `JSON.stringify` makes of half an emoji.
    insert_raw(
        &mut client,
        &db.table,
        "half",
        r#"'{"v":"\ud83d"}'"#,
        "'{}'",
    )
    .await;
    insert_raw(&mut client, &db.table, "ok", "'{}'", "'{}'").await;

    let claimed = store.claim_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].aggregate_id, "ok");
    for dead in ["bad", "half"] {
        let (status, attempts, _) = row_state(&mut client, &db.table, dead).await;
        assert_eq!((status, attempts), (4, 1));
    }
    let state = row_state(&mut client, &db.table, "ok").await;
    assert_eq!(state, (1, 0, false));
}

async fn schema_mismatch_is_an_error_and_changes_no_row(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let alter = format!("ALTER TABLE {} DROP COLUMN trace_id", db.table);
    run(&mut client, &alter).await;

    let error = store.claim_batch(10).await.unwrap_err().to_string();
    assert!(error.contains("trace_id"), "{error}");
    let state = row_state(&mut client, &db.table, "o-1").await;
    assert_eq!(state, (0, 0, true));
}

async fn empty_inputs_are_no_ops(database: Database) {
    let (_db, _, store) = setup(database).await;
    assert!(store.claim_batch(0).await.unwrap().is_empty());
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    store.mark_done(&[]).await.unwrap();

    let now = Utc::now();
    store.mark_done(&[999_999]).await.unwrap();
    store.mark_failed(999_999, now).await.unwrap();
    store.mark_dead(999_999).await.unwrap();
    store.requeue(999_999, now).await.unwrap();
}

async fn purge_stops_at_max_rows_and_ignores_a_zero_batch(database: Database) {
    let (_db, mut client, store) = setup(database).await;
    let events = (0..5).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&mut client, &store, events).await;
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

/// The milliseconds of 90 days do not fit the INT that DATEADD takes.
async fn purge_reaches_back_ninety_days(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("old", 1), event("new", 1)]).await;
    let finish = format!(
        "UPDATE {} SET status = 2, processed_at = DATEADD(DAY,
           CASE aggregate_id WHEN 'old' THEN -91 ELSE -89 END, SYSUTCDATETIME())",
        db.table
    );
    run(&mut client, &finish).await;

    let ninety_days = Duration::from_secs(90 * 24 * 3600);
    assert_eq!(store.purge_done(ninety_days, 100, None).await.unwrap(), 1);
    let state = row_state(&mut client, &db.table, "new").await;
    assert_eq!(state.0, 2);
}

async fn purge_waits_for_nobody(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let events = (0..10).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&mut client, &store, events).await;
    run(
        &mut client,
        &format!(
            "UPDATE {} SET status = 2, processed_at = '2020-01-01'",
            db.table
        ),
    )
    .await;
    // One transaction has written an event and, like a second purge, is deleting old rows.
    client.begin_transaction().await.unwrap();
    store.enqueue(&mut client, event("open", 1)).await.unwrap();
    run(
        &mut client,
        &format!("DELETE FROM {} WHERE id <= 3", db.table),
    )
    .await;

    let purge = store.purge_done(Duration::ZERO, 100, None);
    let purged = tokio::time::timeout(Duration::from_secs(2), purge).await;
    assert_eq!(purged.expect("no wait").unwrap(), 7);
    client.commit_transaction().await.unwrap();
    assert_eq!(count(&mut client, &db.table).await, 1);
}

/// A server restart or an idle limit closes connections between two calls. If `mark_done` failed
/// for that, records that are already in Kafka would go out a second time.
async fn a_connection_closed_by_the_server_is_replaced(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    // Two calls at once leave two idle connections.
    let (a, b) = tokio::join!(store.claim_batch(1), store.claim_batch(1));
    let mut claimed = [a.unwrap(), b.unwrap()].concat();
    claimed.extend(store.claim_batch(10).await.unwrap());
    let ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();
    assert_eq!(ids.len(), 2);

    // The table's name is the application name of the store's connections.
    let sessions = format!(
        "SELECT session_id FROM sys.dm_exec_sessions WHERE program_name = '{}'",
        db.table
    );
    let open = run(&mut client, &sessions).await;
    assert_eq!(open.len(), 2);
    for row in &open {
        let session: i16 = row.get(0).unwrap();
        run(&mut client, &format!("KILL {session}")).await;
    }
    store.mark_done(&ids).await.unwrap();
    for aggregate in ["o-1", "o-2"] {
        assert_eq!(row_state(&mut client, &db.table, aggregate).await.0, 2);
    }
}

/// `tokio::select!` and timeouts drop a call in the middle. Its connection may then have half an
/// answer on the way, or an open transaction, and must not serve the next call.
async fn a_dropped_call_leaves_nothing_behind(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let events = (0..50).map(|i| event(&format!("o-{i}"), 1)).collect();
    enqueue_all(&mut client, &store, events).await;
    let mut dropped = 0;
    for i in 0..50 {
        let limit = Duration::from_millis(i % 10);
        let call = tokio::time::timeout(limit, store.claim_batch(1)).await;
        dropped += usize::from(call.is_err());
    }
    assert!(dropped >= 10, "only {dropped} calls were dropped");

    let open = format!(
        "SELECT session_id FROM sys.dm_exec_sessions
         WHERE program_name = '{}' AND open_transaction_count > 0",
        db.table
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    // The server needs a moment to notice that a client is gone.
    while !run(&mut client, &open).await.is_empty() {
        assert!(Instant::now() < deadline, "a transaction stayed open");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let next = async {
        enqueue_all(&mut client, &store, vec![event("new", 1)]).await;
        store.claim_batch(100).await.unwrap()
    };
    let claimed = tokio::time::timeout(Duration::from_secs(2), next).await;
    let claimed = claimed.expect("no wait for the dropped calls");
    assert_eq!(claimed.last().unwrap().aggregate_id, "new");
}

/// The statement in the README must do here what it does on Postgres.
async fn the_readme_statement_puts_dead_rows_back(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1), event("o-2", 1)]).await;
    let claimed = store.claim_batch(10).await.unwrap();
    store.mark_dead(claimed[0].id).await.unwrap();
    store.mark_done(&[claimed[1].id]).await.unwrap();

    let readme = include_str!("../README.md");
    let (_, rest) = readme.split_once("```sql\n").expect("an SQL block");
    let (sql, _) = rest.split_once("```").expect("its end");
    run(&mut client, &sql.replace("orders_outbox", &db.table)).await;

    let revived = store.claim_batch(10).await.unwrap();
    let revived: Vec<_> = revived.iter().map(|r| (r.id, r.attempts)).collect();
    assert_eq!(revived, [(claimed[0].id, 0)]);
}

/// SQL Server stores half of a surrogate pair, which `"Ali 😀".slice(0, 5)` leaves in JavaScript
/// and `LEFT()` in SQL.
async fn half_an_emoji_holds_nothing_up(database: Database) {
    let (db, mut client, store) = setup(database).await;
    let insert = format!(
        "INSERT INTO {} (message_id, aggregate_type, aggregate_id, topic, [key], payload)
         VALUES (N'm-1', N'order', N'o-1', N'orders', N'Ali ' + NCHAR(0xD83D), N'{{\"n\":1}}'),
                (N'm-2', N'order', N'o-2', N'orders', NULL, N'{{\"v\":\"' + NCHAR(0xD83D) + N'\"}}'),
                (N'm-3', N'order', N'o-3', N'orders', NULL, N'{{\"n\":3}}')",
        db.table
    );
    run(&mut client, &insert).await;

    let claimed = store.claim_batch(10).await.unwrap();
    let claimed: Vec<_> = claimed
        .iter()
        .map(|r| (r.key.as_deref(), &r.payload))
        .collect();
    assert_eq!(
        claimed,
        [
            (Some("Ali \u{FFFD}"), &json!({ "n": 1 })),
            (None, &json!({ "v": "\u{FFFD}" })),
            (None, &json!({ "n": 3 })),
        ]
    );
}

/// No store writes such a row, but the TypeScript store honors one that you wrote.
async fn a_pending_row_waits_for_its_retry_time(database: Database) {
    let (db, mut client, store) = setup(database).await;
    enqueue_all(&mut client, &store, vec![event("o-1", 1)]).await;
    let retry_in = |hours: i32| {
        format!(
            "UPDATE {} SET next_retry_at = DATEADD(HOUR, {hours}, SYSUTCDATETIME())",
            db.table
        )
    };
    run(&mut client, &retry_in(1)).await;
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    run(&mut client, &retry_in(-1)).await;
    assert_eq!(store.claim_batch(10).await.unwrap().len(), 1);
}
