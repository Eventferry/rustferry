#![cfg(feature = "mssql")]

#[path = "common/mssql.rs"]
mod ms;

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use eventferry::OutboxMessage;
use eventferry::mssql::{MssqlStore, create_migration_sql, create_retention_index_sql};
use ms::{Client, Database, TestDb, run};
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
);

async fn setup(database: Database) -> (TestDb, Client, MssqlStore) {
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
