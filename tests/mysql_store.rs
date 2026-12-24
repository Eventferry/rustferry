#![cfg(feature = "mysql")]

#[path = "common/mysql.rs"]
mod my;

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use eventferry::OutboxMessage;
use eventferry::mysql::{MysqlStore, create_migration_sql, create_retention_index_sql};
use my::{Engine, TestDb};
use serde_json::json;
use sqlx::Row;

/// Runs each test on both engines, as `mysql8::<name>` and `mariadb::<name>`.
macro_rules! both_engines {
    ($($name:ident),+ $(,)?) => {
        mod mysql8 {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$name(super::Engine::Mysql8).await;
            })+
        }
        mod mariadb {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$name(super::Engine::Mariadb).await;
            })+
        }
    };
}

both_engines!(
    migration_is_idempotent,
    enqueue_commits_and_rolls_back_with_the_transaction,
    enqueue_returns_the_supplied_or_generated_message_id,
    trace_injector_adds_headers_without_replacing_the_callers,
    created_at_is_the_moment_of_the_enqueue,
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
