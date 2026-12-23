#![cfg(feature = "postgres")]

#[path = "common/postgres.rs"]
mod pg;

use std::collections::BTreeMap;

use eventferry::OutboxMessage;
use eventferry::postgres::{PostgresStore, create_migration_sql};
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
