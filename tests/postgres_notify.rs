#![cfg(feature = "postgres")]

#[allow(dead_code, reason = "the fakes are shared with the relay tests")]
mod common;
#[path = "common/postgres.rs"]
mod pg;

use std::sync::Arc;
use std::time::Duration;

use common::ScriptedPublisher;
use eventferry::postgres::{
    PostgresNotifyWaker, PostgresStore, create_migration_sql, create_notify_trigger_sql,
};
use eventferry::{OutboxMessage, Relay, WakeSource};
use serde_json::json;
use sqlx::{ConnectOptions, Connection};
use tokio::sync::{Notify, oneshot};

/// Table, trigger and connection url of one test; `channel` is private to the test.
async fn setup(channel: &str) -> (pg::TestDb, PostgresStore, String) {
    let db = pg::TestDb::start().await;
    for sql in [
        create_migration_sql(&db.table).unwrap(),
        create_notify_trigger_sql(&db.table, channel).unwrap(),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let store = PostgresStore::new(db.pool.clone())
        .table(&db.table)
        .unwrap();
    let url = db.pool.connect_options().to_url_lossy().to_string();
    (db, store, url)
}

/// With a 60 s poll interval only the NOTIFY can get a row out within two seconds.
async fn commit_wakes_the_relay_on(channel: &str) {
    let (db, store, url) = setup(channel).await;
    let waker = PostgresNotifyWaker::connect(&url, channel).await.unwrap();
    let publisher = ScriptedPublisher::new(vec![]);
    let relay = Relay::new(store.clone(), publisher.clone())
        .poll_interval(Duration::from_secs(60))
        .wake_source(waker);
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(relay.run_until(async {
        let _ = stopped.await;
    }));
    // Let the first, empty claim finish so the relay is idle when the row commits.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut tx = db.pool.begin().await.unwrap();
    let message = OutboxMessage::new("orders", "order", "o-1", json!({ "n": 1 }));
    store.enqueue(&mut tx, message).await.unwrap();
    tx.commit().await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while publisher.sent.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the commit must wake the relay");

    let _ = stop.send(());
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn commit_wakes_the_relay() {
    commit_wakes_the_relay_on("orders_outbox_wake").await;
}

#[tokio::test]
async fn mixed_case_channel_matches_the_trigger() {
    commit_wakes_the_relay_on("Orders_Outbox_Mixed").await;
}

#[tokio::test]
async fn lost_connection_wakes_after_reconnect() {
    let channel = "orders_outbox_lost";
    let (db, _store, url) = setup(channel).await;
    let waker = PostgresNotifyWaker::connect(&url, channel).await.unwrap();
    let wake = Arc::new(Notify::new());
    let task = tokio::spawn(waker.run(wake.clone()));
    // Let the task start waiting; no NOTIFY is ever sent, so any wake comes from the reconnect.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Only the backend LISTENing on this test's channel: the container is shared.
    let terminated: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query ILIKE $1",
    )
    .bind(format!("LISTEN%{channel}%"))
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(terminated, [true]);

    tokio::time::timeout(Duration::from_secs(5), wake.notified())
        .await
        .expect("a reconnect must wake the relay");
    task.abort();
}

#[tokio::test]
async fn wakes_after_failed_reconnects() {
    let channel = "orders_outbox_failover";
    let db = pg::TestDb::start().await;
    // Its own database, so that refusing connections does not disturb the other tests.
    let name = format!("{}_failover", db.table);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&db.pool)
        .await
        .unwrap();
    let url = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database(&name)
        .to_url_lossy()
        .to_string();
    let waker = PostgresNotifyWaker::connect(&url, channel).await.unwrap();
    let wake = Arc::new(Notify::new());
    let task = tokio::spawn(waker.run(wake.clone()));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let allow = |allowed: bool| {
        let sql = format!("ALTER DATABASE {name} ALLOW_CONNECTIONS {allowed}");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&db.pool)
    };
    allow(false).await.unwrap();
    let terminated: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1",
    )
    .bind(&name)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(terminated, [true]);

    // The reconnect attempts fail meanwhile; nothing may wake the relay yet.
    let early = tokio::time::timeout(Duration::from_millis(2500), wake.notified()).await;
    assert!(
        early.is_err(),
        "no wake while the database refuses connections"
    );

    allow(true).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), wake.notified())
        .await
        .expect("the reconnect must wake the relay");

    // Exactly one wake so far; the next one must come from the NOTIFY.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), wake.notified())
            .await
            .is_err(),
        "the reconnect wakes once"
    );
    // The new listener hears a real NOTIFY.
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(channel)
        .execute(&mut conn)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), wake.notified())
        .await
        .expect("the rebuilt listener must not be deaf");

    task.abort();
    let _ = task.await;
    let _ = conn.close().await;
    let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&db.pool)
    .await;
}

#[tokio::test]
async fn connect_failure_is_returned() {
    // A port that was just free and has no listener.
    let port = {
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        socket.local_addr().unwrap().port()
    };
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    // The pool behind `PgListener` alone would retry for 30 s before it reported anything.
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        PostgresNotifyWaker::connect(&url, "orders_outbox"),
    )
    .await
    .expect("a refused connection must be reported at once");
    assert!(result.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_server_that_never_answers_is_given_up_on() {
    // Accepts the connection (the kernel does) and never says a word.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    // The paused clock advances by itself while everything waits, so this costs no real time.
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        PostgresNotifyWaker::connect(&url, "orders_outbox"),
    )
    .await
    .expect("connect must give up by itself");
    let Err(error) = result else {
        panic!("a silent server cannot be connected to");
    };
    assert!(
        error.to_string().contains("did not answer in time"),
        "{error}"
    );
}

#[tokio::test]
async fn invalid_channel_is_rejected_before_connecting() {
    let Err(error) = PostgresNotifyWaker::connect("postgres://127.0.0.1:1/postgres", "a'b").await
    else {
        panic!("the channel must be rejected");
    };
    assert!(error.to_string().contains("invalid identifier"));
}
