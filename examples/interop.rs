//! Command line behind the cross-tests in `interop/`, which run it next to the npm packages.
//!
//! ```text
//! interop ddl <table> [migration|notify|retention]   # prints the SQL, no trailing newline
//! interop enqueue <table>                            # stdin: one message as JSON per line
//! interop relay <table> <dlq-topic>                  # drains the table, then prints a count
//! ```
//!
//! Connection settings come from `PG_URL` and `KAFKA_BROKERS`. A message line uses the field names
//! of the TypeScript `OutboxMessageInput`: `topic`, `aggregateType`, `aggregateId`, `payload` and
//! optionally `key`, `headers`, `messageId`, `traceId`.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::{
    PostgresStore, create_migration_sql, create_notify_trigger_sql, create_retention_index_sql,
};
use eventferry::{BoxError, OutboxMessage, OutboxRecord, Relay, RelayHooks};
use serde::Deserialize;
use sqlx::postgres::PgPoolOptions;

/// Channel of the `notify` DDL; the tests compare it with the TypeScript function's output.
const NOTIFY_CHANNEL: &str = "orders_channel";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    topic: String,
    aggregate_type: String,
    aggregate_id: String,
    payload: serde_json::Value,
    key: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    message_id: Option<String>,
    trace_id: Option<String>,
}

impl From<Input> for OutboxMessage {
    fn from(i: Input) -> Self {
        let mut m = Self::new(i.topic, i.aggregate_type, i.aggregate_id, i.payload);
        m.key = i.key;
        m.headers = i.headers;
        m.message_id = i.message_id;
        m.trace_id = i.trace_id;
        m
    }
}

/// Counts what the relay published, so the tests can tell which relay did the work.
struct Count(Arc<AtomicUsize>);

impl RelayHooks for Count {
    fn on_published(&self, _: &OutboxRecord) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn env(name: &str) -> Result<String, BoxError> {
    std::env::var(name).map_err(|_| format!("{name} is not set").into())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["ddl", table] => print!("{}", create_migration_sql(table)?),
        ["ddl", table, "migration"] => print!("{}", create_migration_sql(table)?),
        ["ddl", table, "notify"] => print!("{}", create_notify_trigger_sql(table, NOTIFY_CHANNEL)?),
        ["ddl", table, "retention"] => print!("{}", create_retention_index_sql(table)?),
        ["enqueue", table] => enqueue(table).await?,
        ["relay", table, dlq_topic] => relay(table, dlq_topic).await?,
        _ => return Err("usage: interop ddl <table> [migration|notify|retention] | enqueue <table> | relay <table> <dlq-topic>".into()),
    }
    Ok(())
}

async fn enqueue(table: &str) -> Result<(), BoxError> {
    let mut stdin = String::new();
    std::io::stdin().read_to_string(&mut stdin)?;
    let messages = stdin
        .lines()
        .filter(|l| !l.trim().is_empty())
        .enumerate()
        .map(|(n, line)| {
            serde_json::from_str::<Input>(line)
                .map(OutboxMessage::from)
                .map_err(|e| format!("stdin line {}: {e}", n + 1))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&env("PG_URL")?)
        .await?;
    let store = PostgresStore::new(pool.clone()).table(table)?;
    // One transaction for all lines, as a business transaction would write them.
    let mut tx = pool.begin().await?;
    for message in messages {
        store.enqueue(&mut tx, message).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn relay(table: &str, dlq_topic: &str) -> Result<(), BoxError> {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&env("PG_URL")?)
        .await?;
    // `table` is validated here, before it is put into the query below.
    let store = PostgresStore::new(pool.clone()).table(table)?;
    let brokers = env("KAFKA_BROKERS")?;
    let brokers = brokers
        .split(',')
        .map(|b| b.rsplit("://").next().unwrap_or(b).trim().to_owned());
    let publisher = KafkaPublisher::new(KafkaConfig::new(brokers));

    let published = Arc::new(AtomicUsize::new(0));
    let unfinished = format!("SELECT count(*) FROM {table} WHERE status IN (0, 1, 3)");
    // Another relay may still hold rows as `processing`, so wait for those too.
    let drained = async move {
        loop {
            let open: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(unfinished.clone()))
                .fetch_one(&pool)
                .await
                .expect("count unfinished rows");
            if open == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    Relay::new(store, publisher)
        .batch_size(10)
        .poll_interval(Duration::from_millis(100))
        .dlq_topic(dlq_topic)
        .hooks(Count(published.clone()))
        .run_until(drained)
        .await?;
    println!("{{\"published\":{}}}", published.load(Ordering::Relaxed));
    Ok(())
}
