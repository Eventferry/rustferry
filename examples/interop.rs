//! Command line behind the cross-tests in `interop/`, which run it next to the npm packages.
//!
//! ```text
//! interop ddl <table> [migration|notify|retention]   # prints the SQL, no trailing newline (notify: Postgres only)
//! interop enqueue <table>                            # stdin: one message as JSON per line
//! interop claim <table>                              # claims all due rows, prints their ids as a JSON array
//! interop relay <table> <dlq-topic>                  # drains the table, then prints the ids it published
//! ```
//!
//! `relay` also ends, after finishing its batch, on SIGINT. Its last stdout line is
//! `{"published":[<record ids>]}`; what the relay logs goes to stderr.
//!
//! Connection settings come from `DATABASE_URL` and `KAFKA_BROKERS`. The scheme of the first
//! (`postgres` or `mysql`) selects the store; for SQL Server it is a connection string that begins
//! with `Server=`, and `<table>` may be `<schema>.<table>`. A message line uses the field names of the TypeScript
//! `OutboxMessageInput`: `topic`, `aggregateType`, `aggregateId`, `payload` and optionally `key`,
//! `headers`, `messageId`, `traceId`.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::mssql::{self, MssqlStore};
use eventferry::mysql::{self, MysqlStore};
use eventferry::postgres::{self, PostgresStore};
use eventferry::{BoxError, OutboxMessage, OutboxRecord, OutboxStore, Relay, RelayHooks};
use serde::Deserialize;
use sqlx::{MySqlPool, PgPool};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const USAGE: &str = "usage: interop ddl <table> [migration|notify|retention] | enqueue <table> | claim <table> | relay <table> <dlq-topic>";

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

/// Remembers what the relay published, so the tests can tell which relay did which row.
struct Report(Arc<Mutex<Vec<i64>>>);

impl RelayHooks for Report {
    fn on_published(&self, record: &OutboxRecord) {
        self.0.lock().unwrap().push(record.id);
    }
}

/// Runs `$body` with a pool and a store for the database of `$url`. A macro, because the two
/// databases have different types. `table` checks the name before the body can use it in a query.
macro_rules! with_store {
    ($url:expr, $table:expr, |$pool:ident, $store:ident| $body:block) => {
        if $url.starts_with("mysql://") {
            let $pool = MySqlPool::connect(&$url).await?;
            let $store = MysqlStore::new($pool.clone()).table($table)?;
            $body
        } else {
            let $pool = PgPool::connect(&$url).await?;
            let $store = PostgresStore::new($pool.clone()).table($table)?;
            $body
        }
    };
}

fn env(name: &str) -> Result<String, BoxError> {
    std::env::var(name).map_err(|_| format!("{name} is not set").into())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let url = env("DATABASE_URL")?;
    let is_mysql = url.starts_with("mysql://");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if url.starts_with("Server=") {
        return sql_server(&url, &args).await;
    }
    match args[..] {
        ["ddl", table] | ["ddl", table, "migration"] if is_mysql => {
            print!("{}", mysql::create_migration_sql(table)?);
        }
        ["ddl", table, "retention"] if is_mysql => {
            print!("{}", mysql::create_retention_index_sql(table)?);
        }
        ["ddl", table] | ["ddl", table, "migration"] => {
            print!("{}", postgres::create_migration_sql(table)?);
        }
        ["ddl", table, "retention"] => {
            print!("{}", postgres::create_retention_index_sql(table)?);
        }
        ["ddl", table, "notify"] if !is_mysql => {
            print!(
                "{}",
                postgres::create_notify_trigger_sql(table, NOTIFY_CHANNEL)?
            );
        }
        // One transaction for all lines, as a business transaction would write them.
        ["enqueue", table] => with_store!(url, table, |pool, store| {
            let mut tx = pool.begin().await?;
            for message in messages()? {
                store.enqueue(&mut tx, message).await?;
            }
            tx.commit().await?;
        }),
        ["claim", table] => with_store!(url, table, |_pool, store| {
            let claimed = store.claim_batch(1_000).await?;
            let ids: Vec<i64> = claimed.iter().map(|record| record.id).collect();
            println!("{}", serde_json::json!(ids));
        }),
        ["relay", table, dlq_topic] => with_store!(url, table, |pool, store| {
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
            relay(store, dlq_topic, drained).await?;
        }),
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

type SqlServerClient = tiberius::Client<Compat<tokio::net::TcpStream>>;

/// The same commands for SQL Server, whose driver has neither pools nor transaction types.
async fn sql_server(url: &str, args: &[&str]) -> Result<(), BoxError> {
    let config = tiberius::Config::from_ado_string(url)?;
    let connect = async || -> Result<SqlServerClient, BoxError> {
        let tcp = tokio::net::TcpStream::connect(config.get_addr()).await?;
        tcp.set_nodelay(true)?;
        Ok(SqlServerClient::connect(config.clone(), tcp.compat_write()).await?)
    };
    let (&command, &name) = args.first().zip(args.get(1)).ok_or(USAGE)?;
    let (schema, table) = name.split_once('.').unwrap_or(("dbo", name));
    let store = MssqlStore::new(config.clone())
        .schema(schema)?
        .table(table)?;
    match (command, &args[2..]) {
        ("ddl", [] | ["migration"]) => {
            print!("{}", mssql::create_migration_sql(table, schema)?);
        }
        ("ddl", ["retention"]) => {
            print!("{}", mssql::create_retention_index_sql(table, schema)?);
        }
        ("enqueue", []) => {
            let mut client = connect().await?;
            client.begin_transaction().await?;
            for message in messages()? {
                store.enqueue(&mut client, message).await?;
            }
            client.commit_transaction().await?;
        }
        ("claim", []) => {
            let claimed = store.claim_batch(1_000).await?;
            let ids: Vec<i64> = claimed.iter().map(|record| record.id).collect();
            println!("{}", serde_json::json!(ids));
        }
        ("relay", [dlq_topic]) => {
            let unfinished =
                format!("SELECT COUNT(*) FROM [{schema}].[{table}] WHERE status IN (0, 1, 3)");
            let mut client = connect().await?;
            let drained = async move {
                loop {
                    let answer = client.simple_query(unfinished.as_str()).await;
                    let row = answer.expect("count unfinished rows").into_row().await;
                    let open: Option<i32> = row.expect("the answer").and_then(|row| row.get(0));
                    if open == Some(0) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            relay(store, dlq_topic, drained).await?;
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

fn messages() -> Result<Vec<OutboxMessage>, BoxError> {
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
    Ok(messages)
}

/// Runs a relay until `drained` completes.
async fn relay(
    store: impl OutboxStore,
    dlq_topic: &str,
    drained: impl Future<Output = ()> + Send + 'static,
) -> Result<(), BoxError> {
    let brokers = env("KAFKA_BROKERS")?;
    let brokers = brokers
        .split(',')
        .map(|b| b.rsplit("://").next().unwrap_or(b).trim().to_owned());
    let publisher = KafkaPublisher::new(KafkaConfig::new(brokers));

    let published = Arc::new(Mutex::new(Vec::new()));
    // Registered before the relay starts, so that an early SIGINT is not lost.
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let shutdown = async move {
        tokio::select! {
            () = drained => {}
            _ = sigint.recv() => {}
        }
    };
    Relay::new(store, publisher)
        .batch_size(10)
        .poll_interval(Duration::from_millis(100))
        .dlq_topic(dlq_topic)
        .hooks(Report(published.clone()))
        .run_until(shutdown)
        .await?;
    let ids = published.lock().unwrap().clone();
    println!("{}", serde_json::json!({ "published": ids }));
    Ok(())
}
