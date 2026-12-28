<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/brand/rustferry-readme-dark.png">
    <img src="./assets/brand/rustferry-readme.png" width="800" alt="Rustferry logo beside a puffin carrying an event parcel">
  </picture>
</h1>

<p align="center">
  <b>Transactional outbox for Postgres, MySQL, MariaDB, SQL Server and Kafka.</b><br>
  Write your data and your events in one database transaction.<br>
  eventferry ferries the events to Kafka, at least once and in order per aggregate.
</p>

<p align="center">
  <a href="https://github.com/Eventferry/rustferry/actions/workflows/ci.yml"><img src="https://github.com/Eventferry/rustferry/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
  <a href="https://crates.io/crates/eventferry"><img src="https://img.shields.io/crates/v/eventferry.svg" alt="crates.io version"></a>
  <a href="https://docs.rs/eventferry"><img src="https://img.shields.io/docsrs/eventferry" alt="docs.rs"></a>
  <img src="https://img.shields.io/badge/rustc-1.94%2B-blue.svg" alt="MSRV 1.94">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT license"></a>
</p>

<p align="center">
  <a href="https://eventferry.github.io/eventferry/rust/">Guide</a> ·
  <a href="https://eventferry.github.io/eventferry/rust/getting-started">Quick start</a> ·
  <a href="https://eventferry.github.io/eventferry/rust/with-nodejs">Use with Node.js</a> ·
  <a href="https://docs.rs/eventferry">API docs</a>
</p>

## What is it?

A service often saves data and then sends a Kafka message. The two steps can disagree. If the process crashes between them, the event is lost. If the message goes out first and the transaction rolls back, you have announced something that never happened.

The [transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html) closes that gap. Your service writes the event into an outbox table in the same transaction as its data. A relay reads the table and publishes the rows to Kafka. An event exists if, and only if, its transaction committed.

This is the Rust version of [eventferry](https://github.com/Eventferry/eventferry). It uses the same table and sends the same Kafka messages as the TypeScript packages `@eventferry/*`. You can run both against one table.

What it does:

- Stores for Postgres, for MySQL and MariaDB, and for SQL Server: `enqueue` inside your transaction, claims that pass over rows another relay holds, any number of relays per table.
- Kafka publisher on librdkafka: idempotent by default, optional transactional producer.
- Retries with backoff, an error taxonomy, and a dead-letter topic.
- Postgres `LISTEN`/`NOTIFY` wake-ups, so the relay need not wait for its poll interval.
- Topics created at the start, a check that they exist, and a health check for Kafka.
- Purging of old `done` rows, and trace headers through a hook.

Planned: WAL and binlog streaming, Schema Registry and AWS MSK IAM.

Tested against Postgres 16, MySQL 8.0, MariaDB 10.11, SQL Server 2022, Apache Kafka 3.8 and Redpanda.

## Installation

```toml
[dependencies]
eventferry = { version = "0.2", features = ["postgres", "kafka"] }
sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "postgres", "tls-rustls"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
serde_json = "1"
```

eventferry takes a `sqlx::Transaction`, so your `sqlx` must be the same 0.9 release line. It enables no TLS feature of its own. Pick one for your database connection: `tls-rustls` or `tls-native-tls`. For MySQL or MariaDB, write `mysql` instead of `postgres` in both feature lists. SQL Server uses another driver, see [SQL Server](#sql-server).

eventferry turns on the features `preserve_order` and `float_roundtrip` of `serde_json`, and Cargo then applies them to your whole build: a `serde_json::Map` keeps the order in which its keys were inserted, instead of sorting them.

Cargo features, none on by default:

| Feature | What it is for |
| --- | --- |
| `postgres` | `PostgresStore`, `PostgresNotifyWaker` and the SQL for the table, the notify trigger and the retention index. |
| `mysql` | `MysqlStore` for MySQL and MariaDB, and the SQL for the table and the retention index. Since 0.2.0. |
| `mssql` | `MssqlStore` for SQL Server, and the SQL for the table and the retention index. Since 0.2.2. |
| `kafka` | `KafkaPublisher`, `KafkaAdmin` and `KafkaConfig`. librdkafka is compiled from source, so you need a C toolchain and the first build takes a while. |
| `kafka-ssl` | TLS, and SASL with SCRAM, to the brokers. Links OpenSSL from your system. |
| `kafka-ssl-vendored` | The same, with OpenSSL built from source. |
| `kafka-zstd` | The `zstd` compression codec. |

Without any of them you get the relay, the traits and the types. Use them to write your own store or publisher.

The minimum Rust version is 1.94.

## Quick start

This is [`examples/orders.rs`](./examples/orders.rs). It creates the tables and the topics, writes an order and its event in one transaction, then runs the relay until Ctrl-C.

```rust,no_run
use eventferry::kafka::{KafkaAdmin, KafkaConfig, KafkaPublisher, TopicSpec};
use eventferry::postgres::{PostgresStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, OutboxRecord, Relay, RelayHooks};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;

/// Prints each record once Kafka has accepted it.
struct Log;

impl RelayHooks for Log {
    fn on_published(&self, record: &OutboxRecord) {
        println!("published {} to {}", record.message_id, record.topic);
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;

    // Create the outbox table and the business table.
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_migration_sql("orders_outbox")?))
        .execute(&pool)
        .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, total_cents BIGINT NOT NULL)",
    )
    .execute(&pool)
    .await?;
    let store = PostgresStore::new(pool.clone()).table("orders_outbox")?;

    // Create the topics that are missing. Partitions and replication are the broker's defaults here.
    let kafka = KafkaConfig::new(std::env::var("KAFKA_BROKERS")?.split(','));
    KafkaAdmin::new(kafka.clone())
        .ensure_topics([TopicSpec::new("orders"), TopicSpec::new("orders.dlq")])
        .await?;

    // The order and its event commit together, or not at all.
    let mut tx = pool.begin().await?;
    let id: String = sqlx::query_scalar(
        "INSERT INTO orders (id, total_cents) VALUES (gen_random_uuid()::text, 4200) RETURNING id",
    )
    .fetch_one(&mut *tx)
    .await?;
    let event = json!({ "id": id, "total_cents": 4200 });
    store
        .enqueue(&mut tx, OutboxMessage::new("orders", "order", &id, event))
        .await?;
    tx.commit().await?;

    // Ferry the outbox to Kafka until Ctrl-C. The batch in hand is finished first.
    Relay::new(store, KafkaPublisher::new(kafka))
        .dlq_topic("orders.dlq")
        .hooks(Log)
        .run_until(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}
```

Run it with:

```bash
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
KAFKA_BROKERS=localhost:9092 \
cargo run --example orders --features postgres,kafka
```

The topics must exist, unless your broker creates topics by itself. Here `ensure_topics` creates them; see [Topics and health checks](#topics-and-health-checks), also for a check at the start. A topic that is missing all the same is a retriable error: the record is tried again with backoff. If `orders` is missing, the record goes to `orders.dlq` once the attempts are used up, and is marked `dead`. If `orders.dlq` is missing too, that copy fails as well. The record is then not marked `dead`: it stays in the outbox and is tried again every `RetryConfig::max` (30 seconds by default), for ever.

In a real service the `enqueue` call sits inside your own business transaction, and the relay runs in a separate task or process. `run_until` stops cleanly: the running batch finishes, then the publisher disconnects. Dropping the future of `run` instead can cut a batch short, and its rows are sent again after the claim timeout.

The relay logs through the [`tracing`](https://docs.rs/tracing) crate: a warning for every failed publish, an error for every record it marks `dead`, never the payload. Install a subscriber, such as `tracing-subscriber`, or you will not see them. `RelayHooks` are for more than logging, such as metrics. A hook must not panic: that ends the relay.

`create_migration_sql` is safe to run repeatedly. Table, schema and channel names must match `^[a-zA-Z_][a-zA-Z0-9_]*$`; anything else is refused before it reaches SQL.

### When the relay ends

A database that is away, or a Kafka that goes away later, does not end the relay: it logs the error and goes on. Two things do end it, and `run` and `run_until` then return an error:

- The publisher cannot connect at the start: Kafka is not reachable within `connect_timeout` (10 seconds by default), a setting is wrong, or a topic in `validate_topics` is missing.
- Another instance has taken over its `transactional_id` (a fence, see [Delivery](#delivery)).

So watch the task that runs the relay, and build a new relay to go on:

```rust,no_run
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::PostgresStore;
use eventferry::{BoxError, PublishError, PublishErrorKind, Relay};

/// Keeps a relay running until another instance takes over its transactional id.
async fn keep_running(store: PostgresStore, config: KafkaConfig) -> Result<(), BoxError> {
    loop {
        let publisher = KafkaPublisher::new(config.clone());
        // The relay has logged the error already.
        if let Err(error) = Relay::new(store.clone(), publisher).run().await {
            let kind = error.downcast_ref::<PublishError>().map(|e| e.kind);
            if kind == Some(PublishErrorKind::Fenced) {
                // A new relay with the same id would throw the other instance out in turn.
                return Err(error);
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}
```

### Wake-ups and housekeeping

The relay polls every 200 ms by default. To react at once, add the notify trigger and a waker. `done` rows stay in the table until you purge them; there is no built-in scheduler, so call `purge_done` from a task of your own.

```rust,no_run
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::{
    PostgresNotifyWaker, PostgresStore, create_notify_trigger_sql, create_retention_index_sql,
};
use eventferry::{BoxError, Relay};

async fn run(pool: sqlx::PgPool, url: &str) -> Result<(), BoxError> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_notify_trigger_sql("orders_outbox", "orders_outbox")?))
        .execute(&pool)
        .await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_retention_index_sql("orders_outbox")?))
        .execute(&pool)
        .await?;

    let store = PostgresStore::new(pool).table("orders_outbox")?;
    // Rows that have been `done` for a day go, a thousand per statement.
    store.purge_done(Duration::from_secs(24 * 3600), 1_000, None).await?;

    let waker = PostgresNotifyWaker::connect(url, "orders_outbox").await?;
    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher).wake_source(waker).run().await
}
```

The waker holds its own connection and reconnects when it drops. The poll interval stays the upper bound for the delay, so do not set it very high.

## MySQL and MariaDB

`MysqlStore` works like `PostgresStore`. This page holds for both, except for the notify trigger and the waker, which only Postgres has, and for the points below.

```rust,no_run
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::mysql::{MysqlStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, Relay};
use serde_json::json;

async fn run(url: &str) -> Result<(), BoxError> {
    let pool = sqlx::MySqlPool::connect(url).await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_migration_sql("orders_outbox")?))
        .execute(&pool)
        .await?;
    let store = MysqlStore::new(pool.clone()).table("orders_outbox")?;

    let mut tx = pool.begin().await?;
    // ... write your business rows here ...
    let event = OutboxMessage::new("orders", "order", "order-1", json!({ "id": "order-1" }));
    store.enqueue(&mut tx, event).await?;
    tx.commit().await?;

    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher).dlq_topic("orders.dlq").run().await
}
```

What to know about these servers:

- **Versions.** `SKIP LOCKED` needs MySQL 8.0.1 or MariaDB 10.6. The tests run on MySQL 8.0 and MariaDB 10.11.
- **Password login on MySQL 8.** Its default login method sends the password over TLS or encrypted with RSA. Turn on a TLS feature of `sqlx`, or its feature `mysql-rsa` for a connection without TLS. Without either, the login fails with an error that names both. It can work by chance for a while: once another client has logged in, the server remembers the password until it restarts.
- **The clock.** The table stores times without a zone. eventferry writes and compares them in the server's global `time_zone`, whatever the zone of the session, because the TypeScript packages do the same with their default settings. If you set another session time zone in the TypeScript pool, the two relays disagree about the time, and one can take rows the other has just claimed. The best zone for the server is UTC: in a zone with daylight saving time, claims and retries are off by an hour when the clocks change.
- **The retention index.** MySQL has no `CREATE INDEX IF NOT EXISTS`, so run the output of `create_retention_index_sql` only once. The table's SQL is safe to repeat.
- **What the servers do to JSON.** MySQL can change the last digit of a number that uses the full precision of an `f64`: `23.308445025757262` comes back as `23.308445025757266`. Amounts such as `1249.99` are safe. Send a string if every digit counts. MariaDB refuses payloads nested 32 levels or deeper, MySQL those deeper than 100. `enqueue` then returns an error inside your transaction.
- **Batch size.** One claim takes at most 999 rows, even if `Relay::batch_size` is higher. The relay goes on with the next ones at once.
- **No wake-ups.** The relay finds new rows at its next poll, after 200 ms at most by default. Change that with `Relay::poll_interval`.
- **`purge_done` and the binlog.** It deletes under `READ COMMITTED`, which a server with `binlog_format=STATEMENT` refuses. `ROW`, the default of MySQL, and `MIXED`, the default of MariaDB, both work.
- **Deadlocks.** InnoDB can end one by rolling back either side. The store repeats its own statements then. Your own transactions need the same care as always.

## SQL Server

`MssqlStore` works on `tiberius` 0.13, because `sqlx` has no driver for SQL Server. Turn on the feature `mssql` and add the driver next to it, in place of `sqlx`:

```toml
tiberius = { version = "0.13", default-features = false, features = ["rustls"] }
tokio-util = { version = "0.7", features = ["compat"] }
```

This page holds for SQL Server too, except for the notify trigger and the waker, which only Postgres has, and for the points below.

```rust,no_run
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::mssql::{MssqlStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, Relay};
use serde_json::json;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

async fn run(connection_string: &str) -> Result<(), BoxError> {
    let config = Config::from_ado_string(connection_string)?;
    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;
    let mut client = Client::connect(config.clone(), tcp.compat_write()).await?;
    client
        .simple_query(create_migration_sql("orders_outbox", "dbo")?)
        .await?
        .into_results()
        .await?;
    // The store opens its own connections with the same settings.
    let store = MssqlStore::new(config).table("orders_outbox")?;

    client.begin_transaction().await?;
    // ... write your business rows here ...
    let event = OutboxMessage::new("orders", "order", "order-1", json!({ "id": "order-1" }));
    store.enqueue(&mut client, event).await?;
    client.commit_transaction().await?;

    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher).dlq_topic("orders.dlq").run().await
}
```

What to know about this server:

- **Versions.** The SQL needs SQL Server 2016 SP1 or later, with compatibility level 130 or higher. The tests run on SQL Server 2022, with `READ_COMMITTED_SNAPSHOT` off and on. Azure SQL and other versions are not tested.
- **TLS.** eventferry turns on no TLS feature of `tiberius`, and without one the connection cannot be encrypted. The line above picks `rustls`, which the store was tried with. The default of `tiberius` is `native-tls`, which does not work with SQL Server on macOS.
- **Transactions.** `tiberius` has no transaction type, so the compiler cannot check that you began one. The server does: without an open transaction `enqueue` writes nothing and returns an error.
- **Your own pool.** `enqueue` takes any `tiberius` connection, so a pooled one works. Commit or roll back before you give it back, also after an error. `bb8` hands it on as it is, and the next user would then work inside your transaction.
- **Payloads.** The table takes only a JSON object or array. For a bare string, number or `null`, `enqueue` returns an error and your transaction stays usable. With `SET XACT_ABORT ON` it does not: SQL Server then rolls the whole transaction back, and what you write next is no longer part of one.
- **The indexes `IX_<table>_agg_id_id` and `IX_<table>_claim_ready`.** Claims name both: over another index, the first check could see a row twice or not at all while it changes, and the search could read the whole table. If one is dropped or renamed, every claim fails with error 308. The migration SQL creates them again.
- **Attempts.** A row that is taken over because its relay died counts one attempt, as in `@eventferry/mssql`. On the other databases it does not.
- **Batch size.** One claim takes at most 1,000 rows, even if `Relay::batch_size` is higher. The relay goes on with the next ones at once.
- **No wake-ups.** The relay finds new rows at its next poll, after 200 ms at most by default. Change that with `Relay::poll_interval`.
- **Half an emoji.** SQL Server also stores text that was cut inside a character, for example by `LEFT()` or by `slice()` in JavaScript. The store reads the broken half as `U+FFFD` (�) and sends the event. If it is written as an escape inside the JSON, see [difference 5](#where-the-rust-version-differs).
- **What `tiberius` logs.** It logs every error of the server through `tracing`. Such a message can name a duplicate `message_id` or a value that is too long for its column, but not the payload. At the level `TRACE`, though, it logs every row it reads, payload included. Keep `tiberius` above that level, for example with the filter `tiberius=info`.

## Using it with the TypeScript packages

The Rust and the TypeScript relays are interchangeable. For the same table they:

- create the same SQL, character for character (`create_migration_sql` matches `createMigrationSql`);
- store and read the same rows, with the same status codes (pending 0, processing 1, done 2, failed 3, dead 4);
- claim rows with the same condition: only the oldest unfinished row of each aggregate, 60 second claim timeout;
- send the same Kafka message: key (`key`, else `aggregate_id`), value bytes, headers and partition (`murmur2_random`);
- use the same retry defaults: 5 attempts, exponential from 200 ms up to 30 s, full jitter;
- add the same dead-letter headers, with the exceptions below.

You can run a relay of each kind on one table at the same time. A row that failed under one relay can be finished by the other, and it keeps its attempt count and its place in the aggregate.

This is tested. The [`interop/`](./interop) tests run the compiled Rust example next to the published npm packages (`@eventferry/core`, `@eventferry/postgres`, `@eventferry/mysql`, `@eventferry/mssql`, `@eventferry/kafka`, at the versions pinned in `interop/package.json`) on Postgres, MySQL, MariaDB, SQL Server and Redpanda. They check the same SQL, the same rows, the same Kafka messages (key, value bytes, headers, partition) and, on Postgres, the same dead-letter headers. They let both relays drain one table at once with no loss, duplicate or reordering. They show that a row which failed under one relay is finished by the other, keeping its retry state and its place in the aggregate, and that a claim older than 60 seconds is taken over. A row whose dead-letter copy cannot be sent stays in the outbox, retried after at most 30 seconds. The retry defaults and the other behavior listed above come from the code and its own tests. CI runs the interop tests on every change.

Four things to keep in mind:

- On MySQL and MariaDB, use `@eventferry/mysql` 3.5.1 or later. Older versions can claim two events of one aggregate at once while your service writes, and they can then arrive in the wrong order. That happens without the Rust relay too.
- On SQL Server, use `@eventferry/mssql` 1.2.8 or later. A claim of an older version waits for every open transaction that has written an event, and its relay sends nothing in the meantime. The Rust relay goes on, except for rows that the waiting claim has locked.
- Give every running instance its own `transactional_id`, TypeScript instances included. See [Delivery](#delivery).
- In a row you wrote by hand, a header value that is not a string is sent as its JSON text. `{"retry": 3}` goes out as `"3"`.

### Where the Rust version differs

Five differences are deliberate:

1. **Integers above 2^53** keep every digit, up to `u64`. The TypeScript relay rounds them, because JavaScript numbers cannot hold them. The same row can therefore reach Kafka differently from the two relays.
2. **`dlq-error-class`** holds the name of the Rust error, for example `MessageSizeTooLarge`. JavaScript class names do not exist here.
3. **`dlq-error-stack`** is not sent. Rust errors carry no stack. The TypeScript relay sends it only when `includeStackTraces` is on, which is off by default.
4. **Header order** is not part of the contract. Rust writes headers in alphabetical order.
5. **JSON deeper than 128 levels, numbers that do not fit an `f64`** (such as `1e400`), **and half an emoji as an escape** (`"\ud83d"`, which `JSON.stringify` writes for text cut inside the emoji) cannot be decoded. The TypeScript relay sends such a row. Here the row is logged and marked `dead` without a dead-letter copy. The rest of its batch goes on. The log names the row id and the table, never the payload.

Three smaller ones change no message: `purge_done` treats `max_rows` as an exact limit, while TypeScript stops after the statement that reaches it; the dead-letter copies of a batch go out together instead of one by one; and records put back after a fence are due after 1 second instead of at once.

## Delivery

The guarantee is at least once. A crash, a timeout or a lost acknowledgement can make a message go out twice, so consumers must deduplicate by the `message-id` header. Order holds per aggregate: the claim hands out only the oldest unfinished row of each aggregate, and the key is the aggregate id unless you set `key`. Keep one aggregate on one key, and it stays on one partition.

Limits you should know before you go to production:

- **A Kafka outage of a few minutes can use up all attempts.** Each attempt fails after 20 seconds, and there are five by default. So records start to become `dead` after roughly two to four minutes. With a dead-letter topic they stay in the outbox while Kafka is away, because the copy cannot be sent either, and go out once it is back. There is one exception: if Kafka comes back while the copies of a batch are waiting to be sent, the copies are accepted and the rows become `dead`. Nothing is lost then, but expect copies on the dead-letter topic after an outage. Set a dead-letter topic, or raise `RetryConfig::max_attempts`. To put `dead` rows back, see [below](#putting-dead-rows-back).
- **One `transactional_id` per running instance.** A second producer with the same id fences the first, and nothing the first one publishes succeeds from then on. Its relay puts the rows in hand back, without counting an attempt, and `run` ends with an error. The other instance goes on alone. In a rolling deployment with one fixed id that means: once the new instance has connected, the old one stops with an error at its next batch, and the new one takes over its rows. There is one exception: if Kafka has just broken the old one's producer, for example over a topic it may not write to, the old one connects again and takes the id back, and the new one stops instead. No record is lost either way, but an id of its own for each instance avoids it. The TypeScript relay with its default driver, `kafkajs`, follows the same rule from `@eventferry/core` 3.5.0 and `@eventferry/kafka` 3.6.0 on. Older versions give the records in hand up as `dead` and run on, so update them before a TypeScript and a Rust relay can meet under one id.
- **`auto_recover_from_fence` is off by default.** Turned on, a fenced publisher connects again, takes its id back and sends the batch once more. That fences the other producer, so two instances that share an id would throw each other out. Turn it on only if there is never more than one. The relay still ends if the batch is fenced again, or if the publisher cannot connect again.
- **A transactional batch commits as a whole or not at all.** What one bad record means for the others depends on its error:
  - The broker rejects it, for example because it is too large, or the client may not write to its topic. The records are then sent again, one transaction each, so that the healthy ones go through.
  - It cannot be delivered, for example because its topic is missing. The records for that topic count a failed attempt. The others are put back without counting one, but they wait for as long as such records turn up in their batches. The same holds if this happens while the records are sent one by one. Sometimes the producer cannot tell which record hangs, for example right after a topic was deleted. A healthy record can then count an attempt.
  - No record is known to be the cause, for example because the commit fails. All records then count a failed attempt.

  When the records are sent one by one, no further record gets its turn once 10 seconds have passed since the `publish` began, except for the first. The records it did not reach are put back without counting an attempt.
- **A slow `publish` can outlast the claim timeout.** The claim timeout is 60 seconds. In the worst case one `publish` takes longer, and then another relay may claim the same rows and send them again. [`KafkaConfig`](https://docs.rs/eventferry/latest/eventferry/kafka/struct.KafkaConfig.html) has a "Time limits" section with the numbers. With a transactional producer the whole batch must also fit into librdkafka's local queue, or it fails every time.
- **A failed dead-letter copy is tried again for ever.** If the copy cannot be sent, the record is not marked `dead`. It stays in the outbox and is tried again every `RetryConfig::max`, with no upper limit, and later events of its aggregate wait behind it. Watch for rows that keep coming back.
- **A record that is too large needs a larger dead-letter topic.** The copy carries the same payload and more headers, so a dead-letter topic with the same limit refuses it too, and the item above applies. Give the dead-letter topic a larger `max.message.bytes`. If the producer itself refuses the record, raise `message.max.bytes` with `KafkaConfig::set`; librdkafka's default is 1,000,000 bytes.
- **A failing custom serializer.** The dead-letter copy then carries the plain JSON payload.
- **A row that cannot be decoded** (see difference 5) is logged and marked `dead`, with no dead-letter copy.

Retry behavior, with the defaults:

| Error kind | What the relay does |
| --- | --- |
| `Retriable` | Retries with backoff until `max_attempts` (5). Then the record ends: with a dead-letter topic it is marked `dead` once the copy is accepted (until then it stays retryable, see above); without one, at once. |
| `Quota` | Like `Retriable`, with the delay multiplied by 5, at most ten times the delay cap. |
| `Backpressure` | Tries again after 1 second. No attempt is counted. |
| `Fatal`, `Poison` | No retry. The record ends at once, the way `Retriable` does after its last attempt. |
| `Fenced` | Puts the record back for the other instance, due after 1 second. No attempt is counted. The relay ends with the error. |

### Putting dead rows back

`dead` is final for the relays of both kinds. Once the cause is fixed, for example after an outage, this makes the rows due again:

```sql
UPDATE orders_outbox
   SET status = 0, attempts = 0, next_retry_at = NULL
 WHERE status = 4;
```

Narrow the condition if you can, for example by `created_at`: a record that Kafka refuses for a reason of its own only ends up `dead` again, with a second copy on the dead-letter topic.

This can break the order. A `dead` row no longer holds up its aggregate, so later events of the same aggregate may have gone out already, and the old event then arrives after them. Check that your consumers can take that.

## Kafka settings

`KafkaConfig::new(brokers)` starts from the defaults in the table below. Anything else goes in as a raw librdkafka property with `set`. A key you set wins over a default, also through its alias (`delivery.timeout.ms` replaces `message.timeout.ms`).

```rust,no_run
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};

fn publisher() -> Result<KafkaPublisher, std::env::VarError> {
    let mut config = KafkaConfig::new(["kafka-1:9093", "kafka-2:9093"])
        .set("security.protocol", "sasl_ssl")
        .set("sasl.mechanism", "SCRAM-SHA-512")
        .set("sasl.username", std::env::var("KAFKA_USER")?)
        .set("sasl.password", std::env::var("KAFKA_PASSWORD")?)
        .set("compression.codec", "lz4");
    config.client_id = "order-service".into();
    // Different on every running instance, for example derived from the pod name.
    config.transactional_id = Some(std::env::var("POD_NAME")?);
    config.connect_timeout = Duration::from_secs(10);
    Ok(KafkaPublisher::new(config))
}
```

TLS and the SCRAM mechanisms need the cargo feature `kafka-ssl` or `kafka-ssl-vendored`. Without it, librdkafka cannot use these properties, and the publisher fails to connect with an error that names the property. SASL `PLAIN` works without the feature, but then only over `sasl_plaintext`, which sends the password unencrypted. The values you pass to `set` may be secrets, so the `Debug` output of `KafkaConfig` shows only their keys.

How the options of the TypeScript `KafkaPublisher` map to librdkafka keys, and what you get here:

| TypeScript option | librdkafka key | Default here |
| --- | --- | --- |
| `brokers` | `bootstrap.servers` | `KafkaConfig::new(brokers)`, required |
| `clientId` | `client.id` | `"eventferry"` (field `client_id`) |
| `idempotent` | `enable.idempotence` | `true` |
| `acks` | `acks` | `all` |
| `transactional`, `transactionalId` | `transactional.id` | off. Set the field `transactional_id` to a string; there is no callable form. |
| `transactionTimeoutMs` | `transaction.timeout.ms` | `60000` when `transactional_id` is set |
| `autoRecoverFromFence` | none | `false` (field `auto_recover_from_fence`) |
| `validateTopicsOnConnect` | none | empty (field `validate_topics`) |
| `deliveryTimeoutMs` | `message.timeout.ms` (alias `delivery.timeout.ms`) | `20000` |
| `requestTimeoutMs` | `request.timeout.ms` | librdkafka's default |
| `lingerMs` | `linger.ms` | librdkafka's default |
| `batchSize` | `batch.size` | librdkafka's default |
| `maxInFlightRequests` | `max.in.flight.requests.per.connection` | librdkafka's default |
| `maxRequestSize` | `message.max.bytes` | librdkafka's default |
| `compression` | `compression.codec` | `none`. `zstd` needs the feature `kafka-zstd`. |
| `compressionLevel` | `compression.level` | librdkafka's default |
| `partitioner` | `partitioner` | `murmur2_random`, the hash of the Java client and of kafkajs |
| `ssl: true` | `security.protocol` = `ssl` (`sasl_ssl` with SASL) | plaintext |
| `ssl.ca`, `ssl.cert`, `ssl.key`, `ssl.passphrase` | `ssl.ca.pem`, `ssl.certificate.pem`, `ssl.key.pem`, `ssl.key.password` | none. Pass the PEM text. |
| `ssl.servername` | none | not available |
| `sasl` (`plain`, `scram-sha-256`, `scram-sha-512`) | `sasl.mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), `sasl.username`, `sasl.password` | none. `security.protocol` is `sasl_plaintext` or `sasl_ssl`. |
| `sasl` (`oauthbearer`) | none | not available yet |
| `rawProducerConfig` | any key | `KafkaConfig::set` |
| `onStats`, `statsIntervalMs` | none | not available yet |

TypeScript options without a row: `logger`, `hooks` and `tracer` have counterparts under other names. The publisher and the relay log through the `tracing` crate, and the publisher opens spans with it; `RelayHooks` on the `Relay` reports publishes, failures and dead records to your code. The publisher hooks `onConnect`, `onDisconnect`, `onTransactionAbort` and `onProducerFenced` have no counterpart. `driver`, `customDriver`, `customPartitioner`, `rawKafkaJsProducerConfig` and `admin()` do not exist here: there is one driver, and `rdkafka` has an `AdminClient` of its own. The methods `ensureTopics()` and `healthCheck()` are on [`KafkaAdmin`](#topics-and-health-checks) instead of the publisher; `growPartitions` is set for each topic. `connect_timeout` is a field only Rust has: it limits reaching a broker, listing topics, taking over the transactional id, committing or aborting a transaction, and each step of `ensure_topics`, and defaults to 10 seconds.

`deliveryTimeoutMs` is 20 seconds here on purpose. A record that is not delivered by then fails, well before the 60 second claim timeout lets another relay take it. If you raise it, read the "Time limits" section first.

The publisher never picks a partition itself. It sends every record with a key and lets `murmur2_random` hash it, so one aggregate lands on one partition. Both drivers of the TypeScript publisher (`kafkajs` and `confluent`) use the same hash with their default settings, so they pick the same partition (checked in the source of `@confluentinc/kafka-javascript` 1.9.1; the interop tests cover the default `kafkajs` driver). The kafkajs option `partitioner: "legacy"` hashes differently.

## Topics and health checks

Since 0.2.1. `KafkaAdmin` takes the same settings as the publisher and stays in your hands while the relay runs.

```rust,no_run
use std::time::Duration;

use eventferry::kafka::{KafkaAdmin, KafkaConfig, KafkaPublisher, TopicSpec};
use eventferry::postgres::PostgresStore;
use eventferry::{BoxError, Relay};

async fn run(store: PostgresStore, mut config: KafkaConfig) -> Result<(), BoxError> {
    let admin = KafkaAdmin::new(config.clone());
    admin
        .ensure_topics([
            TopicSpec::new("orders").partitions(12).replication_factor(3),
            TopicSpec::new("orders.dlq").set("retention.ms", "2592000000"), // 30 days
        ])
        .await?;

    // Not needed after `ensure_topics`; for a service that may not create topics itself.
    config.validate_topics = vec!["orders".into(), "orders.dlq".into()];
    let relay = Relay::new(store, KafkaPublisher::new(config)).dlq_topic("orders.dlq");
    tokio::spawn(relay.run()); // watch this task, see "When the relay ends"

    // In your readiness endpoint:
    let latency = admin.health_check(Duration::from_secs(5)).await?;
    println!("Kafka answered after {latency:?}");
    Ok(())
}
```

**`ensure_topics`** creates the topics that are missing.

- What a `TopicSpec` leaves out is the broker's default. For the partitions and the replication factor this needs Kafka 2.4 or later.
- It leaves an existing topic as it is: its settings, its replication factor and, unless you ask, its partitions.
- `TopicSpec::grow_partitions` adds partitions to an existing topic that has fewer than you want. It never takes any away. **Growing can break the order.** Kafka picks the partition from the key and the number of partitions. The old events of an aggregate stay where they are, its new ones may go to another partition, and a consumer can then read a new one first. To keep it, stop the relays and let the consumers read everything before the topic grows, or choose enough partitions from the start.
- All instances of a service may call it at once when they start.
- If a topic fails, the others are still prepared. The error names each that failed, with the reason.
- With ACLs, the client needs `Describe` on the topics, `Create` for the missing ones and `Alter` to grow one.

**`validate_topics`** is a list of topics that must exist when the publisher connects. If one is missing, the relay ends before it has claimed a row, and the error names every missing one. The check comes before the publisher takes over its `transactional_id`, so a new instance with a typo in its settings does not throw the running one out. It is made at the start only: a topic that is deleted later does not stop the relay when it has to connect again. A topic the client may not describe counts as missing. The check itself never creates a topic, even if your broker does so by itself.

**`health_check`** opens a new connection, asks for the cluster id and returns how long that took. It shows that Kafka can be reached and accepts the login, not that a topic can be written to.

- Use it for readiness, not for liveness. During a Kafka outage a liveness check would restart your service again and again, which helps nobody.
- Its timeout covers connecting too. A wrong password shows only when the timeout is over, because librdkafka keeps trying; the error then gives the reason.
- Ask every few seconds, not on every request, because each call opens a connection.

For anything else, such as listing or deleting topics, use the `AdminClient` of `rdkafka`.

## Consuming the events

The value is the payload as JSON, written the way `JSON.stringify` would write it. Read it with `serde_json`. The headers carry `message-id`, `aggregate-type`, `aggregate-id`, `content-type`, and `trace-id` when the row has one. Use `message-id` to drop duplicates.

This needs `serde` with the feature `derive` in your own `Cargo.toml`.

```rust
#[derive(serde::Deserialize)]
struct OrderPlaced {
    id: String,
    total_cents: i64,
}

fn handle(value: &[u8]) -> Result<OrderPlaced, serde_json::Error> {
    serde_json::from_slice(value)
}
```

eventferry has no Kafka consumer. Bring your own, such as `rdkafka`'s `StreamConsumer`.

### OpenTelemetry

`trace_injector`, on either store, takes a closure that runs on every `enqueue` and may add headers, such as `traceparent`, from the current trace context. The relay passes them on to Kafka with the rest. The publisher opens a `tracing` span named `publish` for each batch, with `otel.name`, `otel.kind` and `messaging.*` fields. With the `tracing-opentelemetry` layer installed, that span becomes an OpenTelemetry span.

## License

MIT, see [LICENSE](./LICENSE).
