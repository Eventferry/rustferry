<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/brand/rustferry-readme-dark.png">
    <img src="./assets/brand/rustferry-readme.png" width="800" alt="Rustferry logo beside a puffin carrying an event parcel">
  </picture>
</h1>

<p align="center">
  <b>Transactional outbox for Postgres and Kafka.</b><br>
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

## What is it?

A service often saves data and then sends a Kafka message. The two steps can disagree. If the process crashes between them, the event is lost. If the message goes out first and the transaction rolls back, you have announced something that never happened.

The [transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html) closes that gap. Your service writes the event into an outbox table in the same transaction as its data. A relay reads the table and publishes the rows to Kafka. An event exists if, and only if, its transaction committed.

This is the Rust version of [eventferry](https://github.com/Eventferry/eventferry). It uses the same table and sends the same Kafka messages as the TypeScript packages `@eventferry/*`. You can run both against one table.

In 0.1.0:

- Postgres store: `enqueue` inside your transaction, claims with `FOR UPDATE SKIP LOCKED`, any number of relays per table.
- Kafka publisher on librdkafka: idempotent by default, optional transactional producer.
- Retries with backoff, an error taxonomy, and a dead-letter topic.
- Postgres `LISTEN`/`NOTIFY` wake-ups, so the relay need not wait for its poll interval.
- Purging of old `done` rows, and trace headers through a hook.

Planned, but not in 0.1.0: MySQL/MariaDB, SQL Server, WAL and binlog streaming, topic management, Schema Registry and AWS MSK IAM.

Tested against Postgres 16, Apache Kafka 3.8 and Redpanda.

## Installation

```toml
[dependencies]
eventferry = { version = "0.1", features = ["postgres", "kafka"] }
sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "postgres", "tls-rustls"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
serde_json = "1"
```

eventferry takes a `sqlx::Transaction`, so your `sqlx` must be the same 0.9 release line. It enables no TLS feature of its own. Pick one for your database connection: `tls-rustls` or `tls-native-tls`.

Cargo features, none on by default:

| Feature | What it is for |
| --- | --- |
| `postgres` | `PostgresStore`, `PostgresNotifyWaker` and the SQL for the table, the notify trigger and the retention index. |
| `kafka` | `KafkaPublisher` and `KafkaConfig`. librdkafka is compiled from source, so you need a C toolchain and the first build takes a while. |
| `kafka-ssl` | TLS, and SASL with SCRAM, to the brokers. Links OpenSSL from your system. |
| `kafka-ssl-vendored` | The same, with OpenSSL built from source. |
| `kafka-zstd` | The `zstd` compression codec. |

Without `postgres` and `kafka` you get the relay, the traits and the types. Use them to write your own store or publisher.

The minimum Rust version is 1.94.

## Quick start

This is [`examples/orders.rs`](./examples/orders.rs). It writes an order and its event in one transaction, then runs the relay until Ctrl-C.

```rust,no_run
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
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
    let brokers = std::env::var("KAFKA_BROKERS")?;
    let publisher = KafkaPublisher::new(KafkaConfig::new(brokers.split(',')));
    Relay::new(store, publisher)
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

The topics `orders` and `orders.dlq` must exist, unless your broker creates topics by itself. A missing topic is a retriable error: the record is tried again with backoff. If `orders` is missing, the record goes to `orders.dlq` once the attempts are used up, and is marked `dead`. If `orders.dlq` is missing too, that copy fails as well. The record is then not marked `dead`: it stays in the outbox and is tried again every `RetryConfig::max` (30 seconds by default), for ever.

In a real service the `enqueue` call sits inside your own business transaction, and the relay runs in a separate task or process. `run_until` stops cleanly: the running batch finishes, then the publisher disconnects. Dropping the future of `run` instead can cut a batch short, and its rows are sent again after the claim timeout.

`create_migration_sql` is safe to run repeatedly. Table and channel names must match `^[a-zA-Z_][a-zA-Z0-9_]*$`; anything else is refused before it reaches SQL.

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

## Using it with the TypeScript packages

The Rust and the TypeScript relays are interchangeable. For the same table they:

- create the same SQL, character for character (`create_migration_sql` matches `createMigrationSql`);
- store and read the same rows, with the same status codes (pending 0, processing 1, done 2, failed 3, dead 4);
- claim rows with the same condition: only the oldest unfinished row of each aggregate, `FOR UPDATE SKIP LOCKED`, 60 second claim timeout;
- send the same Kafka message: key (`key`, else `aggregate_id`), value bytes, headers and partition (`murmur2_random`);
- use the same retry defaults: 5 attempts, exponential from 200 ms up to 30 s, full jitter;
- add the same dead-letter headers, with the exceptions below.

You can run a relay of each kind on one table at the same time. A row that failed under one relay can be finished by the other, and it keeps its attempt count and its place in the aggregate.

This is tested. The [`interop/`](./interop) tests run the compiled Rust example next to the published npm packages (`@eventferry/core`, `@eventferry/postgres`, `@eventferry/kafka`, at the versions pinned in `interop/package.json`) on one Postgres and one Redpanda. They check the same SQL, the same rows, the same Kafka messages (key, value bytes, headers, partition) and the same dead-letter headers. They let both relays drain one table at once with no loss, duplicate or reordering. They show that a row which failed under one relay is finished by the other, keeping its retry state and its place in the aggregate, and that a claim older than 60 seconds is taken over. A row whose dead-letter copy cannot be sent stays in the outbox, retried after at most 30 seconds. The retry defaults and the other behavior listed above come from the code and its own tests. CI runs the interop tests on every change.

Two things to keep in mind:

- Give every running instance its own `transactional_id`, TypeScript instances included. See [Delivery](#delivery).
- In a row you wrote by hand, a header value that is not a string is sent as its JSON text. `{"retry": 3}` goes out as `"3"`.

### Where the Rust version differs

Five differences are deliberate:

1. **Integers above 2^53** keep every digit, up to `u64`. The TypeScript relay rounds them, because JavaScript numbers cannot hold them. The same row can therefore reach Kafka differently from the two relays.
2. **`dlq-error-class`** holds the name of the Rust error, for example `MessageSizeTooLarge`. JavaScript class names do not exist here.
3. **`dlq-error-stack`** is not sent. Rust errors carry no stack. The TypeScript relay sends it only when `includeStackTraces` is on, which is off by default.
4. **Header order** is not part of the contract. Rust writes headers in alphabetical order.
5. **JSON deeper than 128 levels, and numbers that do not fit an `f64`** (such as `1e400`), cannot be decoded. That row is logged and marked `dead` without a dead-letter copy. The rest of its batch goes on. The log names the row id and the table, never the payload.

## Delivery

The guarantee is at least once. A crash, a timeout or a lost acknowledgement can make a message go out twice, so consumers must deduplicate by the `message-id` header. Order holds per aggregate: the claim hands out only the oldest unfinished row of each aggregate, and the key is the aggregate id unless you set `key`. Keep one aggregate on one key, and it stays on one partition.

Limits you should know before you go to production:

- **One `transactional_id` per running instance.** A second producer with the same id fences the first. The fenced one stays fenced until it is restarted, and nothing it publishes succeeds. The relay treats a fence as final, so for each row it claims it tries the dead-letter copy. That cannot be sent either, so with a dead-letter topic the rows go back to `failed` and are tried again every `RetryConfig::max` (30 seconds by default). Without a dead-letter topic they are marked `dead`.
- **`auto_recover_from_fence` is off by default.** Turned on, a fenced publisher connects again, takes its id back and sends the batch once more. That fences the other producer. Two instances that share an id would then keep throwing each other out. Turn it on only for a single instance.
- **A transactional batch is all or nothing.** One record that the broker rejects, such as one that is too large, aborts the whole transaction. The records are then sent again, one transaction each, so that the healthy ones go through. This second round stops starting new sends 10 seconds after the `publish` began; the first separate send always goes out, but the records after it that it did not reach are put back without counting an attempt. After a fence, if recovery is on, the whole batch is sent again.
- **A slow `publish` can outlast the claim timeout.** The claim timeout is 60 seconds. In the worst case one `publish` takes longer, and then another relay may claim the same rows and send them again. [`KafkaConfig`](https://docs.rs/eventferry/latest/eventferry/kafka/struct.KafkaConfig.html) has a "Time limits" section with the numbers. With a transactional producer the whole batch must also fit into librdkafka's local queue, or it fails every time.
- **A failed dead-letter copy is tried again for ever.** If the copy cannot be sent, the record is not marked `dead`. It stays in the outbox and is tried again every `RetryConfig::max`, with no upper limit. Watch for rows that keep coming back.
- **A failing custom serializer.** The dead-letter copy then carries the plain JSON payload.
- **A row that cannot be decoded** (see difference 5) is logged and marked `dead`, with no dead-letter copy.

Retry behavior, with the defaults:

| Error kind | What the relay does |
| --- | --- |
| `Retriable` | Retries with backoff until `max_attempts` (5). Then the record ends: with a dead-letter topic it is marked `dead` once the copy is accepted (until then it stays retryable, see above); without one, at once. |
| `Quota` | Like `Retriable`, with the delay multiplied by 5, at most ten times the delay cap. |
| `Backpressure` | Tries again after 1 second. No attempt is counted. |
| `Fatal`, `Poison`, `Fenced` | No retry. The record ends at once, the way `Retriable` does after its last attempt. |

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
| `sasl` (`oauthbearer`) | none | not in 0.1.0 |
| `rawProducerConfig` | any key | `KafkaConfig::set` |
| `onStats`, `statsIntervalMs` | none | not in 0.1.0 |

TypeScript options without a row: `logger`, `hooks` and `tracer` have counterparts under other names. The publisher logs and traces through the `tracing` crate, and `RelayHooks` on the `Relay` reports publishes, failures and dead records. The publisher hooks `onConnect`, `onDisconnect`, `onTransactionAbort` and `onProducerFenced` have no counterpart. `driver`, `customDriver`, `customPartitioner`, `rawKafkaJsProducerConfig`, `validateTopicsOnConnect` and `admin()` do not exist here: there is one driver, and topic management is planned. `connect_timeout` is a field only Rust has: it limits reaching a broker, taking over the transactional id and committing or aborting a transaction, and defaults to 10 seconds.

`deliveryTimeoutMs` is 20 seconds here on purpose. A record that is not delivered by then fails, well before the 60 second claim timeout lets another relay take it. If you raise it, read the "Time limits" section first.

The publisher never picks a partition itself. It sends every record with a key and lets `murmur2_random` hash it, so one aggregate lands on one partition. Both drivers of the TypeScript publisher (`kafkajs` and `confluent`) use the same hash with their default settings, so they pick the same partition (checked in the source of `@confluentinc/kafka-javascript` 1.9.1; the interop tests cover the default `kafkajs` driver). The kafkajs option `partitioner: "legacy"` hashes differently.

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

`PostgresStore::trace_injector` takes a closure that runs on every `enqueue` and may add headers, such as `traceparent`, from the current trace context. The relay passes them on to Kafka with the rest. The publisher opens a `tracing` span named `publish` for each batch, with `otel.name`, `otel.kind` and `messaging.*` fields. With the `tracing-opentelemetry` layer installed, that span becomes an OpenTelemetry span.

## License

MIT, see [LICENSE](./LICENSE).
