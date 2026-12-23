//! Writes an order and its event in one transaction, then relays the outbox to Kafka until Ctrl-C.
//!
//! ```text
//! DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
//! KAFKA_BROKERS=localhost:9092 \
//! cargo run --example orders --features postgres,kafka
//! ```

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
