//! Store conformance kit, ported from `store-conformance.ts` in the TypeScript packages.
//!
//! A database backend implements [`Fixture`] and calls each `pub async fn` below from
//! its own `#[tokio::test]`; every backend must pass all of them.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use eventferry::{
    BoxError, OutboxMessage, OutboxRecord, OutboxStatus, OutboxStore, PublishError,
    PublishErrorKind, PublishResult, PublishableMessage, Publisher, Relay, RetryConfig,
};
use futures_util::future::{BoxFuture, join_all};
use serde_json::json;

const RELAYS: usize = 8;
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(1);
const BACKOFF: Duration = Duration::from_millis(500);
const POISON_TOPIC: &str = "orders.poison";
const HOUR: Duration = Duration::from_secs(3600);

/// The store surface the kit drives: the core contract plus retention.
pub trait ConformanceStore: OutboxStore + 'static {
    fn purge_done(
        &self,
        older_than: Duration,
        batch_size: u32,
    ) -> impl Future<Output = Result<u64, BoxError>> + Send;
}

/// Writes done in one database transaction.
pub struct Write<'a> {
    /// Primary key of the business row inserted in the same transaction.
    pub business_id: &'a str,
    /// Events to enqueue inside that transaction, in order.
    pub events: Vec<OutboxMessage>,
    pub commit: bool,
    /// Awaited after the writes while the transaction is still open.
    pub while_open: Option<BoxFuture<'a, ()>>,
}

/// One isolated outbox (fresh, empty tables) plus the hooks the kit needs.
pub trait Fixture: Sync {
    type Store: ConformanceStore;

    /// `attempts` of a row that the reaper took back once. The SQL Server packages count that
    /// as a failed attempt, the others do not.
    const ATTEMPTS_AFTER_RECLAIM: i32 = 0;

    /// A new store on this fixture's outbox. One instance per simulated relay.
    fn new_store(&self, claim_timeout: Option<Duration>) -> Self::Store;
    /// In ONE database transaction: insert the business row, enqueue every event, await
    /// `while_open`, then commit or roll back. Panics if anything fails.
    fn write_in_transaction(&self, write: Write<'_>) -> impl Future<Output = ()> + Send;
    fn business_row_exists(&self, id: &str) -> impl Future<Output = bool> + Send;
    /// Reads an outbox row straight from storage; `None` once deleted.
    fn read_row(&self, id: i64) -> impl Future<Output = Option<(OutboxStatus, i32)>> + Send;
}

fn event(aggregate_id: &str, n: i64, topic: &str) -> OutboxMessage {
    OutboxMessage::new(topic, "order", aggregate_id, json!({ "n": n }))
}

fn n_of(r: &OutboxRecord) -> i64 {
    r.payload["n"].as_i64().unwrap()
}

fn label(r: &OutboxRecord) -> String {
    format!("{}:{}", r.aggregate_id, n_of(r))
}

fn labels(rows: &[OutboxRecord]) -> Vec<String> {
    rows.iter().map(label).collect()
}

fn in_a_while(d: Duration) -> DateTime<Utc> {
    Utc::now() + chrono::TimeDelta::from_std(d).unwrap()
}

static BUSINESS_SEQ: AtomicUsize = AtomicUsize::new(0);

/// Commits `events` together with a fresh business row.
async fn commit<F: Fixture>(fx: &F, events: Vec<OutboxMessage>) {
    let id = format!("biz-{}", BUSINESS_SEQ.fetch_add(1, Ordering::Relaxed));
    fx.write_in_transaction(Write {
        business_id: &id,
        events,
        commit: true,
        while_open: None,
    })
    .await;
}

/// Polls `f` until it reports true. Retry windows are timed by the database clock,
/// so tests poll instead of sleeping a fixed time.
async fn until<Fut: Future<Output = bool>>(what: &str, mut f: impl FnMut() -> Fut) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn claim_eventually(store: &impl OutboxStore, what: &str) -> Vec<OutboxRecord> {
    let claimed = Mutex::new(Vec::new());
    until(what, || async {
        let rows = store.claim_batch(10).await.unwrap();
        let found = !rows.is_empty();
        *claimed.lock().unwrap() = rows;
        found
    })
    .await;
    claimed.into_inner().unwrap()
}

pub async fn transactional_enqueue_is_atomic<F: Fixture>(fx: &F) {
    let relay = fx.new_store(None);
    let events = vec![
        event("order-1", 1, "orders.created"),
        event("invoice-1", 2, "invoices.requested"),
    ];
    // A relay polling while the business transaction is open must not see its events.
    let while_open = || -> Option<BoxFuture<'_, ()>> {
        Some(Box::pin(async {
            assert!(relay.claim_batch(10).await.unwrap().is_empty());
        }))
    };

    fx.write_in_transaction(Write {
        business_id: "order-1",
        events: events.clone(),
        commit: false,
        while_open: while_open(),
    })
    .await;
    assert!(!fx.business_row_exists("order-1").await);
    assert!(relay.claim_batch(10).await.unwrap().is_empty());

    fx.write_in_transaction(Write {
        business_id: "order-2",
        events,
        commit: true,
        while_open: while_open(),
    })
    .await;
    assert!(fx.business_row_exists("order-2").await);
    let claimed = relay.claim_batch(10).await.unwrap();
    let seen: Vec<_> = claimed
        .iter()
        .map(|r| (r.topic.as_str(), r.aggregate_id.as_str(), n_of(r), r.status))
        .collect();
    assert_eq!(
        seen,
        [
            ("orders.created", "order-1", 1, OutboxStatus::Processing),
            (
                "invoices.requested",
                "invoice-1",
                2,
                OutboxStatus::Processing
            ),
        ]
    );
}

pub async fn never_double_claims_under_concurrent_relays<F: Fixture>(fx: &F) {
    let total = 40;
    commit(
        fx,
        (0..total)
            .map(|i| event(&format!("agg-{i}"), i, "orders.created"))
            .collect(),
    )
    .await;

    let claimed = Mutex::new(Vec::new());
    let deadline = Instant::now() + Duration::from_secs(20);
    join_all((0..RELAYS).map(|_| async {
        let store = fx.new_store(None);
        while claimed.lock().unwrap().len() < total as usize && Instant::now() < deadline {
            let ids = store
                .claim_batch(3)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.id);
            claimed.lock().unwrap().extend(ids);
        }
    }))
    .await;

    let claimed = claimed.into_inner().unwrap();
    let unique: HashSet<_> = claimed.iter().collect();
    assert_eq!(unique.len(), claimed.len());
    assert_eq!(claimed.len(), total as usize);
    assert!(
        fx.new_store(None)
            .claim_batch(total as u32)
            .await
            .unwrap()
            .is_empty()
    );
}

pub async fn successor_waits_until_its_head_is_done_or_dead<F: Fixture>(fx: &F) {
    let store = fx.new_store(None);
    let topic = "orders.created";
    commit(
        fx,
        vec![
            event("A", 1, topic),
            event("B", 1, topic),
            event("A", 2, topic),
            event("A", 3, topic),
        ],
    )
    .await;

    let first = store.claim_batch(10).await.unwrap();
    assert_eq!(labels(&first), ["A:1", "B:1"]); // one head per aggregate
    assert!(store.claim_batch(10).await.unwrap().is_empty()); // A:2 waits behind the in-flight A:1

    // A failed head still blocks, and its retry comes before any successor.
    let a1 = first[0].id;
    store.mark_failed(a1, in_a_while(BACKOFF)).await.unwrap();
    assert!(store.claim_batch(10).await.unwrap().is_empty());
    assert_eq!(
        labels(&claim_eventually(&store, "A:1 retry").await),
        ["A:1"]
    );

    store.mark_done(&[a1]).await.unwrap();
    let second = store.claim_batch(10).await.unwrap();
    assert_eq!(labels(&second), ["A:2"]);

    // A dead head stops blocking: one poison event must not stall its aggregate.
    store.mark_dead(second[0].id).await.unwrap();
    assert_eq!(labels(&store.claim_batch(10).await.unwrap()), ["A:3"]);
}

pub async fn ordering_holds_across_concurrent_relays<F: Fixture>(fx: &F) {
    let aggregates = 4;
    let per_aggregate = 10; // enough claim/ack cycles to surface claim-vs-ack deadlocks
    // Interleaved, so no aggregate's rows are contiguous.
    let events: Vec<_> = (0..per_aggregate)
        .flat_map(|n| (0..aggregates).map(move |a| event(&format!("agg-{a}"), n, "orders.created")))
        .collect();
    let total = events.len();
    commit(fx, events).await;

    #[derive(Default)]
    struct Seen {
        claim_order: BTreeMap<String, Vec<i64>>,
        in_flight: HashSet<String>,
        overlaps: Vec<String>,
    }
    let seen = Mutex::new(Seen::default());
    let acked = AtomicUsize::new(0);
    let deadline = Instant::now() + Duration::from_secs(30);
    join_all((0..RELAYS).map(|_| async {
        let store = fx.new_store(None);
        while acked.load(Ordering::SeqCst) < total && Instant::now() < deadline {
            let batch = store.claim_batch(3).await.unwrap();
            {
                let mut s = seen.lock().unwrap();
                for r in &batch {
                    if !s.in_flight.insert(r.aggregate_id.clone()) {
                        s.overlaps.push(label(r));
                    }
                    s.claim_order
                        .entry(r.aggregate_id.clone())
                        .or_default()
                        .push(n_of(r));
                }
            }
            // "publish": keeps the rows in flight while other relays poll.
            tokio::time::sleep(Duration::from_millis(5)).await;
            // Leave the in-flight set before acking: once mark_done commits, the successor is fair game.
            {
                let mut s = seen.lock().unwrap();
                for r in &batch {
                    s.in_flight.remove(&r.aggregate_id);
                }
            }
            let ids: Vec<i64> = batch.iter().map(|r| r.id).collect();
            store.mark_done(&ids).await.unwrap();
            acked.fetch_add(batch.len(), Ordering::SeqCst);
        }
    }))
    .await;

    let seen = seen.into_inner().unwrap();
    assert!(seen.overlaps.is_empty(), "{:?}", seen.overlaps);
    assert_eq!(acked.load(Ordering::SeqCst), total);
    let in_enqueue_order: Vec<i64> = (0..per_aggregate).collect();
    for a in 0..aggregates {
        assert_eq!(seen.claim_order[&format!("agg-{a}")], in_enqueue_order);
    }
}

pub async fn reaper_reclaims_a_stuck_row<F: Fixture>(fx: &F) {
    commit(fx, vec![event("A", 1, "orders.created")]).await;
    let crashed = fx.new_store(Some(VISIBILITY_TIMEOUT));
    let survivor = fx.new_store(Some(VISIBILITY_TIMEOUT));

    let started = Instant::now();
    let claimed = crashed.claim_batch(10).await.unwrap(); // ...and that relay dies without acking
    assert_eq!(claimed.len(), 1);
    assert!(survivor.claim_batch(10).await.unwrap().is_empty()); // still inside the timeout

    let reclaimed = claim_eventually(&survivor, "the reaper to reclaim the row").await;
    // 100 ms of slack for millisecond-rounded timestamps.
    assert!(started.elapsed() >= VISIBILITY_TIMEOUT - Duration::from_millis(100));
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, claimed[0].id);
    assert_eq!(reclaimed[0].status, OutboxStatus::Processing);
    assert_eq!(n_of(&reclaimed[0]), 1);
    // The reclaim renews the lease, so the next poll does not steal it again.
    assert!(survivor.claim_batch(10).await.unwrap().is_empty());

    survivor.mark_done(&[claimed[0].id]).await.unwrap();
    assert_eq!(
        fx.read_row(claimed[0].id).await,
        Some((OutboxStatus::Done, F::ATTEMPTS_AFTER_RECLAIM))
    );
}

/// Fails every message on the poison topic and records what it was asked to publish.
#[derive(Clone, Default)]
struct FakePublisher {
    attempts: Arc<Mutex<Vec<(String, i64)>>>,
    dlq: Arc<Mutex<Vec<PublishableMessage>>>,
}

impl Publisher for FakePublisher {
    async fn connect(&self) -> Result<(), BoxError> {
        Ok(())
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        Ok(messages
            .iter()
            .map(|m| {
                if m.topic == "orders.dlq" {
                    self.dlq.lock().unwrap().push(m.clone());
                } else {
                    self.attempts
                        .lock()
                        .unwrap()
                        .push((m.topic.clone(), m.record_id));
                }
                let outcome = if m.topic == POISON_TOPIC {
                    Err(PublishError {
                        kind: PublishErrorKind::Retriable,
                        class: "TestError".into(),
                        message: "broker rejected the message".into(),
                    })
                } else {
                    Ok(())
                };
                PublishResult {
                    record_id: m.record_id,
                    outcome,
                }
            })
            .collect())
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        Ok(())
    }
}

pub async fn retry_then_dead_then_dlq<F: Fixture>(fx: &F) {
    commit(
        fx,
        vec![event("A", 1, POISON_TOPIC), event("A", 2, "orders.created")],
    )
    .await;

    let publisher = FakePublisher::default();
    let relay = Relay::new(fx.new_store(None), publisher.clone())
        .dlq_topic("orders.dlq")
        .retry(RetryConfig {
            max_attempts: 3,
            strategy: eventferry::BackoffStrategy::Fixed,
            base: BACKOFF,
            max: BACKOFF,
            jitter: false,
            ..RetryConfig::default()
        });
    let published = || async { relay.tick().await.unwrap() > 0 };

    assert_eq!(relay.tick().await.unwrap(), 1); // only the head: A:2 waits behind it
    let head_id = publisher.attempts.lock().unwrap()[0].1;
    assert_eq!(fx.read_row(head_id).await, Some((OutboxStatus::Failed, 1)));
    assert_eq!(relay.tick().await.unwrap(), 0); // backoff: not due yet

    until("publish attempt 2", published).await;
    assert_eq!(fx.read_row(head_id).await, Some((OutboxStatus::Failed, 2)));

    until("publish attempt 3", published).await; // budget exhausted: DLQ, then dead
    assert_eq!(fx.read_row(head_id).await, Some((OutboxStatus::Dead, 3)));
    {
        let dlq = publisher.dlq.lock().unwrap();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].topic, "orders.dlq");
        assert_eq!(dlq[0].record_id, head_id);
        assert_eq!(dlq[0].value, br#"{"n":1}"#);
    }

    // Dead is terminal and releases the aggregate: the successor publishes next.
    assert_eq!(relay.tick().await.unwrap(), 1);
    let attempts = publisher.attempts.lock().unwrap().clone();
    let topics: Vec<_> = attempts.iter().map(|(t, _)| t.as_str()).collect();
    assert_eq!(
        topics,
        [POISON_TOPIC, POISON_TOPIC, POISON_TOPIC, "orders.created"]
    );
    let successor = attempts.last().unwrap().1;
    assert_eq!(fx.read_row(successor).await, Some((OutboxStatus::Done, 0)));

    // Not even an aggressive reaper revives a dead row.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reaper = fx.new_store(Some(Duration::from_millis(1)));
    assert!(reaper.claim_batch(10).await.unwrap().is_empty());
}

pub async fn purge_done_removes_only_old_published_rows<F: Fixture>(fx: &F) {
    let store = fx.new_store(None);
    let names = ["processing", "failed", "dead", "done-1", "done-2"];
    commit(
        fx,
        names
            .iter()
            .zip(0..)
            .map(|(name, i)| event(name, i, "orders.created"))
            .collect(),
    )
    .await;
    let ids: BTreeMap<String, i64> = store
        .claim_batch(10)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.aggregate_id, r.id))
        .collect();
    let id = |name: &str| ids[name];
    commit(fx, vec![event("pending", 99, "orders.created")]).await;

    store
        .mark_failed(id("failed"), in_a_while(HOUR))
        .await
        .unwrap();
    store.mark_dead(id("dead")).await.unwrap();
    store
        .mark_done(&[id("done-1"), id("done-2")])
        .await
        .unwrap();

    assert_eq!(store.purge_done(HOUR, 1000).await.unwrap(), 0); // still inside retention

    // Let processed_at fall strictly behind "now" (millisecond-precision clocks).
    tokio::time::sleep(Duration::from_millis(250)).await;
    // Batch size 1 drives the batching loop.
    assert_eq!(store.purge_done(Duration::ZERO, 1).await.unwrap(), 2);

    assert_eq!(fx.read_row(id("done-1")).await, None);
    assert_eq!(fx.read_row(id("done-2")).await, None);
    for (name, status) in [
        ("processing", OutboxStatus::Processing),
        ("failed", OutboxStatus::Failed),
        ("dead", OutboxStatus::Dead),
    ] {
        assert_eq!(
            fx.read_row(id(name)).await.map(|r| r.0),
            Some(status),
            "{name}"
        );
    }
    let rest = store.claim_batch(10).await.unwrap();
    assert_eq!(
        rest.iter()
            .map(|r| r.aggregate_id.as_str())
            .collect::<Vec<_>>(),
        ["pending"]
    );
}

pub async fn dead_rows_are_never_revived<F: Fixture>(fx: &F) {
    commit(fx, vec![event("A", 1, "orders.created")]).await;
    let store = fx.new_store(None);
    let id = store.claim_batch(10).await.unwrap()[0].id;
    store.mark_dead(id).await.unwrap();

    // Not even an aggressive reaper revives a dead row.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let reaper = fx.new_store(Some(Duration::from_millis(1)));
    assert!(reaper.claim_batch(10).await.unwrap().is_empty());
    assert_eq!(fx.read_row(id).await, Some((OutboxStatus::Dead, 1)));
}
