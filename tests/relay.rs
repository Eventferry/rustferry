mod common;

use std::time::Duration;

use common::{MemoryStore, ScriptedPublisher, assert_due_in, err, ok, record};
use eventferry::{
    BackoffStrategy, BoxError, OutboxRecord, PublishErrorKind::*, Relay, RetryConfig, Serializer,
};

fn retry() -> RetryConfig {
    RetryConfig {
        strategy: BackoffStrategy::Fixed,
        base: Duration::from_millis(100),
        jitter: false,
        ..RetryConfig::default()
    }
}

type Script = Vec<Result<Vec<eventferry::PublishResult>, String>>;

fn fakes(records: Vec<OutboxRecord>, script: Script) -> (MemoryStore, ScriptedPublisher) {
    (MemoryStore::new(records), ScriptedPublisher::new(script))
}

/// A relay over clones of the fakes, so the test can inspect them afterwards.
fn relay(
    store: &MemoryStore,
    publisher: &ScriptedPublisher,
) -> Relay<MemoryStore, ScriptedPublisher> {
    Relay::new(store.clone(), publisher.clone()).retry(retry())
}

#[tokio::test]
async fn publishes_and_marks_done() {
    let (store, publisher) = fakes(vec![record(1, 0), record(2, 0)], vec![]);
    let r = relay(&store, &publisher);
    assert_eq!(r.tick().await.unwrap(), 2);
    assert_eq!(*store.done.lock().unwrap(), [1, 2]);
}

#[tokio::test]
async fn returns_zero_without_publishing_when_empty() {
    let (store, publisher) = fakes(vec![], vec![]);
    let r = relay(&store, &publisher);
    assert_eq!(r.tick().await.unwrap(), 0);
    assert!(publisher.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn partial_failure_is_split() {
    let (store, publisher) = fakes(
        vec![record(1, 0), record(2, 0)],
        vec![Ok(vec![ok(1), err(2, Retriable)])],
    );
    let r = relay(&store, &publisher);
    r.tick().await.unwrap();
    assert_eq!(*store.done.lock().unwrap(), [1]);
    let failed = store.failed.lock().unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0, 2);
}

#[tokio::test]
async fn retriable_schedules_the_backoff() {
    let (store, publisher) = fakes(vec![record(1, 0)], vec![Ok(vec![err(1, Retriable)])]);
    let r = relay(&store, &publisher);
    r.tick().await.unwrap();
    assert_due_in(store.failed.lock().unwrap()[0].1, 100);
}

#[tokio::test]
async fn exhausted_budget_goes_to_dlq_then_dead() {
    let (store, publisher) = fakes(vec![record(1, 4)], vec![Ok(vec![err(1, Retriable)])]);
    let r = relay(&store, &publisher).dlq_topic("orders.dlq");
    r.tick().await.unwrap();
    let sent = publisher.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].len(), 1);
    assert_eq!(sent[1][0].topic, "orders.dlq");
    assert_eq!(sent[1][0].headers["dlq-attempts"], "5");
    assert_eq!(*store.dead.lock().unwrap(), [1]);
    assert!(store.failed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn terminal_kinds_skip_retries() {
    for kind in [Fatal, Poison, Fenced] {
        let (store, publisher) = fakes(vec![record(1, 0)], vec![Ok(vec![err(1, kind)])]);
        let r = relay(&store, &publisher).dlq_topic("orders.dlq");
        r.tick().await.unwrap();
        assert_eq!(publisher.sent.lock().unwrap().len(), 2, "{kind:?}");
        assert_eq!(*store.dead.lock().unwrap(), [1], "{kind:?}");
        assert!(store.failed.lock().unwrap().is_empty(), "{kind:?}");
    }
}

#[tokio::test]
async fn dead_without_dlq_topic_is_parked() {
    let (store, publisher) = fakes(vec![record(1, 0)], vec![Ok(vec![err(1, Fatal)])]);
    let r = relay(&store, &publisher);
    r.tick().await.unwrap();
    assert_eq!(publisher.sent.lock().unwrap().len(), 1);
    assert_eq!(*store.dead.lock().unwrap(), [1]);
}

#[tokio::test]
async fn dlq_failure_keeps_the_record_retryable() {
    let dlq_replies = [Ok(vec![err(1, Retriable)]), Err("broker down".to_string())];
    for dlq_reply in dlq_replies {
        let (store, publisher) =
            fakes(vec![record(1, 0)], vec![Ok(vec![err(1, Fatal)]), dlq_reply]);
        let r = relay(&store, &publisher).dlq_topic("orders.dlq");
        r.tick().await.unwrap();
        assert!(store.dead.lock().unwrap().is_empty());
        let failed = store.failed.lock().unwrap();
        assert_eq!(failed[0].0, 1);
        assert_due_in(failed[0].1, 30_000);
    }
}

#[tokio::test]
async fn backpressure_requeues_without_attempts() {
    let (store, publisher) = fakes(vec![record(1, 0)], vec![Ok(vec![err(1, Backpressure)])]);
    let r = relay(&store, &publisher);
    r.tick().await.unwrap();
    let requeued = store.requeued.lock().unwrap();
    assert_eq!(requeued[0].0, 1);
    assert_due_in(requeued[0].1, 1_000);
    assert!(store.failed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn quota_stretches_the_delay() {
    let (store, publisher) = fakes(vec![record(1, 0)], vec![Ok(vec![err(1, Quota)])]);
    let r = relay(&store, &publisher);
    r.tick().await.unwrap();
    assert_due_in(store.failed.lock().unwrap()[0].1, 500);
}

struct FailsOnFirst;

impl Serializer for FailsOnFirst {
    fn content_type(&self) -> &str {
        "application/x-test"
    }

    async fn serialize(&self, record: &OutboxRecord) -> Result<Vec<u8>, BoxError> {
        if record.id == 1 {
            return Err("cannot encode".into());
        }
        Ok(b"x".to_vec())
    }
}

#[tokio::test]
async fn unserializable_record_does_not_block_its_batch() {
    let (store, publisher) = fakes(vec![record(1, 0), record(2, 0)], vec![]);
    let r = relay(&store, &publisher)
        .dlq_topic("orders.dlq")
        .serializer(FailsOnFirst);
    r.tick().await.unwrap();
    let sent = publisher.sent.lock().unwrap();
    assert_eq!(sent[0].len(), 1);
    assert_eq!(sent[0][0].record_id, 2);
    assert_eq!(*store.done.lock().unwrap(), [2]);
    assert_eq!(sent[1][0].topic, "orders.dlq");
    assert_eq!(sent[1][0].value, br#"{"id":1}"#);
    assert_eq!(sent[1][0].headers["content-type"], "application/json");
    assert_eq!(*store.dead.lock().unwrap(), [1]);
}

#[tokio::test]
async fn successes_are_marked_before_failures() {
    let store = MemoryStore::with_failing_mark_failed(vec![record(1, 0), record(2, 0)]);
    let publisher = ScriptedPublisher::new(vec![Ok(vec![err(1, Retriable), ok(2)])]);
    let r = Relay::new(store.clone(), publisher).retry(retry());
    assert!(r.tick().await.is_err());
    assert_eq!(*store.done.lock().unwrap(), [2]);
}

#[test]
fn relay_and_its_tick_future_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let (store, publisher) = fakes(vec![], vec![]);
    let r = relay(&store, &publisher);
    assert_send_sync(&r);
    assert_send(&r.tick());
}

#[tokio::test]
async fn dead_letter_copies_go_out_in_one_call() {
    let (store, publisher) = fakes(
        vec![record(1, 0), record(2, 0)],
        vec![
            Ok(vec![err(1, Fatal), err(2, Fatal)]),
            Ok(vec![ok(1), err(2, Retriable)]),
        ],
    );
    let r = relay(&store, &publisher).dlq_topic("orders.dlq");
    r.tick().await.unwrap();
    let sent = publisher.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].len(), 2);
    assert_eq!(*store.dead.lock().unwrap(), [1]);
    let failed = store.failed.lock().unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0, 2);
    assert_due_in(failed[0].1, 30_000);
}
