mod common;

use std::future::pending;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, oneshot};

use common::{MemoryStore, ScriptedPublisher, assert_due_in, err, logs_of, ok, record};
use eventferry::{
    BackoffStrategy, BoxError, OutboxRecord, PublishError, PublishErrorKind::*, PublishResult,
    PublishableMessage, Publisher, Relay, RelayHooks, RetryConfig, Serializer, WakeSource,
};

fn retry() -> RetryConfig {
    RetryConfig {
        strategy: BackoffStrategy::Fixed,
        base: Duration::from_millis(100),
        jitter: false,
        ..RetryConfig::default()
    }
}

type Script = Vec<Result<Vec<eventferry::PublishResult>, BoxError>>;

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
    for kind in [Fatal, Poison] {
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
    let dlq_replies = [Ok(vec![err(1, Retriable)]), Err("broker down".into())];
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
    assert_send(&relay(&store, &publisher).run_until(async {}));
    assert_send(&relay(&store, &publisher).run());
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

#[tokio::test]
async fn batch_publish_error_acknowledges_nothing() {
    let (store, publisher) = fakes(
        vec![record(1, 0), record(2, 0)],
        vec![Err("broker down".into())],
    );
    let r = relay(&store, &publisher);
    assert!(r.tick().await.is_err());
    assert!(store.done.lock().unwrap().is_empty());
    assert!(store.failed.lock().unwrap().is_empty());
    assert!(store.dead.lock().unwrap().is_empty());
    assert!(store.requeued.lock().unwrap().is_empty());
}

/// The error of a `publish` that is fenced as a whole.
fn fenced() -> BoxError {
    err(0, Fenced).outcome.unwrap_err().into()
}

fn assert_fence(error: &BoxError) {
    let kind = error.downcast_ref::<PublishError>().map(|e| e.kind);
    assert_eq!(kind, Some(Fenced), "{error}");
}

#[tokio::test]
async fn a_fence_keeps_its_records_and_is_returned() {
    // Record 2 is on its last attempt: a fence must not use it up.
    let (store, publisher) = fakes(
        vec![
            record(1, 0),
            record(2, 4),
            record(3, 0),
            record(4, 0),
            record(5, 0),
        ],
        vec![Ok(vec![
            ok(1),
            err(2, Fenced),
            err(3, Retriable),
            err(4, Fatal),
            err(5, Fenced),
        ])],
    );
    let events = Events::default();
    let r = relay(&store, &publisher)
        .dlq_topic("orders.dlq")
        .hooks(events.clone());
    assert_fence(&r.tick().await.unwrap_err());

    let requeued = store.requeued.lock().unwrap();
    assert_eq!(requeued.iter().map(|r| r.0).collect::<Vec<_>>(), [2, 5]);
    assert_due_in(requeued[0].1, 1_000);
    // Everything else is acknowledged as always.
    assert_eq!(*store.done.lock().unwrap(), [1]);
    let failed = store.failed.lock().unwrap();
    assert_eq!(failed.iter().map(|r| r.0).collect::<Vec<_>>(), [3]);
    assert_eq!(*store.dead.lock().unwrap(), [4]);
    let sent = publisher.sent.lock().unwrap();
    let copies: Vec<_> = sent[1].iter().map(|m| m.record_id).collect();
    assert_eq!((sent.len(), copies), (2, vec![4]));
    assert_eq!(
        events.all(),
        [
            "claimed:5",
            "published:1",
            "failed:2:true",
            "failed:3:true",
            "failed:5:true",
            "failed:4:false",
            "dead:4"
        ]
    );
}

#[tokio::test]
async fn a_publish_fenced_as_a_whole_keeps_every_record() {
    let (store, publisher) = fakes(vec![record(1, 0), record(2, 4)], vec![Err(fenced())]);
    let r = relay(&store, &publisher).dlq_topic("orders.dlq");
    assert_fence(&r.tick().await.unwrap_err());
    let requeued = store.requeued.lock().unwrap();
    assert_eq!(requeued.iter().map(|r| r.0).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(publisher.sent.lock().unwrap().len(), 1);
    assert!(store.failed.lock().unwrap().is_empty());
    assert!(store.dead.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_fence_on_the_dead_letter_copies_is_returned_too() {
    for copies in [Ok(vec![err(1, Fenced)]), Err(fenced())] {
        let (store, publisher) = fakes(
            vec![record(1, 0), record(2, 0)],
            vec![Ok(vec![err(1, Fatal), ok(2)]), copies],
        );
        let r = relay(&store, &publisher).dlq_topic("orders.dlq");
        assert_fence(&r.tick().await.unwrap_err());
        // The record itself failed, so it is acknowledged like any other without its copy.
        assert_eq!(*store.done.lock().unwrap(), [2]);
        assert_due_in(store.failed.lock().unwrap()[0].1, 30_000);
        assert!(store.dead.lock().unwrap().is_empty());
    }
}

/// `record` with a payload that must never show up in a log.
fn secret(id: i64, attempts: i32) -> OutboxRecord {
    let mut record = record(id, attempts);
    record.payload = serde_json::json!({ "card": "4111-1111" });
    record
}

#[tokio::test]
async fn every_failure_is_logged_without_hooks() {
    for dlq in [false, true] {
        let logs = logs_of(async || {
            // Records 1 and 3 are tried again, 2 without a counted attempt; 4 and 5 are given up.
            let (store, publisher) = fakes(
                (1..=6)
                    .map(|id| secret(id, if id == 5 { 4 } else { 0 }))
                    .collect(),
                vec![Ok(vec![
                    err(1, Retriable),
                    err(2, Backpressure),
                    err(3, Quota),
                    err(4, Poison),
                    err(5, Retriable),
                ])],
            );
            let mut r = relay(&store, &publisher);
            if dlq {
                r = r.dlq_topic("orders.dlq");
            }
            r.tick().await.unwrap();
        })
        .await;

        let failed = |id, attempts, kind, will_retry| {
            format!(
                " WARN eventferry::relay: publishing an event failed record_id={id} message_id=m{id} \
                 topic=orders attempts={attempts} kind={kind} class=TestError error=boom \
                 will_retry={will_retry}"
            )
        };
        let dead = |id, attempts, kind| {
            format!(
                "ERROR eventferry::relay: event marked dead record_id={id} message_id=m{id} \
                 topic=orders attempts={attempts} kind={kind} class=TestError error=boom \
                 dead_letter_copy={dlq}"
            )
        };
        let expected = [
            " WARN eventferry::relay: the publisher returned no result for an event; its row stays \
             claimed until the claim timeout record_id=6 message_id=m6 topic=orders"
                .to_string(),
            failed(1, 1, "Retriable", true),
            failed(2, 0, "Backpressure", true),
            failed(3, 1, "Quota", true),
            failed(4, 1, "Poison", false),
            dead(4, 1, "Poison"),
            failed(5, 5, "Retriable", false),
            dead(5, 5, "Retriable"),
        ];
        assert_eq!(logs.lines().collect::<Vec<_>>(), expected, "dlq {dlq}");
        assert!(!logs.contains("4111"), "{logs}");
    }
}

#[tokio::test]
async fn a_batch_size_of_zero_counts_as_one() {
    let (store, publisher) = fakes(vec![record(1, 0), record(2, 0)], vec![]);
    let r = relay(&store, &publisher).batch_size(0);
    assert_eq!(r.tick().await.unwrap(), 1);
}

#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<String>>>);

impl Events {
    fn push(&self, event: String) {
        self.0.lock().unwrap().push(event);
    }
    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl RelayHooks for Events {
    fn on_batch_claimed(&self, count: usize) {
        self.push(format!("claimed:{count}"));
    }
    fn on_published(&self, record: &OutboxRecord) {
        self.push(format!("published:{}", record.id));
    }
    fn on_failed(&self, record: &OutboxRecord, _: &PublishError, will_retry: bool) {
        self.push(format!("failed:{}:{will_retry}", record.id));
    }
    fn on_dead(&self, record: &OutboxRecord, _: &PublishError) {
        self.push(format!("dead:{}", record.id));
    }
    fn on_error(&self, _: &BoxError) {
        self.push("error".into());
    }
}

#[tokio::test]
async fn hooks_report_every_outcome() {
    let (store, publisher) = fakes(
        vec![record(1, 0), record(2, 0), record(3, 0)],
        vec![Ok(vec![ok(1), err(2, Retriable), err(3, Fatal)])],
    );
    let events = Events::default();
    relay(&store, &publisher)
        .hooks(events.clone())
        .tick()
        .await
        .unwrap();
    assert_eq!(
        events.all(),
        [
            "claimed:3",
            "published:1",
            "failed:2:true",
            "failed:3:false",
            "dead:3"
        ]
    );
}

/// Hands the wake handle to the test, then idles like a source that never fires by itself.
struct HandOver(oneshot::Sender<Arc<Notify>>);

impl WakeSource for HandOver {
    async fn run(self, wake: Arc<Notify>) {
        let _ = self.0.send(wake);
        pending::<()>().await;
    }
}

/// Runs the relay in the background; `stop` ends it and returns its result.
struct Running {
    stop: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<Result<(), BoxError>>,
}

fn spawn<P: Publisher + 'static>(relay: Relay<MemoryStore, P>) -> Running {
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(relay.run_until(async {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

impl Running {
    async fn stop(self) -> Result<(), BoxError> {
        let _ = self.stop.send(());
        self.handle.await.unwrap()
    }
}

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);

#[tokio::test(start_paused = true)]
async fn drains_then_disconnects_on_shutdown() {
    let (store, publisher) = fakes(vec![record(1, 0), record(2, 0), record(3, 0)], vec![]);
    let running = spawn(relay(&store, &publisher));
    tokio::time::sleep(SECOND).await;
    running.stop().await.unwrap();
    assert_eq!(*store.done.lock().unwrap(), [1, 2, 3]);
    assert_eq!(publisher.connects.load(SeqCst), 1);
    assert_eq!(publisher.disconnects.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn connect_failure_is_returned() {
    let store = MemoryStore::new(vec![record(1, 0)]);
    let publisher = ScriptedPublisher::failing_connect();
    let result = relay(&store, &publisher).run_until(pending()).await;
    assert_eq!(result.unwrap_err().to_string(), "connect down");
    assert_eq!(store.claims.load(SeqCst), 0);
    assert_eq!(publisher.disconnects.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_connect_is_logged() {
    let logs = logs_of(async || {
        let store = MemoryStore::new(vec![]);
        let publisher = ScriptedPublisher::failing_connect();
        let result = relay(&store, &publisher).run_until(pending()).await;
        assert!(result.is_err());
    })
    .await;
    assert_eq!(
        logs,
        "ERROR eventferry::relay: the relay could not connect its publisher and stops \
         error=connect down\n"
    );
}

#[tokio::test(start_paused = true)]
async fn disconnect_failure_is_returned() {
    let store = MemoryStore::new(vec![]);
    let publisher = ScriptedPublisher::failing_disconnect();
    let result = relay(&store, &publisher).run_until(async {}).await;
    assert_eq!(result.unwrap_err().to_string(), "disconnect down");
}

#[tokio::test(start_paused = true)]
async fn store_error_is_reported_and_the_loop_continues() {
    let store = MemoryStore::with_failing_first_claim(vec![record(1, 0)]);
    let publisher = ScriptedPublisher::new(vec![]);
    let events = Events::default();
    let running = spawn(relay(&store, &publisher).hooks(events.clone()));
    tokio::time::sleep(SECOND).await;
    running.stop().await.unwrap();
    assert_eq!(events.all(), ["error", "claimed:1", "published:1"]);
    assert_eq!(*store.done.lock().unwrap(), [1]);
}

#[tokio::test(start_paused = true)]
async fn wake_beats_a_long_poll_interval() {
    let (store, publisher) = fakes(vec![], vec![]);
    let (tx, rx) = oneshot::channel();
    let running = spawn(
        relay(&store, &publisher)
            .poll_interval(HOUR)
            .wake_source(HandOver(tx)),
    );
    let wake = rx.await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    store.push(record(1, 0));
    wake.notify_one();
    tokio::time::sleep(SECOND).await;
    assert_eq!(*store.done.lock().unwrap(), [1]);
    running.stop().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn wake_during_a_tick_is_not_lost() {
    let store = MemoryStore::with_claim_delay(vec![], Duration::from_millis(500));
    let publisher = ScriptedPublisher::new(vec![]);
    let (tx, rx) = oneshot::channel();
    let running = spawn(
        relay(&store, &publisher)
            .poll_interval(HOUR)
            .wake_source(HandOver(tx)),
    );
    let wake = rx.await.unwrap();
    // The first claim is already under way and finds nothing; the wake arrives meanwhile.
    tokio::time::sleep(Duration::from_millis(100)).await;
    store.push(record(1, 0));
    wake.notify_one();
    tokio::time::sleep(SECOND + Duration::from_millis(200)).await;
    assert_eq!(*store.done.lock().unwrap(), [1]);
    running.stop().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_interrupts_the_idle_wait() {
    let (store, publisher) = fakes(vec![], vec![]);
    let running = spawn(relay(&store, &publisher).poll_interval(HOUR));
    tokio::time::sleep(Duration::from_millis(10)).await;
    let result = tokio::time::timeout(SECOND, running.stop()).await;
    result
        .expect("shutdown must not wait for the poll interval")
        .unwrap();
    assert_eq!(publisher.disconnects.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_mid_batch_finishes_the_batch() {
    let store = MemoryStore::new(vec![record(1, 0), record(2, 0)]);
    let publisher = ScriptedPublisher::with_delay(Duration::from_millis(500));
    let running = spawn(relay(&store, &publisher));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(publisher.sent.lock().unwrap().len(), 1);
    running.stop().await.unwrap();
    assert_eq!(*store.done.lock().unwrap(), [1, 2]);
    assert_eq!(publisher.disconnects.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_is_noticed_between_non_empty_ticks() {
    let backlog = (1..=1000).map(|id| record(id, 0)).collect();
    let store = MemoryStore::new(backlog);
    let publisher = ScriptedPublisher::with_delay(Duration::from_millis(10));
    let running = spawn(relay(&store, &publisher).batch_size(1));
    tokio::time::sleep(Duration::from_millis(100)).await;
    running.stop().await.unwrap();
    let done = store.done.lock().unwrap().len();
    assert!((1..1000).contains(&done), "done {done}");
}

#[tokio::test(start_paused = true)]
async fn a_store_that_keeps_failing_does_not_spin() {
    let store = MemoryStore::with_failing_claims(Duration::from_millis(1));
    let publisher = ScriptedPublisher::new(vec![]);
    let running = spawn(Relay::new(store.clone(), publisher));
    tokio::time::sleep(SECOND).await;
    running.stop().await.unwrap();
    // One claim at once, then one per poll interval of 200 ms.
    let claims = store.claims.load(SeqCst);
    assert!((4..=6).contains(&claims), "claims {claims}");
}

/// Logs when it starts and when it is dropped; it then stays pending or returns, per `stays`.
struct Traced {
    log: Events,
    stays: bool,
}

struct DropLog(Events);

impl Drop for DropLog {
    fn drop(&mut self) {
        self.0.push("wake:dropped".into());
    }
}

impl WakeSource for Traced {
    async fn run(self, _: Arc<Notify>) {
        let _dropped = DropLog(self.log.clone());
        self.log.push("wake:started".into());
        if self.stays {
            pending::<()>().await;
        }
    }
}

/// Logs `disconnect`, after a pause so that `connect` really yields.
struct Probe {
    inner: ScriptedPublisher,
    log: Events,
}

impl Publisher for Probe {
    async fn connect(&self) -> Result<(), BoxError> {
        tokio::time::sleep(Duration::from_millis(10)).await;
        self.inner.connect().await
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        self.inner.publish(messages).await
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        self.log.push("disconnect".into());
        self.inner.disconnect().await
    }
}

fn probed(inner: ScriptedPublisher, log: &Events) -> Probe {
    Probe {
        inner,
        log: log.clone(),
    }
}

#[tokio::test(start_paused = true)]
async fn aborting_run_drops_the_wake_source() {
    let log = Events::default();
    let source = Traced {
        log: log.clone(),
        stays: true,
    };
    let relay =
        Relay::new(MemoryStore::new(vec![]), ScriptedPublisher::new(vec![])).wake_source(source);
    let handle = tokio::spawn(relay.run());
    tokio::time::sleep(SECOND).await;
    assert_eq!(log.all(), ["wake:started"]);

    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(log.all(), ["wake:started", "wake:dropped"]);
}

#[tokio::test(start_paused = true)]
async fn the_wake_source_stops_before_the_publisher_disconnects() {
    let log = Events::default();
    let source = Traced {
        log: log.clone(),
        stays: true,
    };
    let publisher = probed(ScriptedPublisher::new(vec![]), &log);
    let running = spawn(Relay::new(MemoryStore::new(vec![]), publisher).wake_source(source));
    tokio::time::sleep(SECOND).await;
    running.stop().await.unwrap();
    assert_eq!(log.all(), ["wake:started", "wake:dropped", "disconnect"]);
}

#[tokio::test(start_paused = true)]
async fn the_wake_source_is_not_started_after_a_failed_connect() {
    let log = Events::default();
    let source = Traced {
        log: log.clone(),
        stays: true,
    };
    let publisher = probed(ScriptedPublisher::failing_connect(), &log);
    let relay = Relay::new(MemoryStore::new(vec![]), publisher).wake_source(source);
    assert!(relay.run_until(pending()).await.is_err());
    tokio::time::sleep(SECOND).await;
    assert!(log.all().is_empty(), "{:?}", log.all());
}

#[tokio::test(start_paused = true)]
async fn polling_continues_after_the_wake_source_returned() {
    let log = Events::default();
    let source = Traced {
        log: log.clone(),
        stays: false,
    };
    let (store, publisher) = fakes(vec![], vec![]);
    let running = spawn(relay(&store, &publisher).wake_source(source));
    tokio::time::sleep(SECOND).await;
    assert_eq!(log.all(), ["wake:started", "wake:dropped"]);

    store.push(record(1, 0));
    tokio::time::sleep(SECOND).await;
    assert_eq!(*store.done.lock().unwrap(), [1]);
    running.stop().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_fence_ends_the_loop() {
    let logs = logs_of(async || {
        let log = Events::default();
        let source = Traced {
            log: log.clone(),
            stays: true,
        };
        // The claim takes a moment, so that the wake source gets to start.
        let delay = Duration::from_millis(10);
        let store = MemoryStore::with_claim_delay(vec![record(1, 0), record(2, 0)], delay);
        let inner = ScriptedPublisher::new(vec![Err(fenced())]);
        let relay = Relay::new(store.clone(), probed(inner, &log))
            .batch_size(1)
            .hooks(log.clone())
            .wake_source(source);
        let result = tokio::time::timeout(HOUR, relay.run_until(pending())).await;

        assert_fence(&result.expect("a fence ends the relay").unwrap_err());
        assert_eq!(store.claims.load(SeqCst), 1);
        assert_eq!(
            log.all(),
            [
                "wake:started",
                "claimed:1",
                "failed:1:true",
                "error",
                "wake:dropped",
                "disconnect"
            ]
        );
    })
    .await;
    let line = logs.lines().find(|l| l.starts_with("ERROR"));
    let line = line.unwrap_or_else(|| panic!("no error in {logs}"));
    for advice in ["transactional_id", "auto_recover_from_fence", "error=boom"] {
        assert!(line.contains(advice), "{line}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_fence_is_returned_even_if_the_disconnect_fails() {
    let (store, publisher) = (
        MemoryStore::new(vec![record(1, 0)]),
        ScriptedPublisher::fenced_and_failing_disconnect(),
    );
    let running = relay(&store, &publisher).run_until(pending());
    let result = tokio::time::timeout(HOUR, running).await;
    assert_fence(&result.expect("a fence ends the relay").unwrap_err());
    assert_eq!(publisher.disconnects.load(SeqCst), 1);
}
