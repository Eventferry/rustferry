//! Fakes shared by the relay tests.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use eventferry::{
    BoxError, OutboxRecord, OutboxStatus, PublishError, PublishErrorKind, PublishResult,
    PublishableMessage,
};

pub fn record(id: i64, attempts: i32) -> OutboxRecord {
    OutboxRecord {
        id,
        message_id: format!("m{id}"),
        topic: "orders".into(),
        aggregate_type: "order".into(),
        aggregate_id: format!("o{id}"),
        key: None,
        payload: serde_json::json!({ "id": id }),
        headers: BTreeMap::new(),
        trace_id: None,
        status: OutboxStatus::Processing,
        attempts,
        next_retry_at: None,
        created_at: Utc::now(),
        processed_at: None,
    }
}

pub fn ok(id: i64) -> PublishResult {
    PublishResult {
        record_id: id,
        outcome: Ok(()),
    }
}

pub fn err(id: i64, kind: PublishErrorKind) -> PublishResult {
    PublishResult {
        record_id: id,
        outcome: Err(PublishError {
            kind,
            class: "TestError".into(),
            message: "boom".into(),
        }),
    }
}

/// Asserts `at` is within 50 ms of `ms` milliseconds from now.
pub fn assert_due_in(at: DateTime<Utc>, ms: i64) {
    let skew = (at - (Utc::now() + Duration::milliseconds(ms))).num_milliseconds();
    assert!(skew.abs() <= 50, "due {skew} ms away from now + {ms} ms");
}

/// Hands out its records `limit` at a time. Records every ack call.
/// Clones share state, so a test keeps a handle after moving one into the relay.
#[derive(Clone)]
pub struct MemoryStore(Arc<StoreState>);

impl Deref for MemoryStore {
    type Target = StoreState;
    fn deref(&self) -> &StoreState {
        &self.0
    }
}

#[derive(Default)]
pub struct StoreState {
    queue: Mutex<Vec<OutboxRecord>>,
    pub claims: AtomicUsize,
    /// How many of the first claims fail.
    pub failing_claims: AtomicUsize,
    /// Each claim takes its rows, then waits this long before returning them.
    pub claim_delay: StdDuration,
    pub done: Mutex<Vec<i64>>,
    pub failed: Mutex<Vec<(i64, DateTime<Utc>)>>,
    pub dead: Mutex<Vec<i64>>,
    pub requeued: Mutex<Vec<(i64, DateTime<Utc>)>>,
    pub fail_mark_failed: bool,
}

impl MemoryStore {
    pub fn new(records: Vec<OutboxRecord>) -> Self {
        Self::build(records, |_| {})
    }

    pub fn with_failing_mark_failed(records: Vec<OutboxRecord>) -> Self {
        Self::build(records, |s| s.fail_mark_failed = true)
    }

    pub fn with_failing_first_claim(records: Vec<OutboxRecord>) -> Self {
        Self::build(records, |s| *s.failing_claims.get_mut() = 1)
    }

    /// Every claim takes `delay`, then fails.
    pub fn with_failing_claims(delay: StdDuration) -> Self {
        Self::build(vec![], |s| {
            *s.failing_claims.get_mut() = usize::MAX;
            s.claim_delay = delay;
        })
    }

    pub fn with_claim_delay(records: Vec<OutboxRecord>, delay: StdDuration) -> Self {
        Self::build(records, |s| s.claim_delay = delay)
    }

    pub fn push(&self, record: OutboxRecord) {
        self.queue.lock().unwrap().push(record);
    }

    fn build(records: Vec<OutboxRecord>, configure: impl FnOnce(&mut StoreState)) -> Self {
        let mut state = StoreState {
            queue: Mutex::new(records),
            ..StoreState::default()
        };
        configure(&mut state);
        Self(Arc::new(state))
    }
}

impl eventferry::OutboxStore for MemoryStore {
    async fn claim_batch(&self, limit: u32) -> Result<Vec<OutboxRecord>, BoxError> {
        self.claims.fetch_add(1, Ordering::SeqCst);
        let failing = self.failing_claims.load(Ordering::SeqCst);
        if failing > 0 {
            self.failing_claims.store(failing - 1, Ordering::SeqCst);
            tokio::time::sleep(self.claim_delay).await;
            return Err("claim down".into());
        }
        let batch = {
            let mut queue = self.queue.lock().unwrap();
            let n = queue.len().min(limit as usize);
            queue.drain(..n).collect()
        };
        tokio::time::sleep(self.claim_delay).await;
        Ok(batch)
    }

    async fn mark_done(&self, ids: &[i64]) -> Result<(), BoxError> {
        self.done.lock().unwrap().extend_from_slice(ids);
        Ok(())
    }

    async fn mark_failed(&self, id: i64, retry_at: DateTime<Utc>) -> Result<(), BoxError> {
        if self.fail_mark_failed {
            return Err("mark_failed down".into());
        }
        self.failed.lock().unwrap().push((id, retry_at));
        Ok(())
    }

    async fn mark_dead(&self, id: i64) -> Result<(), BoxError> {
        self.dead.lock().unwrap().push(id);
        Ok(())
    }

    async fn requeue(&self, id: i64, retry_at: DateTime<Utc>) -> Result<(), BoxError> {
        self.requeued.lock().unwrap().push((id, retry_at));
        Ok(())
    }
}

/// Answers each `publish` call with the next scripted reply; once the script is
/// spent it reports every message as published.
/// Clones share state, like [`MemoryStore`].
#[derive(Clone)]
pub struct ScriptedPublisher(Arc<PublisherState>);

impl Deref for ScriptedPublisher {
    type Target = PublisherState;
    fn deref(&self) -> &PublisherState {
        &self.0
    }
}

pub struct PublisherState {
    script: Mutex<std::collections::VecDeque<Result<Vec<PublishResult>, BoxError>>>,
    pub sent: Mutex<Vec<Vec<PublishableMessage>>>,
    pub connects: AtomicUsize,
    pub disconnects: AtomicUsize,
    fail_connect: bool,
    fail_disconnect: bool,
    /// Every `publish` waits this long before answering.
    delay: StdDuration,
}

impl ScriptedPublisher {
    pub fn new(script: Vec<Result<Vec<PublishResult>, BoxError>>) -> Self {
        Self::build(script, |_| {})
    }

    pub fn failing_connect() -> Self {
        Self::build(vec![], |s| s.fail_connect = true)
    }

    pub fn failing_disconnect() -> Self {
        Self::build(vec![], |s| s.fail_disconnect = true)
    }

    pub fn fenced_and_failing_disconnect() -> Self {
        let fence = err(0, PublishErrorKind::Fenced).outcome.unwrap_err();
        Self::build(vec![Err(fence.into())], |s| s.fail_disconnect = true)
    }

    pub fn with_delay(delay: StdDuration) -> Self {
        Self::build(vec![], |s| s.delay = delay)
    }

    fn build(
        script: Vec<Result<Vec<PublishResult>, BoxError>>,
        configure: impl FnOnce(&mut PublisherState),
    ) -> Self {
        let mut state = PublisherState {
            script: Mutex::new(script.into()),
            sent: Mutex::default(),
            connects: AtomicUsize::default(),
            disconnects: AtomicUsize::default(),
            fail_connect: false,
            fail_disconnect: false,
            delay: StdDuration::ZERO,
        };
        configure(&mut state);
        Self(Arc::new(state))
    }
}

impl eventferry::Publisher for ScriptedPublisher {
    async fn connect(&self) -> Result<(), BoxError> {
        self.connects.fetch_add(1, Ordering::SeqCst);
        if self.fail_connect {
            return Err("connect down".into());
        }
        Ok(())
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        self.sent.lock().unwrap().push(messages.to_vec());
        tokio::time::sleep(self.delay).await;
        match self.script.lock().unwrap().pop_front() {
            Some(reply) => reply,
            None => Ok(messages.iter().map(|m| ok(m.record_id)).collect()),
        }
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        self.disconnects.fetch_add(1, Ordering::SeqCst);
        if self.fail_disconnect {
            return Err("disconnect down".into());
        }
        Ok(())
    }
}

/// What `scenario` logs, from `debug` up. It runs twice: `tracing` caches for the whole process
/// whether a log statement is enabled, and another test may reach one first with no subscriber. The
/// first run registers every statement, so that the subscriber of the second one is asked about it.
pub async fn logs_of(scenario: impl AsyncFn()) -> String {
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    scenario().await;
    let logs = Buffer::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    scenario().await;
    drop(guard);
    let logs = logs.0.lock().unwrap().clone();
    String::from_utf8(logs).unwrap()
}
