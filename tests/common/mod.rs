//! Fakes shared by the relay tests.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};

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

/// Hands out its records on the first claim, then nothing. Records every ack call.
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
    pub done: Mutex<Vec<i64>>,
    pub failed: Mutex<Vec<(i64, DateTime<Utc>)>>,
    pub dead: Mutex<Vec<i64>>,
    pub requeued: Mutex<Vec<(i64, DateTime<Utc>)>>,
    pub fail_mark_failed: bool,
}

impl MemoryStore {
    pub fn new(records: Vec<OutboxRecord>) -> Self {
        Self::build(records, false)
    }

    pub fn with_failing_mark_failed(records: Vec<OutboxRecord>) -> Self {
        Self::build(records, true)
    }

    fn build(records: Vec<OutboxRecord>, fail_mark_failed: bool) -> Self {
        Self(Arc::new(StoreState {
            queue: Mutex::new(records),
            fail_mark_failed,
            ..StoreState::default()
        }))
    }
}

impl eventferry::OutboxStore for MemoryStore {
    async fn claim_batch(&self, _limit: u32) -> Result<Vec<OutboxRecord>, BoxError> {
        Ok(std::mem::take(&mut *self.queue.lock().unwrap()))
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
    script: Mutex<std::collections::VecDeque<Result<Vec<PublishResult>, String>>>,
    pub sent: Mutex<Vec<Vec<PublishableMessage>>>,
}

impl ScriptedPublisher {
    pub fn new(script: Vec<Result<Vec<PublishResult>, String>>) -> Self {
        Self(Arc::new(PublisherState {
            script: Mutex::new(script.into()),
            sent: Mutex::default(),
        }))
    }
}

impl eventferry::Publisher for ScriptedPublisher {
    async fn connect(&self) -> Result<(), BoxError> {
        Ok(())
    }

    async fn publish(
        &self,
        messages: &[PublishableMessage],
    ) -> Result<Vec<PublishResult>, BoxError> {
        self.sent.lock().unwrap().push(messages.to_vec());
        match self.script.lock().unwrap().pop_front() {
            Some(reply) => reply.map_err(Into::into),
            None => Ok(messages.iter().map(|m| ok(m.record_id)).collect()),
        }
    }

    async fn disconnect(&self) -> Result<(), BoxError> {
        Ok(())
    }
}
