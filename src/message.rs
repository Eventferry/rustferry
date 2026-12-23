use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat, Utc};

use crate::traits::Serializer;
use crate::types::{BoxError, OutboxRecord, PublishError, PublishableMessage};

/// Renders a record into the message handed to the publisher. The standard
/// headers override same-named entries from the record.
pub async fn build_publishable<Z: Serializer>(
    record: &OutboxRecord,
    serializer: &Z,
) -> Result<PublishableMessage, BoxError> {
    let value = serializer.serialize(record).await?;
    let mut headers = record.headers.clone();
    for (k, v) in [
        ("content-type", serializer.content_type()),
        ("message-id", &record.message_id),
        ("aggregate-type", &record.aggregate_type),
        ("aggregate-id", &record.aggregate_id),
    ] {
        headers.insert(k.into(), v.into());
    }
    if let Some(trace) = record.trace_id.as_deref().filter(|t| !t.is_empty()) {
        headers.insert("trace-id".into(), trace.into());
    }
    Ok(PublishableMessage {
        topic: record.topic.clone(),
        key: record
            .key
            .clone()
            .unwrap_or_else(|| record.aggregate_id.clone()),
        value,
        headers,
        record_id: record.id,
        message_id: record.message_id.clone(),
    })
}

/// The dead-letter copy of `base`: same key and value, triage headers added.
/// Union of the headers the TS relay and the Kafka publisher add, minus the stack.
// Task 3's relay is the first caller.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "wired up by the relay in the next task")
)]
pub(crate) fn dlq_message(
    record: &OutboxRecord,
    base: PublishableMessage,
    dlq_topic: &str,
    error: &PublishError,
    now: DateTime<Utc>,
) -> PublishableMessage {
    let mut headers: BTreeMap<String, String> = base.headers;
    for (k, v) in [
        ("original-topic", record.topic.clone()),
        ("dlq-attempts", (record.attempts + 1).to_string()),
        ("dlq-original-aggregate-id", record.aggregate_id.clone()),
        ("dlq-original-message-id", record.message_id.clone()),
        ("dlq-reason", error.message.clone()),
        ("dlq-error-class", error.class.clone()),
        ("dlq-original-topic", record.topic.clone()),
        (
            "dlq-failed-at",
            now.to_rfc3339_opts(SecondsFormat::Millis, true),
        ),
    ] {
        headers.insert(k.into(), v);
    }
    PublishableMessage {
        topic: dlq_topic.into(),
        headers,
        ..base
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::JsonSerializer;
    use crate::types::{OutboxStatus, PublishErrorKind::Poison};

    fn headers<const N: usize>(pairs: [(&str, &str); N]) -> BTreeMap<String, String> {
        pairs
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect()
    }

    fn record() -> OutboxRecord {
        OutboxRecord {
            id: 7,
            message_id: "m-1".into(),
            topic: "orders".into(),
            aggregate_type: "order".into(),
            aggregate_id: "42".into(),
            key: None,
            payload: serde_json::json!({"n": 1}),
            headers: headers([("x", "y")]),
            trace_id: None,
            status: OutboxStatus::Processing,
            attempts: 4,
            next_retry_at: None,
            created_at: DateTime::UNIX_EPOCH,
            processed_at: None,
        }
    }

    #[tokio::test]
    async fn adds_the_standard_headers() {
        let m = build_publishable(&record(), &JsonSerializer).await.unwrap();
        assert_eq!(
            (m.topic.as_str(), m.key.as_str(), m.value.as_slice()),
            ("orders", "42", &br#"{"n":1}"#[..])
        );
        assert_eq!(
            m.headers,
            headers([
                ("aggregate-id", "42"),
                ("aggregate-type", "order"),
                ("content-type", "application/json"),
                ("message-id", "m-1"),
                ("x", "y")
            ])
        );
    }

    #[tokio::test]
    async fn standard_headers_win_and_optional_fields_apply() {
        let mut r = record();
        r.headers.insert("message-id".into(), "spoofed".into());
        r.key = Some("k".into());
        r.trace_id = Some("t".into());
        let m = build_publishable(&r, &JsonSerializer).await.unwrap();
        assert_eq!(
            (
                m.key.as_str(),
                m.headers["message-id"].as_str(),
                m.headers["trace-id"].as_str()
            ),
            ("k", "m-1", "t")
        );
        r.trace_id = Some(String::new());
        assert!(
            !build_publishable(&r, &JsonSerializer)
                .await
                .unwrap()
                .headers
                .contains_key("trace-id")
        );
    }

    #[tokio::test]
    async fn dlq_message_carries_triage_headers() {
        let r = record();
        let base = build_publishable(&r, &JsonSerializer).await.unwrap();
        let err = PublishError {
            kind: Poison,
            class: "MessageSizeTooLarge".into(),
            message: "too big".into(),
        };
        let m = dlq_message(&r, base.clone(), "orders.dlq", &err, DateTime::UNIX_EPOCH);
        assert_eq!(
            (m.topic.as_str(), &m.value, &m.key),
            ("orders.dlq", &base.value, &base.key)
        );
        for (k, v) in [
            ("original-topic", "orders"),
            ("dlq-original-topic", "orders"),
            ("dlq-attempts", "5"),
            ("dlq-original-aggregate-id", "42"),
            ("dlq-original-message-id", "m-1"),
            ("dlq-reason", "too big"),
            ("dlq-error-class", "MessageSizeTooLarge"),
            ("dlq-failed-at", "1970-01-01T00:00:00.000Z"),
            ("x", "y"),
        ] {
            assert_eq!(m.headers[k], v, "{k}");
        }
    }
}
