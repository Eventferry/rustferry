use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};

use crate::{PublishError, PublishErrorKind};

/// Maps a librdkafka error code to a shared error kind; the union of both TypeScript classifiers but
/// for the sequence errors. `OutOfOrderSequenceNumber` and `UnknownProducerId` are fences in the one
/// for kafkajs, and `Retriable` here: the numbering was lost, but no other producer took over.
/// `Fatal` itself is not listed: see [`to_publish_error`].
pub(crate) fn classify(code: C) -> PublishErrorKind {
    use PublishErrorKind::*;
    match code {
        C::QueueFull => Backpressure,
        C::ThrottlingQuotaExceeded => Quota,
        C::Fenced
        | C::InvalidProducerEpoch
        | C::TransactionCoordinatorFenced
        | C::ProducerFenced => Fenced,
        C::Authentication
        | C::SSL
        | C::TopicAuthorizationFailed
        | C::ClusterAuthorizationFailed
        | C::UnsupportedVersion
        | C::InvalidTransactionalState
        | C::TransactionalIdAuthorizationFailed
        | C::SaslAuthenticationFailed => Fatal,
        C::UnknownPartition
        | C::BadCompression
        | C::InvalidMessage
        | C::MessageSizeTooLarge
        | C::InvalidTopic
        | C::MessageBatchTooLarge
        | C::InvalidRequiredAcks
        | C::InvalidPartitions
        | C::UnsupportedCompressionType
        | C::InvalidRecord => Poison,
        _ => Retriable,
    }
}

/// `fatal` is the cause librdkafka reports once the producer is broken. A `Fatal` error only says
/// that, so it is judged by that cause; without one the record is not at fault.
pub(crate) fn to_publish_error(error: &KafkaError, fatal: Option<C>) -> PublishError {
    let code = match error.rdkafka_error_code() {
        Some(C::Fatal) => fatal.or(Some(C::Fatal)),
        other => other,
    };
    PublishError {
        kind: code.map_or(PublishErrorKind::Retriable, classify),
        class: code.map_or_else(|| "NoErrorCode".into(), |c| format!("{c:?}")),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PublishErrorKind::*;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};

    #[test]
    fn classification_matches_the_ts_drivers_but_for_sequence_errors() {
        let table: &[(crate::PublishErrorKind, &[C])] = &[
            (Backpressure, &[C::QueueFull]),
            (Quota, &[C::ThrottlingQuotaExceeded]),
            (
                Fenced,
                &[
                    C::Fenced,
                    C::InvalidProducerEpoch,
                    C::TransactionCoordinatorFenced,
                    C::ProducerFenced,
                ],
            ),
            (
                Fatal,
                &[
                    C::Authentication,
                    C::SSL,
                    C::TopicAuthorizationFailed,
                    C::ClusterAuthorizationFailed,
                    C::UnsupportedVersion,
                    C::InvalidTransactionalState,
                    C::TransactionalIdAuthorizationFailed,
                    C::SaslAuthenticationFailed,
                ],
            ),
            (
                Poison,
                &[
                    C::UnknownPartition,
                    C::BadCompression,
                    C::InvalidMessage,
                    C::MessageSizeTooLarge,
                    C::InvalidTopic,
                    C::MessageBatchTooLarge,
                    C::InvalidRequiredAcks,
                    C::InvalidPartitions,
                    C::UnsupportedCompressionType,
                    C::InvalidRecord,
                ],
            ),
            (
                Retriable,
                &[
                    // The two that the kafkajs classifier calls a fence.
                    C::OutOfOrderSequenceNumber,
                    C::UnknownProducerId,
                    C::Fatal,
                    C::MessageTimedOut,
                    C::AllBrokersDown,
                    C::UnknownTopic,
                    C::BrokerTransportFailure,
                    C::LeaderNotAvailable,
                    C::NotLeaderForPartition,
                    C::RequestTimedOut,
                    C::NotEnoughReplicas,
                    C::FencedLeaderEpoch,
                ],
            ),
        ];
        for (kind, codes) in table {
            for code in *codes {
                assert_eq!(classify(*code), *kind, "{code:?}");
            }
        }
    }

    #[test]
    fn an_error_without_a_code_is_retriable() {
        let e = to_publish_error(&KafkaError::Canceled, None);
        assert_eq!((e.kind, e.class.as_str()), (Retriable, "NoErrorCode"));
    }
}
