//! Sends a batch as one Kafka transaction, and finds out why one failed.

use futures_util::stream::{FuturesUnordered, StreamExt};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::producer::Producer;
use tokio::time::Duration;

use super::classify::to_publish_error;
use super::client::Client;
use super::publisher::enqueue;
use crate::{PublishError, PublishableMessage};

/// Runs a transaction call, which blocks, on a blocking thread.
async fn blocking(
    producer: &Client,
    call: impl FnOnce(&Client) -> KafkaResult<()> + Send + 'static,
) -> KafkaResult<()> {
    let producer = producer.clone();
    tokio::task::spawn_blocking(move || call(&producer))
        .await
        .unwrap_or(Err(KafkaError::Canceled))
}

/// Why a transaction failed, and the index of the message that failed it, if one is known to have.
type Failure<E> = (E, Option<usize>);

/// Sends the messages in one transaction. Returns the outcome they share, and whether the
/// transaction has ended for certain, so that the producer can begin another one.
pub(super) async fn send_in_transaction(
    producer: &Client,
    messages: &[PublishableMessage],
    limit: Duration,
) -> (Result<(), Failure<PublishError>>, bool) {
    let (mut outcome, mut ended) = transact(producer, messages, limit).await;
    // A message the broker rejected leaves a gap in the sequence numbers, and the next transaction
    // runs into it. Its abort repairs the producer, so repeat it once: without that, healthy records
    // would count an attempt for it.
    if ended && outcome.as_ref().is_err_and(|(e, _)| is_sequence_error(e)) {
        (outcome, ended) = transact(producer, messages, limit).await;
    }
    let outcome = outcome.map_err(|(e, culprit)| match producer.client().fatal_error() {
        // A broker that refused a partition never opened the transaction, so it refuses the abort too.
        // That is not the cause; had this error come before the abort, `e` would be it.
        None | Some((RDKafkaErrorCode::InvalidTransactionalState, _)) => {
            (to_publish_error(&e, None), culprit)
        }
        // This is the cause, whatever the first failure looked like.
        Some((cause, _)) => (to_publish_error(&KafkaError::Global(cause), None), None),
    });
    (outcome, ended)
}

async fn transact(
    producer: &Client,
    messages: &[PublishableMessage],
    limit: Duration,
) -> (Result<(), Failure<KafkaError>>, bool) {
    if let Err(e) = blocking(producer, |p| p.begin_transaction()).await {
        return (Err((e, None)), false);
    }
    let (error, culprit) = match deliver_all(producer, messages).await {
        Ok(()) => match blocking(producer, move |p| p.commit_transaction(limit)).await {
            Ok(()) => return (Ok(()), true),
            Err(e) if requires_abort(&e) => (e, None),
            // Unknown outcome: the commit may still go through.
            Err(e) => return (Err((e, None)), false),
        },
        Err((e, i)) => abort_reason(producer, e, i).await,
    };
    let aborted = blocking(producer, move |p| abort(p, limit)).await;
    let records = messages.len();
    match &aborted {
        Ok(()) => tracing::warn!(%error, records, "kafka transaction aborted"),
        Err(abort_error) => {
            tracing::warn!(%error, %abort_error, records, "kafka transaction not aborted cleanly");
        }
    }
    (Err((error, culprit)), aborted.is_ok())
}

/// How long one abort call may take before [`abort`] makes the next one.
const ABORT_STEP: Duration = Duration::from_millis(250);

/// Aborts within `limit`, in short calls that resume each other. librdkafka purges its queue only
/// when a call starts, and a request in flight can fail after that and put its messages back. They
/// are never sent, so a single call would wait for them until its time is up.
fn abort(producer: &Client, limit: Duration) -> KafkaResult<()> {
    let started = std::time::Instant::now();
    loop {
        let left = limit.saturating_sub(started.elapsed());
        match producer.abort_transaction(left.min(ABORT_STEP)) {
            Err(KafkaError::Transaction(e))
                if e.code() == RDKafkaErrorCode::OperationTimedOut && left > ABORT_STEP => {}
            aborted => return aborted,
        }
    }
}

/// Queues the messages in order and waits for their deliveries. The first failure in time ends it:
/// one failed message fails the transaction, so there is no point in waiting for the others.
/// Returns the error with the index of its message.
async fn deliver_all(
    producer: &Client,
    messages: &[PublishableMessage],
) -> Result<(), (KafkaError, usize)> {
    let mut deliveries = FuturesUnordered::new();
    for (i, m) in messages.iter().enumerate() {
        let delivery = enqueue(producer, m).map_err(|e| (e, i))?;
        deliveries.push(async move { delivery.await.map_err(|e| (e, i)) });
    }
    while let Some(delivery) = deliveries.next().await {
        delivery?;
    }
    Ok(())
}

/// Once a transaction has failed, librdkafka purges what is queued and refuses what follows. These
/// errors can arrive before the one that caused them, or without it, so ask for the cause: `begin`
/// changes nothing in an open transaction, and is refused with the error that failed it. Which
/// message that was, it does not say.
async fn abort_reason(producer: &Client, error: KafkaError, message: usize) -> Failure<KafkaError> {
    use RDKafkaErrorCode::{PurgeInflight, PurgeQueue, State};
    // Broken before the abort. This has to be asked now: the abort can break the producer as well.
    if let Some((cause, _)) = producer.client().fatal_error() {
        return (KafkaError::Global(cause), None);
    }
    if !matches!(
        error.rdkafka_error_code(),
        Some(PurgeQueue | PurgeInflight | State)
    ) {
        return (error, Some(message));
    }
    match blocking(producer, |p| p.begin_transaction()).await {
        Err(cause) if requires_abort(&cause) => (cause, None),
        _ => (error, None),
    }
}

/// The errors that make librdkafka renew the producer epoch, and with it the numbering, on abort.
fn is_sequence_error(error: &KafkaError) -> bool {
    use RDKafkaErrorCode::{OutOfOrderSequenceNumber, UnknownProducerId};
    matches!(
        error.rdkafka_error_code(),
        Some(OutOfOrderSequenceNumber | UnknownProducerId)
    )
}

fn requires_abort(error: &KafkaError) -> bool {
    matches!(error, KafkaError::Transaction(e) if e.txn_requires_abort())
}
