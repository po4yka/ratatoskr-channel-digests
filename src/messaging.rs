//! The outbox and the inbox of `ratatoskr-service-runtime` in the schema of this service.

use ratatoskr_service_runtime::{Inbox, Outbox, OutboxMessage, SchemaName};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::envelopes::{EnvelopeError, OutboxRow, wrap_outbox_row};

const SCHEMA: &str = "channel_digests";

/// The namespace of the ids that [`derived_id`] gives. It never changes: another value would give
/// a queued message a second identity.
const MESSAGE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x9d0c_71b6_2f43_5e08_a7d5_4c1e_86f2_b03a);

/// A message could not be queued.
#[derive(Debug, thiserror::Error)]
pub(crate) enum EnqueueError {
    /// The message is not a valid contract value.
    #[error(transparent)]
    Invalid(#[from] EnvelopeError),
    /// The insert failed.
    #[error("the outbox is unavailable")]
    Storage(#[from] sqlx::Error),
}

fn schema() -> Result<SchemaName, sqlx::Error> {
    SchemaName::parse(SCHEMA).map_err(|error| sqlx::Error::Configuration(error.into()))
}

/// The outbox table of this service.
pub(crate) fn outbox() -> Result<Outbox, sqlx::Error> {
    schema().map(Outbox::new)
}

/// The inbox table of this service.
pub(crate) fn inbox() -> Result<Inbox, sqlx::Error> {
    schema().map(Inbox::new)
}

/// The message id that `key` always gives for `subject`, for a message that is queued once.
pub(crate) fn derived_id(subject: &str, key: &str) -> Uuid {
    Uuid::new_v5(&MESSAGE_ID_NAMESPACE, format!("{subject}|{key}").as_bytes())
}

/// Queues the envelope of `row` in the caller's transaction. A row whose id is already queued
/// changes nothing.
pub(crate) async fn enqueue(
    connection: &mut PgConnection,
    row: &OutboxRow,
) -> Result<(), EnqueueError> {
    let message = wrap_outbox_row(row)?;
    let message = OutboxMessage::new(message.message_id, message.subject, message.payload);
    outbox()?.enqueue(connection, &message).await?;
    Ok(())
}

/// One message that a durable delivered.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Delivery<'a> {
    /// The durable that delivered it.
    pub(crate) durable: &'static str,
    /// Its full subject, with the `cmd.` or `evt.` class.
    pub(crate) subject: &'static str,
    /// Its `command_id` or `event_id`.
    pub(crate) message_id: Uuid,
    /// What the message asks for. A second message with the same key is a replay.
    pub(crate) semantic_key: &'a str,
}

/// What the service did with a message.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ReceivedAs {
    /// It changed the domain.
    Applied,
    /// It was refused for good, and its operation reports so.
    Rejected,
}

/// Records a message in the transaction of its effect.
///
/// Returns `false` when the durable delivered this message or this semantic key before. The caller
/// then rolls back.
pub(crate) async fn receive(
    connection: &mut PgConnection,
    delivery: &Delivery<'_>,
    received_as: ReceivedAs,
) -> Result<bool, sqlx::Error> {
    let first = inbox()?
        .record(
            connection,
            delivery.durable,
            delivery.message_id,
            delivery.subject,
        )
        .await?;
    if !first {
        return Ok(false);
    }
    let recorded = sqlx::query(
        "update channel_digests.inbox set semantic_key = $3, outcome = $4
          where consumer = $1 and message_id = $2
            and not exists (select 1 from channel_digests.inbox where consumer = $1 and semantic_key = $3)",
    )
    .bind(delivery.durable)
    .bind(delivery.message_id)
    .bind(delivery.semantic_key)
    .bind(match received_as {
        ReceivedAs::Applied => "applied",
        ReceivedAs::Rejected => "rejected",
    })
    .execute(connection)
    .await?;
    Ok(recorded.rows_affected() == 1)
}
