//! The stored answer of Telegram about the session, and the notification that the session ended.

use ratatoskr_identifiers::{
    Extensions, NotificationId, SafeMessage, TenantRef, UserId, WireTimestamp,
};
use ratatoskr_notification_contracts::{
    NOTIFICATION_CLASS_REGISTRY_VERSION, NotificationClass, NotificationRaised,
};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::envelopes::OutboxRow;
use crate::messaging::{self, EnqueueError};

/// Contract type name of a notification.
pub(crate) const NOTIFICATION_SUBJECT: &str = "platform.notification.raised.v1";

const TITLE: &str = "Channel digests stopped";
const MESSAGE: &str = "Telegram no longer accepts the session that reads your channels, so no new \
    digest is made. Sign in to Telegram again to create a new session, replace the two session \
    files of the channel digest worker, and restart the worker.";

/// The stored answer could not be written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StatusError {
    /// The notification is not a valid contract value.
    #[error("session notification is invalid")]
    Invalid,
    /// The transaction failed, and nothing of it is stored.
    #[error("provider status storage is unavailable")]
    Storage(#[from] sqlx::Error),
}

/// Stores that Telegram accepted the session, so that the next refusal is a new fact.
pub(crate) async fn session_accepted(pool: &sqlx::PgPool) -> Result<(), StatusError> {
    let mut connection = pool.acquire().await?;
    store(&mut connection, "ready").await?;
    Ok(())
}

/// Stores that Telegram refuses the session.
///
/// Only the first refusal since the session worked queues notifications, in the same transaction:
/// one for each owner with an active subscription.
pub(crate) async fn session_refused(pool: &sqlx::PgPool) -> Result<(), StatusError> {
    let mut transaction = pool.begin().await?;
    if !store(&mut transaction, "reauth_required").await? {
        return Ok(());
    }
    let owners: Vec<Uuid> = sqlx::query_scalar(
        "select distinct owner_id from channel_digests.subscriptions where enabled order by owner_id",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for owner in owners {
        notify(&mut transaction, owner).await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// Stores `state` and tells whether it changed.
async fn store(connection: &mut PgConnection, state: &str) -> Result<bool, sqlx::Error> {
    let stored = sqlx::query(
        "insert into channel_digests.provider_status as status (state) values ($1) on conflict (singleton) do update set state = excluded.state, updated_at = now() where status.state <> excluded.state",
    )
    .bind(state)
    .execute(connection)
    .await?;
    Ok(stored.rows_affected() == 1)
}

async fn notify(connection: &mut PgConnection, owner: Uuid) -> Result<(), StatusError> {
    let notification = NotificationRaised {
        notification_id: NotificationId(Uuid::now_v7()),
        class_registry_version: NOTIFICATION_CLASS_REGISTRY_VERSION,
        class: NotificationClass::OperationFailed,
        recipient: TenantRef::of_user(UserId(owner)),
        title: SafeMessage::parse(TITLE).map_err(|_| StatusError::Invalid)?,
        message: Some(SafeMessage::parse(MESSAGE).map_err(|_| StatusError::Invalid)?),
        operation_ref: None,
        analysis_ref: None,
        priority_hint: None,
        quiet_hours: None,
        extensions: Extensions::new(),
    };
    messaging::enqueue(
        connection,
        &OutboxRow {
            outbox_id: Uuid::now_v7(),
            subject: NOTIFICATION_SUBJECT.to_owned(),
            owner_id: owner,
            causation_ref: None,
            created_at: WireTimestamp::now(),
            payload: serde_json::to_value(&notification).map_err(|_| StatusError::Invalid)?,
        },
    )
    .await
    .map_err(|error| match error {
        EnqueueError::Invalid(_) => StatusError::Invalid,
        EnqueueError::Storage(error) => StatusError::Storage(error),
    })
}
