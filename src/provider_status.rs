//! The stored answer of Telegram about the session.

use sqlx::PgConnection;
use uuid::Uuid;

use crate::notices::{self, NoticeError, Reason};

/// Stores that Telegram accepted the session, so that the next refusal is a new fact.
pub(crate) async fn session_accepted(pool: &sqlx::PgPool) -> Result<(), NoticeError> {
    let mut transaction = pool.begin().await?;
    store(&mut transaction, "ready").await?;
    notices::session_works(&mut transaction).await?;
    transaction.commit().await?;
    Ok(())
}

/// Stores that Telegram refuses the session.
///
/// Only the first refusal since the session worked queues notifications, in the same transaction:
/// one for each owner with an active subscription.
pub(crate) async fn session_refused(pool: &sqlx::PgPool) -> Result<(), NoticeError> {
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
        notices::tell_once(&mut transaction, owner, Reason::SessionRefused, None).await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// Whether the last answer of Telegram refused the session.
pub(crate) async fn is_refused(connection: &mut PgConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from channel_digests.provider_status where state = 'reauth_required')",
    )
    .fetch_one(connection)
    .await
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
