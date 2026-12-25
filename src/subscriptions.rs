//! Owner-scoped public-channel subscription persistence.

use ratatoskr_channel_digest_contracts::ChannelReadState;
use serde::de::value::StrDeserializer;
use serde::de::{DeserializeOwned, IntoDeserializer as _};
use uuid::Uuid;

/// Reads a stored word as the contract value that is written with the same word.
pub(crate) fn stored_word<T: DeserializeOwned>(word: &str) -> Option<T> {
    let word: StrDeserializer<'_, serde::de::value::Error> = word.into_deserializer();
    T::deserialize(word).ok()
}

const fn state_word(state: ChannelReadState) -> &'static str {
    match state {
        ChannelReadState::NotReadYet => "not_read_yet",
        ChannelReadState::Available => "available",
        ChannelReadState::NotFound => "not_found",
        ChannelReadState::Unavailable => "unavailable",
    }
}

/// Minimized owner-authorized subscription projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    /// Stable subscription identity.
    pub subscription_id: Uuid,
    /// Canonical lowercase public username.
    pub channel_username: String,
    /// First activation instant retained across state replay.
    pub first_activated_at: String,
    /// Current desired state.
    pub enabled: bool,
    /// What the last read of the channel for this owner told about it.
    pub read_state: ChannelReadState,
    /// When the state was stored; absent before the first read.
    pub read_state_at: Option<String>,
}

/// Safe subscription mutation/read failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SubscriptionError {
    /// The owner already has twenty active subscriptions.
    #[error("active subscription limit reached")]
    Limit,
    /// Storage rejected or could not execute the operation.
    #[error("subscription storage is unavailable")]
    Storage,
}

/// Typed subscription persistence over the service-owned schema.
#[derive(Debug, Clone)]
pub struct SubscriptionRepository {
    pool: sqlx::PgPool,
}

impl SubscriptionRepository {
    /// Creates an owner-scoped repository.
    #[must_use]
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// Converges a requested state while preserving first activation and the active limit.
    ///
    /// # Errors
    ///
    /// Returns [`SubscriptionError::Limit`] at twenty active subscriptions or a safe storage
    /// class for database failure.
    pub async fn set(
        &self,
        owner_id: Uuid,
        username: &str,
        enabled: bool,
        requested_at: &str,
    ) -> Result<Subscription, SubscriptionError> {
        sqlx::query(
            "select from channel_digests.set_subscription($1, $2, $3, $4, $5, $6::timestamptz)",
        )
        .bind(Uuid::now_v7())
        .bind(Uuid::now_v7())
        .bind(owner_id)
        .bind(username)
        .bind(enabled)
        .bind(requested_at)
        .execute(&self.pool)
        .await
        .map_err(|error| map_error(&error))?;
        self.get(owner_id, username)
            .await?
            .ok_or(SubscriptionError::Storage)
    }

    /// Returns one owner-scoped projection; foreign and missing values both yield `None`.
    ///
    /// # Errors
    ///
    /// Returns a safe storage class for database failure.
    pub async fn get(
        &self,
        owner_id: Uuid,
        username: &str,
    ) -> Result<Option<Subscription>, SubscriptionError> {
        let row: Option<(Uuid, String, String, bool, String, Option<String>)> = sqlx::query_as(
            "select s.subscription_id, c.username, to_char(s.first_activated_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), s.enabled, s.read_state, to_char(s.read_state_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') from channel_digests.subscriptions s join channel_digests.channels c using (channel_id) where s.owner_id = $1 and c.username = lower($2)",
        )
        .bind(owner_id)
        .bind(username)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| SubscriptionError::Storage)?;
        row.map(
            |(subscription_id, channel_username, first_activated_at, enabled, state, at)| {
                Ok(Subscription {
                    subscription_id,
                    channel_username,
                    first_activated_at,
                    enabled,
                    read_state: stored_word(&state).ok_or(SubscriptionError::Storage)?,
                    read_state_at: at,
                })
            },
        )
        .transpose()
    }
}

/// Stores what a read of `channel_id` in `run_id` told, for the owner of the run only.
///
/// `Unavailable` is no answer about the channel, so it does not replace one.
pub(crate) async fn record_read(
    pool: &sqlx::PgPool,
    run_id: Uuid,
    channel_id: Uuid,
    told: ChannelReadState,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update channel_digests.subscriptions s set read_state = $3, read_state_at = now()
         from channel_digests.digest_runs r
         where r.run_id = $1 and s.owner_id = r.owner_id and s.channel_id = $2
           and ($3 <> 'unavailable' or s.read_state in ('not_read_yet', 'unavailable'))",
    )
    .bind(run_id)
    .bind(channel_id)
    .bind(state_word(told))
    .execute(pool)
    .await?;
    Ok(())
}

fn map_error(error: &sqlx::Error) -> SubscriptionError {
    if error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .as_deref()
        == Some("P0001")
    {
        SubscriptionError::Limit
    } else {
        SubscriptionError::Storage
    }
}
