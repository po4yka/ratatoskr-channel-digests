//! Registration of this service's daily digest schedule with Platform.
//!
//! The registration is one outbox command, `platform.schedule.registration_requested.v1`, queued
//! at worker start. Platform upserts on `(service_name, name)`, so the command is sent again only
//! when it differs from the last one in the outbox. The relay deletes a published row after 7 days, so
//! a later start sends the same registration again.

use ratatoskr_channel_digest_contracts::ChannelDigestScheduleOccurrenceRequested;
use ratatoskr_event_envelope::CommandPayload as _;
use ratatoskr_identifiers::{Extensions, UserId, WireTimestamp};
use ratatoskr_operation_contracts::{
    OperationKind, PlatformScheduleRegistrationRequested, ScheduleCronExpression,
    ScheduleRegistrationLabel,
};
use uuid::Uuid;

use crate::envelopes::OutboxRow;
use crate::{ScheduleConfig, messaging};

const REGISTRATION_SUBJECT: &str = PlatformScheduleRegistrationRequested::COMMAND_TYPE;

/// Name this service registers under, equal to the envelope producer.
const SERVICE_NAME: &str = "ratatoskr-channel-digests";

/// Name of the one schedule this service owns.
const SCHEDULE_NAME: &str = "daily-digest";

/// Operation kind Platform mints for each occurrence of the schedule.
const OPERATION_KIND: &str = "channel_digest.schedule.occurrence";

/// What a registration attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationOutcome {
    /// A registration command was queued for this configuration.
    Enqueued,
    /// The last queued registration already carries this configuration.
    Unchanged,
    /// No schedule owner is configured, so nothing is registered.
    Skipped,
}

/// Safe registration failure.
#[derive(Debug, thiserror::Error)]
#[error("channel digest schedule registration is unavailable")]
pub struct RegistrationError;

/// Queues the schedule registration for the configured owner, cron expression and enablement.
///
/// # Errors
///
/// Returns a safe storage class when the registration cannot be made durable.
pub async fn enqueue_schedule_registration(
    pool: &sqlx::PgPool,
    schedule: Option<&ScheduleConfig>,
) -> Result<RegistrationOutcome, RegistrationError> {
    let Some(schedule) = schedule else {
        tracing::info!(
            class = "schedule_owner_absent",
            "no schedule owner is configured; nothing is registered with Platform"
        );
        return Ok(RegistrationOutcome::Skipped);
    };
    let payload = serde_json::to_value(registration(schedule)?).map_err(|_| RegistrationError)?;
    let mut transaction = pool.begin().await.map_err(|_| RegistrationError)?;
    let latest: Option<serde_json::Value> = sqlx::query_scalar(
        "select payload->'payload' from channel_digests.outbox where subject = $1 order by position desc limit 1",
    )
    .bind(format!("cmd.{REGISTRATION_SUBJECT}"))
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|_| RegistrationError)?;
    if latest.as_ref() == Some(&payload) {
        return Ok(RegistrationOutcome::Unchanged);
    }
    messaging::enqueue(
        &mut transaction,
        &OutboxRow {
            outbox_id: Uuid::now_v7(),
            subject: REGISTRATION_SUBJECT.to_owned(),
            owner_id: schedule.owner_user_id,
            causation_ref: None,
            created_at: WireTimestamp::now(),
            payload,
        },
    )
    .await
    .map_err(|_| RegistrationError)?;
    transaction.commit().await.map_err(|_| RegistrationError)?;
    Ok(RegistrationOutcome::Enqueued)
}

fn registration(
    schedule: &ScheduleConfig,
) -> Result<PlatformScheduleRegistrationRequested, RegistrationError> {
    Ok(PlatformScheduleRegistrationRequested {
        service_name: ScheduleRegistrationLabel::parse(SERVICE_NAME)
            .map_err(|_| RegistrationError)?,
        name: ScheduleRegistrationLabel::parse(SCHEDULE_NAME).map_err(|_| RegistrationError)?,
        owner_user_id: UserId(schedule.owner_user_id),
        cron_expression: ScheduleCronExpression::parse(&schedule.cron_expression)
            .map_err(|_| RegistrationError)?,
        command_type: ChannelDigestScheduleOccurrenceRequested::command_type(),
        operation_kind: OperationKind::parse(OPERATION_KIND).map_err(|_| RegistrationError)?,
        payload: serde_json::Map::new(),
        enabled: schedule.enabled,
        extensions: Extensions::new(),
    })
}
