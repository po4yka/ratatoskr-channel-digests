//! Contract envelopes for the outbox rows this service publishes (XR-021 CONTRACTS.md S01, S02).
//!
//! The outbox stores the whole envelope. It is built here, in the transaction that queues it, so
//! every publish of a row sends the same message.

use ratatoskr_channel_digest_contracts::KnowledgeChannelDigestRecapRequested;
use ratatoskr_event_envelope::{
    CommandEnvelope, CommandPayload, EnvelopeSchemaVersion, EventEnvelope, EventPayload,
    ProducerName,
};
use ratatoskr_identifiers::{
    CommandId, EntityRef, EventId, Extensions, TenantRef, UserId, WireTimestamp,
};
use ratatoskr_notification_contracts::NotificationRaised;
use ratatoskr_operation_contracts::{OperationReported, PlatformScheduleRegistrationRequested};
use uuid::Uuid;

use crate::provider_status::NOTIFICATION_SUBJECT;
use crate::reports::REPORT_SUBJECT;

/// Producer name carried by every envelope this service publishes.
const PRODUCER: &str = "ratatoskr-channel-digests";

/// Outbox subjects that are commands. Everything else the outbox may hold is an event.
const COMMAND_SUBJECTS: [&str; 2] = [
    KnowledgeChannelDigestRecapRequested::COMMAND_TYPE,
    PlatformScheduleRegistrationRequested::COMMAND_TYPE,
];

/// A message cannot be wrapped into a contract envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a message cannot be wrapped into a contract envelope")]
pub struct EnvelopeError;

/// One message to queue.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboxRow {
    /// Identity of the message: the outbox row, the envelope and the `Nats-Msg-Id`.
    pub outbox_id: Uuid,
    /// Contract type name of the payload, without the `cmd.` or `evt.` class.
    pub subject: String,
    /// Platform user the message belongs to.
    pub owner_id: Uuid,
    /// Reference of the inbound command or event that caused this row.
    pub causation_ref: Option<String>,
    /// Instant of the envelope.
    pub created_at: WireTimestamp,
    /// Bare typed payload.
    pub payload: serde_json::Value,
}

/// A contract envelope ready for the outbox.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboundMessage {
    /// Full subject including the `cmd.` or `evt.` class.
    pub subject: String,
    /// Deduplication identity.
    pub message_id: Uuid,
    /// The contract envelope.
    pub payload: serde_json::Value,
}

/// Wraps an outbox row into the contract envelope of its type.
///
/// The subject classifies the row: the explicit command set publishes `cmd.` envelopes and the
/// operation report and the notification publish `evt.` envelopes. The payload must decode as its typed contract.
///
/// # Errors
///
/// Returns [`EnvelopeError`] for an unknown subject or an invalid payload. Such a message is a
/// programming error, and its transaction must fail.
pub fn wrap_outbox_row(row: &OutboxRow) -> Result<OutboundMessage, EnvelopeError> {
    let subject = row.subject.as_str();
    let (class, payload) = if subject == REPORT_SUBJECT {
        ("evt", report_envelope(row)?)
    } else if subject == NOTIFICATION_SUBJECT {
        ("evt", notification_envelope(row)?)
    } else if COMMAND_SUBJECTS.contains(&subject) {
        let payload = if subject == KnowledgeChannelDigestRecapRequested::COMMAND_TYPE {
            recap_request_envelope(row)?
        } else {
            registration_envelope(row)?
        };
        ("cmd", payload)
    } else {
        return Err(EnvelopeError);
    };
    Ok(OutboundMessage {
        subject: format!("{class}.{subject}"),
        message_id: row.outbox_id,
        payload,
    })
}

fn typed_payload<P: serde::de::DeserializeOwned>(row: &OutboxRow) -> Result<P, EnvelopeError> {
    serde_json::from_value(row.payload.clone()).map_err(|_| EnvelopeError)
}

fn entity(raw: &str) -> Result<EntityRef, EnvelopeError> {
    EntityRef::parse(raw).map_err(|_| EnvelopeError)
}

fn causation(row: &OutboxRow) -> Result<Option<EntityRef>, EnvelopeError> {
    row.causation_ref.as_deref().map(entity).transpose()
}

fn producer() -> Result<ProducerName, EnvelopeError> {
    ProducerName::parse(PRODUCER).map_err(|_| EnvelopeError)
}

fn command_envelope<P: CommandPayload>(
    row: &OutboxRow,
    payload: &P,
    aggregate_id: &str,
    correlation_id: &str,
) -> Result<serde_json::Value, EnvelopeError> {
    let mut envelope = CommandEnvelope {
        command_id: CommandId(row.outbox_id),
        command_type: P::command_type(),
        issued_at: row.created_at,
        producer: producer()?,
        aggregate_id: entity(aggregate_id)?,
        correlation_id: entity(correlation_id)?,
        causation_id: causation(row)?,
        tenant_id: Some(TenantRef::of_user(UserId(row.owner_id))),
        schema_version: EnvelopeSchemaVersion::CURRENT,
        payload: serde_json::Map::new(),
        extensions: Extensions::new(),
    };
    envelope.set_payload(payload).map_err(|_| EnvelopeError)?;
    serde_json::to_value(&envelope).map_err(|_| EnvelopeError)
}

fn recap_request_envelope(row: &OutboxRow) -> Result<serde_json::Value, EnvelopeError> {
    let request: KnowledgeChannelDigestRecapRequested = typed_payload(row)?;
    request.validate_for_publish().map_err(|_| EnvelopeError)?;
    command_envelope(
        row,
        &request,
        &format!("channel-digest-run:{}", request.digest_run_id),
        &format!("operation:{}", request.operation_id),
    )
}

fn registration_envelope(row: &OutboxRow) -> Result<serde_json::Value, EnvelopeError> {
    let registration: PlatformScheduleRegistrationRequested = typed_payload(row)?;
    if registration.service_name.as_str() != PRODUCER {
        return Err(EnvelopeError);
    }
    command_envelope(
        row,
        &registration,
        &format!(
            "schedule-registration:{}.{}",
            registration.service_name.as_str(),
            registration.name.as_str()
        ),
        &format!("command:{}", row.outbox_id),
    )
}

fn report_envelope(row: &OutboxRow) -> Result<serde_json::Value, EnvelopeError> {
    let report: OperationReported = typed_payload(row)?;
    report.validate().map_err(|_| EnvelopeError)?;
    let operation = format!("operation:{}", report.operation_id);
    event_envelope(row, &report, &operation, &operation)
}

fn notification_envelope(row: &OutboxRow) -> Result<serde_json::Value, EnvelopeError> {
    let notification: NotificationRaised = typed_payload(row)?;
    notification.validate().map_err(|_| EnvelopeError)?;
    if notification.recipient != TenantRef::of_user(UserId(row.owner_id)) {
        return Err(EnvelopeError);
    }
    event_envelope(
        row,
        &notification,
        &format!("notification:{}", notification.notification_id),
        &format!("event:{}", row.outbox_id),
    )
}

fn event_envelope<P: EventPayload>(
    row: &OutboxRow,
    payload: &P,
    aggregate_id: &str,
    correlation_id: &str,
) -> Result<serde_json::Value, EnvelopeError> {
    let mut envelope = EventEnvelope {
        event_id: EventId(row.outbox_id),
        event_type: P::event_type(),
        occurred_at: row.created_at,
        producer: producer()?,
        aggregate_id: entity(aggregate_id)?,
        correlation_id: entity(correlation_id)?,
        causation_id: causation(row)?,
        tenant_id: Some(TenantRef::of_user(UserId(row.owner_id))),
        schema_version: EnvelopeSchemaVersion::CURRENT,
        payload: serde_json::Map::new(),
        extensions: Extensions::new(),
    };
    envelope.set_payload(payload).map_err(|_| EnvelopeError)?;
    serde_json::to_value(&envelope).map_err(|_| EnvelopeError)
}

#[cfg(test)]
mod tests {
    use ratatoskr_operation_contracts::OperationStatus;
    use serde_json::json;

    use super::*;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn row(
        subject: &str,
        causation_ref: Option<&str>,
        owner_id: Uuid,
        payload: serde_json::Value,
    ) -> Result<OutboxRow, Box<dyn std::error::Error>> {
        Ok(OutboxRow {
            outbox_id: Uuid::now_v7(),
            subject: subject.to_owned(),
            owner_id,
            causation_ref: causation_ref.map(str::to_owned),
            created_at: WireTimestamp::parse("2026-08-29T10:00:00.25Z")?,
            payload,
        })
    }

    fn registration_payload(owner: Uuid, service: &str) -> serde_json::Value {
        json!({
            "service_name": service,
            "name": "daily-digest",
            "owner_user_id": owner,
            "cron_expression": "0 6 * * *",
            "command_type": "channel_digest.schedule.occurrence_requested.v1",
            "operation_kind": "channel_digest.schedule.occurrence",
            "payload": {},
            "enabled": true
        })
    }

    #[test]
    fn outbox_rows_wrap_into_contract_envelopes() -> TestResult {
        report_row_wraps_into_an_event_envelope()?;
        recap_request_row_wraps_into_a_command_envelope()?;
        registration_row_wraps_into_a_self_correlated_command()?;
        notification_row_wraps_into_a_self_correlated_event()?;
        unwrappable_rows_are_refused()
    }

    fn notification_row_wraps_into_a_self_correlated_event() -> TestResult {
        let (owner, notification) = (Uuid::now_v7(), Uuid::now_v7());
        let payload = |recipient: Uuid| {
            json!({
                "notification_id": notification,
                "class_registry_version": 1,
                "class": "operation_failed",
                "recipient": format!("user:{recipient}"),
                "title": "Synthetic notification"
            })
        };
        let raised = row(
            "platform.notification.raised.v1",
            None,
            owner,
            payload(owner),
        )?;
        let message = wrap_outbox_row(&raised)?;
        assert_eq!(message.subject, "evt.platform.notification.raised.v1");
        let envelope = EventEnvelope::from_json(&serde_json::to_vec(&message.payload)?)?;
        assert_eq!(
            envelope.aggregate_id.to_wire(),
            format!("notification:{notification}")
        );
        assert_eq!(
            envelope.correlation_id.to_wire(),
            format!("event:{}", raised.outbox_id),
            "it belongs to no operation and correlates to itself"
        );
        assert_eq!(envelope.tenant_id, Some(TenantRef::of_user(UserId(owner))));
        let foreign = row(
            "platform.notification.raised.v1",
            None,
            owner,
            payload(Uuid::now_v7()),
        )?;
        assert!(
            matches!(wrap_outbox_row(&foreign), Err(EnvelopeError)),
            "the recipient is the owner of the row"
        );
        Ok(())
    }

    fn report_row_wraps_into_an_event_envelope() -> TestResult {
        let (owner, operation) = (Uuid::now_v7(), Uuid::now_v7());
        let causation = format!("command:{}", Uuid::now_v7());
        let report = row(
            "platform.operation.reported.v1",
            Some(&causation),
            owner,
            json!({
                "operation_id": operation,
                "status": "failed",
                "stage": "rejected",
                "error": {
                    "code": "channel_digest.subscription_limit_reached",
                    "message": "At most 20 channels can be active at the same time.",
                    "retryable": false
                }
            }),
        )?;
        let message = wrap_outbox_row(&report)?;
        assert_eq!(message.subject, "evt.platform.operation.reported.v1");
        assert_eq!(message.message_id, report.outbox_id);
        let envelope = EventEnvelope::from_json(&serde_json::to_vec(&message.payload)?)?;
        assert_eq!(envelope.event_id.0, report.outbox_id);
        assert_eq!(envelope.producer.as_str(), "ratatoskr-channel-digests");
        assert_eq!(envelope.occurred_at, report.created_at);
        assert_eq!(
            envelope.aggregate_id.to_wire(),
            format!("operation:{operation}")
        );
        assert_eq!(
            envelope.correlation_id.to_wire(),
            format!("operation:{operation}")
        );
        assert_eq!(
            envelope.causation_id.as_ref().map(EntityRef::to_wire),
            Some(causation)
        );
        assert_eq!(envelope.tenant_id, Some(TenantRef::of_user(UserId(owner))));
        assert_eq!(
            envelope.payload_as::<OperationReported>()?.status,
            OperationStatus::Failed
        );
        assert_eq!(
            wrap_outbox_row(&report)?,
            message,
            "the envelope depends on the message alone"
        );
        Ok(())
    }

    fn recap_request_row_wraps_into_a_command_envelope() -> TestResult {
        let (owner, operation, run) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        let recap = row(
            "knowledge.channel_digest_recap.requested.v1",
            None,
            owner,
            json!({
                "operation_id": operation,
                "owner": format!("user:{owner}"),
                "digest_run_id": run,
                "window": {"start_at": "2026-08-28T10:00:00Z", "end_at": "2026-08-29T10:00:00Z"},
                "output_language": "ru",
                "source_count": 1,
                "channel_count": 1,
                "manifest_ref": format!("channel-digest-manifest:{}", Uuid::now_v7()),
                "manifest_digest": {"algorithm": "sha256", "hex": "11".repeat(32)},
                "analysis_family": "channel_digest_recap",
                "analysis_contract": "channel_digest_recap.v1"
            }),
        )?;
        let message = wrap_outbox_row(&recap)?;
        assert_eq!(
            message.subject,
            "cmd.knowledge.channel_digest_recap.requested.v1"
        );
        let envelope = CommandEnvelope::from_json(&serde_json::to_vec(&message.payload)?)?;
        assert_eq!(envelope.command_id.0, recap.outbox_id);
        assert_eq!(
            envelope.aggregate_id.to_wire(),
            format!("channel-digest-run:{run}")
        );
        assert_eq!(
            envelope.correlation_id.to_wire(),
            format!("operation:{operation}")
        );
        assert_eq!(envelope.causation_id, None);
        envelope.payload_as::<KnowledgeChannelDigestRecapRequested>()?;
        Ok(())
    }

    fn registration_row_wraps_into_a_self_correlated_command() -> TestResult {
        let owner = Uuid::now_v7();
        let registration = row(
            "platform.schedule.registration_requested.v1",
            None,
            owner,
            registration_payload(owner, "ratatoskr-channel-digests"),
        )?;
        let message = wrap_outbox_row(&registration)?;
        assert_eq!(
            message.subject,
            "cmd.platform.schedule.registration_requested.v1"
        );
        let envelope = CommandEnvelope::from_json(&serde_json::to_vec(&message.payload)?)?;
        assert_eq!(envelope.producer.as_str(), "ratatoskr-channel-digests");
        assert_eq!(
            envelope.correlation_id.to_wire(),
            format!("command:{}", registration.outbox_id),
            "a registration belongs to no operation and correlates to itself"
        );
        let payload = envelope.payload_as::<PlatformScheduleRegistrationRequested>()?;
        assert_eq!(
            payload.service_name.as_str(),
            envelope.producer.as_str(),
            "Platform requires the producer to be the registering service"
        );
        Ok(())
    }

    fn unwrappable_rows_are_refused() -> TestResult {
        let (owner, operation) = (Uuid::now_v7(), Uuid::now_v7());
        let foreign = row(
            "platform.schedule.registration_requested.v1",
            None,
            owner,
            registration_payload(owner, "ratatoskr-github"),
        )?;
        assert!(matches!(wrap_outbox_row(&foreign), Err(EnvelopeError)));
        let unknown = row("channel_digest.unknown.v1", None, owner, json!({}))?;
        assert!(matches!(wrap_outbox_row(&unknown), Err(EnvelopeError)));
        let invalid_report = row(
            "platform.operation.reported.v1",
            None,
            owner,
            json!({"operation_id": operation, "status": "failed"}),
        )?;
        assert!(
            matches!(wrap_outbox_row(&invalid_report), Err(EnvelopeError)),
            "a failed report without an error is never published"
        );
        Ok(())
    }
}
