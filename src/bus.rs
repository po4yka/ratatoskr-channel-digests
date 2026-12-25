//! Exact `JetStream` delivery boundary for the channel-digest worker.

use std::path::Path;
use std::time::Duration;

use ratatoskr_channel_digest_contracts::{
    ChannelDigestRunRequested, ChannelDigestScheduleOccurrenceRequested,
    ChannelDigestSubscriptionSetRequested, KnowledgeChannelDigestRecapCompleted,
    KnowledgeChannelDigestRecapFailed, OutputLanguage,
};
use ratatoskr_event_envelope::{
    CommandEnvelope, CommandPayload as _, EventEnvelope, EventPayload as _,
};
use ratatoskr_service_runtime::{
    ConsumerSpec, Disposition, Inbox, Incoming, NatsPublisher, Processor, Relay, RelaySettings,
    Supervisor,
};
use uuid::Uuid;

use crate::messaging;
use crate::{
    CommandIntake, CommandKind, CoordinatorError, DigestCoordinator, IntakeError, OccurrenceRequest,
};

pub(crate) const SUBSCRIPTION_SUBJECT: &str = "cmd.channel_digest.subscription.set_requested.v1";
pub(crate) const RUN_SUBJECT: &str = "cmd.channel_digest.run.requested.v1";
pub(crate) const SCHEDULE_SUBJECT: &str = "cmd.channel_digest.schedule.occurrence_requested.v1";
const PLATFORM_PRODUCER: &str = "ratatoskr-platform";
pub(crate) const COMPLETED_SUBJECT: &str = "evt.knowledge.channel_digest_recap.completed.v1";
pub(crate) const FAILED_SUBJECT: &str = "evt.knowledge.channel_digest_recap.failed.v1";
const KNOWLEDGE_PRODUCER: &str = "ratatoskr-knowledge";
const COMMAND_STREAM: &str = "ratatoskr_commands";
const EVENT_STREAM: &str = "ratatoskr_events";
pub(crate) const SUBSCRIPTION_DURABLE: &str = "ratatoskr_channel_digest_subscriptions";
pub(crate) const RUN_DURABLE: &str = "ratatoskr_channel_digest_runs";
pub(crate) const SCHEDULE_DURABLE: &str = "ratatoskr_channel_digest_schedule_occurrences";
pub(crate) const COMPLETED_DURABLE: &str = "ratatoskr_channel_digest_recap_completed";
pub(crate) const FAILED_DURABLE: &str = "ratatoskr_channel_digest_recap_failed";

/// The connection to the bus could not be opened. It names no address and no credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the bus refused the connection, or the nkey seed cannot be read")]
pub struct BusError;

/// The answer to a message that is malformed, foreign or permanently invalid.
const REFUSED: Disposition = Disposition::Reject("invalid_message");

/// Typed worker message handler over the owned database.
#[derive(Debug, Clone)]
pub struct WorkerMessageHandler {
    pool: sqlx::PgPool,
    schedule_language: OutputLanguage,
    web_base_url: Option<String>,
}

impl WorkerMessageHandler {
    /// Creates a handler over one finite pool.
    ///
    /// `schedule_language` is the recap language of every run a schedule occurrence creates.
    #[must_use]
    pub fn new(pool: sqlx::PgPool, schedule_language: OutputLanguage) -> Self {
        Self {
            pool,
            schedule_language,
            web_base_url: None,
        }
    }

    /// Names the address of the web client, for the link to a digest in its notification.
    #[must_use]
    pub fn with_web_base_url(mut self, web_base_url: Option<String>) -> Self {
        self.web_base_url = web_base_url;
        self
    }

    /// Validates and applies one exact transport subject and envelope.
    pub async fn handle(&self, subject: &str, bytes: &[u8]) -> Disposition {
        match subject {
            SUBSCRIPTION_SUBJECT | RUN_SUBJECT | SCHEDULE_SUBJECT => {
                self.handle_command(subject, bytes).await
            }
            COMPLETED_SUBJECT | FAILED_SUBJECT => self.handle_event(subject, bytes).await,
            _ => REFUSED,
        }
    }

    async fn handle_command(&self, subject: &str, bytes: &[u8]) -> Disposition {
        let Ok(envelope) = CommandEnvelope::from_json(bytes) else {
            return REFUSED;
        };
        if envelope.producer.as_str() != PLATFORM_PRODUCER {
            return REFUSED;
        }
        if subject == SCHEDULE_SUBJECT {
            if envelope.command_type.to_wire()
                != ChannelDigestScheduleOccurrenceRequested::COMMAND_TYPE
            {
                return REFUSED;
            }
            let Ok(command) = envelope.payload_as::<ChannelDigestScheduleOccurrenceRequested>()
            else {
                return REFUSED;
            };
            if command.validate_for_publish().is_err()
                || envelope.aggregate_id.to_string() != command.occurrence_ref.as_str()
            {
                return REFUSED;
            }
            let Some((operation_id, owner_id)) = occurrence_authority(&envelope) else {
                return REFUSED;
            };
            return match DigestCoordinator::new(self.pool.clone())
                .accept_occurrence(&OccurrenceRequest {
                    message_id: envelope.command_id.0,
                    occurrence_key: command.occurrence_ref.as_str(),
                    previous_due_at: &command.previous_due_at.to_string(),
                    due_at: &command.due_at.to_string(),
                    operation_id,
                    owner_id,
                    output_language: self.schedule_language,
                })
                .await
            {
                Ok(_) => Disposition::Done,
                Err(CoordinatorError::Invalid) => REFUSED,
                Err(CoordinatorError::Storage) => Disposition::Retry,
            };
        }
        let result = match subject {
            SUBSCRIPTION_SUBJECT => {
                if envelope.command_type.to_wire()
                    != ChannelDigestSubscriptionSetRequested::COMMAND_TYPE
                {
                    return REFUSED;
                }
                let Ok(command) = envelope.payload_as::<ChannelDigestSubscriptionSetRequested>()
                else {
                    return self
                        .reject_unreadable(&envelope, CommandKind::Subscription)
                        .await;
                };
                if envelope.tenant_id.as_ref() != Some(&command.owner) {
                    return REFUSED;
                }
                let Ok(payload) = serde_json::to_vec(&command) else {
                    return REFUSED;
                };
                CommandIntake::new(self.pool.clone())
                    .accept_subscription(envelope.command_id.0, &payload)
                    .await
            }
            RUN_SUBJECT => {
                if envelope.command_type.to_wire() != ChannelDigestRunRequested::COMMAND_TYPE {
                    return REFUSED;
                }
                let Ok(command) = envelope.payload_as::<ChannelDigestRunRequested>() else {
                    return self.reject_unreadable(&envelope, CommandKind::Run).await;
                };
                if envelope.tenant_id.as_ref() != Some(&command.owner) {
                    return REFUSED;
                }
                let Ok(payload) = serde_json::to_vec(&command) else {
                    return REFUSED;
                };
                CommandIntake::new(self.pool.clone())
                    .accept_run(envelope.command_id.0, &payload)
                    .await
            }
            _ => return REFUSED,
        };
        match result {
            Ok(_) => Disposition::Done,
            Err(IntakeError::Invalid) => REFUSED,
            Err(IntakeError::Storage) => Disposition::Retry,
        }
    }

    /// Reports a command whose payload does not decode but names its operation and owner.
    ///
    /// Only a payload whose owner equals the envelope tenant is attributable; anything else stays
    /// terminated without a report.
    async fn reject_unreadable(
        &self,
        envelope: &CommandEnvelope,
        kind: CommandKind,
    ) -> Disposition {
        let Some(tenant) = envelope.tenant_id else {
            return REFUSED;
        };
        match CommandIntake::new(self.pool.clone())
            .reject_unreadable(envelope.command_id.0, kind, &tenant, &envelope.payload)
            .await
        {
            Ok(_) => Disposition::Done,
            Err(IntakeError::Invalid) => REFUSED,
            Err(IntakeError::Storage) => Disposition::Retry,
        }
    }

    async fn handle_event(&self, subject: &str, bytes: &[u8]) -> Disposition {
        let Ok(envelope) = EventEnvelope::from_json(bytes) else {
            return REFUSED;
        };
        if envelope.producer.as_str() != KNOWLEDGE_PRODUCER {
            return REFUSED;
        }
        let coordinator =
            DigestCoordinator::new(self.pool.clone()).with_web_base_url(self.web_base_url.clone());
        let result = match subject {
            COMPLETED_SUBJECT => {
                if envelope.event_type.to_wire() != KnowledgeChannelDigestRecapCompleted::EVENT_TYPE
                {
                    return REFUSED;
                }
                let Ok(fact) = envelope.payload_as::<KnowledgeChannelDigestRecapCompleted>() else {
                    return REFUSED;
                };
                if envelope.tenant_id.as_ref() != Some(&fact.owner) {
                    return REFUSED;
                }
                let Ok(payload) = serde_json::to_vec(&fact) else {
                    return REFUSED;
                };
                coordinator
                    .settle_completion(envelope.event_id.0, &payload)
                    .await
            }
            FAILED_SUBJECT => {
                if envelope.event_type.to_wire() != KnowledgeChannelDigestRecapFailed::EVENT_TYPE {
                    return REFUSED;
                }
                let Ok(fact) = envelope.payload_as::<KnowledgeChannelDigestRecapFailed>() else {
                    return REFUSED;
                };
                if envelope.tenant_id.as_ref() != Some(&fact.owner) {
                    return REFUSED;
                }
                let Ok(payload) = serde_json::to_vec(&fact) else {
                    return REFUSED;
                };
                coordinator
                    .settle_failure(envelope.event_id.0, &payload)
                    .await
            }
            _ => return REFUSED,
        };
        match result {
            Ok(_) => Disposition::Done,
            Err(CoordinatorError::Invalid) => REFUSED,
            Err(CoordinatorError::Storage) => Disposition::Retry,
        }
    }
}

/// The occurrence operation and its owner, both carried by the Platform envelope.
fn occurrence_authority(envelope: &CommandEnvelope) -> Option<(Uuid, Uuid)> {
    let correlation = &envelope.correlation_id;
    let operation = if correlation.kind().as_str() == "operation" {
        correlation.as_uuid()?
    } else {
        return None;
    };
    Some((operation, envelope.tenant_id?.user_id().0))
}

/// Expected acknowledgement wait of every durable Edge provisions for this service.
const ACK_WAIT: Duration = Duration::from_secs(30);

/// Inbox prefix of the worker connection (XR-021 CONTRACTS.md R3-01).
///
/// The deployed ACL lets this identity subscribe to exactly `_INBOX_channel_digests.>`, so a
/// `JetStream` reply or a fetched message can never be read by another service on the shared
/// `_INBOX` namespace, and this service cannot read theirs.
const INBOX_PREFIX: &str = "_INBOX_channel_digests";

/// Connects to the broker, authenticating with an nkey seed when a path is given, with the
/// service's own inbox prefix.
///
/// The seed is read from the file at connection time, never logged, and dropped after the
/// connection options are built.
///
/// # Errors
///
/// Returns [`BusError`] when the seed cannot be read or the broker refuses the
/// connection.
pub async fn connect(
    endpoint: &str,
    nkey_seed_path: Option<&Path>,
) -> Result<async_nats::Client, BusError> {
    let options = match nkey_seed_path {
        Some(path) => {
            let seed = tokio::fs::read_to_string(path)
                .await
                .map_err(|_| BusError)?;
            async_nats::ConnectOptions::with_nkey(seed.trim().to_owned())
        }
        None => async_nats::ConnectOptions::new(),
    };
    options
        .custom_inbox_prefix(INBOX_PREFIX)
        .connect(endpoint)
        .await
        .map_err(|_| BusError)
}

/// The five durables that Edge provisions for this worker.
///
/// The runtime compares each with the broker before it reads it, and never creates or changes one.
#[must_use]
pub fn consumer_specs() -> [ConsumerSpec; 5] {
    [
        (COMMAND_STREAM, SUBSCRIPTION_DURABLE, SUBSCRIPTION_SUBJECT),
        (COMMAND_STREAM, RUN_DURABLE, RUN_SUBJECT),
        (COMMAND_STREAM, SCHEDULE_DURABLE, SCHEDULE_SUBJECT),
        (EVENT_STREAM, COMPLETED_DURABLE, COMPLETED_SUBJECT),
        (EVENT_STREAM, FAILED_DURABLE, FAILED_SUBJECT),
    ]
    .map(|(stream, durable, subject)| ConsumerSpec::new(stream, durable, [subject], ACK_WAIT))
}

/// Starts the relay of the outbox and the five consumers on `client`.
pub(crate) fn start(
    tasks: &mut Supervisor,
    client: &async_nats::Client,
    handler: &WorkerMessageHandler,
) -> Result<(), sqlx::Error> {
    tasks.spawn_relay(Relay::new(
        handler.pool.clone(),
        messaging::outbox()?,
        NatsPublisher::new(client.clone()),
        RelaySettings::default(),
    ));
    let inbox = messaging::inbox()?;
    for spec in consumer_specs() {
        let processor = MessageProcessor {
            handler: handler.clone(),
            inbox: inbox.clone(),
        };
        tasks.spawn_consumer(client.clone(), spec, processor);
    }
    Ok(())
}

/// Handles the messages of one durable, and deletes old inbox rows between them.
struct MessageProcessor {
    handler: WorkerMessageHandler,
    inbox: Inbox,
}

impl Processor for MessageProcessor {
    async fn process(&self, message: &Incoming) -> Disposition {
        let disposition = self
            .handler
            .handle(&message.subject, &message.payload)
            .await;
        self.inbox.clean_up(&self.handler.pool).await;
        disposition
    }
}
