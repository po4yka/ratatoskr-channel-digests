//! Atomic manifest-to-Knowledge exchange coordination.

use uuid::Uuid;

use crate::bus::{
    COMPLETED_DURABLE, COMPLETED_SUBJECT, FAILED_DURABLE, FAILED_SUBJECT, SCHEDULE_DURABLE,
    SCHEDULE_SUBJECT,
};
use crate::envelopes::OutboxRow;
use crate::messaging::{self, Delivery, EnqueueError, ReceivedAs};
use crate::notices::{self, NoticeError, ReadyDigest, Reason};
use crate::reports::{self, OperationReportRow, ReportError};
use crate::{CanonicalManifest, IntakeOutcome};
use ratatoskr_channel_digest_contracts::{
    ChannelDigestRecapFailureCode, KnowledgeChannelDigestRecapCompleted,
    KnowledgeChannelDigestRecapFailed, KnowledgeChannelDigestRecapRequested, OutputLanguage,
};
use ratatoskr_event_envelope::CommandPayload as _;
use ratatoskr_identifiers::WireTimestamp;
use ratatoskr_operation_contracts::OperationStatus;
use sqlx::PgConnection;

const RECAP_SUBJECT: &str = KnowledgeChannelDigestRecapRequested::COMMAND_TYPE;

/// Safe digest coordination failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CoordinatorError {
    /// Typed request does not match durable run/manifest evidence.
    #[error("digest recap linkage is invalid")]
    Invalid,
    /// Atomic storage operation failed.
    #[error("digest coordination is unavailable")]
    Storage,
}

impl From<ReportError> for CoordinatorError {
    fn from(error: ReportError) -> Self {
        match error {
            ReportError::Invalid => Self::Invalid,
            ReportError::Storage => Self::Storage,
        }
    }
}

impl From<NoticeError> for CoordinatorError {
    fn from(error: NoticeError) -> Self {
        match error {
            NoticeError::Invalid => Self::Invalid,
            NoticeError::Storage(_) => Self::Storage,
        }
    }
}

/// Closed reason a run ends without a recap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunFailure {
    /// Posts are missing because a channel gave no answer or was read only in part.
    ProviderUnavailable,
    /// The same, because Telegram refused the session. The next connection decides whether the
    /// session is over, and then its own notification says so.
    SessionRefused,
    /// Posts are missing only because Telegram has no public channel with a subscribed name.
    ChannelsNotFound,
    /// The selected sources cannot form a valid manifest.
    ManifestInvalid,
}

impl RunFailure {
    fn class(self) -> &'static str {
        match self {
            Self::ProviderUnavailable | Self::SessionRefused => "provider_unavailable",
            Self::ChannelsNotFound => "channels_not_found",
            Self::ManifestInvalid => "manifest_invalid",
        }
    }

    fn stage(self) -> &'static str {
        match self {
            Self::ProviderUnavailable | Self::SessionRefused | Self::ChannelsNotFound => {
                "acquiring"
            }
            Self::ManifestInvalid => "manifest",
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::ProviderUnavailable | Self::SessionRefused => {
                "channel_digest.provider_unavailable"
            }
            Self::ChannelsNotFound => "channel_digest.channels_not_found",
            Self::ManifestInvalid => "channel_digest.manifest_invalid",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::ProviderUnavailable | Self::SessionRefused => {
                "The channel posts could not be read from Telegram."
            }
            Self::ChannelsNotFound => {
                "No post was found, and Telegram has no public channel for one or more subscribed names."
            }
            Self::ManifestInvalid => "The selected posts cannot form a digest manifest.",
        }
    }

    fn retryable(self) -> bool {
        matches!(self, Self::ProviderUnavailable | Self::SessionRefused)
    }

    /// What the owner of a scheduled run is told, when it is told here.
    fn reason(self) -> Option<Reason> {
        match self {
            Self::SessionRefused => None,
            Self::ProviderUnavailable => Some(Reason::ProviderUnavailable),
            Self::ChannelsNotFound => Some(Reason::ChannelsNotFound),
            Self::ManifestInvalid => Some(Reason::ManifestInvalid),
        }
    }
}

/// One authoritative schedule occurrence delivered by Platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OccurrenceRequest<'a> {
    /// Transport identity of the delivered command.
    pub message_id: Uuid,
    /// Stable `schedule-occurrence:<uuid>` reference used as the semantic key.
    pub occurrence_key: &'a str,
    /// Previous grid point, used as the lower fan-out bound.
    pub previous_due_at: &'a str,
    /// Current grid point, the exclusive window end.
    pub due_at: &'a str,
    /// Platform operation minted for this occurrence.
    pub operation_id: Uuid,
    /// Platform user that owns the schedule, the owner of the occurrence report.
    pub owner_id: Uuid,
    /// Recap language of every run this occurrence creates.
    pub output_language: OutputLanguage,
}

/// Durable coordinator for manifest and recap-request sequencing.
#[derive(Debug, Clone)]
pub struct DigestCoordinator {
    pool: sqlx::PgPool,
    web_base_url: Option<String>,
}

impl DigestCoordinator {
    /// Creates a coordinator over the owned pool.
    #[must_use]
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self {
            pool,
            web_base_url: None,
        }
    }

    /// Names the address of the web client, for the link to a digest in its notification.
    #[must_use]
    pub fn with_web_base_url(mut self, web_base_url: Option<String>) -> Self {
        self.web_base_url = web_base_url;
        self
    }

    /// Commits one immutable manifest and exactly one body-free recap request.
    ///
    /// # Errors
    ///
    /// Returns a finite linkage or storage class.
    pub async fn commit_manifest(
        &self,
        manifest: &CanonicalManifest,
        recap_request: &[u8],
    ) -> Result<IntakeOutcome, CoordinatorError> {
        let request = checked_recap_request(manifest, recap_request)?;
        let owner_id = manifest.owner_id;
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let inserted: Option<(Uuid,)> = sqlx::query_as(
            "insert into channel_digests.digest_manifests (manifest_id, run_id, owner_id, sha256, source_count, channel_count, truncated_count, canonical_text) values ($1, $2, $3, $4, $5, $6, $7, $8) on conflict (run_id) do nothing returning manifest_id",
        )
        .bind(manifest.manifest_id)
        .bind(manifest.run_id)
        .bind(owner_id)
        .bind(&manifest.sha256)
        .bind(i32::try_from(manifest.source_count).map_err(|_| CoordinatorError::Invalid)?)
        .bind(i32::try_from(manifest.channel_count).map_err(|_| CoordinatorError::Invalid)?)
        .bind(i32::try_from(manifest.truncated_count).map_err(|_| CoordinatorError::Invalid)?)
        .bind(&manifest.text)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if inserted.is_none() {
            let existing: Option<(Uuid, Uuid, String)> = sqlx::query_as(
                "select manifest_id, owner_id, sha256 from channel_digests.digest_manifests where run_id = $1",
            )
            .bind(manifest.run_id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|_| CoordinatorError::Storage)?;
            transaction
                .rollback()
                .await
                .map_err(|_| CoordinatorError::Storage)?;
            return if existing == Some((manifest.manifest_id, owner_id, manifest.sha256.clone())) {
                Ok(IntakeOutcome::Replayed)
            } else {
                Err(CoordinatorError::Invalid)
            };
        }
        let (channels, message_ids): (Vec<Uuid>, Vec<i64>) =
            manifest.messages.iter().copied().unzip();
        sqlx::query(
            "insert into channel_digests.digest_manifest_sources (manifest_id, channel_id, provider_message_id) select $1, channel_id, provider_message_id from unnest($2::uuid[], $3::bigint[]) as held(channel_id, provider_message_id)",
        )
        .bind(manifest.manifest_id)
        .bind(&channels)
        .bind(&message_ids)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        messaging::enqueue(
            &mut transaction,
            &OutboxRow {
                outbox_id: messaging::derived_id(RECAP_SUBJECT, &manifest.run_id.to_string()),
                subject: RECAP_SUBJECT.to_owned(),
                owner_id,
                causation_ref: None,
                created_at: WireTimestamp::now(),
                payload: request,
            },
        )
        .await
        .map_err(|error| match error {
            EnqueueError::Invalid(_) => CoordinatorError::Invalid,
            EnqueueError::Storage(_) => CoordinatorError::Storage,
        })?;
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = 'waiting_recap', updated_at = now() where run_id = $1 and owner_id = $2 and state in ('accepted', 'acquiring')",
        )
        .bind(manifest.run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        Ok(IntakeOutcome::Applied)
    }

    /// Completes a run whose selection is empty, without a manifest or a recap request.
    ///
    /// An owned operation reports `succeeded` with no result in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns a finite linkage or storage class.
    pub(crate) async fn complete_empty_run(
        &self,
        run_id: Uuid,
        owner_id: Uuid,
    ) -> Result<(), CoordinatorError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = 'completed', updated_at = now() where run_id = $1 and owner_id = $2 and state in ('accepted', 'acquiring')",
        )
        .bind(run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        let owned = reports::on_demand_operation(&mut transaction, run_id, owner_id).await?;
        if let Some(operation) = owned {
            OperationReportRow::new(
                operation,
                owner_id,
                OperationStatus::Succeeded,
                "no_sources",
            )?
            .enqueue(&mut transaction)
            .await?;
        }
        notices::nothing_new(&mut transaction, (run_id, owner_id)).await?;
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)
    }

    /// Fails a run terminally and reports the owning operation in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns a finite linkage or storage class.
    pub(crate) async fn fail_run(
        &self,
        run_id: Uuid,
        owner_id: Uuid,
        failure: RunFailure,
    ) -> Result<(), CoordinatorError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = 'failed', safe_failure_class = $1, updated_at = now() where run_id = $2 and owner_id = $3 and state in ('accepted', 'acquiring')",
        )
        .bind(failure.class())
        .bind(run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        let owned = reports::on_demand_operation(&mut transaction, run_id, owner_id).await?;
        if let Some(operation) = owned {
            OperationReportRow::new(
                operation,
                owner_id,
                OperationStatus::Failed,
                failure.stage(),
            )?
            .with_error(failure.code(), failure.message(), failure.retryable())?
            .enqueue(&mut transaction)
            .await?;
        }
        if let Some(reason) = failure.reason() {
            notices::run_failed(&mut transaction, (run_id, owner_id), reason).await?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)
    }

    /// Settles one typed Knowledge completion against immutable manifest evidence.
    ///
    /// # Errors
    ///
    /// Returns a finite linkage or storage class.
    #[expect(
        clippy::too_many_lines,
        reason = "the atomic fact verification, inbox, result, and transition is intentionally visible"
    )]
    pub async fn settle_completion(
        &self,
        message_id: Uuid,
        completion: &[u8],
    ) -> Result<IntakeOutcome, CoordinatorError> {
        let fact: KnowledgeChannelDigestRecapCompleted =
            serde_json::from_slice(completion).map_err(|_| CoordinatorError::Invalid)?;
        fact.validate_for_publish()
            .map_err(|_| CoordinatorError::Invalid)?;
        let run_id = fact.digest_run_id.as_uuid();
        let owner_id = fact.owner.user_id().0;
        let result_id = fact.digest_result_id.as_uuid();
        let analysis_id = fact
            .analysis_ref
            .as_str()
            .strip_prefix("analysis:")
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or(CoordinatorError::Invalid)?;
        let result_digest_hex = fact.result_digest.hex.as_str();
        let incomplete = sqlx::query_scalar::<_, bool>(
            "select acquisition_incomplete from channel_digests.digest_runs where run_id = $1 and owner_id = $2",
        )
        .bind(run_id)
        .bind(owner_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| CoordinatorError::Storage)?
        .unwrap_or(false);
        let outcome = if fact.coverage.omitted_count == 0 && !incomplete {
            "completed"
        } else {
            "partial"
        };
        let citation_count = i32::from(fact.coverage.included_count);
        let existing: Option<(Uuid, Uuid, String, Uuid, String, String, i32)> = sqlx::query_as(
            "select d.run_id, d.owner_id, m.sha256, d.recap_id, d.result_digest_hex, d.outcome, d.citation_count from channel_digests.digest_results d join channel_digests.digest_manifests m using (manifest_id) where d.result_id = $1",
        )
        .bind(result_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if let Some(existing) = existing {
            return if existing
                == (
                    run_id,
                    owner_id,
                    fact.manifest_digest.hex.as_str().to_owned(),
                    analysis_id,
                    result_digest_hex.to_owned(),
                    outcome.to_owned(),
                    citation_count,
                ) {
                Ok(IntakeOutcome::Replayed)
            } else {
                Err(CoordinatorError::Invalid)
            };
        }
        let durable: Option<(String, String, i32, i32)> = sqlx::query_as(
            "select r.state, m.sha256, m.source_count, m.channel_count from channel_digests.digest_runs r join channel_digests.digest_manifests m using (run_id) where r.run_id = $1 and r.owner_id = $2 and m.owner_id = $2",
        )
        .bind(run_id)
        .bind(owner_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        let Some((state, manifest_sha, source_count, channel_count)) = durable else {
            return Err(CoordinatorError::Invalid);
        };
        if state != "waiting_recap"
            || fact.manifest_digest.hex.as_str() != manifest_sha
            || i32::from(fact.coverage.selected_count.get()) != source_count
            || i32::from(fact.coverage.channel_count.get()) > channel_count
        {
            return Err(CoordinatorError::Invalid);
        }
        let semantic_key = result_id.to_string();
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let delivery = Delivery {
            durable: COMPLETED_DURABLE,
            subject: COMPLETED_SUBJECT,
            message_id,
            semantic_key: &semantic_key,
        };
        let first = messaging::receive(&mut transaction, &delivery, ReceivedAs::Applied)
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        if !first {
            transaction
                .rollback()
                .await
                .map_err(|_| CoordinatorError::Storage)?;
            return Ok(IntakeOutcome::Replayed);
        }
        let result = sqlx::query(
            "insert into channel_digests.digest_results (result_id, run_id, manifest_id, owner_id, outcome, recap_id, result_digest_hex, citation_count) select $1, r.run_id, m.manifest_id, r.owner_id, $2, $3, $4, $5 from channel_digests.digest_runs r join channel_digests.digest_manifests m using (run_id) where r.run_id = $6 and r.owner_id = $7",
        )
        .bind(result_id)
        .bind(outcome)
        .bind(analysis_id)
        .bind(result_digest_hex)
        .bind(citation_count)
        .bind(run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if result.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = $1, updated_at = now() where run_id = $2 and owner_id = $3 and state = 'waiting_recap'",
        )
        .bind(outcome)
        .bind(run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        reports::report_completion(
            &mut transaction,
            (run_id, owner_id),
            message_id,
            fact.result_ref.as_str(),
            (fact.coverage.omitted_count, incomplete),
        )
        .await?;
        notices::digest_ready(
            &mut transaction,
            (run_id, owner_id),
            ReadyDigest {
                result_id,
                posts: fact.coverage.included_count,
                channels: fact.coverage.channel_count.get(),
                partial: outcome == "partial",
                web_base_url: self.web_base_url.as_deref(),
            },
        )
        .await?;
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        Ok(IntakeOutcome::Applied)
    }

    /// Settles one typed Knowledge failure against immutable manifest evidence.
    ///
    /// # Errors
    ///
    /// Returns a finite linkage or storage class.
    pub async fn settle_failure(
        &self,
        message_id: Uuid,
        failure: &[u8],
    ) -> Result<IntakeOutcome, CoordinatorError> {
        let fact: KnowledgeChannelDigestRecapFailed =
            serde_json::from_slice(failure).map_err(|_| CoordinatorError::Invalid)?;
        fact.validate_for_publish()
            .map_err(|_| CoordinatorError::Invalid)?;
        let run_id = fact.digest_run_id.as_uuid();
        let owner_id = fact.owner.user_id().0;
        let (failure_class, retryable) = classify_failure(fact.failure_code);
        let durable: Option<(String, Uuid, String)> = sqlx::query_as(
            "select r.state, m.manifest_id, m.sha256
             from channel_digests.digest_runs r
             join channel_digests.digest_manifests m using (run_id)
             where r.run_id = $1 and r.owner_id = $2 and m.owner_id = $2",
        )
        .bind(run_id)
        .bind(owner_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        let Some((state, manifest_id, manifest_sha)) = durable else {
            return Err(CoordinatorError::Invalid);
        };
        if state == "failed" {
            return Ok(IntakeOutcome::Replayed);
        }
        if state != "waiting_recap" || fact.manifest_digest.hex.as_str() != manifest_sha {
            return Err(CoordinatorError::Invalid);
        }
        let semantic_key = run_id.to_string();
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let delivery = Delivery {
            durable: FAILED_DURABLE,
            subject: FAILED_SUBJECT,
            message_id,
            semantic_key: &semantic_key,
        };
        let first = messaging::receive(&mut transaction, &delivery, ReceivedAs::Applied)
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        if !first {
            transaction
                .rollback()
                .await
                .map_err(|_| CoordinatorError::Storage)?;
            return Ok(IntakeOutcome::Replayed);
        }
        sqlx::query(
            "insert into channel_digests.digest_results (result_id, run_id, manifest_id, owner_id, outcome, safe_failure_class) values ($1, $2, $3, $4, 'failed', $5)",
        )
        .bind(Uuid::now_v7())
        .bind(run_id)
        .bind(manifest_id)
        .bind(owner_id)
        .bind(failure_class)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = 'failed', safe_failure_class = $1, updated_at = now() where run_id = $2 and owner_id = $3 and state = 'waiting_recap'",
        )
        .bind(failure_class)
        .bind(run_id)
        .bind(owner_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CoordinatorError::Invalid);
        }
        reports::report_recap_failure(
            &mut transaction,
            (run_id, owner_id),
            message_id,
            (failure_class, retryable),
        )
        .await?;
        if let Some(reason) = recap_reason(fact.failure_code) {
            notices::run_failed(&mut transaction, (run_id, owner_id), reason).await?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        Ok(IntakeOutcome::Applied)
    }

    /// Accepts and fans one authoritative schedule occurrence out to active owners.
    ///
    /// The occurrence operation reports `succeeded` in the fan-out transaction. The fanned-out
    /// runs carry its operation id for correlation and report nothing themselves.
    ///
    /// # Errors
    ///
    /// Returns a safe storage class when fan-out cannot be made durable.
    pub async fn accept_occurrence(
        &self,
        occurrence: &OccurrenceRequest<'_>,
    ) -> Result<IntakeOutcome, CoordinatorError> {
        let OccurrenceRequest {
            message_id,
            occurrence_key,
            previous_due_at,
            due_at,
            operation_id,
            owner_id: report_owner,
            output_language,
        } = *occurrence;
        if !occurrence_key.starts_with("schedule-occurrence:") {
            return Err(CoordinatorError::Invalid);
        }
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        let delivery = Delivery {
            durable: SCHEDULE_DURABLE,
            subject: SCHEDULE_SUBJECT,
            message_id,
            semantic_key: occurrence_key,
        };
        let first = messaging::receive(&mut transaction, &delivery, ReceivedAs::Applied)
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        if !first {
            transaction
                .rollback()
                .await
                .map_err(|_| CoordinatorError::Storage)?;
            return Ok(IntakeOutcome::Replayed);
        }
        fan_out(
            &mut transaction,
            occurrence_key,
            operation_id,
            (previous_due_at, due_at),
            output_language,
        )
        .await?;
        OperationReportRow::new(
            operation_id,
            report_owner,
            OperationStatus::Succeeded,
            "fanned_out",
        )?
        .caused_by(format!("command:{message_id}"))
        .enqueue(&mut transaction)
        .await?;
        transaction
            .commit()
            .await
            .map_err(|_| CoordinatorError::Storage)?;
        Ok(IntakeOutcome::Applied)
    }
}

/// Creates one scheduled run per owner with an active subscription before the due instant.
async fn fan_out(
    connection: &mut PgConnection,
    occurrence_key: &str,
    operation_id: Uuid,
    (previous_due_at, due_at): (&str, &str),
    output_language: OutputLanguage,
) -> Result<(), CoordinatorError> {
    let language = match output_language {
        OutputLanguage::Ru => "ru",
        OutputLanguage::En => "en",
    };
    let owners: Vec<(Uuid, String)> = sqlx::query_as(
        "select owner_id, min(first_activated_at)::text from channel_digests.subscriptions where enabled and first_activated_at < $1::timestamptz group by owner_id order by owner_id",
    )
    .bind(due_at)
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| CoordinatorError::Storage)?;
    for (owner_id, activation_at) in owners {
        let window: (String, String) = sqlx::query_as(
            "select start_at::text, end_at::text from channel_digests.normalized_window(true, $1::timestamptz, $2::timestamptz, $3::timestamptz)",
        )
        .bind(&activation_at)
        .bind(previous_due_at)
        .bind(due_at)
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
        sqlx::query(
            "insert into channel_digests.digest_runs (run_id, owner_id, operation_id, trigger, idempotency_key, window_start, window_end, output_language, state) values ($1, $2, $3, 'scheduled', $4, $5::timestamptz, $6::timestamptz, $7, 'accepted') on conflict (owner_id, trigger, idempotency_key, window_start, window_end) do nothing",
        )
        .bind(Uuid::now_v7())
        .bind(owner_id)
        .bind(operation_id)
        .bind(occurrence_key)
        .bind(&window.0)
        .bind(&window.1)
        .bind(language)
        .execute(&mut *connection)
        .await
        .map_err(|_| CoordinatorError::Storage)?;
    }
    Ok(())
}

/// Maps a Knowledge failure code to its stored class and whether a retry may succeed.
fn classify_failure(code: ChannelDigestRecapFailureCode) -> (&'static str, bool) {
    match code {
        ChannelDigestRecapFailureCode::ManifestUnavailable => ("manifest_unavailable", true),
        ChannelDigestRecapFailureCode::ManifestIntegrity => ("manifest_integrity", false),
        ChannelDigestRecapFailureCode::UnsupportedLanguage => ("unsupported_language", false),
        ChannelDigestRecapFailureCode::ContextBudget => ("context_budget", false),
        ChannelDigestRecapFailureCode::ProviderUnavailable => ("provider_unavailable", true),
        ChannelDigestRecapFailureCode::ProviderTimeout => ("provider_timeout", true),
        ChannelDigestRecapFailureCode::InvalidOutput => ("invalid_output", false),
        ChannelDigestRecapFailureCode::CostBudget => ("cost_budget", false),
        ChannelDigestRecapFailureCode::Cancelled => ("cancelled", false),
    }
}

/// What the owner of a scheduled run is told about a failure of Knowledge. A spending limit is not told
/// here, because Knowledge raises its own notification for it.
fn recap_reason(code: ChannelDigestRecapFailureCode) -> Option<Reason> {
    match code {
        ChannelDigestRecapFailureCode::CostBudget => None,
        ChannelDigestRecapFailureCode::ManifestUnavailable
        | ChannelDigestRecapFailureCode::ProviderUnavailable
        | ChannelDigestRecapFailureCode::ProviderTimeout => Some(Reason::RecapUnavailable),
        ChannelDigestRecapFailureCode::ManifestIntegrity
        | ChannelDigestRecapFailureCode::UnsupportedLanguage
        | ChannelDigestRecapFailureCode::ContextBudget
        | ChannelDigestRecapFailureCode::InvalidOutput
        | ChannelDigestRecapFailureCode::Cancelled => Some(Reason::RecapFailed),
    }
}

/// Parses the recap request and checks it against the manifest it announces.
fn checked_recap_request(
    manifest: &CanonicalManifest,
    raw: &[u8],
) -> Result<serde_json::Value, CoordinatorError> {
    let request: KnowledgeChannelDigestRecapRequested =
        serde_json::from_slice(raw).map_err(|_| CoordinatorError::Invalid)?;
    request
        .validate_for_publish()
        .map_err(|_| CoordinatorError::Invalid)?;
    let value = serde_json::to_value(&request).map_err(|_| CoordinatorError::Invalid)?;
    let expected_owner = format!("user:{}", manifest.owner_id);
    let expected_manifest = format!("channel-digest-manifest:{}", manifest.manifest_id);
    let consistent = value.get("owner").and_then(serde_json::Value::as_str)
        == Some(expected_owner.as_str())
        && value
            .get("digest_run_id")
            .and_then(serde_json::Value::as_str)
            == Some(manifest.run_id.to_string().as_str())
        && value
            .get("manifest_ref")
            .and_then(serde_json::Value::as_str)
            == Some(expected_manifest.as_str())
        && value
            .pointer("/manifest_digest/hex")
            .and_then(serde_json::Value::as_str)
            == Some(manifest.sha256.as_str())
        && value
            .get("source_count")
            .and_then(serde_json::Value::as_u64)
            == u64::try_from(manifest.source_count).ok()
        && value
            .get("channel_count")
            .and_then(serde_json::Value::as_u64)
            == u64::try_from(manifest.channel_count).ok();
    if consistent {
        Ok(value)
    } else {
        Err(CoordinatorError::Invalid)
    }
}
