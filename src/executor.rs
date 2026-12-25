//! Durable provider-to-manifest run execution.

use std::time::Duration;

use uuid::Uuid;

use ratatoskr_operation_contracts::OperationStatus;

use crate::coordinator::RunFailure;
use crate::reports::{self, OperationReportRow};
use crate::{
    AcquisitionEngine, AcquisitionError, AcquisitionRequest, CanonicalManifest, DigestCoordinator,
    ManifestBuilder, ManifestSource, PublicChannelProvider, RetentionCounter, RevisionRepository,
};

/// Most source revisions one manifest may hold (S08).
const MAX_SOURCE_COUNT: usize = 100;

/// Safe run execution failure.
#[derive(Debug, thiserror::Error)]
#[error("digest run execution is unavailable")]
pub struct RunExecutionError;

/// Restart-safe executor over one provider connection and owned database.
#[derive(Debug)]
pub struct RunExecutor<P> {
    pool: sqlx::PgPool,
    provider: P,
    source_count: usize,
    retention: RetentionCounter,
}

/// One accepted or interrupted run, read from the run table alone.
struct PendingRun {
    run_id: Uuid,
    owner_id: Uuid,
    window_start: String,
    window_end: String,
    language: String,
    state: String,
    operation_id: Uuid,
}

type PendingRow = (Uuid, Uuid, String, String, String, String, Uuid);

type SourceRow = (
    Uuid,
    Uuid,
    String,
    Option<String>,
    i64,
    String,
    String,
    String,
    String,
    bool,
    i64,
    i64,
);

/// The revisions one digest takes and whether the window held more than it could take.
struct Selection {
    sources: Vec<ManifestSource>,
    /// Eligible revisions of the window before the cap.
    eligible: usize,
}

/// Outcome of acquiring every subscribed channel for one run.
enum Acquired {
    /// Every subscribed channel was read to the end of the window.
    Complete,
    /// The run can proceed, but at least one channel was not or only partly read. It fails for this
    /// reason when it selects no post.
    Incomplete(RunFailure),
    /// A provider wait defers the whole tick.
    Deferred,
    /// The run ends here, because not one subscribed channel could be read.
    Failed(RunFailure),
}

impl<P: PublicChannelProvider + Sync> RunExecutor<P> {
    /// Creates one executor.
    #[must_use]
    pub fn new(pool: sqlx::PgPool, provider: P) -> Self {
        Self {
            pool,
            provider,
            source_count: MAX_SOURCE_COUNT,
            retention: RetentionCounter::new(),
        }
    }

    /// Counts the manifests that a withdrawal minimizes during acquisition on `retention`.
    #[must_use]
    pub fn with_retention_counter(mut self, retention: RetentionCounter) -> Self {
        self.retention = retention;
        self
    }

    /// Caps how many source revisions one digest takes, within the manifest bound of 1 to 100.
    #[must_use]
    pub fn with_source_count(mut self, source_count: usize) -> Self {
        self.source_count = source_count.clamp(1, MAX_SOURCE_COUNT);
        self
    }

    /// Executes at most one accepted or interrupted run.
    ///
    /// # Errors
    ///
    /// Returns a safe provider, storage, or manifest class.
    pub async fn execute_one(&self) -> Result<bool, RunExecutionError> {
        let Some(run) = self.select_pending().await? else {
            return Ok(false);
        };
        if run.state == "accepted" && !self.begin_acquisition(&run).await? {
            return Ok(true);
        }
        let subscriptions = self.subscribed_channels(run.owner_id).await?;
        let coordinator = DigestCoordinator::new(self.pool.clone());
        let shortfall = match self.acquire(&run, &subscriptions).await {
            Acquired::Deferred => return Ok(true),
            Acquired::Failed(failure) => {
                coordinator
                    .fail_run(run.run_id, run.owner_id, failure)
                    .await
                    .map_err(|_| RunExecutionError)?;
                return Ok(true);
            }
            Acquired::Complete => None,
            Acquired::Incomplete(failure) => Some(failure),
        };
        let selection = self.select_sources(&run).await?;
        let truncated = selection.eligible > selection.sources.len();
        if truncated {
            tracing::warn!(
                selected = selection.sources.len(),
                eligible = selection.eligible,
                class = "digest_source_count_exceeded",
                "the window held more posts than one digest takes"
            );
        }
        self.record_acquisition(run.run_id, shortfall.is_some() || truncated)
            .await?;
        self.commit(&coordinator, &run, &selection.sources, shortfall)
            .await?;
        Ok(true)
    }

    async fn select_pending(&self) -> Result<Option<PendingRun>, RunExecutionError> {
        let pending: Option<PendingRow> = sqlx::query_as(
            "select r.run_id, r.owner_id,
                    to_char(r.window_start at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                    to_char(r.window_end at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                    r.output_language, r.state, r.operation_id
             from channel_digests.digest_runs r
             where r.state in ('accepted', 'acquiring')
               and not exists (
                   select 1 from channel_digests.leases l
                   where l.resource_id = r.run_id
                     and l.resource_kind like 'acquisition:%'
                     and l.checkpoint->>'state' = 'flood_wait'
                     and l.expires_at > now()
               )
             order by r.created_at, r.run_id limit 1",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| RunExecutionError)?;
        Ok(pending.map(
            |(run_id, owner_id, window_start, window_end, language, state, operation_id)| {
                PendingRun {
                    run_id,
                    owner_id,
                    window_start,
                    window_end,
                    language,
                    state,
                    operation_id,
                }
            },
        ))
    }

    /// Moves an accepted run to `acquiring` and reports an owned operation `running`.
    ///
    /// The state change and the report share one transaction, so the operation says `running`
    /// exactly when acquisition has started. The outbox key `operation:<id>:running` keeps a
    /// repeated attempt from queueing a second report.
    async fn begin_acquisition(&self, run: &PendingRun) -> Result<bool, RunExecutionError> {
        let mut transaction = self.pool.begin().await.map_err(|_| RunExecutionError)?;
        let changed = sqlx::query(
            "update channel_digests.digest_runs set state = 'acquiring', updated_at = now() where run_id = $1 and state = 'accepted'",
        )
        .bind(run.run_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| RunExecutionError)?;
        if changed.rows_affected() != 1 {
            return Ok(false);
        }
        let owned = reports::on_demand_operation(&mut transaction, run.run_id, run.owner_id)
            .await
            .map_err(|_| RunExecutionError)?;
        if let Some(operation) = owned {
            OperationReportRow::new(
                operation,
                run.owner_id,
                OperationStatus::Running,
                "acquiring",
            )
            .map_err(|_| RunExecutionError)?
            .enqueue(&mut transaction)
            .await
            .map_err(|_| RunExecutionError)?;
        }
        transaction.commit().await.map_err(|_| RunExecutionError)?;
        Ok(true)
    }

    async fn subscribed_channels(
        &self,
        owner_id: Uuid,
    ) -> Result<Vec<(Uuid, String)>, RunExecutionError> {
        sqlx::query_as(
            "select c.channel_id, c.username
             from channel_digests.subscriptions s
             join channel_digests.channels c using (channel_id)
             where s.owner_id = $1 and s.enabled
             order by c.username limit 20",
        )
        .bind(owner_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| RunExecutionError)
    }

    /// Acquires every subscribed channel and says whether the window was read completely.
    ///
    /// A channel that was unavailable, or that stopped part way through its pages, makes the
    /// acquisition incomplete: its missing posts must never read as an empty channel.
    async fn acquire(&self, run: &PendingRun, subscriptions: &[(Uuid, String)]) -> Acquired {
        let engine = AcquisitionEngine::new(
            &self.provider,
            RevisionRepository::new(self.pool.clone()),
            Duration::from_secs(15),
        )
        .with_retention_counter(self.retention.clone());
        let mut successful_channels = 0_usize;
        let mut deferred_channels = 0_usize;
        let mut absent_channels = 0_usize;
        let mut unanswered = false;
        for (channel_id, username) in subscriptions {
            let outcome = engine
                .execute(&AcquisitionRequest {
                    run_id: run.run_id,
                    channel_id: *channel_id,
                    username,
                    window_start: &run.window_start,
                    window_end: &run.window_end,
                    max_pages: 20,
                    page_size: 100,
                })
                .await;
            match outcome {
                Ok(report) => {
                    successful_channels += 1;
                    unanswered |= report.partial;
                }
                Err(AcquisitionError::Deferred) => deferred_channels += 1,
                Err(AcquisitionError::NotFound) => absent_channels += 1,
                Err(AcquisitionError::Unavailable) => unanswered = true,
            }
        }
        let failure = if self.provider.session_refused() {
            RunFailure::SessionRefused
        } else if unanswered {
            RunFailure::ProviderUnavailable
        } else {
            RunFailure::ChannelsNotFound
        };
        if deferred_channels > 0 {
            Acquired::Deferred
        } else if !subscriptions.is_empty() && successful_channels == 0 {
            Acquired::Failed(failure)
        } else if unanswered || absent_channels > 0 {
            Acquired::Incomplete(failure)
        } else {
            Acquired::Complete
        }
    }

    /// Stores whether this run's acquisition was incomplete, before anything settles on it.
    ///
    /// The value is overwritten, not accumulated: the tick that finally proceeds decides, and the
    /// later Knowledge fact reads it from the run row, so a restart in between loses nothing.
    async fn record_acquisition(
        &self,
        run_id: Uuid,
        incomplete: bool,
    ) -> Result<(), RunExecutionError> {
        sqlx::query(
            "update channel_digests.digest_runs set acquisition_incomplete = $2 where run_id = $1",
        )
        .bind(run_id)
        .bind(incomplete)
        .execute(&self.pool)
        .await
        .map_err(|_| RunExecutionError)?;
        Ok(())
    }

    /// Selects the latest body of the newest messages in the window, numbering all its revisions.
    ///
    /// The cap keeps the newest `source_count` messages, never the oldest, and the rows are
    /// returned oldest first, the order of the manifest. The same statement counts every eligible
    /// message before the cap, so a truncation is known exactly.
    async fn select_sources(&self, run: &PendingRun) -> Result<Selection, RunExecutionError> {
        let rows: Vec<SourceRow> = sqlx::query_as(
            "select revision_id, channel_id, username, display_name, provider_message_id,
                    content_sha256,
                    to_char(published_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                    canonical_link, body, truncated, revision_index, count(*) over ()
             from (
                 select distinct on (o.channel_id, o.provider_message_id)
                        o.revision_id, o.channel_id, c.username, c.display_name,
                        o.provider_message_id, o.content_sha256, o.published_at,
                        o.canonical_link, o.body, o.truncated, o.revision_index
                 from (
                     select r.*, row_number() over (
                                partition by r.channel_id, r.provider_message_id
                                order by r.observed_at, r.revision_id
                            ) as revision_index
                     from channel_digests.post_revisions r
                     where r.channel_id in (
                               select s.channel_id from channel_digests.subscriptions s
                               where s.owner_id = $1 and s.enabled
                           )
                       and r.published_at >= $2::timestamptz
                       and r.published_at < $3::timestamptz
                 ) o
                 join channel_digests.channels c on c.channel_id = o.channel_id
                 where o.body is not null and o.deleted_at is null
                 order by o.channel_id, o.provider_message_id, o.observed_at desc,
                          o.revision_id desc
             ) selected
             order by published_at desc, channel_id, provider_message_id desc, revision_id desc
             limit $4",
        )
        .bind(run.owner_id)
        .bind(&run.window_start)
        .bind(&run.window_end)
        .bind(i64::try_from(self.source_count).map_err(|_| RunExecutionError)?)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| RunExecutionError)?;
        let eligible = rows
            .first()
            .map_or(0, |row| usize::try_from(row.11).unwrap_or(usize::MAX));
        let sources = rows
            .into_iter()
            .rev()
            .map(
                |(
                    revision_id,
                    channel_id,
                    channel_username,
                    channel_display_name,
                    message_id,
                    content_sha256,
                    published_at,
                    canonical_link,
                    body,
                    truncated,
                    revision_index,
                    _eligible,
                )| ManifestSource {
                    revision_id,
                    channel_id,
                    channel_username,
                    channel_display_name,
                    message_id,
                    content_sha256,
                    published_at,
                    canonical_link,
                    body,
                    truncated,
                    revision_index: u32::try_from(revision_index).unwrap_or(0),
                },
            )
            .collect();
        Ok(Selection { sources, eligible })
    }

    /// Completes an empty selection, fails an unbuildable one, or commits the manifest.
    ///
    /// An empty selection after an incomplete acquisition is not an empty window: the run fails with
    /// the `shortfall` of the acquisition instead of completing.
    async fn commit(
        &self,
        coordinator: &DigestCoordinator,
        run: &PendingRun,
        sources: &[ManifestSource],
        shortfall: Option<RunFailure>,
    ) -> Result<(), RunExecutionError> {
        if sources.is_empty() {
            let settled = if let Some(failure) = shortfall {
                coordinator
                    .fail_run(run.run_id, run.owner_id, failure)
                    .await
            } else {
                coordinator
                    .complete_empty_run(run.run_id, run.owner_id)
                    .await
            };
            return settled.map_err(|_| RunExecutionError);
        }
        let built = ManifestBuilder::build(
            Uuid::now_v7(),
            run.owner_id,
            run.run_id,
            &run.window_start,
            &run.window_end,
            sources,
        );
        let Ok(manifest) = built else {
            return coordinator
                .fail_run(run.run_id, run.owner_id, RunFailure::ManifestInvalid)
                .await
                .map_err(|_| RunExecutionError);
        };
        if manifest.truncated_count > 0 {
            tracing::warn!(
                truncated = manifest.truncated_count,
                sources = manifest.source_count,
                class = "digest_posts_truncated",
                "the manifest holds only a part of some posts"
            );
        }
        let request = recap_request(run, &manifest)?;
        coordinator
            .commit_manifest(&manifest, &request)
            .await
            .map(|_outcome| ())
            .map_err(|_| RunExecutionError)
    }
}

/// Builds the body-free recap request for a committed manifest.
fn recap_request(
    run: &PendingRun,
    manifest: &CanonicalManifest,
) -> Result<Vec<u8>, RunExecutionError> {
    serde_json::to_vec(&serde_json::json!({
        "operation_id": run.operation_id,
        "owner": format!("user:{}", run.owner_id),
        "digest_run_id": run.run_id,
        "window": {"start_at": run.window_start, "end_at": run.window_end},
        "output_language": run.language,
        "source_count": manifest.source_count,
        "channel_count": manifest.channel_count,
        "manifest_ref": format!("channel-digest-manifest:{}", manifest.manifest_id),
        "manifest_digest": {"algorithm": "sha256", "hex": manifest.sha256},
        "analysis_family": "channel_digest_recap",
        "analysis_contract": "channel_digest_recap.v1"
    }))
    .map_err(|_| RunExecutionError)
}
