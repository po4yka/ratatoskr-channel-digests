//! Bounded restart-safe public-channel acquisition.

use std::borrow::Cow;
use std::collections::HashSet;
use std::time::Duration;

use ratatoskr_channel_digest_contracts::ChannelReadState;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::beginning::beginning;
use crate::subscriptions::record_read;
use crate::{
    ObservedRevision, PostText, ProvedIdRange, ProviderError, ProviderPage, ProviderPost,
    PublicChannelProvider, PublicChannelUsername, RetentionCounter, RevisionRepository,
};

/// One finite acquisition execution request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcquisitionRequest<'a> {
    /// Run being acquired.
    pub run_id: Uuid,
    /// Owned resolved channel identity.
    pub channel_id: Uuid,
    /// Canonical public username.
    pub username: &'a str,
    /// Closed UTC publication lower bound.
    pub window_start: &'a str,
    /// Open UTC publication upper bound.
    pub window_end: &'a str,
    /// Maximum pages.
    pub max_pages: usize,
    /// Maximum posts per page.
    pub page_size: usize,
}

/// Truthful acquisition report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcquisitionReport {
    /// Provider pages completed.
    pub pages: usize,
    /// Immutable observations selected.
    pub revisions: usize,
    /// Whether a safe partial result was retained.
    pub partial: bool,
}

/// Safe acquisition failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AcquisitionError {
    /// A normal retry may be attempted on a later worker tick.
    #[error("channel acquisition is unavailable")]
    Unavailable,
    /// A persisted provider wait prevents an early retry.
    #[error("channel acquisition is deferred")]
    Deferred,
    /// Telegram answered that no public channel has the name.
    #[error("channel does not exist")]
    NotFound,
}

/// Finite acquisition engine over an injected provider.
#[derive(Debug)]
pub struct AcquisitionEngine<P> {
    provider: P,
    revisions: RevisionRepository,
    request_timeout: Duration,
    retention: RetentionCounter,
}

type StoredCheckpoint = (Option<String>, Option<i64>, i64, i64, bool, bool);

/// The longest text of one post that is stored, in bytes. The contract allows no more, and a
/// longer post is stored with its beginning and a mark.
const MAX_BODY_BYTES: usize = 16_384;

/// How far the walk through one channel has come.
#[derive(Debug, Clone, Copy, Default)]
struct Walk {
    /// Exclusive cursor of the next page, absent at the start and at the end.
    before: Option<i64>,
    pages: usize,
    revisions: usize,
    /// Whether a post of the window has text, and Telegram gave nothing of it.
    unread: bool,
    /// Whether a whole text could not be fetched, so that this execution asks for no other one.
    whole_text_failed: bool,
}

impl<P: PublicChannelProvider> AcquisitionEngine<P> {
    /// Creates a bounded acquisition engine.
    #[must_use]
    pub fn new(provider: P, revisions: RevisionRepository, request_timeout: Duration) -> Self {
        Self {
            provider,
            revisions,
            request_timeout,
            retention: RetentionCounter::new(),
        }
    }

    /// Counts the manifests a withdrawal minimizes on `retention`, so the operator plane shows them.
    #[must_use]
    pub fn with_retention_counter(mut self, retention: RetentionCounter) -> Self {
        self.retention = retention;
        self
    }

    /// Acquires one channel under the supplied page/window bounds.
    ///
    /// # Errors
    ///
    /// Returns a safe class for provider, timeout, or storage failure.
    pub async fn execute(
        &self,
        request: &AcquisitionRequest<'_>,
    ) -> Result<AcquisitionReport, AcquisitionError> {
        let mut walk = self.resume(request).await?;
        let username = PublicChannelUsername::parse(request.username)
            .map_err(|_| AcquisitionError::Unavailable)?;
        let channel = self.resolve(request, &username, &walk).await?;
        let (start, end) = parse_window(request)?;
        let mut seen = HashSet::new();
        while walk.pages < request.max_pages {
            let fetched = tokio::time::timeout(
                self.request_timeout,
                self.provider
                    .fetch_public_posts(&channel, walk.before, request.page_size.min(100)),
            )
            .await;
            let page = match fetched {
                Ok(Ok(page)) => page,
                Ok(Err(ProviderError::FloodWait(wait))) => {
                    return self.defer(request, &walk, wait).await;
                }
                Ok(Err(_)) | Err(_) if walk.pages > 0 => {
                    self.checkpoint(request, &walk, "provider_unavailable", None)
                        .await?;
                    return Ok(walk.report(true));
                }
                Ok(Err(_)) | Err(_) => return Err(AcquisitionError::Unavailable),
            };
            let resumable = walk;
            let reached_window_start = match self
                .store_page(
                    request,
                    (&channel, &username),
                    (start, end),
                    &page,
                    &mut seen,
                    &mut walk,
                )
                .await?
            {
                StoredPage::Whole {
                    reached_window_start,
                } => reached_window_start,
                StoredPage::FloodWait(wait) => return self.defer(request, &resumable, wait).await,
            };
            walk.pages += 1;
            self.withdraw_absent(request.channel_id, walk.before, &page)
                .await?;
            // Pages arrive newest first and ids rise with time, so the first post older than the
            // window proves every later one older: the whole window has been read.
            walk.before = if reached_window_start {
                None
            } else {
                page.next_before_message_id
            };
            self.checkpoint(request, &walk, "page_committed", None)
                .await?;
            if walk.before.is_none() {
                break;
            }
        }
        let stopped = walk.before.is_some();
        self.checkpoint(
            request,
            &walk,
            if stopped { "page_limit" } else { "completed" },
            None,
        )
        .await?;
        Ok(walk.report(stopped || walk.unread))
    }

    /// Stores a flood wait, so that the run reads this page again after it.
    async fn defer<T>(
        &self,
        request: &AcquisitionRequest<'_>,
        walk: &Walk,
        wait: Duration,
    ) -> Result<T, AcquisitionError> {
        self.checkpoint(request, walk, "flood_wait", Some(wait))
            .await?;
        Err(AcquisitionError::Deferred)
    }

    /// Stores the in-window posts of one page and says whether the page reached the window start.
    ///
    /// Pages arrive newest first, so a post published before the window start proves every later
    /// one older. The page is still stored in full: its other posts may lie inside the window. A
    /// post of the window whose text cannot be had whole is stored with its beginning and a mark. A
    /// post with text that gave none of it is not stored, and `walk` says so.
    async fn store_page(
        &self,
        request: &AcquisitionRequest<'_>,
        (channel, username): (&P::Channel, &PublicChannelUsername),
        (start, end): (jiff::Timestamp, jiff::Timestamp),
        page: &ProviderPage,
        seen: &mut HashSet<(i64, Vec<u8>)>,
        walk: &mut Walk,
    ) -> Result<StoredPage, AcquisitionError> {
        let mut reached_window_start = false;
        for post in &page.posts {
            if post.deleted || (post.body.is_empty() && !post.truncated) {
                continue;
            }
            let published = post
                .published_at
                .parse::<jiff::Timestamp>()
                .map_err(|_| AcquisitionError::Unavailable)?;
            if published < start {
                reached_window_start = true;
                continue;
            }
            if published >= end {
                continue;
            }
            let (text, missing) = match self.fullest_text(channel, post, walk).await {
                Ok(fullest) => fullest,
                Err(wait) => return Ok(StoredPage::FloodWait(wait)),
            };
            if text.is_empty() {
                walk.unread |= missing;
                continue;
            }
            let body = beginning(&text, MAX_BODY_BYTES);
            let truncated = missing || body.len() < text.len();
            let digest = Sha256::digest(body.as_bytes());
            if seen.insert((post.message_id, digest.to_vec())) {
                let canonical_link =
                    format!("https://t.me/{}/{}", username.as_str(), post.message_id);
                self.revisions
                    .append(&ObservedRevision {
                        channel_id: request.channel_id,
                        provider_message_id: post.message_id,
                        body,
                        truncated,
                        canonical_link: &canonical_link,
                        published_at: &post.published_at,
                        observed_at: request.window_end,
                    })
                    .await
                    .map_err(|_| AcquisitionError::Unavailable)?;
                walk.revisions += 1;
            }
        }
        Ok(StoredPage::Whole {
            reached_window_start,
        })
    }

    /// The most text of `post` that can be had, and whether some of it is still missing.
    ///
    /// Only a post that the page gave truncated costs a request. The first failure ends the
    /// attempts of this execution, so that a provider that does not answer costs one time limit
    /// and not one for each post.
    ///
    /// # Errors
    ///
    /// Returns the flood wait that Telegram asks for.
    async fn fullest_text<'p>(
        &self,
        channel: &P::Channel,
        post: &'p ProviderPost,
        walk: &mut Walk,
    ) -> Result<(Cow<'p, str>, bool), Duration> {
        let given = Cow::Borrowed(post.body.as_str());
        if !post.truncated || walk.whole_text_failed {
            return Ok((given, post.truncated));
        }
        let fetched = tokio::time::timeout(
            self.request_timeout,
            self.provider.fetch_whole_text(channel, post.message_id),
        )
        .await;
        match fetched {
            Ok(Ok(Some(PostText { text, truncated })))
                if !truncated || text.len() > given.len() =>
            {
                Ok((Cow::Owned(text), truncated))
            }
            Ok(Ok(_)) => Ok((given, true)),
            Ok(Err(ProviderError::FloodWait(wait))) => Err(wait),
            Ok(Err(_)) | Err(_) => {
                walk.whole_text_failed = true;
                Ok((given, true))
            }
        }
    }

    /// Withdraws the stored posts this page proves are gone.
    ///
    /// The page answered a request for ids below `requested_before` (no limit for the first page of
    /// a walk), so it proves the ids from its own lowest down to that cursor; a short page, with no
    /// next cursor, reaches the start of the channel. A post without text is still on the page and
    /// so is present; a post the provider marks deleted is withdrawn wherever it lies.
    async fn withdraw_absent(
        &self,
        channel_id: Uuid,
        requested_before: Option<i64>,
        page: &ProviderPage,
    ) -> Result<(), AcquisitionError> {
        let Some(proved) = proved_range(page, requested_before) else {
            return Ok(());
        };
        let (deleted, present): (Vec<i64>, Vec<i64>) = {
            let (gone, live): (Vec<&ProviderPost>, Vec<&ProviderPost>) =
                page.posts.iter().partition(|post| post.deleted);
            (
                gone.iter().map(|post| post.message_id).collect(),
                live.iter().map(|post| post.message_id).collect(),
            )
        };
        let withdrawn = self
            .revisions
            .withdraw_missing(channel_id, proved, (&present, &deleted))
            .await
            .map_err(|_| AcquisitionError::Unavailable)?;
        if withdrawn.manifests > 0 {
            self.retention.add_manifests(withdrawn.manifests);
            tracing::info!(
                manifests = withdrawn.manifests,
                class = "manifests_withdrawn",
                "minimized manifests that held a withdrawn post"
            );
        }
        Ok(())
    }

    /// Resolves the name, and stores for the owner of the run what the answer told about it.
    async fn resolve(
        &self,
        request: &AcquisitionRequest<'_>,
        username: &PublicChannelUsername,
        walk: &Walk,
    ) -> Result<P::Channel, AcquisitionError> {
        let resolved = tokio::time::timeout(
            self.request_timeout,
            self.provider.resolve_public_channel(username),
        )
        .await;
        let told = match &resolved {
            Ok(Ok(_)) => ChannelReadState::Available,
            Ok(Err(ProviderError::ChannelNotFound)) => ChannelReadState::NotFound,
            Ok(Err(_)) | Err(_) => ChannelReadState::Unavailable,
        };
        record_read(
            self.revisions.pool(),
            request.run_id,
            request.channel_id,
            told,
        )
        .await
        .map_err(|_| AcquisitionError::Unavailable)?;
        match resolved {
            Ok(Ok(channel)) => Ok(channel),
            Ok(Err(ProviderError::FloodWait(wait))) => self.defer(request, walk, wait).await,
            Ok(Err(ProviderError::ChannelNotFound)) => Err(AcquisitionError::NotFound),
            Ok(Err(_)) | Err(_) => Err(AcquisitionError::Unavailable),
        }
    }

    async fn resume(&self, request: &AcquisitionRequest<'_>) -> Result<Walk, AcquisitionError> {
        let checkpoint: Option<StoredCheckpoint> = sqlx::query_as(
            "select checkpoint->>'state',
                    (checkpoint->>'before_message_id')::bigint,
                    coalesce((checkpoint->>'pages')::bigint, 0),
                    coalesce((checkpoint->>'revisions')::bigint, 0),
                    expires_at > now(),
                    coalesce((checkpoint->>'unread')::boolean, false)
             from channel_digests.leases
             where resource_kind = $1 and resource_id = $2",
        )
        .bind(acquisition_kind(request.channel_id))
        .bind(request.run_id)
        .fetch_optional(self.revisions.pool())
        .await
        .map_err(|_| AcquisitionError::Unavailable)?;
        let Some((state, before, pages, revisions, wait_active, unread)) = checkpoint else {
            return Ok(Walk::default());
        };
        if state.as_deref() == Some("flood_wait") && wait_active {
            return Err(AcquisitionError::Deferred);
        }
        let mut walk = Walk {
            before,
            pages: usize::try_from(pages).map_err(|_| AcquisitionError::Unavailable)?,
            revisions: usize::try_from(revisions).map_err(|_| AcquisitionError::Unavailable)?,
            unread,
            whole_text_failed: false,
        };
        if state.as_deref() == Some("completed") {
            walk.before = None;
            walk.pages = request.max_pages;
        }
        Ok(walk)
    }

    async fn checkpoint(
        &self,
        request: &AcquisitionRequest<'_>,
        walk: &Walk,
        state: &str,
        retry_after: Option<Duration>,
    ) -> Result<(), AcquisitionError> {
        let retry_seconds =
            retry_after.map(|wait| i64::try_from(wait.as_secs().clamp(1, 3_600)).unwrap_or(3_600));
        sqlx::query(
            "insert into channel_digests.leases (resource_kind, resource_id, holder_id, acquired_at, expires_at, checkpoint)
             values ($1, $2, $3, now(),
                     case when $8::bigint is null then now() + interval '5 minutes'
                          else now() + ($8 * interval '1 second') end,
                     jsonb_build_object('channel_id', $4::text, 'before_message_id', $5,
                                        'pages', $6, 'revisions', $7, 'state', $9,
                                        'unread', $10))
             on conflict (resource_kind, resource_id) do update
             set checkpoint = excluded.checkpoint, acquired_at = excluded.acquired_at,
                 expires_at = excluded.expires_at, holder_id = excluded.holder_id",
        )
        .bind(acquisition_kind(request.channel_id))
        .bind(request.run_id)
        .bind(Uuid::now_v7())
        .bind(request.channel_id)
        .bind(walk.before)
        .bind(i64::try_from(walk.pages).map_err(|_| AcquisitionError::Unavailable)?)
        .bind(i64::try_from(walk.revisions).map_err(|_| AcquisitionError::Unavailable)?)
        .bind(retry_seconds)
        .bind(state)
        .bind(walk.unread)
        .execute(self.revisions.pool())
        .await
        .map_err(|_| AcquisitionError::Unavailable)?;
        Ok(())
    }
}

impl Walk {
    fn report(&self, partial: bool) -> AcquisitionReport {
        AcquisitionReport {
            pages: self.pages,
            revisions: self.revisions,
            partial,
        }
    }
}

/// What became of one page.
enum StoredPage {
    Whole {
        /// Whether the page held a post from before the window.
        reached_window_start: bool,
    },
    /// Telegram asks to wait, and the page has to be read again.
    FloodWait(Duration),
}

/// The ids a page proves: from its lowest id, or from the channel start for a short last page.
///
/// A page with a next cursor and no post proves nothing, so the range is absent.
fn proved_range(page: &ProviderPage, requested_before: Option<i64>) -> Option<ProvedIdRange> {
    if page.next_before_message_id.is_none() {
        return Some(ProvedIdRange {
            lowest: i64::MIN,
            below: requested_before,
        });
    }
    page.posts
        .iter()
        .map(|post| post.message_id)
        .min()
        .map(|lowest| ProvedIdRange {
            lowest,
            below: requested_before,
        })
}

fn acquisition_kind(channel_id: Uuid) -> String {
    format!("acquisition:{channel_id}")
}

fn parse_window(
    request: &AcquisitionRequest<'_>,
) -> Result<(jiff::Timestamp, jiff::Timestamp), AcquisitionError> {
    let start = request
        .window_start
        .parse()
        .map_err(|_| AcquisitionError::Unavailable)?;
    let end = request
        .window_end
        .parse()
        .map_err(|_| AcquisitionError::Unavailable)?;
    Ok((start, end))
}
