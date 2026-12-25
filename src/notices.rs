//! What this service tells the owner of a schedule through the bot, and that it tells it once.
//!
//! Every function works in the transaction that stores the fact it tells. The runs that a person
//! starts are not told here: Platform reports the end of their operation.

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

const READY_TITLE: &str = "Your channel digest is ready";
const FAILED_TITLE: &str = "The scheduled channel digest failed";
const SESSION_TITLE: &str = "Channel digests stopped";
const SESSION_MESSAGE: &str = "Telegram no longer accepts the session that reads your channels, so no new \
    digest is made. Sign in to Telegram again to create a new session, replace the two session \
    files of the channel digest worker, and restart the worker.";

/// A notification could not be queued.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NoticeError {
    /// The notification is not a valid contract value.
    #[error("notification is invalid")]
    Invalid,
    /// The transaction failed, and nothing of it is stored.
    #[error("notification storage is unavailable")]
    Storage(#[from] sqlx::Error),
}

/// Why no digest came. The owner is told each reason once until it is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    /// Telegram refuses the session. It is over when a session works, not when a run ends well.
    SessionRefused,
    /// The posts could not be read, or only in part, and none was found.
    ProviderUnavailable,
    /// Telegram has no public channel with a subscribed name, and no post was found.
    ChannelsNotFound,
    /// The posts form no valid manifest.
    ManifestInvalid,
    /// The run did not end in time.
    DeadlineExceeded,
    /// Knowledge got no answer from a service that it needs.
    RecapUnavailable,
    /// Knowledge made no valid text from the posts.
    RecapFailed,
}

impl Reason {
    /// The stored name.
    fn as_str(self) -> &'static str {
        match self {
            Self::SessionRefused => "session_refused",
            Self::ProviderUnavailable => "provider_unavailable",
            Self::ChannelsNotFound => "channels_not_found",
            Self::ManifestInvalid => "manifest_invalid",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::RecapUnavailable => "recap_unavailable",
            Self::RecapFailed => "recap_failed",
        }
    }

    /// The title, and the detail that says why and what to do.
    fn text(self) -> (&'static str, String) {
        let detail = match self {
            Self::SessionRefused => return (SESSION_TITLE, SESSION_MESSAGE.to_owned()),
            Self::ProviderUnavailable => {
                "The posts of your channels could not be read from Telegram. The next scheduled run \
                 tries again. For a digest before that, start one in Ratatoskr under Channel digests."
            }
            Self::ChannelsNotFound => {
                "No post was found, and Telegram has no public channel for one or more of the names \
                 that you follow. Correct them in Ratatoskr under Channel digests."
            }
            Self::ManifestInvalid => {
                "The posts that were found cannot form a digest. The next scheduled run tries again \
                 with newer posts."
            }
            Self::DeadlineExceeded => {
                "It did not finish in time. The next scheduled run tries again. For a digest before \
                 that, start one in Ratatoskr under Channel digests."
            }
            Self::RecapUnavailable => {
                "The posts were read, but a service that is needed to write the text did not answer. \
                 The next scheduled run tries again. For a digest before that, start one in \
                 Ratatoskr under Channel digests."
            }
            Self::RecapFailed => {
                "The posts were read, but no valid text could be made from them. The next scheduled \
                 run tries again with newer posts."
            }
        };
        (
            FAILED_TITLE,
            format!("{detail} You get this message once, until a scheduled run ends well."),
        )
    }
}

/// A digest that its owner can read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadyDigest<'a> {
    pub(crate) result_id: Uuid,
    /// Posts in the text, and the channels they are from.
    pub(crate) posts: u16,
    pub(crate) channels: u16,
    /// Whether posts of the window are missing.
    pub(crate) partial: bool,
    /// Address of the web client, without a slash at its end.
    pub(crate) web_base_url: Option<&'a str>,
}

impl ReadyDigest<'_> {
    fn text(&self) -> String {
        let plural = |count| if count == 1 { "" } else { "s" };
        let missing = if self.partial {
            " Some posts of this period are missing."
        } else {
            ""
        };
        let place = self.web_base_url.map_or_else(
            || " in Ratatoskr under Channel digests.".to_owned(),
            |web| format!(": {web}/digests/{}", self.result_id),
        );
        format!(
            "It covers {} post{} from {} channel{}.{missing} Read it{place}",
            self.posts,
            plural(self.posts),
            self.channels,
            plural(self.channels),
        )
    }
}

/// Tells the owner of a scheduled run that its digest can be read, and forgets its failures.
pub(crate) async fn digest_ready(
    connection: &mut PgConnection,
    (run_id, owner_id): (Uuid, Uuid),
    digest: ReadyDigest<'_>,
) -> Result<(), NoticeError> {
    if !is_scheduled(connection, run_id).await? {
        return Ok(());
    }
    lock_owner(connection, owner_id).await?;
    forget_failures(connection, owner_id).await?;
    sqlx::query(
        "insert into channel_digests.unannounced_digests (run_id, owner_id, window_end, detail)
         select run_id, owner_id, window_end, $2 from channel_digests.digest_runs where run_id = $1",
    )
    .bind(run_id)
    .bind(digest.text())
    .execute(&mut *connection)
    .await?;
    announce_when_last(connection, (run_id, owner_id)).await
}

/// Forgets the failures of the schedule when a scheduled run found nothing new. That is no news.
pub(crate) async fn nothing_new(
    connection: &mut PgConnection,
    (run_id, owner_id): (Uuid, Uuid),
) -> Result<(), NoticeError> {
    if !is_scheduled(connection, run_id).await? {
        return Ok(());
    }
    lock_owner(connection, owner_id).await?;
    forget_failures(connection, owner_id).await?;
    announce_when_last(connection, (run_id, owner_id)).await
}

/// Tells the owner of a scheduled run that it failed, unless the owner knows the reason already.
/// Without a `reason` another message tells the failure.
pub(crate) async fn run_failed(
    connection: &mut PgConnection,
    (run_id, owner_id): (Uuid, Uuid),
    reason: Option<Reason>,
) -> Result<(), NoticeError> {
    if !is_scheduled(connection, run_id).await? {
        return Ok(());
    }
    lock_owner(connection, owner_id).await?;
    if let Some(reason) = reason {
        tell_once(connection, owner_id, reason, Some(run_id)).await?;
    }
    announce_when_last(connection, (run_id, owner_id)).await
}

/// Announces the newest digest that is ready when `run_id` was the last open scheduled run of its
/// owner. After a time without power Platform asks for every digest that was due, and the owner gets
/// one message for all of them.
async fn announce_when_last(
    connection: &mut PgConnection,
    (run_id, owner_id): (Uuid, Uuid),
) -> Result<(), NoticeError> {
    let others_open: bool = sqlx::query_scalar(
        "select exists (select 1 from channel_digests.digest_runs
          where owner_id = $1 and trigger = 'scheduled' and run_id <> $2
            and state not in ('completed', 'partial', 'failed'))",
    )
    .bind(owner_id)
    .bind(run_id)
    .fetch_one(&mut *connection)
    .await?;
    if others_open {
        return Ok(());
    }
    let ready: Vec<(Uuid, String)> = sqlx::query_as(
        "with ready as (
             delete from channel_digests.unannounced_digests where owner_id = $1
             returning run_id, window_end, detail
         )
         select run_id, detail from ready order by window_end desc, run_id desc",
    )
    .bind(owner_id)
    .fetch_all(&mut *connection)
    .await?;
    let Some((newest, detail)) = ready.first() else {
        return Ok(());
    };
    let detail = match ready.len() {
        1 => detail.clone(),
        count => format!("This is the newest of {count} digests that are ready now. {detail}"),
    };
    raise(
        connection,
        owner_id,
        NotificationClass::AnalysisReady,
        (READY_TITLE, detail),
        Some(*newest),
    )
    .await
}

/// Lets the scheduled runs of one owner end one after the other, so that exactly one of them is the
/// last. It is the lock of `channel_digests.set_subscription`.
async fn lock_owner(connection: &mut PgConnection, owner_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1::text, 0))")
        .bind(owner_id)
        .execute(connection)
        .await?;
    Ok(())
}

/// Raises the notification of `reason` when it is new for this owner.
///
/// A second worker that has the same news waits for the transaction of the first one at the row.
pub(crate) async fn tell_once(
    connection: &mut PgConnection,
    owner_id: Uuid,
    reason: Reason,
    run_id: Option<Uuid>,
) -> Result<(), NoticeError> {
    let new = sqlx::query(
        "insert into channel_digests.announced_failures (owner_id, reason) values ($1, $2) on conflict do nothing",
    )
    .bind(owner_id)
    .bind(reason.as_str())
    .execute(&mut *connection)
    .await?;
    if new.rows_affected() == 0 {
        return Ok(());
    }
    raise(
        connection,
        owner_id,
        NotificationClass::OperationFailed,
        reason.text(),
        run_id,
    )
    .await
}

/// Forgets for every owner that Telegram refused the session.
pub(crate) async fn session_works(connection: &mut PgConnection) -> Result<(), sqlx::Error> {
    sqlx::query("delete from channel_digests.announced_failures where reason = $1")
        .bind(Reason::SessionRefused.as_str())
        .execute(connection)
        .await?;
    Ok(())
}

async fn forget_failures(connection: &mut PgConnection, owner_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "delete from channel_digests.announced_failures where owner_id = $1 and reason <> $2",
    )
    .bind(owner_id)
    .bind(Reason::SessionRefused.as_str())
    .execute(connection)
    .await?;
    Ok(())
}

async fn is_scheduled(connection: &mut PgConnection, run_id: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from channel_digests.digest_runs where run_id = $1 and trigger = 'scheduled')",
    )
    .bind(run_id)
    .fetch_one(connection)
    .await
}

/// Queues one notification. A run has one at most, because its ids come from the run.
async fn raise(
    connection: &mut PgConnection,
    owner_id: Uuid,
    class: NotificationClass,
    (title, message): (&str, String),
    run_id: Option<Uuid>,
) -> Result<(), NoticeError> {
    let id = |kind: &str| {
        run_id.map_or_else(Uuid::now_v7, |run_id| {
            messaging::derived_id(NOTIFICATION_SUBJECT, &format!("{kind}:{run_id}"))
        })
    };
    let notification = NotificationRaised {
        notification_id: NotificationId(id("notification")),
        class_registry_version: NOTIFICATION_CLASS_REGISTRY_VERSION,
        class,
        recipient: TenantRef::of_user(UserId(owner_id)),
        title: SafeMessage::parse(title).map_err(|_| NoticeError::Invalid)?,
        message: Some(SafeMessage::parse(&message).map_err(|_| NoticeError::Invalid)?),
        operation_ref: None,
        analysis_ref: None,
        priority_hint: None,
        quiet_hours: None,
        extensions: Extensions::new(),
    };
    messaging::enqueue(
        connection,
        &OutboxRow {
            outbox_id: id("event"),
            subject: NOTIFICATION_SUBJECT.to_owned(),
            owner_id,
            causation_ref: None,
            created_at: WireTimestamp::now(),
            payload: serde_json::to_value(&notification).map_err(|_| NoticeError::Invalid)?,
        },
    )
    .await
    .map_err(|error| match error {
        EnqueueError::Invalid(_) => NoticeError::Invalid,
        EnqueueError::Storage(error) => NoticeError::Storage(error),
    })
}
