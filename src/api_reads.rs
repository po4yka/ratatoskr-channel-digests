//! The queries behind the owner reads of the API. Each of them names the owner.

use std::collections::{HashMap, HashSet};

use sqlx::postgres::PgRow;
use sqlx::{FromRow, Row as _};
use uuid::Uuid;

/// The prefix of a citation, which names one revision of a post.
const CITATION_PREFIX: &str = "channel-post-revision:";

/// Why a read has no answer.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ReadError {
    /// The cursor names no item of the owner.
    Cursor,
    /// The database did not answer.
    Storage,
}

impl From<sqlx::Error> for ReadError {
    fn from(_: sqlx::Error) -> Self {
        Self::Storage
    }
}

/// Which part of a list is read: `limit` items after the item `after`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Slice {
    pub(crate) after: Option<Uuid>,
    pub(crate) limit: usize,
}

/// One page, and the identity after which the next one starts.
#[derive(Debug)]
pub(crate) struct Page<T> {
    pub(crate) items: Vec<T>,
    pub(crate) next: Option<Uuid>,
}

impl<T> Page<T> {
    /// Cuts `items`, which hold one item more than the limit when there is a next page.
    fn cut(mut items: Vec<T>, limit: usize, identity: impl Fn(&T) -> Uuid) -> Self {
        let more = items.len() > limit;
        items.truncate(limit);
        let next = items.last().filter(|_| more).map(identity);
        Self { items, next }
    }
}

/// One subscription with the last read of its channel.
#[derive(Debug)]
pub(crate) struct SubscriptionRow {
    pub(crate) subscription_id: Uuid,
    pub(crate) username: String,
    pub(crate) enabled: bool,
    pub(crate) read_state: String,
    pub(crate) read_state_at: Option<String>,
}

impl FromRow<'_, PgRow> for SubscriptionRow {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            subscription_id: row.try_get("subscription_id")?,
            username: row.try_get("username")?,
            enabled: row.try_get("enabled")?,
            read_state: row.try_get("read_state")?,
            read_state_at: row.try_get("read_state_at")?,
        })
    }
}

/// One result with the facts of its run.
#[derive(Debug)]
pub(crate) struct ResultRow {
    pub(crate) result_id: Uuid,
    pub(crate) run_id: Uuid,
    pub(crate) manifest_id: Uuid,
    pub(crate) outcome: String,
    pub(crate) recap_id: Option<Uuid>,
    pub(crate) result_digest_hex: Option<String>,
    pub(crate) citation_count: i32,
    pub(crate) safe_failure_class: Option<String>,
    pub(crate) created_at: String,
    pub(crate) window_start: String,
    pub(crate) window_end: String,
    pub(crate) output_language: String,
    pub(crate) trigger: String,
}

impl FromRow<'_, PgRow> for ResultRow {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            result_id: row.try_get("result_id")?,
            run_id: row.try_get("run_id")?,
            manifest_id: row.try_get("manifest_id")?,
            outcome: row.try_get("outcome")?,
            recap_id: row.try_get("recap_id")?,
            result_digest_hex: row.try_get("result_digest_hex")?,
            citation_count: row.try_get("citation_count")?,
            safe_failure_class: row.try_get("safe_failure_class")?,
            created_at: row.try_get("created_at")?,
            window_start: row.try_get("window_start")?,
            window_end: row.try_get("window_end")?,
            output_language: row.try_get("output_language")?,
            trigger: row.try_get("trigger")?,
        })
    }
}

/// The columns of a [`ResultRow`], for a list and for one result.
macro_rules! result_rows {
    () => {
        "select d.result_id, d.run_id, d.manifest_id, d.outcome, d.recap_id, d.result_digest_hex,
                d.citation_count, d.safe_failure_class,
                to_char(d.created_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
                    as created_at,
                to_char(r.window_start at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
                    as window_start,
                to_char(r.window_end at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
                    as window_end,
                r.output_language, r.trigger
         from channel_digests.digest_results d join channel_digests.digest_runs r using (run_id) "
    };
}

/// The post behind one citation, without its text.
#[derive(Debug)]
pub(crate) struct CitedSource {
    pub(crate) citation: String,
    pub(crate) channel_username: String,
    pub(crate) published_at: String,
    pub(crate) public_link: String,
}

/// Refuses a cursor that names no item of the owner. An item is never deleted, and its place in the
/// list does not change.
async fn check_cursor(
    pool: &sqlx::PgPool,
    statement: &'static str,
    owner: Uuid,
    slice: Slice,
) -> Result<(), ReadError> {
    let Some(after) = slice.after else {
        return Ok(());
    };
    let known: bool = sqlx::query_scalar(statement)
        .bind(after)
        .bind(owner)
        .fetch_one(pool)
        .await?;
    if known {
        Ok(())
    } else {
        Err(ReadError::Cursor)
    }
}

/// The number of rows that shows whether a next page exists.
fn one_more(limit: usize) -> i64 {
    i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX)
}

/// The subscriptions of `owner`, newest first activation first.
pub(crate) async fn subscriptions(
    pool: &sqlx::PgPool,
    owner: Uuid,
    slice: Slice,
) -> Result<Page<SubscriptionRow>, ReadError> {
    check_cursor(
        pool,
        "select exists (select from channel_digests.subscriptions
                        where subscription_id = $1 and owner_id = $2)",
        owner,
        slice,
    )
    .await?;
    let rows: Vec<SubscriptionRow> = sqlx::query_as(
        "select s.subscription_id, c.username, s.enabled, s.read_state,
                to_char(s.read_state_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
                    as read_state_at
         from channel_digests.subscriptions s join channel_digests.channels c using (channel_id)
         where s.owner_id = $1
           and ($2::uuid is null or (s.first_activated_at, s.subscription_id) < (
               select last.first_activated_at, last.subscription_id
               from channel_digests.subscriptions last
               where last.subscription_id = $2 and last.owner_id = $1))
         order by s.first_activated_at desc, s.subscription_id desc limit $3",
    )
    .bind(owner)
    .bind(slice.after)
    .bind(one_more(slice.limit))
    .fetch_all(pool)
    .await?;
    Ok(Page::cut(rows, slice.limit, |row| row.subscription_id))
}

/// The results of `owner`, newest first.
pub(crate) async fn results(
    pool: &sqlx::PgPool,
    owner: Uuid,
    slice: Slice,
) -> Result<Page<ResultRow>, ReadError> {
    check_cursor(
        pool,
        "select exists (select from channel_digests.digest_results
                        where result_id = $1 and owner_id = $2)",
        owner,
        slice,
    )
    .await?;
    let rows: Vec<ResultRow> = sqlx::query_as(concat!(
        result_rows!(),
        "where d.owner_id = $1
           and ($2::uuid is null or (d.created_at, d.result_id) < (
               select last.created_at, last.result_id
               from channel_digests.digest_results last
               where last.result_id = $2 and last.owner_id = $1))
         order by d.created_at desc, d.result_id desc limit $3"
    ))
    .bind(owner)
    .bind(slice.after)
    .bind(one_more(slice.limit))
    .fetch_all(pool)
    .await?;
    Ok(Page::cut(rows, slice.limit, |row| row.result_id))
}

/// One result of `owner`; a foreign one looks like an absent one.
pub(crate) async fn result(
    pool: &sqlx::PgPool,
    owner: Uuid,
    result_id: Uuid,
) -> Result<Option<ResultRow>, ReadError> {
    let row = sqlx::query_as(concat!(
        result_rows!(),
        "where d.result_id = $1 and d.owner_id = $2"
    ))
    .bind(result_id)
    .bind(owner)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// The posts behind `citations`, each once and in the order of the first citation.
///
/// Only a post of the manifest `manifest_id` of `owner` is given. The link and the time stay when
/// retention or a withdrawal removes the text. A citation without such a post is left out.
pub(crate) async fn cited_sources(
    pool: &sqlx::PgPool,
    owner: Uuid,
    manifest_id: Uuid,
    citations: impl IntoIterator<Item = &str>,
) -> Result<Vec<CitedSource>, ReadError> {
    let mut seen = HashSet::new();
    let distinct: Vec<&str> = citations
        .into_iter()
        .filter(|citation| seen.insert(*citation))
        .collect();
    let revisions: Vec<Uuid> = distinct
        .iter()
        .filter_map(|text| revision_of(text))
        .collect();
    let rows: Vec<(Uuid, String, String, String)> = sqlx::query_as(
        "select p.revision_id, c.username,
                to_char(p.published_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
                p.canonical_link
         from channel_digests.post_revisions p
         join channel_digests.channels c using (channel_id)
         join channel_digests.digest_manifest_sources s using (channel_id, provider_message_id)
         join channel_digests.digest_manifests m using (manifest_id)
         where m.manifest_id = $1 and m.owner_id = $2 and p.revision_id = any($3)",
    )
    .bind(manifest_id)
    .bind(owner)
    .bind(revisions)
    .fetch_all(pool)
    .await?;
    let mut stored: HashMap<Uuid, (String, String, String)> = rows
        .into_iter()
        .map(|(revision, username, published_at, link)| (revision, (username, published_at, link)))
        .collect();
    let cited = distinct.len();
    let sources: Vec<CitedSource> = distinct
        .into_iter()
        .filter_map(|citation| {
            let (channel_username, published_at, public_link) =
                stored.remove(&revision_of(citation)?)?;
            Some(CitedSource {
                citation: citation.to_owned(),
                channel_username,
                published_at,
                public_link,
            })
        })
        .collect();
    if sources.len() < cited {
        tracing::warn!(
            cited,
            found = sources.len(),
            class = "cited_source_missing",
            "a recap cites a revision that its manifest does not hold"
        );
    }
    Ok(sources)
}

fn revision_of(citation: &str) -> Option<Uuid> {
    Uuid::parse_str(citation.strip_prefix(CITATION_PREFIX)?).ok()
}
