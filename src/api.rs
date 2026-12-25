//! Loopback service-authenticated owner projections.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use ratatoskr_channel_digest_contracts::{
    ChannelDigestFailureClass, ChannelDigestOutcome, ChannelDigestRecapDocument,
    ChannelDigestResultId, ChannelDigestResultPage, ChannelDigestResultSummary,
    ChannelDigestResultView, ChannelDigestRunId, ChannelDigestSubscriptionId,
    ChannelDigestSubscriptionPage, ChannelDigestSubscriptionView, ChannelUsername, DigestWindow,
    HEADER_DIGEST_RUN_ID, HEADER_MANIFEST_DIGEST, HEADER_OWNER_ID,
};
use ratatoskr_identifiers::{
    ContentDigest, DigestAlgorithm, DigestHex, Extensions, UserId, WireTimestamp,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::api_reads::{self, ReadError, ResultRow, Slice, SubscriptionRow};
use crate::{KnowledgeResultReadError, KnowledgeResultReader};

#[derive(Debug, Clone)]
pub(crate) struct ApiState {
    pool: sqlx::PgPool,
    secret: Arc<str>,
    page_limit: usize,
    result_reader: KnowledgeResultReader,
}

#[derive(Debug, Clone, Copy)]
struct AuthorizedOwner(Uuid);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageQuery {
    #[serde(default = "default_page_size")]
    page_size: usize,
    cursor: Option<String>,
}

fn default_page_size() -> usize {
    50
}

pub(crate) fn router(
    pool: sqlx::PgPool,
    secret: String,
    page_limit: usize,
    body_limit: usize,
    result_reader: KnowledgeResultReader,
) -> Router {
    let state = ApiState {
        pool,
        secret: Arc::from(secret),
        page_limit,
        result_reader,
    };
    let owner_scoped = Router::new()
        .route("/subscriptions", get(list_subscriptions))
        .route("/manifests/{manifest_id}", get(get_manifest))
        .route("/results", get(list_results))
        .route("/results/{result_id}", get(get_result))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(middleware::from_fn(require_owner))
        .layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state.clone());
    let readiness = Router::new()
        .route("/ready", get(ready))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state);
    Router::new()
        .nest("/v1", owner_scoped)
        .merge(readiness)
        .layer(middleware::from_fn(no_store))
}

/// Requires the fixed service bearer. It is the whole authorization of `/ready`.
async fn authorize(State(state): State<ApiState>, request: Request, next: Next) -> Response {
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if !supplied.is_some_and(|value| constant_time_equal(value.as_bytes(), state.secret.as_bytes()))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

/// Requires the bare user UUID of the owner every `/v1` read is scoped to.
async fn require_owner(mut request: Request, next: Next) -> Response {
    let owner = request
        .headers()
        .get(HEADER_OWNER_ID)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| UserId::parse(value).ok());
    let Some(owner) = owner else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    request.extensions_mut().insert(AuthorizedOwner(owner.0));
    next.run(request).await
}

async fn no_store(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn ready(State(state): State<ApiState>) -> StatusCode {
    match sqlx::query("select 1").execute(&state.pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

/// Largest page size a caller may ask for, fixed by the public contract.
const MAX_REQUESTED_PAGE_SIZE: usize = 100;

/// The requested part of a list.
///
/// A valid page size is clamped to the configured ceiling instead of refused, so a lower
/// `RATATOSKR__LIMITS__PAGE_SIZE` cannot turn Platform's valid request into a client error.
fn slice(state: &ApiState, page: &PageQuery) -> Result<Slice, StatusCode> {
    if page.page_size == 0 || page.page_size > MAX_REQUESTED_PAGE_SIZE {
        return Err(StatusCode::BAD_REQUEST);
    }
    let after = page
        .cursor
        .as_deref()
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    Ok(Slice {
        after,
        limit: page.page_size.min(state.page_limit),
    })
}

fn read_failure(error: ReadError) -> StatusCode {
    match error {
        ReadError::Cursor => StatusCode::BAD_REQUEST,
        ReadError::Storage => {
            result_failure(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
        }
    }
}

fn stored_value_invalid() -> StatusCode {
    result_failure(StatusCode::INTERNAL_SERVER_ERROR, "stored_value_invalid")
}

async fn list_subscriptions(
    State(state): State<ApiState>,
    Extension(owner): Extension<AuthorizedOwner>,
    Query(page): Query<PageQuery>,
) -> Result<Json<ChannelDigestSubscriptionPage>, StatusCode> {
    let page = api_reads::subscriptions(&state.pool, owner.0, slice(&state, &page)?)
        .await
        .map_err(read_failure)?;
    Ok(Json(ChannelDigestSubscriptionPage {
        subscriptions: page
            .items
            .iter()
            .map(subscription_view)
            .collect::<Option<_>>()
            .ok_or_else(stored_value_invalid)?,
        extensions: next_cursor(page.next).ok_or_else(stored_value_invalid)?,
    }))
}

fn subscription_view(row: &SubscriptionRow) -> Option<ChannelDigestSubscriptionView> {
    let mut read = serde_json::json!({ "read_state": row.read_state });
    if let Some(at) = &row.read_state_at {
        read.as_object_mut()?
            .insert("read_state_at".to_owned(), serde_json::json!(instant(at)?));
    }
    Some(ChannelDigestSubscriptionView {
        subscription_id: ChannelDigestSubscriptionId::parse(&row.subscription_id.to_string())
            .ok()?,
        channel_username: ChannelUsername::parse(&row.username).ok()?,
        enabled: row.enabled,
        extensions: members(read)?,
    })
}

fn next_cursor(next: Option<Uuid>) -> Option<Extensions> {
    next.map_or_else(
        || Some(Extensions::new()),
        |next| members(serde_json::json!({ "next_cursor": next })),
    )
}

fn members(value: serde_json::Value) -> Option<Extensions> {
    serde_json::from_value(value).ok()
}

/// The stored instant as the contract writes it.
fn instant(stored: &str) -> Option<WireTimestamp> {
    stored
        .parse::<jiff::Timestamp>()
        .map(WireTimestamp::from_jiff)
        .ok()
}

/// Serves the stored canonical manifest text verbatim when every claim matches the stored row.
///
/// An absent manifest, another owner's manifest, a missing claim and a mismatching claim are all
/// the same empty 404. A manifest whose text was minimized by retention or a withdrawal answers an
/// empty 410, and only to a caller whose owner, run and digest claims all match: the claims gate
/// the row, so nobody else learns that it ever existed.
async fn get_manifest(
    State(state): State<ApiState>,
    Extension(owner): Extension<AuthorizedOwner>,
    Path(manifest_id): Path<Uuid>,
    headers: HeaderMap,
) -> Response {
    let run_id = header_text(&headers, HEADER_DIGEST_RUN_ID)
        .and_then(|value| ChannelDigestRunId::parse(value).ok());
    let digest = header_text(&headers, HEADER_MANIFEST_DIGEST)
        .and_then(|value| DigestHex::parse(value).ok());
    let (Some(run_id), Some(digest)) = (run_id, digest) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let row: Result<Option<(Option<String>,)>, _> = sqlx::query_as(
        "select canonical_text from channel_digests.digest_manifests where manifest_id = $1 and owner_id = $2 and run_id = $3 and sha256 = $4",
    )
    .bind(manifest_id)
    .bind(owner.0)
    .bind(run_id.as_uuid())
    .bind(digest.as_str())
    .fetch_optional(&state.pool)
    .await;
    match row {
        Ok(Some((Some(text),))) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            text,
        )
            .into_response(),
        Ok(Some((None,))) => StatusCode::GONE.into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

async fn list_results(
    State(state): State<ApiState>,
    Extension(owner): Extension<AuthorizedOwner>,
    Query(page): Query<PageQuery>,
) -> Result<Json<ChannelDigestResultPage>, StatusCode> {
    let page = api_reads::results(&state.pool, owner.0, slice(&state, &page)?)
        .await
        .map_err(read_failure)?;
    Ok(Json(ChannelDigestResultPage {
        results: page
            .items
            .iter()
            .map(result_summary)
            .collect::<Option<_>>()
            .ok_or_else(stored_value_invalid)?,
        extensions: next_cursor(page.next).ok_or_else(stored_value_invalid)?,
    }))
}

fn result_summary(row: &ResultRow) -> Option<ChannelDigestResultSummary> {
    Some(ChannelDigestResultSummary {
        result_id: ChannelDigestResultId::parse(&row.result_id.to_string()).ok()?,
        run_id: ChannelDigestRunId::parse(&row.run_id.to_string()).ok()?,
        outcome: outcome_of(&row.outcome)?,
        safe_failure_class: failure_class(row)?,
        created_at: instant(&row.created_at)?,
        extensions: members(run_facts(row)?)?,
    })
}

/// The failure class of a failed result. The outer `None` is an invalid stored value.
#[allow(
    clippy::option_option,
    reason = "an absent class and an invalid one are different answers"
)]
fn failure_class(row: &ResultRow) -> Option<Option<ChannelDigestFailureClass>> {
    row.safe_failure_class
        .as_deref()
        .map(ChannelDigestFailureClass::parse)
        .transpose()
        .ok()
}

/// What the run of a result was asked for.
fn run_facts(row: &ResultRow) -> Option<serde_json::Value> {
    let window = DigestWindow::new(instant(&row.window_start)?, instant(&row.window_end)?).ok()?;
    Some(serde_json::json!({
        "window": window,
        "output_language": row.output_language,
        "trigger": row.trigger,
    }))
}

fn outcome_of(stored: &str) -> Option<ChannelDigestOutcome> {
    match stored {
        "completed" => Some(ChannelDigestOutcome::Completed),
        "partial" => Some(ChannelDigestOutcome::Partial),
        "failed" => Some(ChannelDigestOutcome::Failed),
        _ => None,
    }
}

async fn get_result(
    State(state): State<ApiState>,
    Extension(owner): Extension<AuthorizedOwner>,
    Path(result_id): Path<Uuid>,
) -> Result<Json<ChannelDigestResultView>, StatusCode> {
    let row = api_reads::result(&state.pool, owner.0, result_id)
        .await
        .map_err(read_failure)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let mut view = local_view(&row).ok_or_else(stored_value_invalid)?;
    if view.outcome != ChannelDigestOutcome::Failed {
        add_recap(&state, owner, &row, &mut view).await?;
    }
    Ok(Json(view))
}

/// The members of a result view that this service holds. They are all that a failed result has.
fn local_view(row: &ResultRow) -> Option<ChannelDigestResultView> {
    let mut facts = run_facts(row)?;
    facts.as_object_mut()?.insert(
        "created_at".to_owned(),
        serde_json::json!(instant(&row.created_at)?),
    );
    Some(ChannelDigestResultView {
        result_id: ChannelDigestResultId::parse(&row.result_id.to_string()).ok()?,
        run_id: ChannelDigestRunId::parse(&row.run_id.to_string()).ok()?,
        outcome: outcome_of(&row.outcome)?,
        recap_id: None,
        citation_count: None,
        result_digest: None,
        recap: None,
        safe_failure_class: failure_class(row)?,
        extensions: members(facts)?,
    })
}

/// Reads the recap of a completed or partial result from Knowledge, and its sources from here.
async fn add_recap(
    state: &ApiState,
    owner: AuthorizedOwner,
    row: &ResultRow,
    view: &mut ChannelDigestResultView,
) -> Result<(), StatusCode> {
    let (Some(recap_id), Some(digest_hex)) = (row.recap_id, row.result_digest_hex.as_deref())
    else {
        return Err(result_failure(
            StatusCode::BAD_GATEWAY,
            "local_linkage_invalid",
        ));
    };
    let projection = state
        .result_reader
        .read(recap_id, digest_hex)
        .await
        .map_err(|error| match error {
            KnowledgeResultReadError::Unavailable => {
                result_failure(StatusCode::SERVICE_UNAVAILABLE, "upstream_unavailable")
            }
            KnowledgeResultReadError::Invalid => {
                result_failure(StatusCode::BAD_GATEWAY, "upstream_invalid")
            }
        })?;
    let recap = projection
        .recap
        .as_object()
        .cloned()
        .ok_or_else(|| result_failure(StatusCode::BAD_GATEWAY, "upstream_invalid"))?;
    let sources = api_reads::cited_sources(
        &state.pool,
        owner.0,
        row.manifest_id,
        citations(&projection.recap),
    )
    .await
    .map_err(read_failure)?;
    let sources: Vec<serde_json::Value> = sources
        .iter()
        .map(|source| {
            Some(serde_json::json!({
                "citation": source.citation,
                "channel_username": source.channel_username,
                "published_at": instant(&source.published_at)?,
                "public_link": source.public_link,
            }))
        })
        .collect::<Option<_>>()
        .ok_or_else(stored_value_invalid)?;
    let mut facts = serde_json::to_value(&view.extensions).map_err(|_| stored_value_invalid())?;
    if let Some(facts) = facts.as_object_mut() {
        facts.insert("sources".to_owned(), sources.into());
    }
    view.extensions = members(facts).ok_or_else(stored_value_invalid)?;
    view.recap_id = Some(recap_id);
    view.citation_count =
        Some(u16::try_from(row.citation_count).map_err(|_| stored_value_invalid())?);
    view.result_digest = Some(ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse(&projection.result_digest_hex).map_err(|_| stored_value_invalid())?,
    });
    view.recap = Some(ChannelDigestRecapDocument { members: recap });
    Ok(())
}

/// The citations of a recap: those of the topics, then those of the notable items.
fn citations(recap: &serde_json::Value) -> impl Iterator<Item = &str> {
    ["topics", "notable_items"]
        .into_iter()
        .filter_map(|part| recap.get(part)?.as_array())
        .flatten()
        .filter_map(|item| item.get("citations")?.as_array())
        .flatten()
        .filter_map(serde_json::Value::as_str)
}

fn result_failure(status: StatusCode, outcome: &'static str) -> StatusCode {
    tracing::warn!(result_read_outcome = outcome, "digest result read failed");
    status
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        difference |= usize::from(
            left.get(index).copied().unwrap_or(0) ^ right.get(index).copied().unwrap_or(0),
        );
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt as _;

    use super::*;
    use crate::{Config, Role};

    #[tokio::test]
    async fn ready_answers_503_when_the_pool_is_closed() -> Result<(), Box<dyn std::error::Error>> {
        let url = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
        let pool = sqlx::PgPool::connect(&url).await?;
        pool.close().await;
        let config = Config::from_environment(
            Role::Api,
            [
                (
                    "RATATOSKR__DATABASE__URL",
                    "postgres://fixture.invalid/digests",
                ),
                ("RATATOSKR__AUTH__SERVICE_SECRET", "secret"),
                ("RATATOSKR__KNOWLEDGE__BASE_URL", "http://127.0.0.1:8096"),
                (
                    "RATATOSKR__KNOWLEDGE__RESULT_READER_SERVICE_SECRET",
                    "reader",
                ),
                ("RATATOSKR__KNOWLEDGE__CONNECT_TIMEOUT_MS", "100"),
                ("RATATOSKR__KNOWLEDGE__REQUEST_TIMEOUT_MS", "200"),
                ("RATATOSKR__KNOWLEDGE__MAX_RESPONSE_BYTES", "65536"),
            ],
        )?;
        let app = router(
            pool,
            "secret".to_owned(),
            100,
            1024,
            KnowledgeResultReader::from_config(&config)?,
        );

        let closed = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(closed.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            closed.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-store"))
        );

        let unauthenticated = app
            .oneshot(Request::builder().uri("/ready").body(Body::empty())?)
            .await?;
        assert_eq!(
            unauthenticated.status(),
            StatusCode::UNAUTHORIZED,
            "authorization is checked before the database is asked"
        );
        Ok(())
    }
}
