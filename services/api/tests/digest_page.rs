//! What the page of the web client reads: cited sources, the state of each channel, and lists that
//! reach past their first page.

mod common;
mod support;

use std::collections::{BTreeSet, HashMap};

use common::{
    RunningApi, SERVICE_SECRET, TestResult, connect_database, insert_seed, json_body, recap,
    request, response_body, start_api, status, successful_seed,
};
use ratatoskr_channel_digests::{RetentionCounter, RetentionSweeper, SubscriptionRepository};
use serde_json::{Value, json};
use uuid::Uuid;

const POST_TEXT: &str = "private-post-text-must-not-appear";

/// Inserts one stored post of `channel` and links it to `manifest`.
async fn seed_post(
    pool: &sqlx::PgPool,
    channel: Uuid,
    manifest: Option<Uuid>,
    message: i64,
) -> Result<Uuid, sqlx::Error> {
    let revision = Uuid::now_v7();
    sqlx::query(
        "insert into channel_digests.post_revisions
         (revision_id, channel_id, provider_message_id, content_sha256, body, published_at,
          observed_at, canonical_link)
         values ($1, $2, $3, repeat('ab', 32), $4,
                 timestamptz '2026-01-10T00:00:00Z' + $3 * interval '1 second',
                 '2026-01-11T00:00:00Z', 'https://t.me/page_channel/' || $3)",
    )
    .bind(revision)
    .bind(channel)
    .bind(message)
    .bind(POST_TEXT)
    .execute(pool)
    .await?;
    if let Some(manifest) = manifest {
        sqlx::query("insert into channel_digests.digest_manifest_sources values ($1, $2, $3)")
            .bind(manifest)
            .bind(channel)
            .bind(message)
            .execute(pool)
            .await?;
    }
    Ok(revision)
}

fn citation(revision: Uuid) -> String {
    format!("channel-post-revision:{revision}")
}

fn read(api: &RunningApi, path: &str, owner: Uuid) -> Result<Value, Box<dyn std::error::Error>> {
    let response = request(
        api.domain,
        path,
        Some(SERVICE_SECRET),
        Some(&owner.to_string()),
    )?;
    assert_eq!(status(&response)?, 200, "{path}");
    json_body(&response)
}

#[test]
fn cited_sources_stay_after_retention_and_hold_no_text() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let database = connect_database(&runtime)?;
    let pool = database.pool();
    let mut seed = successful_seed(Uuid::now_v7(), "completed", "44", 4, "page");
    runtime.block_on(insert_seed(pool, &seed))?;
    let channel = Uuid::now_v7();
    let username = format!("page_{}", channel.simple().to_string().split_at(16).1);
    let (first, second, uncited, withdrawn, foreign) = runtime.block_on(async {
        sqlx::query("insert into channel_digests.channels (channel_id, username) values ($1, $2)")
            .bind(channel)
            .bind(&username)
            .execute(pool)
            .await?;
        sqlx::query(
            "update channel_digests.digest_runs set window_start = '2026-01-10T00:00:00Z',
             window_end = '2026-01-11T00:00:00Z' where run_id = $1",
        )
        .bind(seed.run_id)
        .execute(pool)
        .await?;
        let first = seed_post(pool, channel, Some(seed.manifest_id), 1).await?;
        let second = seed_post(pool, channel, Some(seed.manifest_id), 2).await?;
        let uncited = seed_post(pool, channel, Some(seed.manifest_id), 3).await?;
        let withdrawn = seed_post(pool, channel, Some(seed.manifest_id), 4).await?;
        sqlx::query(
            "update channel_digests.post_revisions
             set deleted_at = now(), minimized_at = now(), body = null where revision_id = $1",
        )
        .bind(withdrawn)
        .execute(pool)
        .await?;
        let foreign = seed_post(pool, channel, None, 5).await?;
        Ok::<_, sqlx::Error>((first, second, uncited, withdrawn, foreign))
    })?;
    let unknown = Uuid::now_v7();
    // The second post is cited first and twice; two citations have no source of this result.
    seed.recap = Some(recap(
        "page",
        &[&citation(second), &citation(unknown), &citation(first)],
        &[&citation(second), &citation(foreign), &citation(withdrawn)],
    ));
    let analysis = seed.analysis_id.ok_or("the result has an analysis")?;
    let api = start_api(HashMap::from([(
        format!("/internal/channel-digest-results/{analysis}"),
        seed.knowledge_response()?,
    )]))?;
    let path = format!("/v1/results/{}", seed.result_id);
    let source = |revision: Uuid, message: i64| {
        json!({
            "citation": citation(revision),
            "channel_username": username,
            "published_at": format!("2026-01-10T00:00:0{message}Z"),
            "public_link": format!("https://t.me/page_channel/{message}")
        })
    };
    let expected = json!([source(second, 2), source(first, 1), source(withdrawn, 4)]);

    let before = read(&api, &path, seed.owner_id)?;
    assert_eq!(
        before["sources"], expected,
        "in the order of first citation"
    );
    assert_eq!(Some(&before["recap"]), seed.recap.as_ref());
    assert!(!before.to_string().contains(&uncited.to_string()));

    let swept = runtime.block_on(
        RetentionSweeper::new(pool.clone(), 30, RetentionCounter::new())
            .sweep_once("2026-06-01T00:00:00Z".parse()?),
    )?;
    assert!(swept.bodies >= 3 && swept.manifests >= 1);
    let left: (i64, i64) = runtime.block_on(
        sqlx::query_as(
            "select (select count(*) from channel_digests.post_revisions
                     where channel_id = $1 and body is not null),
                    (select count(*) from channel_digests.digest_manifests
                     where manifest_id = $2 and canonical_text is not null)",
        )
        .bind(channel)
        .bind(seed.manifest_id)
        .fetch_one(pool),
    )?;
    assert_eq!(left, (0, 0), "every body and the manifest text are gone");

    let after = read(&api, &path, seed.owner_id)?;
    assert_eq!(after, before, "the link and the time outlive the text");
    assert!(!after.to_string().contains(POST_TEXT));
    runtime.block_on(database.close());
    Ok(())
}

#[test]
fn a_cursor_reaches_every_digest_and_each_summary_names_its_run() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let database = connect_database(&runtime)?;
    let owner = Uuid::now_v7();
    // One insert gives all of them the same instant, so only the identity orders them.
    runtime.block_on(
        sqlx::query(
            "with runs as (
                 insert into channel_digests.digest_runs
                 (run_id, owner_id, operation_id, trigger, idempotency_key, window_start,
                  window_end, output_language, state)
                 select gen_random_uuid(), $1, gen_random_uuid(), 'scheduled', n::text,
                        '2026-08-20T10:00:00Z', '2026-08-21T10:00:00Z', 'en', 'failed'
                 from generate_series(1, 230) n returning run_id
             ), manifests as (
                 insert into channel_digests.digest_manifests
                 (manifest_id, run_id, owner_id, sha256, source_count, channel_count, canonical_text)
                 select gen_random_uuid(), run_id, $1, repeat('ab', 32), 1, 1, '{}' from runs
                 returning manifest_id, run_id
             )
             insert into channel_digests.digest_results
             (result_id, run_id, manifest_id, owner_id, outcome, safe_failure_class)
             select gen_random_uuid(), run_id, manifest_id, $1, 'failed', 'provider_timeout'
             from manifests",
        )
        .bind(owner)
        .execute(database.pool()),
    )?;
    let api = start_api(HashMap::new())?;

    let (sizes, results) = walk(&api, "results", 100, owner)?;

    assert_eq!(sizes, [100, 100, 30]);
    let distinct: BTreeSet<String> = results
        .iter()
        .map(|summary| summary["result_id"].to_string())
        .collect();
    assert_eq!(distinct.len(), 230);
    for summary in &results {
        assert_eq!(
            summary["window"],
            json!({"start_at": "2026-08-20T10:00:00Z", "end_at": "2026-08-21T10:00:00Z"})
        );
        assert_eq!(summary["output_language"], "en");
        assert_eq!(summary["trigger"], "scheduled");
    }
    let (exact, _) = walk(&api, "results", 23, owner)?;
    assert_eq!(exact, [23; 10], "a full last page has no cursor");
    runtime.block_on(database.close());
    Ok(())
}

#[test]
fn a_cursor_reaches_every_subscription_with_the_state_of_its_channel() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let database = connect_database(&runtime)?;
    let owner = Uuid::now_v7();
    let subscriptions = SubscriptionRepository::new(database.pool().clone());
    runtime.block_on(async {
        for index in 0..7 {
            subscriptions
                .set(
                    owner,
                    &format!("page_state_{index}"),
                    true,
                    "2026-08-20T10:00:00Z",
                )
                .await?;
        }
        sqlx::query(
            "update channel_digests.subscriptions s
             set read_state = 'not_found', read_state_at = '2026-08-21T06:00:00Z'
             from channel_digests.channels c
             where c.channel_id = s.channel_id and s.owner_id = $1 and c.username = 'page_state_3'",
        )
        .bind(owner)
        .execute(database.pool())
        .await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    let api = start_api(HashMap::new())?;

    let (sizes, listed) = walk(&api, "subscriptions", 3, owner)?;

    assert_eq!(sizes, [3, 3, 1]);
    assert_eq!(listed.len(), 7);
    for view in &listed {
        if view["channel_username"] == "page_state_3" {
            assert_eq!(view["read_state"], "not_found");
            assert_eq!(view["read_state_at"], "2026-08-21T06:00:00Z");
        } else {
            assert_eq!(view["read_state"], "not_read_yet");
            assert_eq!(view.get("read_state_at"), None);
        }
    }
    runtime.block_on(database.close());
    Ok(())
}

#[test]
fn a_cursor_that_names_no_item_of_the_owner_is_refused_alike() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    let database = connect_database(&runtime)?;
    let foreign = successful_seed(Uuid::now_v7(), "completed", "55", 1, "foreign");
    runtime.block_on(insert_seed(database.pool(), &foreign))?;
    let subscriptions = SubscriptionRepository::new(database.pool().clone());
    let foreign_subscription = runtime.block_on(subscriptions.set(
        foreign.owner_id,
        "page_foreign",
        true,
        "2026-08-20T10:00:00Z",
    ))?;
    let api = start_api(HashMap::new())?;
    let owner = Uuid::now_v7().to_string();
    for (list, id) in [
        ("results", foreign.result_id),
        ("subscriptions", foreign_subscription.subscription_id),
    ] {
        for cursor in [
            id.to_string(),
            Uuid::now_v7().to_string(),
            "not-a-cursor".to_owned(),
            String::new(),
        ] {
            let response = request(
                api.domain,
                &format!("/v1/{list}?cursor={cursor}"),
                Some(SERVICE_SECRET),
                Some(&owner),
            )?;
            assert_eq!(status(&response)?, 400, "{list} {cursor:?}");
            assert_eq!(response_body(&response)?, "", "{list} {cursor:?}");
        }
    }
    runtime.block_on(database.close());
    Ok(())
}

/// Follows the cursors of a list and gives the size of each page and all the items.
fn walk(
    api: &RunningApi,
    list: &str,
    page_size: usize,
    owner: Uuid,
) -> Result<(Vec<usize>, Vec<Value>), Box<dyn std::error::Error>> {
    let (mut sizes, mut items) = (Vec::new(), Vec::new());
    let mut cursor = String::new();
    loop {
        let page = read(
            api,
            &format!("/v1/{list}?page_size={page_size}{cursor}"),
            owner,
        )?;
        let listed = page
            .get(list)
            .and_then(Value::as_array)
            .ok_or("the page has a list")?;
        sizes.push(listed.len());
        items.extend(listed.iter().cloned());
        let Some(next) = page.get("next_cursor") else {
            return Ok((sizes, items));
        };
        if sizes.len() > 20 {
            return Err("the walk does not end".into());
        }
        cursor = format!("&cursor={}", next.as_str().ok_or("a cursor is text")?);
    }
}
