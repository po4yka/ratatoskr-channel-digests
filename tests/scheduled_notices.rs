//! What the owner of a scheduled digest hears about it, and how often.

use std::future::{Future, ready};
use std::time::Duration;

use ratatoskr_channel_digest_contracts::OutputLanguage;
use ratatoskr_channel_digests::{
    Database, DigestCoordinator, IntakeOutcome, ProviderError, ProviderPage, ProviderPost,
    PublicChannelProvider, PublicChannelUsername, Reaper, RunExecutor, SubscriptionRepository,
    WorkerMessageHandler,
};
use ratatoskr_service_runtime::Disposition;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const FAILED: &str = "The scheduled channel digest failed";
const STOPPED: &str = "Channel digests stopped";

/// What Telegram answers about every channel of a run.
#[derive(Clone, Copy)]
enum Telegram {
    Posts(i64),
    Silent,
    UnknownName,
}

impl PublicChannelProvider for Telegram {
    type Channel = String;

    fn resolve_public_channel(
        &self,
        username: &PublicChannelUsername,
    ) -> impl Future<Output = Result<String, ProviderError>> + Send {
        ready(match self {
            Self::Posts(_) => Ok(username.as_str().to_owned()),
            Self::Silent => Err(ProviderError::Unavailable),
            Self::UnknownName => Err(ProviderError::ChannelNotFound),
        })
    }

    fn fetch_public_posts(
        &self,
        channel: &String,
        _: Option<i64>,
        _: usize,
    ) -> impl Future<Output = Result<ProviderPage, ProviderError>> + Send {
        let count = if let Self::Posts(count) = self {
            *count
        } else {
            0
        };
        ready(Ok(ProviderPage {
            posts: (0..count)
                .map(|index| ProviderPost {
                    message_id: 100 + index,
                    body: format!("synthetic notice post {index} of {channel}"),
                    published_at: "2026-08-29T09:00:00Z".to_owned(),
                    deleted: false,
                    truncated: false,
                })
                .collect(),
            next_before_message_id: None,
        }))
    }
}

/// One owner with two channels in an empty database.
struct Case {
    database: Database,
    owner: Uuid,
}

impl Case {
    async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let url = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
        let database = Database::connect(&url, 4, Duration::from_secs(2)).await?;
        database.apply_schema().await?;
        sqlx::query(
            "truncate channel_digests.digest_results, channel_digests.digest_manifest_sources,
                      channel_digests.digest_manifests, channel_digests.post_revisions,
                      channel_digests.subscriptions, channel_digests.channels,
                      channel_digests.digest_runs, channel_digests.inbox, channel_digests.outbox,
                      channel_digests.leases, channel_digests.provider_status,
                      channel_digests.announced_failures,
                      channel_digests.unannounced_digests cascade",
        )
        .execute(database.pool())
        .await?;
        let case = Self {
            database,
            owner: Uuid::now_v7(),
        };
        for channel in ["notice_first", "notice_second"] {
            SubscriptionRepository::new(case.pool().clone())
                .set(case.owner, channel, true, "2026-08-27T09:00:00Z")
                .await?;
        }
        Ok(case)
    }

    fn pool(&self) -> &sqlx::PgPool {
        self.database.pool()
    }

    fn coordinator(&self) -> DigestCoordinator {
        DigestCoordinator::new(self.pool().clone())
            .with_web_base_url(Some("https://web.example.com".to_owned()))
    }

    async fn run(&self, trigger: &str) -> Result<Uuid, sqlx::Error> {
        self.run_until(trigger, "2026-08-29T10:00:00Z").await
    }

    async fn run_until(&self, trigger: &str, end: &str) -> Result<Uuid, sqlx::Error> {
        let run = Uuid::now_v7();
        sqlx::query_scalar(
            "select channel_digests.create_digest_run($1, $2, $3, $4, $5,
                    '2026-08-28T10:00:00Z', $6::timestamptz)",
        )
        .bind(run)
        .bind(self.owner)
        .bind(Uuid::now_v7())
        .bind(trigger)
        .bind(run.to_string())
        .bind(end)
        .fetch_one(self.pool())
        .await
    }

    /// Runs one digest of `trigger` as far as `telegram` lets it come.
    async fn execute(
        &self,
        trigger: &str,
        telegram: Telegram,
    ) -> Result<Uuid, Box<dyn std::error::Error>> {
        let run = self.run(trigger).await?;
        assert!(
            RunExecutor::new(self.pool().clone(), telegram)
                .execute_one()
                .await?
        );
        Ok(run)
    }

    /// The fact of Knowledge about `run`, completed with the members of `rest`.
    async fn fact(
        &self,
        run: Uuid,
        rest: serde_json::Value,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let sha256: String = sqlx::query_scalar(
            "select sha256 from channel_digests.digest_manifests where run_id = $1",
        )
        .bind(run)
        .fetch_one(self.pool())
        .await?;
        let mut fact = json!({
            "owner": format!("user:{}", self.owner),
            "operation_id": Uuid::now_v7(),
            "digest_run_id": run,
            "manifest_digest": {"algorithm": "sha256", "hex": sha256}
        });
        let (Some(fact_members), serde_json::Value::Object(rest)) = (fact.as_object_mut(), rest)
        else {
            return Err("a fact is an object".into());
        };
        fact_members.extend(rest);
        Ok(serde_json::to_vec(&fact)?)
    }

    async fn completion(
        &self,
        run: Uuid,
        result: Uuid,
        (included, omitted, channels): (u16, u16, u16),
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let rest = json!({
            "analysis_ref": format!("analysis:{result}"),
            "digest_result_id": result,
            "result_ref": format!("channel-digest-result:{result}"),
            "result_digest": {"algorithm": "sha256", "hex": "22".repeat(32)},
            "completed_at": "2026-08-29T10:01:00Z",
            "coverage": {
                "selected_count": included + omitted, "included_count": included,
                "omitted_count": omitted, "channel_count": channels
            }
        });
        self.fact(run, rest).await
    }

    /// A scheduled run with posts that Knowledge refuses with `code`.
    async fn refused_recap(&self, code: &str) -> TestResult {
        let run = self.execute("scheduled", Telegram::Posts(1)).await?;
        let rest = json!({"failure_code": code, "failed_at": "2026-08-29T10:02:00Z"});
        let fact = self.fact(run, rest).await?;
        let settled = self
            .coordinator()
            .settle_failure(Uuid::now_v7(), &fact)
            .await?;
        assert_eq!(settled, IntakeOutcome::Applied);
        Ok(())
    }

    async fn overdue_run(&self) -> TestResult {
        let run = self.run("scheduled").await?;
        sqlx::query(
            "update channel_digests.digest_runs set updated_at = '2026-08-29T10:00:00Z' where run_id = $1",
        )
        .bind(run)
        .execute(self.pool())
        .await?;
        let reaper = Reaper::new(self.pool().clone(), Duration::from_mins(30));
        assert_eq!(reaper.reap_once("2026-08-29T11:00:00Z".parse()?).await?, 1);
        Ok(())
    }

    /// Class, title and detail of every queued notification, in order. Each one is of the owner and
    /// names neither an operation nor an analysis.
    async fn notices(&self) -> Result<Vec<(String, String, String)>, sqlx::Error> {
        let foreign: i64 = sqlx::query_scalar(
            "select count(*) from channel_digests.outbox
              where subject = 'evt.platform.notification.raised.v1'
                and (payload #>> '{payload,recipient}' <> 'user:' || $1::text
                     or payload->'payload' ?| array['operation_ref', 'analysis_ref'])",
        )
        .bind(self.owner)
        .fetch_one(self.pool())
        .await?;
        assert_eq!(foreign, 0);
        sqlx::query_as(
            "select payload #>> '{payload,class}', payload #>> '{payload,title}',
                    payload #>> '{payload,message}'
               from channel_digests.outbox
              where subject = 'evt.platform.notification.raised.v1' order by position",
        )
        .fetch_all(self.pool())
        .await
    }

    async fn titles(&self) -> Result<Vec<String>, sqlx::Error> {
        Ok(self.notices().await?.into_iter().map(|row| row.1).collect())
    }
}

#[tokio::test]
async fn a_ready_scheduled_digest_is_announced_once_with_its_link() -> TestResult {
    let case = Case::new().await?;
    let run = case.execute("scheduled", Telegram::Posts(2)).await?;
    let result = Uuid::now_v7();
    let fact = case.completion(run, result, (4, 0, 2)).await?;
    let message = Uuid::now_v7();
    for (message, expected) in [
        (message, IntakeOutcome::Applied),
        (message, IntakeOutcome::Replayed),
        (Uuid::now_v7(), IntakeOutcome::Replayed),
    ] {
        let settled = case.coordinator().settle_completion(message, &fact).await?;
        assert_eq!(settled, expected);
    }
    assert_eq!(
        case.notices().await?,
        [(
            "analysis_ready".to_owned(),
            "Your channel digest is ready".to_owned(),
            format!(
                "It covers 4 posts from 2 channels. Read it: https://web.example.com/digests/{result}"
            ),
        )]
    );
    Ok(())
}

#[tokio::test]
async fn the_worker_puts_the_configured_address_into_the_message() -> TestResult {
    let case = Case::new().await?;
    let run = case.execute("scheduled", Telegram::Posts(1)).await?;
    let result = Uuid::now_v7();
    let fact = case.completion(run, result, (2, 0, 2)).await?;
    let envelope = serde_json::to_vec(&json!({
        "event_id": Uuid::now_v7(),
        "event_type": "knowledge.channel_digest_recap.completed.v1",
        "occurred_at": "2026-08-29T10:01:00Z",
        "producer": "ratatoskr-knowledge",
        "aggregate_id": format!("channel-digest-result:{result}"),
        "correlation_id": format!("operation:{}", Uuid::now_v7()),
        "tenant_id": format!("user:{}", case.owner),
        "schema_version": 1,
        "payload": serde_json::from_slice::<serde_json::Value>(&fact)?
    }))?;
    let handler = WorkerMessageHandler::new(case.pool().clone(), OutputLanguage::Ru)
        .with_web_base_url(Some("https://web.example.com".to_owned()));
    for _ in 0..2 {
        let answer = handler
            .handle("evt.knowledge.channel_digest_recap.completed.v1", &envelope)
            .await;
        assert_eq!(answer, Disposition::Done);
    }
    let notices = case.notices().await?;
    assert_eq!(notices.len(), 1);
    let link = format!("https://web.example.com/digests/{result}");
    assert!(notices.iter().all(|notice| notice.2.ends_with(&link)));
    Ok(())
}

#[tokio::test]
async fn a_partial_digest_says_so_and_needs_no_web_address() -> TestResult {
    let case = Case::new().await?;
    let run = case.execute("scheduled", Telegram::Posts(1)).await?;
    let fact = case.completion(run, Uuid::now_v7(), (1, 1, 1)).await?;
    DigestCoordinator::new(case.pool().clone())
        .settle_completion(Uuid::now_v7(), &fact)
        .await?;
    let notices = case.notices().await?;
    assert_eq!(
        notices.first().map(|notice| notice.2.as_str()),
        Some(
            "It covers 1 post from 1 channel. Some posts of this period are missing. \
             Read it in Ratatoskr under Channel digests."
        )
    );
    Ok(())
}

/// The host was off for some days, and Platform asks for each digest that was due meanwhile.
async fn missed_runs(
    case: &Case,
    telegram: Telegram,
) -> Result<[Uuid; 3], Box<dyn std::error::Error>> {
    let runs = [
        case.run_until("scheduled", "2026-08-29T10:00:00Z").await?,
        case.run_until("scheduled", "2026-08-30T10:00:00Z").await?,
        case.run_until("scheduled", "2026-08-31T10:00:00Z").await?,
    ];
    let executor = RunExecutor::new(case.pool().clone(), telegram);
    for _ in runs {
        assert!(executor.execute_one().await?);
    }
    Ok(runs)
}

#[tokio::test]
async fn digests_that_were_missed_bring_one_message_with_the_newest() -> TestResult {
    let case = Case::new().await?;
    let [first, second, newest] = missed_runs(&case, Telegram::Posts(1)).await?;
    let result = Uuid::now_v7();
    for (run, result) in [(first, Uuid::now_v7()), (newest, result)] {
        let fact = case.completion(run, result, (2, 0, 2)).await?;
        case.coordinator()
            .settle_completion(Uuid::now_v7(), &fact)
            .await?;
        assert_eq!(case.notices().await?, [], "one digest is still open");
    }
    let fact = case.completion(second, Uuid::now_v7(), (2, 0, 2)).await?;
    case.coordinator()
        .settle_completion(Uuid::now_v7(), &fact)
        .await?;
    let details: Vec<String> = case.notices().await?.into_iter().map(|row| row.2).collect();
    assert_eq!(
        details,
        [format!(
            "This is the newest of 3 digests that are ready now. It covers 2 posts from 2 channels. \
             Read it: https://web.example.com/digests/{result}"
        )]
    );
    Ok(())
}

#[tokio::test]
async fn a_held_digest_is_announced_when_the_last_run_brings_none() -> TestResult {
    let case = Case::new().await?;
    for other in [Telegram::Posts(0), Telegram::Silent] {
        let run = case.execute("scheduled", Telegram::Posts(1)).await?;
        sqlx::query("truncate channel_digests.post_revisions")
            .execute(case.pool())
            .await?;
        case.run_until("scheduled", "2026-08-30T10:00:00Z").await?;
        let fact = case.completion(run, Uuid::now_v7(), (2, 0, 2)).await?;
        case.coordinator()
            .settle_completion(Uuid::now_v7(), &fact)
            .await?;
        let before = case.titles().await?.len();
        RunExecutor::new(case.pool().clone(), other)
            .execute_one()
            .await?;
        let titles = case.titles().await?;
        assert!(
            titles
                .iter()
                .skip(before)
                .any(|title| title == "Your channel digest is ready"),
            "{titles:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn two_digests_that_end_at_the_same_time_bring_one_message() -> TestResult {
    let case = Case::new().await?;
    let [first, second, third] = missed_runs(&case, Telegram::Posts(1)).await?;
    let mut facts = Vec::new();
    for run in [first, second, third] {
        facts.push(case.completion(run, Uuid::now_v7(), (2, 0, 2)).await?);
    }
    let coordinator = case.coordinator();
    let ends = facts
        .iter()
        .map(|fact| coordinator.settle_completion(Uuid::now_v7(), fact));
    for end in futures_util::future::join_all(ends).await {
        end?;
    }
    assert_eq!(case.titles().await?, ["Your channel digest is ready"]);
    Ok(())
}

#[tokio::test]
async fn the_first_subscription_after_none_forgets_the_failures() -> TestResult {
    let case = Case::new().await?;
    let subscriptions = SubscriptionRepository::new(case.pool().clone());
    let set =
        |channel, enabled| subscriptions.set(case.owner, channel, enabled, "2026-08-27T09:00:00Z");
    case.overdue_run().await?;
    set("notice_first", false).await?;
    set("notice_first", true).await?;
    case.overdue_run().await?;
    assert_eq!(
        case.titles().await?.len(),
        1,
        "one channel was always active"
    );
    set("notice_first", false).await?;
    set("notice_second", false).await?;
    // A run that was accepted before the end of the subscriptions still fails after it.
    case.overdue_run().await?;
    set("notice_second", true).await?;
    case.overdue_run().await?;
    assert_eq!(case.titles().await?, [FAILED, FAILED]);
    Ok(())
}

#[tokio::test]
async fn an_on_demand_run_and_a_period_without_posts_bring_no_message() -> TestResult {
    let case = Case::new().await?;
    case.execute("scheduled", Telegram::Posts(0)).await?;
    case.execute("on_demand", Telegram::Silent).await?;
    let run = case.execute("on_demand", Telegram::Posts(1)).await?;
    let fact = case.completion(run, Uuid::now_v7(), (2, 0, 2)).await?;
    case.coordinator()
        .settle_completion(Uuid::now_v7(), &fact)
        .await?;
    assert_eq!(case.notices().await?, []);
    Ok(())
}

#[tokio::test]
async fn each_reason_is_told_once_until_a_scheduled_run_ends_well() -> TestResult {
    let case = Case::new().await?;
    for _ in 0..2 {
        case.execute("scheduled", Telegram::Silent).await?;
        case.execute("scheduled", Telegram::UnknownName).await?;
        case.overdue_run().await?;
        case.refused_recap("provider_timeout").await?;
        case.refused_recap("provider_unavailable").await?;
        case.refused_recap("invalid_output").await?;
    }
    let notices = case.notices().await?;
    let details: Vec<&str> = notices.iter().map(|notice| notice.2.as_str()).collect();
    for (detail, reason) in details.iter().zip([
        "could not be read from Telegram",
        "no public channel for one or more of the names",
        "did not finish in time",
        "did not answer",
        "no valid text",
    ]) {
        assert!(detail.contains(reason), "{detail}");
        assert!(
            detail.ends_with("You get this message once, until a scheduled run ends well."),
            "{detail}"
        );
    }
    assert_eq!(details.len(), 5, "{details:?}");
    assert!(
        notices
            .iter()
            .all(|notice| (notice.0.as_str(), notice.1.as_str()) == ("operation_failed", FAILED))
    );

    // A digest on demand says nothing about the schedule.
    let run = case.execute("on_demand", Telegram::Posts(1)).await?;
    let fact = case.completion(run, Uuid::now_v7(), (2, 0, 2)).await?;
    case.coordinator()
        .settle_completion(Uuid::now_v7(), &fact)
        .await?;
    case.execute("scheduled", Telegram::Silent).await?;
    assert_eq!(case.notices().await?.len(), 5);
    Ok(())
}

#[tokio::test]
async fn a_failure_after_a_good_run_is_told_again() -> TestResult {
    let case = Case::new().await?;
    let stranger = Uuid::now_v7();
    sqlx::query("insert into channel_digests.announced_failures (owner_id, reason) values ($1, 'deadline_exceeded')")
        .bind(stranger)
        .execute(case.pool())
        .await?;
    case.overdue_run().await?;
    // A run that finds nothing new worked too.
    sqlx::query("truncate channel_digests.post_revisions")
        .execute(case.pool())
        .await?;
    case.execute("scheduled", Telegram::Posts(0)).await?;
    case.overdue_run().await?;
    let run = case.execute("scheduled", Telegram::Posts(1)).await?;
    let fact = case.completion(run, Uuid::now_v7(), (2, 0, 2)).await?;
    case.coordinator()
        .settle_completion(Uuid::now_v7(), &fact)
        .await?;
    case.overdue_run().await?;
    assert_eq!(
        case.titles().await?,
        [FAILED, FAILED, "Your channel digest is ready", FAILED]
    );
    let kept: i64 = sqlx::query_scalar(
        "select count(*) from channel_digests.announced_failures where owner_id = $1",
    )
    .bind(stranger)
    .fetch_one(case.pool())
    .await?;
    assert_eq!(kept, 1, "the run of one owner says nothing about another");
    Ok(())
}

#[tokio::test]
async fn a_spending_limit_is_left_to_the_message_of_knowledge() -> TestResult {
    let case = Case::new().await?;
    case.refused_recap("cost_budget").await?;
    assert_eq!(case.notices().await?, []);
    Ok(())
}

#[tokio::test]
async fn runs_that_wait_for_a_refused_session_bring_the_message_about_the_session() -> TestResult {
    let case = Case::new().await?;
    sqlx::query("insert into channel_digests.provider_status (state) values ('reauth_required')")
        .execute(case.pool())
        .await?;
    case.overdue_run().await?;
    case.overdue_run().await?;
    assert_eq!(
        case.titles().await?,
        [STOPPED],
        "an owner who subscribed after the refusal hears of it at the first failed run"
    );
    Ok(())
}

#[tokio::test]
async fn a_worker_waits_for_another_one_that_tells_the_same_reason() -> TestResult {
    let case = Case::new().await?;
    let mut other = case.pool().begin().await?;
    sqlx::query("insert into channel_digests.announced_failures (owner_id, reason) values ($1, 'deadline_exceeded')")
        .bind(case.owner)
        .execute(&mut *other)
        .await?;
    let (failed, committed) = tokio::join!(case.overdue_run(), async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        other.commit().await
    });
    failed?;
    committed?;
    assert_eq!(case.notices().await?, []);
    Ok(())
}
