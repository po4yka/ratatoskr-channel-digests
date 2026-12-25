//! What the owner sees about the last read of each subscribed channel.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use ratatoskr_channel_digest_contracts::ChannelReadState;
use ratatoskr_channel_digests::{
    Database, ProviderError, ProviderPage, ProviderPost, PublicChannelProvider,
    PublicChannelUsername, RunExecutor, SubscriptionRepository,
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;
type Seen = (ChannelReadState, Option<String>);

#[tokio::test]
async fn an_answer_of_telegram_replaces_the_state_and_a_failure_does_not() -> TestResult {
    let world = World::new("state_rule").await?;
    assert_eq!(
        world.seen().await?,
        (ChannelReadState::NotReadYet, None),
        "a subscription alone asks Telegram nothing"
    );

    world.run([Err(ProviderError::Unavailable)]).await?;
    let failed = world.seen().await?;
    assert_eq!(failed.0, ChannelReadState::Unavailable);
    assert!(failed.1.is_some());

    world.run([Err(ProviderError::ChannelNotFound)]).await?;
    let missing = world.seen().await?;
    assert_eq!(missing.0, ChannelReadState::NotFound);
    assert_ne!(missing.1, failed.1);

    for failure in [
        ProviderError::Unavailable,
        ProviderError::FloodWait(Duration::from_secs(1)),
        ProviderError::ReauthorizationRequired,
    ] {
        world.run([Err(failure)]).await?;
        assert_eq!(world.seen().await?, missing, "{failure:?} is no answer");
    }

    world.run([Ok(())]).await?;
    let available = world.seen().await?;
    assert_eq!(available.0, ChannelReadState::Available);
    assert_ne!(available.1, missing.1);

    world.run([Err(ProviderError::Unavailable)]).await?;
    assert_eq!(world.seen().await?, available, "an outage is no answer");

    world.run([Err(ProviderError::ChannelNotFound)]).await?;
    assert_eq!(
        world.seen().await?.0,
        ChannelReadState::NotFound,
        "a channel can lose its public name"
    );
    world.database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_flood_wait_before_the_first_answer_is_unavailable() -> TestResult {
    let world = World::new("state_flood").await?;
    world
        .run([Err(ProviderError::FloodWait(Duration::from_mins(1)))])
        .await?;
    assert_eq!(world.seen().await?.0, ChannelReadState::Unavailable);
    world.database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_read_of_one_owner_is_not_visible_to_another() -> TestResult {
    let world = World::new("state_owner").await?;
    let other = Uuid::now_v7();
    let subscriptions = SubscriptionRepository::new(world.database.pool().clone());
    subscriptions
        .set(other, &world.username, true, "2026-08-20T10:00:00Z")
        .await?;

    world.run([Ok(())]).await?;

    assert_eq!(world.seen().await?.0, ChannelReadState::Available);
    let foreign = subscriptions
        .get(other, &world.username)
        .await?
        .ok_or("the other owner is subscribed")?;
    assert_eq!(
        (foreign.read_state, foreign.read_state_at),
        (ChannelReadState::NotReadYet, None)
    );
    world.database.close().await;
    Ok(())
}

#[tokio::test]
async fn disabling_and_enabling_keeps_the_last_read() -> TestResult {
    let world = World::new("state_toggle").await?;
    world.run([Ok(())]).await?;
    let read = world.seen().await?;
    let subscriptions = SubscriptionRepository::new(world.database.pool().clone());
    for enabled in [false, true] {
        let returned = subscriptions
            .set(
                world.owner,
                &world.username,
                enabled,
                "2026-08-25T10:00:00Z",
            )
            .await?;
        assert_eq!((returned.read_state, returned.read_state_at), read);
        assert_eq!(world.seen().await?, read);
    }
    world.database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_run_without_posts_names_a_missing_channel_and_not_an_outage() -> TestResult {
    let missing = Err(ProviderError::ChannelNotFound);
    let unavailable = Err(ProviderError::Unavailable);
    for (label, answers, class, retryable) in [
        (
            "run_missing",
            [missing, missing],
            "channels_not_found",
            false,
        ),
        ("run_quiet", [missing, Ok(())], "channels_not_found", false),
        (
            "run_mixed",
            [missing, unavailable],
            "provider_unavailable",
            true,
        ),
        (
            "run_outage",
            [unavailable, Ok(())],
            "provider_unavailable",
            true,
        ),
    ] {
        let world = World::new(label).await?;
        SubscriptionRepository::new(world.database.pool().clone())
            .set(
                world.owner,
                &format!("{label}_two"),
                true,
                "2026-08-20T10:00:00Z",
            )
            .await?;

        let run_id = world.run_with(answers, Vec::new()).await?;

        let run: (String, Option<String>) = sqlx::query_as(
            "select state, safe_failure_class from channel_digests.digest_runs where run_id = $1",
        )
        .bind(run_id)
        .fetch_one(world.database.pool())
        .await?;
        assert_eq!(
            run,
            ("failed".to_owned(), Some(class.to_owned())),
            "{label}"
        );
        let error: (serde_json::Value,) = sqlx::query_as(
            "select payload->'payload'->'error' from channel_digests.outbox
             where subject = 'evt.platform.operation.reported.v1'
               and payload->>'tenant_id' = $1 and payload->'payload'->>'status' = 'failed'",
        )
        .bind(format!("user:{}", world.owner))
        .fetch_one(world.database.pool())
        .await?;
        assert_eq!(error.0["code"], format!("channel_digest.{class}"));
        assert_eq!(error.0["retryable"], retryable, "{label}");
        world.database.close().await;
    }
    Ok(())
}

/// One owner with one subscription, and the runs that read it.
struct World {
    database: Database,
    owner: Uuid,
    username: String,
}

impl World {
    async fn new(label: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let url = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
        let database = Database::connect(&url, 3, Duration::from_secs(2)).await?;
        database.apply_schema().await?;
        let owner = Uuid::now_v7();
        let digits = owner.simple().to_string();
        let username = format!("{label}_{}", digits.get(16..).ok_or("short id")?);
        SubscriptionRepository::new(database.pool().clone())
            .set(owner, &username, true, "2026-08-20T10:00:00Z")
            .await?;
        Ok(Self {
            database,
            owner,
            username,
        })
    }

    async fn seen(&self) -> Result<Seen, Box<dyn std::error::Error>> {
        let subscription = SubscriptionRepository::new(self.database.pool().clone())
            .get(self.owner, &self.username)
            .await?
            .ok_or("the owner is subscribed")?;
        Ok((subscription.read_state, subscription.read_state_at))
    }

    /// Executes one new run whose resolutions answer with `answers` and whose channels hold a post.
    async fn run<const N: usize>(
        &self,
        answers: [Result<(), ProviderError>; N],
    ) -> Result<Uuid, Box<dyn std::error::Error>> {
        self.run_with(
            answers,
            vec![ProviderPost {
                message_id: 7,
                body: "synthetic post".to_owned(),
                published_at: "2026-08-20T12:00:00Z".to_owned(),
                deleted: false,
                truncated: false,
            }],
        )
        .await
    }

    /// Executes one new run whose resolutions answer with `answers` and whose channels hold `posts`.
    async fn run_with<const N: usize>(
        &self,
        answers: [Result<(), ProviderError>; N],
        posts: Vec<ProviderPost>,
    ) -> Result<Uuid, Box<dyn std::error::Error>> {
        // Other tests leave runs behind, and the executor takes the oldest one.
        sqlx::query(
            "update channel_digests.digest_runs set state = 'failed' where state in ('accepted', 'acquiring')",
        )
        .execute(self.database.pool())
        .await?;
        let run_id = Uuid::now_v7();
        sqlx::query(
            "insert into channel_digests.digest_runs \
             (run_id, owner_id, operation_id, trigger, idempotency_key, window_start, window_end, state) \
             values ($1, $2, $3, 'on_demand', $4, '2026-08-20T10:00:00Z', '2026-08-21T10:00:00Z', 'accepted')",
        )
        .bind(run_id)
        .bind(self.owner)
        .bind(Uuid::now_v7())
        .bind(run_id.to_string())
        .execute(self.database.pool())
        .await?;
        let provider = AnsweringProvider(Mutex::new(answers.into()), posts);
        assert!(
            RunExecutor::new(self.database.pool().clone(), provider)
                .execute_one()
                .await?
        );
        Ok(run_id)
    }
}

/// A provider whose resolutions answer in the given order, and whose channels hold the
/// given posts.
#[derive(Debug)]
struct AnsweringProvider(
    Mutex<VecDeque<Result<(), ProviderError>>>,
    Vec<ProviderPost>,
);

impl PublicChannelProvider for AnsweringProvider {
    type Channel = ();

    fn resolve_public_channel(
        &self,
        _username: &PublicChannelUsername,
    ) -> impl Future<Output = Result<(), ProviderError>> + Send {
        std::future::ready(
            self.0
                .lock()
                .map_err(|_| ProviderError::Unavailable)
                .and_then(|mut answers| {
                    answers
                        .pop_front()
                        .unwrap_or(Err(ProviderError::Unavailable))
                }),
        )
    }

    fn fetch_public_posts(
        &self,
        _channel: &(),
        _before_message_id: Option<i64>,
        _limit: usize,
    ) -> impl Future<Output = Result<ProviderPage, ProviderError>> + Send {
        std::future::ready(Ok(ProviderPage {
            posts: self.1.clone(),
            next_before_message_id: None,
        }))
    }
}
