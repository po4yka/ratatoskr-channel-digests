//! What the worker does when Telegram no longer accepts its session.

use std::future::{Future, ready};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ratatoskr_channel_digests::{
    Database, ProviderError, ProviderPage, ProviderSupervisor, PublicChannelProvider,
    PublicChannelUsername, RetentionCounter, SubscriptionRepository,
};
use ratatoskr_service_runtime::{Attempt, ComponentState, Readiness};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const NOTIFICATION: &str = "evt.platform.notification.raised.v1";

/// The Telegram side of the test: the answer to a connection and the calls that arrived.
#[derive(Default)]
struct Telegram {
    connect_error: Mutex<Option<ProviderError>>,
    refuses_calls: AtomicBool,
    connections: AtomicUsize,
    channel_calls: AtomicUsize,
}

impl Telegram {
    /// The session works from now on.
    fn accept(&self) {
        self.answer_connections(None);
        self.refuses_calls.store(false, Ordering::SeqCst);
    }

    /// Telegram ended the session: every call and every connection is refused.
    fn revoke(&self) {
        self.answer_connections(Some(ProviderError::ReauthorizationRequired));
        self.refuses_calls.store(true, Ordering::SeqCst);
    }

    fn answer_connections(&self, error: Option<ProviderError>) {
        if let Ok(mut answer) = self.connect_error.lock() {
            *answer = error;
        }
    }
}

struct Connection(Arc<Telegram>);

impl PublicChannelProvider for Connection {
    type Channel = ();

    fn resolve_public_channel(
        &self,
        _: &PublicChannelUsername,
    ) -> impl Future<Output = Result<(), ProviderError>> + Send {
        self.0.channel_calls.fetch_add(1, Ordering::SeqCst);
        ready(if self.0.refuses_calls.load(Ordering::SeqCst) {
            Err(ProviderError::ReauthorizationRequired)
        } else {
            Ok(())
        })
    }

    fn fetch_public_posts(
        &self,
        (): &(),
        _: Option<i64>,
        _: usize,
    ) -> impl Future<Output = Result<ProviderPage, ProviderError>> + Send {
        ready(Ok(ProviderPage {
            posts: Vec::new(),
            next_before_message_id: None,
        }))
    }
}

/// The state after Telegram refused the session.
const REFUSED: ComponentState = ComponentState::Down("reauth_required");

/// One start of the worker's provider task.
struct Worker {
    readiness: Readiness,
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Worker {
    fn start(pool: &sqlx::PgPool, telegram: &Arc<Telegram>) -> Self {
        let supervisor = ProviderSupervisor::new(pool.clone(), 100, RetentionCounter::new());
        let readiness = Readiness::new();
        let attempt = Attempt {
            component: readiness.component("provider"),
            shutdown: CancellationToken::new(),
        };
        let shutdown = attempt.shutdown.clone();
        let telegram = Arc::clone(telegram);
        let connect = move || {
            let telegram = Arc::clone(&telegram);
            async move {
                telegram.connections.fetch_add(1, Ordering::SeqCst);
                let answer = telegram.connect_error.lock().ok().and_then(|error| *error);
                answer.map_or(Ok(Connection(telegram)), Err)
            }
        };
        let task = tokio::spawn(async move { supervisor.run(connect, &attempt).await });
        Self {
            readiness,
            shutdown,
            task,
        }
    }

    fn state(&self) -> Option<ComponentState> {
        self.readiness.components().first().map(|(_, state)| *state)
    }

    async fn reaches(&self, wanted: ComponentState) -> TestResult {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.state() != Some(wanted) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| format!("the provider never became {wanted:?}"))?;
        Ok(())
    }

    async fn stop(self) -> TestResult {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.task).await??;
        Ok(())
    }
}

#[tokio::test]
async fn a_session_revoked_during_a_run_stops_the_calls_and_notifies_the_owner_once() -> TestResult
{
    let database = fresh_database().await?;
    let pool = database.pool();
    let owner = Uuid::now_v7();
    subscribe(pool, owner, "first_channel", true).await?;
    subscribe(pool, owner, "second_channel", true).await?;
    let telegram = Arc::new(Telegram::default());
    let worker = Worker::start(pool, &telegram);
    worker.reaches(ComponentState::Ready).await?;

    telegram.revoke();
    scheduled_run(pool, owner).await?;
    worker.reaches(REFUSED).await?;
    let waiting = scheduled_run(pool, owner).await?;
    tokio::time::sleep(Duration::from_millis(2_500)).await;

    assert_eq!(
        telegram.channel_calls.load(Ordering::SeqCst),
        1,
        "the first refusal ends the calls of the run, and no later run asks again"
    );
    assert_eq!(
        telegram.connections.load(Ordering::SeqCst),
        2,
        "one new connection confirms the refusal, and no other follows"
    );
    assert_eq!(worker.state(), Some(REFUSED));
    assert_eq!(run_state(pool, waiting).await?, "accepted");
    let queued: Vec<(String, Uuid)> = sqlx::query_as(
        "select subject, substr(payload->>'tenant_id', 6)::uuid from channel_digests.outbox",
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(
        queued,
        [(NOTIFICATION.to_owned(), owner)],
        "one notification, and no message of the failed scheduled run"
    );
    worker.stop().await?;
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_restart_repeats_no_notification_until_the_session_worked_again() -> TestResult {
    let database = fresh_database().await?;
    let pool = database.pool();
    let owner = Uuid::now_v7();
    subscribe(pool, owner, "restart_channel", true).await?;
    let telegram = Arc::new(Telegram::default());
    telegram.revoke();

    for start in ["first", "second"] {
        let worker = Worker::start(pool, &telegram);
        worker.reaches(REFUSED).await?;
        worker.stop().await?;
        assert_eq!(notified(pool).await?, [owner], "{start} start");
    }

    // A network failure between two refusals is no working session.
    telegram.answer_connections(Some(ProviderError::Unavailable));
    let worker = Worker::start(pool, &telegram);
    let connections = telegram.connections.load(Ordering::SeqCst);
    while telegram.connections.load(Ordering::SeqCst) == connections {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    telegram.revoke();
    worker.reaches(REFUSED).await?;
    worker.stop().await?;
    assert_eq!(notified(pool).await?, [owner], "after a network failure");

    telegram.accept();
    let worker = Worker::start(pool, &telegram);
    worker.reaches(ComponentState::Ready).await?;
    worker.stop().await?;
    telegram.revoke();
    let worker = Worker::start(pool, &telegram);
    worker.reaches(REFUSED).await?;
    worker.stop().await?;
    assert_eq!(notified(pool).await?, [owner, owner], "a second revocation");
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_network_failure_recovers_by_itself_without_a_notification() -> TestResult {
    let database = fresh_database().await?;
    let pool = database.pool();
    subscribe(pool, Uuid::now_v7(), "network_channel", true).await?;
    let telegram = Arc::new(Telegram::default());
    telegram.answer_connections(Some(ProviderError::Unavailable));
    let worker = Worker::start(pool, &telegram);
    while telegram.connections.load(Ordering::SeqCst) < 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(worker.state(), Some(ComponentState::Down("unavailable")));
    telegram.accept();
    worker.reaches(ComponentState::Ready).await?;
    assert_eq!(notified(pool).await?, Vec::<Uuid>::new());
    worker.stop().await?;
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn every_owner_with_an_active_subscription_is_notified_once() -> TestResult {
    let database = fresh_database().await?;
    let pool = database.pool();
    let mut active = [Uuid::now_v7(), Uuid::now_v7()];
    active.sort();
    for owner in active {
        subscribe(pool, owner, "shared_channel", true).await?;
        subscribe(pool, owner, "another_channel", true).await?;
    }
    subscribe(pool, Uuid::now_v7(), "shared_channel", false).await?;
    let telegram = Arc::new(Telegram::default());
    telegram.revoke();
    let worker = Worker::start(pool, &telegram);
    worker.reaches(REFUSED).await?;
    worker.stop().await?;
    assert_eq!(notified(pool).await?, active);
    database.close().await;
    Ok(())
}

async fn fresh_database() -> Result<Database, Box<dyn std::error::Error>> {
    let url = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
    let database = Database::connect(&url, 3, Duration::from_secs(2)).await?;
    database.apply_schema().await?;
    sqlx::query(
        "truncate channel_digests.digest_results, channel_digests.digest_manifest_sources,
                  channel_digests.digest_manifests,
                  channel_digests.post_revisions, channel_digests.subscriptions,
                  channel_digests.channels, channel_digests.digest_runs,
                  channel_digests.inbox, channel_digests.outbox,
                  channel_digests.leases, channel_digests.provider_status cascade",
    )
    .execute(database.pool())
    .await?;
    Ok(database)
}

async fn subscribe(pool: &sqlx::PgPool, owner: Uuid, channel: &str, active: bool) -> TestResult {
    SubscriptionRepository::new(pool.clone())
        .set(owner, channel, active, "2026-08-28T09:00:00Z")
        .await?;
    Ok(())
}

async fn scheduled_run(pool: &sqlx::PgPool, owner: Uuid) -> Result<Uuid, sqlx::Error> {
    let run = Uuid::now_v7();
    sqlx::query_scalar(
        "select channel_digests.create_digest_run($1, $2, $3, 'scheduled', $4,
                '2026-08-28T10:00:00Z', '2026-08-29T10:00:00Z')",
    )
    .bind(run)
    .bind(owner)
    .bind(Uuid::now_v7())
    .bind(run.to_string())
    .fetch_one(pool)
    .await
}

async fn run_state(pool: &sqlx::PgPool, run: Uuid) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("select state from channel_digests.digest_runs where run_id = $1")
        .bind(run)
        .fetch_one(pool)
        .await
}

/// The owners of every queued notification.
async fn notified(pool: &sqlx::PgPool) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select substr(payload->>'tenant_id', 6)::uuid as owner from channel_digests.outbox where subject = $1 order by owner",
    )
    .bind(NOTIFICATION)
    .fetch_all(pool)
    .await
}
