//! The supervised Telegram connection: it runs digests while the session works.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::watch;

use crate::provider_status;
use crate::{
    ProviderError, ProviderPage, PublicChannelProvider, PublicChannelUsername, RetentionCounter,
    RunExecutor,
};

/// How long the worker waits before it tries a connection or a write again.
const RETRY_DELAY: Duration = Duration::from_secs(1);

/// What the worker knows about its Telegram connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderState {
    /// No connection, or one that failed for a reason that can pass.
    Unavailable,
    /// The session is authorized, and runs are executed.
    Ready,
    /// Telegram refuses the session. Only a new session and a restart of the worker help.
    ReauthorizationRequired,
}

/// Keeps one provider connection alive and executes runs on it.
#[derive(Debug)]
pub struct ProviderSupervisor {
    pool: sqlx::PgPool,
    source_count: usize,
    retention: RetentionCounter,
    state: watch::Sender<ProviderState>,
}

impl ProviderSupervisor {
    /// Creates a supervisor that executes the runs of `pool`.
    #[must_use]
    pub fn new(pool: sqlx::PgPool, source_count: usize, retention: RetentionCounter) -> Self {
        Self {
            pool,
            source_count,
            retention,
            state: watch::Sender::new(ProviderState::Unavailable),
        }
    }

    /// Follows the state of the connection.
    #[must_use]
    pub fn state(&self) -> watch::Receiver<ProviderState> {
        self.state.subscribe()
    }

    /// Connects with `connect` and executes runs until `drain` changes.
    ///
    /// A failure of the network or of Telegram is tried again after a pause. A refused session is
    /// not: it is stored once, the owners are notified, and Telegram gets no more calls.
    pub async fn run<P, C, F>(self, connect: C, mut drain: watch::Receiver<bool>)
    where
        P: PublicChannelProvider + Send + Sync,
        C: Fn() -> F + Send + Sync,
        F: Future<Output = Result<P, ProviderError>> + Send,
    {
        while !*drain.borrow() {
            match connect().await {
                Ok(provider) => {
                    self.store(SessionAnswer::Accepted, &mut drain).await;
                    self.state.send_replace(ProviderState::Ready);
                    self.execute_runs(&SessionWatch::new(provider), &mut drain)
                        .await;
                    self.state.send_replace(ProviderState::Unavailable);
                }
                Err(ProviderError::ReauthorizationRequired) => {
                    tracing::error!(
                        class = "provider_reauth_required",
                        "Telegram refuses the session; replace the session files and restart the worker"
                    );
                    self.store(SessionAnswer::Refused, &mut drain).await;
                    self.state
                        .send_replace(ProviderState::ReauthorizationRequired);
                    drained(&mut drain).await;
                    return;
                }
                Err(error) => {
                    tracing::warn!(class = "provider_unavailable", %error);
                }
            }
            pause(&mut drain).await;
        }
    }

    /// Stores the answer of Telegram, and repeats a failed write without a call to Telegram.
    async fn store(&self, answer: SessionAnswer, drain: &mut watch::Receiver<bool>) {
        while !*drain.borrow() {
            let stored = match answer {
                SessionAnswer::Accepted => provider_status::session_accepted(&self.pool).await,
                SessionAnswer::Refused => provider_status::session_refused(&self.pool).await,
            };
            let Err(error) = stored else { return };
            tracing::warn!(class = "provider_status_unavailable", %error);
            pause(drain).await;
        }
    }

    /// Executes runs until the drain starts or Telegram refuses the session.
    async fn execute_runs<P: PublicChannelProvider + Sync>(
        &self,
        provider: &SessionWatch<P>,
        drain: &mut watch::Receiver<bool>,
    ) {
        let executor = RunExecutor::new(self.pool.clone(), provider)
            .with_source_count(self.source_count)
            .with_retention_counter(self.retention.clone());
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = drained(drain) => return,
                _ = tick.tick() => {
                    if executor.execute_one().await.is_err() {
                        tracing::warn!(class = "run_execution_unavailable");
                    }
                    if provider.is_refused() {
                        return;
                    }
                }
            }
        }
    }
}

/// What Telegram said about the session at a connection.
#[derive(Debug, Clone, Copy)]
enum SessionAnswer {
    Accepted,
    Refused,
}

/// A provider that stops calling Telegram after the first refusal of the session.
#[derive(Debug)]
struct SessionWatch<P> {
    provider: P,
    refused: AtomicBool,
}

impl<P> SessionWatch<P> {
    fn new(provider: P) -> Self {
        Self {
            provider,
            refused: AtomicBool::new(false),
        }
    }

    fn is_refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }

    /// Refuses a call before it is made when the session is already refused.
    fn admit(&self) -> Result<(), ProviderError> {
        if self.is_refused() {
            Err(ProviderError::ReauthorizationRequired)
        } else {
            Ok(())
        }
    }

    fn observe<T>(&self, answer: Result<T, ProviderError>) -> Result<T, ProviderError> {
        if matches!(answer, Err(ProviderError::ReauthorizationRequired)) {
            self.refused.store(true, Ordering::Release);
        }
        answer
    }
}

impl<P: PublicChannelProvider + Sync> PublicChannelProvider for SessionWatch<P> {
    type Channel = P::Channel;

    async fn resolve_public_channel(
        &self,
        username: &PublicChannelUsername,
    ) -> Result<Self::Channel, ProviderError> {
        self.admit()?;
        self.observe(self.provider.resolve_public_channel(username).await)
    }

    async fn fetch_public_posts(
        &self,
        channel: &Self::Channel,
        before_message_id: Option<i64>,
        limit: usize,
    ) -> Result<ProviderPage, ProviderError> {
        self.admit()?;
        self.observe(
            self.provider
                .fetch_public_posts(channel, before_message_id, limit)
                .await,
        )
    }

    async fn fetch_whole_text(
        &self,
        channel: &Self::Channel,
        message_id: i64,
    ) -> Result<Option<String>, ProviderError> {
        self.admit()?;
        self.observe(self.provider.fetch_whole_text(channel, message_id).await)
    }
}

/// Waits before the next attempt, or until the drain starts.
async fn pause(drain: &mut watch::Receiver<bool>) {
    let _elapsed = tokio::time::timeout(RETRY_DELAY, drained(drain)).await;
}

async fn drained(drain: &mut watch::Receiver<bool>) {
    let _draining = drain.wait_for(|draining| *draining).await;
}
