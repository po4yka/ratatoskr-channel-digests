//! Joined API/worker lifecycle and loopback operator plane.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use tokio::sync::watch;

use crate::{
    Config, Database, MtProtoPublicChannelProvider, ProviderState, ProviderSupervisor,
    SessionMaterial,
};

/// Safe runtime composition failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RuntimeError {
    /// Storage did not become usable.
    #[error(transparent)]
    Database(#[from] crate::DatabaseError),
    /// A configured listener could not bind or serve.
    #[error("channel digest listener is unavailable")]
    Listener,
    /// Signal handling could not be installed.
    #[error("channel digest shutdown signal is unavailable")]
    Signal,
    /// The API-only Knowledge result reader could not be composed.
    #[error("Knowledge result reader is unavailable")]
    ResultReader,
    /// The daily digest schedule registration could not be queued.
    #[error("channel digest schedule registration is unavailable")]
    Registration,
    /// A joined server task failed or exceeded the shutdown bound.
    #[error("channel digest process did not drain cleanly")]
    Drain,
}

/// What `/ready` answers: the drain of the process and the dependencies of its role.
#[derive(Debug, Clone, Default)]
pub(crate) struct Lifecycle {
    draining: Arc<AtomicBool>,
    worker: Option<WorkerReadiness>,
}

/// The dependencies of the worker.
#[derive(Debug, Clone)]
pub(crate) struct WorkerReadiness {
    bus: Arc<AtomicBool>,
    provider: watch::Receiver<ProviderState>,
}

impl WorkerReadiness {
    fn new(provider: watch::Receiver<ProviderState>) -> Self {
        Self {
            bus: Arc::new(AtomicBool::new(false)),
            provider,
        }
    }

    pub(crate) fn set_bus(&self, ready: bool) {
        self.bus.store(ready, Ordering::Release);
    }
}

impl Lifecycle {
    fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
    }

    /// Every reason against readiness, as one `<component>: <reason>` line each.
    fn down(&self) -> Vec<&'static str> {
        let mut lines = Vec::new();
        if self.draining.load(Ordering::Acquire) {
            lines.push("process: draining\n");
        }
        if let Some(worker) = &self.worker {
            if !worker.bus.load(Ordering::Acquire) {
                lines.push("bus: disconnected\n");
            }
            match *worker.provider.borrow() {
                ProviderState::Ready => {}
                ProviderState::Unavailable => lines.push("provider: unavailable\n"),
                ProviderState::ReauthorizationRequired => {
                    lines.push("provider: reauth_required\n");
                }
            }
        }
        lines
    }
}

/// Runs the API role until a termination signal, joining both listeners.
///
/// # Errors
///
/// Returns a safe storage, listener, signal, or drain failure.
pub async fn run_api(config: Config) -> Result<(), RuntimeError> {
    let result_reader = crate::KnowledgeResultReader::from_config(&config)
        .map_err(|_| RuntimeError::ResultReader)?;
    let database = connect_database(&config).await?;
    database.apply_schema().await?;
    let lifecycle = Lifecycle::default();
    let api = tokio::net::TcpListener::bind(config.api.listen_address)
        .await
        .map_err(|_| RuntimeError::Listener)?;
    let operator = tokio::net::TcpListener::bind(config.operator.listen_address)
        .await
        .map_err(|_| RuntimeError::Listener)?;
    tracing::info!(
        api = %config.api.listen_address,
        operator = %config.operator.listen_address,
        "channel digest API started"
    );
    serve_pair(
        api,
        crate::api::router(
            database.pool().clone(),
            config.service_secret().to_owned(),
            config.limits.page_size,
            config.limits.request_bytes,
            result_reader,
        ),
        operator,
        operator_router(lifecycle.clone()),
        lifecycle,
        Duration::from_millis(config.limits.shutdown_timeout_ms),
    )
    .await?;
    database.close().await;
    Ok(())
}

/// Runs the worker operator plane while dependencies remain unavailable.
///
/// # Errors
///
/// Returns a safe storage, listener, signal, or drain failure.
pub async fn run_worker(config: Config, session: SessionMaterial) -> Result<(), RuntimeError> {
    let database = connect_database(&config).await?;
    database.apply_schema().await?;
    let retention_counter = crate::RetentionCounter::new();
    let provider_supervisor = ProviderSupervisor::new(
        database.pool().clone(),
        config.limits.source_count,
        retention_counter.clone(),
    );
    let readiness = WorkerReadiness::new(provider_supervisor.state());
    let lifecycle = Lifecycle {
        worker: Some(readiness.clone()),
        ..Lifecycle::default()
    };
    let operator = tokio::net::TcpListener::bind(config.operator.listen_address)
        .await
        .map_err(|_| RuntimeError::Listener)?;
    let bus = config.bus.clone().ok_or(RuntimeError::Listener)?;
    tracing::info!(
        operator = %config.operator.listen_address,
        "channel digest worker started"
    );
    crate::registration::enqueue_schedule_registration(database.pool(), config.schedule.as_ref())
        .await
        .map_err(|_| RuntimeError::Registration)?;
    let retention = config.retention.ok_or(RuntimeError::Listener)?;
    let (drain_tx, drain_rx) = watch::channel(false);
    let server = tokio::spawn(serve(
        operator,
        operator_router(lifecycle.clone()).merge(crate::metrics_router(retention_counter.clone())),
        drain_rx.clone(),
    ));
    let handler = crate::WorkerMessageHandler::new(
        database.pool().clone(),
        config
            .schedule
            .as_ref()
            .map_or(crate::config::DEFAULT_SCHEDULE_LANGUAGE, |schedule| {
                schedule.output_language
            }),
    );
    let worker = tokio::spawn(async move {
        Box::pin(crate::bus::supervise_bus(bus, handler, readiness, drain_rx)).await;
        Ok::<(), RuntimeError>(())
    });
    let provider_config = config
        .provider
        .as_ref()
        .ok_or(RuntimeError::Listener)?
        .clone();
    let provider_drain = drain_tx.subscribe();
    let provider = tokio::spawn(async move {
        let connect = || {
            MtProtoPublicChannelProvider::connect(
                provider_config.api_id,
                &session,
                Duration::from_secs(5),
            )
        };
        Box::pin(provider_supervisor.run(connect, provider_drain)).await;
        Ok::<(), RuntimeError>(())
    });
    let reaper = tokio::spawn(supervise_reaper(
        crate::Reaper::new(
            database.pool().clone(),
            Duration::from_secs(config.limits.run_deadline_seconds),
        ),
        drain_tx.subscribe(),
    ));
    let sweeper = crate::RetentionSweeper::new(
        database.pool().clone(),
        retention.body_days,
        retention_counter,
    );
    let retention_task = tokio::spawn({
        let drain = drain_tx.subscribe();
        async move {
            crate::supervise_retention(
                sweeper,
                Duration::from_secs(retention.sweep_interval_seconds),
                drain,
            )
            .await;
            Ok::<(), RuntimeError>(())
        }
    });
    shutdown_signal().await?;
    lifecycle.begin_drain();
    let _sent = drain_tx.send(true);
    join_servers(
        [server, worker, provider, reaper, retention_task],
        Duration::from_millis(config.limits.shutdown_timeout_ms),
    )
    .await?;
    database.close().await;
    Ok(())
}

/// How often the reaper looks for runs past their deadline.
const REAP_INTERVAL: Duration = Duration::from_secs(30);

/// Fails overdue runs on its own task, so it keeps working while the provider or bus is down.
///
/// It never touches readiness and logs only the count of failed runs and the class.
async fn supervise_reaper(
    reaper: crate::Reaper,
    mut drain: watch::Receiver<bool>,
) -> Result<(), RuntimeError> {
    let mut tick = tokio::time::interval(REAP_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = drain.changed() => return Ok(()),
            _ = tick.tick() => match reaper.reap_once(jiff::Timestamp::now()).await {
                Ok(0) => {}
                Ok(count) => tracing::warn!(count, class = "deadline_exceeded", "failed overdue digest runs"),
                Err(_) => tracing::warn!(class = "run_reaper_unavailable"),
            },
        }
    }
}

async fn connect_database(config: &Config) -> Result<Database, RuntimeError> {
    Database::connect(
        config.database.url(),
        config.database.max_connections,
        Duration::from_millis(config.database.acquire_timeout_ms),
    )
    .await
    .map_err(RuntimeError::Database)
}

fn operator_router(lifecycle: Lifecycle) -> Router {
    Router::new()
        .route("/live", get(|| async { StatusCode::OK }))
        .route("/ready", get(ready))
        .with_state(lifecycle)
        .layer(middleware::from_fn(no_store))
}

async fn ready(State(lifecycle): State<Lifecycle>) -> (StatusCode, String) {
    let down = lifecycle.down();
    let status = if down.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, down.concat())
}

async fn no_store(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn serve_pair(
    first_listener: tokio::net::TcpListener,
    first_router: Router,
    second_listener: tokio::net::TcpListener,
    second_router: Router,
    lifecycle: Lifecycle,
    shutdown_bound: Duration,
) -> Result<(), RuntimeError> {
    let (drain_tx, drain_rx) = watch::channel(false);
    let first = tokio::spawn(serve(first_listener, first_router, drain_rx.clone()));
    let second = tokio::spawn(serve(second_listener, second_router, drain_rx));
    shutdown_signal().await?;
    lifecycle.begin_drain();
    let _sent = drain_tx.send(true);
    join_servers([first, second], shutdown_bound).await
}

async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
    mut drain: watch::Receiver<bool>,
) -> Result<(), RuntimeError> {
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            while !*drain.borrow() {
                if drain.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(|_| RuntimeError::Listener)
}

async fn join_servers<const N: usize>(
    servers: [tokio::task::JoinHandle<Result<(), RuntimeError>>; N],
    shutdown_bound: Duration,
) -> Result<(), RuntimeError> {
    tokio::time::timeout(shutdown_bound, async move {
        for server in servers {
            server.await.map_err(|_| RuntimeError::Drain)??;
        }
        Ok::<(), RuntimeError>(())
    })
    .await
    .map_err(|_| RuntimeError::Drain)?
}

async fn shutdown_signal() -> Result<(), RuntimeError> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| RuntimeError::Signal)?;
    tokio::select! {
        biased;
        _ = terminate.recv() => Ok(()),
        result = tokio::signal::ctrl_c() => result.map_err(|_| RuntimeError::Signal),
    }
}
