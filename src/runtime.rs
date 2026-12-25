//! Joined API/worker lifecycle and loopback operator plane.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use ratatoskr_service_runtime::{
    Attempt, BoxError, Component, ComponentState, Readiness, Supervisor, connect_when_up,
};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio_util::sync::CancellationToken;

use crate::{
    Config, Database, MtProtoPublicChannelProvider, OutboxGauge, ProviderSupervisor,
    RetentionSweeper, SessionMaterial, WorkerMessageHandler,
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

/// Runs the API role until a termination signal, joining both listeners.
///
/// # Errors
///
/// Returns a safe storage, listener, signal, or drain failure.
pub async fn run_api(config: Config) -> Result<(), RuntimeError> {
    let mut stop = StopSignal::install()?;
    let result_reader = crate::KnowledgeResultReader::from_config(&config)
        .map_err(|_| RuntimeError::ResultReader)?;
    let database = connect_database(&config).await?;
    database.apply_schema().await?;
    let readiness = Readiness::new();
    let process = readiness.component("process");
    let api = bind(config.api.listen_address).await?;
    let operator = bind(config.operator.listen_address).await?;
    tracing::info!(
        api = %config.api.listen_address,
        operator = %config.operator.listen_address,
        "channel digest API started"
    );
    let router = crate::api::router(
        database.pool().clone(),
        config.service_secret().to_owned(),
        config.limits.page_size,
        config.limits.request_bytes,
        result_reader,
    );
    let servers = Servers::start([(api, router), (operator, operator_router(readiness))]);
    process.ready();
    stop.received().await;
    process.down("draining");
    servers.stop(shutdown_bound(&config)).await?;
    database.close().await;
    Ok(())
}

/// Runs the worker role until a termination signal.
///
/// The operator plane answers from the start. The provider, the reaper and the retention sweep do
/// not wait for the bus; the relay and the consumers start with its first connection.
///
/// # Errors
///
/// Returns a safe storage, listener, signal, or drain failure.
pub async fn run_worker(config: Config, session: SessionMaterial) -> Result<(), RuntimeError> {
    let mut stop = StopSignal::install()?;
    let database = connect_database(&config).await?;
    database.apply_schema().await?;
    let readiness = Readiness::new();
    let process = readiness.component("process");
    let bus = readiness.component("bus");
    let operator = bind(config.operator.listen_address).await?;
    tracing::info!(
        operator = %config.operator.listen_address,
        "channel digest worker started"
    );
    crate::registration::enqueue_schedule_registration(database.pool(), config.schedule.as_ref())
        .await
        .map_err(|_| RuntimeError::Registration)?;

    let shutdown = CancellationToken::new();
    let mut tasks = Supervisor::new(readiness.clone(), shutdown.clone());
    let retention_counter = crate::RetentionCounter::new();
    let outbox_gauge = OutboxGauge::default();
    spawn_background(
        &mut tasks,
        &config,
        &database,
        session,
        &retention_counter,
        &outbox_gauge,
    )?;
    let router =
        operator_router(readiness).merge(crate::metrics_router(retention_counter, outbox_gauge));
    let servers = Servers::start([(operator, router)]);
    process.ready();

    let started = tokio::select! {
        biased;
        () = stop.received() => Ok(()),
        started = start_bus(&mut tasks, &config, &database, &bus, &shutdown) => {
            if started.is_ok() {
                stop.received().await;
            }
            started
        }
    };
    process.down("draining");
    let bound = shutdown_bound(&config);
    let (served, drained) = tokio::join!(servers.stop(bound), tasks.drain(bound));
    started?;
    served?;
    drained.map_err(|_| RuntimeError::Drain)?;
    database.close().await;
    Ok(())
}

/// Waits for the first connection to the bus, and then starts the relay and the consumers.
async fn start_bus(
    tasks: &mut Supervisor,
    config: &Config,
    database: &Database,
    component: &Component,
    shutdown: &CancellationToken,
) -> Result<(), RuntimeError> {
    let bus = config.bus.as_ref().ok_or(RuntimeError::Listener)?;
    let connect = || crate::connect(&bus.endpoint, bus.nkey_seed_path.as_deref());
    let Some(client) = connect_when_up(component, shutdown, connect).await else {
        return Ok(());
    };
    let language = config
        .schedule
        .as_ref()
        .map_or(crate::config::DEFAULT_SCHEDULE_LANGUAGE, |schedule| {
            schedule.output_language
        });
    let handler = WorkerMessageHandler::new(database.pool().clone(), language)
        .with_web_base_url(config.web_base_url.clone());
    crate::bus::start(tasks, &client, &handler).map_err(|_| crate::DatabaseError::Schema)?;
    Ok(())
}

/// Starts the tasks that do not need the bus.
fn spawn_background(
    tasks: &mut Supervisor,
    config: &Config,
    database: &Database,
    session: SessionMaterial,
    counter: &crate::RetentionCounter,
    gauge: &OutboxGauge,
) -> Result<(), RuntimeError> {
    let pool = database.pool();
    let api_id = config
        .provider
        .as_ref()
        .ok_or(RuntimeError::Listener)?
        .api_id;
    let session = Arc::new(session);
    let provider = Arc::new(ProviderSupervisor::new(
        pool.clone(),
        config.limits.source_count,
        counter.clone(),
    ));
    tasks.spawn("provider", move |attempt| {
        let (provider, session) = (Arc::clone(&provider), Arc::clone(&session));
        async move {
            let connect =
                || MtProtoPublicChannelProvider::connect(api_id, &session, Duration::from_secs(5));
            Box::pin(provider.run(connect, &attempt)).await;
            Ok(())
        }
    });

    let reaper = crate::Reaper::new(
        pool.clone(),
        Duration::from_secs(config.limits.run_deadline_seconds),
    );
    tasks.spawn("run_reaper", move |attempt| reap(reaper.clone(), attempt));

    let retention = config.retention.ok_or(RuntimeError::Listener)?;
    let interval = Duration::from_secs(retention.sweep_interval_seconds);
    let sweeper = RetentionSweeper::new(pool.clone(), retention.body_days, counter.clone());
    tasks.spawn("retention", move |attempt| {
        let sweeper = sweeper.clone();
        async move {
            attempt.component.ready();
            crate::supervise_retention(sweeper, interval, attempt.shutdown).await;
            Ok(())
        }
    });

    let (gauge, pool) = (gauge.clone(), pool.clone());
    tasks.spawn("outbox_gauge", move |attempt| {
        gauge.clone().watch(pool.clone(), attempt)
    });
    Ok(())
}

/// How often the reaper looks for runs past their deadline.
const REAP_INTERVAL: Duration = Duration::from_secs(30);

/// Fails overdue runs on its own task, so it keeps working while the provider or bus is down.
///
/// A failed pass is tried again and does not touch readiness. It logs only the count of failed
/// runs and the class.
async fn reap(reaper: crate::Reaper, attempt: Attempt) -> Result<(), BoxError> {
    attempt.component.ready();
    let mut tick = tokio::time::interval(REAP_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = attempt.shutdown.cancelled() => return Ok(()),
            _ = tick.tick() => match reaper.reap_once(jiff::Timestamp::now()).await {
                Ok(0) => {}
                Ok(count) => tracing::warn!(count, class = "deadline_exceeded", "failed overdue digest runs"),
                Err(_) => tracing::warn!(class = "run_reaper_unavailable"),
            },
        }
    }
}

fn shutdown_bound(config: &Config) -> Duration {
    Duration::from_millis(config.limits.shutdown_timeout_ms)
}

async fn bind(address: std::net::SocketAddr) -> Result<tokio::net::TcpListener, RuntimeError> {
    tokio::net::TcpListener::bind(address)
        .await
        .map_err(|_| RuntimeError::Listener)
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

fn operator_router(readiness: Readiness) -> Router {
    Router::new()
        .route("/live", get(|| async { StatusCode::OK }))
        .route("/ready", get(ready))
        .with_state(readiness)
        .layer(middleware::from_fn(no_store))
}

/// Answers with every reason against readiness, as one `<component>: <reason>` line each.
async fn ready(State(readiness): State<Readiness>) -> (StatusCode, String) {
    let down: String = readiness
        .components()
        .into_iter()
        .filter_map(|(name, state)| match state {
            ComponentState::Ready => None,
            ComponentState::Down(reason) => Some(format!("{name}: {reason}\n")),
            _ => Some(format!("{name}: unknown\n")),
        })
        .collect();
    let status = if down.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, down)
}

async fn no_store(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The HTTP servers of a role.
struct Servers {
    stop: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Servers {
    fn start<const N: usize>(servers: [(tokio::net::TcpListener, Router); N]) -> Self {
        let stop = CancellationToken::new();
        let tasks = servers
            .into_iter()
            .map(|(listener, router)| {
                let stopped = stop.clone().cancelled_owned();
                tokio::spawn(async move {
                    axum::serve(listener, router)
                        .with_graceful_shutdown(stopped)
                        .await
                })
            })
            .collect();
        Self { stop, tasks }
    }

    /// Stops accepting, and waits up to `bound` for the requests in flight.
    async fn stop(self, bound: Duration) -> Result<(), RuntimeError> {
        self.stop.cancel();
        tokio::time::timeout(bound, async move {
            for task in self.tasks {
                task.await
                    .map_err(|_| RuntimeError::Drain)?
                    .map_err(|_| RuntimeError::Listener)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| RuntimeError::Drain)?
    }
}

/// SIGTERM or SIGINT, caught from the start of the process on.
pub(crate) struct StopSignal {
    terminate: Signal,
    interrupt: Signal,
}

impl StopSignal {
    pub(crate) fn install() -> Result<Self, RuntimeError> {
        Ok(Self {
            terminate: signal(SignalKind::terminate()).map_err(|_| RuntimeError::Signal)?,
            interrupt: signal(SignalKind::interrupt()).map_err(|_| RuntimeError::Signal)?,
        })
    }

    pub(crate) async fn received(&mut self) {
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
    }
}
