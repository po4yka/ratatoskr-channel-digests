#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! Public-channel digest bounded-context library.

mod acquisition;
mod api;
mod api_reads;
mod beginning;
mod bus;
mod config;
mod coordinator;
mod database;
mod envelopes;
mod executor;
mod intake;
mod login;
mod maintenance;
mod manifest;
mod messaging;
mod outbox_gauge;
mod provider;
mod provider_status;
mod provider_supervision;
mod reaper;
mod registration;
mod reports;
mod result_reader;
mod retention;
mod revisions;
mod rich_text;
mod runs;
mod runtime;
mod session;
mod subscriptions;
mod telegram_sign_in;
mod telemetry;
mod terminal;

pub use acquisition::{AcquisitionEngine, AcquisitionError, AcquisitionReport, AcquisitionRequest};
pub use bus::{BusError, WorkerMessageHandler, connect, consumer_specs};
pub use config::{
    BusConfig, Config, ConfigError, LogFormat, RetentionConfig, Role, ScheduleConfig,
    TelemetryConfig,
};
pub use coordinator::{CoordinatorError, DigestCoordinator, OccurrenceRequest};
pub use database::{Database, DatabaseError};
pub use envelopes::{EnvelopeError, OutboundMessage, OutboxRow, wrap_outbox_row};
pub use executor::{RunExecutionError, RunExecutor};
pub use intake::{CommandIntake, CommandKind, IntakeError, IntakeOutcome};
pub use login::{CodeAnswer, LoginError, LoginPrompt, TelegramSignIn, login, run_login};
pub use maintenance::{Maintenance, MaintenanceError};
pub use manifest::{CanonicalManifest, ManifestBuilder, ManifestError, ManifestSource};
pub use outbox_gauge::OutboxGauge;
pub use provider::{
    MtProtoPublicChannelProvider, ProviderError, ProviderPage, ProviderPost, PublicChannelProvider,
    PublicChannelUsername, ResolvedPublicChannel,
};
pub use provider_supervision::ProviderSupervisor;
pub use reaper::{Reaper, ReaperError};
pub use registration::{RegistrationError, RegistrationOutcome, enqueue_schedule_registration};
pub use result_reader::{
    KnowledgeResultProjection, KnowledgeResultReadError, KnowledgeResultReader,
};
pub use retention::{
    RetentionCounter, RetentionSweeper, SweepOutcome, metrics_router, supervise_retention,
};
pub use revisions::{
    ObservedRevision, ProvedIdRange, RevisionError, RevisionRepository, Withdrawn,
};
pub use rich_text::PostText;
pub use runs::{DigestRun, RunError, RunRepository, RunState, RunTrigger};
pub use runtime::{RuntimeError, run_api, run_worker};
pub use session::{SessionError, SessionMaterial};
pub use subscriptions::{
    ChannelReadState, Subscription, SubscriptionError, SubscriptionRepository,
};
pub use telemetry::{TelemetryError, install_subscriber};
