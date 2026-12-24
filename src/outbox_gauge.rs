//! The operator gauge of the outbox: how many messages the relay gave up.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use ratatoskr_service_runtime::{Attempt, BoxError};

use crate::messaging;

const METRIC: &str = "channel_digests_outbox_undeliverable";

/// The wait between two reads of the outbox.
const INTERVAL: Duration = Duration::from_secs(30);

/// The value before the first read.
const UNKNOWN: i64 = -1;

/// How many messages of the outbox will never be published.
#[derive(Debug, Clone)]
pub struct OutboxGauge {
    undeliverable: Arc<AtomicI64>,
}

impl Default for OutboxGauge {
    fn default() -> Self {
        Self {
            undeliverable: Arc::new(AtomicI64::new(UNKNOWN)),
        }
    }
}

impl OutboxGauge {
    /// Reads the outbox once.
    ///
    /// # Errors
    ///
    /// `sqlx::Error` when the read fails. The gauge then keeps its value.
    pub async fn refresh(&self, pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
        let mut connection = pool.acquire().await?;
        let stats = messaging::outbox()?.stats(&mut connection).await?;
        self.undeliverable
            .store(stats.undeliverable, Ordering::Release);
        Ok(())
    }

    /// The gauge in the Prometheus text format, empty before the first read.
    #[must_use]
    pub fn render(&self) -> String {
        match self.undeliverable.load(Ordering::Acquire) {
            UNKNOWN => String::new(),
            count => format!(
                "# HELP {METRIC} Outbox messages that the relay gave up; an operator must repair them.\n# TYPE {METRIC} gauge\n{METRIC} {count}\n"
            ),
        }
    }

    /// Reads the outbox until the shutdown. Its component stays ready, because a restart does not
    /// repair a message that was given up.
    pub(crate) async fn watch(self, pool: sqlx::PgPool, attempt: Attempt) -> Result<(), BoxError> {
        attempt.component.ready();
        let mut tick = tokio::time::interval(INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = attempt.shutdown.cancelled() => return Ok(()),
                _ = tick.tick() => if self.refresh(&pool).await.is_err() {
                    tracing::warn!(class = "outbox_gauge_unavailable");
                },
            }
        }
    }
}
