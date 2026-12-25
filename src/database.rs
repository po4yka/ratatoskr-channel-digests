//! Finite `PostgreSQL` pool owned by the digest service.

use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

/// Advisory lock of the application of the schema: the ASCII of `ratacdg`, then `01`.
///
/// All services share one database, so no other service may use this key.
const SCHEMA_LOCK: i64 = 0x7261_7461_6364_6701;

/// Cloneable process database handle.
#[derive(Debug, Clone)]
pub struct Database {
    pool: sqlx::PgPool,
}

/// Safe database startup or schema failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DatabaseError {
    /// Connection or pool acquisition failed.
    #[error("channel digest storage is unavailable")]
    Unavailable,
    /// The current schema could not be applied.
    #[error("channel digest schema is unavailable")]
    Schema,
}

impl Database {
    /// Opens one finite lazy-free pool and verifies a connection.
    ///
    /// # Errors
    ///
    /// Returns a safe unavailable class without rendering the database URL.
    pub async fn connect(
        url: &str,
        max_connections: u32,
        acquire_timeout: Duration,
    ) -> Result<Self, DatabaseError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(acquire_timeout)
            .connect(url)
            .await
            .map_err(|_| DatabaseError::Unavailable)?;
        Ok(Self { pool })
    }

    /// Returns the process-owned pool for repository composition.
    #[must_use]
    pub fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }

    /// Applies the one current schema definition, in one transaction and one process at a time.
    ///
    /// A repetition does not wait for transactions that write.
    ///
    /// # Errors
    ///
    /// Returns a safe schema class for any SQL failure. The database is then as it was before.
    pub async fn apply_schema(&self) -> Result<(), DatabaseError> {
        self.lock_and_apply()
            .await
            .map_err(|_| DatabaseError::Schema)
    }

    async fn lock_and_apply(&self) -> Result<(), sqlx::Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("select pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *transaction)
            .await?;
        sqlx::raw_sql(include_str!("../schema.sql"))
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await
    }

    /// Closes the finite pool.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}
