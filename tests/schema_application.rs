//! The schema is applied by two processes that start together, and again at every restart. Each test
//! has a database of its own.

use std::future::Future;
use std::time::Duration;

use ratatoskr_channel_digests::Database;
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn processes_that_start_together_on_an_empty_database_all_succeed() -> TestResult {
    in_own_database(|url| async move {
        // Every connection is open before the first start, so that the starts overlap.
        let mut processes = Vec::new();
        for _ in 0..8 {
            processes.push(connect(&url).await?);
        }
        let outcomes =
            futures_util::future::join_all(processes.iter().map(Database::apply_schema)).await;
        assert!(outcomes.iter().all(Result::is_ok), "{outcomes:?}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_restart_does_not_wait_for_a_transaction_that_writes() -> TestResult {
    in_own_database(|url| async move {
        let database = connect(&url).await?;
        database.apply_schema().await?;
        let tables: Vec<String> = sqlx::query_scalar(
            "select tablename::text from pg_tables where schemaname = 'channel_digests' \
             order by tablename",
        )
        .fetch_all(database.pool())
        .await?;
        assert_eq!(tables.len(), 13);

        let mut waited = Vec::new();
        for table in tables {
            let mut writer = database.pool().begin().await?;
            sqlx::query(AssertSqlSafe(format!(
                "lock table channel_digests.{table} in row exclusive mode"
            )))
            .execute(&mut *writer)
            .await?;
            match tokio::time::timeout(Duration::from_secs(5), database.apply_schema()).await {
                Ok(applied) => applied?,
                Err(_) => waited.push(table),
            }
            writer.rollback().await?;
        }
        assert!(
            waited.is_empty(),
            "the schema waits for writers of {waited:?}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_schema_with_missing_parts_is_completed() -> TestResult {
    const INDEXES: &str = "select indexname::text from pg_indexes \
         where schemaname = 'channel_digests' order by indexname";
    in_own_database(|url| async move {
        let database = connect(&url).await?;
        database.apply_schema().await?;
        let complete: Vec<String> = sqlx::query_scalar(INDEXES)
            .fetch_all(database.pool())
            .await?;

        sqlx::raw_sql(
            "drop table channel_digests.leases; \
             drop index channel_digests.subscriptions_owner_active_idx, \
                 channel_digests.post_revisions_window_idx, \
                 channel_digests.digest_runs_owner_created_idx, \
                 channel_digests.digest_runs_open_idx, \
                 channel_digests.digest_manifest_sources_message_idx, \
                 channel_digests.outbox_unpublished_idx",
        )
        .execute(database.pool())
        .await?;
        database.apply_schema().await?;

        let restored: Vec<String> = sqlx::query_scalar(INDEXES)
            .fetch_all(database.pool())
            .await?;
        assert_eq!(restored, complete);
        Ok(())
    })
    .await
}

async fn connect(url: &str) -> Result<Database, Box<dyn std::error::Error>> {
    Ok(Database::connect(url, 3, Duration::from_secs(10)).await?)
}

async fn in_own_database<T, F>(test: T) -> TestResult
where
    T: FnOnce(String) -> F,
    F: Future<Output = TestResult>,
{
    let shared = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
    let (server, _) = shared.rsplit_once('/').ok_or("the URL names no database")?;
    let name = format!("schema_{}", Uuid::now_v7().simple());
    let mut admin = PgConnection::connect(&shared).await?;
    sqlx::query(AssertSqlSafe(format!("create database {name}")))
        .execute(&mut admin)
        .await?;
    let outcome = test(format!("{server}/{name}")).await;
    sqlx::query(AssertSqlSafe(format!("drop database {name} with (force)")))
        .execute(&mut admin)
        .await?;
    outcome
}
