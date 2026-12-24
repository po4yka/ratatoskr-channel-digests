//! A post whose text cannot be stored whole keeps its beginning with a mark.

use std::collections::VecDeque;
use std::future::{Future, ready};
use std::sync::Mutex;
use std::time::Duration;

use ratatoskr_channel_digests::{
    AcquisitionEngine, AcquisitionError, AcquisitionRequest, Database, PostText, ProviderError,
    ProviderPage, ProviderPost, PublicChannelProvider, PublicChannelUsername, RevisionRepository,
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const IN_WINDOW: &str = "2026-08-21T10:00:00Z";
const BEFORE_WINDOW: &str = "2026-08-19T10:00:00Z";
const AFTER_WINDOW: &str = "2026-08-23T10:00:00Z";
const LIMIT: usize = 16_384;

/// Answers with its pages in order, and with one answer for every whole text.
struct Channel {
    pages: Mutex<VecDeque<Result<ProviderPage, ProviderError>>>,
    whole_text: Result<Option<PostText>, ProviderError>,
    whole_text_calls: Mutex<Vec<i64>>,
}

impl Channel {
    fn new<const N: usize>(pages: [Result<ProviderPage, ProviderError>; N]) -> Self {
        Self {
            pages: Mutex::new(pages.into()),
            whole_text: Ok(None),
            whole_text_calls: Mutex::new(Vec::new()),
        }
    }

    fn with_whole_text(mut self, answer: Result<Option<PostText>, ProviderError>) -> Self {
        self.whole_text = answer;
        self
    }

    fn whole_text_calls(&self) -> Vec<i64> {
        self.whole_text_calls
            .lock()
            .map_or_else(|_| Vec::new(), |calls| calls.clone())
    }
}

impl PublicChannelProvider for Channel {
    type Channel = ();

    fn resolve_public_channel(
        &self,
        _: &PublicChannelUsername,
    ) -> impl Future<Output = Result<(), ProviderError>> + Send {
        ready(Ok(()))
    }

    fn fetch_public_posts(
        &self,
        (): &(),
        _: Option<i64>,
        _: usize,
    ) -> impl Future<Output = Result<ProviderPage, ProviderError>> + Send {
        let next = self
            .pages
            .lock()
            .ok()
            .and_then(|mut pages| pages.pop_front());
        ready(next.unwrap_or(Err(ProviderError::Unavailable)))
    }

    fn fetch_whole_text(
        &self,
        (): &(),
        message_id: i64,
    ) -> impl Future<Output = Result<Option<PostText>, ProviderError>> + Send {
        if let Ok(mut calls) = self.whole_text_calls.lock() {
            calls.push(message_id);
        }
        ready(self.whole_text.clone())
    }
}

#[tokio::test]
async fn a_post_over_the_limit_is_stored_with_its_beginning_and_a_mark() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let channel = Channel::new([Ok(page(
        vec![
            post(4, &format!("a{}", "ж".repeat(LIMIT)), IN_WINDOW),
            post(
                3,
                &format!("{}. {}", "a".repeat(10_000), "b".repeat(LIMIT)),
                IN_WINDOW,
            ),
            post(2, &"b".repeat(LIMIT), IN_WINDOW),
        ],
        None,
    ))]);

    let report = engine(&database, &channel).execute(&request).await?;

    assert!(
        !report.partial,
        "each post is there and says what it misses"
    );
    assert_eq!(
        stored(&database, &request).await?,
        [
            (2, "b".repeat(LIMIT), false),
            // The cut is at the last end of a sentence, if there is one in the second half.
            (3, format!("{}.", "a".repeat(10_000)), true),
            // Without one it is between two characters: `ж` has two bytes.
            (4, format!("a{}", "ж".repeat(LIMIT / 2 - 1)), true),
        ]
    );
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_long_or_truncated_post_outside_the_window_changes_nothing() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let long = "a".repeat(LIMIT + 1);
    let channel = Channel::new([Ok(page(
        vec![
            post(5, &long, AFTER_WINDOW),
            truncated(4, "begin", AFTER_WINDOW),
            post(3, "a normal post", IN_WINDOW),
            truncated(2, "begin", BEFORE_WINDOW),
            post(1, &long, BEFORE_WINDOW),
        ],
        Some(1),
    ))]);

    let report = engine(&database, &channel).execute(&request).await?;

    assert!(!report.partial);
    assert_eq!(report.pages, 1, "an older post ends the walk");
    assert_eq!(channel.whole_text_calls(), Vec::<i64>::new());
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn an_unread_post_stays_known_after_a_flood_wait() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let channel = Channel::new([
        Ok(page(vec![truncated(9, "", IN_WINDOW)], Some(9))),
        Err(ProviderError::FloodWait(Duration::from_secs(1))),
        Ok(page(vec![post(8, "the next page", IN_WINDOW)], None)),
    ]);
    let engine = engine(&database, &channel);
    assert_eq!(
        engine.execute(&request).await,
        Err(AcquisitionError::Deferred)
    );
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    let report = engine.execute(&request).await?;

    assert_eq!(report.pages, 2);
    assert!(report.partial, "page 1 held a post that was not read");
    let replay = engine.execute(&request).await?;
    assert!(replay.partial, "a completed walk keeps its answer");
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_truncated_post_is_stored_with_its_whole_text() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let channel = Channel::new([Ok(page(vec![truncated(7, "The begin", IN_WINDOW)], None))])
        .with_whole_text(Ok(Some(whole("The begin and the end"))));

    let report = engine(&database, &channel).execute(&request).await?;

    assert!(!report.partial);
    assert_eq!(channel.whole_text_calls(), [7]);
    assert_eq!(
        stored(&database, &request).await?,
        [(7, "The begin and the end".to_owned(), false)]
    );
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_truncated_post_without_its_rest_is_stored_with_a_mark() -> TestResult {
    let longer = PostText {
        text: "The begin and more".to_owned(),
        truncated: true,
    };
    for (answer, expected) in [
        (Ok(None), "The begin".to_owned()),
        (Ok(Some(whole(&"a".repeat(LIMIT + 1)))), "a".repeat(LIMIT)),
        (Ok(Some(longer)), "The begin and more".to_owned()),
        (Err(ProviderError::Unavailable), "The begin".to_owned()),
    ] {
        let (database, request) = fresh_channel().await?;
        let channel = Channel::new([Ok(page(vec![truncated(7, "The begin", IN_WINDOW)], None))])
            .with_whole_text(answer);

        let report = engine(&database, &channel).execute(&request).await?;

        assert!(!report.partial);
        assert_eq!(stored(&database, &request).await?, [(7, expected, true)]);
        database.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn a_post_that_gives_no_text_at_all_makes_the_acquisition_incomplete() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let channel = Channel::new([Ok(page(vec![truncated(7, "", IN_WINDOW)], None))]);

    let report = engine(&database, &channel).execute(&request).await?;

    assert!(report.partial);
    assert_eq!(stored(&database, &request).await?, []);
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_beginning_does_not_replace_the_longer_text_that_is_stored() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let whole_text = "The begin and the end";
    for (body, cut) in [
        (whole_text, false),
        ("The begin", true),
        ("Another begin", true),
        // The whole post is now what was only its beginning.
        ("Another begin", false),
    ] {
        let observed = ProviderPost {
            truncated: cut,
            ..post(7, body, IN_WINDOW)
        };
        let channel = Channel::new([Ok(page(vec![observed], None))]);
        let run = AcquisitionRequest {
            run_id: Uuid::now_v7(),
            ..request.clone()
        };
        engine(&database, &channel).execute(&run).await?;
    }

    assert_eq!(
        stored(&database, &request).await?,
        [
            (7, whole_text.to_owned(), false),
            (7, "Another begin".to_owned(), true),
            (7, "Another begin".to_owned(), false),
        ]
    );
    database.close().await;
    Ok(())
}

#[tokio::test]
async fn a_flood_wait_for_a_whole_text_defers_the_run() -> TestResult {
    let (database, request) = fresh_channel().await?;
    let channel = Channel::new([Ok(page(vec![truncated(7, "The begin", IN_WINDOW)], None))])
        .with_whole_text(Err(ProviderError::FloodWait(Duration::from_mins(1))));
    let engine = engine(&database, &channel);

    for _ in 0..2 {
        assert_eq!(
            engine.execute(&request).await,
            Err(AcquisitionError::Deferred)
        );
    }

    assert_eq!(
        channel.whole_text_calls(),
        [7],
        "no call before the wait ends"
    );
    database.close().await;
    Ok(())
}

fn whole(text: &str) -> PostText {
    PostText {
        text: text.to_owned(),
        truncated: false,
    }
}

fn post(message_id: i64, body: &str, published_at: &str) -> ProviderPost {
    ProviderPost {
        message_id,
        body: body.to_owned(),
        published_at: published_at.to_owned(),
        deleted: false,
        truncated: false,
    }
}

fn truncated(message_id: i64, body: &str, published_at: &str) -> ProviderPost {
    ProviderPost {
        truncated: true,
        ..post(message_id, body, published_at)
    }
}

fn page(posts: Vec<ProviderPost>, next: Option<i64>) -> ProviderPage {
    ProviderPage {
        posts,
        next_before_message_id: next,
    }
}

fn engine<'a>(database: &Database, channel: &'a Channel) -> AcquisitionEngine<&'a Channel> {
    AcquisitionEngine::new(
        channel,
        RevisionRepository::new(database.pool().clone()),
        Duration::from_secs(1),
    )
}

async fn fresh_channel()
-> Result<(Database, AcquisitionRequest<'static>), Box<dyn std::error::Error>> {
    let url = std::env::var("CHANNEL_DIGEST_TEST_DATABASE_URL")?;
    let database = Database::connect(&url, 3, Duration::from_secs(2)).await?;
    database.apply_schema().await?;
    let channel_id = Uuid::now_v7();
    sqlx::query("insert into channel_digests.channels (channel_id, username) values ($1, $2)")
        .bind(channel_id)
        .bind(format!("long_{}", channel_id.simple()))
        .execute(database.pool())
        .await?;
    let request = AcquisitionRequest {
        run_id: Uuid::now_v7(),
        channel_id,
        username: "example_channel",
        window_start: "2026-08-20T00:00:00Z",
        window_end: "2026-08-22T00:00:00Z",
        max_pages: 5,
        page_size: 100,
    };
    Ok((database, request))
}

async fn stored(
    database: &Database,
    request: &AcquisitionRequest<'_>,
) -> Result<Vec<(i64, String, bool)>, sqlx::Error> {
    sqlx::query_as(
        "select provider_message_id, body, truncated from channel_digests.post_revisions
         where channel_id = $1 order by provider_message_id, revision_id",
    )
    .bind(request.channel_id)
    .fetch_all(database.pool())
    .await
}
