//! The operator command that creates the session files, with a double in place of Telegram.

#![expect(clippy::unused_async_trait_impl, reason = "the doubles answer at once")]

use std::collections::VecDeque;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::time::Duration;

use ratatoskr_channel_digests::{
    CodeAnswer, Config, LoginError, LoginPrompt, Role, SessionMaterial, TelegramSignIn, login,
};
use zeroize::Zeroizing;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PASSWORD: &str = "unique-password-marker";

/// Telegram, as far as a sign-in needs it.
#[derive(Default)]
struct FakeTelegram {
    request: Option<LoginError>,
    codes: VecDeque<Result<CodeAnswer, LoginError>>,
    passwords: VecDeque<Result<(), LoginError>>,
    calls: Vec<String>,
}

impl TelegramSignIn for FakeTelegram {
    async fn request_code(&mut self, phone: &str) -> Result<(), LoginError> {
        self.calls.push(format!("request {phone}"));
        self.request.take().map_or(Ok(()), Err)
    }

    async fn submit_code(&mut self, code: &str) -> Result<CodeAnswer, LoginError> {
        self.calls.push(format!("code {code}"));
        self.codes
            .pop_front()
            .unwrap_or(Err(LoginError::Unavailable))
    }

    async fn submit_password(&mut self, password: &str) -> Result<(), LoginError> {
        self.calls.push(format!("password {password}"));
        self.passwords
            .pop_front()
            .unwrap_or(Err(LoginError::Unavailable))
    }

    async fn session(&mut self) -> Result<Zeroizing<Vec<u8>>, LoginError> {
        self.calls.push("session".to_owned());
        Ok(Zeroizing::new(b"synthetic-session".to_vec()))
    }

    async fn sign_out(&mut self) {
        self.calls.push("sign out".to_owned());
    }
}

/// The person at the terminal. Without an answer left, the person closed it.
#[derive(Default)]
struct Person {
    answers: VecDeque<&'static str>,
    secret_questions: Vec<bool>,
    shown: String,
    before_answer: Option<Box<dyn FnMut(usize) + Send>>,
}

impl LoginPrompt for Person {
    async fn ask(&mut self, question: &str, secret: bool) -> Result<Zeroizing<String>, LoginError> {
        self.shown.push_str(question);
        if let Some(hook) = &mut self.before_answer {
            hook(self.secret_questions.len());
        }
        self.secret_questions.push(secret);
        self.answers
            .pop_front()
            .map(|answer| Zeroizing::new(answer.to_owned()))
            .ok_or(LoginError::Cancelled)
    }

    fn say(&mut self, text: &str) {
        self.shown.push_str(text);
    }
}

struct Fixture {
    root: PathBuf,
    config: Config,
}

impl Fixture {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let root =
            std::env::temp_dir().join(format!("channel-digest-login-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let session = root.join("session.enc").display().to_string();
        let key = root.join("session.key").display().to_string();
        let config = config(&session, &key)?;
        Ok(Self { root, config })
    }

    async fn login(&self, telegram: &mut FakeTelegram, person: &mut Person) -> LoginResult {
        let provider = self.config.provider.as_ref().ok_or(LoginError::Storage)?;
        login(provider, telegram, person).await
    }

    fn loads(&self) -> bool {
        self.config
            .provider
            .as_ref()
            .is_some_and(|provider| SessionMaterial::load(provider).is_ok())
    }

    fn files(&self) -> Result<Vec<(String, Vec<u8>)>, std::io::Error> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&self.root)? {
            let entry = entry?;
            files.push((
                entry.file_name().display().to_string(),
                std::fs::read(entry.path()).unwrap_or_default(),
            ));
        }
        files.sort();
        Ok(files)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ignored = std::fs::remove_dir_all(&self.root);
    }
}

type LoginResult = Result<(), LoginError>;

fn config(session: &str, key: &str) -> Result<Config, ratatoskr_channel_digests::ConfigError> {
    Config::from_environment(
        Role::Worker,
        [
            ("RATATOSKR__DATABASE__URL", "postgres://a:b@127.0.0.1/x"),
            ("RATATOSKR__AUTH__SERVICE_SECRET", "synthetic"),
            ("RATATOSKR__BUS__ENDPOINT", "nats://127.0.0.1:1"),
            ("RATATOSKR__PROVIDER__API_ID", "12345"),
            ("RATATOSKR__PROVIDER__API_HASH", "synthetic"),
            ("RATATOSKR__PROVIDER__SESSION_FILE", session),
            ("RATATOSKR__PROVIDER__SESSION_KEY_FILE", key),
        ],
    )
}

fn telegram(codes: impl IntoIterator<Item = Result<CodeAnswer, LoginError>>) -> FakeTelegram {
    FakeTelegram {
        codes: codes.into_iter().collect(),
        ..FakeTelegram::default()
    }
}

fn person(answers: impl IntoIterator<Item = &'static str>) -> Person {
    Person {
        answers: answers.into_iter().collect(),
        ..Person::default()
    }
}

#[tokio::test]
async fn the_right_code_writes_two_private_files_that_the_worker_loads() -> TestResult {
    let fixture = Fixture::new()?;
    let mut telegram = telegram([Ok(CodeAnswer::SignedIn)]);
    let mut person = person(["+1 (415) 555-0132", " 12345 "]);

    fixture.login(&mut telegram, &mut person).await?;

    assert_eq!(
        telegram.calls,
        ["request 14155550132", "code 12345", "session"]
    );
    assert_eq!(person.secret_questions, [false, true]);
    assert!(fixture.loads());
    let files = fixture.files()?;
    let names: Vec<_> = files.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["session.enc", "session.key"]);
    for name in names {
        let mode = std::fs::metadata(fixture.root.join(name))?
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
    assert!(
        !files
            .iter()
            .any(|(_, bytes)| bytes.windows(9).any(|window| window == b"synthetic")),
        "the session is encrypted"
    );
    Ok(())
}

#[tokio::test]
async fn each_sign_in_takes_a_new_key() -> TestResult {
    let fixture = Fixture::new()?;
    for _ in 0..2 {
        let before = fixture.files()?;
        fixture
            .login(
                &mut telegram([Ok(CodeAnswer::SignedIn)]),
                &mut person(["14155550132", "12345"]),
            )
            .await?;
        let after = fixture.files()?;
        assert!(after.iter().all(|file| !before.contains(file)));
        assert!(fixture.loads());
    }
    Ok(())
}

#[tokio::test]
async fn a_wrong_code_is_asked_again_three_times_at_most() -> TestResult {
    let fixture = Fixture::new()?;
    let mut second = telegram([Ok(CodeAnswer::Wrong), Ok(CodeAnswer::SignedIn)]);
    fixture
        .login(&mut second, &mut person(["14155550132", "11111", "22222"]))
        .await?;

    let old = fixture.files()?;
    let mut never = telegram((0..4).map(|_| Ok(CodeAnswer::Wrong)));
    let refused = fixture
        .login(
            &mut never,
            &mut person(["14155550132", "1", "2", "3", "4", "5"]),
        )
        .await;
    assert_eq!(refused, Err(LoginError::CodeRefused));
    assert_eq!(never.calls.len(), 4, "{:?}", never.calls);
    assert_eq!(fixture.files()?, old);
    Ok(())
}

#[tokio::test]
async fn an_account_with_a_two_step_password_is_asked_for_it() -> TestResult {
    let fixture = Fixture::new()?;
    let mut telegram = telegram([Ok(CodeAnswer::PasswordNeeded)]);
    telegram.passwords = [Err(LoginError::PasswordRefused), Ok(())].into();
    let mut person = person(["14155550132", "12345", "wrong", PASSWORD]);

    fixture.login(&mut telegram, &mut person).await?;

    assert_eq!(person.secret_questions, [false, true, true, true]);
    assert!(!person.shown.contains(PASSWORD));
    assert!(!person.shown.contains("12345"));
    assert!(fixture.loads());
    Ok(())
}

#[tokio::test]
async fn a_wrong_password_ends_the_command_after_three_attempts() -> TestResult {
    let fixture = Fixture::new()?;
    let mut telegram = telegram([Ok(CodeAnswer::PasswordNeeded)]);
    telegram.passwords = (0..4).map(|_| Err(LoginError::PasswordRefused)).collect();
    let mut person = person(["14155550132", "12345", "a", "b", "c", "d"]);

    let refused = fixture.login(&mut telegram, &mut person).await;

    assert_eq!(refused, Err(LoginError::PasswordRefused));
    assert_eq!(person.answers.len(), 1);
    assert_eq!(fixture.files()?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn a_flood_wait_says_how_long_and_is_not_repeated() -> TestResult {
    let fixture = Fixture::new()?;
    let mut telegram = FakeTelegram {
        request: Some(LoginError::FloodWait(Duration::from_secs(4_000))),
        ..FakeTelegram::default()
    };
    let refused = fixture
        .login(&mut telegram, &mut person(["14155550132", "12345"]))
        .await
        .err()
        .ok_or("a flood wait ends the command")?;
    assert!(refused.to_string().contains("4000 seconds"), "{refused}");
    assert_eq!(telegram.calls, ["request 14155550132"]);
    assert_eq!(fixture.files()?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn an_interrupted_sign_in_leaves_the_old_files() -> TestResult {
    let fixture = Fixture::new()?;
    fixture
        .login(
            &mut telegram([Ok(CodeAnswer::SignedIn)]),
            &mut person(["14155550132", "12345"]),
        )
        .await?;
    let old = fixture.files()?;

    let mut at_the_password = telegram([Ok(CodeAnswer::PasswordNeeded)]);
    let closed = fixture
        .login(&mut at_the_password, &mut person(["14155550132", "12345"]))
        .await;

    assert_eq!(closed, Err(LoginError::Cancelled));
    assert_eq!(fixture.files()?, old);
    assert!(fixture.loads());
    Ok(())
}

#[tokio::test]
async fn a_folder_that_cannot_take_the_files_is_refused_before_telegram() -> TestResult {
    let fixture = Fixture::new()?;
    let absent = fixture.root.join("absent");
    let same = fixture.root.join("same").display().to_string();
    for (session, key) in [
        (
            absent.join("a").display().to_string(),
            absent.join("b").display().to_string(),
        ),
        (same.clone(), same),
    ] {
        let config = config(&session, &key)?;
        let provider = config.provider.as_ref().ok_or("provider")?;
        let mut telegram = telegram([Ok(CodeAnswer::SignedIn)]);
        let mut person = person(["14155550132", "12345"]);
        let refused = login(provider, &mut telegram, &mut person).await;
        assert_eq!(refused, Err(LoginError::Storage));
        assert_eq!(telegram.calls.len(), 0);
        assert_eq!(person.answers.len(), 2, "nothing was asked");
    }
    assert_eq!(fixture.files()?.len(), 0);
    Ok(())
}

/// The key is renamed first. When the session cannot follow, the old key comes back, and the new
/// sign-in does not stay in the account.
#[tokio::test]
async fn a_failed_second_rename_restores_the_old_key_and_signs_out() -> TestResult {
    let fixture = Fixture::new()?;
    std::fs::write(fixture.root.join("session.key"), b"old key")?;
    let mut telegram = telegram([Ok(CodeAnswer::SignedIn)]);
    let mut person = person(["14155550132", "12345"]);
    let blocker = fixture.root.join("session.enc");
    // A folder with the name of the session file refuses the rename.
    person.before_answer = Some(Box::new(move |question| {
        if question == 1 {
            let _created = std::fs::create_dir(&blocker);
        }
    }));

    let refused = fixture.login(&mut telegram, &mut person).await;

    assert_eq!(refused, Err(LoginError::Storage));
    assert_eq!(telegram.calls.last().map(String::as_str), Some("sign out"));
    let files = fixture.files()?;
    assert_eq!(
        files,
        [
            ("session.enc".to_owned(), Vec::new()),
            ("session.key".to_owned(), b"old key".to_vec()),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn an_impossible_phone_number_is_not_sent() -> TestResult {
    let fixture = Fixture::new()?;
    let mut telegram = FakeTelegram::default();
    let refused = fixture
        .login(&mut telegram, &mut person(["not a phone", "12", "", "1"]))
        .await;
    assert_eq!(refused, Err(LoginError::PhoneRefused));
    assert_eq!(telegram.calls.len(), 0);
    Ok(())
}
