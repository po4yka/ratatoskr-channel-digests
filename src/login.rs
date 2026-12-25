//! The operator command that signs in to Telegram and writes the two session files.

use std::future::Future;
use std::time::Duration;

use zeroize::Zeroizing;

use crate::config::ProviderConfig;
use crate::runtime::StopSignal;
use crate::session::{self, SessionError};
use crate::telegram_sign_in::MtProtoSignIn;
use crate::terminal::Terminal;

/// How often a phone number, a code or a password may be entered in one run.
const ATTEMPTS: usize = 3;

/// Why the command ended without a new session. No text holds an entered value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LoginError {
    /// Standard input is not a terminal.
    #[error("login needs a terminal; run it with `systemd-run --pty`, as docs/OPERATIONS.md says")]
    NoTerminal,
    /// The person interrupted the command or closed the terminal.
    #[error("cancelled; the session files are unchanged")]
    Cancelled,
    /// The files cannot be written, or the user does not own their folder.
    #[error(
        "the session files cannot be written; run login as the user that owns their folder, as docs/OPERATIONS.md says"
    )]
    Storage,
    /// The application identity is not valid.
    #[error("Telegram refused RATATOSKR__PROVIDER__API_ID or RATATOSKR__PROVIDER__API_HASH")]
    ApplicationRefused,
    /// The phone number is not valid or cannot sign in.
    #[error("the phone number was refused")]
    PhoneRefused,
    /// No attempt had a valid code.
    #[error("the code was refused or is too old; run login again for a new one")]
    CodeRefused,
    /// No attempt had the right two-step password.
    #[error("the two-step password was refused")]
    PasswordRefused,
    /// The phone number has no Telegram account.
    #[error("this phone number has no Telegram account; create one in a Telegram app")]
    NoAccount,
    /// Telegram refuses further attempts for a time.
    #[error("Telegram asks to wait {} seconds before the next attempt", .0.as_secs())]
    FloodWait(Duration),
    /// Telegram refuses further attempts and names no time.
    #[error("Telegram refuses further attempts for now; try again tomorrow")]
    TooManyAttempts,
    /// Telegram refused for another reason.
    #[error("Telegram refused the sign-in with the code {0}")]
    Refused(i32),
    /// Telegram asked for a step that this command does not have.
    #[error("Telegram asked for a step that login does not support")]
    Unsupported,
    /// Telegram did not answer.
    #[error("Telegram did not answer; run login again")]
    Unavailable,
}

impl From<SessionError> for LoginError {
    fn from(_: SessionError) -> Self {
        Self::Storage
    }
}

/// What Telegram says to a login code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeAnswer {
    /// The account is signed in.
    SignedIn,
    /// The account also has a two-step password.
    PasswordNeeded,
    /// The code is wrong or too old.
    Wrong,
}

/// The part of Telegram that a sign-in needs.
pub trait TelegramSignIn {
    /// Asks Telegram to send a login code to the account.
    fn request_code(&mut self, phone: &str) -> impl Future<Output = Result<(), LoginError>> + Send;

    /// Signs in with the code.
    fn submit_code(
        &mut self,
        code: &str,
    ) -> impl Future<Output = Result<CodeAnswer, LoginError>> + Send;

    /// Finishes the sign-in of an account with a two-step password. A wrong password is
    /// [`LoginError::PasswordRefused`].
    fn submit_password(
        &mut self,
        password: &str,
    ) -> impl Future<Output = Result<(), LoginError>> + Send;

    /// The signed-in session, as the worker decodes it.
    fn session(&mut self) -> impl Future<Output = Result<Zeroizing<Vec<u8>>, LoginError>> + Send;

    /// Ends the new session at Telegram. A failure is not reported.
    fn sign_out(&mut self) -> impl Future<Output = ()> + Send;
}

/// The person who runs the command.
pub trait LoginPrompt {
    /// Asks one question. The terminal does not show the answer to a `secret` question.
    fn ask(
        &mut self,
        question: &str,
        secret: bool,
    ) -> impl Future<Output = Result<Zeroizing<String>, LoginError>> + Send;

    /// Shows one line.
    fn say(&mut self, text: &str);
}

/// Signs in and replaces both session files. The old files stay until the new sign-in worked.
///
/// # Errors
///
/// Returns why there is no new session. The old files are unchanged then.
pub async fn login(
    config: &ProviderConfig,
    telegram: &mut impl TelegramSignIn,
    prompt: &mut impl LoginPrompt,
) -> Result<(), LoginError> {
    // Checked first, so that a wrong folder does not cost a login code.
    session::check_writable(config)?;
    let phone = ask_phone(prompt).await?;
    telegram.request_code(&phone).await?;
    prompt.say("Telegram sent a code to your Telegram app or by SMS.");
    if ask_code(telegram, prompt).await? == CodeAnswer::PasswordNeeded {
        ask_password(telegram, prompt).await?;
    }
    let stored = match telegram.session().await {
        Ok(session) => session::store(config, &session).map_err(LoginError::from),
        Err(error) => Err(error),
    };
    if stored.is_err() {
        // Otherwise a session that nobody holds stays in the account.
        telegram.sign_out().await;
    }
    stored
}

/// Runs [`login`] on the terminal of the process until it ends or a signal interrupts it.
///
/// No log subscriber may be installed, because the Telegram library has events of its own.
///
/// # Errors
///
/// Returns why there is no new session. The old files are unchanged then.
pub async fn run_login(config: &ProviderConfig) -> Result<(), LoginError> {
    let mut stop = StopSignal::install().map_err(|_| LoginError::Unavailable)?;
    let mut terminal = Terminal::open()?;
    let mut telegram = MtProtoSignIn::new(config);
    let result = tokio::select! {
        result = login(config, &mut telegram, &mut terminal) => result,
        () = stop.received() => Err(LoginError::Cancelled),
    };
    match result {
        Ok(()) => terminal.say(
            "Signed in. The account lists a new device. Start or restart the worker to use it.",
        ),
        // Ends the line of the open question.
        Err(LoginError::Cancelled) => terminal.say(""),
        Err(_) => {}
    }
    result
}

async fn ask_phone(prompt: &mut impl LoginPrompt) -> Result<String, LoginError> {
    for _ in 0..ATTEMPTS {
        let answer = prompt
            .ask("Phone number with the country code: ", false)
            .await?;
        let digits: String = answer.chars().filter(char::is_ascii_digit).collect();
        if (7..=15).contains(&digits.len()) {
            return Ok(digits);
        }
        prompt.say("This is not a phone number.");
    }
    Err(LoginError::PhoneRefused)
}

async fn ask_code(
    telegram: &mut impl TelegramSignIn,
    prompt: &mut impl LoginPrompt,
) -> Result<CodeAnswer, LoginError> {
    for _ in 0..ATTEMPTS {
        let code = prompt.ask("Code (not shown): ", true).await?;
        match telegram.submit_code(code.trim()).await? {
            CodeAnswer::Wrong => prompt.say("The code is wrong or too old."),
            answer => return Ok(answer),
        }
    }
    Err(LoginError::CodeRefused)
}

async fn ask_password(
    telegram: &mut impl TelegramSignIn,
    prompt: &mut impl LoginPrompt,
) -> Result<(), LoginError> {
    for _ in 0..ATTEMPTS {
        let password = prompt.ask("Two-step password (not shown): ", true).await?;
        match telegram.submit_password(&password).await {
            Err(LoginError::PasswordRefused) => prompt.say("The password is wrong."),
            answer => return answer,
        }
    }
    Err(LoginError::PasswordRefused)
}
