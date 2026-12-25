//! The grammers-backed [`TelegramSignIn`].

use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use grammers_client::client::{LoginToken, PasswordToken};
use grammers_client::sender::SenderPool;
use grammers_client::{Client, SignInError, tl};
use grammers_mtsender::{AutoSleep, ConnectionParams, InvocationError};
use grammers_session::storages::MemorySession;
use grammers_session::types::PeerId;
use grammers_session::{Session as _, SessionData};
use zeroize::Zeroizing;

use crate::config::ProviderConfig;
use crate::login::{CodeAnswer, LoginError, TelegramSignIn};
use crate::provider::encode_session;

/// The time limit of one step. A step can connect to a second data centre.
const STEP_TIMEOUT: Duration = Duration::from_secs(30);

/// A new, not yet authorized connection to Telegram. It connects at the first request.
pub(crate) struct MtProtoSignIn {
    client: Client,
    session: Arc<MemorySession>,
    runner: tokio::task::JoinHandle<()>,
    api_hash: String,
    code: Option<Arc<LoginToken>>,
    password: Option<PasswordToken>,
    user: Option<PeerId>,
}

impl fmt::Debug for MtProtoSignIn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MtProtoSignIn([redacted])")
    }
}

impl MtProtoSignIn {
    /// Prepares a sign-in with the application identity of the worker. Needs a Tokio runtime.
    #[must_use]
    pub(crate) fn new(config: &ProviderConfig) -> Self {
        let session = Arc::new(MemorySession::from(SessionData::default()));
        let parameters = ConnectionParams {
            // The person at the terminal hears about a flood wait at once. A connection that broke
            // while they looked for the code is opened again.
            retry_policy: Box::new(AutoSleep {
                tries: NonZeroU32::MIN,
                threshold: Duration::ZERO,
                io_errors_as_flood_of: Some(Duration::from_secs(1)),
            }),
            ..ConnectionParams::default()
        };
        let pool = SenderPool::with_configuration(Arc::clone(&session), config.api_id, parameters);
        Self {
            client: Client::new(pool.handle),
            session,
            runner: tokio::spawn(pool.runner.run()),
            api_hash: config.api_hash().to_owned(),
            code: None,
            password: None,
            user: None,
        }
    }
}

impl Drop for MtProtoSignIn {
    fn drop(&mut self) {
        self.runner.abort();
    }
}

impl TelegramSignIn for MtProtoSignIn {
    async fn request_code(&mut self, phone: &str) -> Result<(), LoginError> {
        let (client, phone) = (self.client.clone(), phone.to_owned());
        let api_hash = self.api_hash.clone();
        let token = step(async move { client.request_login_code(&phone, &api_hash).await })
            .await?
            .map_err(|error| classify(&error))?;
        self.code = Some(Arc::new(token));
        Ok(())
    }

    async fn submit_code(&mut self, code: &str) -> Result<CodeAnswer, LoginError> {
        let token = Arc::clone(self.code.as_ref().ok_or(LoginError::Unsupported)?);
        let (client, code) = (self.client.clone(), Zeroizing::new(code.to_owned()));
        match step(async move { client.sign_in(&token, &code).await }).await? {
            Ok(user) => {
                self.user = Some(user.id());
                Ok(CodeAnswer::SignedIn)
            }
            Err(SignInError::PasswordRequired(token)) => {
                self.password = Some(token);
                Ok(CodeAnswer::PasswordNeeded)
            }
            Err(SignInError::InvalidCode) => Ok(CodeAnswer::Wrong),
            Err(error) => Err(classify_sign_in(&error)),
        }
    }

    async fn submit_password(&mut self, password: &str) -> Result<(), LoginError> {
        let token = if let Some(token) = self.password.take() {
            token
        } else {
            // Telegram accepts the parameters of one attempt only once.
            let client = self.client.clone();
            let current =
                step(async move { client.invoke(&tl::functions::account::GetPassword {}).await })
                    .await?
                    .map_err(|error| classify(&error))?;
            PasswordToken::new(current.into())
        };
        let (client, password) = (self.client.clone(), Zeroizing::new(password.to_owned()));
        let user = step(async move { client.check_password(token, password.as_bytes()).await })
            .await?
            .map_err(|error| classify_sign_in(&error))?;
        self.user = Some(user.id());
        Ok(())
    }

    async fn session(&mut self) -> Result<Zeroizing<Vec<u8>>, LoginError> {
        let user = self.user.ok_or(LoginError::Unsupported)?;
        export(&self.session, user).await
    }

    async fn sign_out(&mut self) {
        let client = self.client.clone();
        let _ignored = step(async move { client.sign_out().await }).await;
    }
}

/// Copies what the worker needs out of the memory session of a signed-in client.
async fn export(session: &MemorySession, user: PeerId) -> Result<Zeroizing<Vec<u8>>, LoginError> {
    let lost = |_| LoginError::Unsupported;
    let mut data = SessionData {
        home_dc: session.home_dc_id().map_err(lost)?,
        updates_state: session.updates_state().await.map_err(lost)?,
        ..SessionData::default()
    };
    for (id, option) in &mut data.dc_options {
        if let Some(current) = session.dc_option(*id).map_err(lost)? {
            *option = current;
        }
    }
    if let Some(peer) = session.peer(user).await.map_err(lost)? {
        data.peer_infos.insert(user, peer);
    }
    let authorized = data
        .dc_options
        .get(&data.home_dc)
        .is_some_and(|option| option.auth_key.is_some());
    if !authorized {
        return Err(LoginError::Unsupported);
    }
    encode_session(data).ok_or(LoginError::Unsupported)
}

/// Runs one call with a time limit in a task of its own, because grammers panics on an answer that
/// it does not implement.
async fn step<T: Send + 'static>(
    call: impl Future<Output = T> + Send + 'static,
) -> Result<T, LoginError> {
    let mut task = tokio::spawn(call);
    if let Ok(answer) = tokio::time::timeout(STEP_TIMEOUT, &mut task).await {
        answer.map_err(|_| LoginError::Unsupported)
    } else {
        task.abort();
        Err(LoginError::Unavailable)
    }
}

fn classify_sign_in(error: &SignInError) -> LoginError {
    match error {
        SignInError::SignUpRequired => LoginError::NoAccount,
        SignInError::PasswordRequired(_) => LoginError::Unsupported,
        SignInError::InvalidCode => LoginError::CodeRefused,
        SignInError::InvalidPassword(_) => LoginError::PasswordRefused,
        SignInError::Other(error) => classify(error),
    }
}

fn classify(error: &InvocationError) -> LoginError {
    let InvocationError::Rpc(rpc) = error else {
        return LoginError::Unavailable;
    };
    match (rpc.code, rpc.value, rpc.name.as_str()) {
        (420, Some(seconds), _) => LoginError::FloodWait(Duration::from_secs(u64::from(seconds))),
        (_, _, name) if name.starts_with("API_ID_") => LoginError::ApplicationRefused,
        (_, _, name) if name.ends_with("_FLOOD") => LoginError::TooManyAttempts,
        (_, _, name) if name.starts_with("PHONE_NUMBER_") => LoginError::PhoneRefused,
        (code, _, _) => LoginError::Refused(code),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::decode_session;
    use grammers_mtsender::RpcError;
    use grammers_session::types::{PeerInfo, UpdateState, UpdatesState};

    fn refused(code: i32, name: &str, value: Option<u32>) -> LoginError {
        classify(&InvocationError::Rpc(RpcError {
            code,
            name: name.to_owned(),
            value,
            caused_by: None,
        }))
    }

    #[test]
    fn a_refusal_of_telegram_becomes_a_safe_reason() {
        assert_eq!(
            refused(420, "FLOOD_WAIT", Some(90)),
            LoginError::FloodWait(Duration::from_secs(90))
        );
        assert_eq!(
            refused(400, "API_ID_INVALID", None),
            LoginError::ApplicationRefused
        );
        assert_eq!(
            refused(400, "PHONE_NUMBER_BANNED", None),
            LoginError::PhoneRefused
        );
        assert_eq!(
            refused(400, "PHONE_NUMBER_FLOOD", None),
            LoginError::TooManyAttempts
        );
        assert_eq!(
            refused(406, "PHONE_PASSWORD_FLOOD", None),
            LoginError::TooManyAttempts
        );
        assert_eq!(refused(500, "INTERNAL", None), LoginError::Refused(500));
        assert_eq!(
            classify(&InvocationError::Dropped("synthetic")),
            LoginError::Unavailable
        );
    }

    #[tokio::test]
    async fn the_worker_decodes_the_exported_session() -> Result<(), Box<dyn std::error::Error>> {
        let session = MemorySession::from(SessionData::default());
        let user = PeerInfo::User {
            id: 1,
            auth: None,
            bot: Some(false),
            is_self: Some(true),
        };
        assert_eq!(
            export(&session, user.id()).await.err(),
            Some(LoginError::Unsupported),
            "a session without a key of its data centre is no session"
        );
        let mut home = session.dc_option(4)?.ok_or("a known data centre")?;
        home.auth_key = Some([7; 256]);
        session.set_dc_option(&home).await?;
        session.set_home_dc_id(4).await?;
        session.cache_peer(user.clone()).await?;
        let state = UpdatesState {
            pts: 5,
            ..UpdatesState::default()
        };
        session
            .set_update_state(UpdateState::All(state.clone()))
            .await?;

        let decoded = decode_session(&export(&session, user.id()).await?)
            .ok_or("the worker refuses the exported session")?;

        assert_eq!(decoded.home_dc, 4);
        assert_eq!(decoded.dc_options.len(), 5);
        assert_eq!(decoded.dc_options.get(&4), Some(&home));
        assert_eq!(decoded.peer_infos.get(&user.id()), Some(&user));
        assert_eq!(decoded.updates_state, state);
        Ok(())
    }

    #[tokio::test]
    async fn an_unimplemented_answer_does_not_end_the_process() {
        let answer = step(async {
            // grammers panics on an answer that it does not implement.
            assert_eq!(std::hint::black_box(1), 2, "synthetic");
        })
        .await;
        assert_eq!(answer, Err(LoginError::Unsupported));
    }
}
