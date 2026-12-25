//! Narrow public-channel provider capability.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use grammers_client::peer::Peer;
use grammers_client::sender::SenderPool;
use grammers_client::tl;
use grammers_mtsender::InvocationError;
use grammers_session::SessionData;
use grammers_session::storages::MemorySession;
use grammers_session::types::{DcOption, PeerInfo, UpdatesState};
use zeroize::Zeroizing;

use crate::SessionMaterial;
use crate::rich_text::{self, PostText};

/// Canonical public username admitted before any provider call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicChannelUsername(String);

impl PublicChannelUsername {
    /// Parses a prospective public username.
    ///
    /// # Errors
    ///
    /// Returns [`ProviderError::InvalidChannel`] for invalid locators.
    pub fn parse(candidate: &str) -> Result<Self, ProviderError> {
        let bytes = candidate.as_bytes();
        if !(5..=32).contains(&bytes.len())
            || !bytes.first().is_some_and(u8::is_ascii_alphabetic)
            || bytes
                .iter()
                .any(|byte| !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_'))
        {
            Err(ProviderError::InvalidChannel)
        } else {
            Ok(Self(candidate.to_owned()))
        }
    }

    /// Returns the provider-facing canonical username.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Safe provider failure vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProviderError {
    /// Locator is not a canonical public username.
    #[error("invalid public channel")]
    InvalidChannel,
    /// Telegram answered that no public channel has this name.
    #[error("public channel does not exist")]
    ChannelNotFound,
    /// Account authorization is no longer usable.
    #[error("provider reauthorization required")]
    ReauthorizationRequired,
    /// A bounded provider request failed temporarily.
    #[error("provider temporarily unavailable")]
    Unavailable,
    /// Telegram requires waiting before the next provider request.
    #[error("provider flood wait")]
    FloodWait(Duration),
}

/// Provider surface that can resolve only validated public usernames.
pub trait PublicChannelProvider {
    /// Provider-independent resolved channel identity.
    type Channel: Send + Sync;

    /// Resolves one already-validated public username.
    fn resolve_public_channel(
        &self,
        username: &PublicChannelUsername,
    ) -> impl Future<Output = Result<Self::Channel, ProviderError>> + Send;

    /// Fetches one bounded page without exposing dialog or membership operations.
    fn fetch_public_posts(
        &self,
        channel: &Self::Channel,
        before_message_id: Option<i64>,
        limit: usize,
    ) -> impl Future<Output = Result<ProviderPage, ProviderError>> + Send;

    /// Asks for the whole text of a post that a page gave truncated. The answer can still miss some
    /// of it, and is absent when the provider has no more than the page.
    fn fetch_whole_text(
        &self,
        _channel: &Self::Channel,
        _message_id: i64,
    ) -> impl Future<Output = Result<Option<PostText>, ProviderError>> + Send {
        std::future::ready(Ok(None))
    }

    /// Whether Telegram refused the session in a call through this provider.
    fn session_refused(&self) -> bool {
        false
    }
}

impl<P> PublicChannelProvider for &P
where
    P: PublicChannelProvider + Sync,
{
    type Channel = P::Channel;

    async fn resolve_public_channel(
        &self,
        username: &PublicChannelUsername,
    ) -> Result<Self::Channel, ProviderError> {
        (*self).resolve_public_channel(username).await
    }

    async fn fetch_public_posts(
        &self,
        channel: &Self::Channel,
        before_message_id: Option<i64>,
        limit: usize,
    ) -> Result<ProviderPage, ProviderError> {
        (*self)
            .fetch_public_posts(channel, before_message_id, limit)
            .await
    }

    async fn fetch_whole_text(
        &self,
        channel: &Self::Channel,
        message_id: i64,
    ) -> Result<Option<PostText>, ProviderError> {
        (*self).fetch_whole_text(channel, message_id).await
    }

    fn session_refused(&self) -> bool {
        (*self).session_refused()
    }
}

/// One normalized provider post observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderPost {
    /// Channel-local provider message identity.
    pub message_id: i64,
    /// Normalized provider text.
    pub body: String,
    /// UTC publication instant.
    pub published_at: String,
    /// Whether this observation is an explicit deletion marker.
    pub deleted: bool,
    /// Whether text of the post is missing from `body`.
    pub truncated: bool,
}

/// One bounded provider page and its exclusive continuation cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderPage {
    /// Observations in provider order.
    pub posts: Vec<ProviderPost>,
    /// Next exclusive provider message cursor.
    pub next_before_message_id: Option<i64>,
}

/// Provider-independent public broadcast-channel identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPublicChannel {
    /// Stable Telegram channel identity.
    pub provider_channel_id: i64,
    /// Canonical username used for resolution.
    pub username: String,
    /// Current provider display title, bounded by Telegram.
    pub display_name: String,
    peer_ref: grammers_session::types::PeerRef,
}

/// Production `MTProto` adapter exposing only the narrow public-channel trait.
pub struct MtProtoPublicChannelProvider {
    client: grammers_client::Client,
    runner: tokio::task::JoinHandle<()>,
}

impl fmt::Debug for MtProtoPublicChannelProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MtProtoPublicChannelProvider")
            .field("client", &"[connected]")
            .field("runner", &"[joined]")
            .finish()
    }
}

impl MtProtoPublicChannelProvider {
    /// Builds an in-memory grammers session, starts its sender, and verifies authorization.
    ///
    /// # Errors
    ///
    /// Returns a safe reauthorization or unavailable class for invalid state or network failure.
    pub async fn connect(
        api_id: i32,
        session: &SessionMaterial,
        timeout: Duration,
    ) -> Result<Self, ProviderError> {
        let data =
            decode_session(session.as_bytes()).ok_or(ProviderError::ReauthorizationRequired)?;
        let pool = SenderPool::new(Arc::new(MemorySession::from(data)), api_id);
        let client = grammers_client::Client::new(pool.handle);
        let runner = tokio::spawn(pool.runner.run());
        let authorized = tokio::time::timeout(timeout, client.is_authorized())
            .await
            .map_err(|_| ProviderError::Unavailable)?
            .map_err(classify_invocation_error)?;
        if !authorized {
            runner.abort();
            return Err(ProviderError::ReauthorizationRequired);
        }
        Ok(Self { client, runner })
    }
}

impl Drop for MtProtoPublicChannelProvider {
    fn drop(&mut self) {
        self.runner.abort();
    }
}

impl PublicChannelProvider for MtProtoPublicChannelProvider {
    type Channel = ResolvedPublicChannel;

    async fn resolve_public_channel(
        &self,
        username: &PublicChannelUsername,
    ) -> Result<Self::Channel, ProviderError> {
        let peer = self
            .client
            .resolve_username(username.as_str())
            .await
            .map_err(classify_resolution_error)?
            .ok_or(ProviderError::ChannelNotFound)?;
        match peer {
            Peer::Channel(channel) => Ok(ResolvedPublicChannel {
                provider_channel_id: channel.id().bare_id().ok_or(ProviderError::Unavailable)?,
                username: username.as_str().to_owned(),
                display_name: channel.title().to_owned(),
                peer_ref: channel
                    .to_ref()
                    .await
                    .map_err(|_| ProviderError::Unavailable)?
                    .ok_or(ProviderError::Unavailable)?,
            }),
            Peer::User(_) | Peer::Group(_) | Peer::Community(_) => {
                Err(ProviderError::ChannelNotFound)
            }
        }
    }

    async fn fetch_public_posts(
        &self,
        channel: &Self::Channel,
        before_message_id: Option<i64>,
        limit: usize,
    ) -> Result<ProviderPage, ProviderError> {
        let offset = before_message_id
            .and_then(|value| i32::try_from(value).ok())
            .unwrap_or(0);
        let mut iterator = self
            .client
            .iter_messages(channel.peer_ref)
            .offset_id(offset)
            .limit(limit.min(100));
        let mut posts = Vec::new();
        while let Some(message) = iterator.next().await.map_err(classify_invocation_error)? {
            let PostText { text, truncated } = message_text(&message);
            posts.push(ProviderPost {
                message_id: i64::from(message.id()),
                body: text,
                published_at: publication_timestamp(message.date()),
                deleted: false,
                truncated,
            });
        }
        let next_before_message_id = (posts.len() == limit)
            .then(|| posts.last().map(|post| post.message_id))
            .flatten();
        Ok(ProviderPage {
            posts,
            next_before_message_id,
        })
    }

    async fn fetch_whole_text(
        &self,
        channel: &Self::Channel,
        message_id: i64,
    ) -> Result<Option<PostText>, ProviderError> {
        let id = i32::try_from(message_id).map_err(|_| ProviderError::InvalidChannel)?;
        let answer = self
            .client
            .invoke(&tl::functions::messages::GetRichMessage {
                peer: channel.peer_ref.into(),
                id,
            })
            .await
            .map_err(classify_invocation_error)?;
        Ok(whole_text(answer, id))
    }
}

/// The text of a message, which a rich message keeps in its blocks.
fn message_text(message: &grammers_client::message::Message) -> PostText {
    message.rich_message().map_or_else(
        || PostText {
            text: message.text().to_owned(),
            truncated: false,
        },
        rich_text::plain_text,
    )
}

/// The text of the rich message `id` in `answer`.
fn whole_text(answer: tl::enums::messages::Messages, id: i32) -> Option<PostText> {
    let messages = match answer {
        tl::enums::messages::Messages::Messages(answer) => answer.messages,
        tl::enums::messages::Messages::Slice(answer) => answer.messages,
        tl::enums::messages::Messages::ChannelMessages(answer) => answer.messages,
        tl::enums::messages::Messages::NotModified(_) => return None,
    };
    let rich = messages.into_iter().find_map(|message| match message {
        tl::enums::Message::Message(message) if message.id == id => message.rich_message,
        _ => None,
    })?;
    Some(rich_text::plain_text(&rich))
}

/// A refused name is an answer about the channel. `grammers` itself turns `USERNAME_NOT_OCCUPIED`
/// into an absent peer.
fn classify_resolution_error(error: InvocationError) -> ProviderError {
    if error.is("USERNAME_INVALID") {
        ProviderError::ChannelNotFound
    } else {
        classify_invocation_error(error)
    }
}

fn classify_invocation_error(error: InvocationError) -> ProviderError {
    match error {
        InvocationError::Rpc(rpc) if rpc.code == 420 => {
            rpc.value.map_or(ProviderError::Unavailable, |seconds| {
                ProviderError::FloodWait(Duration::from_secs(u64::from(seconds)))
            })
        }
        InvocationError::Rpc(rpc) if rpc.code == 401 => ProviderError::ReauthorizationRequired,
        // Telegram ends a session that two connections used at the same time.
        InvocationError::Rpc(rpc) if rpc.name == "AUTH_KEY_DUPLICATED" => {
            ProviderError::ReauthorizationRequired
        }
        _ => ProviderError::Unavailable,
    }
}

/// Reads the decrypted session file.
pub(crate) fn decode_session(bytes: &[u8]) -> Option<SessionData> {
    let persisted: PersistedSession = serde_json::from_slice(bytes).ok()?;
    (1..=5).contains(&persisted.home_dc).then(|| SessionData {
        home_dc: persisted.home_dc,
        dc_options: persisted
            .dc_options
            .into_iter()
            .map(|option| (option.id, option))
            .collect(),
        peer_infos: persisted
            .peer_infos
            .into_iter()
            .map(|peer| (peer.id(), peer))
            .collect(),
        updates_state: persisted.updates_state,
    })
}

/// Writes what [`decode_session`] reads.
pub(crate) fn encode_session(data: SessionData) -> Option<Zeroizing<Vec<u8>>> {
    serde_json::to_vec(&PersistedSession {
        home_dc: data.home_dc,
        dc_options: data.dc_options.into_values().collect(),
        peer_infos: data.peer_infos.into_values().collect(),
        updates_state: data.updates_state,
    })
    .ok()
    .map(Zeroizing::new)
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct PersistedSession {
    home_dc: i32,
    dc_options: Vec<DcOption>,
    peer_infos: Vec<PeerInfo>,
    #[serde(default)]
    updates_state: UpdatesState,
}

/// Formats a provider publication instant as RFC 3339 with an explicit `+00:00` offset.
fn publication_timestamp(timestamp: jiff02::Timestamp) -> String {
    timestamp
        .display_with_offset(jiff02::tz::Offset::UTC)
        .to_string()
}

#[cfg(test)]
mod timestamp_tests {
    #[test]
    fn publication_timestamp_keeps_explicit_utc_offset() {
        let timestamp = "2026-01-01T03:14:15Z".parse::<jiff02::Timestamp>().unwrap();
        assert_eq!(
            super::publication_timestamp(timestamp),
            "2026-01-01T03:14:15+00:00"
        );
    }
}

#[cfg(test)]
mod classification_tests {
    use grammers_mtsender::{InvocationError, RpcError};

    use super::{ProviderError, classify_invocation_error};

    fn rpc(code: i32, name: &str) -> ProviderError {
        classify_invocation_error(InvocationError::Rpc(RpcError {
            code,
            name: name.to_owned(),
            value: None,
            caused_by: None,
        }))
    }

    #[test]
    fn only_a_refused_session_requires_a_new_one() {
        for (code, name) in [
            (401, "AUTH_KEY_UNREGISTERED"),
            (401, "SESSION_REVOKED"),
            (406, "AUTH_KEY_DUPLICATED"),
        ] {
            assert_eq!(
                rpc(code, name),
                ProviderError::ReauthorizationRequired,
                "{name}"
            );
        }
        assert_eq!(rpc(406, "CHANNEL_PRIVATE"), ProviderError::Unavailable);
        assert_eq!(rpc(500, "INTERNAL"), ProviderError::Unavailable);
        assert_eq!(
            classify_invocation_error(InvocationError::Io(std::io::Error::other("network"))),
            ProviderError::Unavailable
        );
    }
}

#[cfg(test)]
mod tests {
    use grammers_mtsender::RpcError;

    use super::*;

    #[test]
    fn only_a_refused_name_says_that_the_channel_does_not_exist() {
        let resolved = |code: i32, name: &str, value| {
            classify_resolution_error(InvocationError::Rpc(RpcError {
                code,
                name: name.to_owned(),
                value,
                caused_by: None,
            }))
        };
        assert_eq!(
            resolved(400, "USERNAME_INVALID", None),
            ProviderError::ChannelNotFound
        );
        assert_eq!(
            resolved(400, "CHANNEL_PRIVATE", None),
            ProviderError::Unavailable
        );
        assert_eq!(resolved(500, "INTERNAL", None), ProviderError::Unavailable);
        assert_eq!(
            resolved(401, "AUTH_KEY_UNREGISTERED", None),
            ProviderError::ReauthorizationRequired
        );
        assert_eq!(
            resolved(420, "FLOOD_WAIT", Some(9)),
            ProviderError::FloodWait(Duration::from_secs(9))
        );
    }
}
