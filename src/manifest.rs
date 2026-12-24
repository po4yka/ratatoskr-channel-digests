//! Canonical immutable source-manifest construction over the contract artifact.

use std::collections::BTreeSet;

use ratatoskr_channel_digest_contracts::{
    ChannelDigestManifest, ChannelDigestManifestRef, ChannelDigestManifestSchema,
    ChannelDigestManifestSource, ChannelDigestRunId, DigestWindow, MAX_CHANNELS, MAX_CONTENT_BYTES,
    MAX_SOURCES, sha256_hex,
};
use ratatoskr_identifiers::{
    ContentDigest, DigestAlgorithm, DigestHex, TenantRef, UserId, WireTimestamp,
};
use uuid::Uuid;

use crate::beginning::beginning;

/// The most bytes of a canonical manifest. Knowledge reads no more.
const MAX_MANIFEST_BYTES: usize = 1_048_576;

/// The shortest beginning that a post is cut to, in bytes, so that one character always fits.
const MIN_CUT_BYTES: usize = 4;

/// One exact immutable source revision resolved for a recap manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestSource {
    /// Immutable revision identity.
    pub revision_id: Uuid,
    /// Owned channel identity.
    pub channel_id: Uuid,
    /// Canonical public channel username.
    pub channel_username: String,
    /// Provider display name of the channel, when known.
    pub channel_display_name: Option<String>,
    /// Provider message identity.
    pub message_id: i64,
    /// Digest of normalized body bytes.
    pub content_sha256: String,
    /// UTC publication instant.
    pub published_at: String,
    /// Redirect-free public link.
    pub canonical_link: String,
    /// Owned normalized content, available only through authenticated manifest access.
    pub body: String,
    /// Whether the post has text that is not in `body`.
    pub truncated: bool,
    /// One-based ordinal of this body among all observed revisions of the message.
    pub revision_index: u32,
}

/// Canonical text and exact linkage for one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalManifest {
    /// Identity the manifest carries as its own reference.
    pub manifest_id: Uuid,
    /// Owning user.
    pub owner_id: Uuid,
    /// Stable run identity.
    pub run_id: Uuid,
    /// Exact canonical manifest text, stored and served unchanged.
    pub text: String,
    /// Lowercase SHA-256 over [`Self::text`].
    pub sha256: String,
    /// Number of selected revisions.
    pub source_count: usize,
    /// Number of represented channels.
    pub channel_count: usize,
    /// Number of sources that carry only a part of their post.
    pub truncated_count: usize,
    /// Distinct `(channel_id, provider_message_id)` pairs the manifest holds, ascending, so that
    /// withdrawing a message can find the manifests that carry it.
    pub messages: Vec<(Uuid, i64)>,
}

/// Safe manifest construction failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ManifestError {
    /// Selection exceeds the fixed source, channel, or content bound.
    #[error("manifest selection exceeds its bound")]
    Limit,
    /// Window or source linkage is invalid.
    #[error("manifest source is invalid")]
    Invalid,
}

/// Pure canonical manifest builder.
#[derive(Debug, Default, Clone, Copy)]
pub struct ManifestBuilder;

impl ManifestBuilder {
    /// Builds the contract manifest from exact immutable revisions.
    ///
    /// When its canonical text is too long, the longest posts are cut to one common length and
    /// marked. No post leaves the manifest.
    ///
    /// # Errors
    ///
    /// Returns a finite bound or validation class. An empty selection is not a manifest.
    pub fn build(
        manifest_id: Uuid,
        owner_id: Uuid,
        run_id: Uuid,
        window_start: &str,
        window_end: &str,
        sources: &[ManifestSource],
    ) -> Result<CanonicalManifest, ManifestError> {
        if sources.len() > MAX_SOURCES {
            return Err(ManifestError::Limit);
        }
        let channel_count = sources
            .iter()
            .map(|source| source.channel_id)
            .collect::<BTreeSet<_>>()
            .len();
        if channel_count > MAX_CHANNELS {
            return Err(ManifestError::Limit);
        }
        let messages = sources
            .iter()
            .map(|source| (source.channel_id, source.message_id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let window = DigestWindow::new(instant(window_start)?, instant(window_end)?)
            .map_err(|_| ManifestError::Invalid)?;
        let mut selected = sources
            .iter()
            .map(contract_source)
            .collect::<Result<Vec<_>, _>>()?;
        selected.sort_by(|left, right| order_key(left).cmp(&order_key(right)));
        let mut manifest = ChannelDigestManifest {
            schema: ChannelDigestManifestSchema::V1,
            manifest_ref: ChannelDigestManifestRef::parse(&format!(
                "channel-digest-manifest:{manifest_id}"
            ))
            .map_err(|_| ManifestError::Invalid)?,
            owner: TenantRef::of_user(UserId(owner_id)),
            digest_run_id: ChannelDigestRunId::parse(&run_id.to_string())
                .map_err(|_| ManifestError::Invalid)?,
            window,
            sources: selected,
        };
        let mut text = canonical_text(&manifest)?;
        if text.len() > MAX_MANIFEST_BYTES {
            (manifest, text) = cut_to_fit(&manifest)?;
        }
        Ok(CanonicalManifest {
            manifest_id,
            owner_id,
            run_id,
            sha256: sha256_hex(text.as_bytes()),
            source_count: manifest.sources.len(),
            channel_count,
            truncated_count: manifest
                .sources
                .iter()
                .filter(|source| source.content_truncated)
                .count(),
            messages,
            text,
        })
    }
}

fn instant(raw: &str) -> Result<WireTimestamp, ManifestError> {
    WireTimestamp::parse(raw).map_err(|_| ManifestError::Invalid)
}

fn canonical_text(manifest: &ChannelDigestManifest) -> Result<String, ManifestError> {
    let bytes = manifest
        .to_canonical_bytes()
        .map_err(|_| ManifestError::Invalid)?;
    String::from_utf8(bytes).map_err(|_| ManifestError::Invalid)
}

/// Finds the longest common length of the longest posts with which the manifest fits.
///
/// The size is measured on the canonical text, because JSON needs up to six bytes for one.
fn cut_to_fit(
    manifest: &ChannelDigestManifest,
) -> Result<(ChannelDigestManifest, String), ManifestError> {
    let (mut shortest, mut longest) = (MIN_CUT_BYTES, MAX_CONTENT_BYTES);
    let mut fitting = None;
    while shortest <= longest {
        let length = usize::midpoint(shortest, longest);
        let mut shorter = manifest.clone();
        for source in &mut shorter.sources {
            let kept = beginning(&source.content, length);
            if kept.len() < source.content.len() {
                source.content = kept.to_owned();
                source.content_digest = content_digest(&source.content)?;
                source.content_truncated = true;
            }
        }
        let text = canonical_text(&shorter)?;
        if text.len() <= MAX_MANIFEST_BYTES {
            fitting = Some((shorter, text));
            shortest = length + 1;
        } else {
            longest = length - 1;
        }
    }
    fitting.ok_or(ManifestError::Limit)
}

fn content_digest(content: &str) -> Result<ContentDigest, ManifestError> {
    Ok(ContentDigest {
        algorithm: DigestAlgorithm::Sha256,
        hex: DigestHex::parse(&sha256_hex(content.as_bytes()))
            .map_err(|_| ManifestError::Invalid)?,
    })
}

fn contract_source(source: &ManifestSource) -> Result<ChannelDigestManifestSource, ManifestError> {
    if source.body.len() > MAX_CONTENT_BYTES {
        return Err(ManifestError::Limit);
    }
    let expected_link = format!(
        "https://t.me/{}/{}",
        source.channel_username, source.message_id
    );
    if source.canonical_link != expected_link
        || source.content_sha256 != sha256_hex(source.body.as_bytes())
    {
        return Err(ManifestError::Invalid);
    }
    let label: String = source
        .channel_display_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or(&source.channel_username)
        .chars()
        .take(80)
        .collect();
    Ok(ChannelDigestManifestSource {
        revision_ref: format!("channel-post-revision:{}", source.revision_id),
        channel_ref: format!("telegram-public-channel:{}", source.channel_id),
        channel_label: label,
        message_id: source.message_id.to_string(),
        published_at: instant(&source.published_at)?,
        content: source.body.clone(),
        content_digest: content_digest(&source.body)?,
        content_truncated: source.truncated,
        public_link: Some(source.canonical_link.clone()),
        revision: source.revision_index,
    })
}

fn order_key(source: &ChannelDigestManifestSource) -> (WireTimestamp, &str, u128, u32) {
    (
        source.published_at,
        source.channel_ref.as_str(),
        source.message_id.parse().unwrap_or(u128::MAX),
        source.revision,
    )
}
