//! The canonical manifest stays within the size that Knowledge reads.

use ratatoskr_channel_digest_contracts::{ChannelDigestManifest, sha256_hex};
use ratatoskr_channel_digests::{CanonicalManifest, ManifestBuilder, ManifestSource};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// The most bytes of a manifest that Knowledge reads.
const KNOWLEDGE_LIMIT: usize = 1_048_576;
const POST_LIMIT: usize = 16_384;

#[test]
fn a_manifest_over_the_limit_cuts_only_the_longest_posts_to_one_length() -> TestResult {
    let mut bodies = vec!["a".repeat(POST_LIMIT); 60];
    bodies.extend(vec!["b".repeat(12_000); 35]);
    bodies.extend(vec!["c".repeat(500); 5]);
    let sources = sources(&bodies);

    let manifest = build(&sources)?;

    assert!(manifest.text.len() <= KNOWLEDGE_LIMIT);
    assert!(
        manifest.text.len() > KNOWLEDGE_LIMIT - 1_000,
        "no more is cut than needed: {} bytes",
        manifest.text.len()
    );
    let decoded = ChannelDigestManifest::from_canonical_bytes(manifest.text.as_bytes())?;
    assert_eq!(decoded.sources.len(), 100, "no post leaves the manifest");
    let common = decoded.sources[0].content.len();
    for (source, body) in decoded.sources.iter().zip(&bodies) {
        let expected = body.len().min(common);
        assert_eq!(source.content.len(), expected);
        assert_eq!(source.content_truncated, body.len() > common);
        assert_eq!(
            source.content_digest.hex.as_str(),
            sha256_hex(source.content.as_bytes())
        );
    }
    assert_eq!(manifest.truncated_count, 95);

    let reversed: Vec<ManifestSource> = sources.into_iter().rev().collect();
    assert_eq!(build(&reversed)?.text, manifest.text);
    Ok(())
}

#[test]
fn the_limit_counts_the_bytes_of_the_json_and_not_of_the_posts() -> TestResult {
    // A control character is six bytes in JSON, so these posts have 819 200 bytes and need 4.9 MB.
    let bodies = vec!["\u{1}".repeat(POST_LIMIT / 2); 100];

    let manifest = build(&sources(&bodies))?;

    assert!(manifest.text.len() <= KNOWLEDGE_LIMIT);
    assert_eq!(
        (manifest.source_count, manifest.truncated_count),
        (100, 100)
    );
    Ok(())
}

#[test]
fn a_manifest_under_the_limit_keeps_each_post_and_each_mark() -> TestResult {
    let mut sources = sources(&["x".repeat(POST_LIMIT), "the beginning".to_owned()]);
    sources[1].truncated = true;

    let manifest = build(&sources)?;

    let decoded = ChannelDigestManifest::from_canonical_bytes(manifest.text.as_bytes())?;
    let marks: Vec<(usize, bool)> = decoded
        .sources
        .iter()
        .map(|source| (source.content.len(), source.content_truncated))
        .collect();
    assert_eq!(marks, [(POST_LIMIT, false), (13, true)]);
    assert_eq!(manifest.truncated_count, 1);
    Ok(())
}

fn build(sources: &[ManifestSource]) -> Result<CanonicalManifest, Box<dyn std::error::Error>> {
    Ok(ManifestBuilder::build(
        Uuid::from_u128(1),
        Uuid::from_u128(2),
        Uuid::from_u128(3),
        "2026-08-20T10:00:00Z",
        "2026-08-21T10:00:00Z",
        sources,
    )?)
}

fn sources(bodies: &[String]) -> Vec<ManifestSource> {
    (1_i64..)
        .zip(bodies)
        .map(|(message_id, body)| ManifestSource {
            revision_id: Uuid::now_v7(),
            channel_id: Uuid::from_u128(4),
            channel_username: "alpha".to_owned(),
            channel_display_name: None,
            message_id,
            content_sha256: sha256_hex(body.as_bytes()),
            published_at: "2026-08-20T12:00:00Z".to_owned(),
            canonical_link: format!("https://t.me/alpha/{message_id}"),
            body: body.clone(),
            truncated: false,
            revision_index: 1,
        })
        .collect()
}
