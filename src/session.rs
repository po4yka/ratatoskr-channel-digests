//! Fail-closed encrypted provider-session boundary.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use chacha20poly1305::aead::{Aead as _, KeyInit as _, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use zeroize::Zeroizing;

use crate::config::ProviderConfig;

const NONCE_BYTES: usize = 24;
const KEY_BYTES: usize = 32;
const MAX_SESSION_BYTES: u64 = 1_048_576;
const SETTING: &str = "RATATOSKR__PROVIDER__SESSION_FILE";
const KEY_SETTING: &str = "RATATOSKR__PROVIDER__SESSION_KEY_FILE";
const AAD: &[u8] = b"ratatoskr-channel-digests-session-v1";

/// Decrypted session bytes whose debug representation and drop behavior reveal no material.
pub struct SessionMaterial(Zeroizing<Vec<u8>>);

impl fmt::Debug for SessionMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SessionMaterial([redacted])")
    }
}

impl SessionMaterial {
    /// Reads two private regular files and authenticates the bounded ciphertext.
    ///
    /// # Errors
    ///
    /// Returns the configuration key and a finite reason; neither paths nor bytes are formatted.
    pub fn load(config: &ProviderConfig) -> Result<Self, SessionError> {
        let key = read_private_file(KEY_SETTING, &config.session_key_file, KEY_BYTES as u64)?;
        if key.len() != KEY_BYTES {
            return Err(SessionError::WrongSize(KEY_SETTING));
        }
        let encrypted = read_private_file(SETTING, &config.session_file, MAX_SESSION_BYTES)?;
        if encrypted.len() <= NONCE_BYTES {
            return Err(SessionError::WrongSize(SETTING));
        }
        let (nonce, ciphertext) = encrypted.split_at(NONCE_BYTES);
        let cipher =
            XChaCha20Poly1305::new_from_slice(&key).map_err(|_| SessionError::NotAuthentic)?;
        let plaintext = cipher
            .decrypt(
                &XNonce::try_from(nonce).map_err(|_| SessionError::NotAuthentic)?,
                Payload {
                    msg: ciphertext,
                    aad: AAD,
                },
            )
            .map_err(|_| SessionError::NotAuthentic)?;
        if plaintext.is_empty() {
            return Err(SessionError::NotAuthentic);
        }
        Ok(Self(Zeroizing::new(plaintext)))
    }

    /// Borrows authenticated bytes only inside the provider adapter.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Safe session readiness failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SessionError {
    /// The file is absent.
    #[error("{0}: the file does not exist; the worker's login command creates it")]
    Missing(&'static str),
    /// The user of the process cannot read the file.
    #[error("{0}: this user cannot read the file")]
    Unreadable(&'static str),
    /// The file is something else, or another user can read it.
    #[error("{0}: the file must be a regular file with mode 0600")]
    NotPrivate(&'static str),
    /// The file is empty, too short or too long.
    #[error("{0}: the file has a wrong size")]
    WrongSize(&'static str),
    /// The ciphertext is damaged or belongs to another key.
    #[error(
        "{SETTING}: the file does not decrypt with the key of {KEY_SETTING}; run the worker's login command again"
    )]
    NotAuthentic,
    /// The files cannot be written.
    #[error("the session files cannot be written")]
    Storage,
}

fn read_private_file(
    setting: &'static str,
    path: &Path,
    maximum: u64,
) -> Result<Zeroizing<Vec<u8>>, SessionError> {
    let unreadable = |error: std::io::Error| match error.kind() {
        std::io::ErrorKind::NotFound => SessionError::Missing(setting),
        _ => SessionError::Unreadable(setting),
    };
    let metadata = std::fs::metadata(path).map_err(unreadable)?;
    if !metadata.is_file() || metadata.mode() & 0o077 != 0 || metadata.mode() & 0o400 == 0 {
        return Err(SessionError::NotPrivate(setting));
    }
    if metadata.len() == 0 || metadata.len() > maximum {
        return Err(SessionError::WrongSize(setting));
    }
    std::fs::read(path).map(Zeroizing::new).map_err(unreadable)
}

/// Refuses folders that cannot take the two session files. The user that runs the command must own
/// the folder, so that the worker can read what root would otherwise keep for itself.
pub(crate) fn check_writable(config: &ProviderConfig) -> Result<(), SessionError> {
    if config.session_file == config.session_key_file {
        return Err(SessionError::Storage);
    }
    for path in [&config.session_file, &config.session_key_file] {
        let probe = Staged::write(path, b"")?;
        let folder = std::fs::metadata(folder(path)?).map_err(|_| SessionError::Storage)?;
        let file = std::fs::metadata(&probe.path).map_err(|_| SessionError::Storage)?;
        if folder.uid() != file.uid() {
            return Err(SessionError::Storage);
        }
    }
    Ok(())
}

/// Encrypts `plaintext` with a new random key and replaces both session files.
///
/// Both files are complete on disk before the first rename. A failure of the second rename brings
/// the old key back. Two renames are not one step: a power loss between them leaves a pair that
/// [`SessionMaterial::load`] refuses.
pub(crate) fn store(config: &ProviderConfig, plaintext: &[u8]) -> Result<(), SessionError> {
    let mut key = Zeroizing::new([0_u8; KEY_BYTES]);
    let mut nonce = [0_u8; NONCE_BYTES];
    getrandom::fill(key.as_mut_slice()).map_err(|_| SessionError::Storage)?;
    getrandom::fill(&mut nonce).map_err(|_| SessionError::Storage)?;
    let cipher =
        XChaCha20Poly1305::new_from_slice(key.as_slice()).map_err(|_| SessionError::Storage)?;
    let ciphertext = cipher
        .encrypt(
            &XNonce::from(nonce),
            Payload {
                msg: plaintext,
                aad: AAD,
            },
        )
        .map_err(|_| SessionError::Storage)?;
    let mut encrypted = nonce.to_vec();
    encrypted.extend_from_slice(&ciphertext);
    if u64::try_from(encrypted.len()).map_or(true, |length| length > MAX_SESSION_BYTES) {
        return Err(SessionError::Storage);
    }

    let new_key = Staged::write(&config.session_key_file, key.as_slice())?;
    let new_session = Staged::write(&config.session_file, &encrypted)?;
    let old_key = Staged::link(&config.session_key_file)?;
    new_key.rename_to(&config.session_key_file)?;
    if new_session.rename_to(&config.session_file).is_err() {
        match &old_key {
            Some(old) => old.rename_to(&config.session_key_file)?,
            None => {
                std::fs::remove_file(&config.session_key_file)
                    .map_err(|_| SessionError::Storage)?;
            }
        }
        return Err(SessionError::Storage);
    }
    // The new files are in place, so a failure here must not end the new session.
    for path in [&config.session_file, &config.session_key_file] {
        let _ignored = File::open(folder(path)?).and_then(|folder| folder.sync_all());
    }
    Ok(())
}

fn folder(path: &Path) -> Result<&Path, SessionError> {
    path.parent().ok_or(SessionError::Storage)
}

/// A file next to its target under a random name. It is removed when it was not renamed.
struct Staged {
    path: PathBuf,
}

impl Staged {
    fn beside(target: &Path) -> Result<Self, SessionError> {
        let mut name = target
            .file_name()
            .ok_or(SessionError::Storage)?
            .to_os_string();
        name.push(format!(".{}.tmp", uuid::Uuid::now_v7()));
        Ok(Self {
            path: target.with_file_name(name),
        })
    }

    /// Writes a new private file through to the disk.
    fn write(target: &Path, bytes: &[u8]) -> Result<Self, SessionError> {
        let staged = Self::beside(target)?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staged.path)
            .and_then(|mut file| {
                file.write_all(bytes)?;
                file.sync_all()
            })
            .map_err(|_| SessionError::Storage)?;
        Ok(staged)
    }

    /// Keeps the current file under a second name, when there is one.
    fn link(target: &Path) -> Result<Option<Self>, SessionError> {
        let staged = Self::beside(target)?;
        match std::fs::hard_link(target, &staged.path) {
            Ok(()) => Ok(Some(staged)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(SessionError::Storage),
        }
    }

    fn rename_to(&self, target: &Path) -> Result<(), SessionError> {
        std::fs::rename(&self.path, target).map_err(|_| SessionError::Storage)
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // After a rename the name is gone, and there is nothing to remove.
        let _ignored = std::fs::remove_file(&self.path);
    }
}
