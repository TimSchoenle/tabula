//! The erasure ledger: a keyed digest of every erased subject, kept so an erasure can be applied
//! again after a database restore brings the subject back.
//!
//! The digest is HMAC-SHA-256 under a key the host keeps outside the database, over the
//! subject's tenant and id. Without the key a ledger row names nobody; with it, the host can
//! test whether a subject it holds was erased, but cannot list who was.

use std::fmt;

use hmac::{Hmac, KeyInit as _, Mac as _};
use secrecy::{ExposeSecret as _, SecretBox};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use time::OffsetDateTime;

use crate::id::{JobId, SubjectRef, TenantId};

/// Shortest ledger key accepted, in bytes.
pub const MIN_LEDGER_KEY_BYTES: usize = 32;

/// The key subject digests are computed under.
pub struct LedgerKey(SecretBox<[u8]>);

/// A ledger key shorter than [`MIN_LEDGER_KEY_BYTES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a ledger key needs at least {MIN_LEDGER_KEY_BYTES} bytes, got {0}")]
#[non_exhaustive]
pub struct ShortLedgerKey(pub usize);

impl LedgerKey {
    /// A key from at least 32 secret bytes. Changing it later makes every recorded digest
    /// unmatchable, so it is as long-lived as the ledger's retention.
    ///
    /// # Errors
    /// [`ShortLedgerKey`] when `key` has fewer than 32 bytes.
    pub fn new(key: SecretBox<[u8]>) -> Result<Self, ShortLedgerKey> {
        let len = key.expose_secret().len();
        if len < MIN_LEDGER_KEY_BYTES {
            return Err(ShortLedgerKey(len));
        }
        Ok(Self(key))
    }

    /// The digest of `subject`. The tenant and the id are length-prefixed, so no pair of them
    /// digests like another.
    #[must_use]
    pub fn digest(&self, subject: &SubjectRef) -> SubjectDigest {
        // `new_from_slice` accepts any key length for HMAC; the length is checked in `new`.
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(self.0.expose_secret()) else {
            unreachable!("HMAC takes keys of any length")
        };
        for part in [subject.tenant().as_str(), subject.id()] {
            mac.update(&u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
            mac.update(part.as_bytes());
        }
        let bytes = mac.finalize().into_bytes();
        SubjectDigest(bytes.iter().fold(String::with_capacity(64), |mut out, b| {
            use std::fmt::Write as _;
            let _ = write!(out, "{b:02x}");
            out
        }))
    }
}

impl fmt::Debug for LedgerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LedgerKey(..)")
    }
}

/// A subject's keyed digest: 64 lowercase hex characters.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SubjectDigest(String);

/// Text that is not 64 lowercase hex characters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a subject digest is 64 lowercase hex characters")]
pub struct InvalidSubjectDigest;

impl SubjectDigest {
    /// Parses a stored digest.
    ///
    /// # Errors
    /// [`InvalidSubjectDigest`] for anything but 64 lowercase hex characters.
    pub fn parse(text: impl Into<String>) -> Result<Self, InvalidSubjectDigest> {
        let text = text.into();
        let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
        if text.len() == 64 && text.bytes().all(hex) {
            Ok(Self(text))
        } else {
            Err(InvalidSubjectDigest)
        }
    }

    /// The hex text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SubjectDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for SubjectDigest {
    type Error = InvalidSubjectDigest;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<SubjectDigest> for String {
    fn from(value: SubjectDigest) -> Self {
        value.0
    }
}

/// One erased subject.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// The subject's tenant, in clear: it scopes re-application, and names no person.
    pub tenant: TenantId,
    /// The subject's keyed digest.
    pub digest: SubjectDigest,
    /// The erasure job that recorded it.
    pub job: JobId,
    /// When the erasure finalised.
    #[serde(with = "time::serde::rfc3339")]
    pub erased_at: OffsetDateTime,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> LedgerKey {
        LedgerKey::new(SecretBox::new(vec![byte; 32].into_boxed_slice())).expect("key")
    }

    #[test]
    fn a_digest_depends_on_the_key_the_tenant_and_the_id() {
        let alice = SubjectRef::new("alice").expect("subject");
        let other_tenant = SubjectRef::in_tenant(TenantId::new("acme").expect("tenant"), "alice")
            .expect("subject");
        let digest = key(1).digest(&alice);
        assert_eq!(digest, key(1).digest(&alice));
        assert_ne!(digest, key(2).digest(&alice));
        assert_ne!(digest, key(1).digest(&other_tenant));
        assert_eq!(SubjectDigest::parse(digest.as_str()), Ok(digest.clone()));
        assert!(!format!("{:?}", key(1)).contains('1'));
    }

    #[test]
    fn only_lowercase_hex_of_the_right_length_parses() {
        assert!(SubjectDigest::parse("ab".repeat(32)).is_ok());
        for bad in [
            "AB".repeat(32),
            "ab".repeat(31),
            "zz".repeat(32),
            String::new(),
        ] {
            assert_eq!(SubjectDigest::parse(bad), Err(InvalidSubjectDigest));
        }
    }

    #[test]
    fn a_short_key_is_refused() {
        let short = SecretBox::new(vec![0u8; 31].into_boxed_slice());
        assert_eq!(LedgerKey::new(short).err(), Some(ShortLedgerKey(31)));
    }
}
