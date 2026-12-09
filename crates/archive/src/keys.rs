//! Wraps data keys with AES-256-GCM under a ring of key-encryption keys.

use aes_gcm::aead::{Aead as _, AeadInOut as _, KeyInit as _, Nonce, Payload};
use aes_gcm::{Aes256Gcm, Key};
use base64::Engine as _;
use rand::RngExt as _;
use secrecy::zeroize::Zeroizing;
use secrecy::{ExposeSecret as _, SecretSlice, SecretString};
use tabula_core::{KeyError, KeyProvider, WrappedKey};

/// Length of every key here: AES-256.
pub(crate) const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 12;
/// Leading byte of a wrapped key: the layout `[1] || nonce || ciphertext || tag`.
const WRAP_V1: u8 = 1;

/// Error returned for a key ring that cannot be used. Never quotes key material.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidKeyRing {
    /// The current key id is blank.
    #[error("no current key id is set")]
    NoCurrentId,
    /// The current key id names no key.
    #[error("the current key {0:?} is not set")]
    MissingCurrent(String),
    /// A key is not 32 bytes of base64.
    #[error("key {0:?} is not 32 bytes of standard base64")]
    Malformed(String),
    /// A key is a single repeated byte, as a placeholder is.
    #[error("key {0:?} is a placeholder, not a random key")]
    Placeholder(String),
}

struct Kek {
    id: String,
    cipher: Aes256Gcm,
}

/// A [`KeyProvider`] over AES-256-GCM keys: one current, and any number of previous ones that
/// still open what they wrapped.
pub struct AesKeyRing {
    /// The current key first.
    keys: Vec<Kek>,
}

impl AesKeyRing {
    /// Builds a ring from base64 keys by id. An id with a blank key counts as not set, so a
    /// deployment can declare a slot for the next key before filling it.
    ///
    /// ```
    /// use secrecy::SecretString;
    /// use tabula_archive::AesKeyRing;
    ///
    /// // In production, 32 random bytes each (`openssl rand -base64 32`), from a secret store.
    /// let current = SecretString::from("Y3VycmVudCBrZXktZW5jcnlwdGlvbiBrZXkgMjAyNiE=");
    /// let previous = SecretString::from("cHJldmlvdXMga2V5LWVuY3J5cHRpb24ga2V5IDIwMjU=");
    /// let ring = AesKeyRing::from_base64("2026", [("2026", &current), ("2025", &previous)])?;
    /// # Ok::<(), tabula_archive::InvalidKeyRing>(())
    /// ```
    ///
    /// # Errors
    /// [`InvalidKeyRing`] when the current key is missing, or any key is malformed or a
    /// placeholder.
    pub fn from_base64<'k>(
        current: &str,
        keys: impl IntoIterator<Item = (&'k str, &'k SecretString)>,
    ) -> Result<Self, InvalidKeyRing> {
        let current = current.trim();
        if current.is_empty() {
            return Err(InvalidKeyRing::NoCurrentId);
        }
        let mut ring = Vec::new();
        for (id, encoded) in keys {
            if encoded.expose_secret().trim().is_empty() {
                continue;
            }
            ring.push(Kek {
                id: id.to_owned(),
                cipher: cipher_for(&decode(id, encoded)?).map_err(|_| malformed(id))?,
            });
        }
        let Some(at) = ring.iter().position(|kek| kek.id == current) else {
            return Err(InvalidKeyRing::MissingCurrent(current.to_owned()));
        };
        ring.swap(0, at);
        Ok(Self { keys: ring })
    }
}

impl std::fmt::Debug for AesKeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ids: Vec<&str> = self.keys.iter().map(|kek| kek.id.as_str()).collect();
        f.debug_struct("AesKeyRing").field("ids", &ids).finish()
    }
}

fn malformed(id: &str) -> InvalidKeyRing {
    InvalidKeyRing::Malformed(id.to_owned())
}

fn decode(id: &str, encoded: &SecretString) -> Result<SecretSlice<u8>, InvalidKeyRing> {
    let decoded = Zeroizing::new(
        base64::engine::general_purpose::STANDARD
            .decode(encoded.expose_secret().trim())
            .map_err(|_| malformed(id))?,
    );
    if decoded.len() != KEY_LEN {
        return Err(malformed(id));
    }
    if decoded.iter().all(|byte| *byte == decoded[0]) {
        return Err(InvalidKeyRing::Placeholder(id.to_owned()));
    }
    Ok(SecretSlice::from(decoded.to_vec()))
}

/// Error for a key of the wrong length.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WrongKeyLength;

pub(crate) fn cipher_for(key: &SecretSlice<u8>) -> Result<Aes256Gcm, WrongKeyLength> {
    let key: &Key<Aes256Gcm> = key.expose_secret().try_into().map_err(|_| WrongKeyLength)?;
    Ok(Aes256Gcm::new(key))
}

/// A fresh random data key.
pub(crate) fn generate_data_key() -> SecretSlice<u8> {
    // Exactly sized, so boxing it does not reallocate and leave a copy behind.
    let mut key = vec![0u8; KEY_LEN];
    rand::rng().fill(&mut key[..]);
    SecretSlice::from(key)
}

impl KeyProvider for AesKeyRing {
    fn wrap(&self, data_key: &SecretSlice<u8>, context: &[u8]) -> Result<WrappedKey, KeyError> {
        let kek = self.keys.first().ok_or(KeyError::Wrap)?;
        let nonce: [u8; NONCE_LEN] = rand::rng().random();
        let sealed = kek
            .cipher
            .encrypt(
                &Nonce::<Aes256Gcm>::from(nonce),
                Payload {
                    msg: data_key.expose_secret(),
                    aad: context,
                },
            )
            .map_err(|_| KeyError::Wrap)?;
        let mut bytes = Vec::with_capacity(1 + NONCE_LEN + sealed.len());
        bytes.push(WRAP_V1);
        bytes.extend_from_slice(&nonce);
        bytes.extend_from_slice(&sealed);
        Ok(WrappedKey {
            key_id: kek.id.clone(),
            bytes,
        })
    }

    fn unwrap(&self, wrapped: &WrappedKey, context: &[u8]) -> Result<SecretSlice<u8>, KeyError> {
        let (&[WRAP_V1], rest) = wrapped.bytes.split_at_checked(1).ok_or(KeyError::Unwrap)? else {
            return Err(KeyError::Unwrap);
        };
        let (nonce, sealed) = rest
            .split_first_chunk::<NONCE_LEN>()
            .ok_or(KeyError::Unwrap)?;
        let nonce = Nonce::<Aes256Gcm>::from(*nonce);
        // The key the record names first, then the rest: a record whose key was renamed in the
        // ring still opens, and the common case costs one decryption instead of one per key.
        let named = self.keys.iter().filter(|kek| kek.id == wrapped.key_id);
        let others = self.keys.iter().filter(|kek| kek.id != wrapped.key_id);
        for kek in named.chain(others) {
            let mut buf = Zeroizing::new(sealed.to_vec());
            let opened = kek.cipher.decrypt_in_place(&nonce, context, &mut *buf);
            if opened.is_ok() {
                return Ok(SecretSlice::from(buf.to_vec()));
            }
        }
        Err(KeyError::Unwrap)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A base64 key derived from `seed`, distinct per seed and not a repeated byte.
    fn key(seed: u8) -> SecretString {
        let bytes: Vec<u8> = (0..32u8).map(|i| seed.wrapping_mul(31) ^ i).collect();
        SecretString::from(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    /// A ring whose current key is `current`, holding a key per id.
    pub(crate) fn ring(current: &str, ids: &[(&str, u8)]) -> AesKeyRing {
        let keys: Vec<(String, SecretString)> = ids
            .iter()
            .map(|(id, seed)| ((*id).to_owned(), key(*seed)))
            .collect();
        AesKeyRing::from_base64(current, keys.iter().map(|(id, k)| (id.as_str(), k))).expect("ring")
    }

    /// Pins opening a stolen artifact with some other deployment's key: the wrapped key must not
    /// open under a key-encryption key that did not wrap it.
    #[test]
    fn a_wrapped_key_does_not_open_under_another_kek() {
        let data_key = generate_data_key();
        let wrapped = ring("a", &[("a", 1)])
            .wrap(&data_key, b"ctx")
            .expect("wrap");
        assert_eq!(
            ring("a", &[("a", 2)]).unwrap(&wrapped, b"ctx").err(),
            Some(KeyError::Unwrap)
        );
    }

    /// Pins the fallback behind selecting by key id: a key that was renamed in the ring still
    /// opens what it wrapped under its old name.
    #[test]
    fn a_key_renamed_in_the_ring_still_opens_what_it_wrapped() {
        let data_key = generate_data_key();
        let wrapped = ring("a", &[("a", 1)])
            .wrap(&data_key, b"ctx")
            .expect("wrap");
        let opened = ring("b", &[("b", 2), ("renamed", 1)])
            .unwrap(&wrapped, b"ctx")
            .expect("unwrap");
        assert_eq!(opened.expose_secret(), data_key.expose_secret());
    }

    /// Pins moving a wrapped key onto another artifact's row: the context is authenticated.
    #[test]
    fn a_wrapped_key_does_not_open_in_another_context() {
        let ring = ring("a", &[("a", 1)]);
        let wrapped = ring.wrap(&generate_data_key(), b"volume 1").expect("wrap");
        assert!(ring.unwrap(&wrapped, b"volume 2").is_err());
    }

    #[test]
    fn a_key_wrapped_before_a_rotation_still_opens_after_it() {
        let data_key = generate_data_key();
        let old = ring("a", &[("a", 1)])
            .wrap(&data_key, b"ctx")
            .expect("wrap");
        let rotated = ring("b", &[("a", 1), ("b", 2)]);
        let opened = rotated.unwrap(&old, b"ctx").expect("unwrap");
        assert_eq!(opened.expose_secret(), data_key.expose_secret());
        assert_eq!(rotated.wrap(&data_key, b"ctx").expect("wrap").key_id, "b");
    }

    /// Pins a deployment that starts without a usable key, or with the all-zero placeholder, and
    /// so seals subject data under a key everybody knows.
    #[test]
    fn a_missing_malformed_or_placeholder_current_key_is_refused() {
        let zero = SecretString::from(format!("{}=", "A".repeat(43)));
        let short = SecretString::from("c2hvcnQ=".to_owned());
        let blank = SecretString::from(String::new());
        let build = |current: &str, key: &SecretString| {
            AesKeyRing::from_base64(current, [("a", key)]).err()
        };
        assert_eq!(build(" ", &key(1)), Some(InvalidKeyRing::NoCurrentId));
        assert_eq!(
            build("b", &key(1)),
            Some(InvalidKeyRing::MissingCurrent("b".to_owned()))
        );
        assert_eq!(
            build("a", &blank),
            Some(InvalidKeyRing::MissingCurrent("a".to_owned()))
        );
        assert_eq!(build("a", &short), Some(malformed("a")));
        assert_eq!(
            build("a", &zero),
            Some(InvalidKeyRing::Placeholder("a".to_owned()))
        );
    }
}
