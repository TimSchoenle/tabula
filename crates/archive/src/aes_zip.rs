//! AE-2 entry encryption (the ZIP AES scheme), for [`DeliveryFormat::AesZip`](tabula_core::DeliveryFormat)
//! volumes, and the per-volume password it is keyed by.
//!
//! Each entry gets a random salt. PBKDF2-HMAC-SHA1 (1000 rounds) turns the password and salt
//! into an AES-256 key, an HMAC key and a two-byte password verifier. The entry's compressed
//! data is encrypted with AES in CTR mode (little-endian counter from 1) and followed by the
//! first ten bytes of an HMAC-SHA1 over the ciphertext. AE-2 leaves the CRC field 0: the HMAC
//! authenticates the data instead, and a CRC of the plaintext would leak a check value.
//!
//! The scheme's parameters are fixed by the format. Its strength rests on the password, which
//! is 128 random bits here, so the low PBKDF2 round count is not the weak point.

use aes::Aes256;
use ctr::cipher::{KeyIvInit as _, StreamCipher as _};
use hmac::{Hmac, KeyInit as _, Mac as _};
use rand::RngExt as _;
use secrecy::zeroize::Zeroizing;
use secrecy::{ExposeSecret as _, SecretSlice, SecretString};
use sha1::Sha1;
use tabula_core::{ArtifactId, Deliverable, DeliveryFormat, KeyError, KeyProvider, WrappedKey};

use crate::seal::context;

type Ctr = ctr::Ctr128LE<Aes256>;

/// Compression method of an AE-x entry; the real one is in the extra field.
pub(crate) const METHOD_AES: u16 = 99;
/// Header id of the AE-x extra field.
const EXTRA_ID: u16 = 0x9901;
/// Length of the AE-x extra field, its header included.
pub(crate) const EXTRA_LEN: u16 = 11;
/// AE-2: no CRC of the plaintext.
const VENDOR_VERSION: u16 = 2;
/// AES-256.
const STRENGTH: u8 = 3;
/// Version needed to extract an AES entry.
pub(crate) const VERSION_AES: u16 = 51;

const SALT_LEN: usize = 16;
const VERIFIER_LEN: usize = 2;
const MAC_LEN: usize = 10;
const KEY_LEN: usize = 32;
const ROUNDS: u32 = 1000;
/// Bytes an AE-2 entry adds to its compressed data: salt, verifier and MAC.
pub(crate) const DATA_OVERHEAD: u64 = (SALT_LEN + VERIFIER_LEN + MAC_LEN) as u64;

/// Random bytes behind a password.
const SECRET_LEN: usize = 16;
/// The RFC 4648 base32 alphabet: no `0`, `1`, `8` or `9` to mistake for letters.
const BASE32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
/// Prefix of the wrapping context of a password, so a wrapped password never opens as a data
/// key of the same volume, or the reverse.
const CONTEXT_TAG: &[u8; 8] = b"aes-zip\0";

/// Writes the AE-2 extra field of an entry whose data is DEFLATE.
pub(crate) fn put_extra(out: &mut Vec<u8>, method: u16) {
    out.extend_from_slice(&EXTRA_ID.to_le_bytes());
    out.extend_from_slice(&(EXTRA_LEN - 4).to_le_bytes());
    out.extend_from_slice(&VENDOR_VERSION.to_le_bytes());
    out.extend_from_slice(b"AE");
    out.push(STRENGTH);
    out.extend_from_slice(&method.to_le_bytes());
}

/// Encrypts and authenticates one entry's compressed data.
pub(crate) struct EntryCipher {
    ctr: Ctr,
    mac: Hmac<Sha1>,
}

impl EntryCipher {
    /// Starts an entry under `password` with a fresh salt, writing the salt and the password
    /// verifier to `out`.
    pub(crate) fn begin(password: &[u8], out: &mut Vec<u8>) -> Self {
        let salt: [u8; SALT_LEN] = rand::rng().random();
        Self::with_salt(password, &salt, out)
    }

    fn with_salt(password: &[u8], salt: &[u8; SALT_LEN], out: &mut Vec<u8>) -> Self {
        let mut derived = Zeroizing::new([0u8; 2 * KEY_LEN + VERIFIER_LEN]);
        pbkdf2::pbkdf2_hmac::<Sha1>(password, salt, ROUNDS, &mut derived[..]);
        let (keys, verifier) = derived.split_at(2 * KEY_LEN);
        let (enc, auth) = keys.split_at(KEY_LEN);
        let mut iv = [0u8; 16];
        iv[0] = 1;
        // Both lengths are fixed above, so the slices always fit.
        let ctr = Ctr::new_from_slices(enc, &iv).unwrap_or_else(|_| unreachable!());
        // HMAC takes a key of any length.
        let mac = <Hmac<Sha1>>::new_from_slice(auth).unwrap_or_else(|_| unreachable!());
        out.extend_from_slice(salt);
        out.extend_from_slice(verifier);
        Self { ctr, mac }
    }

    /// Encrypts `data` in place and adds it to the MAC.
    pub(crate) fn apply(&mut self, data: &mut [u8]) {
        self.ctr.apply_keystream(data);
        self.mac.update(data);
    }

    /// Writes the authentication code that ends the entry's data.
    pub(crate) fn finish(self, out: &mut Vec<u8>) {
        let tag = self.mac.finalize().into_bytes();
        out.extend_from_slice(&tag[..MAC_LEN]);
    }
}

/// A fresh password for one volume: the random secret to wrap, and the text it reads as.
pub(crate) fn generate_password() -> SecretSlice<u8> {
    let mut secret = vec![0u8; SECRET_LEN];
    rand::rng().fill(&mut secret[..]);
    SecretSlice::from(secret)
}

/// The password a secret reads as: 26 characters of unpadded base32.
pub(crate) fn password_text(secret: &SecretSlice<u8>) -> SecretString {
    let bytes = secret.expose_secret();
    // Exactly the output length, so turning it into a `SecretString` does not reallocate and
    // leave an unwiped copy behind.
    let mut text = String::with_capacity((bytes.len() * 8).div_ceil(5));
    // Only the low `bits` bits are pending; the ones shifted out above were already written.
    let mut buffer = 0u16;
    let mut bits = 0u32;
    for byte in bytes {
        buffer = buffer << 8 | u16::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            text.push(char::from(BASE32[usize::from(buffer >> bits & 31)]));
        }
    }
    if bits > 0 {
        text.push(char::from(BASE32[usize::from(buffer << (5 - bits) & 31)]));
    }
    SecretString::from(text)
}

/// The context a volume's password is wrapped under.
pub(crate) fn password_context(artifact: ArtifactId, volume: u32) -> [u8; 28] {
    let mut aad = [0u8; 28];
    aad[..8].copy_from_slice(CONTEXT_TAG);
    aad[8..].copy_from_slice(&context(artifact, volume));
    aad
}

/// Error returned by [`zip_password`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PasswordError {
    /// The volume is not an AES ZIP, so it has no password.
    #[error("the volume is {0:?}, which has no password")]
    NotAesZip(DeliveryFormat),
    /// No configured key opens the wrapped password, or what it opens is not one.
    #[error("the volume's password could not be unwrapped")]
    Key(#[from] KeyError),
}

/// The password that opens an [`AesZip`](DeliveryFormat::AesZip) volume.
///
/// The host shows it to the volume's subject. It is a bearer secret for the volume's contents: show it only to the subject, ideally
/// apart from the download link and only once, and never log it.
///
/// ```no_run
/// # async fn show(store: &dyn tabula_core::TicketStore, keys: &dyn tabula_core::KeyProvider,
/// #     volume: tabula_core::VolumeRef<'_>, now: time::OffsetDateTime)
/// #     -> Result<(), Box<dyn std::error::Error>> {
/// use secrecy::ExposeSecret as _;
///
/// if let Some(deliverable) = store.deliverable(volume, now).await? {
///     let password = tabula_archive::zip_password(keys, &deliverable)?;
///     // Rendered into the page the subject sees, never into a log.
///     let _ = password.expose_secret();
/// }
/// # Ok(()) }
/// ```
///
/// # Errors
/// [`PasswordError::NotAesZip`] for a sealed volume, [`PasswordError::Key`] when the password does
/// not unwrap.
pub fn zip_password(
    keys: &dyn KeyProvider,
    deliverable: &Deliverable,
) -> Result<SecretString, PasswordError> {
    if deliverable.format != DeliveryFormat::AesZip {
        return Err(PasswordError::NotAesZip(deliverable.format));
    }
    password(
        keys,
        deliverable.artifact,
        deliverable.volume,
        &deliverable.wrapped_key,
    )
}

/// Unwraps a volume's password.
pub(crate) fn password(
    keys: &dyn KeyProvider,
    artifact: ArtifactId,
    volume: u32,
    wrapped: &WrappedKey,
) -> Result<SecretString, PasswordError> {
    let secret = keys.unwrap(wrapped, &password_context(artifact, volume))?;
    if secret.expose_secret().len() != SECRET_LEN {
        return Err(PasswordError::Key(KeyError::Unwrap));
    }
    Ok(password_text(&secret))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::tests::ring;

    #[test]
    fn a_password_is_26_characters_of_base32() {
        let text = password_text(&SecretSlice::from(vec![0xFF; SECRET_LEN]));
        assert_eq!(text.expose_secret(), "77777777777777777777777774");
        let text = password_text(&SecretSlice::from(vec![0; SECRET_LEN]));
        assert_eq!(text.expose_secret(), "A".repeat(26));
        // RFC 4648's own vector, without padding.
        let text = password_text(&SecretSlice::from(b"foobar".to_vec()));
        assert_eq!(text.expose_secret(), "MZXW6YTBOI");
        let fresh = password_text(&generate_password());
        assert_eq!(fresh.expose_secret().len(), 26);
        assert!(fresh.expose_secret().bytes().all(|b| BASE32.contains(&b)));
    }

    /// Pins the key schedule to the published PBKDF2-HMAC-SHA1 vector (RFC 6070, 4096 rounds is
    /// too slow to matter; the 2-round one exercises the same code).
    #[test]
    fn pbkdf2_matches_rfc_6070() {
        let mut out = [0u8; 20];
        pbkdf2::pbkdf2_hmac::<Sha1>(b"password", b"salt", 2, &mut out);
        assert_eq!(
            out,
            [
                0xea, 0x6c, 0x01, 0x4d, 0xc7, 0x2d, 0x6f, 0x8c, 0xcd, 0x1e, 0xd9, 0x2a, 0xce, 0x1d,
                0x41, 0xf0, 0xd8, 0xde, 0x89, 0x57
            ]
        );
    }

    #[test]
    fn a_password_unwraps_only_for_its_own_volume() {
        let keys = ring("k1", &[("k1", 1)]);
        let artifact = ArtifactId::new();
        let secret = generate_password();
        let wrapped = keys
            .wrap(&secret, &password_context(artifact, 1))
            .expect("wrap");
        let deliverable = Deliverable {
            artifact,
            volume: 1,
            format: DeliveryFormat::AesZip,
            wrapped_key: wrapped.clone(),
        };
        let opened = zip_password(&keys, &deliverable).expect("password");
        assert_eq!(
            opened.expose_secret(),
            password_text(&secret).expose_secret()
        );
        let other_volume = Deliverable {
            volume: 2,
            ..deliverable.clone()
        };
        assert!(matches!(
            zip_password(&keys, &other_volume),
            Err(PasswordError::Key(_))
        ));
        let sealed = Deliverable {
            format: DeliveryFormat::Sealed,
            ..deliverable.clone()
        };
        assert!(matches!(
            zip_password(&keys, &sealed),
            Err(PasswordError::NotAesZip(DeliveryFormat::Sealed))
        ));
        // A data key wrapped for the sealed format of the same volume is not a password.
        let data_key = keys
            .wrap(&crate::keys::generate_data_key(), &context(artifact, 1))
            .expect("wrap");
        let swapped = Deliverable {
            wrapped_key: data_key,
            ..deliverable
        };
        assert!(zip_password(&keys, &swapped).is_err());
    }
}
