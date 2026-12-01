//! Wrapping of data keys under a host-held key-encryption key.

use std::fmt;

use secrecy::SecretSlice;

/// A data key as stored: useless without the key-encryption key it names.
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedKey {
    /// The key-encryption key that was current when the data key was wrapped.
    pub key_id: String,
    /// The wrapped bytes, in the provider's own format.
    pub bytes: Vec<u8>,
}

impl fmt::Debug for WrappedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WrappedKey")
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

/// Failure of a key operation. Carries no key material and no reason an attacker could probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeyError {
    /// The data key could not be wrapped.
    #[error("the data key could not be wrapped")]
    Wrap,
    /// No configured key-encryption key opens the wrapped key in this context.
    #[error("no configured key opens the wrapped data key")]
    Unwrap,
}

/// Wraps and unwraps data keys. `context` is authenticated with the key and must be the same on
/// both sides, so a wrapped key copied onto another artifact does not open there.
pub trait KeyProvider: Send + Sync {
    /// Wraps `data_key` under the current key-encryption key.
    ///
    /// # Errors
    /// [`KeyError::Wrap`] when the key cannot be wrapped.
    fn wrap(&self, data_key: &SecretSlice<u8>, context: &[u8]) -> Result<WrappedKey, KeyError>;

    /// Unwraps `wrapped`, trying the current key-encryption key and then the previous ones.
    ///
    /// # Errors
    /// [`KeyError::Unwrap`] when no configured key opens it.
    fn unwrap(&self, wrapped: &WrappedKey, context: &[u8]) -> Result<SecretSlice<u8>, KeyError>;
}
