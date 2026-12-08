//! The lease token a remote worker presents for a claimed task: the claim's context, sealed so
//! only the server reads it.
//!
//! Replicas share nothing but the database, and the job store has no lookup by task, so the
//! token carries what later calls need (job, section, part key, store, identifiers) instead of
//! the server remembering it. It is sealed with AES-256-GCM under a key every replica shares,
//! with the principal it was issued to as associated data: the worker cannot read or change
//! it, and another principal cannot use it. The store's lease still fences every settle; the
//! token adds no authority the lease does not have.

use std::fmt;

use aes_gcm::aead::{Aead as _, KeyInit as _, Nonce, Payload};
use aes_gcm::{Aes256Gcm, Key};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngExt as _;
use secrecy::{ExposeSecret as _, SecretSlice};
use serde::{Deserialize, Serialize};
use tabula_core::{
    ClaimedTask, JobId, JobKind, LeaseId, Region, StoreId, SubjectRef, TaskId, TaskPhase, TenantId,
    WrappedKey,
};
use uuid::Uuid;

use crate::auth::Principal;

const NONCE_LEN: usize = 12;
const VERSION: u8 = 1;
const CONTEXT: &[u8] = b"tabula.task.v1 lease\0";

/// The key lease tokens are sealed with: 32 bytes, the same on every replica.
pub struct GrantKey(Aes256Gcm);

impl GrantKey {
    /// The key from its 32 bytes.
    ///
    /// # Errors
    /// A message when it is not 32 bytes long.
    pub fn new(key: &SecretSlice<u8>) -> Result<Self, String> {
        let key: &Key<Aes256Gcm> = key
            .expose_secret()
            .try_into()
            .map_err(|_| "the lease token key must be 32 bytes".to_owned())?;
        Ok(Self(Aes256Gcm::new(key)))
    }
}

impl fmt::Debug for GrantKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GrantKey(<redacted>)")
    }
}

/// What the server needs about a claim after handing it out.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Grant {
    pub(crate) task: Uuid,
    pub(crate) lease: Uuid,
    pub(crate) job: Uuid,
    pub(crate) kind: JobKind,
    pub(crate) phase: TaskPhase,
    pub(crate) section: String,
    pub(crate) seq: u32,
    pub(crate) tenant: TenantId,
    pub(crate) subject: String,
    pub(crate) identifier: Option<String>,
    pub(crate) region: Option<Region>,
    /// The store an extract's rows go to, picked at claim time so every batch lands in one.
    pub(crate) store: Option<StoreId>,
    pub(crate) part_key: Option<(String, String)>,
}

impl fmt::Debug for Grant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Grant")
            .field("task", &self.task)
            .field("job", &self.job)
            .field("phase", &self.phase)
            .field("section", &self.section)
            .field("seq", &self.seq)
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl Grant {
    pub(crate) fn from_claim(
        task: &ClaimedTask,
        subject: &SubjectRef,
        section: &str,
        identifier: Option<String>,
        store: Option<StoreId>,
    ) -> Self {
        Self {
            task: task.id.as_uuid(),
            lease: task.lease.as_uuid(),
            job: task.job_id.as_uuid(),
            kind: task.kind,
            phase: task.phase,
            section: section.to_owned(),
            seq: task.seq,
            tenant: subject.tenant().clone(),
            subject: subject.id().to_owned(),
            identifier,
            region: task.region.clone(),
            store,
            part_key: task
                .part_key
                .as_ref()
                .map(|k| (k.key_id.clone(), URL_SAFE_NO_PAD.encode(&k.bytes))),
        }
    }

    pub(crate) const fn task(&self) -> TaskId {
        TaskId::from_uuid(self.task)
    }

    pub(crate) const fn lease(&self) -> LeaseId {
        LeaseId::from_uuid(self.lease)
    }

    pub(crate) const fn job(&self) -> JobId {
        JobId::from_uuid(self.job)
    }

    pub(crate) fn part_key(&self) -> Result<Option<WrappedKey>, String> {
        self.part_key
            .as_ref()
            .map(|(key_id, bytes)| {
                Ok(WrappedKey {
                    key_id: key_id.clone(),
                    bytes: URL_SAFE_NO_PAD
                        .decode(bytes)
                        .map_err(|_| "the token's part key does not decode".to_owned())?,
                })
            })
            .transpose()
    }

    /// The task's identifiers, which a settle message must not carry.
    pub(crate) fn secrets(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.subject.as_str()).chain(self.identifier.as_deref())
    }
}

fn aad(principal: &Principal) -> Vec<u8> {
    let mut aad = CONTEXT.to_vec();
    aad.extend_from_slice(principal.as_str().as_bytes());
    aad
}

impl GrantKey {
    /// Seals `grant` for `principal`.
    pub(crate) fn seal(&self, grant: &Grant, principal: &Principal) -> Result<String, String> {
        let plain = serde_json::to_vec(grant).map_err(|e| format!("encoding a grant: {e}"))?;
        let nonce: [u8; NONCE_LEN] = rand::rng().random();
        let sealed = self
            .0
            .encrypt(
                &Nonce::<Aes256Gcm>::from(nonce),
                Payload {
                    msg: &plain,
                    aad: &aad(principal),
                },
            )
            .map_err(|_| "sealing a grant failed".to_owned())?;
        let mut out = Vec::with_capacity(1 + NONCE_LEN + sealed.len());
        out.push(VERSION);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&sealed);
        Ok(URL_SAFE_NO_PAD.encode(out))
    }

    /// Opens a token `principal` presents; `None` for one that was not sealed for it by a
    /// replica with this key.
    pub(crate) fn open(&self, token: &str, principal: &Principal) -> Option<Grant> {
        let raw = URL_SAFE_NO_PAD.decode(token).ok()?;
        let (&version, rest) = raw.split_first()?;
        if version != VERSION {
            return None;
        }
        let (nonce, sealed) = rest.split_first_chunk::<NONCE_LEN>()?;
        let plain = self
            .0
            .decrypt(
                &Nonce::<Aes256Gcm>::from(*nonce),
                Payload {
                    msg: sealed,
                    aad: &aad(principal),
                },
            )
            .ok()?;
        serde_json::from_slice(&plain).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> GrantKey {
        GrantKey::new(&SecretSlice::from(vec![7u8; 32])).expect("key")
    }

    fn grant() -> Grant {
        Grant {
            task: Uuid::now_v7(),
            lease: Uuid::now_v7(),
            job: Uuid::now_v7(),
            kind: JobKind::Export,
            phase: TaskPhase::Extract,
            section: "orders".to_owned(),
            seq: 2,
            tenant: TenantId::new("acme").expect("tenant"),
            subject: "subject-1".to_owned(),
            identifier: Some("a@example.org".to_owned()),
            region: None,
            store: Some(StoreId::default_store()),
            part_key: Some(("k1".to_owned(), URL_SAFE_NO_PAD.encode([1, 2, 3]))),
        }
    }

    #[test]
    fn a_token_opens_only_for_its_principal() {
        let a = Principal::new("a");
        let grant = grant();
        let token = key().seal(&grant, &a).expect("sealed");
        assert_eq!(key().open(&token, &a), Some(grant));
        assert_eq!(key().open(&token, &Principal::new("b")), None);
        let other = GrantKey::new(&SecretSlice::from(vec![8u8; 32])).expect("key");
        assert_eq!(other.open(&token, &a), None);
        assert!(!token.contains("subject-1"), "the token is opaque");
        let mut tampered = token.into_bytes();
        let mid = tampered.len() / 2;
        tampered[mid] = if tampered[mid] == b'A' { b'B' } else { b'A' };
        let tampered = String::from_utf8(tampered).expect("ascii");
        assert_eq!(key().open(&tampered, &a), None);
    }

    #[test]
    fn the_part_key_survives_the_token() {
        let key = grant().part_key().expect("decodes").expect("present");
        assert_eq!(
            (key.key_id.as_str(), key.bytes.as_slice()),
            ("k1", &[1u8, 2, 3][..])
        );
        assert!(format!("{:?}", grant()).contains("orders"));
        assert!(!format!("{:?}", grant()).contains("subject-1"));
    }

    #[test]
    fn a_short_key_is_refused() {
        assert!(GrantKey::new(&SecretSlice::from(vec![0u8; 16])).is_err());
    }
}
