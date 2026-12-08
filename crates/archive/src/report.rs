//! Signed audit reports: a job's [`AuditEvent`]s as one JSON document, signed with Ed25519, for
//! a host to hand to whoever asks what it did for a request.
//!
//! The signature covers the exact bytes of the body, so anyone holding the public key can check
//! a report with any Ed25519 implementation, without this crate.

use base64::Engine as _;
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use secrecy::{ExposeSecret as _, SecretSlice, SecretString};
use serde::Serialize;
use tabula_core::{AuditEvent, JobId};
use time::OffsetDateTime;

/// Version of the report's shape. Raised on any change a reader could trip over.
const SCHEMA_VERSION: u32 = 1;

/// Names the document, so a report is not mistaken for another JSON document signed with the
/// same key.
const REPORT_TYPE: &str = "tabula-audit-report";

/// Length of an Ed25519 seed, public key and signature.
const SEED_LEN: usize = 32;

/// The key reports are signed with: an Ed25519 key and the id it is published under. The
/// secret half is wiped on drop and never printed.
pub struct ReportKey {
    id: String,
    signing: SigningKey,
}

impl std::fmt::Debug for ReportKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReportKey")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Error returned for a report key that cannot sign.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidReportKey {
    /// The id is not 1 to 64 of `[A-Za-z0-9._-]`.
    #[error("report key id {0:?} must be 1 to 64 of [A-Za-z0-9._-]")]
    Id(String),
    /// The seed is not 32 bytes.
    #[error("a report key seed must be 32 bytes, not {0}")]
    Seed(usize),
    /// The seed is not standard base64.
    #[error("a report key seed must be standard base64")]
    Encoding,
}

impl ReportKey {
    /// The key whose 32-byte Ed25519 seed (RFC 8032's private key) is `seed`, published as `id`.
    ///
    /// # Errors
    /// [`InvalidReportKey`] for a malformed id or a seed that is not 32 bytes.
    pub fn from_seed(id: &str, seed: &SecretSlice<u8>) -> Result<Self, InvalidReportKey> {
        let valid = (1..=64).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !valid {
            return Err(InvalidReportKey::Id(id.to_owned()));
        }
        let seed: &[u8; SEED_LEN] = seed
            .expose_secret()
            .try_into()
            .map_err(|_| InvalidReportKey::Seed(seed.expose_secret().len()))?;
        Ok(Self {
            id: id.to_owned(),
            signing: SigningKey::from_bytes(seed),
        })
    }

    /// The key whose seed is `seed` in standard base64, as `openssl rand -base64 32` writes one.
    ///
    /// # Errors
    /// As [`from_seed`](Self::from_seed), and [`InvalidReportKey::Encoding`] for text that is not
    /// base64.
    pub fn from_base64(id: &str, seed: &SecretString) -> Result<Self, InvalidReportKey> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(seed.expose_secret().trim())
            .map_err(|_| InvalidReportKey::Encoding)?;
        Self::from_seed(id, &SecretSlice::from(bytes))
    }

    /// The id the public key is published under.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The public key, which checks the reports this key signs.
    #[must_use]
    pub fn public_key(&self) -> [u8; SEED_LEN] {
        self.signing.verifying_key().to_bytes()
    }
}

/// A report and its signature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedReport {
    /// The report, as UTF-8 JSON. Keep these exact bytes: the signature covers them.
    pub body: Vec<u8>,
    /// The id of the key that signed it.
    pub key_id: String,
    /// The Ed25519 signature over `body`.
    pub signature: [u8; 64],
}

#[derive(Serialize)]
struct Report<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    schema_version: u32,
    job_id: JobId,
    key_id: &'a str,
    #[serde(with = "time::serde::rfc3339")]
    generated_at: OffsetDateTime,
    events: &'a [AuditEvent],
}

/// Error returned when a report cannot be made or does not check out.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReportError {
    /// An event, by its `seq`, belongs to another job or to a restriction.
    #[error("audit event {0} does not belong to the reported job")]
    ForeignEvent(u64),
    /// The report could not be rendered.
    #[error("the report could not be rendered")]
    Render,
    /// The public key is not a valid Ed25519 key.
    #[error("the public key is not a valid Ed25519 key")]
    PublicKey,
    /// The signature does not match the body under the public key.
    #[error("the report's signature does not match")]
    Signature,
}

/// Renders `job`'s trail as a report dated `generated_at` and signs it with `key`.
///
/// `events` is what [`AuditStore::job_audit`](tabula_core::AuditStore::job_audit) returned; the
/// report holds them in that order, with no subject data, as the trail holds none.
///
/// # Errors
/// [`ReportError::ForeignEvent`] for an event of another job or of a restriction,
/// [`ReportError::Render`] if the
/// JSON cannot be written.
pub fn audit_report(
    job: JobId,
    events: &[AuditEvent],
    generated_at: OffsetDateTime,
    key: &ReportKey,
) -> Result<SignedReport, ReportError> {
    if let Some(foreign) = events.iter().find(|e| e.job != Some(job)) {
        return Err(ReportError::ForeignEvent(foreign.seq));
    }
    let report = Report {
        kind: REPORT_TYPE,
        schema_version: SCHEMA_VERSION,
        job_id: job,
        key_id: &key.id,
        generated_at,
        events,
    };
    let body = serde_json::to_vec_pretty(&report).map_err(|_| ReportError::Render)?;
    let signature = key.signing.sign(&body).to_bytes();
    Ok(SignedReport {
        body,
        key_id: key.id.clone(),
        signature,
    })
}

/// Checks that `signature` is `public_key`'s Ed25519 signature over `body`.
///
/// # Errors
/// [`ReportError::PublicKey`] for a key that is not a curve point, [`ReportError::Signature`]
/// for a signature that does not match.
pub fn verify_report(
    body: &[u8],
    signature: &[u8; 64],
    public_key: &[u8; SEED_LEN],
) -> Result<(), ReportError> {
    let key = VerifyingKey::from_bytes(public_key).map_err(|_| ReportError::PublicKey)?;
    key.verify_strict(body, &Signature::from_bytes(signature))
        .map_err(|_| ReportError::Signature)
}

#[cfg(test)]
mod tests {
    use tabula_core::{AuditAction, JobKind, TenantId};

    use super::*;

    fn key(seed: u8) -> ReportKey {
        ReportKey::from_seed("audit-2027", &SecretSlice::from(vec![seed; 32])).expect("key")
    }

    fn event(job: JobId, seq: u64) -> AuditEvent {
        AuditEvent {
            seq,
            job: Some(job),
            tenant: TenantId::default(),
            at: OffsetDateTime::UNIX_EPOCH,
            action: AuditAction::JobCreated {
                kind: JobKind::Erase,
                external_ref: "ticket-1".to_owned(),
                deadline: None,
                region: None,
            },
        }
    }

    #[test]
    fn a_report_verifies_under_its_public_key_only() {
        let job = JobId::new();
        let signer = key(7);
        let report = audit_report(job, &[event(job, 1)], OffsetDateTime::UNIX_EPOCH, &signer)
            .expect("report");
        assert_eq!(report.key_id, "audit-2027");
        verify_report(&report.body, &report.signature, &signer.public_key()).expect("verifies");

        let json: serde_json::Value = serde_json::from_slice(&report.body).expect("json");
        assert_eq!(json["type"], "tabula-audit-report");
        assert_eq!(json["schema_version"], 1);
        assert_eq!(json["key_id"], "audit-2027");
        assert_eq!(json["events"][0]["action"], "job.created");

        let mut altered = report.body.clone();
        let last = altered.len() - 2;
        altered[last] ^= 1;
        assert!(matches!(
            verify_report(&altered, &report.signature, &signer.public_key()),
            Err(ReportError::Signature)
        ));
        assert!(matches!(
            verify_report(&report.body, &report.signature, &key(8).public_key()),
            Err(ReportError::Signature)
        ));
    }

    /// Pins RFC 8032's first Ed25519 test vector, so the signature is plain Ed25519 that any
    /// implementation checks.
    #[test]
    fn signing_is_plain_ed25519() {
        let seed = hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
        let key = ReportKey::from_seed("rfc8032", &SecretSlice::from(seed)).expect("key");
        assert_eq!(
            key.public_key().to_vec(),
            hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
        );
        let signature = key.signing.sign(b"").to_bytes();
        assert_eq!(
            signature.to_vec(),
            hex(concat!(
                "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155",
                "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
            ))
        );
    }

    #[test]
    fn events_of_another_job_and_bad_keys_are_refused() {
        let job = JobId::new();
        let other = JobId::new();
        assert!(matches!(
            audit_report(job, &[event(other, 1)], OffsetDateTime::UNIX_EPOCH, &key(1)),
            Err(ReportError::ForeignEvent(1))
        ));
        let short = ReportKey::from_seed("k", &SecretSlice::from(vec![0; 31]));
        assert_eq!(short.err(), Some(InvalidReportKey::Seed(31)));
        let text = ReportKey::from_base64("k", &SecretString::from("not base64!"));
        assert_eq!(text.err(), Some(InvalidReportKey::Encoding));
        let encoded = SecretString::from(" AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=\n");
        let decoded = ReportKey::from_base64("k", &encoded).expect("base64 seed");
        assert_eq!(decoded.public_key(), key(1).public_key());
        let id = ReportKey::from_seed("a b", &SecretSlice::from(vec![0; 32]));
        assert_eq!(id.err(), Some(InvalidReportKey::Id("a b".to_owned())));
        assert!(!format!("{:?}", key(1)).contains("signing"));
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("hex"))
            .collect()
    }
}
