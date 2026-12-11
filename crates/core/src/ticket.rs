//! Download tickets: short-lived, single-use bearer values that each allow one download of one
//! volume, and the store that keeps them.
//!
//! The store never sees a ticket, only its digest. [`TicketHasher`] computes the digest: plain
//! SHA-256 by default, or HMAC-SHA-256 under a server-side key so that a leaked table cannot be
//! checked against guessed tickets. A hasher holds one previous scheme next to the current one,
//! so tickets minted before a switch stay redeemable until they expire.

use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit as _, Mac as _};
use rand::RngExt as _;
use secrecy::{ExposeSecret as _, SecretBox, SecretString};
use sha2::{Digest as _, Sha256};
use time::OffsetDateTime;

use crate::artifact::DeliveryFormat;
use crate::id::{ArtifactId, JobId, SubjectRef};
use crate::keys::WrappedKey;
use crate::placement::StoreId;
use crate::store::StoreError;

/// Random bytes in a ticket.
const TICKET_BYTES: usize = 32;
/// Length of a ticket's text: unpadded base64url of [`TICKET_BYTES`].
const TICKET_LEN: usize = 43;
/// Length of a digest's text: lowercase hex of a SHA-256 output.
const DIGEST_LEN: usize = 64;
/// Shortest HMAC key accepted: the output size of SHA-256.
const MIN_KEY_BYTES: usize = 32;

/// A ticket as handed to the subject: 32 random bytes as unpadded base64url.
///
/// Its `Debug` output hides the value.
pub struct Ticket(SecretString);

/// A ticket that is not 43 characters of unpadded base64url.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("not a download ticket")]
pub struct InvalidTicket;

impl Ticket {
    /// A fresh ticket from the thread-local CSPRNG.
    #[must_use]
    pub fn generate() -> Self {
        let mut bytes = [0u8; TICKET_BYTES];
        rand::rng().fill(&mut bytes[..]);
        Self(SecretString::from(URL_SAFE_NO_PAD.encode(bytes)))
    }

    /// Parses a ticket a client presented. Checking the shape first keeps garbage away from the
    /// store.
    ///
    /// # Errors
    /// [`InvalidTicket`] unless `text` is exactly what [`Ticket::generate`] produces.
    pub fn parse(text: &str) -> Result<Self, InvalidTicket> {
        if text.len() != TICKET_LEN {
            return Err(InvalidTicket);
        }
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| InvalidTicket)?;
        if bytes.len() != TICKET_BYTES {
            return Err(InvalidTicket);
        }
        Ok(Self(SecretString::from(text.to_owned())))
    }

    /// The ticket's text, to hand to the subject.
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.expose_secret()
    }
}

impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Ticket(..)")
    }
}

/// What the store keeps of a ticket: 64 lowercase hex characters.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TicketDigest(String);

/// A digest that is not 64 lowercase hex characters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a ticket digest is 64 lowercase hex characters")]
pub struct InvalidTicketDigest;

impl TicketDigest {
    /// Wraps a digest computed elsewhere, such as one read back from the store.
    ///
    /// # Errors
    /// [`InvalidTicketDigest`] unless `hex` is 64 lowercase hex characters.
    pub fn new(hex: impl Into<String>) -> Result<Self, InvalidTicketDigest> {
        let hex = hex.into();
        let valid = hex.len() == DIGEST_LEN
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if valid {
            Ok(Self(hex))
        } else {
            Err(InvalidTicketDigest)
        }
    }

    /// The digest's text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn of(bytes: &[u8]) -> Self {
        Self(
            bytes
                .iter()
                .fold(String::with_capacity(DIGEST_LEN), |mut out, b| {
                    use std::fmt::Write as _;
                    let _ = write!(out, "{b:02x}");
                    out
                }),
        )
    }
}

/// How a ticket becomes its digest.
pub enum TicketScheme {
    /// Plain SHA-256: tickets are 256-bit random values, so a leaked digest cannot be reversed.
    Sha256,
    /// HMAC-SHA-256 under a server-side key: a leaked table is useless without the key too.
    HmacSha256(SecretBox<[u8]>),
}

/// An HMAC key shorter than 32 bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a ticket HMAC key needs at least {MIN_KEY_BYTES} bytes, got {0}")]
#[non_exhaustive]
pub struct ShortTicketKey(pub usize);

impl TicketScheme {
    /// HMAC-SHA-256 under `key`.
    ///
    /// # Errors
    /// [`ShortTicketKey`] when `key` has fewer than 32 bytes.
    pub fn hmac(key: SecretBox<[u8]>) -> Result<Self, ShortTicketKey> {
        let len = key.expose_secret().len();
        if len < MIN_KEY_BYTES {
            return Err(ShortTicketKey(len));
        }
        Ok(Self::HmacSha256(key))
    }

    fn digest(&self, ticket: &Ticket) -> TicketDigest {
        let text = ticket.expose().as_bytes();
        match self {
            Self::Sha256 => TicketDigest::of(&Sha256::digest(text)),
            Self::HmacSha256(key) => {
                // `new_from_slice` accepts any key length for HMAC; the length is checked above.
                let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key.expose_secret()) else {
                    unreachable!("HMAC takes keys of any length")
                };
                mac.update(text);
                TicketDigest::of(&mac.finalize().into_bytes())
            }
        }
    }
}

impl std::fmt::Debug for TicketScheme {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Sha256 => "Sha256",
            Self::HmacSha256(_) => "HmacSha256(..)",
        })
    }
}

/// Mints and redeems tickets through a [`TicketStore`], keeping the ticket itself out of it.
///
/// Mints under the current scheme; redeems under the current one, then the previous one. Keep
/// a previous scheme for at least the longest ticket lifetime after switching.
#[derive(Debug)]
pub struct TicketHasher {
    current: TicketScheme,
    previous: Option<TicketScheme>,
}

impl Default for TicketHasher {
    fn default() -> Self {
        Self::new(TicketScheme::Sha256, None)
    }
}

/// Outcome of [`TicketHasher::mint`].
#[derive(Debug)]
pub enum Minted {
    /// The ticket to hand to the subject.
    Ticket(Ticket),
    /// The subject has no such job or volume.
    NotFound,
    /// The volume is purged, expired or out of downloads.
    Unavailable,
}

impl TicketHasher {
    /// A hasher minting under `current` and also redeeming under `previous`.
    #[must_use]
    pub const fn new(current: TicketScheme, previous: Option<TicketScheme>) -> Self {
        Self { current, previous }
    }

    /// The digest a ticket is minted under.
    #[must_use]
    pub fn digest(&self, ticket: &Ticket) -> TicketDigest {
        self.current.digest(ticket)
    }

    /// Mints a ticket for one volume of one of `subject`'s jobs, valid for `ttl`.
    ///
    /// # Errors
    /// As [`TicketStore::mint_ticket`].
    pub async fn mint(
        &self,
        store: &dyn TicketStore,
        volume: VolumeRef<'_>,
        ttl: Duration,
        now: OffsetDateTime,
    ) -> Result<Minted, StoreError> {
        let ticket = Ticket::generate();
        let digest = self.digest(&ticket);
        Ok(
            match store
                .mint_ticket(volume.job, volume.volume, volume.subject, &digest, ttl, now)
                .await?
            {
                MintOutcome::Minted => Minted::Ticket(ticket),
                MintOutcome::NotFound => Minted::NotFound,
                MintOutcome::Unavailable => Minted::Unavailable,
            },
        )
    }

    /// Redeems `ticket`: consumes it and counts one download. `None` when no ticket matches, it
    /// expired, or its volume is no longer available.
    ///
    /// # Errors
    /// As [`TicketStore::redeem_ticket`].
    pub async fn redeem(
        &self,
        store: &dyn TicketStore,
        ticket: &Ticket,
        now: OffsetDateTime,
    ) -> Result<Option<DownloadGrant>, StoreError> {
        if let Some(grant) = store.redeem_ticket(&self.digest(ticket), now).await? {
            return Ok(Some(grant));
        }
        match &self.previous {
            Some(previous) => store.redeem_ticket(&previous.digest(ticket), now).await,
            None => Ok(None),
        }
    }
}

/// One volume of one of a subject's jobs, as a ticket names it.
#[derive(Clone, Copy, Debug)]
pub struct VolumeRef<'a> {
    /// The job.
    pub job: JobId,
    /// Its volume number, from 1.
    pub volume: u32,
    /// The subject the job must belong to.
    pub subject: &'a SubjectRef,
}

/// Outcome of [`TicketStore::mint_ticket`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MintOutcome {
    /// The ticket is stored.
    Minted,
    /// The subject has no such job or volume.
    NotFound,
    /// The volume is purged, expired or out of downloads.
    Unavailable,
}

/// A redeemed ticket: the right to one download of one volume.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadGrant {
    /// The artifact.
    pub artifact: ArtifactId,
    /// The job it belongs to.
    pub job: JobId,
    /// Its volume number.
    pub volume: u32,
    /// The subject the ticket was minted for.
    pub subject: SubjectRef,
    /// The store holding the sealed volume.
    pub store: StoreId,
    /// Where the volume is stored.
    pub blob_key: String,
    /// How the volume is packaged, which decides how it is served.
    pub format: DeliveryFormat,
    /// The key that opens it, wrapped (see [`NewArtifact::wrapped_key`](crate::NewArtifact)).
    pub wrapped_key: WrappedKey,
    /// Lowercase hex sha256 of the archive the subject receives.
    pub sha256: String,
    /// Size of the archive the subject receives, in bytes.
    pub bytes: u64,
}

/// A volume that can still be downloaded, with what a host needs to tell the subject how to open
/// it: the password of a [`DeliveryFormat::AesZip`] volume is unwrapped from `wrapped_key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deliverable {
    /// The artifact.
    pub artifact: ArtifactId,
    /// Its volume number.
    pub volume: u32,
    /// How it is packaged.
    pub format: DeliveryFormat,
    /// Its wrapped key.
    pub wrapped_key: WrappedKey,
}

/// What a subject is told about a volume they can still download. The fields a store cannot
/// fill are `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VolumeDetails {
    /// Its volume number.
    pub volume: u32,
    /// How it is packaged.
    pub format: DeliveryFormat,
    /// Size of the archive the subject receives, in bytes.
    pub bytes: Option<u64>,
    /// Lowercase hex sha256 of that archive.
    pub sha256: Option<String>,
    /// When it stops being downloadable.
    pub expires_at: Option<OffsetDateTime>,
    /// Downloads left before it is used up.
    pub downloads_left: Option<u32>,
}

impl VolumeDetails {
    /// Volume `volume` in `format`, with nothing else known.
    #[must_use]
    pub const fn new(volume: u32, format: DeliveryFormat) -> Self {
        Self {
            volume,
            format,
            bytes: None,
            sha256: None,
            expires_at: None,
            downloads_left: None,
        }
    }
}

/// Where download tickets are kept, by digest. [`TicketHasher`] is the usual way to call it.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when the backing store fails and
/// [`StoreError::Corrupt`] when a stored value does not parse.
#[async_trait]
pub trait TicketStore: Send + Sync {
    /// Stores a ticket for volume `volume` of `job`, which must belong to `subject`, valid for
    /// `ttl`. Expired tickets may be cleared on the way.
    ///
    /// # Errors
    /// Also [`StoreError::Corrupt`] when `ttl` is too long to add to `now`.
    async fn mint_ticket(
        &self,
        job: JobId,
        volume: u32,
        subject: &SubjectRef,
        digest: &TicketDigest,
        ttl: Duration,
        now: OffsetDateTime,
    ) -> Result<MintOutcome, StoreError>;

    /// Consumes the ticket with this digest and counts one download. `None` when there is no
    /// such ticket, it expired, or its volume is no longer available; the ticket is spent either
    /// way. Of two concurrent redemptions of one ticket, at most one gets a grant.
    async fn redeem_ticket(
        &self,
        digest: &TicketDigest,
        now: OffsetDateTime,
    ) -> Result<Option<DownloadGrant>, StoreError>;

    /// The volume `volume` names, while it can still be downloaded: belonging to the subject, not
    /// purged, not expired and with downloads left. `None` otherwise, as
    /// [`mint_ticket`](Self::mint_ticket) would refuse it. Counts no download.
    async fn deliverable(
        &self,
        volume: VolumeRef<'_>,
        now: OffsetDateTime,
    ) -> Result<Option<Deliverable>, StoreError>;

    /// Every volume of `job` that can still be downloaded, by volume number, as
    /// [`deliverable`](Self::deliverable) would return each. Empty when the job does not belong
    /// to `subject`.
    async fn deliverables(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<Deliverable>, StoreError>;

    /// Deletes every unspent ticket of `subject`, for a host that ends the sessions they were
    /// minted from.
    async fn void_tickets(&self, subject: &SubjectRef) -> Result<(), StoreError>;

    /// Gives back the download a redemption counted, for a volume that then could not be opened.
    /// The ticket stays spent.
    async fn refund_download(&self, artifact: ArtifactId) -> Result<(), StoreError>;

    /// Every volume of `job` that can still be downloaded, by volume number, as
    /// [`deliverables`](Self::deliverables) lists them, with what the subject is told about each.
    ///
    /// Provided so that stores written against 1.1 keep compiling; the default fills only the
    /// volume and format. The stores in this repository fill every field.
    async fn volume_details(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<VolumeDetails>, StoreError> {
        Ok(self
            .deliverables(job, subject, now)
            .await?
            .into_iter()
            .map(|d| VolumeDetails::new(d.volume, d.format))
            .collect())
    }

    /// Purges the volumes of `job`, a succeeded export, at the subject's request: its tickets are
    /// deleted, its keys dropped so no grant opens it, and its delivery withdrawn; the sweeper
    /// deletes the blobs. Any other job is left alone, so a failed export can still be retried
    /// and delivered. Returns how many volumes were purged.
    ///
    /// Provided so that stores written against 1.1 keep compiling; the default purges nothing
    /// and returns 0. The stores in this repository implement it.
    async fn purge_volumes(&self, job: JobId, now: OffsetDateTime) -> Result<u64, StoreError> {
        let _ = (job, now);
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store written against 1.1: it lists deliverables and relies on the provided methods.
    struct OldStore;

    #[async_trait]
    impl TicketStore for OldStore {
        async fn mint_ticket(
            &self,
            _: JobId,
            _: u32,
            _: &SubjectRef,
            _: &TicketDigest,
            _: Duration,
            _: OffsetDateTime,
        ) -> Result<MintOutcome, StoreError> {
            unreachable!("not called")
        }

        async fn redeem_ticket(
            &self,
            _: &TicketDigest,
            _: OffsetDateTime,
        ) -> Result<Option<DownloadGrant>, StoreError> {
            unreachable!("not called")
        }

        async fn deliverable(
            &self,
            _: VolumeRef<'_>,
            _: OffsetDateTime,
        ) -> Result<Option<Deliverable>, StoreError> {
            unreachable!("not called")
        }

        async fn deliverables(
            &self,
            _: JobId,
            _: &SubjectRef,
            _: OffsetDateTime,
        ) -> Result<Vec<Deliverable>, StoreError> {
            Ok(vec![Deliverable {
                artifact: ArtifactId::new(),
                volume: 2,
                format: DeliveryFormat::AesZip,
                wrapped_key: WrappedKey {
                    key_id: "k".to_owned(),
                    bytes: Vec::new(),
                },
            }])
        }

        async fn void_tickets(&self, _: &SubjectRef) -> Result<(), StoreError> {
            unreachable!("not called")
        }

        async fn refund_download(&self, _: ArtifactId) -> Result<(), StoreError> {
            unreachable!("not called")
        }
    }

    /// Polls a future that never waits, as the provided methods over `OldStore` do.
    fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("the future waited"),
        }
    }

    #[test]
    fn an_older_store_offers_volumes_without_details_and_purges_nothing() {
        let subject = SubjectRef::new("s").expect("subject");
        let details =
            ready(OldStore.volume_details(JobId::new(), &subject, OffsetDateTime::UNIX_EPOCH))
                .expect("details");
        assert_eq!(details, [VolumeDetails::new(2, DeliveryFormat::AesZip)]);
        assert_eq!(
            ready(OldStore.purge_volumes(JobId::new(), OffsetDateTime::UNIX_EPOCH)).expect("purge"),
            0
        );
    }

    fn key(byte: u8) -> SecretBox<[u8]> {
        SecretBox::new(vec![byte; 32].into_boxed_slice())
    }

    #[test]
    fn a_generated_ticket_parses_back() {
        let ticket = Ticket::generate();
        assert_eq!(ticket.expose().len(), TICKET_LEN);
        let parsed = Ticket::parse(ticket.expose()).expect("parses");
        assert_eq!(parsed.expose(), ticket.expose());
        assert_ne!(Ticket::generate().expose(), ticket.expose());
    }

    #[test]
    fn malformed_tickets_are_refused() {
        let good = Ticket::generate();
        let cases = [
            String::new(),
            good.expose()[1..].to_owned(),
            format!("{}A", good.expose()),
            format!("{}=", &good.expose()[1..]),
            "!".repeat(TICKET_LEN),
        ];
        // Cases are named by index: they are derived from a live ticket, which stays out of
        // test output.
        for (case, bad) in cases.iter().enumerate() {
            assert_eq!(Ticket::parse(bad).err(), Some(InvalidTicket), "case {case}");
        }
    }

    #[test]
    fn a_ticket_does_not_show_in_debug_output() {
        let ticket = Ticket::generate();
        assert!(!format!("{ticket:?}").contains(ticket.expose()));
    }

    #[test]
    fn sha256_digests_match_a_known_value() {
        let ticket = Ticket::parse(&"A".repeat(TICKET_LEN)).expect("ticket");
        assert_eq!(
            TicketHasher::default().digest(&ticket).as_str(),
            TicketDigest::of(&Sha256::digest("A".repeat(TICKET_LEN))).as_str()
        );
    }

    #[test]
    fn schemes_and_keys_give_different_digests() {
        let ticket = Ticket::generate();
        let plain = TicketScheme::Sha256.digest(&ticket);
        let keyed = TicketScheme::hmac(key(1)).expect("key").digest(&ticket);
        let other = TicketScheme::hmac(key(2)).expect("key").digest(&ticket);
        assert_ne!(plain, keyed);
        assert_ne!(keyed, other);
        for digest in [plain, keyed, other] {
            assert_eq!(TicketDigest::new(digest.as_str()), Ok(digest));
        }
    }

    #[test]
    fn a_short_hmac_key_is_refused() {
        let short = SecretBox::new(vec![1u8; 31].into_boxed_slice());
        assert_eq!(TicketScheme::hmac(short).err(), Some(ShortTicketKey(31)));
    }

    #[test]
    fn digests_are_lowercase_hex_of_the_right_length() {
        assert!(TicketDigest::new("a".repeat(64)).is_ok());
        for bad in [
            "A".repeat(64),
            "a".repeat(63),
            "g".repeat(64),
            String::new(),
        ] {
            assert_eq!(TicketDigest::new(bad), Err(InvalidTicketDigest));
        }
    }
}
