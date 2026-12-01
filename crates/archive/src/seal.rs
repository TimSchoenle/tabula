//! Chunked AES-256-GCM in STREAM form: sealing a volume as it is written, opening it as it is
//! read.
//!
//! A sealed volume is a random 7-byte nonce prefix followed by 64 KiB chunks, each with its tag.
//! Chunk `i` uses the nonce `prefix || i as u32 BE || last-chunk flag`, so a dropped, repeated,
//! reordered or missing chunk fails to authenticate, and the associated data is the artifact id
//! and volume number, so a chunk does not open in another volume.

use std::io;

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead as _, Nonce, Payload};
use bytes::{Bytes, BytesMut};
use dsr_core::{ArtifactId, BlobError, BlobKey, BlobStore, ByteStream, KeyProvider, WrappedKey};
use futures::{StreamExt as _, stream};
use rand::RngExt as _;
use secrecy::SecretSlice;

use crate::keys::{WrongKeyLength, cipher_for};
use crate::metrics::DOWNLOADS;

/// Plaintext bytes per chunk.
const CHUNK: usize = 64 * 1024;
const TAG: usize = 16;
const SEALED_CHUNK: usize = CHUNK + TAG;
const PREFIX: usize = 7;

/// The associated data binding a volume's chunks and its wrapped key to it.
pub(crate) fn context(artifact: ArtifactId, volume: u32) -> [u8; 20] {
    let mut aad = [0u8; 20];
    aad[..16].copy_from_slice(artifact.as_uuid().as_bytes());
    aad[16..].copy_from_slice(&volume.to_be_bytes());
    aad
}

/// Size of a sealed volume holding `plaintext` bytes.
pub(crate) fn sealed_len(plaintext: u64) -> u64 {
    let chunk = u64::try_from(CHUNK).unwrap_or(u64::MAX);
    let tag = u64::try_from(TAG).unwrap_or(u64::MAX);
    let prefix = u64::try_from(PREFIX).unwrap_or(u64::MAX);
    let chunks = plaintext.div_ceil(chunk).max(1);
    plaintext
        .saturating_add(chunks.saturating_mul(tag))
        .saturating_add(prefix)
}

/// Whether a chunk ends its volume, the last byte of its nonce.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Inner,
    Last,
}

/// The STREAM state shared by both directions.
struct Framing {
    cipher: Aes256Gcm,
    aad: [u8; 20],
    prefix: [u8; PREFIX],
    /// `None` once the counter space is used up, so no nonce can repeat.
    counter: Option<u32>,
}

impl Framing {
    fn next_nonce(&mut self, position: Position) -> io::Result<Nonce<Aes256Gcm>> {
        let counter = self
            .counter
            .ok_or_else(|| io::Error::other("the volume has too many chunks"))?;
        self.counter = counter.checked_add(1);
        let [p0, p1, p2, p3, p4, p5, p6] = self.prefix;
        let [c0, c1, c2, c3] = counter.to_be_bytes();
        let last = u8::from(position == Position::Last);
        Ok([p0, p1, p2, p3, p4, p5, p6, c0, c1, c2, c3, last].into())
    }
}

/// Seals a plaintext fed in pieces of any size.
pub(crate) struct Sealer {
    framing: Framing,
    buf: BytesMut,
    started: bool,
}

impl Sealer {
    pub(crate) fn new(
        data_key: &SecretSlice<u8>,
        artifact: ArtifactId,
        volume: u32,
    ) -> Result<Self, WrongKeyLength> {
        Ok(Self {
            framing: Framing {
                cipher: cipher_for(data_key)?,
                aad: context(artifact, volume),
                prefix: rand::rng().random(),
                counter: Some(0),
            },
            buf: BytesMut::new(),
            started: false,
        })
    }

    /// Adds plaintext, appending every chunk that is complete to `out`.
    pub(crate) fn push(&mut self, data: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        self.buf.extend_from_slice(data);
        // Strictly more than a chunk: a full chunk may turn out to be the last one.
        while self.buf.len() > CHUNK {
            let chunk = self.buf.split_to(CHUNK);
            self.seal(&chunk, Position::Inner, out)?;
        }
        Ok(())
    }

    /// Seals what is left as the last chunk.
    pub(crate) fn finish(mut self, out: &mut Vec<u8>) -> io::Result<()> {
        let chunk = std::mem::take(&mut self.buf);
        self.seal(&chunk, Position::Last, out)
    }

    fn seal(&mut self, chunk: &[u8], position: Position, out: &mut Vec<u8>) -> io::Result<()> {
        if !self.started {
            out.extend_from_slice(&self.framing.prefix);
            self.started = true;
        }
        let nonce = self.framing.next_nonce(position)?;
        let payload = Payload {
            msg: chunk,
            aad: &self.framing.aad,
        };
        let sealed = self
            .framing
            .cipher
            .encrypt(&nonce, payload)
            .map_err(|_| io::Error::other("a chunk could not be sealed"))?;
        out.extend_from_slice(&sealed);
        Ok(())
    }
}

/// What is stored about a sealed volume and needed to open it.
#[derive(Clone, Debug)]
pub struct SealedVolume {
    /// The artifact the ciphertext is bound to.
    pub artifact: ArtifactId,
    /// Its volume number, bound as well.
    pub volume: u32,
    /// Where the sealed bytes are.
    pub blob_key: String,
    /// The key that opens them.
    pub wrapped_key: WrappedKey,
    /// Plaintext size in bytes.
    pub bytes: u64,
}

/// Failure to open a sealed volume before any of it was produced.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The blob could not be read, or is missing.
    #[error(transparent)]
    Blob(#[from] BlobError),
    /// No configured key opens the volume.
    #[error("no configured key opens the volume")]
    Key,
    /// The volume was altered, or is not the one the record describes.
    #[error("the sealed volume does not authenticate")]
    Tampered,
}

/// Opens a sealed volume and returns its plaintext.
///
/// The first chunk is authenticated before this returns, so a wrong key or a replaced blob is an
/// error rather than a response that breaks off. A later chunk that fails ends the stream with an
/// error; the caller must not present what came before it as complete.
///
/// # Errors
/// [`OpenError`] when the blob is missing, no key opens it, its size is not the recorded one, or
/// its first chunk does not authenticate.
pub async fn open_volume(
    blobs: &dyn BlobStore,
    keys: &dyn KeyProvider,
    sealed: &SealedVolume,
) -> Result<ByteStream, OpenError> {
    let data_key = keys
        .unwrap(
            &sealed.wrapped_key,
            &context(sealed.artifact, sealed.volume),
        )
        .map_err(|_| OpenError::Key)?;
    let key = BlobKey::new(sealed.blob_key.clone()).map_err(BlobError::from)?;
    let meta = blobs
        .head(&key)
        .await?
        .ok_or_else(|| BlobError::NotFound(sealed.blob_key.clone()))?;
    if meta.bytes != sealed_len(sealed.bytes) {
        return Err(OpenError::Tampered);
    }
    let body = blobs.get_stream(&key).await?;
    let mut plain = open_stream(body, &data_key, sealed.artifact, sealed.volume)
        .map_err(|WrongKeyLength| OpenError::Key)?;
    let first = match plain.next().await {
        Some(Ok(first)) => first,
        // A disk error is not an integrity incident.
        Some(Err(err)) if err.kind() != io::ErrorKind::InvalidData => {
            return Err(BlobError::from(err).into());
        }
        Some(Err(_)) | None => return Err(OpenError::Tampered),
    };
    ::metrics::counter!(DOWNLOADS).increment(1);
    Ok(Box::pin(
        stream::once(async move { Ok(first) }).chain(plain),
    ))
}

struct Opener {
    framing: Framing,
    body: ByteStream,
    buf: BytesMut,
    prefix_read: bool,
    done: bool,
}

/// Authenticates and decrypts `body` chunk by chunk.
fn open_stream(
    body: ByteStream,
    data_key: &SecretSlice<u8>,
    artifact: ArtifactId,
    volume: u32,
) -> Result<ByteStream, WrongKeyLength> {
    let opener = Opener {
        framing: Framing {
            cipher: cipher_for(data_key)?,
            aad: context(artifact, volume),
            prefix: [0; PREFIX],
            counter: Some(0),
        },
        body,
        buf: BytesMut::new(),
        prefix_read: false,
        done: false,
    };
    Ok(Box::pin(stream::unfold(opener, |mut opener| async move {
        if opener.done {
            return None;
        }
        let item = opener.next_chunk().await;
        // Nothing follows a chunk that failed: later chunks must not reach the reader.
        opener.done |= item.is_err();
        Some((item, opener))
    })))
}

impl Opener {
    async fn next_chunk(&mut self) -> io::Result<Bytes> {
        if !self.prefix_read {
            self.fill(PREFIX).await?;
            if self.buf.len() < PREFIX {
                return Err(tampered());
            }
            let prefix = self.buf.split_to(PREFIX);
            self.framing.prefix.copy_from_slice(&prefix);
            self.prefix_read = true;
        }
        // One byte past the chunk tells whether another follows.
        self.fill(SEALED_CHUNK + 1).await?;
        let (chunk, position) = if self.buf.len() <= SEALED_CHUNK {
            self.done = true;
            (std::mem::take(&mut self.buf), Position::Last)
        } else {
            (self.buf.split_to(SEALED_CHUNK), Position::Inner)
        };
        let nonce = self.framing.next_nonce(position)?;
        let payload = Payload {
            msg: &chunk,
            aad: &self.framing.aad,
        };
        let opened = self.framing.cipher.decrypt(&nonce, payload);
        opened.map(Bytes::from).map_err(|_| tampered())
    }

    /// Reads until the buffer holds `len` bytes or the body ends.
    async fn fill(&mut self, len: usize) -> io::Result<()> {
        while self.buf.len() < len {
            match self.body.next().await {
                Some(bytes) => self.buf.extend_from_slice(&bytes?),
                None => break,
            }
        }
        Ok(())
    }
}

fn tampered() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "the sealed volume does not authenticate",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::generate_data_key;

    fn seal(key: &SecretSlice<u8>, id: ArtifactId, volume: u32, plain: &[u8]) -> Vec<u8> {
        let mut sealer = Sealer::new(key, id, volume).expect("sealer");
        let mut out = Vec::new();
        for piece in plain.chunks(10_007) {
            sealer.push(piece, &mut out).expect("push");
        }
        sealer.finish(&mut out).expect("finish");
        out
    }

    async fn open(
        key: &SecretSlice<u8>,
        id: ArtifactId,
        volume: u32,
        sealed: &[u8],
    ) -> io::Result<Vec<u8>> {
        let pieces: Vec<io::Result<Bytes>> = sealed
            .chunks(9_973)
            .map(|c| Ok(Bytes::copy_from_slice(c)))
            .collect();
        let mut plain =
            open_stream(Box::pin(stream::iter(pieces)), key, id, volume).expect("key length");
        let mut out = Vec::new();
        while let Some(chunk) = plain.next().await {
            out.extend_from_slice(&chunk?);
        }
        Ok(out)
    }

    fn plaintext(len: usize) -> Vec<u8> {
        (0..=250u8).cycle().take(len).collect()
    }

    #[tokio::test]
    async fn every_chunk_boundary_round_trips() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        for len in [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK, 3 * CHUNK + 17] {
            let plain = plaintext(len);
            let sealed = seal(&key, id, 1, &plain);
            let expected = sealed_len(u64::try_from(len).expect("len"));
            assert_eq!(u64::try_from(sealed.len()).expect("len"), expected);
            assert_eq!(open(&key, id, 1, &sealed).await.expect("opens"), plain);
        }
    }

    /// Pins tampering with stored ciphertext: any flipped byte, in the nonce prefix, a chunk or a
    /// tag, must fail the read.
    #[tokio::test]
    async fn one_flipped_byte_fails() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let sealed = seal(&key, id, 1, &plaintext(2 * CHUNK + 5));
        for at in [
            0,
            PREFIX,
            PREFIX + CHUNK,
            sealed.len() / 2,
            sealed.len() - 1,
        ] {
            let mut bad = sealed.clone();
            bad[at] ^= 1;
            assert!(open(&key, id, 1, &bad).await.is_err(), "byte {at}");
        }
    }

    /// Pins a truncated export that looks complete: cut exactly between two chunks, every
    /// remaining chunk still authenticates, and only the last-chunk flag gives the cut away.
    #[tokio::test]
    async fn truncation_at_a_chunk_boundary_fails() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let sealed = seal(&key, id, 1, &plaintext(3 * CHUNK));
        for chunks in 0..3 {
            let cut = &sealed[..PREFIX + chunks * SEALED_CHUNK];
            assert!(open(&key, id, 1, cut).await.is_err(), "{chunks} chunks");
        }
    }

    /// Pins rearranging stored chunks: the counter in the nonce fixes each chunk's position.
    #[tokio::test]
    async fn reordered_or_repeated_chunks_fail() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let sealed = seal(&key, id, 1, &plaintext(4 * CHUNK));
        let chunk = |i: usize| &sealed[PREFIX + i * SEALED_CHUNK..][..SEALED_CHUNK];
        for order in [[1, 0, 2, 3], [0, 0, 2, 3]] {
            let mut bad = sealed[..PREFIX].to_vec();
            for i in order {
                bad.extend_from_slice(chunk(i));
            }
            assert!(open(&key, id, 1, &bad).await.is_err(), "{order:?}");
        }
    }

    /// Pins serving one volume's chunks as another's. Same key and nonce prefix, so only the
    /// associated data can tell the two volumes apart.
    #[tokio::test]
    async fn a_chunk_from_another_volume_fails() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let sealed = seal(&key, id, 1, &plaintext(2 * CHUNK));
        assert!(open(&key, id, 2, &sealed).await.is_err());
        assert!(open(&key, ArtifactId::new(), 1, &sealed).await.is_err());
    }

    /// Pins data continuing past a failure: after a chunk that does not authenticate, the stream
    /// must end instead of yielding the chunks behind it.
    #[tokio::test]
    async fn nothing_follows_a_failed_chunk() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let mut sealed = seal(&key, id, 1, &plaintext(3 * CHUNK));
        sealed[PREFIX + SEALED_CHUNK] ^= 1;
        let body: ByteStream = Box::pin(stream::iter([Ok(Bytes::from(sealed))]));
        let mut plain = open_stream(body, &key, id, 1).expect("key length");
        assert!(plain.next().await.expect("first chunk").is_ok());
        assert!(plain.next().await.expect("second chunk").is_err());
        assert!(plain.next().await.is_none());
    }

    /// Pins the nonce layout: a volume sealed before a change to it must still open afterwards.
    #[test]
    fn the_nonce_is_prefix_counter_and_flag() {
        let mut framing = Framing {
            cipher: cipher_for(&generate_data_key()).expect("cipher"),
            aad: [0; 20],
            prefix: [1, 2, 3, 4, 5, 6, 7],
            counter: Some(0x0809_0a0b),
        };
        let inner = framing.next_nonce(Position::Inner).expect("nonce");
        assert_eq!(inner[..], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 0]);
        let last = framing.next_nonce(Position::Last).expect("nonce");
        assert_eq!(last[..], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 1]);
    }

    /// Pins nonce reuse: the counter must run out instead of wrapping to a nonce already used.
    #[test]
    fn the_counter_never_wraps() {
        let mut framing = Framing {
            cipher: cipher_for(&generate_data_key()).expect("cipher"),
            aad: [0; 20],
            prefix: [0; PREFIX],
            counter: Some(u32::MAX),
        };
        assert!(framing.next_nonce(Position::Inner).is_ok());
        assert!(framing.next_nonce(Position::Inner).is_err());
    }
}
