//! Chunked AES-256-GCM in STREAM form: sealing a volume as it is written, opening it as it is
//! read.
//!
//! A sealed volume (format 1) is a 5-byte header, `TBLV` and the format version, then a random
//! 7-byte nonce prefix, then 64 KiB chunks, each with its tag. Chunk `i` uses the nonce
//! `prefix || i as u32 BE || last-chunk flag`, so a dropped, repeated, reordered or missing chunk
//! fails to authenticate. The associated data is the header, the artifact id and the volume
//! number, so a chunk opens neither under another format nor in another volume.
//!
//! Volumes written before the header existed, by the engine's predecessor in its first host, are
//! still opened. They are told apart by size alone, which the artifact record fixes: the header
//! makes a volume exactly `HEADER` bytes longer than an unversioned one of the same plaintext.

use std::io;

use aead_stream::{NewStream as _, StreamBE32, StreamPrimitive as _};
use aes_gcm::Aes256Gcm;
use aes_gcm::aead::Payload;
use bytes::{Bytes, BytesMut};
use futures::{StreamExt as _, TryStreamExt as _, stream};
use rand::RngExt as _;
use secrecy::SecretSlice;
use tabula_core::{ArtifactId, BlobError, BlobKey, BlobStore, ByteStream, KeyProvider, WrappedKey};

use crate::keys::{WrongKeyLength, cipher_for};
use crate::metrics::DOWNLOADS;

/// Plaintext bytes per chunk.
const CHUNK: usize = 64 * 1024;
const TAG: usize = 16;
const SEALED_CHUNK: usize = CHUNK + TAG;
const PREFIX: usize = 7;
/// Leads every volume since format 1.
const MAGIC: [u8; 4] = *b"TBLV";
/// The format this crate writes. A reader refuses any other, so a later format is never misread.
const VERSION: u8 = 1;
const HEADER: usize = MAGIC.len() + 1;

/// The layout of a sealed volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    /// No header, and the associated data is only the artifact and volume.
    Unversioned,
    /// The header above, bound into every chunk.
    V1,
}

impl Format {
    fn header_len(self) -> usize {
        match self {
            Self::Unversioned => 0,
            Self::V1 => HEADER,
        }
    }

    fn header() -> [u8; HEADER] {
        let mut header = [0u8; HEADER];
        header[..MAGIC.len()].copy_from_slice(&MAGIC);
        header[MAGIC.len()] = VERSION;
        header
    }

    /// The associated data of every chunk of a volume.
    fn aad(self, artifact: ArtifactId, volume: u32) -> Vec<u8> {
        self.aad_for(&context(artifact, volume))
    }

    /// The associated data of every chunk of a stream bound to `binding`.
    fn aad_for(self, binding: &[u8]) -> Vec<u8> {
        let mut aad = Vec::with_capacity(HEADER + binding.len());
        if self == Self::V1 {
            aad.extend_from_slice(&Self::header());
        }
        aad.extend_from_slice(binding);
        aad
    }

    /// The format of a stored volume of `stored` bytes holding `plaintext` bytes, if either fits.
    fn of(stored: u64, plaintext: u64) -> Option<Self> {
        [Self::V1, Self::Unversioned]
            .into_iter()
            .find(|format| sealed_len_as(*format, plaintext) == stored)
    }
}

/// The associated data binding a volume's chunks and its wrapped key to it.
pub(crate) fn context(artifact: ArtifactId, volume: u32) -> [u8; 20] {
    let mut aad = [0u8; 20];
    aad[..16].copy_from_slice(artifact.as_uuid().as_bytes());
    aad[16..].copy_from_slice(&volume.to_be_bytes());
    aad
}

/// Size of a volume this crate seals around `plaintext` bytes.
pub(crate) fn sealed_len(plaintext: u64) -> u64 {
    sealed_len_as(Format::V1, plaintext)
}

fn sealed_len_as(format: Format, plaintext: u64) -> u64 {
    let header = u64::try_from(format.header_len()).unwrap_or(u64::MAX);
    let chunk = u64::try_from(CHUNK).unwrap_or(u64::MAX);
    let tag = u64::try_from(TAG).unwrap_or(u64::MAX);
    let prefix = u64::try_from(PREFIX).unwrap_or(u64::MAX);
    let chunks = plaintext.div_ceil(chunk).max(1);
    plaintext
        .saturating_add(chunks.saturating_mul(tag))
        .saturating_add(prefix)
        .saturating_add(header)
}

/// Whether a chunk ends its volume, the last byte of its nonce.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Inner,
    Last,
}

/// The STREAM state shared by both directions.
///
/// The nonce layout, `prefix || counter as u32 BE || last-chunk flag`, is `aead-stream`'s
/// `StreamBE32`; what is kept here is only the position of the next chunk.
struct Framing {
    stream: StreamBE32<Aes256Gcm>,
    aad: Vec<u8>,
    /// `None` once the counter space is used up, so no nonce can repeat.
    counter: Option<u32>,
}

impl Framing {
    fn new(cipher: Aes256Gcm, prefix: [u8; PREFIX], aad: Vec<u8>, counter: u32) -> Self {
        Self {
            stream: StreamBE32::from_aead(cipher, &prefix.into()),
            aad,
            counter: Some(counter),
        }
    }

    /// The position of the next chunk, advancing past it.
    fn advance(&mut self) -> io::Result<u32> {
        let counter = self
            .counter
            .ok_or_else(|| io::Error::other("the volume has too many chunks"))?;
        self.counter = counter.checked_add(1);
        Ok(counter)
    }

    fn seal_next(&mut self, chunk: &[u8], position: Position) -> io::Result<Vec<u8>> {
        let counter = self.advance()?;
        let payload = Payload {
            msg: chunk,
            aad: &self.aad,
        };
        self.stream
            .encrypt(counter, position == Position::Last, payload)
            .map_err(|_| io::Error::other("a chunk could not be sealed"))
    }

    fn open_next(&mut self, chunk: &[u8], position: Position) -> io::Result<Bytes> {
        let counter = self.advance()?;
        let payload = Payload {
            msg: chunk,
            aad: &self.aad,
        };
        self.stream
            .decrypt(counter, position == Position::Last, payload)
            .map(Bytes::from)
            .map_err(|_| tampered())
    }
}

/// Seals a plaintext fed in pieces of any size.
pub(crate) struct Sealer {
    format: Format,
    framing: Framing,
    prefix: [u8; PREFIX],
    buf: BytesMut,
    started: bool,
}

impl Sealer {
    pub(crate) fn new(
        data_key: &SecretSlice<u8>,
        artifact: ArtifactId,
        volume: u32,
    ) -> Result<Self, WrongKeyLength> {
        Self::with_format(Format::V1, data_key, artifact, volume)
    }

    /// A sealer writing the format before the header existed, which only tests write.
    #[cfg(feature = "testing")]
    pub(crate) fn unversioned(
        data_key: &SecretSlice<u8>,
        artifact: ArtifactId,
        volume: u32,
    ) -> Result<Self, WrongKeyLength> {
        Self::with_format(Format::Unversioned, data_key, artifact, volume)
    }

    fn with_format(
        format: Format,
        data_key: &SecretSlice<u8>,
        artifact: ArtifactId,
        volume: u32,
    ) -> Result<Self, WrongKeyLength> {
        Self::bound(format, data_key, format.aad(artifact, volume))
    }

    /// A format-1 sealer whose chunks are bound to `binding` rather than to a volume.
    pub(crate) fn for_binding(
        data_key: &SecretSlice<u8>,
        binding: &[u8],
    ) -> Result<Self, WrongKeyLength> {
        Self::bound(Format::V1, data_key, Format::V1.aad_for(binding))
    }

    fn bound(
        format: Format,
        data_key: &SecretSlice<u8>,
        aad: Vec<u8>,
    ) -> Result<Self, WrongKeyLength> {
        let prefix: [u8; PREFIX] = rand::rng().random();
        Ok(Self {
            format,
            framing: Framing::new(cipher_for(data_key)?, prefix, aad, 0),
            prefix,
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
            if self.format == Format::V1 {
                out.extend_from_slice(&Format::header());
            }
            out.extend_from_slice(&self.prefix);
            self.started = true;
        }
        let sealed = self.framing.seal_next(chunk, position)?;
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
    /// Where the sealed bytes are, in the store recorded for the volume.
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
/// `blobs` is the store recorded for the volume: with several stores, the one
/// [`BlobStores::get`](tabula_core::BlobStores::get) returns for the grant's `store`.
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
    let format = Format::of(meta.bytes, sealed.bytes).ok_or(OpenError::Tampered)?;
    let body = blobs.get_stream(&key).await?;
    let mut plain = open_stream(body, format, &data_key, sealed.artifact, sealed.volume)
        .map_err(|WrongKeyLength| OpenError::Key)?;
    let first = match plain.next().await {
        Some(Ok(first)) => first,
        // A disk error is not an integrity incident.
        Some(Err(err)) if err.kind() != io::ErrorKind::InvalidData => {
            return Err(BlobError::from(err).into());
        }
        Some(Err(_)) | None => return Err(OpenError::Tampered),
    };
    crate::metrics::counter!(DOWNLOADS, "kind" => "full").increment(1);
    Ok(Box::pin(
        stream::once(async move { Ok(first) }).chain(plain),
    ))
}

/// Opens plaintext bytes `start..end` of a sealed volume, decrypting only the chunks that cover
/// them; `end` past the plaintext is clamped to it.
///
/// Chunks have a fixed size, so chunk `i` sits at a known offset and opens with counter `i`, and
/// only the volume's final chunk carries the last-chunk flag. Each chunk read is authenticated
/// whole before any of it is produced, and the first is authenticated before this returns.
///
/// # Errors
/// As [`open_volume`]; also [`OpenError::Tampered`] for an empty range, which no caller asks for.
pub async fn open_volume_range(
    blobs: &dyn BlobStore,
    keys: &dyn KeyProvider,
    sealed: &SealedVolume,
    start: u64,
    end: u64,
) -> Result<ByteStream, OpenError> {
    let end = end.min(sealed.bytes);
    if start >= end {
        return Err(OpenError::Tampered);
    }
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
    // The size fixes the format and the chunk count, and with it which chunk is the last.
    let format = Format::of(meta.bytes, sealed.bytes).ok_or(OpenError::Tampered)?;
    let chunk = u64::try_from(CHUNK).unwrap_or(u64::MAX);
    let sealed_chunk = u64::try_from(SEALED_CHUNK).unwrap_or(u64::MAX);
    let header_len = format.header_len();
    let lead = u64::try_from(header_len + PREFIX).unwrap_or(u64::MAX);
    let chunks = sealed.bytes.div_ceil(chunk).max(1);
    let first = start / chunk;
    let last = (end - 1) / chunk;
    let counter = u32::try_from(first).map_err(|_| OpenError::Tampered)?;

    let head: Vec<Bytes> = blobs
        .get_range(&key, 0, lead)
        .await?
        .try_collect()
        .await
        .map_err(BlobError::from)?;
    let head = head.concat();
    if head.len() != header_len + PREFIX
        || (format == Format::V1 && head[..HEADER] != Format::header())
    {
        return Err(OpenError::Tampered);
    }
    let mut prefix = [0u8; PREFIX];
    prefix.copy_from_slice(&head[header_len..]);

    let from = lead + first * sealed_chunk;
    let to = (lead + (last + 1) * sealed_chunk).min(meta.bytes);
    let body = blobs.get_range(&key, from, to).await?;
    let opener = RangeOpener {
        framing: Framing::new(
            cipher_for(&data_key).map_err(|WrongKeyLength| OpenError::Key)?,
            prefix,
            format.aad(sealed.artifact, sealed.volume),
            counter,
        ),
        body,
        buf: BytesMut::new(),
        index: first,
        last_index: chunks - 1,
        stop_after: last,
        done: false,
    };
    let plain = stream::unfold(opener, |mut opener| async move {
        if opener.done {
            return None;
        }
        let item = opener.next_chunk().await;
        opener.done |= item.is_err();
        Some((item, opener))
    });
    // Trims the partial chunks at either edge.
    let skip = start - first * chunk;
    let mut plain = tabula_core::slice_stream(Box::pin(plain), skip, skip + (end - start));
    let head = match plain.next().await {
        Some(Ok(head)) => head,
        Some(Err(err)) if err.kind() != io::ErrorKind::InvalidData => {
            return Err(BlobError::from(err).into());
        }
        Some(Err(_)) | None => return Err(OpenError::Tampered),
    };
    crate::metrics::counter!(DOWNLOADS, "kind" => "range").increment(1);
    Ok(Box::pin(stream::once(async move { Ok(head) }).chain(plain)))
}

/// Authenticates and decrypts the chunks of one range, whose positions are known in advance.
struct RangeOpener {
    framing: Framing,
    body: ByteStream,
    buf: BytesMut,
    index: u64,
    last_index: u64,
    stop_after: u64,
    done: bool,
}

impl RangeOpener {
    async fn next_chunk(&mut self) -> io::Result<Bytes> {
        let position = if self.index == self.last_index {
            Position::Last
        } else {
            Position::Inner
        };
        while self.buf.len() < SEALED_CHUNK {
            match self.body.next().await {
                Some(bytes) => self.buf.extend_from_slice(&bytes?),
                None => break,
            }
        }
        // Only the volume's last chunk may be short, and every chunk holds at least its tag.
        let short = self.buf.len() < SEALED_CHUNK;
        if self.buf.len() < TAG || (short && position != Position::Last) {
            return Err(tampered());
        }
        let take = self.buf.len().min(SEALED_CHUNK);
        let chunk = self.buf.split_to(take);
        let opened = self.framing.open_next(&chunk, position);
        self.done = self.index >= self.stop_after;
        self.index += 1;
        opened
    }
}

struct Opener {
    /// Until the nonce prefix is read, the cipher waiting for it.
    cipher: Option<Aes256Gcm>,
    /// Set once the nonce prefix is read.
    framing: Option<Framing>,
    format: Format,
    aad: Vec<u8>,
    body: ByteStream,
    buf: BytesMut,
    prefix_read: bool,
    done: bool,
}

/// Authenticates and decrypts `body` chunk by chunk.
fn open_stream(
    body: ByteStream,
    format: Format,
    data_key: &SecretSlice<u8>,
    artifact: ArtifactId,
    volume: u32,
) -> Result<ByteStream, WrongKeyLength> {
    open_bound(body, format, data_key, format.aad(artifact, volume))
}

/// Authenticates and decrypts a format-1 stream sealed by [`Sealer::for_binding`].
pub(crate) fn open_binding(
    body: ByteStream,
    data_key: &SecretSlice<u8>,
    binding: &[u8],
) -> Result<ByteStream, WrongKeyLength> {
    open_bound(body, Format::V1, data_key, Format::V1.aad_for(binding))
}

fn open_bound(
    body: ByteStream,
    format: Format,
    data_key: &SecretSlice<u8>,
    aad: Vec<u8>,
) -> Result<ByteStream, WrongKeyLength> {
    let opener = Opener {
        cipher: Some(cipher_for(data_key)?),
        framing: None,
        format,
        aad,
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
            let header_len = self.format.header_len();
            self.fill(header_len + PREFIX).await?;
            if self.buf.len() < header_len + PREFIX {
                return Err(tampered());
            }
            // Bound into the associated data as well; checked here so a volume of another
            // format fails before any chunk is tried.
            let header = self.buf.split_to(header_len);
            if self.format == Format::V1 && header[..] != Format::header() {
                return Err(tampered());
            }
            let mut prefix = [0u8; PREFIX];
            prefix.copy_from_slice(&self.buf.split_to(PREFIX));
            let cipher = self
                .cipher
                .take()
                .ok_or_else(|| io::Error::other("the volume's nonce prefix was read twice"))?;
            self.framing = Some(Framing::new(cipher, prefix, self.aad.clone(), 0));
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
        let framing = self
            .framing
            .as_mut()
            .ok_or_else(|| io::Error::other("a chunk was read before the nonce prefix"))?;
        framing.open_next(&chunk, position)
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

    /// What precedes the first chunk of a format-1 volume.
    const LEAD: usize = HEADER + PREFIX;

    fn seal(key: &SecretSlice<u8>, id: ArtifactId, volume: u32, plain: &[u8]) -> Vec<u8> {
        seal_as(Format::V1, key, id, volume, plain)
    }

    fn seal_as(
        format: Format,
        key: &SecretSlice<u8>,
        id: ArtifactId,
        volume: u32,
        plain: &[u8],
    ) -> Vec<u8> {
        let mut sealer = Sealer::with_format(format, key, id, volume).expect("sealer");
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
        let mut plain = open_stream(Box::pin(stream::iter(pieces)), Format::V1, key, id, volume)
            .expect("key length");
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
        for at in [0, LEAD, LEAD + CHUNK, sealed.len() / 2, sealed.len() - 1] {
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
            let cut = &sealed[..LEAD + chunks * SEALED_CHUNK];
            assert!(open(&key, id, 1, cut).await.is_err(), "{chunks} chunks");
        }
    }

    /// Pins rearranging stored chunks: the counter in the nonce fixes each chunk's position.
    #[tokio::test]
    async fn reordered_or_repeated_chunks_fail() {
        let key = generate_data_key();
        let id = ArtifactId::new();
        let sealed = seal(&key, id, 1, &plaintext(4 * CHUNK));
        let chunk = |i: usize| &sealed[LEAD + i * SEALED_CHUNK..][..SEALED_CHUNK];
        for order in [[1, 0, 2, 3], [0, 0, 2, 3]] {
            let mut bad = sealed[..LEAD].to_vec();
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
        sealed[LEAD + SEALED_CHUNK] ^= 1;
        let body: ByteStream = Box::pin(stream::iter([Ok(Bytes::from(sealed))]));
        let mut plain = open_stream(body, Format::V1, &key, id, 1).expect("key length");
        assert!(plain.next().await.expect("first chunk").is_ok());
        assert!(plain.next().await.expect("second chunk").is_err());
        assert!(plain.next().await.is_none());
    }

    /// A volume of `len` plaintext bytes sealed into a fresh filesystem store.
    async fn stored(
        len: usize,
    ) -> (
        tabula_blob::FsBlobStore,
        ScratchDir,
        SealedVolume,
        Vec<u8>,
        crate::AesKeyRing,
    ) {
        stored_as(Format::V1, len).await
    }

    async fn stored_as(
        format: Format,
        len: usize,
    ) -> (
        tabula_blob::FsBlobStore,
        ScratchDir,
        SealedVolume,
        Vec<u8>,
        crate::AesKeyRing,
    ) {
        let dir = ScratchDir(
            std::env::temp_dir().join(format!("tabula-seal-range-{}", uuid::Uuid::new_v4())),
        );
        let blobs = tabula_blob::FsBlobStore::new(&dir.0).expect("store");
        let keys = crate::keys::tests::ring("a", &[("a", 1)]);
        let id = ArtifactId::new();
        let data_key = generate_data_key();
        let plain = plaintext(len);
        let sealed_bytes = seal_as(format, &data_key, id, 3, &plain);
        let key = BlobKey::new("jobs/x/volume-3").expect("key");
        let body: ByteStream = Box::pin(stream::iter([Ok(Bytes::from(sealed_bytes))]));
        blobs.put_stream(&key, body).await.expect("put");
        let sealed = SealedVolume {
            artifact: id,
            volume: 3,
            blob_key: key.as_str().to_owned(),
            wrapped_key: keys.wrap(&data_key, &context(id, 3)).expect("wrap"),
            bytes: u64::try_from(len).expect("len"),
        };
        (blobs, dir, sealed, plain, keys)
    }

    struct ScratchDir(std::path::PathBuf);

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn read_range(
        blobs: &tabula_blob::FsBlobStore,
        keys: &crate::AesKeyRing,
        sealed: &SealedVolume,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>, String> {
        let mut body = open_volume_range(blobs, keys, sealed, start, end)
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        while let Some(chunk) = body.next().await {
            out.extend_from_slice(&chunk.map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    /// Every range comes back as exactly the matching slice of the plaintext: inside one chunk,
    /// across a chunk boundary, the final partial chunk, the whole volume, and an end past it.
    #[tokio::test]
    async fn a_range_is_the_matching_slice_of_the_plaintext() {
        let len = 3 * CHUNK + 1_000;
        let (blobs, _dir, sealed, plain, keys) = stored(len).await;
        let c = u64::try_from(CHUNK).expect("chunk");
        let total = u64::try_from(len).expect("len");
        for (start, end) in [
            (10, 20),
            (c - 5, c + 5),
            (c, 2 * c),
            (c - 1, 3 * c + 1),
            (3 * c + 10, total),
            (0, total),
            (total - 1, total + 50),
        ] {
            let got = read_range(&blobs, &keys, &sealed, start, end)
                .await
                .expect("range");
            let s = usize::try_from(start).expect("start");
            let e = usize::try_from(end.min(total)).expect("end");
            assert_eq!(got, plain[s..e], "range {start}..{end}");
        }
        let (blobs, _dir, small, plain, keys) = stored(100).await;
        assert_eq!(
            read_range(&blobs, &keys, &small, 50, 100)
                .await
                .expect("single chunk"),
            plain[50..]
        );
    }

    /// Pins a range read that skips authentication: a byte flipped inside the requested range
    /// must abort it, while a flip in a chunk the range does not cover is never read.
    #[tokio::test]
    async fn tampering_inside_the_range_aborts_it() {
        let (blobs, dir, sealed, plain, keys) = stored(3 * CHUNK + 7).await;
        let path = dir.0.join("jobs/x/volume-3");
        let mut bytes = std::fs::read(&path).expect("read");
        // A byte in the third chunk.
        bytes[LEAD + 2 * SEALED_CHUNK + 100] ^= 1;
        std::fs::write(&path, &bytes).expect("write");
        let c = u64::try_from(CHUNK).expect("chunk");
        assert!(
            read_range(&blobs, &keys, &sealed, 2 * c + 5, 2 * c + 50)
                .await
                .is_err()
        );
        assert!(
            read_range(&blobs, &keys, &sealed, c - 10, 3 * c)
                .await
                .is_err(),
            "the flip is in a later chunk of the range"
        );
        let untouched = read_range(&blobs, &keys, &sealed, 10, c + 10)
            .await
            .expect("chunks before the flip");
        assert_eq!(untouched, plain[10..CHUNK + 10]);

        // The nonce prefix is read for every range.
        bytes[2 * SEALED_CHUNK + 100 + LEAD] ^= 1;
        bytes[0] ^= 1;
        std::fs::write(&path, &bytes).expect("write");
        assert!(read_range(&blobs, &keys, &sealed, 10, 20).await.is_err());
    }

    /// Pins a range that ends a volume: a chunk from elsewhere in the final position (wrong
    /// counter, no last-chunk flag) must not authenticate, so a range cannot hide a swapped tail.
    #[tokio::test]
    async fn the_final_chunk_of_a_range_must_be_the_volumes_last() {
        let (blobs, dir, sealed, _plain, keys) = stored(2 * CHUNK + 10).await;
        let path = dir.0.join("jobs/x/volume-3");
        let bytes = std::fs::read(&path).expect("read");
        // Same length, but the last chunk replaced by the start of the first inner chunk.
        let mut bad = bytes.clone();
        let last = LEAD + 2 * SEALED_CHUNK;
        let tail = bad.len() - last;
        bad[last..].copy_from_slice(&bytes[LEAD..LEAD + tail]);
        std::fs::write(&path, &bad).expect("write");
        let c = u64::try_from(CHUNK).expect("chunk");
        assert!(
            read_range(&blobs, &keys, &sealed, 2 * c, 2 * c + 10)
                .await
                .is_err()
        );
    }

    /// Pins the nonce layout: a volume sealed before a change to it must still open afterwards.
    /// Each chunk must equal plain AES-256-GCM under `prefix || counter BE || flag`, the layout
    /// volumes were written with before `aead-stream` took over the framing.
    #[test]
    fn the_nonce_is_prefix_counter_and_flag() {
        use aes_gcm::aead::{Aead as _, Nonce};

        let key = generate_data_key();
        let aad = vec![9u8; 20];
        let mut framing = Framing::new(
            cipher_for(&key).expect("cipher"),
            [1, 2, 3, 4, 5, 6, 7],
            aad.clone(),
            0x0809_0a0b,
        );
        let reference = cipher_for(&key).expect("cipher");
        let expect = |nonce: [u8; 12], msg: &[u8]| {
            reference
                .encrypt(&Nonce::<Aes256Gcm>::from(nonce), Payload { msg, aad: &aad })
                .expect("seal")
        };

        let inner = framing.seal_next(b"inner", Position::Inner).expect("seal");
        assert_eq!(
            inner,
            expect([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 0], b"inner")
        );
        let last = framing.seal_next(b"last", Position::Last).expect("seal");
        assert_eq!(
            last,
            expect([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 1], b"last")
        );
    }

    #[test]
    fn a_volume_starts_with_its_format() {
        let sealed = seal(&generate_data_key(), ArtifactId::new(), 1, b"x");
        assert_eq!(&sealed[..HEADER], b"TBLV\x01");
        assert_eq!(
            u64::try_from(sealed.len()).expect("len"),
            sealed_len(1),
            "the size the artifact record fixes includes the header"
        );
    }

    /// Volumes sealed before the header existed still open, whole and by range.
    #[tokio::test]
    async fn an_unversioned_volume_still_opens() {
        let len = 2 * CHUNK + 300;
        let (blobs, _dir, sealed, plain, keys) = stored_as(Format::Unversioned, len).await;
        let mut body = open_volume(&blobs, &keys, &sealed).await.expect("opens");
        let mut whole = Vec::new();
        while let Some(chunk) = body.next().await {
            whole.extend_from_slice(&chunk.expect("chunk"));
        }
        assert_eq!(whole, plain);
        let c = u64::try_from(CHUNK).expect("chunk");
        let range = read_range(&blobs, &keys, &sealed, c - 3, c + 3)
            .await
            .expect("range");
        assert_eq!(range, plain[CHUNK - 3..CHUNK + 3]);
    }

    /// A header naming another format fails, whole and by range, even though the chunks after it
    /// are intact: the version is bound into every chunk, so it cannot be swapped.
    #[tokio::test]
    async fn a_volume_of_another_format_fails() {
        let (blobs, dir, sealed, _plain, keys) = stored(CHUNK + 10).await;
        let path = dir.0.join("jobs/x/volume-3");
        let mut bytes = std::fs::read(&path).expect("read");
        bytes[MAGIC.len()] = 2;
        std::fs::write(&path, &bytes).expect("write");
        assert!(matches!(
            open_volume(&blobs, &keys, &sealed).await,
            Err(OpenError::Tampered)
        ));
        assert!(read_range(&blobs, &keys, &sealed, 0, 5).await.is_err());
    }

    /// Pins nonce reuse: the counter must run out instead of wrapping to a nonce already used.
    #[test]
    fn the_counter_never_wraps() {
        let cipher = cipher_for(&generate_data_key()).expect("cipher");
        let mut framing = Framing::new(cipher, [0; PREFIX], vec![0; 20], u32::MAX);
        assert!(framing.seal_next(b"x", Position::Inner).is_ok());
        assert!(framing.seal_next(b"x", Position::Inner).is_err());
    }
}
