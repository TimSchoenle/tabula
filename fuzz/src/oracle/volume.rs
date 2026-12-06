//! `tabula_archive::open_volume` and `open_volume_range`, which read sealed export volumes back
//! from a blob store the engine does not trust to keep bytes intact, both formats included.
//!
//! # Oracle
//!
//! - A volume is `header + 7 + n + 16 * max(1, ceil(n / 65536))` bytes for `n` bytes of
//!   plaintext, with a 5-byte header in format 1 and none before it.
//! - An intact volume opens to exactly its plaintext, however the store chunks its bytes; a range
//!   `start..end` opens to `plaintext[start..min(end, n)]`, and an empty range is refused.
//! - Opening as another volume never completes, whole or in part.
//! - A volume whose stored bytes changed (a flipped bit, a truncation, appended bytes) or whose
//!   recorded size is wrong never completes a whole open. A range read of it may complete only
//!   with the bytes the intact volume holds there: damage outside the chunks it reads is not its
//!   to notice, but it can never return a byte that is not the original.
//!
//! # Input
//!
//! One directive per line, values unescaped:
//!
//! - `b:=bytes` appends literal plaintext; `n:=len` appends `len` patterned bytes, capped so the
//!   whole plaintext stays under 300 000 bytes (a few 64 KiB chunks);
//! - `i:=a,b,…` chunks the plaintext going into the sealer, `o:=a,b,…` the stored bytes coming
//!   back from the store;
//! - `u:` seals in the format before the header existed;
//! - `x:=pos` flips the low bit of the stored byte at `pos` (modulo its length), `t:=len`
//!   truncates the stored volume to `len` bytes if that is shorter, `a:=bytes` appends to it;
//! - `s:=len` records `len` as the plaintext size instead of the true one;
//! - `v:` opens it as another volume of the same artifact;
//! - `r:=start,end` reads that range as well; at most four.

use std::collections::HashMap;

use async_trait::async_trait;
use bytes::Bytes;
use futures::executor::block_on;
use futures::{StreamExt as _, stream};
use secrecy::SecretSlice;
use tabula_archive::testing::{VolumeFormat, seal_volume};
use tabula_archive::{OpenError, SealedVolume, open_volume, open_volume_range};
use tabula_core::{
    ArtifactId, BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, KeyError, KeyProvider,
    KeyStream, WrappedKey,
};
use time::OffsetDateTime;

use crate::support::{chunked, directives, sizes, uint};

const MAX_PLAINTEXT: usize = 300_000;
const MAX_RANGES: usize = 4;
const BLOB_KEY: &str = "artifacts/0/volume-1.bin";
const CHUNK: u64 = 64 * 1024;
const TAG: u64 = 16;
const PREFIX: u64 = 7;
const HEADER: u64 = 5;

fn data_key() -> SecretSlice<u8> {
    SecretSlice::from((0..32).map(|b| b * 5 + 1).collect::<Vec<u8>>())
}

/// Hands out the one data key: the oracle is about the volume, not about key wrapping.
struct FixedKey;

impl KeyProvider for FixedKey {
    fn wrap(&self, _: &SecretSlice<u8>, _: &[u8]) -> Result<WrappedKey, KeyError> {
        Err(KeyError::Wrap)
    }

    fn unwrap(&self, _: &WrappedKey, _: &[u8]) -> Result<SecretSlice<u8>, KeyError> {
        Ok(data_key())
    }
}

/// One stored blob, served in the chunk sizes the input asks for.
struct OneBlob {
    bytes: Vec<u8>,
    chunks: Vec<usize>,
}

impl OneBlob {
    fn serve(&self, bytes: &[u8]) -> ByteStream {
        let pieces: Vec<std::io::Result<Bytes>> = chunked(bytes, &self.chunks)
            .into_iter()
            .map(|p| Ok(Bytes::from(p)))
            .collect();
        Box::pin(stream::iter(pieces))
    }
}

#[async_trait]
impl BlobStore for OneBlob {
    async fn put_stream(&self, _: &BlobKey, _: ByteStream) -> Result<BlobMeta, BlobError> {
        Err(BlobError::Backend("read-only".into()))
    }

    async fn get_stream(&self, _: &BlobKey) -> Result<ByteStream, BlobError> {
        Ok(self.serve(&self.bytes))
    }

    async fn get_range(&self, _: &BlobKey, start: u64, end: u64) -> Result<ByteStream, BlobError> {
        let len = self.bytes.len();
        let start = usize::try_from(start).unwrap_or(usize::MAX).min(len);
        let end = usize::try_from(end).unwrap_or(usize::MAX).min(len);
        Ok(self.serve(&self.bytes[start..end.max(start)]))
    }

    async fn head(&self, _: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        Ok(Some(BlobMeta::new(
            u64::try_from(self.bytes.len()).expect("fits"),
        )))
    }

    async fn delete(&self, _: &BlobKey) -> Result<(), BlobError> {
        Ok(())
    }

    async fn list_before(&self, _: &BlobKey, _: OffsetDateTime) -> Result<KeyStream, BlobError> {
        Ok(Box::pin(stream::empty()))
    }

    async fn delete_prefix(&self, _: &BlobKey) -> Result<u64, BlobError> {
        Ok(0)
    }
}

#[derive(Default)]
struct Plan {
    plaintext: Vec<u8>,
    seal_chunks: Vec<usize>,
    read_chunks: Vec<usize>,
    unversioned: bool,
    flips: Vec<u64>,
    truncate: Option<u64>,
    append: Vec<u8>,
    recorded: Option<u64>,
    other_volume: bool,
    ranges: Vec<(u64, u64)>,
}

impl Plan {
    fn parse(data: &str) -> Self {
        let mut plan = Self::default();
        for directive in directives(data) {
            let room = MAX_PLAINTEXT - plan.plaintext.len();
            match directive.kind {
                "b" => plan
                    .plaintext
                    .extend_from_slice(&directive.value[..directive.value.len().min(room)]),
                "n" => {
                    let len = usize::try_from(uint(&directive.value)).unwrap_or(usize::MAX);
                    let at = plan.plaintext.len();
                    plan.plaintext.extend(
                        (at..at + len.min(room)).map(|i| u8::try_from(i % 251).unwrap_or(0)),
                    );
                }
                "i" => plan.seal_chunks = sizes(&directive.value),
                "o" => plan.read_chunks = sizes(&directive.value),
                "u" => plan.unversioned = true,
                "x" => plan.flips.push(uint(&directive.value)),
                "t" => plan.truncate = Some(uint(&directive.value)),
                "a" => plan.append.extend_from_slice(&directive.value),
                "s" => plan.recorded = Some(uint(&directive.value)),
                "v" => plan.other_volume = true,
                "r" if plan.ranges.len() < MAX_RANGES => {
                    let mut bounds = directive.value.split(|b| *b == b',').map(uint);
                    let start = bounds.next().unwrap_or(0);
                    let end = bounds.next().unwrap_or(0);
                    plan.ranges.push((start, end));
                }
                _ => {}
            }
        }
        plan
    }
}

/// The stored size the format fixes, computed here rather than asked of the crate.
fn expected_len(plaintext: u64, unversioned: bool) -> u64 {
    let header = if unversioned { 0 } else { HEADER };
    header + PREFIX + plaintext + TAG * plaintext.div_ceil(CHUNK).max(1)
}

/// What an open yielded: every byte before the stream ended or failed, and whether it ended
/// without an error.
struct Drained {
    bytes: Vec<u8>,
    complete: bool,
}

impl Drained {
    /// The whole plaintext, if the stream completed.
    fn whole(&self) -> Option<&[u8]> {
        self.complete.then_some(self.bytes.as_slice())
    }
}

fn drain(opened: Result<ByteStream, OpenError>) -> Drained {
    let Ok(body) = opened else {
        return Drained {
            bytes: Vec::new(),
            complete: false,
        };
    };
    let chunks: Vec<std::io::Result<Bytes>> = block_on(body.collect());
    let mut bytes = Vec::new();
    for chunk in chunks {
        match chunk {
            Ok(chunk) => bytes.extend_from_slice(&chunk),
            Err(_) => {
                return Drained {
                    bytes,
                    complete: false,
                };
            }
        }
    }
    Drained {
        bytes,
        complete: true,
    }
}

/// Applies the input's damage.
fn damage(stored: &mut Vec<u8>, plan: &Plan) {
    let len = u64::try_from(stored.len()).expect("fits");
    let mut flips: HashMap<u64, u32> = HashMap::new();
    for pos in &plan.flips {
        *flips.entry(pos % len).or_default() += 1;
    }
    for (at, count) in flips {
        if count % 2 == 1 {
            stored[usize::try_from(at).expect("below a usize length")] ^= 1;
        }
    }
    if let Some(cut) = plan.truncate
        && cut < u64::try_from(stored.len()).expect("fits")
    {
        stored.truncate(usize::try_from(cut).expect("shorter than a usize"));
    }
    stored.extend_from_slice(&plan.append);
}

/// Whether `yielded`, read from `start`, is the original plaintext there.
fn is_original(plaintext: &[u8], start: u64, yielded: &[u8]) -> bool {
    if yielded.is_empty() {
        return true;
    }
    let start = usize::try_from(start).unwrap_or(usize::MAX);
    start
        .checked_add(yielded.len())
        .and_then(|end| plaintext.get(start..end))
        .is_some_and(|original| original == yielded)
}

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When a volume has the wrong size, an intact one does not open to its plaintext, or a
/// damaged or misbound one yields bytes that are not the original.
pub fn check(data: &str) {
    let plan = Plan::parse(data);
    let artifact = ArtifactId::new();
    let format = if plan.unversioned {
        VolumeFormat::Unversioned
    } else {
        VolumeFormat::V1
    };
    let pieces = chunked(&plan.plaintext, &plan.seal_chunks);
    let mut stored = seal_volume(
        &data_key(),
        artifact,
        1,
        format,
        pieces.iter().map(Vec::as_slice),
    )
    .expect("sealing succeeds");
    let n = u64::try_from(plan.plaintext.len()).expect("fits");
    assert_eq!(
        u64::try_from(stored.len()).expect("fits"),
        expected_len(n, plan.unversioned),
        "sealed length of {n} bytes"
    );

    // Damaged means the stored bytes differ, which damage that undoes itself (a truncation and
    // the same bytes appended again) does not.
    let sealed_bytes = stored.clone();
    damage(&mut stored, &plan);
    let damaged = stored != sealed_bytes || plan.recorded.is_some_and(|r| r != n);
    let recorded = plan.recorded.unwrap_or(n);
    let blobs = OneBlob {
        bytes: stored,
        chunks: plan.read_chunks.clone(),
    };
    let sealed = SealedVolume {
        artifact,
        volume: if plan.other_volume { 2 } else { 1 },
        blob_key: BLOB_KEY.to_owned(),
        wrapped_key: WrappedKey {
            key_id: "fuzz".to_owned(),
            bytes: Vec::new(),
        },
        bytes: recorded,
    };

    let whole = drain(block_on(open_volume(&blobs, &FixedKey, &sealed)));
    assert!(
        is_original(&plan.plaintext, 0, &whole.bytes),
        "an open yielded bytes that are not the original"
    );
    if plan.other_volume || damaged {
        assert!(
            whole.whole().is_none(),
            "a damaged or misbound volume opened whole"
        );
    } else {
        assert!(
            whole.whole() == Some(plan.plaintext.as_slice()),
            "an intact volume did not open to its plaintext"
        );
    }

    for &(start, end) in &plan.ranges {
        let part = drain(block_on(open_volume_range(
            &blobs, &FixedKey, &sealed, start, end,
        )));
        let stop = end.min(recorded);
        // Whatever else happens, no byte a range read yields is anything but the original.
        assert!(
            is_original(&plan.plaintext, start, &part.bytes),
            "range {start}..{end} yielded bytes that are not the original"
        );
        if plan.other_volume {
            assert!(part.whole().is_none(), "a range of another volume opened");
        } else if !damaged {
            if start >= stop {
                assert!(
                    part.whole().is_none(),
                    "an empty range {start}..{end} opened"
                );
            } else {
                let want = &plan.plaintext
                    [usize::try_from(start).expect("fits")..usize::try_from(stop).expect("fits")];
                assert!(
                    part.whole() == Some(want),
                    "range {start}..{end} of an intact volume"
                );
            }
        } else if let Some(bytes) = part.whole() {
            let len = u64::try_from(bytes.len()).expect("fits");
            assert!(
                start < stop && stop <= n && len == stop - start,
                "range {start}..{end} of a damaged volume completed with the wrong length"
            );
        }
    }
}
