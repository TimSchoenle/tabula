//! Extract parts sealed at rest under one data key per job.
//!
//! A part is sealed in the volume format (format 1, chunked AES-256-GCM), so it inherits its
//! checks: a dropped, reordered or truncated chunk fails. The associated data is a domain tag and
//! the part's blob key, so a part neither opens as a volume nor under another part's name. The
//! job's data key is wrapped by the host's [`KeyProvider`] in the context of the job, so a
//! wrapped key copied onto another job does not open there.

use bytes::Bytes;
use futures::{StreamExt as _, stream};
use secrecy::SecretSlice;
use tabula_core::{ByteStream, JobId, KeyError, KeyProvider, WrappedKey};

use crate::keys::generate_data_key;
use crate::seal::{Sealer, open_binding, sealed_len};

/// Separates the key and chunk contexts of parts from those of volumes.
const DOMAIN: &[u8] = b"tabula-part\x00";

/// The unwrapped data key a job's parts are sealed with. Holds the key only in memory, as a
/// secret that is wiped on drop.
pub struct PartKey {
    key: SecretSlice<u8>,
}

impl std::fmt::Debug for PartKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartKey").finish_non_exhaustive()
    }
}

impl PartKey {
    /// A fresh key for `job`, and the same key wrapped for the job store to keep.
    ///
    /// # Errors
    /// [`KeyError::Wrap`] when the provider cannot wrap it.
    pub fn generate(keys: &dyn KeyProvider, job: JobId) -> Result<(Self, WrappedKey), KeyError> {
        let key = generate_data_key();
        let wrapped = keys.wrap(&key, &key_context(job))?;
        Ok((Self { key }, wrapped))
    }

    /// Unwraps the key the store keeps for `job`.
    ///
    /// # Errors
    /// [`KeyError::Unwrap`] when no configured key opens it, or it belongs to another job.
    pub fn unwrap(
        keys: &dyn KeyProvider,
        job: JobId,
        wrapped: &WrappedKey,
    ) -> Result<Self, KeyError> {
        keys.unwrap(wrapped, &key_context(job))
            .map(|key| Self { key })
    }

    /// Seals `body` as the part stored under `blob_key`. The stream fails if `body` does.
    ///
    /// # Errors
    /// [`KeyError::Unwrap`] if the key is not an AES-256 key, which a provider that unwrapped it
    /// should never return.
    pub fn seal(&self, blob_key: &str, body: ByteStream) -> Result<ByteStream, KeyError> {
        let sealer =
            Sealer::for_binding(&self.key, &binding(blob_key)).map_err(|_| KeyError::Unwrap)?;
        Ok(seal_stream(body, sealer))
    }

    /// Authenticates and decrypts the part stored under `blob_key`. A chunk that fails ends the
    /// stream with an [`std::io::ErrorKind::InvalidData`] error; nothing after it is produced.
    ///
    /// # Errors
    /// As [`PartKey::seal`].
    pub fn open(&self, blob_key: &str, body: ByteStream) -> Result<ByteStream, KeyError> {
        open_binding(body, &self.key, &binding(blob_key)).map_err(|_| KeyError::Unwrap)
    }
}

/// Size of the stored part that holds `plaintext` bytes.
#[must_use]
pub fn sealed_part_len(plaintext: u64) -> u64 {
    sealed_len(plaintext)
}

fn key_context(job: JobId) -> Vec<u8> {
    let mut context = DOMAIN.to_vec();
    context.extend_from_slice(job.as_uuid().as_bytes());
    context
}

fn binding(blob_key: &str) -> Vec<u8> {
    let mut binding = DOMAIN.to_vec();
    binding.extend_from_slice(blob_key.as_bytes());
    binding
}

struct Sealing {
    body: ByteStream,
    sealer: Option<Sealer>,
}

fn seal_stream(body: ByteStream, sealer: Sealer) -> ByteStream {
    let state = Sealing {
        body,
        sealer: Some(sealer),
    };
    Box::pin(stream::unfold(state, |mut state| async move {
        loop {
            let sealer = state.sealer.as_mut()?;
            let mut out = Vec::new();
            match state.body.next().await {
                Some(Ok(chunk)) => {
                    if let Err(err) = sealer.push(&chunk, &mut out) {
                        state.sealer = None;
                        return Some((Err(err), state));
                    }
                    if !out.is_empty() {
                        return Some((Ok(Bytes::from(out)), state));
                    }
                }
                Some(Err(err)) => {
                    // Nothing more is sealed: the write must fail, not end short.
                    state.sealer = None;
                    return Some((Err(err), state));
                }
                None => {
                    let sealer = state.sealer.take()?;
                    let item = sealer.finish(&mut out).map(|()| Bytes::from(out));
                    return Some((item, state));
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::io;

    use futures::TryStreamExt as _;

    use super::*;
    use crate::keys::tests::ring;

    fn body(pieces: Vec<&'static [u8]>) -> ByteStream {
        Box::pin(stream::iter(
            pieces.into_iter().map(|p| Ok(Bytes::from_static(p))),
        ))
    }

    async fn collect(stream: ByteStream) -> io::Result<Vec<u8>> {
        let chunks: Vec<Bytes> = stream.try_collect().await?;
        Ok(chunks.concat())
    }

    #[tokio::test]
    async fn a_part_round_trips_and_has_the_announced_size() {
        let keys = ring("a", &[("a", 1)]);
        let job = JobId::new();
        let (key, wrapped) = PartKey::generate(&keys, job).expect("generate");
        let plain: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        let leaked: &'static [u8] = Box::leak(plain.clone().into_boxed_slice());
        let sealed = collect(
            key.seal("jobs/x/part", body(leaked.chunks(7_001).collect()))
                .expect("seal"),
        )
        .await
        .expect("sealed");
        assert_eq!(
            u64::try_from(sealed.len()).expect("len"),
            sealed_part_len(u64::try_from(plain.len()).expect("len"))
        );
        assert_ne!(&sealed[..plain.len().min(64)], &plain[..64]);
        let again = PartKey::unwrap(&keys, job, &wrapped).expect("unwrap");
        let opened = collect(
            again
                .open(
                    "jobs/x/part",
                    Box::pin(stream::iter([Ok(Bytes::from(sealed))])),
                )
                .expect("open"),
        )
        .await
        .expect("opens");
        assert_eq!(opened, plain);
    }

    #[tokio::test]
    async fn an_empty_part_round_trips() {
        let keys = ring("a", &[("a", 1)]);
        let (key, _) = PartKey::generate(&keys, JobId::new()).expect("generate");
        let sealed = collect(key.seal("k", body(vec![])).expect("seal"))
            .await
            .expect("sealed");
        assert_eq!(
            u64::try_from(sealed.len()).expect("len"),
            sealed_part_len(0)
        );
        let opened = collect(
            key.open("k", Box::pin(stream::iter([Ok(Bytes::from(sealed))])))
                .expect("open"),
        )
        .await
        .expect("opens");
        assert_eq!(opened, Vec::<u8>::new());
    }

    /// Pins swapping parts: a part's chunks are bound to its blob key.
    #[tokio::test]
    async fn a_part_does_not_open_under_another_key_name() {
        let keys = ring("a", &[("a", 1)]);
        let (key, _) = PartKey::generate(&keys, JobId::new()).expect("generate");
        let sealed = collect(key.seal("jobs/x/one", body(vec![b"row\n"])).expect("seal"))
            .await
            .expect("sealed");
        let opened = collect(
            key.open(
                "jobs/x/two",
                Box::pin(stream::iter([Ok(Bytes::from(sealed))])),
            )
            .expect("open"),
        )
        .await;
        assert!(opened.is_err());
    }

    /// Pins moving a wrapped key between jobs: it is wrapped in the context of its job.
    #[test]
    fn a_wrapped_key_does_not_open_for_another_job() {
        let keys = ring("a", &[("a", 1)]);
        let (_, wrapped) = PartKey::generate(&keys, JobId::new()).expect("generate");
        assert!(matches!(
            PartKey::unwrap(&keys, JobId::new(), &wrapped),
            Err(KeyError::Unwrap)
        ));
    }

    /// A failing body fails the sealed stream rather than ending it short.
    #[tokio::test]
    async fn a_failed_body_fails_the_sealed_stream() {
        let keys = ring("a", &[("a", 1)]);
        let (key, _) = PartKey::generate(&keys, JobId::new()).expect("generate");
        let failing: ByteStream = Box::pin(stream::iter([
            Ok(Bytes::from_static(b"row\n")),
            Err(io::Error::other("section failed")),
        ]));
        assert!(
            collect(key.seal("k", failing).expect("seal"))
                .await
                .is_err()
        );
    }
}
