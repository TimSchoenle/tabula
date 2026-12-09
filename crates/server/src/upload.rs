//! Rows a remote extract streams in, batch by batch, and the part they become.
//!
//! Replicas keep no upload state, and batches of one task may reach different replicas, so each
//! accepted batch is its own sealed blob (a chunk) next to where the part will be, numbered by
//! the batch's `seq`. Completing the task joins the chunks, in order, into one part sealed like
//! a part the embedded runtime writes, and records it. The chunks are deleted only once the
//! store has written that settle, so a settle that fails can be retried. Chunks of a claim that
//! never completes lie under the job's sections prefix with the lease in their name, so the job's
//! blob sweeps remove them.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use sha2::{Digest as _, Sha256};
use tabula_archive::{PartKey, sealed_part_len};
use tabula_core::{BlobError, BlobKey, BlobStores, ByteStream, PartRecord, StoreId};

use crate::grant::Grant;

/// Limits on what one remote extract may send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct UploadLimits {
    /// Longest row, in bytes of JSON.
    pub max_row_bytes: usize,
    /// Most rows in one batch.
    pub max_batch_rows: usize,
    /// Most batches in one part.
    pub max_batches: u64,
    /// Largest part, in bytes of NDJSON. A section splits its work into partitions small
    /// enough; the archive's volume cap is checked against this.
    pub max_part_bytes: u64,
}

impl Default for UploadLimits {
    /// 1 MiB rows, 1000 rows a batch, 10 000 batches and 64 MiB a part.
    fn default() -> Self {
        Self {
            max_row_bytes: 1 << 20,
            max_batch_rows: 1000,
            max_batches: 10_000,
            max_part_bytes: 64 << 20,
        }
    }
}

/// Why a batch or a part was refused.
#[derive(Debug, thiserror::Error)]
pub(crate) enum UploadError {
    /// The caller sent something the contract forbids; it must not retry as is.
    #[error("{0}")]
    Refused(String),
    /// A batch arrived before the one before it.
    #[error("batch {0} arrived before batch {1}")]
    Gap(u64, u64),
    /// The blob store or the key failed; retrying may help.
    #[error("{0}")]
    Unavailable(String),
}

fn key(text: String) -> Result<BlobKey, UploadError> {
    BlobKey::new(text).map_err(|e| UploadError::Unavailable(format!("blob key: {e}")))
}

/// A key for one attempt to join the part, under the job's sections prefix like the embedded
/// runtime's parts, so sweeps treat both alike. Each attempt gets its own: a repeated
/// `Complete` never overwrites the part a settled one recorded.
pub(crate) fn part_key(grant: &Grant) -> Result<BlobKey, UploadError> {
    key(format!(
        "jobs/{}/sections/section-{}/part-{:05}.{}.{}.ndjson",
        grant.job(),
        grant.section,
        grant.seq,
        grant.lease(),
        uuid::Uuid::new_v4().simple()
    ))
}

fn chunk_key(grant: &Grant, batch: u64) -> Result<BlobKey, UploadError> {
    key(format!(
        "jobs/{}/sections/section-{}/part-{:05}.{}.chunk-{batch:06}.ndjson",
        grant.job(),
        grant.section,
        grant.seq,
        grant.lease()
    ))
}

/// Checks each row and joins them as NDJSON. A row must be one JSON object on one line; its
/// text is kept as sent, so numbers keep every digit.
pub(crate) fn ndjson(rows: &[String], limits: &UploadLimits) -> Result<Vec<u8>, UploadError> {
    if rows.len() > limits.max_batch_rows {
        return Err(UploadError::Refused(format!(
            "a batch holds at most {} rows",
            limits.max_batch_rows
        )));
    }
    let mut out = Vec::with_capacity(rows.iter().map(|r| r.len() + 1).sum());
    for (i, row) in rows.iter().enumerate() {
        if row.len() > limits.max_row_bytes {
            return Err(UploadError::Refused(format!(
                "row {i} is longer than {} bytes",
                limits.max_row_bytes
            )));
        }
        if row.contains(['\n', '\r']) {
            return Err(UploadError::Refused(format!("row {i} spans lines")));
        }
        match serde_json::from_str::<serde_json::Value>(row) {
            Ok(serde_json::Value::Object(_)) => {}
            // The parser's message would quote the row; the index is enough.
            _ => {
                return Err(UploadError::Refused(format!(
                    "row {i} is not a JSON object"
                )));
            }
        }
        out.extend_from_slice(row.as_bytes());
        out.push(b'\n');
    }
    Ok(out)
}

/// The store and sealing key of a grant's part.
pub(crate) struct Target<'a> {
    pub(crate) blobs: &'a BlobStores,
    pub(crate) store: StoreId,
    pub(crate) sealing: Arc<PartKey>,
}

/// Writes batch `seq` of `grant`'s part. A batch already written is left alone and `Ok(false)`
/// returned; one whose predecessor is missing is a [`UploadError::Gap`].
pub(crate) async fn write_batch(
    target: &Target<'_>,
    grant: &Grant,
    seq: u64,
    body: Vec<u8>,
    limits: &UploadLimits,
) -> Result<bool, UploadError> {
    if seq >= limits.max_batches {
        return Err(UploadError::Refused(format!(
            "a part holds at most {} batches",
            limits.max_batches
        )));
    }
    let blobs = target.blobs.get(&target.store).map_err(unavailable)?;
    let chunk = chunk_key(grant, seq)?;
    if blobs.head(&chunk).await.map_err(unavailable)?.is_some() {
        return Ok(false);
    }
    if let Some(previous) = seq.checked_sub(1)
        && blobs
            .head(&chunk_key(grant, previous)?)
            .await
            .map_err(unavailable)?
            .is_none()
    {
        return Err(UploadError::Gap(seq, previous));
    }
    let plain: ByteStream = Box::pin(stream::once(async move { Ok(Bytes::from(body)) }));
    let stream = target
        .sealing
        .seal(chunk.as_str(), plain)
        .map_err(|e| UploadError::Unavailable(format!("part key: {e}")))?;
    blobs
        .put_stream(&chunk, stream)
        .await
        .map_err(unavailable)?;
    Ok(true)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "used as a `map_err` callback"
)]
fn unavailable(err: BlobError) -> UploadError {
    UploadError::Unavailable(format!("blob store: {err}"))
}

#[derive(Default)]
struct Tally {
    hasher: Sha256,
    rows: u64,
    bytes: u64,
    /// The batches add up to more than the part limit; joining stopped there.
    over: bool,
}

/// Joins `grant`'s batches into a part and returns the record to complete the task with, and
/// the batches it was joined from, for [`discard`] once the settle is written. `expected` is
/// the row count the worker reports; a different count fails, since a batch was lost.
pub(crate) async fn finish_part(
    target: &Target<'_>,
    grant: &Grant,
    expected: u64,
    limits: &UploadLimits,
) -> Result<(PartRecord, Vec<BlobKey>), UploadError> {
    let blobs = target.blobs.get(&target.store).map_err(unavailable)?;
    let mut chunks = Vec::new();
    for seq in 0..limits.max_batches {
        let chunk = chunk_key(grant, seq)?;
        if blobs.head(&chunk).await.map_err(unavailable)?.is_none() {
            break;
        }
        chunks.push(chunk);
    }
    let tally = Arc::new(Mutex::new(Tally::default()));
    let reader = target.blobs.clone();
    let store = target.store.clone();
    let opener = target.sealing.clone();
    let counted = Arc::clone(&tally);
    let max_part_bytes = limits.max_part_bytes;
    let plain: ByteStream = Box::pin(
        stream::iter(chunks.clone())
            .then(move |chunk| {
                let (reader, store, opener) = (reader.clone(), store.clone(), opener.clone());
                async move {
                    let blobs = reader.get(&store).map_err(std::io::Error::other)?;
                    let body = blobs
                        .get_stream(&chunk)
                        .await
                        .map_err(std::io::Error::other)?;
                    opener
                        .open(chunk.as_str(), body)
                        .map_err(std::io::Error::other)
                }
            })
            .try_flatten()
            .and_then(move |bytes| {
                // Stops the join as soon as the part is too big, rather than seal and upload all
                // of it first.
                let counted = Arc::clone(&counted);
                async move {
                    let mut tally = counted
                        .lock()
                        .map_err(|_| std::io::Error::other("the row tally is poisoned"))?;
                    tally.hasher.update(&bytes);
                    tally.bytes += bytes.len() as u64;
                    tally.rows += newlines(&bytes);
                    if tally.bytes > max_part_bytes {
                        tally.over = true;
                        return Err(std::io::Error::other("the part is over the limit"));
                    }
                    Ok(bytes)
                }
            }),
    );
    let part = part_key(grant)?;
    let body = target
        .sealing
        .seal(part.as_str(), plain)
        .map_err(|e| UploadError::Unavailable(format!("part key: {e}")))?;
    let written = blobs.put_stream(&part, body).await;
    let tally = std::mem::take(
        &mut *tally
            .lock()
            .map_err(|_| UploadError::Unavailable("the row tally is poisoned".to_owned()))?,
    );
    if tally.over {
        // Whatever the store kept of the part stays for the sweep, as below.
        return Err(UploadError::Refused(format!(
            "the part is more than {} bytes: split the section's work into more partitions",
            limits.max_part_bytes
        )));
    }
    let meta = written.map_err(unavailable)?;
    if meta.bytes != sealed_part_len(tally.bytes) {
        return Err(UploadError::Unavailable(
            "the part's size does not match its rows".to_owned(),
        ));
    }
    if tally.rows != expected {
        // The part stays for the sweep: each attempt writes its own.
        return Err(UploadError::Refused(format!(
            "the worker sent {expected} rows but {} arrived",
            tally.rows
        )));
    }
    let record = PartRecord {
        store: target.store.clone(),
        blob_key: part.as_str().to_owned(),
        sha256: hex(&tally.hasher.finalize()),
        rows: tally.rows,
        bytes: tally.bytes,
    };
    Ok((record, chunks))
}

/// Deletes the batches a settled part was joined from; a failed delete is left to the sweep.
pub(crate) async fn discard(target: &Target<'_>, grant: &Grant, chunks: &[BlobKey]) {
    let blobs = match target.blobs.get(&target.store) {
        Ok(blobs) => blobs,
        Err(err) => {
            tracing::warn!(job = %grant.job(), error = %err, "tabula left row chunks for the sweep");
            return;
        }
    };
    for chunk in chunks {
        if let Err(err) = blobs.delete(chunk).await {
            tracing::warn!(job = %grant.job(), error = %err, "tabula left a row chunk for the sweep");
        }
    }
}

/// Counts row ends. Not worth the `bytecount` crate: parts are written once.
fn newlines(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |n, &b| n + u64::from(b == b'\n'))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::with_capacity(64), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_objects_on_one_line_kept_as_sent() {
        let limits = UploadLimits::default();
        let rows = vec![r#"{"id":9007199254740993}"#.to_owned(), "{}".to_owned()];
        assert_eq!(
            ndjson(&rows, &limits).expect("accepted"),
            b"{\"id\":9007199254740993}\n{}\n"
        );
        for bad in ["[1]", "1", "{\"a\":\n1}", "{"] {
            let err = ndjson(&[bad.to_owned()], &limits).expect_err(bad);
            assert!(matches!(err, UploadError::Refused(_)), "{bad}");
            assert!(
                !err.to_string().contains(bad),
                "the message does not quote the row"
            );
        }
        let tight = UploadLimits {
            max_row_bytes: 4,
            max_batch_rows: 1,
            ..UploadLimits::default()
        };
        assert!(ndjson(&["{\"a\":1}".to_owned()], &tight).is_err());
        assert!(ndjson(&["{}".to_owned(), "{}".to_owned()], &tight).is_err());
    }
}
