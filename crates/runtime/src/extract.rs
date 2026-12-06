//! Streams a section's rows into the blob store as NDJSON, hashing and counting on the way.

use std::fmt::Write as _;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream;
use sha2::{Digest as _, Sha256};
use tabula_archive::{PartKey, sealed_part_len};
use tabula_core::{
    BlobKey, BlobStore, ByteStream, ExtractContext, JobId, LeaseId, PartRecord, RowSink, Section,
    SectionError, SectionErrorKind, StoreId,
};
use tokio::sync::mpsc;

/// Chunks buffered between the section and the blob writer.
const CHANNEL_DEPTH: usize = 4;
/// Rows are batched into chunks of about this many bytes before they are sent.
const CHUNK_BYTES: usize = 64 * 1024;

/// The prefix holding every part of `job`: working files, swept once the job has ended.
pub(crate) fn sections_prefix(job: JobId) -> Result<BlobKey, SectionError> {
    BlobKey::new(format!("jobs/{job}/sections")).map_err(|e| SectionError::permanent(e.to_string()))
}

/// The key of one extract part, written by one claim.
///
/// The lease is part of the key: a worker that lost its lease but has not noticed yet may still
/// finish its write, and under a shared key it would replace the blob the new owner recorded.
/// The store records the winning claim's key; the others are removed by the job's blob sweeps.
/// The section's directory carries a fixed `section-` prefix, so no section name can form a
/// segment the blob store reserves.
pub(crate) fn part_key(
    job: JobId,
    section: &str,
    seq: u32,
    lease: LeaseId,
) -> Result<BlobKey, SectionError> {
    BlobKey::new(format!(
        "jobs/{job}/sections/section-{section}/part-{seq:05}.{lease}.ndjson"
    ))
    .map_err(|e| SectionError::permanent(e.to_string()))
}

const WRITER_STOPPED: &str = "blob writer stopped";

struct NdjsonSink {
    tx: mpsc::Sender<io::Result<Bytes>>,
    buf: Vec<u8>,
    hasher: Sha256,
    rows: u64,
    bytes: u64,
    /// Set once the blob writer has stopped taking chunks.
    writer_gone: bool,
}

impl NdjsonSink {
    async fn flush(&mut self) -> Result<(), SectionError> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = Bytes::from(std::mem::take(&mut self.buf));
        if self.tx.send(Ok(chunk)).await.is_err() {
            self.writer_gone = true;
            return Err(SectionError::transient(WRITER_STOPPED));
        }
        Ok(())
    }
}

#[async_trait]
impl RowSink for NdjsonSink {
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError> {
        if self.tx.is_closed() {
            self.writer_gone = true;
            return Err(SectionError::transient(WRITER_STOPPED));
        }
        let mut line =
            serde_json::to_vec(&row).map_err(|e| SectionError::permanent(format!("row: {e}")))?;
        line.push(b'\n');
        self.hasher.update(&line);
        self.rows += 1;
        self.bytes += u64::try_from(line.len()).unwrap_or(u64::MAX);
        self.buf.extend_from_slice(&line);
        if self.buf.len() >= CHUNK_BYTES {
            self.flush().await?;
        }
        Ok(())
    }
}

/// Extracts one partition into `key` of the placed store and returns the part to record. The rows are sealed under
/// `part_key` on their way to the blob store; without one (a job planned before parts were
/// sealed) they are written in plaintext. The record describes the rows, not the stored bytes.
pub(crate) async fn extract_part(
    section: &dyn Section,
    cx: &ExtractContext<'_>,
    (store, blobs): (StoreId, &dyn BlobStore),
    key: BlobKey,
    part_key: Option<&PartKey>,
) -> Result<PartRecord, SectionError> {
    let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
    let mut body: ByteStream = Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    if let Some(part_key) = part_key {
        body = part_key
            .seal(key.as_str(), body)
            .map_err(|e| SectionError::permanent(format!("part key: {e}")))?;
    }
    let mut sink = NdjsonSink {
        tx,
        buf: Vec::with_capacity(CHUNK_BYTES),
        hasher: Sha256::new(),
        rows: 0,
        bytes: 0,
        writer_gone: false,
    };
    // Set before a section error is sent to the writer, so the writer's failure is read as an
    // effect of it rather than as the cause.
    let section_failed = AtomicBool::new(false);
    let produce = async {
        let mut result = section.extract(cx, &mut sink).await;
        if result.is_ok() {
            result = sink.flush().await;
        }
        if let Err(err) = &result {
            section_failed.store(true, Ordering::Release);
            if !sink.writer_gone {
                // Fails the write, so the blob store discards the partial file.
                let _ = sink
                    .tx
                    .send(Err(io::Error::other(err.message.clone())))
                    .await;
            }
        }
        // Closing the channel ends the body stream.
        let NdjsonSink {
            tx,
            hasher,
            rows,
            bytes,
            writer_gone,
            ..
        } = sink;
        drop(tx);
        (result.map(|()| (hasher, rows, bytes)), writer_gone)
    };
    let mut produce = std::pin::pin!(produce);
    let mut write = std::pin::pin!(blobs.put_stream(&key, body));
    // A writer that fails before the section is done abandons the section at once, unless the
    // section has already failed and is only reporting it.
    let (produced, written) = tokio::select! {
        biased;
        written = &mut write => match written {
            Ok(meta) => (produce.await, Ok(meta)),
            Err(err) if section_failed.load(Ordering::Acquire) => (produce.await, Err(err)),
            Err(err) => {
                return Err(SectionError::transient(format!("blob write: {err}")));
            }
        },
        produced = &mut produce => (produced, write.await),
    };
    let (result, writer_gone) = produced;
    let (hasher, rows, bytes) = match (result, &written) {
        // The writer stopping is a symptom; its own error is the cause. A permanent section error
        // is the section's own verdict, not the sink's, so it is kept and not retried.
        (Err(err), Err(cause)) if writer_gone && err.kind == SectionErrorKind::Transient => {
            return Err(SectionError::transient(format!("blob write: {cause}")));
        }
        (result, _) => result?,
    };
    let meta = written.map_err(|e| SectionError::transient(format!("blob write: {e}")))?;
    let stored = if part_key.is_some() {
        sealed_part_len(bytes)
    } else {
        bytes
    };
    if meta.bytes != stored {
        return Err(SectionError::transient(
            "blob size does not match the rows written",
        ));
    }
    Ok(PartRecord {
        store,
        blob_key: key.as_str().to_owned(),
        sha256: hex(hasher.finalize().as_ref()),
        rows,
        bytes,
    })
}

/// Lowercase hex of `bytes`.
pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tabula_core::PlanContext;
    use tabula_core::{
        BlobError, BlobMeta, ErasePolicy, ExportPolicy, KeyStream, Partition, SectionInfo,
        SubjectRef,
    };
    use time::OffsetDateTime;
    use tokio_util::sync::CancellationToken;

    use super::*;

    /// Stops reading at once, then fails the write after the section has finished.
    struct LateFailingBlobs;

    #[async_trait]
    impl BlobStore for LateFailingBlobs {
        async fn put_stream(&self, _: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError> {
            drop(body);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Err(BlobError::Io(io::Error::other("disk full")))
        }
        async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
            Err(BlobError::NotFound(key.as_str().to_owned()))
        }
        async fn head(&self, _: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
            Ok(None)
        }
        async fn delete(&self, _: &BlobKey) -> Result<(), BlobError> {
            Ok(())
        }
        async fn list_before(
            &self,
            _: &BlobKey,
            _: OffsetDateTime,
        ) -> Result<KeyStream, BlobError> {
            Ok(Box::pin(stream::empty()))
        }
        async fn delete_prefix(&self, _: &BlobKey) -> Result<u64, BlobError> {
            Ok(0)
        }
    }

    /// Handles the sink's failure itself and reports a permanent error of its own.
    struct PermanentOnSinkError;

    #[async_trait]
    impl Section for PermanentOnSinkError {
        #[expect(
            clippy::unnecessary_literal_bound,
            reason = "the signature is the trait's"
        )]
        fn name(&self) -> &str {
            "orders"
        }
        fn describe(&self) -> SectionInfo {
            SectionInfo::new("p", "b", "r", "x")
        }
        fn export_policy(&self) -> ExportPolicy {
            ExportPolicy::Exported
        }
        fn erase_policy(&self) -> ErasePolicy {
            ErasePolicy::Explicit
        }
        async fn plan(&self, _: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
            Ok(Vec::new())
        }
        async fn extract(
            &self,
            _: &ExtractContext<'_>,
            sink: &mut dyn RowSink,
        ) -> Result<(), SectionError> {
            match sink.push(serde_json::json!({ "id": 1 })).await {
                Ok(()) => Ok(()),
                Err(_) => Err(SectionError::permanent("partition bounds are invalid")),
            }
        }
    }

    /// Pins a misclassification: when the blob writer had stopped, a permanent error the section
    /// returned after its failed `push` was replaced by the writer's transient error, so the task
    /// was retried until it ran out of attempts.
    #[tokio::test]
    async fn a_permanent_section_error_survives_a_stopped_writer() {
        let partition = Partition {
            bounds: serde_json::json!({}),
            cost: 1,
        };
        let key = BlobKey::new("jobs/j/sections/orders/part-00000.ndjson").expect("key");
        let subject = SubjectRef::new("subject-1").expect("subject");
        let cx = ExtractContext::new(
            &subject,
            &partition,
            OffsetDateTime::UNIX_EPOCH,
            JobId::new(),
            1,
            CancellationToken::new(),
        );
        let err = extract_part(
            &PermanentOnSinkError,
            &cx,
            (StoreId::default_store(), &LateFailingBlobs),
            key,
            None,
        )
        .await
        .expect_err("the extract fails");
        assert_eq!(err.kind, SectionErrorKind::Permanent, "{err:?}");
        assert_eq!(err.message, "partition bounds are invalid");
    }
}
