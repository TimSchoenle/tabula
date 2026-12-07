//! The archive's metric names, and their descriptions for the host's recorder.

/// Plaintext size of each volume written.
pub const ARTIFACT_BYTES: &str = "tabula_artifact_bytes";
/// Time taken to assemble a job's volumes.
pub const ASSEMBLE_DURATION: &str = "tabula_assemble_duration_seconds";
/// Volumes opened for download.
pub const DOWNLOADS: &str = "tabula_downloads_total";
/// Key ring reloads that changed the ring or failed, by `outcome` (`changed` or `failed`).
pub const KEY_RING_RELOADS: &str = "tabula_key_ring_reloads_total";

/// Registers descriptions for every series above. Call once after installing a recorder.
pub fn describe() {
    ::metrics::describe_histogram!(
        ARTIFACT_BYTES,
        ::metrics::Unit::Bytes,
        "Plaintext size of an export volume."
    );
    ::metrics::describe_histogram!(
        ASSEMBLE_DURATION,
        ::metrics::Unit::Seconds,
        "Time taken to assemble an export's volumes."
    );
    ::metrics::describe_counter!(DOWNLOADS, "Export volumes opened for download.");
    ::metrics::describe_counter!(
        KEY_RING_RELOADS,
        "Key ring reloads that changed the ring or failed, by outcome."
    );
}
