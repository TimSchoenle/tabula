//! The archive's metric names, and their descriptions for the host's recorder.

/// Plaintext size of each volume written.
pub const ARTIFACT_BYTES: &str = "tabula_artifact_bytes";
/// Time taken to assemble a job's volumes.
pub const ASSEMBLE_DURATION: &str = "tabula_assemble_duration_seconds";
/// Volumes opened for download, by `kind`: `full` for a whole volume, `range` for a byte range
/// (a resumed or partial download).
pub const DOWNLOADS: &str = "tabula_downloads_total";
/// Key ring reloads that changed the ring or failed, by `outcome` (`changed` or `failed`).
pub const KEY_RING_RELOADS: &str = "tabula_key_ring_reloads_total";

// The facade when the `metrics` feature is on (the default); otherwise the same calls compile to
// nothing, with their arguments still evaluated so no label is left unused.
#[cfg(feature = "metrics")]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::counter!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
#[cfg(feature = "metrics")]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::histogram!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
pub(crate) use {counter, histogram};

/// What [`counter!`] and [`histogram!`] return without the `metrics` feature.
#[cfg(not(feature = "metrics"))]
pub(crate) struct Noop;

#[cfg(not(feature = "metrics"))]
impl Noop {
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn increment(&self, _: u64) {}
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn record(&self, _: f64) {}
}

/// Registers descriptions for every series above. Call once after installing a recorder. Does
/// nothing without the `metrics` feature.
pub fn describe() {
    #[cfg(feature = "metrics")]
    {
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
        ::metrics::describe_counter!(
            DOWNLOADS,
            "Export volumes opened for download, by kind (full or range)."
        );
        ::metrics::describe_counter!(
            KEY_RING_RELOADS,
            "Key ring reloads that changed the ring or failed, by outcome."
        );
    }
}
