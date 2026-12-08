//! Decides which volume each part goes into, before anything is written: every volume's manifest
//! lists all of them.

use std::sync::Arc;

use tabula_core::{JobPart, SectionName};

use crate::assemble::ArchiveError;
use crate::encode::ExportEncoding;
use crate::zip::{END_OVERHEAD, entry_bound};

/// A part with its entry path and volume.
pub(crate) struct PlannedPart<'a> {
    pub(crate) part: &'a JobPart,
    pub(crate) path: String,
    /// From 1; non-decreasing over the plan.
    pub(crate) volume: u32,
    /// Size of the entry's data once converted to the archive's encoding; the stored part's
    /// size until [`measure`](crate::assemble) has run.
    pub(crate) bytes: u64,
    /// Lowercase hex SHA-256 of the converted entry data, like `bytes`.
    pub(crate) sha256: String,
    /// The CSV columns, once scanned.
    pub(crate) columns: Option<Arc<[String]>>,
}

/// The archive path of a part. Built from a section name checked here and a number, never from
/// data, so it cannot leave the directory it is extracted into. A `generic` path names the part
/// by its position alone, for archives whose entry names anyone can read.
fn entry_path(
    part: &JobPart,
    position: usize,
    generic: bool,
    extension: &str,
) -> Result<String, ArchiveError> {
    // The registry's own rule, so every section it accepts can be assembled. Its alphabet
    // (`[a-z0-9_-]`) has no separator or dot, so the name cannot climb out of `sections/`.
    let name = SectionName::new(part.section.as_str())
        .map_err(|_| ArchiveError::SectionName(part.section.clone()))?;
    if generic {
        return Ok(format!("parts/part-{:05}.{extension}", position + 1));
    }
    let name = name.as_str();
    Ok(format!(
        "sections/{name}/part-{:05}.{extension}",
        u64::from(part.seq) + 1
    ))
}

/// Gives each part its path, all in volume 1.
pub(crate) fn place(
    parts: &[JobPart],
    generic: bool,
    encoding: ExportEncoding,
) -> Result<Vec<PlannedPart<'_>>, ArchiveError> {
    parts
        .iter()
        .enumerate()
        .map(|(position, part)| {
            Ok(PlannedPart {
                part,
                path: entry_path(part, position, generic, encoding.extension())?,
                volume: 1,
                bytes: part.record.bytes,
                sha256: part.record.sha256.clone(),
                columns: None,
            })
        })
        .collect()
}

/// Fills volumes in order and returns how many there are. `overhead` bounds what every volume
/// holds besides parts. A part is never split: one that does not fit beside the overhead gets a
/// volume to itself, however large.
pub(crate) fn split(
    parts: &mut [PlannedPart<'_>],
    cap: u64,
    overhead: u64,
) -> Result<u32, ArchiveError> {
    let empty = overhead.saturating_add(END_OVERHEAD);
    let mut volume = 1u32;
    let mut used = empty;
    for planned in parts {
        let size = entry_bound(&planned.path, planned.bytes);
        if used > empty && used.saturating_add(size) > cap {
            volume = volume.checked_add(1).ok_or(ArchiveError::TooManyVolumes)?;
            used = empty;
        }
        planned.volume = volume;
        used = used.saturating_add(size);
    }
    Ok(volume)
}
