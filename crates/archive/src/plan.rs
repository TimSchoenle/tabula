//! Decides which volume each part goes into, before anything is written: every volume's manifest
//! lists all of them.

use dsr_core::JobPart;

use crate::assemble::ArchiveError;
use crate::zip::{END_OVERHEAD, entry_bound};

/// A part with its entry path and volume.
pub(crate) struct PlannedPart<'a> {
    pub(crate) part: &'a JobPart,
    pub(crate) path: String,
    /// From 1; non-decreasing over the plan.
    pub(crate) volume: u32,
}

/// The archive path of a part. Built from a section name checked here and a number, never from
/// data, so it cannot leave the directory it is extracted into.
fn entry_path(part: &JobPart) -> Result<String, ArchiveError> {
    let name = &part.section;
    let valid = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if !valid {
        return Err(ArchiveError::SectionName(name.clone()));
    }
    Ok(format!(
        "sections/{name}/part-{:05}.ndjson",
        u64::from(part.seq) + 1
    ))
}

/// Gives each part its path, all in volume 1.
pub(crate) fn place(parts: &[JobPart]) -> Result<Vec<PlannedPart<'_>>, ArchiveError> {
    parts
        .iter()
        .map(|part| {
            Ok(PlannedPart {
                part,
                path: entry_path(part)?,
                volume: 1,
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
        let size = entry_bound(&planned.path, planned.part.record.bytes);
        if used > empty && used.saturating_add(size) > cap {
            volume = volume.checked_add(1).ok_or(ArchiveError::TooManyVolumes)?;
            used = empty;
        }
        planned.volume = volume;
        used = used.saturating_add(size);
    }
    Ok(volume)
}
