//! `manifest.json`: what an export holds, and the digests to check it against.

use serde::Serialize;
use tabula_core::{ErasePolicy, ExportPolicy, JobId, SectionInfo, SectionRegistry};
use time::OffsetDateTime;

use crate::encode::ExportEncoding;

/// Version of the manifest's shape. Raised on any change a reader could trip over.
const SCHEMA_VERSION: u32 = 2;

pub(crate) const MANIFEST_NAME: &str = "manifest.json";

/// The same in every volume, so any one of them says what the others must hold.
#[derive(Serialize)]
pub(crate) struct Manifest<'a> {
    schema_version: u32,
    job_id: JobId,
    #[serde(with = "time::serde::rfc3339")]
    as_of: OffsetDateTime,
    encoding: &'static str,
    volumes: Vec<VolumeEntry<'a>>,
    parts: Vec<PartEntry<'a>>,
    sections: Vec<SectionEntry<'a>>,
}

#[derive(Serialize)]
struct VolumeEntry<'a> {
    number: u32,
    file_name: String,
    entries: Vec<&'a str>,
}

#[derive(Serialize)]
struct PartEntry<'a> {
    section: &'a str,
    path: &'a str,
    volume: u32,
    rows: u64,
    bytes: u64,
    sha256: &'a str,
}

#[derive(Serialize)]
struct SectionEntry<'a> {
    name: &'a str,
    #[serde(flatten)]
    policy: ExportPolicy,
}

/// One section as the manifest and README show it.
pub(crate) struct Described<'a> {
    pub(crate) name: &'a str,
    pub(crate) info: SectionInfo,
    pub(crate) policy: ExportPolicy,
    /// The processor holding the data, for `ErasePolicy::Processor`; shown in the README only.
    pub(crate) processor: Option<String>,
}

/// Asks every section for its description and policy once. The volume plan reserves room for
/// the manifest and README before the final ones are rendered, and a section may answer
/// differently on a second call; rendering both from one snapshot keeps the final files within
/// the reservation.
pub(crate) fn describe(registry: &SectionRegistry) -> Vec<Described<'_>> {
    registry
        .iter()
        .map(|section| Described {
            name: section.name(),
            info: section.describe(),
            policy: section.export_policy(),
            processor: match section.erase_policy() {
                ErasePolicy::Processor { name } => Some(name),
                _ => None,
            },
        })
        .collect()
}

/// A part with its place in the archive.
#[derive(Clone, Copy)]
pub(crate) struct Placed<'a> {
    pub(crate) section: &'a str,
    pub(crate) path: &'a str,
    pub(crate) volume: u32,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) sha256: &'a str,
}

/// Renders the manifest of an archive of `volumes` volumes.
pub(crate) fn render(
    job: JobId,
    as_of: OffsetDateTime,
    encoding: ExportEncoding,
    sections: &[Described<'_>],
    volumes: u32,
    file_name: impl Fn(u32) -> String,
    parts: &[Placed<'_>],
) -> serde_json::Result<Vec<u8>> {
    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        job_id: job,
        as_of,
        encoding: encoding.as_str(),
        volumes: volume_entries(volumes, file_name, parts),
        parts: parts
            .iter()
            .map(|part| PartEntry {
                section: part.section,
                path: part.path,
                volume: part.volume,
                rows: part.rows,
                bytes: part.bytes,
                sha256: part.sha256,
            })
            .collect(),
        sections: sections
            .iter()
            .map(|section| SectionEntry {
                name: section.name,
                policy: section.policy.clone(),
            })
            .collect(),
    };
    serde_json::to_vec_pretty(&manifest)
}

/// One entry per volume, listing what it holds. `parts` is ordered by volume.
fn volume_entries<'a>(
    volumes: u32,
    file_name: impl Fn(u32) -> String,
    parts: &[Placed<'a>],
) -> Vec<VolumeEntry<'a>> {
    (1..=volumes)
        .map(|number| {
            let first = parts.partition_point(|p| p.volume < number);
            let end = parts.partition_point(|p| p.volume <= number);
            let mut entries = vec![MANIFEST_NAME, crate::readme::README_NAME];
            entries.extend(parts[first..end].iter().map(|p| p.path));
            VolumeEntry {
                number,
                file_name: file_name(number),
                entries,
            }
        })
        .collect()
}
