//! A streaming ZIP64 writer: DEFLATE entries with data descriptors, so it never seeks back.
//!
//! Only the framing is written here; compression and CRC-32 come from `flate2`.

use std::io::{self, Write as _};

use flate2::write::DeflateEncoder;
use flate2::{Compression, Crc};
use time::OffsetDateTime;

/// General-purpose flags: sizes and CRC follow the data in a descriptor.
const FLAG_DESCRIPTOR: u16 = 1 << 3;
const METHOD_DEFLATE: u16 = 8;
const VERSION_DEFLATE: u16 = 20;
const VERSION_ZIP64: u16 = 45;
/// Made by UNIX, so the external attributes below are read as a mode.
const MADE_BY_UNIX: u16 = 3 << 8;
/// A regular file readable and writable by its owner only.
const EXTERNAL_ATTRIBUTES: u32 = 0o100_600 << 16;
const ZIP64_EXTRA: u16 = 0x0001;
const U16_MAX: u64 = 0xFFFF;
const U32_MAX: u64 = 0xFFFF_FFFF;

/// Most bytes one entry adds to an archive besides its data: both headers, with their ZIP64
/// fields, and the descriptor. The name is stored twice and comes on top.
const ENTRY_OVERHEAD: u64 = 30 + 20 + 24 + 46 + 28;
/// The end records, ZIP64 ones included.
pub(crate) const END_OVERHEAD: u64 = 56 + 20 + 22;

/// An upper bound on what an entry of `bytes` uncompressed bytes adds to an archive.
pub(crate) fn entry_bound(name: &str, bytes: u64) -> u64 {
    let name = u64::try_from(name.len()).unwrap_or(u64::MAX);
    deflate_bound(bytes)
        .saturating_add(ENTRY_OVERHEAD)
        .saturating_add(name.saturating_mul(2))
}

/// An upper bound on the DEFLATE output for `bytes` of input: incompressible data is stored with
/// a few bytes of framing per block.
fn deflate_bound(bytes: u64) -> u64 {
    bytes.saturating_add(bytes / 512).saturating_add(1024)
}

/// Writer options. `force_zip64` exists so a test reaches the ZIP64 records without 4 GiB of data.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ZipOptions {
    pub(crate) force_zip64: bool,
    /// DEFLATE level, 0 (no compression) to 9 (smallest).
    pub(crate) level: u32,
}

impl Default for ZipOptions {
    fn default() -> Self {
        Self {
            force_zip64: false,
            level: DEFAULT_LEVEL,
        }
    }
}

/// zlib's own default: most of level 9's ratio at a fraction of its time.
pub(crate) const DEFAULT_LEVEL: u32 = 6;

struct Entry {
    name: String,
    offset: u64,
    crc: u32,
    compressed: u64,
    size: u64,
    zip64: bool,
}

struct Open {
    name: String,
    offset: u64,
    zip64: bool,
    size: u64,
    compressed: u64,
    crc: Crc,
    deflate: DeflateEncoder<Vec<u8>>,
}

/// Writes one archive, appending each call's bytes to the caller's buffer.
pub(crate) struct ZipWriter {
    options: ZipOptions,
    dos_time: u16,
    dos_date: u16,
    offset: u64,
    entries: Vec<Entry>,
    open: Option<Open>,
}

impl ZipWriter {
    /// Starts an archive whose every entry is dated `timestamp`.
    pub(crate) fn new(timestamp: OffsetDateTime, options: ZipOptions) -> Self {
        let (dos_date, dos_time) = dos_datetime(timestamp);
        Self {
            options,
            dos_time,
            dos_date,
            offset: 0,
            entries: Vec::new(),
            open: None,
        }
    }

    /// Starts an entry of `size` uncompressed bytes.
    pub(crate) fn begin(&mut self, name: &str, size: u64, out: &mut Vec<u8>) -> io::Result<()> {
        if self.open.is_some() {
            return Err(io::Error::other("the previous zip entry is still open"));
        }
        let name_len = u16::try_from(name.len())
            .map_err(|_| io::Error::other("the zip entry name is too long"))?;
        let zip64 = self.options.force_zip64 || deflate_bound(size) >= U32_MAX;
        let before = out.len();
        put32(out, 0x0403_4b50);
        put16(out, version(zip64));
        put16(out, FLAG_DESCRIPTOR);
        put16(out, METHOD_DEFLATE);
        put16(out, self.dos_time);
        put16(out, self.dos_date);
        put32(out, 0);
        // The sizes are in the descriptor; a ZIP64 entry announces 8-byte ones with this extra.
        let size_field = if zip64 { u32::MAX } else { 0 };
        put32(out, size_field);
        put32(out, size_field);
        put16(out, name_len);
        put16(out, if zip64 { 20 } else { 0 });
        out.extend_from_slice(name.as_bytes());
        if zip64 {
            put16(out, ZIP64_EXTRA);
            put16(out, 16);
            put64(out, 0);
            put64(out, 0);
        }
        self.open = Some(Open {
            name: name.to_owned(),
            offset: self.offset,
            zip64,
            size: 0,
            compressed: 0,
            crc: Crc::new(),
            deflate: DeflateEncoder::new(Vec::new(), Compression::new(self.options.level)),
        });
        self.offset += appended(out, before);
        Ok(())
    }

    /// Adds data to the open entry.
    pub(crate) fn write(&mut self, data: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        let open = self.open.as_mut().ok_or_else(no_entry)?;
        open.crc.update(data);
        open.size += u64::try_from(data.len()).unwrap_or(u64::MAX);
        open.deflate.write_all(data)?;
        let produced = open.deflate.get_mut();
        let len = u64::try_from(produced.len()).unwrap_or(u64::MAX);
        out.append(produced);
        open.compressed += len;
        self.offset += len;
        Ok(())
    }

    /// Ends the open entry with its descriptor.
    pub(crate) fn end(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        let open = self.open.take().ok_or_else(no_entry)?;
        let before = out.len();
        let tail = open.deflate.finish()?;
        let compressed = open.compressed + u64::try_from(tail.len()).unwrap_or(u64::MAX);
        out.extend_from_slice(&tail);
        put32(out, 0x0807_4b50);
        put32(out, open.crc.sum());
        if open.zip64 {
            put64(out, compressed);
            put64(out, open.size);
        } else {
            let narrow = |value: u64| {
                u32::try_from(value)
                    .ok()
                    .filter(|v| *v != u32::MAX)
                    .ok_or_else(|| io::Error::other("the zip entry outgrew its declared size"))
            };
            put32(out, narrow(compressed)?);
            put32(out, narrow(open.size)?);
        }
        self.offset += appended(out, before);
        self.entries.push(Entry {
            name: open.name,
            offset: open.offset,
            crc: open.crc.sum(),
            compressed,
            size: open.size,
            zip64: open.zip64,
        });
        Ok(())
    }

    /// Ends the archive with its central directory.
    pub(crate) fn finish(self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.open.is_some() {
            return Err(io::Error::other("a zip entry is still open"));
        }
        let start = self.offset;
        let before = out.len();
        for entry in &self.entries {
            self.central_header(entry, out)?;
        }
        let size = appended(out, before);
        let count = u64::try_from(self.entries.len()).unwrap_or(u64::MAX);
        if self.options.force_zip64 || count >= U16_MAX || start >= U32_MAX || size >= U32_MAX {
            put32(out, 0x0606_4b50);
            put64(out, 44);
            put16(out, MADE_BY_UNIX | VERSION_ZIP64);
            put16(out, VERSION_ZIP64);
            put32(out, 0);
            put32(out, 0);
            put64(out, count);
            put64(out, count);
            put64(out, size);
            put64(out, start);
            put32(out, 0x0706_4b50);
            put32(out, 0);
            put64(out, start + size);
            put32(out, 1);
        }
        put32(out, 0x0605_4b50);
        put16(out, 0);
        put16(out, 0);
        // A saturated field sends the reader to the ZIP64 record.
        let count = u16::try_from(count).unwrap_or(u16::MAX);
        put16(out, count);
        put16(out, count);
        put32(out, u32::try_from(size).unwrap_or(u32::MAX));
        put32(out, u32::try_from(start).unwrap_or(u32::MAX));
        put16(out, 0);
        Ok(())
    }

    fn central_header(&self, entry: &Entry, out: &mut Vec<u8>) -> io::Result<()> {
        let name_len = u16::try_from(entry.name.len())
            .map_err(|_| io::Error::other("the zip entry name is too long"))?;
        let mut extra = Vec::new();
        if entry.zip64 {
            put64(&mut extra, entry.size);
            put64(&mut extra, entry.compressed);
        }
        let offset = u32::try_from(entry.offset).ok().filter(|v| *v != u32::MAX);
        if offset.is_none() || self.options.force_zip64 {
            put64(&mut extra, entry.offset);
        }
        let offset = if self.options.force_zip64 {
            u32::MAX
        } else {
            offset.unwrap_or(u32::MAX)
        };
        let version = version(!extra.is_empty());
        put32(out, 0x0201_4b50);
        put16(out, MADE_BY_UNIX | version);
        put16(out, version);
        put16(out, FLAG_DESCRIPTOR);
        put16(out, METHOD_DEFLATE);
        put16(out, self.dos_time);
        put16(out, self.dos_date);
        put32(out, entry.crc);
        for size in [entry.compressed, entry.size] {
            let narrow = u32::try_from(size).unwrap_or(u32::MAX);
            put32(out, if entry.zip64 { u32::MAX } else { narrow });
        }
        put16(out, name_len);
        let extra_len = u16::try_from(extra.len())
            .map_err(|_| io::Error::other("the zip extra field is too long"))?;
        put16(out, if extra.is_empty() { 0 } else { extra_len + 4 });
        put16(out, 0);
        put16(out, 0);
        put16(out, 0);
        put32(out, EXTERNAL_ATTRIBUTES);
        put32(out, offset);
        out.extend_from_slice(entry.name.as_bytes());
        if !extra.is_empty() {
            put16(out, ZIP64_EXTRA);
            put16(out, extra_len);
            out.extend_from_slice(&extra);
        }
        Ok(())
    }
}

fn no_entry() -> io::Error {
    io::Error::other("no zip entry is open")
}

const fn version(zip64: bool) -> u16 {
    if zip64 {
        VERSION_ZIP64
    } else {
        VERSION_DEFLATE
    }
}

fn appended(out: &[u8], before: usize) -> u64 {
    u64::try_from(out.len() - before).unwrap_or(u64::MAX)
}

fn put16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// The DOS date and time of `at` in UTC, clamped to the years the format can express.
fn dos_datetime(at: OffsetDateTime) -> (u16, u16) {
    let at = at.to_offset(time::UtcOffset::UTC);
    let Ok(years) = u16::try_from(at.year() - 1980) else {
        return (0x0021, 0);
    };
    if years > 127 {
        return (0xFF9F, 0xBF7D);
    }
    let date = years << 9 | u16::from(u8::from(at.month())) << 5 | u16::from(at.day());
    let time =
        u16::from(at.hour()) << 11 | u16::from(at.minute()) << 5 | u16::from(at.second() / 2);
    (date, time)
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read as _};

    use time::macros::datetime;

    use super::*;

    const AT: OffsetDateTime = datetime!(2026-12-01 10:20:30 UTC);

    fn build(options: ZipOptions, entries: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut zip = ZipWriter::new(AT, options);
        let mut out = Vec::new();
        for (name, data) in entries {
            let size = u64::try_from(data.len()).expect("size");
            zip.begin(name, size, &mut out).expect("begin");
            for chunk in data.chunks(1000) {
                zip.write(chunk, &mut out).expect("write");
            }
            zip.end(&mut out).expect("end");
        }
        zip.finish(&mut out).expect("finish");
        out
    }

    fn noise(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_u32;
        std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .take(len)
        .collect()
    }

    fn assert_reads_back(archive: &[u8], entries: &[(String, Vec<u8>)]) {
        let mut reader = ::zip::ZipArchive::new(Cursor::new(archive)).expect("archive");
        assert_eq!(reader.len(), entries.len());
        for (name, data) in entries {
            let mut read = Vec::new();
            reader
                .by_name(name)
                .expect("entry")
                .read_to_end(&mut read)
                .expect("entry reads and its CRC matches");
            assert_eq!(&read, data, "{name}");
        }
    }

    #[test]
    fn every_level_reads_back_and_a_higher_one_is_smaller() {
        let text = "a line of an export that repeats\n"
            .repeat(4096)
            .into_bytes();
        let entries = vec![("rows.ndjson".to_owned(), text)];
        let size = |level| {
            let archive = build(
                ZipOptions {
                    level,
                    ..ZipOptions::default()
                },
                &entries,
            );
            assert_reads_back(&archive, &entries);
            archive.len()
        };
        let sizes: Vec<usize> = (0..=9).map(size).collect();
        assert!(
            sizes[0] > sizes[1],
            "level 0 stores, level 1 compresses: {sizes:?}"
        );
        assert!(sizes[1] >= sizes[9], "{sizes:?}");
    }

    #[test]
    fn entries_read_back_and_stay_within_their_bound() {
        let entries = vec![
            ("empty".to_owned(), Vec::new()),
            ("text".to_owned(), b"row\n".repeat(5000)),
            ("noise".to_owned(), noise(200_000)),
        ];
        let archive = build(ZipOptions::default(), &entries);
        assert_reads_back(&archive, &entries);
        let bound: u64 = entries
            .iter()
            .map(|(n, d)| entry_bound(n, u64::try_from(d.len()).expect("len")))
            .sum();
        assert!(u64::try_from(archive.len()).expect("len") <= bound + END_OVERHEAD);
    }

    #[test]
    fn forced_zip64_records_read_back() {
        let entries = vec![
            ("a".to_owned(), b"alpha".to_vec()),
            ("b".to_owned(), noise(70_000)),
        ];
        let archive = build(
            ZipOptions {
                force_zip64: true,
                ..ZipOptions::default()
            },
            &entries,
        );
        assert!(archive.windows(4).any(|w| w == b"PK\x06\x06"));
        assert_reads_back(&archive, &entries);
    }

    /// Pins the end record's 16-bit entry count wrapping: past 65 535 entries the reader must be
    /// sent to the ZIP64 record instead of seeing a handful of entries.
    #[test]
    fn more_than_65535_entries_use_the_zip64_end_record() {
        let entries: Vec<(String, Vec<u8>)> =
            (0..65_600).map(|i| (format!("e{i}"), Vec::new())).collect();
        let archive = build(ZipOptions::default(), &entries);
        let reader = ::zip::ZipArchive::new(Cursor::new(&archive)).expect("archive");
        assert_eq!(reader.len(), entries.len());
    }

    #[test]
    fn identical_input_gives_identical_bytes() {
        let entries = vec![("a".to_owned(), noise(50_000))];
        assert_eq!(
            build(ZipOptions::default(), &entries),
            build(ZipOptions::default(), &entries)
        );
    }

    #[test]
    fn timestamps_outside_the_dos_range_are_clamped() {
        assert_eq!(dos_datetime(datetime!(1970-01-01 0:00 UTC)).0, 1 << 5 | 1);
        assert_eq!(dos_datetime(datetime!(2200-01-01 0:00 UTC)).0 >> 9, 127);
    }
}
