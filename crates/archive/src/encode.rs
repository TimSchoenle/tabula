//! Rewrites a part's NDJSON rows as the archive's [`ExportEncoding`] while it streams.
//!
//! Parts are stored as NDJSON whatever the encoding, so a host can change its encoding without
//! touching parts already written; the conversion happens at assembly. Every converter streams:
//! it holds at most one row besides its output.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde::de::IgnoredAny;
use serde_json::value::RawValue;

use crate::assemble::ArchiveError;

/// How rows are written into an archive's part entries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "snake_case")
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub enum ExportEncoding {
    /// One JSON object per line, as the section wrote it (`.ndjson`).
    #[default]
    Ndjson,
    /// One JSON array of the rows, one row per line (`.json`). Rows are copied verbatim.
    Json,
    /// RFC 4180 CSV with a header row (`.csv`): one column per top-level key, in the order
    /// keys first appear in the part. A string cell holds the string, `null` or a missing key
    /// an empty cell, and any other value its compact JSON. Every row must be a JSON object.
    Csv,
}

impl ExportEncoding {
    /// The name configuration and the manifest use.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ndjson => "ndjson",
            Self::Json => "json",
            Self::Csv => "csv",
        }
    }

    /// The file extension of a part entry, without the dot.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        self.as_str()
    }
}

/// Splits a byte stream into lines without the `\n`. An empty line is skipped; a last line
/// without a newline still counts.
#[derive(Default)]
struct Lines {
    pending: Vec<u8>,
}

impl Lines {
    fn push(
        &mut self,
        mut chunk: &[u8],
        mut each: impl FnMut(&[u8]) -> Result<(), ArchiveError>,
    ) -> Result<(), ArchiveError> {
        while let Some(end) = chunk.iter().position(|&b| b == b'\n') {
            let (line, rest) = (&chunk[..end], &chunk[end + 1..]);
            if self.pending.is_empty() {
                if !line.is_empty() {
                    each(line)?;
                }
            } else {
                self.pending.extend_from_slice(line);
                let joined = std::mem::take(&mut self.pending);
                let result = each(&joined);
                self.pending = joined;
                self.pending.clear();
                result?;
            }
            chunk = rest;
        }
        self.pending.extend_from_slice(chunk);
        Ok(())
    }

    fn finish(
        &mut self,
        each: impl FnOnce(&[u8]) -> Result<(), ArchiveError>,
    ) -> Result<(), ArchiveError> {
        let last = std::mem::take(&mut self.pending);
        if last.is_empty() { Ok(()) } else { each(&last) }
    }
}

/// Collects a part's CSV columns: its top-level keys in the order they first appear. Within
/// one row keys come sorted, as `serde_json` reads objects without keeping their order.
#[derive(Default)]
pub(crate) struct ColumnScan {
    lines: Lines,
    seen: HashSet<String>,
    columns: Vec<String>,
}

impl ColumnScan {
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<(), ArchiveError> {
        let Self {
            lines,
            seen,
            columns,
        } = self;
        lines.push(chunk, |line| scan_row(line, seen, columns))
    }

    pub(crate) fn finish(mut self) -> Result<Arc<[String]>, ArchiveError> {
        let Self {
            lines,
            seen,
            columns,
        } = &mut self;
        lines.finish(|line| scan_row(line, seen, columns))?;
        Ok(self.columns.into())
    }
}

fn scan_row(
    line: &[u8],
    seen: &mut HashSet<String>,
    columns: &mut Vec<String>,
) -> Result<(), ArchiveError> {
    #[expect(
        clippy::zero_sized_map_values,
        reason = "only the keys are kept; `IgnoredAny` skips each value without building it"
    )]
    let row: BTreeMap<String, IgnoredAny> =
        serde_json::from_slice(line).map_err(|_| ArchiveError::RowNotObject)?;
    for key in row.into_keys() {
        if !seen.contains(&key) {
            seen.insert(key.clone());
            columns.push(key);
        }
    }
    Ok(())
}

/// Turns a part's NDJSON into its entry's bytes.
pub(crate) struct Converter {
    lines: Lines,
    kind: Kind,
    rows: u64,
}

enum Kind {
    Ndjson,
    Json,
    Csv(Arc<[String]>),
}

impl Converter {
    /// A converter to `encoding`. CSV needs the part's columns ([`ColumnScan`]); without them
    /// it writes no columns.
    pub(crate) fn new(encoding: ExportEncoding, columns: Option<Arc<[String]>>) -> Self {
        let kind = match encoding {
            ExportEncoding::Ndjson => Kind::Ndjson,
            ExportEncoding::Json => Kind::Json,
            ExportEncoding::Csv => Kind::Csv(columns.unwrap_or_else(|| Arc::from([]))),
        };
        Self {
            lines: Lines::default(),
            kind,
            rows: 0,
        }
    }

    /// What comes before the first row.
    pub(crate) fn start(&self, out: &mut Vec<u8>) {
        match &self.kind {
            Kind::Ndjson => {}
            Kind::Json => out.push(b'['),
            Kind::Csv(columns) => {
                if !columns.is_empty() {
                    for (i, column) in columns.iter().enumerate() {
                        if i > 0 {
                            out.push(b',');
                        }
                        csv_field(column, out);
                    }
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
    }

    /// Converts `chunk`. NDJSON passes through without a copy; otherwise the output goes to
    /// `buf`, which is cleared first.
    pub(crate) fn push<'c>(
        &mut self,
        chunk: &'c [u8],
        buf: &'c mut Vec<u8>,
    ) -> Result<&'c [u8], ArchiveError> {
        if matches!(self.kind, Kind::Ndjson) {
            return Ok(chunk);
        }
        buf.clear();
        let Self { lines, kind, rows } = self;
        lines.push(chunk, |line| row(kind, rows, line, buf))?;
        Ok(buf)
    }

    /// What comes after the last row, written to `out`.
    pub(crate) fn finish(mut self, out: &mut Vec<u8>) -> Result<(), ArchiveError> {
        let Self { lines, kind, rows } = &mut self;
        if matches!(kind, Kind::Ndjson) {
            return Ok(());
        }
        lines.finish(|line| row(kind, rows, line, out))?;
        if matches!(kind, Kind::Json) {
            out.extend_from_slice(if *rows == 0 { b"]\n" } else { b"\n]\n" });
        }
        Ok(())
    }
}

fn row(kind: &Kind, rows: &mut u64, line: &[u8], out: &mut Vec<u8>) -> Result<(), ArchiveError> {
    match kind {
        Kind::Ndjson => unreachable!("NDJSON passes through"),
        Kind::Json => {
            out.extend_from_slice(if *rows == 0 { b"\n" } else { b",\n" });
            out.extend_from_slice(line);
        }
        Kind::Csv(columns) => {
            // Cells stay as their JSON text: reparsing numbers could change them, and building
            // nested values would hit serde_json's recursion limit on deep but valid rows.
            let object: BTreeMap<String, &RawValue> =
                serde_json::from_slice(line).map_err(|_| ArchiveError::RowNotObject)?;
            for (i, column) in columns.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                if let Some(value) = object.get(column.as_str()) {
                    cell(value, out)?;
                }
            }
            out.extend_from_slice(b"\r\n");
        }
    }
    *rows = rows.saturating_add(1);
    Ok(())
}

/// Writes a cell: a string as its text, `null` as nothing, anything else as its JSON text.
fn cell(value: &RawValue, out: &mut Vec<u8>) -> Result<(), ArchiveError> {
    let json = value.get();
    if json == "null" {
        return Ok(());
    }
    if json.starts_with('"') {
        let text: String = serde_json::from_str(json).map_err(|_| ArchiveError::RowNotObject)?;
        csv_field(&text, out);
    } else {
        csv_field(json, out);
    }
    Ok(())
}

/// Writes one field, quoted when it holds a comma, quote or line break, with quotes doubled.
fn csv_field(text: &str, out: &mut Vec<u8>) {
    if text
        .bytes()
        .any(|b| matches!(b, b',' | b'"' | b'\r' | b'\n'))
    {
        out.push(b'"');
        for byte in text.bytes() {
            if byte == b'"' {
                out.push(b'"');
            }
            out.push(byte);
        }
        out.push(b'"');
    } else {
        out.extend_from_slice(text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    /// Converts `input` fed in chunks of `size`, as assembly streams it.
    fn convert(
        encoding: ExportEncoding,
        input: &[u8],
        size: usize,
    ) -> Result<String, ArchiveError> {
        let columns = if encoding == ExportEncoding::Csv {
            let mut scan = ColumnScan::default();
            for chunk in input.chunks(size) {
                scan.push(chunk)?;
            }
            Some(scan.finish()?)
        } else {
            None
        };
        let mut converter = Converter::new(encoding, columns);
        let mut out = Vec::new();
        converter.start(&mut out);
        let mut buf = Vec::new();
        for chunk in input.chunks(size) {
            let data = converter.push(chunk, &mut buf)?;
            out.extend_from_slice(data);
        }
        converter.finish(&mut out)?;
        Ok(String::from_utf8(out).expect("utf-8"))
    }

    const ROWS: &[u8] = b"{\"name\":\"Ada\",\"id\":1}\n{\"id\":2,\"note\":\"a, \\\"b\\\"\\nc\",\"tags\":[1,2],\"name\":null}\n";

    #[test]
    fn json_wraps_the_rows_in_an_array() {
        for size in [1, 3, 1024] {
            let json = convert(ExportEncoding::Json, ROWS, size).expect("json");
            assert_eq!(
                json,
                "[\n{\"name\":\"Ada\",\"id\":1},\n{\"id\":2,\"note\":\"a, \\\"b\\\"\\nc\",\"tags\":[1,2],\"name\":null}\n]\n"
            );
            let parsed: Vec<Value> = serde_json::from_str(&json).expect("valid JSON");
            assert_eq!(parsed.len(), 2);
        }
    }

    #[test]
    fn an_empty_part_is_an_empty_array_or_file() {
        assert_eq!(convert(ExportEncoding::Json, b"", 8).expect("json"), "[]\n");
        assert_eq!(convert(ExportEncoding::Csv, b"", 8).expect("csv"), "");
        assert_eq!(convert(ExportEncoding::Ndjson, b"", 8).expect("ndjson"), "");
    }

    #[test]
    fn csv_has_a_column_per_key_in_first_appearance_order() {
        for size in [1, 5, 1024] {
            let csv = convert(ExportEncoding::Csv, ROWS, size).expect("csv");
            assert_eq!(
                csv,
                "id,name,note,tags\r\n1,Ada,,\r\n2,,\"a, \"\"b\"\"\nc\",\"[1,2]\"\r\n"
            );
        }
    }

    #[test]
    fn a_last_row_without_a_newline_still_counts() {
        let csv = convert(ExportEncoding::Csv, b"{\"a\":1}\n\n{\"a\":2}", 2).expect("csv");
        assert_eq!(csv, "a\r\n1\r\n2\r\n");
        let json = convert(ExportEncoding::Json, b"{\"a\":1}", 2).expect("json");
        assert_eq!(json, "[\n{\"a\":1}\n]\n");
    }

    #[test]
    fn csv_keeps_numbers_deep_values_and_escaped_keys_as_written() {
        let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        let input = format!("{{\"n\":1.5777777777770001,\"d\":{deep},\"k\\u0021\":\"x\"}}\n");
        let csv = convert(ExportEncoding::Csv, input.as_bytes(), 64).expect("csv");
        assert_eq!(csv, format!("d,k!,n\r\n{deep},x,1.5777777777770001\r\n"));
    }

    #[test]
    fn csv_refuses_a_row_that_is_not_an_object() {
        for input in [&b"[1,2]\n"[..], b"{\"a\":1}\n42\n", b"{not json}\n"] {
            assert!(matches!(
                convert(ExportEncoding::Csv, input, 4),
                Err(ArchiveError::RowNotObject)
            ));
        }
    }

    #[test]
    fn ndjson_passes_through_untouched() {
        assert_eq!(
            convert(ExportEncoding::Ndjson, ROWS, 7)
                .expect("ndjson")
                .as_bytes(),
            ROWS
        );
    }
}
