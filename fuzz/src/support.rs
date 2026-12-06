//! The input grammar the oracles share.
//!
//! Every oracle takes **readable text** rather than a derived `Arbitrary` struct: seeds stay
//! greppable, and a crash artefact can be read without a decoder. One directive per line,
//! `kind:key=value`; a line that does not parse is skipped, so a mutation that corrupts one line
//! still exercises the rest.

/// The most directives one input acts on. An unbounded input would be an unbounded loop per
/// iteration, which a campaign reports as a timeout that says nothing about the crate.
pub const MAX_DIRECTIVES: usize = 64;

/// One parsed line: `kind:key=value`, with `value` unescaped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directive<'a> {
    /// Before the first `:`.
    pub kind: &'a str,
    /// Between the `:` and the first `=`; may be empty.
    pub key: &'a str,
    /// After the first `=`, through [`unescape_bytes`]; empty when the line has no `=`.
    pub value: Vec<u8>,
}

impl Directive<'_> {
    /// The value as text, with bytes that are not UTF-8 replaced by U+FFFD.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.value).into_owned()
    }
}

/// Parses the line grammar, skipping lines without a `:`.
pub fn directives(data: &str) -> impl Iterator<Item = Directive<'_>> {
    data.lines().take(MAX_DIRECTIVES).filter_map(|line| {
        let (kind, rest) = line.split_once(':')?;
        let (key, value) = rest.split_once('=').unwrap_or((rest, ""));
        Some(Directive {
            kind,
            key,
            value: unescape_bytes(value),
        })
    })
}

/// Decodes `\n`, `\r`, `\t`, `\\` and `\xNN`, so one input line can carry any byte.
pub fn unescape_bytes(raw: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        match chars.next() {
            Some('n') => out.push(b'\n'),
            Some('r') => out.push(b'\r'),
            Some('t') => out.push(b'\t'),
            Some('x') => {
                let hex: String = chars.by_ref().take(2).collect();
                match u8::from_str_radix(&hex, 16) {
                    Ok(byte) if hex.len() == 2 => out.push(byte),
                    _ => {
                        out.extend_from_slice(b"\\x");
                        out.extend_from_slice(hex.as_bytes());
                    }
                }
            }
            // An escaped backslash, and a trailing one with nothing after it, are one backslash.
            Some('\\') | None => out.push(b'\\'),
            Some(other) => {
                let mut buf = [0; 4];
                out.push(b'\\');
                out.extend_from_slice(other.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out
}

/// Parses an unsigned integer, saturating anything too large and reading garbage as zero: the
/// grammar is for steering, and a value the fuzzer mangled should still steer somewhere.
pub fn uint(value: &[u8]) -> u64 {
    let text = String::from_utf8_lossy(value);
    let text = text.trim();
    text.parse().unwrap_or_else(|_| {
        if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
            u64::MAX
        } else {
            0
        }
    })
}

/// A comma-separated list of [`uint`]s, dropping zeros.
pub fn sizes(value: &[u8]) -> Vec<usize> {
    value
        .split(|b| *b == b',')
        .map(uint)
        .filter(|n| *n > 0)
        .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
        .collect()
}

/// Splits `bytes` into pieces cycling through `sizes`; one piece when `sizes` is empty.
pub fn chunked(bytes: &[u8], sizes: &[usize]) -> Vec<Vec<u8>> {
    if sizes.is_empty() {
        return vec![bytes.to_vec()];
    }
    let mut out = Vec::new();
    let mut rest = bytes;
    for size in sizes.iter().cycle() {
        if rest.is_empty() {
            break;
        }
        let (head, tail) = rest.split_at((*size).min(rest.len()));
        out.push(head.to_vec());
        rest = tail;
    }
    out
}

/// Lowercase hex of `bytes`.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directives_split_on_the_first_colon_and_equals() {
        let parsed: Vec<_> = directives("c:a=b=c\nnot a directive\nx:k\ny:=v\\n").collect();
        assert_eq!(
            parsed,
            [
                Directive {
                    kind: "c",
                    key: "a",
                    value: b"b=c".to_vec()
                },
                Directive {
                    kind: "x",
                    key: "k",
                    value: Vec::new()
                },
                Directive {
                    kind: "y",
                    key: "",
                    value: b"v\n".to_vec()
                },
            ]
        );
    }

    #[test]
    fn escapes_decode_and_malformed_ones_stay() {
        assert_eq!(
            unescape_bytes(r"a\x00\xff\\\xg"),
            b"a\x00\xff\\\\xg".to_vec()
        );
    }

    #[test]
    fn chunks_cycle_through_the_sizes() {
        assert_eq!(
            chunked(b"abcdef", &[1, 2]),
            [b"a".to_vec(), b"bc".to_vec(), b"d".to_vec(), b"ef".to_vec()]
        );
        assert_eq!(chunked(b"", &[3]), Vec::<Vec<u8>>::new());
    }
}
