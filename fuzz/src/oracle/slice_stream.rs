//! `tabula_core::blob::slice_stream`, which every blob store's default `get_range` and every
//! ranged download goes through.
//!
//! # Oracle
//!
//! The bytes produced are exactly `body[start..end]`, with both ends clamped to the body and an
//! empty or inverted range producing nothing, whatever the chunking. A source that fails, or
//! never answers, after the range does not fail or stall a read that never needed those bytes;
//! a failure inside the range is reported, never swallowed into a short read.
//!
//! # Input
//!
//! One directive per line, the value unescaped: `c:=bytes` appends a chunk, `r:=start,end` sets
//! the range (garbage reads as 0, overflow saturates), `f:` ends the source with an error, and
//! `p:` ends it with a chunk that never arrives.

use bytes::Bytes;
use futures::executor::block_on;
use futures::{StreamExt as _, stream};
use tabula_core::ByteStream;
use tabula_core::blob::slice_stream;

use crate::support::{directives, uint};

/// What follows the chunks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tail {
    End,
    Fail,
    Pending,
}

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When the slice differs from the model.
pub fn check(data: &str) {
    let mut chunks = Vec::new();
    let (mut start, mut end) = (0, u64::MAX);
    let mut tail = Tail::End;
    for directive in directives(data) {
        match directive.kind {
            "c" => chunks.push(Bytes::from(directive.value)),
            "r" => {
                let mut bounds = directive.value.splitn(2, |b| *b == b',');
                start = uint(bounds.next().unwrap_or_default());
                end = uint(bounds.next().unwrap_or_default());
            }
            "f" => tail = Tail::Fail,
            "p" => tail = Tail::Pending,
            _ => {}
        }
    }
    let body: Vec<u8> = chunks.concat();
    let len = u64::try_from(body.len()).expect("fits");
    let needs_tail = end > len && start < end;
    if tail == Tail::Pending && needs_tail {
        // The read would rightly wait forever; that is not a finding.
        return;
    }
    let source: ByteStream = {
        let chunks = stream::iter(chunks.into_iter().map(Ok));
        match tail {
            Tail::End => Box::pin(chunks),
            Tail::Fail => Box::pin(chunks.chain(stream::iter([Err(std::io::Error::other(
                "the source failed",
            ))]))),
            Tail::Pending => Box::pin(chunks.chain(stream::pending())),
        }
    };
    let collected: Result<Vec<Bytes>, std::io::Error> =
        block_on(slice_stream(source, start, end).collect::<Vec<_>>())
            .into_iter()
            .collect();
    if tail == Tail::Fail && needs_tail {
        assert!(
            collected.is_err(),
            "a failure the range reached was swallowed: {start}..{end} of {len}"
        );
        return;
    }
    let got = collected
        .unwrap_or_else(|e| panic!("{start}..{end} of {len} failed: {e}"))
        .concat();
    let from = usize::try_from(start.min(len)).expect("fits");
    let to = usize::try_from(end.min(len)).expect("fits");
    let expected = if from < to { &body[from..to] } else { &[][..] };
    assert_eq!(got, expected, "{start}..{end} of {len}");
}
