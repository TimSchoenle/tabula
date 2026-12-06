//! `tabula_archive::PartKey`, which seals every extracted part at rest and opens it again for
//! assembly, from a blob store the engine does not trust to keep bytes intact.
//!
//! # Oracle
//!
//! - A sealed part is `sealed_part_len(n)` bytes for `n` bytes of plaintext, and opens to
//!   exactly that plaintext, however the plaintext was chunked going in and the ciphertext coming
//!   back.
//! - Any change to the stored bytes (a flipped bit, a truncation, even to a chunk boundary,
//!   appended bytes), opening it under another blob key, or with another job's key, fails: the
//!   open either refuses or ends its stream with an error. It never completes, so a reader can
//!   never take a damaged or swapped part for a whole one.
//! - A plaintext stream that fails makes the sealed stream fail.
//!
//! # Input
//!
//! One directive per line, values unescaped:
//!
//! - `b:=bytes` appends literal plaintext; `n:=len` appends `len` patterned bytes, capped so the
//!   whole plaintext stays under 300 000 bytes (a few 64 KiB chunks);
//! - `i:=a,b,…` and `o:=a,b,…` chunk the plaintext going in and the ciphertext coming back;
//! - `x:=pos` flips the low bit of the stored byte at `pos` (modulo its length), `t:=len`
//!   truncates the stored part to `len` bytes if that is shorter, `a:=bytes` appends to it;
//! - `k:` opens under another blob key, `j:` with the key wrapped for another job;
//! - `e:` makes the plaintext stream fail after its first chunk.

use std::collections::HashMap;
use std::sync::OnceLock;

use base64::Engine as _;
use bytes::Bytes;
use futures::executor::block_on;
use futures::{StreamExt as _, stream};
use secrecy::SecretString;
use tabula_archive::{AesKeyRing, PartKey, sealed_part_len};
use tabula_core::{ByteStream, JobId};

use crate::support::{chunked, directives, sizes, uint};

const MAX_PLAINTEXT: usize = 300_000;
const BLOB_KEY: &str = "jobs/0/sections/section-orders/part-00000.lease.ndjson";
const OTHER_KEY: &str = "jobs/0/sections/section-orders/part-00001.lease.ndjson";

/// One fixed key ring: the oracle's claims hold for any key.
fn ring() -> &'static AesKeyRing {
    static RING: OnceLock<AesKeyRing> = OnceLock::new();
    RING.get_or_init(|| {
        let key: Vec<u8> = (0..32).map(|b| b * 7 + 3).collect();
        let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
        AesKeyRing::from_base64("fuzz", [("fuzz", &key)]).expect("a valid ring")
    })
}

#[derive(Default)]
struct Plan {
    plaintext: Vec<u8>,
    seal_chunks: Vec<usize>,
    open_chunks: Vec<usize>,
    flips: Vec<u64>,
    truncate: Option<u64>,
    append: Vec<u8>,
    other_key: bool,
    other_job: bool,
    failing_source: bool,
}

impl Plan {
    fn parse(data: &str) -> Self {
        let mut plan = Self::default();
        for directive in directives(data) {
            let room = MAX_PLAINTEXT - plan.plaintext.len();
            match directive.kind {
                "b" => plan
                    .plaintext
                    .extend_from_slice(&directive.value[..directive.value.len().min(room)]),
                "n" => {
                    let len = usize::try_from(uint(&directive.value)).unwrap_or(usize::MAX);
                    let at = plan.plaintext.len();
                    plan.plaintext.extend(
                        (at..at + len.min(room)).map(|i| u8::try_from(i % 251).unwrap_or(0)),
                    );
                }
                "i" => plan.seal_chunks = sizes(&directive.value),
                "o" => plan.open_chunks = sizes(&directive.value),
                "x" => plan.flips.push(uint(&directive.value)),
                "t" => plan.truncate = Some(uint(&directive.value)),
                "a" => plan.append.extend_from_slice(&directive.value),
                "k" => plan.other_key = true,
                "j" => plan.other_job = true,
                "e" => plan.failing_source = true,
                _ => {}
            }
        }
        plan
    }
}

fn source(pieces: Vec<Vec<u8>>, fail_after_first: bool) -> ByteStream {
    let mut items: Vec<std::io::Result<Bytes>> =
        pieces.into_iter().map(|p| Ok(Bytes::from(p))).collect();
    if fail_after_first {
        items.truncate(1);
        items.push(Err(std::io::Error::other("the source failed")));
    }
    Box::pin(stream::iter(items))
}

fn collect(body: ByteStream) -> std::io::Result<Vec<u8>> {
    let chunks: Vec<std::io::Result<Bytes>> = block_on(body.collect());
    let mut out = Vec::new();
    for chunk in chunks {
        out.extend_from_slice(&chunk?);
    }
    Ok(out)
}

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When a sealed part does not round-trip, or a damaged one opens.
pub fn check(data: &str) {
    let plan = Plan::parse(data);
    let job = JobId::new();
    let (key, wrapped) = PartKey::generate(ring(), job).expect("a key is generated");

    let pieces = chunked(&plan.plaintext, &plan.seal_chunks);
    let sealed = key
        .seal(BLOB_KEY, source(pieces, plan.failing_source))
        .expect("seal");
    let sealed = collect(sealed);
    if plan.failing_source {
        assert!(sealed.is_err(), "a failing plaintext stream sealed cleanly");
        return;
    }
    let mut stored = sealed.expect("sealing a whole stream succeeds");
    let len = u64::try_from(plan.plaintext.len()).expect("fits");
    assert_eq!(
        u64::try_from(stored.len()).expect("fits"),
        sealed_part_len(len),
        "sealed length of {len} bytes"
    );

    // A sealed part is never empty: it holds a header, a nonce prefix and a tag at least.
    let stored_len = u64::try_from(stored.len()).expect("fits");
    let mut flips: HashMap<u64, u32> = HashMap::new();
    for pos in &plan.flips {
        *flips.entry(pos % stored_len).or_default() += 1;
    }
    let mut damaged = false;
    // Two flips of one byte cancel out.
    for (at, count) in flips {
        if count % 2 == 1 {
            stored[usize::try_from(at).expect("below a usize length")] ^= 1;
            damaged = true;
        }
    }
    if let Some(cut) = plan.truncate
        && cut < u64::try_from(stored.len()).expect("fits")
    {
        stored.truncate(usize::try_from(cut).expect("shorter than a usize"));
        damaged = true;
    }
    if !plan.append.is_empty() {
        stored.extend_from_slice(&plan.append);
        damaged = true;
    }

    let key_for_open = if plan.other_job {
        match PartKey::unwrap(ring(), JobId::new(), &wrapped) {
            Ok(_) => panic!("a part key unwrapped for another job"),
            Err(_) => return,
        }
    } else {
        PartKey::unwrap(ring(), job, &wrapped).expect("the job's own key unwraps")
    };
    let blob_key = if plan.other_key { OTHER_KEY } else { BLOB_KEY };
    let body = source(chunked(&stored, &plan.open_chunks), false);
    let result = key_for_open.open(blob_key, body).map(collect);
    if damaged || plan.other_key {
        assert!(
            !matches!(result, Ok(Ok(_))),
            "a damaged or swapped part opened completely"
        );
    } else {
        let plaintext = result.expect("open").expect("an intact part opens");
        assert!(
            plaintext == plan.plaintext,
            "an intact part opened to other bytes"
        );
    }
}
