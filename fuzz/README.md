# Fuzzing

Four oracles over the parts of tabula that read untrusted input or guard data at rest,
reachable two ways.

## Without libFuzzer, on any toolchain

```bash
cd fuzz && cargo test
```

Replays every committed seed, and everything a campaign promoted into `corpus/`, through the
matching oracle, then runs a deterministic generated sweep over the tokens that sit on a rule
boundary. This is what CI gates on, and it is why the oracle bodies live in `src/oracle/` rather
than in the target binaries: `cargo fuzz` needs a nightly-only sanitizer, and an oracle that only
runs under one toolchain is an oracle nobody checks.

`TABULA_FUZZ_ITERATIONS` sets the sweep budget per oracle (a tenth of it for `sealed_part` and `volume`). It
defaults to 500, so the suite stays under a second; CI raises it. The directory's
`rust-toolchain.toml` selects nightly, so this needs a nightly toolchain installed but no
sanitizer.

## With libFuzzer

Run from the **repository root**, not from here.

```bash
cargo install cargo-fuzz
cargo +nightly fuzz run sealed_part fuzz/corpus/sealed_part fuzz/seeds/sealed_part -- -dict=fuzz/dictionaries/tabula.dict
```

Any target name from the table below works in place of `sealed_part`. `+nightly` is explicit
because `cargo fuzz` runs from the root, where this directory's `rust-toolchain.toml` does not
apply.

The **first** directory on the command line is the one libFuzzer writes newly discovered inputs
into, which is why `corpus/` comes before `seeds/`: `seeds/` is committed and only ever read.

A crash leaves its input under `fuzz/artifacts/<target>/`. Every input is readable text, so read
it, decide whether the crate or the oracle is wrong, and keep it as a named file in
`seeds/<target>/` once it is fixed: from then on `cargo test` replays it everywhere.

## The targets

| Target | Code under test | The claim it defends |
|---|---|---|
| `identifiers` | `TenantId`, `SubjectRef`, `WorkerId`, `SectionName`, `TaskClass`, `BlobKey` | each accepts exactly what its documented rule allows, reads back unchanged, and round-trips through JSON; a blob key never names a parent, absolute or hidden path |
| `ticket` | `Ticket::parse`, `TicketDigest::new`, `TicketHasher`, `TicketScheme::hmac` | a ticket is accepted only in the one spelling `generate` writes, its digests are valid, stable and differ per scheme, and HMAC keys start at 32 bytes |
| `slice_stream` | `tabula_core::blob::slice_stream` | a ranged read yields exactly the clamped slice whatever the chunking, a failure inside the range is reported, and a failing or stalled source after it is never polled |
| `sealed_part` | `tabula_archive::PartKey` | a sealed part has the documented size and opens to its plaintext whatever the chunking; a flipped bit, a truncation (even to a chunk boundary), appended bytes, another blob key or another job's key never opens completely; a failing plaintext stream fails the seal |
| `retry_after` | `tabula_http::retry_after` | a single `Retry-After` reads as delay seconds or an HTTP date relative to the clock, capped at `MAX_RETRY_AFTER`; a repeated, non-ASCII or malformed one reads as `None` |
| `link_header` | `tabula_http::sources::next_link` | the first unanchored link whose first `rel` lists `next` wins, quoted values never split a parameter or a link, and a found target comes from a header that names `next` |
| `time_windows` | `tabula_http::time_windows`, `Window::from_partition` | a range splits into `ceil(range / span)` consecutive windows that read back, start at `from`, end at `as_of` and span exactly the span but the last; zero spans and more than `MAX_WINDOWS` windows are refused |
| `volume` | `tabula_archive::open_volume`, `open_volume_range` (volumes sealed through the `testing` feature) | a volume of either format has the documented size and opens, whole or by range, to exactly its plaintext whatever the store's chunking; opened as another volume it never completes; damaged or with a wrong recorded size it never opens whole, and a range read of it never returns a byte that is not the original |

Each oracle computes, independently of the code under test, what the input it built *should*
produce, then asserts it. Totality (an `Ok` or a typed error, never a panic) is the floor, not the
point. Each oracle's module doc states its oracle and its input grammar.

## Input shape

Readable text rather than a derived `Arbitrary` struct, so seeds stay greppable and a crash
artefact can be read without a decoder. One directive per line, `kind:key=value`; anything that
does not parse is skipped, so a mutation that corrupts one line still exercises the rest.
`\n`, `\r`, `\t`, `\\` and `\xNN` are decoded in values, so one line can carry any byte.

## Not covered yet

Sealed volumes (`open_volume`, `open_volume_range` over an assembled archive) and the job store's
state machine are the next candidates: both need more setup per input than these four.
