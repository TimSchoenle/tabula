//! The fuzz oracles, as an ordinary library.
//!
//! Each `fuzz_targets/*.rs` binary is a shim over one `check` function in [`oracle`]. The bodies
//! live here so that `tests/seeds.rs` can replay every committed seed, and a deterministic sweep,
//! through them on a plain `cargo test`: `cargo fuzz` needs a nightly-only sanitizer, and an
//! oracle that only runs under it is an oracle nobody checks. The seeds are a regression suite
//! that runs anywhere; the fuzzer is what finds new inputs to add to it.

pub mod oracle;
pub mod support;
