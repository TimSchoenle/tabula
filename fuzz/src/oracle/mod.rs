//! One module per fuzz target. Each exposes `check(&str)`, which panics on a finding.
//!
//! Totality (an `Ok` or a typed error, never a panic) is the floor, not the point. Each oracle
//! computes, independently of the code under test, what the input it built *should* produce, and
//! asserts it. Each module's doc states its oracle and its input grammar.

pub mod identifiers;
pub mod link_header;
pub mod retry_after;
pub mod sealed_part;
pub mod slice_stream;
pub mod ticket;
pub mod time_windows;
pub mod volume;
