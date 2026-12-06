//! Test helpers for hosts of the tabula engine.
//!
//! [`conformance`] checks that a host's [`tabula_core::Section`] and
//! [`tabula_core::SectionEraser`] keep the contract the engine relies on: deterministic plans,
//! complete and idempotent erasure, and no subject data in error messages.

pub mod conformance;
