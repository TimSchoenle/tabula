//! Test helpers for hosts of the tabula engine.
//!
//! [`conformance`] checks that a host's [`tabula_core::Section`] and
//! [`tabula_core::SectionEraser`] keep the contract the engine relies on: deterministic plans,
//! complete and idempotent erasure, and no subject data in error messages.
//!
//! [`memory`] holds in-memory stores with the semantics of `tabula-store-pg` and `tabula-blob`,
//! so a host can run the worker in its tests without Postgres or a bucket.
//!
//! [`stores`] is a conformance suite for store backends, run on the in-memory store and on
//! `tabula-store-pg` alike; [`blobs`] is the same for blob stores, run on the in-memory store and
//! every backend of `tabula-blob`.

pub mod blobs;
pub mod conformance;
pub mod memory;
pub mod stores;
