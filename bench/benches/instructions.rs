//! Instruction-count benchmarks (gungraun, under callgrind): the PR gate.
//!
//! Instruction counts do not move with a neighbour's load the way wall-clock time does, so a
//! threshold on them catches a real regression without flaking. Setup (keys, sealed parts,
//! assembled volumes) runs outside the measurement.

#![expect(
    missing_docs,
    reason = "the gungraun macros generate undocumented modules"
)]

use std::hint::black_box;

use gungraun::Callgrind;
use gungraun::prelude::*;
use tabula_archive::{PartKey, SealedVolume, open_volume_range};
use tabula_bench::{
    Export, PART_KEY, assemble_export, block_on, chunks, drain, export, hashers, ndjson, part_key,
    sealed, volume, warm,
};
use tabula_core::{Ticket, TicketHasher};

const MIB: usize = 1 << 20;

/// Drops a benchmark's return value, and with it the setup it hands back, outside the
/// measurement.
fn discard<T>(value: T) {
    drop(black_box(value));
}

fn plain_part() -> (PartKey, Vec<u8>) {
    warm();
    (part_key().0, ndjson(MIB))
}

fn sealed_part() -> (PartKey, Vec<u8>) {
    warm();
    let (key, _, _) = part_key();
    let body = sealed(&key, &ndjson(MIB));
    (key, body)
}

#[library_benchmark]
#[bench::one_mib(setup = plain_part, teardown = discard)]
fn part_seal((key, plaintext): (PartKey, Vec<u8>)) -> (usize, PartKey) {
    let body = key.seal(PART_KEY, chunks(&plaintext)).expect("seal");
    let len = block_on(drain(body)).len();
    (black_box(len), key)
}

#[library_benchmark]
#[bench::one_mib(setup = sealed_part, teardown = discard)]
fn part_open((key, body): (PartKey, Vec<u8>)) -> (usize, PartKey) {
    let plain = key.open(PART_KEY, chunks(&body)).expect("open");
    let len = block_on(drain(plain)).len();
    (black_box(len), key)
}

fn four_parts() -> Export {
    warm();
    export(4, MIB / 4)
}

fn four_parts_at(level: u32) -> (Export, u32) {
    (four_parts(), level)
}

// Assembly compresses on Tokio's blocking pool, outside the benchmark function: callgrind
// toggles collection per thread, so the compressor's entry point is a second toggle.
#[library_benchmark(
    config = LibraryBenchmarkConfig::default()
        .tool(Callgrind::with_args(["--toggle-collect=<tabula_archive::zip::EntryEncoder>::write"]))
)]
#[bench::level_1(args = (1), setup = four_parts_at, teardown = discard)]
#[bench::level_6(args = (6), setup = four_parts_at, teardown = discard)]
fn assemble((export, level): (Export, u32)) -> (usize, Export) {
    let artifacts = assemble_export(&export, black_box(level));
    (black_box(artifacts.len()), export)
}

fn assembled() -> (Export, SealedVolume) {
    let export = four_parts();
    let sealed = volume(&assemble_export(&export, 1));
    (export, sealed)
}

#[library_benchmark]
#[bench::middle_64_kib(setup = assembled, teardown = discard)]
fn volume_range((export, sealed): (Export, SealedVolume)) -> (usize, Export) {
    let start = sealed.bytes / 2;
    let body = block_on(open_volume_range(
        export.blobs.as_ref(),
        &export.keys,
        &sealed,
        start,
        start + 64 * 1024,
    ))
    .expect("open");
    let len = block_on(drain(body)).len();
    (black_box(len), export)
}

fn sha256_ticket() -> (TicketHasher, Ticket) {
    (hashers().0, Ticket::generate())
}

fn hmac_ticket() -> (TicketHasher, Ticket) {
    (hashers().1, Ticket::generate())
}

#[library_benchmark]
#[bench::sha256(setup = sha256_ticket, teardown = discard)]
#[bench::hmac(setup = hmac_ticket, teardown = discard)]
fn ticket_digest((hasher, ticket): (TicketHasher, Ticket)) -> (usize, TicketHasher) {
    let digest = hasher.digest(black_box(&ticket));
    (black_box(digest.as_str().len()), hasher)
}

library_benchmark_group!(name = parts, benchmarks = [part_seal, part_open]);
library_benchmark_group!(name = volumes, benchmarks = [assemble, volume_range]);
library_benchmark_group!(name = tickets, benchmarks = [ticket_digest]);

main!(library_benchmark_groups = parts, volumes, tickets);
