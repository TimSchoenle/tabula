//! Wall-clock benchmarks (criterion): throughput of sealing, assembling and serving an export.
//! Noisy on shared runners, so these run on demand; the PR gate counts instructions instead
//! (`instructions.rs`).

use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tabula_archive::open_volume_range;
use tabula_bench::{
    PART_KEY, assemble_export, block_on, chunks, drain, export, hashers, ndjson, part_key, sealed,
    volume,
};
use tabula_core::Ticket;

const MIB: usize = 1 << 20;

fn parts(c: &mut Criterion) {
    let (key, _, _) = part_key();
    let plaintext = ndjson(4 * MIB);
    let body = sealed(&key, &plaintext);
    let mut group = c.benchmark_group("part");
    group.throughput(Throughput::Bytes(plaintext.len() as u64));
    group.bench_function("seal_4mib", |b| {
        b.iter(|| {
            block_on(drain(
                key.seal(PART_KEY, chunks(black_box(&plaintext)))
                    .expect("seal"),
            ))
        });
    });
    group.bench_function("open_4mib", |b| {
        b.iter(|| {
            block_on(drain(
                key.open(PART_KEY, chunks(black_box(&body))).expect("open"),
            ))
        });
    });
    group.finish();
}

fn volumes(c: &mut Criterion) {
    let mut group = c.benchmark_group("assemble");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(4 * MIB as u64));
    for level in [1, 6, 9] {
        group.bench_with_input(BenchmarkId::new("4x1mib", level), &level, |b, &level| {
            b.iter_batched(
                || export(4, MIB),
                |export| assemble_export(&export, level),
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();

    let export = export(4, MIB);
    let sealed = volume(&assemble_export(&export, 1));
    let mut group = c.benchmark_group("volume_range");
    for (name, len) in [("64kib", 64 * 1024), ("1mib", MIB as u64)] {
        group.throughput(Throughput::Bytes(len));
        group.bench_function(name, |b| {
            let start = sealed.bytes / 2;
            b.iter(|| {
                let body = block_on(open_volume_range(
                    export.blobs.as_ref(),
                    &export.keys,
                    &sealed,
                    black_box(start),
                    start + len,
                ))
                .expect("open");
                block_on(drain(body))
            });
        });
    }
    group.finish();
}

fn tickets(c: &mut Criterion) {
    let (sha256, hmac) = hashers();
    let ticket = Ticket::generate();
    let mut group = c.benchmark_group("ticket_digest");
    group.bench_function("sha256", |b| b.iter(|| sha256.digest(black_box(&ticket))));
    group.bench_function("hmac", |b| b.iter(|| hmac.digest(black_box(&ticket))));
    group.finish();
}

criterion_group!(benches, parts, volumes, tickets);
criterion_main!(benches);
