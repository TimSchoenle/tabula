# Benchmarks

Two harnesses over the same fixtures (`src/lib.rs`), in a workspace of their own so their
dependency trees stay out of the libraries' lockfile and `cargo deny` budget.

| Harness | File | Measures | Use |
|---|---|---|---|
| gungraun (callgrind) | `benches/instructions.rs` | instruction counts, cache hits | the PR gate: deterministic, so a threshold does not flake on shared runners |
| criterion | `benches/wall.rs` | wall-clock time and throughput | on demand: real timings, larger inputs |

```bash
cd bench
cargo bench --bench wall                 # criterion
cargo install gungraun-runner --version 0.20.1 --locked   # once; must match `gungraun` in Cargo.lock
cargo bench --bench instructions         # needs valgrind
```

The key-encryption key, the rows and the clock are fixed, so counts compare across runs and
machines. Data keys, nonces and ids stay random; they cost the same whatever their value. A
gungraun run keeps the previous run's numbers and prints the change beside each;
`--save-baseline=<name>` and `--baseline=<name>` compare against a named one. CI measures the
pull request's base and fails a bench whose instruction count grows by more than 5%.

## What is measured

- `part`: sealing and opening one extract part (1 MiB under gungraun, 4 MiB under criterion).
- `assemble`: four sealed parts into one sealed volume, at DEFLATE levels 1 and 6 (and 9 under
  criterion): opening the parts, checking them against their records, compressing and sealing.
- `volume_range`: a 64 KiB range from the middle of an assembled volume (and 1 MiB under
  criterion): what serving a resumed download costs.
- `ticket_digest`: a download ticket's digest under SHA-256 and under HMAC-SHA-256.

Assembly compresses every entry, parts and metadata alike, on Tokio's blocking pool. Callgrind
toggles collection per thread, so the `assemble` bench adds the compressor (`EntryEncoder::write`)
as a second entry point; without it the counts would leave out the compression. In the gungraun benches, setup and the drop of
whatever setup built happen outside the measurement (`teardown = discard`).
