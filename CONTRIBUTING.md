# Contributing

## Commits

Every commit message and pull request title is a [Conventional Commit](https://www.conventionalcommits.org):
`type(scope): subject`, with an imperative, lower-case subject and no trailing period. The scope is
the crate without its `tabula-` prefix (`core`, `store-pg`, `runtime`, …) or the surface (`ci`,
`deps`). release-please reads these to write the changelog and pick the next version, so a
mistyped type mis-versions the release instead of failing anything. A breaking change says so
with `!` before the colon and a `BREAKING CHANGE:` footer; [docs/stability.md](docs/stability.md)
says what counts as breaking.

## Checks

CI runs everything below. Locally, the offline set is:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

The integration suites need Docker for Postgres and RustFS (S3):

```bash
cargo test --workspace --all-features
```

The fuzz oracles are a workspace of their own on nightly (`fuzz/README.md`). Their replay suite
needs no sanitizer:

```bash
cd fuzz && cargo test
```

The benchmarks are a workspace of their own too (`bench/README.md`). CI compares instruction
counts against the pull request's base and fails on a growth over 5%.

## Generated files

`README.md` is rendered from `.github/templates/README.md.hbs` by CI; edit the template.

`crates/store-pg/.sqlx` is the offline query data, so a build (a consumer's included) needs no
database. After changing a query or a migration, apply the migrations to a scratch database the
way the `sqlx` CI job does, then regenerate:

```bash
cd crates/store-pg
DATABASE_URL=postgres://… cargo sqlx prepare -- --all-targets --all-features
```

## Migrations

A released migration never changes: sqlx refuses to start against a database whose recorded
checksum differs. `crates/store-pg/tests/migrations.rs` pins every migration's SHA-384; a new
migration appends its line there.

## Code

- `#[expect(…, reason = "…")]`, never `#[allow]`.
- Personal data, keys and download tickets are `secrecy` types, never a `String` or `Vec<u8>`.
- A fix that could silently come back gets a test whose doc comment names the bug.
