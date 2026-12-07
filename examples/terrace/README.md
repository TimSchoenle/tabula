# tabula with terrace-config

A worker process's configuration, loaded with
[terrace-config](https://github.com/TimSchoenle/terrace-config): `src/lib.rs` composes tabula's
settings types into one `Config`, and `Config::build` validates each section and opens the blob
store and the key ring. A workspace of its own, so terrace-config's dependency tree stays out of
the libraries' `Cargo.lock`.

```sh
cargo test                                   # every layer, in a sandbox (tests/load.rs)
cargo run --bin schema -- --format markdown  # the reference table; also toml, json-schema
TABULA_CONFIG=config.toml TABULA_SECRETS_DIR=/run/secrets cargo run
```

`database_url` and inline keys (`keys.keys.<id>`) are secrets: put them in the secrets directory
(`database_url`, `keys__keys__k1`) or a `_FILE` variable, not in the TOML file.
