//! Renders the server's configuration reference, example file, JSON Schema, contract and the
//! Dockerfile's contract labels, all from the types that load it.
//!
//! ```text
//! cargo run --bin schema -- --format markdown
//! cargo run --bin schema -- --format contract
//! cargo run --bin schema -- --format labels
//! ```
//!
//! `cargo xtask config-docs` writes the committed copies (`docs/config.md`, `docs/config.json`,
//! `docs/config.contract.json`, `config.example.toml`); CI regenerates them and fails on any
//! difference. Nothing here reads the environment, so the output is the same on any machine.

use std::process::ExitCode;
use tabula_server_app::{Config, documented_defaults, loader};
use terrace_config::schema::cli::Cli;
use terrace_config::schema::{App, Docs, JsonSchema, TomlExample};

fn main() -> ExitCode {
    let schema = match loader()
        .schema::<Config>()
        .with_defaults_from(&documented_defaults())
    {
        Ok(schema) => schema,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    Cli::new(
        // No `.version()`: the container build passes the release as `--version`, the only place
        // that knows one. `CARGO_PKG_VERSION` would put a version into the committed contract
        // and make it change with every release pull request.
        App::new("tabula-server").source("https://github.com/TimSchoenle/tabula"),
    )
    .json_schema(
        JsonSchema::new()
            .title("tabula-server configuration")
            .id("https://github.com/TimSchoenle/tabula/apps/server/config.schema.json"),
    )
    // Full docs: `config.example.toml` is what an operator reads first.
    .toml_example(TomlExample::new().docs(Docs::Full))
    .main(schema)
}
