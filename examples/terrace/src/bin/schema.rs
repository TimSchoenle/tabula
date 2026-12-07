//! Renders the configuration's reference table, example file, JSON Schema or contract.
//!
//! ```text
//! cargo run --bin schema -- --format markdown
//! cargo run --bin schema -- --format toml
//! cargo run --bin schema -- --format json-schema
//! ```

use std::process::ExitCode;
use tabula_terrace_example::{Config, documented_defaults, loader};
use terrace_config::schema::cli::Cli;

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
    Cli::new(terrace_config::cargo_app!()).main(schema)
}
