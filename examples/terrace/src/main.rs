//! Loads the configuration from every terrace-config layer, checks it, and prints what was built.
//!
//! ```text
//! TABULA_CONFIG=config.toml TABULA_SECRETS_DIR=/run/secrets cargo run
//! ```

use std::process::ExitCode;
use tabula_terrace_example::{Config, loader};

fn main() -> ExitCode {
    let config: Config = match loader().load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("cannot load the configuration: {error}");
            return ExitCode::FAILURE;
        }
    };
    match config.build() {
        Ok(built) => {
            // No `Debug` in it prints key material or the database URL.
            println!("{built:#?}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("invalid configuration: {error}");
            ExitCode::FAILURE
        }
    }
}
