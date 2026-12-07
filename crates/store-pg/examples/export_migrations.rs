//! Writes this crate's migrations as SQL files for an external migration tool.
//!
//! `cargo run -p tabula-store-pg --example export_migrations -- <plain|flyway|liquibase> <dir>`

use std::path::PathBuf;
use std::process::ExitCode;

use tabula_store_pg::{MigrationFormat, export_migrations};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (Some(format), Some(dir), None) = (args.next(), args.next(), args.next()) else {
        eprintln!("usage: export_migrations <plain|flyway|liquibase> <dir>");
        return ExitCode::from(2);
    };
    let format: MigrationFormat = match format.parse() {
        Ok(format) => format,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };
    match export_migrations(&PathBuf::from(dir), format) {
        Ok(written) => {
            for path in written {
                println!("{}", path.display());
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("export failed: {err}");
            ExitCode::FAILURE
        }
    }
}
