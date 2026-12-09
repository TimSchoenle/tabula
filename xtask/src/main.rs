//! Repository chores. `cargo xtask proto` regenerates `crates/proto/src/gen` from `proto/`.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// The proto files to compile, relative to `proto/`.
const PROTOS: &[&str] = &["tabula/task/v1/task.proto"];

/// Messages that carry a subject's identifiers, exported rows or a lease token. They get no
/// derived `Debug`; `crates/proto/src/redact.rs` implements one that leaves those fields out.
const REDACTED: &[&str] = &[
    ".tabula.task.v1.Task",
    ".tabula.task.v1.AppendRowsRequest",
    ".tabula.task.v1.Partition",
    ".tabula.task.v1.Restriction",
];

fn main() -> ExitCode {
    let task = std::env::args().nth(1);
    let result = match task.as_deref() {
        Some("proto") => proto(&workspace_root()),
        _ => Err("usage: cargo xtask proto".to_owned()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("xtask: {message}");
            ExitCode::FAILURE
        }
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

/// Compiles the proto files with protox and writes the prost messages and the tonic client and
/// server, without a transport, into `crates/proto/src/gen`.
fn proto(root: &Path) -> Result<(), String> {
    let includes = [root.join("proto")];
    let descriptors =
        protox::compile(PROTOS, includes).map_err(|e| format!("compiling the protos: {e:?}"))?;
    let out = root.join("crates/proto/src/gen");
    std::fs::create_dir_all(&out).map_err(|e| format!("creating {}: {e}", out.display()))?;
    tonic_prost_build::configure()
        .build_transport(false)
        .emit_rerun_if_changed(false)
        .skip_debug(REDACTED)
        .out_dir(&out)
        .compile_fds(descriptors)
        .map_err(|e| format!("generating the code: {e}"))?;
    Ok(())
}
